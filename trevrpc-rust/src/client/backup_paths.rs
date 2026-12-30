//! Keeping backup paths (RFC 10069) open on a channel's QUIC connections.
//!
//! A connection sends on one path at a time. When that stops working, which quinn notices after two
//! probe timeouts in a row, what it left undelivered and everything after it goes on a backup path,
//! and the calls go on. The channel names the local addresses or networks to have a backup path
//! from, and every connection it makes opens them by itself: after a reconnect, and for each connection of a pool.

use std::collections::HashSet;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt as _;
use futures_util::stream::FuturesUnordered;
use quinn::{
    ClosePathError, OpenPathError, PathEvent, PathEvents, PathEventsError, PathId, PathStatus,
    TransportErrorCode,
};
use tokio::sync::watch;
use tokio::task::AbortHandle;

use super::channel::{ExponentialBackoff, ReconnectBackoff as _};
use super::resolve::DialEndpoint;
use crate::networks::{Network, NetworkSocket};
use crate::{Error, Result, Status};

/// The most backup paths that [`Channel::set_backup_addrs`](super::Channel::set_backup_addrs),
/// [`Channel::set_backup_networks`](super::Channel::set_backup_networks) and [`BackupPaths`] take.
pub const MAX_BACKUP_PATHS: usize = 2;

/// How long a path that failed waits before it is opened again, at first and at most.
const RETRY_DELAY: Duration = Duration::from_secs(1);
const MAX_RETRY_DELAY: Duration = Duration::from_mins(1);

/// Where a backup path starts.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Backup {
    /// A local address, through the endpoint's own socket.
    Addr(IpAddr),
    /// A network, through a socket of its own.
    Network(Network),
}

impl Backup {
    /// The path's local address, as Quinn has it.
    const fn local_ip(&self) -> IpAddr {
        match self {
            Self::Addr(addr) => *addr,
            Self::Network(network) => network.label(),
        }
    }
}

/// How long the socket of a path stays open after the path, for what its connection still sends: the
/// end of the path, or its own.
const SOCKET_LINGER: Duration = Duration::from_secs(3);

/// What the QUIC connections of channels keep backup paths from, which its clones share.
///
/// A channel has its own, which [`Channel::set_backup_addrs`](super::Channel::set_backup_addrs) and
/// [`Channel::set_backup_networks`](super::Channel::set_backup_networks) set. Give several channels,
/// or one that is not connected yet, the same with
/// [`ChannelConfig::with_backup_paths`](super::ChannelConfig::with_backup_paths).
#[derive(Clone, Debug)]
pub struct BackupPaths(watch::Sender<Vec<Backup>>);

/// Keeps the backup paths of one connection open until it is dropped, which leaves the paths as they
/// are.
pub struct KeptPaths(AbortHandle);

impl Drop for KeptPaths {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl Default for BackupPaths {
    fn default() -> Self {
        Self::new()
    }
}

impl BackupPaths {
    /// None, until they are set.
    #[must_use]
    pub fn new() -> Self {
        Self(watch::Sender::new(Vec::new()))
    }

    /// Does for every channel that has these what
    /// [`Channel::set_backup_addrs`](super::Channel::set_backup_addrs) does for one.
    ///
    /// # Errors
    ///
    /// `InvalidArgument` for too many addresses or one that no interface can have. The backup paths
    /// stay as they were then.
    pub fn set_addrs(&self, addrs: impl IntoIterator<Item = IpAddr>) -> Result<()> {
        self.set(addrs.into_iter().map(Backup::Addr))
    }

    /// Does for every channel that has these what
    /// [`Channel::set_backup_networks`](super::Channel::set_backup_networks) does for one. Channels
    /// on an endpoint of the caller's go without.
    ///
    /// # Errors
    ///
    /// `InvalidArgument` for too many networks. The backup paths stay as they were then.
    pub fn set_networks(&self, networks: impl IntoIterator<Item = Network>) -> Result<()> {
        self.set(networks.into_iter().map(Backup::Network))
    }

    /// Replaces the backups, for the connections there are and those to come.
    ///
    /// # Errors
    ///
    /// `InvalidArgument` for more than [`MAX_BACKUP_PATHS`], or an address that no interface can
    /// have, which leaves them as they were.
    fn set(&self, backups: impl IntoIterator<Item = Backup>) -> Result<()> {
        let mut wanted = Vec::new();
        for backup in backups {
            let backup = match backup {
                Backup::Addr(addr) => Backup::Addr(addr.to_canonical()),
                network @ Backup::Network(_) => network,
            };
            if let Backup::Addr(addr) = backup
                && (addr.is_unspecified() || addr.is_multicast())
            {
                return Err(invalid_argument(format!(
                    "{addr} is not the address of a network interface"
                )));
            }
            if !wanted.contains(&backup) {
                wanted.push(backup);
            }
        }
        if wanted.len() > MAX_BACKUP_PATHS {
            return Err(invalid_argument(format!(
                "a channel keeps at most {MAX_BACKUP_PATHS} backup paths, not {}",
                wanted.len()
            )));
        }
        self.0.send_if_modified(|current| {
            let changed = *current != wanted;
            *current = wanted;
            changed
        });
        Ok(())
    }

    /// Opens the paths of `connection`, one of `endpoint`'s, now and whenever they or the backups
    /// change.
    pub(crate) fn keep(
        &self,
        connection: &quinn::Connection,
        endpoint: &DialEndpoint,
    ) -> KeptPaths {
        let keeper = Keeper {
            connection: connection.clone(),
            endpoint: endpoint.clone(),
            wanted: self.0.subscribe(),
        };
        KeptPaths(tokio::spawn(keeper.run()).abort_handle())
    }
}

#[derive(Clone)]
struct Keeper {
    connection: quinn::Connection,
    endpoint: DialEndpoint,
    wanted: watch::Receiver<Vec<Backup>>,
}

/// Why a path is no longer kept.
enum Ended {
    /// The backup of this local address is no longer wanted.
    Unwanted(IpAddr),
    /// The connection has ended, or takes no further paths at all.
    Connection,
}

impl Keeper {
    async fn run(mut self) {
        let mut kept = HashSet::new();
        let mut paths = FuturesUnordered::new();
        loop {
            let wanted = self.wanted.borrow_and_update().clone();
            for backup in wanted {
                if kept.insert(backup.local_ip()) {
                    paths.push(self.clone().keep_path(backup));
                }
            }
            tokio::select! {
                changed = self.wanted.changed() => if changed.is_err() {
                    return;
                },
                Some(ended) = paths.next() => match ended {
                    // It may be wanted again by now.
                    Ended::Unwanted(addr) => {
                        kept.remove(&addr);
                    }
                    Ended::Connection => return,
                },
            }
        }
    }

    /// Keeps a path from `backup` open while it is wanted.
    async fn keep_path(mut self, backup: Backup) -> Ended {
        let addr = backup.local_ip();
        let backoff = ExponentialBackoff::new(RETRY_DELAY, MAX_RETRY_DELAY);
        let mut attempt = 0;
        loop {
            // Subscribed before the path is opened, so that its end is not missed.
            let mut events = self.connection.path_events();
            match self.open(&backup).await {
                Ok(Some(path)) => {
                    tracing::debug!(%addr, id = %path.id(), "opened a backup path");
                    attempt = 0;
                    loop {
                        tokio::select! {
                            gone = path_gone(&path, &mut events) => match gone {
                                Ok(()) => break,
                                Err(_) => return Ended::Connection,
                            },
                            () = unwanted(&mut self.wanted, &backup) => {}
                        }
                        let closed = path.close(TransportErrorCode::APPLICATION_ABANDON_PATH);
                        if !matches!(closed, Err(ClosePathError::LastPath)) {
                            return Ended::Unwanted(addr);
                        }
                        // The calls need the connection's last path. It closes once there is another.
                        if matches!(events.recv().await, Err(PathEventsError::Closed)) {
                            return Ended::Connection;
                        }
                    }
                    tracing::debug!(%addr, "a backup path ended");
                }
                Ok(None) => {}
                Err(
                    error @ (OpenPathError::NotSupported
                    | OpenPathError::NotClient
                    | OpenPathError::DisabledByPeer
                    | OpenPathError::ConnectionLost(_)),
                ) => {
                    tracing::debug!(%addr, %error, "the connection takes no backup paths");
                    return Ended::Connection;
                }
                Err(error) => tracing::debug!(%addr, %error, "could not open a backup path"),
            }
            attempt = u32::saturating_add(attempt, 1);
            tokio::select! {
                () = tokio::time::sleep(backoff.delay(attempt)) => {}
                () = unwanted(&mut self.wanted, &backup) => return Ended::Unwanted(addr),
            }
        }
    }

    /// Opens a path from `backup`, or returns `None` when that cannot work now: the server's address is of the other family than `backup`'s, no
    /// interface has that, or the network is gone.
    async fn open(
        &self,
        backup: &Backup,
    ) -> std::result::Result<Option<quinn::Path>, OpenPathError> {
        let remote = self.connection.remote_address();
        let socket = match backup {
            Backup::Addr(addr) => {
                if remote.ip().to_canonical().is_ipv4() != addr.is_ipv4() || !is_local(*addr) {
                    return Ok(None);
                }
                None
            }
            Backup::Network(network) => match self.endpoint.open(network) {
                Ok(socket) => Some(socket),
                Err(error) => {
                    tracing::debug!(?network, %error, "cannot open a socket on a backup network");
                    return Ok(None);
                }
            },
        };
        // Subscribed before the path is opened, so that its end is not missed.
        let events = self.connection.path_events();
        let path = self
            .connection
            .open_path(remote, Some(backup.local_ip()), PathStatus::Backup)
            .await?;
        if let Some(socket) = socket {
            tokio::spawn(hold(socket, path.id(), events));
        }
        Ok(Some(path))
    }
}

/// Keeps `socket` open for as long as its path, the one with `id`, can send on it, whether or not the
/// path is still wanted. It does not keep the connection open.
async fn hold(socket: Arc<NetworkSocket>, id: PathId, mut events: PathEvents) {
    loop {
        match events.recv().await {
            Ok(PathEvent::Abandoned { id: gone, .. }) if gone == id => break,
            Err(PathEventsError::Closed) => break,
            // Should the path's end be among events that were missed, the connection's follows.
            Ok(_) | Err(PathEventsError::Lagged(_)) => {}
        }
    }
    tokio::time::sleep(SOCKET_LINGER).await;
    drop(socket);
}

/// Whether an interface has `addr` now.
///
/// Linux refuses to send from an IPv6 address that none has with `EINVAL`, which quinn takes for a
/// socket that cannot segment packets: it would stop doing so for the connection's other paths too.
fn is_local(addr: IpAddr) -> bool {
    std::net::UdpSocket::bind(SocketAddr::new(addr, 0)).is_ok()
}

/// Resolves once `path` is closed or abandoned, or fails once the connection ended.
async fn path_gone(
    path: &quinn::Path,
    events: &mut PathEvents,
) -> std::result::Result<(), PathEventsError> {
    while path.is_established().is_ok() {
        match events.recv().await {
            Ok(_) | Err(PathEventsError::Lagged(_)) => {}
            Err(closed @ PathEventsError::Closed) => return Err(closed),
        }
    }
    Ok(())
}

/// Resolves once `backup` is no longer wanted.
async fn unwanted(wanted: &mut watch::Receiver<Vec<Backup>>, backup: &Backup) {
    if wanted
        .wait_for(|wanted| !wanted.contains(backup))
        .await
        .is_err()
    {
        // The channel and its connections are gone, so nobody changes the backups any more.
        std::future::pending::<()>().await;
    }
}

fn invalid_argument(message: String) -> Error {
    Error::from(Status::invalid_argument(message))
}

#[cfg(test)]
mod tests {
    use std::net::IpAddr;

    use super::{Backup, BackupPaths, is_local};
    use crate::Code;
    use crate::networks::Network;

    fn addr(text: &str) -> IpAddr {
        text.parse().unwrap()
    }

    fn from(text: &str) -> Backup {
        Backup::Addr(addr(text))
    }

    #[test]
    fn addresses_are_checked_and_deduplicated() {
        let paths = BackupPaths::new();
        let current = || paths.0.borrow().clone();
        paths
            .set(["192.0.2.1", "::ffff:192.0.2.1", "2001:db8::1"].map(from))
            .unwrap();
        let set = ["192.0.2.1", "2001:db8::1"].map(from);
        assert_eq!(current(), set);

        for refused in [
            &["0.0.0.0"][..],
            &["::"],
            &["224.0.0.1"],
            &["192.0.2.1", "192.0.2.2", "192.0.2.3"],
        ] {
            let error = paths.set(refused.iter().copied().map(from)).unwrap_err();
            assert_eq!(error.into_status().code(), Code::InvalidArgument);
            assert_eq!(current(), set, "{refused:?} changed the addresses");
        }

        paths.set([]).unwrap();
        assert_eq!(current(), Vec::<Backup>::new());

        let network = Backup::Network(Network::new(|_| Ok(())));
        paths.set([network.clone(), network.clone()]).unwrap();
        assert_eq!(current(), [network]);
    }

    #[test]
    fn only_addresses_of_this_machine_are_local() {
        assert!(is_local(addr("127.0.0.1")));
        assert!(!is_local(addr("192.0.2.1")));
        assert!(!is_local(addr("2001:db8::1")));
    }
}
