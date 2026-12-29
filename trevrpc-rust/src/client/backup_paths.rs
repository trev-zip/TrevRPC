//! Keeping backup paths (RFC 10069) open on a channel's QUIC connections.
//!
//! A connection sends on one path at a time. When that stops working, which quinn notices after two
//! probe timeouts in a row, what it left undelivered and everything after it goes on a backup path,
//! and the calls go on. The channel names the local addresses to have a backup path from, and every
//! connection it makes opens them by itself: after a reconnect, and for each connection of a pool.

use std::collections::HashSet;
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use futures_util::StreamExt as _;
use futures_util::stream::FuturesUnordered;
use quinn::{OpenPathError, PathEvents, PathEventsError, PathStatus, TransportErrorCode};
use tokio::sync::watch;
use tokio::task::AbortHandle;

use super::channel::{ExponentialBackoff, ReconnectBackoff as _};
use crate::{Error, Result, Status};

/// The most local addresses that [`Channel::set_backup_addrs`](super::Channel::set_backup_addrs)
/// takes.
pub const MAX_BACKUP_PATHS: usize = 2;

/// How long a path that failed waits before it is opened again, at first and at most.
const RETRY_DELAY: Duration = Duration::from_secs(1);
const MAX_RETRY_DELAY: Duration = Duration::from_mins(1);

/// The local addresses that a channel's connections keep backup paths from.
#[derive(Clone)]
pub struct BackupPaths(watch::Sender<Vec<IpAddr>>);

/// Keeps the backup paths of one connection open until it is dropped, which leaves the paths as they
/// are.
pub struct KeptPaths(AbortHandle);

impl Drop for KeptPaths {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl BackupPaths {
    pub fn new() -> Self {
        Self(watch::Sender::new(Vec::new()))
    }

    /// Replaces the addresses, for the connections there are and those to come.
    ///
    /// # Errors
    ///
    /// `InvalidArgument` for more than [`MAX_BACKUP_PATHS`] addresses, or one that no interface can
    /// have, which leaves them as they were.
    pub fn set(&self, addrs: impl IntoIterator<Item = IpAddr>) -> Result<()> {
        let mut wanted = Vec::new();
        for addr in addrs {
            let addr = addr.to_canonical();
            if addr.is_unspecified() || addr.is_multicast() {
                return Err(invalid_argument(format!(
                    "{addr} is not the address of a network interface"
                )));
            }
            if !wanted.contains(&addr) {
                wanted.push(addr);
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

    /// Opens the paths of `connection`, now and whenever they or the addresses change.
    pub fn keep(&self, connection: &quinn::Connection) -> KeptPaths {
        let keeper = Keeper {
            connection: connection.clone(),
            wanted: self.0.subscribe(),
        };
        KeptPaths(tokio::spawn(keeper.run()).abort_handle())
    }
}

#[derive(Clone)]
struct Keeper {
    connection: quinn::Connection,
    wanted: watch::Receiver<Vec<IpAddr>>,
}

/// Why a path is no longer kept.
enum Ended {
    /// Its address is no longer wanted.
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
            for addr in wanted {
                if kept.insert(addr) {
                    paths.push(self.clone().keep_path(addr));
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

    /// Keeps a path from `addr` open while it is wanted.
    async fn keep_path(mut self, addr: IpAddr) -> Ended {
        let backoff = ExponentialBackoff::new(RETRY_DELAY, MAX_RETRY_DELAY);
        let mut attempt = 0;
        loop {
            // Subscribed before the path is opened, so that its end is not missed.
            let mut events = self.connection.path_events();
            match self.open(addr).await {
                Ok(Some(path)) => {
                    tracing::debug!(%addr, id = %path.id(), "opened a backup path");
                    attempt = 0;
                    tokio::select! {
                        gone = path_gone(&path, &mut events) => if gone.is_err() {
                            return Ended::Connection;
                        },
                        () = unwanted(&mut self.wanted, addr) => {
                            // The connection's last path stays, or the calls on it would end.
                            let _ = path.close(TransportErrorCode::APPLICATION_ABANDON_PATH);
                            return Ended::Unwanted(addr);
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
                () = unwanted(&mut self.wanted, addr) => return Ended::Unwanted(addr),
            }
        }
    }

    /// Opens a path from `addr`, or returns `None` when that cannot work now: the server's address is
    /// of the other family, or no interface has `addr`.
    async fn open(&self, addr: IpAddr) -> std::result::Result<Option<quinn::Path>, OpenPathError> {
        let remote = self.connection.remote_address();
        if remote.ip().to_canonical().is_ipv4() != addr.is_ipv4() || !is_local(addr) {
            return Ok(None);
        }
        self.connection
            .open_path(remote, Some(addr), PathStatus::Backup)
            .await
            .map(Some)
    }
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

/// Resolves once `addr` is no longer wanted.
async fn unwanted(wanted: &mut watch::Receiver<Vec<IpAddr>>, addr: IpAddr) {
    if wanted
        .wait_for(|wanted| !wanted.contains(&addr))
        .await
        .is_err()
    {
        // The channel and its connections are gone, so nobody changes the addresses any more.
        std::future::pending::<()>().await;
    }
}

fn invalid_argument(message: String) -> Error {
    Error::from(Status::invalid_argument(message))
}

#[cfg(test)]
mod tests {
    use std::net::IpAddr;

    use super::{BackupPaths, is_local};
    use crate::Code;

    fn addr(text: &str) -> IpAddr {
        text.parse().unwrap()
    }

    #[test]
    fn addresses_are_checked_and_deduplicated() {
        let paths = BackupPaths::new();
        let current = || paths.0.borrow().clone();
        paths
            .set(["192.0.2.1", "::ffff:192.0.2.1", "2001:db8::1"].map(addr))
            .unwrap();
        let set = ["192.0.2.1", "2001:db8::1"].map(addr);
        assert_eq!(current(), set);

        for refused in [
            &["0.0.0.0"][..],
            &["::"],
            &["224.0.0.1"],
            &["192.0.2.1", "192.0.2.2", "192.0.2.3"],
        ] {
            let error = paths.set(refused.iter().copied().map(addr)).unwrap_err();
            assert_eq!(error.into_status().code(), Code::InvalidArgument);
            assert_eq!(current(), set, "{refused:?} changed the addresses");
        }

        paths.set([]).unwrap();
        assert_eq!(current(), Vec::<IpAddr>::new());
    }

    #[test]
    fn only_addresses_of_this_machine_are_local() {
        assert!(is_local(addr("127.0.0.1")));
        assert!(!is_local(addr("192.0.2.1")));
        assert!(!is_local(addr("2001:db8::1")));
    }
}
