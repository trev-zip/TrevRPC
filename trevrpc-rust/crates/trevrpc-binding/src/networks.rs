//! Following a device from one network to another, for the clients of phones, whose systems tell the
//! application of its networks.

use std::sync::Mutex;
use std::time::Duration;

use trevrpc::client::Network;
use trevrpc::{Status, TransportKind};

use crate::{LazyChannel, lock};

/// How long a connection that moved to a new network has to hear from its server there before the
/// channel replaces it.
const MOVE_TIMEOUT: Duration = Duration::from_secs(2);

/// The networks that a channel keeps backup paths over, by what the system calls them.
#[derive(Debug)]
pub struct BackupNetworks<K>(Mutex<Vec<(K, Network)>>);

impl<K> Default for BackupNetworks<K> {
    fn default() -> Self {
        Self(Mutex::default())
    }
}

impl<K: PartialEq> BackupNetworks<K> {
    /// Replaces them by the networks of `keys`, which `network` makes, one for each key, and has `apply` set these, as
    /// [`LazyChannel::set_backup_networks`] does. One that was there before stays the same, and so
    /// does its path.
    ///
    /// # Errors
    ///
    /// When `apply` refuses them, which leaves them as they were.
    pub fn set<E>(
        &self,
        keys: impl IntoIterator<Item = K>,
        network: impl Fn(&K) -> Network,
        apply: impl FnOnce(Vec<Network>) -> Result<(), E>,
    ) -> Result<(), E> {
        // Held until the channel has them, so that they are set in the order of the calls.
        let mut current = lock(&self.0);
        let mut networks: Vec<(K, Network)> = Vec::new();
        for key in keys {
            if networks.iter().any(|(other, _)| *other == key) {
                continue;
            }
            let known = current.iter().find(|(other, _)| *other == key);
            let network = known.map_or_else(|| network(&key), |(_, network)| network.clone());
            networks.push((key, network));
        }
        let named = networks.iter().map(|(_, network)| network.clone());
        apply(named.collect())?;
        *current = networks;
        drop(current);
        Ok(())
    }
}

impl LazyChannel {
    /// Moves the QUIC connection to the network that is the default one now. A connection that
    /// does not get through there, such as when only the old network had IPv6, is replaced.
    ///
    /// A TCP connection cannot move. The system ends those of a network that is gone, which the
    /// channel answers with a new one, and lets those of a network that lingers go on.
    ///
    /// # Errors
    ///
    /// `Unavailable` when no new socket can be opened. The connection stays on the old network for as
    /// long as that works.
    pub fn network_changed(&self) -> Result<(), Status> {
        let Some(channel) = self.current() else {
            return Ok(());
        };
        if channel.transport() != Some(TransportKind::Quic) {
            return Ok(());
        }
        let runtime = self.runtime();
        // The new socket registers with the runtime's reactor.
        let _entered = runtime.enter();
        channel
            .migrate()
            .map_err(|error| Status::unavailable(format!("cannot open a new socket: {error}")))?;
        for connection in channel.quic_connections() {
            // Quinn pings the server from the new socket at once, so a path that works answers.
            let received = connection.stats().udp_rx.datagrams;
            runtime.spawn(async move {
                tokio::time::sleep(MOVE_TIMEOUT).await;
                if connection.stats().udp_rx.datagrams == received {
                    connection.close(0_u32.into(), b"the network changed");
                }
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use futures_util::FutureExt as _;
    use trevrpc::Metadata;
    use trevrpc::client::Network;

    use super::BackupNetworks;
    use crate::LazyChannel;
    use crate::testing::runtime;

    #[test]
    fn a_network_that_stays_is_made_once() {
        let channel = LazyChannel::new(runtime(), Metadata::new(), |_| {
            std::future::pending().boxed()
        });
        let count = AtomicUsize::new(0);
        let networks = BackupNetworks::default();
        let set = |keys: &[&'static str]| {
            let before = count.load(Ordering::Relaxed);
            let make = |_: &&str| {
                count.fetch_add(1, Ordering::Relaxed);
                Network::new(|_| Ok(()))
            };
            let apply = |networks| channel.set_backup_networks(networks);
            networks.set(keys.iter().copied(), make, apply).unwrap();
            count.load(Ordering::Relaxed) - before
        };
        assert_eq!(set(&["cellular"]), 1);
        assert_eq!(set(&["cellular", "wired"]), 1);
        assert_eq!(set(&["cellular"]), 0);
        assert_eq!(set(&[]), 0);
        assert_eq!(set(&["cellular"]), 1, "it is another one after it was gone");
        assert_eq!(set(&["cellular", "wired", "wired"]), 1, "one for each key");
    }
}
