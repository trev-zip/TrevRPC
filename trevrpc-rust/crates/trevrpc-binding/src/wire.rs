//! What a channel's connections carried.

use trevrpc::client::Channel;

/// What the open QUIC connections of a channel carried, all zero over `QMux`, for the bench and
/// interop clients.
#[derive(Clone, Copy, Debug, Default)]
pub struct Wire {
    /// The bytes of the UDP payloads they sent.
    pub sent: u64,
    /// The bytes of the UDP payloads they received.
    pub received: u64,
    /// The DATAGRAM frames they received.
    pub datagrams: u64,
}

impl Wire {
    #[must_use]
    pub fn of(channel: &Channel) -> Self {
        let connections = channel.quic_connections();
        connections
            .iter()
            .fold(Self::default(), |wire, connection| {
                let stats = connection.stats();
                Self {
                    sent: wire.sent.saturating_add(stats.udp_tx.bytes),
                    received: wire.received.saturating_add(stats.udp_rx.bytes),
                    datagrams: wire.datagrams.saturating_add(stats.frame_rx.datagram),
                }
            })
    }
}
