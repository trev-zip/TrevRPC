"""What a channel can learn about its connection: its round-trip time, congestion window and
loss, as `Channel.connection_stats()` reads them."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal


@dataclass(frozen=True, slots=True)
class ConnectionStats:
    """A snapshot of what the transport knows about a channel's connection, as the client sees
    it. Every TrevRPC runtime reports the same fields (see the wiki's Connection Stats section).
    Durations are in seconds, and a field the transport does not know is `None`.

    Over native QUIC they come from the QUIC connection, which has every field. Over QMux over TLS
    they come from the kernel's `TCP_INFO` on Linux, which has every field but the latest RTT, and
    `TCP_CONNECTION_INFO` on macOS, which has every field but the minimum RTT, in whole
    milliseconds; elsewhere, and once the socket has closed, only the transport is known. A channel
    that spreads its calls over several QUIC connections reports its first.
    """

    transport: Literal["quic", "qmux"]
    """The transport of the connection, the same as `Channel.transport`."""
    smoothed_rtt: float | None = None
    """The smoothed round-trip time (RFC 9002, Section 5.3; on TCP, the kernel's srtt)."""
    min_rtt: float | None = None
    """The smallest round-trip time seen on the connection's path."""
    latest_rtt: float | None = None
    """The most recent round-trip time sample."""
    rtt_variation: float | None = None
    """The variation of the round-trip time samples (RFC 9002's rttvar; on TCP, the kernel's
    rttvar)."""
    congestion_window: int | None = None
    """The client's congestion window toward the server, in bytes: how much it may have in
    flight."""
    bytes_sent: int | None = None
    """The bytes the client sent on the connection, retransmissions included: QUIC packet bytes
    without UDP and IP headers, or TCP payload bytes."""
    packets_sent: int | None = None
    """The QUIC packets or TCP segments the client sent, lost ones included."""
    bytes_lost: int | None = None
    """The bytes sent that were declared lost: on TCP, the bytes retransmitted, which also counts
    spurious retransmissions."""
    packets_lost: int | None = None
    """The packets sent that were declared lost: on TCP, the segments retransmitted, which also
    counts spurious retransmissions."""
