"""When the messages of a call arrived: what `ResponseStream.recv_timed()` returns with each one."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class MessageTiming:
    """Says when a received response message arrived, and how many bytes it took on the wire.
    `ResponseStream.recv_timed()` returns it with each message of a call started with
    `message_timing=True`, and `None` for the others.

    The times are seconds on the event loop's clock (`loop.time()`, which is monotonic): they are
    taken when the runtime read the bytes from the transport, and only their differences, and
    differences to other times of the same clock, mean anything. A message that arrived as a
    datagram arrived at once, so its two times are equal. The runtime reads the bytes of a call's
    stream on threads of its own as they arrive, whether or not the caller is receiving, so a
    caller that falls behind does not squeeze the times together, until the call's read-ahead and
    the stream's flow control hold back the server; messages on message streams and datagrams are
    stamped as they arrive too.

    To estimate how fast the network delivers, divide `later_bytes` by the time from
    `first_byte_at` to `last_byte_at`: the bytes of the first read may have waited in a buffer, so
    they say nothing about how long they took to arrive. A message that arrived in one read has no
    later bytes, and gives no estimate.
    """

    first_byte_at: float
    """When the read that brought the first byte of the message's frame returned."""
    last_byte_at: float
    """When the read that brought the last byte of the message's frame returned."""
    wire_size: int
    """The size of the message's frame as it arrived, header included, and compressed if the
    message was. The prefix of a message stream and the flow ID of a datagram are not part of
    it."""
    later_bytes: int
    """How many of the `wire_size` bytes arrived after the read that brought the first byte."""
