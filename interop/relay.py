"""The UDP relay of the early-data interop scenario.

On loopback a QUIC client receives the server's first flight a fraction of a millisecond after
sending its own, which is too soon for a client that resumes a session to put a call in 0-RTT
packets: once it holds the server's flight it completes the handshake and sends the call in 1-RTT
packets, and the scenario would not see early data. The relay sits in front of the server's QUIC
port and holds back the server's datagrams to each new connection until the client has sent a
0-RTT packet, however long a busy machine keeps it from doing so, and then for a while longer, so
that the server runs the call before the handshake completes, which it reports to the client (see
interop/README.md).
"""

from __future__ import annotations

import contextlib
import heapq
import selectors
import socket
import threading
import time
from collections.abc import Iterator
from dataclasses import dataclass, field
from typing import cast

# How long the relay still holds back the server's datagrams to a new connection once the client
# sent its first 0-RTT packet. A server takes a call as early while the handshake is pending when
# it gets to the call, not by the packets that carried it, so this is how long it may take to.
EARLY_HOLD = 0.5
# How long the relay waits for that packet, counted from the client's first Initial packet, before
# it lets the server through to a client that sends none. With EARLY_HOLD on top it stays below the
# shortest time after which a client gives up on a server it does not hear from, quic-go's 5 s;
# until then clients only send their packets again.
EARLY_WAIT = 3.0
# Bigger than any UDP datagram.
DATAGRAM_LIMIT = 65536
# The QUIC version 1 long header packet types.
INITIAL = 0
ZERO_RTT = 1
HANDSHAKE = 2
RETRY = 3


@dataclass(frozen=True)
class LongHeader:
    """What the relay reads of a QUIC version 1 long header packet."""

    packet_type: int
    dcid: bytes
    scid: bytes


def long_headers(datagram: bytes) -> Iterator[LongHeader]:
    """The headers of the QUIC version 1 long header packets at the start of a datagram, which can
    coalesce several, such as a client's Initial and 0-RTT packets. Ends at the first packet that
    is anything else or is cut short."""
    reader = _Reader(datagram)
    with contextlib.suppress(EOFError):
        while (first := reader.take(1)[0]) & 0x80 and reader.take(4) == b"\0\0\0\1":
            packet_type = (first >> 4) & 0x3
            dcid = reader.take(reader.take(1)[0])
            scid = reader.take(reader.take(1)[0])
            yield LongHeader(packet_type, dcid, scid)
            if packet_type == RETRY:
                return  # has no length, and nothing follows it
            if packet_type == INITIAL:
                _ = reader.take(reader.varint())  # the token
            _ = reader.take(reader.varint())  # the packet number and payload


class _Reader:
    """Reads a datagram from its start, and raises EOFError past its end."""

    def __init__(self, data: bytes) -> None:
        self._data: bytes = data
        self._index: int = 0

    def take(self, count: int) -> bytes:
        end = self._index + count
        if end > len(self._data):
            raise EOFError
        taken = self._data[self._index : end]
        self._index = end
        return taken

    def varint(self) -> int:
        """A variable-length integer (RFC 9000, section 16)."""
        first = self.take(1)[0]
        rest = self.take((1 << (first >> 6)) - 1)
        return int.from_bytes(bytes([first & 0x3F]) + rest, "big")


@dataclass
class _Client:
    """A client address of the relay, the socket that relays its datagrams to the server, and
    until when the server's datagrams to it wait."""

    address: tuple[str, int]
    upstream: socket.socket
    held_until: float = 0.0
    # Whether the newest connection has yet to send a 0-RTT packet.
    awaits_early: bool = False
    # The server's datagrams waiting for held_until, in order.
    held: list[bytes] = field(default_factory=list)


class EarlyDataRelay:
    """Relays the QUIC datagrams of any number of clients to a server at `upstream`, each client
    from a socket of its own, and holds back the server's datagrams to a client from a new
    connection's first Initial packet until `hold` seconds after its first 0-RTT packet. A
    connection that sends none within `wait` seconds, as one that resumes no session, is held back
    for just that long.

    A client Initial packet starts a new connection when its destination connection ID is one the
    relay has neither seen from a client nor seen the server choose, and no Handshake packet comes
    with it. A client sends its first Initials to an ID it chose, and the next to the one the server
    chose. A quic-go client sends its last to one the server issued in an encrypted packet, which
    the relay cannot see, but only once it holds every key, so next to a Handshake packet. The
    source connection ID does not tell connections apart: quic-go clients leave it empty, and a
    later connection can get the port of an earlier one. The server's datagrams to an address keep
    their order, so a connection that already holds keys loses nothing but time when another
    starts from the same address."""

    def __init__(
        self, upstream: tuple[str, int], hold: float = EARLY_HOLD, wait: float = EARLY_WAIT
    ) -> None:
        self.upstream: tuple[str, int] = upstream
        self.hold: float = hold
        self.wait: float = wait
        self._socket: socket.socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._socket.bind(("127.0.0.1", 0))
        self._socket.setblocking(False)
        self._selector: selectors.DefaultSelector = selectors.DefaultSelector()
        _ = self._selector.register(self._socket, selectors.EVENT_READ, None)
        self._clients: dict[tuple[str, int], _Client] = {}
        self._connection_ids: set[bytes] = set()
        # The clients with held datagrams, by when they are due.
        self._due: list[tuple[float, tuple[str, int]]] = []
        self._wake_reader: socket.socket
        self._wake_writer: socket.socket
        self._wake_reader, self._wake_writer = socket.socketpair()
        self._wake_reader.setblocking(False)
        _ = self._selector.register(self._wake_reader, selectors.EVENT_READ, None)
        self._stopping: bool = False
        self._thread: threading.Thread = threading.Thread(
            target=self._run, name="early-data-relay", daemon=True
        )
        self._thread.start()

    @property
    def port(self) -> int:
        """The UDP port clients send to."""
        return cast(tuple[str, int], self._socket.getsockname())[1]

    def stop(self) -> None:
        """Stops relaying and closes every socket."""
        self._stopping = True
        _ = self._wake_writer.send(b"\0")
        self._thread.join()
        for client in self._clients.values():
            client.upstream.close()
        self._selector.close()
        self._socket.close()
        self._wake_reader.close()
        self._wake_writer.close()

    def _run(self) -> None:
        while not self._stopping:
            timeout = max(0.0, self._due[0][0] - time.monotonic()) if self._due else None
            for key, _ in self._selector.select(timeout):
                if key.fileobj is self._wake_reader:
                    _ = self._wake_reader.recv(DATAGRAM_LIMIT)
                elif key.fileobj is self._socket:
                    self._from_client()
                else:
                    self._from_server(cast(_Client, key.data))
            self._release_due()

    def _from_client(self) -> None:
        try:
            datagram, sender = self._socket.recvfrom(DATAGRAM_LIMIT)
        except OSError:
            return
        address = cast(tuple[str, int], sender)
        client = self._clients.get(address)
        if client is None:
            upstream = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            upstream.connect(self.upstream)
            upstream.setblocking(False)
            client = _Client(address, upstream)
            self._clients[address] = client
            _ = self._selector.register(upstream, selectors.EVENT_READ, client)
        # UDP may drop any datagram anyway.
        with contextlib.suppress(OSError):
            _ = client.upstream.send(datagram)
        headers = list(long_headers(datagram))
        handshaking = any(header.packet_type == HANDSHAKE for header in headers)
        for header in headers:
            if header.packet_type == INITIAL and header.dcid not in self._connection_ids:
                self._connection_ids.add(header.dcid)
                if not handshaking:
                    client.awaits_early = True
                    self._hold(client, self.wait)
            elif header.packet_type == ZERO_RTT and client.awaits_early:
                client.awaits_early = False
                self._hold(client, self.hold)

    def _hold(self, client: _Client, seconds: float) -> None:
        """Holds back the server's datagrams to CLIENT for SECONDS from now, instead of until when
        it held them back before."""
        client.held_until = time.monotonic() + seconds
        heapq.heappush(self._due, (client.held_until, client.address))

    def _from_server(self, client: _Client) -> None:
        try:
            datagram = client.upstream.recv(DATAGRAM_LIMIT)
        except OSError:
            return
        # The server's connection ID, which the client's later Initials go to.
        self._connection_ids.update(header.scid for header in long_headers(datagram))
        if client.held or time.monotonic() < client.held_until:
            client.held.append(datagram)
            return
        self._send(client, datagram)

    def _release_due(self) -> None:
        now = time.monotonic()
        while self._due and self._due[0][0] <= now:
            _, address = heapq.heappop(self._due)
            client = self._clients[address]
            if now < client.held_until:
                continue  # the hold has changed since
            client.awaits_early = False
            held = client.held
            client.held = list[bytes]()
            for datagram in held:
                self._send(client, datagram)

    def _send(self, client: _Client, datagram: bytes) -> None:
        with contextlib.suppress(OSError):
            _ = self._socket.sendto(datagram, client.address)
