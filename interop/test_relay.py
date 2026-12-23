"""Unit tests for the early-data relay. Run with `python3 -I -m unittest discover -s interop`."""

import queue
import socket
import threading
import time
import unittest
from typing import cast, override

import relay

# A hold that never ends during a test: an answer it holds back never arrives, so a wait for an
# answer that the relay must not hold, bounded by TIMEOUT, cannot pass by outlasting it.
LONG_HOLD = 600.0
# How long a wait for an answer that must come at once may take, however loaded the machine.
TIMEOUT = 30.0
# How long a held answer must stay away. It cannot arrive sooner under load, so a slow machine
# can only make the check miss a broken hold, never fail a working one.
QUIET = 1.0
# A hold that ends, for the tests that need it over; they check only that it lasted that long.
SHORT_HOLD = 0.2


def varint(value: int) -> bytes:
    """A QUIC variable-length integer in two bytes, as stacks write the length of a packet."""
    return (0x4000 | value).to_bytes(2, "big")


def long_header(
    packet_type: int, dcid: bytes, scid: bytes, version: int = 1, token: bytes = b""
) -> bytes:
    """A QUIC long header packet, whose packet number and payload are some text."""
    first = 0xC0 | packet_type << 4
    header = bytes([first]) + version.to_bytes(4, "big")
    header += bytes([len(dcid)]) + dcid + bytes([len(scid)]) + scid
    if packet_type == relay.INITIAL:
        header += varint(len(token)) + token
    return header + varint(len(b"payload")) + b"payload"


def short_header(dcid: bytes) -> bytes:
    return bytes([0x40]) + dcid + b"payload"


class LongHeadersTest(unittest.TestCase):
    def test_reads_the_type_and_connection_ids_of_version_1(self) -> None:
        datagram = long_header(relay.INITIAL, b"client-chosen", b"source")

        self.assertEqual(
            [relay.LongHeader(relay.INITIAL, b"client-chosen", b"source")],
            list(relay.long_headers(datagram)),
        )
        self.assertEqual(
            [relay.LongHeader(2, b"d", b"")], list(relay.long_headers(long_header(2, b"d", b"")))
        )

    def test_reads_every_coalesced_packet(self) -> None:
        initial = long_header(relay.INITIAL, b"d", b"s", token=b"token")
        early = long_header(relay.ZERO_RTT, b"d", b"s")
        headers = [
            relay.LongHeader(relay.INITIAL, b"d", b"s"),
            relay.LongHeader(relay.ZERO_RTT, b"d", b"s"),
        ]

        # What follows them is a packet with a short header, or the padding of the datagram.
        for rest in [b"", short_header(b"d"), bytes(100)]:
            with self.subTest(rest=rest):
                self.assertEqual(headers, list(relay.long_headers(initial + early + rest)))

    def test_ends_at_a_retry_packet_which_has_no_length(self) -> None:
        retry = long_header(relay.RETRY, b"d", b"s")

        self.assertEqual(
            [relay.LongHeader(relay.RETRY, b"d", b"s")], list(relay.long_headers(retry + retry))
        )

    def test_ignores_short_headers_other_versions_and_truncated_packets(self) -> None:
        for datagram in [
            short_header(b"12345678"),
            long_header(relay.INITIAL, b"d", b"s", version=0x6B3343CF),
            long_header(relay.INITIAL, b"12345678", b"s")[:9],
            b"",
        ]:
            with self.subTest(datagram=datagram):
                self.assertEqual([], list(relay.long_headers(datagram)))


class FakeServer:
    """A UDP server that answers each datagram at once with an Initial packet, and puts each
    datagram it receives on `received`."""

    def __init__(self) -> None:
        self.socket: socket.socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.socket.bind(("127.0.0.1", 0))
        self.received: queue.Queue[bytes] = queue.Queue()
        self._thread: threading.Thread = threading.Thread(target=self._serve, daemon=True)
        self._thread.start()

    @property
    def address(self) -> tuple[str, int]:
        return cast(tuple[str, int], self.socket.getsockname())

    def _serve(self) -> None:
        while True:
            try:
                datagram, sender = self.socket.recvfrom(relay.DATAGRAM_LIMIT)
            except OSError:
                return
            self.received.put(datagram)
            _ = self.socket.sendto(long_header(relay.INITIAL, b"c", b"server"), sender)

    def close(self) -> None:
        self.socket.close()


class EarlyDataRelayTest(unittest.TestCase):
    server: FakeServer
    client: socket.socket

    @override
    def setUp(self) -> None:
        self.server = FakeServer()
        self.addCleanup(self.server.close)
        self.client = self.new_client()

    def new_client(self) -> socket.socket:
        client = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.addCleanup(client.close)
        return client

    def start_relay(self, *, hold: float, wait: float) -> relay.EarlyDataRelay:
        started = relay.EarlyDataRelay(self.server.address, hold=hold, wait=wait)
        self.addCleanup(started.stop)
        return started

    def send(self, through: relay.EarlyDataRelay, datagram: bytes, client: socket.socket) -> None:
        _ = client.sendto(datagram, ("127.0.0.1", through.port))

    def exchange(
        self, through: relay.EarlyDataRelay, datagram: bytes, client: socket.socket | None = None
    ) -> None:
        """Sends DATAGRAM and waits for the server's answer, which the relay must not hold."""
        client = client or self.client
        self.send(through, datagram, client)
        client.settimeout(TIMEOUT)
        _ = client.recv(relay.DATAGRAM_LIMIT)
        self.assertEqual(datagram, self.server.received.get(timeout=TIMEOUT))

    def expect_held(
        self, through: relay.EarlyDataRelay, datagram: bytes, client: socket.socket | None = None
    ) -> None:
        """Sends DATAGRAM, checks that the server got it, and that its answer stays away."""
        client = client or self.client
        self.send(through, datagram, client)
        self.assertEqual(datagram, self.server.received.get(timeout=TIMEOUT))
        client.settimeout(QUIET)
        with self.assertRaises(TimeoutError):
            _ = client.recv(relay.DATAGRAM_LIMIT)

    def test_holds_the_server_back_until_the_client_sends_early_data(self) -> None:
        # The end of the hold after the early data must not let the server through before it.
        through = self.start_relay(hold=0.0, wait=LONG_HOLD)
        self.expect_held(through, long_header(relay.INITIAL, b"first", b"c"))
        # Both answers arrive, the held one first.
        self.exchange(through, long_header(relay.ZERO_RTT, b"first", b"c"))
        self.client.settimeout(TIMEOUT)
        _ = self.client.recv(relay.DATAGRAM_LIMIT)

    def test_holds_the_server_back_for_a_while_after_the_early_data(self) -> None:
        through = self.start_relay(hold=SHORT_HOLD, wait=LONG_HOLD)
        self.send(through, long_header(relay.INITIAL, b"first", b"c"), self.client)
        _ = self.server.received.get(timeout=TIMEOUT)
        started = time.monotonic()
        self.exchange(through, long_header(relay.ZERO_RTT, b"first", b"c"))
        self.assertGreaterEqual(time.monotonic() - started, SHORT_HOLD)

    def test_sees_early_data_coalesced_with_the_first_initial(self) -> None:
        through = self.start_relay(hold=SHORT_HOLD, wait=LONG_HOLD)
        initial = long_header(relay.INITIAL, b"first", b"c")
        started = time.monotonic()
        self.exchange(through, initial + long_header(relay.ZERO_RTT, b"first", b"c"))
        self.assertGreaterEqual(time.monotonic() - started, SHORT_HOLD)

    def test_later_early_data_does_not_prolong_the_hold(self) -> None:
        through = self.start_relay(hold=SHORT_HOLD, wait=LONG_HOLD)
        early = long_header(relay.ZERO_RTT, b"first", b"c")
        self.exchange(through, long_header(relay.INITIAL, b"first", b"c") + early)
        # From now on the first early data of a connection would hold the server back for good.
        through.hold = LONG_HOLD
        self.exchange(through, early)

    def test_lets_the_server_through_to_a_client_that_sends_no_early_data(self) -> None:
        through = self.start_relay(hold=LONG_HOLD, wait=SHORT_HOLD)
        started = time.monotonic()
        self.exchange(through, long_header(relay.INITIAL, b"first", b"c"))
        self.assertGreaterEqual(time.monotonic() - started, SHORT_HOLD)
        # Early data that comes only now holds nothing back.
        self.exchange(through, long_header(relay.ZERO_RTT, b"first", b"c"))

    def test_holds_only_new_connections(self) -> None:
        through = self.start_relay(hold=LONG_HOLD, wait=SHORT_HOLD)
        self.exchange(through, long_header(relay.INITIAL, b"first", b"c"))
        # From now on a new connection would never be let through.
        through.wait = LONG_HOLD
        # The connection's later datagrams pass at once, including its later Initials, which go
        # to the connection ID the server chose.
        self.exchange(through, short_header(b"server"))
        self.exchange(through, long_header(relay.INITIAL, b"server", b"c"))
        # A new connection from the same address is held back.
        self.expect_held(through, long_header(relay.INITIAL, b"second", b"d"))

    def test_does_not_hold_a_connection_again_that_moves_to_an_issued_id(self) -> None:
        through = self.start_relay(hold=LONG_HOLD, wait=SHORT_HOLD)
        self.exchange(through, long_header(relay.INITIAL, b"first", b""))
        through.wait = LONG_HOLD
        # The server issued the ID in an encrypted packet, as for a quic-go client's last Initial.
        handshake = long_header(relay.HANDSHAKE, b"issued", b"")
        self.exchange(through, long_header(relay.INITIAL, b"issued", b"") + handshake)

    def test_holds_a_later_connection_without_a_client_id_from_the_same_address(self) -> None:
        through = self.start_relay(hold=LONG_HOLD, wait=SHORT_HOLD)
        self.exchange(through, long_header(relay.INITIAL, b"first", b""))
        through.wait = LONG_HOLD
        # Another quic-go connection, whose socket got the port of the first one's.
        self.expect_held(through, long_header(relay.INITIAL, b"second", b""))

    def test_forwards_client_datagrams_during_a_hold(self) -> None:
        through = self.start_relay(hold=LONG_HOLD, wait=LONG_HOLD)
        sent = [
            long_header(relay.INITIAL, b"first", b"c"),
            long_header(relay.ZERO_RTT, b"first", b"c"),
        ]
        for datagram in sent:
            self.send(through, datagram, self.client)
        self.assertEqual(sent, [self.server.received.get(timeout=TIMEOUT) for _ in sent])

    def test_keeps_each_client_apart(self) -> None:
        through = self.start_relay(hold=LONG_HOLD, wait=SHORT_HOLD)
        self.exchange(through, long_header(relay.INITIAL, b"first", b"c"))
        through.wait = LONG_HOLD
        # Another client's new connection is held back without holding back this one's.
        self.expect_held(through, long_header(relay.INITIAL, b"other", b"c"), self.new_client())
        self.exchange(through, short_header(b"server"))


if __name__ == "__main__":
    _ = unittest.main()
