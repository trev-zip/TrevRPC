"""How channels connect, reconnect, fall back, resume sessions and close, on every kind of event
loop."""

from __future__ import annotations

import asyncio
import contextlib
import gc
import multiprocessing
import os
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import unittest
import warnings
import weakref
from collections.abc import Callable, Generator
from pathlib import Path
from typing import Any, override
from unittest import mock

import trevrpc
from trevrpc import Code, TrevRpcError, _native

from .server import BIDI, EARLY, SERVER_STREAM, UNARY, WAIT, Server, ServerTest, s


@contextlib.contextmanager
def script(code: str, *arguments: str, **environment: str) -> Generator[subprocess.Popen[str]]:
    """Runs `code` in a Python of its own, which can import what the tests do. Leaving the block
    ends it, so that one that hangs fails its test."""
    with subprocess.Popen(
        [sys.executable, "-c", code, *arguments],
        stdin=subprocess.PIPE,
        text=True,
        cwd=Path(__file__).parents[1],
        env={**os.environ, "PYTHONPATH": os.pathsep.join(sys.path), **environment},
    ) as process:
        try:
            yield process
        finally:
            process.kill()


class Dialing:
    """A `_native.Client` that calls `dialing` once it dials."""

    def __init__(self, client: _native.Client, dialing: Callable[[], None]) -> None:
        self._client = client
        self._dialing = dialing

    def __getattr__(self, name: str) -> Any:
        return getattr(self._client, name)

    def connect(self, *arguments: Any) -> Any:
        cancel = self._client.connect(*arguments)
        self._dialing()
        return cancel


class Silent(asyncio.DatagramProtocol):
    """A UDP server that never answers."""

    def __init__(self) -> None:
        self.dialed = asyncio.Event()
        self.port = 0

    @classmethod
    async def start(cls, test: unittest.IsolatedAsyncioTestCase) -> Silent:
        transport, silent = await asyncio.get_running_loop().create_datagram_endpoint(
            cls, local_addr=("127.0.0.1", 0)
        )
        test.addCleanup(transport.close)
        silent.port = transport.get_extra_info("sockname")[1]
        return silent

    @override
    def datagram_received(self, data: bytes, addr: tuple[str, int]) -> None:
        self.dialed.set()


def free_port() -> int:
    """A port nobody listens on, on UDP and TCP."""
    with socket.socket() as tcp:
        tcp.bind(("127.0.0.1", 0))
        return tcp.getsockname()[1]


class ConnectTest(ServerTest):
    async def test_it_connects_at_the_first_call(self) -> None:
        self.assertIsNone(self.channel.transport)
        self.assertIsNone(self.channel.connection_stats())
        await self.channel.unary(UNARY, s(""))
        self.assertEqual(self.channel.transport, "quic" if self.transport == "quic" else "qmux")

    async def test_the_stats_of_the_connection(self) -> None:
        await self.channel.unary(UNARY, s("x" * 10_000))
        stats = self.channel.connection_stats()
        assert stats is not None
        self.assertEqual(stats.transport, self.channel.transport)
        if self.transport == "quic" or sys.platform in ("linux", "darwin"):
            self.assertGreater(stats.smoothed_rtt or 0, 0)
            self.assertGreater(stats.bytes_sent or 0, 10_000)
            self.assertIsNotNone(stats.rtt_variation)
            # TCP_INFO has no latest sample, and TCP_CONNECTION_INFO no minimum.
            tcp_info = self.transport != "quic" and sys.platform == "linux"
            self.assertEqual(stats.latest_rtt is not None, not tcp_info)
            self.assertEqual(
                stats.min_rtt is not None, self.transport == "quic" or sys.platform == "linux"
            )

    async def test_an_untrusted_certificate_is_unavailable(self) -> None:
        with Server() as other:
            channel = self.server.channel(transport=self.transport, ca=other.ca)
            self.addAsyncCleanup(channel.close)
            await self.expect(channel.connect(), Code.UNAVAILABLE)
            # The next call tries again.
            await self.expect(channel.unary(UNARY, s("")), Code.UNAVAILABLE)

    async def test_another_server_name_is_unavailable(self) -> None:
        channel = self.server.channel(transport=self.transport, server_name="example.com")
        self.addAsyncCleanup(channel.close)
        await self.expect(channel.connect(), Code.UNAVAILABLE)

    async def test_an_unverified_server(self) -> None:
        address = f"127.0.0.1:{self.server.quic}"
        tcp = f"127.0.0.1:{self.server.tcp}"
        async with trevrpc.Channel(
            address, transport=self.transport, tcp_address=tcp, verify=False
        ) as channel:
            self.assertEqual((await channel.unary(UNARY, s("a"))).value, "a")

    async def test_certificates_in_memory(self) -> None:
        with open(self.server.ca, "rb") as file:
            pem = file.read()
        address = f"127.0.0.1:{self.server.quic}"
        tcp = f"127.0.0.1:{self.server.tcp}"
        async with trevrpc.Channel(
            address, transport=self.transport, tcp_address=tcp, cadata=pem, server_name="localhost"
        ) as channel:
            self.assertEqual((await channel.unary(UNARY, s("a"))).value, "a")

    async def test_several_certificates(self) -> None:
        with Server() as other:
            pems = [Path(path).read_text() for path in (other.ca, self.server.ca)]
            end = "-----END CERTIFICATE-----"
            # Each file has two.
            others, der = (
                b"".join(
                    ssl.PEM_cert_to_DER_cert(part.strip() + end) for part in pem.split(end)[:-1]
                )
                for pem in pems
            )
            for options in (
                {"cadata": others + der},
                {"cadata": der + others},
                {"cadata": der, "ca": other.ca},
                {"cadata": others, "ca": self.server.ca},
                {"cadata": "".join(pems).encode(), "ca": other.ca},
            ):
                async with trevrpc.Channel(
                    f"127.0.0.1:{self.server.quic}",
                    transport=self.transport,
                    tcp_address=f"127.0.0.1:{self.server.tcp}",
                    server_name="localhost",
                    **options,  # pyrefly: ignore[bad-argument-type]
                ) as channel:
                    self.assertEqual((await channel.unary(UNARY, s("a"))).value, "a")

    async def test_certificates_that_are_none(self) -> None:
        for cadata in (b"", b"0", b"nonsense", b"0\x82\xff", b"0\x03\x02\x01\x00"):
            with self.subTest(cadata=cadata):
                async with trevrpc.Channel(
                    f"127.0.0.1:{self.server.quic}", transport=self.transport, cadata=cadata
                ) as channel:
                    await self.expect(channel.connect(), Code.INVALID_ARGUMENT)

    async def test_the_systems_certificates(self) -> None:
        """They may be in a directory alone, as on Debian."""
        code = """
import asyncio, sys
import trevrpc
from tests.server import UNARY, s

async def main(address, tcp_address, transport):
    async with trevrpc.Channel(
        address, tcp_address=tcp_address, server_name="localhost", transport=transport
    ) as channel:
        await channel.unary(UNARY, s(""), timeout=10)

asyncio.run(main(*sys.argv[1:]))
"""
        with tempfile.TemporaryDirectory() as directory:
            # OpenSSL finds them by names such as this.
            Path(directory, "00000000.0").write_bytes(Path(self.server.ca).read_bytes())
            with script(
                code,
                f"127.0.0.1:{self.server.quic}",
                f"127.0.0.1:{self.server.tcp}",
                self.transport,
                SSL_CERT_DIR=directory,
                SSL_CERT_FILE="",
            ) as process:
                self.assertEqual(await asyncio.to_thread(process.wait, WAIT), 0)

    async def test_an_unreachable_server_is_unavailable(self) -> None:
        address = f"127.0.0.1:{free_port()}"
        async with trevrpc.Channel(
            address, ca=self.server.ca, transport=self.transport, connect_timeout=0.3
        ) as channel:
            await self.expect(channel.unary(UNARY, s("")), Code.UNAVAILABLE)
            await self.expect(channel.bidi_stream(BIDI).recv(), Code.UNAVAILABLE)

    async def test_the_calls_deadline_bounds_the_dial(self) -> None:
        address = f"127.0.0.1:{free_port()}"
        async with trevrpc.Channel(address, ca=self.server.ca, transport="quic") as channel:
            await self.expect(channel.unary(UNARY, s(""), timeout=0.05), Code.DEADLINE_EXCEEDED)
            await self.expect(
                channel.bidi_stream(BIDI, timeout=0.05).recv(), Code.DEADLINE_EXCEEDED
            )

    async def test_connection_metadata(self) -> None:
        async with self.server.channel(
            transport=self.transport, connection_metadata={"suffix": "1"}
        ) as channel:
            for _ in range(3):
                self.assertEqual((await channel.unary(UNARY, s("a"))).value, "a1")
            channel.set_connection_metadata({"Suffix": "2"})
            self.assertEqual((await channel.unary(UNARY, s("a"))).value, "a2")
            reply = await channel.unary(UNARY, s("a"), metadata={"suffix": "3"})
            self.assertEqual(reply.value, "a3")
            channel.set_connection_metadata(None)
            self.assertEqual((await channel.unary(UNARY, s("a"))).value, "a")
            with self.assertRaises(TrevRpcError):
                channel.set_connection_metadata({"trevrpc-x": "1"})

    async def test_connection_metadata_that_changes_during_the_dial(self) -> None:
        async with self.server.channel(
            transport=self.transport, connection_metadata={"suffix": "old"}
        ) as channel:
            native = _native.Client

            def client(*arguments: Any) -> Dialing:
                return Dialing(
                    native(*arguments), lambda: channel.set_connection_metadata({"suffix": "new"})
                )

            with mock.patch.object(_native, "Client", client):
                self.assertEqual((await channel.unary(UNARY, s("a"))).value, "anew")
            self.assertEqual((await channel.unary(UNARY, s("a"))).value, "anew")


class CloseTest(ServerTest):
    async def test_it_cancels_the_calls_and_refuses_later_ones(self) -> None:
        unary = asyncio.create_task(self.channel.unary(UNARY, s("hang")))
        await self.server.called("Unary")
        stream = self.channel.bidi_stream(BIDI)
        waiting = asyncio.create_task(stream.recv())
        await self.server.called("Bidi")
        await self.channel.close()
        for call in (unary, waiting, stream.status(), self.channel.unary(UNARY, s(""))):
            await self.expect(call, Code.CANCELLED)
        await self.expect(self.channel.bidi_stream(BIDI).recv(), Code.CANCELLED)
        self.assertIsNone(self.channel.transport)
        await self.channel.close()

    async def test_the_outcome_of_a_call_that_ended_before_stays(self) -> None:
        stream = self.channel.server_stream(SERVER_STREAM, s("fail"))
        await self.expect(stream.status(), Code.ABORTED)
        await self.channel.close()
        self.assertEqual((await stream.recv() or s("")).value, "0")
        await self.expect(stream.status(), Code.ABORTED)

    async def test_it_ends_a_call_whose_responses_nobody_takes(self) -> None:
        stream = self.channel.server_stream(SERVER_STREAM, s("flood"))
        await stream.recv()
        # Time for the runtime to read as far ahead as it may, which nothing tells. The call ends
        # the same way if it needs longer.
        await asyncio.sleep(0.2)
        await self.channel.close()
        await self.expect(stream.status(), Code.CANCELLED)

        async def rest() -> None:
            async for response in stream:
                self.assertEqual(len(response.value), 64 * 1024)

        await self.expect(rest(), Code.CANCELLED)

    async def test_an_unavailable_call_stays_one(self) -> None:
        """Only a call that `close()` ended is cancelled."""
        stream = self.channel.bidi_stream(BIDI)
        await stream.send(s("fail:14:busy"))
        await self.expect(stream.status(), Code.UNAVAILABLE)
        await self.channel.close()
        for call in (stream.recv(), stream.status(), stream.send(s(""))):
            error = await self.expect(call, Code.UNAVAILABLE)
            self.assertEqual((error.message, error.metadata), ("busy", {"t": b"2"}))

    async def test_it_ends_a_dial(self) -> None:
        silent = await Silent.start(self)
        channel = trevrpc.Channel(f"127.0.0.1:{silent.port}", ca=self.server.ca, transport="quic")
        calls = [
            asyncio.create_task(channel.unary(UNARY, s(""))),
            asyncio.create_task(channel.bidi_stream(BIDI).recv()),
        ]
        await asyncio.wait_for(silent.dialed.wait(), WAIT)
        await channel.close()
        for call in calls:
            await self.expect(call, Code.CANCELLED)

    async def test_the_server_hears_of_it_before_it_returns(self) -> None:
        task = asyncio.create_task(self.channel.unary(UNARY, s("hang")))
        await self.server.called("Unary")
        await self.channel.close()
        await self.server.cancelled("Unary")
        await self.expect(task, Code.CANCELLED)

    async def test_a_process_that_exits_right_after_it_told_the_server(self) -> None:
        code = """
import asyncio, sys
import trevrpc
from tests.server import UNARY, s

async def main(address, tcp_address, ca, transport):
    channel = trevrpc.Channel(
        address, tcp_address=tcp_address, ca=ca, server_name="localhost", transport=transport
    )
    call = asyncio.ensure_future(channel.unary(UNARY, s("hang")))
    # Told once the call reached the server.
    await asyncio.to_thread(sys.stdin.readline)
    await channel.close()
    try:
        await call
    except trevrpc.TrevRpcError:
        pass

asyncio.run(main(*sys.argv[1:]))
"""
        with script(
            code,
            f"127.0.0.1:{self.server.quic}",
            f"127.0.0.1:{self.server.tcp}",
            self.server.ca,
            self.transport,
        ) as process:
            await self.server.called("Unary")
            assert process.stdin is not None
            process.stdin.write("\n")
            process.stdin.flush()
            self.assertEqual(await asyncio.to_thread(process.wait, WAIT), 0)
        # Far sooner than the server would notice by itself.
        await self.server.cancelled("Unary")


class ReconnectTest(ServerTest):
    async def test_calls_after_a_lost_connection_reach_the_server_again(self) -> None:
        running = asyncio.create_task(self.channel.unary(UNARY, s("hang")))
        await self.server.called("Unary")
        self.server.stop()
        with self.assertRaises(TrevRpcError) as raised:
            await asyncio.wait_for(running, WAIT)
        # The server may reset the call before it closes the connection.
        self.assertIn(raised.exception.code, (Code.UNAVAILABLE, Code.CANCELLED))
        self.server.start()
        # However long the channel's own backoff is by now, a call has it dial at once.
        async with asyncio.timeout(WAIT):
            while True:
                try:
                    reply = await self.channel.unary(UNARY, s("again"))
                except TrevRpcError as error:
                    # The channel may only learn now that the connection is gone.
                    self.assertEqual(error.code, Code.UNAVAILABLE)
                else:
                    break
        self.assertEqual(reply.value, "again")
        async with self.channel.bidi_stream(BIDI) as call:
            await call.send(s("a"))
            self.assertEqual((await call.recv() or s("")).value, "a")

    async def test_calls_fail_while_the_server_is_gone(self) -> None:
        channel = self.server.channel(transport=self.transport, connect_timeout=0.3)
        self.addAsyncCleanup(channel.close)
        await channel.connect()
        self.server.stop()
        self.addCleanup(self.server.start)
        for _ in range(3):
            await self.expect(channel.unary(UNARY, s("")), Code.UNAVAILABLE)


class VanishedServerTest(unittest.IsolatedAsyncioTestCase):
    async def test_the_idle_timeout_ends_the_connection_to_a_server_that_vanished(self) -> None:
        with Server() as server:
            async with server.channel(idle_timeout=0.3) as channel:
                await channel.connect()
                server.kill()
                with self.assertRaises(TrevRpcError) as raised:
                    await asyncio.wait_for(channel.unary(UNARY, s("")), WAIT)
                self.assertEqual(raised.exception.code, Code.UNAVAILABLE)
                # The next call dials again. Nobody refuses that, so it waits as long as it may.
                with self.assertRaises(TrevRpcError) as raised:
                    await channel.unary(UNARY, s(""), timeout=0.05)
                self.assertEqual(raised.exception.code, Code.DEADLINE_EXCEEDED)
                self.assertIsNone(channel.transport)


class QMuxConnectTest(ConnectTest):
    transport = "tcp"


class QMuxCloseTest(CloseTest):
    transport = "tcp"


class QMuxReconnectTest(ReconnectTest):
    transport = "tcp"


class FallbackTest(ServerTest):
    async def test_quic_wins_when_it_connects(self) -> None:
        async with self.server.channel(transport="auto") as channel:
            await channel.connect()
            self.assertEqual(channel.transport, "quic")

    async def test_it_falls_back_when_udp_is_blocked(self) -> None:
        async with trevrpc.Channel(
            f"127.0.0.1:{free_port()}",
            ca=self.server.ca,
            server_name="localhost",
            tcp_address=f"127.0.0.1:{self.server.tcp}",
            fallback_delay=0.02,
        ) as channel:
            self.assertEqual((await channel.unary(UNARY, s("a"))).value, "a")
            self.assertEqual(channel.transport, "qmux")

    async def test_both_failing_is_unavailable(self) -> None:
        async with trevrpc.Channel(
            f"127.0.0.1:{free_port()}", ca=self.server.ca, connect_timeout=0.3, fallback_delay=0
        ) as channel:
            await self.expect(channel.connect(), Code.UNAVAILABLE)

    async def test_a_tcp_address_that_does_not_resolve_is_unavailable(self) -> None:
        # A real lookup takes as long as the system's resolver likes.
        unknown = socket.gaierror(socket.EAI_NONAME, "Name or service not known")
        loop = asyncio.get_running_loop()
        async with self.server.channel(tcp_address="unresolvable.invalid:443") as channel:
            with mock.patch.object(loop, "getaddrinfo", side_effect=unknown):
                await self.expect(channel.connect(), Code.UNAVAILABLE)


def has_early_data(datagram: bytes) -> bool:
    """Whether a datagram from a client has a 0-RTT packet. It may follow an Initial one, when there
    was a call to send before the connection first sent anything."""
    index = 0

    def varint() -> int:
        nonlocal index
        size = 1 << (datagram[index] >> 6)
        value = int.from_bytes(datagram[index : index + size], "big")
        index += size
        return value & ((1 << (8 * size - 2)) - 1)

    # Packets with a long header, which say how long they are. Padding may follow them.
    while index < len(datagram) and datagram[index] & 0x80:
        packet_type = datagram[index] >> 4 & 0x3
        if packet_type == 1:
            return True
        index += 5  # with the version
        for _ in range(2):  # the connection IDs
            index += 1 + datagram[index]
        if packet_type == 0:
            token = varint()
            index += token
        length = varint()
        index += length
    return False


class Relay(asyncio.DatagramProtocol):
    """A UDP relay to the server for one connection that sends early data. It holds the server's
    datagrams until the client sent a 0-RTT packet, and what the client sends after it heard from
    the server until `release`, so that the handshake cannot complete before."""

    def __init__(self, server: int) -> None:
        self._server = ("127.0.0.1", server)
        self._client: tuple[str, int] | None = None
        self._transport: asyncio.DatagramTransport | None = None
        self._early = self._answered = self._released = False
        self._from_client: list[bytes] = []
        self._from_server: list[bytes] = []
        self.port = 0

    @classmethod
    async def start(cls, server: int) -> Relay:
        transport, relay = await asyncio.get_running_loop().create_datagram_endpoint(
            lambda: cls(server), local_addr=("127.0.0.1", 0)
        )
        relay._transport = transport
        relay.port = transport.get_extra_info("sockname")[1]
        return relay

    @override
    def datagram_received(self, data: bytes, addr: tuple[str, int]) -> None:
        if addr == self._server:
            self._from_server.append(data)
        else:
            self._client = addr
            self._early |= has_early_data(data)
            self._from_client.append(data)
        self._forward()

    def _forward(self) -> None:
        assert self._transport is not None
        if self._released or not self._answered:
            for data in self._from_client:
                self._transport.sendto(data, self._server)
            self._from_client.clear()
        if self._early and self._from_server:
            self._answered = True
            for data in self._from_server:
                self._transport.sendto(data, self._client)
            self._from_server.clear()

    def release(self) -> None:
        self._released = True
        self._forward()

    def close(self) -> None:
        if self._transport is not None:
            self._transport.close()


class RelayTest(unittest.TestCase):
    # Packets with long headers for a connection with the IDs "d" and "s".
    INITIAL = b"\xc0\0\0\0\1\1d\1s" + b"\5token" + b"\x40\7payload"
    EARLY = b"\xd0\0\0\0\1\1d\1s" + b"\7payload"

    def test_finds_early_data_behind_other_packets(self) -> None:
        for datagram, early in (
            (self.INITIAL, False),
            (self.INITIAL + bytes(100), False),
            (self.EARLY, True),
            (self.INITIAL + self.EARLY, True),
            (self.INITIAL + self.INITIAL + self.EARLY + bytes(100), True),
            (b"\x40dpayload", False),
        ):
            with self.subTest(datagram=datagram):
                self.assertIs(has_early_data(datagram), early)

    def test_passes_the_answers_on_once_there_is_early_data(self) -> None:
        transport = mock.Mock(spec=asyncio.DatagramTransport)
        client, server = ("127.0.0.1", 1), ("127.0.0.1", 2)
        relay = Relay(server[1])
        relay._transport = transport
        relay.datagram_received(self.INITIAL, client)
        relay.datagram_received(b"answer", server)
        transport.sendto.assert_called_once_with(self.INITIAL, server)
        relay.datagram_received(self.INITIAL + self.EARLY, client)
        transport.sendto.assert_called_with(b"answer", client)


class SessionTest(ServerTest):
    """TLS sessions, and the 0-RTT early data they allow."""

    async def session(self) -> trevrpc.Session:
        """The session of a channel that connected and closed."""
        async with self.server.channel() as channel:
            await channel.unary(UNARY, s(""))
            return await asyncio.wait_for(channel.wait_for_session(), WAIT)

    async def early(self, channel: trevrpc.Channel) -> str:
        return (await channel.unary(EARLY, s(""))).value

    async def test_a_resumed_channel_sends_early_data(self) -> None:
        session = await self.session()
        self.assertEqual(session.server_name, "localhost")
        for _ in range(2):
            relay = await Relay.start(self.server.quic)
            self.addCleanup(relay.close)
            channel = trevrpc.Channel(
                f"127.0.0.1:{relay.port}",
                ca=self.server.ca,
                server_name="localhost",
                transport="quic",
                session=session,
                early_data=True,
            )
            self.assertIs(channel.session, session)
            async with channel:
                # The server answers it while the client's side of the handshake is held back.
                self.assertEqual(await asyncio.wait_for(self.early(channel), WAIT), "early")
                relay.release()
                self.assertEqual((await channel.unary(UNARY, s("a"))).value, "a")
                # The next connection has a session of its own to resume.
                session = await asyncio.wait_for(channel.wait_for_session(), WAIT)

    async def test_only_with_the_option_the_session_and_the_same_trust(self) -> None:
        async with self.server.channel(session=await self.session()) as channel:
            self.assertEqual(await self.early(channel), "late")
        async with self.server.channel(early_data=True) as channel:
            self.assertEqual(await self.early(channel), "late")
        session = await self.session()
        async with self.server.channel(session=session, early_data=True, verify=False) as channel:
            self.assertEqual(await self.early(channel), "late")

    async def test_a_server_that_forgot_the_session_answers_all_the_same(self) -> None:
        session = await self.session()
        self.server.stop()
        self.server.start()
        async with self.server.channel(session=session, early_data=True) as channel:
            self.assertEqual(await self.early(channel), "late")

    async def test_a_session_for_another_server_is_refused(self) -> None:
        session = await self.session()
        for options in ({"session": "ticket"}, {"session": session, "server_name": "other"}):
            with self.assertRaises(TrevRpcError) as raised:
                self.server.channel(**options)  # pyrefly: ignore[bad-argument-type]
            self.assertEqual(raised.exception.code, Code.INVALID_ARGUMENT)

    async def test_waiting_for_a_session_ends_with_the_channel(self) -> None:
        for connected in (False, True):
            with self.subTest(connected=connected):
                channel = self.server.channel(transport="tcp")
                if connected:
                    await channel.connect()
                wait = asyncio.create_task(channel.wait_for_session())
                # Until it waits.
                await asyncio.sleep(0)
                await channel.close()
                await self.expect(wait, Code.CANCELLED)

    async def test_waits_for_a_session_that_give_up_leave_nothing_behind(self) -> None:
        # QMux over TLS never has one.
        async with self.server.channel(transport="tcp") as channel:
            await channel.connect()
            futures: list[weakref.ref[asyncio.Future[None]]] = []
            client = channel._client
            assert client is not None
            for _ in range(10):
                wait = asyncio.create_task(channel.wait_for_session())
                await asyncio.sleep(0)
                waited = wait._fut_waiter  # pyrefly: ignore[missing-attribute]
                futures.append(weakref.ref(waited))
                del waited
                wait.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await wait
                del wait
            gc.collect()
            self.assertEqual([future() for future in futures], [None] * 10)

    async def test_a_closed_channel_keeps_its_session(self) -> None:
        channel = self.server.channel()
        await channel.connect()
        await asyncio.wait_for(channel.wait_for_session(), WAIT)
        await channel.close()
        self.assertIsNotNone(channel.session)
        await channel.wait_for_session()


class UnwatchedLoop(asyncio.SelectorEventLoop):
    """An event loop that cannot watch sockets, as Windows's default one."""

    @override
    def add_reader(self, fd: Any, callback: Callable[..., Any], *args: Any) -> None:
        raise NotImplementedError


class LoopTest(unittest.TestCase):
    """The runtime reaches any event loop, from wherever it runs."""

    server: Server

    @classmethod
    @override
    def setUpClass(cls) -> None:
        cls.server = cls.enterClassContext(Server())

    async def calls(self) -> None:
        async with asyncio.timeout(WAIT), self.server.channel() as channel:
            replies = await asyncio.gather(*(channel.unary(UNARY, s(str(i))) for i in range(50)))
            self.assertEqual([r.value for r in replies], [str(i) for i in range(50)])
            async with channel.server_stream(SERVER_STREAM, s("500")) as stream:
                self.assertEqual(len([reply async for reply in stream]), 500)

    def test_a_loop_that_cannot_watch_sockets(self) -> None:
        before = threading.active_count()
        for _ in range(3):
            asyncio.run(self.calls(), loop_factory=UnwatchedLoop)
        gc.collect()
        self.assertEqual(threading.active_count(), before)

    def test_closing_during_the_shutdown_of_such_a_loop(self) -> None:
        async def interrupted() -> None:
            async with self.server.channel() as channel:
                await channel.unary(UNARY, s(""))
                raise KeyboardInterrupt

        with self.assertRaises(KeyboardInterrupt):
            asyncio.run(interrupted(), loop_factory=UnwatchedLoop)

    def test_loops_in_several_threads(self) -> None:
        failures: list[BaseException] = []

        def run() -> None:
            try:
                asyncio.run(self.calls())
            except BaseException as error:
                failures.append(error)

        threads = [threading.Thread(target=run) for _ in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(WAIT)
        self.assertEqual(failures, [])

    def test_a_channel_belongs_to_one_loop(self) -> None:
        channel = self.server.channel()

        async def call() -> None:
            await channel.unary(UNARY, s(""))

        asyncio.run(call())
        with self.assertRaises(RuntimeError):
            asyncio.run(call())

    @unittest.skipUnless("fork" in multiprocessing.get_all_start_methods(), "needs fork")
    def test_a_forked_process_has_a_runtime_of_its_own(self) -> None:
        asyncio.run(self.calls())
        # Python warns of forking with threads, which is what this tests.
        with warnings.catch_warnings(action="ignore"):
            process = multiprocessing.get_context("fork").Process(
                target=lambda: asyncio.run(self.calls())
            )
            process.start()
        process.join(WAIT)
        self.assertEqual(process.exitcode, 0)


class OptionsTest(unittest.TestCase):
    def test_invalid_options_are_refused(self) -> None:
        for address in ("example.com", "example.com:0", "::1:443", ":443"):
            with self.subTest(address=address), self.assertRaises(TrevRpcError) as raised:
                trevrpc.Channel(address)
            self.assertEqual(raised.exception.code, Code.INVALID_ARGUMENT)
        for options in (
            {"transport": "http"},
            {"congestion_control": "reno"},
            {"tcp_address": "example.com"},
            {"idle_timeout": -1},
            {"tcp_user_timeout": float("inf")},
            {"connect_timeout": "soon"},
            {"connection_metadata": {"trevrpc-x": "1"}},
        ):
            with self.subTest(options=options), self.assertRaises(TrevRpcError) as raised:
                trevrpc.Channel("example.com:443", **options)  # pyrefly: ignore[bad-argument-type]
            self.assertEqual(raised.exception.code, Code.INVALID_ARGUMENT)
