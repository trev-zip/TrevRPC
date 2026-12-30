"""The four kinds of calls and their options, over native QUIC and over QMux over TLS."""

from __future__ import annotations

import asyncio
import gc
import itertools
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from typing import Any, override

import trevrpc
from protobuf.wkt.google.protobuf.wrappers_pb import StringValue
from trevrpc import Code, Priority

from .server import (
    BIDI,
    CLIENT_STREAM,
    DROPPABLE,
    PRIORITIZED,
    SERVER_STREAM,
    UNARY,
    UNRELIABLE,
    WAIT,
    ServerTest,
    method,
    s,
)

UNDECODABLE = method("Undecodable")


def futures() -> int:
    """How many futures there are."""
    gc.collect()
    return sum(isinstance(value, asyncio.Future) for value in gc.get_objects())


class UnaryTest(ServerTest):
    async def test_it_returns_the_response(self) -> None:
        reply = await self.channel.unary(UNARY, s("hello"), metadata={"Suffix": "!"})
        self.assertEqual(reply.value, "hello!")

    async def test_an_empty_message(self) -> None:
        self.assertEqual((await self.channel.unary(UNARY, s(""))).value, "")

    async def test_a_large_message(self) -> None:
        value = "x" * (1024 * 1024)
        self.assertEqual((await self.channel.unary(UNARY, s(value))).value, value)

    async def test_concurrent_calls(self) -> None:
        replies = await asyncio.gather(*(self.channel.unary(UNARY, s(str(i))) for i in range(200)))
        self.assertEqual([r.value for r in replies], [str(i) for i in range(200)])

    async def test_headers_and_trailers(self) -> None:
        headers: list[trevrpc.Metadata] = []
        trailers: list[trevrpc.Metadata] = []
        for value in ("headers", "none"):
            await self.channel.unary(
                UNARY,
                s(value),
                on_response_headers=headers.append,
                on_response_metadata=trailers.append,
            )
        self.assertEqual(headers, [{"h": b"1"}, {}])
        self.assertEqual(trailers, [{"t": b"2"}, {}])

    async def test_an_error_has_the_status(self) -> None:
        error = await self.expect(self.channel.unary(UNARY, s("fail:5:missing")), Code.NOT_FOUND)
        self.assertEqual(error.message, "missing")
        self.assertEqual(error.metadata, {"t": b"2"})
        self.assertEqual(error.retry_delay, 1.5)

    async def test_a_response_that_does_not_decode_is_internal(self) -> None:
        await self.expect(self.channel.unary(UNDECODABLE, s("")), Code.INTERNAL)

    async def test_an_unknown_method_is_unimplemented(self) -> None:
        await self.expect(self.channel.unary(method("Missing"), s("")), Code.UNIMPLEMENTED)

    async def test_the_deadline(self) -> None:
        for timeout in (0, 0.05):
            with self.subTest(timeout=timeout):
                call = self.channel.unary(UNARY, s("hang"), timeout=timeout)
                await self.expect(call, Code.DEADLINE_EXCEEDED)

    async def test_cancelling_the_task_cancels_the_call(self) -> None:
        task = asyncio.create_task(self.channel.unary(UNARY, s("hang")))
        await self.server.called("Unary")
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        await self.server.cancelled("Unary")

    async def test_a_method_of_another_kind_is_refused(self) -> None:
        await self.expect(self.channel.unary(BIDI, s("")), Code.INVALID_ARGUMENT)
        with self.assertRaises(trevrpc.TrevRpcError):
            self.channel.bidi_stream(UNARY)


class OptionsTest(ServerTest):
    async def test_invalid_options_raise(self) -> None:
        for options in (
            {"timeout": -1},
            {"timeout": float("nan")},
            {"timeout": 1e30},
            {"metadata": {"trevrpc-x": "1"}},
            {"metadata": {"k": 1}},
            {"max_frame_size": 0},
            {"max_frame_size": trevrpc.DEFAULT_MAX_FRAME_SIZE + 1},
            {"max_response_messages": -1},
            {"max_response_messages": 1.5},
            {"max_response_stream_body_size": -1},
            {"max_response_stream_body_size": True},
            {"stream_idle_timeout": 0},
            {"stream_idle_timeout": float("inf")},
            {"stream_idle_timeout": 1e30},
            {"priority": Priority(urgency=-1)},
            {"priority": Priority(incremental=1)},  # pyrefly: ignore[bad-argument-type]
        ):
            with self.subTest(options=options):
                call = self.channel.unary(UNARY, s(""), **options)  # pyrefly: ignore[bad-argument-type]
                await self.expect(call, Code.INVALID_ARGUMENT)
        self.assertEqual(self.server.stats()["calls"], {})

    async def test_the_frame_limit(self) -> None:
        """It holds for the request on this side, and for a response the server sends anyway."""
        call = self.channel.unary(UNARY, s("x" * 200), max_frame_size=100)
        await self.expect(call, Code.RESOURCE_EXHAUSTED)
        self.assertEqual(self.server.stats()["calls"], {})
        call = self.channel.unary(UNARY, s("x" * 90), metadata={"suffix": "x" * 90},
                                  max_frame_size=100)  # fmt: skip
        await self.expect(call, Code.RESOURCE_EXHAUSTED)

    async def test_a_channel_on_bbr3_sends_and_receives(self) -> None:
        channel = self.server.channel(transport=self.transport, congestion_control="bbr3")
        self.addAsyncCleanup(channel.close)
        value = "x" * (1 << 20)
        self.assertEqual((await channel.unary(UNARY, s(value))).value, value)

    async def test_the_channels_frame_limit_is_every_calls(self) -> None:
        channel = self.server.channel(transport=self.transport, max_frame_size=16 << 20)
        self.addAsyncCleanup(channel.close)
        value = "x" * (5 << 20)
        self.assertEqual((await channel.unary(UNARY, s(value))).value, value)
        async with channel.bidi_stream(BIDI) as call:
            await call.send(s(value))
            self.assertEqual((await call.recv() or s("")).value, value)

    async def test_a_running_call_changes_its_priority(self) -> None:
        stream = self.channel.server_stream(
            PRIORITIZED, s(""), priority=Priority(1, incremental=False), priority_updates=True
        )
        async with stream:
            # Before the first response, which the runtime may still be waiting for.
            self.assertEqual(await self.server.priority(), "1 false")
            stream.set_priority(Priority(5, incremental=True))
            self.assertEqual(await self.server.priority(), "5 true")
            self.assertIsNotNone(await stream.recv())
            stream.set_priority(Priority(9, incremental=False))
            self.assertEqual(await self.server.priority(), "7 false")
            with self.assertRaises(trevrpc.TrevRpcError):
                stream.set_priority(Priority(-1))

    async def test_a_call_whose_responses_nobody_takes_changes_its_priority(self) -> None:
        async with self.channel.server_stream(
            PRIORITIZED, s("5000"), priority=Priority(1, incremental=False), priority_updates=True
        ) as stream:
            # The server sent them all, far more than the runtime reads ahead.
            self.assertEqual(await self.server.priority(), "1 false")
            stream.set_priority(Priority(6, incremental=True))
            self.assertEqual(await self.server.priority(), "6 true")


class ServerStreamTest(ServerTest):
    async def test_it_returns_the_responses_and_the_status(self) -> None:
        async with self.channel.server_stream(SERVER_STREAM, s("1000")) as stream:
            self.assertEqual(await stream.headers(), {})
            values = [reply.value async for reply in stream]
            self.assertEqual((await stream.status()).code, Code.OK)
            self.assertIsNone(await stream.recv())
        self.assertEqual(values, [str(i) for i in range(1000)])

    async def test_an_error_follows_the_responses(self) -> None:
        stream = self.channel.server_stream(SERVER_STREAM, s("fail"))
        # The status is known before the responses are taken, which stay readable.
        await self.expect(stream.status(), Code.ABORTED)
        self.assertEqual((await stream.recv() or s("")).value, "0")
        self.assertEqual((await stream.recv() or s("")).value, "1")
        for _ in range(2):
            await self.expect(stream.recv(), Code.ABORTED)

    async def test_a_slow_reader_holds_back_the_server(self) -> None:
        async with self.channel.server_stream(SERVER_STREAM, s("flood")) as stream:
            await stream.recv()
            # The server goes on until the connection's window is full, and no further. Over QMux
            # nothing counts the bytes.
            received = -1
            while received != (received := self.channel.wire_bytes()):
                await asyncio.sleep(0.1)
            self.assertLess(received, 32 * 1024 * 1024)
            taken = await asyncio.wait_for(stream.recv(), WAIT)
            self.assertEqual(len((taken or s("")).value), 64 * 1024)
        await self.server.cancelled("ServerStream")

    async def test_the_deadline_ends_a_call_whose_responses_nobody_takes(self) -> None:
        # The deadline has only the call to cover, and its first responses.
        await self.channel.connect()
        stream = self.channel.server_stream(SERVER_STREAM, s("flood"), timeout=2)
        await self.expect(stream.status(), Code.DEADLINE_EXCEEDED)
        await self.server.cancelled("ServerStream")
        # What was read before stays readable.
        self.assertEqual(len((await stream.recv() or s("")).value), 64 * 1024)

    async def test_the_runtime_reads_no_further_ahead_than_it_says(self) -> None:
        for request, size in (("flood", 64 * 1024), ("100000", 0)):
            with self.subTest(request=request):
                async with self.channel.server_stream(SERVER_STREAM, s(request)) as stream:
                    await stream.headers()
                    native = stream._call._stream
                    assert native is not None
                    for _ in range(20):
                        await asyncio.sleep(0.005)
                        taken = native.take()
                        if isinstance(taken, list):
                            self.assertLessEqual(len(taken), 128)
                            # And what is left of one message.
                            self.assertLess(sum(map(len, taken)), (1 << 20) + size + 100)

    async def test_leaving_the_block_cancels_the_call(self) -> None:
        async with self.channel.server_stream(SERVER_STREAM, s("flood")) as stream:
            async for _ in stream:
                break
        await self.server.cancelled("ServerStream")
        await self.expect(stream.recv(), Code.CANCELLED)

    async def test_responses_stay_readable_after_the_call_ended(self) -> None:
        stream = self.channel.server_stream(SERVER_STREAM, s("3"))
        await stream.status()
        self.assertEqual((await stream.recv() or s("")).value, "0")
        await stream.aclose()
        self.assertEqual([reply.value async for reply in stream], ["1", "2"])


class LimitsTest(ServerTest):
    async def test_the_most_messages(self) -> None:
        call = self.channel.server_stream(SERVER_STREAM, s("3"), max_response_messages=3)
        self.assertEqual([reply.value async for reply in call], ["0", "1", "2"])
        call = self.channel.server_stream(SERVER_STREAM, s("flood"), max_response_messages=2)
        for _ in range(2):
            self.assertIsNotNone(await call.recv())
        for _ in range(2):
            error = await self.expect(call.recv(), Code.RESOURCE_EXHAUSTED)
            self.assertEqual(error.message, "response stream exceeded maximum of 2 messages")
        await self.server.cancelled("ServerStream")

    async def test_the_most_bytes(self) -> None:
        limit = 2 * len(s("x" * 64 * 1024).to_binary())
        call = self.channel.server_stream(
            SERVER_STREAM, s("flood"), max_response_stream_body_size=limit
        )
        for _ in range(2):
            self.assertIsNotNone(await call.recv())
        error = await self.expect(call.recv(), Code.RESOURCE_EXHAUSTED)
        self.assertEqual(
            error.message, f"response stream exceeded maximum body size of {limit} bytes"
        )
        await self.server.cancelled("ServerStream")

    async def test_the_idle_timeout(self) -> None:
        async with self.channel.bidi_stream(BIDI, stream_idle_timeout=0.2) as call:
            error = await self.expect(call.recv(), Code.UNAVAILABLE)
            self.assertEqual(error.message, "response stream idle timeout")
            await self.server.cancelled("Bidi")

    async def test_waiting_for_the_status_counts_as_idle_time(self) -> None:
        async with self.channel.bidi_stream(BIDI, stream_idle_timeout=0.2) as call:
            await self.expect(call.status(), Code.UNAVAILABLE)

    async def test_the_headers_callback_does_not_count_as_idle_time(self) -> None:
        headers: list[trevrpc.Metadata] = []
        call = self.channel.client_stream(
            CLIENT_STREAM, stream_idle_timeout=0.2, on_response_headers=headers.append
        )
        await call.send(s("a"))
        # Longer than the timeout, in which the caller waits for nothing.
        await asyncio.sleep(1)
        self.assertEqual(headers, [])
        # A call that ended would refuse it.
        await call.send(s("b"))
        await call.aclose()

    async def test_messages_that_do_not_come_on_the_calls_stream_count(self) -> None:
        for stream in (DROPPABLE, UNRELIABLE):
            with self.subTest(method=stream.path):
                call = self.channel.bidi_stream(stream, max_response_messages=2)
                for value in "abc":
                    await call.send(s(value))

                async def receive(call: trevrpc.BidiStreamingCall[Any, Any] = call) -> None:
                    async for _ in call:
                        pass

                await self.expect(receive(), Code.RESOURCE_EXHAUSTED)

    async def test_a_unary_call_has_none(self) -> None:
        reply = await self.channel.unary(
            UNARY, s("a"), max_response_messages=0, max_response_stream_body_size=0
        )
        self.assertEqual(reply.value, "a")


class ClientStreamTest(ServerTest):
    async def test_it_sends_every_request(self) -> None:
        call = self.channel.client_stream(CLIENT_STREAM)
        for value in range(500):
            await call.send(s(f"{value},"))
        reply = await call.close_and_recv()
        self.assertEqual(reply.value, "".join(f"{value}," for value in range(500)))

    async def test_send_all(self) -> None:
        async def requests() -> AsyncIterator[StringValue]:
            for value in "xyz":
                yield s(value)

        for source in (requests(), [s(value) for value in "xyz"]):
            call = self.channel.client_stream(CLIENT_STREAM)
            await call.send_all(source)
            self.assertEqual((await call.close_and_recv()).value, "xyz")

    async def test_concurrent_sends_all_arrive(self) -> None:
        call = self.channel.client_stream(CLIENT_STREAM)
        await asyncio.gather(*(call.send(s("x" * 1000)) for _ in range(300)))
        self.assertEqual(len((await call.close_and_recv()).value), 300_000)

    async def test_the_server_ends_the_call_early(self) -> None:
        call = self.channel.client_stream(CLIENT_STREAM)

        async def send_until_it_fails() -> None:
            await call.send(s("fail:9:enough"))
            while True:
                await call.send(s("more"))

        await self.expect(send_until_it_fails(), Code.FAILED_PRECONDITION)
        await self.expect(call.close_and_recv(), Code.FAILED_PRECONDITION)

    async def test_send_all_leaves_the_status_to_the_response(self) -> None:
        call = self.channel.client_stream(CLIENT_STREAM)
        await call.send_all([s("fail:9:enough"), *(s("more") for _ in range(5000))])
        await self.expect(call.close_and_recv(), Code.FAILED_PRECONDITION)

    async def test_send_all_reports_a_request_it_cannot_send(self) -> None:
        call = self.channel.client_stream(CLIENT_STREAM, max_frame_size=100)
        await self.expect(call.send_all([s("a"), s("x" * 200)]), Code.RESOURCE_EXHAUSTED)
        await call.aclose()

    async def test_send_all_returns_once_the_call_ended_whatever_is_left(self) -> None:
        call = self.channel.client_stream(CLIENT_STREAM, max_frame_size=100)
        await call.send(s("fail:9:enough"))
        await self.expect(call.status(), Code.FAILED_PRECONDITION)
        await call.send_all([s("x" * 200)])
        await self.expect(call.close_and_recv(), Code.FAILED_PRECONDITION)

    async def test_a_source_that_raises_cancels_the_call(self) -> None:
        async def requests(error: Exception) -> AsyncIterator[StringValue]:
            yield s("a")
            await self.server.called("ClientStream")
            raise error

        for error, code in (
            (ZeroDivisionError(), Code.INTERNAL),
            # Such as that of another call, whose responses the requests are.
            (trevrpc.TrevRpcError(Code.DATA_LOSS), Code.DATA_LOSS),
        ):
            with self.subTest(error=error):
                call = self.channel.client_stream(CLIENT_STREAM)
                with self.assertRaises(type(error)) as raised:
                    await call.send_all(requests(error))
                self.assertIs(raised.exception, error)
                await self.expect(call.status(), code)
                await self.server.cancelled("ClientStream")

    async def test_a_source_that_raises_after_the_call_ended(self) -> None:
        """The error is raised all the same, and the call's outcome stays."""

        def requests(error: Exception) -> Iterator[StringValue]:
            raise error
            yield s("a")

        for error in (ZeroDivisionError(), trevrpc.TrevRpcError(Code.UNAVAILABLE)):
            with self.subTest(error=error):
                call = self.channel.client_stream(CLIENT_STREAM)
                await call.send(s("fail:9:enough"))
                await self.expect(call.status(), Code.FAILED_PRECONDITION)
                with self.assertRaises(type(error)) as raised:
                    await call.send_all(requests(error))
                self.assertIs(raised.exception, error)
                await self.expect(call.close_and_recv(), Code.FAILED_PRECONDITION)

    async def test_sending_after_the_end_is_refused(self) -> None:
        call = self.channel.client_stream(CLIENT_STREAM)
        await call.send_all([s("a")])
        await self.expect(call.send(s("b")), Code.FAILED_PRECONDITION)


class BidiTest(ServerTest):
    async def test_it_sends_and_receives(self) -> None:
        async with self.channel.bidi_stream(BIDI) as call:
            for value in "123":
                await call.send(s(value))
                self.assertEqual((await call.recv() or s("")).value, value)
            await call.close_send()
            self.assertIsNone(await call.recv())
            self.assertEqual((await call.status()).metadata["received"], b"3")

    async def test_the_headers_come_before_the_first_response(self) -> None:
        reported: list[trevrpc.Metadata] = []
        async with self.channel.bidi_stream(
            BIDI, metadata={"headers": "", "hold": ""}, on_response_headers=reported.append
        ) as call:
            self.assertEqual(await asyncio.wait_for(call.headers(), WAIT), {"h": b"1"})
            await call.send(s("a"))
            await call.close_send()
            self.assertEqual((await call.recv() or s("")).value, "a")
            self.assertEqual(reported, [{"h": b"1"}])

    async def test_a_headers_callback_that_raises_fails_the_call(self) -> None:
        def refuse(_: trevrpc.Metadata) -> None:
            raise ValueError("no")

        call = self.channel.bidi_stream(BIDI, on_response_headers=refuse)
        await call.send(s("a"))
        await self.expect(call.recv(), Code.INTERNAL)
        await self.server.cancelled("Bidi")

    async def test_a_cancelled_call_reports_no_headers(self) -> None:
        reported: list[trevrpc.Metadata] = []
        call = self.channel.bidi_stream(BIDI, on_response_headers=reported.append)
        await self.server.called("Bidi")
        await call.aclose()
        await self.expect(call.recv(), Code.CANCELLED)
        await self.expect(call.send(s("a")), Code.CANCELLED)
        self.assertEqual(reported, [])

    async def test_an_error_ends_the_requests_too(self) -> None:
        call = self.channel.bidi_stream(BIDI)
        await call.send(s("1"))
        self.assertEqual((await call.recv() or s("")).value, "1")
        await call.send(s("fail:10:abort"))
        await self.expect(call.recv(), Code.ABORTED)
        await self.expect(call.send(s("2")), Code.ABORTED)

    async def test_send_all_leaves_a_status_behind_unread_responses_to_them(self) -> None:
        # The runtime reads 128 of the responses ahead, and so not the status after them.
        requests = itertools.chain(
            itertools.repeat(s("a"), 1000), [s("fail:9:enough")], itertools.repeat(s("more"), 50000)
        )
        call = self.channel.bidi_stream(BIDI)
        await asyncio.wait_for(call.send_all(requests), WAIT)
        for _ in range(1000):
            self.assertEqual((await call.recv() or s("")).value, "a")
        await self.expect(call.recv(), Code.FAILED_PRECONDITION)

    async def blocked_send(self) -> tuple[trevrpc.BidiStreamingCall[Any, Any], asyncio.Task[None]]:
        """A call to a server that reads no requests, and a send of it that waits."""
        await self.channel.connect()
        call = self.channel.bidi_stream(BIDI, metadata={"stall": ""})
        # Until the call is open, a send waits for that.
        await call.send(s(""))
        while True:
            send = asyncio.create_task(call.send(s("x" * 100_000)))
            # A send that finds room never waits.
            await asyncio.sleep(0)
            if not send.done():
                return call, send
            await send

    async def test_cancelling_the_call_fails_a_send_that_waits(self) -> None:
        for _ in range(20):
            call, send = await self.blocked_send()
            await call.aclose()
            await self.expect(send, Code.CANCELLED)

    async def test_a_status_fails_the_sends_that_wait(self) -> None:
        """Whichever of its reader and its send the runtime ends first."""
        for _ in range(20):
            call = self.channel.bidi_stream(BIDI)
            await call.send(s("fail:9:enough"))

            async def send_on(call: trevrpc.BidiStreamingCall[Any, Any] = call) -> None:
                while True:
                    await call.send(s("x" * 100_000))

            await self.expect(send_on(), Code.FAILED_PRECONDITION)

    async def test_waits_that_give_up_leave_nothing_behind(self) -> None:
        await self.channel.connect()
        call = self.channel.bidi_stream(BIDI, metadata={"stall": ""})
        waits: list[Callable[[], Awaitable[object]]] = [call.recv, call.headers, call.status]
        before = futures()
        for wait in waits:
            for _ in range(50):
                task = asyncio.ensure_future(wait())
                await asyncio.sleep(0)
                self.assertFalse(task.done())
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task
        self.assertLess(futures(), before + 20)
        await call.aclose()

    async def test_the_deadline(self) -> None:
        call = self.channel.bidi_stream(BIDI, timeout=0.05)
        await self.expect(call.recv(), Code.DEADLINE_EXCEEDED)
        await self.expect(call.status(), Code.DEADLINE_EXCEEDED)

    async def test_dropping_a_call_cancels_it(self) -> None:
        call = self.channel.bidi_stream(BIDI)
        await self.server.called("Bidi")
        del call
        gc.collect()
        await self.server.cancelled("Bidi")

    async def test_concurrent_waits_all_end(self) -> None:
        call = self.channel.bidi_stream(BIDI)
        waits = [asyncio.create_task(call.recv()) for _ in range(3)]
        waits.append(asyncio.create_task(call.status()))  # pyrefly: ignore[bad-argument-type]
        await self.server.called("Bidi")
        await call.aclose()
        for wait in waits:
            await self.expect(wait, Code.CANCELLED)

    async def test_waits_on_a_call_that_is_cancelled_while_it_connects(self) -> None:
        channel = self.server.channel(transport=self.transport)
        self.addAsyncCleanup(channel.close)
        call = channel.bidi_stream(BIDI)
        wait = asyncio.create_task(call.recv())
        await asyncio.sleep(0)
        await call.aclose()
        await self.expect(wait, Code.CANCELLED)


class TimingTest(ServerTest):
    async def test_a_timed_call_says_when_its_messages_arrived(self) -> None:
        loop = asyncio.get_running_loop()
        async with self.channel.bidi_stream(BIDI, message_timing=True) as call:
            times: list[float] = []
            for value in ("a", "x" * 3000):
                before = loop.time()
                await call.send(s(value))
                received = await call.recv_timed()
                after = loop.time()
                assert received is not None and received[1] is not None
                timing = received[1]
                self.assertEqual(received[0].value, value)
                self.assertTrue(before <= timing.first_byte_at <= timing.last_byte_at <= after)
                self.assertGreater(timing.wire_size, len(value))
                self.assertLess(timing.later_bytes, timing.wire_size)
                times.append(timing.first_byte_at)
            self.assertEqual(times, sorted(times))
            await call.send(s("plain"))
            self.assertEqual((await call.recv() or s("")).value, "plain")
            await call.close_send()
            self.assertIsNone(await call.recv_timed())

    async def test_another_call_has_no_times(self) -> None:
        async with self.channel.server_stream(SERVER_STREAM, s("2")) as stream:
            self.assertEqual([timing async for _, timing in stream.timed()], [None, None])


class QMux(ServerTest):
    transport = "tcp"

    @override
    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        await self.channel.connect()
        self.assertEqual(self.channel.transport, "qmux")


class QMuxUnaryTest(QMux, UnaryTest): ...


class QMuxOptionsTest(QMux, OptionsTest): ...


class QMuxServerStreamTest(QMux, ServerStreamTest): ...


class QMuxLimitsTest(QMux, LimitsTest): ...


class QMuxClientStreamTest(QMux, ClientStreamTest): ...


class QMuxBidiTest(QMux, BidiTest): ...


class QMuxTimingTest(QMux, TimingTest): ...
