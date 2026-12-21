"""Unit tests of the load client's measurement, on a fake clock and fake operations."""

from __future__ import annotations

import asyncio
import gzip
import hashlib
import json
import unittest
from collections.abc import AsyncIterator
from dataclasses import asdict, dataclass, field, replace
from typing import cast, override

import httpx
from payload import GOLDEN_SHA256, STRUCTURED_GOLDEN_SHA256
from trevrpc_bench_baseline import JSONResponse, RestRequest, RestTransport

from bench import (
    STARVED,
    BenchError,
    BidiCall,
    ClientStreamOperation,
    Config,
    Message,
    Moments,
    RecordsPayload,
    ServerStreamOperation,
    StructuredPayload,
    Timeline,
    WireCounter,
    WireSampler,
    WorkerResult,
    config_problem,
    endpoint,
    new_payload,
    payload_bytes,
    percentile,
    run_worker,
    summarize,
)

BASE = Config(
    addr="127.0.0.1:1",
    ca="ca.pem",
    server_name="localhost",
    transport="grpc",
    scenario="unary",
    size=64,
    concurrency=1,
    duration=1.0,
    warmup=0.0,
    messages=10,
    metadata_size=0,
    payload="repeat",
    compression="none",
    slow_us=0,
    timeline_ms=0,
)


@dataclass
class Clock:
    now: float = 0.0

    def __call__(self) -> float:
        return self.now


@dataclass
class FakeOperation:
    """Each operation takes `step` seconds on the clock, carries `msgs` messages, noting a moment
    for each when `streamed`, and fails when the clock has reached `fail_from`."""

    clock: Clock
    step: float
    msgs: int = 1
    streamed: bool = False
    fail_from: float = float("inf")
    ran: list[float] = field(default_factory=list[float])

    async def open(self) -> None:
        pass

    async def run(self, moments: Moments) -> int:
        self.ran.append(self.clock.now)
        for _ in range(self.msgs if self.streamed else 0):
            self.clock.now += self.step / self.msgs
            moments.moved()
        if not self.streamed:
            self.clock.now += self.step
        if self.clock.now >= self.fail_from:
            raise BenchError("failed")
        return self.msgs

    async def close(self) -> None:
        pass


def work(operation: FakeOperation, start: float, end: float, slow_after: float = 0) -> WorkerResult:
    sampler = WireSampler(None, 1, start, end)
    result = WorkerResult(timeline=Timeline(start, end, 100))
    asyncio.run(run_worker(operation, sampler, 0, result, slow_after, operation.clock))
    return result


@dataclass
class LibraryRecord:
    """A library's LogRecord."""

    ts: int
    service: str
    region: str
    method: str
    route: str
    status: int
    latency_ms: int
    trace: str
    user: int


@dataclass
class Echo:
    """An EchoResponse of `records` records, which have no fields."""

    message: str = ""
    index: int = 0
    records: list[object] = field(default_factory=list[object])


def echo(message: str = "", records: int = 0, index: int = 0) -> Echo:
    return Echo(message, index, [object() for _ in range(records)])


class FakeStream:
    """A server stream of `echoes`, which notes whether it was closed."""

    def __init__(self, echoes: list[Echo]) -> None:
        self.echoes: list[Echo] = echoes
        self.closed: bool = False

    async def responses(self) -> AsyncIterator[Echo]:
        for response in self.echoes:
            yield response

    def __aiter__(self) -> AsyncIterator[Echo]:
        return self.responses()

    async def aclose(self) -> None:
        self.closed = True


class FakeTransport:
    """A transport that encodes a request as its bytes of message and its records, one byte each,
    answers a client stream with what it carried, less `dropped` records, and a server stream with
    `echoes`."""

    def __init__(self, dropped: int = 0, echoes: list[Echo] | None = None) -> None:
        self.dropped: int = dropped
        self.stream: FakeStream = FakeStream(echoes or [])

    def request(self, message: Message, count: int = 0) -> object:
        return message

    def encoded_size(self, request: object) -> int:
        message = cast(Message, request)
        return len(message.text) + len(message.records)

    async def unary(self, request: object) -> Echo:
        raise NotImplementedError

    def server_stream(self, request: object) -> FakeStream:
        return self.stream

    async def client_stream(self, requests: AsyncIterator[object]) -> Echo:
        messages = [cast(Message, request) async for request in requests]
        text = sum(len(message.text) for message in messages)
        records = sum(len(message.records) for message in messages)
        return echo("x" * text, records - self.dropped, len(messages))

    def bidi(self, requests: AsyncIterator[object]) -> BidiCall:
        raise NotImplementedError

    async def close(self) -> None:
        pass


class PayloadTest(unittest.TestCase):
    def test_records_sequence_matches_the_reference(self) -> None:
        # The messages of sizes 64, 256, 1024 and 4096 in order from worker 0's seed.
        payload = new_payload("records", 64, 0)
        assert isinstance(payload, RecordsPayload)
        digest = hashlib.sha256()
        for size in (64, 256, 1024, 4096):
            payload.size = size
            message = payload.next()
            self.assertEqual(len(message.text), size)
            self.assertEqual(message.records, [])
            digest.update(message.text.encode("ascii"))
        self.assertEqual(digest.hexdigest(), GOLDEN_SHA256)

    def test_structured_sequence_matches_the_reference(self) -> None:
        payload = new_payload("structured", 64, 0)
        assert isinstance(payload, StructuredPayload)
        digest = hashlib.sha256()
        for size in (64, 256, 1024, 4096):
            payload.size = size
            message = payload.next()
            self.assertEqual(message.text, "")
            for record in message.records:
                digest.update(record.line().encode("ascii"))
            digest.update(b"\n")
        self.assertEqual(digest.hexdigest(), STRUCTURED_GOLDEN_SHA256)

    def test_workers_differ_and_repeat_is_constant(self) -> None:
        for kind in ("records", "structured"):
            self.assertNotEqual(new_payload(kind, 64, 0).next(), new_payload(kind, 64, 1).next())
        repeat = new_payload("repeat", 5, 0)
        self.assertEqual([repeat.next().text, repeat.next().text], ["xxxxx", "xxxxx"])
        self.assertEqual(repeat.next().records, [])

    def test_an_echo_must_have_the_bytes_and_the_records_of_the_message(self) -> None:
        message = new_payload("structured", 1024, 0).next()
        count = len(message.records)
        self.assertGreater(count, 1)
        message.check_echo(echo(records=count))
        with self.assertRaisesRegex(BenchError, f"0 bytes and {count - 1} records"):
            message.check_echo(echo(records=count - 1))
        with self.assertRaisesRegex(BenchError, f"2 bytes and {count} records"):
            message.check_echo(echo("ab", count))
        Message("ab").check_echo(echo("cd"))
        with self.assertRaisesRegex(BenchError, "1 bytes and 0 records, want 2 and 0"):
            Message("ab").check_echo(echo("c"))

    def test_records_become_the_messages_of_a_library(self) -> None:
        records = new_payload("structured", 1024, 0).next().records
        made = Message(records=records).records_as(LibraryRecord)
        self.assertEqual([asdict(r) for r in records], [asdict(r) for r in made])
        self.assertEqual([], Message("abc").records_as(LibraryRecord))


class PayloadBytesTest(unittest.TestCase):
    def test_the_mean_over_the_first_hundred_messages_of_worker_zero(self) -> None:
        transport = FakeTransport()
        self.assertEqual(payload_bytes(transport, "repeat", 64), 64.0)
        self.assertEqual(payload_bytes(transport, "records", 1024), 1024.0)
        payload = new_payload("structured", 1024, 0)
        records = [len(payload.next().records) for _ in range(100)]
        self.assertEqual(payload_bytes(transport, "structured", 1024), sum(records) / 100)


class StructuredOperationTest(unittest.IsolatedAsyncioTestCase):
    async def run_client_stream(self, transport: FakeTransport) -> int:
        operation = ClientStreamOperation(transport, new_payload("structured", 1024, 0), 3)
        sampler = WireSampler(None, 1, 0.0, 1.0)
        return await operation.run(Moments(sampler, 0, lambda: 0.0))

    async def test_a_client_stream_gets_back_the_records_it_sent(self) -> None:
        self.assertEqual(await self.run_client_stream(FakeTransport()), 3)

    async def test_a_client_stream_that_loses_a_record_fails(self) -> None:
        with self.assertRaisesRegex(BenchError, "0 bytes and .* records, want 0 and"):
            _ = await self.run_client_stream(FakeTransport(dropped=1))


class ServerStreamOperationTest(unittest.IsolatedAsyncioTestCase):
    async def run_server_stream(self, transport: FakeTransport) -> int:
        operation = ServerStreamOperation(transport, new_payload("repeat", 3, 0), 2)
        sampler = WireSampler(None, 1, 0.0, 1.0)
        return await operation.run(Moments(sampler, 0, lambda: 0.0))

    async def test_a_stream_read_to_its_end_is_closed(self) -> None:
        transport = FakeTransport(echoes=[echo("xxx"), echo("xxx")])
        self.assertEqual(await self.run_server_stream(transport), 2)
        self.assertTrue(transport.stream.closed)

    async def test_a_stream_left_after_a_wrong_echo_is_closed(self) -> None:
        # Left open, its HTTP/2 stream, or its rest-h1 connection, would stay taken.
        transport = FakeTransport(echoes=[echo("x"), echo("xxx")])
        with self.assertRaisesRegex(BenchError, "1 bytes"):
            _ = await self.run_server_stream(transport)
        self.assertTrue(transport.stream.closed)


class ConfigTest(unittest.TestCase):
    def test_rest_runs_unary_and_server_stream_with_gzip_at_most(self) -> None:
        for transport in ("rest", "rest-h1"):
            rest = replace(BASE, transport=transport)
            self.assertIsNone(config_problem(rest))
            self.assertIsNone(config_problem(replace(rest, scenario="server-stream")))
            self.assertIsNone(config_problem(replace(rest, compression="gzip")))
            self.assertIsNotNone(config_problem(replace(rest, scenario="client-stream")))
            self.assertIsNotNone(config_problem(replace(rest, scenario="bidi")))
            self.assertIsNotNone(config_problem(replace(rest, compression="zstd")))

    def test_compression_modes_of_each_transport(self) -> None:
        self.assertIsNone(config_problem(replace(BASE, transport="grpc", compression="gzip")))
        self.assertIsNotNone(config_problem(replace(BASE, transport="grpc", compression="zstd")))
        self.assertIsNone(config_problem(replace(BASE, transport="connect", compression="zstd")))
        problem = config_problem(replace(BASE, scenario="server-stream", compression="gzip"))
        self.assertIsNotNone(problem)

    def test_bounds(self) -> None:
        self.assertIsNotNone(config_problem(replace(BASE, concurrency=0)))
        self.assertIsNotNone(config_problem(replace(BASE, metadata_size=8193)))
        self.assertIsNotNone(config_problem(replace(BASE, duration=0.0)))
        self.assertIsNone(config_problem(replace(BASE, metadata_size=8192)))


class MeasureTest(unittest.TestCase):
    def test_counts_operations_that_end_in_the_window(self) -> None:
        clock = Clock()
        operation = FakeOperation(clock, 0.25)
        result = work(operation, start=0.5, end=1.5)
        # Operations end every 0.25 s: 0.5, 0.75, 1.0 and 1.25 are inside [0.5, 1.5), and none
        # starts at or after its end.
        self.assertEqual(len(result.latencies), 4)
        self.assertEqual(result.msgs, 4)
        self.assertEqual(operation.ran, [0.0, 0.25, 0.5, 0.75, 1.0, 1.25])

    def test_streamed_messages_count_when_they_moved(self) -> None:
        clock = Clock()
        result = work(FakeOperation(clock, 0.5, msgs=4, streamed=True), start=0.25, end=1.25)
        # Messages move every 0.125 s from 0.125: 0.25 to 1.125 are inside the window.
        self.assertEqual(result.msgs, 8)
        assert result.timeline is not None
        self.assertEqual(sum(result.timeline.msgs), 8)

    def test_failures_count_in_the_window_only(self) -> None:
        clock = Clock()
        result = work(FakeOperation(clock, 0.25, fail_from=0.75), start=0.5, end=1.0)
        self.assertEqual(len(result.latencies), 1)
        self.assertEqual(result.errors, 1)
        self.assertIsInstance(result.first_error, BenchError)

    def test_slow_operations(self) -> None:
        clock = Clock()
        result = work(FakeOperation(clock, 0.25), start=0.0, end=1.0, slow_after=0.2)
        self.assertEqual(result.slow, len(result.latencies))

    def test_timeline_buckets(self) -> None:
        timeline = Timeline(10.0, 10.3, 100)
        self.assertEqual(len(timeline.msgs), 3)
        timeline.add(10.0, 1)
        timeline.add(10.299, 2)
        timeline.add(10.3, 4)
        timeline.add(9.9, 8)
        self.assertEqual(timeline.msgs, [1, 0, 2])

    def test_percentile_is_nearest_rank(self) -> None:
        ordered = [i / 1e6 for i in range(1, 101)]
        self.assertAlmostEqual(percentile(ordered, 0.5), 50.0)
        self.assertAlmostEqual(percentile(ordered, 0.99), 99.0)
        self.assertAlmostEqual(percentile(ordered, 0.999), 100.0)
        self.assertEqual(percentile([], 0.5), 0.0)


class FakeCounter(WireCounter):
    """A counter whose counts are `counts`, each the total and the connections' local ports."""

    def __init__(self, counts: list[tuple[int, set[int]]]) -> None:
        super().__init__(set())
        self.counts: list[tuple[int, set[int]]] = counts

    @override
    def total(self) -> int | None:
        total, ports = self.counts.pop(0)
        self.sockets = frozenset(("127.0.0.1", port) for port in ports)
        return total


class WireSamplerTest(unittest.TestCase):
    def sample(self, counts: list[tuple[int, set[int]]]) -> tuple[int | None, int]:
        sampler = WireSampler(FakeCounter(counts), 1, 1.0, 2.0)
        sampler.observe(1.0)
        sampler.delivered[0] = 4
        sampler.observe(2.0)
        return sampler.sample()

    def test_the_bytes_of_the_same_connections(self) -> None:
        self.assertEqual(self.sample([(100, {1, 2}), (1100, {1, 2})]), (1000, 4))

    def test_no_bytes_when_the_connections_changed(self) -> None:
        # A connection's bytes count from when it opened, and stop counting when it closes.
        self.assertEqual(self.sample([(100, {1, 2}), (1100, {1, 3})]), (None, 4))
        self.assertEqual(self.sample([(100, {1}), (1100, {1, 2})]), (None, 4))


class SummaryTest(unittest.TestCase):
    def test_line(self) -> None:
        result = WorkerResult(latencies=[0.001, 0.002], msgs=2, slow=1)
        line = summarize(
            replace(BASE, duration=2.0, slow_us=1500),
            [result],
            (1000, 4),
            1_700_000_000_500_000,
            66.0,
        )
        self.assertEqual(line["window_start_unix_us"], 1_700_000_000_500_000)
        self.assertEqual(line["ops"], 2)
        self.assertEqual(line["ops_per_sec"], 1.0)
        self.assertEqual(line["bytes_per_sec"], 64.0)
        self.assertEqual(line["wire_bytes_per_msg"], 250.0)
        self.assertEqual(line["slow"], 1)
        self.assertEqual(line["payload_bytes"], 66.0)
        self.assertNotIn("timeline", line)

    def test_without_wire_bytes(self) -> None:
        line = summarize(BASE, [WorkerResult(latencies=[0.001], msgs=1)], (None, 1), 0, 66.0)
        self.assertNotIn("wire_bytes_per_msg", line)

    def test_starved(self) -> None:
        with self.assertRaisesRegex(BenchError, STARVED):
            _ = summarize(BASE, [WorkerResult()], (None, 0), 0, 66.0)

    def test_failed_window_is_a_result(self) -> None:
        line = summarize(BASE, [WorkerResult(errors=3)], (None, 0), 0, 66.0)
        self.assertEqual(line["errors"], 3)
        self.assertNotIn("latency_us", line)


class RestTransportTest(unittest.IsolatedAsyncioTestCase):
    async def transport(self, compression: str = "none") -> RestTransport:
        client = httpx.AsyncClient()
        self.addAsyncCleanup(client.aclose)
        config = replace(BASE, transport="rest", compression=compression, metadata_size=3)
        return RestTransport(client, config)

    async def test_requests_are_the_json_api_s(self) -> None:
        transport = await self.transport()
        request = cast(RestRequest, transport.request(Message("abc"), 5))
        self.assertEqual(request.fields, {"message": "abc", "count": 5})
        message = new_payload("structured", 256, 0).next()
        fields = cast(RestRequest, transport.request(message)).fields
        records = cast(list[dict[str, object]], fields["records"])
        self.assertEqual(len(records), len(message.records))
        self.assertEqual(records[0]["latency_ms"], message.records[0].latency_ms)
        self.assertEqual(transport.headers["bench-pad"], "xxx")
        self.assertEqual(transport.headers["accept-encoding"], "identity")
        self.assertNotIn("content-encoding", transport.headers)
        self.assertEqual(json.loads(transport.body(request)), request.fields)

    async def test_payload_bytes_is_the_protobuf_size(self) -> None:
        # The size of 64 letters in EchoRequest.message, as every other cell reports it.
        self.assertEqual(payload_bytes(await self.transport(), "repeat", 64), 66.0)
        self.assertEqual(payload_bytes(await self.transport(), "structured", 1024), 483.07)

    async def test_gzip_compresses_the_body_and_asks_for_gzip(self) -> None:
        transport = await self.transport("gzip")
        request = cast(RestRequest, transport.request(Message("x" * 1000)))
        body = transport.body(request)
        self.assertLess(len(body), 100)
        self.assertEqual(json.loads(gzip.decompress(body)), request.fields)
        self.assertEqual(transport.headers["content-encoding"], "gzip")
        self.assertEqual(transport.headers["accept-encoding"], "gzip")

    def test_responses(self) -> None:
        response = JSONResponse({"message": "ab", "index": 3, "records": [{}, {}]})
        self.assertEqual((response.message, response.index, len(response.records)), ("ab", 3, 2))
        response = JSONResponse({"message": ""})
        self.assertEqual((response.index, len(response.records)), (0, 0))


class EndpointTest(unittest.TestCase):
    def test_ipv4_mapped(self) -> None:
        self.assertEqual(endpoint(("::ffff:127.0.0.1", 80, 0, 0)), ("127.0.0.1", 80))
        self.assertEqual(endpoint(("127.0.0.1", 80)), ("127.0.0.1", 80))
        self.assertEqual(endpoint(("::1", 80, 0, 0)), ("::1", 80))


if __name__ == "__main__":
    _ = unittest.main()
