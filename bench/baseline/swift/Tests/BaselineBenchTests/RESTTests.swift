// The REST transports' flags, JSON bodies, gzip and wire counting.

import CZlib
import Foundation
import NIOCore
import NIOEmbedded
import Testing

@testable import BaselineBench

@Test(arguments: [
    (["--transport", "rest", "--scenario", "bidi"], "--transport rest does not run the bidi scenario"),
    (
        ["--transport", "rest-h1", "--scenario", "client-stream"],
        "--transport rest-h1 does not run the client-stream scenario"
    ),
    (
        ["--transport", "rest", "--scenario", "unary", "--compression", "zstd"],
        "--compression must be one of none, gzip"
    ),
    (["--transport", "http3", "--scenario", "unary"], "speaks grpc, rest, rest-h1"),
])
func refusesWhatRESTDoesNotRun(_ flags: [String], _ message: String) {
    #expect {
        try BenchConfig.parse(["--addr", "127.0.0.1:1", "--ca", "ca.pem"] + flags)
    } throws: { error in
        String(describing: error).contains(message)
    }
}

@Test(arguments: [restTransport, restH1Transport])
func restRunsUnaryAndServerStream(_ transport: String) throws {
    for scenario in restScenarios {
        let config = try BenchConfig.parse([
            "--addr", "127.0.0.1:1", "--ca", "ca.pem", "--transport", transport, "--scenario", scenario,
        ])
        #expect(config.transport == transport)
        #expect(isREST(config.transport))
    }
    #expect(!isREST("grpc"))
}

/// The JSON object a request encodes to.
func encoded(_ request: RESTRequest) throws -> [String: Any] {
    let object = try JSONSerialization.jsonObject(with: JSONEncoder().encode(request))
    return try #require(object as? [String: Any])
}

@Test func aRequestLeavesOutAZeroCountAndNoRecords() throws {
    let unary = try encoded(RESTRequest(BenchMessage(text: "xyz"), count: 0))
    #expect(unary.count == 1)
    #expect(unary["message"] as? String == "xyz")
    let stream = try encoded(RESTRequest(BenchMessage(text: "xyz"), count: 7))
    #expect(stream.count == 2)
    #expect(stream["count"] as? Int == 7)
}

@Test func aStructuredRequestCarriesItsRecordsWithTheRecordsPayloadsKeys() throws {
    var payload = newPayload("structured", size: 1024, worker: 0)
    let message = payload.next()
    let request = try encoded(RESTRequest(message, count: 0))
    let records = try #require(request["records"] as? [[String: Any]])
    #expect(records.count == message.records.count)
    let first = message.records[0]
    #expect(
        Set(records[0].keys)
            == ["ts", "service", "region", "method", "route", "status", "latency_ms", "trace", "user"])
    #expect(records[0]["latency_ms"] as? Int == Int(first.latencyMs))
    #expect(records[0]["trace"] as? String == first.trace)
    #expect(records[0]["ts"] as? Int == Int(first.ts))
}

@Test func aResponseDecodesAndChecksAsAnEcho() throws {
    let plain = try JSONDecoder().decode(RESTResponse.self, from: Data(#"{"message":"abc","index":3}"#.utf8))
    #expect(plain.index == 3)
    #expect(plain.records.isEmpty)
    try BenchMessage(text: "xyz").checkEcho(plain)
    #expect(throws: BenchFailure.self) { try BenchMessage(text: "ab").checkEcho(plain) }

    var payload = newPayload("structured", size: 256, worker: 0)
    let message = payload.next()
    // The server echoes the request's records under the same keys.
    let request = try JSONEncoder().encode(RESTRequest(message, count: 0))
    let echo = try JSONDecoder().decode(RESTResponse.self, from: request)
    #expect(echo.index == 0)
    #expect(echo.records == message.records.map(RESTRecord.init))
    try message.checkEcho(echo)
}

/// `data` gunzipped with zlib.
func gunzipped(_ data: Data) throws -> Data {
    var stream = z_stream()
    #expect(inflateInit2_(&stream, 15 + 16, ZLIB_VERSION, Int32(MemoryLayout<z_stream>.size)) == Z_OK)
    defer { inflateEnd(&stream) }
    var input = [UInt8](data)
    var output = [UInt8](repeating: 0, count: 1 << 20)
    let status = input.withUnsafeMutableBufferPointer { input in
        output.withUnsafeMutableBufferPointer { output in
            stream.next_in = input.baseAddress
            stream.avail_in = UInt32(input.count)
            stream.next_out = output.baseAddress
            stream.avail_out = UInt32(output.count)
            return inflate(&stream, Z_FINISH)
        }
    }
    #expect(status == Z_STREAM_END)
    return Data(output[..<Int(stream.total_out)])
}

@Test(arguments: [0, 1, 64, 4096])
func gzipRoundTrips(_ size: Int) throws {
    var payload = newPayload("records", size: size, worker: 0)
    let body = try JSONEncoder().encode(RESTRequest(payload.next(), count: 0))
    let compressed = try gzipped(body)
    // A gzip member, which Go's gzip.Reader takes.
    #expect(compressed.prefix(2) == Data([0x1f, 0x8b]))
    #expect(try gunzipped(compressed) == body)
    if size >= 1024 { #expect(compressed.count < body.count / 2) }
}

/// Adds `counter` to `channel`, running the embedded event loop if the test is not on it.
func count(_ counter: WireCounter, _ channel: EmbeddedChannel) throws {
    let added = counter.count(channel)
    channel.embeddedEventLoop.run()
    try added.wait()
}

@Test func theCounterCountsWhatPassesTheConnectionsItIsAddedTo() throws {
    let counter = WireCounter(seesWholeConnections: false)
    let channel = EmbeddedChannel()
    try count(counter, channel)
    #expect(counter.connections == 1)
    try channel.writeInbound(ByteBuffer(repeating: 0, count: 100))
    try channel.writeOutbound(IOData.byteBuffer(ByteBuffer(repeating: 0, count: 30)))
    #expect(counter.total() == 130)
    _ = try channel.finish()
}

@Test(arguments: [true, false])
func aConnectionOpenedInTheWindowLeavesItsBytesUnknownUnlessTheCounterSawItsStart(_ whole: Bool)
    throws
{
    let counter = WireCounter(seesWholeConnections: whole)
    let start = Instant.now
    let end = start + .seconds(1)
    let sampler = WireSampler(counter: counter, measureStart: start, measureEnd: end)
    sampler.observe(start)
    let channel = EmbeddedChannel()
    try count(counter, channel)
    try channel.writeInbound(ByteBuffer(repeating: 0, count: 100))
    sampler.deliver(2)
    sampler.observe(end)
    if whole {
        #expect(sampler.sample() == WireSample(bytes: 100, msgs: 2))
    } else {
        #expect(sampler.sample() == nil)
    }
    _ = try channel.finish()
}
