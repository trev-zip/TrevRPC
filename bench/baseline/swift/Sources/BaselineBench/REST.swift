// The REST transports (see README.md): the Go baseline's JSON API, POST /json/unary and POST
// /json/server-stream, called with AsyncHTTPClient and Codable, over HTTP/2 (rest) or HTTP/1.1
// (rest-h1).

import AsyncHTTPClient
import CZlib
import Foundation
import NIOCore
import NIOHTTP1
import NIOSSL

/// The JSON API's routes.
let jsonUnaryPath = "/json/unary"
let jsonServerStreamPath = "/json/server-stream"

/// Runs the bench over one HTTPClient, which every worker shares, and shuts it down.
func runRESTBench(_ config: BenchConfig) async throws -> JSON {
    let counter = WireCounter(seesWholeConnections: false)
    let (client, calls) = try makeREST(config, counter: counter)
    do {
        try await connect(calls, config)
        let result = try await measure(config, counter: counter) { payload in
            makeWorker(calls, config, payload: payload)
        }
        try await client.shutdown()
        return result
    } catch {
        try? await client.shutdown()
        throw error
    }
}

/// The HTTPClient of the transport, with AsyncHTTPClient's defaults except that:
///
/// - it trusts `--ca` and connects to `--addr` for `--server-name`, which it sends as the TLS server
///   name and verifies the certificate against, as the Go baseline's ServerName does;
/// - rest-h1 speaks HTTP/1.1 only, with a pool of at most --concurrency connections, one a worker,
///   rather than its default of 8; rest negotiates HTTP/2 with ALPN, over which AsyncHTTPClient
///   multiplexes every call on one connection;
/// - it does not retry a connection that fails, so that one the server refuses fails at once rather
///   than once the connect timeout has passed;
/// - a connection it closes does not wait for the server's close_notify;
/// - with gzip it decompresses the responses, as without it it asks for none;
/// - the handler that counts the wire bytes is added to every connection.
func makeREST(_ config: BenchConfig, counter: WireCounter) throws -> (HTTPClient, RESTCalls) {
    let (host, port) = try splitAddress(config.addr)
    var tls = TLSConfiguration.makeClientConfiguration()
    tls.trustRoots = .file(config.ca)
    // A connection closes once its close_notify is sent, as Go's client closes one, rather than
    // after waiting up to 5 seconds for the server's, which a server still writing a stream does
    // not send: a rest-h1 connection whose stream a worker stopped reading would otherwise hold
    // its place in the pool that long.
    tls.shutdownTimeout = .zero
    var configuration = HTTPClient.Configuration(tlsConfiguration: tls)
    if host != config.serverName { configuration.dnsOverride = [config.serverName: host] }
    configuration.connectionPool.retryConnectionEstablishment = false
    let protocolMajor: Int
    if config.transport == restH1Transport {
        configuration.httpVersion = .http1Only
        configuration.connectionPool.concurrentHTTP1ConnectionsPerHostSoftLimit = config.concurrency
        protocolMajor = 1
    } else {
        protocolMajor = 2
    }
    let gzip = config.compression == "gzip"
    if gzip { configuration.decompression = .enabled(limit: .none) }
    configuration.http1_1ConnectionDebugInitializer = { counter.count($0) }
    configuration.http2ConnectionDebugInitializer = { counter.count($0) }
    let client = HTTPClient(eventLoopGroup: HTTPClient.defaultEventLoopGroup, configuration: configuration)

    let authority = config.serverName.contains(":") ? "[\(config.serverName)]" : config.serverName
    var headers = HTTPHeaders([("content-type", "application/json")])
    if gzip { headers.add(contentsOf: [("content-encoding", "gzip"), ("accept-encoding", "gzip")]) }
    if config.metadataSize > 0 { headers.add(name: padKey, value: String(repeating: "x", count: config.metadataSize)) }
    let calls = RESTCalls(
        client: client, base: "https://\(authority):\(port)", headers: headers, gzip: gzip,
        protocolMajor: protocolMajor)
    return (client, calls)
}

/// The Echo calls over the JSON API, with encoding/json's counterpart, Codable, in each direction,
/// as a REST client's own types are.
struct RESTCalls: EchoCalls {
    let client: HTTPClient
    /// The scheme and authority of every request's URL.
    let base: String
    /// Every request's headers: its content type and encoding, and the bench-pad header.
    let headers: HTTPHeaders
    /// Whether request bodies are gzipped.
    let gzip: Bool
    /// The HTTP version every response must come over, so that a cell never measures another one
    /// than its transport says.
    let protocolMajor: Int

    func unary(_ message: BenchMessage) async throws -> RESTResponse {
        let response = try await post(jsonUnaryPath, message, count: 0)
        let body = try await response.body.collect(upTo: Int.max)
        return try JSONDecoder().decode(RESTResponse.self, from: Data(body.readableBytesView))
    }

    /// Reads the newline-delimited responses as each arrives. A call that `onResponse` ends by
    /// throwing leaves its response body unread; once the body is released, AsyncHTTPClient cancels
    /// the request, which resets its HTTP/2 stream or closes its HTTP/1.1 connection.
    func serverStream(
        _ message: BenchMessage, count: Int, onResponse: @escaping @Sendable (RESTResponse) throws -> Void
    ) async throws -> Int {
        let response = try await post(jsonServerStreamPath, message, count: count)
        let decoder = JSONDecoder()
        var received = 0
        var pending = ByteBuffer()
        for try await var chunk in response.body {
            pending.writeBuffer(&chunk)
            while let newline = pending.readableBytesView.firstIndex(of: UInt8(ascii: "\n")) {
                let line = pending.readSlice(length: newline - pending.readerIndex)!
                pending.moveReaderIndex(forwardBy: 1)
                try onResponse(decoder.decode(RESTResponse.self, from: Data(line.readableBytesView)))
                received += 1
            }
            pending.discardReadBytes()
        }
        guard pending.readableBytes == 0 else {
            throw BenchFailure(description: "the stream ended inside a line")
        }
        return received
    }

    /// Posts `message`'s request, asking for `count` echoes, and returns the response once its head
    /// has arrived, after checking its status and HTTP version.
    private func post(_ path: String, _ message: BenchMessage, count: Int) async throws -> HTTPClientResponse {
        var request = HTTPClientRequest(url: base + path)
        request.method = .POST
        request.headers = headers
        var body = try JSONEncoder().encode(RESTRequest(message, count: count))
        if gzip { body = try gzipped(body) }
        request.body = .bytes(ByteBuffer(bytes: body))
        let response = try await client.execute(request, deadline: .distantFuture)
        guard response.version.major == protocolMajor else {
            throw BenchFailure(description: "response came over \(response.version), want HTTP/\(protocolMajor)")
        }
        guard response.status == .ok else {
            throw BenchFailure(description: "\(path) answered \(response.status)")
        }
        return response
    }
}

/// An EchoRequest as the JSON API spells it: the message, the count of a server stream's echoes,
/// and the structured payload's records, the latter two left out when empty.
struct RESTRequest: Encodable {
    var message: String
    var count: UInt32?
    var records: [RESTRecord]?

    init(_ message: BenchMessage, count: Int) {
        self.message = message.text
        self.count = count > 0 ? UInt32(count) : nil
        self.records = message.records.isEmpty ? nil : message.records.map(RESTRecord.init)
    }
}

/// An EchoResponse as the JSON API spells it.
struct RESTResponse: Codable, EchoedMessage, Sendable {
    var message: String
    var index: UInt32
    var records: [RESTRecord]

    init(message: String, index: UInt32, records: [RESTRecord] = []) {
        self.message = message
        self.index = index
        self.records = records
    }

    init(from decoder: any Decoder) throws {
        let container = try decoder.container(keyedBy: CodingKeys.self)
        message = try container.decode(String.self, forKey: .message)
        index = try container.decodeIfPresent(UInt32.self, forKey: .index) ?? 0
        records = try container.decodeIfPresent([RESTRecord].self, forKey: .records) ?? []
    }

    var echoedBytes: Int { message.utf8.count }
    var echoedRecords: Int { records.count }
}

/// A LogRecord as the JSON API spells it, with the keys of a line of the records payload.
struct RESTRecord: Codable, Equatable, Sendable {
    var ts: UInt64
    var service: String
    var region: String
    var method: String
    var route: String
    var status: UInt32
    var latencyMs: UInt32
    var trace: String
    var user: UInt32

    enum CodingKeys: String, CodingKey {
        case ts, service, region, method, route, status, trace, user
        case latencyMs = "latency_ms"
    }

    init(_ record: LogRecord) {
        ts = record.ts
        service = record.service
        region = record.region
        method = record.method
        route = record.route
        status = record.status
        latencyMs = record.latencyMs
        trace = record.trace
        user = record.user
    }
}

/// `data` gzipped with zlib at its default level, as Go's gzip.Writer and the other clients
/// compress the request bodies.
func gzipped(_ data: Data) throws -> Data {
    var stream = z_stream()
    // 15 bits of window, plus 16 for a gzip header and trailer.
    guard
        deflateInit2_(
            &stream, Z_DEFAULT_COMPRESSION, Z_DEFLATED, 15 + 16, 8, Z_DEFAULT_STRATEGY, ZLIB_VERSION,
            Int32(MemoryLayout<z_stream>.size)) == Z_OK
    else { throw BenchFailure(description: "gzip: deflateInit2 failed") }
    defer { deflateEnd(&stream) }
    var input = [UInt8](data)
    var output = [UInt8](repeating: 0, count: Int(deflateBound(&stream, UInt(input.count))))
    let status = input.withUnsafeMutableBufferPointer { input in
        output.withUnsafeMutableBufferPointer { output in
            stream.next_in = input.baseAddress
            stream.avail_in = UInt32(input.count)
            stream.next_out = output.baseAddress
            stream.avail_out = UInt32(output.count)
            return deflate(&stream, Z_FINISH)
        }
    }
    guard status == Z_STREAM_END else { throw BenchFailure(description: "gzip: deflate returned \(status)") }
    return Data(output[..<Int(stream.total_out)])
}
