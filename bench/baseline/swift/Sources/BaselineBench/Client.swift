// The gRPC client and the scenario workers: grpc-swift 2 over its HTTP/2 transport for swift-nio
// (HTTP2ClientTransport.Posix), with its defaults except where the README says otherwise. The REST
// transports' client is in REST.swift; the unary and server-stream workers drive either.

import Foundation
import GRPCCore
import GRPCNIOTransportHTTP2
import NIOCore

typealias EchoRequest = Trevrpc_Interop_V1_EchoRequest
typealias EchoResponse = Trevrpc_Interop_V1_EchoResponse
typealias EchoClient = Trevrpc_Interop_V1_Echo.Client<HTTP2ClientTransport.Posix>

/// How long the client waits for its connection before it gives up.
let connectTimeout = Duration.seconds(10)

/// Why the bench failed at run time.
struct BenchFailure: Error, CustomStringConvertible {
    var description: String
}

/// Connects, runs the warmup and the measured window, and returns the result line. Over gRPC,
/// every worker shares one GRPCClient, whose transport keeps one HTTP/2 connection to the one
/// address; over REST, one HTTPClient (see runRESTBench).
func runBench(_ config: BenchConfig) async throws -> JSON {
    if isREST(config.transport) { return try await runRESTBench(config) }
    let counter = WireCounter()
    let transport = try makeTransport(config, counter: counter)
    return try await withGRPCClient(transport: transport) { client in
        let echo = EchoClient(wrapping: client)
        let metadata = padMetadata(config)
        try await connect(GRPCCalls(echo: echo, metadata: metadata), config)
        return try await measure(config, counter: counter) { payload in
            makeWorker(echo, config, metadata: metadata, payload: payload)
        }
    }
}

/// The host and the port of `--addr`, HOST:PORT, the host without the brackets of an IPv6 address.
func splitAddress(_ addr: String) throws -> (host: String, port: Int) {
    guard let colon = addr.lastIndex(of: ":"), let port = Int(addr[addr.index(after: colon)...]) else {
        throw BenchFailure(description: "--addr must be HOST:PORT, not \(addr)")
    }
    var host = String(addr[..<colon])
    if host.hasPrefix("[") && host.hasSuffix("]") { host = String(host.dropFirst().dropLast()) }
    return (host, port)
}

/// The transport to `--addr`: TLS trusting `--ca`, with `--server-name` as the authority, which
/// the transport also sends as the TLS server name and verifies the certificate against, as the
/// Go baseline's ServerName does. With gzip, it compresses every request and accepts compressed
/// responses; otherwise it keeps its default, no compression.
func makeTransport(_ config: BenchConfig, counter: WireCounter) throws -> HTTP2ClientTransport.Posix {
    let (host, port) = try splitAddress(config.addr)
    let target: any ResolvableTarget =
        if host.contains(":") {
            .ipv6(address: host, port: port)
        } else if host.split(separator: ".").count == 4 && host.allSatisfy({ $0.isNumber || $0 == "." }) {
            .ipv4(address: host, port: port)
        } else {
            .dns(host: host, port: port)
        }
    var transportConfig = HTTP2ClientTransport.Posix.Config.defaults
    transportConfig.http2.authority = config.serverName
    if config.compression == "gzip" {
        transportConfig.compression = .init(algorithm: .gzip, enabledAlgorithms: [.gzip])
    }
    // grpc-swift's default limit on the PING and SETTINGS frames the server sends, 200 in any 10 s,
    // closes the connection to a stock grpc-go server within a fraction of a second under load:
    // grpc-go's BDP estimation sends a PING about once a round trip while data flows. So the
    // client takes the most it allows, 65,535 a second.
    transportConfig.http2.rateLimits.controlFrames = RateLimit(
        maxCount: Int(UInt16.max), window: .seconds(1))
    transportConfig.channelDebuggingCallbacks.onCreateTCPConnection = { channel in
        counter.count(channel)
    }
    let ca = config.ca
    return try HTTP2ClientTransport.Posix(
        target: target,
        transportSecurity: .tls { tls in
            tls.trustRoots = .certificates([.file(path: ca, format: .pem)])
        },
        config: transportConfig
    )
}

/// The bench-pad metadata of --metadata-size, or none. gRPC metadata values must be printable
/// ASCII, so the pad is made of x.
func padMetadata(_ config: BenchConfig) -> Metadata {
    var metadata = Metadata()
    if config.metadataSize > 0 {
        metadata.addString(String(repeating: "x", count: config.metadataSize), forKey: padKey)
    }
    return metadata
}

/// Establishes the connection the workers will share, or over rest-h1 the first of the pool's,
/// with one empty unary call, so that connecting is never part of a measurement. Like the Go
/// baseline, says it could not connect when it fails, which run.py runs a cell again on. The call
/// gives up after connectTimeout.
func connect(_ calls: some EchoCalls, _ config: BenchConfig) async throws {
    do {
        try await withThrowingTaskGroup(of: Void.self) { group in
            group.addTask { _ = try await calls.unary(BenchMessage()) }
            group.addTask {
                try await Task.sleep(for: connectTimeout)
                throw BenchFailure(description: "timed out")
            }
            defer { group.cancelAll() }
            try await group.next()
        }
    } catch {
        throw BenchFailure(description: "could not connect to \(config.addr): \(error)")
    }
}

private enum Outcome: Sendable {
    case worker(Int, WorkerResult)
    case sampled
    case grace
}

/// Runs the workers over the warmup and the measured window and summarizes them. `makeWorker`
/// makes each worker from its payload.
func measure(
    _ config: BenchConfig, counter: WireCounter,
    makeWorker: @escaping @Sendable (_ payload: any BenchPayload) -> any BenchWorker
) async throws -> JSON {
    let start = Instant.now
    let wallNow = Date().timeIntervalSince1970
    let measureStart = start + duration(seconds: config.warmup)
    let measureEnd = measureStart + duration(seconds: config.duration)
    let wallStart = Int64(
        ((wallNow + Double(micros(measureStart - start)) / 1e6) * 1e6).rounded(.down))
    let sampler = WireSampler(counter: counter, measureStart: measureStart, measureEnd: measureEnd)

    let results = await withTaskGroup(of: Outcome.self) { group in
        for index in 0..<config.concurrency {
            group.addTask {
                let worker = makeWorker(newPayload(config.payload, size: config.size, worker: index))
                defer { worker.close() }
                let result = await runWorker(
                    worker, sampler: sampler,
                    options: WorkerOptions(config, start: measureStart, end: measureEnd))
                return .worker(index, result)
            }
        }
        // The samples of the window's boundaries, if no worker takes them first.
        group.addTask {
            try? await Task.sleep(until: measureStart, clock: .continuous)
            sampler.observe(.now)
            try? await Task.sleep(until: measureEnd, clock: .continuous)
            sampler.observe(.now)
            return .sampled
        }
        // Operations still running drainGrace after the window are cancelled.
        group.addTask {
            try? await Task.sleep(until: measureEnd + drainGrace, clock: .continuous)
            return .grace
        }
        var results = [WorkerResult?](repeating: nil, count: config.concurrency)
        var remaining = config.concurrency
        while remaining > 0, let outcome = await group.next() {
            switch outcome {
            case .worker(let index, let result):
                results[index] = result
                remaining -= 1
            case .sampled:
                break
            case .grace:
                if !Task.isCancelled { group.cancelAll() }
            }
        }
        // The grace timer, if it is still waiting.
        group.cancelAll()
        return results.compactMap { $0 }
    }
    reportErrors(results)
    return try summarize(config, results, wire: sampler.sample(), wallStart: wallStart)
}

/// The gRPC worker of the scenario. `payload` supplies its request messages, a new one for every
/// request.
func makeWorker(
    _ echo: EchoClient, _ config: BenchConfig, metadata: Metadata, payload: any BenchPayload
) -> any BenchWorker {
    switch config.scenario {
    case "client-stream":
        ClientStreamWorker(echo: echo, metadata: metadata, payload: payload, messages: config.messages)
    case "bidi": BidiWorker(echo: echo, metadata: metadata, payload: payload)
    default: makeWorker(GRPCCalls(echo: echo, metadata: metadata), config, payload: payload)
    }
}

/// The unary or server-stream worker of the scenario over `calls`.
func makeWorker(_ calls: some EchoCalls, _ config: BenchConfig, payload: any BenchPayload) -> any BenchWorker {
    if config.scenario == "server-stream" {
        ServerStreamWorker(calls: calls, payload: payload, messages: config.messages)
    } else {
        UnaryWorker(calls: calls, payload: payload)
    }
}

// The workers are classes that one task uses at a time, and that the closures of their own calls
// use while that task waits for the call, hence @unchecked Sendable.

/// One unary call of a message from the payload, whose echo must carry as many bytes and records.
final class UnaryWorker<Calls: EchoCalls>: BenchWorker, @unchecked Sendable {
    let calls: Calls
    var payload: any BenchPayload

    init(calls: Calls, payload: any BenchPayload) {
        self.calls = calls
        self.payload = payload
    }

    func run(_ moments: Moments) async throws -> Int {
        let message = payload.next()
        let response = try await calls.unary(message)
        try message.checkEcho(response)
        return 1
    }

    func close() {}
}

/// One server-streaming call asking for `messages` echoes, reading every one.
final class ServerStreamWorker<Calls: EchoCalls>: BenchWorker, @unchecked Sendable {
    let calls: Calls
    var payload: any BenchPayload
    let messages: Int

    init(calls: Calls, payload: any BenchPayload, messages: Int) {
        self.calls = calls
        self.payload = payload
        self.messages = messages
    }

    func run(_ moments: Moments) async throws -> Int {
        let message = payload.next()
        let received = try await calls.serverStream(message, count: messages) { echoed in
            try message.checkEcho(echoed)
            moments.moved()
        }
        guard received == messages else {
            throw BenchFailure(description: "received \(received) responses, want \(messages)")
        }
        return received
    }

    func close() {}
}

/// One client-streaming call of `messages` requests, whose response covers them all.
final class ClientStreamWorker: BenchWorker, @unchecked Sendable {
    let echo: EchoClient
    let metadata: Metadata
    var payload: any BenchPayload
    let messages: Int
    /// The bytes of message and the records of the running call's requests.
    private var sent = 0
    private var records = 0

    init(echo: EchoClient, metadata: Metadata, payload: any BenchPayload, messages: Int) {
        self.echo = echo
        self.metadata = metadata
        self.payload = payload
        self.messages = messages
    }

    func run(_ moments: Moments) async throws -> Int {
        (sent, records) = (0, 0)
        let response = try await echo.clientStream(metadata: metadata) { writer in
            for _ in 0..<self.messages {
                let message = self.payload.next()
                self.sent += message.text.utf8.count
                self.records += message.records.count
                try await writer.write(message.echoRequest())
                moments.moved()
            }
        }
        guard response.message.utf8.count == sent, response.records.count == records else {
            throw BenchFailure(
                description:
                    "response has \(response.message.utf8.count) bytes and \(response.records.count) records, want \(sent) and \(records)"
            )
        }
        guard response.index == messages else {
            throw BenchFailure(description: "server counted \(response.index) requests, want \(messages)")
        }
        return messages
    }

    func close() {}
}

/// One Bidi stream kept open across operations. grpc-swift 2 scopes a streaming call to the
/// closures that write its requests and read its responses, so the stream runs in a task of its
/// own, which takes the requests from one AsyncStream and hands the responses to another, as an
/// application that keeps a stream open and uses it turn by turn would.
final class BidiStream: @unchecked Sendable {
    private let requests: AsyncStream<EchoRequest>.Continuation
    private var responses: AsyncThrowingStream<EchoResponse, any Error>.AsyncIterator
    private let task: Task<Void, Never>

    init(echo: EchoClient, metadata: Metadata) {
        let (requestStream, requests) = AsyncStream.makeStream(of: EchoRequest.self)
        let (responseStream, responses) = AsyncThrowingStream.makeStream(of: EchoResponse.self)
        self.requests = requests
        self.responses = responseStream.makeAsyncIterator()
        task = Task {
            do {
                try await echo.bidi(metadata: metadata) { writer in
                    for await request in requestStream {
                        try await writer.write(request)
                    }
                } onResponse: { response in
                    for try await message in response.messages {
                        responses.yield(message)
                    }
                }
                responses.finish()
            } catch {
                responses.finish(throwing: error)
            }
        }
    }

    func send(_ request: EchoRequest) throws {
        if case .terminated = requests.yield(request) {
            throw BenchFailure(description: "the stream has ended")
        }
    }

    func receive() async throws -> EchoResponse {
        guard let response = try await responses.next() else {
            throw BenchFailure(description: "the stream ended before its echo")
        }
        return response
    }

    /// Ends the requests, after which the server ends the stream.
    func closeSend() {
        requests.finish()
    }

    func cancel() {
        requests.finish()
        task.cancel()
    }
}

/// Keeps one Bidi stream open for the whole run, opening it again only after an error.
final class BidiWorker: BenchWorker, @unchecked Sendable {
    let echo: EchoClient
    let metadata: Metadata
    var payload: any BenchPayload
    private var stream: BidiStream?
    /// The index the next echo must carry.
    private var next: UInt32 = 0

    init(echo: EchoClient, metadata: Metadata, payload: any BenchPayload) {
        self.echo = echo
        self.metadata = metadata
        self.payload = payload
        open()
    }

    private func open() {
        stream = BidiStream(echo: echo, metadata: metadata)
        next = 0
    }

    private func reset() {
        stream?.cancel()
        stream = nil
    }

    func run(_ moments: Moments) async throws -> Int {
        if stream == nil { open() }
        guard let stream else { return 0 }
        let message = payload.next()
        do {
            try stream.send(message.echoRequest())
            let response = try await stream.receive()
            try message.checkEcho(response)
            guard response.index == next else {
                throw BenchFailure(description: "echo index \(response.index), want \(next)")
            }
        } catch {
            reset()
            throw error
        }
        next += 1
        return 1
    }

    func close() {
        stream?.closeSend()
        reset()
    }
}
