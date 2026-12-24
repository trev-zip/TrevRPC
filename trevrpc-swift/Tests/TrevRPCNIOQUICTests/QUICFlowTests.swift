// The QUIC transport's datagrams and unidirectional streams, against the test server.

import Dispatch
import NIOCore
import NIOPosix
import NIOQUIC
import NIOQUICHelpers
import Synchronization
import TestSupport
import Testing

@testable import TrevRPC
@testable import TrevRPCNIOQUIC

/// Records what a connection delivers to its flows.
final class RecordingReceiver: FlowReceiver {
    struct State {
        var datagrams: [[UInt8]] = []
        var streams: [any ClientStream] = []
        var closed: String?
        var waiters: [CheckedContinuation<Void, Never>] = []
    }

    private let state = Mutex(State())

    private func changed(_ body: (inout State) -> Void) {
        let waiters = state.withLock { state in
            body(&state)
            defer { state.waiters = [] }
            return state.waiters
        }
        for waiter in waiters { waiter.resume() }
    }

    func wait<T: Sendable>(_ ready: @escaping @Sendable (State) -> T?) async -> T {
        while true {
            var result: T?
            await withCheckedContinuation { (continuation: CheckedContinuation<Void, Never>) in
                let now = state.withLock { state -> Bool in
                    result = ready(state)
                    if result != nil { return true }
                    state.waiters.append(continuation)
                    return false
                }
                if now { continuation.resume() }
            }
            if let result { return result }
        }
    }

    func receiveDatagram(_ datagram: [UInt8]) { changed { $0.datagrams.append(datagram) } }
    func receiveStream(_ stream: any ClientStream) { changed { $0.streams.append(stream) } }
    func connectionClosed(_ reason: String) { changed { $0.closed = reason } }

    func datagram() async -> [UInt8] { await wait { $0.datagrams.first } }
    func stream() async -> any ClientStream { await wait { $0.streams.first } }
    func closed() async -> String { await wait { $0.closed } }
}

/// Collects the datagrams the test server's connection reads.
final class ServerDatagrams: ChannelInboundHandler, Sendable {
    typealias InboundIn = ByteBuffer
    private let collected = RecordingReceiver()

    func channelRead(context: ChannelHandlerContext, data: NIOAny) {
        let buffer = unwrapInboundIn(data)
        collected.receiveDatagram(Array(buffer.readableBytesView))
    }

    /// The datagrams read so far, once there are `count`.
    func first(_ count: Int) async -> [[UInt8]] {
        await collected.wait { $0.datagrams.count >= count ? $0.datagrams : nil }
    }
}

/// Counts the datagrams a connection reads each time its event loop polls.
final class PollCounter: ChannelInboundHandler, Sendable {
    typealias InboundIn = ByteBuffer
    private let counts = Mutex((total: 0, poll: 0, most: 0))
    private let expected: Int
    private let read = Latch()

    init(expected: Int) {
        self.expected = expected
    }

    func channelRead(context: ChannelHandlerContext, data: NIOAny) {
        let total = counts.withLock { counts in
            counts.total += 1
            counts.poll += 1
            counts.most = max(counts.most, counts.poll)
            return counts.total
        }
        if total == expected { read.open() }
    }

    func channelReadComplete(context: ChannelHandlerContext) {
        counts.withLock { $0.poll = 0 }
    }

    /// The most datagrams one poll read, once the connection read all that the test expects.
    func most() async -> Int {
        await read.wait()
        return counts.withLock { $0.most }
    }
}

/// Pauses that end when a test says so.
final class ManualPauses: Sendable {
    private struct State {
        var resume: (@Sendable () -> Void)?
        var began = Latch()
    }

    private let state = Mutex(State())

    /// The `pause` of a `LoopBursts`.
    func pause(_ eventLoop: any EventLoop, _ resume: @escaping @Sendable () -> Void) {
        state.withLock {
            $0.resume = resume
            $0.began.open()
        }
    }

    /// Waits for a pause to begin, and returns what ends it, which must run on the event loop.
    func next() async -> @Sendable () -> Void {
        await state.withLock { $0.began }.wait()
        return state.withLock { state in
            defer { state = State() }
            return state.resume!
        }
    }
}

@Suite(.timeLimit(.minutes(1)))
struct QUICFlowTests {
    let certificates: TestCertificates

    init() throws {
        certificates = try TestCertificates()
    }

    func connect(
        _ server: TestServer, on group: MultiThreadedEventLoopGroup = .singletonMultiThreadedEventLoopGroup
    ) async throws -> QUICClientConnection {
        let dialer = QUICDialer(
            serverName: "localhost", trustRootsPath: certificates.ca, eventLoopGroup: group)
        let connection = try await dialer.connect(
            to: DialTarget(host: "127.0.0.1", port: server.port, maxFrameSize: 4 << 20))
        return try #require(connection as? QUICClientConnection)
    }

    func serverConnection(_ server: TestServer) throws -> QUICStreamConnection<ServerConsumer> {
        try #require(server.side.connection.withLock { $0 })
    }

    @Test func datagramsGoBothWays() async throws {
        let server = try await TestServer(certificates: certificates)
        defer { server.channel.close(promise: nil) }
        let connection = try await connect(server)
        defer { connection.close() }
        let receiver = RecordingReceiver()
        connection.setReceiver(receiver)
        let peer = try serverConnection(server)
        let collected = ServerDatagrams()
        try await peer.eventLoop.submit {
            try peer.channel.pipeline.syncOperations.addHandler(collected)
        }.get()

        let size = connection.maxDatagramSize
        #expect(size == maxDatagramPayload)
        let sent = await connection.sendDatagram([1, 2, 3])
        #expect(sent)
        let received = await collected.first(1)
        #expect(received == [[1, 2, 3]])

        try await peer.channel.writeAndFlush(ByteBuffer(bytes: [4, 5])).get()
        let datagram = await receiver.datagram()
        #expect(datagram == [4, 5])
    }

    /// Sends `count` datagrams, each its index, while the event loop is busy, so that all are queued
    /// before the first batch. Returns what became of each, in the order the stack took them.
    func queue(
        _ count: Int, on sends: DatagramSends, _ eventLoop: any EventLoop
    ) async -> AsyncStream<(any Error)?> {
        let blocked = Latch()
        let busy = DispatchSemaphore(value: 0)
        eventLoop.execute {
            blocked.open()
            busy.wait()
        }
        await blocked.wait()
        let (results, continuation) = AsyncStream.makeStream(of: (any Error)?.self)
        for index in 0..<count {
            sends.send(ByteBuffer(bytes: [UInt8(index)])) { continuation.yield($0) }
        }
        busy.signal()
        return results
    }

    @Test func datagramsQueuedTogetherGoOutInOneHop() async throws {
        let server = try await TestServer(certificates: certificates)
        defer { server.channel.close(promise: nil) }
        let connection = try await connect(server)
        defer { connection.close() }
        let peer = try serverConnection(server)
        let collected = ServerDatagrams()
        try await peer.eventLoop.submit {
            try peer.channel.pipeline.syncOperations.addHandler(collected)
        }.get()

        let sends = DatagramSends(channel: connection.connection.channel)
        for await error in await queue(10, on: sends, connection.connection.eventLoop).prefix(10) {
            #expect(error == nil)
        }
        let hops = sends.hopsRun
        #expect(hops == 1)
        let received = await collected.first(10)
        #expect(Set(received) == Set((0..<10).map { [UInt8($0)] }))
    }

    @Test func aBurstOfDatagramsLetsTheConnectionReadBeforeTheRest() async throws {
        let server = try await TestServer(certificates: certificates)
        defer { server.channel.close(promise: nil) }
        let connection = try await connect(server)
        defer { connection.close() }
        let receiver = RecordingReceiver()
        connection.setReceiver(receiver)
        let peer = try serverConnection(server)
        let collected = ServerDatagrams()
        try await peer.eventLoop.submit {
            try peer.channel.pipeline.syncOperations.addHandler(collected)
        }.get()

        let eventLoop = connection.connection.eventLoop
        let pauses = ManualPauses()
        let sends = DatagramSends(
            channel: connection.connection.channel, bursts: LoopBursts(limit: 4, pause: pauses.pause))
        let results = await queue(10, on: sends, eventLoop)
        // The burst went out, the rest waits, and meanwhile the connection reads.
        var resume = await pauses.next()
        let burst = await collected.first(4)
        #expect(burst.count == 4)
        try await peer.channel.writeAndFlush(ByteBuffer(bytes: [99])).get()
        let datagram = await receiver.datagram()
        #expect(datagram == [99])
        #expect(sends.hopsRun == 1)

        // Each pause that ends lets another burst go.
        eventLoop.execute(resume)
        resume = await pauses.next()
        #expect(sends.hopsRun == 2)
        eventLoop.execute(resume)
        for await error in results.prefix(10) {
            #expect(error == nil)
        }
        #expect(sends.hopsRun == 3)
        let received = await collected.first(10)
        #expect(Set(received) == Set((0..<10).map { [UInt8($0)] }))
    }

    /// A burst brings back many packets, and one poll reads them all rather than NIO's default of 4.
    @Test func onePollReadsWhatABurstBringsBack() async throws {
        let server = try await TestServer(certificates: certificates)
        defer { server.channel.close(promise: nil) }
        // An event loop of its own, so that the server's runs while the connection's is busy.
        let group = MultiThreadedEventLoopGroup(numberOfThreads: 1)
        do {
            let connection = try await connect(server, on: group)
            let peer = try serverConnection(server)
            let polls = PollCounter(expected: 64)
            let eventLoop = connection.connection.eventLoop
            try await eventLoop.submit {
                try connection.connection.channel.pipeline.syncOperations.addHandler(polls, position: .first)
            }.get()
            let blocked = Latch()
            let busy = DispatchSemaphore(value: 0)
            eventLoop.execute {
                blocked.open()
                busy.wait()
            }
            await blocked.wait()
            // Each goes out in a packet of its own, and waits in the connection's socket.
            for index in 0..<64 {
                try await peer.channel.writeAndFlush(ByteBuffer(bytes: [UInt8(index)])).get()
            }
            busy.signal()
            let most = await polls.most()
            #expect(most == 64)
            connection.close()
            try await connection.closed.get()
        }
        try await group.shutdownGracefully()
    }

    /// What the connections of an event loop never run out of.
    enum Endless: CaseIterable {
        case datagrams, streamOperations, both

        var datagrams: Bool { self != .streamOperations }
        var streamOperations: Bool { self != .datagrams }
    }

    /// Connections that share an event loop and always have work queued on it still read their
    /// sockets.
    @Test(arguments: [1, 2, 4], Endless.allCases)
    func connectionsThatNeverRunOutOfWorkStillRead(count: Int, endless: Endless) async throws {
        let server = try await TestServer(certificates: certificates)
        defer { server.channel.close(promise: nil) }
        // The connections have an event loop of their own, so that the server's runs meanwhile.
        let group = MultiThreadedEventLoopGroup(numberOfThreads: 1)
        var connections: [(client: QUICClientConnection, peer: QUICStreamConnection<ServerConsumer>)] = []
        for _ in 0..<count {
            let client = try await connect(server, on: group)
            connections.append((client, try serverConnection(server)))
        }
        let stopped = Atomic(false)
        var streams: [QUICClientStream] = []
        // What starts the work, once every connection has its stream.
        var spinning: [() -> Void] = []
        // Every datagram the stack takes has another follow it, so the queues never run dry.
        @Sendable func resend(_ sends: DatagramSends) {
            sends.send(ByteBuffer(bytes: [0])) { _ in
                if !stopped.load(ordering: .relaxed) { resend(sends) }
            }
        }
        for (client, _) in connections {
            if endless.streamOperations {
                let stream = try #require(try await client.openStream() as? QUICClientStream)
                let handle = try #require(stream.handle)
                let ops = client.ops
                // Every read the stream does has another follow it.
                stream.observeReads { [weak stream] _, _ in
                    guard let stream, !stopped.load(ordering: .relaxed) else { return }
                    ops.run(.read, on: stream, handle: handle)
                }
                streams.append(stream)
                spinning.append { ops.run(.read, on: stream, handle: handle) }
            }
            if endless.datagrams {
                spinning.append { for _ in 0..<(2 * loopBurst) { resend(client.datagrams) } }
            }
        }
        for start in spinning { start() }
        for (client, peer) in connections {
            let receiver = RecordingReceiver()
            client.setReceiver(receiver)
            try await peer.channel.writeAndFlush(ByteBuffer(bytes: [99])).get()
            let datagram = await receiver.datagram()
            #expect(datagram == [99])
        }
        stopped.store(true, ordering: .relaxed)
        for (client, _) in connections {
            client.close()
            try await client.closed.get()
        }
        // A connection closes its channel as it goes, too, which needs the event loop.
        spinning = []
        streams = []
        connections = []
        try await group.shutdownGracefully()
    }

    @Test func aServerThatAcceptsNoDatagramsGetsNone() async throws {
        let server = try await TestServer(certificates: certificates, datagrams: false)
        defer { server.channel.close(promise: nil) }
        let connection = try await connect(server)
        defer { connection.close() }
        let sent = await connection.sendDatagram([1])
        #expect(!sent)
        let size = connection.maxDatagramSize
        #expect(size == 0)
    }

    @Test func aUnidirectionalStreamCarriesItsDataAndEnd() async throws {
        let server = try await TestServer(certificates: certificates)
        defer { server.channel.close(promise: nil) }
        try await server.side.startReading()
        let connection = try await connect(server)
        defer { connection.close() }
        let stream = try await connection.openUnidirectionalStream(priority: nil)
        try await stream.write([0, 1, 0, 1, 7], end: true)
        // The stack took the end first, so a reset now leaves the stream as it is: the server may
        // already have read it all.
        stream.resetSend(code: 1)
        await server.side.wait { $0.first?.fin == true }
        // Once the stack closed the stream, no reset can still arrive on it.
        await server.side.wait { $0.first?.closed == true }
        let received = server.side.streams.first
        #expect(received?.bytes == [0, 1, 0, 1, 7])
        #expect(received?.resetCode == nil)
    }

    @Test func aStreamTheServerOpensReachesTheReceiver() async throws {
        let server = try await TestServer(certificates: certificates)
        defer { server.channel.close(promise: nil) }
        let connection = try await connect(server)
        let receiver = RecordingReceiver()
        connection.setReceiver(receiver)
        let peer = try serverConnection(server)
        _ = try await peer.withStreams { streams -> Bool in
            let handle = try streams.open(.serverInitiatedUnidirectional, state: ())
            _ = streams.withStream(handle: handle) { stream, _ in
                stream.write(ByteBuffer(bytes: [0, 1, 0, 1, 9]))
            }
            return true
        }.get()
        let stream = await receiver.stream()
        var bytes: [UInt8] = []
        while let chunk = try await stream.read() {
            bytes += chunk
        }
        #expect(bytes == [0, 1, 0, 1, 9])
        connection.close()
        let reason = await receiver.closed()
        #expect(reason == "connection closed")
    }
}
