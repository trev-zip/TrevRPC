// Channels against the test server: how they connect, reconnect, close and resume sessions.

import SwiftProtobuf
import TestSupport
import Testing

@testable import TrevRPC

@Suite(.timeLimit(.minutes(1))) struct ChannelTests {
    let server: TestServer

    init() throws {
        server = try TestServer()
    }

    /// A channel to the discard port, on which nothing answers QUIC. Its attempt to connect goes on for
    /// far longer than a busy machine takes to end it. It trusts the test server, as one that trusts
    /// the system's roots fails at once where there are none, as in the Nix sandbox.
    private func unansweredChannel() throws -> Channel {
        try Channel(
            address: "127.0.0.1:9",
            options: ChannelOptions(
                transport: .quic, serverName: "localhost", trustRoots: server.certificate, connectTimeout: .seconds(30))
        )
    }

    @Test func aChannelConnectsAtItsFirstCall() async throws {
        let channel = try server.channel(.auto)
        #expect(channel.transport == nil && channel.connectionStats() == nil && channel.datagramsReceived == 0)
        #expect(try await channel.unary(Echo.unary, text("a")) == text("a"))
        #expect(channel.transport == .quic)
        try await channel.connect()
    }

    @Test func aChannelFallsBackToTCP() async throws {
        // Nothing answers QUIC on the discard port.
        let channel = try Channel(
            address: "127.0.0.1:9",
            options: ChannelOptions(
                serverName: "localhost", trustRoots: server.certificate, tcpAddress: "localhost:\(server.tcpPort)"))
        #expect(try await channel.unary(Echo.unary, text("a")) == text("a"))
        #expect(channel.transport == .qmux)
    }

    @Test func aChannelSendsWithTheCongestionControllerItsOptionsName() async throws {
        // BBRv3's window grows with every acknowledgement, those of the handshake included, and that
        // of Cubic, the default, only once the connection uses about half of it.
        var windows: [Int] = []
        for options in [ChannelOptions(), ChannelOptions(congestionControl: .bbr3)] {
            let channel = try server.channel(.quic, options)
            #expect(try await channel.unary(Echo.unary, text("a")) == text("a"))
            windows.append(try #require(channel.connectionStats()?.congestionWindow))
        }
        #expect(windows[0] < windows[1])
    }

    @Test func aChannelOnBBR3SendsAndReceives() async throws {
        let channel = try server.channel(.quic, ChannelOptions(congestionControl: .bbr3))
        let request = text(String(repeating: "x", count: 1 << 20))
        #expect(try await channel.unary(Echo.unary, request) == request)
    }

    @Test(arguments: CallTests.transports)
    func aChannelReconnectsAfterItsServerRestarts(_ transport: TransportPolicy) async throws {
        let channel = try server.channel(transport)
        #expect(try await channel.unary(Echo.unary, text("a")) == text("a"))
        let running = channel.bidiStream(Echo.bidi)
        try await running.send(text("b"))
        #expect(try await running.receive() == text("b"))
        try await server.command("stop")
        #expect(await failure { try await running.receive() } != nil)
        try await server.command("start")
        // A call may still find the connection that ended.
        while true {
            let error = await failure {
                try await channel.unary(Echo.unary, text("c"))
            }
            guard let error else { break }
            #expect(error.code == .unavailable, "\(error)")
            try await Task.sleep(for: .milliseconds(10))
        }
    }

    /// Each call tries the server again after an attempt that failed.
    @Test func aChannelThatCouldNotConnectTriesAgain() async throws {
        try await server.command("stop")
        let channel = try server.channel(.tcp)
        for _ in 0..<2 {
            let error = await failure { try await channel.unary(Echo.unary, text("a")) }
            #expect(error?.code == .unavailable, "\(String(describing: error))")
        }
        #expect(await failure { try await channel.connect() }?.code == .unavailable)
        try await server.command("start")
        #expect(try await channel.unary(Echo.unary, text("a")) == text("a"))
    }

    /// The deadline of a call bounds the connection it waits for, and leaves the attempt to others.
    @Test func aDeadlineBoundsTheWaitForAConnection() async throws {
        let channel = try unansweredChannel()
        async let connecting = failure { try await channel.connect() }
        let error = await failure {
            try await channel.unary(Echo.unary, text("a"), options: CallOptions(timeout: .milliseconds(20)))
        }
        // A call that waited for the whole attempt would end as unavailable.
        #expect(error?.code == .deadlineExceeded, "\(String(describing: error))")
        // Only closing the channel ends the attempt.
        channel.close()
        let ended = await connecting
        #expect(ended?.code == .cancelled, "\(String(describing: ended))")
    }

    @Test func aCertificateFromNobodyTrustedIsRefused() async throws {
        let strangers = try TestServer()
        for roots in [strangers.certificate, nil] {
            var options = ChannelOptions(transport: .quic, serverName: "localhost", trustRoots: roots)
            options.connectTimeout = .seconds(5)
            let channel = try Channel(address: "127.0.0.1:\(server.quicPort)", options: options)
            let error = await failure { try await channel.connect() }
            #expect(error?.code == .unavailable, "\(String(describing: error))")
        }
        let channel = try server.channel(.quic, ChannelOptions(trustRoots: Array("not PEM".utf8)))
        #expect(await failure { try await channel.connect() }?.code == .invalidArgument)
    }

    @Test func optionsThatCannotWorkAreRefused() {
        for address in ["localhost", "localhost:0", "localhost:65536", "::1:443", ":443"] {
            #expect(throws: RPCError.self, "\(address)") { try Channel(address: address) }
        }
        #expect(throws: Never.self) { try Channel(address: "[::1]:443") }
        #expect(throws: RPCError.self) { try Channel(address: "a:1", options: ChannelOptions(tcpAddress: "a")) }
        #expect(throws: RPCError.self) { try Channel(address: "a:1", options: ChannelOptions(maxFrameSize: 0)) }
        #expect(throws: RPCError.self) {
            try Channel(address: "a:1", options: ChannelOptions(connectionMetadata: ["trevrpc-a": []]))
        }
    }

    @Test func closingAChannelCancelsItsCalls() async throws {
        let channel = try server.channel()
        let call = channel.bidiStream(Echo.bidi)
        try await call.send(text("a"))
        #expect(try await call.receive() == text("a"))
        async let receiving = failure { try await call.receive() }
        channel.close()
        #expect(await receiving?.code == .cancelled)
        let later = await failure { try await channel.unary(Echo.unary, text("a")) }
        #expect(later == RPCError(.cancelled, "channel closed"))
        #expect(await failure { try await channel.connect() }?.code == .cancelled)
        channel.close()
    }

    /// Nobody receives, so the call has stopped reading when the channel closes.
    @Test(arguments: CallTests.transports)
    func closingAChannelEndsACallWithUnreadResponses(_ transport: TransportPolicy) async throws {
        let channel = try server.channel(transport)
        let call = channel.serverStream(Echo.serverStream, text("flood"))
        #expect(try await call.receive() != nil)
        try await until { call.core.isPaused }
        channel.close()
        #expect(await failure { try await call.status() } == RPCError(.cancelled, "channel closed"))
    }

    @Test func closingAChannelEndsItsConnectionAttempt() async throws {
        let channel = try unansweredChannel()
        async let connecting = failure { try await channel.connect() }
        async let call = failure { try await channel.unary(Echo.unary, text("a")) }
        channel.close()
        #expect(await connecting?.code == .cancelled)
        #expect(await call?.code == .cancelled)
    }

    /// A streaming call keeps the channel that it runs on open, and nothing else does.
    @Test func aCallKeepsItsChannel() async throws {
        weak var released: Channel?
        do {
            let call: BidiStreamingCall<Text, Text>
            do {
                let channel = try server.channel()
                released = channel
                call = channel.bidiStream(Echo.bidi)
            }
            try await call.send(text("a"))
            #expect(try await call.receive() == text("a"))
            #expect(released != nil)
        }
        try await until { released == nil }
        try await server.sawCancelled("Bidi")
    }

    @Test(arguments: CallTests.transports)
    func connectionMetadataJoinsEveryCall(_ transport: TransportPolicy) async throws {
        let options = ChannelOptions(connectionMetadata: Metadata(strings: ["suffix": "!"]))
        let channel = try server.channel(transport, options)
        // Replaced before the channel connects, and after.
        #expect(try await channel.unary(Echo.unary, text("a")) == text("a!"))
        try channel.setConnectionMetadata(Metadata(strings: ["suffix": "?"]))
        #expect(try await channel.unary(Echo.unary, text("a")) == text("a?"))
        try channel.setConnectionMetadata([:])
        #expect(try await channel.unary(Echo.unary, text("a")) == text("a"))
        #expect(throws: RPCError.self) { try channel.setConnectionMetadata(["trevrpc-a": []]) }

        let early = try server.channel(transport, options)
        try early.setConnectionMetadata(Metadata(strings: ["suffix": "+"]))
        #expect(try await early.unary(Echo.unary, text("a")) == text("a+"))
    }

    @Test(arguments: CallTests.transports)
    func aChannelReadsTheStatsOfItsConnection(_ transport: TransportPolicy) async throws {
        let channel = try server.channel(transport)
        _ = try await channel.unary(Echo.unary, text("a"))
        let stats = try #require(channel.connectionStats())
        #expect(stats.transport == channel.transport)
        #expect(try #require(stats.smoothedRTT) > .zero)
        #expect(try #require(stats.congestionWindow) > 0)
        #expect(try #require(stats.bytesSent) > 0)
        #expect(try #require(stats.packetsSent) > 0)
        #expect(stats.bytesLost != nil && stats.packetsLost != nil)
        #expect(stats.rttVariation != nil)
        #if canImport(Darwin)
            #expect(stats.latestRTT != nil)
            #expect((stats.minRTT != nil) == (transport == .quic))
        #else
            #expect((stats.latestRTT != nil) == (transport == .quic))
            #expect(stats.minRTT != nil)
        #endif
    }

    @Test func aSessionResumesOnAnotherChannel() async throws {
        let options = ChannelOptions(earlyData: true)
        let first = try server.channel(.quic, options)
        #expect(first.session == nil)
        #expect(try await first.unary(Echo.early, text("")) == text("late"))
        let session = try await first.waitForSession()
        #expect(session.serverName == "localhost")
        first.close()

        var resuming = options
        resuming.session = session
        #expect(throws: RPCError.self) { try Channel(address: "example.com:1", options: resuming) }
        // On loopback the handshake may complete before the call goes out; the interop relay checks
        // that calls do go early.
        let second = try server.channel(.quic, resuming)
        #expect(["early", "late"].contains(try await second.unary(Echo.early, text("")).value))
    }

    @Test func waitingForASessionEnds() async throws {
        let channel = try server.channel()
        let cancelled = Task { try await channel.waitForSession() }
        let closed = Task { try await channel.waitForSession() }
        cancelled.cancel()
        #expect(await failure { try await cancelled.value }?.code == .cancelled)
        channel.close()
        #expect(
            await failure { try await closed.value } == RPCError(.cancelled, "channel closed"))
    }
}
