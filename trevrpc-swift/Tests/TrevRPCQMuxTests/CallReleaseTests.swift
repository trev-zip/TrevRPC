// Calls over a QMux session whose server a test plays: a call that ends early lets go of its stream
// and of everything it holds, whatever the server does.

import NIOCore
import NIOEmbedded
import Synchronization
import TestSupport
import Testing

@testable import TrevRPC
@testable import TrevRPCQMux

/// Hands out one connection that is already up.
private struct ConnectedDialer: Dialer {
    let connection: any ClientConnection

    func connect(to target: DialTarget) async throws -> any ClientConnection { connection }
}

@Suite(.timeLimit(.minutes(1)))
struct CallReleaseTests {
    /// How a call ends before its server answers.
    enum Ending: CaseIterable {
        case cancelled, deadline
    }

    @Test(arguments: Ending.allCases)
    func aCallThatEndsEarlyIsReleasedWithoutAWordFromTheServer(ending: Ending) async throws {
        let peer = try await Peer.make()
        try await peer.handshake(server)
        let deadline = Latch()
        var options = TrevRPC.ChannelOptions()
        options.deadlineSleep = { _ in await deadline.wait() }
        let connection = QMuxConnection(channel: peer.channel, session: peer.session)
        let channel = try TrevRPC.Channel(
            address: "localhost:1", dialer: ConnectedDialer(connection: connection), options: options)
        defer { channel.close() }

        weak var core: CallCore?
        do {
            // What `serverStream` makes for a request that encodes to nothing.
            let call = CallCore(
                channel: channel, path: "/test.Echo/ServerStream", traits: CompressionTraits(kind: .serverStreaming),
                options: CallOptions(timeout: ending == .deadline ? .seconds(60) : nil), defaultPriority: nil,
                first: [])
            core = call
            _ = try await peer.receive(until: FrameCode.stream | FrameCode.length | FrameCode.fin)
            // The task that reads the responses waits for the first of them.
            try await until {
                (call.state.withLock { $0.stream } as? QMuxClientStream)?.isReading == true
            }
            switch ending {
            case .cancelled: call.cancel()
            case .deadline: deadline.open()
            }
            let error = await #expect(throws: RPCError.self) { _ = try await call.receive() }
            #expect(error?.code == (ending == .cancelled ? .cancelled : .deadlineExceeded))
        }
        // The task holds the call for as long as it reads, so the call goes once its read ended.
        try await until { core == nil }
        let stop = try #require(try await peer.receive(until: FrameCode.stopSending).last)
        #expect(stop.code == 1)
    }
}
