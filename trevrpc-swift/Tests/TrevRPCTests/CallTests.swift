// Calls against the test server, over QUIC and QMux over TLS.

import Foundation
import SwiftProtobuf
import Synchronization
import TestSupport
import Testing

@testable import TrevRPC

@Suite(.timeLimit(.minutes(1))) struct CallTests {
    static let transports: [TransportPolicy] = [.quic, .tcp]

    let server: TestServer

    init() throws {
        server = try TestServer()
    }

    // MARK: Unary

    @Test(arguments: transports) func aUnaryCallEchoes(_ transport: TransportPolicy) async throws {
        let channel = try server.channel(transport)
        #expect(try await channel.unary(Echo.unary, text("hello")) == text("hello"))
        let options = CallOptions(metadata: Metadata(strings: ["Suffix": "!"]))
        #expect(try await channel.unary(Echo.unary, text("hello"), options: options) == text("hello!"))
        // An empty message has no bytes.
        #expect(try await channel.unary(Echo.unary, text("")) == text(""))
        #expect(channel.transport == (transport == .quic ? .quic : .qmux))
    }

    @Test func aFailureHasTheServersStatus() async throws {
        let channel = try server.channel()
        let error = await failure { try await channel.unary(Echo.unary, text("fail:5:missing")) }
        #expect(error?.code == .notFound)
        #expect(error?.message == "missing")
        #expect(error?.metadata == Metadata(strings: ["t": "2"]))
        #expect(error?.details.map(\.type) == ["google.rpc.RetryInfo"])
        #expect(error?.retryDelay == .milliseconds(1500))
        #expect(error?.description == "NOT_FOUND: missing")
    }

    @Test func aUnaryCallReportsItsHeadersAndTrailers() async throws {
        let channel = try server.channel()
        let reported = Mutex<[Metadata]>([])
        let options = CallOptions(
            onResponseHeaders: { headers in reported.withLock { $0.append(headers) } },
            onResponseMetadata: { trailers in reported.withLock { $0.append(trailers) } })
        _ = try await channel.unary(Echo.unary, text("headers"), options: options)
        #expect(reported.withLock { $0 } == [Metadata(strings: ["h": "1"]), Metadata(strings: ["t": "2"])])
    }

    @Test func aResponseThatDoesNotDecodeIsInternal() async throws {
        let channel = try server.channel()
        let error = await failure { try await channel.unary(Echo.undecodable, text("a")) }
        #expect(error?.code == .internal)
        #expect(error?.message.hasPrefix("failed to decode response message") == true)
    }

    @Test(arguments: transports) func cancellingTheTaskCancelsAUnaryCall(_ transport: TransportPolicy) async throws {
        let channel = try server.channel(transport)
        try await channel.connect()
        let call = Task { try await channel.unary(Echo.unary, text("hang")) }
        while try await server.seen().calls["Unary"] == nil {}
        call.cancel()
        #expect(await failure { try await call.value }?.code == .cancelled)
        try await server.sawCancelled("Unary")
        // The channel goes on.
        #expect(try await channel.unary(Echo.unary, text("a")) == text("a"))
    }

    /// Connected first, so that a call that did start would reach the server at once.
    @Test(arguments: transports) func aCancelledTaskMakesNoCall(_ transport: TransportPolicy) async throws {
        let channel = try server.channel(transport)
        try await channel.connect()
        for _ in 0..<100 {
            let unary = Task {
                withUnsafeCurrentTask { $0?.cancel() }
                return try await channel.unary(Echo.unary, text("cancelled"))
            }
            #expect(await failure { try await unary.value } == RPCError(.cancelled, "call cancelled"))
            let stream = Task {
                withUnsafeCurrentTask { $0?.cancel() }
                return try await channel.serverStream(Echo.serverStream, text("1")).status()
            }
            #expect(await failure { try await stream.value } == RPCError(.cancelled, "call cancelled"))
        }
        // The server sees this one after those before it.
        #expect(try await channel.unary(Echo.unary, text("a")) == text("a"))
        #expect(try await server.seen().calls == ["Unary": 1])
    }

    /// The runtime hands out no headers of a unary call that failed.
    @Test func aFailedUnaryCallReportsNoHeaders() async throws {
        let channel = try server.channel()
        let reported = Mutex(0)
        let options = CallOptions(
            onResponseHeaders: { _ in reported.withLock { $0 += 1 } },
            onResponseMetadata: { _ in reported.withLock { $0 += 1 } })
        let error = await failure { try await channel.unary(Echo.unary, text("fail:5:missing"), options: options) }
        #expect(error?.metadata == Metadata(strings: ["t": "2"]))
        #expect(reported.withLock { $0 } == 0)
    }

    @Test(arguments: transports) func aDeadlineEndsACall(_ transport: TransportPolicy) async throws {
        let channel = try server.channel(transport)
        let options = CallOptions(timeout: .milliseconds(50))
        let unary = await failure {
            try await channel.unary(Echo.unary, text("hang"), options: options)
        }
        #expect(unary?.code == .deadlineExceeded)
        let bidi = channel.bidiStream(Echo.bidi, options: options)
        #expect(await failure { try await bidi.receive() }?.code == .deadlineExceeded)
    }

    @Test func optionsThatCannotWorkFailTheCall() async throws {
        let channel = try server.channel(.quic, ChannelOptions(maxFrameSize: 1000))
        let options = [
            CallOptions(timeout: .seconds(-1)),
            CallOptions(timeout: .seconds(Int64.max)),
            CallOptions(metadata: ["trevrpc-a": []]),
            CallOptions(maxFrameSize: 1001),
            CallOptions(maxFrameSize: 0),
            CallOptions(maxResponseMessages: -1),
            CallOptions(maxResponseStreamBodySize: -1),
            CallOptions(streamIdleTimeout: .zero),
            CallOptions(streamIdleTimeout: .seconds(Int64.max)),
        ]
        for options in options {
            let unary = await failure {
                try await channel.unary(Echo.unary, text("a"), options: options)
            }
            #expect(unary?.code == .invalidArgument, "\(options)")
            let stream = channel.bidiStream(Echo.bidi, options: options)
            #expect(await failure { try await stream.receive() }?.code == .invalidArgument)
            #expect(await failure { try await stream.send(text("a")) }?.code == .invalidArgument)
            await stream.closeSend()
        }
        let wrong = await failure { try await channel.unary(Echo.bidi, text("a")) }
        #expect(wrong?.code == .invalidArgument)
        #expect(channel.transport == nil, "a call that cannot work connects")
    }

    @Test func aRequestLargerThanAFrameIsNotSent() async throws {
        let channel = try server.channel()
        let large = text(String(repeating: "x", count: 100))
        let options = CallOptions(maxFrameSize: 100)
        let unary = await failure {
            try await channel.unary(Echo.unary, large, options: options)
        }
        #expect(unary == RPCError(.resourceExhausted, "request message of 102 bytes exceeds the 100-byte limit"))
        // A streaming call goes on without it.
        let call = channel.bidiStream(Echo.bidi, options: options)
        #expect(await failure { try await call.send(large) }?.code == .resourceExhausted)
        try await call.send(text("a"))
        #expect(try await call.receive() == text("a"))
    }

    @Test(arguments: transports) func manyCallsRunAtOnce(_ transport: TransportPolicy) async throws {
        let channel = try server.channel(transport)
        try await withThrowingTaskGroup(of: Void.self) { group in
            for worker in 0..<32 {
                group.addTask {
                    for index in 0..<50 {
                        let message = text("\(worker) \(index)")
                        #expect(try await channel.unary(Echo.unary, message) == message)
                    }
                    let call = channel.bidiStream(Echo.bidi)
                    for index in 0..<50 {
                        let message = text("\(worker) \(index)")
                        try await call.send(message)
                        #expect(try await call.receive() == message)
                    }
                    await call.closeSend()
                    #expect(try await call.receive() == nil)
                }
            }
            try await group.waitForAll()
        }
    }

    // MARK: Server streaming

    @Test(arguments: transports) func aServerStreamArrivesInOrder(_ transport: TransportPolicy) async throws {
        let channel = try server.channel(transport)
        let call = channel.serverStream(Echo.serverStream, text("5000"))
        #expect(try await all(call) == (0..<5000).map(String.init))
        // It stays ended.
        #expect(try await call.receive() == nil)
        #expect(try await call.status() == Status())
        #expect(try await call.headers() == [:])
    }

    @Test func aStreamFailsAfterItsResponses() async throws {
        let channel = try server.channel()
        let call = channel.serverStream(Echo.serverStream, text("fail"))
        #expect(try await call.receive() == text("0"))
        #expect(try await call.receive() == text("1"))
        for _ in 0..<2 {
            let error = await failure { try await call.receive() }
            #expect(error == RPCError(.aborted, "stopped"))
        }
        #expect(await failure { try await call.status() }?.code == .aborted)
    }

    @Test(arguments: transports) func aStreamHasAtMostSoManyMessages(_ transport: TransportPolicy) async throws {
        let channel = try server.channel(transport)
        let most = CallOptions(maxResponseMessages: 3)
        #expect(try await all(channel.serverStream(Echo.serverStream, text("3"), options: most)) == ["0", "1", "2"])
        let call = channel.serverStream(
            Echo.serverStream, text("flood"), options: CallOptions(maxResponseMessages: 2))
        for _ in 0..<2 { #expect(try await call.receive() != nil) }
        for _ in 0..<2 {
            #expect(
                await failure { try await call.receive() }
                    == RPCError(.resourceExhausted, "response stream exceeded maximum of 2 messages"))
        }
        try await server.sawCancelled("ServerStream")
    }

    @Test(arguments: transports) func aStreamHasAtMostSoManyBytes(_ transport: TransportPolicy) async throws {
        let channel = try server.channel(transport)
        let limit = 2 * (try text(String(repeating: "x", count: 64 * 1024)).serializedData().count)
        let call = channel.serverStream(
            Echo.serverStream, text("flood"), options: CallOptions(maxResponseStreamBodySize: limit))
        for _ in 0..<2 { #expect(try await call.receive() != nil) }
        #expect(
            await failure { try await call.receive() }
                == RPCError(.resourceExhausted, "response stream exceeded maximum body size of \(limit) bytes"))
        try await server.sawCancelled("ServerStream")
    }

    @Test(arguments: transports) func aQuietStreamTimesOut(_ transport: TransportPolicy) async throws {
        let channel = try server.channel(transport)
        let call = channel.bidiStream(Echo.bidi, options: CallOptions(streamIdleTimeout: .milliseconds(200)))
        #expect(
            await failure { try await call.receive() } == RPCError(.unavailable, "response stream idle timeout"))
        try await server.sawCancelled("Bidi")
    }

    @Test func waitingForTheStatusCountsAsIdleTime() async throws {
        let channel = try server.channel()
        let call = channel.bidiStream(Echo.bidi, options: CallOptions(streamIdleTimeout: .milliseconds(200)))
        #expect(
            await failure { try await call.status() } == RPCError(.unavailable, "response stream idle timeout"))
    }

    @Test func theCallbacksDoNotCountAsIdleTime() async throws {
        let channel = try server.channel()
        let reported = Mutex(0)
        let call = channel.clientStream(
            Echo.clientStream,
            options: CallOptions(
                streamIdleTimeout: .milliseconds(200),
                onResponseHeaders: { _ in reported.withLock { $0 += 1 } },
                onResponseMetadata: { _ in reported.withLock { $0 += 1 } }))
        try await call.send(text("a"))
        // Longer than the timeout, in which the caller waits for nothing.
        try await Task.sleep(for: .seconds(1))
        #expect(reported.withLock { $0 } == 0)
        // A call that ended would refuse it.
        try await call.send(text("b"))
    }

    @Test func messagesThatDoNotComeOnTheCallsStreamCount() async throws {
        let channel = try server.channel()
        for method in [Echo.droppable, Echo.unreliable] {
            let call = channel.bidiStream(method, options: CallOptions(maxResponseMessages: 2))
            for value in ["a", "b", "c"] { try await call.send(text(value)) }
            #expect(await failure { try await all(call) }?.code == .resourceExhausted)
        }
    }

    @Test func aUnaryCallHasNoLimitsOnStreams() async throws {
        let options = CallOptions(maxResponseMessages: 0, maxResponseStreamBodySize: 0)
        #expect(try await server.channel().unary(Echo.unary, text("a"), options: options) == text("a"))
    }

    @Test(arguments: transports) func droppingACallCancelsIt(_ transport: TransportPolicy) async throws {
        let channel = try server.channel(transport)
        do {
            let call = channel.serverStream(Echo.serverStream, text("flood"))
            #expect(try await call.receive()?.value.count == 64 * 1024)
        }
        try await server.sawCancelled("ServerStream")
    }

    @Test func aCancelledTaskGetsNoResponse() async throws {
        let channel = try server.channel()
        let call = channel.serverStream(Echo.serverStream, text("flood"))
        #expect(try await call.receive() != nil)
        let receiving = Task {
            // More responses are there already.
            withUnsafeCurrentTask { $0?.cancel() }
            return try await call.receive()
        }
        #expect(await failure { try await receiving.value }?.code == .cancelled)
        try await server.sawCancelled("ServerStream")
        #expect(await failure { try await call.receive() }?.code == .cancelled)
    }

    @Test func cancellingAWaitingReceiveCancelsTheCall() async throws {
        let channel = try server.channel()
        let call = channel.bidiStream(Echo.bidi)
        try await call.send(text("a"))
        #expect(try await call.receive() == text("a"))
        let receiving = Task { try await call.receive() }
        receiving.cancel()
        #expect(await failure { try await receiving.value }?.code == .cancelled)
        try await server.sawCancelled("Bidi")
    }

    @Test func aFinishedCallKeepsItsResponses() async throws {
        let channel = try server.channel()
        let call = channel.serverStream(Echo.serverStream, text("3"))
        _ = try await call.status()
        call.cancel()
        #expect(try await all(call) == ["0", "1", "2"])
    }

    @Test func aTimedCallSaysWhenItsResponsesArrived() async throws {
        let channel = try server.channel()
        let started = ContinuousClock.now
        let call = channel.serverStream(
            Echo.serverStream, text("3"), options: CallOptions(messageTiming: true))
        var last = started
        var count = 0
        for try await (message, timing) in call.timed() {
            let timing = try #require(timing)
            #expect(message == text("\(count)"))
            #expect(timing.firstByteAt >= last && timing.lastByteAt >= timing.firstByteAt)
            // A tag, a length and one digit, after the frame's type and length.
            #expect(timing.wireSize == 5)
            last = timing.firstByteAt
            count += 1
        }
        #expect(count == 3 && last <= .now)
        let untimed = channel.serverStream(Echo.serverStream, text("1"))
        let first = try #require(try await untimed.receiveTimed())
        #expect(first.timing == nil)
    }

    /// A request takes time to check and encode, which its responses' times must not lose.
    @Test func theTimesOfACallWithASlowRequestAreRight() async throws {
        let wait = Duration.milliseconds(50)
        let slow = RejectingValidator { _ in { _, _ in usleep(UInt32(wait / .microseconds(1))) } }
        let channel = try server.channel(.quic, ChannelOptions(validator: slow))
        let started = ContinuousClock.now
        let call = channel.serverStream(Echo.serverStream, text("1"), options: CallOptions(messageTiming: true))
        let timing = try #require(try await call.receiveTimed()?.timing)
        #expect(timing.firstByteAt >= started + wait && timing.lastByteAt <= .now)
    }

    // MARK: Client streaming

    @Test(arguments: transports) func aClientStreamGetsOneResponse(_ transport: TransportPolicy) async throws {
        let channel = try server.channel(transport)
        let call = channel.clientStream(Echo.clientStream)
        for message in ["a", "b", "c"] { try await call.send(text(message)) }
        #expect(try await call.closeAndReceive() == text("abc"))
        // Its messages are gone, but not how it ended.
        #expect(try await call.status() == Status())
    }

    @Test func aClientStreamThatTheServerEndsFailsItsSends() async throws {
        let channel = try server.channel()
        let call = channel.clientStream(Echo.clientStream)
        let error = await failure {
            try await call.send(text("fail:9:stop"))
            while true { try await call.send(text("a")) }
        }
        #expect(error?.code == .failedPrecondition && error?.message == "stop")
        #expect(await failure { try await call.closeAndReceive() }?.message == "stop")
    }

    // MARK: Bidirectional

    @Test(arguments: transports) func aBidiCallEndsWithItsTrailers(_ transport: TransportPolicy) async throws {
        let channel = try server.channel(transport)
        let reported = Mutex<[Metadata]>([])
        let call = channel.bidiStream(
            Echo.bidi,
            options: CallOptions(
                metadata: Metadata(strings: ["headers": "1"]),
                onResponseHeaders: { headers in reported.withLock { $0.append(headers) } },
                onResponseMetadata: { trailers in reported.withLock { $0.append(trailers) } }))
        #expect(try await call.headers() == Metadata(strings: ["h": "1"]))
        for message in ["a", "b"] {
            try await call.send(text(message))
            #expect(try await call.receive() == text(message))
        }
        await call.closeSend()
        #expect(try await call.receive() == nil)
        #expect(try await call.status().metadata.number("received") == 2)
        let all = reported.withLock { $0 }
        #expect(all.count == 2 && all.first == Metadata(strings: ["h": "1"]) && all.last?.number("received") == 2)
    }

    @Test func requestsEndOnce() async throws {
        let channel = try server.channel()
        let call = channel.bidiStream(Echo.bidi)
        await call.closeSend()
        await call.closeSend()
        let error = await failure { try await call.send(text("late")) }
        #expect(error?.code == .failedPrecondition || error?.code == .cancelled)
        #expect(try await call.receive() == nil)
    }

    /// A server that reads nothing fills the call's room, so sends wait. Of two tasks that send at
    /// once, one is refused, and cancelling the other one cancels the call.
    @Test(arguments: transports) func aSendWaitsForRoom(_ transport: TransportPolicy) async throws {
        let channel = try server.channel(transport)
        let call = channel.bidiStream(Echo.bidi, options: CallOptions(metadata: ["stall": []]))
        let large = text(String(repeating: "x", count: 1 << 20))
        let sent = Mutex(0)
        let errors = try await withThrowingTaskGroup(of: RPCError?.self) { group in
            for _ in 0..<2 {
                group.addTask {
                    await failure {
                        while true {
                            try await call.send(large)
                            sent.withLock { $0 += 1 }
                        }
                    }
                }
            }
            let refused = try await group.next()
            // Until a send waits although the server's window, of a frame of 16 MiB, is used up, so that
            // no room can come.
            try await until { sent.withLock { $0 } >= 16 && call.core.isSending }
            group.cancelAll()
            return [refused, try await group.next()]
        }
        #expect(errors.map { $0??.code } == [.failedPrecondition, .cancelled])
        #expect(sent.withLock { $0 } < 64, "nothing holds the sends back")
        try await server.sawCancelled("Bidi")
    }

    /// Requests end after the send that `closeSend` overlaps.
    @Test func closingTheRequestsWaitsForASend() async throws {
        let channel = try server.channel()
        // Not connected yet, so the send waits for the call to open.
        let call = channel.bidiStream(Echo.bidi)
        async let sent = failure { try await call.send(text("a")) }
        async let closed: Void = call.closeSend()
        let failed = await sent
        await closed
        // The two run in either order.
        #expect(failed == nil || failed?.code == .failedPrecondition)
        #expect(try await all(call) == (failed == nil ? ["a"] : []))
    }

    @Test(arguments: transports) func messagesTravelAsTheirMethodSays(_ transport: TransportPolicy) async throws {
        let channel = try server.channel(transport)
        for (method, carrier) in [(Echo.droppable, "streams"), (Echo.unreliable, "datagrams")] {
            let call = channel.bidiStream(method)
            // The server's answer says that it takes them.
            try await call.send(text("first"))
            #expect(try await call.receive() == text("first"))
            for index in 1...3 {
                try await call.send(text("\(index)"), options: MessageOptions(group: UInt64(index), urgency: 1))
                #expect(try await call.receive() == text("\(index)"))
            }
            await call.closeSend()
            #expect(try await call.receive() == nil)
            let trailers = try await call.status().metadata
            #expect(trailers.number("received") == 4)
            #expect(try #require(trailers.number(carrier)) >= (transport == .quic ? 3 : 0))
        }
        #expect((channel.datagramsReceived > 0) == (transport == .quic))
    }

    /// Groups that a supersede dropped stay dropped, and those from its group on are sent.
    @Test func aSupersededGroupIsNotSent() async throws {
        let channel = try server.channel()
        let call = channel.bidiStream(Echo.droppable)
        try await call.send(text("first"), options: MessageOptions(group: 2))
        #expect(try await call.receive() == text("first"))
        call.supersedeRequests(.beforeGroup(2))
        try await call.send(text("stale"), options: MessageOptions(group: 1))
        try await call.send(text("fresh"), options: MessageOptions(group: 2))
        #expect(try await call.receive() == text("fresh"))
        await call.closeSend()
        #expect(try await call.receive() == nil)
        #expect(try await call.status().metadata.number("received") == 2)
    }

    @Test func aStreamCompressesUnlessItsTypeIsRedacted() async throws {
        let channel = try server.channel()
        let message = text(String(repeating: "compress me ", count: 100))
        for (method, compresses) in [(Echo.compressed, true), (Echo.redacted, false)] {
            let call = channel.bidiStream(method)
            for _ in 0..<10 {
                try await call.send(message)
                #expect(try await call.receive() == message)
            }
            await call.closeSend()
            #expect(try await call.receive() == nil)
            let count = try #require(try await call.status().metadata.number("compressed"))
            #expect((count > 0) == compresses, "\(count)")
        }
    }

    @Test(arguments: transports) func aPriorityReachesTheServerAndChanges(_ transport: TransportPolicy) async throws {
        let channel = try server.channel(transport)
        let call = channel.serverStream(
            Echo.prioritized, text("1"), options: CallOptions(priorityUpdates: true))
        #expect(try await call.receive() == text("0"))
        // The method's default.
        #expect(try await server.nextPriority() == "5 false")
        call.setPriority(Priority(urgency: 1, incremental: true))
        #expect(try await server.nextPriority() == "1 true")
        call.setPriority(Priority(urgency: 100))
        #expect(try await server.nextPriority() == "7 false")
    }
}
