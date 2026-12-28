// The request validation hook: what a channel with a validator sends, and how it fails the calls
// whose requests it rejects.

import Dispatch
import Foundation
import SwiftProtobuf
import Synchronization
import TestSupport
import Testing

@testable import TrevRPC

/// Rejects `Text` requests whose value is "bad", counting what it is asked.
final class RejectingValidator: RequestValidator {
    /// How many times the channel asked for each type's function.
    let asked = Mutex<[String: Int]>([:])
    /// What each type answers: a function that rejects "bad", none, or a thrown error.
    let answer: @Sendable (RequestType) throws(RPCError) -> ValidateFunc?

    init(answer: @escaping @Sendable (RequestType) throws(RPCError) -> ValidateFunc? = { _ in rejectBad }) {
        self.answer = answer
    }

    func validateFunc(for request: RequestType) throws(RPCError) -> ValidateFunc? {
        asked.withLock { $0[request.name, default: 0] += 1 }
        return try answer(request)
    }
}

/// Rejects a `Text` of "bad" with INVALID_ARGUMENT, checking that the encoding is the message's.
let rejectBad: ValidateFunc = { message, encoded throws(RPCError) in
    guard let message = message as? Text, (try? message.serializedBytes()) == encoded else {
        throw RPCError(.internal, "the encoding is not the message's")
    }
    if message.value == "bad" {
        throw RPCError(.invalidArgument, "bad request", details: [StatusDetail(type: "test.Bad", value: [1])])
    }
}

let badRequest = RPCError(.invalidArgument, "bad request", details: [StatusDetail(type: "test.Bad", value: [1])])

@Suite(.timeLimit(.minutes(1))) struct RequestValidatorTests {
    let server: TestServer

    init() throws {
        server = try TestServer()
    }

    @Test func aRejectedRequestFailsTheCallWithoutSendingIt() async throws {
        let validator = RejectingValidator()
        let channel = try server.channel(.quic, ChannelOptions(validator: validator))
        #expect(await failure { try await channel.unary(Echo.unary, text("bad")) } == badRequest)
        let stream = channel.serverStream(Echo.serverStream, text("bad"))
        #expect(await failure { try await stream.receive() } == badRequest)
        #expect(channel.transport == nil)
        #expect(try await channel.unary(Echo.unary, text("good")) == text("good"))
        #expect(try await server.seen().calls == ["Unary": 1])
        #expect(validator.asked.withLock { $0 } == [Text.protoMessageName: 1])
    }

    @Test func aRejectedStreamedRequestIsNotSentAndTheCallGoesOn() async throws {
        let channel = try server.channel(.quic, ChannelOptions(validator: RejectingValidator()))
        let upload = channel.clientStream(Echo.clientStream)
        try await upload.send(text("a"))
        #expect(await failure { try await upload.send(text("bad")) } == badRequest)
        try await upload.send(text("b"))
        #expect(try await upload.closeAndReceive() == text("ab"))
        let bidi = channel.bidiStream(Echo.bidi)
        #expect(await failure { try await bidi.send(text("bad")) } == badRequest)
        try await bidi.send(text("a"))
        #expect(try await bidi.receive() == text("a"))
    }

    @Test func aTypeTheValidatorCannotCheckFailsEveryCallAndIsAskedOnce() async throws {
        let validator = RejectingValidator { _ throws(RPCError) in throw RPCError(.internal, "no rules") }
        let channel = try server.channel(.quic, ChannelOptions(validator: validator))
        for _ in 0..<2 {
            let error = await failure { try await channel.unary(Echo.unary, text("good")) }
            #expect(error == RPCError(.internal, "no rules"))
        }
        let call = channel.clientStream(Echo.clientStream)
        #expect(
            await failure { try await call.send(text("good")) } == RPCError(.internal, "no rules"))
        #expect(validator.asked.withLock { $0 } == [Text.protoMessageName: 1])
    }

    @Test func aTypeWithoutAFunctionIsNotCheckedAndIsAskedOnce() async throws {
        let validator = RejectingValidator { _ throws(RPCError) in nil }
        let channel = try server.channel(.quic, ChannelOptions(validator: validator))
        for _ in 0..<2 {
            #expect(try await channel.unary(Echo.unary, text("bad")) == text("bad"))
        }
        #expect(validator.asked.withLock { $0 } == [Text.protoMessageName: 1])
    }

    @Test func racingFirstCallsShareTheFirstFunctionStored() {
        // Both first calls ask the validator, which answers each with a function of its own only
        // once both are inside it, so that both compute one before either is stored.
        let barrier = Barrier(parties: 2)
        let answers = Mutex(0)
        let used = Mutex<[Int]>([])
        let validator = RejectingValidator { _ throws(RPCError) in
            let id = answers.withLock { count in
                count += 1
                return count
            }
            #expect(barrier.arrive(timeout: 10), "the other first call never asked the validator")
            return { _, _ throws(RPCError) in used.withLock { $0.append(id) } }
        }
        let checker = MessageValidator(validator)
        onThreads(2) { _ in
            #expect(throws: Never.self) { try checker.validate(text("a"), for: Echo.unary) }
        }
        try? checker.validate(text("b"), for: Echo.unary)
        #expect(validator.asked.withLock { $0 } == [Text.protoMessageName: 2])
        let ids = used.withLock { $0 }
        #expect(ids.count == 3)
        #expect(Set(ids).count == 1, "the calls used different functions: \(ids)")
    }

    @Test func theValidatorGetsTheMethodsDescriptorSet() async throws {
        let descriptors = DescriptorSet([1, 2, 3])
        let method = MethodDescriptor<Text, Text>(path: "/test.Echo/Unary", kind: .unary, descriptorSet: descriptors)
        let seen = Mutex<[DescriptorSet?]>([])
        let validator = RejectingValidator { request throws(RPCError) in
            seen.withLock { $0.append(request.descriptorSet) }
            #expect(ObjectIdentifier(request.messageType) == ObjectIdentifier(Text.self))
            return rejectBad
        }
        let checker = MessageValidator(validator)
        try checker.validate(text("good"), for: method)
        #expect(
            throws: RPCError(.invalidArgument, "bad request", details: [StatusDetail(type: "test.Bad", value: [1])])
        ) {
            try checker.validate(text("bad"), for: method)
        }
        #expect(seen.withLock { $0.map { $0 === descriptors } } == [true])
    }

    @Test func theBarrierReleasesItsPartiesOnlyOnceAllArrived() {
        // Each party waits for the other, so this also checks that onThreads runs them at once.
        let barrier = Barrier(parties: 2)
        let released = Mutex(0)
        onThreads(2) { _ in
            if barrier.arrive(timeout: 10) { released.withLock { $0 += 1 } }
        }
        #expect(released.withLock { $0 } == 2)
        #expect(!Barrier(parties: 2).arrive(timeout: 0.01))
    }

    @Test func descriptorSetsDecodeStandardBase64() {
        #expect(DescriptorSet(base64: "").bytes == [])
        #expect(DescriptorSet(base64: "AA==").bytes == [0])
        #expect(DescriptorSet(base64: "AAE=").bytes == [0, 1])
        #expect(DescriptorSet(base64: "AAEC").bytes == [0, 1, 2])
        #expect(DescriptorSet(base64: "+/+/").bytes == [0xFB, 0xFF, 0xBF])
        #expect(decodeBase64(Array("Zm9vYmFy".utf8)) == Array("foobar".utf8))
        #expect(decodeBase64(Array("Zm9vYg==".utf8)) == Array("foob".utf8))
        // Not a multiple of 4, padding inside, padding before data, and characters outside the
        // alphabet.
        for invalid in ["A", "AA=", "AA==AAAA", "A===", "AA=A", "AA-_", "AA\nA"] {
            #expect(decodeBase64(Array(invalid.utf8)) == nil, "\(invalid)")
        }
    }
}

/// Runs `body` on `count` threads of its own at once, however few cores there are, and returns once
/// every one returned.
func onThreads(_ count: Int, _ body: @escaping @Sendable (Int) -> Void) {
    let done = DispatchGroup()
    for index in 0..<count {
        done.enter()
        Thread {
            body(index)
            done.leave()
        }.start()
    }
    done.wait()
}

/// Releases the threads that arrive once `parties` of them have.
final class Barrier: @unchecked Sendable {
    private let condition = NSCondition()
    private let parties: Int
    private var arrived = 0

    init(parties: Int) {
        self.parties = parties
    }

    /// Waits for the other parties, at most `timeout` seconds; false if they did not all arrive.
    func arrive(timeout: Double) -> Bool {
        condition.lock()
        defer { condition.unlock() }
        arrived += 1
        if arrived >= parties {
            condition.broadcast()
            return true
        }
        let deadline = Date(timeIntervalSinceNow: timeout)
        while arrived < parties {
            if !condition.wait(until: deadline) { return arrived >= parties }
        }
        return true
    }
}
