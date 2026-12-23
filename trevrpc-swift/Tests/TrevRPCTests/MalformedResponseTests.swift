// Response frames whose payload does not decode, or whose metadata breaks the protocol's rules: a
// protocol error on a response stream, so the call fails with INTERNAL, whatever the frame said.

import Testing

@testable import TrevRPC

/// A frame a server must not send.
struct BadFrame: CustomTestStringConvertible {
    var type: FrameType
    var payload: [UInt8]
    var testDescription: String

    init(_ type: FrameType, _ payload: [UInt8], _ what: String) {
        self.type = type
        self.payload = payload
        testDescription = "\(type): \(what)"
    }
}

/// The `.malformed` golden vectors of the frames a server sends.
let undecodableFrames: [BadFrame] = {
    let types: [String: FrameType] = ["headers": .headers, "answer": .answer, "status": .status]
    return golden.keys.sorted().compactMap { name in
        let parts = name.split(separator: ".").map(String.init)
        guard parts.last == "malformed", let type = types[parts[0]] else { return nil }
        return BadFrame(type, golden[name]!, parts[1])
    }
}()

let badMetadataFrames: [BadFrame] = {
    let metadata: [(String, Metadata)] = [
        ("empty key", ["": [1]]),
        ("uppercase key", ["Key": [1]]),
        ("reserved key", ["trevrpc-key": [1]]),
        ("value over 8 KiB", ["key": [UInt8](repeating: 1, count: 8 * 1024 + 1)]),
        ("65 entries", Metadata(uniqueKeysWithValues: (0..<65).map { ("key\($0)", [1]) })),
    ]
    return metadata.flatMap { what, metadata in
        [
            BadFrame(.headers, headersPayload(metadata), what),
            BadFrame(.status, status(metadata: metadata), "OK, \(what)"),
            BadFrame(.status, status(5, "missing", metadata: metadata), "NOT_FOUND, \(what)"),
        ]
    }
}()

@Suite(.timeLimit(.minutes(1)))
struct MalformedResponseTests {
    @Test func everyFrameHasMalformedVectors() {
        for type in [FrameType.headers, .answer, .status] {
            #expect(undecodableFrames.contains { $0.type == type }, "\(type)")
        }
    }

    @Test(arguments: undecodableFrames + badMetadataFrames)
    func aFrameThatBreaksTheProtocolIsInternal(frame: BadFrame) async throws {
        let (channel, connection) = try makeChannel()
        let response = Task { try await channel.unary(unaryMethod, text("hi")) }
        let stream = await connection.accept()
        stream.send(frame.type.rawValue, frame.payload)
        // A response that would be complete without the frame.
        if frame.type != .status {
            stream.send(0, encoded("ok"))
            stream.send(3, status())
        }
        let error = try await #require(throws: RPCError.self) { try await response.value }
        try #require(error.code == .internal)
        #expect(await stream.clientStopCode() == 1)
    }

    /// The first frame of an optimistic call's response accepts or refuses it, and is read for that
    /// before the response's grammar sees it.
    @Test(arguments: (undecodableFrames + badMetadataFrames).filter { $0.type != .headers })
    func aFirstFrameThatBreaksTheProtocolIsInternalOnAnOptimisticCall(frame: BadFrame) async throws {
        let (channel, connection) = try makeChannel()
        let call = channel.clientStream(streamClientMethod)
        let stream = await connection.accept()
        #expect(try await receiveRequest(stream).mode == StreamCompressionMode.optimistic.rawValue)
        stream.send(frame.type.rawValue, frame.payload)
        let error = try await #require(throws: RPCError.self) { try await call.closeAndReceive() }
        #expect(error.code == .internal)
    }
}
