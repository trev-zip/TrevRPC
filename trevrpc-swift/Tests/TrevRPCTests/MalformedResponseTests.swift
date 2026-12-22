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

let undecodableFrames = [
    BadFrame(.status, hex("08"), "truncated"),
    BadFrame(.status, hex("0a00"), "code as bytes"),
    BadFrame(.status, hex("0d05000000"), "code as fixed32"),
    BadFrame(.status, hex("090500000000000000"), "code as fixed64"),
    BadFrame(.status, hex("0805") + hex("1001"), "message as a varint"),
    BadFrame(.status, hex("0805") + hex("1201ff"), "message not UTF-8"),
    BadFrame(.status, hex("0805") + hex("1a030a01ff"), "metadata key not UTF-8"),
    BadFrame(.status, hex("0805") + hex("2501000000"), "refused_stream_compression as fixed32"),
    BadFrame(.status, hex("0805") + hex("2a020801"), "detail type as a varint"),
    BadFrame(.headers, hex("0a05"), "truncated"),
    BadFrame(.headers, hex("0801"), "metadata as a varint"),
    BadFrame(.headers, hex("0a030a01ff"), "metadata key not UTF-8"),
    BadFrame(.answer, hex("0a05"), "truncated"),
    BadFrame(.answer, hex("0a050d01000000"), "dictionary ID as fixed32"),
    BadFrame(.answer, hex("1200"), "stream_compression as bytes"),
    BadFrame(.answer, hex("1501000000"), "stream_compression as fixed32"),
    BadFrame(.answer, hex("1d01000000"), "connection_metadata as fixed32"),
]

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
