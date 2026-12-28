// The test server's methods, and channels to it.

import SwiftProtobuf
import TestSupport

@testable import TrevRPC

typealias Text = Google_Protobuf_StringValue

func text(_ value: String) -> Text { Text(value) }

enum Echo {
    static let unary = MethodDescriptor<Text, Text>(path: "/test.Echo/Unary", kind: .unary)
    static let early = MethodDescriptor<Text, Text>(path: "/test.Echo/Early", kind: .unary, earlyData: true)
    static let undecodable = MethodDescriptor<Text, Text>(path: "/test.Echo/Undecodable", kind: .unary)
    static let invalid = MethodDescriptor<Text, Text>(path: "/test.Echo/Invalid", kind: .unary)
    static let serverStream = MethodDescriptor<Text, Text>(path: "/test.Echo/ServerStream", kind: .serverStreaming)
    static let clientStream = MethodDescriptor<Text, Text>(path: "/test.Echo/ClientStream", kind: .clientStreaming)
    static let bidi = MethodDescriptor<Text, Text>(path: "/test.Echo/Bidi", kind: .bidiStreaming)
    static let droppable = MethodDescriptor<Text, Text>(
        path: "/test.Echo/Droppable", kind: .bidiStreaming, requestDelivery: .droppable, responseDelivery: .droppable)
    static let unreliable = MethodDescriptor<Text, Text>(
        path: "/test.Echo/Unreliable", kind: .bidiStreaming, requestDelivery: .unreliable,
        responseDelivery: .unreliable)
    static let compressed = MethodDescriptor<Text, Text>(
        path: "/test.Echo/Compressed", kind: .bidiStreaming, compression: .stream)
    static let redacted = MethodDescriptor<Text, Text>(
        path: "/test.Echo/Compressed", kind: .bidiStreaming, compression: .stream, requestRedacted: true)
    static let prioritized = MethodDescriptor<Text, Text>(
        path: "/test.Echo/Prioritized", kind: .serverStreaming, priority: Priority(urgency: 5))
}

extension TestServer {
    /// A channel to the server, over `transport`.
    func channel(_ transport: TransportPolicy = .quic, _ options: ChannelOptions = ChannelOptions()) throws -> Channel {
        var options = options
        options.transport = transport
        options.serverName = "localhost"
        options.trustRoots = options.trustRoots ?? certificate
        if transport != .quic { options.tcpAddress = "127.0.0.1:\(tcpPort)" }
        return try Channel(address: "127.0.0.1:\(quicPort)", options: options)
    }
}

extension Metadata {
    /// A number in trailing metadata.
    func number(_ key: String) -> Int? { string(key).flatMap { Int($0) } }
}

/// The responses of `call` until it ends.
func all(_ call: some AsyncSequence<Text, any Error>) async throws -> [String] {
    var responses: [String] = []
    for try await response in call { responses.append(response.value) }
    return responses
}

/// The error that `body` throws.
func failure<Value>(_ body: () async throws -> Value) async -> RPCError? {
    do {
        _ = try await body()
        return nil
    } catch {
        return error as? RPCError ?? RPCError(.unknown, "not an RPCError: \(error)")
    }
}
