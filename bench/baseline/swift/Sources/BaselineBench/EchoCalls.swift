// The calls the unary and server-stream workers make, over gRPC (grpc-swift) or over the JSON API
// (REST.swift), so that one worker of each scenario drives either.

import GRPCCore
import GRPCNIOTransportHTTP2

/// The unary and server-streaming Echo calls of one API. The client-stream and bidi scenarios are
/// gRPC's only, as the JSON API has no request streams.
protocol EchoCalls: Sendable {
    associatedtype Response: EchoedMessage & Sendable

    /// One unary call that carries `message`.
    func unary(_ message: BenchMessage) async throws -> Response

    /// One server-streaming call that carries `message` and asks for `count` echoes, handing each
    /// to `onResponse` as it arrives. Returns how many arrived. A call that `onResponse` ends by
    /// throwing is cancelled, releasing its stream, or its HTTP/1.1 connection.
    func serverStream(
        _ message: BenchMessage, count: Int, onResponse: @escaping @Sendable (Response) throws -> Void
    ) async throws -> Int
}

/// The Echo calls over grpc-swift's client, each with the bench-pad metadata of --metadata-size.
struct GRPCCalls: EchoCalls {
    let echo: EchoClient
    let metadata: Metadata

    func unary(_ message: BenchMessage) async throws -> EchoResponse {
        try await echo.unary(message.echoRequest(), metadata: metadata)
    }

    func serverStream(
        _ message: BenchMessage, count: Int,
        onResponse: @escaping @Sendable (EchoResponse) throws -> Void
    ) async throws -> Int {
        try await echo.serverStream(message.echoRequest(count: count), metadata: metadata) { response in
            var received = 0
            for try await echoed in response.messages {
                try onResponse(echoed)
                received += 1
            }
            return received
        }
    }
}
