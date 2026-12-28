// Method descriptors, which generated clients pass to the channel.

public import SwiftProtobuf
internal import TrevRPCNative

/// The kinds of RPC, by which sides stream messages.
public enum MethodKind: UInt64, Sendable, Hashable {
    case unary = 0
    case clientStreaming = 1
    case serverStreaming = 2
    case bidiStreaming = 3

    /// Whether the client sends any number of request messages.
    var streamsRequests: Bool { self == .clientStreaming || self == .bidiStreaming }
    /// Whether the server sends any number of response messages.
    var streamsResponses: Bool { self == .serverStreaming || self == .bidiStreaming }
}

/// How the messages of a streamed direction travel, from the method's
/// `(trevrpc.method).request_delivery` and `response_delivery` options: in order on the call's
/// stream (`reliable`), each on a stream of its own that the sender may abandon (`droppable`), or in
/// datagrams where they fit, otherwise as `droppable` (`unreliable`).
///
/// Datagrams and message streams exist only on native QUIC. Over QMux every message travels on the
/// call's stream, reliably and in order, as the protocol does wherever they are unavailable.
public enum Delivery: Sendable, Hashable {
    case reliable
    case droppable
    case unreliable

    fileprivate var native: UInt8 {
        switch self {
        case .reliable: 0
        case .droppable: 1
        case .unreliable: 2
        }
    }
}

/// How a method's messages may be compressed without a dictionary, from its
/// `(trevrpc.method).compression` option: per message, or also against the call's earlier
/// messages.
public enum MethodCompression: Sendable, Hashable {
    case unspecified
    case message
    case stream
}

/// How a call ranks against the other calls on its connection, with the meaning of RFC 9218's
/// urgency and incremental parameters. At one urgency, calls that are not incremental go one at a
/// time, ahead of the incremental calls, which share what is left in turns. A call without a
/// priority ranks as urgency 3, incremental.
///
/// The client sends its requests by it, and tells the server, which schedules the response stream by
/// it. A streaming call can change it while it runs (see ``ServerStreamingCall/setPriority(_:)``). A
/// request message sent on a message stream can take an urgency of its own with
/// ``MessageOptions/urgency``.
public struct Priority: Sendable, Hashable {
    /// From 0, most urgent, to 7, least urgent; larger values count as 7.
    public var urgency: UInt32
    /// Whether the call's messages are useful as they arrive, so it shares bandwidth with the
    /// incremental calls of its urgency. False by default, as in RFC 9218.
    public var incremental: Bool

    public init(urgency: UInt32 = 3, incremental: Bool = false) {
        self.urgency = urgency
        self.incremental = incremental
    }

    /// The urgency as it goes to the server.
    var level: UInt8 { UInt8(min(urgency, 7)) }
}

/// A method of a service: its path, kind, message types and `(trevrpc.method)` options.
public struct MethodDescriptor<Request: SwiftProtobuf.Message, Response: SwiftProtobuf.Message>: Sendable {
    /// `/<package>.<Service>/<Method>`.
    public let path: String
    public let kind: MethodKind
    public let requestDelivery: Delivery
    public let responseDelivery: Delivery
    public let compression: MethodCompression
    /// The default priority of the method's calls, which ``CallOptions/priority`` overrides.
    public let priority: Priority?
    /// Whether the request type contains a field marked `debug_redact`, directly or in a nested
    /// message, which keeps requests from compressing without a dictionary or with the stream.
    public let requestRedacted: Bool
    /// As ``requestRedacted``, for the response type.
    public let responseRedacted: Bool
    /// The descriptors of the method's proto file and of every file it imports, which a
    /// ``RequestValidator`` reads the request type's rules from. protoc-gen-trevrpc-swift sets it
    /// when one of those files is `buf/validate/validate.proto`, so that a request type has
    /// `buf.validate` rules only if its method carries descriptors.
    public let descriptorSet: DescriptorSet?
    /// Whether the method's calls may go out as 0-RTT early data, which anyone on the path can
    /// replay, on a channel with ``ChannelOptions/earlyData``: for unary and server-streaming methods
    /// that may safely run twice, from the `(trevrpc.method).early_data` option.
    public let earlyData: Bool
    let native: NativeMethod

    public init(
        path: String,
        kind: MethodKind,
        requestDelivery: Delivery = .reliable,
        responseDelivery: Delivery = .reliable,
        compression: MethodCompression = .unspecified,
        priority: Priority? = nil,
        requestRedacted: Bool = false,
        responseRedacted: Bool = false,
        descriptorSet: DescriptorSet? = nil,
        earlyData: Bool = false
    ) {
        self.path = path
        self.kind = kind
        self.requestDelivery = requestDelivery
        self.responseDelivery = responseDelivery
        self.compression = compression
        self.priority = priority
        self.requestRedacted = requestRedacted
        self.responseRedacted = responseRedacted
        self.descriptorSet = descriptorSet
        self.earlyData = earlyData
        native = NativeMethod(
            path: path, kind: kind, types: (Request.protoMessageName, Response.protoMessageName),
            deliveries: (requestDelivery, responseDelivery),
            // A type with a redacted field never compresses, as its size would tell of the field.
            compresses: (
                compression != .unspecified && !requestRedacted, compression != .unspecified && !responseRedacted
            ),
            streams: compression == .stream, earlyData: earlyData)
    }
}

/// The runtime's descriptor of a method.
final class NativeMethod: @unchecked Sendable {
    let raw: OpaquePointer

    fileprivate init(
        path: String, kind: MethodKind, types: (request: String, response: String),
        deliveries: (request: Delivery, response: Delivery), compresses: (request: Bool, response: Bool),
        streams: Bool, earlyData: Bool
    ) {
        var arena = Arena()
        let (path, request, response) = (arena.add(path), arena.add(types.request), arena.add(types.response))
        raw = arena.withSlices { slice in
            var options = TrvMethodOptions(
                path: slice(path),
                kind: UInt8(kind.rawValue),
                request: slice(request),
                response: slice(response),
                request_delivery: deliveries.request.native,
                response_delivery: deliveries.response.native,
                compress_requests: compresses.request,
                compress_responses: compresses.response,
                compress_request_stream: streams && compresses.request,
                compress_response_stream: streams && compresses.response,
                early_data: earlyData)
            return trv_method_new(&options)
        }
    }

    deinit {
        trv_method_free(raw)
    }
}
