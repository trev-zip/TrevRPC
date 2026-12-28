// Message arrival timing: when each response message of a call that opts in arrived, and how many
// bytes it took on the wire. See Message Arrival Timing in the wiki's Connection Lifecycle page.
//
// A call that does not opt in with `CallOptions(messageTiming: true)` never reads the clock.

public import SwiftProtobuf

/// Says when a received response message arrived, and how many bytes it took on the wire.
/// ``ServerStreamingCall/receiveTimed()`` and ``BidiStreamingCall/receiveTimed()`` return it with
/// each message of a call started with ``CallOptions/messageTiming``, and `nil` for the others.
///
/// The times are instants of the `ContinuousClock`, taken when the runtime read the bytes from the
/// transport: only their differences, and differences to other instants of that clock, mean
/// anything. A message that arrived as a datagram arrived at once, so its two times are equal. A
/// call reads its stream ahead of its caller, up to 128 messages or 1 MiB, so a caller that falls
/// behind does not squeeze the times together until that read-ahead and the stream's flow control
/// hold the server back; messages on message streams and in datagrams are stamped as they arrive.
/// The clock that stamps them stops while the device sleeps, and `ContinuousClock` does not, so the
/// messages that a call receives after the device slept count as earlier than they were.
///
/// To estimate how fast the network delivers, divide ``laterBytes`` by the time from
/// ``firstByteAt`` to ``lastByteAt``: the bytes of the first read may have waited in a buffer, so
/// they say nothing about how long they took to arrive. A message that arrived in one read has no
/// later bytes, and gives no estimate.
public struct MessageTiming: Sendable, Hashable {
    /// When the read that brought the first byte of the message's frame returned.
    public var firstByteAt: ContinuousClock.Instant
    /// When the read that brought the last byte of the message's frame returned.
    public var lastByteAt: ContinuousClock.Instant
    /// The size of the message's frame as it arrived, header included, and compressed if the message
    /// was. The prefix of a message stream and the flow ID of a datagram are not part of it.
    public var wireSize: Int
    /// How many of the ``wireSize`` bytes arrived after the read that brought the first byte.
    public var laterBytes: Int

    public init(
        firstByteAt: ContinuousClock.Instant, lastByteAt: ContinuousClock.Instant, wireSize: Int, laterBytes: Int
    ) {
        self.firstByteAt = firstByteAt
        self.lastByteAt = lastByteAt
        self.wireSize = wireSize
        self.laterBytes = laterBytes
    }
}

// MARK: Calls

/// The responses of a streaming call with when each arrived, as `receiveTimed()` returns them: an
/// `AsyncSequence` that ends after the final OK status and throws the call's ``RPCError``
/// otherwise, or when the iterating task is cancelled. It keeps its call alive.
public struct TimedResponses<Response: SwiftProtobuf.Message>: AsyncSequence, Sendable {
    public typealias Element = (message: Response, timing: MessageTiming?)

    let next: @Sendable () async throws(RPCError) -> Element?

    public struct AsyncIterator: AsyncIteratorProtocol {
        let next: @Sendable () async throws(RPCError) -> Element?

        public mutating func next() async throws -> Element? {
            try await next()
        }
    }

    public func makeAsyncIterator() -> AsyncIterator {
        AsyncIterator(next: next)
    }
}

extension CallCore {
    /// The next response message with its timing, decoded, or `nil` after the final OK status.
    func receiveTimed<Response: SwiftProtobuf.Message>(as type: Response.Type = Response.self) async throws(RPCError)
        -> (message: Response, timing: MessageTiming?)?
    {
        guard let (payload, timing) = try await receive() else { return nil }
        return (try payload.decode(), timing)
    }
}

extension ServerStreamingCall {
    /// The next response message with when it arrived (see ``MessageTiming``), or `nil` after the
    /// final OK status. The timing is `nil` unless the call was started with
    /// ``CallOptions/messageTiming``. A cancelled task gets no response, as with ``receive()``.
    public func receiveTimed() async throws(RPCError) -> (message: Response, timing: MessageTiming?)? {
        try await core.receiveTimed()
    }

    /// The responses with when each arrived, as ``receiveTimed()`` returns them.
    public func timed() -> TimedResponses<Response> {
        TimedResponses { () async throws(RPCError) in try await self.receiveTimed() }
    }
}

extension BidiStreamingCall {
    /// The next response message with when it arrived (see ``MessageTiming``), or `nil` after the
    /// final OK status. The timing is `nil` unless the call was started with
    /// ``CallOptions/messageTiming``. A cancelled task gets no response, as with ``receive()``.
    public func receiveTimed() async throws(RPCError) -> (message: Response, timing: MessageTiming?)? {
        try await core.receiveTimed()
    }

    /// The responses with when each arrived, as ``receiveTimed()`` returns them.
    public func timed() -> TimedResponses<Response> {
        TimedResponses { () async throws(RPCError) in try await self.receiveTimed() }
    }
}
