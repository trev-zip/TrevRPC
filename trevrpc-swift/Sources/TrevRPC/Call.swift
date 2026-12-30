// Calls: their options, and the requests and responses of a streaming one.

import Synchronization
internal import TrevRPCNative

/// Options of one call.
public struct CallOptions: Sendable {
    /// Deadline for the whole call, from its start to its final status.
    public var timeout: Duration?
    /// Request metadata. Keys are lowercased; the `trevrpc-` prefix is reserved.
    public var metadata: Metadata
    /// Largest frame accepted or sent, in bytes: from 1 up to the channel's
    /// ``ChannelOptions/maxFrameSize``, which is the default.
    public var maxFrameSize: Int?
    /// The most messages the response stream may have: one more fails the call with
    /// `resourceExhausted`. `nil`, the default, is no limit. Like the two limits below, it guards
    /// against a server that streams without end, and unary calls ignore it.
    public var maxResponseMessages: Int?
    /// The most bytes the messages of the response stream may add up to, each at its decompressed
    /// size: a message that goes past it fails the call with `resourceExhausted`. `nil`, the
    /// default, is no limit.
    public var maxResponseStreamBodySize: Int?
    /// How long a task may wait for the next response message, or for the headers or the end, before
    /// the call fails with `unavailable`. The time starts when a task waits and nothing is there, and
    /// starts over with everything that arrives, so the receiver may take its time between messages.
    /// The callbacks of these options are no waits.
    /// It must be positive. `nil`, the default, is no limit.
    public var streamIdleTimeout: Duration?
    /// The call's priority, over its method's default.
    public var priority: Priority?
    /// Lets a server-streaming call change its priority while it runs, with
    /// ``ServerStreamingCall/setPriority(_:)``: the call holds its request side open for priority
    /// updates and ends it when the response ends, which costs an open stream for the whole call.
    /// Servers of TrevRPC 1.14 and earlier wait for that end before they run the call, so leave it
    /// off against them. Client-streaming and bidirectional calls take changes without it.
    public var priorityUpdates: Bool
    /// Records when each response message of a server-streaming or bidirectional call arrives,
    /// which `receiveTimed()` returns with it (see ``MessageTiming``). It reads the clock once per
    /// read of the transport that brings bytes of the call's streams, which a call that does not
    /// use the times need not pay for. Unary and client-streaming calls ignore it.
    public var messageTiming: Bool
    /// Called with the response headers, empty when the server sent none, as soon as they, the
    /// first message or the final OK status arrive. Not called for a unary call that fails, nor for
    /// a streaming one that fails before them: the ``RPCError`` has the metadata of the status.
    public var onResponseHeaders: (@Sendable (Metadata) -> Void)?
    /// Called with the trailing metadata of a successful call's final status, before its result is
    /// returned or its responses end. A failed call reports its metadata on the ``RPCError``.
    public var onResponseMetadata: (@Sendable (Metadata) -> Void)?

    public init(
        timeout: Duration? = nil,
        metadata: Metadata = [:],
        maxFrameSize: Int? = nil,
        maxResponseMessages: Int? = nil,
        maxResponseStreamBodySize: Int? = nil,
        streamIdleTimeout: Duration? = nil,
        priority: Priority? = nil,
        priorityUpdates: Bool = false,
        messageTiming: Bool = false,
        onResponseHeaders: (@Sendable (Metadata) -> Void)? = nil,
        onResponseMetadata: (@Sendable (Metadata) -> Void)? = nil
    ) {
        self.timeout = timeout
        self.metadata = metadata
        self.maxFrameSize = maxFrameSize
        self.maxResponseMessages = maxResponseMessages
        self.maxResponseStreamBodySize = maxResponseStreamBodySize
        self.streamIdleTimeout = streamIdleTimeout
        self.priority = priority
        self.priorityUpdates = priorityUpdates
        self.messageTiming = messageTiming
        self.onResponseHeaders = onResponseHeaders
        self.onResponseMetadata = onResponseMetadata
    }
}

/// Checked options of one call, as the runtime takes them.
struct CallSettings {
    let timeout: UInt64
    let metadata: Metadata
    let maxFrameSize: Int
    let priority: Priority?
    let priorityUpdates: Bool
    let messageTiming: Bool
    let maxResponseMessages: UInt64
    let maxResponseStreamBodySize: UInt64
    let streamIdleTimeout: UInt64

    init(_ options: CallOptions, kind: MethodKind, defaultPriority: Priority?, channel: ChannelOptions) throws(RPCError)
    {
        metadata = try normalizeMetadata(options.metadata)
        if let limit = options.maxFrameSize {
            guard limit > 0 && limit <= channel.maxFrameSize else {
                throw RPCError(
                    .invalidArgument, "maxFrameSize must be between 1 and the channel's \(channel.maxFrameSize) bytes")
            }
            maxFrameSize = limit
        } else {
            maxFrameSize = channel.maxFrameSize
        }
        if let timeout = options.timeout {
            guard timeout >= .zero else {
                throw RPCError(.invalidArgument, "RPC timeout must not be negative")
            }
            guard timeout < Duration(nanoseconds: .max) else {
                throw RPCError(.invalidArgument, "RPC timeout does not fit in 64-bit nanoseconds")
            }
            self.timeout = timeout.nanoseconds
        } else {
            timeout = UInt64.max
        }
        maxResponseMessages = try Self.limit(options.maxResponseMessages, "maxResponseMessages")
        maxResponseStreamBodySize = try Self.limit(options.maxResponseStreamBodySize, "maxResponseStreamBodySize")
        if let timeout = options.streamIdleTimeout {
            guard timeout > .zero else {
                throw RPCError(.invalidArgument, "streamIdleTimeout must be positive")
            }
            guard timeout < Duration(nanoseconds: .max) else {
                throw RPCError(.invalidArgument, "streamIdleTimeout does not fit in 64-bit nanoseconds")
            }
            streamIdleTimeout = timeout.nanoseconds
        } else {
            streamIdleTimeout = UInt64.max
        }
        priority = options.priority ?? defaultPriority
        priorityUpdates = kind == .serverStreaming && options.priorityUpdates
        messageTiming = options.messageTiming && kind.streamsResponses
    }

    /// A limit as the runtime takes it, for which the largest number is none.
    private static func limit(_ value: Int?, _ name: String) throws(RPCError) -> UInt64 {
        guard let value else { return UInt64.max }
        guard value >= 0 else {
            throw RPCError(.invalidArgument, "\(name) must not be negative")
        }
        return UInt64(value)
    }

    /// Throws for a request message larger than the call's frames.
    func check(_ payload: [UInt8]) throws(RPCError) {
        guard payload.count <= maxFrameSize else {
            throw RPCError(
                .resourceExhausted, "request message of \(payload.count) bytes exceeds the \(maxFrameSize)-byte limit")
        }
    }

    func withNative<Result>(_ body: (UnsafePointer<TrvCallOptions>) -> Result) -> Result {
        withEntries(metadata) { entries, count in
            var options = TrvCallOptions(
                timeout: timeout,
                max_frame_size: maxFrameSize,
                metadata: entries,
                metadata_count: count,
                has_priority: priority != nil,
                urgency: priority?.level ?? 0,
                incremental: priority?.incremental ?? false,
                priority_updates: priorityUpdates,
                message_timing: messageTiming,
                max_response_messages: maxResponseMessages,
                max_response_stream_body_size: maxResponseStreamBodySize,
                stream_idle_timeout: streamIdleTimeout)
            return body(&options)
        }
    }
}

/// Responses that the runtime read, in its memory.
private final class NativeBatch: @unchecked Sendable {
    private let raw: OpaquePointer
    let count: Int

    init(_ raw: OpaquePointer) {
        self.raw = raw
        count = trv_batch_count(raw)
    }

    deinit {
        trv_batch_free(raw)
    }

    func message(_ index: Int, started: ContinuousClock.Instant?) -> (payload: NativeBytes, timing: MessageTiming?) {
        let message = trv_batch_message(raw, index)
        let payload = NativeBytes(owner: self, slice: message.body)
        guard message.has_timing, let started else { return (payload, nil) }
        return (
            payload,
            MessageTiming(
                firstByteAt: started + Duration(nanoseconds: message.first_byte_at),
                lastByteAt: started + Duration(nanoseconds: message.last_byte_at),
                wireSize: message.wire_size,
                laterBytes: message.later_bytes)
        )
    }
}

/// A streaming call of the runtime's. Freeing it cancels the call.
private final class NativeStream: @unchecked Sendable {
    let raw: OpaquePointer

    init(_ raw: OpaquePointer) {
        self.raw = raw
    }

    deinit {
        trv_stream_free(raw)
    }

    /// Waits for `event`, or for the call to end.
    func wait(for event: TrvEvent) async {
        await waitForWake { trv_stream_wait(raw, event, $0, $1) }
    }

    var headers: Metadata? {
        guard let headers = trv_stream_headers(raw) else { return nil }
        defer { trv_metadata_free(headers) }
        return Metadata(native: headers)
    }

    var end: Outcome? { trv_stream_status(raw).map(outcome(taking:)) }

    /// When the call started, which the times of its messages count from. The thread may be
    /// descheduled between reading the runtime's clock and this one, which would put off every time
    /// of the call, so this takes the closest of a few.
    var started: ContinuousClock.Instant {
        var closest: (gap: Duration, started: ContinuousClock.Instant)?
        for _ in 0..<3 {
            let before = ContinuousClock.now
            let age = Duration(nanoseconds: trv_stream_age(raw))
            let gap = ContinuousClock.now - before
            if closest.map({ gap < $0.gap }) ?? true { closest = (gap, before - age) }
        }
        return closest!.started
    }
}

/// The shared state of a streaming call, whatever its kind.
///
/// The runtime opens the call at once and reads its responses ahead, up to 128 messages or 1 MiB, so
/// that the final status is seen even while nobody receives. A call ends with its last response
/// taken, whatever is left of its requests.
final class CallCore: Sendable {
    private struct State {
        /// Responses taken from the runtime at once, from `next` on.
        var batch: NativeBatch?
        var next = 0
        var sending = false
        /// Whether the caller ended the request stream.
        var uploadEnded = false
        /// Who waits for a send to end.
        var waiters: [UnsafeContinuation<Void, Never>] = []
    }

    /// Keeps the channel open while the call goes on.
    private let channel: Channel
    private let kind: MethodKind
    private let settings: CallSettings?
    /// The call, or why it did not start.
    private let call: Result<NativeStream, RPCError>
    /// When a call whose messages are timed started.
    private let started: ContinuousClock.Instant?
    private let state = Mutex(State())
    /// Hand the headers and the trailing metadata to the caller's callbacks. What the call returns
    /// waits for them.
    private let reportingHeaders: Task<Void, Never>?
    private let reportingEnd: Task<Void, Never>?

    /// Starts a call, with `first`, the encoded request message of a server-streaming one, or fails
    /// it with the error `first` throws.
    init(
        channel: Channel, method: NativeMethod, kind: MethodKind, defaultPriority: Priority?, options: CallOptions,
        first: () throws(RPCError) -> [UInt8]
    ) {
        self.channel = channel
        self.kind = kind
        var checked: CallSettings?
        var call: Result<NativeStream, RPCError>
        do throws(RPCError) {
            let settings = try CallSettings(
                options, kind: kind, defaultPriority: defaultPriority, channel: channel.options)
            checked = settings
            let request = try first()
            try settings.check(request)
            // The server would run a call whose task gave up before it started.
            if Task.isCancelled { throw RPCError(.cancelled, "call cancelled") }
            let raw = request.withUnsafeBufferPointer { request in
                settings.withNative { options in
                    trv_stream_new(
                        channel.native.raw, method.raw, TrvSlice(data: request.baseAddress, len: request.count), options
                    )
                }
            }
            call = .success(NativeStream(raw!))
        } catch {
            call = .failure(error)
        }
        settings = checked
        self.call = call
        guard case .success(let stream) = call else {
            started = nil
            reportingHeaders = nil
            reportingEnd = nil
            return
        }
        started = checked!.messageTiming ? stream.started : nil
        reportingHeaders = options.onResponseHeaders.map { report in
            Task {
                await stream.wait(for: TRV_EVENT_REPORT_HEADERS)
                if let headers = stream.headers { report(headers) }
            }
        }
        reportingEnd = options.onResponseMetadata.map { report in
            Task {
                await stream.wait(for: TRV_EVENT_REPORT_END)
                if case .success(let status)? = stream.end { report(status.metadata) }
            }
        }
    }

    /// Whether the runtime stopped reading, as nobody took what it read ahead. For tests.
    var isPaused: Bool {
        guard case .success(let stream) = call else { return false }
        return trv_stream_is_paused(stream.raw)
    }

    /// Whether the runtime took a message that still waits for room. For tests.
    var isSending: Bool {
        guard case .success(let stream) = call else { return false }
        return trv_stream_is_sending(stream.raw)
    }

    // MARK: Responses

    /// The next response message with its timing, or `nil` after the final OK status. A task that
    /// was cancelled gets no response: it cancels the call, and gets its failure, or `cancelled` after
    /// an OK status.
    func receive() async throws(RPCError) -> (payload: NativeBytes, timing: MessageTiming?)? {
        let stream = try call.get()
        while true {
            if Task.isCancelled {
                cancel()
                if case .failure(let error)? = stream.end { throw error }
                throw RPCError(.cancelled, "call cancelled")
            }
            switch take(stream) {
            case .message(let message)?:
                await reportingHeaders?.value
                return message
            case .end(let end)?:
                await reported()
                _ = try end.get()
                return nil
            case nil:
                await wait(stream, for: TRV_EVENT_RESPONSE)
            }
        }
    }

    /// The one response of a client-streaming call, once its final OK status arrived. A task
    /// cancelled after the call finished still gets it.
    func response() async throws(RPCError) -> NativeBytes {
        _ = try await status()
        guard case .message(let message)? = take(try call.get()) else {
            throw RPCError(.internal, "OK status without a response message")
        }
        return message.payload
    }

    private enum Taken {
        case message((payload: NativeBytes, timing: MessageTiming?))
        case end(Outcome)
    }

    /// The next response, or the end after the last one, unless there is nothing yet.
    private func take(_ stream: NativeStream) -> Taken? {
        state.withLock { state in
            if state.batch == nil {
                var batch: OpaquePointer?
                var status: OpaquePointer?
                switch trv_stream_take(stream.raw, &batch, &status) {
                case TRV_TAKEN_MESSAGES:
                    state.batch = NativeBatch(batch!)
                    state.next = 0
                case TRV_TAKEN_END:
                    return .end(outcome(taking: status!))
                default:
                    return nil
                }
            }
            let batch = state.batch!
            let message = batch.message(state.next, started: started)
            state.next += 1
            if state.next == batch.count { state.batch = nil }
            return .message(message)
        }
    }

    /// Waits until the callbacks of a call that ended ran.
    private func reported() async {
        await reportingHeaders?.value
        await reportingEnd?.value
    }

    /// The response headers, once they, the first message or the final status arrived.
    func headers() async throws(RPCError) -> Metadata {
        let stream = try call.get()
        while true {
            if let headers = stream.headers {
                await reportingHeaders?.value
                return headers
            }
            if let end = stream.end {
                _ = try end.get()
                return [:]
            }
            await wait(stream, for: TRV_EVENT_HEADERS)
        }
    }

    /// The final OK status once it arrived; throws the call's error otherwise.
    func status() async throws(RPCError) -> Status {
        let stream = try call.get()
        while true {
            if let end = stream.end {
                await reported()
                return try end.get()
            }
            await wait(stream, for: TRV_EVENT_END)
        }
    }

    // MARK: Requests

    /// Sends one encoded request message tagged with `options`, waiting while the call has no room
    /// for more.
    func send(_ payload: [UInt8], options: MessageOptions = MessageOptions()) async throws(RPCError) {
        let stream = try call.get()
        let begun = state.withLock { state -> RPCError? in
            if state.uploadEnded { return RPCError(.failedPrecondition, "the request stream is closed") }
            if state.sending { return RPCError(.failedPrecondition, "send called while another send is in progress") }
            state.sending = true
            return nil
        }
        if let begun {
            // How the call ended says more, if it has.
            if case .failure(let error)? = stream.end { throw error }
            throw begun
        }
        defer {
            // A closeSend that waits for this send ends the request stream now.
            let waiters = state.withLock { state in
                state.sending = false
                return exchange(&state.waiters, with: [])
            }
            for waiter in waiters { waiter.resume() }
        }
        try settings!.check(payload)
        while true {
            if Task.isCancelled { cancel() }
            var failure: OpaquePointer?
            let sent = payload.withUnsafeBufferPointer { payload in
                trv_stream_send(
                    stream.raw, TrvSlice(data: payload.baseAddress, len: payload.count), options.native, &failure)
            }
            switch sent {
            case TRV_SENT_QUEUED:
                return
            case TRV_SENT_TAKEN:
                await wait(stream, for: TRV_EVENT_SENT)
                if let failure = trv_stream_send_failure(stream.raw) { throw RPCError(taking: failure) }
                return
            case TRV_SENT_REFUSED:
                await wait(stream, for: TRV_EVENT_SEND)
            default:
                throw RPCError(taking: failure!)
            }
        }
    }

    /// Ends the request stream while the responses stay readable, after any send in progress.
    func closeSend() async {
        guard case .success(let stream) = call else { return }
        while true {
            let sending = state.withLock { state in
                if !state.sending { state.uploadEnded = true }
                return state.sending
            }
            if !sending { break }
            await withUnsafeContinuation { continuation in
                let over = state.withLock { state in
                    if state.sending { state.waiters.append(continuation) }
                    return !state.sending
                }
                if over { continuation.resume() }
            }
        }
        trv_stream_finish(stream.raw)
    }

    func supersedeRequests(_ filters: [SupersedeFilter]) {
        guard case .success(let stream) = call else { return }
        filters.map(\.native).withUnsafeBufferPointer { filters in
            trv_stream_supersede(stream.raw, filters.baseAddress, filters.count)
        }
    }

    /// Changes the call's priority, unless it ended its requests, or does not take changes.
    func setPriority(_ priority: Priority) {
        guard case .success(let stream) = call else { return }
        let takes = kind.streamsRequests ? !state.withLock { $0.uploadEnded } : settings!.priorityUpdates
        if takes { trv_stream_set_priority(stream.raw, priority.level, priority.incremental) }
    }

    /// Cancels the call unless it already finished: a finished call keeps its responses.
    func cancel() {
        guard case .success(let stream) = call, trv_stream_cancel(stream.raw) else { return }
        state.withLock { $0.batch = nil }
    }

    /// Waits for `event`, or for the call to end. Cancelling the task cancels the call, which ends
    /// the wait.
    private func wait(_ stream: NativeStream, for event: TrvEvent) async {
        await withTaskCancellationHandler {
            await stream.wait(for: event)
        } onCancel: {
            cancel()
        }
    }
}
