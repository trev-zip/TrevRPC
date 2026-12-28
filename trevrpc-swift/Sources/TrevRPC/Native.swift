// The runtime: trevrpc-rust, behind the C ABI of trevrpc-rust/crates/trevrpc-swift. This file has
// what passes between it and Swift, and the waits of Swift tasks for what happens on its threads.

import SwiftProtobuf
import Synchronization
internal import TrevRPCNative

/// An object of the runtime, which its functions take from any thread.
struct NativePointer: @unchecked Sendable {
    let raw: OpaquePointer
}

// MARK: To the runtime

/// The bytes of several values, for a runtime function that copies them before it returns.
struct Arena {
    private var bytes: [UInt8] = []

    mutating func add(_ value: some Collection<UInt8>) -> Range<Int> {
        let start = bytes.count
        bytes.append(contentsOf: value)
        return start..<bytes.count
    }

    mutating func add(_ text: String) -> Range<Int> {
        add(text.utf8)
    }

    /// Calls `body` with a function that returns the slice of an added value.
    func withSlices<Result, Failure: Error>(
        _ body: ((Range<Int>) -> TrvSlice) throws(Failure) -> Result
    ) throws(Failure) -> Result {
        try bytes.withUnsafeBufferPointer { buffer throws(Failure) in
            try body { range in
                TrvSlice(data: buffer.baseAddress.map { $0 + range.lowerBound }, len: range.count)
            }
        }
    }
}

/// Calls `body` with `metadata` as the entries the runtime takes.
func withEntries<Result>(_ metadata: Metadata, _ body: (UnsafePointer<TrvEntry>?, Int) -> Result) -> Result {
    if metadata.isEmpty { return body(nil, 0) }
    var arena = Arena()
    var ranges: [(key: Range<Int>, value: Range<Int>)] = []
    for (key, value) in metadata {
        ranges.append((arena.add(key), arena.add(value)))
    }
    return arena.withSlices { slice in
        let entries = ranges.map { TrvEntry(key: slice($0.key), value: slice($0.value)) }
        return entries.withUnsafeBufferPointer { body($0.baseAddress, $0.count) }
    }
}

extension Duration {
    /// The duration in nanoseconds, rounded up, as the runtime takes times: 0 for a negative one, and
    /// the longest it takes, over 500 years, for a longer one.
    var nanoseconds: UInt64 {
        guard self > .zero else { return 0 }
        let longest = UInt64.max - 1
        let (seconds, attoseconds) = components
        let rest = UInt64((attoseconds + 999_999_999) / 1_000_000_000)
        let (whole, overflow) = UInt64(seconds).multipliedReportingOverflow(by: 1_000_000_000)
        let (total, overflow2) = whole.addingReportingOverflow(rest)
        return overflow || overflow2 ? longest : min(total, longest)
    }

    init(nanoseconds: UInt64) {
        let (seconds, rest) = nanoseconds.quotientAndRemainder(dividingBy: 1_000_000_000)
        self = .seconds(Int64(seconds)) + .nanoseconds(Int64(rest))
    }
}

// MARK: From the runtime

extension TrvSlice {
    var buffer: UnsafeBufferPointer<UInt8> { UnsafeBufferPointer(start: data, count: len) }

    var array: [UInt8] { Array(buffer) }

    var text: String { String(decoding: buffer, as: UTF8.self) }
}

extension Dictionary where Key == String, Value == [UInt8] {
    /// The runtime's metadata, which it keeps.
    init(native metadata: OpaquePointer) {
        self.init()
        for index in 0..<trv_metadata_count(metadata) {
            let entry = trv_metadata_entry(metadata, index)
            self[entry.key.text] = entry.value.array
        }
    }
}

extension RPCError {
    /// The error of a runtime's status, which it keeps.
    init(native status: OpaquePointer) {
        self.init(
            Code(number: trv_status_code(status)), trv_status_message(status).text,
            metadata: Metadata(native: trv_status_metadata(status)),
            details: (0..<trv_status_detail_count(status)).map { index in
                let detail = trv_status_detail(status, index)
                return StatusDetail(type: detail.key.text, value: detail.value.array)
            })
    }

    /// The error of a runtime's status, which this frees.
    init(taking status: OpaquePointer) {
        self.init(native: status)
        trv_status_free(status)
    }
}

/// How a call ended.
typealias Outcome = Result<Status, RPCError>

/// The outcome in a runtime's status, which this frees.
func outcome(taking status: OpaquePointer) -> Outcome {
    let error = RPCError(taking: status)
    return error.code == .ok ? .success(Status(message: error.message, metadata: error.metadata)) : .failure(error)
}

/// Encoded bytes in the runtime's memory, which live as long as `owner`.
struct NativeBytes: @unchecked Sendable {
    let owner: any AnyObject & Sendable
    let slice: TrvSlice

    /// The message they encode, decoded in place.
    func decode<Response: SwiftProtobuf.Message>(as type: Response.Type = Response.self) throws(RPCError) -> Response {
        defer { withExtendedLifetime(owner) {} }
        do {
            return try Response(serializedBytes: UnsafeRawBufferPointer(slice.buffer).bytes)
        } catch {
            throw RPCError(.internal, "failed to decode response message: \(error)")
        }
    }
}

// MARK: Waiting

/// Holds a continuation for the runtime, which resumes it from one of its threads, once.
private final class Resumption<Value>: @unchecked Sendable {
    let continuation: UnsafeContinuation<Value, Never>

    init(_ continuation: UnsafeContinuation<Value, Never>) {
        self.continuation = continuation
    }

    static func retained(_ continuation: UnsafeContinuation<Value, Never>) -> UnsafeMutableRawPointer {
        Unmanaged.passRetained(Resumption(continuation)).toOpaque()
    }

    static func resume(_ context: UnsafeMutableRawPointer?, returning value: sending Value) {
        Unmanaged<Resumption>.fromOpaque(context!).takeRetainedValue().continuation.resume(returning: value)
    }
}

/// What the runtime wakes a wait with.
typealias Wake = @convention(c) (UnsafeMutableRawPointer?) -> Void

private let wake: Wake = { Resumption<Void>.resume($0, returning: ()) }

/// Waits until the runtime wakes what `start` gave it.
func waitForWake(_ start: (UnsafeMutableRawPointer, Wake) -> Void) async {
    await withUnsafeContinuation { continuation in
        start(Resumption<Void>.retained(continuation), wake)
    }
}

// MARK: Unary calls

/// How a unary call ended, in the runtime's memory.
final class NativeResponse: @unchecked Sendable {
    private let raw: OpaquePointer

    fileprivate init(_ raw: OpaquePointer) {
        self.raw = raw
    }

    deinit {
        trv_response_free(raw)
    }

    var failure: RPCError? { trv_response_failure(raw).map { RPCError(native: $0) } }
    var headers: Metadata { Metadata(native: trv_response_headers(raw)) }
    var trailers: Metadata { Metadata(native: trv_response_trailers(raw)) }
    var body: NativeBytes { NativeBytes(owner: self, slice: trv_response_body(raw)) }
}

private let respond: @convention(c) (UnsafeMutableRawPointer?, OpaquePointer?) -> Void = { context, response in
    Resumption<NativeResponse>.resume(context, returning: NativeResponse(response!))
}

/// The handle that cancels a unary call, which may be cancelled before it has one.
private final class UnaryCancel: Sendable {
    private struct State {
        var handle: NativePointer?
        var cancelled = false
    }

    private let state = Mutex(State())

    func started(_ handle: NativePointer) {
        state.withLock { state in
            state.handle = handle
            if state.cancelled { trv_cancel(handle.raw) }
        }
    }

    func cancel() {
        state.withLock { state in
            state.cancelled = true
            if let handle = state.handle { trv_cancel(handle.raw) }
        }
    }

    deinit {
        if let handle = state.withLock({ $0.handle }) { trv_cancel_free(handle.raw) }
    }
}

/// Makes a unary call, which `start` starts, and cancels it with the task.
func unaryResponse(
    _ start: (UnsafeMutableRawPointer, @convention(c) (UnsafeMutableRawPointer?, OpaquePointer?) -> Void) ->
        OpaquePointer
) async -> NativeResponse {
    let cancel = UnaryCancel()
    return await withTaskCancellationHandler {
        await withUnsafeContinuation { continuation in
            cancel.started(NativePointer(raw: start(Resumption<NativeResponse>.retained(continuation), respond)))
        }
    } onCancel: {
        cancel.cancel()
    }
}

/// Connects a channel, which `start` starts, and returns what it failed with.
func connectFailure(
    _ start: (UnsafeMutableRawPointer, @convention(c) (UnsafeMutableRawPointer?, OpaquePointer?) -> Void) -> Void
) async -> RPCError? {
    await withUnsafeContinuation { continuation in
        start(Resumption<RPCError?>.retained(continuation)) { context, failure in
            Resumption<RPCError?>.resume(context, returning: failure.map { RPCError(taking: $0) })
        }
    }
}
