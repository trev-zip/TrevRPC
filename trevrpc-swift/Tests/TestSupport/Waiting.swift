// Waiting for state that signals nobody, as a weak reference that goes away.

/// Waits until `condition` holds, giving way to other tasks between checks. It has no time limit of
/// its own: it ends with the test it runs in, whose suite sets one.
public func until(_ condition: () -> Bool) async throws {
    while !condition() {
        try Task.checkCancellation()
        await Task.yield()
    }
}

/// How `operation` ends, on a task of its own: what it returned, or the error it threw. A test that
/// is cancelled, as by its time limit, waits no longer, even for an operation that never ends; it
/// gets `nil`.
public struct Attempt<Value: Sendable>: Sendable {
    private let results: AsyncStream<Result<Value, any Error>>

    public init(_ operation: @escaping @Sendable () async throws -> Value) {
        let (results, continuation) = AsyncStream.makeStream(of: Result<Value, any Error>.self)
        self.results = results
        Task {
            do {
                continuation.yield(.success(try await operation()))
            } catch {
                continuation.yield(.failure(error))
            }
            continuation.finish()
        }
    }

    public var result: Result<Value, any Error>? {
        get async { await results.first { _ in true } }
    }
}
