// Work that calls hand to their streams on the connection's event loop, batched (see `HopQueue`), so
// a busy connection pays one hop onto its event loop for many calls' writes and reads.
//
// Its hops need no pauses for the event loop to poll the socket: a stream writes only what the
// server's ACKs make room for, and reads only what arrived, so its operations run out by themselves.

import NIOCore
import NIOQUIC
import NIOQUICHelpers
import Synchronization

/// The most operations one hop onto the event loop runs.
let hopOperations = 256

/// What a call has one of its streams do on the event loop.
enum StreamOp {
    /// Hand the stack what the pending write has room for.
    case pump
    /// Take what the stack holds for the stream.
    case read
    /// Reset the send side and stop the receive side with the cancel code, where still open.
    case close
    /// Reset the send side with `code`, unless the stack took its end already.
    case resetSend(QUICApplicationErrorCode)
    /// Stop the receive side with `code`, where still open.
    case stopSending(QUICApplicationErrorCode)
}

/// Runs the ``StreamOp``s of a connection's streams on its event loop.
final class StreamOps: Sendable {
    private struct Queued {
        let stream: QUICClientStream
        let handle: QUICStreamHandle
        let op: StreamOp
    }

    private let queue = HopQueue<Queued>()
    /// The connection the operations run on, once attached.
    private let connection = Mutex<QUICStreamConnection<StreamConsumer>?>(nil)
    /// The most operations one hop runs: `hopOperations`, but for tests.
    private let hopLimit = Atomic(hopOperations)
    /// The bytes the connection's streams handed the stack and took from it, which only the event
    /// loop adds to.
    private let moved = Atomic(0)

    init() {}

    /// The bytes the connection's streams sent and received so far.
    var bytesMoved: Int { moved.load(ordering: .relaxed) }

    /// Has each hop run at most `limit` operations, for tests.
    func setHopLimit(_ limit: Int) {
        hopLimit.store(max(limit, 1), ordering: .relaxed)
    }

    /// The hops run so far, and whether a hop is scheduled, for tests.
    var hopsRun: (hops: Int, scheduled: Bool) { queue.hopsRun }

    /// Counts `count` bytes a stream handed the stack or took from it, on the event loop.
    func count(_ count: Int) {
        moved.wrappingAdd(count, ordering: .relaxed)
    }

    /// The connection the operations run on, which the stack hands over when it makes the consumer.
    func attach(_ connection: QUICStreamConnection<StreamConsumer>) {
        self.connection.withLock { $0 = connection }
    }

    /// Runs `op` on `stream`, whose stack handle is `handle`, in the connection's next batch; a
    /// stream the stack no longer has hears of it through ``QUICClientStream/gone()``.
    func run(_ op: StreamOp, on stream: QUICClientStream, handle: QUICStreamHandle) {
        guard queue.append(Queued(stream: stream, handle: handle, op: op)) else { return }
        guard let connection = connection.withLock({ $0 }) else {
            failQueued()
            return
        }
        hop(connection)
    }

    /// Runs the next batch on the event loop, and hops again, as a task of its own, while calls
    /// queued more.
    private func hop(_ connection: QUICStreamConnection<StreamConsumer>) {
        connection.withStreams { streams in self.runBatch(&streams) }.whenComplete { result in
            switch result {
            case .success(true?):
                connection.eventLoop.execute { self.hop(connection) }
            case .success(false?):
                return
            default:
                // Without a stream table, or once the event loop shut down, the batch never ran.
                self.failQueued()
            }
        }
    }

    /// Runs what is queued, on the event loop, up to the hop's limit, and returns whether operations
    /// are left for another hop.
    private func runBatch(_ streams: inout QUICStreams<StreamConsumer>) -> Bool {
        queue.runHop(limit: hopLimit.load(ordering: .relaxed)) { batch in
            for queued in batch {
                let reached = streams.withStream(handle: queued.handle) { stream, _ -> Bool in
                    queued.stream.perform(queued.op, on: &stream)
                    return true
                }
                if reached == nil { queued.stream.gone() }
            }
        }.more
    }

    /// Fails the streams of everything queued, which no batch will run.
    private func failQueued() {
        for item in queue.takeAll() { item.stream.gone() }
    }
}
