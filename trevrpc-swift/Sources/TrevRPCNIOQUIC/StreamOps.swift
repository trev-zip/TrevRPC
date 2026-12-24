// Work that calls hand to their streams on the connection's event loop, batched (see `HopQueue`), so
// a busy connection pays one hop onto its event loop for many calls' writes and reads. Between bursts
// the event loop gets to poll the socket (see `LoopBursts`).

import NIOCore
import NIOQUIC
import NIOQUICHelpers
import Synchronization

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
    /// The bursts the hops run in: those that the connections of the event loop share, but for tests.
    private let bursts = Mutex<LoopBursts?>(nil)
    /// The bytes the connection's streams handed the stack and took from it, which only the event
    /// loop adds to.
    private let moved = Atomic(0)

    init() {}

    /// The bytes the connection's streams sent and received so far.
    var bytesMoved: Int { moved.load(ordering: .relaxed) }

    /// Has the hops run in `bursts`, for tests.
    func setBursts(_ bursts: LoopBursts) {
        self.bursts.withLock { $0 = bursts }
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

    /// Runs the next batch on the event loop, and hops again while calls queued more.
    private func hop(_ connection: QUICStreamConnection<StreamConsumer>) {
        connection.withStreams { streams in self.runBatch(&streams, on: connection) }.whenComplete { result in
            switch result {
            case .success(true?):
                // A hop ends with more queued only once it filled the burst, so this waits for the
                // pause.
                self.hop(connection)
            case .success(false?):
                return
            default:
                // Without a stream table, or once the event loop shut down, the batch never ran.
                self.failQueued()
            }
        }
    }

    /// Runs what is queued, on the event loop, as far as the burst has room, and returns whether
    /// operations are left for another hop. During a pause it runs nothing, and the pause hops again
    /// once it ends.
    private func runBatch(
        _ streams: inout QUICStreams<StreamConsumer>, on connection: QUICStreamConnection<StreamConsumer>
    ) -> Bool {
        let bursts = bursts.withLock { $0 } ?? .current
        guard let room = bursts.room(for: { self.hop(connection) }) else { return false }
        let (ran, more) = queue.runHop(limit: room) { batch in
            for queued in batch {
                let reached = streams.withStream(handle: queued.handle) { stream, _ -> Bool in
                    queued.stream.perform(queued.op, on: &stream)
                    return true
                }
                if reached == nil { queued.stream.gone() }
            }
        }
        bursts.ran(ran, on: connection.eventLoop)
        return more
    }

    /// Fails the streams of everything queued, which no batch will run.
    private func failQueued() {
        for item in queue.takeAll() { item.stream.gone() }
    }
}
