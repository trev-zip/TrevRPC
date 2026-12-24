// The datagrams that calls send on one connection, batched (see `HopQueue`): each batch goes out with
// one flush, so a busy connection pays one task on its event loop, and as few packets as fit, for
// many calls' datagrams rather than one of each per datagram. Between bursts the event loop gets to
// poll the socket (see `LoopBursts`).

import NIOCore

/// Sends the datagrams of a connection's calls on its event loop.
final class DatagramSends: Sendable {
    private struct Queued {
        let datagram: ByteBuffer
        let done: @Sendable ((any Error)?) -> Void
    }

    private let channel: any NIOCore.Channel
    private let bursts: LoopBursts?
    private let queue = HopQueue<Queued>()

    /// Sends on `channel`, a swift-nio-quic connection channel, in the bursts of `bursts`, by default
    /// those that the connections of its event loop share.
    init(channel: any NIOCore.Channel, bursts: LoopBursts? = nil) {
        self.channel = channel
        self.bursts = bursts
    }

    /// The hops that sent datagrams so far, for tests.
    var hopsRun: Int { queue.hopsRun.hops }

    /// Hands `datagram` to the stack in the connection's next batch, and returns the error the
    /// stack refused it with, if it did.
    func send(_ datagram: ByteBuffer) async -> (any Error)? {
        await withCheckedContinuation { continuation in
            send(datagram) { continuation.resume(returning: $0) }
        }
    }

    /// Queues `datagram` for the connection's next batch, and has `done` told on the event loop what
    /// became of it.
    func send(_ datagram: ByteBuffer, done: @escaping @Sendable ((any Error)?) -> Void) {
        if queue.append(Queued(datagram: datagram, done: done)) {
            channel.eventLoop.execute { self.hop() }
        }
    }

    /// Sends what is queued, on the event loop, as far as the burst has room.
    private func hop() {
        let bursts = bursts ?? .current
        guard let room = bursts.room(for: { self.hop() }) else { return }
        let (sent, more) = queue.runHop(limit: room) { batch in
            for queued in batch { write(queued) }
            channel.flush()
        }
        bursts.ran(sent, on: channel.eventLoop)
        // A hop ends with more queued only once it filled the burst, so this waits for the pause.
        if more { hop() }
    }

    private func write(_ queued: Queued) {
        let promise = channel.eventLoop.makePromise(of: Void.self)
        promise.futureResult.whenComplete { result in
            switch result {
            case .success: queued.done(nil)
            case .failure(let error): queued.done(error)
            }
        }
        channel.write(queued.datagram, promise: promise)
    }
}
