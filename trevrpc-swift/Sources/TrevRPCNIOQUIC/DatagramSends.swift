// The datagrams that calls send on one connection, batched (see `HopQueue`): each batch goes out with
// one flush, so a busy connection pays one task on its event loop, and as few packets as fit, for
// many calls' datagrams rather than one of each per datagram.
//
// Between bursts the event loop gets to poll the socket. Nothing the server answers holds datagrams
// back, so calls that send faster than the event loop runs would otherwise keep it from ever
// reading: the ACKs that open the congestion window and the server's datagrams would wait in the
// socket's buffer until it overflows.

import NIOCore
import NIOPosix
import Synchronization

/// The most datagrams an event loop's connections send before it gets to poll their sockets.
let datagramBurst = 128
/// How long an event loop sends no datagrams after a burst. Any time in the future has it poll the
/// sockets; this is about what reading a few packets takes.
let datagramPause = TimeAmount.microseconds(20)

/// Paces the datagrams of an event loop's connections into bursts with a pause after each. A task
/// that is due only later leaves the event loop none that is ready, so it polls its sockets.
///
/// The connections of an event loop share one: if each paused for itself, the batches of one could
/// outlast the pause of another, and the event loop would always have a task ready.
final class DatagramBursts: Sendable {
    /// Runs its second argument on the event loop later, once the event loop polled its sockets.
    typealias Pause = @Sendable (any EventLoop, @escaping @Sendable () -> Void) -> Void

    private struct State {
        /// The datagrams sent since the last pause.
        var sent = 0
        var paused = false
        /// The hops that wait for the pause to end, in turn.
        var waiting: [@Sendable () -> Void] = []
    }

    private static let ofThread = ThreadSpecificVariable<DatagramBursts>()

    private let limit: Int
    private let pause: Pause
    private let state = Mutex(State())

    init(
        limit: Int = datagramBurst,
        pause: @escaping Pause = { eventLoop, resume in
            // An event loop that shuts down meanwhile ends the pause, and the sends that wait fail.
            eventLoop.scheduleTask(in: datagramPause) {}.futureResult.whenComplete { _ in resume() }
        }
    ) {
        self.limit = limit
        self.pause = pause
    }

    /// The one that the connections of the event loop running this share.
    static var current: DatagramBursts {
        if let bursts = ofThread.currentValue { return bursts }
        let bursts = DatagramBursts()
        ofThread.currentValue = bursts
        return bursts
    }

    /// How many datagrams `hop` may send now; `nil` during a pause, which runs `hop` again once it
    /// ends.
    func room(for hop: @escaping @Sendable () -> Void) -> Int? {
        state.withLock { state in
            guard !state.paused else {
                state.waiting.append(hop)
                return nil
            }
            return limit - state.sent
        }
    }

    /// Counts `count` datagrams sent on `eventLoop`, and begins a pause once they fill the burst.
    func sent(_ count: Int, on eventLoop: any EventLoop) {
        let full = state.withLock { state in
            state.sent += count
            guard state.sent >= limit else { return false }
            state.paused = true
            return true
        }
        if full { pause(eventLoop) { self.resume() } }
    }

    /// Ends the pause, and runs the hops that wait until they fill the next burst; the rest keep
    /// their turn.
    private func resume() {
        state.withLock { state in
            state.sent = 0
            state.paused = false
        }
        while let hop = state.withLock({ state in
            state.paused || state.waiting.isEmpty ? nil : state.waiting.removeFirst()
        }) {
            hop()
        }
    }
}

/// Sends the datagrams of a connection's calls on its event loop.
final class DatagramSends: Sendable {
    private struct Queued {
        let datagram: ByteBuffer
        let done: @Sendable ((any Error)?) -> Void
    }

    private let channel: any NIOCore.Channel
    private let bursts: DatagramBursts?
    private let queue = HopQueue<Queued>()

    /// Sends on `channel`, a swift-nio-quic connection channel, in the bursts of `bursts`, by default
    /// those that the connections of its event loop share.
    init(channel: any NIOCore.Channel, bursts: DatagramBursts? = nil) {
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
        bursts.sent(sent, on: channel.eventLoop)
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
