// The work that calls hand to an event loop, paced so that the event loop gets to poll its sockets.
//
// NIO runs an event loop's tasks until none is ready before it polls its sockets again, and hops of
// calls' work (see `HopQueue`) can follow each other without end: calls that send faster than the
// event loop runs queue the next hop before the last one is done. Nothing holds them back soon
// enough. Datagrams wait for nothing the server answers, and streams only once the congestion window
// and what the stack queues beyond it are full, which takes longer the larger the window has grown.
// Meanwhile the ACKs that open the window and the server's answers would wait in the socket's buffer
// until it overflows.

import NIOCore
import NIOPosix
import Synchronization

/// The most operations, sent datagrams and stream operations alike, that the connections of an event
/// loop run before it gets to poll their sockets. Fewer cost throughput, and more bring back more than
/// the event loop reads in time: with 256, 64 streams sending 64-byte messages as fast as they can
/// got their echoes later and later (#1333).
let loopBurst = 128
/// How long an event loop runs no operations after a burst. Any time in the future has it poll the
/// sockets; this is about what reading a few packets takes.
let loopPause = TimeAmount.microseconds(20)
/// The most packets a connection reads each time its event loop polls. NIO's default of 4 is fewer
/// than a burst brings back, with a packet for each small write and the server's ACKs and answers to
/// them, so a connection that sends as fast as it can would fall further and further behind.
let packetsPerPoll = 128

/// Paces the operations of an event loop's connections into bursts with a pause after each. A task
/// that is due only later leaves the event loop none that is ready, so it polls its sockets.
///
/// The connections of an event loop share one, for their datagrams and their streams: if each paused
/// for itself, the work of one could outlast the pause of another, and the event loop would always
/// have a task ready.
final class LoopBursts: Sendable {
    /// Runs its second argument on the event loop later, once the event loop polled its sockets.
    typealias Pause = @Sendable (any EventLoop, @escaping @Sendable () -> Void) -> Void

    private struct State {
        /// The operations run since the last pause.
        var ran = 0
        var paused = false
        /// The hops that wait for the pause to end, in turn.
        var waiting: [@Sendable () -> Void] = []
    }

    private static let ofThread = ThreadSpecificVariable<LoopBursts>()

    private let limit: Int
    private let pause: Pause
    private let state = Mutex(State())

    init(
        limit: Int = loopBurst,
        pause: @escaping Pause = { eventLoop, resume in
            // The pause begins after the tasks that are ready now, such as those the stack queued as
            // the burst ran: they can take longer than the pause, which would be over before the
            // event loop got to poll. An event loop that shuts down meanwhile ends the pause, and the
            // work that waits fails.
            eventLoop.submit {}.whenComplete { _ in
                eventLoop.scheduleTask(in: loopPause) {}.futureResult.whenComplete { _ in resume() }
            }
        }
    ) {
        self.limit = limit
        self.pause = pause
    }

    /// The one that the connections of the event loop running this share.
    static var current: LoopBursts {
        if let bursts = ofThread.currentValue { return bursts }
        let bursts = LoopBursts()
        ofThread.currentValue = bursts
        return bursts
    }

    /// How many operations `hop` may run now; `nil` during a pause, which runs `hop` again once it
    /// ends.
    func room(for hop: @escaping @Sendable () -> Void) -> Int? {
        state.withLock { state in
            guard !state.paused else {
                state.waiting.append(hop)
                return nil
            }
            return limit - state.ran
        }
    }

    /// Counts `count` operations run on `eventLoop`, and begins a pause once they fill the burst.
    func ran(_ count: Int, on eventLoop: any EventLoop) {
        let full = state.withLock { state in
            state.ran += count
            guard state.ran >= limit else { return false }
            state.paused = true
            return true
        }
        if full { pause(eventLoop) { self.resume() } }
    }

    /// Ends the pause, and runs the hops that wait until they fill the next burst; the rest keep
    /// their turn.
    private func resume() {
        state.withLock { state in
            state.ran = 0
            state.paused = false
        }
        while let hop = state.withLock({ state in
            state.paused || state.waiting.isEmpty ? nil : state.waiting.removeFirst()
        }) {
            hop()
        }
    }
}
