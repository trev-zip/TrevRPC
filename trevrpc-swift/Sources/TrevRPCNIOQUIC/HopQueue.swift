// Work that calls hand to their connection's event loop, batched: what calls queue while a hop is
// pending runs in that hop, so a busy connection pays one task on its event loop for many calls'
// work rather than one for each. A hop runs what calls queue while it runs too, up to its limit; the
// rest waits for the next hop, so that the event loop's other tasks run in between.
//
// Its other tasks, but not its socket: NIO runs tasks until none is ready before it polls the socket
// again, so hops that follow each other keep the connection from reading. The hops' limit is the room
// in their event loop's burst, which pauses once it is full (see `LoopBursts`).

import Synchronization

/// Items queued from any thread, which hops onto an event loop take in batches.
final class HopQueue<Item: Sendable>: Sendable {
    private struct State {
        var queued: [Item] = []
        /// The storage of the last batch, emptied, which the next batch runs from.
        var spare: [Item] = []
        /// A hop will run what is queued.
        var scheduled = false
        /// The hops run so far, for tests.
        var hops = 0
    }

    private let state = Mutex(State())

    /// The hops run so far, and whether a hop is scheduled, for tests.
    var hopsRun: (hops: Int, scheduled: Bool) {
        state.withLock { ($0.hops, $0.scheduled) }
    }

    /// Queues `item`, and returns whether the caller must schedule a hop to run it.
    func append(_ item: Item) -> Bool {
        state.withLock { state in
            state.queued.append(item)
            defer { state.scheduled = true }
            return !state.scheduled
        }
    }

    /// Runs what is queued, a batch at a time, until nothing is or it ran `limit` items. Returns how
    /// many it ran, and whether the caller must schedule another hop for more.
    func runHop(limit: Int, _ run: ([Item]) -> Void) -> (ran: Int, more: Bool) {
        // Two arrays take turns, the queue and the batch being run, so batches allocate nothing.
        var batch = state.withLock { state in
            state.hops += 1
            defer { state.spare = [] }
            return state.spare
        }
        var ran = 0
        while true {
            let more = state.withLock { state -> Bool? in
                if state.queued.isEmpty {
                    state.scheduled = false
                    swap(&state.spare, &batch)
                    return false
                }
                let room = limit - ran
                if room <= 0 {
                    swap(&state.spare, &batch)
                    return true
                }
                if state.queued.count <= room {
                    swap(&batch, &state.queued)
                } else {
                    batch.append(contentsOf: state.queued[..<room])
                    state.queued.removeFirst(room)
                }
                return nil
            }
            if let more { return (ran, more) }
            run(batch)
            ran += batch.count
            batch.removeAll(keepingCapacity: true)
        }
    }

    /// Takes everything queued, which no hop will run.
    func takeAll() -> [Item] {
        state.withLock { state in
            state.scheduled = false
            defer { state.queued = [] }
            return state.queued
        }
    }
}
