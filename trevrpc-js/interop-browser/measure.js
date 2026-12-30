// The clock of the load benchmark's JavaScript clients: counts and times the operations of a run's
// workers in its measured window (bench/README.md). It imports nothing, since the Node.js baseline
// (bench/baseline/node), which does not depend on TrevRPC, measures grpc-js and connect-node with it.

/** How long a client may take to connect. */
export const ConnectTimeoutMs = 10_000;
/**
 * What the error of a run that could not connect starts with, which bench/run.py runs again, as it
 * does for the native clients: over a lossy link, one burst can hold a TCP handshake for seconds.
 */
const Unconnected = "could not connect";
/** How long operations still running at the end of the window get to finish, as natively. */
export const GraceMs = 10_000;
/** How long a worker waits after a failed operation before the next. */
export const ErrorBackoffMs = 1;

/**
 * Runs each operation back to back on its own worker until end. An operation counts when it
 * finishes within [start, end), whenever it started: its latency in microseconds, or its failure.
 * onError sees the first failure. The messages of an operation that succeeds count when they
 * moved within [start, end), whenever it started or finished: run gets a function to call as each
 * message moves (a stream's response when it is received, a request when it is sent), and the
 * messages of an operation that calls it for none, which carries one message or learns how many
 * it delivered only when it ends, move when it finishes.
 *
 * With a positive slowUs, the result also has the slow count: how many of the counted operations
 * took longer than that many microseconds. With a positive timelineMs, it has the timeline: the
 * messages counted in each interval of that many milliseconds of [start, end), where they moved.
 * timeOrigin is the zero of now by the wall clock, in milliseconds since the Unix epoch, for the
 * timeline's start.
 *
 * With pauseMs, the operations are bursts (bench/README.md, burst-stream): each worker waits
 * pauseMs after a burst, or until the end of the window if that comes first, before the next, and
 * an operation's open(), if it has one, runs after the wait and before the burst begins. A burst
 * counts as one operation when it finishes inside the window; the latencies are the echoes', one
 * each, from the start of the burst to their arrival; and the part of each successful burst inside
 * the window adds to busy, the milliseconds the workers spent in bursts, summed over them. The
 * result then also has ops, the bursts that finished inside the window, and busy. sleep(ms)
 * resolves after that many milliseconds, for the pauses and the backoff.
 *
 * An operation may have more methods: settle() runs after run(), outside its latency, and can still
 * fail it; and of an operation that the window counts, lost() is how many messages it lost, whose
 * sum is the result's lost, and wasEarly() whether it ran from 0-RTT early data, whose count is the
 * result's earlyOps.
 *
 * With a meter, observe(at) hears the time as each operation is about to start, and moved(count) of
 * messages as they move, in the window or not, before the time is read that they count by. Messages
 * of an operation that settles are not metered.
 */
export async function measure({
  operations,
  start,
  end,
  now,
  timeOrigin = 0,
  slowUs = 0,
  timelineMs = 0,
  pauseMs,
  backoffMs = ErrorBackoffMs,
  sleep = delay,
  meter,
  onError = () => {},
}) {
  const latencies = [];
  let slow = 0;
  let ops = 0;
  let busy = 0;
  let lost = 0;
  let earlyOps = 0;
  const timeline = newTimeline({ start, end, timeOrigin, timelineMs });
  let messages = 0;
  let errors = 0;
  let failed = false;
  const inside = (at) => at >= start && at < end;
  /** Records the latency in microseconds of a counted operation, or of a burst's echo. */
  const record = (latency) => {
    latencies.push(latency);
    if (latency > slowUs) {
      slow++;
    }
  };
  /** Counts carried messages that moved at the instant at, if the window holds it. */
  const count = (at, carried) => {
    if (!inside(at)) {
      return;
    }
    messages += carried;
    timeline?.add(at, carried);
  };
  await Promise.all(
    operations.map(async (operation) => {
      // When each message of the running operation moved.
      const moments = [];
      const moved = () => {
        meter?.moved(1);
        moments.push(now());
      };
      try {
        for (let first = true; ; first = false) {
          // A pause that would outlast the window ends with it.
          if (pauseMs !== undefined && !first) {
            await sleep(Math.max(Math.min(pauseMs, end - now()), 0));
          }
          let began;
          let carried;
          let finished;
          try {
            await operation.open?.();
            began = now();
            meter?.observe(began);
            if (began >= end) {
              return;
            }
            moments.length = 0;
            carried = await operation.run(moved);
            if (moments.length === 0) {
              meter?.moved(carried);
            }
            finished = now();
            if (operation.settle !== undefined) {
              await operation.settle();
            }
          } catch (error) {
            if (!failed) {
              failed = true;
              onError(error);
            }
            if (inside(now())) {
              errors++;
            }
            await sleep(backoffMs);
            continue;
          }
          if (pauseMs !== undefined) {
            busy += Math.max(Math.min(finished, end) - Math.max(began, start), 0);
            if (inside(finished)) {
              ops++;
              for (const at of moments) {
                record((at - began) * 1000);
              }
            }
          } else if (inside(finished)) {
            record((finished - began) * 1000);
            lost += operation.lost?.() ?? 0;
            earlyOps += operation.wasEarly?.() ? 1 : 0;
          }
          if (moments.length > 0) {
            for (const at of moments) {
              count(at, 1);
            }
          } else {
            count(finished, carried);
          }
        }
      } finally {
        operation.close();
      }
    }),
  );
  return {
    latencies,
    messages,
    errors,
    ...(pauseMs !== undefined && { ops, busy }),
    ...(operations.some((operation) => operation.lost !== undefined) && { lost }),
    ...(operations.some((operation) => operation.wasEarly !== undefined) && { earlyOps }),
    ...(slowUs > 0 && { slow }),
    ...(timeline !== undefined && { timeline: timeline.result }),
  };
}

/**
 * The timeline of the window [start, end) in intervals of timelineMs, or undefined when that is 0:
 * add(at, count) counts messages at an instant inside the window, and result is the result line's.
 * timeOrigin is the clock's zero by the wall clock, in milliseconds since the Unix epoch.
 */
export function newTimeline({ start, end, timeOrigin, timelineMs }) {
  if (!(timelineMs > 0)) {
    return undefined;
  }
  const buckets = Math.ceil(Math.round((end - start) * 1000) / 1000 / timelineMs);
  const msgs = Array.from({ length: buckets }, () => 0);
  return {
    add(at, count) {
      msgs[Math.min(Math.floor((at - start) / timelineMs), buckets - 1)] += count;
    },
    result: {
      start_unix_us: Math.round((timeOrigin + start) * 1000),
      bucket_ms: timelineMs,
      msgs,
    },
  };
}

/** Resolves after ms milliseconds. */
export function delay(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/** The p50, p90, p99 and p999 of sorted values. */
export function percentiles(sorted) {
  return {
    p50: percentile(sorted, 0.5),
    p90: percentile(sorted, 0.9),
    p99: percentile(sorted, 0.99),
    p999: percentile(sorted, 0.999),
  };
}

/** The nearest-rank percentile p of sorted values, to the nanosecond. */
export function percentile(sorted, p) {
  return Math.round(sorted[Math.max(Math.ceil(p * sorted.length), 1) - 1] * 1000) / 1000;
}

/** What connect resolves with, or an error that says it could not connect. */
export async function connecting(connect) {
  try {
    return await connect();
  } catch (error) {
    throw new Error(`${Unconnected}: ${error?.message ?? String(error)}`, { cause: error });
  }
}
