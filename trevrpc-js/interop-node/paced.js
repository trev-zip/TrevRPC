// The paced scenarios of the load benchmark (bench/README.md): messages sent at a fixed rate, of
// which it counts how many come back in time, and how late.
import { delay, ErrorBackoffMs, newTimeline } from "../interop-browser/measure.js";

/** How long after its send a message's echo may arrive and still count as delivered. */
const DeadlineMs = 500;

/** The message numbered `sequence`: the number and a space in place of the start of the payload. */
export function pacedMessage(sequence, payload) {
  const prefix = `${sequence} `;
  return prefix + payload.slice(prefix.length);
}

/** The number of an echoed message, or undefined if it has none. */
export function pacedSequence(message) {
  const [digits] = /^\d+(?= )/u.exec(message) ?? [];
  return digits === undefined ? undefined : Number(digits);
}

/**
 * Keeps one Bidi stream open per worker, and sends a request asking for one echo every intervalMs
 * on it, from now until DeadlineMs after end, so that the last messages of the window are echoed
 * under the same load. Each message scheduled inside the window [start, end) is one operation:
 * delivered, with the time from its send to its echo as its latency, if that is at most DeadlineMs,
 * and lost otherwise. A sender behind its schedule sends what it owes at once. A stream that fails
 * counts one error inside the window, and the worker opens another; the messages whose time passed
 * meanwhile are lost.
 *
 * Each of workers is { open, payload }: open() resolves with a stream, and payload.next() is the
 * text of a message. The other options are measure()'s in interop-browser/measure.js, and so are the
 * fields of the result. The meter hears of an echo in time as a message that moved.
 */
export async function measurePaced({
  workers,
  intervalMs,
  start,
  end,
  now,
  timeOrigin = 0,
  slowUs = 0,
  timelineMs = 0,
  backoffMs = ErrorBackoffMs,
  sleep = delay,
  meter,
  onError = () => {},
}) {
  const timeline = newTimeline({ start, end, timeOrigin, timelineMs });
  const latencies = [];
  let slow = 0;
  let lost = 0;
  let errors = 0;
  let failed = false;
  const inside = (at) => at >= start && at < end;

  await Promise.all(
    workers.map(async ({ open, payload }) => {
      const base = now();
      const total = Math.floor((end + DeadlineMs - base) / intervalMs) + 1;
      // When each message was sent, and how long its echo took, NaN until then.
      const sent = new Float64Array(total).fill(NaN);
      const trips = new Float64Array(total).fill(NaN);
      let next = 0;

      const receive = async (call) => {
        for (;;) {
          const response = await call.recv();
          if (response === undefined) {
            return;
          }
          const arrived = now();
          const sequence = pacedSequence(response.message);
          if (!(sent[sequence] <= arrived)) {
            const beginning = JSON.stringify(response.message.slice(0, 20));
            throw new Error(`echo ${beginning} is of no message that was sent`);
          }
          if (Number.isNaN(trips[sequence])) {
            const trip = arrived - sent[sequence];
            trips[sequence] = trip;
            if (trip <= DeadlineMs) {
              meter?.moved(1);
              if (inside(arrived)) {
                timeline?.add(arrived, 1);
              }
            }
          }
        }
      };

      /** Sends the messages from `next` on one stream, until all are sent and echoed. */
      const stream = async () => {
        const call = await open();
        let isOver = false;
        const received = receive(call).finally(() => {
          isOver = true;
        });
        // It is awaited once the sending stops, which this ends.
        received.catch(() => {});
        try {
          while (next < total && !isOver) {
            const early = base + next * intervalMs - now();
            if (early > 0) {
              await sleep(early);
              if (isOver) {
                break;
              }
            }
            const message = pacedMessage(next, payload.next());
            const at = now();
            meter?.observe(at);
            sent[next] = at;
            next++;
            await call.send({ message, count: 1 });
          }
          if (!isOver) {
            await call.closeSend();
          }
          await received;
          if (next < total) {
            throw new Error("the stream ended before its requests did");
          }
        } catch (error) {
          call.close().catch(() => {});
          throw error;
        }
      };

      while (next < total) {
        try {
          await stream();
        } catch (error) {
          if (!failed) {
            failed = true;
            onError(error);
          }
          if (inside(now())) {
            errors++;
          }
          await sleep(backoffMs);
          next = Math.max(next, Math.floor((now() - base) / intervalMs) + 1);
        }
      }

      for (let sequence = 0; sequence < total; sequence++) {
        if (!inside(base + sequence * intervalMs)) {
          continue;
        }
        const trip = trips[sequence];
        if (trip <= DeadlineMs) {
          latencies.push(trip * 1000);
          slow += trip * 1000 > slowUs ? 1 : 0;
        } else {
          lost++;
        }
      }
    }),
  );
  return {
    latencies,
    messages: latencies.length,
    errors,
    lost,
    ...(slowUs > 0 && { slow }),
    ...(timeline !== undefined && { timeline: timeline.result }),
  };
}
