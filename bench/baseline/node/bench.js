// The load client: runs a scenario on grpc-js or connect-node for a warmup and a measured window, and
// summarizes it as the Go baseline does (see README.md). What it measures with, measure.js, and the
// scenarios, echo-operations.js, are those of TrevRPC's own Node.js client.
import { echoRequest } from "./echo-operations.js";
import { delay, GraceMs, measure, percentiles } from "./measure.js";
import { newPayload } from "./records.js";
import { ClientSockets } from "./sockets.js";
import { WireMeter } from "./wire-meter.js";

/** What a run says that measured nothing, which bench/run.py runs again. */
export const Starved = "no operation completed inside the measured window";
/** How many messages payload_bytes is the mean of. */
const PayloadSampleMessages = 100;

/**
 * Runs what config describes (see parseBenchArguments) and resolves with the result line's fields.
 * onError sees the first operation that fails. The clock of the window is now(), in milliseconds from
 * timeOrigin, by which sleep(ms) waits. graceMs after the window, the calls still running fail.
 *
 * open(config) connects, and resolves with { operation(payload, worker), a worker's operation (see
 * measure.js); encodedSize(request), the bytes of a request in the library's encoding; close() }.
 */
export async function runBench(
  config,
  open,
  {
    now = () => performance.now(),
    timeOrigin = performance.timeOrigin,
    sleep = delay,
    graceMs = GraceMs,
    onError = () => {},
  } = {},
) {
  const sockets = new ClientSockets();
  const timers = [];
  let target;
  try {
    target = await open(config);
    const payloadSize = payloadBytes(config, target);
    const start = now() + config.warmup * 1000;
    const end = start + config.duration * 1000;
    // The first-call scenarios connect all the time.
    const meter = config.scenario.startsWith("first-call")
      ? undefined
      : new WireMeter(() => sockets.bytes());
    meter?.begin(start, end);
    for (const at of [start, end]) {
      // Workers that wait through an end of the window look at the clock too late for it.
      timers.push(setTimeout(() => meter?.observe(now()), at - now()));
    }
    timers.push(setTimeout(() => sockets.destroy(), end + graceMs - now()));
    const measured = await measure({
      operations: Array.from({ length: config.concurrency }, (_, worker) =>
        target.operation(newPayload(config.payload, config.size, worker), worker),
      ),
      start,
      end,
      now,
      timeOrigin,
      slowUs: config.slowUs,
      timelineMs: config.timelineMs,
      sleep,
      meter,
      onError,
    });
    if (meter !== undefined && sockets.count !== 1) {
      console.error(`the workers used ${sockets.count} connections`);
    }
    return summarize(config, measured, {
      payloadSize,
      wireBytes: meter?.perMessage(measured.messages),
      startUnixUs: Math.round((timeOrigin + start) * 1000),
    });
  } finally {
    for (const timer of timers) {
      clearTimeout(timer);
    }
    target?.close();
    sockets.close();
  }
}

/**
 * The mean size of an EchoRequest that carries only the payload, over the first messages of worker
 * 0's, which this makes of its own.
 */
function payloadBytes({ payload, size }, { encodedSize }) {
  const messages = newPayload(payload, size, 0);
  let total = 0;
  for (let i = 0; i < PayloadSampleMessages; i++) {
    total += encodedSize(echoRequest(messages.next()));
  }
  return total / PayloadSampleMessages;
}

/** The result line of what measure() found, whose window started at startUnixUs. */
export function summarize(
  config,
  { latencies, messages, errors, slow, timeline },
  { payloadSize, wireBytes, startUnixUs },
) {
  if (latencies.length === 0 && messages === 0 && errors === 0) {
    throw new Error(Starved);
  }
  const { duration } = config;
  return {
    scenario: config.scenario,
    transport: config.transport,
    size: config.size,
    metadata_size: config.metadataSize,
    concurrency: config.concurrency,
    duration_s: duration,
    window_start_unix_us: startUnixUs,
    ops: latencies.length,
    msgs: messages,
    errors,
    ops_per_sec: latencies.length / duration,
    msgs_per_sec: messages / duration,
    bytes_per_sec: (messages / duration) * config.size,
    ...(latencies.length > 0 && { latency_us: percentiles(Float64Array.from(latencies).sort()) }),
    ...(wireBytes !== undefined && { wire_bytes_per_msg: wireBytes }),
    payload: config.payload,
    payload_bytes: payloadSize,
    compression: config.compression,
    ...(slow !== undefined && { slow }),
    ...(timeline !== undefined && { timeline }),
  };
}
