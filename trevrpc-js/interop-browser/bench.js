// The load benchmark's JavaScript client, which the browsers' page (bench-page.js) and Node.js
// (interop-node/bench.js) share: runs one scenario of bench/README.md for a warmup and a measured
// window, on what they connect, and summarizes it as the native clients do. It only needs the web
// platform.
import { create, toBinary } from "@bufbuild/protobuf";

import { CompressedEcho } from "../build/interop/gen/compressed_pb.js";
import { Echo, EchoRequestSchema } from "../build/interop/gen/interop_pb.js";
import { LiveBench } from "../build/interop/gen/live_bench_pb.js";
import { ValidationBench } from "../build/interop/gen/validation_bench_pb.js";
import { createRequestValidator } from "../protovalidate/src/index.js";
import { createClient } from "../src/index.js";
import {
  BurstScenarios,
  Compressions,
  LiveScenarios,
  PacedScenarios,
  ValidationScenarios,
  VideoScenarios,
} from "./bench-lanes.js";
import { interopCompression } from "./compression.js";
import {
  clientStreamOperation,
  echoOperations,
  echoRequest,
  unaryOperation,
} from "./echo-operations.js";
import { liveFrameSize, liveRequest, meanFrameSize, measureCalls } from "./live.js";
import { delay, ErrorBackoffMs, GraceMs, measure, percentiles } from "./measure.js";
import { newPayload } from "./records.js";

/**
 * How long a live call stays open past the end of the window, so that the frames due at its end
 * can still arrive.
 */
const LiveDrainMs = 500;
const PadKey = "bench-pad";
/** How many messages payloadBytes measures. */
const PayloadSampleMessages = 100;

/**
 * Runs the benchmark that input describes: { transport (what the result says), scenario, size,
 * metadataSize, metadataScope ("call", the default, or "connection"), concurrency, connections (1
 * by default), duration, warmup (seconds), messages, rate (the frames per second of the live
 * scenarios, or a worker's messages per second in the paced ones), pause (the seconds a burst
 * scenario's worker leaves its stream idle between bursts), payload (repeat, records or
 * structured), compression, dictionary (the trained dictionary in base64, for the modes that use
 * it), slowUs and timelineMs (0 leaves the result's slow count and timeline out), validation (the
 * rule set of the validation scenarios, none, standard or cel) and clientValidation ("on" checks
 * each of their requests against the rules of the rule set's request type before sending it) }.
 *
 * openTarget(input, signal) connects, and resolves with what the scenarios run on until signal
 * aborts:
 *
 * - operation(scenario, payload, messages, worker) is a worker's operation; see measure().
 * - frames(scenario, request, worker) opens a worker's live calls; see measureLive().
 * - measure(window), if there, measures the scenario instead, and resolves with what measure()
 *   does. window has measure()'s options but its operations.
 * - json says that requests are JSON objects, whose keys differ from protobuf-es's in one field.
 * - meter, if there, meters the bytes on the wire; see measure(). begin(start, end) tells it the
 *   window, and perMessage(messages) is the result's wire_bytes_per_msg, if it has one.
 * - close() closes the connections.
 *
 * Resolves with the result line's fields. onError sees the first operation that fails. now is the
 * clock of the window, in milliseconds, timeOrigin its zero by the wall clock, in milliseconds
 * since the Unix epoch, and sleep(ms) waits by it.
 */
export async function runBench(
  input,
  openTarget,
  {
    now = () => performance.now(),
    timeOrigin = performance.timeOrigin,
    sleep = delay,
    onError = () => {},
  } = {},
) {
  const abort = new AbortController();
  const target = await openTarget(input, abort.signal);
  const timers = [];
  try {
    const { json = false, meter } = target;
    const isLive = LiveScenarios.includes(input.scenario);
    // Measured before the window, and left out of the live scenarios, whose frames carry no payload.
    const payloadSize = isLive ? undefined : payloadBytes(input.payload, input.size, json);
    const start = now() + input.warmup * 1000;
    const end = start + input.duration * 1000;
    timers.push(
      setTimeout(() => abort.abort(new Error("the measured window ended")), end + GraceMs - now()),
    );
    if (meter !== undefined) {
      meter.begin(start, end);
      // Workers that wait through an end of the window look at the clock too late for it.
      for (const at of [start, end]) {
        timers.push(setTimeout(() => meter.observe(now()), at - now()));
      }
    }
    const common = {
      start,
      end,
      now,
      timeOrigin,
      slowUs: input.slowUs,
      timelineMs: input.timelineMs,
      sleep,
      meter,
      onError,
    };
    const measured = await measureTarget(input, target, common);
    // windowStartUs: when the window started by the wall clock, from which run.py measures what the
    // client and the server used in it.
    return summarize(input, {
      ...measured,
      payloadBytes: payloadSize,
      wireBytesPerMessage: meter?.perMessage(measured.messages),
      windowStartUs: Math.round((timeOrigin + start) * 1000),
    });
  } finally {
    for (const timer of timers) {
      clearTimeout(timer);
    }
    abort.abort();
    target.close();
  }
}

/** Measures the scenario of input on target in the window of common. */
function measureTarget(input, target, common) {
  const { scenario, concurrency, size, rate, messages, payload } = input;
  if (target.measure !== undefined) {
    return target.measure(common);
  }
  if (LiveScenarios.includes(scenario)) {
    const request = liveRequest(input);
    return measureLive({
      ...common,
      workers: Array.from({ length: concurrency }, (_, worker) =>
        target.frames(scenario, request, worker),
      ),
      size,
      rate,
      gop: request.gop,
      keyframeSize: request.keyframeSize,
    });
  }
  return measure({
    ...common,
    operations: Array.from({ length: concurrency }, (_, worker) =>
      target.operation(scenario, newPayload(payload, size, worker, target.json), messages, worker),
    ),
    ...(BurstScenarios.includes(scenario) && { pauseMs: input.pause * 1000 }),
  });
}

/** Runs cancel after delayMs, unless the cancel function this returns runs first. */
function setTimer(callback, delayMs) {
  const timer = setTimeout(() => callback(), delayMs);
  return () => clearTimeout(timer);
}

/**
 * Runs the live scenarios (bench/README.md, "Live frames"): each worker makes one call for the
 * whole run, from the start of the warmup until LiveDrainMs after the end of [start, end), then
 * cancels it, and records
 * when each frame arrives by the wall clock and when it was due. A call that fails counts one
 * error inside the window, and the worker makes another. The staleness samples, the frames lost
 * and the timeline are computed after the run, from the recorded arrivals.
 *
 * Each of workers is a function that opens a call given its abort signal and returns, or resolves
 * with, its frames, { index, dueUnixUs (bigint microseconds since the Unix epoch), payload }, which
 * must stop, or fail, once the signal aborts. timer(callback, delayMs) runs callback after the delay and returns
 * a function that cancels it. The wall clock is timeOrigin plus now(), in milliseconds.
 *
 * With gop, the calls' frames are video-shaped (bench/README.md, "Video frames"): the first frame
 * of each group of pictures of gop frames has keyframeSize bytes, and every frame counts once it
 * can be decoded, when it and the frames it depends on have arrived.
 *
 * Resolves with measure's fields, in the live scenarios' terms: latencies are the staleness
 * samples in microseconds, messages and ops the frames that arrived inside the window, and lost
 * the frames due inside it that never arrived. With gop, they are of the frames that could be
 * decoded, and the result also has keyframes, how long after it was due each keyframe due inside
 * the window arrived, in microseconds, and keyframesLost, how many of them never arrived. A
 * keyframe that never arrived counts at the end of its call, a lower bound: the call's own end,
 * or the end of the drain for the call the window's end cancelled.
 */
export async function measureLive({
  workers,
  size,
  rate,
  gop = 0,
  keyframeSize = 0,
  start,
  end,
  now,
  timeOrigin = 0,
  slowUs = 0,
  timelineMs = 0,
  backoffMs = ErrorBackoffMs,
  timer = setTimer,
  onError = () => {},
}) {
  const wallUs = () => Math.round((timeOrigin + now()) * 1000);
  const startUs = Math.round((timeOrigin + start) * 1000);
  const endUs = Math.round((timeOrigin + end) * 1000);
  let errors = 0;
  let failed = false;
  const calls = await Promise.all(
    workers.map(async (open) => {
      const made = [];
      while (now() < end) {
        const call = { began: wallUs(), ended: undefined, arrivals: [] };
        made.push(call);
        const stop = new AbortController();
        const cancel = timer(() => stop.abort(), Math.max(end + LiveDrainMs - now(), 0));
        try {
          for await (const frame of await open(stop.signal)) {
            const arrived = wallUs();
            const want = liveFrameSize({ size, gop, keyframeSize }, Number(frame.index));
            if (frame.payload.length !== want) {
              throw new Error(`frame has ${frame.payload.length} bytes, want ${want}`);
            }
            call.arrivals.push([arrived, Number(frame.dueUnixUs), Number(frame.index)]);
          }
          if (!stop.signal.aborted) {
            throw new Error("the call ended; the server sends frames until it is cancelled");
          }
        } catch (error) {
          // The window's end cancels the call, which then fails in its own way.
          if (!stop.signal.aborted) {
            if (!failed) {
              failed = true;
              onError(error);
            }
            if (now() >= start && now() < end) {
              errors++;
            }
            await delay(backoffMs);
          }
        } finally {
          cancel();
          call.ended = wallUs();
        }
      }
      return made;
    }),
  );

  const samples = [];
  const arrived = [];
  const keyframes = [];
  let keyframesLost = 0;
  let lost = 0;
  for (const worker of calls) {
    const measured = measureCalls(worker, rate, startUs, endUs, gop, endUs + LiveDrainMs * 1000);
    for (const sample of measured.samples) {
      samples.push(sample);
    }
    for (const at of measured.arrived) {
      arrived.push(at);
    }
    for (const latency of measured.keyframes ?? []) {
      keyframes.push(latency);
    }
    keyframesLost += measured.keyframesLost ?? 0;
    lost += measured.lost;
  }
  const buckets =
    timelineMs > 0 ? Math.ceil(Math.round((end - start) * 1000) / 1000 / timelineMs) : 0;
  const timeline = Array.from({ length: buckets }, () => 0);
  for (const at of arrived) {
    timeline[Math.min(Math.floor((at - startUs) / (timelineMs * 1000)), buckets - 1)]++;
  }
  return {
    latencies: samples,
    messages: arrived.length,
    ops: arrived.length,
    errors,
    lost,
    ...(gop > 0 && { keyframes, keyframesLost }),
    ...(slowUs > 0 && { slow: samples.filter((sample) => sample > slowUs).length }),
    ...(timelineMs > 0 && {
      timeline: { start_unix_us: startUs, bucket_ms: timelineMs, msgs: timeline },
    }),
  };
}

/**
 * The result line of what measure found, with input's description of the run. A burst scenario's
 * messages per second are those of the time in bursts: the messages over each worker's mean busy
 * time, a worker's rate within its bursts times the workers. A video scenario's result also has
 * keyframe_us, the percentiles of keyframes, the microseconds from when each was due to when it
 * arrived, or to the end of its call if it never did, if there are any; and keyframes and
 * keyframes_lost, how many keyframes were due in the window and how many of them never arrived.
 * payloadBytes, if given, is the result's payload_bytes (see payloadBytes). windowStartUs, when the
 * window started by the wall clock in microseconds since the Unix epoch, goes in the result as
 * window_start_unix_us when given, as do wireBytesPerMessage, earlyOps, how many operations ran from
 * 0-RTT early data, and bulkMessages, the responses of the bulk calls next to the paced ones.
 */
export function summarize(
  input,
  {
    latencies,
    messages,
    errors,
    slow,
    timeline,
    windowStartUs,
    ops = latencies.length,
    busy = 0,
    lost = 0,
    keyframes = [],
    keyframesLost = 0,
    payloadBytes: payloadSize,
    wireBytesPerMessage,
    earlyOps,
    bulkMessages,
  },
) {
  if (latencies.length === 0 && messages === 0) {
    throw new Error(
      `no operation completed in the ${input.duration}s measured window (${errors} failed)`,
    );
  }
  const sorted = Float64Array.from(latencies).sort();
  const seconds = input.duration;
  const burst = BurstScenarios.includes(input.scenario);
  const msgsPerSec =
    burst && busy === 0 ? 0 : messages / (burst ? busy / 1000 / input.concurrency : seconds);
  return {
    scenario: input.scenario,
    transport: input.transport,
    size: input.size,
    metadata_size: input.metadataSize,
    metadata_scope: input.metadataScope ?? "call",
    concurrency: input.concurrency,
    connections: input.connections ?? 1,
    duration_s: seconds,
    ...(windowStartUs !== undefined && { window_start_unix_us: windowStartUs }),
    ops,
    msgs: messages,
    errors,
    ops_per_sec: ops / seconds,
    msgs_per_sec: msgsPerSec,
    bytes_per_sec: msgsPerSec * meanFrameSize(input),
    // Left out when no operation finished inside the window, only messages moved there.
    ...(sorted.length > 0 && { latency_us: percentiles(sorted) }),
    ...(VideoScenarios.includes(input.scenario) &&
      keyframes.length > 0 && { keyframe_us: percentiles(Float64Array.from(keyframes).sort()) }),
    ...(VideoScenarios.includes(input.scenario) && {
      keyframes: keyframes.length,
      keyframes_lost: keyframesLost,
    }),
    ...(wireBytesPerMessage !== undefined && { wire_bytes_per_msg: wireBytesPerMessage }),
    lost,
    payload: input.payload,
    compression: input.compression,
    ...(payloadSize !== undefined && { payload_bytes: payloadSize }),
    ...(slow !== undefined && { slow }),
    ...(timeline !== undefined && { timeline }),
    ...([...LiveScenarios, ...PacedScenarios].includes(input.scenario) && { rate: input.rate }),
    ...(earlyOps !== undefined && { early_ops: earlyOps }),
    ...(bulkMessages !== undefined && { bulk_msgs: bulkMessages }),
    ...(burst && { pause_s: input.pause, busy_s: busy / 1000 }),
    ...(ValidationScenarios.includes(input.scenario) && {
      validation: input.validation,
      client_validation: input.clientValidation,
    }),
  };
}

/** The metadata that --metadata-size asks for, the bench-pad entry, or undefined for none. */
export function padMetadata({ metadataSize }) {
  return metadataSize > 0 ? { [PadKey]: "x".repeat(metadataSize) } : undefined;
}

/** The metadata of every call: what padMetadata() returns, unless the connection has it. */
export function callMetadata(input) {
  return input.metadataScope === "connection" ? undefined : padMetadata(input);
}

/**
 * The payload's mean request size, the result's payload_bytes: the mean encoded size of an
 * EchoRequest that carries only the payload, message for the repeat and records payloads and
 * records for the structured one, over the first PayloadSampleMessages messages of worker 0's
 * payload, which this makes of its own. For the JSON lanes (json) it is the byte length of the JSON
 * body they post; for the others the Protobuf encoding, which every Protobuf client reports alike.
 */
export function payloadBytes(kind, size, json) {
  const payload = newPayload(kind, size, 0, json);
  const encoder = new TextEncoder();
  let total = 0;
  for (let i = 0; i < PayloadSampleMessages; i++) {
    const request = echoRequest(payload.next());
    total += json
      ? encoder.encode(JSON.stringify(request)).length
      : toBinary(EchoRequestSchema, create(EchoRequestSchema, request)).length;
  }
  return total / PayloadSampleMessages;
}

/**
 * The validation scenarios' request around message (bench/README.md): values that keep every rule
 * of StandardBenchRequest and CelBenchRequest, as the other clients send. The three request types
 * of ValidationBench have the same fields and encoding, so this init object makes a request of
 * any of them.
 */
export function benchRequest(message) {
  return {
    requestId: "0b6e8f3c-2d4a-4e7b-9c1f-5a8d7e6b3c20",
    email: "alice@example.com",
    region: "eu-west-1",
    quantity: 3,
    tags: ["checkout", "mobile", "beta"],
    startMs: 1_790_000_000_000n,
    endMs: 1_790_000_060_000n,
    message,
  };
}

/** The ValidationBench methods of each rule set, which call with the rule set's request type. */
const ValidationMethods = Object.freeze({
  none: { unary: "unary", clientStream: "clientStream" },
  standard: { unary: "standardUnary", clientStream: "standardClientStream" },
  cel: { unary: "celUnary", clientStream: "celClientStream" },
});

/**
 * A ValidationBench client on transport. With clientValidation "on", it checks each request
 * against the buf.validate rules of its type, with @trevrpc/protovalidate, before sending it, as an
 * application with client-side validation does; with "off", it has no validator and costs nothing
 * extra. createClient compiles the rules of each request type that has some, so the first request
 * does not.
 */
export function validationClient(transport, clientValidation) {
  return createClient(ValidationBench, transport, {
    ...(clientValidation === "on" && { validator: createRequestValidator() }),
  });
}

/**
 * The validation scenarios' operations on a ValidationBench client, made as echoOperations' are,
 * on the methods of the rule set validation (none, standard or cel): unary and client-stream
 * calls that answer as Echo.Unary and Echo.ClientStream do, with benchRequest around the payload.
 * options go to every call.
 */
export function validationOperations(client, validation, options) {
  const methods = ValidationMethods[validation];
  return {
    "validation-unary": unaryOperation(
      (request) => client[methods.unary](request, options),
      benchRequest,
    ),
    "validation-client-stream": clientStreamOperation(
      () => client[methods.clientStream](options),
      benchRequest,
    ),
  };
}

/**
 * The compression settings that input's mode gives a channel, or undefined. The stream modes call
 * CompressedEcho, as the native clients do.
 */
export function channelCompression({ compression, dictionary }) {
  const mode = Compressions[compression];
  return mode.dictionary || mode.stream
    ? interopCompression(mode.dictionary ? dictionary : undefined)
    : undefined;
}

/**
 * The target (see runBench) that runs input's scenario on channels, which the workers take in turn.
 * signal, if given, ends every call; without one, closing the channels has to.
 */
export function channelTarget(input, channels, signal) {
  const metadata = callMetadata(input);
  const options = { ...(signal && { signal }), ...(metadata && { metadata }) };
  const runs = channels.map((channel) => channelRuns(input, channel, options));
  return {
    operation: (scenario, payload, count, worker) =>
      runs[worker % runs.length].operations[scenario](payload, count),
    frames: (scenario, request, worker) => async (callSignal) =>
      await runs[worker % runs.length].frames[scenario](request, {
        ...options,
        signal: signal === undefined ? callSignal : AbortSignal.any([signal, callSignal]),
      }),
    close: () => {
      for (const channel of channels) {
        channel.close();
      }
    },
  };
}

/**
 * The scenarios' operations and live calls on one channel. options go to every operation's calls; a
 * live call gets its own.
 */
function channelRuns(input, channel, options) {
  // With the generated codecs, which the services of protoc-gen-trevrpc-js carry.
  const { stream } = Compressions[input.compression];
  const echo = stream ? createClient(CompressedEcho, channel) : createClient(Echo, channel);
  const live = createClient(LiveBench, channel);
  const droppable = (request, callOptions) => live.droppableFrames(request, callOptions);
  return {
    operations: {
      ...echoOperations(echo, options),
      // Only the validation scenarios need the ValidationBench client, which compiles the rules of
      // its request types when it is made.
      ...(ValidationScenarios.includes(input.scenario) &&
        validationOperations(
          validationClient(channel, input.clientValidation),
          input.validation,
          options,
        )),
    },
    // The live scenarios' calls, which each worker keeps for the whole run: Frames on the call's
    // stream, DroppableFrames, with the video scenarios' frames, with its frames droppable.
    frames: {
      live: (request, callOptions) => live.frames(request, callOptions),
      "live-droppable": droppable,
      ...Object.fromEntries(VideoScenarios.map((scenario) => [scenario, droppable])),
    },
  };
}
