// LiveBench, the service of the load benchmark's live scenarios (bench/README.md, "Live frames" and
// "Video frames"): frames on a fixed schedule until the client cancels the call.
import { setTimeout as sleep } from "node:timers/promises";

import { LiveShed } from "../build/interop/gen/live_bench_pb.js";
import { LiveMaxSize } from "../interop-browser/bench-lanes.js";
import { liveFrameSize } from "../interop-browser/live.js";
import { Code, TrevRpcError } from "../src/node/index.js";

/** The rates a client may ask for, in frames per second. */
const MinRate = 1e-3;
const MaxRate = 1e6;

function invalid(message) {
  return new TrevRpcError(Code.InvalidArgument, message);
}

/**
 * What DroppableFrames does right before frame `index` of the call that made `request`: it
 * supersedes the responses that `supersede` selects, a list of filters, all of them if it is empty,
 * or none if it is undefined, and sends the frame with the message options in `options`, if any.
 *
 * Frames that stand on their own supersede every frame still being written. Of video-shaped ones, a
 * keyframe supersedes the groups before its own, and with LIVE_SHED_LAYERS a delta frame does
 * layer 1 and above.
 */
export function droppablePlan({ gop, shed, keyframeUrgency }, index) {
  if (gop === 0) {
    return { supersede: [] };
  }
  const group = Math.floor(index / gop);
  const position = index % gop;
  if (position === 0) {
    return {
      supersede: [{ beforeGroup: group }],
      options: { group, layer: 0, urgency: keyframeUrgency },
    };
  }
  return {
    supersede: shed === LiveShed.LAYERS ? [{ fromLayer: 1 }] : undefined,
    options: { group, layer: position % 2 },
  };
}

/**
 * Yields frame i at i / rate seconds after the call started, stamped with that time by the wall
 * clock. The runtime asks for the next frame once it took the one before, so a send that waits for
 * flow control holds the later ones back, and a call behind its schedule sends what it owes at once.
 * Calls `beforeFrame(index)` right before each frame.
 */
async function* frames(request, { signal }, beforeFrame) {
  const { size, keyframeSize, rate } = request;
  if (size > LiveMaxSize || keyframeSize > LiveMaxSize) {
    throw invalid(`size and keyframe_size must be at most ${LiveMaxSize} bytes`);
  }
  if (!(rate >= MinRate && rate <= MaxRate)) {
    throw invalid(`rate must be between ${MinRate} and ${MaxRate} frames per second`);
  }
  const start = performance.now();
  const startUnixUs = (performance.timeOrigin + start) * 1000;
  // The payloads by their size, which the frames share.
  const payloads = new Map();
  for (let index = 0; ; index++) {
    const due = start + (index / rate) * 1000;
    // A timer may fire just before its time.
    for (let early = due - performance.now(); early > 0; early = due - performance.now()) {
      await sleep(Math.ceil(early), undefined, { signal });
    }
    const length = liveFrameSize(request, index);
    let payload = payloads.get(length);
    if (payload === undefined) {
      payload = new Uint8Array(length).fill(0x78);
      payloads.set(length, payload);
    }
    beforeFrame(index);
    yield {
      index: BigInt(index),
      dueUnixUs: BigInt(Math.round(startUnixUs + (index / rate) * 1e6)),
      payload,
    };
  }
}

export const liveBench = {
  frames: (request, context) => frames(request, context, () => {}),

  droppableFrames: (request, context) =>
    frames(request, context, (index) => {
      const { supersede, options } = droppablePlan(request, index);
      if (supersede !== undefined) {
        context.supersedeResponses(...supersede);
      }
      if (options !== undefined) {
        context.setMessageOptions(options);
      }
    }),
};
