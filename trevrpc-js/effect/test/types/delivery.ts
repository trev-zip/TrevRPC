import type { MessageInitShape } from "@bufbuild/protobuf";
import { Effect, Stream } from "effect";
import type { CallOptions, MessageTiming, Transport, TrevRpcError } from "trevrpc/client";

import { Echo, EchoRequestSchema, type EchoResponse } from "../../build/test/gen/echo_pb.js";
import {
  createEffectClient,
  createEffectDeliveryClient,
  requestWithOptions,
  supersedeRequests,
  type EffectDeliveryClient,
  type TimedResponse,
} from "../../src/index.js";
import { exact } from "./exact.js";

declare const transport: Transport;
declare const failing: Stream.Stream<MessageInitShape<typeof EchoRequestSchema>, "failed", "R">;

const echo = createEffectDeliveryClient(Echo, transport, { maxWaitingRequests: 32 });
echo satisfies EffectDeliveryClient<typeof Echo>;
const timed = createEffectDeliveryClient(Echo, transport, { messageTiming: true, timeoutMs: 1 });
timed satisfies EffectDeliveryClient<typeof Echo, true>;

const frames = Stream.make(1, 2).pipe(
  Stream.flatMap((group) =>
    Stream.make(
      supersedeRequests({ beforeGroup: group }, { fromLayer: 1 }),
      requestWithOptions({ message: "key" }, { group, urgency: 0 }),
      { message: "plain" },
    ),
  ),
);

const positions = Stream.make({ message: "a" }).pipe(
  Stream.flatMap((position) =>
    position.message === "a" ? Stream.make(supersedeRequests(), position) : Stream.make(position),
  ),
);
exact<Effect.Effect<EchoResponse, TrevRpcError>>()(echo.clientStream(positions));

// Request streams yield messages and instructions, and calls return what they do otherwise.
exact<Effect.Effect<EchoResponse, TrevRpcError>>()(echo.unary({ message: "hi" }));
exact<Effect.Effect<EchoResponse, TrevRpcError>>()(echo.clientStream(frames));
exact<Effect.Effect<EchoResponse, TrevRpcError | "failed", "R">>()(echo.clientStream(failing));
exact<Stream.Stream<EchoResponse, TrevRpcError>>()(echo.serverStream({}));
exact<Stream.Stream<EchoResponse, TrevRpcError>>()(echo.bidi(frames));
exact<Stream.Stream<EchoResponse, TrevRpcError | "failed", "R">>()(echo.bidi(failing));

// With messageTiming, response streams yield messages with their timing.
exact<Stream.Stream<TimedResponse<EchoResponse>, TrevRpcError>>()(timed.serverStream({}));
exact<Stream.Stream<TimedResponse<EchoResponse>, TrevRpcError>>()(timed.bidi(frames));
exact<Effect.Effect<EchoResponse, TrevRpcError>>()(timed.clientStream(frames));
const timings = Stream.map(timed.serverStream({}), ({ timing }) => timing);
exact<Stream.Stream<MessageTiming, TrevRpcError>>()(timings);

// @ts-expect-error The message in the wrapper is a request.
echo.clientStream(Stream.make(requestWithOptions({ message: 1 }, {})));
// @ts-expect-error A supersede filter is of a group or of a layer.
supersedeRequests({ group: 1 });
// @ts-expect-error Whether responses have a timing is up to the client, not to the call.
echo.serverStream({}, { messageTiming: true });

// The other client takes no instructions, and its responses have no timing.
const plain = createEffectClient(Echo, transport, { messageTiming: true });
// @ts-expect-error Only a delivery client takes them.
plain.clientStream(frames);
exact<Stream.Stream<EchoResponse, TrevRpcError>>()(plain.serverStream({}));
const options: CallOptions = { messageTiming: true };
exact<Stream.Stream<EchoResponse, TrevRpcError>>()(plain.serverStream({}, options));
