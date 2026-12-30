// The delivery client: requests that newer ones supersede, message options and arrival timing,
// against the in-memory WebTransport session of trevrpc-js's own tests.
import assert from "node:assert/strict";
import test from "node:test";

import { Cause, Effect, Exit, Stream } from "effect";
import { Code, TrevRpcError } from "trevrpc/client";

import { encodeMessageFrame, marshalMessage, unmarshalMessage } from "../../src/framing.js";
import { sendOrder } from "../../src/priority.js";
import { encodeStatusFrame } from "../../src/wire-server.js";
import {
  deferred,
  fakeTransport,
  fakeUnidirectionalStreams,
  isPending,
  readMessageStream,
  readRequestFrames,
  readerOf,
  turn,
} from "../../test/support.js";
import { Echo, EchoRequestSchema, EchoResponseSchema } from "../build/test/gen/echo_pb.js";
import { PositionSchema, Track } from "../build/test/gen/track_pb.js";
import { uploadAhead } from "../src/delivery.js";
import { createEffectDeliveryClient, requestWithOptions, supersedeRequests } from "../src/index.js";

/** How many message streams a call has open at most, each of which holds one message. */
const OpenStreams = 16;

const position = (name) => ({ name });

/** A request validator that rejects the messages whose text is "bad". */
const rejectBad = {
  validateFunc:
    () =>
    ({ name, message }) => {
      if (name === "bad" || message === "bad") {
        throw new TrevRpcError(Code.InvalidArgument, "bad request");
      }
    },
};

const names = (prefix, count) => Array.from({ length: count }, (_, index) => `${prefix}${index}`);

/** The typed error that a failed exit carries. */
function failure(exit) {
  assert.ok(Exit.isFailure(exit), "expected a failure");
  const error = Cause.findErrorOption(exit.cause);
  assert.ok(error._tag === "Some", `expected a typed error, got ${Cause.pretty(exit.cause)}`);
  return error.value;
}

function assertStatus(error, code) {
  assert.ok(error instanceof TrevRpcError, `expected a TrevRpcError, got ${error}`);
  assert.equal(error.code, code);
}

/**
 * A client of Track over a session with message streams, whose server accepts them and ends a call
 * once its requests ended. `streams` are those that the client opened. None of them can be written, as
 * if the network took nothing, until `unblock()`. Calls need `callOptions` for `afterAnswer`.
 */
function trackClient(options) {
  const uni = fakeUnidirectionalStreams();
  const transport = fakeTransport(async (stream) => {
    await stream.readRequest();
    await stream.writeAnswer({ messageStreams: true });
    await stream.writeHeaders();
    await readRequestFrames(stream);
    await stream.writeMessage(PositionSchema, position("done"));
    await stream.writeStatus(Code.Ok);
    await stream.finish();
  });
  transport.incomingUnidirectionalStreams = uni.incomingUnidirectionalStreams;
  transport.createUnidirectionalStream = (settings) => uni.createUnidirectionalStream(settings);

  const headers = deferred();
  const accepted = Stream.drain(Stream.fromEffect(Effect.promise(() => headers.promise)));
  const network = deferred();
  uni.writeGate = network.promise;
  return {
    track: createEffectDeliveryClient(Track, transport, options),
    callOptions: { onResponseHeaders: () => headers.resolve() },
    streams: uni.opened,
    /** Resolves once a stream was opened after the first `count`. */
    opened: (count) => {
      const reached = deferred();
      uni.onOpen = () => uni.opened.length > count && reached.resolve();
      uni.onOpen();
      return reached.promise;
    },
    unblock: () => network.resolve(),
    /** A request stream that yields `requests` once the call can have message streams. */
    afterAnswer: (requests) => Stream.concat(accepted, requests),
  };
}

/** The names in the message streams that were ended, in the order they were opened. */
async function sent(streams) {
  const ended = streams.filter((record) => record.closed);
  return Promise.all(
    ended.map(async (record) => {
      const { frame } = await readMessageStream(readerOf([record.bytes]));
      return unmarshalMessage(PositionSchema, frame.payload).name;
    }),
  );
}

for (const [kind, run] of Object.entries({
  publish: (track, requests, options) => track.publish(requests, options),
  follow: (track, requests, options) => Stream.runDrain(track.follow(requests, options)),
})) {
  test(`a supersede overtakes the messages that wait to be sent: ${kind}`, async () => {
    const { track, callOptions, streams, unblock, afterAnswer } = trackClient();
    // More than the call can have open, so that the last ones wait behind the others. Nothing can
    // be written until the call pulled the newest message, which comes after the supersede.
    const newest = deferred();
    const requests = afterAnswer(
      Stream.fromIterable([
        ...names("old", OpenStreams + 5).map(position),
        supersedeRequests(),
        position("newest"),
      ]).pipe(Stream.tap(({ name }) => Effect.sync(() => name === "newest" && newest.resolve()))),
    );
    const call = Effect.runPromise(run(track, requests, callOptions));
    await newest.promise;
    unblock();
    await call;
    assert.deepEqual(await sent(streams), ["newest"]);
  });
}

test("a supersede overtakes messages that already had to wait when it came", async () => {
  const { track, callOptions, streams, opened, unblock, afterAnswer } = trackClient();
  const stale = deferred();
  const requests = afterAnswer(
    Stream.fromIterable(names("old", OpenStreams + 5).map(position)).pipe(
      Stream.concat(
        Stream.unwrap(
          Effect.promise(() => stale.promise).pipe(
            Effect.as(Stream.make(supersedeRequests(), position("newest"))),
          ),
        ),
      ),
    ),
  );
  const full = opened(OpenStreams - 1);
  const call = Effect.runPromise(track.publish(requests, callOptions));
  await full;
  assert.equal(streams.length, OpenStreams);
  const newest = opened(OpenStreams);
  stale.resolve();
  await newest;
  unblock();
  await call;
  assert.deepEqual(await sent(streams), ["newest"]);
  assert.ok(
    streams.slice(0, OpenStreams).every((record) => record.aborted?.streamErrorCode === 1),
    "the streams of the old messages were reset",
  );
});

test("supersedes stay in order with the messages through buffering operators", async () => {
  const { track, callOptions, streams, unblock, afterAnswer } = trackClient();
  const frame = (name, options) => requestWithOptions(position(name), options);
  const requests = afterAnswer(
    Stream.make(
      frame("key1", { group: 1 }),
      frame("delta1", { group: 1, layer: 1 }),
      frame("key2", { group: 2 }),
      frame("delta2", { group: 2, layer: 1 }),
      supersedeRequests({ beforeGroup: 2 }),
      frame("late1", { group: 1 }),
      supersedeRequests({ fromLayer: 1 }),
      frame("delta3", { group: 2, layer: 1 }),
      frame("end", { group: 2 }),
    ).pipe(
      Stream.buffer({ capacity: 4 }),
      Stream.rechunk(3),
      Stream.mapEffect((request) => Effect.yieldNow.pipe(Effect.as(request)), { concurrency: 4 }),
    ),
  );
  // Nothing can be written until the call pulled the last message, which comes after every supersede.
  const last = deferred();
  const call = Effect.runPromise(
    track.publish(
      Stream.tap(requests, ({ message }) =>
        Effect.sync(() => message?.name === "end" && last.resolve()),
      ),
      callOptions,
    ),
  );
  await last.promise;
  unblock();
  await call;
  assert.deepEqual(await sent(streams), ["key2", "delta3", "end"]);
});

test("a message's urgency ranks its stream", async () => {
  const { track, callOptions, streams, unblock, afterAnswer } = trackClient();
  unblock();
  const requests = afterAnswer(
    Stream.make(requestWithOptions(position("urgent"), { urgency: 0 }), position("plain")),
  );
  await Effect.runPromise(track.publish(requests, callOptions));
  assert.deepEqual(await sent(streams), ["urgent", "plain"]);
  // A send order also counts the calls of its urgency, and more is more urgent.
  assert.ok(
    streams[0].options.sendOrder > sendOrder({}, { urgency: 1, incremental: true }),
    `send order ${streams[0].options.sendOrder}`,
  );
  assert.equal(streams[1].options, undefined);
});

test("a call stops pulling once maxWaitingRequests messages wait", async () => {
  const { track, callOptions, streams, unblock, afterAnswer } = trackClient({
    maxWaitingRequests: 3,
  });
  // Those that have a stream, those that wait, and the one that is next.
  const expected = OpenStreams + 3 + 1;
  const enough = deferred();
  const pulled = [];
  const total = OpenStreams + 20;
  const requests = afterAnswer(
    Stream.fromIterable(names("m", total)).pipe(
      Stream.rechunk(1),
      Stream.tap((name) => Effect.sync(() => pulled.push(name) === expected && enough.resolve())),
      Stream.map(position),
    ),
  );
  const call = Effect.runPromise(track.publish(requests, callOptions));
  await enough.promise;
  assert.equal(await isPending(call), true);
  assert.equal(pulled.length, expected);
  unblock();
  await call;
  assert.deepEqual(await sent(streams), names("m", total));
});

test("a supersede takes effect while maxWaitingRequests messages wait", async () => {
  const { track, callOptions, streams, opened, unblock, afterAnswer } = trackClient({
    maxWaitingRequests: 1,
  });
  const requests = afterAnswer(
    Stream.fromIterable([
      ...names("old", OpenStreams + 1).map(position),
      supersedeRequests(),
      position("newest"),
    ]),
  );
  const call = Effect.runPromise(track.publish(requests, callOptions));
  await opened(OpenStreams);
  unblock();
  await call;
  assert.deepEqual(await sent(streams), ["newest"]);
});

for (const [name, refused] of Object.entries({
  "that the validator rejects": position("bad"),
  "that does not encode": { index: -1 },
  "that is too large": position("x".repeat(2000)),
  "with a layer out of range": requestWithOptions(position("a"), { layer: 256 }),
})) {
  test(`a request ${name} is the last that the call sends`, async () => {
    const { track, callOptions, streams, unblock, afterAnswer } = trackClient({
      maxFrameSize: 1000,
      validator: rejectBad,
    });
    unblock();
    const requests = afterAnswer(
      Stream.fromIterable([position("before"), refused, ...names("after", 5).map(position)]),
    );
    const exit = await Effect.runPromiseExit(track.publish(requests, callOptions));
    assert.ok(failure(exit) instanceof TrevRpcError);
    await turn();
    // The one before may have been sent or not, as the failure cancels the call.
    assert.ok(streams.length <= 1, `${streams.length} messages were sent`);
  });
}

test("a maxWaitingRequests that is no count is refused", () => {
  for (const maxWaitingRequests of [0, -1, 1.5, Number.NaN, "3"]) {
    assert.throws(
      () => trackClient({ maxWaitingRequests }),
      (error) => error instanceof TrevRpcError && error.code === Code.InvalidArgument,
    );
  }
  trackClient({ maxWaitingRequests: Infinity });
});

// Calls whose messages travel on the call's stream.

/** A delivery client of Echo whose calls handler(serverStream) serves after the REQUEST. */
function echoClient(handler, options) {
  const transport = fakeTransport(async (stream) => {
    await stream.readRequest();
    await handler(stream);
  });
  return { transport, echo: createEffectDeliveryClient(Echo, transport, options) };
}

async function finish(stream, code = Code.Ok, message = "") {
  await stream.writeStatus(code, message);
  await stream.finish();
  await stream.stopSending();
}

const messages = (...texts) => Stream.fromIterable(texts.map((message) => ({ message })));

test("without message streams, every message arrives in order and a supersede does nothing", async () => {
  const { echo, transport } = echoClient(async (stream) => {
    const received = [];
    for (let request; (request = await stream.readMessage(EchoRequestSchema)) !== null;) {
      received.push(request.message);
    }
    await stream.writeMessage(EchoResponseSchema, { message: received.join(",") });
    await finish(stream);
  });
  const requests = Stream.make(
    { message: "a" },
    requestWithOptions({ message: "b" }, { group: 1, layer: 2, urgency: 0 }),
    supersedeRequests(),
    { message: "c" },
  );
  assert.equal((await Effect.runPromise(echo.clientStream(requests))).message, "a,b,c");
  await transport.settled();
});

const endless = Stream.map(
  Stream.iterate(0, (index) => index + 1),
  (index) => ({ message: String(index) }),
);

for (const [name, requests] of Object.entries({
  "keep coming": endless,
  "are idle": Stream.concat(messages("0"), Stream.never),
})) {
  test(`the server's outcome ends a call whose requests ${name}`, async () => {
    const { echo, transport } = echoClient(async (stream) => {
      const first = await stream.readMessage(EchoRequestSchema);
      await stream.writeMessage(EchoResponseSchema, { message: first.message });
      await finish(stream);
    });
    assert.equal((await Effect.runPromise(echo.clientStream(requests))).message, "0");
    const responses = await Effect.runPromise(Stream.runCollect(echo.bidi(requests)));
    assert.deepEqual(
      responses.map(({ message }) => message),
      ["0"],
    );
    await transport.settled();
  });
}

for (const [name, { request, code, cause }] of Object.entries({
  "a message that the validator rejects": {
    request: { message: "bad" },
    code: Code.InvalidArgument,
  },
  "a layer out of range": {
    request: requestWithOptions({ message: "a" }, { layer: 256 }),
    code: Code.Unknown,
    cause: RangeError,
  },
  "a supersede filter that is not one": {
    request: supersedeRequests({ group: 1 }),
    code: Code.Unknown,
    cause: TypeError,
  },
})) {
  test(`${name} fails the call, and nothing is sent after it`, async () => {
    const cancelled = deferred();
    const received = [];
    const { echo, transport } = echoClient(
      async (stream) => {
        stream.responseCancelled.then(cancelled.resolve);
        try {
          for (let next; (next = await stream.readMessage(EchoRequestSchema)) !== null;) {
            received.push(next.message);
          }
        } catch {
          // The client cancelled the call.
        }
      },
      { validator: rejectBad },
    );
    const requests = Stream.concat(
      Stream.make({ message: "a" }, request, { message: "after" }),
      Stream.never,
    );
    const error = failure(await Effect.runPromiseExit(echo.clientStream(requests)));
    assertStatus(error, code);
    if (cause !== undefined) {
      assert.ok(error.cause instanceof cause, `cause ${error.cause}`);
    }
    assert.equal(await cancelled.promise, true);
    await transport.settled();
    assert.ok(
      received.every((message) => message === "a"),
      `received ${received.join(", ")}`,
    );
  });
}

test("a reliable method does not read its requests ahead", async () => {
  const proceed = deferred();
  const { echo } = echoClient(async (stream) => {
    await proceed.promise;
    let count = 0;
    while ((await stream.readMessage(EchoRequestSchema)) !== null) {
      count += 1;
    }
    await stream.writeMessage(EchoResponseSchema, { message: String(count) });
    await finish(stream);
  });
  let pulled = 0;
  // More than the transport of the test holds, which is some 30 messages.
  const total = 200;
  const requests = Stream.range(1, total).pipe(
    Stream.rechunk(1),
    Stream.map((index) => {
      pulled = index;
      return { message: "chunk" };
    }),
  );
  const call = Effect.runPromise(echo.clientStream(requests));
  assert.equal(await isPending(call), true);
  assert.ok(pulled < total / 2, `pulled ${pulled} requests that the server did not read`);
  proceed.resolve();
  assert.equal((await call).message, String(total));
});

test("a failing request stream fails the call with its error and cancels it", async () => {
  const cancelled = deferred();
  const { echo } = echoClient((stream) => {
    stream.responseCancelled.then(cancelled.resolve);
  });
  const requests = Stream.concat(messages("a"), Stream.fail("no more"));
  const exit = await Effect.runPromiseExit(Stream.runDrain(echo.bidi(requests)));
  assert.equal(failure(exit), "no more");
  assert.equal(await cancelled.promise, true);
});

test("an upload is over once a send finds that the call ended, though no more requests come", async () => {
  const status = deferred();
  const call = {
    status: status.promise,
    async send() {
      status.resolve();
      await status.promise;
      throw new TrevRpcError(Code.Cancelled, "the call ended");
    },
  };
  const requests = Stream.concat(messages("a"), Stream.never);
  await Effect.runPromise(uploadAhead(call, requests, 1));
});

// Arrival timing.

const frameOf = (message) => encodeMessageFrame(marshalMessage(EchoResponseSchema, { message }));

for (const [kind, responsesOf] of Object.entries({
  serverStream: (echo) => echo.serverStream({}),
  bidi: (echo) => echo.bidi(Stream.never),
})) {
  test(`messageTiming tells when each response arrived: ${kind}`, async (t) => {
    let now = 100;
    t.mock.method(performance, "now", () => now);
    const [first, second] = [frameOf("a"), frameOf("second")];
    const received = deferred();
    const { echo, transport } = echoClient(
      async (stream) => {
        await stream.write(first);
        await received.promise;
        now = 250;
        await stream.write(second);
        await finish(stream, Code.Aborted);
      },
      { messageTiming: true },
    );
    const seen = [];
    const exit = await Effect.runPromiseExit(
      Stream.runForEach(responsesOf(echo), ({ message, timing }) =>
        Effect.sync(() => {
          seen.push([message.message, timing]);
          received.resolve();
        }),
      ),
    );
    assert.deepEqual(seen, [
      ["a", { firstByteAt: 100, lastByteAt: 100, wireSize: first.byteLength, laterBytes: 0 }],
      ["second", { firstByteAt: 250, lastByteAt: 250, wireSize: second.byteLength, laterBytes: 0 }],
    ]);
    assertStatus(failure(exit), Code.Aborted);
    await transport.settled();
  });
}

test("without messageTiming, responses are messages in the chunks that they arrived in", async () => {
  const { echo } = echoClient(async (stream) => {
    const status = encodeStatusFrame({ code: Code.Ok, message: "", metadata: {} });
    await stream.write(Buffer.concat([frameOf("a"), frameOf("b"), status]));
    await stream.finish();
  });
  const chunks = [];
  await Effect.runPromise(
    Stream.runForEachArray(echo.serverStream({}), (chunk) =>
      Effect.sync(() => chunks.push(chunk.map(({ message }) => message))),
    ),
  );
  assert.deepEqual(chunks, [["a", "b"]]);
});
