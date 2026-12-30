// The limits a call sets on its response stream: the most messages, the most bytes of them, and the
// longest wait for the next one.
import assert from "node:assert/strict";
import test from "node:test";

import { Echo, EchoResponseSchema } from "../build/interop/gen/interop_pb.js";
import { Droppable, PlainSchema, Unreliable } from "../build/test/gen/methods_pb.js";
import { createClient } from "../src/client.js";
import { encodeMessage } from "../src/compression.js";
import { encodeDatagram } from "../src/datagram.js";
import {
  FrameType,
  encodeDatagramCountFrame,
  encodeFrame,
  encodeMessageFrame,
  marshalMessage,
} from "../src/framing.js";
import { MessageStreamIntake } from "../src/message-stream-intake.js";
import { MessageStreamReader, encodeMessageStream } from "../src/message-stream.js";
import { Code } from "../src/status.js";
import { encodeStatusFrame } from "../src/wire-server.js";
import {
  concatBytes,
  deferred,
  fakeDatagrams,
  fakeTransport,
  fakeUnidirectionalStreams,
  isPending,
  isStatus,
  readerOf,
  turn,
} from "./support.js";

const response = (index) => ({ message: "response", index });
const sizeOf = (index) => marshalMessage(EchoResponseSchema, response(index)).byteLength;

/**
 * An Echo client whose calls get `count` responses, numbered from one, and then OK. `cancelled`
 * resolves with whether the client gave up the response of the last call.
 */
function responding(count, options) {
  const cancelled = deferred();
  const transport = fakeTransport(async (stream) => {
    cancelled.resolve(stream.responseCancelled);
    await stream.readRequest();
    for (let index = 1; index <= count; index += 1) {
      await stream.writeMessage(EchoResponseSchema, response(index));
    }
    await stream.writeStatus();
    await stream.finish();
  });
  return { transport, cancelled: cancelled.promise, echo: createClient(Echo, transport, options) };
}

/** The indexes of the responses received before the call failed with `error`, or ended. */
async function received(call) {
  const indexes = [];
  try {
    for await (const { index } of call) {
      indexes.push(index);
    }
    return { indexes };
  } catch (error) {
    return { indexes, error };
  }
}

const TooMany = "response stream exceeded maximum of 2 messages";

test("a response stream has at most maxResponseMessages messages", async () => {
  for (const count of [0, 2]) {
    const { echo } = responding(count);
    const call = await echo.serverStream({}, { maxResponseMessages: 2 });
    assert.deepEqual(await received(call), { indexes: count === 0 ? [] : [1, 2] });
    assert.equal((await call.status).code, Code.Ok);
  }

  const { echo, cancelled } = responding(100);
  const call = await echo.serverStream({}, { maxResponseMessages: 2 });
  const { indexes, error } = await received(call);
  assert.deepEqual(indexes, [1, 2]);
  assert.ok(isStatus(Code.ResourceExhausted, TooMany)(error), String(error));
  await assert.rejects(call.status, isStatus(Code.ResourceExhausted, TooMany));
  assert.equal(await cancelled, true, "the server hears that the call is over");

  const none = await responding(1).echo.serverStream({}, { maxResponseMessages: 0 });
  await assert.rejects(none.recvTimed(), isStatus(Code.ResourceExhausted));
});

test("the messages of a response stream add up to at most maxResponseStreamBodySize", async () => {
  const limit = sizeOf(1) + sizeOf(2);
  const exact = await responding(2).echo.serverStream({}, { maxResponseStreamBodySize: limit });
  assert.deepEqual(await received(exact), { indexes: [1, 2] });

  const { echo, cancelled } = responding(100);
  const call = await echo.serverStream({}, { maxResponseStreamBodySize: limit });
  const { indexes, error } = await received(call);
  assert.deepEqual(indexes, [1, 2]);
  const message = `response stream exceeded maximum body size of ${limit} bytes`;
  assert.ok(isStatus(Code.ResourceExhausted, message)(error), String(error));
  assert.equal(await cancelled, true);
});

test("receives of batches get the messages before a limit first", async () => {
  const { echo } = responding(100);
  const call = await echo.serverStream({}, { maxResponseMessages: 2 });
  const indexes = [];
  await assert.rejects(
    async () => {
      for await (const batch of call.batches()) {
        indexes.push(...batch.map(({ index }) => index));
      }
    },
    isStatus(Code.ResourceExhausted, TooMany),
  );
  assert.deepEqual(indexes, [1, 2]);
});

test("limits are off by default, may be defaults of the client, and null turns them off", async () => {
  const all = Array.from({ length: 50 }, (_, index) => index + 1);
  assert.deepEqual(await received(await responding(50).echo.serverStream({})), { indexes: all });

  const { echo } = responding(50, { maxResponseMessages: 2, streamIdleTimeoutMs: 60_000 });
  assert.deepEqual((await received(await echo.serverStream({}))).indexes, [1, 2]);
  const more = await echo.serverStream({}, { maxResponseMessages: 3 });
  assert.deepEqual((await received(more)).indexes, [1, 2, 3]);
  const unlimited = await echo.serverStream({}, { maxResponseMessages: null });
  assert.deepEqual(await received(unlimited), { indexes: all });
});

test("unary calls have no limits, and client-streaming ones do", async () => {
  const options = { maxResponseMessages: 0, maxResponseStreamBodySize: 0 };
  assert.equal((await responding(1).echo.unary({}, options)).index, 1);
  const call = await responding(1).echo.clientStream(options);
  await assert.rejects(call.closeAndRecv(), isStatus(Code.ResourceExhausted));
});

test("values that are no limits fail the call before it starts", async () => {
  const { echo, transport } = responding(1);
  for (const options of [
    { maxResponseMessages: -1 },
    { maxResponseMessages: 1.5 },
    { maxResponseMessages: "1" },
    { maxResponseStreamBodySize: Number.NaN },
    { maxResponseStreamBodySize: Infinity },
    { streamIdleTimeoutMs: 0 },
    { streamIdleTimeoutMs: -1 },
    { streamIdleTimeoutMs: Infinity },
    { streamIdleTimeoutMs: Number.NaN },
  ]) {
    await assert.rejects(echo.serverStream({}, options), isStatus(Code.InvalidArgument));
    await assert.rejects(echo.unary({}, options), isStatus(Code.InvalidArgument));
  }
  assert.equal(transport.opened, 0);
});

const IdleMs = 1000;
const Idle = isStatus(Code.Unavailable, "response stream idle timeout");

/** An Echo client whose timers the test ticks, and the server's side of its calls. */
function idling(t) {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const streams = [];
  const transport = fakeTransport(async (stream) => {
    streams.push(stream);
    await stream.responseCancelled;
  });
  return { echo: createClient(Echo, transport, { streamIdleTimeoutMs: IdleMs }), streams };
}

test("a receive waits at most streamIdleTimeoutMs", async (t) => {
  const { echo, streams } = idling(t);
  const call = await echo.serverStream({});
  // Nobody waits yet.
  t.mock.timers.tick(5 * IdleMs);
  for (const index of [1, 2]) {
    const receiving = call.recvTimed();
    await turn();
    t.mock.timers.tick(IdleMs - 1);
    assert.ok(await isPending(receiving));
    await streams[0].writeMessage(EchoResponseSchema, response(index));
    assert.equal((await receiving).message.index, index);
    // The application takes its time.
    await turn();
    t.mock.timers.tick(5 * IdleMs);
  }
  const receiving = call.recvTimed();
  await turn();
  t.mock.timers.tick(IdleMs - 1);
  assert.ok(await isPending(receiving));
  t.mock.timers.tick(1);
  await assert.rejects(receiving, Idle);
  await assert.rejects(call.status, Idle);
  assert.equal(await streams[0].responseCancelled, true);
});

test("the headers start the idle timeout over, and waiting for them counts", async (t) => {
  const { echo, streams } = idling(t);
  const call = await echo.bidi();
  // The upload reads ahead, which is no wait of the application's.
  t.mock.timers.tick(5 * IdleMs);
  const receiving = call.recv();
  await turn();
  t.mock.timers.tick(IdleMs - 1);
  await streams[0].writeHeaders();
  await call.headers;
  t.mock.timers.tick(IdleMs - 1);
  assert.ok(await isPending(receiving));
  t.mock.timers.tick(1);
  await assert.rejects(receiving, Idle);

  const quiet = await echo.bidi();
  const { headers } = quiet;
  t.mock.timers.tick(IdleMs);
  await assert.rejects(headers, Idle);
});

test("what arrived while the event loop was busy is no timeout", async () => {
  const writing = deferred();
  const transport = fakeTransport(async (stream) => {
    await writing.promise;
    await stream.writeMessage(EchoResponseSchema, response(1));
    await stream.responseCancelled;
  });
  const call = await createClient(Echo, transport, { streamIdleTimeoutMs: 50 }).serverStream({});
  const receiving = call.recvTimed();
  // Lets the receive start to wait, in microtasks alone, so that no timer can fire before.
  for (let i = 0; i < 100; i += 1) {
    await Promise.resolve();
  }
  // The event loop gets to this only after the timers that are due.
  setImmediate(() => writing.resolve());
  const busy = performance.now();
  while (performance.now() - busy < 100);
  assert.equal((await receiving).message.index, 1);
  await call.close();
});

// Messages that do not come on the call's stream.

const plain = (text) => encodeMessage(marshalMessage(PlainSchema, { text }));

test("messages in datagrams count toward the limits", async () => {
  const datagrams = fakeDatagrams();
  const transport = fakeTransport(async (stream) => {
    const { datagramFlow } = await stream.readRequest();
    await stream.writeHeaders();
    for (const texts of [["a"], ["b", "c", "d"]]) {
      datagrams.push(encodeDatagram(Number(datagramFlow), texts.map(plain)));
    }
    await stream.responseCancelled;
  });
  transport.datagrams = datagrams;
  const call = await createClient(Unreliable, transport).server({}, { maxResponseMessages: 2 });
  const texts = [];
  await assert.rejects(
    async () => {
      for await (const { text } of call) {
        texts.push(text);
      }
    },
    isStatus(Code.ResourceExhausted, TooMany),
  );
  assert.deepEqual(texts, ["a", "b"]);
  await transport.settled();
});

test("a limit that the STATUS runs into fails the call, not only its status", async () => {
  const datagrams = fakeDatagrams();
  const transport = fakeTransport(async (stream) => {
    const flow = Number((await stream.readRequest()).datagramFlow);
    // Without HEADERS, the messages wait for the STATUS, which finds that all of them arrived.
    datagrams.push(encodeDatagram(flow, ["a", "b", "c"].map(plain)));
    await turn();
    await stream.write(
      concatBytes([encodeDatagramCountFrame(1), encodeStatusFrame({ code: Code.Ok })]),
    );
  });
  transport.datagrams = datagrams;
  const client = createClient(Unreliable, transport, { maxResponseMessages: 2 });
  for (const receive of [
    (call) => call,
    async function* single(call) {
      for (let next; (next = await call.recvTimed()) !== undefined;) {
        yield next.message;
      }
    },
    async function* batches(call) {
      for await (const batch of call.batches()) {
        yield* batch;
      }
    },
  ]) {
    const call = await client.server({});
    const texts = [];
    await assert.rejects(
      async () => {
        for await (const { text } of receive(call)) {
          texts.push(text);
        }
      },
      isStatus(Code.ResourceExhausted, TooMany),
    );
    assert.deepEqual(texts, ["a", "b"]);
    await assert.rejects(call.status, isStatus(Code.ResourceExhausted, TooMany));
  }
  await transport.settled();
});

test("messages on message streams count toward the limits", async () => {
  const uni = fakeUnidirectionalStreams();
  const message = marshalMessage(PlainSchema, { text: "abcd" });
  const transport = fakeTransport(async (stream) => {
    const { datagramFlow } = await stream.readRequest();
    await stream.writeAnswer({ messageStreams: true });
    await stream.writeHeaders();
    for (let count = 0; count < 3; count += 1) {
      uni.push(encodeMessageStream(Number(datagramFlow), encodeMessageFrame(message)));
    }
    await stream.responseCancelled;
  });
  transport.incomingUnidirectionalStreams = uni.incomingUnidirectionalStreams;
  transport.createUnidirectionalStream = (options) => uni.createUnidirectionalStream(options);
  const client = createClient(Droppable, transport);
  const size = 2 * message.byteLength;
  for (const [options, error] of [
    [{ maxResponseMessages: 2 }, TooMany],
    [
      { maxResponseStreamBodySize: size },
      `response stream exceeded maximum body size of ${size} bytes`,
    ],
  ]) {
    const call = await client.server({}, options);
    await assert.rejects(
      async () => {
        for await (const _ of call) {
          // The limit fails the call as the third stream is read, whatever was received.
        }
      },
      isStatus(Code.ResourceExhausted, error),
    );
  }
  await transport.settled();
});

/** Has an intake with `limits` read streams that hold `frames`; returns what failed the call. */
async function readStreams(limits, streams, inflate = ({ payload }) => payload) {
  const failures = [];
  const intake = new MessageStreamIntake({
    inflate,
    maxFrameSize: 1000,
    fail: (error) => failures.push(error.statusMessage),
    limits,
  });
  for (const frames of streams) {
    // Whatever follows never arrives, so that a stream that is read to its end hangs the test.
    const bytes = encodeMessageStream(1, concatBytes(frames));
    const chunks = readerOf([bytes]);
    const reader = {
      cancel: async () => {},
      read: async () => {
        const { done, value } = await chunks.read();
        return done && failures.length === 0 && frames.at(-1).cut
          ? await new Promise(() => {})
          : { done, value };
      },
    };
    const stream = new MessageStreamReader(reader);
    await stream.readHeader();
    await intake.receive(reader, stream);
  }
  return failures;
}

/** The header of a frame whose payload never arrives. */
const cut = (type, size) =>
  Object.assign(encodeFrame(type, new Uint8Array(size)).subarray(0, 2), { cut: true });

test("a message stream over a limit fails the call before its payload is read", async () => {
  const message = encodeFrame(FrameType.Message, new Uint8Array(10));
  const bytes = "response stream exceeded maximum body size of 25 bytes";
  assert.deepEqual(await readStreams({ bodySize: 25 }, [[message], [message]]), []);
  assert.deepEqual(
    await readStreams({ bodySize: 25 }, [[message], [message], [cut(FrameType.Message, 10)]]),
    [bytes],
  );
  const one = "response stream exceeded maximum of 1 messages";
  assert.deepEqual(
    await readStreams({ messages: 1 }, [[message], [cut(FrameType.ZstdMessage, 10)]]),
    [one],
  );
  // A frame of an unknown type counts its header too.
  const unknown = encodeFrame(0x21, new Uint8Array(14));
  assert.deepEqual(await readStreams({ bodySize: 26 }, [[unknown, message]]), []);
  assert.deepEqual(await readStreams({ bodySize: 25 }, [[unknown, message]]), [bytes]);
});

test("a compressed message on a message stream counts at its decompressed size", async () => {
  const message = encodeFrame(FrameType.ZstdMessage, new Uint8Array(3));
  const inflate = () => new Uint8Array(13);
  assert.deepEqual(await readStreams({ bodySize: 26 }, [[message], [message]], inflate), []);
  assert.deepEqual(await readStreams({ bodySize: 25 }, [[message], [message]], inflate), [
    "response stream exceeded maximum body size of 25 bytes",
  ]);
});
