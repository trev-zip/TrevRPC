// How streamed messages cross into the addon: alone, or gathered with those that follow quickly.
import assert from "node:assert/strict";
import test from "node:test";

import { create } from "@bufbuild/protobuf";

import {
  EchoRequestCodec as codec,
  EchoRequestSchema as schema,
} from "../../build/interop/gen/interop_pb.js";
import { withCodecs } from "../../src/codec.js";
import { nativeBridge, Sent } from "../../src/node/bridge.js";
import { Code, createClient } from "../../src/node/index.js";
import { Outbox } from "../../src/node/outbox.js";
import { Outgoing } from "../../src/node/outgoing.js";
import { Echo, dial, echoClient, serve } from "./support.js";

/** Settles once the promises and ticks that are due have run, before the event loop goes on. */
const ticked = () => new Promise((resolve) => process.nextTick(resolve));

/** How far ahead of the time the last stopped clock was. */
let ahead = 0;

/**
 * Has the clock of `t` stand still but for what its advance() adds, in milliseconds, at a time long
 * after everything that was sent before, so that the next message goes at once.
 */
function stopClock(t) {
  ahead += 1000;
  let now = performance.now() + ahead;
  t.mock.method(performance, "now", () => now);
  return { advance: (milliseconds) => (now += milliseconds) };
}

/**
 * An outbox in front of an addon that records the trips it gets, each a list of what it was given:
 * `"id:message"`, with `"!"` behind one with options. `full` has the IDs of the calls without room.
 */
function newOutbox(t) {
  const clock = stopClock(t);
  const trips = [];
  const full = new Set();
  const read = (id, body) => `${id}:${codec.decode(body.slice()).message}`;
  const native = {
    buffer: undefined,
    send(id, body, tagged) {
      native.buffer = body.buffer;
      trips.push([read(id, body) + (tagged ? "!" : "")]);
      return full.has(id) ? Sent.Wait : Sent.Done;
    },
    sendGathered(words, count, bodies) {
      let at = 0;
      const trip = [];
      const last = new Map();
      for (let index = 0; index < count; index += 1) {
        const [id, length] = words.subarray(2 * index);
        trip.push(read(id, bodies.subarray(at, at + length)));
        at += length;
        last.set(id, index);
      }
      trips.push(trip);
      const ends = [...last].filter(([id]) => full.has(id)).map(([, index]) => index);
      return ends.length === 0 ? null : ends;
    },
  };
  const outbox = new Outbox(native);
  /** A call that sends messages, whose codec and validator an option replaces. */
  const newCall = (id, { isReliable = true, ...encoding } = {}) => {
    const outgoing = new Outgoing(outbox, id, isReliable);
    const { codec: ours, validate } = { codec, ...encoding };
    return (message, options) => {
      outbox.encode(schema, typeof message === "string" ? { message } : message, validate, ours);
      return outgoing.send(options);
    };
  };
  return { outbox, newCall, native, trips, full, clock };
}

test("a message goes at once, and those that follow it quickly go together", async (t) => {
  const { newCall, trips } = newOutbox(t);
  const [one, other] = [newCall(1), newCall(-2)];
  one("a");
  other("b");
  assert.deepEqual(trips.splice(0), [["1:a"], ["-2:b"]]);
  for (const send of [one, other, one, one]) {
    assert.equal(send("c"), Sent.Done);
    // A sender that awaits its sends goes on before they are sent.
    await Promise.resolve();
  }
  assert.deepEqual(trips, []);
  await ticked();
  assert.deepEqual(trips.splice(0), [["1:c", "-2:c", "1:c", "1:c"]]);
  one("d");
  await ticked();
  assert.deepEqual(trips, [["1:d"]]);
});

test("a sender that computes something for each message does not hold the last one back", (t) => {
  const { newCall, trips, clock } = newOutbox(t);
  const send = newCall(1);
  send("a");
  send("b");
  clock.advance(10);
  send("c");
  assert.deepEqual(trips.splice(0), [["1:a"], ["1:b"], ["1:c"]]);
  clock.advance(10);
  send("d");
  assert.deepEqual(trips.splice(0), [["1:d"]]);
  // Quick enough to be gathered, but not to let the first of them wait for however many there are.
  let sent = 0;
  for (; trips.length === 0; sent += 1) {
    assert.ok(sent < 100, "nothing was sent");
    clock.advance(0.09);
    send("e");
  }
  assert.equal(trips[0].length, sent);
});

test("many messages do not wait for the end of the turn", (t) => {
  const { newCall, trips } = newOutbox(t);
  const send = newCall(1);
  for (let index = 0; index <= 2000; index += 1) {
    send("");
  }
  assert.deepEqual(
    trips.splice(0).map((trip) => trip.length),
    [1, 1024],
  );
  const message = "x".repeat(8 * 1024);
  for (let index = 0; index < 9; index += 1) {
    send(message);
  }
  assert.equal(trips.length, 1);
  assert.equal(trips[0].length, 2000 - 1024 + 8);
});

test("a large message, and one with options, goes at once behind those before it", (t) => {
  const { newCall, trips, native } = newOutbox(t);
  const send = newCall(1);
  send("a");
  send("b");
  send("c", { group: 1 });
  send("d");
  const large = "x".repeat(3 << 20);
  send(large);
  assert.deepEqual(trips.splice(0), [["1:a"], ["1:b"], ["1:c!"], ["1:d"], [`1:${large}`]]);
  assert.ok(native.buffer.byteLength > 3 << 20);
  // The buffer that it needed goes once messages are small again.
  send("e");
  send("f", { group: 1 });
  send("g", { group: 1 });
  assert.deepEqual(trips, [["1:e"], ["1:f!"], ["1:g!"]]);
  assert.ok(native.buffer.byteLength < 1 << 20, `kept ${native.buffer.byteLength} bytes`);
});

test("a call without room gathers no more until it has some", async (t) => {
  const { newCall, trips, full } = newOutbox(t);
  const [send, other] = [newCall(1), newCall(2)];
  send("a");
  other("a");
  full.add(1);
  assert.equal(send("b"), Sent.Done);
  assert.equal(other("b"), Sent.Done);
  await ticked();
  trips.splice(0);
  assert.equal(send("c"), Sent.Wait);
  assert.equal(other("c"), Sent.Done);
  assert.deepEqual(trips.splice(0), [["1:c"]]);
  full.delete(1);
  assert.equal(send("d"), Sent.Done);
  assert.deepEqual(trips.splice(0), [["2:c"], ["1:d"]]);
  assert.equal(send("e"), Sent.Done);
  assert.deepEqual(trips, []);
});

test("messages that newer ones may supersede are never gathered", (t) => {
  const { newCall, trips } = newOutbox(t);
  const send = newCall(1, { isReliable: false });
  send("a");
  send("b");
  assert.deepEqual(trips, [["1:a"], ["1:b"]]);
});

test("messages are the same with and without a codec, and with one of somebody else", (t) => {
  const { newCall, trips, outbox } = newOutbox(t);
  const ours = newCall(1);
  const none = newCall(2, { codec: undefined });
  const others = newCall(3, { codec: { schema, encode: (message) => codec.encode(message) } });
  for (const message of ["a", "b", "c"]) {
    ours(message);
    none(message);
    others(message);
  }
  outbox.flush();
  assert.deepEqual(trips.slice(0, 3), [["1:a"], ["2:a"], ["3:a"]]);
  assert.deepEqual(trips.slice(3), [["1:b", "2:b", "3:b", "1:c", "2:c", "3:c"]]);
});

test("a message that is refused does not go, nor harm those around it", (t) => {
  const { newCall, trips, outbox } = newOutbox(t);
  const refused = new Error("refused");
  const send = newCall(1, {
    validate({ message }) {
      if (message === "refused") {
        throw refused;
      }
    },
  });
  send("a");
  send("b");
  assert.throws(() => send("refused"), refused);
  assert.throws(() => send({ message: "text", count: 0.5 }), { code: Code.InvalidArgument });
  send("c");
  outbox.flush();
  assert.deepEqual(trips, [["1:a"], ["1:b", "1:c"]]);
});

test("a message can send another one while it is encoded", (t) => {
  const { newCall, trips, outbox } = newOutbox(t);
  const send = newCall(1);
  send("a");
  send("b");
  const nesting = create(schema, { message: "" });
  Object.defineProperty(nesting, "message", {
    get() {
      send("nested");
      return "outer";
    },
  });
  send(nesting);
  send("c");
  outbox.flush();
  const sent = trips.flat();
  assert.deepEqual(sent.slice(0, 2), ["1:a", "1:b"]);
  assert.deepEqual(new Set(sent.slice(2, -2)), new Set(["1:nested"]));
  assert.deepEqual(sent.slice(-2), ["1:outer", "1:c"]);
});

/** Has `t` record what the calls of Node.js give the addon, by the name of the method. */
function recordTrips(t, ...names) {
  const { native } = nativeBridge();
  const order = [];
  for (const name of names) {
    const method = native[name];
    t.mock.method(native, name, (...args) => {
      order.push(...Array.from({ length: name === "sendGathered" ? args[1] : 1 }, () => name));
      return method.apply(native, args);
    });
  }
  return order;
}

for (const [name, act] of Object.entries({
  finish: (call) => call.closeSend(),
  supersede: (call) => call.supersedeRequests(),
  setPriority: (call) => call.setPriority({ urgency: 1 }),
  cancel: (call) => call.close(),
})) {
  test(`${name} comes behind the requests that were sent before it`, async (t) => {
    const echo = await echoClient(t);
    const call = await echo.bidi();
    await call.send({ message: "opened" });
    await call.recv();
    stopClock(t);
    const order = recordTrips(t, "send", "sendGathered", name);
    for (const message of ["a", "b", "c"]) {
      await call.send({ message });
    }
    await act(call);
    assert.deepEqual(order, ["send", "sendGathered", "sendGathered", name]);
    await call.close();
  });
}

test("a response that does not decode cancels behind the requests sent before it", async (t) => {
  let order;
  const broken = {
    schema: Echo.method.bidi.output,
    encode: () => assert.fail(),
    decode() {
      stopClock(t);
      order = recordTrips(t, "send", "sendGathered", "cancel");
      for (const message of ["a", "b", "c"]) {
        void call.send({ message }).catch(() => {});
      }
      throw new Error("broken");
    },
  };
  const channel = await dial(t, await serve(t));
  const call = await createClient(withCodecs({ ...Echo }, [broken]), channel).bidi();
  await call.send({ message: "opened" });
  await assert.rejects(call.recv(), { code: Code.InvalidArgument });
  assert.deepEqual(order, ["send", "sendGathered", "sendGathered", "cancel"]);
});

test("closing a channel comes behind the requests that were sent before it", async (t) => {
  const channel = await dial(t, await serve(t));
  const call = await createClient(Echo, channel).bidi();
  await call.send({ message: "opened" });
  await call.recv();
  stopClock(t);
  const order = recordTrips(t, "send", "sendGathered");
  for (const message of ["a", "b", "c"]) {
    await call.send({ message });
  }
  channel.close();
  assert.deepEqual(order, ["send", "sendGathered", "sendGathered"]);
});

for (const [name, act] of Object.entries({
  succeed: () => {},
  fail() {
    throw new Error("the handler fails");
  },
  supersede: (context) => context.supersedeResponses(),
  setPriority: (context) => context.setPriority({ urgency: 1 }),
})) {
  test(`${name} comes behind the responses that were sent before it`, async (t) => {
    const order = Promise.withResolvers();
    const echo = await echoClient(
      t,
      {
        async *serverStream(_request, context) {
          stopClock(t);
          order.resolve(recordTrips(t, "send", "sendGathered", name));
          yield { message: "a" };
          yield { message: "b" };
          yield { message: "c" };
          act(context);
        },
      },
      { onError() {} },
    );
    const received = [];
    const reading = (async () => {
      for await (const { message } of await echo.serverStream({})) {
        received.push(message);
      }
    })();
    await (name === "fail" ? assert.rejects(reading, { code: Code.Internal }) : reading);
    assert.deepEqual(received, ["a", "b", "c"]);
    assert.deepEqual((await order.promise).slice(0, 4), [
      "send",
      "sendGathered",
      "sendGathered",
      name,
    ]);
  });
}

for (const transport of ["quic", "qmux"]) {
  test(`gathered messages arrive in order in each of many calls over ${transport}`, async (t) => {
    const echo = await echoClient(t, {}, { channel: { transports: [transport] } });
    // Most are gathered, and some go alone.
    const messages = Array.from({ length: 500 }, (_, index) =>
      `${index} `.repeat(index % 100 === 99 ? 10_000 : 1),
    );
    await Promise.all(
      Array.from({ length: 16 }, async (_, id) => {
        const call = await echo.bidi();
        const sending = call.sendAll(messages.map((message) => ({ message: `${id} ${message}` })));
        const received = [];
        for await (const { message } of call) {
          received.push(message);
        }
        await sending;
        assert.deepEqual(
          received,
          messages.map((message) => `${id} ${message}`),
        );
      }),
    );
  });
}

test("a gathered message of a call that is over fails the next send, not another call", async (t) => {
  const released = Promise.withResolvers();
  const echo = await echoClient(t, {
    async *bidi(requests) {
      for await (const { message } of requests) {
        if (message === "end") {
          released.resolve();
          return;
        }
        yield { message };
      }
    },
  });
  const [ending, other] = [await echo.bidi(), await echo.bidi()];
  for (const call of [ending, other]) {
    await call.send({ message: "opened" });
    await call.recv();
  }
  await ending.send({ message: "end" });
  await released.promise;
  await assert.rejects(
    async () => {
      for (;;) {
        await ending.send({ message: "late" });
      }
    },
    { code: Code.Cancelled },
  );
  await other.send({ message: "still" });
  assert.equal((await other.recv()).message, "still");
  await other.close();
});
