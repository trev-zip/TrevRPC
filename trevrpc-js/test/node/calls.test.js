// Calls between the client and the server of Node.js, whose ends are both this package. The interop
// scenarios check them against the other runtimes.
import assert from "node:assert/strict";
import test from "node:test";

import { DroppableEcho, UnreliableEcho } from "../../build/interop/gen/unreliable_pb.js";
import { withCodecs } from "../../src/codec.js";
import { Sent, nativeBridge } from "../../src/node/bridge.js";
import { HttpExchange } from "../../src/node/http.js";
import { Incoming } from "../../src/node/incoming.js";
import { Code, TrevRpcError, createClient } from "../../src/node/index.js";
import { Echo, aborted, dial, echoClient, serve, until } from "./support.js";

const text = (value) => new TextDecoder().decode(value);
const failsWith = (code, statusMessage) => (error) => {
  assert.ok(error instanceof TrevRpcError, String(error?.stack));
  assert.equal(error.code, code, error.message);
  if (statusMessage !== undefined) {
    assert.equal(error.statusMessage, statusMessage);
  }
  return true;
};

for (const transport of ["quic", "qmux"]) {
  test(`every kind of call works over ${transport}`, async (t) => {
    const served = await serve(t);
    const channel = await dial(t, served, { transports: [transport] });
    assert.equal(channel.transport, transport);
    const echo = createClient(Echo, channel);

    assert.equal((await echo.unary({ message: "hello" })).message, "hello");

    const upload = await echo.clientStream();
    await upload.sendAll([{ message: "a" }, { message: "b" }]);
    const uploaded = await upload.closeAndRecv();
    assert.deepEqual([uploaded.message, uploaded.index], ["ab", 2]);

    const indexes = [];
    const stream = await echo.serverStream({ message: "s", count: 1000 });
    for await (const response of stream) {
      indexes.push(response.index);
    }
    assert.deepEqual(
      indexes,
      Array.from({ length: 1000 }, (_, index) => index),
    );
    assert.equal((await stream.status).code, Code.Ok);

    const call = await echo.bidi();
    for (const message of ["1", "2"]) {
      await call.send({ message });
      assert.equal((await call.recv()).message, message);
    }
    await call.closeSend();
    assert.equal(await call.recv(), undefined);
    await assert.rejects(call.send({ message: "3" }), failsWith(Code.FailedPrecondition));

    const stats = await channel.connectionStats();
    assert.equal(stats.transport, transport);
    assert.equal(typeof stats.smoothedRtt, "number");
  });
}

test("concurrent calls each get their own response", async (t) => {
  const echo = await echoClient(
    t,
    {
      async unary({ message }) {
        await new Promise((resolve) => setTimeout(resolve, Math.random() * 5));
        return { message };
      },
    },
    { maxStreamsPerConnection: 1000 },
  );
  const messages = Array.from({ length: 500 }, (_, index) => `message ${index}`);
  const responses = await Promise.all(messages.map((message) => echo.unary({ message })));
  assert.deepEqual(
    responses.map((response) => response.message),
    messages,
  );
});

test("messages of every size survive, however they share buffers", async (t) => {
  const echo = await echoClient(t);
  const sizes = [0, 1, 100, 16_000, 16_384, 20_000, 65_536, 1 << 20, 3 << 20];
  const messages = sizes.map((size, index) => String(index).repeat(size));
  await Promise.all(
    messages.map(async (message) => {
      assert.ok((await echo.unary({ message })).message === message);
    }),
  );
  const call = await echo.bidi();
  const received = [];
  const reading = (async () => {
    for await (const { message } of call) {
      received.push(message);
    }
  })();
  await call.sendAll(messages.map((message) => ({ message })));
  await reading;
  assert.ok(received.every((message, index) => message === messages[index]));
  assert.equal(received.length, messages.length);
});

test("a message above the limit is refused by the side that sends it", async (t) => {
  const errors = [];
  const echo = await echoClient(
    t,
    { unary: ({ count }) => ({ message: "x".repeat(count) }) },
    { client: { maxFrameSize: 1000 }, maxFrameSize: 5000, onError: (error) => errors.push(error) },
  );
  await assert.rejects(
    echo.unary({ message: "x".repeat(1000) }),
    failsWith(Code.ResourceExhausted),
  );
  const call = await echo.bidi();
  await assert.rejects(call.send({ message: "x".repeat(1000) }), failsWith(Code.ResourceExhausted));
  await call.send({ message: "still open" });
  assert.equal((await call.recv()).message, "still open");
  await call.close();
  await assert.rejects(echo.unary({ count: 6000 }), failsWith(Code.ResourceExhausted));
  await assert.rejects(echo.unary({ count: 3000 }), failsWith(Code.ResourceExhausted));
  assert.deepEqual(errors, []);
});

test("a channel and a server can take larger messages than by default", async (t) => {
  const maxFrameSize = 10 << 20;
  const echo = await echoClient(t, {}, { maxFrameSize, channel: { maxFrameSize } });
  const message = "x".repeat(8 << 20);
  assert.ok((await echo.unary({ message })).message === message);
  await assert.rejects(
    echo.unary({ message }, { maxFrameSize: 1 << 20 }),
    failsWith(Code.ResourceExhausted),
  );
});

test("a channel and a server each send with the congestion controller they were given", async (t) => {
  const message = "x".repeat(1 << 20);
  for (const [client, server] of [
    ["bbr3", "cubic"],
    ["cubic", "bbr3"],
    ["bbr3", "bbr3"],
  ]) {
    const echo = await echoClient(
      t,
      {},
      { congestionController: server, channel: { congestionController: client } },
    );
    assert.ok((await echo.unary({ message })).message === message, `${client} to ${server}`);
  }
});

test("an unknown congestion controller is refused", async (t) => {
  const served = await serve(t);
  await assert.rejects(
    dial(t, served, { congestionController: "reno" }),
    failsWith(Code.InvalidArgument),
  );
  await assert.rejects(
    async () => serve(t, {}, { congestionController: "reno" }),
    failsWith(Code.InvalidArgument),
  );
});

test("headers, trailers and the context of a call reach both sides", async (t) => {
  let context;
  const echo = await echoClient(t, {
    unary(request, received) {
      context = received;
      assert.equal(text(context.metadata.token), "secret");
      assert.match(context.remoteAddress.address, /^127\./);
      assert.equal(typeof context.connectionStats().smoothedRtt, "number");
      assert.ok(context.timeRemainingMs > 1000 && context.timeRemainingMs <= 5000);
      assert.deepEqual(context.priority, { urgency: 1, incremental: false });
      context.setResponseHeader("Kept", new Uint8Array([1, 2]));
      context.setResponseMetadata("trailer", "t");
      return request;
    },
  });
  let headers;
  let trailers;
  await echo.unary(
    { message: "m" },
    {
      metadata: { token: "secret" },
      timeoutMs: 5000,
      priority: { urgency: 1 },
      onResponseHeaders: (received) => (headers = received),
      onResponseMetadata: (received) => (trailers = received),
    },
  );
  assert.deepEqual([...headers.kept], [1, 2]);
  assert.equal(text(trailers.trailer), "t");
  assert.equal(context.method, "/trevrpc.interop.v1.Echo/Unary");
  assert.equal(context.service, "trevrpc.interop.v1.Echo");
  assert.equal(context.name, "Unary");
  assert.equal(context.kind, "unary");
  assert.equal(context.transport, "quic");
  assert.equal(context.earlyData, false);
  assert.equal(context.signal.aborted, false);
});

test("a handler sends its headers before its first response if it says so", async (t) => {
  const release = Promise.withResolvers();
  const echo = await echoClient(t, {
    async *serverStream(_request, context) {
      context.setResponseHeader("early", "1");
      context.sendHeaders();
      assert.throws(
        () => context.setResponseHeader("late", "1"),
        failsWith(Code.FailedPrecondition),
      );
      await release.promise;
      yield { message: "m" };
      context.setResponseMetadata("done", "1");
    },
  });
  const stream = await echo.serverStream({});
  assert.equal(text((await stream.headers).early), "1");
  release.resolve();
  assert.equal((await stream.recvAvailable()).length, 1);
  assert.equal(await stream.recvAvailable(), undefined);
  assert.equal(text((await stream.status).metadata.done), "1");
});

test("a header set after the first response throws, whether or not there were any before", async (t) => {
  const thrown = [];
  const echo = await echoClient(t, {
    async *serverStream({ count }, context) {
      if (count === 1) {
        context.setResponseHeader("early", "1");
      }
      yield { index: 0 };
      try {
        context.setResponseHeader("late", "1");
      } catch (error) {
        thrown.push(error.code);
      }
      yield { index: 1 };
    },
  });
  for (const count of [0, 1]) {
    const stream = await echo.serverStream({ count });
    const indexes = [];
    for await (const { index } of stream) {
      indexes.push(index);
    }
    assert.deepEqual(indexes, [0, 1]);
    assert.deepEqual(Object.keys(await stream.headers), count === 1 ? ["early"] : []);
  }
  assert.deepEqual(thrown, [Code.FailedPrecondition, Code.FailedPrecondition]);
});

test("a status that a handler throws reaches the client, and any other error only as internal", async (t) => {
  const errors = [];
  const secret = new Error("secret");
  const echo = await echoClient(
    t,
    {
      unary({ message }) {
        throw message === "status"
          ? new TrevRpcError(
              Code.NotFound,
              "missing",
              { why: new Uint8Array([7]) },
              { details: [{ type: "x.Y", value: new Uint8Array([1]) }] },
            )
          : secret;
      },
      async *serverStream() {
        yield { message: "first" };
        throw secret;
      },
      // Not an iterable.
      bidi: () => ({}),
      // Not a message.
      clientStream: () => ({ index: "five" }),
    },
    { onError: (error, context) => errors.push([error, context.name]) },
  );
  await assert.rejects(echo.unary({ message: "status" }), (error) => {
    failsWith(Code.NotFound, "missing")(error);
    assert.deepEqual([...error.metadata.why], [7]);
    assert.equal(error.details[0].type, "x.Y");
    return true;
  });
  assert.deepEqual(errors, []);
  await assert.rejects(echo.unary({}), failsWith(Code.Internal, "internal server error"));
  const stream = await echo.serverStream({});
  const received = [];
  await assert.rejects(async () => {
    for await (const { message } of stream) {
      received.push(message);
    }
  }, failsWith(Code.Internal));
  assert.deepEqual(received, ["first"]);
  await assert.rejects((await echo.bidi()).recv(), failsWith(Code.Internal));
  await assert.rejects((await echo.clientStream()).closeAndRecv(), failsWith(Code.Internal));
  assert.deepEqual(
    errors.map(([error, name]) => [error === secret ? "secret" : error.name, name]),
    [
      ["secret", "Unary"],
      ["secret", "ServerStream"],
      ["TypeError", "Bidi"],
      ["TypeError", "ClientStream"],
    ],
  );
});

test("a method without a handler is Unimplemented", async (t) => {
  const echo = await echoClient(t, { unary: undefined });
  await assert.rejects(echo.unary({}), failsWith(Code.Unimplemented));
});

test("aborting a call cancels it on the server", async (t) => {
  const contexts = [];
  let finished = 0;
  const echo = await echoClient(t, {
    async unary(_request, context) {
      contexts.push(context);
      await new Promise((resolve) => context.signal.addEventListener("abort", resolve));
      finished += 1;
      return {};
    },
    async *bidi(requests, context) {
      contexts.push(context);
      try {
        yield { message: "started" };
        await assert.rejects(requests.recv(), failsWith(Code.Cancelled));
      } finally {
        finished += 1;
      }
    },
  });
  const controller = new AbortController();
  const unary = echo.unary({}, { signal: controller.signal });
  const call = await echo.bidi({ signal: controller.signal });
  assert.equal((await call.recv()).message, "started");
  await until(() => contexts.length === 2);
  controller.abort(new Error("enough"));
  await assert.rejects(unary, failsWith(Code.Cancelled));
  await assert.rejects(call.recv(), failsWith(Code.Cancelled));
  await assert.rejects(call.send({}), failsWith(Code.Cancelled));
  await assert.rejects(call.status, (error) => error.cause.message === "enough");
  await until(() => finished === 2, "the handlers' ends");
  for (const context of contexts) {
    assert.equal(context.signal.reason.code, Code.Cancelled);
    assert.match(context.remoteAddress.address, /^127\./);
  }
  await assert.rejects(echo.unary({}, { signal: controller.signal }), failsWith(Code.Cancelled));
  await assert.rejects(echo.bidi({ signal: controller.signal }), failsWith(Code.Cancelled));
});

test("a handler that ignores that its call was cancelled counts towards the limit", async (t) => {
  const release = Promise.withResolvers();
  const contexts = [];
  const echo = await echoClient(
    t,
    {
      async unary({ message }, context) {
        if (message === "slow") {
          contexts.push(context);
          await release.promise;
        }
        return { message };
      },
    },
    { maxConcurrentRequests: 1 },
  );
  const controller = new AbortController();
  const slow = echo.unary({ message: "slow" }, { signal: controller.signal });
  await until(() => contexts.length === 1, "the first call");
  controller.abort();
  await assert.rejects(slow, failsWith(Code.Cancelled));
  await until(() => contexts[0].signal.aborted, "its end on the server");
  // It still knows about its connection.
  assert.equal(typeof contexts[0].connectionStats().smoothedRtt, "number");
  await assert.rejects(echo.unary({}), failsWith(Code.Unavailable, "too many concurrent RPCs"));
  release.resolve();
  assert.equal((await echo.unary({ message: "next" })).message, "next");
});

/**
 * Counts the messages that `messages(total)`, a generator, yields in one turn of the event loop,
 * until the test ends. `most()` returns the most there were since the last time.
 */
function countPerTurn(t) {
  let yielded = 0;
  let most = 0;
  let isDone = false;
  const turn = () => {
    yielded = 0;
    if (!isDone) {
      setImmediate(turn);
    }
  };
  t.after(() => (isDone = true));
  turn();
  return {
    *messages(total) {
      for (let index = 0; index < total; index += 1) {
        yielded += 1;
        most = Math.max(most, yielded);
        yield { index };
      }
    },
    most() {
      const counted = most;
      most = 0;
      return counted;
    },
  };
}

/** Receives everything that `messages` yields and returns how many there were. */
async function drain(messages) {
  let count = 0;
  for await (const _ of messages) {
    count += 1;
  }
  return count;
}

test("a stream that never waits lets the event loop turn", async (t) => {
  const total = 20_000;
  const counter = countPerTurn(t);
  const echo = await echoClient(t, {
    serverStream: () => counter.messages(total),
    clientStream: async (requests) => ({ index: await drain(requests) }),
  });
  assert.equal(await drain(await echo.serverStream({})), total);
  let most = counter.most();
  assert.ok(most <= 128, `the handler yielded ${most} responses in one turn`);
  const upload = await echo.clientStream();
  await upload.sendAll(counter.messages(total));
  assert.equal((await upload.closeAndRecv()).index, total);
  most = counter.most();
  assert.ok(most <= 128, `the client sent ${most} requests in one turn`);
});

test("a stream that waits after every message lets the event loop turn", async (t) => {
  // Droppable messages wait for room one by one, which may come several times in one turn.
  const total = 5_000;
  const counter = countPerTurn(t);
  let received;
  const bidi = async function* (requests) {
    received = await drain(requests);
    yield* counter.messages(total);
  };
  const served = await serve(t, {}, { services: [[DroppableEcho, { bidi }]] });
  const call = await createClient(DroppableEcho, await dial(t, served)).bidi();
  await call.sendAll(counter.messages(total));
  await call.closeSend();
  assert.equal(await drain(call), total);
  assert.equal(received, total);
  const most = counter.most();
  assert.ok(most <= 128, `${most} messages were sent in one turn`);
});

test("room that comes within the turn does not keep a sender in it", async (t) => {
  // An addon that has the sender wait after every part, and has room again at once.
  const total = 1_000;
  let sent = 0;
  const ended = Promise.withResolvers();
  const native = {
    consumed() {},
    respondHead() {},
    respondPart() {
      sent += 1;
      queueMicrotask(() => exchange.room());
      return Sent.Wait;
    },
    respondEnd: (_id, failed) => ended.resolve(failed),
  };
  const head = Buffer.concat(
    ["GET", "localhost", "/", "h3"].map((string) => {
      const length = Buffer.alloc(4);
      length.writeUInt32LE(string.length);
      return Buffer.concat([length, Buffer.from(string)]);
    }),
  );
  const exchange = new HttpExchange({ native, forget() {}, touch() {} }, 1, head, (error) => {
    throw error;
  });
  const counter = countPerTurn(t);
  const parts = counter.messages(total).map(() => new Uint8Array(1));
  await exchange.run(() => new Response(ReadableStream.from(parts)));
  assert.equal(await ended.promise, false);
  assert.equal(sent, total);
  const most = counter.most();
  assert.ok(most <= 128, `${most} parts were sent in one turn`);
});

test("leaving the loop over the responses cancels the call, and ends its generator", async (t) => {
  const ended = Promise.withResolvers();
  let sent = 0;
  const echo = await echoClient(t, {
    async *serverStream() {
      try {
        for (;;) {
          yield { index: sent };
          sent += 1;
        }
      } finally {
        ended.resolve();
      }
    },
  });
  const stream = await echo.serverStream({});
  for await (const { index } of stream) {
    if (index === 10) {
      break;
    }
  }
  await ended.promise;
  await assert.rejects(stream.status, failsWith(Code.Cancelled));
});

for (const [transport, kind] of [
  ["quic", "clientStream"],
  ["quic", "bidi"],
  ["qmux", "clientStream"],
  ["qmux", "bidi"],
]) {
  test(`the end of a ${kind} call over ${transport} is one event, with why`, async (t) => {
    // What a handler waiting for requests sees, whichever of the addon's tasks hears of the end first.
    const adopt = t.mock.method(nativeBridge(), "adopt");
    let heard;
    const handler = async (requests, { signal }) => {
      const error = await requests.recv().catch((thrown) => thrown);
      heard.resolve({ error, isAborted: signal.aborted, reason: signal.reason });
      return {};
    };
    const served = await serve(
      t,
      {
        clientStream: handler,
        async *bidi(requests, context) {
          yield await handler(requests, context);
        },
      },
      { maxFrameSize: 2000 },
    );
    const channel = await dial(t, served, { transports: [transport] });
    const client = createClient(Echo, channel, { maxFrameSize: 10_000 });
    for (let round = 0; round < 40; round += 1) {
      for (const [ends, code] of [
        [({ controller }) => controller.abort(), Code.Cancelled],
        [({ call }) => call.send({ message: "x".repeat(5000) }), Code.ResourceExhausted],
      ]) {
        heard = Promise.withResolvers();
        const controller = new AbortController();
        const before = adopt.mock.callCount();
        const call = await client[kind]({ signal: controller.signal });
        call.status.catch(() => {});
        await until(() => adopt.mock.callCount() > before, "the call's arrival");
        const [, arrived] = adopt.mock.calls.at(-1).arguments;
        const ended = t.mock.method(arrived, "ended");
        ends({ controller, call })?.catch(() => {});
        const { error, isAborted, reason } = await heard.promise;
        assert.ok(isAborted);
        assert.equal(error, reason);
        assert.equal(reason.code, code, String(reason));
        assert.equal(ended.mock.callCount(), 0);
      }
    }
  });
}

test("a refused request on a message stream ends its call", async (t) => {
  // Its own stream ends right after, which mostly arrives later. The other order has a test in Rust.
  let heard;
  const served = await serve(
    t,
    {},
    {
      maxFrameSize: 2000,
      services: [
        [
          DroppableEcho,
          {
            async *bidi(requests, { signal }) {
              yield { message: "started" };
              const error = await requests.recv().catch((thrown) => thrown);
              heard.resolve({ error, isAborted: signal.aborted, reason: signal.reason });
              yield { message: "too late" };
            },
          },
        ],
      ],
    },
  );
  const channel = await dial(t, served, { transports: ["quic"] });
  const client = createClient(DroppableEcho, channel, { maxFrameSize: 10_000 });
  for (let round = 0; round < 40; round += 1) {
    heard = Promise.withResolvers();
    const call = await client.bidi();
    call.status.catch(() => {});
    assert.equal((await call.recv()).message, "started");
    call.send({ message: "x".repeat(5000) }).catch(() => {});
    call.closeSend().catch(() => {});
    const { error, isAborted, reason } = await heard.promise;
    assert.ok(isAborted, String(error));
    assert.equal(error, reason);
    assert.equal(reason.code, Code.ResourceExhausted, String(reason));
    await assert.rejects(async () => {
      for await (const _ of call);
    }, failsWith(Code.ResourceExhausted));
  }
});

for (const [service, methods] of Object.entries({
  droppable: DroppableEcho,
  unreliable: UnreliableEcho,
})) {
  for (const [filter, filters] of Object.entries({
    "by group": [{ beforeGroup: 2 }],
    "by layer": [{ fromLayer: 1 }],
    "of every message": [],
  })) {
    test(`a supersede ${filter} drops the ${service} messages sent without waiting for room`, async (t) => {
      const superseded = Promise.withResolvers();
      const received = [];
      const bidi = async function* (requests) {
        yield { message: "started" };
        await superseded.promise;
        for await (const { message } of requests) {
          received.push(message.trimEnd());
        }
      };
      const served = await serve(t, {}, { services: [[methods, { bidi }]] });
      const channel = await dial(t, served, { transports: ["quic"] });
      const call = await createClient(methods, channel).bidi();
      assert.equal((await call.recv()).message, "started");
      // Several times what the client has on its way and the server reads ahead, each too large for
      // a datagram.
      const count = 800;
      const message = "old".padEnd(16 * 1024);
      const sends = Array.from({ length: count }, () =>
        call.send({ message }, { group: 1, layer: 1 }),
      );
      call.supersedeRequests(...filters);
      sends.push(call.send({ message: "new".padEnd(16 * 1024) }, { group: 2 }));
      superseded.resolve();
      // A dropped message is no failed send.
      await Promise.all(sends);
      await call.closeSend();
      assert.equal(await call.recv(), undefined);
      assert.ok(received.includes("new"), `received ${received.length} messages`);
      assert.ok(received.length < count / 2, `received ${received.length} messages`);
    });
  }
}

test("a message that is refused has its send rejected already", async (t) => {
  const bidi = (requests) => requests;
  const served = await serve(t, {}, { services: [[DroppableEcho, { bidi }]] });
  const channel = await dial(t, served, { transports: ["quic"] });
  const call = await createClient(DroppableEcho, channel, { maxFrameSize: 1000 }).bidi();
  for (const [message, options] of [
    [{ count: -1 }],
    [{ message: "x".repeat(2000) }],
    [{ message: "a" }, { layer: 256 }],
  ]) {
    await assert.rejects(Promise.race([call.send(message, options), Promise.resolve()]));
  }
  await call.close();
});

test("a handler can answer requests that time out, which do not end its call", async (t) => {
  const heard = Promise.withResolvers();
  const echo = await echoClient(
    t,
    {
      async clientStream(requests, { signal }) {
        const error = await requests.recv().catch((thrown) => thrown);
        heard.resolve({ error, isAborted: signal.aborted });
        return { message: "answered" };
      },
    },
    { streamIdleTimeoutMs: 100 },
  );
  const call = await echo.clientStream();
  const { error, isAborted } = await heard.promise;
  assert.ok(failsWith(Code.Unavailable, "request stream idle timeout")(error));
  assert.equal(isAborted, false);
  assert.equal((await call.closeAndRecv()).message, "answered");
});

for (const { name, responses, options, code } of [
  {
    name: "no response in time",
    responses: 0,
    options: { streamIdleTimeoutMs: 100 },
    code: Code.Unavailable,
  },
  {
    name: "no other response in time",
    responses: 1,
    options: { streamIdleTimeoutMs: 100 },
    code: Code.Unavailable,
  },
  {
    name: "a response too many",
    responses: 2,
    options: { maxStreamMessages: 1 },
    code: Code.ResourceExhausted,
  },
]) {
  test(`the signal has the client's error of a call with ${name}`, async (t) => {
    const heard = Promise.withResolvers();
    const echo = await echoClient(
      t,
      {
        async *bidi(requests, { signal }) {
          for (let index = 0; index < responses; index += 1) {
            yield { index };
          }
          await aborted(signal);
          const error = await requests.recv().catch((thrown) => thrown);
          heard.resolve({ error, reason: signal.reason });
        },
      },
      options,
    );
    const call = await echo.bidi();
    const status = await call.status.catch((thrown) => thrown);
    const { error, reason } = await heard.promise;
    assert.equal(error, reason);
    assert.ok(failsWith(code, status.statusMessage)(reason));
    assert.ok(failsWith(code)(status));
  });
}

for (const { name, response, code } of [
  { name: "is too large", response: { message: "x".repeat(5000) }, code: Code.ResourceExhausted },
  { name: "does not encode", response: { index: 1.5 }, code: Code.Internal },
]) {
  test(`a handler that reads on its own ends with its call when a response ${name}`, async (t) => {
    const errors = [];
    const heard = Promise.withResolvers();
    const echo = await echoClient(
      t,
      {
        async *bidi(requests, { signal }) {
          const reading = requests.recv().catch((error) => error);
          try {
            yield response;
            assert.fail("the call should have ended");
          } finally {
            heard.resolve({
              isAborted: signal.aborted,
              reason: signal.reason,
              error: await reading,
            });
          }
        },
      },
      { maxFrameSize: 2000, maxConcurrentRequests: 1, onError: (error) => errors.push(error) },
    );
    const call = await echo.bidi();
    const status = await call.status.catch((thrown) => thrown);
    assert.ok(failsWith(code)(status));

    const { isAborted, reason, error } = await heard.promise;
    assert.ok(isAborted);
    assert.equal(error, reason);
    assert.ok(failsWith(code, status.statusMessage)(reason));
    // Only a mistake of the handler's is reported, and once.
    assert.equal(errors.length, code === Code.Internal ? 1 : 0);
    // The handler is done, and no longer counts towards the limit.
    let next;
    const calling = AbortSignal.timeout(5_000);
    while (next === undefined && !calling.aborted) {
      next = await echo.unary({ message: "next" }).catch(() => undefined);
    }
    assert.equal(next?.message, "next");
  });
}

test("the signal says that the client's connection was lost", async (t) => {
  const started = Promise.withResolvers();
  const reasons = [];
  const served = await serve(t, {
    unary: async (_request, { signal }) => {
      started.resolve();
      await aborted(signal);
      reasons.push(signal.reason);
      return {};
    },
  });
  const channel = await dial(t, served, { transports: ["quic"] });
  createClient(Echo, channel)
    .unary({})
    .catch(() => {});
  await started.promise;
  channel.close();
  await until(() => reasons.length === 1, "the end of the call");
  assert.ok(failsWith(Code.Unavailable, "the client's connection was lost")(reasons[0]));
});

test("a deadline ends the call on both sides", async (t) => {
  let context;
  const echo = await echoClient(t, {
    unary: (_request, received) => {
      context = received;
      return aborted(received.signal);
    },
    async *serverStream(_request, { signal }) {
      yield {};
      await aborted(signal);
    },
  });
  // Client and server each time the call, and the client starts first, so its cancel may reach the
  // server before the server's own deadline ends the call there. Then the client did cancel it.
  let reason;
  for (let attempt = 0; attempt < 10 && reason?.code !== Code.DeadlineExceeded; attempt += 1) {
    context = undefined;
    await assert.rejects(echo.unary({}, { timeoutMs: 100 }), failsWith(Code.DeadlineExceeded));
    await until(() => context?.signal.aborted);
    reason = context.signal.reason;
    assert.ok([Code.DeadlineExceeded, Code.Cancelled].includes(reason.code), String(reason));
  }
  assert.equal(reason.code, Code.DeadlineExceeded);
  const stream = await echo.serverStream({}, { timeoutMs: 100 });
  await assert.rejects(async () => {
    for await (const _ of stream);
  }, failsWith(Code.DeadlineExceeded));
  await assert.rejects(echo.unary({}, { timeoutMs: 0 }), failsWith(Code.DeadlineExceeded));
  await assert.rejects(echo.unary({}, { timeoutMs: -1 }), failsWith(Code.InvalidArgument));
});

// The smaller ones cross into the addon together.
for (const size of [4, 32]) {
  test(`a handler that is ahead of its client waits, and so does a client ahead of its server, with ${size} KiB`, async (t) => {
    const message = "x".repeat(size * 1024);
    let yielded = 0;
    const release = Promise.withResolvers();
    const echo = await echoClient(t, {
      async *serverStream({ count }) {
        for (; yielded < count; yielded += 1) {
          yield { message, index: yielded };
        }
      },
      async clientStream(requests) {
        await release.promise;
        let index = 0;
        for await (const _ of requests) {
          index += 1;
        }
        return { index };
      },
    });
    const count = 96_000 / size;
    const settled = async (value) => {
      let last;
      do {
        last = value();
        await new Promise((resolve) => setTimeout(resolve, 200));
      } while (value() !== last);
      return last;
    };
    const stream = await echo.serverStream({ count });
    assert.ok((await settled(() => yielded)) < count, "the handler was never held back");
    let received = 0;
    for await (const { index } of stream) {
      assert.equal(index, received);
      received += 1;
    }
    assert.equal(received, count);

    const upload = await echo.clientStream();
    let sent = 0;
    const sending = (async () => {
      for (; sent < count; sent += 1) {
        await upload.send({ message });
      }
    })();
    assert.ok((await settled(() => sent)) < count, "the client was never held back");
    release.resolve();
    await sending;
    assert.equal((await upload.closeAndRecv()).index, count);
  });
}

test("sends fail with the status a server ends the call with, even unread", async (t) => {
  const echo = await echoClient(t, {
    async clientStream(requests) {
      await requests.recv();
      throw new TrevRpcError(Code.ResourceExhausted, "full");
    },
    async bidi(requests) {
      await requests.recv();
      return [];
    },
  });
  const endless = async (call) => {
    for (;;) {
      await call.send({ message: "x".repeat(1000) });
    }
  };
  const upload = await echo.clientStream();
  await assert.rejects(endless(upload), failsWith(Code.ResourceExhausted, "full"));
  await assert.rejects(upload.closeAndRecv(), failsWith(Code.ResourceExhausted, "full"));
  const call = await echo.bidi();
  await assert.rejects(endless(call), failsWith(Code.Cancelled));
  assert.equal(await call.recv(), undefined);
  const other = await echo.bidi();
  await other.sendAll(Array.from({ length: 10_000 }, () => ({ message: "x".repeat(1000) })));
  assert.equal((await other.status).code, Code.Ok);
});

test("a request that does not decode fails the call, and the handler of a stream sees it", async (t) => {
  const echo = await echoClient(t);
  // Field 1, a string, that is longer than what follows.
  const broken = { schema: Echo.method.unary.input, encode: () => new Uint8Array([10, 5]) };
  const broke = withCodecs({ ...Echo }, [{ ...broken, decode: () => assert.fail() }]);
  const served = await serve(t);
  const client = createClient(broke, await dial(t, served));
  await assert.rejects(client.unary({}), failsWith(Code.InvalidArgument));
  const call = await client.clientStream();
  await call.send({});
  await assert.rejects(call.closeAndRecv(), failsWith(Code.InvalidArgument));
  assert.equal((await echo.unary({ message: "fine" })).message, "fine");
});

test("a request that does not decode ends the batches before it", async (t) => {
  const batches = [];
  const validator = {
    validateFunc: () => (request) => {
      if (request.message === "bad") {
        throw new TrevRpcError(Code.InvalidArgument, "bad message");
      }
    },
  };
  const served = await serve(
    t,
    {
      async clientStream(requests) {
        for await (const batch of requests.batches()) {
          batches.push(...batch.map(({ message }) => message));
        }
        return { message: "done" };
      },
    },
    { validator },
  );
  const upload = await createClient(Echo, await dial(t, served)).clientStream();
  await Promise.all(["a", "bad", "b"].map((message) => upload.send({ message })));
  await assert.rejects(upload.closeAndRecv(), failsWith(Code.InvalidArgument, "bad message"));
  assert.deepEqual(batches, ["a"]);

  // However the messages arrived above, here they are one batch.
  const bad = new Error("bad");
  const incoming = new Incoming({ consumed() {} }, 1, ([byte]) => {
    if (byte === 0) {
      throw bad;
    }
    return byte;
  });
  for (const byte of [1, 2, 0, 3]) {
    incoming.push(new Uint8Array([byte]));
  }
  incoming.end();
  assert.deepEqual(await incoming.recvAvailable(), [1, 2]);
  await assert.rejects(incoming.recvAvailable(), bad);
  await assert.rejects(incoming.recv(), bad);
});

test("message timing tells when each response arrived", async (t) => {
  const echo = await echoClient(t);
  const before = performance.now();
  const stream = await echo.serverStream({ message: "m", count: 3 }, { messageTiming: true });
  let received = 0;
  for (let next; (next = await stream.recvTimed()) !== undefined; received += 1) {
    const { firstByteAt, lastByteAt, wireSize } = next.timing;
    assert.ok(firstByteAt >= before - 1 && lastByteAt >= firstByteAt);
    assert.ok(lastByteAt <= performance.now() + 1);
    assert.ok(wireSize > 0);
  }
  assert.equal(received, 3);
  const plain = await echo.serverStream({ message: "m", count: 1 });
  assert.equal((await plain.recvTimed()).timing, undefined);
});

test("the address of a client does not cost a look at its connection", async (t) => {
  const { native } = nativeBridge();
  const callInfo = t.mock.method(native, "callInfo");
  const addresses = [];
  const echo = await echoClient(t, {
    unary(_request, context) {
      addresses.push(context.remoteAddress, context.remoteAddress);
      return {};
    },
  });
  await echo.unary({});
  assert.match(addresses[0].address, /^127\./);
  assert.ok(addresses[0].port > 0);
  assert.equal(addresses[1], addresses[0]);
  assert.equal(callInfo.mock.callCount(), 0);
});

test("interceptors run around the calls of both sides", async (t) => {
  const events = [];
  const interceptor = (name) => async (call) => {
    events.push(`${name} ${call.name}`);
    if (name === "server" && text(call.metadata.token ?? new Uint8Array()) !== "t") {
      throw new TrevRpcError(Code.Unauthenticated, "who?");
    }
    call.values?.set("user", "u");
    return ({ code }) => events.push(`${name} ended ${code}`);
  };
  const echo = await echoClient(
    t,
    {
      unary: (_request, context) => ({ message: context.values.get("user") }),
      async *serverStream() {
        yield {};
        throw new TrevRpcError(Code.Aborted, "stop");
      },
    },
    {
      interceptors: [interceptor("server")],
      service: { interceptors: [interceptor("service")] },
      channel: { interceptors: [interceptor("channel")] },
    },
  );
  assert.equal((await echo.unary({}, { metadata: { token: "t" } })).message, "u");
  assert.deepEqual(events.splice(0), [
    "channel Unary",
    "server Unary",
    "service Unary",
    "service ended 0",
    "server ended 0",
    "channel ended 0",
  ]);
  await assert.rejects(echo.unary({}), failsWith(Code.Unauthenticated, "who?"));
  assert.deepEqual(events.splice(0), ["channel Unary", "server Unary", "channel ended 16"]);
  const stream = await echo.serverStream({}, { metadata: { token: "t" } });
  await assert.rejects(async () => {
    for await (const _ of stream);
  }, failsWith(Code.Aborted));
  await until(() => events.length === 6);
  assert.deepEqual(events.slice(3, 5), ["service ended 10", "server ended 10"]);
});

test("validators check requests on both sides", async (t) => {
  const validator = {
    validateFunc: (schema) =>
      schema.typeName.endsWith("EchoRequest")
        ? ({ message }) => {
            if (message === "bad") {
              throw new TrevRpcError(Code.InvalidArgument, "bad message");
            }
          }
        : undefined,
  };
  let handled = 0;
  const served = await serve(t, { unary: () => ({ index: (handled += 1) }) }, { validator });
  const channel = await dial(t, served);
  const unchecked = createClient(Echo, channel);
  await assert.rejects(
    unchecked.unary({ message: "bad" }),
    failsWith(Code.InvalidArgument, "bad message"),
  );
  const call = await unchecked.bidi();
  await call.send({ message: "good" });
  assert.equal((await call.recv()).message, "good");
  await call.send({ message: "bad" });
  await assert.rejects(call.recv(), failsWith(Code.InvalidArgument, "bad message"));
  const checked = createClient(Echo, channel, { validator });
  await assert.rejects(checked.unary({ message: "bad" }), failsWith(Code.InvalidArgument));
  assert.equal(handled, 0);
});

/** Handlers of Echo that send three responses, or go on until they are cancelled. */
function limited(cancelled) {
  const endless = async function* ({ message, count }, context) {
    context.signal.addEventListener("abort", () => cancelled.push(message));
    for (let index = 0; count === 0 || index < count; index += 1) {
      yield { message, index };
    }
  };
  return { serverStream: endless };
}

for (const transport of ["quic", "qmux"]) {
  test(`limits end a response stream over ${transport}`, async (t) => {
    const cancelled = [];
    const served = await serve(t, limited(cancelled));
    const channel = await dial(t, served, { transports: [transport] });
    const echo = createClient(Echo, channel, { maxResponseMessages: 3 });

    const indexes = [];
    for await (const { index } of await echo.serverStream({ message: "exact", count: 3 })) {
      indexes.push(index);
    }
    assert.deepEqual(indexes, [0, 1, 2]);

    const messages = await echo.serverStream({ message: "messages" });
    for (const index of indexes) {
      assert.equal((await messages.recvTimed()).message.index, index);
    }
    const tooMany = failsWith(
      Code.ResourceExhausted,
      "response stream exceeded maximum of 3 messages",
    );
    await assert.rejects(messages.recvTimed(), tooMany);
    await assert.rejects(messages.status, tooMany);
    await until(() => cancelled.includes("messages"), "the end of the call on the server");

    const options = { maxResponseMessages: null, maxResponseStreamBodySize: 20 };
    const bytes = await echo.serverStream({ message: "0123456789" }, options);
    assert.equal((await bytes.recvTimed()).message.index, 0);
    await assert.rejects(
      bytes.recvTimed(),
      failsWith(Code.ResourceExhausted, "response stream exceeded maximum body size of 20 bytes"),
    );
    await until(() => cancelled.includes("0123456789"), "the end of the call on the server");

    // A unary call has none.
    assert.equal((await echo.unary({ message: "u" }, { maxResponseMessages: 0 })).message, "u");
  });
}

test("a receive waits at most the stream idle timeout", async (t) => {
  let ended = 0;
  const echo = await echoClient(t, {
    async *bidi(requests, context) {
      context.signal.addEventListener("abort", () => (ended += 1));
      let index = 0;
      for await (const { message } of requests) {
        yield { message, index };
        index += 1;
      }
    },
  });
  const idle = failsWith(Code.Unavailable, "response stream idle timeout");
  for (const wait of [
    (call) => call.recv(),
    (call) => call.recvAvailable(),
    (call) => call.headers,
  ]) {
    const call = await echo.bidi({ streamIdleTimeoutMs: 100 });
    await assert.rejects(wait(call), idle);
    await assert.rejects(call.status, idle);
  }
  await until(() => ended === 3, "the end of the calls on the server");
});

test("the stream idle timeout counts only while someone receives", async (t) => {
  const echo = await echoClient(t);
  const call = await echo.bidi({ streamIdleTimeoutMs: 2_000 });
  const quiet = new Promise((resolve) => setTimeout(resolve, 3_000));
  // One that waited and got its message waits no more, and what is received at once never waited.
  const receiving = [call.recv(), call.recv()];
  for (const message of ["a", "b", "c"]) {
    await call.send({ message });
  }
  assert.deepEqual(
    (await Promise.all(receiving)).map(({ message }) => message),
    ["a", "b"],
  );
  assert.equal((await call.recv()).message, "c");
  let status;
  call.status.catch((error) => (status = error));
  await quiet;
  assert.equal(status, undefined);
  await assert.rejects(call.recv(), failsWith(Code.Unavailable, "response stream idle timeout"));
});

test("the stream idle timeout of a server counts only while a handler receives", async (t) => {
  const waits = Object.fromEntries(["got", "resume"].map((name) => [name, []]));
  const once = (name, index) => {
    waits[name][index] ??= Promise.withResolvers();
    return waits[name][index];
  };
  const received = [];
  let started = 0;
  const receives = [
    async (requests) => (await requests.recv()).message,
    async (requests) => (await requests.recvAvailable()).map(({ message }) => message).join(""),
    async (requests) => {
      // Leaving the loop waits for nothing more.
      for await (const { message } of requests) {
        return message;
      }
    },
  ];
  const echo = await echoClient(
    t,
    {
      async clientStream(requests) {
        const index = started;
        started += 1;
        const receive = receives[index % receives.length];
        const isUnread = index >= receives.length;
        if (!isUnread) {
          assert.equal(await receive(requests), "a");
        }
        once("got", index).resolve();
        await once("resume", index).promise;
        received[index] = await receive(requests);
        // The client is silent now.
        await requests.recv();
      },
    },
    { streamIdleTimeoutMs: 2_000 },
  );
  const calls = [];
  for (let index = 0; index < 2 * receives.length; index += 1) {
    const call = await echo.clientStream();
    if (index < receives.length) {
      await call.send({ message: "a" });
    }
    await once("got", index).promise;
    calls.push(call);
  }
  await new Promise((resolve) => setTimeout(resolve, 3_000));
  await Promise.all(
    calls.map(async (call, index) => {
      await call.send({ message: "b" });
      once("resume", index).resolve();
      await assert.rejects(call.status, failsWith(Code.Unavailable, "request stream idle timeout"));
    }),
  );
  assert.deepEqual(
    received,
    calls.map(() => "b"),
  );
});

test("values that are no limits fail a call of Node.js before it starts", async (t) => {
  const echo = await echoClient(t);
  for (const options of [
    { maxResponseMessages: -1 },
    { maxResponseStreamBodySize: 0.5 },
    { streamIdleTimeoutMs: 0 },
  ]) {
    await assert.rejects(echo.serverStream({}, options), failsWith(Code.InvalidArgument));
  }
  // Those too large for the addon's numbers are as good as none.
  const huge = { maxResponseMessages: 1e300, maxResponseStreamBodySize: 1e300 };
  const call = await echo.serverStream(
    { message: "m", count: 2 },
    { ...huge, streamIdleTimeoutMs: 1e300 },
  );
  assert.equal((await call.recvAvailable()).length > 0, true);
  await call.close();
});

test("receives that wait tell the addon which message they wait for", async () => {
  const told = [];
  const incoming = new Incoming(
    { consumed() {} },
    1,
    ([byte]) => byte,
    (message) => told.push(message),
  );
  const push = (...bytes) => {
    for (const byte of bytes) {
      incoming.push(new Uint8Array([byte]));
    }
    incoming.flush();
  };
  const receiving = [incoming.recvAvailable(), incoming.recv(), incoming.recv()];
  assert.deepEqual(told, [1, 2, 3]);
  // The first receive takes them all, so the others wait for the ones after.
  push(1, 2);
  assert.deepEqual(await receiving[0], [1, 2]);
  assert.deepEqual(told, [1, 2, 3, 4]);
  push(3, 4, 5);
  assert.deepEqual(await Promise.all(receiving.slice(1)), [3, 4]);
  // What is there already is no wait.
  assert.equal(await incoming.recv(), 5);
  assert.deepEqual(told, [1, 2, 3, 4]);
});
