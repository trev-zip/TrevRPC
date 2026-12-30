// The load benchmark's Node.js client (interop-node/bench.js) against the interop server.
import assert from "node:assert/strict";
import test from "node:test";
import { setImmediate as nextTurn } from "node:timers/promises";

import { EarlyDataEcho } from "../../build/interop/gen/early_data_pb.js";
import { LiveBench, LiveShed } from "../../build/interop/gen/live_bench_pb.js";
import { runBench } from "../../interop-browser/bench.js";
import { interopCompression } from "../../interop-browser/compression.js";
import { openChannels } from "../../interop-node/bench.js";
import { ownTrust } from "../../interop-node/first-call.js";
import { addServices } from "../../interop-node/services.js";
import { nativeBridge } from "../../src/node/bridge.js";
import { Code, TrevRpcError, connect, createClient } from "../../src/node/index.js";
import { createServer } from "../../src/node/server.js";
import { relay, until } from "./support.js";

/** The datagrams of a client's first flight at most, with its ClientHello. */
const FirstFlight = 2;

/** The interop server until the test ends, as what parseBenchArguments() returns of its address. */
async function serveInterop(t, options) {
  const server = createServer({
    developmentCertificate: true,
    earlyData: true,
    compression: await interopCompression(),
    ...options,
  });
  addServices(server);
  const { port, tcpPort } = await server.listen({ host: "127.0.0.1" });
  t.after(() => server.close());
  return {
    url: `https://127.0.0.1:${port}`,
    tcpAddress: `127.0.0.1:${tcpPort}`,
    serverName: "localhost",
    ca: server.developmentCertificate.pem,
  };
}

/**
 * A clock that every look at it advances, so that a window holds a number of operations rather than
 * a time, however busy the machine is. A sleep lets the event loop turn.
 */
function countingClock() {
  let time = 0;
  return {
    now: () => (time += 0.5),
    timeOrigin: Date.now(),
    sleep: async (ms) => {
      time += ms;
      await nextTurn();
    },
  };
}

/** Runs a benchmark, by default on a clock of its own, and checks that nothing failed. */
async function runFor(served, input, clock = countingClock()) {
  const failures = [];
  const result = await runBench(
    {
      scenario: "unary",
      transport: "quic",
      size: 64,
      metadataSize: 0,
      metadataScope: "call",
      concurrency: 2,
      connections: 1,
      duration: 0.1,
      warmup: 0.01,
      messages: 5,
      rate: 1000,
      pause: 0.001,
      payload: "repeat",
      compression: "none",
      slowUs: 0,
      timelineMs: 0,
      validation: "none",
      clientValidation: "off",
      ...served,
      ...input,
    },
    openChannels,
    { ...clock, onError: (error) => failures.push(error) },
  );
  assert.deepEqual(failures, []);
  assert.equal(result.errors, 0);
  assert.ok(result.msgs > 0);
  return result;
}

test("every scenario of the Echo calls runs over both transports", async (t) => {
  const served = await serveInterop(t);
  for (const transport of ["quic", "qmux"]) {
    for (const scenario of [
      "unary",
      "server-stream",
      "client-stream",
      "bidi",
      "burst-stream",
      "unreliable-server-stream",
      "unreliable-client-stream",
      "validation-unary",
      "validation-client-stream",
    ]) {
      const result = await runFor(served, { scenario, transport });
      assert.equal(result.scenario, scenario);
      assert.equal(result.transport, transport);
      assert.equal(result.connections, 1);
      assert.ok(result.latency_us.p50 > 0);
    }
  }
});

test("workers spread over the channels, with metadata of the connection and compression", async (t) => {
  const served = await serveInterop(t);
  for (const compression of ["stream", "stream-zstd"]) {
    const result = await runFor(served, {
      scenario: "bidi",
      payload: "records",
      size: 1024,
      concurrency: 3,
      connections: 2,
      metadataSize: 100,
      metadataScope: "connection",
      compression,
    });
    assert.equal(result.connections, 2);
    assert.equal(result.metadata_scope, "connection");
    assert.equal(result.compression, compression);
  }
});

test("the paced scenarios echo what they send, next to a bulk call", async (t) => {
  const served = await serveInterop(t);
  for (const scenario of ["paced", "unreliable-paced", "paced-bulk", "paced-background"]) {
    // On the real clock, by which an echo has 500 ms: one of the 200 has to make it.
    const result = await runFor(served, { scenario }, {});
    assert.equal(result.rate, 1000);
    assert.equal(scenario.startsWith("paced-"), result.bulk_msgs !== undefined);
    assert.notEqual(result.bulk_msgs, 0);
  }
});

test("the bulk scenarios keep a channel to one connection, which their calls share", async (t) => {
  const served = await serveInterop(t);
  const connects = t.mock.method(nativeBridge().addon.NativeChannel.prototype, "connect").mock;
  for (const [scenario, most] of [
    ["paced", undefined],
    ["paced-bulk", 1],
    ["paced-background", 1],
  ]) {
    const input = { ...served, scenario, transport: "quic", compression: "none", connections: 1 };
    const target = await openChannels(input, new AbortController().signal);
    target.close();
    assert.equal(connects.calls.at(-1).arguments[1].maxQuicConnections, most);
  }
});

test("the first-call scenarios connect for every operation", async (t) => {
  const served = await serveInterop(t);
  for (const scenario of ["first-call", "first-call-resumed", "first-call-early"]) {
    const result = await runFor(served, { scenario, duration: 0.01 });
    assert.equal(result.msgs, result.ops);
    assert.equal(result.wire_bytes_per_msg, undefined);
    assert.equal(result.early_ops !== undefined, scenario === "first-call-early");
  }
});

test("only channels of one trust resume each other's sessions", async (t) => {
  let answered = Promise.withResolvers();
  // The server decided by then whether the call ran from early data.
  const interceptors = [() => answered.resolve()];
  const { url, serverName, ca } = await serveInterop(t, { interceptors });
  const server = await relay(t, Number(new URL(url).port));
  /**
   * Whether a call on a new channel ran from early data, which only a resumed session can have. The
   * handshake cannot overtake the call: the server's side of it waits for `ready()`.
   */
  const early = async (trust, ready) => {
    server.hold();
    const released = ready().finally(() => server.release());
    const channel = await connect(server.url, {
      transports: ["quic"],
      tls: { ca: trust, serverName },
      earlyData: true,
    });
    try {
      let trailers;
      const onResponseMetadata = (metadata) => {
        trailers = metadata;
      };
      const client = createClient(EarlyDataEcho, channel);
      await client.unary({ message: "m" }, { onResponseMetadata });
      await released;
      return new TextDecoder().decode(trailers["interop-early-data"]) === "1";
    } finally {
      channel.close();
    }
  };
  const worker = ownTrust(ca, "worker 0");
  // Without a session, a call has to wait for the handshake.
  assert.equal(await early(worker, async () => {}), false);

  // With one, it reaches the server while the handshake waits.
  answered = Promise.withResolvers();
  assert.equal(await early(worker, () => answered.promise), true);

  // Other channels have none, whatever sessions there are: nothing but the handshake reaches the
  // server until the client sends that again, as its answer is overdue.
  answered = Promise.withResolvers();
  let isAnswered = false;
  void answered.promise.then(() => {
    isAnswered = true;
  });
  let cameEarly;
  const clients = server.sent.size;
  const other = await early(ownTrust(ca, "connection 1"), async () => {
    await until(() => [...server.sent.values()][clients] > FirstFlight, "the client's second try");
    cameEarly = isAnswered;
  });
  assert.deepEqual([cameEarly, other], [false, false]);
});

test("LiveBench sends each frame when it is due, until the call is cancelled", async (t) => {
  const served = await serveInterop(t);
  const channel = await connect(served.url, {
    transports: ["quic"],
    tls: { ca: served.ca, serverName: served.serverName },
  });
  t.after(() => channel.close());
  const live = createClient(LiveBench, channel);
  const began = BigInt(Math.floor((performance.timeOrigin + performance.now()) * 1000));
  const request = {
    size: 10,
    rate: 200,
    gop: 4,
    keyframeSize: 40,
    shed: LiveShed.LAYERS,
    keyframeUrgency: 0,
  };
  for (const method of ["frames", "droppableFrames"]) {
    const call = await live[method](request);
    const seen = [];
    for await (const { index, dueUnixUs, payload } of call) {
      const arrived = BigInt(Math.ceil((performance.timeOrigin + performance.now()) * 1000));
      seen.push(index);
      assert.ok(arrived >= dueUnixUs, `frame ${index} came before it was due`);
      assert.equal(payload.length, index % 4n === 0n ? 40 : 10);
      if (seen.length === 1) {
        assert.ok(dueUnixUs - (index * 1_000_000n) / 200n >= began);
      }
      if (seen.length === 9) {
        break;
      }
    }
    if (method === "frames") {
      assert.deepEqual(seen, [0n, 1n, 2n, 3n, 4n, 5n, 6n, 7n, 8n]);
    }
  }
  for (const bad of [{ rate: 0 }, { rate: 2e6 }, { size: 4 * 1024 * 1024 + 1 }]) {
    await assert.rejects(
      async () => {
        for await (const _ of await live.frames({ ...request, ...bad })) {
          assert.fail("a frame of a request that is refused");
        }
      },
      (error) => error instanceof TrevRpcError && error.code === Code.InvalidArgument,
    );
  }
});

test("a live scenario counts frames, on the wall clock", async (t) => {
  const served = await serveInterop(t);
  // It measures on the real clock, as the server's frames are due on it. The window ends once
  // enough frames came.
  const target = await openChannels(
    { ...served, scenario: "live-video", transport: "quic", compression: "none", connections: 1 },
    new AbortController().signal,
  );
  t.after(() => target.close());
  assert.equal(target.meter, undefined);
  const stop = new AbortController();
  const frames = await target.frames(
    "live-video",
    { size: 8, rate: 500, gop: 500 },
    0,
  )(stop.signal);
  let received = 0;
  const reading = (async () => {
    for await (const { payload } of frames) {
      assert.equal(payload.length, 8);
      received++;
    }
  })();
  reading.catch(() => {});
  await until(
    () => received >= 5,
    () => `only ${received} of 5 frames`,
  );
  stop.abort();
  await assert.rejects(reading, (error) => error.code === Code.Cancelled);
});

test("a run that cannot connect says so", async (t) => {
  const served = await serveInterop(t);
  await assert.rejects(
    runFor({ ...served, serverName: "elsewhere.example" }, { connections: 2 }),
    /^Error: could not connect: /,
  );
});
