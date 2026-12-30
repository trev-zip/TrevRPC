// The load benchmark's Node.js client and LiveBench server (interop-node/) without connections, which
// need the addon: test/node/bench.test.js has those.
import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { LiveShed } from "../build/interop/gen/live_bench_pb.js";
import { parseBenchArguments } from "../interop-node/bench.js";
import { droppablePlan } from "../interop-node/live-bench.js";
import { measurePaced, pacedMessage, pacedSequence } from "../interop-node/paced.js";
import { WireMeter } from "../interop-node/wire-meter.js";

test("a paced message starts with its number, and keeps its size", () => {
  assert.equal(pacedMessage(0, "x".repeat(6)), "0 xxxx");
  assert.equal(pacedMessage(123, "x".repeat(6)), "123 xx");
  assert.equal(pacedMessage(12345, "xx"), "12345 ");
  assert.equal(pacedSequence("123 xx"), 123);
  assert.equal(pacedSequence("12345 "), 12345);
  for (const message of ["", "xx", " 1", "12", "1x "]) {
    assert.equal(pacedSequence(message), undefined);
  }
});

/**
 * A clock that only sleeps advance, one after the other in the order they are due, and streams on
 * it. echo(sequence) is how many milliseconds after its send a message comes back, or undefined if
 * it never does; the stream then has it when the clock gets there. A stream fails where a send of a
 * number in `fails` would go.
 */
function pacedClock({ echo, fails = [] }) {
  let time = 0;
  const due = [];
  const at = (when, run) => {
    due.push({ when, run });
    due.sort((a, b) => a.when - b.when);
  };
  const sleep = (ms) =>
    new Promise((resolve) => {
      at(time + ms, resolve);
    });
  /** Runs what is due, giving what it wakes time to go on, until nothing is. */
  const run = async () => {
    for (;;) {
      await new Promise((resolve) => setImmediate(resolve));
      const next = due.shift();
      if (next === undefined) {
        return;
      }
      time = Math.max(time, next.when);
      next.run();
    }
  };
  const failing = new Set(fails);
  let opened = 0;
  const open = async () => {
    opened++;
    const arrived = [];
    let waiting;
    let ended = false;
    let failure;
    let pending = 0;
    const settle = () => {
      if (waiting === undefined) {
        return;
      }
      const { resolve, reject } = waiting;
      if (arrived.length > 0) {
        waiting = undefined;
        resolve(arrived.shift());
      } else if (failure !== undefined) {
        waiting = undefined;
        reject(failure);
      } else if (ended && pending === 0) {
        waiting = undefined;
        resolve(undefined);
      }
    };
    const fail = (error) => {
      failure ??= error;
      settle();
    };
    return {
      async send({ message, count }) {
        assert.equal(count, 1);
        const sequence = pacedSequence(message);
        if (failing.delete(sequence)) {
          fail(new Error("the stream failed"));
          throw failure;
        }
        const after = echo(sequence);
        if (after !== undefined) {
          pending++;
          at(time + after, () => {
            pending--;
            arrived.push({ message });
            settle();
          });
        }
      },
      async closeSend() {
        ended = true;
        settle();
      },
      recv: () =>
        new Promise((resolve, reject) => {
          waiting = { resolve, reject };
          settle();
        }),
      async close() {
        fail(new Error("closed"));
      },
    };
  };
  return { now: () => time, sleep, run, open, opened: () => opened };
}

async function paced(clock, options) {
  const measuring = measurePaced({
    workers: [{ open: clock.open, payload: { next: () => "x".repeat(16) } }],
    now: clock.now,
    sleep: clock.sleep,
    ...options,
  });
  await clock.run();
  return await measuring;
}

test("paced messages count by when they were due, if their echoes come in time", async () => {
  // Message i is due at 100 i. Of 10 to 19, inside [1000, 2000), 12 never comes back, 13 comes too
  // late, 14 just in time, and the others after 5 ms, but for 15, after 40.
  const trips = { 12: undefined, 13: 501, 14: 500, 15: 40 };
  const clock = pacedClock({ echo: (i) => (i in trips ? trips[i] : 5) });
  const moved = [];
  const measured = await paced(clock, {
    intervalMs: 100,
    start: 1000,
    end: 2000,
    slowUs: 20_000,
    timelineMs: 500,
    timeOrigin: 10_000,
    meter: { observe() {}, moved: (count) => moved.push(count) },
  });
  const { latencies, timeline, ...rest } = measured;
  assert.deepEqual(latencies, [5000, 5000, 500_000, 40_000, 5000, 5000, 5000, 5000]);
  assert.deepEqual(rest, { messages: 8, errors: 0, lost: 2, slow: 2 });
  // By when the echoes came: 10 and 11 in the first half, 14 to 19 in the second.
  assert.deepEqual(timeline, { start_unix_us: 11_000_000, bucket_ms: 500, msgs: [2, 6] });
  // Messages go on until 500 ms after the window: 0 to 25, but for 12 and 13.
  assert.equal(moved.length, 24);
  assert.equal(clock.opened(), 1);
});

test("a paced stream that fails counts one error, and what was due meanwhile as lost", async () => {
  const clock = pacedClock({ echo: () => 5, fails: [12] });
  const failures = [];
  const measured = await paced(clock, {
    intervalMs: 100,
    start: 1000,
    end: 2000,
    // It opens another stream at 1450, so messages 12, which failed, 13 and 14 are lost.
    backoffMs: 250,
    onError: (error) => failures.push(error.message),
  });
  assert.equal(measured.errors, 1);
  assert.equal(measured.lost, 3);
  assert.equal(measured.messages, 7);
  assert.equal(clock.opened(), 2);
  assert.deepEqual(failures, ["the stream failed"]);
});

test("a wire meter divides the bytes by the messages between its two samples", () => {
  let bytes = 1000;
  const meter = new WireMeter(() => bytes);
  meter.moved(5);
  meter.begin(10, 20);
  meter.observe(9);
  bytes = 2000;
  meter.observe(10);
  meter.moved(4);
  // Only the first look after a boundary takes its sample.
  bytes = 3000;
  meter.observe(12);
  assert.equal(meter.perMessage(4), undefined);
  meter.observe(21);
  bytes = 9000;
  meter.moved(100);
  meter.observe(22);
  assert.equal(meter.perMessage(4), 250);
});

test("a wire meter has nothing to say without both counts, and falls back on the window's messages", () => {
  const lost = new WireMeter(() => undefined);
  lost.begin(0, 1);
  lost.observe(0);
  lost.moved(1);
  lost.observe(1);
  assert.equal(lost.perMessage(1), undefined);

  let bytes = 0;
  const still = new WireMeter(() => (bytes += 600));
  still.begin(0, 1);
  still.observe(0);
  still.observe(1);
  assert.equal(still.perMessage(3), 200);
  assert.equal(still.perMessage(0), undefined);
});

test("droppable frames supersede and tag as LiveRequest says", () => {
  assert.deepEqual(droppablePlan({ gop: 0, shed: LiveShed.LAYERS }, 5), { supersede: [] });
  const layers = { gop: 4, shed: LiveShed.LAYERS, keyframeUrgency: 0 };
  assert.deepEqual(droppablePlan(layers, 8), {
    supersede: [{ beforeGroup: 2 }],
    options: { group: 2, layer: 0, urgency: 0 },
  });
  assert.deepEqual(droppablePlan(layers, 9), {
    supersede: [{ fromLayer: 1 }],
    options: { group: 2, layer: 1 },
  });
  assert.deepEqual(droppablePlan(layers, 10).options, { group: 2, layer: 0 });
  const keyframes = { gop: 4, shed: LiveShed.KEYFRAMES };
  assert.deepEqual(droppablePlan(keyframes, 8), {
    supersede: [{ beforeGroup: 2 }],
    options: { group: 2, layer: 0, urgency: undefined },
  });
  assert.deepEqual(droppablePlan(keyframes, 9), {
    supersede: undefined,
    options: { group: 2, layer: 1 },
  });
});

test("the Node.js bench command validates its arguments before it connects", async (t) => {
  const directory = await mkdtemp(join(tmpdir(), "trevrpc-bench-"));
  t.after(() => rm(directory, { recursive: true }));
  const ca = join(directory, "ca.pem");
  await writeFile(ca, "certificate");
  const quic = ["--addr", "127.0.0.1:4433", "--ca", ca, "--transport", "quic"];
  const tcp = [...quic.slice(0, -1), "tcp"];
  const scenario = (name, ...rest) => [...quic, "--scenario", name, ...rest];

  const parsed = await parseBenchArguments([
    ...tcp,
    "--tcp-addr",
    "127.0.0.1:4434",
    "--concurrency",
    "4",
    "--connections",
    "2",
    "--metadata-scope",
    "connection",
    "--metadata-size",
    "8192",
  ]);
  assert.equal(parsed.transport, "qmux");
  assert.equal(parsed.url, "https://127.0.0.1:4433");
  assert.equal(parsed.tcpAddress, "127.0.0.1:4434");
  assert.equal(parsed.serverName, "localhost");
  assert.equal(parsed.ca, "certificate");
  assert.equal(parsed.connections, 2);
  assert.equal(parsed.metadataScope, "connection");
  assert.equal(parsed.metadataSize, 8192);
  assert.equal(parsed.scenario, "unary");
  // Every scenario of the native clients runs, and every mode, stream-zstd included.
  for (const name of [
    "server-stream",
    "unreliable-server-stream",
    "unreliable-client-stream",
    "paced",
    "unreliable-paced",
    "paced-bulk",
    "paced-background",
    "burst-stream",
    "validation-unary",
    "live-video-urgent",
    "first-call",
    "first-call-resumed",
    "first-call-early",
  ]) {
    assert.equal((await parseBenchArguments(scenario(name))).scenario, name);
  }
  const zstd = await parseBenchArguments(scenario("bidi", "--compression", "stream-zstd"));
  assert.equal(zstd.compression, "stream-zstd");

  for (const [bad, message] of [
    [[], /^--addr and --ca are required/],
    [quic.slice(0, 4), /^--transport must be quic or tcp/],
    [[...quic.slice(0, 5), "webtransport"], /^--transport must be quic or tcp/],
    [[...quic, "--ca", join(directory, "none.pem")], /^--ca: ENOENT/],
    [scenario("paced-slowly"), /^trevrpc-interop-js bench runs unary, /],
    [[...quic, "--metadata-scope", "stream"], /^--metadata-scope must be call or connection/],
    [[...quic, "--metadata-size", "8193"], /^--metadata-size must be at most 8192/],
    [[...quic, "--connections", "2"], /^--connections must be at most --concurrency/],
    [[...quic, "--connections", "0"], /^--connections must be an integer of at least 1/],
    [[...tcp, "--scenario", "first-call"], /^the first-call scenario runs over --transport quic/],
    [
      scenario("first-call", "--concurrency", "2", "--connections", "2"),
      /^the first-call scenario runs with --connections 1 only/,
    ],
    [
      scenario("first-call-resumed", "--concurrency", "17"),
      /^the first-call-resumed scenario runs with at most 16 workers/,
    ],
    [scenario("paced", "--payload", "structured"), /^--payload structured runs/],
    [scenario("paced", "--compression", "stream"), /^--compression stream runs/],
    [[...quic, "--compression", "gzip"], /^--compression must be one of none, dictionary,/],
  ]) {
    await assert.rejects(parseBenchArguments(bad), { name: "UsageError", message }, bad.join(" "));
  }
  // Only the workers that resume are limited.
  const many = await parseBenchArguments(scenario("first-call", "--concurrency", "64"));
  assert.equal(many.concurrency, 64);
});
