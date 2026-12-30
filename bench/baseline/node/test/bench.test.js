// The load client against the servers of this package.
import assert from "node:assert/strict";
import { createSecureServer } from "node:http2";
import test from "node:test";

import {
  CompressedScenarios,
  Compressions,
  EchoScenarios,
  FirstCallScenarios,
  Transports,
} from "../arguments.js";
import { runBench } from "../bench.js";
import { echoClient, openConnect, parseAddress } from "../connect-client.js";
import { openGrpc } from "../grpc-client.js";
import { serve } from "../server.js";
import { certificate, countingClock } from "./support.js";

const Open = { grpc: openGrpc, connect: openConnect };

/** Serves Echo until the test ends, and returns its ports and certificate. */
async function serveEcho(t) {
  const { cert, key } = await certificate(t);
  const server = await serve({ cert, key });
  t.after(() => server.close());
  return { ports: server.ports, ca: cert };
}

/** What parseBenchArguments() returns of a short run, with options. */
function configOf({ ports, ca }, options) {
  return {
    addr: `127.0.0.1:${ports[options.transport]}`,
    serverName: "localhost",
    ca,
    scenario: "unary",
    size: 64,
    concurrency: 3,
    duration: 0.1,
    warmup: 0.02,
    messages: 5,
    metadataSize: 0,
    payload: "repeat",
    compression: "none",
    slowUs: 0,
    timelineMs: 0,
    ...options,
  };
}

/** Runs a benchmark on a clock of its own, and checks that nothing failed. */
async function runFor(served, options) {
  const failures = [];
  const result = await runBench(configOf(served, options), Open[options.transport], {
    ...countingClock(),
    onError: (error) => failures.push(error),
  });
  assert.deepEqual(failures, []);
  assert.equal(result.errors, 0);
  assert.ok(result.msgs > 0);
  return result;
}

test("every scenario runs with every payload", async (t) => {
  const served = await serveEcho(t);
  // The sizes that every client of the load benchmarks reports.
  const sizes = { repeat: 1027, records: 1027, structured: 483.07 };
  for (const transport of Transports) {
    for (const scenario of EchoScenarios) {
      for (const [payload, bytes] of Object.entries(sizes)) {
        const result = await runFor(served, { transport, scenario, payload, size: 1024 });
        assert.equal(result.transport, transport);
        assert.equal(result.scenario, scenario);
        assert.equal(result.payload_bytes, bytes);
        assert.ok(result.latency_us.p50 > 0);
        assert.ok(result.wire_bytes_per_msg > 0);
      }
    }
  }
});

test("the options add what they ask for", async (t) => {
  const served = await serveEcho(t);
  for (const transport of Transports) {
    const options = { metadataSize: 8000, slowUs: 1, timelineMs: 25 };
    const result = await runFor(served, { transport, ...options });
    assert.equal(result.metadata_size, 8000);
    assert.equal(result.slow, result.ops);
    assert.equal(result.timeline.msgs.length, 4);
    // HPACK's table is too small for an entry of this size, so every call carries it whole.
    assert.ok(result.wire_bytes_per_msg > 1000);
  }
});

test("a compression mode compresses requests, and connect-node's server its responses", async (t) => {
  const served = await serveEcho(t);
  for (const transport of Transports) {
    for (const scenario of CompressedScenarios) {
      const bytes = async (compression) => {
        // Long enough that what is under way at the ends of the window counts for little.
        const options = { transport, scenario, payload: "records", size: 4096, duration: 0.4 };
        const result = await runFor(served, { ...options, compression });
        assert.equal(result.compression, compression);
        return result.wire_bytes_per_msg;
      };
      const plain = await bytes("none");
      for (const mode of Compressions[transport].filter((name) => name !== "none")) {
        const compressed = await bytes(mode);
        // The records compress to about a third. grpc-js's server leaves its responses as they are.
        const most = transport === "grpc" ? 0.8 : 0.5;
        assert.ok(compressed < plain * most, `${transport} ${scenario} ${mode}: ${compressed}`);
      }
    }
  }
});

test("a message that is small is compressed too", async (t) => {
  const served = await serveEcho(t);
  const bytes = async (compression) => {
    const options = { transport: "connect", scenario: "bidi", size: 1000 };
    return (await runFor(served, { ...options, compression })).wire_bytes_per_msg;
  };
  assert.ok((await bytes("zstd")) < (await bytes("none")) / 2);
});

test("connect-node's client takes the addresses that grpc-js takes", () => {
  for (const [address, host, port] of [
    ["127.0.0.1:5000", "127.0.0.1", 5000],
    ["localhost:443", "localhost", 443],
    ["[::1]:5000", "::1", 5000],
  ]) {
    assert.deepEqual(parseAddress(address), { host, port });
  }
});

test("the first-call scenarios connect for every operation", async (t) => {
  const served = await serveEcho(t);
  for (const transport of Transports) {
    for (const scenario of FirstCallScenarios[transport]) {
      const result = await runFor(served, { transport, scenario });
      assert.equal(result.msgs, result.ops);
      assert.equal(result.wire_bytes_per_msg, undefined);
    }
  }
});

test("first-call-resumed fails when its session is not resumed", async (t) => {
  const { cert, key } = await certificate(t);
  const servers = [await serve({ cert, key }), await serve({ cert, key })];
  t.after(() => servers.forEach((server) => server.close()));
  const config = configOf(
    { ports: servers[0].ports, ca: cert },
    { transport: "connect", scenario: "first-call-resumed" },
  );
  const target = await openConnect(config);
  const operation = target.operation({ next: () => "x" });
  t.after(() => operation.close());
  for (let i = 0; i < 3; i++) {
    await operation.open();
    await operation.run();
    await operation.settle();
  }
  // Another server has other ticket keys.
  config.addr = `127.0.0.1:${servers[1].ports.connect}`;
  await operation.open();
  await operation.run();
  await assert.rejects(operation.settle(), /did not resume/u);
});

test("only a client that is given a session resumes one", async (t) => {
  const served = await serveEcho(t);
  const config = configOf(served, { transport: "connect" });
  const session = Promise.withResolvers();
  const first = echoClient(config, { onSession: session.resolve });
  t.after(() => first.manager.abort());
  await first.echo.unary({ message: "x" });
  const reused = [];
  for (const given of [undefined, await session.promise]) {
    const onSecure = (isReused) => reused.push(isReused);
    const { echo, manager } = echoClient(config, { session: given, onSecure });
    t.after(() => manager.abort());
    await echo.unary({ message: "x" });
  }
  assert.deepEqual(reused, [false, true]);
});

test("a client accepts responses in its mode's encoding only", async (t) => {
  const { cert, key } = await certificate(t);
  const accepted = [];
  const server = createSecureServer({ cert, key }, ({ headers }, response) => {
    accepted.push(headers["grpc-accept-encoding"] ?? headers["accept-encoding"] ?? "");
    response.writeHead(400).end();
  });
  await new Promise((resolve) => {
    server.listen(0, "127.0.0.1", resolve);
  });
  t.after(() => server.close());
  const { port } = server.address();
  for (const [transport, compression, want] of [
    ["grpc", "none", "identity"],
    ["grpc", "gzip", "gzip"],
    ["connect", "none", ""],
    ["connect", "gzip", "gzip"],
    ["connect", "zstd", "zstd"],
  ]) {
    accepted.length = 0;
    const failures = [];
    const served = { ports: { [transport]: port }, ca: cert };
    const result = await runBench(configOf(served, { transport, compression }), Open[transport], {
      ...countingClock(),
      onError: (error) => failures.push(error),
    });
    // Every call fails, which is a result.
    assert.equal(result.msgs, 0);
    assert.ok(result.errors > 0);
    assert.equal(result.latency_us, undefined);
    assert.equal(failures.length, 1);
    assert.deepEqual([...new Set(accepted)], [want], `${transport} ${compression}`);
  }
});
