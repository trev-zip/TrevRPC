// The executable, as bench/run.py runs it: this checkout's cli.js, or the one that
// TREVRPC_BENCH_BASELINE_NODE names.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { createInterface } from "node:readline";
import test from "node:test";
import { fileURLToPath } from "node:url";

import { parseBenchArguments, UsageError } from "../arguments.js";
import { Starved } from "../bench.js";
import { certificate } from "./support.js";

const executable = process.env.TREVRPC_BENCH_BASELINE_NODE;
const [command, ...first] =
  executable === undefined
    ? [process.execPath, fileURLToPath(new URL("../cli.js", import.meta.url))]
    : [executable];
/** How many more times a run that measured nothing or did not connect runs, as in bench/run.py. */
const Retries = 2;

/** Runs the executable, and resolves with its exit code and what it printed. */
async function run(...args) {
  const child = spawn(command, [...first, ...args], { stdio: ["ignore", "pipe", "pipe"] });
  const printed = { stdout: "", stderr: "" };
  for (const name of ["stdout", "stderr"]) {
    child[name].setEncoding("utf8").on("data", (text) => {
      printed[name] += text;
    });
  }
  const [code] = await once(child, "close");
  return { code, ...printed };
}

test("the server serves both protocols until its stdin ends", async (t) => {
  const { files } = await certificate(t);
  const server = spawn(command, [...first, "server", "--cert", files.cert, "--key", files.key], {
    stdio: ["pipe", "pipe", "inherit"],
  });
  t.after(() => server.kill());
  const exited = once(server, "exit");
  const [line] = await once(createInterface(server.stdout), "line");
  const ports = JSON.parse(line);
  assert.deepEqual(Object.keys(ports), ["grpc", "connect"]);
  for (const [transport, port] of Object.entries(ports)) {
    const args = ["bench", "--addr", `127.0.0.1:${port}`, "--tcp-addr", "127.0.0.1:1"];
    args.push("--ca", files.cert, "--transport", transport, "--scenario", "bidi");
    args.push("--concurrency", "4", "--duration", "0.3", "--warmup", "0.1");
    let result;
    for (let attempt = 0; attempt <= Retries; attempt++) {
      result = await run(...args);
      if (result.code === 0 || !result.stderr.includes(Starved)) {
        break;
      }
    }
    assert.equal(result.code, 0, result.stderr);
    // Nothing failed, and the workers shared a connection.
    assert.equal(result.stderr, "");
    const parsed = JSON.parse(result.stdout);
    assert.equal(parsed.transport, transport);
    assert.equal(parsed.payload_bytes, 66);
    assert.ok(parsed.msgs > 0);
  }
  server.stdin.end();
  assert.deepEqual(await exited, [0, null]);
});

test("a run that cannot connect says so", async (t) => {
  const { files } = await certificate(t);
  await Promise.all(
    ["grpc", "connect"].map(async (transport) => {
      const args = ["--addr", "127.0.0.1:1", "--ca", files.cert, "--transport", transport];
      const { code, stdout, stderr } = await run("bench", ...args);
      assert.equal(code, 1);
      assert.equal(stdout, "");
      assert.match(stderr, /could not connect/u);
    }),
  );
});

test("arguments that describe no run are refused", async (t) => {
  assert.equal((await run()).code, 2);
  assert.equal((await run("serve")).code, 2);
  const { files } = await certificate(t);
  const parse = (...args) =>
    parseBenchArguments(["--addr", "127.0.0.1:1", "--ca", files.cert, ...args]);
  const { ca: _, ...config } = await parse("--transport", "connect", "--compression", "zstd");
  assert.deepEqual(config, {
    addr: "127.0.0.1:1",
    serverName: "localhost",
    transport: "connect",
    scenario: "unary",
    size: 64,
    concurrency: 1,
    duration: 5,
    warmup: 1,
    messages: 100,
    metadataSize: 0,
    payload: "repeat",
    compression: "zstd",
    slowUs: 0,
    timelineMs: 0,
  });
  for (const args of [
    ["--addr", "127.0.0.1"],
    ["--ca", "/nonexistent"],
    ["--transport", "rest"],
    ["--scenario", "paced"],
    ["--scenario", "first-call-resumed"],
    ["--transport", "connect", "--scenario", "first-call-early"],
    ["--scenario", "first-call", "--payload", "structured"],
    ["--compression", "zstd"],
    ["--compression", "gzip", "--scenario", "server-stream"],
    ["--concurrency", "0"],
    ["--metadata-size", "8193"],
    ["--duration", "0"],
    ["--warmup", "-1"],
    ["--connections", "1"],
  ]) {
    await assert.rejects(parse(...args), UsageError, args.join(" "));
  }
});
