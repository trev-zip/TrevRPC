// What the runtime logs, which goes to `setRuntimeLog()` or the console. It is a setting of the process,
// and so of this file, whose tests run one after the other.
import assert from "node:assert/strict";
import { once } from "node:events";
import { get } from "node:https";
import { connect as connectTcp } from "node:net";
import test, { afterEach } from "node:test";
import { Worker } from "node:worker_threads";

import { Code, TrevRpcError, connect, createClient } from "../../src/node/index.js";
import { setRuntimeLog } from "../../src/node/server.js";
import { Echo, dial, serve, until } from "./support.js";

const proxied = { trustedTcpProxies: ["127.0.0.0/8"] };
const invalidHeader = "invalid PROXY header from trusted proxy";

afterEach(() => setRuntimeLog());

/**
 * Has the events up to `level` kept, but for the runtime's warning that this system grants small socket
 * buffers, which it gives once.
 */
function record(level) {
  const events = [];
  setRuntimeLog({
    level,
    log(event) {
      if (event.target !== "trevrpc::udp") {
        events.push(event);
      }
    },
  });
  return events;
}

/** Connects to a server behind a proxy without the header of one, until the server closes that. */
async function connectWithoutHeader({ tcpPort }) {
  const socket = connectTcp(tcpPort, "127.0.0.1");
  socket.on("error", () => {});
  socket.end("GET / HTTP/1.1\r\n\r\n");
  await once(socket.resume(), "close");
}

test("trouble that no call reports is logged", async (t) => {
  const events = record("warn");
  await connectWithoutHeader(await serve(t, {}, proxied));
  await until(() => events.length > 0, "the event");
  const [{ level, target, message, fields }] = events;
  assert.deepEqual([level, target, message], ["warn", "trevrpc::tcp", invalidHeader]);
  assert.match(fields.peer, /^127\.0\.0\.1:\d+$/);
  assert.ok(fields.error.length > 0);
  assert.equal(events.length, 1);
});

test("the level says what is logged, and can change while a server runs", async (t) => {
  const served = await serve(t, {}, proxied);
  const none = record("none");
  await connectWithoutHeader(served);
  const errors = record("error");
  await connectWithoutHeader(served);
  const debug = record("debug");
  await connectWithoutHeader(served);
  await until(() => debug.some(({ message }) => message === invalidHeader), "the warning");
  assert.deepEqual([none, errors], [[], []]);
  const connections = debug.filter(({ target }) => target === "trevrpc::connections");
  assert.ok(connections.length > 0);
  assert.ok(connections.every(({ level }) => level === "debug"));
});

for (const earlyData of [false, true]) {
  test(`QUIC handshakes that failed are logged ${earlyData ? "with" : "without"} early data`, async (t) => {
    const events = record("debug");
    const { url } = await serve(t, {}, { earlyData });
    // It does not trust the server's certificate.
    await assert.rejects(connect(url, { transports: ["quic"] }), TrevRpcError);
    const failures = () => events.filter(({ message }) => message === "QUIC handshake failed");
    await until(() => failures().length > 0, "the event");
    const [{ level, target, fields }] = failures();
    assert.deepEqual([level, target], ["debug", "trevrpc::serve"]);
    assert.match(fields.peer, /^127\.0\.0\.1:\d+$/);
    assert.match(fields.error, /certificate/);

    const closed = () => events.some(({ message }) => message === "connection closed");
    await until(closed, "the end of the connection");

    // The handshake of a client that trusts it does not fail.
    events.length = 0;
    const served = await serve(t, {}, { earlyData });
    const channel = await dial(t, served, { transports: ["quic"] });
    await createClient(Echo, channel).unary({});
    channel.close();
    await until(closed, "the end of the connection");
    assert.deepEqual(failures(), []);
  });
}

test("warnings and errors go to the console, unless onError heard of them", async (t) => {
  const written = [];
  for (const level of ["error", "warn", "info", "debug"]) {
    t.mock.method(console, level, (...values) => written.push([level, ...values]));
  }
  const errors = [];
  const served = await serve(
    t,
    {
      unary({ message }) {
        throw message === "status"
          ? new TrevRpcError(Code.Internal, "the disk\n\u009b2Jis full")
          : new Error("a bug");
      },
    },
    {
      onError: (error) => errors.push(error.message),
      fetch() {
        throw new Error("no page");
      },
    },
  );
  const { pem: ca } = served.server.developmentCertificate;
  get({ host: "127.0.0.1", port: served.tcpPort, servername: "localhost", ca }).on(
    "error",
    () => {},
  );
  await until(() => errors.length === 1, "the error of fetch");
  const client = createClient(Echo, await dial(t, served));
  await assert.rejects(client.unary({ message: "bug" }), TrevRpcError);
  await assert.rejects(client.unary({ message: "status" }), TrevRpcError);
  // A system that grants small socket buffers has the runtime warn of that too.
  const failures = () => written.filter(([, line]) => line.includes(" failed"));
  await until(() => failures().length > 0, "the error");
  assert.deepEqual(failures(), [
    [
      "error",
      "[trevrpc] RPC failed with an internal error service=trevrpc.interop.v1.Echo method=Unary " +
        String.raw`error="Internal: the disk\n\u{9b}2Jis full"`,
    ],
  ]);
  assert.deepEqual(errors, ["no page", "a bug"]);
});

test("events that too many others wait before are counted", async (t) => {
  const { tcpPort } = await serve(t, {}, { ...proxied, maxConnections: 0 });
  const events = record("warn");
  const count = 1500;
  // The event loop of this thread is held up from before the first connection until after the last.
  const state = new Int32Array(new SharedArrayBuffer(4));
  const [Go, Done] = [1, 2];
  const worker = new Worker(
    `
      const { once } = require("node:events");
      const { connect } = require("node:net");
      const { workerData: { state, port, count } } = require("node:worker_threads");
      Atomics.wait(state, 0, 0);
      let left = count;
      const next = async () => {
        while (left > 0) {
          left -= 1;
          const socket = connect(port, "127.0.0.1").on("error", () => {});
          socket.end("GET / HTTP/1.1\\r\\n\\r\\n");
          await once(socket.resume(), "close");
        }
      };
      Promise.all(Array.from({ length: 20 }, next)).then(() => {
        Atomics.store(state, 0, ${Done});
        Atomics.notify(state, 0);
      });
    `,
    { eval: true, workerData: { state, port: tcpPort, count } },
  );
  await once(worker, "online");
  Atomics.store(state, 0, Go);
  Atomics.notify(state, 0);
  assert.notEqual(Atomics.wait(state, 0, Go, 30_000), "timed-out");
  await until(() => events.some(({ fields }) => fields.count !== undefined), "the count");
  const last = events.pop();
  assert.deepEqual([last.level, last.fields], ["warn", { count: String(count - 1024) }]);
  assert.equal(events.length, 1024);
  assert.ok(events.every(({ message }) => message === invalidHeader));
});

test("the thread that asked for the events gets them until it ends", async (t) => {
  const events = record("warn");
  const served = await serve(t, {}, proxied);
  const worker = new Worker(
    `
      import { parentPort } from "node:worker_threads";
      import { createServer, setRuntimeLog } from ${JSON.stringify(
        new URL("../../src/node/server.js", import.meta.url).href,
      )};
      const log = (event) => parentPort.postMessage(event.message);
      // The first one leaves the events to the thread that asked.
      createServer({ developmentCertificate: true });
      parentPort.on("message", () => {
        setRuntimeLog({ log });
        parentPort.postMessage("asked");
      });
      parentPort.postMessage("made");
    `,
    { eval: true, execArgv: ["--input-type=module"] },
  );
  const messages = [];
  worker.on("message", (message) => messages.push(message));
  await until(() => messages.includes("made"), "the worker's server");
  await connectWithoutHeader(served);
  await until(() => events.length === 1, "the event in this thread");

  worker.postMessage("ask");
  await until(() => messages.includes("asked"), "the worker's log");
  await connectWithoutHeader(served);
  await until(() => messages.includes(invalidHeader), "the event in the worker");
  assert.equal(events.length, 1);

  await worker.terminate();
  await connectWithoutHeader(served);
  await until(() => events.length === 2, "the event in this thread again");
  assert.deepEqual(messages, ["made", "asked", invalidHeader]);
});

test("a thread that has no server gets the events of those that have one", async (t) => {
  const served = await serve(t, {}, proxied);
  const worker = new Worker(
    `
      import { parentPort } from "node:worker_threads";
      import { setRuntimeLog } from ${JSON.stringify(
        new URL("../../src/node/server.js", import.meta.url).href,
      )};
      setRuntimeLog({ log: (event) => parentPort.postMessage(event.message) });
      parentPort.on("message", () => {});
      parentPort.postMessage("asked");
    `,
    { eval: true, execArgv: ["--input-type=module"] },
  );
  t.after(() => worker.terminate());
  const messages = [];
  worker.on("message", (message) => messages.push(message));
  await until(() => messages.includes("asked"), "the worker's log");
  await connectWithoutHeader(served);
  await until(() => messages.includes(invalidHeader), "the event in the worker");
});

test("invalid options are InvalidArgument, and change nothing", async (t) => {
  const events = record("warn");
  for (const options of [{ level: "trace" }, { level: 2 }, { log: "console" }, { log: null }]) {
    assert.throws(() => setRuntimeLog(options), { code: Code.InvalidArgument });
  }
  await connectWithoutHeader(await serve(t, {}, proxied));
  await until(() => events.length === 1, "the event");
});
