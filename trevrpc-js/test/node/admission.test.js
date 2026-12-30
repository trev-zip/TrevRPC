// The admission of browser sessions by a server's `webTransport.admit`. The sessions here are QMux
// over WebSocket: the tests of trevrpc-rust have both transports wait for an answer, and the interop
// server has an `admit`, so that sessions of browsers over WebTransport go through one too.
import assert from "node:assert/strict";
import { once } from "node:events";
import test from "node:test";
import tls, { connect as connectTls } from "node:tls";

import { deferred } from "../../src/async.js";
import { connect } from "../../src/index.js";
import { nativeBridge } from "../../src/node/bridge.js";
import { Code, TrevRpcError, createClient } from "../../src/node/index.js";
import { createServer, setRuntimeLog } from "../../src/node/server.js";
import { Echo, aborted, serve, until } from "./support.js";

const App = "https://app.example";

/** Asks for a session as a page of `origin` does, or as no page if it is null. */
async function open({ tcpPort, tls: { ca } }, { origin = App, headers = {} } = {}) {
  const socket = connectTls({
    host: "127.0.0.1",
    port: tcpPort,
    servername: "localhost",
    ca,
    ALPNProtocols: ["http/1.1"],
  });
  // A server that stops resets it.
  socket.on("error", () => {});
  const closed = once(socket, "close");
  await once(socket, "secureConnect");
  const lines = Object.entries({
    host: `localhost:${tcpPort}`,
    connection: "Upgrade",
    upgrade: "websocket",
    "sec-websocket-version": "13",
    "sec-websocket-key": "dGhlIHNhbXBsZSBub25jZQ==",
    "sec-websocket-protocol": "qmux-02.trevrpc-1",
    ...(origin === null ? {} : { origin }),
    ...headers,
  }).map(([name, value]) => `${name}: ${value}\r\n`);
  socket.write(`GET /trevrpc HTTP/1.1\r\n${lines.join("")}\r\n`, "latin1");
  const answer = once(socket, "data").then(([data]) =>
    Number(data.toString("latin1").slice(9, 12)),
  );
  return { socket, closed, answer };
}

/** The status that the server answers a request for a session with. */
async function status(served, request) {
  const { socket, answer } = await open(served, request);
  const answered = await answer;
  socket.destroy();
  return answered;
}

const Admitted = 101;
const Refused = 403;

test("a session opens once admit returned true, and then carries calls", async (t) => {
  const answer = deferred();
  const seen = [];
  const served = await serve(
    t,
    { unary: (_request, { transport }) => ({ message: transport }) },
    {
      webTransport: {
        admit(request) {
          seen.push(request);
          return answer.promise;
        },
      },
    },
  );
  // The WebSocket of Node.js, which asks nobody else whom it trusts.
  tls.setDefaultCACertificates([served.tls.ca]);
  const connecting = connect(`https://127.0.0.1:${served.tcpPort}/trevrpc`, {
    transports: ["websocket"],
  });
  await until(() => seen.length > 0, "a request to admit the session");
  assert.equal(await Promise.race([connecting, Promise.resolve("waits")]), "waits");
  answer.resolve(true);
  const channel = await connecting;
  t.after(() => channel.close());
  assert.equal((await createClient(Echo, channel).unary({})).message, "websocket");
  assert.equal(seen.length, 1);
  assert.equal(seen[0].signal.aborted, false);
});

test("admit is told of the request, whose origin was found allowed", async (t) => {
  const seen = [];
  const admit = (request) => {
    seen.push(request);
    return request.headers.get("cookie") === "session=ada";
  };
  const served = await serve(t, {}, { webTransport: { allowedOrigins: [App], admit } });
  // The last ones have a byte from 0x80 to 0x9f, in which windows-1252 differs from Latin-1.
  const headers = { cookie: "session=ada", "x-name": "Zürich", "x-euro": "\u00e2\u0082\u00ac" };
  assert.equal(await status(served, { headers }), Admitted);
  const [{ remoteAddress, headers: received, signal, ...rest }] = seen;
  const authority = `localhost:${served.tcpPort}`;
  assert.deepEqual(rest, { method: "GET", authority, path: "/trevrpc", origin: App });
  assert.equal(remoteAddress.address, "127.0.0.1");
  assert.ok(remoteAddress.port > 0);
  assert.equal(received.get("x-name"), "Zürich");
  assert.equal(received.get("x-euro"), headers["x-euro"]);
  assert.equal(received.get("Origin"), App);
  assert.ok(signal instanceof AbortSignal);

  assert.equal(await status(served, { headers: { cookie: "session=eve" } }), Refused);
  assert.equal(seen.length, 2);
  // Another site's page is refused with the cookies of its visitor too, and nobody asked.
  assert.equal(await status(served, { origin: "https://evil.example", headers }), Refused);
  assert.equal(seen.length, 2);
  // The server's own pages, and clients that are no browsers, are allowed without being listed.
  assert.equal(await status(served, { origin: `https://${authority}`, headers }), Admitted);
  assert.equal(await status(served, { origin: null, headers }), Admitted);
  assert.equal(seen.at(-1).origin, undefined);
});

test("with every origin allowed, admit decides on the origin", async (t) => {
  const tenants = new Set(["https://a.example"]);
  const admit = async ({ origin }) => tenants.has(origin);
  const served = await serve(t, {}, { webTransport: { allowedOrigins: "*", admit } });
  assert.equal(await status(served, { origin: "https://a.example" }), Admitted);
  assert.equal(await status(served, { origin: "https://b.example" }), Refused);
  tenants.add("https://b.example");
  assert.equal(await status(served, { origin: "https://b.example" }), Admitted);
});

test("only true admits, and onError hears of any other mistake", async (t) => {
  const refused = new TrevRpcError(Code.PermissionDenied, "no");
  const lost = new Error("the database is gone");
  const answers = [
    [() => false, undefined],
    [async () => false, undefined],
    [() => undefined, TypeError],
    [() => 1, TypeError],
    [async () => "true", TypeError],
    [() => ({ admitted: true }), TypeError],
    [
      () => {
        throw lost;
      },
      lost,
    ],
    [() => Promise.reject(lost), lost],
    [() => Promise.reject(refused), refused],
  ];
  let answer;
  const errors = [];
  const served = await serve(
    t,
    {},
    {
      webTransport: { allowedOrigins: "*", admit: () => answer() },
      onError: (...args) => errors.push(args),
    },
  );
  for (const [next, expected] of answers) {
    answer = next;
    assert.equal(await status(served), Refused, String(next));
    const heard = errors.splice(0);
    if (expected === undefined) {
      assert.deepEqual(heard, []);
    } else {
      assert.equal(heard.length, 1);
      const [[error, context]] = heard;
      assert.ok(error === expected || error instanceof expected, String(error));
      assert.equal(context, undefined);
    }
  }
  answer = () => true;
  assert.equal(await status(served), Admitted);
});

/** Whether `error` is a TrevRpcError with `code`. */
const isStatus = (error, code) => error instanceof TrevRpcError && error.code === code;

test("the signal aborts when the client leaves, and nobody hears what comes of it", async (t) => {
  const signals = [];
  const errors = [];
  let done = 0;
  const admit = async ({ signal }) => {
    signals.push(signal);
    try {
      await aborted(signal);
      // As what it waited for would.
      throw signal.reason;
    } finally {
      done += 1;
    }
  };
  const served = await serve(
    t,
    {},
    { webTransport: { allowedOrigins: "*", admit }, onError: (error) => errors.push(error) },
  );
  const { socket } = await open(served);
  await until(() => signals.length > 0, "a request to admit the session");
  socket.destroy();
  await until(() => done > 0, "the end of admit");
  assert.ok(isStatus(signals[0].reason, Code.Cancelled), String(signals[0].reason));
  // Nothing is left of the session, whether or not its admit had been done.
  assert.deepEqual(errors, []);
});

test("a session that is not admitted in time is refused", async (t) => {
  const logged = [];
  setRuntimeLog({ log: (event) => logged.push(event) });
  t.after(() => setRuntimeLog());
  let reason;
  const admit = async ({ signal }) => {
    await aborted(signal);
    reason = signal.reason;
    return true;
  };
  const served = await serve(t, {}, { webTransport: { allowedOrigins: "*", admit } });
  assert.equal(await status(served), Refused);
  await until(() => reason !== undefined && logged.length > 0, "the end of admit");
  assert.ok(isStatus(reason, Code.DeadlineExceeded), String(reason));
  assert.match(logged[0].message, /admission took too long/);
});

test("close() refuses the sessions that wait, and does not wait for admit", async (t) => {
  const signals = [];
  const errors = [];
  const never = deferred();
  t.after(() => never.resolve(true));
  const admit = ({ signal }) => {
    signals.push(signal);
    return never.promise;
  };
  const served = await serve(
    t,
    {},
    {
      webTransport: { allowedOrigins: "*", admit },
      onError: (error) => errors.push(error),
    },
  );
  const { answer, closed } = await open(served);
  await until(() => signals.length > 0, "a request to admit the session");
  await served.server.close();
  assert.ok(isStatus(signals[0].reason, Code.Unavailable), String(signals[0].reason));
  assert.equal(await answer, 503);
  await closed;
  assert.deepEqual(errors, []);
});

test("an admit that goes on without its session counts towards maxConnections", async (t) => {
  const waiting = [];
  const admit = ({ signal }) => {
    const answer = deferred();
    waiting.push({ signal, answer });
    return answer.promise;
  };
  const served = await serve(
    t,
    {},
    { webTransport: { allowedOrigins: "*", admit }, maxConnections: 2 },
  );
  for (const count of [1, 2]) {
    const { socket } = await open(served);
    await until(() => waiting.length === count, "a request to admit the session");
    socket.destroy();
    await aborted(waiting[count - 1].signal);
  }
  // The server has no connection any more, but admit is busy with two sessions.
  assert.equal(await status(served), Refused);
  assert.equal(waiting.length, 2);

  waiting[0].answer.resolve(false);
  await waiting[0].answer.promise;
  const { socket, answer } = await open(served);
  await until(() => waiting.length === 3, "a request to admit the session");
  waiting[2].answer.resolve(true);
  assert.equal(await answer, Admitted);
  socket.destroy();
  waiting[1].answer.resolve(false);
});

test("admit has to be a function", () => {
  for (const admit of [true, "https://app.example", null, {}]) {
    assert.throws(
      () => createServer({ developmentCertificate: true, webTransport: { admit } }),
      (error) => isStatus(error, Code.InvalidArgument),
    );
  }
});

test("an answer for a session that is not there does nothing", () => {
  nativeBridge().native.admit(-1_000_000, true);
});
