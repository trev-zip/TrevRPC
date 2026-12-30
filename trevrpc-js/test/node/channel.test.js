// How channels and servers of Node.js come and go.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import test from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { Worker } from "node:worker_threads";

import { rolldown } from "rolldown";

import { nativeBridge } from "../../src/node/bridge.js";
import { Code, TrevRpcError, connect, createChannel, createClient } from "../../src/node/index.js";
import { createServer } from "../../src/node/server.js";
import {
  Echo,
  aborted,
  dial,
  echo as handlers,
  echoClient,
  relay,
  serve,
  until,
} from "./support.js";

const root = fileURLToPath(new URL("../..", import.meta.url));
const failsWith = (code) => (error) => error instanceof TrevRpcError && error.code === code;

/**
 * Runs `script`, a module, in a Node.js of its own, and returns its exit code and output. Calls
 * `onOutput` when there is some.
 */
async function run(script, env = {}, flags = [], onOutput = () => {}) {
  const child = spawn(process.execPath, [...flags, "--input-type=module", "-e", script], {
    cwd: root,
    env: { ...process.env, ...env },
    stdio: ["ignore", "pipe", "pipe"],
    timeout: 20_000,
  });
  let output = "";
  child.stdout.on("data", (data) => {
    output += data;
    onOutput();
  });
  let errors = "";
  child.stderr.setEncoding("utf8").on("data", (data) => (errors += data));
  const [code, signal] = await once(child, "close");
  // Of a system that grants small socket buffers, the runtime warns.
  output += errors.replace(/^\[trevrpc\] the UDP receive buffer .*\n/m, "");
  return { code: code ?? signal, output };
}

test("a channel trusts a server by its CA, by a hash, or at all", async (t) => {
  const served = await serve(t);
  const { url, tls, server } = served;
  const { hashes } = server.developmentCertificate;
  const works = async (options) => {
    const channel = await connect(url, { transports: ["quic"], ...options });
    try {
      const client = createClient(Echo, channel);
      assert.equal((await client.unary({ message: "m" })).message, "m");
    } finally {
      channel.close();
    }
  };
  await works({ tls });
  await works({ serverCertificateHashes: hashes });
  await works({ tls: { rejectUnauthorized: false } });
  const wrong = [{ algorithm: "sha-256", value: new Uint8Array(32) }];
  for (const options of [{}, { serverCertificateHashes: wrong }]) {
    await assert.rejects(works(options), failsWith(Code.Unavailable));
  }
  await assert.rejects(works({ tls: { ca: [] } }), failsWith(Code.InvalidArgument));
  assert.throws(
    () => createChannel(url, { tls: { ca: "-----BEGIN nonsense" } }),
    failsWith(Code.InvalidArgument),
  );
  await assert.rejects(works({ transports: ["carrier pigeon"] }), TypeError);
  await assert.rejects(connect("http://localhost"), failsWith(Code.InvalidArgument));
});

test("a channel falls back to QMux over TLS where UDP does not get through", async (t) => {
  const { tls, tcpPort } = await serve(t);
  // Nothing listens on this UDP port, but the server does on this TCP port.
  const channel = await dial(t, { url: "https://127.0.0.1:24999", tls, tcpPort });
  assert.equal(channel.transport, "qmux");
});

test("tcpAddress takes a host name, an IP address, and nothing else", async (t) => {
  const { tls, tcpPort } = await serve(t);
  // Nothing listens on the port of the URL.
  const url = "https://127.0.0.1:24999";
  const transports = ["qmux"];
  for (const host of ["localhost", "127.0.0.1"]) {
    const channel = await connect(url, { tls, transports, tcpAddress: `${host}:${tcpPort}` });
    const reply = await createClient(Echo, channel).unary({ message: host });
    assert.equal(reply.message, host);
    channel.close();
  }
  for (const tcpAddress of ["localhost", ":1", "[]:1", "[::1]", "::1:1", "a:0", "a:65536", "a:b"]) {
    assert.throws(
      () => createChannel(url, { transports, tcpAddress }),
      (error) =>
        failsWith(Code.InvalidArgument)(error) &&
        error.statusMessage === `tcpAddress "${tcpAddress}" is not host:port`,
    );
  }
});

test("the connect timeout ends each attempt to reach a server that does not answer", async (t) => {
  const server = await relay(t);
  const isTimeout = (error) =>
    failsWith(Code.Unavailable)(error) && /timed out after 50 ?ms$/.test(error.statusMessage);
  const options = { transports: ["quic"], connectTimeoutMs: 50 };
  await assert.rejects(connect(server.url, options), isTimeout);
  const attempts = [];
  const channel = createChannel(server.url, {
    ...options,
    onStateChange: ({ attempt, error }) => attempts.push([attempt, isTimeout(error)]),
  });
  t.after(() => channel.close());
  await until(() => attempts.length === 2, "the second attempt to reconnect");
  assert.deepEqual(attempts, [
    [1, true],
    [2, true],
  ]);
});

test("the connect timeout does not count the wait for compression settings", async (t) => {
  const { url } = await relay(t);
  const connects = t.mock.method(nativeBridge().addon.NativeChannel.prototype, "connect").mock;
  const settings = Promise.withResolvers();
  const connecting = connect(url, {
    transports: ["quic"],
    connectTimeoutMs: 50,
    compression: settings.promise,
  });
  const connected = assert.rejects(connecting, failsWith(Code.Unavailable));
  // Longer than the timeout.
  const early = await Promise.race([connected.then(() => "failed"), sleep(100, "waits")]);
  assert.equal(early, "waits");
  assert.equal(connects.callCount(), 0);
  settings.resolve(undefined);
  await connected;
  assert.equal(connects.callCount(), 1);
});

test("the idle timeout keeps a quiet connection open, and ends one to a server that vanished", async (t) => {
  const { port, tls } = await serve(t);
  const server = await relay(t, port);
  const idleTimeoutMs = 2_500;
  const channel = await dial(t, { url: server.url, tls }, { transports: ["quic"], idleTimeoutMs });
  await createClient(Echo, channel).unary({});
  // Only the keep-alives of the client get it through this: the server's are 15 seconds apart.
  await sleep(idleTimeoutMs + 500);
  assert.equal(channel.state, "ready");
  assert.equal(server.connections.size, 1);
  server.isBlocked = true;
  // By default it takes 30 seconds.
  await until(() => channel.state === "reconnecting", "the end of the connection");
});

test("a channel keeps its minimum of QUIC connections, and the addon gets the maximum", async (t) => {
  const { port, tls } = await serve(t);
  const connects = t.mock.method(nativeBridge().addon.NativeChannel.prototype, "connect").mock;
  const server = await relay(t, port);
  const options = { transports: ["quic"], minQuicConnections: 3, maxQuicConnections: 4 };
  await dial(t, { url: server.url, tls }, options);
  assert.equal(server.connections.size, 3);
  // When a channel dials more depends on round trip times; trevrpc-rust tests that with its own.
  const [{ arguments: passed }] = connects.calls;
  assert.deepEqual([passed[1].minQuicConnections, passed[1].maxQuicConnections], [3, 4]);
});

test("the timeouts of a channel have the defaults of the other clients", async (t) => {
  const { url, tls } = await serve(t);
  const { NativeChannel } = nativeBridge().addon;
  const connects = t.mock.method(NativeChannel.prototype, "connect").mock;
  const timeouts = async (options) => {
    const channel = await connect(url, { tls, transports: ["quic"], ...options });
    channel.close();
    const { connectTimeout, idleTimeout, tcpUserTimeout } = connects.calls.at(-1).arguments[1];
    return { connectTimeout, idleTimeout, tcpUserTimeout };
  };
  assert.deepEqual(await timeouts({}), {
    connectTimeout: 10_000,
    idleTimeout: 30_000,
    tcpUserTimeout: 30_000,
  });
  assert.deepEqual(await timeouts({ connectTimeoutMs: 0, idleTimeoutMs: 0 }), {
    connectTimeout: undefined,
    idleTimeout: 0,
    tcpUserTimeout: 0,
  });
  assert.deepEqual(await timeouts({ idleTimeoutMs: 5_000, tcpUserTimeoutMs: 7_000 }), {
    connectTimeout: 10_000,
    idleTimeout: 5_000,
    tcpUserTimeout: 7_000,
  });
});

test("invalid channel options are InvalidArgument, before anything connects", () => {
  for (const [options, message] of [
    [{ idleTimeoutMs: -1 }, /^idleTimeoutMs must/],
    [{ idleTimeoutMs: Number.MAX_VALUE }, /idle timeout is too long/],
    [{ tcpUserTimeoutMs: Number.NaN }, /^tcpUserTimeoutMs must/],
    [{ minQuicConnections: 0 }, /^minQuicConnections must/],
    [{ maxQuicConnections: 1.5 }, /^maxQuicConnections must/],
  ]) {
    assert.throws(
      () => createChannel("https://127.0.0.1:24998", options),
      (error) => failsWith(Code.InvalidArgument)(error) && message.test(error.statusMessage),
    );
  }
});

test("a channel reconnects when the server comes back", async (t) => {
  const first = await serve(t);
  const states = [];
  // When each state came, and why, to tell which attempt took long if one does.
  const start = performance.now();
  const log = [];
  const channel = await dial(t, first, {
    onStateChange: ({ state, attempt, delayMs, error }) => {
      states.push(attempt ? `${state} ${attempt}` : state);
      const at = `${Math.round(performance.now() - start)} ms`;
      log.push([at, states.at(-1), delayMs && `after ${Math.round(delayMs)} ms`, error?.message]);
    },
  });
  const client = createClient(Echo, channel);
  await client.unary({});
  const { cert, key } = await certificate();
  await first.server.close();
  await until(() => channel.state === "reconnecting");
  await assert.rejects(client.unary({}), failsWith(Code.Unavailable));
  assert.equal(await channel.connectionStats(), undefined);
  const second = createServer({ tls: { cert, key } });
  second.addService(Echo, handlers);
  await second.listen({ host: "127.0.0.1", port: first.port, tcpPort: first.tcpPort });
  t.after(() => second.close());
  const listened = Math.round(performance.now() - start);
  // Another certificate, which the channel does not trust.
  await until(
    () => states.includes("reconnecting 3"),
    () => {
      const lines = log.map((entry) => entry.filter(Boolean).join(": "));
      return `the third attempt (listening at ${listened} ms; ${lines.join("; ")})`;
    },
  );
  await second.close();
  channel.close();
  assert.equal(channel.state, "closed");
  assert.equal(states[0], "ready");
  assert.equal(states.at(-1), "closed");
});

test("a server that restarts with its certificate gets its clients back", async (t) => {
  const { cert, key } = await certificate();
  const start = async (listen) => {
    const server = createServer({ tls: { cert, key } });
    server.addService(Echo, handlers);
    const address = await server.listen({ host: "127.0.0.1", ...listen });
    t.after(() => server.close());
    return { server, address };
  };
  const { server, address } = await start();
  const url = `https://127.0.0.1:${address.port}`;
  const channel = createChannel(url, { tls: { ca: cert, serverName: "localhost" } });
  t.after(() => channel.close());
  // Waits for the first connection.
  const client = createClient(Echo, channel, { timeoutMs: 5000 });
  assert.equal((await client.unary({ message: "1" })).message, "1");
  const call = await client.bidi();
  await call.send({ message: "in flight" });
  assert.equal((await call.recv()).message, "in flight");
  await server.close();
  await assert.rejects(call.recv(), TrevRpcError);
  await until(() => channel.state === "reconnecting");
  await start({ port: address.port, tcpPort: address.tcpPort });
  await channel.waitUntilReady();
  assert.equal((await client.unary({ message: "2" })).message, "2");
});

test("calls wait for a channel that connects, within their own limits", async (t) => {
  // Nothing answers there.
  const channel = createChannel("https://127.0.0.1:24998", { transports: ["quic"] });
  t.after(() => channel.close());
  const client = createClient(Echo, channel);
  await assert.rejects(client.unary({}, { timeoutMs: 50 }), failsWith(Code.DeadlineExceeded));
  const signal = AbortSignal.timeout(50);
  await assert.rejects(client.bidi({ signal }), failsWith(Code.Cancelled));
  for (const transports of [undefined, ["quic"]]) {
    await assert.rejects(
      connect("https://127.0.0.1:24998", { transports, signal: AbortSignal.timeout(50) }),
      failsWith(Code.Cancelled),
    );
  }
});

test("connection metadata goes with every call, and can change", async (t) => {
  const client = await echoClient(
    t,
    { unary: (_, { metadata }) => ({ message: new TextDecoder().decode(metadata.token) }) },
    { channel: { connectionMetadata: { token: "a" } } },
  );
  assert.equal((await client.unary({})).message, "a");
  assert.equal((await client.unary({}, { metadata: { token: "own" } })).message, "own");
});

test("a server stops with its calls, and says why it cannot start", async (t) => {
  let reason;
  const called = Promise.withResolvers();
  const served = await serve(t, {
    unary: (_request, { signal }) =>
      new Promise((resolve) => {
        signal.addEventListener("abort", () => {
          reason = signal.reason;
          resolve({});
        });
        called.resolve();
      }),
  });
  const channel = await dial(t, served);
  const pending = createClient(Echo, channel).unary({});
  const second = createServer({ developmentCertificate: true });
  await assert.rejects(
    second.listen({ host: "127.0.0.1", port: served.port }),
    (error) => failsWith(Code.Unavailable)(error) && /address already in use/i.test(error.message),
  );
  await second.close();
  await called.promise;
  await Promise.all([assert.rejects(pending, TrevRpcError), served.server.close()]);
  assert.equal(reason.code, Code.Unavailable);
  await served.server.closed;
  await assert.rejects(served.server.listen(), failsWith(Code.FailedPrecondition));
});

test("closing a server waits for its handlers to clean up", async (t) => {
  // Waits until its call is cancelled, and then takes a while to clean up.
  let running = 0;
  const cleansUp = async (signal) => {
    running += 1;
    try {
      await aborted(signal);
    } finally {
      await sleep(100);
      running -= 1;
    }
  };
  // Its next() fails with the call, and only return() cleans up.
  const iterator = (signal) => {
    running += 1;
    const next = async () => {
      await aborted(signal);
      throw signal.reason;
    };
    return {
      next,
      async return() {
        await sleep(100);
        running -= 1;
        return { done: true, value: undefined };
      },
    };
  };
  const handlers = {
    unary: (_request, { signal }) => cleansUp(signal),
    clientStream: (_requests, { signal }) => cleansUp(signal),
    serverStream: (_request, { signal }) => ({ [Symbol.asyncIterator]: () => iterator(signal) }),
    async *bidi(_requests, { signal }) {
      yield { message: "started" };
      await cleansUp(signal);
    },
  };
  const calls = [
    (client) => client.unary({}),
    async (client) => (await client.clientStream()).closeAndRecv(),
    async (client) => {
      for await (const _ of await client.serverStream({}));
    },
    async (client) => {
      const call = await client.bidi();
      await call.recv();
      await call.recv();
    },
  ];
  for (const [closes, options] of [
    [({ server }) => server.close(), {}],
    // Without a limit.
    [({ server }) => server.close(), { shutdownTimeoutMs: 0 }],
    [({ server }) => (void server.close(), server.closed), {}],
  ]) {
    const served = await serve(t, handlers, options);
    const client = createClient(Echo, await dial(t, served));
    const pending = calls.map((call) => assert.rejects(call(client), TrevRpcError));
    await until(
      () => running === calls.length,
      () => `${calls.length} handlers, not ${running},`,
    );
    await closes(served);
    assert.equal(running, 0);
    await Promise.all(pending);
  }
});

test("closing a server waits for the HTTP requests that fetch answers", async (t) => {
  let running = 0;
  const fetch = ({ url, signal }) => {
    running += 1;
    if (new URL(url).pathname === "/answer") {
      return aborted(signal).then(async () => {
        await sleep(100);
        running -= 1;
        return new Response();
      });
    }
    const cancel = async () => {
      await sleep(100);
      running -= 1;
    };
    return new Response(new ReadableStream({ cancel }));
  };
  const { server, tcpPort } = await serve(t, {}, { http: true, fetch });
  const https = await import("node:https");
  const ca = server.developmentCertificate.pem;
  const requests = ["/answer", "/body"].map((path) => {
    const target = { host: "127.0.0.1", port: tcpPort, path, servername: "localhost", ca };
    return https
      .request(target)
      .on("error", () => {})
      .end();
  });
  await until(() => running === 2, "the arrival of the requests");
  // The clients leave, so that the server itself has nothing more to wait for.
  for (const request of requests) {
    request.destroy();
  }
  await server.close();
  assert.equal(running, 0);
});

test("an HTTP request that the shutdown timeout cancels can still end, and is not reported", async (t) => {
  const called = Promise.withResolvers();
  const errors = [];
  let isDone = false;
  const { server, tcpPort } = await serve(
    t,
    {},
    {
      http: true,
      shutdownTimeoutMs: 200,
      onError: (error) => errors.push(error),
      async fetch({ signal }) {
        called.resolve();
        await aborted(signal);
        isDone = true;
        return new Response();
      },
    },
  );
  const https = await import("node:https");
  const { pem } = server.developmentCertificate;
  https
    .get({ host: "127.0.0.1", port: tcpPort, servername: "localhost", ca: pem })
    .on("error", () => {});
  await called.promise;
  await server.close();
  assert.ok(isDone);
  assert.deepEqual(errors, []);
});

test("a server that failed rejects at once, but closing it waits for its handlers", async (t) => {
  const called = Promise.withResolvers();
  let isDone = false;
  // What hears of the end of the server is the first that listen() registers.
  const bridge = nativeBridge();
  const register = t.mock.method(bridge, "register");
  const served = await serve(t, {
    async unary(_request, { signal }) {
      called.resolve();
      await aborted(signal);
      await new Promise((resolve) => setTimeout(resolve, 100));
      isDone = true;
      return {};
    },
  });
  const [ending] = register.mock.calls
    .map((call) => call.arguments[0])
    .filter((target) => Object.hasOwn(target, "failed"));
  const client = createClient(Echo, await dial(t, served));
  const pending = assert.rejects(client.unary({}), TrevRpcError);
  await called.promise;
  const failure = new TrevRpcError(Code.Unavailable, "the socket is gone");
  ending.failed(failure);
  const isFailure = (error) => error === failure;
  await assert.rejects(served.server.closed, isFailure);
  assert.equal(isDone, false);
  await assert.rejects(served.server.close(), isFailure);
  assert.equal(isDone, true);
  await pending;
  // It is closed, and serve() would only see it reject again.
  served.server.close = async () => {};
});

test("a handler that ignores the end of its call delays the server's by its timeout", async (t) => {
  const called = Promise.withResolvers();
  const errors = [];
  const served = await serve(
    t,
    {
      unary: () => {
        called.resolve();
        return new Promise(() => {});
      },
    },
    { shutdownTimeoutMs: 300, onError: (...reported) => errors.push(reported) },
  );
  const client = createClient(Echo, await dial(t, served));
  const pending = assert.rejects(client.unary({}), TrevRpcError);
  await called.promise;
  const startedAt = performance.now();
  await served.server.close();
  const took = performance.now() - startedAt;
  // Timers may fire a little early.
  assert.ok(took > 290 && took < 5_000, `it took ${took} ms`);
  // Told once, however often it is closed.
  await served.server.close();
  assert.equal(errors.length, 1);
  assert.match(errors[0][0].message, /closed after 300 ms .* handlers that still ran: 1$/);
  assert.equal(errors[0][1], undefined);
  await pending;
});

test("closing a server that is about to listen stops that", async (t) => {
  const served = await serve(t);
  const cases = [
    // Closed while it looks the host up, and while it binds.
    [{ host: "localhost" }, Code.FailedPrecondition],
    [{ host: "127.0.0.1" }, Code.FailedPrecondition],
    // It fails by itself.
    [{ host: "127.0.0.1", port: served.port }, Code.Unavailable],
  ];
  for (const [options, code] of cases) {
    const server = createServer({ developmentCertificate: true });
    const listening = assert.rejects(server.listen(options), failsWith(code));
    await Promise.all([listening, server.close()]);
    await server.closed;
    await assert.rejects(server.listen(), failsWith(Code.FailedPrecondition));
  }
});

test("invalid server options are InvalidArgument", async () => {
  const invalid = failsWith(Code.InvalidArgument);
  assert.throws(() => createServer(), invalid);
  assert.throws(() => createServer({ tls: { cert: "x" } }), invalid);
  assert.throws(() => createServer({ developmentCertificate: true, fetch: 1 }), invalid);
  await assert.rejects(createServer({ tls: { cert: "x", key: "y" } }).listen(), invalid);
  const server = createServer({ developmentCertificate: true });
  assert.throws(() => server.addService({}, {}), invalid);
  assert.throws(() => server.addService(Echo, { unary: 5 }), invalid);
  server.addService(Echo, handlers);
  assert.throws(() => server.addService(Echo, handlers), invalid);
  await assert.rejects(
    createServer({ developmentCertificate: true, trustedUdpProxies: ["x"] }).listen(),
    invalid,
  );
});

test("a server presents a certificate that replaces its own", async (t) => {
  const before = await certificate();
  const after = await certificate();
  const { server, url } = await serve(t, {}, { developmentCertificate: undefined, tls: before });
  const trusts = (ca) =>
    connect(url, { transports: ["quic"], tls: { ca, serverName: "localhost" } }).then((channel) =>
      channel.close(),
    );
  await trusts(before.cert);
  await assert.rejects(trusts(after.cert));
  server.setCertificate(after);
  await trusts(after.cert);
  assert.throws(() => server.setCertificate({ cert: "x", key: "y" }), TrevRpcError);
});

test("a server answers other HTTP requests with fetch", async (t) => {
  const errors = [];
  const { tcpPort, server } = await serve(
    t,
    {},
    {
      onError: (error) => errors.push(error),
      async fetch(request, { protocol }) {
        const url = new URL(request.url);
        if (url.pathname === "/fail") {
          throw new Error("no");
        }
        const body = await request.text();
        return new Response(`${request.method} ${url.pathname}${url.search} ${body} ${protocol}`, {
          status: 201,
          headers: [
            ["x-seen", request.headers.get("x-sent") ?? ""],
            ["set-cookie", "a=1"],
            ["set-cookie", "b=2"],
          ],
        });
      },
    },
  );
  const { pem } = server.developmentCertificate;
  const https = await import("node:https");
  const send = (path, options, body) =>
    new Promise((resolve, reject) => {
      const target = { host: "127.0.0.1", port: tcpPort, servername: "localhost", ca: pem, path };
      const request = https.request({ ...target, ...options }, async (response) => {
        const parts = await response.toArray();
        resolve({ response, text: Buffer.concat(parts).toString() });
      });
      request.on("error", reject).end(body);
    });
  const posted = await send(
    "/path?q=1",
    { method: "POST", headers: { "x-sent": "ü" } },
    // As bytes: with a string, Node.js encodes the headers as UTF-8 too.
    Buffer.alloc(200_000, "x"),
  );
  assert.equal(posted.text, `POST /path?q=1 ${"x".repeat(200_000)} HTTP/1.1`);
  assert.equal(posted.response.statusCode, 201);
  assert.equal(posted.response.headers["x-seen"], "ü");
  assert.deepEqual(posted.response.headers["set-cookie"], ["a=1", "b=2"]);
  assert.equal((await send("/", { method: "GET" })).text, "GET /  HTTP/1.1");
  assert.equal((await send("/", { method: "HEAD" })).text, "");
  assert.equal((await send("/fail", {})).response.statusCode, 500);
  assert.deepEqual(
    errors.map((error) => error.message),
    ["no"],
  );
});

test("a response that comes after the client left is cancelled", async (t) => {
  const started = Promise.withResolvers();
  const left = Promise.withResolvers();
  const cancelled = Promise.withResolvers();
  const { tcpPort, server } = await serve(
    t,
    {},
    {
      async fetch({ signal }) {
        signal.addEventListener("abort", left.resolve);
        started.resolve();
        await left.promise;
        return new Response(new ReadableStream({ cancel: () => cancelled.resolve() }));
      },
    },
  );
  const https = await import("node:https");
  const { pem } = server.developmentCertificate;
  const target = { host: "127.0.0.1", port: tcpPort, servername: "localhost", ca: pem };
  const request = https.request(target);
  request.on("error", () => {});
  request.end();
  await started.promise;
  request.destroy();
  await cancelled.promise;
});

test("a client that leaves while it sends a request aborts its signal, and is no error", async (t) => {
  const started = Promise.withResolvers();
  const left = Promise.withResolvers();
  const errors = [];
  const { tcpPort, server } = await serve(
    t,
    {},
    {
      http: true,
      onError: (error) => errors.push(error),
      async fetch(request) {
        started.resolve();
        try {
          return new Response(await request.text());
        } catch (error) {
          left.resolve({ isAborted: request.signal.aborted, reason: request.signal.reason, error });
          throw error;
        }
      },
    },
  );
  const https = await import("node:https");
  const { pem } = server.developmentCertificate;
  const target = { host: "127.0.0.1", port: tcpPort, servername: "localhost", ca: pem };
  const request = https.request({ ...target, method: "POST" });
  request.on("error", () => {});
  request.write("the start of a body");
  await started.promise;
  request.destroy();
  const { isAborted, reason, error } = await left.promise;
  assert.ok(isAborted);
  assert.equal(error, reason);
  assert.ok(failsWith(Code.Cancelled)(reason));
  await server.close();
  assert.deepEqual(errors, []);
});

test("a channel that reconnects keeps the process running only for who waits for it", async (t) => {
  const { cert, key } = await certificate();
  const start = async (listen) => {
    const server = createServer({ tls: { cert, key } });
    server.addService(Echo, handlers);
    const address = await server.listen({ host: "127.0.0.1", ...listen });
    t.after(() => server.close());
    return { server, address };
  };
  const script = (port, wait) => `
    import { connect } from "trevrpc/client";
    const lost = Promise.withResolvers();
    const channel = await connect("https://127.0.0.1:${port}", {
      tls: { rejectUnauthorized: false },
      onStateChange: ({ state }) => state === "reconnecting" && lost.resolve(),
    });
    // Only the test's own timer keeps the process running until then.
    const timer = setInterval(() => {}, 1000);
    process.stdout.write("connected ");
    await lost.promise;
    clearInterval(timer);
    process.on("exit", () => console.log(channel.state));
    ${wait ? "await channel.waitUntilReady();" : ""}
  `;
  for (const wait of [false, true]) {
    const { server, address } = await start();
    const connected = Promise.withResolvers();
    const exited = run(script(address.port, wait), {}, [], connected.resolve);
    await connected.promise;
    await server.close();
    if (wait) {
      await start({ port: address.port, tcpPort: address.tcpPort });
    }
    const { code, output } = await exited;
    assert.deepEqual([code, output.trim()], [0, `connected ${wait ? "ready" : "reconnecting"}`]);
  }
});

test("an idle channel does not keep the process running, and a call does", async (t) => {
  const { url } = await serve(t, {
    async unary() {
      await new Promise((resolve) => setTimeout(resolve, 300));
      return { message: "late" };
    },
  });
  const { code, output } = await run(`
    import { connect, createClient } from "trevrpc/client";
    import { Echo } from "./build/interop/gen/interop_pb.js";
    const channel = await connect("${url}", { tls: { rejectUnauthorized: false } });
    createClient(Echo, channel).unary({}).then(({ message }) => console.log(message));
  `);
  assert.deepEqual([code, output.trim()], [0, "late"]);
});

test("an attempt to connect that nobody waits for does not keep the process running", async (t) => {
  const { url } = await relay(t);
  const { code, output } = await run(`
    import { createChannel } from "trevrpc/client";
    const channel = createChannel("${url}", { transports: ["quic"], connectTimeoutMs: 60_000 });
    process.on("exit", () => console.log(channel.state));
  `);
  assert.deepEqual([code, output.trim()], [0, "connecting"]);
});

test("a worker that ends takes its calls with it", async (t) => {
  const contexts = [];
  const { url } = await serve(t, {
    unary: (_request, context) => {
      contexts.push(context);
      return aborted(context.signal);
    },
  });
  const script = `
    const { parentPort } = require("node:worker_threads");
    (async () => {
      const { connect, createClient } = await import("${new URL("../../src/node/index.js", import.meta.url)}");
      const { createServer } = await import("${new URL("../../src/node/server.js", import.meta.url)}");
      const { Echo } = await import("${new URL("../../build/interop/gen/interop_pb.js", import.meta.url)}");
      const server = createServer({ developmentCertificate: true });
      await server.listen({ host: "127.0.0.1" });
      const channel = await connect("${url}", { tls: { rejectUnauthorized: false } });
      createClient(Echo, channel).unary({});
      parentPort.postMessage("ready");
    })();
  `;
  for (let round = 0; round < 3; round += 1) {
    const worker = new Worker(script, { eval: true });
    await once(worker, "message");
    await until(() => contexts.length === round + 1);
    await worker.terminate();
    await until(() => contexts[round].signal.aborted, "the end of the worker's call");
  }
});

test("the package says what is missing without the addon, and works until it is needed", async () => {
  const { code, output } = await run(
    `
    import { connect, createClient } from "trevrpc/client";
    import { createServer } from "trevrpc/server";
    for (const start of [() => connect("https://localhost"), async () => createServer({ developmentCertificate: true })]) {
      await start().catch((error) => console.log(\`\${error.name} \${error.code} \${error.message}\`));
    }
  `,
    { TREVRPC_NATIVE: "/nonexistent.node" },
  );
  assert.equal(code, 0);
  assert.equal(output.match(/TrevRpcError 9 .*cannot load @trevrpc\/native.*/g)?.length, 2, output);
});

test("the server cannot be imported in a browser, and the client is the browser's there", async (t) => {
  const importing = (specifier) => `export * from "${specifier}";`;
  const bundle = async (specifier) => {
    const build = await rolldown({
      cwd: root,
      input: "entry",
      platform: "browser",
      logLevel: "silent",
      plugins: [
        {
          name: "entry",
          resolveId: (id) => (id === "entry" ? `${root}/entry.js` : null),
          load: (id) => (id === `${root}/entry.js` ? importing(specifier) : null),
        },
      ],
    });
    t.after(() => build.close());
    const { output } = await build.generate({ format: "esm" });
    return output[0].code;
  };
  await assert.rejects(bundle("trevrpc/server"), /trevrpc\/server/);
  const client = await bundle("trevrpc/client");
  assert.match(client, /WebTransport/);
  assert.doesNotMatch(client, /@trevrpc\/native|node:/);

  const browser = await run(`import "trevrpc/server";`, {}, ["--conditions=browser"]);
  assert.notEqual(browser.code, 0);
  assert.match(browser.output, /ERR_PACKAGE_PATH_NOT_EXPORTED/);
});

/** A certificate for localhost and its key, in PEM. */
async function certificate() {
  const { execFile } = await import("node:child_process");
  const { promisify } = await import("node:util");
  const { stdout } = await promisify(execFile)("openssl", [
    ..."req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 10".split(" "),
    ..."-subj /CN=localhost -addext subjectAltName=DNS:localhost -keyout - -out -".split(" "),
    ..."-addext basicConstraints=critical,CA:FALSE".split(" "),
  ]);
  const [, key, cert] = stdout.match(/^(-+BEGIN PRIVATE.*?END PRIVATE KEY-+\n)(.*)$/s);
  return { key, cert };
}
