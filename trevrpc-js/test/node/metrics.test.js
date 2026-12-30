// What the server of Node.js reports of its calls to `metrics`.
import assert from "node:assert/strict";
import test from "node:test";

import { Code, TrevRpcError, createClient } from "../../src/node/index.js";
import { createServer } from "../../src/node/server.js";
import { Echo, dial, serve, until } from "./support.js";

const path = "/trevrpc.interop.v1.Echo";
const failsWith = (code, statusMessage) => (error) => {
  assert.ok(error instanceof TrevRpcError, String(error?.stack));
  assert.equal(error.code, code, error.message);
  if (statusMessage !== undefined) {
    assert.equal(error.statusMessage, statusMessage);
  }
  return true;
};

/** Metrics that keep what they hear. */
class Recorded {
  started = [];
  finished = [];

  callStarted(call) {
    this.started.push(call);
  }

  callFinished(call) {
    this.finished.push(call);
  }

  /** The call that finished after `count` others, once it did. */
  async end(count = 0) {
    await until(() => this.finished.length > count, `the end of call ${count}`);
    return this.finished[count];
  }
}

for (const transport of ["quic", "qmux"]) {
  test(`calls of every kind are reported over ${transport}`, async (t) => {
    const metrics = new Recorded();
    const served = await serve(t, {}, { metrics });
    const client = createClient(Echo, await dial(t, served, { transports: [transport] }));

    await client.unary({ message: "four" });
    const upload = await client.clientStream();
    await upload.sendAll([{ message: "ab" }, { message: "c" }]);
    await upload.closeAndRecv();
    for await (const _ of await client.serverStream({ message: "four", count: 3 }));
    const call = await client.bidi();
    await call.sendAll([{ message: "four" }]);
    for await (const _ of call);
    await metrics.end(3);

    assert.equal(metrics.started.length, 4);
    // Messages have two bytes besides the text, and four with an index or count.
    const expected = [
      ["Unary", "unary", 6, 6],
      ["ClientStream", "clientStreaming", 0, 7],
      ["ServerStream", "serverStreaming", 8, 6 + 8 + 8],
      ["Bidi", "bidirectionalStreaming", 0, 6],
    ];
    for (const [index, [name, kind, requestBytes, responseBytes]] of expected.entries()) {
      const started = metrics.started[index];
      const { address, port } = started.remoteAddress;
      assert.equal(address, "127.0.0.1");
      assert.ok(port > 0);
      assert.ok(started.id > (metrics.started[index - 1]?.id ?? 0));
      assert.deepEqual(started, {
        id: started.id,
        method: `${path}/${name}`,
        service: "trevrpc.interop.v1.Echo",
        name,
        registered: true,
        kind,
        transport,
        remoteAddress: { address, port },
        requestBytes,
        unreported: 0,
      });
      const finished = metrics.finished.find(({ id }) => id === started.id);
      assert.ok(finished.elapsedMs > 0 && finished.elapsedMs < 60_000);
      const { elapsedMs } = finished;
      assert.deepEqual(finished, {
        ...started,
        responseBytes,
        elapsedMs,
        code: Code.Ok,
        message: "",
      });
    }
  });
}

test("calls that fail are reported with why, also when the client is not told", async (t) => {
  const metrics = new Recorded();
  const errors = [];
  const failures = {
    status: new TrevRpcError(Code.NotFound, "no such thing"),
    internal: new TrevRpcError(Code.Internal, "the disk is full"),
    error: new Error("a bug"),
  };
  const served = await serve(
    t,
    {
      unary({ message }) {
        throw failures[message];
      },
    },
    { metrics, onError: (error) => errors.push(error) },
  );
  const client = createClient(Echo, await dial(t, served));
  const refused = failsWith(Code.Internal, "internal server error");
  await assert.rejects(client.unary({ message: "status" }), failsWith(Code.NotFound));
  await assert.rejects(client.unary({ message: "internal" }), refused);
  await assert.rejects(client.unary({ message: "error" }), refused);
  await metrics.end(2);
  assert.deepEqual(
    metrics.finished.map(({ code, message }) => [code, message]),
    [
      [Code.NotFound, "no such thing"],
      [Code.Internal, "the disk is full"],
      [Code.Internal, "internal server error"],
    ],
  );
  assert.deepEqual(errors, [failures.error]);
});

test("calls that no handler sees are reported too", async (t) => {
  const metrics = new Recorded();
  const served = await serve(
    t,
    { unary: null },
    {
      metrics,
      authorizer({ metadata }) {
        if (metadata.authorization === undefined) {
          throw new TrevRpcError(Code.Unauthenticated, "who?");
        }
      },
    },
  );
  const client = createClient(Echo, await dial(t, served));
  const metadata = { authorization: "me" };
  await assert.rejects(client.unary({}, { metadata }), failsWith(Code.Unimplemented));
  await assert.rejects(client.unary({}), failsWith(Code.Unauthenticated));
  const responses = Array.fromAsync(await client.serverStream({}));
  await assert.rejects(responses, failsWith(Code.Unauthenticated));
  await metrics.end(2);
  assert.deepEqual(
    metrics.finished.map((ended) => [ended.method, ended.service, ended.name, ended.registered]),
    [
      [`${path}/Unary`, "trevrpc.interop.v1.Echo", "Unary", false],
      [`${path}/Unary`, "trevrpc.interop.v1.Echo", "Unary", false],
      [`${path}/ServerStream`, "trevrpc.interop.v1.Echo", "ServerStream", true],
    ],
  );
  assert.deepEqual(
    metrics.finished.map(({ code }) => code),
    [Code.Unimplemented, Code.Unauthenticated, Code.Unauthenticated],
  );
  assert.equal(metrics.started.length, 3);
});

test("a unary call starts before it is authorized, and a streaming one after", async (t) => {
  const metrics = new Recorded();
  const asked = [];
  const served = await serve(
    t,
    {},
    { metrics, authorizer: () => new Promise((accept) => asked.push(accept)) },
  );
  const client = createClient(Echo, await dial(t, served));
  const streaming = Array.fromAsync(await client.serverStream({ message: "m", count: 1 }));
  await until(() => asked.length === 1, "the first question");
  const unary = client.unary({});
  await until(() => asked.length === 2, "the second question");
  await until(() => metrics.started.length === 1, "the start of the unary call");
  assert.equal(metrics.started[0].name, "Unary");
  asked[0]();
  await streaming;
  assert.deepEqual(
    metrics.started.map(({ name }) => name),
    ["Unary", "ServerStream"],
  );
  asked[1]();
  await unary;
});

for (const transport of ["quic", "qmux"]) {
  test(`a server reports the calls that it ends over ${transport} before it is closed`, async (t) => {
    const metrics = new Recorded();
    const served = await serve(
      t,
      // It does not notice that its call ended.
      { unary: () => new Promise(() => {}) },
      { metrics, shutdownTimeoutMs: 200, onError() {} },
    );
    const client = createClient(Echo, await dial(t, served, { transports: [transport] }));
    const pending = Array.from({ length: 10 }, () =>
      assert.rejects(client.unary({}), TrevRpcError),
    );
    await until(() => metrics.started.length === 10, "the start of the calls");
    assert.deepEqual(metrics.finished, []);
    await served.server.close();
    assert.equal(metrics.finished.length, 10);
    assert.ok(metrics.finished.every(({ code }) => code === Code.Unavailable));
    await Promise.all(pending);
  });
}

test("metrics may have one callback, and what one throws goes to onError", async (t) => {
  for (const name of ["callStarted", "callFinished"]) {
    const calls = [];
    const errors = [];
    const failure = new Error("no space left");
    const served = await serve(
      t,
      {},
      {
        metrics: {
          [name](call) {
            calls.push(call);
            throw failure;
          },
        },
        onError: (...reported) => errors.push(reported),
      },
    );
    const client = createClient(Echo, await dial(t, served));
    assert.equal((await client.unary({ message: "1" })).message, "1");
    assert.equal((await client.unary({ message: "2" })).message, "2");
    await until(() => errors.length === 2, "the errors");
    assert.ok(errors.every(([error, context]) => error === failure && context === undefined));
    assert.equal(calls.length, 2);
    assert.equal("code" in calls[0], name === "callFinished");
  }
});

test("metrics without callbacks are InvalidArgument", () => {
  for (const metrics of [null, {}, 5, { callStarted: 5 }, { callFinished() {}, callStarted: {} }]) {
    assert.throws(
      () => createServer({ developmentCertificate: true, metrics }),
      failsWith(Code.InvalidArgument),
    );
  }
});
