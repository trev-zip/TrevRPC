// The authorizer of the server of Node.js: what it sees, what it decides, and how it ends.
import assert from "node:assert/strict";
import test from "node:test";

import { nativeBridge } from "../../src/node/bridge.js";
import { Code, TrevRpcError, bearerMetadata, createClient } from "../../src/node/index.js";
import {
  bearerAuthorizer,
  bearerToken,
  chainAuthorizers,
  createServer,
  metadataAuthorizer,
} from "../../src/node/server.js";
import { Echo, aborted, dial, echoClient, serve, until } from "./support.js";

const failsWith = (code, statusMessage) => (error) => {
  assert.ok(error instanceof TrevRpcError, String(error?.stack));
  assert.equal(error.code, code, error.message);
  if (statusMessage !== undefined) {
    assert.equal(error.statusMessage, statusMessage);
  }
  return true;
};

/** A call of each kind, by the name of its method, which resolves once it succeeded. */
const calls = {
  Unary: (client, options) => client.unary({ message: "m" }, options),
  async ClientStream(client, options) {
    const call = await client.clientStream(options);
    await call.sendAll([{ message: "m" }]);
    return call.closeAndRecv();
  },
  async ServerStream(client, options) {
    for await (const _ of await client.serverStream({ message: "m", count: 2 }, options));
  },
  async Bidi(client, options) {
    const call = await client.bidi(options);
    await call.sendAll([{ message: "m" }]);
    for await (const _ of call);
  },
};

for (const transport of ["quic", "qmux"]) {
  test(`a refused caller cannot tell which methods exist over ${transport}`, async (t) => {
    const authorizer = bearerAuthorizer("secret");
    const missing = { unary: null, clientStream: null, serverStream: null, bidi: null };
    for (const [handlers, outcome] of [
      [{}, (call) => call],
      [missing, (call) => assert.rejects(call, failsWith(Code.Unimplemented))],
    ]) {
      const served = await serve(t, handlers, { authorizer });
      const client = createClient(Echo, await dial(t, served, { transports: [transport] }));
      for (const call of Object.values(calls)) {
        const refused = failsWith(Code.Unauthenticated, "request is not authenticated");
        await assert.rejects(call(client), refused);
        await assert.rejects(call(client, { metadata: bearerMetadata("other") }), refused);
        await outcome(call(client, { metadata: bearerMetadata("secret") }));
      }
    }
  });

  test(`an authorizer sees the call over ${transport}, and passes on what it found`, async (t) => {
    const seen = [];
    const values = [];
    const authorizer = async (context) => {
      seen.push(context);
      await Promise.resolve();
      context.values.set("user", bearerToken(context.metadata));
    };
    const interceptor = ({ name, values: found }) => {
      values.push(`${name} ${found.get("user")}`);
      found.set("user", `${found.get("user")}!`);
    };
    const echo = await echoClient(
      t,
      {
        unary: (_request, context) => ({ message: context.values.get("user") }),
        bidi: undefined,
      },
      { authorizer, interceptors: [interceptor], channel: { transports: [transport] } },
    );
    const options = { metadata: bearerMetadata("ada"), timeoutMs: 60_000 };
    assert.equal((await echo.unary({}, options)).message, "ada!");
    await calls.ClientStream(echo, options);
    await calls.ServerStream(echo, options);
    await assert.rejects(calls.Bidi(echo, options), failsWith(Code.Unimplemented));
    assert.deepEqual(values, ["Unary ada", "ClientStream ada", "ServerStream ada"]);
    assert.deepEqual(
      seen.map(({ method, service, name, kind }) => [method, service, name, kind]),
      [
        ["Unary", "unary"],
        ["ClientStream", "clientStreaming"],
        ["ServerStream", "serverStreaming"],
        ["Bidi", "bidirectionalStreaming"],
      ].map(([name, kind]) => [`/${Echo.typeName}/${name}`, Echo.typeName, name, kind]),
    );
    // The last one has no handler, which is all that tells it from the others.
    assert.deepEqual(
      seen.map(({ descriptor }) => descriptor),
      [Echo.method.unary, Echo.method.clientStream, Echo.method.serverStream, undefined],
    );
    for (const { transport: over, remoteAddress, earlyData, timeRemainingMs } of seen) {
      assert.equal(over, transport);
      assert.equal(remoteAddress.address, "127.0.0.1");
      assert.ok(remoteAddress.port > 0);
      assert.equal(earlyData, false);
      assert.ok(timeRemainingMs > 0 && timeRemainingMs <= 60_000);
    }
  });

  test(`a call that ends while its authorizer waits gets no handler over ${transport}`, async (t) => {
    let waiting = 0;
    let handled = 0;
    const reasons = [];
    const errors = [];
    const authorizer = async ({ signal, values }) => {
      values.set("user", "ada");
      waiting += 1;
      await aborted(signal);
      reasons.push(signal.reason);
      waiting -= 1;
      // As what it waited for would: nobody hears of it, as the call is over.
      throw signal.reason;
    };
    const handler = () => {
      handled += 1;
      return {};
    };
    const served = await serve(
      t,
      { unary: handler, clientStream: handler, serverStream: handler, bidi: handler },
      { authorizer, onError: (error) => errors.push(error) },
    );
    const channel = await dial(t, served, { transports: [transport] });
    const client = createClient(Echo, channel);

    /** Starts a call of each kind, which wait in the authorizer and then have to fail as `expected`. */
    const start = async (options, expected) => {
      const pending = Object.values(calls).map((call) =>
        assert.rejects(call(client, options), expected),
      );
      await until(
        () => waiting === pending.length,
        () => `${pending.length} waits, not ${waiting},`,
      );
      return pending;
    };
    /** Settles once the calls and their authorizers ended, and returns why these did. */
    const ended = async (pending) => {
      await Promise.all(pending);
      await until(() => waiting === 0, "the end of the authorizers");
      return reasons.splice(0).map((reason) => reason.code);
    };

    const controller = new AbortController();
    const cancelled = await start({ signal: controller.signal }, failsWith(Code.Cancelled));
    controller.abort();
    assert.deepEqual(await ended(cancelled), Array(4).fill(Code.Cancelled));

    // Long enough to get to the authorizer on a busy machine.
    const expired = await start({ timeoutMs: 2_000 }, failsWith(Code.DeadlineExceeded));
    for (const code of await ended(expired)) {
      // The client gives up at its deadline too, which can be what the server hears of first.
      assert.ok([Code.DeadlineExceeded, Code.Cancelled].includes(code), `ended with ${code}`);
    }

    // Closing the server waits for authorizers as for handlers.
    const pending = await start({}, TrevRpcError);
    await served.server.close();
    assert.equal(waiting, 0);
    assert.deepEqual(await ended(pending), Array(4).fill(Code.Unavailable));
    assert.equal(handled, 0);
    assert.deepEqual(errors, []);
  });
}

test("a chain that the end of its call cuts short does not pass for one that accepted it", async () => {
  const controller = new AbortController();
  const reason = new TrevRpcError(Code.Cancelled, "the client cancelled the call");
  let isAsked = false;
  const chain = chainAuthorizers(
    () => controller.abort(reason),
    () => {
      isAsked = true;
    },
  );
  await assert.rejects(chain({ signal: controller.signal }), (error) => error === reason);
  assert.equal(isAsked, false);
});

test("a status that an authorizer throws is the call's, and only that", async (t) => {
  const errors = [];
  const mistakes = {
    status: () => {
      throw new TrevRpcError(Code.PermissionDenied, "not you", { why: new Uint8Array([1]) });
    },
    error: () => {
      throw new Error("the password is swordfish");
    },
    rejection: () => Promise.reject(new Error("no connection")),
    // Whoever returns whether the call may go on must not accept all of them.
    boolean: () => false,
    promise: async () => true,
  };
  let handled = 0;
  const echo = await echoClient(
    t,
    { unary: () => ({ index: (handled += 1) }) },
    {
      authorizer: ({ metadata }) => mistakes[new TextDecoder().decode(metadata.mistake)](),
      onError: (error, context) => errors.push([error.message, context.name]),
    },
  );
  const call = (mistake) => echo.unary({}, { metadata: { mistake } });
  await assert.rejects(call("status"), (error) => {
    assert.deepEqual([...error.metadata.why], [1]);
    return failsWith(Code.PermissionDenied, "not you")(error);
  });
  assert.deepEqual(errors, []);
  for (const [mistake, message] of [
    ["error", /swordfish/],
    ["rejection", /no connection/],
    ["boolean", /must return nothing/],
    ["promise", /must return nothing/],
  ]) {
    await assert.rejects(call(mistake), failsWith(Code.Internal, "internal server error"));
    const [[reported, name]] = errors.splice(0);
    assert.match(reported, message);
    assert.equal(name, "Unary");
  }
  assert.equal(handled, 0);
});

test("nothing is left of the calls that an authorizer decided on", async (t) => {
  const left = new Set();
  const bridge = nativeBridge();
  const { adopt, forget } = bridge;
  t.mock.method(bridge, "adopt", function (id, target) {
    left.add(id);
    return adopt.call(this, id, target);
  });
  t.mock.method(bridge, "forget", function (id) {
    left.delete(id);
    return forget.call(this, id);
  });
  const authorizer = ({ metadata, values }) => {
    const [mode] = metadata.mode;
    if (mode === 0) {
      throw new TrevRpcError(Code.Unauthenticated, "no");
    }
    if (mode === 2) {
      values.set("user", "ada");
    }
  };
  const echo = await echoClient(t, { bidi: undefined }, { authorizer });
  for (const mode of [0, 1, 2]) {
    for (const [name, call] of Object.entries(calls)) {
      const ended = call(echo, { metadata: { mode: [mode] } });
      const code = mode === 0 ? Code.Unauthenticated : Code.Unimplemented;
      await (mode === 0 || name === "Bidi" ? assert.rejects(ended, failsWith(code)) : ended);
    }
  }
  // The addon says so of the last one, which was accepted and has no handler.
  await until(
    () => left.size === 0,
    () => `${left.size} left`,
  );
});

test("calls that are being authorized count as calls that run", async (t) => {
  const accept = Promise.withResolvers();
  let waiting = 0;
  const authorizer = async () => {
    waiting += 1;
    await accept.promise;
  };
  const echo = await echoClient(t, {}, { authorizer, maxConcurrentRequests: 2 });
  const running = [calls.ServerStream(echo), calls.Bidi(echo)];
  await until(() => waiting === 2, "the authorizers");
  for (const call of Object.values(calls)) {
    await assert.rejects(call(echo), failsWith(Code.Unavailable, "too many concurrent RPCs"));
  }
  assert.equal(waiting, 2);
  accept.resolve();
  await Promise.all(running);
  await calls.Unary(echo);
});

test("a chain of authorizers ends with the first that refuses", async (t) => {
  const order = [];
  const named = (name) => async (context) => {
    order.push(`${name} ${context.values.get("last")}`);
    context.values.set("last", name);
  };
  const echo = await echoClient(
    t,
    { unary: (_request, { values }) => ({ message: values.get("last") }) },
    {
      authorizer: chainAuthorizers(named("a"), metadataAuthorizer("X-Tenant", "acme"), named("b")),
    },
  );
  assert.equal((await echo.unary({}, { metadata: { "x-tenant": "acme" } })).message, "b");
  assert.deepEqual(order.splice(0), ["a undefined", "b a"]);
  for (const metadata of [{}, { "x-tenant": "acm" }, { "x-tenant": "acmf" }]) {
    await assert.rejects(echo.unary({}, { metadata }), failsWith(Code.Unauthenticated));
    assert.deepEqual(order.splice(0), ["a undefined"]);
  }
});

test("mistakes in the choice of an authorizer show when the server is made", () => {
  const invalid = failsWith(Code.InvalidArgument);
  for (const authorizer of [null, true, "secret", {}]) {
    assert.throws(() => createServer({ developmentCertificate: true, authorizer }), invalid);
  }
  createServer({ developmentCertificate: true, authorizer: undefined });
  // An unset variable must not become a token that anybody can guess.
  for (const token of ["", undefined, "to ken"]) {
    assert.throws(() => bearerAuthorizer(token), invalid);
  }
  assert.throws(() => chainAuthorizers(bearerAuthorizer("a"), undefined), invalid);
  assert.throws(() => metadataAuthorizer("trevrpc-key", "a"), invalid);
});
