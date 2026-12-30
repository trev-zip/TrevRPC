// What the handlers of the server of Node.js find in an AsyncLocalStorage that an interceptor filled.
import assert from "node:assert/strict";
import { AsyncLocalStorage } from "node:async_hooks";
import test from "node:test";
import { setImmediate as nextTurn } from "node:timers/promises";

import { TrevRpcError, createClient } from "../../src/node/index.js";
import { Echo, dial, echoClient, serve } from "./support.js";

const storage = new AsyncLocalStorage();

/** Has the rest of the call see its metadata's `user`, without which it adopts nothing. */
async function identify(context) {
  const { user: name } = context.metadata;
  await nextTurn();
  if (name !== undefined) {
    storage.run(new TextDecoder().decode(name), () => context.adoptAsyncContext());
  }
}

/** What the storage holds now, and still after some time. */
async function user() {
  const before = storage.getStore();
  await nextTurn();
  assert.equal(storage.getStore(), before);
  return { message: String(before) };
}

const handlers = {
  unary: user,
  async clientStream(requests) {
    for await (const _ of requests);
    return user();
  },
  async *serverStream({ count }) {
    for (let index = 0; index < count; index += 1) {
      yield await user();
    }
  },
  async *bidi(requests) {
    for await (const _ of requests) {
      yield await user();
    }
  },
};

const calls = [
  async (client, options) => [await client.unary({}, options)],
  async (client, options) => {
    const call = await client.clientStream(options);
    await call.sendAll([{}, {}]);
    return [await call.closeAndRecv()];
  },
  async (client, options) => Array.fromAsync(await client.serverStream({ count: 3 }, options)),
  async (client, options) => {
    const call = await client.bidi(options);
    await call.sendAll([{}, {}]);
    return Array.fromAsync(call);
  },
];

// The first test, as the server that it makes is the first to load the addon.
test("handlers do not run in the async context that their server was made in", async (t) => {
  const seen = [];
  const client = await storage.run("startup", () =>
    echoClient(t, {
      unary() {
        seen.push(storage.getStore());
        return {};
      },
    }),
  );
  await storage.run("client", () => client.unary({}));
  assert.deepEqual(seen, [undefined]);
});

test("handlers of every kind run in the async context that their call adopted", async (t) => {
  const client = await echoClient(t, handlers, { interceptors: [identify] });
  await Promise.all(
    Array.from({ length: 40 }, async (_, index) => {
      // Every fifth one adopts none, and gets none of the others'.
      const name = index % 5 === 0 ? undefined : `user ${index}`;
      const metadata = name === undefined ? {} : { user: name };
      for (const message of await calls[index % calls.length](client, { metadata })) {
        assert.equal(message.message, String(name));
      }
    }),
  );
});

test("the rest of the call runs in the async context that it adopted last", async (t) => {
  const seen = [];
  const see = (what) => seen.push([what, storage.getStore()]);
  const enter = (name) => (context) => {
    see(`before ${name}`);
    storage.run(name, () => context.adoptAsyncContext());
    see(`after ${name}`);
    return () => see(`finish ${name}`);
  };
  const client = await echoClient(
    t,
    {
      unary() {
        see("handler");
        throw new Error("a bug");
      },
    },
    {
      interceptors: [enter("first")],
      service: { interceptors: [enter("second")] },
      onError: () => see("onError"),
    },
  );
  await assert.rejects(client.unary({}), TrevRpcError);
  assert.deepEqual(seen, [
    ["before first", undefined],
    ["after first", undefined],
    ["before second", "first"],
    ["after second", "first"],
    ["handler", "second"],
    ["onError", "second"],
    ["finish second", "second"],
    ["finish first", "second"],
  ]);
});

test("a generator that is left early cleans up in the async context of its call", async (t) => {
  const left = Promise.withResolvers();
  const served = await serve(
    t,
    {
      async *serverStream() {
        try {
          for (;;) {
            yield { message: "x".repeat(100_000) };
          }
        } finally {
          await nextTurn();
          left.resolve(storage.getStore());
        }
      },
    },
    { interceptors: [identify] },
  );
  const client = createClient(Echo, await dial(t, served));
  for await (const _ of await client.serverStream({}, { metadata: { user: "me" } })) {
    break;
  }
  assert.equal(await left.promise, "me");
});
