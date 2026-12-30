// The rate-limit interceptor on a server; test/rate-limit.test.js tests its buckets.
import assert from "node:assert/strict";
import test from "node:test";

import { Code } from "../../src/node/index.js";
import { createRateLimit } from "../../src/node/server.js";
import { echoClient } from "./support.js";

test("a rejected call reaches the client with its retry delay, and not the handler", async (t) => {
  let handled = 0;
  const errors = [];
  const echo = await echoClient(
    t,
    {
      unary({ message }) {
        handled += 1;
        return { message };
      },
    },
    {
      interceptors: [
        createRateLimit({
          policies: { "/trevrpc.interop.v1.Echo/Unary": { requests: 2, windowMs: 3_600_000 } },
          // Stops at the time of the first call, so that the delay is exact.
          clock: () => 0,
        }),
      ],
      onError: (error) => errors.push(error),
    },
  );
  await echo.unary({ message: "1" });
  await echo.unary({ message: "2" });
  await assert.rejects(echo.unary({ message: "3" }), {
    code: Code.ResourceExhausted,
    statusMessage: "rate limit exceeded: 2 requests per 3600s",
    retryDelayMs: 1_800_000,
  });
  assert.equal(handled, 2);
  // A method without a policy is unlimited, and a rejection is no error of the server's.
  const messages = [];
  for await (const { message } of await echo.serverStream({ message: "s", count: 1 })) {
    messages.push(message);
  }
  assert.deepEqual(messages, ["s"]);
  assert.deepEqual(errors, []);
});

test("a rate limit counts clients by address, or by what an interceptor before it found", async (t) => {
  const users = [];
  const byUser = await echoClient(
    t,
    {},
    {
      interceptors: [
        ({ metadata, values }) => {
          values.set("user", new TextDecoder().decode(metadata["user"]));
        },
        createRateLimit({
          default: { requests: 1, windowMs: 60_000 },
          key(context) {
            const user = context.values.get("user");
            users.push([user, context.remoteAddress.address]);
            return user;
          },
        }),
      ],
    },
  );
  await byUser.unary({}, { metadata: { user: "alice" } });
  await byUser.unary({}, { metadata: { user: "bob" } });
  await assert.rejects(byUser.unary({}, { metadata: { user: "alice" } }), {
    code: Code.ResourceExhausted,
  });
  assert.deepEqual(users, [
    ["alice", "127.0.0.1"],
    ["bob", "127.0.0.1"],
    ["alice", "127.0.0.1"],
  ]);
});
