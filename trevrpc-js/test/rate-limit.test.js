// The rate-limit interceptor of the server for Node.js, as the Go, Rust and Erlang runtimes test
// theirs. It needs no addon: test/node/rate-limit.test.js has the calls to a server.
import assert from "node:assert/strict";
import test from "node:test";
import { setFlagsFromString } from "node:v8";
import { runInNewContext } from "node:vm";

import { RateLimiter, createRateLimit } from "../src/node/rate-limit.js";
import { Code, TrevRpcError } from "../src/status.js";

const Login = "/example.auth.Auth/Login";
const Search = "/example.search.Search/Query";
const Other = "/example.search.Search/Other";

const Second = 1000;
const Minute = 60 * Second;

/** A limiter whose clock only moves with `advance()`. */
function setup(options) {
  // A clock like performance.now(), whose times have fractions.
  let now = 1234.567891;
  const limiter = new RateLimiter({ clock: () => now, ...options });
  const call = (method, address, context) =>
    limiter.intercept({
      method,
      remoteAddress: address === undefined ? undefined : { address, port: 4433 },
      ...context,
    });
  return {
    limiter,
    call,
    advance(ms) {
      now += ms;
    },
    allowed(method, address, calls = 1) {
      for (let index = 1; index <= calls; index += 1) {
        assert.equal(call(method, address), undefined, `call ${index} from ${address}`);
      }
    },
    rejected(method, address, retryDelayMs) {
      assert.throws(() => call(method, address), rejection(retryDelayMs), `${method} ${address}`);
    },
  };
}

const rejection = (retryDelayMs) => (error) => {
  assert.ok(error instanceof TrevRpcError, String(error));
  assert.equal(error.code, Code.ResourceExhausted);
  assert.equal(error.retryDelayMs, retryDelayMs);
  return true;
};

const once = (windowMs) => ({ requests: 1, windowMs });

test("a burst refills at the configured rate", () => {
  // One token every second, up to three.
  const limit = setup({ default: { requests: 3, windowMs: 3 * Second } });
  limit.allowed(Search, "192.0.2.1", 3);
  limit.rejected(Search, "192.0.2.1", 1000);

  // A rejection does not spend anything, and the delay shrinks as time passes.
  limit.advance(400);
  limit.rejected(Search, "192.0.2.1", 600);
  limit.advance(600);
  limit.allowed(Search, "192.0.2.1");
  limit.rejected(Search, "192.0.2.1", 1000);

  // Two tokens refill in two seconds.
  limit.advance(2 * Second);
  limit.allowed(Search, "192.0.2.1", 2);
  limit.rejected(Search, "192.0.2.1", 1000);

  // An idle client gets the burst again, and no more.
  limit.advance(60 * Minute);
  limit.allowed(Search, "192.0.2.1", 3);
  limit.rejected(Search, "192.0.2.1", 1000);
});

test("the retry delay rounds up to a millisecond", () => {
  // One token every 333,333,333 ns.
  const limit = setup({ default: { requests: 3, windowMs: Second } });
  limit.allowed(Search, "192.0.2.1", 3);
  limit.rejected(Search, "192.0.2.1", 334);
  // Waiting for the delay is always enough.
  limit.advance(334);
  limit.allowed(Search, "192.0.2.1");
});

test("a bucket holds all of its requests, however its window divides", () => {
  for (const [requests, windowMs] of [
    [7, 0.7],
    [10, 1],
    [7, 1000],
    [49, 1500],
    [1000, 60_001],
    [3, 400 * 24 * 60 * Minute],
  ]) {
    const limit = setup({ default: { requests, windowMs } });
    limit.allowed(Search, "192.0.2.1", requests);
    assert.throws(() => limit.call(Search, "192.0.2.1"), { code: Code.ResourceExhausted });
  }
});

test("a bucket of a server that runs for long holds all of its requests", () => {
  for (const [requests, windowMs] of [
    [9, 1000],
    [7, 1000],
    [49, 1500],
  ]) {
    const limit = setup({ default: { requests, windowMs } });
    // Nanoseconds since the start are far beyond 2^53 by then.
    limit.advance(300 * 24 * 60 * Minute);
    limit.allowed(Search, "192.0.2.1", requests);
    assert.throws(() => limit.call(Search, "192.0.2.1"), { code: Code.ResourceExhausted });
    limit.advance(Minute);
    limit.allowed(Search, "192.0.2.1", requests);
  }
});

test("a rejection says why and when to retry", () => {
  for (const [windowMs, window] of [
    [Minute, "60s"],
    [1500, "1500ms"],
  ]) {
    const limit = setup({ policies: { [Login]: once(windowMs) } });
    limit.allowed(Login, "192.0.2.1");
    assert.throws(
      () => limit.call(Login, "192.0.2.1"),
      (error) => {
        assert.equal(error.statusMessage, `rate limit exceeded: 1 requests per ${window}`);
        assert.deepEqual(
          error.details.map(({ type }) => type),
          ["google.rpc.RetryInfo"],
        );
        assert.deepEqual(error.metadata, {});
        return rejection(windowMs)(error);
      },
    );
  }
});

test("policies apply to their methods and the default to the rest", () => {
  const limit = setup({
    policies: { [Login]: once(Minute) },
    default: { requests: 2, windowMs: Minute },
  });
  limit.allowed(Login, "192.0.2.1");
  limit.rejected(Login, "192.0.2.1", Minute);

  // Methods under the default have a bucket of their own each.
  limit.allowed(Search, "192.0.2.1", 2);
  limit.rejected(Search, "192.0.2.1", Minute / 2);
  limit.allowed(Other, "192.0.2.1", 2);
  limit.rejected(Other, "192.0.2.1", Minute / 2);

  // So does every client.
  limit.allowed(Login, "192.0.2.2");
  limit.allowed(Search, "192.0.2.2", 2);
});

test("methods without a policy are unlimited without a default", () => {
  const limit = setup({ policies: { [Login]: once(Minute) } });
  limit.allowed(Search, "192.0.2.1", 1000);
  assert.equal(limit.limiter.size, 0);
});

test("IPv4 clients are limited by address", () => {
  const limit = setup({ default: once(Minute) });
  limit.allowed(Search, "192.0.2.1");
  limit.rejected(Search, "192.0.2.1", Minute);
  // A neighbour in the same /24 has its own bucket.
  limit.allowed(Search, "192.0.2.2");
  // An IPv4-mapped IPv6 address is the IPv4 address, however it is written.
  limit.rejected(Search, "::ffff:192.0.2.1", Minute);
  limit.rejected(Search, "::ffff:c000:201", Minute);
  limit.rejected(Search, "::ffff:192.0.2.2", Minute);
  limit.allowed(Search, "::ffff:192.0.2.3");
  limit.rejected(Search, "192.0.2.3", Minute);
});

test("IPv6 clients share a bucket per prefix", () => {
  const limit = setup({ default: once(Minute) });
  limit.allowed(Search, "2001:db8:1:2::1");
  // Other addresses of the same /64, including ones that differ in the interface identifier only,
  // and an address with a zone.
  limit.rejected(Search, "2001:db8:1:2::2", Minute);
  limit.rejected(Search, "2001:db8:1:2:ffff:ffff:ffff:ffff", Minute);
  limit.rejected(Search, "2001:db8:1:2::", Minute);
  limit.rejected(Search, "2001:db8:1:2::1%eth0", Minute);
  // A neighbouring /64 has its own bucket.
  limit.allowed(Search, "2001:db8:1:3::1");
  limit.rejected(Search, "2001:db8:1:3::99", Minute);
  // Where the zeros are left out does not matter.
  limit.allowed(Search, "::1");
  limit.rejected(Search, "0:0:0:0:1::", Minute);
  // IPv4 and IPv6 do not mix.
  limit.allowed(Search, "192.0.2.1");
});

test("the IPv6 prefix is configurable", () => {
  const limitTo = (ipv6Prefix) => setup({ default: once(Minute), ipv6Prefix });
  const network = limitTo(48);
  network.allowed(Search, "2001:db8:1:2::1");
  network.rejected(Search, "2001:db8:1:3::1", Minute);
  network.rejected(Search, "2001:db8:1:ffff::1", Minute);
  network.allowed(Search, "2001:db8:2::1");

  // A prefix may end within a group of the address.
  const inGroup = limitTo(60);
  inGroup.allowed(Search, "2001:db8:1:20::1");
  inGroup.rejected(Search, "2001:db8:1:2f::1", Minute);
  inGroup.allowed(Search, "2001:db8:1:30::1");

  // A /128 limits single addresses, and a /1 half of them.
  const single = limitTo(128);
  single.allowed(Search, "2001:db8:1:2::1");
  single.allowed(Search, "2001:db8:1:2::2");
  single.rejected(Search, "2001:db8:1:2::2", Minute);
  const half = limitTo(1);
  half.allowed(Search, "2001:db8::1");
  half.rejected(Search, "7fff::", Minute);
  half.allowed(Search, "8000::");
});

test("calls without an address share one bucket per method", () => {
  const limit = setup({ default: { requests: 2, windowMs: Minute } });
  limit.allowed(Search, undefined, 2);
  limit.rejected(Search, undefined, Minute / 2);
  limit.allowed(Other, undefined);
  // Known clients are not affected.
  limit.allowed(Search, "192.0.2.1", 2);
});

test("a key function replaces the address", () => {
  const { limiter, call } = setup({
    default: once(Minute),
    key: ({ values }) => values.get("user"),
  });
  const callAs = (user, address) => call(Search, address, { values: new Map([["user", user]]) });

  callAs("alice", "192.0.2.1");
  // The same key from another address is the same client; another key from the same address is
  // another.
  assert.throws(() => callAs("alice", "192.0.2.2"), rejection(Minute));
  callAs("bob", "192.0.2.1");
  // An empty key is one like any other, and one that is missing is a mistake, not a shared client.
  callAs("", "192.0.2.1");
  assert.throws(() => callAs(undefined, "192.0.2.1"), TypeError);
  assert.equal(limiter.size, 3);
});

// Node.js 26 needs no copy of the key for this, but Node.js 24 does.
test("a key keeps nothing of the string it is a part of", () => {
  setFlagsFromString("--expose-gc");
  const collect = runInNewContext("gc");
  const { limiter, call } = setup({
    default: once(Minute),
    key: ({ header }) => header.slice(1, 33),
  });
  // Long enough that V8 keeps the header's bytes outside its heap, where shorter ones are in it.
  const memory = () => {
    collect();
    const { heapUsed, external } = process.memoryUsage();
    return heapUsed + external;
  };
  const bytes = Buffer.alloc(1 << 20, "0123456789");
  const before = memory();
  for (let index = 0; index < 50; index += 1) {
    bytes.write(`${index}`.padStart(2, "0"), 1);
    call(Search, "192.0.2.1", { header: bytes.toString("latin1") });
  }
  const grown = memory() - before;
  assert.equal(limiter.size, 50);
  assert.ok(grown < 10 << 20, `50 keys of 32 characters keep ${grown} bytes`);
});

test("buckets are bounded", () => {
  for (const maxBuckets of [1, 5, 16, 100, undefined]) {
    const limit = setup({
      policies: { [Login]: once(Minute) },
      default: once(Minute),
      maxBuckets,
    });
    const bound = maxBuckets ?? 10_000;
    const clients = Array.from(
      { length: bound + 500 },
      (_, index) => `10.0.${index >> 8}.${index & 255}`,
    );
    for (const [index, address] of clients.entries()) {
      limit.allowed(index % 3 === 0 ? Login : Search, address);
    }
    assert.equal(limit.limiter.size, bound);
    // Exactly the last ones are left, across methods.
    for (const [index, address] of clients.entries().drop(500)) {
      limit.rejected(index % 3 === 0 ? Login : Search, address, Minute);
    }
    limit.allowed(Login, clients[0]);
  }
});

test("the least recently used bucket makes room", () => {
  const limit = setup({ default: once(Minute), maxBuckets: 2 });
  limit.allowed(Search, "192.0.2.1");
  limit.allowed(Search, "192.0.2.2");
  // Using the first bucket again makes the second the oldest, even if the call is rejected.
  limit.rejected(Search, "192.0.2.1", Minute);
  limit.allowed(Search, "192.0.2.3");
  limit.rejected(Search, "192.0.2.1", Minute);
  // The second was forgotten, so its client starts with a full bucket.
  limit.allowed(Search, "192.0.2.2");
});

test("a clock that goes back does not lengthen the wait for a full bucket", () => {
  const limit = setup({ default: { requests: 2, windowMs: Minute } });
  limit.advance(-Minute);
  limit.allowed(Search, "192.0.2.1", 2);
  limit.rejected(Search, "192.0.2.1", Minute / 2);
});

test("invalid options throw", () => {
  const policy = once(Second);
  for (const options of [
    { default: { windowMs: Second } },
    { default: { requests: 0, windowMs: Second } },
    { default: { requests: -1, windowMs: Second } },
    { default: { requests: 1.5, windowMs: Second } },
    { default: { requests: 1 } },
    { default: { requests: 1, windowMs: 0 } },
    { default: { requests: 1, windowMs: -1 } },
    { default: { requests: 1, windowMs: Infinity } },
    // Less than a nanosecond for each request.
    { default: { requests: 3, windowMs: 0.000002 } },
    { policies: { [Login]: { requests: 0, windowMs: Second } } },
    { policies: { Login: policy } },
    { policies: { "//Login": policy } },
    { policies: { "/example.auth.Auth/": policy } },
    { policies: { "/example.auth.Auth/Login/x": policy } },
    { ipv6Prefix: 0 },
    { ipv6Prefix: 129 },
    { ipv6Prefix: 63.5 },
    { maxBuckets: 0 },
    { maxBuckets: -1 },
    { key: "user" },
  ]) {
    assert.throws(
      () => createRateLimit(options),
      (error) =>
        error.code === Code.InvalidArgument && error.statusMessage.startsWith("rate limit: "),
      JSON.stringify(options),
    );
  }
});
