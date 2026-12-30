// The rate-limit interceptor of the server for Node.js: a token bucket for each method and client,
// as the Go, Rust and Erlang servers have. It does nothing until it is created, so that importing
// `trevrpc/server` without it costs nothing.
import { Code, TrevRpcError, invalidArgument } from "../status.js";

const DefaultIpv6Prefix = 64;
const DefaultMaxBuckets = 10_000;
const NanosPerMs = 1e6;

/** Returns an interceptor that limits calls; see RateLimitOptions in server.d.ts. */
export function createRateLimit(options = {}) {
  const limiter = new RateLimiter(options);
  return (context) => limiter.intercept(context);
}

/** The buckets of one rate limit, and how it names clients. Only tests use it by itself. */
export class RateLimiter {
  /**
   * The limits by method path, each with the buckets of its clients. A method under the default
   * gets one with its first call. An interceptor only sees methods that the server has, so
   * clients cannot make these grow.
   */
  #limits = new Map();
  #default;
  #key;
  #ipv6Prefix;
  #maxBuckets;
  #clock;
  /** When the limiter was made: the buckets measure time from then. */
  #epoch;
  /** The ends of a ring of the buckets: the most recently used is next, the least previous. */
  #ends = {};
  #size = 0;

  constructor({
    policies = {},
    default: defaultPolicy,
    key,
    ipv6Prefix = DefaultIpv6Prefix,
    maxBuckets = DefaultMaxBuckets,
    clock = () => performance.now(),
  }) {
    for (const [method, policy] of Object.entries(policies)) {
      if (!/^\/[^/]+\/[^/]+$/.test(method)) {
        throw invalidArgument(
          `rate limit: the policy's method ${method} is no /<service>/<method>`,
        );
      }
      this.#limits.set(method, limitOf(policy));
    }
    if (!Number.isInteger(ipv6Prefix) || ipv6Prefix < 1 || ipv6Prefix > 128) {
      throw invalidArgument("rate limit: ipv6Prefix must be an integer from 1 to 128");
    }
    if (!Number.isInteger(maxBuckets) || maxBuckets < 1) {
      throw invalidArgument("rate limit: maxBuckets must be a positive integer");
    }
    if (key !== undefined && typeof key !== "function") {
      throw invalidArgument("rate limit: key must be a function");
    }
    this.#default = defaultPolicy === undefined ? undefined : limitOf(defaultPolicy);
    this.#key = key;
    this.#ipv6Prefix = ipv6Prefix;
    this.#maxBuckets = maxBuckets;
    this.#clock = clock;
    this.#epoch = clock();
    this.#ends.next = this.#ends;
    this.#ends.previous = this.#ends;
  }

  /** The number of buckets. */
  get size() {
    return this.#size;
  }

  /** Takes a token for the call of `context`, or throws the status that refuses it. */
  intercept(context) {
    const limit = this.#limitFor(context.method);
    if (limit === undefined) {
      return;
    }
    const wait = this.#take(limit, this.#client(context));
    if (wait > 0) {
      // Rounded up to a whole millisecond, so that a client that waits it never retries too soon.
      const retryDelayMs = Math.ceil(wait / NanosPerMs);
      throw new TrevRpcError(Code.ResourceExhausted, limit.message, {}, { retryDelayMs });
    }
  }

  #limitFor(method) {
    let limit = this.#limits.get(method);
    if (limit === undefined && this.#default !== undefined) {
      limit = { ...this.#default, buckets: new Map() };
      this.#limits.set(method, limit);
    }
    return limit;
  }

  /** The client that a call is counted against: undefined for one whose address is not known. */
  #client(context) {
    if (this.#key === undefined) {
      const address = context.remoteAddress?.address;
      return address === undefined ? undefined : networkOf(address, this.#ipv6Prefix);
    }
    const client = this.#key(context);
    if (typeof client !== "string") {
      throw new TypeError("the key function of a rate limit must return a string");
    }
    return client;
  }

  /**
   * Takes a token from the bucket of `client`, or leaves the bucket as it is and returns how many
   * nanoseconds it takes until a token is available.
   */
  #take(limit, client) {
    const now = Math.round((this.#clock() - this.#epoch) * NanosPerMs);
    let bucket = limit.buckets.get(client);
    if (bucket === undefined) {
      bucket = this.#add(limit, client, now);
    } else {
      unlink(bucket);
    }
    this.#link(bucket);

    // The generic cell rate algorithm: a call puts the time at which the bucket is full again off
    // by one interval, which must leave it no further away than a whole bucket takes to refill.
    // That time is kept as how long it was off when the last call was let through: added to `now`,
    // which is more than 2^53 after 104 days, it would be rounded.
    const untilFull = Math.max(bucket.untilFull - (now - bucket.at), 0) + limit.interval;
    if (untilFull > limit.burst) {
      return untilFull - limit.burst;
    }
    bucket.at = now;
    bucket.untilFull = untilFull;
    return 0;
  }

  /** Makes a full bucket, in place of the least recently used one if there are too many. */
  #add(limit, client, now) {
    if (this.#size === this.#maxBuckets) {
      const oldest = this.#ends.previous;
      unlink(oldest);
      oldest.buckets.delete(oldest.client);
    } else {
      this.#size += 1;
    }
    const kept = this.#key === undefined ? client : copyOf(client);
    const bucket = { client: kept, buckets: limit.buckets, at: now, untilFull: 0 };
    limit.buckets.set(kept, bucket);
    return bucket;
  }

  /** Makes a bucket that is not in the ring the most recently used one. */
  #link(bucket) {
    const ends = this.#ends;
    bucket.previous = ends;
    bucket.next = ends.next;
    ends.next.previous = bucket;
    ends.next = bucket;
  }
}

/**
 * A copy of a string. V8 can keep the whole string that a part was taken from, such as a header
 * whose token is the key, for as long as the part, as it does for the keys of a Map in Node.js 24.
 * JavaScript has no other way to copy one: structuredClone() returns the same string.
 */
function copyOf(text) {
  return Buffer.from(text, "utf16le").toString("utf16le");
}

function unlink(bucket) {
  bucket.previous.next = bucket.next;
  bucket.next.previous = bucket.previous;
}

/** A policy as the buckets use it: in whole nanoseconds, which add up without rounding errors. */
function limitOf({ requests, windowMs }) {
  if (!Number.isSafeInteger(requests) || requests < 1) {
    throw invalidArgument("rate limit: requests must be a positive integer");
  }
  if (!Number.isFinite(windowMs) || windowMs <= 0) {
    throw invalidArgument("rate limit: windowMs must be a positive number");
  }
  // What one token takes to refill.
  const interval = Math.floor(Math.round(windowMs * NanosPerMs) / requests);
  if (interval < 1) {
    throw invalidArgument("rate limit: windowMs must be a nanosecond or more for each request");
  }
  const window = windowMs % 1000 === 0 ? `${windowMs / 1000}s` : `${windowMs}ms`;
  return {
    interval,
    // What a whole bucket does.
    burst: interval * requests,
    message: `rate limit exceeded: ${requests} requests per ${window}`,
    buckets: new Map(),
  };
}

/**
 * The network that shares a bucket with an IP address: the first `prefix` bits of an IPv6 address,
 * and an IPv4 address itself, also if it is mapped to an IPv6 one.
 */
function networkOf(address, prefix) {
  if (!address.includes(":")) {
    return address;
  }
  const groups = groupsOf(address);
  if (groups[5] === 0xffff && groups.slice(0, 5).every((group) => group === 0)) {
    return [groups[6] >> 8, groups[6] & 0xff, groups[7] >> 8, groups[7] & 0xff].join(".");
  }
  const count = Math.ceil(prefix / 16);
  const network = groups.slice(0, count);
  // The prefix may end within its last group.
  network[count - 1] &= 0xffff << (count * 16 - prefix);
  return network.map((group) => group.toString(16)).join(":");
}

/** The eight 16-bit groups of a valid IPv6 address. */
function groupsOf(address) {
  const [start, end = ""] = address.split("%", 1)[0].split("::").map(groupsIn);
  return [...start, ...Array(8 - start.length - end.length).fill(0), ...end];
}

/** The 16-bit groups in a part of an IPv6 address, whose last 32 bits can look like IPv4's. */
function groupsIn(part) {
  if (part === "") {
    return [];
  }
  return part.split(":").flatMap((group) => {
    if (!group.includes(".")) {
      return Number.parseInt(group, 16);
    }
    const [a, b, c, d] = group.split(".").map(Number);
    return [(a << 8) | b, (c << 8) | d];
  });
}
