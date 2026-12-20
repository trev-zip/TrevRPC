// The `records` and `structured` payloads of the load benchmark (bench/README.md): realistic,
// compressible log records in which every message differs, generated as bench/payload.py does. A
// `records` message is the records as text, one JSON object per line, appended until the message
// reaches its size and cut to exactly that size; the next message starts a new record. A
// `structured` message is the same records as objects: as many whole records as fit in its size as
// `records` text, and at least one; the record that does not fit is drawn and discarded, and the
// next message starts a new record.

/** The xorshift64 seed of worker 0, as 32-bit halves; worker i uses it plus i. */
const WorkerSeedHigh = 0x9e3779b9;
const WorkerSeedLow = 0x7f4a7c15;
const Services = [
  "checkout",
  "cart",
  "payments",
  "inventory",
  "search",
  "auth",
  "gateway",
  "notifier",
];
const Regions = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1", "ap-southeast-1"];
const Methods = ["GET", "POST", "PUT", "DELETE"];
const Routes = [
  "/api/v1/orders",
  "/api/v1/orders/{id}",
  "/api/v1/cart",
  "/api/v1/users/{id}",
  "/api/v1/search",
  "/healthz",
];
const Statuses = [200, 200, 200, 200, 200, 201, 204, 400, 404, 500];
const Hex = "0123456789abcdef";
const BaseTimestampMs = 1_790_000_000_000;
const TwoTo32 = 2 ** 32;

/**
 * The payload of worker: next() returns its next message, a string of size bytes for the repeat
 * and records payloads, and for the structured one an array of records that fit in size bytes of
 * records text (see Records.structured, which says what json does).
 */
export function newPayload(kind, size, worker, json = false) {
  if (kind === "records") {
    const records = new Records(worker);
    return { next: () => records.message(size) };
  }
  if (kind === "structured") {
    const records = new Records(worker);
    return { next: () => records.structured(size, json) };
  }
  const message = "x".repeat(size);
  return { next: () => message };
}

/**
 * A records generator. The 64-bit xorshift state is kept as two unsigned 32-bit halves, which
 * keeps it off BigInt: the page generates a message per operation inside the measured window.
 */
export class Records {
  #high;
  #low;
  #count = 0;
  /** The record being drawn, which #draw fills in and #line and #object read. */
  #drawn = {
    ts: 0,
    service: "",
    region: "",
    method: "",
    route: "",
    status: 0,
    latencyMs: 0,
    trace: "",
    user: 0,
  };

  /** The generator of worker's messages. */
  constructor(worker) {
    const low = WorkerSeedLow + worker;
    this.#low = low >>> 0;
    this.#high = (WorkerSeedHigh + Math.floor(low / TwoTo32)) >>> 0;
  }

  /** The next `records` message, of size bytes. */
  message(size) {
    let message = "";
    while (message.length < size) {
      message += this.#line(this.#draw());
    }
    return message.slice(0, size);
  }

  /**
   * The next `structured` message: the records whose lines fit in size bytes of records text, and
   * at least one, as objects with the keys of LogRecord's fields as protobuf-es spells them
   * (latencyMs), or with those of a records line (latency_ms) when json is set, so that
   * JSON.stringify of one is its line without the newline. ts is a number, which every codec of
   * the benchmark accepts for a uint64.
   */
  structured(size, json = false) {
    const records = [];
    let length = 0;
    for (;;) {
      const drawn = this.#draw();
      length += this.#line(drawn).length;
      // The record that does not fit is discarded, but the first one is the message.
      if (records.length > 0 && length > size) {
        return records;
      }
      records.push(json ? jsonRecord(drawn) : protobufRecord(drawn));
    }
  }

  /** Advances the state: x ^= x << 13; x ^= x >> 7; x ^= x << 17. */
  #step() {
    let high = this.#high;
    let low = this.#low;
    high = (high ^ ((high << 13) | (low >>> 19))) >>> 0;
    low = (low ^ (low << 13)) >>> 0;
    low = (low ^ ((low >>> 7) | (high << 25))) >>> 0;
    high = (high ^ (high >>> 7)) >>> 0;
    high = (high ^ ((high << 17) | (low >>> 15))) >>> 0;
    low = (low ^ (low << 17)) >>> 0;
    this.#high = high;
    this.#low = low;
  }

  /** The next state modulo n, for n small enough that every product stays an exact double. */
  #below(n) {
    this.#step();
    return ((this.#high % n) * (TwoTo32 % n) + (this.#low % n)) % n;
  }

  #between(low, high) {
    return low + this.#below(high - low + 1);
  }

  #pick(values) {
    return values[this.#below(values.length)];
  }

  /** Draws the next record, in the order bench/payload.py does, into #drawn and returns it. */
  #draw() {
    const record = this.#drawn;
    record.ts = BaseTimestampMs + this.#count * 13 + this.#between(0, 12);
    this.#count++;
    record.service = this.#pick(Services);
    record.region = this.#pick(Regions);
    record.method = this.#pick(Methods);
    record.route = this.#pick(Routes);
    record.status = this.#pick(Statuses);
    record.latencyMs = this.#between(1, 2000);
    let trace = "";
    for (let i = 0; i < 32; i++) {
      trace += Hex[this.#below(16)];
    }
    record.trace = trace;
    record.user = this.#between(1, 1_000_000);
    return record;
  }

  /** The line of records text of a drawn record: a JSON object and a newline. */
  #line(record) {
    return (
      `{"ts":${record.ts},"service":"${record.service}","region":"${record.region}",` +
      `"method":"${record.method}","route":"${record.route}","status":${record.status},` +
      `"latency_ms":${record.latencyMs},"trace":"${record.trace}","user":${record.user}}\n`
    );
  }
}

/** A drawn record as the init object of a LogRecord. */
function protobufRecord(record) {
  return {
    ts: record.ts,
    service: record.service,
    region: record.region,
    method: record.method,
    route: record.route,
    status: record.status,
    latencyMs: record.latencyMs,
    trace: record.trace,
    user: record.user,
  };
}

/** A drawn record as the JSON object of a records line. */
function jsonRecord(record) {
  return {
    ts: record.ts,
    service: record.service,
    region: record.region,
    method: record.method,
    route: record.route,
    status: record.status,
    latency_ms: record.latencyMs,
    trace: record.trace,
    user: record.user,
  };
}
