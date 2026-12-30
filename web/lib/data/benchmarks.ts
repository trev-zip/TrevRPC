import { wikiPage } from "./links";

/**
 * Measurements the site shows, copied from the wiki, most from its Benchmarks page
 * (wiki/Benchmarks.md). Update them together with it when they are measured again: benchmarks.test.ts fails
 * when a figure is no longer in the section of the wiki it links to. The animations run at these
 * rates relative to each other, scaled down so that each message can be seen.
 */

export type Lane = {
  name: string;
  /** What was measured, in the comparison's unit. */
  value: number;
  /** Whether the lane is TrevRPC's, which the drawings highlight. */
  trevrpc?: boolean;
};

export type Comparison = {
  id: string;
  /** A short name for the comparison's tab. */
  tab: string;
  title: string;
  /** The value's unit, as it follows a number. */
  unit: string;
  /** How a value is written, such as 2,147k. */
  format: (value: number) => string;
  lanes: Lane[];
  /** What was measured, in a sentence. */
  setup: string;
  source: string;
};

const thousands = (value: number) => `${value.toLocaleString("en-US")}k`;
const whole = (value: number) => value.toLocaleString("en-US");

/** Throughput of each framework, slowest first; the speed section races them. */
export const comparisons: Comparison[] = [
  {
    id: "lossy",
    tab: "Lossy link",
    title: "Unary calls over a poor connection",
    unit: "calls/s",
    format: whole,
    lanes: [
      { name: "gRPC", value: 405 },
      { name: "Connect", value: 465 },
      { name: "TrevRPC", value: 777, trevrpc: true },
    ],
    setup:
      "64 calls in flight over a 20 ms round trip that loses about 3% of packets in bursts, as a phone at the edge of coverage does. Go servers and clients: grpc-go, connect-go and TrevRPC's Go runtime.",
    source: wikiPage("Benchmarks", "out-of-the-box-calls-over-a-poor-connection"),
  },
  {
    id: "streaming",
    tab: "Streaming",
    title: "Streamed messages on a fast network",
    unit: "messages/s",
    format: thousands,
    lanes: [
      { name: "Connect", value: 299 },
      { name: "gRPC", value: 1507 },
      { name: "TrevRPC", value: 2038, trevrpc: true },
    ],
    setup:
      "64 streams of 64-byte messages over loopback, such as a feed of events. Go servers and clients; TrevRPC's Rust runtime streams 5,311k a second.",
    source: wikiPage("Benchmarks", "comparison-with-grpc-and-connect"),
  },
  {
    id: "browser",
    tab: "Browser",
    title: "Streamed messages in the browser",
    unit: "messages/s",
    format: thousands,
    lanes: [
      { name: "connect-web", value: 74 },
      { name: "gRPC-Web", value: 75 },
      { name: "TrevRPC", value: 248, trevrpc: true },
    ],
    setup:
      "64 streams of 64-byte messages in Chromium over loopback. TrevRPC over WebTransport; it streams 208k a second over its WebSocket fallback.",
    source: wikiPage("Benchmarks", "in-the-browser-trevrpc-against-json-connect-web-and-grpc-web"),
  },
];

/** Where TrevRPC is not ahead, which the speed section owns up to. */
export const caveats = [
  "grpc-go leads round trips on an open stream with 64 workers, and TrevRPC's Go runtime over QUIC trails it on concurrent unary calls and on 4 KiB messages.",
  "On a typical Wi-Fi, LTE or 5G link every framework carries about the same rate; QUIC's lead there is in the tail latency.",
];

/**
 * Compressing log records. `wireBytes` is what each takes on the wire for one 256-byte log record
 * that is sent and echoed back, both ways together, so about twice what sending it takes: the wiki's
 * figures come from its `bidi` benchmark. The compression section draws the records by them, in
 * proportion to each other. `upload` is the records a second each uploads on 64 streams over a 100
 * Mbit/s link with a 20 ms round trip, where the link is the bottleneck. Its calls end with a
 * response that returns every record, and both directions share the link, so it carries each twice.
 */
export const compression = {
  wireBytes: [
    { name: "gRPC, uncompressed", value: 556 },
    { name: "Connect, zstd", value: 461 },
    { name: "gRPC, zstd", value: 438 },
    { name: "TrevRPC, stream", value: 217, trevrpc: true },
    { name: "TrevRPC, dictionary", value: 185, trevrpc: true },
  ] satisfies Lane[],
  upload: [
    { name: "Connect, gzip", value: 15.1 },
    { name: "gRPC, gzip", value: 17.1 },
    { name: "TrevRPC, dictionary", value: 25.0, trevrpc: true },
  ] satisfies Lane[],
  uploadUnit: "k records/s",
  source: wikiPage("Benchmarks", "with-compression-shipping-logs-over-a-constrained-link"),
};

/**
 * Real-time state over a lossy link: 64 Go streams each sending 25 messages a second over a 20 ms
 * round trip with about 3% loss in bursts, as the 99th-percentile round trip in milliseconds.
 */
export const datagrams = {
  lanes: [
    { name: "A stream over TCP", value: 391 },
    { name: "A stream over QUIC", value: 61, trevrpc: true },
    { name: "Datagrams over QUIC", value: 40, trevrpc: true },
  ] satisfies Lane[],
  unit: "ms",
  source: wikiPage("Benchmarks", "with-datagrams-real-time-state-over-a-lossy-link"),
};

/** A lane copied from one cell of a table in the wiki: its row, by its first cell, and column. */
export type TableLane = Lane & { row: string; column: string };

/**
 * The first call on a new connection over a 100 ms round trip, from the start of the dial to the
 * response, as the median in milliseconds: grpc-go, connect-go and TrevRPC's Go runtime, each
 * against its own server, TrevRPC with a full handshake and with 0-RTT on a resumed connection.
 */
export const firstCall = {
  lanes: [
    { name: "gRPC", value: 403.5, row: "grpc-go", column: "100 ms: new" },
    { name: "Connect", value: 302.8, row: "connect-go", column: "100 ms: new" },
    { name: "TrevRPC", value: 202.9, trevrpc: true, row: "TrevRPC Go", column: "100 ms: new" },
    {
      name: "TrevRPC, 0-RTT",
      value: 101.9,
      trevrpc: true,
      row: "TrevRPC Go",
      column: "100 ms: 0-RTT",
    },
  ] satisfies TableLane[],
  unit: "ms",
  source: wikiPage("Benchmarks", "first-calls"),
};

/**
 * A 64 KiB echo ten times a second on a connection with a bulk call, over a 20 ms round trip at
 * 50 Mbit/s, as the median in milliseconds: alone, next to the bulk call at the same priority, and
 * next to it at urgency 7. `row` is the table row the figures come from, Go over QUIC, and each
 * lane's `column` the column its median is in.
 */
export const priority = {
  row: "Go, QUIC",
  lanes: [
    { name: "Alone", value: 42, column: "Alone" },
    { name: "Next to a bulk call", value: 62, column: "Bulk, same priority" },
    { name: "Bulk call at urgency 7", value: 52, trevrpc: true, column: "Bulk at urgency 7" },
  ] satisfies (Lane & { column: string })[],
  unit: "ms",
  source: wikiPage("Benchmarks", "call-priority"),
};

/** Live frames over a link losing about 3% of its packets in bursts, 16 KiB frames at 60 a second. */
export const liveFrames = {
  droppableAge: "32-49 ms",
  streamAge: "113 ms to 3.7 s",
  source: wikiPage("Streaming-Media"),
};

/**
 * How many seconds a stream paused on a phone before it went on over mobile data, when its Wi-Fi
 * stayed connected but stopped getting through, with multipath.
 */
export const failover = {
  silent: "0.3 to 0.6",
  source: wikiPage("Kotlin-Guide", "changing-networks"),
};

/** Unary calls over a lossy link, for the lost packets section. */
export const lossyUnary = comparisons[0]!;
