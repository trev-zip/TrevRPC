// The browser lanes of the load benchmark (bench/README.md), and the scenarios each runs. The
// TrevRPC lanes run the Echo scenarios, the burst one, the validation ones and the live ones;
// connect-web, gRPC-Web and plain JSON reach their server through fetch, which cannot stream a
// request, so they run the unary and server-streaming ones.
const EchoScenarios = Object.freeze(["unary", "server-stream", "client-stream", "bidi"]);
/**
 * The video scenarios, live-droppable with video-shaped frames: the frames count once they can be
 * decoded (bench/README.md, "Video frames").
 */
export const VideoScenarios = Object.freeze([
  "live-video",
  "live-video-layers",
  "live-video-urgent",
]);
/** How many times as large as a delta frame (--size) a keyframe of the video scenarios is. */
export const KeyframeScale = 4;
/** The largest frame a LiveBench server sends, in bytes: 4 MiB. */
export const LiveMaxSize = 4 * 1024 * 1024;
/** The live scenarios, which call LiveBench: one call for the whole run (bench/README.md). */
export const LiveScenarios = Object.freeze(["live", "live-droppable", ...VideoScenarios]);
/**
 * The burst scenarios, which keep one Echo.Bidi stream open and leave it idle for --pause between
 * bursts (bench/README.md).
 */
export const BurstScenarios = Object.freeze(["burst-stream"]);
/**
 * The validation scenarios, which are unary and client-stream calls of ValidationBench
 * (bench/README.md).
 */
export const ValidationScenarios = Object.freeze(["validation-unary", "validation-client-stream"]);
/** The rule sets of --validation, which pick the ValidationBench methods (bench/README.md). */
export const ValidationRuleSets = Object.freeze(["none", "standard", "cel"]);
/** The values of --client-validation. */
export const ClientValidations = Object.freeze(["off", "on"]);
/** The scenarios whose messages may travel as datagrams, which the browsers do not run. */
export const UnreliableScenarios = Object.freeze([
  "unreliable-server-stream",
  "unreliable-client-stream",
]);
/** The scenarios whose bulk call shares each connection with the paced ones. */
export const BulkScenarios = Object.freeze(["paced-bulk", "paced-background"]);
/** The scenarios that send at a fixed rate, which the browsers do not run. */
export const PacedScenarios = Object.freeze(["paced", "unreliable-paced", ...BulkScenarios]);
/** What a TrevRPC channel runs in browsers and Node.js alike, without compression. */
export const TrevRpcScenarios = Object.freeze([
  ...EchoScenarios,
  ...BurstScenarios,
  ...ValidationScenarios,
  ...LiveScenarios,
]);
const FetchScenarios = Object.freeze(["unary", "server-stream"]);
const CompressedScenarios = Object.freeze(["unary", "client-stream", "bidi"]);

/**
 * Each lane: its scenarios, and either the TrevRPC transport it connects over or the fetch
 * protocol (Connect, gRPC-Web, or JSON with no RPC protocol) and HTTP version it calls with.
 */
export const BenchLanes = Object.freeze({
  webtransport: { scenarios: TrevRpcScenarios, transport: "webtransport" },
  websocket: { scenarios: TrevRpcScenarios, transport: "websocket" },
  "connect-web": { scenarios: FetchScenarios, protocol: "connect", http: "h2" },
  "connect-web-h3": { scenarios: FetchScenarios, protocol: "connect", http: "h3" },
  "grpc-web": { scenarios: FetchScenarios, protocol: "grpc-web", http: "h2" },
  json: { scenarios: FetchScenarios, protocol: "json", http: "h2" },
  "json-h3": { scenarios: FetchScenarios, protocol: "json", http: "h3" },
});

/**
 * The payloads: the same letters in every message, new log records as text, or new log records as
 * typed fields (bench/payload.py).
 */
export const Payloads = Object.freeze(["repeat", "records", "structured"]);
/** The scenarios that run the structured payload: the four whose requests and responses carry it. */
export const StructuredScenarios = EchoScenarios;

/**
 * The compression modes of bench/README.md that TrevRPC has: whether a mode uses the trained
 * dictionary, whether it calls CompressedEcho to stream-compress, and whether it does so without
 * field compression. Modes other than none run only the scenarios in which every message differs.
 */
export const Compressions = Object.freeze({
  none: {},
  dictionary: { scenarios: CompressedScenarios, dictionary: true },
  stream: { scenarios: CompressedScenarios, stream: true },
  "stream-zstd": { scenarios: CompressedScenarios, stream: true, zstdOnly: true },
  "stream-dictionary": { scenarios: CompressedScenarios, dictionary: true, stream: true },
});
/** The modes the browsers run. */
export const BrowserCompressions = Object.freeze([
  "none",
  "dictionary",
  "stream",
  "stream-dictionary",
]);
