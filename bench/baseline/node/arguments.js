// The arguments of trevrpc-bench-baseline-node, the flags of the Go baseline (see README.md).
import { readFile } from "node:fs/promises";
import { parseArgs } from "node:util";

/** The --transport values: grpc is grpc-js, and connect is connect-node. */
export const Transports = Object.freeze(["grpc", "connect"]);
/** The scenarios that call Echo over one connection. */
export const EchoScenarios = Object.freeze(["unary", "server-stream", "client-stream", "bidi"]);
/**
 * The scenarios in which every operation is a new connection with one unary call, by transport.
 * grpc-js has no way to resume a TLS session.
 */
export const FirstCallScenarios = Object.freeze({
  grpc: ["first-call"],
  connect: ["first-call", "first-call-resumed"],
});
/** The --payload values. */
export const Payloads = Object.freeze(["repeat", "records", "structured"]);
/** The --compression modes, by transport. */
export const Compressions = Object.freeze({
  grpc: ["none", "gzip"],
  connect: ["none", "gzip", "zstd"],
});
/** The scenarios that run the compression modes other than none: every message differs in them. */
export const CompressedScenarios = Object.freeze(["unary", "client-stream", "bidi"]);
/** The most bytes of --metadata-size, which TrevRPC allows. */
const MaxMetadataSize = 8192;

export const Usage =
  "usage: trevrpc-bench-baseline-node server --cert <cert.pem> --key <key.pem>\n" +
  "       trevrpc-bench-baseline-node bench --addr <host:port> --ca <cert.pem>" +
  " [--server-name localhost] --transport grpc|connect [--scenario S] [--size N]" +
  " [--concurrency N] [--duration S] [--warmup S] [--messages N] [--metadata-size N]" +
  " [--payload repeat|records|structured] [--compression none|gzip|zstd] [--slow-us N]" +
  " [--timeline-ms N]";

/** Arguments that describe no run. */
export class UsageError extends Error {
  name = "UsageError";
}

function parse(args, options) {
  try {
    return parseArgs({ args, options, strict: true }).values;
  } catch (error) {
    throw new UsageError(error.message, { cause: error });
  }
}

function read(values, name) {
  if (values[name] === undefined) {
    throw new UsageError(`--${name} is required`);
  }
  return readFile(values[name]).catch((error) => {
    throw new UsageError(`--${name}: ${error.message}`, { cause: error });
  });
}

function integer(values, name, least) {
  const value = Number(values[name]);
  if (!Number.isSafeInteger(value) || value < least) {
    throw new UsageError(`--${name} must be an integer of at least ${least}`);
  }
  return value;
}

function seconds(values, name) {
  const value = Number(values[name]);
  if (!Number.isFinite(value) || value < 0) {
    throw new UsageError(`--${name} must be a non-negative number of seconds`);
  }
  return value;
}

function oneOf(values, name, choices) {
  if (!choices.includes(values[name])) {
    throw new UsageError(`--${name} must be one of ${choices.join(", ")}`);
  }
  return values[name];
}

/** The certificate and the key that the arguments of the server name. */
export async function parseServerArguments(args) {
  const values = parse(args, { cert: { type: "string" }, key: { type: "string" } });
  return { cert: await read(values, "cert"), key: await read(values, "key") };
}

/** The run that the arguments of the load client describe. */
export async function parseBenchArguments(args) {
  const values = parse(args, {
    addr: { type: "string" },
    // Accepted and ignored: the TrevRPC clients take it.
    "tcp-addr": { type: "string" },
    ca: { type: "string" },
    "server-name": { type: "string", default: "localhost" },
    transport: { type: "string", default: "grpc" },
    scenario: { type: "string", default: "unary" },
    size: { type: "string", default: "64" },
    concurrency: { type: "string", default: "1" },
    duration: { type: "string", default: "5" },
    warmup: { type: "string", default: "1" },
    messages: { type: "string", default: "100" },
    "metadata-size": { type: "string", default: "0" },
    payload: { type: "string", default: "repeat" },
    compression: { type: "string", default: "none" },
    "slow-us": { type: "string", default: "0" },
    "timeline-ms": { type: "string", default: "0" },
  });
  if (!/^.+:\d+$/u.test(values.addr ?? "")) {
    throw new UsageError("--addr must be <host:port>");
  }
  const transport = oneOf(values, "transport", Transports);
  const firstCalls = FirstCallScenarios[transport];
  const scenario = oneOf(values, "scenario", [...EchoScenarios, ...firstCalls]);
  const payload = oneOf(values, "payload", Payloads);
  const compression = oneOf(values, "compression", Compressions[transport]);
  if (compression !== "none" && !CompressedScenarios.includes(scenario)) {
    throw new UsageError(`--compression ${compression} runs ${CompressedScenarios.join(", ")}`);
  }
  if (payload === "structured" && !EchoScenarios.includes(scenario)) {
    throw new UsageError(`--payload structured runs ${EchoScenarios.join(", ")}`);
  }
  const metadataSize = integer(values, "metadata-size", 0);
  if (metadataSize > MaxMetadataSize) {
    throw new UsageError(`--metadata-size must be at most ${MaxMetadataSize}`);
  }
  const duration = seconds(values, "duration");
  if (duration === 0) {
    throw new UsageError("--duration must be positive");
  }
  return {
    addr: values.addr,
    serverName: values["server-name"],
    transport,
    scenario,
    size: integer(values, "size", 0),
    concurrency: integer(values, "concurrency", 1),
    duration,
    warmup: seconds(values, "warmup"),
    messages: integer(values, "messages", 1),
    metadataSize,
    payload,
    compression,
    slowUs: integer(values, "slow-us", 0),
    timelineMs: integer(values, "timeline-ms", 0),
    ca: await read(values, "ca"),
  };
}
