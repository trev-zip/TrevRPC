// trevrpc-interop-js bench: the load benchmark's Node.js client (bench/README.md). It runs one
// scenario over native QUIC or QMux over TLS and prints the result as one JSON line. The scenarios
// that browsers run too are theirs (interop-browser/bench.js); those with datagrams, a fixed rate or
// new connections are here.
import { readFile } from "node:fs/promises";

import { Echo } from "../build/interop/gen/interop_pb.js";
import { UnreliableEcho } from "../build/interop/gen/unreliable_pb.js";
import { parseOptions, UsageError } from "../interop-browser/arguments.js";
import {
  integer,
  ScenarioOptions,
  scenarioDictionary,
  scenarioInput,
} from "../interop-browser/bench-arguments.js";
import {
  BulkScenarios,
  Compressions,
  LiveScenarios,
  PacedScenarios,
  TrevRpcScenarios,
  UnreliableScenarios,
} from "../interop-browser/bench-lanes.js";
import {
  callMetadata,
  channelCompression,
  channelTarget,
  padMetadata,
  runBench,
} from "../interop-browser/bench.js";
import { expectLength } from "../interop-browser/echo-operations.js";
import { connecting, ConnectTimeoutMs, delay, ErrorBackoffMs } from "../interop-browser/measure.js";
import { newPayload } from "../interop-browser/records.js";
import { connect, createClient, TrevRpcError } from "../src/node/index.js";
import {
  FirstCallScenarios,
  firstCallOperations,
  MaxResumedWorkers,
  ResumedScenarios,
} from "./first-call.js";
import { measurePaced } from "./paced.js";
import { WireMeter } from "./wire-meter.js";

export const BenchUsage =
  "usage: trevrpc-interop-js bench --addr <host:port> [--tcp-addr <host:port>] --ca <cert.pem>" +
  " [--server-name localhost] --transport quic|tcp [--scenario S] [--size N] [--concurrency N]" +
  " [--connections N] [--duration S] [--warmup S] [--messages N] [--rate N] [--pause S]" +
  " [--metadata-size N] [--metadata-scope call|connection]" +
  " [--payload repeat|records|structured] [--compression MODE] [--dictionary <file>]" +
  " [--validation none|standard|cel] [--client-validation off|on] [--slow-us N]" +
  " [--timeline-ms N]";

/** The transports by the names that --transport has for them. */
const Transports = Object.freeze({ quic: "quic", tcp: "qmux" });
const Scenarios = Object.freeze([
  ...TrevRpcScenarios,
  ...UnreliableScenarios,
  ...PacedScenarios,
  ...FirstCallScenarios,
]);
/** The most bytes of one value of metadata in TrevRPC. */
const MaxMetadataSize = 8192;

/** What the server says it received, in the trailing metadata of UnreliableEcho. */
const ReceivedKey = "interop-received";
/** The bulk call: more messages than any run receives, so that the server always has some queued. */
const BulkRequest = Object.freeze({ message: "b".repeat(16 * 1024), count: 2 ** 20 });
/** The priority of the bulk call, by scenario; paced-bulk's has the default, as the paced calls. */
const BulkPriorities = Object.freeze({
  "paced-background": { urgency: 7, incremental: true },
});

/** The run that args describe, or a UsageError if they describe none. */
export async function parseBenchArguments(args) {
  const values = parseOptions(args, {
    addr: { type: "string" },
    "tcp-addr": { type: "string" },
    ca: { type: "string" },
    "server-name": { type: "string", default: "localhost" },
    transport: { type: "string" },
    connections: { type: "string", default: "1" },
    "metadata-scope": { type: "string", default: "call" },
    ...ScenarioOptions,
  });
  if (values.addr === undefined || values.ca === undefined) {
    throw new UsageError("--addr and --ca are required");
  }
  if (!Object.hasOwn(Transports, values.transport ?? "")) {
    throw new UsageError("--transport must be quic or tcp");
  }
  if (!["call", "connection"].includes(values["metadata-scope"])) {
    throw new UsageError("--metadata-scope must be call or connection");
  }
  const input = scenarioInput(values, {
    runner: "trevrpc-interop-js bench",
    scenarios: Scenarios,
    compressions: Object.keys(Compressions),
  });
  const { scenario, concurrency, metadataSize } = input;
  if (metadataSize > MaxMetadataSize) {
    throw new UsageError(`--metadata-size must be at most ${MaxMetadataSize}`);
  }
  const connections = integer(values, "connections", 1);
  if (connections > concurrency) {
    throw new UsageError("--connections must be at most --concurrency");
  }
  if (FirstCallScenarios.includes(scenario)) {
    if (values.transport !== "quic") {
      throw new UsageError(`the ${scenario} scenario runs over --transport quic only`);
    }
    if (connections !== 1) {
      throw new UsageError(`the ${scenario} scenario runs with --connections 1 only`);
    }
    if (ResumedScenarios.includes(scenario) && concurrency > MaxResumedWorkers) {
      throw new UsageError(
        `the ${scenario} scenario runs with at most ${MaxResumedWorkers} workers`,
      );
    }
  }
  return {
    ...input,
    connections,
    metadataScope: values["metadata-scope"],
    transport: Transports[values.transport],
    url: `https://${values.addr}`,
    tcpAddress: values["tcp-addr"],
    serverName: values["server-name"],
    ca: await readFile(values.ca, "utf8").catch((error) => {
      throw new UsageError(`--ca: ${error.message}`, { cause: error });
    }),
    dictionary: await scenarioDictionary(values),
  };
}

/** Runs the bench command with args, printing its result line; resolves with the exit code. */
export async function runBenchCommand(args) {
  const input = await parseBenchArguments(args);
  try {
    const onError = (error) => console.error(`first failure: ${error?.message ?? error}`);
    console.log(JSON.stringify(await runBench(input, openChannels, { onError })));
    return 0;
  } catch (error) {
    // The last line, which tells bench/run.py whether to run it again.
    console.error(`trevrpc-interop-js bench: ${error?.message ?? error}`);
    return 1;
  }
}

/**
 * Connects the channels of input, for runBench(). Besides what that reads, input has url,
 * tcpAddress, serverName and ca, in PEM; see parseBenchArguments().
 *
 * Calls get no abort signal, as an application's seldom have one: `signal` closes the channels. Only
 * the calls of the first-call scenarios, whose channels are their own, the live calls and the bulk
 * calls do, which nothing else ends in time.
 */
export async function openChannels(input, signal) {
  const { scenario, transport, ca, serverName } = input;
  const compression = await channelCompression(input);
  const connectionMetadata = input.metadataScope === "connection" ? padMetadata(input) : undefined;
  const dial = (options = {}) =>
    connect(input.url, {
      transports: [transport],
      tcpAddress: input.tcpAddress,
      tls: { ca: options.ca ?? ca, serverName },
      earlyData: options.earlyData,
      compression,
      fieldCompression: Compressions[input.compression].zstdOnly !== true,
      connectionMetadata,
      onStateChange: options.onStateChange,
      // The bulk call has to share its connection with the paced ones.
      maxQuicConnections: BulkScenarios.includes(scenario) ? 1 : undefined,
      signal: AbortSignal.timeout(ConnectTimeoutMs),
    });

  if (FirstCallScenarios.includes(scenario)) {
    const metadata = callMetadata(input);
    // A call that outlives the window has nothing else to end it.
    const options = { signal, ...(metadata && { metadata }) };
    const operation = firstCallOperations({ scenario, ca, connect: dial, options });
    return { operation: (_, payload, _messages, worker) => operation(payload, worker), close() {} };
  }

  let losses = 0;
  const onStateChange = ({ state }) => {
    losses += state === "reconnecting" ? 1 : 0;
  };
  const dialed = await Promise.allSettled(
    Array.from({ length: input.connections }, () => connecting(() => dial({ onStateChange }))),
  );
  const channels = dialed.flatMap(({ value }) => (value === undefined ? [] : [value]));
  const target = channelTarget(input, channels);
  const failure = dialed.find(({ status }) => status === "rejected");
  if (failure !== undefined) {
    target.close();
    throw failure.reason;
  }
  signal.addEventListener("abort", target.close, { once: true });

  // The bulk call's bytes would swamp the paced ones, and the live scenarios report none. QMux
  // counts none.
  if (transport === "quic" && ![...LiveScenarios, ...BulkScenarios].includes(scenario)) {
    // A connection takes its counters with it when it is lost.
    const wire = () =>
      losses === 0 ? channels.reduce((total, channel) => total + bytesOf(channel), 0) : undefined;
    target.meter = new WireMeter(wire);
  }
  if (UnreliableScenarios.includes(scenario)) {
    target.operation = unreliableOperation(input, channels);
  } else if (PacedScenarios.includes(scenario)) {
    target.measure = (window) => measurePacedCalls(input, channels, window);
  }
  return target;
}

/** The UDP payload bytes that channel's connections sent and received, or NaN if it has none. */
function bytesOf(channel) {
  const { bytesSent = NaN, bytesReceived = NaN } = channel.wire() ?? {};
  return bytesSent + bytesReceived;
}

/**
 * The operations of the unreliable scenarios, whose messages may travel as datagrams and get lost,
 * for measure() in interop-browser/measure.js.
 */
function unreliableOperation(input, channels) {
  const metadata = callMetadata(input);
  const options = metadata === undefined ? {} : { metadata };
  const clients = channels.map((channel) => createClient(UnreliableEcho, channel));
  const carry = {
    "unreliable-server-stream": receiveUnreliable,
    "unreliable-client-stream": sendUnreliable,
  };
  return (scenario, payload, count, worker) => {
    const client = clients[worker % clients.length];
    let lost = 0;
    return {
      async run(moved) {
        const call = await client.bidi(options);
        try {
          const delivered = await carry[scenario](call, payload.next(), count, moved);
          if (delivered > count) {
            throw new Error(`${delivered} messages arrived, of ${count} at most`);
          }
          lost = count - delivered;
          return delivered;
        } catch (error) {
          call.close().catch(() => {});
          throw error;
        }
      },
      lost: () => lost,
      close() {},
    };
  };
}

/** Asks for count responses, and returns how many arrived before the status. */
async function receiveUnreliable(call, message, count, moved) {
  await call.send({ message, count });
  await call.closeSend();
  let received = 0;
  for await (const response of call) {
    expectLength(response, message);
    received++;
    moved();
  }
  return received;
}

/** Sends count requests that ask for no response, and returns how many the server says arrived. */
async function sendUnreliable(call, message, count) {
  for (let i = 0; i < count; i++) {
    await call.send({ message, count: 0 });
  }
  await call.closeSend();
  if ((await call.recv()) !== undefined) {
    throw new Error("a response to requests that ask for none");
  }
  const { metadata } = await call.status;
  const received = new TextDecoder().decode(metadata[ReceivedKey]);
  if (!/^\d+$/u.test(received)) {
    throw new Error(`trailing metadata ${ReceivedKey} is ${JSON.stringify(received)}, not a count`);
  }
  return Number(received);
}

/** Measures a paced scenario, in the bulk ones next to a bulk call on each channel. */
async function measurePacedCalls(input, channels, window) {
  const { scenario } = input;
  const metadata = callMetadata(input);
  const options = metadata === undefined ? {} : { metadata };
  const service = scenario === "unreliable-paced" ? UnreliableEcho : Echo;
  const clients = channels.map((channel) => createClient(service, channel));
  const bulk = BulkScenarios.includes(scenario) ? startBulk(clients, scenario, options) : undefined;
  try {
    const measured = await measurePaced({
      ...window,
      workers: Array.from({ length: input.concurrency }, (_, worker) => ({
        open: () => clients[worker % clients.length].bidi(options),
        payload: newPayload(input.payload, input.size, worker),
      })),
      intervalMs: 1000 / input.rate,
    });
    return bulk === undefined ? measured : { ...measured, bulkMessages: bulk.messages };
  } finally {
    await bulk?.stop();
  }
}

/**
 * Keeps a bulk call running on each of clients until stop(), reading its responses as fast as they
 * arrive, and starts another when one ends. `messages` counts the responses.
 */
function startBulk(clients, scenario, options) {
  const abort = new AbortController();
  const { signal } = abort;
  const bulk = {
    messages: 0,
    async stop() {
      abort.abort();
      await running;
    },
  };
  const priority = BulkPriorities[scenario];
  const running = Promise.all(
    clients.map(async (client) => {
      while (!signal.aborted) {
        try {
          const call = await client.serverStream(BulkRequest, {
            ...options,
            signal,
            ...(priority && { priority }),
          });
          for await (const _ of call) {
            bulk.messages++;
          }
        } catch (error) {
          if (!(error instanceof TrevRpcError)) {
            throw error;
          }
          await delay(ErrorBackoffMs);
        }
      }
    }),
  );
  // Nobody waits for it before stop().
  running.catch(() => {});
  return bulk;
}
