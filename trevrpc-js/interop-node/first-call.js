// The first-call scenarios of the load benchmark (bench/README.md, "First calls"): every operation
// connects a new channel over QUIC and makes one unary call on it.
import { EarlyDataEcho } from "../build/interop/gen/early_data_pb.js";
import { Echo } from "../build/interop/gen/interop_pb.js";
import { echoRequest, expectEcho } from "../interop-browser/echo-operations.js";
import { createClient } from "../src/node/index.js";

/** The scenarios that resume the TLS session of the worker's previous connection. */
export const ResumedScenarios = Object.freeze(["first-call-resumed", "first-call-early"]);
const EarlyScenario = "first-call-early";
export const FirstCallScenarios = Object.freeze(["first-call", ...ResumedScenarios]);
/**
 * The most workers that resume sessions of their own: the addon keeps the sessions of the last 16
 * trusts it saw (CONFIGS in trevrpc-rust/crates/trevrpc-napi/src/tls.rs), and each worker has one.
 */
export const MaxResumedWorkers = 16;
/** How long a connection may take to get a new session ticket, outside the latency. */
const TicketTimeoutMs = 5000;

/**
 * `ca`, a PEM string, as a trust of its own named `name`. Channels resume the sessions of those
 * that trust the same, byte for byte, and PEM may hold text between its certificates.
 */
export function ownTrust(ca, name) {
  return `${ca}\n${name}\n`;
}

/**
 * The operations of a first-call scenario, as measure() in interop-browser/measure.js runs them, made
 * for a worker from its payload: operation(payload, worker). connect(options) connects a channel
 * with the `tls.ca` and `earlyData` of options, and options go to every call.
 *
 * An operation's latency is from the start of the connection to the response. Without resumption,
 * every connection trusts `ca` on its own, so that there is no session to resume. With it, those of
 * a worker do, so that workers don't resume each other's.
 *
 * Nothing tells a program that a session ticket arrived. The server sends it once the handshake
 * completes, before it answers a call that waited for that. So first-call-resumed's own call has the
 * next connection's ticket behind it, and after first-call-early's, which may be answered sooner,
 * settle() makes another that doesn't go early.
 */
export function firstCallOperations({ scenario, ca, connect, options }) {
  const resumes = ResumedScenarios.includes(scenario);
  const isEarly = scenario === EarlyScenario;
  let connections = 0;
  return (payload, worker) => {
    let channel;
    let wasEarly = false;
    let trust = ownTrust(ca, `worker ${worker}`);
    const close = () => {
      channel?.close();
      channel = undefined;
    };
    const operation = {
      async open() {
        close();
        if (!resumes) {
          connections += 1;
          trust = ownTrust(ca, `connection ${connections}`);
        }
      },
      async run() {
        const message = payload.next();
        channel = await connect({ ca: trust, earlyData: isEarly });
        if (!isEarly) {
          expectEcho(
            await createClient(Echo, channel).unary(echoRequest(message), options),
            message,
          );
          return 1;
        }
        let trailers;
        const response = await createClient(EarlyDataEcho, channel).unary(echoRequest(message), {
          ...options,
          onResponseMetadata: (metadata) => {
            trailers = metadata;
          },
        });
        expectEcho(response, message);
        wasEarly = ranEarly(trailers);
        return 1;
      },
      async settle() {
        if (isEarly) {
          await createClient(Echo, channel).unary({}, { timeoutMs: TicketTimeoutMs });
        }
        close();
      },
      close,
    };
    return isEarly ? { ...operation, wasEarly: () => wasEarly } : operation;
  };
}

/** Whether the trailing metadata of a call to EarlyDataEcho says that it ran from early data. */
function ranEarly(metadata) {
  const value = new TextDecoder().decode(metadata?.["interop-early-data"]);
  if (value !== "0" && value !== "1") {
    throw new Error(`trailing metadata interop-early-data is ${JSON.stringify(value)}, not 0 or 1`);
  }
  return value === "1";
}
