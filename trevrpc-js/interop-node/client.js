// trevrpc-interop-js client: runs the interop scenarios of interop/README.md over native QUIC or
// QMux over TLS, the ones that the browsers run over their transports.
import { readFile } from "node:fs/promises";

import { UsageError, parseOptions } from "../interop-browser/arguments.js";
import { ScenarioNames } from "../interop-browser/names.js";
import { parseScenarios } from "../interop-browser/scenario-list.js";
import { runScenarios } from "../interop-browser/scenarios.js";
import { connect } from "../src/node/index.js";

export const ClientUsage =
  "usage: trevrpc-interop-js client --addr <host:port> --ca <cert.pem> [--server-name localhost]" +
  " [--transport quic|tcp|auto] [--tcp-addr <host:port>] [--expect-transport quic|qmux]" +
  " [--dictionary <file>] [--scenarios <name,...>] [--early-addr <host:port>]";

const Transports = { quic: ["quic"], tcp: ["qmux"], auto: ["quic", "qmux"] };

export async function runClient(args) {
  const values = parseOptions(args, {
    addr: { type: "string" },
    ca: { type: "string" },
    "server-name": { type: "string", default: "localhost" },
    transport: { type: "string", default: "quic" },
    "tcp-addr": { type: "string" },
    "expect-transport": { type: "string" },
    dictionary: { type: "string" },
    scenarios: { type: "string" },
    "early-addr": { type: "string" },
  });
  if (values.addr === undefined || values.ca === undefined) {
    throw new UsageError("--addr and --ca are required");
  }
  if (!Object.hasOwn(Transports, values.transport)) {
    throw new UsageError("--transport must be quic, tcp or auto");
  }
  const scenarios = parseScenarios(values.scenarios);
  const ca = await readFile(values.ca, "utf8");
  const { dictionary } = values;
  const open = ({ url, signal, compression, connectionMetadata, earlyData }) =>
    connect(url, {
      transports: Transports[values.transport],
      tcpAddress: values["tcp-addr"],
      tls: { ca, serverName: values["server-name"] },
      signal,
      compression,
      connectionMetadata,
      earlyData,
    });
  const early = values["early-addr"];

  let passed = true;
  for (const name of ScenarioNames) {
    if (!scenarios.includes(name)) {
      console.log(`skip ${name}: not in --scenarios`);
    }
  }
  await runScenarios({
    url: `https://${values.addr}`,
    expectTransport: values["expect-transport"],
    dictionary: dictionary && (await readFile(dictionary)).toString("base64"),
    scenarios,
    connect: open,
    openEarly: early && ((options) => open({ url: `https://${early}`, ...options })),
    onResult: ({ name, ok, reason }) => {
      passed &&= ok;
      console.log(ok ? `ok ${name}` : `fail ${name}: ${reason}`);
    },
  });
  return passed ? 0 : 1;
}
