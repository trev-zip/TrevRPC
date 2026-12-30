// trevrpc-interop-js server: the interop services of interop/README.md on every transport.
import { readFile } from "node:fs/promises";
import { extname, join, normalize } from "node:path";

import { UsageError, parseOptions } from "../interop-browser/arguments.js";
import { interopCompression } from "../interop-browser/compression.js";
import { createServer } from "../src/node/server.js";
import { addServices } from "./services.js";

export const ServerUsage =
  "usage: trevrpc-interop-js server --cert <cert.pem> --key <key.pem> [--host 127.0.0.1]" +
  " [--port 0] [--web-root <dir>] [--dictionary <file>]";

const ContentTypes = { ".html": "text/html; charset=utf-8", ".js": "text/javascript" };

/** Serves the files in `root`, and index.html for a directory. */
function serveFiles(root) {
  return async (request) => {
    const { pathname } = new URL(request.url);
    const path = normalize(decodeURIComponent(pathname));
    const file = join(root, path.endsWith("/") ? `${path}index.html` : path);
    try {
      return new Response(await readFile(file), {
        headers: { "content-type": ContentTypes[extname(file)] ?? "application/octet-stream" },
      });
    } catch {
      return new Response("not found", { status: 404 });
    }
  };
}

export async function runServer(args) {
  const values = parseOptions(args, {
    cert: { type: "string" },
    key: { type: "string" },
    host: { type: "string", default: "127.0.0.1" },
    port: { type: "string", default: "0" },
    "web-root": { type: "string" },
    dictionary: { type: "string" },
  });
  if (values.cert === undefined || values.key === undefined) {
    throw new UsageError("--cert and --key are required");
  }
  const { dictionary } = values;
  const root = values["web-root"];
  const server = createServer({
    tls: { cert: await readFile(values.cert), key: await readFile(values.key) },
    webTransport: {
      // Browsers connect from arbitrary origins.
      allowedOrigins: "*",
      // Every session waits for this, which refuses one that it was not told all about.
      admit: async ({ method, authority, path, origin, headers, remoteAddress }) =>
        (method === "GET") === headers.has("sec-websocket-key") &&
        path === "/trevrpc" &&
        authority !== "" &&
        origin !== undefined &&
        remoteAddress !== undefined,
    },
    earlyData: true,
    compression: await interopCompression(
      dictionary && (await readFile(dictionary)).toString("base64"),
    ),
    fetch: root === undefined ? undefined : serveFiles(root),
  });
  addServices(server);
  const { port: udp, tcpPort: tcp } = await server.listen({
    host: values.host,
    port: Number(values.port),
  });
  console.log(
    JSON.stringify({
      native: udp,
      http3: udp,
      webtransport: udp,
      qmux: tcp,
      http2: tcp,
      websocket: tcp,
    }),
  );
  await new Promise((resolve) => {
    process.stdin.on("end", resolve).on("error", resolve).resume();
    process.once("SIGTERM", resolve).once("SIGINT", resolve);
  });
  await server.close();
  return 0;
}
