// The load client's connect-node side.
import { connect as connectTcp } from "node:net";
import { connect as connectTls } from "node:tls";

import { create, toBinary } from "@bufbuild/protobuf";
import { createClient } from "@connectrpc/connect";
import { createConnectTransport, Http2SessionManager } from "@connectrpc/connect-node";

import { ClientCompressions, CompressMinBytes } from "./compression.js";
import {
  echoOperations,
  echoRequest,
  expectCount,
  expectEcho,
  expectEchoOf,
  fetchOperations,
  messageBytes,
  messageRecords,
  once,
} from "./echo-operations.js";
import { Echo, EchoRequestSchema } from "./gen/interop_pb.js";
import { connecting, ConnectTimeoutMs } from "./measure.js";

/** How long a connection may take to get a new session ticket, outside the latency. */
const TicketTimeoutMs = 5000;

/** Connects for runBench(). */
export async function openConnect(config) {
  const options =
    config.metadataSize > 0 ? { headers: { "bench-pad": "x".repeat(config.metadataSize) } } : {};
  const encodedSize = (request) =>
    toBinary(EchoRequestSchema, create(EchoRequestSchema, request)).length;

  if (config.scenario.startsWith("first-call")) {
    const resumes = config.scenario === "first-call-resumed";
    return {
      operation: (payload) => firstCall({ config, options, resumes }, payload),
      encodedSize,
      close() {},
    };
  }

  const { echo, manager } = echoClient(config);
  await connecting(async () => {
    if ((await manager.connect()) === "error") {
      throw manager.error();
    }
  });
  const operations = {
    ...echoOperations({ bidi: async () => bidi(echo, options) }),
    ...fetchOperations(echo, options),
    "client-stream": clientStream(echo, options),
  };
  return {
    operation: (payload) => operations[config.scenario](payload, config.messages),
    encodedSize,
    close: () => manager.abort(),
  };
}

/** The host and the port that `address`, "host:port", names. An IPv6 one is in brackets there. */
export function parseAddress(address) {
  const [, host, port] = /^\[?(.+?)\]?:(\d+)$/u.exec(address);
  return { host, port: Number(port) };
}

/**
 * An Echo client on a connection of its own, which manager opens for the first call or for its
 * connect(). session is the TLS session to resume, and onSession hears of the tickets that arrive.
 */
export function echoClient(config, { session, onSession = () => {}, onSecure = () => {} } = {}) {
  const { host, port } = parseAddress(config.addr);
  const { origin } = new URL(`https://${config.addr}`);
  const manager = new Http2SessionManager(
    origin,
    { connectTimeoutMs: ConnectTimeoutMs },
    {
      // As http2.connect() does by itself, but on a socket whose bytes ClientSockets counts.
      createConnection: () => {
        const socket = connectTls({
          socket: connectTcp({ host, port }),
          ca: config.ca,
          servername: config.serverName,
          ALPNProtocols: ["h2"],
          session,
        });
        return socket
          .on("session", onSession)
          .on("secureConnect", () => onSecure(socket.isSessionReused()));
      },
    },
  );
  const compression = ClientCompressions[config.compression];
  const transport = createConnectTransport({
    httpVersion: "2",
    baseUrl: origin,
    sessionManager: manager,
    sendCompression: compression,
    // By default it accepts gzip and brotli, in which servers then answer.
    acceptCompression: compression === undefined ? [] : [compression],
    compressMinBytes: CompressMinBytes,
  });
  return { echo: createClient(Echo, transport), manager };
}

/**
 * An operation that makes a unary call on a connection of its own, which it closes untimed. If it
 * resumes, that is with the last session that a server gave it. A server that keeps no sessions may
 * give no new one to a connection that resumed one, as Node.js's own doesn't, and the last one then
 * serves again. The first connection, which has nothing to resume, waits for its ticket.
 */
function firstCall({ config, options, resumes }, payload) {
  let session;
  let given;
  let isResumed;
  let manager;
  const close = () => {
    manager?.abort();
    manager = undefined;
  };
  return {
    async open() {
      close();
    },
    async run() {
      const message = payload.next();
      given = Promise.withResolvers();
      const client = echoClient(config, {
        session,
        onSession: given.resolve,
        onSecure: (isReused) => {
          isResumed = isReused;
        },
      });
      manager = client.manager;
      expectEcho(await client.echo.unary(echoRequest(message), options), message);
      return 1;
    },
    async settle() {
      if (resumes) {
        const last = session;
        session = isResumed ? await Promise.race([given.promise, last]) : await ticket(given);
        if (last !== undefined && !isResumed) {
          throw new Error("the connection did not resume its session");
        }
      }
      close();
    },
    close,
  };
}

/** The session that given resolves with, or an error if that takes too long. */
async function ticket(given) {
  const timer = setTimeout(
    () => given.reject(new Error("no session ticket arrived")),
    TicketTimeoutMs,
  );
  try {
    return await given.promise;
  } finally {
    clearTimeout(timer);
  }
}

/** The client-stream scenario, whose requests connect-node takes from a generator. */
function clientStream(echo, options) {
  return (payload, count) =>
    once(async (moved) => {
      let bytes = 0;
      let records = 0;
      const response = await echo.clientStream(
        (async function* () {
          for (let i = 0; i < count; i++) {
            const message = payload.next();
            bytes += messageBytes(message);
            records += messageRecords(message);
            yield echoRequest(message);
            // The library asks for the next request once it has taken this one.
            moved();
          }
        })(),
        options,
      );
      expectCount(response.index, count);
      expectEchoOf(response, bytes, records);
      return count;
    });
}

/** A Bidi call as echoOperations() makes them, whose requests connect-node takes from a queue. */
function bidi(echo, options) {
  const abort = new AbortController();
  const queue = [];
  let waiter;
  async function* requests() {
    for (;;) {
      if (queue.length === 0) {
        waiter = Promise.withResolvers();
        await waiter.promise;
      }
      yield queue.shift();
    }
  }
  const responses = echo
    .bidi(requests(), { ...options, signal: abort.signal })
    [Symbol.asyncIterator]();
  return {
    async send(request) {
      queue.push(request);
      waiter?.resolve();
    },
    recv: async () => (await responses.next()).value,
    close: async () => abort.abort(),
  };
}
