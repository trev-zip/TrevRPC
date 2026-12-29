// What the tests of Node.js share: servers with a development certificate, and channels to them.
import { once } from "node:events";

import { Echo } from "../../build/interop/gen/interop_pb.js";
import { connect, createClient } from "../../src/node/index.js";
import { createServer } from "../../src/node/server.js";

export { Echo };

/** Handlers for the methods of Echo that a test does not give its own of. */
export const echo = {
  unary: ({ message }) => ({ message }),
  async clientStream(requests) {
    let message = "";
    let index = 0;
    for await (const request of requests) {
      message += request.message;
      index += 1;
    }
    return { message, index };
  },
  async *serverStream({ message, count }) {
    for (let index = 0; index < count; index += 1) {
      yield { message, index };
    }
  },
  async *bidi(requests) {
    let index = 0;
    for await (const { message } of requests) {
      yield { message, index };
      index += 1;
    }
  },
};

/**
 * Serves Echo with `handlers` on a free port of the loopback interface until the test ends, and
 * returns the server with its `url` and the `tls` options that trust it. `services` are others that
 * it serves, each with its handlers.
 */
export async function serve(t, handlers = {}, { listen, service, services = [], ...options } = {}) {
  const server = createServer({ developmentCertificate: true, ...options });
  server.addService(Echo, { ...echo, ...handlers }, service);
  for (const [other, itsHandlers] of services) {
    server.addService(other, itsHandlers);
  }
  const { port, tcpPort } = await server.listen({ host: "127.0.0.1", ...listen });
  t.after(() => server.close());
  const tls = { ca: server.developmentCertificate?.pem, serverName: "localhost" };
  return { server, port, tcpPort, url: `https://127.0.0.1:${port}/trevrpc`, tls };
}

/** Connects to what serve() returned until the test ends. */
export async function dial(t, { url, tls, tcpPort }, options = {}) {
  const channel = await connect(url, {
    tls,
    tcpAddress: tcpPort === undefined ? undefined : `127.0.0.1:${tcpPort}`,
    ...options,
  });
  t.after(() => channel.close());
  return channel;
}

/** An Echo client of a server with `handlers`. */
export async function echoClient(t, handlers, { client, channel, ...options } = {}) {
  const served = await serve(t, handlers, options);
  return createClient(Echo, await dial(t, served, channel), client);
}

/** Settles once `signal` aborts: a server waits for its handlers, so one must not wait forever. */
export async function aborted(signal) {
  if (!signal.aborted) {
    await once(signal, "abort");
  }
}

/**
 * Settles once `condition()` is true, or fails after 5 seconds, saying `what` did not come true. A
 * function for `what` says it then, as by what happened meanwhile.
 */
export async function until(condition, what = "the condition") {
  const deadline = performance.now() + 5_000;
  while (!condition()) {
    if (performance.now() > deadline) {
      throw new Error(`${typeof what === "function" ? what() : what} did not come true`);
    }
    await new Promise((resolve) => setTimeout(resolve, 2));
  }
}
