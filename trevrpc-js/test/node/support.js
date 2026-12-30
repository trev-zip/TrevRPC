// What the tests of Node.js share: servers with a development certificate, and channels to them.
import { execFile } from "node:child_process";
import { createSocket } from "node:dgram";
import { once } from "node:events";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";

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

/**
 * Relays QUIC to `port` of the loopback interface until the test ends. While `isBlocked` is true, as
 * it is from the start without a port, it drops it, as if the server had vanished. `url` is the way
 * through it, and `connections` has the IDs that clients gave their connections.
 *
 * hold() keeps back what the server sends from then on, until release(): a handshake that starts
 * meanwhile goes no further than the first flight of the client. `sent` has the number of
 * datagrams each client sent, by its port, in the order they came.
 *
 * `lost` has the addresses of clients whose datagrams it drops in both directions, as if a network of
 * theirs had failed, and `answered` the number of datagrams that each address got. `port` can change, to
 * that of another server.
 */
export async function relay(t, port) {
  const front = createSocket("udp4");
  /** The answers that wait for release(), while hold() keeps them back. */
  let held;
  const relayed = {
    port,
    isBlocked: port === undefined,
    connections: new Set(),
    sent: new Map(),
    lost: new Set(),
    answered: new Map(),
    hold() {
      held ??= [];
    },
    release() {
      const answers = held ?? [];
      held = undefined;
      for (const answer of answers) {
        answer();
      }
    },
  };
  /** The sockets towards the server, by the address and port of the client. */
  const backs = new Map();
  front.on("message", (packet, client) => {
    relayed.sent.set(client.port, (relayed.sent.get(client.port) ?? 0) + 1);
    if (packet[0] >= 0x80) {
      // A long header: the version, and then both connection IDs, each after its length.
      const source = 6 + packet[5];
      const id = packet.subarray(source + 1, source + 1 + packet[source]);
      relayed.connections.add(id.toString("hex"));
    }
    if (relayed.isBlocked || relayed.lost.has(client.address)) {
      return;
    }
    const name = `${client.address}:${client.port}`;
    let back = backs.get(name);
    if (back === undefined) {
      back = createSocket("udp4");
      back.on("message", (answer) => {
        if (relayed.isBlocked || relayed.lost.has(client.address)) {
          return;
        }
        relayed.answered.set(client.address, (relayed.answered.get(client.address) ?? 0) + 1);
        const send = () => front.send(answer, client.port, client.address);
        if (held === undefined) {
          send();
        } else {
          held.push(send);
        }
      });
      backs.set(name, back);
    }
    back.send(packet, relayed.port, "127.0.0.1");
  });
  front.bind(0, "127.0.0.1");
  await once(front, "listening");
  t.after(() => {
    front.close();
    for (const back of backs.values()) {
      back.close();
    }
  });
  relayed.url = `https://127.0.0.1:${front.address().port}`;
  return relayed;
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

/**
 * A certificate for `name` and its key, in PEM, which `issuer` issued, another certificate and key, or
 * else itself. It can issue others if `isAuthority`. With `challenge` it answers a TLS-ALPN-01 challenge
 * (RFC 8737) that has this digest, 32 bytes in hexadecimal.
 */
export async function certificate({
  name = "localhost",
  issuer,
  isAuthority = false,
  challenge,
} = {}) {
  const directory = await mkdtemp(join(tmpdir(), "trevrpc-certificate-"));
  try {
    const extensions = [
      `subjectAltName=DNS:${name}`,
      `basicConstraints=critical,CA:${isAuthority ? "TRUE" : "FALSE"}`,
    ];
    if (challenge !== undefined) {
      extensions.push(`1.3.6.1.5.5.7.1.31=critical,DER:0420${challenge}`);
    }
    const options = extensions.flatMap((extension) => ["-addext", extension]);
    if (issuer !== undefined) {
      const files = [join(directory, "issuer.pem"), join(directory, "issuer-key.pem")];
      await Promise.all([writeFile(files[0], issuer.cert), writeFile(files[1], issuer.key)]);
      options.push("-CA", files[0], "-CAkey", files[1]);
    }
    const { stdout } = await promisify(execFile)("openssl", [
      ..."req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 10".split(" "),
      ..."-keyout - -out - -subj".split(" "),
      `/CN=${name}`,
      ...options,
    ]);
    const [, key, cert] = stdout.match(/^(-+BEGIN PRIVATE.*?END PRIVATE KEY-+\n)(.*)$/s);
    return { key, cert };
  } finally {
    await rm(directory, { recursive: true });
  }
}
