// The TLS of servers: whose clients they accept, their certificates by server name, and the challenges
// of an ACME certificate authority.
import assert from "node:assert/strict";
import { X509Certificate } from "node:crypto";
import { once } from "node:events";
import * as https from "node:https";
import test from "node:test";
import * as tls from "node:tls";

import { EarlyDataEcho } from "../../build/interop/gen/early_data_pb.js";
import { Code, TrevRpcError, connect, createClient } from "../../src/node/index.js";
import { createServer } from "../../src/node/server.js";
import { Echo, aborted, certificate, dial, relay, serve } from "./support.js";

const failsWith = (code) => (error) => error instanceof TrevRpcError && error.code === code;
const Challenge = "acme-tls/1";
const Qmux = "qmux-02.trevrpc-1";

/** An authority, and a client's certificate that it issued. */
async function authority() {
  const ca = await certificate({ name: "authority", isAuthority: true });
  return { ca: ca.cert, client: await certificate({ name: "client", issuer: ca }) };
}

/** A certificate as a server shows it. */
const der = ({ cert }) => new Uint8Array(new X509Certificate(cert).raw);

/** Serves Echo and counts the calls that arrive, those that are refused later too. */
async function counted(t, options) {
  const counts = { calls: 0, requests: 0 };
  const served = await serve(
    t,
    {},
    {
      authorizer: () => {
        counts.calls += 1;
      },
      fetch: () => {
        counts.requests += 1;
        return new Response("a page");
      },
      ...options,
    },
  );
  return { ...served, counts };
}

/** What a call on a new channel over `transport` comes to: its response, or its error's code. */
async function call(served, transport, identity = {}) {
  let channel;
  try {
    channel = await connect(served.url, {
      transports: [transport],
      tcpAddress: `127.0.0.1:${served.tcpPort}`,
      tls: { ...served.tls, ...identity },
      connectTimeoutMs: 10_000,
    });
    // Without waiting for another attempt: with TLS 1.3, a client is connected before the server has
    // seen that it has no certificate.
    const { message } = await createClient(Echo, channel).unary({ message: "m" });
    return message;
  } catch (error) {
    assert.ok(error instanceof TrevRpcError, String(error));
    return error.code;
  } finally {
    channel?.close();
  }
}

/** The body of an HTTP request of a client with `identity`, or undefined if the server refused it. */
async function page({ tcpPort, tls: { ca } }, identity, options) {
  const target = { host: "127.0.0.1", port: tcpPort, servername: "localhost", ca };
  const { promise, resolve } = Promise.withResolvers();
  https
    .get({ ...target, agent: false, ...identity, ...options }, async (response) => {
      resolve(Buffer.concat(await response.toArray()).toString());
    })
    .on("error", () => resolve(undefined));
  return await promise;
}

/** A TLS connection to the TCP port that offers `alpn`: what it was presented and agreed on. */
async function handshake({ tcpPort }, servername, alpn = [Qmux]) {
  const socket = tls.connect({
    host: "127.0.0.1",
    port: tcpPort,
    servername,
    ALPNProtocols: alpn,
    rejectUnauthorized: false,
  });
  try {
    await once(socket, "secureConnect");
    const { subject } = socket.getPeerX509Certificate();
    return { name: subject.replace("CN=", ""), alpn: socket.alpnProtocol };
  } catch (error) {
    return { error: error.code };
  } finally {
    socket.destroy();
  }
}

for (const own of [false, true]) {
  const which = own ? "its own" : "a development";
  test(`a server with ${which} certificate requires one of its clients on every port`, async (t) => {
    const ours = await authority();
    const theirs = await authority();
    const identity = own
      ? { developmentCertificate: undefined, tls: await certificate() }
      : { developmentCertificate: true };
    const served = await counted(t, {
      ...identity,
      webTransport: true,
      clientCertificates: { ca: ours.ca },
    });
    if (own) {
      served.tls.ca = identity.tls.cert;
    }
    const { counts } = served;
    const refuses = async () => {
      const before = { ...counts };
      for (const transport of ["quic", "qmux"]) {
        for (const refused of [{}, theirs.client]) {
          assert.equal(await call(served, transport, refused), Code.Unavailable, transport);
        }
      }
      for (const options of [{}, { maxVersion: "TLSv1.2" }]) {
        assert.equal(await page(served, {}, options), undefined);
        assert.equal(await page(served, theirs.client, options), undefined);
      }
      assert.deepEqual(counts, before);
    };
    await refuses();
    for (const transport of ["quic", "qmux"]) {
      assert.equal(await call(served, transport, ours.client), "m");
    }
    assert.equal(await page(served, ours.client), "a page");
    assert.equal(await page(served, ours.client, { maxVersion: "TLSv1.2" }), "a page");
    assert.deepEqual(counts, { calls: 2, requests: 2 });

    // A session of a browser is opened with a request.
    const upgrade = { headers: { connection: "upgrade", upgrade: "websocket" }, path: "/trevrpc" };
    assert.equal(await page(served, {}, upgrade), undefined);
    assert.notEqual(await page(served, ours.client, upgrade), undefined);

    if (own) {
      const next = await certificate();
      served.server.setCertificate(next);
      served.tls.ca = next.cert;
      await refuses();
      assert.equal(await call(served, "quic", ours.client), "m");
    }
  });
}

test("a server lets clients without a certificate in if it does not require one", async (t) => {
  const [ours, second, theirs] = await Promise.all([authority(), authority(), authority()]);
  const ca = [ours.ca, new TextEncoder().encode(second.ca)];
  const served = await counted(t, { clientCertificates: { ca, required: false } });
  for (const transport of ["quic", "qmux"]) {
    for (const accepted of [{}, ours.client, second.client]) {
      assert.equal(await call(served, transport, accepted), "m");
    }
    assert.equal(await call(served, transport, theirs.client), Code.Unavailable);
  }
  assert.equal(await page(served, {}), "a page");
  assert.equal(await page(served, theirs.client), undefined);
});

test("early data comes only from clients that had a certificate", async (t) => {
  const ours = await authority();
  const early = [];
  const seen = [];
  let arrived = Promise.withResolvers();
  const first = await certificate();
  const service = {
    unary: ({ message }, { earlyData, clientCertificates }) => {
      early.push(earlyData);
      seen.push(clientCertificates);
      arrived.resolve();
      return { message };
    },
  };
  const { server, port } = await serve(
    t,
    {},
    {
      developmentCertificate: undefined,
      tls: first,
      earlyData: true,
      clientCertificates: { ca: ours.ca },
      services: [[EarlyDataEcho, service]],
    },
  );
  const relayed = await relay(t, port);
  const next = await certificate();
  // Channels that trust other certificates do not share their sessions.
  const ca = [first.cert, next.cert];
  const send = async (identity) => {
    const channel = await connect(relayed.url, {
      transports: ["quic"],
      earlyData: true,
      tls: { ca, serverName: "localhost", ...identity },
    });
    try {
      await createClient(EarlyDataEcho, channel).unary({ message: "m" });
    } finally {
      channel.close();
    }
  };
  await assert.rejects(send({}), failsWith(Code.Unavailable));
  await send(ours.client);
  assert.deepEqual(early, [false]);
  server.setCertificate(next);
  // The session goes on. The call gets to the server while its side of the handshake is held back.
  arrived = Promise.withResolvers();
  relayed.hold();
  const resumed = send(ours.client);
  await arrived.promise;
  relayed.release();
  await resumed;
  assert.deepEqual(early, [false, true]);
  // The session came with the certificate.
  assert.deepEqual(seen, [[der(ours.client)], [der(ours.client)]]);
  await assert.rejects(send({}), failsWith(Code.Unavailable));
  assert.equal(early.length, 2);
});

/**
 * Makes an HTTP request on a TLS connection of its own, which resumes `session` if there is one, and
 * returns the session for the next.
 */
async function visit({ tcpPort, tls: { ca } }, identity, session) {
  const target = { host: "127.0.0.1", port: tcpPort, servername: "localhost", ca };
  const socket = tls.connect({ ...target, ALPNProtocols: ["http/1.1"], ...identity, session });
  let next;
  socket.on("session", (ticket) => {
    next = ticket;
  });
  await once(socket, "secureConnect");
  assert.equal(socket.isSessionReused(), session !== undefined);
  socket.write("GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
  const response = Buffer.concat(await socket.toArray()).toString();
  assert.match(response, /^HTTP\/1.1 200 /);
  return next;
}

test("everyone who hears of a call or request sees the certificates of its client", async (t) => {
  const ours = await authority();
  const seen = [];
  const sees = (who) => (context) => {
    seen.push([who, context.clientCertificates]);
  };
  const served = await serve(
    t,
    {
      unary({ message }, context) {
        sees("handler")(context);
        return { message };
      },
    },
    {
      clientCertificates: { ca: ours.ca, required: false },
      authorizer: sees("authorizer"),
      interceptors: [sees("interceptor")],
      fetch(_, info) {
        sees(info.protocol)(info);
        return new Response("a page");
      },
    },
  );
  for (const [identity, certificates] of [
    [ours.client, [der(ours.client)]],
    [{}, []],
  ]) {
    const expect = (...whos) => {
      assert.deepEqual(
        seen.splice(0),
        whos.map((who) => [who, certificates]),
      );
    };
    for (const transport of ["quic", "qmux"]) {
      // The second connection can resume the session of the first.
      for (let connection = 0; connection < 2; connection += 1) {
        assert.equal(await call(served, transport, identity), "m");
        expect("authorizer", "interceptor", "handler");
      }
    }
    const session = await visit(served, identity);
    expect("HTTP/1.1");
    await visit(served, identity, session);
    expect("HTTP/1.1");
  }
});

test("a context keeps the certificates of a cancelled call, and says when it cannot", async (t) => {
  const ours = await authority();
  const contexts = {};
  const running = Promise.withResolvers();
  const left = Promise.withResolvers();
  let info;
  const served = await serve(
    t,
    {
      async unary({ message }, context) {
        contexts[message] = context;
        if (message === "cancelled") {
          running.resolve();
          await aborted(context.signal);
          left.resolve(context.clientCertificates);
        }
        return { message };
      },
    },
    {
      clientCertificates: { ca: ours.ca },
      fetch(_, itsInfo) {
        info = itsInfo;
        return new Response("a page");
      },
    },
  );
  const channel = await dial(t, { ...served, tls: { ...served.tls, ...ours.client } });
  const client = createClient(Echo, channel);
  const controller = new AbortController();
  const pending = client.unary({ message: "cancelled" }, { signal: controller.signal });
  await running.promise;
  controller.abort();
  await assert.rejects(pending);
  // The handler asks for them only now.
  assert.deepEqual(await left.promise, [der(ours.client)]);

  await client.unary({ message: "done" });
  await visit(served, ours.client);
  for (const over of [contexts.done, info]) {
    // Not an empty list, which would say that the client had none.
    assert.throws(() => over.clientCertificates, failsWith(Code.Cancelled));
  }
});

test("a server presents the certificate of the server name that a client asks for", async (t) => {
  const names = ["default.test", "a.example.com", "wildcard.test", "next.test"];
  const [byDefault, exact, wildcard, next] = await Promise.all(
    names.map((name) => certificate({ name })),
  );
  const served = await serve(
    t,
    {},
    {
      developmentCertificate: undefined,
      tls: { ...byDefault, serverNames: { "A.example.com": exact, "*.example.com": wildcard } },
    },
  );
  const presents = async (expected) => {
    for (const [asked, name] of Object.entries(expected)) {
      assert.deepEqual(await handshake(served, asked), { name, alpn: Qmux }, asked);
    }
  };
  await presents({
    "a.example.com": "a.example.com",
    "b.example.com": "wildcard.test",
    "c.b.example.com": "default.test",
    "example.com": "default.test",
    // Node.js sends no name then.
    "": "default.test",
  });
  // Over QUIC too, where the client checks the name.
  const quic = { ...served, tls: { ca: exact.cert, serverName: "a.example.com" } };
  assert.equal(await call(quic, "quic"), "m");

  const { server } = served;
  server.setCertificate({ ...byDefault, serverNames: { "b.example.com": next } });
  const replaced = { "a.example.com": "default.test", "b.example.com": "next.test" };
  await presents(replaced);
  // None of them if one is invalid.
  const invalid = [
    { ...next, serverNames: { "b.example.com": { cert: next.cert, key: exact.key } } },
    { ...next, serverNames: { "b.example.com": { cert: next.cert } } },
    { ...next, serverNames: { "192.0.2.1": next } },
    { ...next, serverNames: { "x.test": next, "X.test": next } },
    { cert: next.cert },
  ];
  for (const tls of invalid) {
    assert.throws(() => server.setCertificate(tls), failsWith(Code.InvalidArgument));
  }
  await presents(replaced);
});

for (const requires of [false, true]) {
  const whose = requires ? "a server that requires certificates of its clients" : "a server";
  test(`${whose} answers ACME challenges over TCP`, async (t) => {
    const [own, challenge] = await Promise.all([
      certificate({ name: "own.test" }),
      certificate({ name: "challenge.test", challenge: "ab".repeat(32) }),
    ]);
    const { ca } = await authority();
    const served = await serve(
      t,
      {},
      {
        developmentCertificate: undefined,
        tls: own,
        clientCertificates: requires ? { ca } : undefined,
      },
    );
    const { server } = served;
    const unanswered = async (name) => {
      assert.ok((await handshake(served, name, [Challenge])).error !== undefined, name);
    };
    await unanswered("a.test");
    server.setAcmeChallenge("A.test", challenge);
    const answered = { name: "challenge.test", alpn: Challenge };
    assert.deepEqual(await handshake(served, "a.test", [Challenge]), answered);
    await unanswered("b.test");
    await unanswered("");
    // Everyone else sees the certificate of the server.
    const normal = { name: "own.test", alpn: Qmux };
    assert.deepEqual(await handshake(served, "a.test"), normal);
    assert.deepEqual(await handshake(served, "a.test", [Challenge, Qmux]), normal);

    // A new certificate leaves the challenges as they are.
    server.setCertificate(own);
    assert.deepEqual(await handshake(served, "a.test", [Challenge]), answered);
    server.removeAcmeChallenge("a.test");
    await unanswered("a.test");
    server.removeAcmeChallenge("a.test");
    for (const [name, tls] of [
      ["*.a.test", challenge],
      ["a.test", own.cert],
      ["a.test", { cert: own.cert, key: challenge.key }],
      ["a.test", { cert: challenge.cert, key: own.key }],
    ]) {
      assert.throws(() => server.setAcmeChallenge(name, tls), failsWith(Code.InvalidArgument));
    }
  });
}

test("a server can start before it has a certificate", async (t) => {
  const served = await serve(t, {}, { developmentCertificate: undefined, tls: null });
  const { server } = served;
  assert.ok((await handshake(served, "a.test")).error !== undefined);
  const challenge = await certificate({ name: "challenge.test", challenge: "cd".repeat(32) });
  server.setAcmeChallenge("a.test", challenge);
  assert.equal((await handshake(served, "a.test", [Challenge])).name, "challenge.test");
  assert.ok((await handshake(served, "a.test")).error !== undefined);
  const own = await certificate();
  server.setCertificate(own);
  served.tls = { ca: own.cert, serverName: "localhost" };
  for (const transport of ["quic", "qmux"]) {
    assert.equal(await call(served, transport), "m");
  }
});

test("a server checks certificates before it listens too", async (t) => {
  const [first, second] = await Promise.all([certificate(), certificate()]);
  const server = createServer({ tls: first });
  t.after(() => server.close());
  const refuses = () => {
    for (const tls of [null, undefined, { cert: second.cert }, { ...second, key: first.key }]) {
      assert.throws(() => server.setCertificate(tls), failsWith(Code.InvalidArgument));
    }
  };
  refuses();
  server.setCertificate(second);
  refuses();
  server.addService(Echo, { unary: ({ message }) => ({ message }) });
  const { port, tcpPort } = await server.listen({ host: "127.0.0.1" });
  const url = `https://127.0.0.1:${port}`;
  const served = { url, tcpPort, tls: { ca: second.cert, serverName: "localhost" } };
  assert.equal(await call(served, "quic"), "m");
  // The server has them still.
  refuses();
  assert.equal(await call(served, "quic"), "m");
});

test("a server says when it cannot answer ACME challenges", async (t) => {
  const own = await certificate();
  const notNow = failsWith(Code.FailedPrecondition);
  const server = createServer({ tls: own });
  assert.throws(() => server.setAcmeChallenge("a.test", own), notNow);
  server.removeAcmeChallenge("a.test");
  const udp = { developmentCertificate: undefined, tls: own, listen: { tcp: false } };
  for (const options of [{}, udp]) {
    const served = await serve(t, {}, options);
    assert.throws(() => served.server.setAcmeChallenge("a.test", own), notNow);
  }
});

test("no mistake in clientCertificates lets every client in", async () => {
  const invalid = failsWith(Code.InvalidArgument);
  const { ca, client } = await authority();
  assert.ok(new X509Certificate(ca).ca);
  const create = (clientCertificates) =>
    createServer({ developmentCertificate: true, clientCertificates });
  for (const options of [null, true, ca, {}, { ca: undefined }, { ca: null }]) {
    assert.throws(() => create(options), invalid, JSON.stringify(options));
  }
  for (const required of [null, 0, "false"]) {
    assert.throws(() => create({ ca, required }), invalid);
  }
  for (const unusable of ["", [], [""], "no PEM", [ca, ""], ca.slice(0, 200), client.key]) {
    for (const required of [true, false]) {
      await assert.rejects(create({ ca: unusable, required }).listen(), invalid, String(unusable));
    }
  }
});
