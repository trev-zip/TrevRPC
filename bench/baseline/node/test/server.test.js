// The servers behave as interop/README.md says, by its Echo.
import assert from "node:assert/strict";
import { connect, constants } from "node:http2";
import test from "node:test";

import { createClient } from "@connectrpc/connect";
import { createConnectTransport, createGrpcTransport } from "@connectrpc/connect-node";

import { Echo } from "../gen/interop_pb.js";
import { serve } from "../server.js";
import { certificate } from "./support.js";

const Transports = { grpc: createGrpcTransport, connect: createConnectTransport };

/** connect-node's client of each server until the test ends, since it speaks both protocols. */
async function clients(t) {
  const { cert, key } = await certificate(t);
  const server = await serve({ cert, key });
  t.after(() => server.close());
  return Object.entries(server.ports).map(([name, port]) => {
    const transport = Transports[name]({
      httpVersion: "2",
      baseUrl: `https://127.0.0.1:${port}`,
      nodeOptions: { ca: cert, servername: "localhost" },
    });
    return [name, createClient(Echo, transport)];
  });
}

async function* requests(...messages) {
  yield* messages;
}

/** The message, the index and the number of records of each response. */
async function read(responses) {
  const all = [];
  for await (const { message, index, records } of responses) {
    all.push([message, index, records.length]);
  }
  return all;
}

const record = { service: "checkout", ts: 1_790_000_000_000n };

test("every call answers with its requests", async (t) => {
  for (const [name, echo] of await clients(t)) {
    const unary = await echo.unary({ message: "a", records: [record] });
    assert.deepEqual([unary.message, unary.index, unary.records.length], ["a", 0, 1], name);
    assert.equal(unary.records[0].ts, record.ts);

    const both = requests({ message: "a", records: [record] }, { message: "b", records: [record] });
    const collected = await echo.clientStream(both);
    assert.deepEqual([collected.message, collected.index, collected.records.length], ["ab", 2, 2]);

    // More than the server's buffer holds.
    const stream = await read(echo.serverStream({ message: "a", count: 1000, records: [record] }));
    assert.deepEqual(
      stream,
      Array.from({ length: 1000 }, (_, index) => ["a", index, 1]),
    );
    assert.deepEqual(await read(echo.serverStream({ message: "a" })), []);

    const answers = await read(echo.bidi(requests({ message: "a" }, { message: "b", count: 2 })));
    assert.deepEqual(answers, [
      ["a", 0, 0],
      ["b", 1, 0],
      ["b", 1, 0],
    ]);
  }
});

test("a call fails as a request asks", async (t) => {
  const failing = { message: "b", failCode: 9, failMessage: "no" };
  const failure = { code: 9, rawMessage: "no" };
  for (const [, echo] of await clients(t)) {
    await assert.rejects(echo.unary(failing), failure);
    await assert.rejects(echo.clientStream(requests({ message: "a" }, failing)), failure);
    const received = [];
    await assert.rejects(async () => {
      for await (const { message } of echo.serverStream({ ...failing, count: 2 })) {
        received.push(message);
      }
    }, failure);
    assert.deepEqual(received, ["b", "b"]);
    await assert.rejects(read(echo.bidi(requests({ message: "a" }, failing))), failure);
  }
});

test("the interop metadata comes back", async (t) => {
  for (const [, echo] of await clients(t)) {
    const { message } = await echo.unary({ message: "a" }, { headers: { "interop-suffix": "!" } });
    assert.equal(message, "a!");
    for (const call of [
      (options) => echo.unary({}, options),
      (options) => echo.clientStream(requests({}), options),
      (options) => read(echo.serverStream({ count: 1 }, options)),
      (options) => read(echo.bidi(requests({}), options)),
    ]) {
      let header;
      let trailer;
      await call({
        headers: { "interop-header": "value" },
        onHeader: (headers) => {
          header = headers.get("interop-header");
        },
        onTrailer: (trailers) => {
          trailer = trailers.get("interop-trailer");
        },
      });
      assert.deepEqual([header, trailer], ["value", "value"]);
    }
  }
});

test("a client may reset any number of streams", async (t) => {
  const { cert, key } = await certificate(t);
  const server = await serve({ cert, key });
  t.after(() => server.close());
  const options = { ca: cert, servername: "localhost" };
  const session = connect(`https://127.0.0.1:${server.ports.connect}`, options);
  t.after(() => session.destroy());
  let isLost = false;
  const lost = new Promise((resolve) => {
    const lose = () => {
      isLost = true;
      resolve();
    };
    session.on("error", lose).on("goaway", lose).on("close", lose);
  });
  const headers = {
    ":method": "POST",
    ":path": "/trevrpc.interop.v1.Echo/ServerStream",
    "content-type": "application/connect+proto",
  };
  // As connect-rust's client, which drops a response once it has read Connect's last message. By
  // default Node.js ends a connection after 1000 of them, and then 33 a second.
  for (let i = 0; i < 3000 && !isLost; i++) {
    const reset = new Promise((resolve) => {
      const stream = session.request(headers).resume().on("error", resolve).on("close", resolve);
      // Not before the request is on its way, which would take it back.
      setImmediate(() => stream.close(constants.NGHTTP2_CANCEL));
    });
    await Promise.race([reset, lost]);
  }
  if (!isLost) {
    // The server answers once it has read every reset.
    const answered = new Promise((resolve) => {
      session.ping(resolve);
    });
    await Promise.race([answered, lost]);
  }
  assert.equal(isLost, false);
});
