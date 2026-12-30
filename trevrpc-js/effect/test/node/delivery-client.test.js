// The delivery client over QUIC on the loopback interface, with the client and the server of the
// addon of @trevrpc/native.
import assert from "node:assert/strict";
import test from "node:test";

import { Effect, Stream } from "effect";
import { connect, createClient } from "trevrpc/client";
import { createServer } from "trevrpc/server";

import { deferred } from "../../../test/support.js";
import { Track } from "../../build/test/gen/track_pb.js";
import {
  createEffectDeliveryClient,
  requestWithOptions,
  supersedeRequests,
} from "../../src/index.js";

/** Several times as many messages as a client has on its way and a server reads ahead. */
const Many = 800;
const padding = "x".repeat(16 * 1024);

/** A large message, with options. */
const frame = (name, options) => requestWithOptions({ name: `${name} ${padding}` }, options);

/**
 * Has a delivery client with `options` send `requests` once the call has message streams, to a server
 * that takes none of them until the call pulled the last. Returns the names of the messages that the
 * server received, and the responses, one for each. `connected` runs with the channel first.
 */
async function follow(t, requests, options, connected = async () => {}) {
  const pulled = deferred();
  const received = [];
  const server = createServer({ developmentCertificate: true });
  server.addService(Track, {
    async *follow(messages, context) {
      // Headers that hold nothing would only go out with the first response.
      context.setResponseHeader("ready", "1");
      context.sendHeaders();
      await pulled.promise;
      for await (const { name } of messages) {
        received.push(name.slice(0, name.indexOf(" ")));
        yield { name: received.at(-1) };
      }
    },
  });
  const { port } = await server.listen({ host: "127.0.0.1" });
  t.after(() => server.close());
  const channel = await connect(`https://127.0.0.1:${port}`, {
    tls: { ca: server.developmentCertificate.pem, serverName: "localhost" },
  });
  t.after(() => channel.close());
  await connected(channel);
  const track = createEffectDeliveryClient(Track, channel, options);

  const accepted = deferred();
  const all = Stream.drain(Stream.fromEffect(Effect.promise(() => accepted.promise))).pipe(
    Stream.concat(requests),
    Stream.concat(Stream.drain(Stream.fromEffect(Effect.sync(() => pulled.resolve())))),
  );
  const responses = await Effect.runPromise(
    Stream.runCollect(track.follow(all, { onResponseHeaders: () => accepted.resolve() })),
  );
  return { received, responses };
}

for (const [filter, supersede] of Object.entries({
  "by group": supersedeRequests({ beforeGroup: 2 }),
  "by layer": supersedeRequests({ fromLayer: 1 }),
  "of every message": supersedeRequests(),
})) {
  test(`a supersede ${filter} reaches the messages that wait to be sent`, async (t) => {
    const requests = Stream.range(1, Many).pipe(
      Stream.map((index) => frame(`old${index}`, { group: 1, layer: 1 })),
      Stream.concat(Stream.make(supersede, frame("new", { group: 2 }))),
    );
    const { received, responses } = await follow(t, requests, {
      messageTiming: true,
      maxWaitingRequests: 1_000,
    });
    assert.ok(received.includes("new"), `received ${received.join(", ")}`);
    assert.ok(received.length < Many / 2, `received ${received.length} messages`);
    assert.deepEqual(new Set(responses.map(({ message }) => message.name)), new Set(received));
    for (const { timing } of responses) {
      assert.ok(timing.lastByteAt >= timing.firstByteAt && timing.wireSize > 0);
    }
  });
}

test("superseded messages do not count towards maxWaitingRequests", async (t) => {
  // Another call of the connection takes all the room that the server gives for messages that it
  // does not read, so that none of these gets through until that call is closed.
  let other;
  const blocked = Stream.fromEffect(
    Effect.sync(() => {
      for (let index = 0; index < Many; index += 1) {
        other.send({ name: `other ${padding}` }).catch(() => {});
      }
    }),
  );
  // A few more messages that no supersede drops than the call takes at once, so that the ones after
  // them have to wait, and then many more that are superseded than may wait.
  const kept = Stream.range(1, 65).pipe(Stream.map((index) => ({ name: `kept${index} ` })));
  const superseded = Stream.range(1, Many).pipe(
    Stream.flatMap((index) =>
      Stream.make(
        supersedeRequests({ fromLayer: 1 }),
        requestWithOptions({ name: `${index} ` }, { layer: 1 }),
      ),
    ),
  );
  const requests = Stream.drain(blocked).pipe(
    Stream.concat(kept),
    Stream.concat(superseded),
    Stream.concat(Stream.drain(Stream.fromEffect(Effect.promise(() => other.close())))),
  );
  const { received } = await follow(t, requests, { maxWaitingRequests: 64 }, async (channel) => {
    other = await createClient(Track, channel).follow();
    assert.equal((await other.headers).ready.byteLength, 1);
  });
  assert.ok(received.includes("kept65"), `received ${received.join(", ")}`);
  assert.ok(received.includes(String(Many)), `received ${received.join(", ")}`);
});
