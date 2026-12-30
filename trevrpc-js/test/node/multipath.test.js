// Backup paths of a channel's QUIC connections. Every address of 127.0.0.0/8 is local on Linux, so each
// stands for a network interface there; elsewhere there is only the first.
import assert from "node:assert/strict";
import test from "node:test";

import { Code, TrevRpcError, createChannel, createClient } from "../../src/node/index.js";
import { Echo, dial, relay, serve, until } from "./support.js";

const main = "127.0.0.1";
const backup = "127.0.0.2";
const other = "127.0.0.3";
const skip = process.platform !== "linux" && "it needs the addresses of Linux's loopback interface";
const failsWith = (code) => (error) => error instanceof TrevRpcError && error.code === code;

/** A channel with multipath to `served` through a relay, which drops what a network that fails would. */
async function connected(t, served, options = {}) {
  const network = await relay(t, served.port);
  const states = [];
  const channel = await dial(
    t,
    { ...served, url: network.url },
    {
      transports: ["quic"],
      multipath: true,
      onStateChange: ({ state }) => states.push(state),
      ...options,
    },
  );
  return { network, states, channel, client: createClient(Echo, channel) };
}

/** Settles once the server answered on the path from `address`. */
const opened = (network, address) =>
  until(() => network.answered.has(address), `an answer to ${address}`);

test("calls go on over a backup path when their network fails", { skip }, async (t) => {
  const { network, states, channel, client } = await connected(t, await serve(t));
  channel.setBackupAddresses([backup]);
  await opened(network, backup);

  const call = await client.bidi();
  for (let round = 0; round < 50; round += 1) {
    if (round === 10) {
      network.lost.add(main);
    }
    const message = String(round);
    await call.send({ message });
    assert.equal((await call.recv()).message, message);
  }
  await call.closeSend();
  assert.equal(await call.recv(), undefined);
  assert.equal((await client.unary({ message: "later" })).message, "later");
  assert.deepEqual(states, ["ready"], "it did not reconnect");
});

test("backup paths can change, and be set before the channel connects", { skip }, async (t) => {
  const served = await serve(t);
  const network = await relay(t, served.port);
  const channel = createChannel(network.url, {
    tls: served.tls,
    transports: ["quic"],
    multipath: true,
  });
  t.after(() => channel.close());
  channel.setBackupAddresses(new Set([backup]));
  await opened(network, backup);
  assert.ok(!network.answered.has(other));
  channel.setBackupAddresses([other]);
  await opened(network, other);
  channel.setBackupAddresses([]);
  assert.equal((await createClient(Echo, channel).unary({ message: "m" })).message, "m");
});

test("a channel that reconnects opens its backup paths again", { skip }, async (t) => {
  const first = await serve(t);
  const second = await serve(t);
  let lost = false;
  const { network, channel } = await connected(
    t,
    { ...first, tls: { rejectUnauthorized: false } },
    {
      onStateChange({ state }) {
        if (state === "reconnecting" && !lost) {
          lost = true;
          // What the next connection gets is counted from here.
          network.answered.clear();
        }
      },
    },
  );
  channel.setBackupAddresses([backup]);
  await opened(network, backup);

  network.port = second.port;
  await first.server.close();
  await until(() => lost, "the loss of the connection");
  await channel.waitUntilReady();
  await opened(network, backup);
});

test("an interface carries a backup path", { skip }, async (t) => {
  const { network, channel, client } = await connected(t, await serve(t));
  assert.equal(network.sent.size, 1);
  channel.setBackupInterfaces(["lo", "lo", "lo"]);
  // Through a socket of its own, whose port is another one.
  await until(() => network.sent.size === 2, "the path through the interface");
  assert.equal((await client.unary({ message: "m" })).message, "m");
  // One replaces the other.
  channel.setBackupAddresses([backup]);
  await opened(network, backup);
});

test("a server can refuse backup paths", { skip }, async (t) => {
  const { network, channel, client } = await connected(t, await serve(t, {}, { multipath: false }));
  channel.setBackupAddresses([backup]);
  for (let count = 0; count < 20; count += 1) {
    await client.unary({ message: "m" });
  }
  assert.deepEqual([...network.answered.keys()], [main]);
});

test("backup paths that cannot be are refused", async (t) => {
  const served = await serve(t);
  const channel = await dial(t, served, { transports: ["quic"], multipath: true });
  const invalid = failsWith(Code.InvalidArgument);
  for (const addresses of [
    ["nonsense"],
    [""],
    ["127.0.0.2:443"],
    ["0.0.0.0"],
    ["127.0.0.2", "127.0.0.3", "127.0.0.4"],
    [5],
  ]) {
    assert.throws(() => channel.setBackupAddresses(addresses), invalid, String(addresses));
  }
  if (process.platform !== "win32") {
    for (const names of [[""], ["a\0b"], ["a", "b", "c"]]) {
      assert.throws(() => channel.setBackupInterfaces(names), invalid, String(names));
    }
  }
  const needsOption = failsWith(Code.FailedPrecondition);
  for (const options of [{}, { transports: ["websocket"], multipath: true }]) {
    const without = createChannel("https://127.0.0.1:1", options);
    t.after(() => without.close());
    assert.throws(() => without.setBackupAddresses([backup]), needsOption);
    assert.throws(() => without.setBackupInterfaces(["lo"]), needsOption);
  }
});
