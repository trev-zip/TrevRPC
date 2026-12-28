// How a channel races its two transports.
import assert from "node:assert/strict";
import test from "node:test";

import { dialRace } from "../src/race.js";
import { Code, TrevRpcError } from "../src/status.js";

/**
 * A candidate whose dial settles once `settle` is called: with a session, or failing. `dialed`
 * settles once it is dialed.
 */
function candidate(transport) {
  let settle;
  const { promise: dialed, resolve: onDial } = Promise.withResolvers();
  const dialing = new Promise((resolve, reject) => {
    settle = (error) => (error === undefined ? resolve({ transport }) : reject(error));
  });
  return {
    transport,
    dialed,
    settle,
    dial() {
      onDial();
      return dialing;
    },
  };
}

const turn = () => new Promise((resolve) => setImmediate(resolve));

test("a race fails once both transports did, whichever failed last", async () => {
  for (const primaryLast of [true, false]) {
    const primary = candidate("quic");
    const fallback = candidate("qmux");
    const race = dialRace(primary, fallback, { delayMs: 0 });
    await fallback.dialed;
    const [first, last] = primaryLast ? [fallback, primary] : [primary, fallback];
    first.settle(new Error(`${first.transport} failed`));
    await turn();
    last.settle(new Error(`${last.transport} failed`));
    await assert.rejects(
      race,
      (error) =>
        error instanceof TrevRpcError &&
        error.code === Code.Unavailable &&
        /quic failed/.test(error.message) &&
        /qmux failed/.test(error.message),
    );
  }
});

test("a race starts the fallback at once when the primary fails, and the first to connect wins", async () => {
  const primary = candidate("quic");
  const fallback = candidate("qmux");
  const race = dialRace(primary, fallback, { delayMs: 60_000 });
  let isDialed = false;
  void fallback.dialed.then(() => (isDialed = true));
  primary.settle(new Error("UDP blocked"));
  await turn();
  assert.ok(isDialed, "the fallback started at once, long before its delay");
  fallback.settle();
  const { transport } = await race;
  assert.equal(transport, "qmux");
});
