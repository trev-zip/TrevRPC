// What the server adapter relies on of the iterators that Effect makes of streams. @trevrpc/server
// takes a handler for done, and may stop, once its iterator is done, failed, or returned.
import assert from "node:assert/strict";
import test from "node:test";

import { Context, Effect, Stream } from "effect";

import { deferred } from "../../test/support.js";

/** An iterator over `messages`, whose stream runs `finalizer` as it closes. */
function iterate(messages, finalizer) {
  const stream = Stream.unwrap(
    Effect.as(
      Effect.addFinalizer(() => finalizer),
      messages,
    ),
  );
  return Stream.toAsyncIterableWith(stream, Context.empty())[Symbol.asyncIterator]();
}

test("an iterator that is done has run its stream's finalizers", async () => {
  let isClosed = false;
  const iterator = iterate(
    Stream.make(1),
    Effect.sync(() => (isClosed = true)),
  );
  assert.deepEqual(await iterator.next(), { done: false, value: 1 });
  assert.equal(isClosed, false);
  assert.equal((await iterator.next()).done, true);
  assert.equal(isClosed, true);
});

test("an iterator that failed has run its stream's finalizers", async () => {
  let isClosed = false;
  const iterator = iterate(
    Stream.concat(Stream.make(1), Stream.fail(new Error("boom"))),
    Effect.andThen(
      Effect.sleep("10 millis"),
      Effect.sync(() => (isClosed = true)),
    ),
  );
  await iterator.next();
  await assert.rejects(iterator.next(), /boom/);
  assert.equal(isClosed, true);
});

test("every return waits for the stream's finalizers", async () => {
  const closing = deferred();
  const closed = deferred();
  const iterator = iterate(
    Stream.concat(Stream.make(1), Stream.never),
    Effect.sync(() => closing.resolve()).pipe(Effect.andThen(Effect.promise(() => closed.promise))),
  );
  await iterator.next();
  const pending = iterator.next();
  let settled = 0;
  const returns = [iterator.return(), iterator.return()].map((returned) =>
    returned.then(() => (settled += 1)),
  );
  await closing.promise;
  returns.push(iterator.return().then(() => (settled += 1)));
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(settled, 0);
  closed.resolve();
  await Promise.all(returns);
  assert.equal((await pending).done, true);
});
