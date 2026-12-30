import { Cause, Effect, Stream } from "effect";
// What the clients and the server share: how errors and received messages become Effect values.
import { Code, TrevRpcError } from "trevrpc/client";

/** Returns a `TrevRpcError` as is, and wraps anything else in one with `Code.Unknown`. */
export function toTrevRpcError(error) {
  if (error instanceof TrevRpcError) {
    return error;
  }
  const message = error instanceof Error ? error.message : String(error);
  return new TrevRpcError(Code.Unknown, message, undefined, { cause: error });
}

/**
 * The stream of the messages that a call receives, a client's responses or a server's requests, in
 * which each chunk holds the messages that `recvAvailable()` returns together: those that arrived in
 * the same network reads. Pulling a chunk costs one promise turn however many messages it holds.
 * Ending the stream does not cancel the call.
 */
export function messageStream(call) {
  return receiveStream(() => call.recvAvailable());
}

/**
 * Like messageStream(), but of `{ message, timing }`, as `recvTimed()` of a client's call returns
 * them, one in each chunk.
 */
export function timedMessageStream(call) {
  return receiveStream(async () => {
    const next = await call.recvTimed();
    return next === undefined ? undefined : [next];
  });
}

/** The stream of the chunks that the promises of `receive` resolve with, until one has none. */
function receiveStream(receive) {
  const pull = Effect.tryPromise({ try: receive, catch: toTrevRpcError }).pipe(
    Effect.flatMap((chunk) => (chunk === undefined ? Cause.done() : Effect.succeed(chunk))),
  );
  return Stream.fromPull(Effect.succeed(pull));
}
