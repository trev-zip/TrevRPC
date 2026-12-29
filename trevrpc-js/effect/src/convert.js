// What the clients and the server share: how errors and received messages become Effect values.
import { Code, TrevRpcError } from "@trevrpc/client";
import { Cause, Effect, Stream } from "effect";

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
  const pull = Effect.tryPromise({
    try: () => call.recvAvailable(),
    catch: toTrevRpcError,
  }).pipe(Effect.flatMap((batch) => (batch === undefined ? Cause.done() : Effect.succeed(batch))));
  return Stream.fromPull(Effect.succeed(pull));
}
