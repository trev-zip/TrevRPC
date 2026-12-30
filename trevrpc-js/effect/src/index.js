import { Effect, Stream } from "effect";
import { Code, TrevRpcError, createClient, methodDelivery } from "trevrpc/client";

import { messageStream, timedMessageStream, toTrevRpcError } from "./convert.js";
import { DefaultMaxWaitingRequests, endOf, uploadAhead } from "./delivery.js";

export { toTrevRpcError } from "./convert.js";
export { requestWithOptions, supersedeRequests } from "./delivery.js";

/**
 * Creates a client for `service`, a service descriptor of protobuf-es, whose calls
 * are Effect values: unary calls return an `Effect`, server-streaming calls a `Stream`, and
 * client-streaming and bidirectional calls take their requests as a `Stream`. Interrupting the
 * effect or stream cancels the call. `transport` and `options` are those of `createClient`.
 */
export function createEffectClient(service, transport, options) {
  return lift(service, createClient(service, transport, options), {
    sendOf: () => upload,
    receive: messageStream,
  });
}

/**
 * Creates a client like `createEffectClient`'s, except that its request streams can also yield what
 * `requestWithOptions` and `supersedeRequests` make, and that with the `messageTiming` option its
 * response streams yield `{ message, timing }`. Calls whose requests are not reliable pull them while
 * up to `maxWaitingRequests` of those before wait to be sent, which a supersede has to overtake.
 */
export function createEffectDeliveryClient(service, transport, options = {}) {
  const { maxWaitingRequests = DefaultMaxWaitingRequests, ...clientOptions } = options;
  const isCount = Number.isInteger(maxWaitingRequests) || maxWaitingRequests === Infinity;
  if (!isCount || maxWaitingRequests < 1) {
    throw new TrevRpcError(
      Code.InvalidArgument,
      "maxWaitingRequests must be a positive integer or Infinity",
    );
  }
  return lift(service, createClient(service, transport, clientOptions), {
    sendOf: (method) => {
      // Nothing supersedes reliable requests, so reading ahead would only hold more of them.
      const isReliable = methodDelivery(method).requests === "reliable";
      const limit = isReliable ? 1 : maxWaitingRequests;
      return (stream, requests) => uploadAhead(stream, requests, limit);
    },
    receive: clientOptions.messageTiming ? timedMessageStream : messageStream,
  });
}

/**
 * The calls of `client`, a plain client of `service`, as Effect values: `sendOf(method)` returns the
 * function `(stream, requests)` of the effect that uploads the request stream of the method's calls,
 * and `receive(stream)` is the stream of a call's responses.
 */
function lift(service, client, { sendOf, receive }) {
  const result = {};
  for (const method of service.methods) {
    const { localName, methodKind } = method;
    result[localName] = Lifts[methodKind](client[localName], sendOf(method), receive);
  }
  return result;
}

/** How each protobuf-es method kind's calls become Effect values. */
const Lifts = Object.freeze({
  __proto__: null,
  unary: liftUnary,
  server_streaming: liftServerStreaming,
  client_streaming: liftClientStreaming,
  bidi_streaming: liftBidirectionalStreaming,
});

function liftUnary(call) {
  return (request, options) =>
    Effect.tryPromise({
      try: (signal) => call(request, withSignal(options, signal)),
      catch: toTrevRpcError,
    });
}

function liftServerStreaming(call, _send, receive) {
  return (request, options) =>
    Stream.unwrap(
      Effect.gen(function* () {
        const signal = yield* abortOnClose;
        const responses = yield* open(() => call(request, withSignal(options, signal)));
        return receive(responses);
      }),
    );
}

function liftClientStreaming(call, send) {
  return (requests, options) =>
    Effect.scoped(
      Effect.gen(function* () {
        const signal = yield* abortOnClose;
        const stream = yield* open(() => call(withSignal(options, signal)));
        // The server may answer before the upload is done; its status ends the upload, and
        // closeAndRecv() reports the outcome.
        yield* Effect.raceFirst(send(stream, requests), settled(stream.status));
        return yield* Effect.tryPromise({
          try: () => stream.closeAndRecv(),
          catch: toTrevRpcError,
        });
      }),
    );
}

function liftBidirectionalStreaming(call, send, receive) {
  return (requests, options) =>
    Stream.unwrap(
      Effect.gen(function* () {
        const signal = yield* abortOnClose;
        const stream = yield* open(() => call(withSignal(options, signal)));
        const sending = send(stream, requests).pipe(
          // closeSend() resolves when the server already ended the call; any other failure is
          // the response's to report.
          Effect.andThen(Effect.promise(() => stream.closeSend().catch(ignore))),
        );
        // The responses decide when the stream ends: their end stops an unfinished upload,
        // while a failed request stream fails the whole stream.
        return Stream.merge(receive(stream), Stream.drain(Stream.fromEffect(sending)), {
          haltStrategy: "left",
        });
      }),
    );
}

/**
 * A signal that aborts when the scope closes, cancelling a call that has not finished: on
 * interruption, on failure, and after the call ended, when aborting has no effect.
 */
const abortOnClose = Effect.map(
  Effect.acquireRelease(
    Effect.sync(() => new AbortController()),
    (controller) => Effect.sync(() => controller.abort()),
  ),
  (controller) => controller.signal,
);

/** Starts a call, whose promise settles once the call is open. */
function open(start) {
  return Effect.tryPromise({ try: start, catch: toTrevRpcError });
}

/** The call options with `signal` added to the caller's own, either of which cancels the call. */
function withSignal(options, signal) {
  const own = options?.signal;
  return { ...options, signal: own ? AbortSignal.any([own, signal]) : signal };
}

/**
 * Sends each request of `requests`, waiting for the transport to accept it. Stops without an error
 * at the first send rejected because the call ended; the call reports its outcome. A send rejected
 * while the call goes on, for a request that does not encode or that the client's validator
 * rejects, fails with its error, as a failing request stream does with its own; the caller's scope
 * then cancels the call.
 */
function upload(stream, requests) {
  const hasEnded = endOf(stream);
  return Stream.runForEachWhile(requests, (request) =>
    Effect.tryPromise({
      try: () =>
        stream.send(request).then(accepted, (error) => {
          if (hasEnded()) {
            return false;
          }
          throw error;
        }),
      catch: toTrevRpcError,
    }),
  );
}

/** Succeeds once `promise` settles, whatever its outcome. */
function settled(promise) {
  return Effect.promise(() => promise.then(ignore, ignore));
}

const accepted = () => true;
const ignore = () => {};
