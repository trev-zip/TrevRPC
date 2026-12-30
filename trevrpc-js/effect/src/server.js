import { Cause, Context, Effect, Exit, Fiber, Layer, Option, Stream } from "effect";
// `@trevrpc/effect/server`: the server of trevrpc/server as a Layer, whose handlers are effects and
// streams. An entry point of its own, because browsers can use the clients but not the server.
import { Code, TrevRpcError } from "trevrpc/client";
import { createServer } from "trevrpc/server";

import { messageStream, toTrevRpcError } from "./convert.js";

/** The `shutdownTimeoutMs` of a server that sets none, which is that of trevrpc-rust. */
const DefaultShutdownTimeoutMs = 30_000;
/**
 * How long `onError` has at least for what it is told as the server closes, such as that handlers
 * outlived the shutdown timeout, which leaves no time of that.
 */
const ReportGraceMs = 1_000;
/** The longest that a timer of JavaScript can wait. */
const MaxTimerMs = 2 ** 31 - 1;

/** The server that `serverLayer` runs: `{ server, address }`. */
export class TrevRpcServer extends Context.Service()("@trevrpc/effect/TrevRpcServer") {}

/**
 * A service for `serverLayer`: `descriptor`, a service descriptor of protobuf-es, with its
 * `handlers`, by the `localName` of their methods, and the `options` of `Server.addService`.
 */
export function service(descriptor, handlers, options) {
  return { descriptor, handlers, options };
}

/**
 * A layer that serves `services` until its scope closes. The other options are those of
 * `createServer`, with `listen` for those of `Server.listen` and an `onError` that is an effect.
 */
export function serverLayer({ services, listen, onError = logCause, ...options }) {
  return Layer.effect(
    TrevRpcServer,
    Effect.gen(function* () {
      const calls = new Calls(yield* Effect.context(), onError);
      const server = yield* Effect.acquireRelease(
        Effect.try({
          try: () => makeServer(services, calls, options),
          catch: toTrevRpcError,
        }),
        (made) => release(made, calls, options.shutdownTimeoutMs),
      );
      const address = yield* Effect.tryPromise({
        try: () => server.listen(listen),
        catch: toTrevRpcError,
      });
      server.closed.catch((error) => calls.report(Cause.die(error)));
      return { server, address };
    }),
  );
}

/**
 * Closes the server, which interrupts the handlers and waits for them, and then waits for what
 * `onError` does, for `timeoutMs` in all, but for that at least `ReportGraceMs`.
 */
function release(server, calls, timeoutMs = DefaultShutdownTimeoutMs) {
  return Effect.gen(function* () {
    const deadline = performance.now() + (timeoutMs === 0 ? Infinity : timeoutMs);
    // It rejects if the server had failed, which was reported then.
    yield* Effect.promise(() => server.close().catch(() => {}));
    const left = yield* Effect.promise(() =>
      calls.reported(Math.max(deadline, performance.now() + ReportGraceMs)),
    );
    if (left > 0) {
      yield* Effect.logWarning("the server closed while onError still ran");
    }
  });
}

function logCause(cause, context) {
  const log = Effect.logError(cause);
  return context === undefined ? log : Effect.annotateLogs(log, "rpc.method", context.method);
}

function makeServer(services, calls, options) {
  const server = createServer({
    ...options,
    // What fails outside the handlers, whose failures `calls` reports: the authorizer, interceptors,
    // `fetch`, and responses that do not encode.
    onError: (error, context) => calls.report(Cause.die(error), context),
  });
  for (const { descriptor, handlers, options: serviceOptions } of services) {
    server.addService(descriptor, implementation(descriptor, handlers, calls), serviceOptions);
  }
  return server;
}

/** The handlers as `Server.addService` takes them, which refuses a descriptor that is none. */
function implementation(descriptor, handlers, calls) {
  const methods = {};
  for (const { localName, methodKind } of descriptor?.methods ?? []) {
    const handler = handlers[localName];
    // Not a function, it is refused too.
    methods[localName] =
      typeof handler === "function" ? Adapters[methodKind](handler.bind(handlers), calls) : handler;
  }
  return methods;
}

/** How the Effect handlers of each protobuf-es method kind become those of `trevrpc/server`. */
const Adapters = Object.freeze({
  __proto__: null,
  unary: (handler, calls) => (request, context) =>
    calls.respond(() => handler(request, context), context),
  server_streaming: (handler, calls) => (request, context) =>
    calls.respondEach(() => handler(request, context), context),
  client_streaming: (handler, calls) => (requests, context) =>
    calls.respond(() => handler(messageStream(requests), context), context),
  bidi_streaming: (handler, calls) => (requests, context) =>
    calls.respondEach(() => handler(messageStream(requests), context), context),
});

/** Runs the handlers of a server's calls with the services of its layer. */
class Calls {
  #services;
  #fork;
  #onError;
  /** Promises of the reports that `onError` still handles. */
  #reports = new Set();

  constructor(services, onError) {
    this.#services = services;
    this.#fork = Effect.runForkWith(services);
    this.#onError = onError;
  }

  /**
   * Runs the effect that `handle` returns, in a scope of its own, and returns a promise of its
   * response. The end of the call interrupts it.
   */
  respond(handle, context) {
    return new Promise((resolve, reject) => {
      const fiber = this.#fork(Effect.scoped(Effect.suspend(handle)), { signal: context.signal });
      fiber.addObserver((exit) => {
        if (Exit.isSuccess(exit)) {
          resolve(exit.value);
        } else {
          reject(this.#failure(exit.cause, context));
        }
      });
    });
  }

  /**
   * An iterable over the stream that `handle` returns, which runs in a scope of its own. The server
   * iterates once, and returns from it when the call ends early, which interrupts the stream.
   */
  respondEach(handle, context) {
    const responses = Stream.scoped(Stream.suspend(handle)).pipe(
      Stream.catchCause((cause) => Stream.fail(this.#failure(cause, context))),
    );
    return Stream.toAsyncIterableWith(responses, this.#services);
  }

  /** Has the application's `onError` see an error that a client is only told of as an internal one. */
  report(cause, context) {
    const fiber = this.#fork(
      Effect.suspend(() => this.#onError(cause, context)).pipe(
        Effect.catchCause((failure) => Effect.logError(failure)),
        Effect.scoped,
      ),
    );
    const report = Effect.runPromise(Fiber.await(fiber)).then(() => {
      this.#reports.delete(report);
    });
    this.#reports.add(report);
  }

  /**
   * Resolves once `onError` handled every report, or at `deadline`, a time of `performance.now()`.
   * Returns how many it still handles then.
   */
  async reported(deadline) {
    let timer;
    let isLate = false;
    const late = new Promise((resolve) => {
      if (deadline !== Infinity) {
        const wait = Math.max(0, deadline - performance.now());
        timer = setTimeout(resolve, Math.min(wait, MaxTimerMs));
      }
    }).then(() => {
      isLate = true;
    });
    while (this.#reports.size > 0 && !isLate) {
      await Promise.race([Promise.all(this.#reports), late]);
    }
    clearTimeout(timer);
    return this.#reports.size;
  }

  /**
   * The status that a handler's failure ends its call with, as the server fails calls with what
   * plain handlers throw: a `TrevRpcError` as it is, and anything else, which is reported, as an
   * internal error. Interruption by the end of the call is no failure, but a defect is one even then.
   */
  #failure(cause, context) {
    const status = Option.filter(
      Cause.findErrorOption(cause),
      (error) => error instanceof TrevRpcError && error.code !== Code.Ok,
    );
    const isExpected = Option.isSome(status) || context.signal.aborted;
    if (!isExpected || Cause.hasDies(cause)) {
      this.report(cause, context);
    }
    return Option.getOrElse(
      status,
      () =>
        new TrevRpcError(Code.Internal, "internal server error", undefined, {
          cause: Cause.squash(cause),
        }),
    );
  }
}
