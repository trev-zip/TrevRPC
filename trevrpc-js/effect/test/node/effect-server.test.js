// The server layer with the Effect client, over QUIC on the loopback interface. These need the addon
// of @trevrpc/native, unlike the tests of the client.
import assert from "node:assert/strict";
import test from "node:test";

import { Code, TrevRpcError, connect, createClient } from "@trevrpc/client";
import { Server } from "@trevrpc/server";
import {
  Cause,
  Context,
  Deferred,
  Effect,
  Exit,
  Fiber,
  Layer,
  Logger,
  Scope,
  Stream,
} from "effect";

import { Echo } from "../../build/test/gen/echo_pb.js";
import { createEffectClient } from "../../src/index.js";
import { TrevRpcServer, serverLayer, service } from "../../src/server.js";

/** Runs a test's effect in a scope that closes at its end. */
const run = (effect) => Effect.runPromise(Effect.scoped(effect));

/**
 * Builds a server of Echo with `handlers` in `scope`, that of the test by default, and connects to
 * it. Returns clients of both kinds, and `errors`, the causes and contexts that `onError` gets.
 */
const serve = (handlers, { scope, serviceOptions, layer = (live) => live, ...options } = {}) =>
  Effect.gen(function* () {
    const errors = [];
    const live = serverLayer({
      developmentCertificate: true,
      listen: { host: "127.0.0.1" },
      services: [service(Echo, handlers, serviceOptions)],
      onError: (cause, context) => Effect.sync(() => errors.push({ cause, context })),
      ...options,
    });
    const services = yield* Layer.buildWithScope(layer(live), scope ?? (yield* Effect.scope));
    const { server, address } = Context.get(services, TrevRpcServer);
    const channel = yield* Effect.acquireRelease(
      Effect.promise(() =>
        connect(`https://127.0.0.1:${address.port}`, {
          tls: { ca: server.developmentCertificate.pem, serverName: "localhost" },
        }),
      ),
      (connected) => Effect.sync(() => connected.close()),
    );
    return {
      errors,
      server,
      address,
      echo: createEffectClient(Echo, channel),
      plain: createClient(Echo, channel),
    };
  });

/** The TrevRpcError that `effect` fails with, which has to have `code`. */
const failsWith = (effect, code, message) =>
  Effect.map(Effect.flip(effect), (error) => {
    assert.ok(error instanceof TrevRpcError, String(error));
    assert.equal(error.code, code, error.message);
    if (message !== undefined) {
      assert.equal(error.statusMessage, message);
    }
    return error;
  });

const collect = (stream) =>
  Effect.map(Stream.runCollect(stream), (messages) => messages.map(({ message }) => message));

/** Requests with `messages`, and none after them until the call ends. */
const thenIdle = (...messages) =>
  Stream.concat(Stream.fromIterable(messages.map((message) => ({ message }))), Stream.never);

/** Fails if `effect` takes more than 30 seconds, which only a stuck one does. */
const soon = (effect) => Effect.timeout(effect, "30 seconds");

/** An effect that says that it started, waits forever, and says that it was interrupted. */
const interruptible = (started, interrupted) =>
  Deferred.succeed(started, undefined).pipe(
    Effect.andThen(Effect.never),
    Effect.onInterrupt(() => Deferred.succeed(interrupted, undefined)),
  );

test("every kind of call works", () =>
  run(
    Effect.gen(function* () {
      const { echo, errors } = yield* serve({
        unary: ({ message }) => Effect.succeed({ message: `${message}!` }),
        serverStream: ({ message }) =>
          Stream.range(0, 999).pipe(Stream.map((index) => ({ message: `${message}${index}` }))),
        clientStream: (requests) =>
          Effect.map(collect(requests), (messages) => ({ message: messages.join("") })),
        bidi: Stream.map(({ message }) => ({ message: message.toUpperCase() })),
      });
      const requests = Stream.make({ message: "a" }, { message: "b" });

      assert.equal((yield* echo.unary({ message: "hi" })).message, "hi!");
      assert.deepEqual(
        yield* collect(echo.serverStream({ message: "m" })),
        Array.from({ length: 1000 }, (_, index) => `m${index}`),
      );
      assert.equal((yield* echo.clientStream(requests)).message, "ab");
      assert.deepEqual(yield* collect(echo.bidi(requests)), ["A", "B"]);
      assert.deepEqual(errors, []);
    }),
  ));

test("a bidirectional handler answers each request as it arrives", () =>
  run(
    Effect.gen(function* () {
      const { plain } = yield* serve({ bidi: (requests) => requests });
      const call = yield* Effect.promise(() => plain.bidi());
      for (const message of ["1", "2", "3"]) {
        yield* Effect.promise(() => call.send({ message }));
        assert.equal((yield* soon(Effect.promise(() => call.recv()))).message, message);
      }
      yield* Effect.promise(() => call.close());
    }),
  ));

test("a method without a handler is unimplemented", () =>
  run(
    Effect.gen(function* () {
      const { echo } = yield* serve({ unary: () => Effect.succeed({}) });
      yield* failsWith(Stream.runDrain(echo.bidi(Stream.empty)), Code.Unimplemented);
    }),
  ));

test("handlers are methods of the object they are in, and get the call's context", () =>
  run(
    Effect.gen(function* () {
      const { plain } = yield* serve({
        greeting: "hello",
        unary(_request, context) {
          return Effect.sync(() => {
            context.setResponseHeader("method", context.name);
            return { message: this.greeting };
          });
        },
      });
      let headers;
      const response = yield* Effect.promise(() =>
        plain.unary({}, { onResponseHeaders: (received) => (headers = received) }),
      );
      assert.equal(response.message, "hello");
      assert.equal(new TextDecoder().decode(headers.method), "Unary");
    }),
  ));

test("a TrevRpcError fails the call with its status, after the responses before it", () =>
  run(
    Effect.gen(function* () {
      const missing = new TrevRpcError(Code.NotFound, "missing", {
        reason: new TextEncoder().encode("gone"),
      });
      const { echo, errors } = yield* serve({
        unary: () => Effect.fail(missing),
        clientStream: () => Effect.fail(missing),
        serverStream: () => Stream.concat(Stream.make({ message: "a" }), Stream.fail(missing)),
      });
      const error = yield* failsWith(echo.unary({}), Code.NotFound, "missing");
      assert.equal(new TextDecoder().decode(error.metadata.reason), "gone");
      yield* failsWith(echo.clientStream(Stream.empty), Code.NotFound, "missing");

      const received = [];
      yield* failsWith(
        Stream.runForEach(echo.serverStream({}), ({ message }) =>
          Effect.sync(() => received.push(message)),
        ),
        Code.NotFound,
        "missing",
      );
      assert.deepEqual(received, ["a"]);
      assert.deepEqual(errors, []);
    }),
  ));

test("other failures are internal errors, and onError gets their cause", () =>
  run(
    Effect.gen(function* () {
      const boom = new Error("secret");
      const { echo, errors } = yield* serve({
        unary: ({ message }) => {
          switch (message) {
            case "die":
              return Effect.die(boom);
            case "throw":
              throw boom;
            case "interrupt":
              return Effect.interrupt;
            case "ok":
              // A status that no call can fail with.
              return Effect.fail(new TrevRpcError(Code.Ok, "fine"));
            default:
              // What the types rule out.
              return Effect.fail(boom);
          }
        },
        serverStream: () => Stream.die(boom),
        bidi: () => {
          throw boom;
        },
      });
      const internal = (effect) => failsWith(effect, Code.Internal, "internal server error");
      for (const message of ["die", "throw", "interrupt", "ok", "fail"]) {
        yield* internal(echo.unary({ message }));
      }
      yield* internal(Stream.runDrain(echo.serverStream({})));
      yield* internal(Stream.runDrain(echo.bidi(Stream.empty)));

      assert.deepEqual(
        errors.map(({ context }) => context.name),
        ["Unary", "Unary", "Unary", "Unary", "Unary", "ServerStream", "Bidi"],
      );
      const causes = errors.map(({ cause }) => cause);
      assert.ok(Cause.hasInterruptsOnly(causes[2]));
      assert.equal(Cause.squash(causes[3]).code, Code.Ok);
      for (const index of [0, 1, 4, 5, 6]) {
        assert.equal(Cause.squash(causes[index]), boom);
      }
    }),
  ));

test("a finalizer that dies is reported, of a cancelled call too", () =>
  run(
    Effect.gen(function* () {
      const boom = new Error("finalizer");
      const started = yield* Deferred.make();
      const reported = yield* Deferred.make();
      const { echo } = yield* serve(
        {
          unary: () =>
            Deferred.succeed(started, undefined).pipe(
              Effect.andThen(Effect.never),
              Effect.ensuring(Effect.die(boom)),
            ),
        },
        { onError: (cause) => Deferred.succeed(reported, cause) },
      );
      const fiber = yield* Effect.forkChild(echo.unary({}));
      yield* soon(Deferred.await(started));
      yield* Fiber.interrupt(fiber);
      assert.equal(Cause.squash(yield* soon(Deferred.await(reported))), boom);
    }),
  ));

test("errors outside the handlers reach onError as defects", () =>
  run(
    Effect.gen(function* () {
      const boom = new Error("interceptor");
      const unreadable = {
        get message() {
          throw new Error("unreadable");
        },
      };
      const { echo, errors } = yield* serve(
        // A response that does not encode.
        {
          unary: () => Effect.succeed(unreadable),
          serverStream: () => Stream.empty,
        },
        {
          interceptors: [
            ({ name }) => {
              if (name === "ServerStream") {
                throw boom;
              }
            },
          ],
        },
      );
      yield* failsWith(echo.unary({}), Code.Internal);
      yield* failsWith(Stream.runDrain(echo.serverStream({})), Code.Internal);
      assert.equal(errors.length, 2);
      assert.ok(Cause.squash(errors[0].cause) instanceof TypeError);
      assert.equal(Cause.squash(errors[1].cause), boom);
      assert.equal(errors[1].context.name, "ServerStream");
    }),
  ));

test("causes are logged by default, with the method", () =>
  run(
    Effect.gen(function* () {
      const logged = [];
      const logger = Logger.layer([
        Logger.make(({ cause, message, fiber }) => logged.push({ cause, message, fiber })),
      ]);
      const boom = new Error("boom");
      const { echo } = yield* serve(
        { unary: () => Effect.die(boom) },
        { onError: undefined, layer: Layer.provide(logger) },
      );
      yield* failsWith(echo.unary({}), Code.Internal);
      assert.equal(logged.length, 1);
      assert.equal(Cause.squash(logged[0].cause), boom);
    }),
  ));

test("handlers get the services of the layer, and each call a scope of its own", () =>
  run(
    Effect.gen(function* () {
      class Prefix extends Context.Service()("Prefix") {}
      const events = [];
      const resource = (name) =>
        Effect.acquireRelease(
          Effect.sync(() => events.push(`acquire ${name}`)),
          () => Effect.sync(() => events.push(`release ${name}`)),
        );
      const { echo } = yield* serve(
        {
          unary: ({ message }) =>
            Effect.gen(function* () {
              yield* resource("unary");
              return { message: (yield* Prefix) + message };
            }),
          serverStream: ({ message }) =>
            Stream.fromEffect(
              Effect.gen(function* () {
                yield* resource("stream");
                return { message: (yield* Prefix) + message };
              }),
            ),
        },
        { layer: Layer.provide(Layer.succeed(Prefix, "> ")) },
      );
      assert.equal((yield* echo.unary({ message: "a" })).message, "> a");
      assert.deepEqual(events.splice(0), ["acquire unary", "release unary"]);
      assert.deepEqual(yield* collect(echo.serverStream({ message: "b" })), ["> b"]);
      assert.deepEqual(events, ["acquire stream", "release stream"]);
    }),
  ));

for (const [kind, call] of Object.entries({
  unary: (echo) => echo.unary({}),
  clientStream: (echo) => echo.clientStream(thenIdle("a")),
  serverStream: (echo) => Stream.runDrain(echo.serverStream({})),
  bidi: (echo) => Stream.runDrain(echo.bidi(thenIdle("a"))),
})) {
  test(`cancelling a call interrupts its handler: ${kind}`, () =>
    run(
      Effect.gen(function* () {
        const started = yield* Deferred.make();
        const interrupted = yield* Deferred.make();
        const waiting = interruptible(started, interrupted);
        const { echo, errors } = yield* serve({
          unary: () => waiting,
          // Waits for a request rather than for nothing.
          clientStream: (requests) =>
            Stream.runForEach(requests, () => Deferred.succeed(started, undefined)).pipe(
              Effect.as({}),
              Effect.onInterrupt(() => Deferred.succeed(interrupted, undefined)),
            ),
          serverStream: () => Stream.fromEffect(waiting),
          bidi: () => Stream.concat(Stream.make({ message: "a" }), Stream.fromEffect(waiting)),
        });
        const fiber = yield* Effect.forkChild(call(echo));
        yield* soon(Deferred.await(started));
        yield* Fiber.interrupt(fiber);
        yield* soon(Deferred.await(interrupted));
        assert.deepEqual(errors, []);
      }),
    ));
}

test("a deadline interrupts the handler", () =>
  run(
    Effect.gen(function* () {
      const started = yield* Deferred.make();
      const interrupted = yield* Deferred.make();
      const { echo, errors } = yield* serve({ unary: () => interruptible(started, interrupted) });
      yield* failsWith(echo.unary({}, { timeoutMs: 500 }), Code.DeadlineExceeded);
      yield* soon(Deferred.await(interrupted));
      assert.deepEqual(errors, []);
    }),
  ));

test("a slow client holds a stream of responses up", () =>
  run(
    Effect.gen(function* () {
      let produced = 0;
      const message = "x".repeat(64 * 1024);
      const { plain } = yield* serve({
        serverStream: () =>
          Stream.fromEffectRepeat(
            Effect.sync(() => {
              produced += 1;
              return { message };
            }),
          ),
      });
      const call = yield* Effect.promise(() => plain.serverStream({}));
      yield* Effect.promise(() => call.recvAvailable());
      let before;
      do {
        before = produced;
        yield* Effect.sleep("200 millis");
      } while (produced > before && produced < 10_000);
      assert.ok(produced < 10_000, `${produced} responses for a client that reads none`);
      yield* Effect.promise(() => call.close());
    }),
  ));

test("message options set in a final tap apply to its message", () =>
  run(
    Effect.gen(function* () {
      const sent = [];
      const { echo } = yield* serve(
        {
          serverStream: (_request, context) =>
            Stream.make(1, 2, 3).pipe(
              Stream.map((urgency) => ({ message: String(urgency) })),
              Stream.tap(({ message }) =>
                Effect.sync(() => context.setMessageOptions({ urgency: Number(message) })),
              ),
            ),
        },
        {
          interceptors: [
            // Sees the options that the server reads as it sends each response.
            (context) => {
              const prototype = Object.getPrototypeOf(context);
              Object.defineProperty(context, "messageOptions", {
                get() {
                  const options = Reflect.get(prototype, "messageOptions", context);
                  sent.push(options.urgency);
                  return options;
                },
              });
            },
          ],
        },
      );
      assert.deepEqual(yield* collect(echo.serverStream({})), ["1", "2", "3"]);
      assert.deepEqual(sent, [1, 2, 3]);
    }),
  ));

// One kind of call at a time, so that waiting for one cannot hide not waiting for the other.
for (const [kind, call] of Object.entries({
  unary: (echo) => echo.unary({}),
  bidi: (echo) => Stream.runDrain(echo.bidi(Stream.never)),
})) {
  test(`releasing the layer waits for handlers before it releases their services: ${kind}`, () =>
    run(
      Effect.gen(function* () {
        class Database extends Context.Service()("Database") {}
        const events = [];
        const started = yield* Deferred.make();
        const database = Layer.effect(
          Database,
          Effect.acquireRelease(Effect.succeed({}), () =>
            Effect.sync(() => events.push("database released")),
          ),
        );
        const busy = Effect.gen(function* () {
          yield* Database;
          yield* Effect.addFinalizer(() =>
            Effect.andThen(
              Effect.sleep("100 millis"),
              Effect.sync(() => events.push("handler cleaned up")),
            ),
          );
          yield* Deferred.succeed(started, undefined);
          return yield* Effect.never;
        });
        const scope = yield* Scope.make();
        const { echo } = yield* serve(
          { unary: () => busy, bidi: () => Stream.fromEffect(busy) },
          { scope, layer: Layer.provide(database) },
        );
        const fiber = yield* Effect.forkChild(Effect.flip(call(echo)));
        yield* soon(Deferred.await(started));
        yield* soon(Scope.close(scope, Exit.void));
        assert.deepEqual(events, ["handler cleaned up", "database released"]);
        yield* soon(Fiber.join(fiber));
      }),
    ));

  test(`releasing the layer gives up on a handler that never cleans up: ${kind}`, () =>
    run(
      Effect.gen(function* () {
        const started = yield* Deferred.make();
        const stuck = Deferred.succeed(started, undefined).pipe(
          Effect.andThen(Effect.never),
          Effect.ensuring(Effect.never),
        );
        const scope = yield* Scope.make();
        const { echo, errors } = yield* serve(
          { unary: () => stuck, bidi: () => Stream.fromEffect(stuck) },
          { scope, shutdownTimeoutMs: 200 },
        );
        const fiber = yield* Effect.forkChild(Effect.flip(call(echo)));
        yield* soon(Deferred.await(started));
        yield* soon(Scope.close(scope, Exit.void));
        assert.equal(errors.length, 1);
        assert.match(
          Cause.squash(errors[0].cause).message,
          /after 200 ms .* handlers that still ran: 1$/,
        );
        assert.equal(errors[0].context, undefined);
        yield* soon(Fiber.join(fiber));
      }),
    ));
}

test("releasing the layer waits for onError", () =>
  run(
    Effect.gen(function* () {
      const reporting = yield* Deferred.make();
      let isReported = false;
      const scope = yield* Scope.make();
      const { echo } = yield* serve(
        { unary: () => Effect.die(new Error("boom")) },
        {
          scope,
          onError: () =>
            Deferred.succeed(reporting, undefined).pipe(
              Effect.andThen(Effect.sleep("100 millis")),
              Effect.andThen(Effect.sync(() => (isReported = true))),
            ),
        },
      );
      yield* failsWith(echo.unary({}), Code.Internal);
      yield* soon(Deferred.await(reporting));
      yield* soon(Scope.close(scope, Exit.void));
      assert.ok(isReported);
    }),
  ));

test("releasing the layer lets onError handle the report of a stuck handler", () =>
  run(
    Effect.gen(function* () {
      const started = yield* Deferred.make();
      let isReported = false;
      const scope = yield* Scope.make();
      const { echo } = yield* serve(
        {
          unary: () =>
            Deferred.succeed(started, undefined).pipe(
              Effect.andThen(Effect.never),
              Effect.ensuring(Effect.never),
            ),
        },
        {
          scope,
          shutdownTimeoutMs: 200,
          onError: () =>
            Effect.andThen(
              Effect.sleep("50 millis"),
              Effect.sync(() => (isReported = true)),
            ),
        },
      );
      const fiber = yield* Effect.forkChild(Effect.flip(echo.unary({})));
      yield* soon(Deferred.await(started));
      yield* soon(Scope.close(scope, Exit.void));
      assert.ok(isReported);
      yield* soon(Fiber.join(fiber));
    }),
  ));

test("a stream whose response cannot be sent is closed", () =>
  run(
    Effect.gen(function* () {
      const closed = yield* Deferred.make();
      const { echo } = yield* serve({
        serverStream: (_request, context) =>
          Stream.fromEffect(
            Effect.gen(function* () {
              yield* Effect.addFinalizer(() => Deferred.succeed(closed, undefined));
              // More than a call can have, which only sending them finds.
              for (let index = 0; index < 65; index += 1) {
                context.setResponseHeader(`header-${index}`, "value");
              }
              return {};
            }),
          ).pipe(Stream.concat(Stream.never)),
      });
      yield* failsWith(Stream.runDrain(echo.serverStream({})), Code.InvalidArgument);
      yield* soon(Deferred.await(closed));
    }),
  ));

test("releasing the layer gives up on an onError that never ends", () =>
  run(
    Effect.gen(function* () {
      const logged = [];
      const logger = Logger.layer([Logger.make(({ message }) => logged.push(String(message)))]);
      const scope = yield* Scope.make();
      const { echo } = yield* serve(
        { unary: () => Effect.die(new Error("boom")) },
        {
          scope,
          shutdownTimeoutMs: 200,
          onError: () => Effect.never,
          layer: Layer.provide(logger),
        },
      );
      yield* failsWith(echo.unary({}), Code.Internal);
      yield* soon(Scope.close(scope, Exit.void));
      assert.deepEqual(logged, ["the server closed while onError still ran"]);
    }),
  ));

test("the layer fails for options and addresses that the server refuses", () =>
  run(
    Effect.gen(function* () {
      const layerFails = (options, code) => failsWith(serve({}, options), code);
      yield* layerFails({ developmentCertificate: undefined }, Code.InvalidArgument);
      yield* layerFails({ services: [service({}, {})] }, Code.InvalidArgument);
      yield* layerFails({ services: [service(Echo, { unary: 1 })] }, Code.InvalidArgument);
      yield* layerFails(
        { services: [service(Echo, { unary: 1 }), service(Echo, {})] },
        Code.InvalidArgument,
      );
      const { address } = yield* serve({});
      const taken = yield* Effect.flip(
        serve({}, { listen: { host: "127.0.0.1", port: address.port } }),
      );
      assert.ok(taken instanceof TrevRpcError, String(taken));
    }),
  ));

test("a server that stops because it failed is reported", (t) => {
  const failure = new TrevRpcError(Code.Unavailable, "the socket is gone");
  const listen = t.mock.method(Server.prototype, "listen", async function (options) {
    // Has the call below reach the original.
    listen.restore();
    const address = await this.listen(options);
    this.closed = Promise.reject(failure);
    return address;
  }).mock;
  return run(
    Effect.gen(function* () {
      const reported = yield* Deferred.make();
      yield* serve(
        {},
        { onError: (cause, context) => Deferred.succeed(reported, { cause, context }) },
      );
      const { cause, context } = yield* soon(Deferred.await(reported));
      assert.equal(Cause.squash(cause), failure);
      assert.equal(context, undefined);
    }),
  );
});
