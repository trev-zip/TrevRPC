import { TrevRpcError } from "@trevrpc/client";
import type { ServerContext } from "@trevrpc/server";
import { Context, Effect, Layer, Stream } from "effect";

import { Echo, EchoRequestSchema, type EchoRequest } from "../../build/test/gen/echo_pb.js";
import {
  TrevRpcServer,
  serverLayer,
  service,
  type EffectHandlers,
  type EffectService,
} from "../../src/server.js";
import { exact } from "./exact.js";

class Token extends Context.Service<Token, { readonly value: string }>()("Token") {}
class Users extends Context.Service<Users, { readonly name: string }>()("Users") {}
class Reporter extends Context.Service<Reporter, { readonly url: string }>()("Reporter") {}

const developmentCertificate = true;

// Handlers get messages or streams of them, and return init objects.
const plain = service(Echo, {
  unary: (request, context) => {
    exact<EchoRequest>()(request);
    exact<ServerContext>()(context);
    return Effect.succeed({ message: request.message });
  },
  serverStream: ({ message }) => Stream.make({ message }),
  clientStream: (requests) => {
    exact<Stream.Stream<EchoRequest, TrevRpcError>>()(requests);
    return Effect.as(Stream.runDrain(requests), {});
  },
  bidi: (requests) => Stream.map(requests, ({ message }) => ({ message })),
});
exact<EffectService<never>>()(plain);

// A service requires what its handlers do together, but no scope, which each call has.
const demanding = service(Echo, {
  unary: () => Effect.map(Effect.service(Token), ({ value }) => ({ message: value })),
  serverStream: () =>
    Stream.fromEffect(Effect.map(Effect.service(Users), ({ name }) => ({ message: name }))),
  clientStream: () =>
    Effect.as(
      Effect.acquireRelease(Effect.void, () => Effect.void),
      {},
    ),
});
exact<EffectService<Token | Users>>()(demanding);

// So does one whose handlers were declared apart from it.
declare const declared: EffectHandlers<typeof Echo, Token>;
exact<EffectService<Token>>()(service(Echo, declared));

// The layer requires what its services and onError do.
exact<Layer.Layer<TrevRpcServer, TrevRpcError>>()(
  serverLayer({ developmentCertificate, services: [plain] }),
);
exact<Layer.Layer<TrevRpcServer, TrevRpcError, Token | Users | Reporter>>()(
  serverLayer({
    developmentCertificate,
    listen: { port: 4433 },
    services: [plain, demanding],
    onError: () => Effect.service(Reporter),
  }),
);

// As a handler, onError has a scope of its own.
exact<Layer.Layer<TrevRpcServer, TrevRpcError, Reporter>>()(
  serverLayer({
    developmentCertificate,
    services: [plain],
    onError: () => Effect.acquireRelease(Effect.service(Reporter), () => Effect.void),
  }),
);

// Handlers can only fail with a TrevRpcError.
service(Echo, {
  // @ts-expect-error A client cannot be told of another error.
  unary: () => Effect.fail(new Error("boom")),
});
service(Echo, {
  // @ts-expect-error The same goes for streams.
  bidi: () => Stream.fail(new Error("boom")),
});
service(Echo, {
  // @ts-expect-error The response is an EchoResponse.
  unary: () => Effect.succeed({ message: 1 }),
});
service(Echo, {
  // @ts-expect-error A server-streaming method returns a stream.
  serverStream: () => Effect.succeed({}),
});
service(Echo, {
  // @ts-expect-error The service has no such method.
  unray: () => Effect.succeed({}),
});
// @ts-expect-error service() takes a service descriptor.
service(EchoRequestSchema, {});
serverLayer({
  developmentCertificate,
  services: [plain],
  // @ts-expect-error onError is an effect that cannot fail.
  onError: () => Effect.fail("boom"),
});

// The server's address and certificate are at hand once it runs.
Effect.gen(function* () {
  const { server, address } = yield* TrevRpcServer;
  server.developmentCertificate?.pem satisfies string | undefined;
  address.port satisfies number;
}) satisfies Effect.Effect<void, never, TrevRpcServer>;
