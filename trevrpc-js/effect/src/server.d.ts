import type { DescMessage, DescService, MessageInitShape, MessageShape } from "@bufbuild/protobuf";
import type { Cause, Context, Effect, Layer, Scope, Stream } from "effect";
import type { TrevRpcError } from "trevrpc/client";
import type {
  AuthorizationContext,
  ListenOptions,
  Server,
  ServerAddress,
  ServerContext,
  ServerOptions,
  ServiceOptions,
} from "trevrpc/server";

/**
 * The Effect handler of a method of a protobuf-es service descriptor:
 *
 * - unary: `(request, context) => Effect<Response, TrevRpcError, R>`
 * - server streaming: `(request, context) => Stream<Response, TrevRpcError, R>`
 * - client streaming: `(requests, context) => Effect<Response, TrevRpcError, R>`
 * - bidirectional streaming: `(requests, context) => Stream<Response, TrevRpcError, R>`
 *
 * where a request is a message, `requests` is a `Stream<Request, TrevRpcError>`, a response is a
 * message or the init object `create()` takes, and `context` is what the handlers of
 * `trevrpc/server` get.
 */
export type EffectHandler<Method, R = never> = Method extends {
  methodKind: infer Kind;
  input: infer I extends DescMessage;
  output: infer O extends DescMessage;
}
  ? Kind extends "unary"
    ? (
        request: MessageShape<I>,
        context: ServerContext,
      ) => Effect.Effect<MessageInitShape<O>, TrevRpcError, R>
    : Kind extends "server_streaming"
      ? (
          request: MessageShape<I>,
          context: ServerContext,
        ) => Stream.Stream<MessageInitShape<O>, TrevRpcError, R>
      : Kind extends "client_streaming"
        ? (
            requests: Stream.Stream<MessageShape<I>, TrevRpcError>,
            context: ServerContext,
          ) => Effect.Effect<MessageInitShape<O>, TrevRpcError, R>
        : Kind extends "bidi_streaming"
          ? (
              requests: Stream.Stream<MessageShape<I>, TrevRpcError>,
              context: ServerContext,
            ) => Stream.Stream<MessageInitShape<O>, TrevRpcError, R>
          : never
  : never;

/**
 * The Effect handlers of a service, by the `localName` of their methods. A method without one is
 * Unimplemented. `R` is what they require together.
 */
export type EffectHandlers<S extends DescService, R = never> = {
  [Name in keyof S["method"]]?: EffectHandler<S["method"][Name], R>;
};

/** What the handlers in `Handlers` require, but for a `Scope`, which each call has of its own. */
export type HandlersContext<Handlers> = {
  [Name in keyof Handlers]-?: NonNullable<Handlers[Name]> extends (
    ...args: never[]
  ) => Effect.Effect<infer _A, infer _E, infer R> | Stream.Stream<infer _A, infer _E, infer R>
    ? Exclude<R, Scope.Scope>
    : never;
}[keyof Handlers];

declare const Requirements: unique symbol;

/** A service with its handlers, made by `service()`, whose handlers require `R`. */
export interface EffectService<out R = never> {
  readonly descriptor: DescService;
  readonly handlers: object;
  readonly options: ServiceOptions | undefined;
  /** Exists in types only. */
  readonly [Requirements]?: () => R;
}

type ServiceContext<Service> = Service extends EffectService<infer R> ? R : never;

/**
 * Pairs `descriptor`, a service descriptor of protobuf-es, with `handlers` for `serverLayer`.
 * `options` are those of `Server.addService`: a validator, and interceptors, which run after the
 * server's.
 *
 * Each call runs in a scope of its own, which closes when the handler's effect or stream is over.
 * The end of a call, because the client cancelled it, its deadline passed, its connection was lost, or
 * the server stops or ended it, interrupts its handler.
 *
 * The `TrevRpcError` that a handler fails with fails the call with its status, metadata and details,
 * and handlers can fail with nothing else. Defects go to `EffectServerOptions.onError`, and the
 * client learns only that the call failed as `Internal`.
 */
export function service<S extends DescService, Handlers extends EffectHandlers<S, any>>(
  descriptor: S,
  handlers: Handlers & { [Name in Exclude<keyof Handlers, keyof S["method"]>]: never },
  options?: ServiceOptions,
): EffectService<HandlersContext<Handlers>>;

/** Options of `serverLayer`: those of `createServer`, except that `onError` is an effect. */
export interface EffectServerOptions<
  Services extends readonly EffectService<any>[] = readonly EffectService<any>[],
  R = never,
> extends Omit<ServerOptions, "onError"> {
  /** What the server serves, each made by `service()`. */
  services: Services;
  /** Where the server listens: on a free port of every address by default. */
  listen?: ListenOptions;
  /**
   * Runs for each defect of a handler, and for each error that the authorizer, an interceptor or
   * `fetch` threw and that is no `TrevRpcError`, with the context of its call unless it was an HTTP
   * request. Also runs,
   * without a context, if the server stops because it failed, or closes while handlers still run.
   * Logs the cause as an error by default, annotated with the call's method as `rpc.method`. It runs
   * in a scope of its own.
   */
  onError?: (
    cause: Cause.Cause<unknown>,
    context: AuthorizationContext | undefined,
  ) => Effect.Effect<unknown, never, R>;
}

/** What `TrevRpcServer` provides. */
export interface RunningServer {
  /** The server, to renew its certificate or read that for development. The layer closes it. */
  readonly server: Server;
  /** The host and ports that it listens on. */
  readonly address: ServerAddress;
}

declare const TrevRpcServerBase: Context.ServiceClass<
  TrevRpcServer,
  "@trevrpc/effect/TrevRpcServer",
  RunningServer
>;

/** The server that `serverLayer` runs. */
export class TrevRpcServer extends TrevRpcServerBase {}

/**
 * A layer that serves `services`, whose handlers get what they require from the layer's context. It
 * is built once clients can connect, and fails with a `TrevRpcError` for invalid options or an
 * address that it cannot listen on.
 *
 * Releasing it closes the server, which ends the calls that run, and waits until their handlers were
 * interrupted and their finalizers and `onError` ran, so the services they use are released after
 * them. It waits for `shutdownTimeoutMs` at the most, 30 seconds by default and without a limit if 0.
 * It then leaves behind what still runs. `onError` is told if that is a handler, and has a second for
 * it.
 */
export function serverLayer<const Services extends readonly EffectService<any>[], R = never>(
  options: EffectServerOptions<Services, R>,
): Layer.Layer<
  TrevRpcServer,
  TrevRpcError,
  ServiceContext<Services[number]> | Exclude<R, Scope.Scope>
>;
