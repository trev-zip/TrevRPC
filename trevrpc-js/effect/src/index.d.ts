import type { DescMessage, DescService, MessageInitShape, MessageShape } from "@bufbuild/protobuf";
import type { Effect, Stream } from "effect";
import type {
  CallOptions,
  ClientOptions,
  MessageOptions,
  MessageTiming,
  SupersedeFilter,
  Transport,
  TrevRpcError,
} from "trevrpc/client";

/**
 * The Effect form of a method of a protobuf-es service descriptor:
 *
 * - unary: `(request, options?) => Effect<Response, TrevRpcError>`
 * - server streaming: `(request, options?) => Stream<Response, TrevRpcError>`
 * - client streaming: `(requests, options?) => Effect<Response, TrevRpcError | E, R>`
 * - bidirectional streaming: `(requests, options?) => Stream<Response, TrevRpcError | E, R>`
 *
 * where a request is a message or the init object `create()` takes, `requests` is a
 * `Stream<Request, E, R>`, and a response is a message.
 */
export type EffectMethod<Method> = Method extends {
  methodKind: infer Kind;
  input: infer I extends DescMessage;
  output: infer O extends DescMessage;
}
  ? Kind extends "unary"
    ? (
        request: MessageInitShape<I>,
        options?: CallOptions,
      ) => Effect.Effect<MessageShape<O>, TrevRpcError>
    : Kind extends "server_streaming"
      ? (
          request: MessageInitShape<I>,
          options?: CallOptions,
        ) => Stream.Stream<MessageShape<O>, TrevRpcError>
      : Kind extends "client_streaming"
        ? <E = never, R = never>(
            requests: Stream.Stream<MessageInitShape<I>, E, R>,
            options?: CallOptions,
          ) => Effect.Effect<MessageShape<O>, TrevRpcError | E, R>
        : Kind extends "bidi_streaming"
          ? <E = never, R = never>(
              requests: Stream.Stream<MessageInitShape<I>, E, R>,
              options?: CallOptions,
            ) => Stream.Stream<MessageShape<O>, TrevRpcError | E, R>
          : never
  : never;

/** The Effect client of a service: one method per RPC, named by its `localName`. */
export type EffectClient<S extends DescService> = {
  [Name in keyof S["method"]]: EffectMethod<S["method"][Name]>;
};

/**
 * Creates a client for `service`, a service descriptor of protobuf-es (such as
 * `Greeter` from `greeter_pb.js`), whose calls are Effect values. `transport` and `options` are
 * those of `createClient` in `trevrpc/client`.
 *
 * Interrupting an effect or stream cancels its call, which the server sees as `Code.Cancelled`.
 * A `signal` in the call options cancels it too. Client-streaming and bidirectional calls pull
 * their requests from the stream as the transport accepts them. When the server ends the call
 * first, the rest of the stream is not pulled, and the server's outcome is the result. A request
 * stream that fails cancels the call, and the effect or stream fails with the request stream's
 * error.
 *
 * Calls fail with a `TrevRpcError`; anything else a call rejects with becomes one with
 * `Code.Unknown`, and with the original as `cause`.
 *
 * @throws TrevRpcError with `Code.InvalidArgument` where `createClient` throws it.
 */
export function createEffectClient<S extends DescService>(
  service: S,
  transport: Transport,
  options?: ClientOptions,
): EffectClient<S>;

/** A request message that is sent with options, made by `requestWithOptions()`. */
export interface RequestWithOptions<out Request> {
  readonly _tag: "RequestWithOptions";
  readonly message: Request;
  readonly options: MessageOptions;
}

/** An instruction to supersede the requests before it, made by `supersedeRequests()`. */
export interface SupersedeRequests {
  readonly _tag: "SupersedeRequests";
  readonly filters: readonly SupersedeFilter[];
}

/**
 * What the request streams of a delivery client yield: messages, with or without options, and
 * instructions to supersede those before them.
 */
export type DeliveryRequest<Request> = Request | RequestWithOptions<Request> | SupersedeRequests;

/** A response message of a delivery client with the `messageTiming` option, with when it arrived. */
export interface TimedResponse<out Response> {
  readonly message: Response;
  readonly timing: MessageTiming;
}

/** What the response streams of a delivery client yield, given its `messageTiming` option. */
export type DeliveryResponse<Response, Timing extends boolean> = Timing extends true
  ? TimedResponse<Response>
  : Response;

/** The options of a call of a delivery client, whose `messageTiming` is that of the client. */
export type DeliveryCallOptions = Omit<CallOptions, "messageTiming">;

/**
 * A method of a delivery client, which is that of `EffectMethod`, except that a request stream is a
 * `Stream<DeliveryRequest<Request>, E, R>`, and a response stream one of
 * `DeliveryResponse<Response, Timing>`.
 */
export type EffectDeliveryMethod<Method, Timing extends boolean = false> = Method extends {
  methodKind: infer Kind;
  input: infer I extends DescMessage;
  output: infer O extends DescMessage;
}
  ? Kind extends "unary"
    ? EffectMethod<Method>
    : Kind extends "server_streaming"
      ? (
          request: MessageInitShape<I>,
          options?: DeliveryCallOptions,
        ) => Stream.Stream<DeliveryResponse<MessageShape<O>, Timing>, TrevRpcError>
      : Kind extends "client_streaming"
        ? <E = never, R = never>(
            requests: Stream.Stream<DeliveryRequest<MessageInitShape<I>>, E, R>,
            options?: DeliveryCallOptions,
          ) => Effect.Effect<MessageShape<O>, TrevRpcError | E, R>
        : Kind extends "bidi_streaming"
          ? <E = never, R = never>(
              requests: Stream.Stream<DeliveryRequest<MessageInitShape<I>>, E, R>,
              options?: DeliveryCallOptions,
            ) => Stream.Stream<DeliveryResponse<MessageShape<O>, Timing>, TrevRpcError | E, R>
          : never
  : never;

/** The delivery client of a service: one method per RPC, named by its `localName`. */
export type EffectDeliveryClient<S extends DescService, Timing extends boolean = false> = {
  [Name in keyof S["method"]]: EffectDeliveryMethod<S["method"][Name], Timing>;
};

/** Options of `createEffectDeliveryClient`: those of `createClient`, and what is its own. */
export interface DeliveryClientOptions<Timing extends boolean = boolean> extends ClientOptions {
  /**
   * Makes the response streams of server-streaming and bidirectional calls yield each message with
   * when it arrived, as `{ message, timing }`; see `MessageTiming` of `trevrpc/client`. Each is a
   * chunk of its own then, and not one with the others that arrived together. Defaults to false.
   */
  messageTiming?: Timing;
  /**
   * How many request messages of a call may wait to be sent, such as for a stream of their own,
   * before the call stops pulling its request stream until one was sent. A supersede behind that
   * many has to wait like the messages, so a request stream should supersede more often than that.
   * A positive integer, or `Infinity` for a request stream that limits itself. Defaults to 256. It
   * is for methods whose `request_delivery` is droppable or unreliable. Calls of the others, whose
   * requests cannot be superseded, pull only the next one while a message waits.
   */
  maxWaitingRequests?: number;
}

/**
 * Creates a client for `service` like `createEffectClient`, for calls that control how their
 * messages are delivered, or see how they were, such as those of media and positions:
 *
 * - Request streams yield messages, messages with the options of the plain client's `send()`
 *   (`requestWithOptions()`), and instructions that supersede the requests before them
 *   (`supersedeRequests()`). They take effect in the order of the stream, whatever operators it went
 *   through.
 * - With `messageTiming`, response streams yield `{ message, timing }`.
 *
 * Calls whose requests are droppable or unreliable do not wait until a message was sent before they
 * pull the next, or a supersede would wait behind the messages that it should abandon. They stop
 * pulling once `maxWaitingRequests` messages wait. Nothing is sent after a request that is refused,
 * because it does not encode, say. In everything else, calls are those of `createEffectClient`.
 *
 * @throws TrevRpcError with `Code.InvalidArgument` where `createClient` throws it, and for a
 * `maxWaitingRequests` that is not a positive integer or `Infinity`.
 */
export function createEffectDeliveryClient<
  S extends DescService,
  const Timing extends boolean = false,
>(
  service: S,
  transport: Transport,
  options?: DeliveryClientOptions<Timing>,
): EffectDeliveryClient<S, Timing>;

/**
 * A request message for the request stream of a delivery client, sent with `options`: a group and a
 * layer, which the filters of `supersedeRequests()` select it by, and an urgency of its own. They
 * are those of the plain client's `send()`. Options that are not valid fail the call.
 */
export function requestWithOptions<Request>(
  message: Request,
  options: MessageOptions,
): RequestWithOptions<Request>;

/**
 * An instruction for the request stream of a delivery client, which abandons the requests that the
 * stream yielded before it and that are not on their way yet: those that any of `filters` selects,
 * or all without any. It does what the plain client's `supersedeRequests()` does at that point, so it
 * needs a method whose `request_delivery` is droppable or unreliable, and does nothing where
 * messages travel on the call's stream. Filters that are not valid fail the call.
 */
export function supersedeRequests(...filters: SupersedeFilter[]): SupersedeRequests;

/** Returns a `TrevRpcError` as is, and wraps anything else in one with `Code.Unknown`. */
export function toTrevRpcError(error: unknown): TrevRpcError;
