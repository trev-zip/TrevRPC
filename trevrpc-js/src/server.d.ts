// The server for Node.js, `trevrpc/server`. No browser can import it.
import type {
  DescMessage,
  DescMethod,
  DescService,
  MessageInitShape,
  MessageShape,
} from "@bufbuild/protobuf";

import type {
  CallFinish,
  CallKind,
  Compression,
  CongestionController,
  ConnectionStats,
  MessageOptions,
  Metadata,
  MetadataValue,
  Priority,
  RequestValidator,
  StatusCode,
  SupersedeFilter,
  WebTransportCertificateHash,
} from "./index.js";

// What handlers throw and read, so that a server needs no other import.
export { Code, TrevRpcError, codeName } from "./index.js";
export type { CongestionController } from "./index.js";

/** The transports a server's calls arrive over. */
export type ServerTransportKind = "quic" | "qmux" | "webtransport" | "websocket";

/** What an authorizer knows about the call it decides on. */
export interface AuthorizationContext {
  /** The method's full path, such as `/example.greeter.Greeter/SayHello`. */
  readonly method: string;
  /** The service's full name, such as `example.greeter.Greeter`. */
  readonly service: string;
  /** The method's name, such as `SayHello`. */
  readonly name: string;
  readonly kind: CallKind;
  /**
   * The method's protobuf-es descriptor, to read its options with `getOption()`, or undefined for a
   * method that the server does not have. Treat that like a method without the option, so that
   * callers cannot tell which methods exist.
   */
  readonly descriptor: DescMethod | undefined;
  /** The request metadata, the client's connection metadata included. */
  readonly metadata: Metadata;
  /** The transport the call arrived over. */
  readonly transport: ServerTransportKind;
  /** The client's address, that of the PROXY header behind a trusted proxy. */
  readonly remoteAddress: { address: string; port: number } | undefined;
  /**
   * The certificate chain that the client presented and the server verified, with the client's own
   * certificate first, each in DER, which `new X509Certificate()` of `node:crypto` reads. Empty for a
   * client without a certificate, and on a server that asks for none; see
   * `ServerOptions.clientCertificates`. It is the same over every transport, for a client that resumed a
   * TLS session, and for a call that runs from early data.
   *
   * Only the first certificate says who the client is: it may send any others along with that. Behind a
   * proxy that terminates TLS, it is the proxy's certificate, if that has one, and not the client's.
   *
   * They are copied when first read. Reading them for the first time once the call is over, or for an
   * authorizer once it answered, throws a TrevRpcError.
   */
  readonly clientCertificates: readonly Uint8Array[];
  /**
   * Whether the call runs from 0-RTT early data, which anyone on the path may have replayed. Only
   * calls of methods with the `early_data` option can.
   */
  readonly earlyData: boolean;
  /**
   * Aborts when the call ends before its authorizer or handler does, with a TrevRpcError that says
   * why: the client cancelled it (`Cancelled`), its deadline passed (`DeadlineExceeded`), its
   * connection was lost or the server stops (`Unavailable`), or the server ended it with the error that
   * the client gets. It does that for a request or response that is too large (`ResourceExhausted`),
   * for a request that is not valid, and for a handler that streams responses and sends none for
   * longer than `ServerOptions.streamIdleTimeoutMs` (`Unavailable`). Receiving requests fails with the same error,
   * after this aborted. They can also fail without this, as when they time out, and the handler can
   * still answer then. Pass it to what the handler waits for.
   */
  readonly signal: AbortSignal;
  /** How long the client still waits, in milliseconds, or undefined for a call without timeout. */
  readonly timeRemainingMs: number | undefined;
  /**
   * What the authorizer and interceptors pass on to those after them and to the handler, such as the
   * user they authenticated.
   */
  readonly values: Map<unknown, unknown>;
}

/** What a handler or interceptor knows about its call, and does to it besides answering. */
export interface ServerContext extends AuthorizationContext {
  /** The method's protobuf-es descriptor, to read its options with `getOption()`. */
  readonly descriptor: DescMethod;
  /** The priority the client gave the call last, or undefined if it gave none. */
  readonly priority: Priority | undefined;
  /** What the server knows about the call's connection now. */
  connectionStats(): Omit<ConnectionStats, "transport"> & { transport: ServerTransportKind };
  /**
   * How many of the call's requests arrived so far in each way that is not plainly on its stream:
   * as datagrams, on message streams, and compressed with the call's stream compression, with
   * field compression (which counts as stream compression too), or alone, without a dictionary.
   */
  requestsReceived(): {
    datagrams: number;
    messageStreams: number;
    streamCompressed: number;
    fieldCompressed: number;
    compressed: number;
  };
  /**
   * Sets a response header. They go out with the first response, or before with `sendHeaders()`,
   * and this throws after either. A call that fails first sends none.
   */
  setResponseHeader(key: string, value: MetadataValue): void;
  /**
   * Sets trailing metadata, which goes out with the final OK status. A call that fails sends the
   * metadata of its TrevRpcError instead.
   */
  setResponseMetadata(key: string, value: MetadataValue): void;
  /** Sends the headers of a streaming response now, ahead of its first message. */
  sendHeaders(): void;
  /** Changes the priority of the responses that were not sent yet. */
  setPriority(priority: Priority): void;
  /**
   * Gives the responses that the handler yields from now on, until the next call, these options:
   * the tag that `supersedeResponses()` selects them by, and an urgency of their own. They matter
   * only to messages of a droppable or unreliable response that travel on message streams.
   */
  setMessageOptions(options?: MessageOptions): void;
  /**
   * Abandons the responses that newer ones made stale, of a method whose `response_delivery` is
   * `DELIVERY_DROPPABLE` or `DELIVERY_UNRELIABLE`: those on message streams that were not written in
   * full, or of these only the ones that a filter selects. Call it before yielding the newer one.
   * It does nothing where the responses travel on the call's stream.
   */
  supersedeResponses(...filters: SupersedeFilter[]): void;
  /**
   * Has the rest of the call run in the async context that this is called in, with what each
   * `AsyncLocalStorage` holds there: the interceptors after this one, the handler and the generator it
   * returns, the finish functions, and `onError` for what they throw. An interceptor calls it to give them
   * a store, as in `storage.run(store, () => context.adoptAsyncContext())`.
   */
  adoptAsyncContext(): void;
}

/**
 * The requests of a call that streams them. Iterating ends after the last one, and throws the
 * TrevRpcError that ends the call for a request that is not valid, or once the call is cancelled.
 * Leaving the loop leaves the other requests to further loops and receives.
 */
export interface RequestStream<TRequest> extends AsyncIterable<TRequest> {
  /** The next request, or undefined after the last. */
  recv(): Promise<TRequest | undefined>;
  /** Every request that is there without waiting, once there is one, or undefined after the last. */
  recvAvailable(): Promise<TRequest[] | undefined>;
  /** Iterates over what `recvAvailable()` returns. */
  batches(): AsyncIterableIterator<TRequest[]>;
}

type Awaitable<T> = T | PromiseLike<T>;
type Responses<O extends DescMessage> =
  | AsyncIterable<MessageInitShape<O>>
  | Iterable<MessageInitShape<O>>;

/** Handles a unary call: returns the response. */
export type UnaryHandler<I extends DescMessage, O extends DescMessage> = (
  request: MessageShape<I>,
  context: ServerContext,
) => Awaitable<MessageInitShape<O>>;

/**
 * Handles a server-streaming call: returns the responses, usually as an async generator. The
 * runtime asks for the next one only when the client keeps up, and has the generator run its
 * `finally` blocks if the call ends early.
 */
export type ServerStreamingHandler<I extends DescMessage, O extends DescMessage> = (
  request: MessageShape<I>,
  context: ServerContext,
) => Awaitable<Responses<O>>;

/** Handles a client-streaming call: returns the response to the requests. */
export type ClientStreamingHandler<I extends DescMessage, O extends DescMessage> = (
  requests: RequestStream<MessageShape<I>>,
  context: ServerContext,
) => Awaitable<MessageInitShape<O>>;

/** Handles a bidirectional-streaming call: returns the responses, as a server-streaming one. */
export type BidirectionalStreamingHandler<I extends DescMessage, O extends DescMessage> = (
  requests: RequestStream<MessageShape<I>>,
  context: ServerContext,
) => Awaitable<Responses<O>>;

/**
 * The handlers of a service, by the `localName` of their methods. A method without one is
 * Unimplemented. They are called as methods of the object they are in.
 *
 * A TrevRpcError that a handler throws fails the call with its status, metadata and details. Any
 * other error goes to `ServerOptions.onError`, and the client learns only that it was `Internal`.
 */
export type ServiceImplementation<S extends DescService> = {
  [K in keyof S["method"]]?: S["method"][K] extends {
    methodKind: infer Kind;
    input: infer I extends DescMessage;
    output: infer O extends DescMessage;
  }
    ? Kind extends "unary"
      ? UnaryHandler<I, O>
      : Kind extends "server_streaming"
        ? ServerStreamingHandler<I, O>
        : Kind extends "client_streaming"
          ? ClientStreamingHandler<I, O>
          : Kind extends "bidi_streaming"
            ? BidirectionalStreamingHandler<I, O>
            : never
    : never;
};

/**
 * Decides whether a call may go on, before the server looks its method up, so that callers it refuses
 * cannot tell which methods exist. It accepts the call by returning, and refuses it by throwing: a
 * TrevRpcError such as `Unauthenticated` is the call's status, and any other error goes to `onError`
 * and is an `Internal` one to the client. It may wait, and add to `context.values`. It must return
 * nothing: one that returns whether it accepts the call refuses them all.
 *
 * A client can send a call again that the server refused for the compression of its requests, which is
 * then authorized again. So an authorizer must have no effect that a second time would repeat, such as
 * counting calls: that is for a `ServerInterceptor`, which runs once for each time the handler does.
 */
export type ServerAuthorizer = (context: AuthorizationContext) => void | Promise<void>;

/**
 * Returns an authorizer that accepts the calls that carry `token` in their `authorization` metadata, as
 * `bearerMetadata(token)` has them do, compared in constant time, and refuses the others as
 * `Unauthenticated`. Throws `InvalidArgument` for a token that no client could send, such as an empty
 * one.
 */
export function bearerAuthorizer(token: string): ServerAuthorizer;

/**
 * Returns an authorizer that accepts the calls whose metadata has exactly `value` under `key`, compared
 * in constant time, and refuses the others as `Unauthenticated`.
 */
export function metadataAuthorizer(key: string, value: MetadataValue): ServerAuthorizer;

/**
 * Returns an authorizer that runs `authorizers` in order, each with the `values` that those before it
 * set, and accepts a call only if all of them do. The first one that throws refuses it.
 */
export function chainAuthorizers(...authorizers: readonly ServerAuthorizer[]): ServerAuthorizer;

/**
 * Returns the token of the `authorization` entry of `metadata`, which has to be `Bearer` in any case, one
 * or more spaces, and a token as RFC 6750 defines it. Throws a TrevRpcError with `Unauthenticated` if it
 * is missing or anything else.
 */
export function bearerToken(metadata: Metadata): string;

/**
 * Runs before the handler of each call, in order with the others. It may add to `context.values`,
 * wait, throw a TrevRpcError to refuse the call, and return a function that is called once when the
 * call ends, with how it ended. Finish functions run innermost first. It does not see calls of
 * methods that the server does not have.
 */
export type ServerInterceptor = (
  context: ServerContext,
) => void | CallFinish | Promise<void | CallFinish>;

/**
 * A token bucket: a client may make `requests` calls at once, and the bucket refills at `requests`
 * per window, one token every `windowMs / requests`.
 */
export interface RatePolicy {
  /** The size of the bucket, a positive integer: the burst that an idle client may send. */
  requests: number;
  /** How long an empty bucket takes to refill, in milliseconds. */
  windowMs: number;
}

/** Options of `createRateLimit()`. */
export interface RateLimitOptions {
  /**
   * The policies of methods, by their full path, such as `/example.auth.Auth/Login`. Every method
   * has a bucket of its own for each client, even when several have the same policy.
   */
  policies?: Readonly<Record<string, RatePolicy>>;
  /** The policy of each method without one of its own, which is unlimited without this. */
  default?: RatePolicy;
  /**
   * Names the client that a call is counted against, instead of its address: such as the user that
   * the authorizer, or an interceptor before this one, put in `context.values`, or an API key in the
   * metadata. The key is kept as long as the bucket is, so it must not be unbounded text that the client chooses
   * without a check. The call fails as `Internal` if this throws or returns no string.
   */
  key?: (context: ServerContext) => string;
  /**
   * The length of the IPv6 prefix whose addresses share a bucket, from 1 to 128 bits; 64 by default,
   * as a client often has a whole /64 and could change its address with every call. IPv4 addresses
   * have a bucket each. It does nothing with a `key`.
   */
  ipv6Prefix?: number;
  /**
   * The most buckets kept, 10,000 by default. A new one then replaces the least recently used one,
   * whose client starts with a full bucket again.
   */
  maxBuckets?: number;
  /** The time in milliseconds, for tests; `performance.now()` by default. */
  clock?: () => number;
}

/**
 * Returns an interceptor that limits calls with a token bucket for each method and client. A call
 * that finds its bucket empty fails as `ResourceExhausted`, with the time until a token is
 * available, which clients read from `retryDelayMs`.
 *
 * A client is its `remoteAddress` unless there is a `key`. That is the real client behind a load
 * balancer only if the server trusts its PROXY headers; see `ServerOptions.trustedTcpProxies` and
 * `trustedUdpProxies`. Calls without an address share one bucket for each method.
 *
 * The buckets are the interceptor's: servers and services that are given the same one share them,
 * while other processes and worker threads have their own. Throws for invalid options.
 */
export function createRateLimit(options: RateLimitOptions): ServerInterceptor;

/** What `SessionAdmission` knows about the browser session it decides on. */
export interface AdmissionRequest {
  /** `CONNECT` for a WebTransport session, and `GET` for QMux over WebSocket. */
  readonly method: "CONNECT" | "GET";
  /** The host, with its port, that the client connects to, or empty if it named none. */
  readonly authority: string;
  /** The path of browser sessions, `ServerOptions.path`, without a query. */
  readonly path: string;
  /**
   * The origin of the page, such as `https://app.example.com`, or undefined for a client that sent none,
   * which is no browser. A client that is no browser can send any.
   */
  readonly origin: string | undefined;
  /**
   * The headers of the request, of which a page chooses none. Browsers send cookies with a WebSocket, but
   * never with WebTransport.
   */
  readonly headers: Headers;
  /** The client's address, that of the PROXY header behind a trusted proxy. */
  readonly remoteAddress: { address: string; port: number } | undefined;
  /**
   * Aborts when nobody waits for the answer any more, with a TrevRpcError that says why: the client left
   * (`Cancelled`), there was no answer for 5 seconds (`DeadlineExceeded`), or the server stops
   * (`Unavailable`). Pass it to what the decision waits for.
   */
  readonly signal: AbortSignal;
}

/**
 * Decides whether a browser session may open, over WebTransport and QMux over WebSocket alike, after
 * the origin of its page was found allowed. Only `true` admits it. Anything else, and an error that this
 * throws, refuses it as an origin that is not allowed is, with the HTTP status 403.
 *
 * The session waits for the answer, for 5 seconds at the most, and counts towards `maxConnections`
 * meanwhile. A decision that goes on after its session was given up still counts until it is done, so
 * have it heed `signal`.
 */
export type SessionAdmission = (request: AdmissionRequest) => boolean | Promise<boolean>;

/** A call that a server was sent, as its metrics hear of it when it starts. */
export interface StartedCall {
  /** A number that the call has when it finishes too, and no other call of the process. */
  readonly id: number;
  /**
   * The method's full path, such as `/example.greeter.Greeter/SayHello`, or empty for a call that named
   * none.
   */
  readonly method: string;
  /** The service's full name, such as `example.greeter.Greeter`. */
  readonly service: string;
  /** The method's name, such as `SayHello`. */
  readonly name: string;
  /**
   * Whether the server has the method. Otherwise a client made up the names, of which these are the
   * first 256 bytes, so do not label measurements with them.
   */
  readonly registered: boolean;
  /** The kind of the call, or undefined for one whose request could not be read. */
  readonly kind: CallKind | undefined;
  /** The transport the call arrived over. */
  readonly transport: ServerTransportKind;
  /** The client's address, that of the PROXY header behind a trusted proxy. */
  readonly remoteAddress: { address: string; port: number } | undefined;
  /**
   * The size of the request message in bytes, decompressed; 0 for a call that streams its requests.
   */
  readonly requestBytes: number;
  /**
   * How many calls the server did not report so far, because thousands of reports waited for the event
   * loop.
   */
  readonly unreported: number;
}

/** A call that ended, as a server's metrics hear of it. */
export interface FinishedCall extends StartedCall {
  /** The size of the response messages in bytes, before they were compressed. */
  readonly responseBytes: number;
  /**
   * How long the call took. That of a call that streams leaves out the time that the authorizer took, as
   * such a call starts once it was authorized. A unary one starts before.
   */
  readonly elapsedMs: number;
  /** How the call ended: `Code.Ok` if its whole response was sent. */
  readonly code: StatusCode;
  /**
   * The message of the status that the call failed with, its first 1024 bytes at the most, or empty. That
   * of a TrevRpcError that is `Internal` is the one it was thrown with, which the client is not told. What
   * failed a call that threw another error only `onError` and finish functions hear.
   */
  readonly message: string;
}

/**
 * Hears of every call of a server, those that it refuses before any handler or interceptor sees them
 * included. Each callback runs on the event loop, soon after the server's threads saw the call start
 * or end, and must not block it. What one throws goes to `onError`. With a `callStarted`, a call is
 * reported either both times or not at all. Each callback that is left out saves an event for
 * every call.
 */
export interface ServerMetrics {
  callStarted?(call: StartedCall): void;
  callFinished?(call: FinishedCall): void;
}

/** What applies to the methods of one service, in place of or on top of the server's. */
export interface ServiceOptions {
  /** Interceptors that run after the server's. */
  interceptors?: readonly ServerInterceptor[];
  /**
   * Checks each request before its handler sees it, such as `createRequestValidator()` of
   * `@trevrpc/protovalidate`. A request it throws for fails the call as a client's would.
   */
  validator?: RequestValidator;
}

/** A certificate chain, in PEM, and its private key, in PEM or DER and not encrypted. */
export interface ServerIdentity {
  cert: string | Uint8Array;
  key: string | Uint8Array;
}

/** The certificates of a server. */
export interface ServerCertificates extends ServerIdentity {
  /**
   * Other certificates, for the clients that ask for these server names (SNI): DNS names, with
   * international ones in Punycode, or `*.example.com` for the names with one label in place of the `*` that
   * have no certificate of their own here. `cert` and `key` are for the clients that ask for any other
   * name, or for none, as those that connect to an IP address do.
   */
  serverNames?: Readonly<Record<string, ServerIdentity>>;
}

/** Whose certificates a server accepts from its clients. */
export interface ClientCertificates {
  /**
   * The certificates of the authorities that issue those of the clients, in PEM, of which one string
   * can have several, or in DER. The authorities of the web are never among them.
   */
  ca: string | Uint8Array | readonly (string | Uint8Array)[];
  /**
   * Whether a client that has no certificate is refused; true by default. One with a certificate of
   * another authority, or an expired one, is refused either way.
   */
  required?: boolean;
}

/** What the `fetch` option of a server learns of an HTTP request besides the request itself. */
export interface HttpRequestInfo {
  /** The version of HTTP, such as `"HTTP/3"`. */
  readonly protocol: string;
  /** The certificates of the client, as `AuthorizationContext.clientCertificates` has them for a call. */
  readonly clientCertificates: readonly Uint8Array[];
}

/**
 * Options of a server, which needs `tls` or `developmentCertificate`. Native QUIC, and QMux over TLS
 * on the TCP port, are always served. A limit or timeout of 0 turns it off.
 */
export interface ServerOptions extends ServiceOptions {
  /**
   * The server's certificates, which `Server.setCertificate()` replaces. With null, it has none until
   * that is called, and no client can connect before; an ACME certificate authority can.
   */
  tls?: ServerCertificates | null;
  /**
   * Presents a self-signed certificate that rotates, for local development, for these hosts, or
   * for `localhost`, `127.0.0.1` and `::1` if true. Clients trust it by its hash or its PEM (see
   * `Server.developmentCertificate`); one in a browser fetches the hashes from the server with
   * `fetchServerCertificateHashes: true`.
   */
  developmentCertificate?: true | readonly string[];
  /**
   * Asks clients for a certificate, on every connection to the server's ports: native ones, browser
   * sessions, and the HTTP requests that `fetch` answers. Without this, it asks for none. A client that
   * resumes a TLS session is not asked again. `AuthorizationContext.clientCertificates` tells handlers,
   * interceptors and the authorizer who the client is.
   */
  clientCertificates?: ClientCertificates;
  /**
   * Serves browsers, over WebTransport and QMux over WebSocket. `true` admits pages of the
   * server's own origin, `allowedOrigins` pages of others too, such as
   * `["http://localhost:5173"]`, and `"*"` every page.
   *
   * `admit` then decides about each session of an origin that is allowed, such as by the client's address.
   * For one that decides on the origins too, because the server only learns them while it runs, set
   * `allowedOrigins: "*"`: it then has to check the `origin`, which is what keeps other sites from
   * opening sessions in their visitors' browsers. Who the user is, is for `authorizer` to find out.
   */
  webTransport?: boolean | { allowedOrigins?: readonly string[] | "*"; admit?: SessionAdmission };
  /** Authorizes every call before its method is looked up; without one, every call may go on. */
  authorizer?: ServerAuthorizer;
  /** Hears of every call that starts and ends, such as `createServerMetrics()` of `@trevrpc/opentelemetry`. */
  metrics?: ServerMetrics;
  /** The path of browser sessions, `/trevrpc` by default. */
  path?: string;
  /**
   * Answers the HTTP requests that open no browser session, over HTTP/3, HTTP/2 and HTTP/1.1, such as those
   * for a web app's files.
   */
  fetch?: (request: Request, info: HttpRequestInfo) => Awaitable<Response>;
  /**
   * Called with each error that a handler, an interceptor, the authorizer or `fetch` threw and that
   * is no TrevRpcError, and with the context that it got unless it was `fetch`. Also called, without a
   * context, with what `metrics` threw, with whatever `webTransport.admit` threw before its session
   * was given up, and if handlers still run when `shutdownTimeoutMs` has passed.
   * Logs the error with `console.error` by default.
   */
  onError?: (error: unknown, context?: AuthorizationContext) => void;
  /** Settings of compressed messages, from `createCompression()`: dictionaries and the level. */
  compression?: Compression;
  /** The memory, in bytes, that the compression state of streaming calls may hold. */
  streamCompressionMemory?: number;
  /** Whether streaming calls may use field compression; true by default. */
  fieldCompression?: boolean;
  /**
   * Accepts calls in 0-RTT early data, of the methods with the `early_data` option only; false by
   * default.
   */
  earlyData?: boolean;
  /**
   * Whether clients may keep backup paths open on a QUIC connection, so that their calls go on when
   * the network that they use fails; true by default.
   */
  multipath?: boolean;
  /**
   * The congestion controller of QUIC connections, HTTP/3 and WebTransport included, which decides
   * how fast the server sends: `"cubic"`, the default, or `"bbr3"`, which is experimental; see
   * "Congestion Control" in the wiki. Each client picks its own for what it sends. Connections
   * over TCP use the kernel's congestion control.
   */
  congestionController?: CongestionController;
  /** The largest message accepted and sent, in bytes; 4 MiB by default. */
  maxFrameSize?: number;
  /** 256 by default, browser sessions that wait to be admitted included. */
  maxConnections?: number;
  /** The calls of one connection that run at a time, 64 by default. Others are refused. */
  maxStreamsPerConnection?: number;
  /**
   * The calls that run at a time, 1024 by default, those that are being authorized included. Others
   * are refused. One that was cancelled counts until its handler or authorizer is done, so have them
   * heed `context.signal`.
   */
  maxConcurrentRequests?: number;
  /** The most messages of one stream; unlimited by default. */
  maxStreamMessages?: number;
  /** The most bytes of all messages of one stream; unlimited by default. */
  maxStreamBodySize?: number;
  /** How long a client may take to send the start of a request; 10 seconds by default. */
  initialRequestTimeoutMs?: number;
  /**
   * How long a streaming call may go without a request while its handler waits for one, and, if it
   * streams responses, without a response; unlimited by default. The first fails the receive of the
   * handler, and the second the call, with `Unavailable`. The time that a handler takes over a
   * request does not count for the first.
   */
  streamIdleTimeoutMs?: number;
  /** How long a client may be silent before its connection is closed; 30 seconds by default. */
  connectionIdleTimeoutMs?: number;
  /**
   * How long `close()` waits for the calls it cancelled and their handlers, and for the HTTP
   * requests that `fetch` answers; 30 seconds by default.
   */
  shutdownTimeoutMs?: number;
  /** Answers HTTP requests for another host than the connection's with 421; true by default. */
  misdirectedRequestCheck?: boolean;
  /**
   * When clients prove their address before the server keeps state for them, which costs them a
   * round trip: `"always"`, or once more than `aboveRate` connect per second. Never by default.
   */
  addressValidation?: "always" | { aboveRate: number };
  /** The networks of UDP load balancers that send PROXY headers, such as `["10.0.0.0/8"]`. */
  trustedUdpProxies?: readonly string[];
  /** The networks of TCP load balancers that send PROXY headers. */
  trustedTcpProxies?: readonly string[];
}

export interface ListenOptions {
  /** An IP address or a name of this host; `"::"`, every address, by default. */
  host?: string;
  /** The UDP port; a free one by default. */
  port?: number;
  /** The TCP port; the number of the UDP port by default. */
  tcpPort?: number;
  /** False leaves out the TCP port, and with it clients on networks that block UDP. */
  tcp?: boolean;
}

export interface ServerAddress {
  host: string;
  /** The UDP port. */
  port: number;
  /** The TCP port, or undefined without one. */
  tcpPort: number | undefined;
}

/** A TrevRPC server, on trevrpc-rust. */
export class Server {
  private constructor();

  /**
   * Serves `service`, a service descriptor of protobuf-es, with `implementation`. The
   * server must not listen yet. Returns the server.
   */
  addService<S extends DescService>(
    service: S,
    implementation: ServiceImplementation<S>,
    options?: ServiceOptions,
  ): this;
  /**
   * Starts serving, and resolves once clients can connect. The server then keeps the process
   * running until it is closed, which also makes a `listen()` that is not done reject. It can listen
   * once.
   */
  listen(options?: ListenOptions): Promise<ServerAddress>;
  /**
   * Presents other certificates to clients that connect from now on, such as renewed ones, in place of
   * all that the server has, those of `serverNames` too. Throws for invalid ones, and then the server
   * keeps those that it has.
   */
  setCertificate(tls: ServerCertificates): void;
  /**
   * Answers the TLS-ALPN-01 challenges (RFC 8737) of an ACME certificate authority for `serverName` with
   * this certificate, which an ACME client makes, until `removeAcmeChallenge()`. Only connections that
   * offer the protocol of these challenges, `acme-tls/1`, and no other see it. The server must listen
   * on TCP, on port 443 as clients on the internet see it.
   */
  setAcmeChallenge(serverName: string, tls: ServerIdentity): void;
  /** Fails the challenges for `serverName` again, as before `setAcmeChallenge()`. */
  removeAcmeChallenge(serverName: string): void;
  /**
   * The development certificate now, or undefined without one: the hashes of it and of the one
   * that replaces it, for `ConnectOptions.serverCertificateHashes`, and both in PEM, for
   * `ClientTlsOptions.ca`.
   */
  readonly developmentCertificate:
    | { readonly hashes: WebTransportCertificateHash[]; readonly pem: string }
    | undefined;
  /**
   * Stops the server: cancels the calls that run, whose contexts' signals abort, and resolves once
   * their handlers are done, finally blocks included, or `shutdownTimeoutMs` passed. What handlers
   * use, such as a database pool, can be closed then. A handler that awaits this waits for itself,
   * until the timeout.
   */
  close(): Promise<void>;
  /**
   * Resolves once the server stopped, when `close()` does. Rejects at once if it stopped because it
   * failed; `close()` waits for the handlers first and then rejects too.
   */
  readonly closed: Promise<void>;
}

/** How bad something is that the runtime logs. */
export type RuntimeLogLevel = "error" | "warn" | "info" | "debug";

/** Something that the runtime logs. */
export interface RuntimeLogEvent {
  readonly level: RuntimeLogLevel;
  /** Where in the runtime it happened, such as `trevrpc::connections`. */
  readonly target: string;
  readonly message: string;
  /**
   * What the message is about, such as the `peer` and the `error`, as text. Clients choose some of it,
   * such as the method they called, so escape what could add lines to a log.
   */
  readonly fields: Readonly<Record<string, string>>;
}

/** Options of `setRuntimeLog()`. */
export interface RuntimeLogOptions {
  /** The least bad events that are logged; `"warn"` by default. `"none"` logs nothing. */
  level?: RuntimeLogLevel | "none";
  /**
   * Is called with each event, on the event loop, soon after it happened; writes it to the `console` by
   * default. What it throws is an uncaught exception.
   */
  log?: (event: RuntimeLogEvent) => void;
}

/**
 * Sets how TrevRPC's runtime logs what no call can report, in place of what was set before: a missing
 * or invalid PROXY header from a trusted proxy, connections that could not be accepted, a shutdown
 * that took too long, browser sessions that were not admitted in time, calls that failed with an internal
 * error, and as `"debug"` each QUIC or TLS handshake that failed and each connection that opens and
 * closes. Warnings and errors go to the `console` without this.
 *
 * It is a setting of the process, for its clients too, as they all share the runtime. Of several
 * threads that use TrevRPC, the last one that called this gets the events, or else the first one.
 * If more than a thousand events wait for the event loop, the runtime leaves out the others and logs
 * how many. Throws for invalid options.
 */
export function setRuntimeLog(options?: RuntimeLogOptions): void;

/** Returns a server without services that does not listen yet. Throws for invalid options. */
export function createServer(options: ServerOptions): Server;
