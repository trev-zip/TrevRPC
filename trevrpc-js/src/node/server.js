// The TrevRPC server for Node.js, `trevrpc/server`: trevrpc-rust serves, and the handlers run here,
// on the same addon and call internals as the client of Node.js.
import { lookup } from "node:dns/promises";
import { isIP } from "node:net";
import { setImmediate as nextTurn } from "node:timers/promises";

import { deferred } from "../async.js";
import { codecsOf } from "../codecs.js";
import { checkFrameLength, marshalMessage, unmarshalMessage } from "../framing.js";
import { interceptorList, runFinishes } from "../interceptor.js";
import { DefaultMaxFrameSize } from "../limits.js";
import { Delivery, kindName, methodPath, methodSettings } from "../method-options.js";
import {
  Code,
  TrevRpcError,
  failedPrecondition,
  internal,
  invalidArgument,
  statusError,
  unavailable,
} from "../status.js";
import { requestValidation } from "../validator.js";
import { Admission } from "./admission.js";
import { checkAuthorized } from "./authorizer.js";
import { CancelReason, Sent, checked, nativeBridge, reportUncaught } from "./bridge.js";
import { bytesList, bytesOf, nativeCompression } from "./channel.js";
import { AuthorizationContext, CallContext, addressOf } from "./context.js";
import { HttpExchange } from "./http.js";
import { Incoming } from "./incoming.js";
import { Forever, hold, release } from "./keep-alive.js";
import { Outgoing } from "./outgoing.js";
import { methodOptions } from "./session.js";
import { Turns } from "./turns.js";
import { marshalStatus } from "./wire.js";

// What handlers throw and read, so that a server needs no other package.
export { bearerToken } from "../bearer.js";
export { Code, TrevRpcError, codeName } from "../status.js";
export { bearerAuthorizer, chainAuthorizers, metadataAuthorizer } from "./authorizer.js";
export { setRuntimeLog } from "./bridge.js";
export { createRateLimit } from "./rate-limit.js";

/** The names of the addon's limits and timeouts, which pass through; see `NativeServerOptions`. */
const LimitOptions = Object.freeze([
  "maxFrameSize",
  "maxConnections",
  "maxStreamsPerConnection",
  "maxConcurrentRequests",
  "maxStreamMessages",
  "maxStreamBodySize",
  "streamCompressionMemory",
  "misdirectedRequestCheck",
]);

/** The addon's timeouts, by the names of the options, which give them in milliseconds. */
const TimeoutOptions = Object.freeze({
  initialRequestTimeoutMs: "initialRequestTimeout",
  streamIdleTimeoutMs: "streamIdleTimeout",
  connectionIdleTimeoutMs: "connectionIdleTimeout",
  shutdownTimeoutMs: "shutdownTimeout",
});

/** Returns a server without services; see ServerOptions in server.d.ts. */
export function createServer(options = {}) {
  return new Server(options);
}

export class Server {
  #bridge;
  #options;
  #native;
  #id;
  #development;
  /** Whether it listens on TCP, once it listens. */
  #isTcp = false;
  #authorizer;
  #admit;
  #interceptors;
  #validator;
  #metrics;
  #onError;
  #fetch;
  #maxFrameSize;
  /** The methods, by the index their calls name, and by their path. */
  #routes = [];
  #routesByPath = new Map();
  #closed = deferred();
  /** Whether listen() was called and did not fail. */
  #isListening = false;
  /** When close() was first called, by performance.now(), once it was. */
  #closingAt;
  /** The handlers and authorizers that run, of cancelled calls too, and the most that may. */
  #running = 0;
  #maxRunning;
  /** The HTTP requests that `fetch` answers, those that were given up too. */
  #exchanges = 0;
  /** The sessions that `admit` decides on, those that were given up too, and the most that may be. */
  #admitting = 0;
  #maxAdmitting;
  /** Settles once no handler runs, while the stopped server waits for that. */
  #idle;
  /** Settles once the stopped server waited for its handlers; see #handlersDone(). */
  #waited;

  /**
   * Settles once the server stopped and its handlers are done, or had `shutdownTimeoutMs` for it.
   * Rejects at once if the server stopped because it failed.
   */
  closed = this.#closed.promise;

  constructor(options) {
    const {
      tls,
      developmentCertificate,
      clientCertificates,
      authorizer,
      interceptors,
      validator,
      metrics,
      onError,
      fetch,
    } = options;
    if ((tls === undefined) === (developmentCertificate === undefined)) {
      throw invalidArgument("a server needs either tls or developmentCertificate");
    }
    if (tls != null && (tls.cert === undefined || tls.key === undefined)) {
      throw invalidArgument("tls needs a cert and a key");
    }
    if (authorizer !== undefined && typeof authorizer !== "function") {
      throw invalidArgument("authorizer must be a function");
    }
    if (fetch !== undefined && typeof fetch !== "function") {
      throw invalidArgument("fetch must be a function");
    }
    checkClientCertificates(clientCertificates);
    const admit = options.webTransport?.admit;
    if (admit !== undefined && typeof admit !== "function") {
      throw invalidArgument("webTransport.admit must be a function");
    }
    checkMetrics(metrics);
    this.#bridge = nativeBridge();
    this.#options = options;
    this.#authorizer = authorizer;
    this.#admit = admit;
    this.#interceptors = interceptorList(interceptors, "interceptors");
    this.#validator = validator;
    this.#metrics = metrics;
    this.#fetch = fetch;
    this.#onError = onError ?? ((error) => console.error(error));
    this.#maxFrameSize = options.maxFrameSize ?? DefaultMaxFrameSize;
    if (developmentCertificate !== undefined) {
      const hosts = Array.isArray(developmentCertificate) ? developmentCertificate : [];
      this.#development = checked(() => new this.#bridge.addon.NativeDevelopmentCertificate(hosts));
    }
    this.closed.catch(() => {});
  }

  /**
   * Serves `service`, a service descriptor of protobuf-es, with the methods of
   * `implementation`, named by their `localName`. A method it lacks is Unimplemented. `options` can
   * have interceptors, which run after the server's, and a validator of its own. A service of
   * protoc-gen-trevrpc-js decodes and encodes its messages with their generated codecs.
   */
  addService(service, implementation, options = {}) {
    if (service?.kind !== "service" || !Array.isArray(service.methods)) {
      throw invalidArgument("addService needs a protobuf-es service descriptor");
    }
    if (this.#native !== undefined) {
      throw failedPrecondition("add services before the server listens");
    }
    const interceptors = [
      ...this.#interceptors,
      ...interceptorList(options.interceptors, "interceptors"),
    ];
    const validator = options.validator ?? this.#validator;
    const codecs = codecsOf(service);
    for (const method of service.methods) {
      const handler = implementation[method.localName];
      if (handler == null) {
        continue;
      }
      if (typeof handler !== "function") {
        throw invalidArgument(`${service.typeName}.${method.localName} must be a function`);
      }
      const path = methodPath(service, method);
      if (this.#routesByPath.has(path)) {
        throw invalidArgument(`${path} is served already`);
      }
      const settings = methodSettings(method);
      const route = {
        path,
        service: service.typeName,
        name: method.name,
        kind: settings.kind,
        descriptor: method,
        settings,
        handler: handler.bind(implementation),
        interceptors,
        requestType: method.input,
        responseType: method.output,
        requestCodec: codecs.get(method.input),
        responseCodec: codecs.get(method.output),
        validate: requestValidation(validator, method.input),
      };
      this.#routes.push(route);
      this.#routesByPath.set(path, route);
    }
    return this;
  }

  /**
   * Listens on `host`, all addresses by default, on UDP port `port`, and on the same TCP port or
   * `tcpPort`, unless `tcp` is false. Resolves with the ports once it accepts connections. The
   * server keeps the process running until it is closed.
   */
  async listen({ host = "::", port = 0, tcpPort, tcp = true } = {}) {
    if (this.#isListening || this.#closingAt !== undefined) {
      throw failedPrecondition("the server listens already or was closed");
    }
    this.#isListening = true;
    let address;
    try {
      const ip = isIP(host) === 0 ? (await lookup(host)).address : host;
      this.#checkOpen();
      this.#start();
      address = await this.#bind(ip, port, tcp, tcpPort);
    } catch (error) {
      this.#isListening = false;
      if (this.#closingAt !== undefined) {
        // close() waits for this attempt, after which nothing runs.
        this.#stopped();
      }
      throw error;
    }
    // Closed meanwhile, it stops again.
    this.#checkOpen();
    return address;
  }

  #checkOpen() {
    if (this.#closingAt !== undefined) {
      throw failedPrecondition("the server was closed");
    }
  }

  /** Has the addon's server listen, and settles `closed` once it stopped. */
  async #bind(host, port, tcp, tcpPort) {
    const end = () => {
      this.#bridge.forget(id);
      release();
    };
    const id = this.#bridge.register({
      done: async () => {
        await this.#handlersDone();
        end();
        this.#stopped();
      },
      failed: (error) => {
        end();
        this.#stopped(error);
      },
    });
    hold();
    try {
      const [udp, tcpListening] = await this.#bridge.operation((operation) =>
        checked(() => this.#native.listen(operation, id, host, port, tcp, tcpPort)),
      );
      this.#isTcp = tcpListening !== 0;
      return { host, port: udp, tcpPort: tcpListening === 0 ? undefined : tcpListening };
    } catch (error) {
      end();
      throw error;
    }
  }

  /**
   * Waits until no handler runs, for what is left of the shutdown timeout at the most, and reports
   * those that still run then. The addon waited for the calls, but one that was cancelled is over
   * for it before its handler is.
   */
  #handlersDone() {
    return (this.#waited ??= this.#waitForHandlers());
  }

  async #waitForHandlers() {
    if (!this.#hasHandlers) {
      return;
    }
    const timeout = this.#native.shutdownTimeout ?? Infinity;
    const now = performance.now();
    // It also stops by itself, if the system closes its socket.
    const left = (this.#closingAt ?? now) + timeout - now;
    this.#idle = deferred();
    // With no time left too, so that handlers that end as soon as they are cancelled can do so.
    const wait = Math.min(Math.max(left, 0), Forever);
    const timer = setTimeout(() => this.#idle.resolve(), wait);
    await this.#idle.promise;
    clearTimeout(timer);
    if (this.#hasHandlers) {
      const count = this.#running + this.#exchanges;
      const what = `handlers that still ran: ${count}`;
      this.#report(new Error(`the server closed after ${timeout} ms without waiting for ${what}`));
    }
  }

  get #hasHandlers() {
    return this.#running > 0 || this.#exchanges > 0;
  }

  /** A handler is done, and perhaps the last one that the server waits for. */
  #handlerDone() {
    if (!this.#hasHandlers) {
      this.#idle?.resolve();
    }
  }

  /** Settles `closed`: the server runs no more, because of `error` if it failed. */
  #stopped(error) {
    this.#bridge.forget(this.#id);
    if (error === undefined) {
      this.#closed.resolve();
    } else {
      this.#closed.reject(error);
    }
  }

  /** Makes the addon's server, once. */
  #start() {
    if (this.#native !== undefined) {
      return;
    }
    const options = this.#options;
    const { webTransport = false, tls, clientCertificates } = options;
    const origins = webTransport === true ? [] : (webTransport.allowedOrigins ?? []);
    const settings = {
      webTransport: webTransport !== false,
      authorize: this.#authorizer !== undefined,
      fetch: this.#fetch !== undefined,
      // Each is an event for every call, so only those that somebody hears of.
      reportStarts: this.#metrics?.callStarted != null,
      reportEnds: this.#metrics?.callFinished != null,
      path: options.path,
      allowedOrigins: origins === "*" ? undefined : [...origins],
      admit: this.#admit !== undefined,
      earlyData: options.earlyData === true,
      multipath: options.multipath !== false,
      congestionController: options.congestionController,
      fieldCompression: options.fieldCompression !== false,
      compression: nativeCompression(options.compression),
      trustedUdpProxies: options.trustedUdpProxies ?? [],
      trustedTcpProxies: options.trustedTcpProxies ?? [],
      addressValidationRate:
        options.addressValidation === "always" ? 0 : options.addressValidation?.aboveRate,
      clientCertificates:
        clientCertificates === undefined
          ? undefined
          : {
              ca: bytesList(clientCertificates.ca),
              required: clientCertificates.required !== false,
            },
    };
    for (const name of LimitOptions) {
      settings[name] = options[name];
    }
    for (const [name, addonName] of Object.entries(TimeoutOptions)) {
      settings[addonName] = options[name];
    }
    const id = this.#bridge.register(this);
    try {
      this.#native = checked(
        () =>
          new this.#bridge.addon.NativeServer(
            this.#bridge.native,
            id,
            settings,
            tls == null ? undefined : identityOf(tls),
            this.#development,
            this.#routes.map(({ path, descriptor, settings: method }) =>
              methodOptions(
                path,
                { request: descriptor.input.typeName, response: descriptor.output.typeName },
                method,
              ),
            ),
          ),
      );
    } catch (error) {
      this.#bridge.forget(id);
      throw error;
    }
    this.#id = id;
    this.#maxRunning = this.#native.maxConcurrentRequests ?? Infinity;
    this.#maxAdmitting = this.#native.maxConnections ?? Infinity;
  }

  /**
   * Presents other certificates to the clients that connect from now on, such as renewed ones, in place
   * of all that it has.
   */
  setCertificate(tls) {
    this.#checkOwnCertificate();
    if (tls == null) {
      throw invalidArgument("setCertificate needs a cert and a key");
    }
    const { NativeServer } = this.#bridge.addon;
    checked(() => {
      const identity = identityOf(tls);
      if (this.#native === undefined) {
        NativeServer.checkIdentity(identity);
        this.#options = { ...this.#options, tls };
      } else {
        this.#native.setIdentity(identity);
      }
    });
  }

  /**
   * Answers the TLS-ALPN-01 challenges of an ACME certificate authority for `serverName` with this
   * certificate, until removeAcmeChallenge(). No other connection sees it.
   */
  setAcmeChallenge(serverName, tls) {
    this.#checkOwnCertificate();
    if (!this.#isTcp) {
      throw failedPrecondition("challenges come over TCP, where the server does not listen");
    }
    checked(() => this.#native.setChallenge({ name: serverName, ...certificateOf(tls) }));
  }

  /** Fails the challenges for `serverName` again. */
  removeAcmeChallenge(serverName) {
    this.#checkOwnCertificate();
    checked(() => this.#native?.removeChallenge(serverName));
  }

  #checkOwnCertificate() {
    if (this.#options.tls === undefined) {
      throw failedPrecondition("the server has a development certificate");
    }
  }

  /** The hashes and PEM of the development certificate now, or undefined without one. */
  get developmentCertificate() {
    if (this.#development === undefined) {
      return undefined;
    }
    return {
      hashes: this.#development.hashes().map((value) => ({ algorithm: "sha-256", value })),
      pem: this.#development.pem(),
    };
  }

  /**
   * Stops accepting calls, cancels those that run, and resolves once the server stopped and their
   * handlers are done, which it waits for until `shutdownTimeoutMs` passed.
   */
  async close() {
    this.#closingAt ??= performance.now();
    if (this.#isListening) {
      // Not made yet while listen() looks its host up, which then goes no further.
      this.#native?.stop();
    } else {
      // Closed before it listened, which it then never does.
      this.#stopped();
    }
    try {
      await this.closed;
    } finally {
      // Not waited for yet if the server failed.
      await this.#handlersDone();
    }
  }

  // Events, which the bridge calls.

  /** A browser asks for a session, from a page of an origin that is allowed. */
  admit(id, arrived) {
    const admission = new Admission(this.#bridge, id, arrived, (error) => this.#report(error));
    this.#bridge.adopt(id, admission);
    void this.#decide(admission);
  }

  /**
   * Runs `admit` for a session, unless it is busy with as many as there may be connections. Each that
   * waits has one, which goes with its client, but `admit` goes on until it notices. close() does not
   * wait for it, as nothing comes of its answer then.
   */
  async #decide(admission) {
    if (this.#admitting >= this.#maxAdmitting) {
      // Those that were given up along with the arrival of this one may just be ending.
      await nextTurn();
      if (this.#admitting >= this.#maxAdmitting) {
        admission.refuse();
        return;
      }
    }
    this.#admitting += 1;
    try {
      await admission.run(this.#admit);
    } finally {
      this.#admitting -= 1;
    }
  }

  /** A call arrived that has to be authorized, perhaps of a method that the server does not have. */
  authorize(arrived) {
    const { id, path, rpcKind } = arrived;
    const method = this.#routesByPath.get(path) ?? unknownMethod(path);
    // The kind is the one that the client named, whatever that of the method is.
    const context = new AuthorizationContext(
      this.#bridge.native,
      { ...method, kind: kindName(rpcKind) },
      arrived,
    );
    const authorization = new Authorization(this.#bridge, id, context, (error) =>
      this.#report(error, context),
    );
    this.#bridge.adopt(id, authorization);
    void this.#run(authorization, this.#authorizer);
  }

  /** A call arrived, which `authorization` accepted if that kept something for its handler. */
  call(arrived, authorization) {
    const route = this.#routes[arrived.route];
    const context = new CallContext(this.#bridge, route, arrived, authorization?.take());
    const call = new ServerCall(this.#bridge, route, context, arrived, {
      maxFrameSize: this.#maxFrameSize,
      idles: this.#options.streamIdleTimeoutMs > 0,
      onError: (error) => this.#report(error, context),
    });
    this.#bridge.adopt(arrived.id, call);
    void this.#run(call, arrived.body);
  }

  /**
   * Runs a call or an authorization with `input`, unless too many run. The addon limits the calls, of
   * which a cancelled one is over at once, but its handler goes on until it notices.
   */
  async #run(call, input) {
    if (this.#running >= this.#maxRunning) {
      // Those that were cancelled along with the arrival of this call may just be ending.
      await nextTurn();
      if (this.#running >= this.#maxRunning) {
        // As the addon refuses one.
        call.refuse(unavailable("too many concurrent RPCs"));
        return;
      }
    }
    this.#running += 1;
    try {
      await call.run(input);
    } finally {
      this.#running -= 1;
      this.#handlerDone();
    }
  }

  /** A call started, of which `metrics` wants to hear. */
  callStarted(report) {
    this.#measure("callStarted", this.#reported(report));
  }

  /** A call ended, of which `metrics` wants to hear. */
  callFinished(report) {
    const { responseBytes, elapsedMs, code, message } = report;
    const call = { ...this.#reported(report), responseBytes, elapsedMs, code, message };
    this.#measure("callFinished", call);
  }

  /** What `metrics` is told of a call, whether it started or ended. */
  #reported(report) {
    const { id, path, registered, rpcKind, transport, requestBytes, unreported } = report;
    const { service, name } = (registered && this.#routesByPath.get(path)) || namesOf(path);
    return {
      id,
      method: path,
      service,
      name,
      registered,
      kind: kindName(rpcKind),
      transport,
      remoteAddress: addressOf(report),
      requestBytes,
      unreported,
    };
  }

  #measure(callback, call) {
    try {
      this.#metrics[callback](call);
    } catch (error) {
      this.#report(error);
    }
  }

  /** An HTTP request that is no call arrived. */
  request(id, head) {
    const exchange = new HttpExchange(this.#bridge, id, head, (error) => this.#report(error));
    this.#bridge.adopt(id, exchange);
    void this.#answer(exchange);
  }

  /** Runs `fetch` for a request. */
  async #answer(exchange) {
    this.#exchanges += 1;
    try {
      await exchange.run(this.#fetch);
    } finally {
      this.#exchanges -= 1;
      this.#handlerDone();
    }
  }

  /** Reports an error that a client is only told of as an internal one. */
  #report(error, context) {
    try {
      this.#onError(error, context);
    } catch (thrown) {
      reportUncaught(thrown);
    }
  }
}

/** The addon's certificates of the `tls` option. */
function identityOf({ serverNames = {}, ...tls }) {
  return {
    ...certificateOf(tls),
    serverNames: Object.entries(serverNames).map(([name, named]) => ({
      name,
      ...certificateOf(named),
    })),
  };
}

function certificateOf({ cert, key }) {
  if (cert === undefined || key === undefined) {
    throw invalidArgument("a certificate needs a cert and a key");
  }
  return { cert: bytesOf(cert), key: bytesOf(key) };
}

/**
 * Throws unless `clientCertificates`, from the options of a server, names authorities, so that no mistake
 * in it lets every client in. The addon checks the authorities themselves.
 */
function checkClientCertificates(clientCertificates) {
  if (clientCertificates === undefined) {
    return;
  }
  const { ca, required } = clientCertificates ?? {};
  if (ca == null) {
    throw invalidArgument("clientCertificates needs a ca");
  }
  if (required !== undefined && typeof required !== "boolean") {
    throw invalidArgument("clientCertificates.required must be a boolean");
  }
}

/** Throws unless `metrics`, from the options of a server, is an object with the callbacks it may have. */
function checkMetrics(metrics) {
  if (metrics === undefined) {
    return;
  }
  const callbacks = [metrics?.callStarted, metrics?.callFinished].filter((value) => value != null);
  if (callbacks.length === 0 || callbacks.some((callback) => typeof callback !== "function")) {
    throw invalidArgument("metrics must have a callStarted or a callFinished function");
  }
}

/** What an authorizer is told of a method that the server does not have. */
function unknownMethod(path) {
  return { path, ...namesOf(path), descriptor: undefined };
}

/** The names of the service and method that a client called, both empty for a path with neither. */
function namesOf(path) {
  const slash = path.lastIndexOf("/");
  return { service: path.slice(1, Math.max(slash, 1)), name: path.slice(slash + 1) };
}

/**
 * The status that an error, which a handler, interceptor or authorizer threw, fails its call with.
 * `onError` hears of one that is no status, and the client learns only that it failed.
 */
function failure(error, context, onError) {
  if (error instanceof TrevRpcError && error.code !== Code.Ok) {
    return error;
  }
  if (context.cancelled === undefined) {
    onError(error);
  }
  return internal("internal server error", error);
}

/** Encodes the status of an error, without what of it does not encode, which `onError` hears of. */
function encodeStatus(error, onError) {
  try {
    return marshalStatus(error);
  } catch (thrown) {
    onError(thrown);
    return marshalStatus(statusError(error.code, error.statusMessage));
  }
}

/** One call that a server has to authorize: runs its authorizer, and answers whether it may go on. */
class Authorization {
  #bridge;
  #id;
  #context;
  #onError;
  #ended = false;

  constructor(bridge, id, context, onError) {
    this.#bridge = bridge;
    this.#id = id;
    this.#context = context;
    this.#onError = onError;
  }

  async run(authorizer) {
    if (this.#ended) {
      return;
    }
    const context = this.#context;
    try {
      checkAuthorized(await authorizer(context));
    } catch (thrown) {
      this.refuse(failure(thrown, context, this.#onError));
      return;
    }
    if (this.#ended) {
      return;
    }
    this.#ended = true;
    // Those of a call that never gets to a handler go when the addon says so.
    const keeps = context.hasValues;
    if (!keeps) {
      this.#bridge.forget(this.#id);
    }
    this.#bridge.native.authorize(this.#id, keeps, undefined);
  }

  refuse(error) {
    if (this.#ended) {
      return;
    }
    this.#ended = true;
    this.#bridge.forget(this.#id);
    this.#bridge.native.authorize(this.#id, false, encodeStatus(error, this.#onError));
  }

  /** Hands over what the authorizer found, for the call's handler. */
  take() {
    this.#bridge.forget(this.#id);
    return this.#context.values;
  }

  // Events.

  /** The call ended before the authorizer did, or was accepted and gets to no handler. */
  cancelled(reason, failure) {
    this.#bridge.forget(this.#id);
    if (!this.#ended) {
      this.#ended = true;
      this.#context.cancel(reason, failure);
    }
  }
}

/** One call to a server: runs its handler, and answers with what that returns. */
class ServerCall {
  #bridge;
  #native;
  #id;
  #route;
  #context;
  #maxFrameSize;
  #onError;
  /** The requests of a method that streams them. */
  #incoming;
  /** The responses of a method that streams them. */
  #outgoing;
  /** The iterator over the responses of a method that streams them, once it has one. */
  #responses;
  /** Settles once `#responses` ran its finally blocks, after the call was given up. */
  #left;
  /** Settles once the call takes messages again, while it does not. */
  #room;
  #turns = new Turns();
  #ended = false;
  #isTouched = false;

  constructor(bridge, route, context, { id }, { maxFrameSize, idles, onError }) {
    this.#bridge = bridge;
    this.#native = bridge.native;
    this.#id = id;
    this.#route = route;
    this.#context = context;
    this.#maxFrameSize = maxFrameSize;
    this.#onError = onError;
    if (route.settings.streamsRequest) {
      // The addon reads ahead of the handler, so it has to be told when that waits.
      const awaits = idles ? (message) => this.#awaits(message) : undefined;
      this.#incoming = new Incoming(bridge.native, id, (body) => this.#decode(body), awaits);
    }
    if (route.settings.streamsResponse) {
      const isReliable = route.settings.responseDelivery === Delivery.Reliable;
      this.#outgoing = new Outgoing(bridge.outbox, id, isReliable);
    }
  }

  /** Fails the call before any of the server's code sees it. */
  refuse(error) {
    this.#fail(error);
  }

  /**
   * Runs the interceptors and the handler, with the request in `body` unless it streams them, and
   * resolves once they are done. The server's own code runs in the async context that the call
   * adopted, once an interceptor had it do so.
   */
  async run(body) {
    if (this.#ended) {
      return;
    }
    const context = this.#context;
    const finishes = [];
    let error;
    try {
      if (this.#route.interceptors.length > 0) {
        await this.#intercept(finishes);
      }
      const response = this.#ended ? undefined : await context.run(() => this.#handle(body));
      if (!this.#ended) {
        // Before the end, so that a finish function can still ask about the call.
        context.run(runFinishes, finishes.splice(0), undefined);
        this.#succeed(response);
      }
    } catch (thrown) {
      error = context.run(failure, thrown, context, this.#onError);
    }
    error = context.cancelled ?? error;
    if (error !== undefined) {
      context.run(runFinishes, finishes, error);
      this.#fail(error);
    }
    // The client need not wait for this, but the handler is not done before.
    await this.#left;
  }

  /** Runs the interceptors until the call ends, and adds what they return to `finishes`. */
  async #intercept(finishes) {
    const context = this.#context;
    for (const interceptor of this.#route.interceptors) {
      const finish = await context.run(interceptor, context);
      if (finish != null) {
        if (typeof finish !== "function") {
          throw new TypeError("a server interceptor must return a function or nothing");
        }
        finishes.push(finish);
      }
      if (this.#ended) {
        return;
      }
    }
  }

  /** Runs the handler, and returns the encoded response of a call that has a single one. */
  async #handle(body) {
    const { handler, settings } = this.#route;
    const request = settings.streamsRequest
      ? new RequestStream(this.#incoming)
      : this.#decode(body);
    const result = handler(request, this.#context);
    if (settings.streamsResponse) {
      await this.#respondEach(await result);
      return undefined;
    }
    return this.#encode(await result);
  }

  /** Sends every message that `responses`, an iterable or async iterable, yields. */
  async #respondEach(responses) {
    const iterator =
      responses?.[Symbol.asyncIterator]?.() ?? responses?.[Symbol.iterator]?.() ?? undefined;
    if (iterator === undefined) {
      throw internalMistake(this.#route, "must return an iterable or async iterable of responses");
    }
    this.#responses = iterator;
    while (!this.#ended) {
      const { done, value } = await iterator.next();
      if (done) {
        return;
      }
      if (this.#ended) {
        break;
      }
      let wait;
      try {
        // Sending it fails too, such as for headers that are too large together.
        wait = this.#respond(value);
      } catch (thrown) {
        // The generator waits for its next turn, and what it started may wait for requests, so the
        // call ends before its handler does.
        const context = this.#context;
        const error = context.run(failure, thrown, context, this.#onError);
        this.cancelled(CancelReason.Failed, error);
        throw error;
      }
      if (wait !== undefined) {
        await wait;
      }
    }
    // The call was cancelled, and its handler is done once this is.
    await this.#leave();
  }

  /**
   * Has a generator run its finally blocks, once. One that waits for something does so afterwards.
   * Resolves once it did.
   */
  #leave() {
    this.#left ??= (async () => {
      try {
        await this.#context.run(() => this.#responses.return?.());
      } catch {
        // The call failed already.
      }
    })();
    return this.#left;
  }

  /** Sends a response message; returns what to await before the next one, if anything. */
  #respond(message) {
    const { responseType, responseCodec } = this.#route;
    let size;
    try {
      size = this.#bridge.outbox.encode(responseType, message, undefined, responseCodec);
    } catch (error) {
      throw this.#notEncoded(error);
    }
    checkFrameLength(size, this.#maxFrameSize);
    const context = this.#context;
    context.startResponse();
    const sent = this.#outgoing.send(context.messageOptions);
    const turn = sent === Sent.Closed ? undefined : this.#turns.taken(size);
    if (sent === Sent.Done) {
      return turn;
    }
    // A closed call is about to be cancelled, which has to be waited for too: a handler that goes on
    // meanwhile without waiting for anything would keep the event from being delivered.
    this.#room ??= deferred();
    const room = this.#room.promise;
    return turn === undefined ? room : room.then(() => turn);
  }

  /** Tells the addon that the handler waits for this request, or one before it. */
  #awaits(message) {
    if (!this.#ended) {
      this.#native.awaits(this.#id, message);
    }
  }

  #decode(body) {
    const { requestType, requestCodec, validate } = this.#route;
    const message = unmarshalMessage(requestType, body, requestCodec);
    validate?.(message);
    return message;
  }

  /** Encodes the response of a call that has a single one. */
  #encode(message) {
    const { responseType, responseCodec } = this.#route;
    let body;
    try {
      body = marshalMessage(responseType, message, undefined, responseCodec);
    } catch (error) {
      throw this.#notEncoded(error);
    }
    checkFrameLength(body.byteLength, this.#maxFrameSize);
    return body;
  }

  #notEncoded(error) {
    const { responseType } = this.#route;
    return internalMistake(this.#route, `returned no ${responseType.typeName}`, error);
  }

  #end() {
    this.#ended = true;
    this.#bridge.forget(this.#id);
  }

  #succeed(body) {
    this.#end();
    const context = this.#context;
    this.#bridge.outbox.flush();
    this.#native.succeed(this.#id, body, context.takeHeaders(), context.trailers);
  }

  #fail(error) {
    if (this.#ended) {
      return;
    }
    this.#end();
    this.#bridge.outbox.flush();
    this.#native.fail(this.#id, encodeStatus(error, this.#onError));
  }

  // Events.

  message(body) {
    this.#incoming.push(body, undefined);
    this.#touch();
  }

  ended({ error }) {
    this.#incoming.end(error);
    this.#touch();
  }

  #touch() {
    if (!this.#isTouched) {
      this.#isTouched = true;
      this.#bridge.touch(this);
    }
  }

  flush() {
    this.#isTouched = false;
    this.#incoming.flush();
  }

  room() {
    this.#room?.resolve();
    this.#room = undefined;
  }

  /** The call ended before its handler did: whatever the handler waits for or asks for fails. */
  cancelled(reason, failure) {
    const error = this.#context.cancel(reason, failure);
    this.#fail(error);
    this.#incoming?.fail(error);
    this.room();
    if (this.#responses !== undefined) {
      void this.#leave();
    }
  }
}

/** An error of the server's own code, which is reported and only named internal to the client. */
function internalMistake({ path }, what, cause) {
  return new TypeError(`the handler of ${path} ${what}`, { cause });
}

/** The requests of a call that streams them; see server.d.ts. */
class RequestStream {
  #incoming;

  constructor(incoming) {
    this.#incoming = incoming;
  }

  recv() {
    return this.#incoming.recv();
  }

  recvAvailable() {
    return this.#incoming.recvAvailable();
  }

  batches() {
    return iterate(() => this.#incoming.recvAvailable());
  }

  [Symbol.asyncIterator]() {
    return iterate(() => this.#incoming.recv());
  }
}

/** Iterates over what `receive` returns. Leaving the loop leaves the rest to other receives. */
function iterate(receive) {
  return {
    next: async () => {
      const value = await receive();
      return value === undefined ? { done: true, value: undefined } : { done: false, value };
    },
    [Symbol.asyncIterator]() {
      return this;
    },
  };
}
