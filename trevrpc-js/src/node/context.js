// What a server's authorizer, interceptors and handler know about their call, and do to it besides
// answering.
import { AsyncLocalStorage } from "node:async_hooks";

import { checkMessageOptions, supersedeSelection } from "../message-options.js";
import { normalizeMetadata } from "../metadata.js";
import { checkPriority } from "../priority.js";
import { cancelled, deadlineExceeded, failedPrecondition, unavailable } from "../status.js";
import { invalidArgument } from "../status.js";
import { CancelReason, checked } from "./bridge.js";
import { marshalMetadata, priorityCode, priorityOf, unmarshalMetadata } from "./wire.js";

/** What ends a call before its handler does, by the reason, or `refusal` if that is Refused. */
function cancellation(reason, refusal) {
  switch (reason) {
    case CancelReason.Refused:
      return refusal;
    case CancelReason.Deadline:
      return deadlineExceeded("RPC deadline exceeded");
    case CancelReason.ConnectionLost:
      return unavailable("the client's connection was lost");
    case CancelReason.Shutdown:
      return unavailable("the server is shutting down");
    default:
      return cancelled("the client cancelled the call");
  }
}

/** What is known of a call as it arrives, and how it ends. server.d.ts documents the contexts. */
class ArrivedContext {
  #native;
  #id;
  #method;
  #transport;
  #earlyData;
  #encodedMetadata;
  #metadata;
  #deadline;
  #controller;
  #cancelled;
  #values;
  #clientCertificates;

  /** `values` are those of the context before this one, if the call had one. */
  constructor(native, method, { id, metadata, timeoutMs, transport, earlyData }, values) {
    this.#native = native;
    this.#id = id;
    this.#method = method;
    this.#transport = transport;
    this.#earlyData = earlyData;
    this.#encodedMetadata = metadata;
    this.#deadline = timeoutMs < 0 ? undefined : performance.now() + timeoutMs;
    this.#values = values;
  }

  get method() {
    return this.#method.path;
  }

  get service() {
    return this.#method.service;
  }

  get name() {
    return this.#method.name;
  }

  get kind() {
    return this.#method.kind;
  }

  get descriptor() {
    return this.#method.descriptor;
  }

  get metadata() {
    return (this.#metadata ??= unmarshalMetadata(this.#encodedMetadata));
  }

  get transport() {
    return this.#transport;
  }

  get earlyData() {
    return this.#earlyData;
  }

  get clientCertificates() {
    this.keepClientCertificates();
    if (this.#clientCertificates === undefined) {
      // Not an empty list, which says that the client has none.
      throw this.#cancelled ?? cancelled("the call is over");
    }
    return this.#clientCertificates;
  }

  get signal() {
    if (this.#controller === undefined) {
      this.#controller = new AbortController();
      if (this.#cancelled !== undefined) {
        this.#controller.abort(this.#cancelled);
      }
    }
    return this.#controller.signal;
  }

  get timeRemainingMs() {
    return this.#deadline === undefined
      ? undefined
      : Math.max(0, this.#deadline - performance.now());
  }

  get values() {
    return (this.#values ??= new Map());
  }

  // For server.js. server.d.ts leaves these out.

  /** Whether anything is in `values`. */
  get hasValues() {
    return this.#values !== undefined && this.#values.size > 0;
  }

  /** Gets the certificates of the client from the addon, which forgets them with the call. */
  keepClientCertificates() {
    this.#clientCertificates ??= certificatesOf(this.#native, this.#id);
  }

  /** What ended the call before its handler or authorizer did, if anything. */
  get cancelled() {
    return this.#cancelled;
  }

  /**
   * Ends the call before its handler or authorizer does, for a reason of CancelReason and with the
   * error that came with it, and returns what it ends with.
   */
  cancel(reason, refusal) {
    this.#cancelled = cancellation(reason, refusal);
    this.#controller?.abort(this.#cancelled);
    return this.#cancelled;
  }
}

/** The context of a call that is to be authorized. */
export class AuthorizationContext extends ArrivedContext {
  #address;

  constructor(native, method, arrived) {
    super(native, method, arrived);
    this.#address = addressOf(arrived);
  }

  get remoteAddress() {
    return this.#address;
  }
}

/** The context of a call that has a handler. ServerCall in server.js drives it. */
export class CallContext extends ArrivedContext {
  #native;
  #outbox;
  #id;
  #headers;
  #headersSent = false;
  #trailers;
  #messageOptions;
  #address;
  /** Runs a function in the async context that the call adopted, if it did. */
  #run;
  /** What the addon knew about the call when it was cancelled. */
  #lastInfo;

  constructor({ native, outbox }, method, arrived, values) {
    super(native, method, arrived, values);
    this.#native = native;
    this.#outbox = outbox;
    this.#id = arrived.id;
  }

  get remoteAddress() {
    // Not from what the addon knows of the call, which takes a look at its connection's stats.
    return (this.#address ??= addressOf(
      this.#lastInfo ?? this.#native.callAddress(this.#id) ?? undefined,
    ));
  }

  get priority() {
    const code = this.#info?.priority;
    return code == null ? undefined : priorityOf(code);
  }

  connectionStats() {
    const stats = this.#info?.stats ?? { transport: this.transport };
    return Object.fromEntries(Object.entries(stats).filter(([, value]) => value != null));
  }

  requestsReceived() {
    const [
      datagrams = 0,
      messageStreams = 0,
      streamCompressed = 0,
      fieldCompressed = 0,
      compressed = 0,
    ] = this.#info?.received ?? [];
    return { datagrams, messageStreams, streamCompressed, fieldCompressed, compressed };
  }

  setResponseHeader(key, value) {
    if (this.#headersSent) {
      throw failedPrecondition("the response headers were sent");
    }
    this.#headers = { ...this.#headers, ...normalizeMetadata({ [key]: value }) };
  }

  setResponseMetadata(key, value) {
    this.#trailers = { ...this.#trailers, ...normalizeMetadata({ [key]: value }) };
  }

  sendHeaders() {
    if (!this.#headersSent) {
      const headers = this.takeHeaders();
      checked(() => this.#native.sendHeaders(this.#id, headers));
    }
  }

  setPriority(priority) {
    const checkedPriority = checkPriority(priority);
    if (checkedPriority === undefined) {
      throw invalidArgument("setPriority needs a priority");
    }
    this.#outbox.flush();
    this.#native.setPriority(this.#id, priorityCode(checkedPriority));
  }

  setMessageOptions(options) {
    this.#messageOptions = checkMessageOptions(options);
  }

  supersedeResponses(...filters) {
    const { beforeGroup, fromLayer } = supersedeSelection(filters);
    this.#outbox.flush();
    this.#native.supersede(this.#id, filters.length === 0, beforeGroup, fromLayer);
  }

  adoptAsyncContext() {
    this.#run = AsyncLocalStorage.snapshot();
  }

  /** What the addon knows about the call now, or knew at its end if that came before its handler's. */
  get #info() {
    return this.#lastInfo ?? this.#native.callInfo(this.#id) ?? undefined;
  }

  // For ServerCall. server.d.ts leaves these out.

  /** Calls `callback` with `args` in the async context that the call adopted. */
  run(callback, ...args) {
    return this.#run === undefined ? callback(...args) : this.#run(callback, ...args);
  }

  /** The headers to send now, encoded, or undefined for none. They are then sent. */
  takeHeaders() {
    if (this.#headersSent) {
      return undefined;
    }
    this.#headersSent = true;
    return marshalMetadata(this.#headers);
  }

  /** Sends the headers that are set. The addon sends none with the response that follows. */
  startResponse() {
    if (this.#headers !== undefined) {
      this.sendHeaders();
    }
    this.#headersSent = true;
  }

  get trailers() {
    return marshalMetadata(this.#trailers);
  }

  get messageOptions() {
    return this.#messageOptions;
  }

  cancel(reason, refusal) {
    // The addon forgets the call next, though its handler may go on for a while.
    this.#lastInfo = this.#info;
    this.keepClientCertificates();
    return super.cancel(reason, refusal);
  }
}

/**
 * The certificates of the client of the call or HTTP request `id`, in DER, or undefined once the addon
 * forgot that.
 */
export function certificatesOf(native, id) {
  const certificates = native.clientCertificates(id);
  return certificates === null ? undefined : Object.freeze(certificates);
}

/** The address of a client as the addon gives it. */
export function addressOf(info) {
  return info?.address == null ? undefined : { address: info.address, port: info.port };
}
