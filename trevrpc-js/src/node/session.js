// A client's connection over native QUIC or QMux over TLS, which trevrpc-rust runs, and the calls
// on it. To the Channel it is a session like a browser's WebTransport session, and to createClient()
// it is a call engine (see call-engine.js).
import { deferred } from "../async.js";
import { EarlyOk, checkTimeout } from "../call.js";
import { checkFrameLength, unmarshalMessage } from "../framing.js";
import { checkMessageOptions, supersedeSelection } from "../message-options.js";
import { Delivery } from "../method-options.js";
import { checkPriority } from "../priority.js";
import {
  TrevRpcError,
  cancelled,
  failedPrecondition,
  invalidArgument,
  unavailable,
} from "../status.js";
import { iterateCall, sendEach } from "../streaming.js";
import { Sent, checked, nativeBridge } from "./bridge.js";
import { Incoming } from "./incoming.js";
import { hold, release } from "./keep-alive.js";
import { Outgoing } from "./outgoing.js";
import { Turns } from "./turns.js";
import { marshalMetadata, priorityCode, unmarshalMetadata } from "./wire.js";

/** The numbers the addon has for how messages travel. */
const DeliveryCodes = Object.freeze({
  __proto__: null,
  [Delivery.Reliable]: 0,
  [Delivery.Droppable]: 1,
  [Delivery.Unreliable]: 2,
});

/** What the addon takes of a method, from its path, its message types and methodSettings(). */
export function methodOptions(path, types, settings) {
  return {
    path,
    kind: settings.rpcKind,
    requestType: types.request,
    responseType: types.response,
    requestDelivery: DeliveryCodes[settings.requestDelivery],
    responseDelivery: DeliveryCodes[settings.responseDelivery],
    compressRequests: settings.compress?.requests === true,
    compressResponses: settings.compress?.responses === true,
    streamRequests: settings.compressStream?.requests === true,
    streamResponses: settings.compressStream?.responses === true,
    earlyData: settings.earlyData,
    priority: settings.priority === undefined ? undefined : priorityCode(settings.priority),
  };
}

/** The addon's method of each `rpc` that createClient() made. */
const methods = new WeakMap();

function nativeMethod(bridge, rpc) {
  let method = methods.get(rpc);
  if (method === undefined) {
    const options = methodOptions(rpc.requestFields.method, rpc.types, rpc.settings);
    method = checked(() => new bridge.addon.ClientMethod(options));
    methods.set(rpc, method);
  }
  return method;
}

/**
 * Connects a session with the addon's `options`, whose calls carry the connection metadata of
 * `metadata`, a ConnectionMetadataSource. With `backups`, the addon's NativeBackupPaths, its QUIC
 * connections keep those. Aborting `signal` gives up. Whoever waits for it keeps the
 * process running, as a channel that nobody uses should not when it reconnects.
 */
export async function connectSession(options, metadata, backups, signal) {
  const bridge = nativeBridge();
  const closed = deferred();
  const id = bridge.register({ ended: ({ error }) => closed.resolve(error), flush() {} });
  const channel = new bridge.addon.NativeChannel(bridge.native, id);
  const current = metadata.current;
  try {
    await bridge.operation(
      (operation) =>
        checked(() =>
          channel.connect(
            operation,
            { ...options, connectionMetadata: marshalMetadata(current?.metadata) },
            backups,
          ),
        ),
      { signal, background: true },
    );
  } catch (error) {
    bridge.forget(id);
    // It may have connected just before it was cancelled.
    void bridge.operation((operation) => channel.close(operation));
    throw error;
  }
  return new NativeSession(bridge, channel, id, metadata, current, closed.promise);
}

export class NativeSession {
  #bridge;
  #channel;
  #id;
  #metadata;
  /** The connection metadata set that the addon has. */
  #sentMetadata;
  #isClosed = false;
  /** Resolves with the reason once the connection is lost. */
  closed;

  constructor(bridge, channel, id, metadata, sentMetadata, closed) {
    this.#bridge = bridge;
    this.#channel = channel;
    this.#id = id;
    this.#metadata = metadata;
    this.#sentMetadata = sentMetadata;
    this.closed = closed;
  }

  /**
   * Closes the connection, without the close code and reason, which only WebTransport has. The
   * process runs on until the server was told.
   */
  close() {
    if (this.#isClosed) {
      return;
    }
    this.#isClosed = true;
    this.#bridge.forget(this.#id);
    this.#bridge.outbox.flush();
    void this.#bridge.operation((operation) => this.#channel.close(operation));
  }

  /** The connection's stats, or undefined once it is lost. */
  stats() {
    const stats = this.#channel.stats();
    return stats == null ? undefined : withoutNulls(stats);
  }

  /** The bytes and datagrams of its QUIC connections, for the interop and bench clients. */
  wire() {
    const [bytesSent, bytesReceived, datagramsReceived] = this.#channel.wire();
    return { bytesSent, bytesReceived, datagramsReceived };
  }

  /** For a call of someone who is not createClient() on the Channel itself. */
  createBidirectionalStream() {
    return Promise.reject(
      failedPrecondition(
        "a channel over QUIC or QMux in Node.js opens no streams for others: create clients on the Channel itself, not on a transport that wraps it",
      ),
    );
  }

  /** Runs a unary call; see call-engine.js. */
  unary(rpc, body, options) {
    return new Promise((resolve, reject) => {
      const call = new UnaryCall(this.#bridge, rpc, options, resolve, reject);
      if (call.settled) {
        return;
      }
      this.#start(call, options.maxFrameSize, body, () =>
        this.#channel.unary(
          call.id,
          nativeMethod(this.#bridge, rpc),
          body,
          callNumbers(rpc, options),
          marshalMetadata(options.metadata),
          options.signal != null,
        ),
      );
    });
  }

  /** Runs a streaming call; see call-engine.js. */
  stream(rpc, body, options, timed, holdsEnd, limits) {
    const idles = limits?.idleTimeoutMs !== undefined;
    const call = new StreamingCall(this.#bridge, rpc, options, timed, idles);
    if (!call.settled) {
      this.#start(call, options.maxFrameSize, body, () =>
        this.#channel.stream(
          call.id,
          nativeMethod(this.#bridge, rpc),
          body,
          callNumbers(rpc, options),
          marshalMetadata(options.metadata),
          timed,
          holdsEnd,
          limits && [limits.messages ?? -1, limits.bodySize ?? -1, limits.idleTimeoutMs ?? -1],
        ),
      );
    }
    if (call.settled) {
      throw call.failure;
    }
    return call;
  }

  /** Starts `call` with `start()`, which returns whether there is a connection to run it on. */
  #start(call, maxFrameSize, body, start) {
    try {
      if (body !== undefined) {
        checkFrameLength(body.byteLength, maxFrameSize);
      }
      const current = this.#metadata.current;
      if (current !== this.#sentMetadata) {
        this.#channel.setConnectionMetadata(marshalMetadata(current?.metadata));
        this.#sentMetadata = current;
      }
      if (!start()) {
        call.fail(unavailable("the connection to the server was lost"));
      }
    } catch (error) {
      call.fail(
        error instanceof TrevRpcError ? error : invalidArgument(error?.message ?? error, error),
      );
    }
  }
}

function withoutNulls(object) {
  return Object.fromEntries(Object.entries(object).filter(([, value]) => value != null));
}

/** What the addon takes of a call's options: its timeout, priority and largest response. */
function callNumbers(rpc, options) {
  const { timeoutMs, maxFrameSize } = options;
  if (timeoutMs != null) {
    checkTimeout(timeoutMs);
  }
  const priority = checkPriority(options.priority) ?? rpc.priority;
  return [
    timeoutMs ?? -1,
    priority === undefined ? -1 : priorityCode(priority),
    Math.min(maxFrameSize, Number.MAX_SAFE_INTEGER),
  ];
}

/**
 * What a call has in common: its ID, the abort signal, and that it ends once. A call keeps the
 * process running until it ended.
 */
class NativeCall {
  #bridge;
  #signal;
  #onAbort;
  id;
  settled = false;

  constructor(bridge, options) {
    this.#bridge = bridge;
    this.id = bridge.register(this);
    hold();
    const { signal } = options;
    if (signal != null) {
      this.#signal = signal;
      this.#onAbort = () => this.cancel(signal.reason);
      signal.addEventListener("abort", this.#onAbort, { once: true });
    }
  }

  get bridge() {
    return this.#bridge;
  }

  /** Marks the end of the call; returns false if it ended before. */
  settle() {
    if (this.settled) {
      return false;
    }
    this.settled = true;
    this.#bridge.forget(this.id);
    release();
    this.#signal?.removeEventListener("abort", this.#onAbort);
    return true;
  }

  /** Cancels the call unless it ended: `reason` fails it, as it is if it is a TrevRpcError. */
  cancel(reason) {
    if (!this.settled) {
      this.#bridge.outbox.flush();
      this.#bridge.native.cancel(this.id);
      this.fail(reason instanceof TrevRpcError ? reason : cancelled("RPC cancelled", reason));
    }
  }
}

class UnaryCall extends NativeCall {
  #rpc;
  #options;
  #resolve;
  #reject;

  constructor(bridge, rpc, options, resolve, reject) {
    super(bridge, options);
    this.#rpc = rpc;
    this.#options = options;
    this.#resolve = resolve;
    this.#reject = reject;
    if (options.signal?.aborted) {
      this.cancel(options.signal.reason);
    }
  }

  fail(error) {
    if (this.settle()) {
      this.#reject(error);
    }
  }

  // Events.

  failed(error) {
    this.fail(error);
  }

  response(body, headers, trailers) {
    if (!this.settle()) {
      return;
    }
    try {
      const { onResponseHeaders, onResponseMetadata } = this.#options;
      onResponseHeaders?.(unmarshalMetadata(headers));
      const message = unmarshalMessage(this.#rpc.responseType, body, this.#rpc.responseCodec);
      onResponseMetadata?.(unmarshalMetadata(trailers));
      this.#resolve(message);
    } catch (error) {
      this.#reject(error);
    }
  }
}

/**
 * A streaming call, with the methods of the BidirectionalStreamingCall in client.js, which
 * documents them. The addon reads the responses ahead whether or not the request side is open, so
 * the final status is known as soon as the messages before it fit what it reads ahead.
 */
class StreamingCall extends NativeCall {
  #rpc;
  #maxFrameSize;
  /** Whether the addon is told when someone waits, as the call has an idle timeout. */
  #idles;
  #onResponseHeaders;
  #onResponseMetadata;
  #incoming;
  #outgoing;
  /** Adds up with the addon's clock to `performance.now()`, for a call that records arrivals. */
  #clock;
  /** The response headers, once known. */
  #headers;
  /** Who waits for the headers, if anyone. */
  #headersKnown;
  #status = deferred();
  /** Settles once the outcome is known, whatever it is. */
  #ended = deferred();
  /** `{ status, error }` of the final status, once it arrived. */
  #final;
  /** What ended the call out of order, such as an abort; undefined otherwise. */
  failure;
  /** What failed a message that waited to be sent, and with it the request side. */
  #sendFailure;
  #sendClosed = false;
  /** Settles once the call takes messages again, while it does not. */
  #room;
  #turns = new Turns();
  status = this.#status.promise;

  constructor(bridge, rpc, options, timed, idles) {
    super(bridge, options);
    this.#rpc = rpc;
    this.#idles = idles;
    this.#maxFrameSize = options.maxFrameSize;
    this.#onResponseHeaders = options.onResponseHeaders;
    this.#onResponseMetadata = options.onResponseMetadata;
    this.#clock = timed ? performance.now() - bridge.native.clock() : undefined;
    // The headers are the first part of the response that the addon counts.
    const awaits = idles ? (message) => this.#awaits(message + 1) : undefined;
    this.#incoming = new Incoming(bridge.native, this.id, (body) => this.#decode(body), awaits);
    const isReliable = rpc.settings.requestDelivery === Delivery.Reliable;
    this.#outgoing = new Outgoing(bridge.outbox, this.id, isReliable);
    this.status.catch(() => {});
    if (options.signal?.aborted) {
      this.cancel(options.signal.reason);
    }
  }

  get headers() {
    if (this.#headers !== undefined) {
      return Promise.resolve(this.#headers);
    }
    const error = this.failure ?? this.#final?.error;
    if (error !== undefined) {
      return Promise.reject(error);
    }
    this.#headersKnown ??= deferred();
    if (this.#idles) {
      this.#awaits(1);
    }
    return this.#headersKnown.promise;
  }

  /** Tells the addon that someone waits for this part of the response, or one before it. */
  #awaits(part) {
    if (!this.settled) {
      this.bridge.native.awaits(this.id, part);
    }
  }

  // Refuses a message before it waits for anything, as the call in client.js says.
  async send(message, options) {
    const tag = checkMessageOptions(options);
    const { requestType, validate, requestCodec } = this.#rpc;
    const size = this.bridge.outbox.encode(requestType, message, validate, requestCodec);
    checkFrameLength(size, this.#maxFrameSize);
    if (this.#sendClosed) {
      throw failedPrecondition("request stream is closed");
    }
    const sent = this.settled ? Sent.Closed : this.#outgoing.send(tag);
    const turn = sent === Sent.Closed ? undefined : this.#turns.taken(size);
    let isOpen = sent === Sent.Done;
    if (sent === Sent.Wait) {
      this.#room ??= deferred();
      isOpen = await this.#room.promise;
    }
    if (!isOpen) {
      throw await this.#uploadEnded();
    }
    if (turn !== undefined) {
      await turn;
    }
  }

  /**
   * Why the request side takes no more messages: the server's final status, Cancelled if that is
   * OK, or what ended the call. A caller that does not receive may never get to the status, so what
   * the send itself failed with will do.
   */
  async #uploadEnded() {
    if (!this.settled && this.#sendFailure === undefined) {
      await this.#ended.promise;
    }
    if (this.failure !== undefined) {
      return this.failure;
    }
    if (this.#final !== undefined) {
      return this.#final.error ?? cancelled(EarlyOk);
    }
    return this.#sendFailure;
  }

  sendAll(requests) {
    // A send fails only once the server ended the call or the connection did, which the response
    // side is about to report too.
    return sendEach(
      this,
      requests,
      () => this.#final !== undefined || this.#sendFailure !== undefined,
    );
  }

  async closeSend() {
    if (!this.#sendClosed) {
      this.#sendClosed = true;
      if (!this.settled) {
        this.bridge.outbox.flush();
        this.bridge.native.finish(this.id);
      }
    }
    if (this.failure !== undefined) {
      throw this.failure;
    }
  }

  supersedeRequests(...filters) {
    const { beforeGroup, fromLayer } = supersedeSelection(filters);
    if (!this.settled) {
      this.bridge.outbox.flush();
      this.bridge.native.supersede(this.id, filters.length === 0, beforeGroup, fromLayer);
    }
  }

  setPriority(priority) {
    const checkedPriority = checkPriority(priority);
    if (checkedPriority === undefined) {
      throw invalidArgument("setPriority needs a priority");
    }
    if (!this.settled && !this.#sendClosed) {
      this.bridge.outbox.flush();
      this.bridge.native.setPriority(this.id, priorityCode(checkedPriority));
    }
  }

  recv() {
    return this.#incoming.recv();
  }

  recvTimed() {
    return this.#incoming.recvTimed();
  }

  recvAvailable() {
    return this.#incoming.recvAvailable();
  }

  batches() {
    return iterateCall(this, () => this.recvAvailable());
  }

  [Symbol.asyncIterator]() {
    return iterateCall(this, () => this.recv());
  }

  /** Cancels the call unless it already finished. */
  async close(reason) {
    if (!this.settled) {
      this.cancel(reason);
    } else if (!this.#incoming.drained) {
      this.#incoming.fail(
        reason instanceof TrevRpcError ? reason : cancelled("RPC cancelled", reason),
      );
    }
  }

  /** Ends the call out of order. */
  fail(error) {
    if (!this.settle()) {
      return;
    }
    this.failure = error;
    this.#incoming.fail(error);
    this.#outcome(error);
  }

  #outcome(error) {
    if (error !== undefined) {
      this.#status.reject(error);
      this.#headersKnown?.promise.catch(() => {});
      this.#headersKnown?.reject(error);
    }
    this.#ended.resolve();
    this.#room?.resolve(false);
    this.#room = undefined;
  }

  /** Decodes a response; one that does not decode fails the call. */
  #decode(body) {
    try {
      return unmarshalMessage(this.#rpc.responseType, body, this.#rpc.responseCodec);
    } catch (error) {
      this.cancel(error);
      throw error;
    }
  }

  // Events.

  headersArrived(headers) {
    this.#headers = headers;
    this.#headersKnown?.resolve(headers);
    if (this.#onResponseHeaders !== undefined) {
      try {
        this.#onResponseHeaders(headers);
      } catch (error) {
        this.cancel(error);
      }
    }
  }

  message(body, arrival) {
    if (arrival !== undefined) {
      arrival.firstByteAt += this.#clock;
      arrival.lastByteAt += this.#clock;
      Object.freeze(arrival);
    }
    this.#incoming.push(body, arrival);
    this.#touch();
  }

  #isTouched = false;

  /** Has the messages of a batch handed out together, for those who receive batches. */
  #touch() {
    if (!this.#isTouched) {
      this.#isTouched = true;
      this.bridge.touch(this);
    }
  }

  flush() {
    this.#isTouched = false;
    this.#incoming.flush();
  }

  ended({ status, error }) {
    let failure = error;
    if (failure === undefined && this.#onResponseMetadata !== undefined) {
      try {
        this.#onResponseMetadata(status.metadata);
      } catch (thrown) {
        failure = thrown;
      }
    }
    if (!this.settle()) {
      return;
    }
    this.#final = { status, error: failure };
    this.#incoming.end(failure);
    this.#touch();
    if (failure === undefined) {
      this.#status.resolve(status);
    }
    this.#outcome(failure);
  }

  sendFailed(error) {
    this.#sendFailure = error;
  }

  room(closed) {
    this.#room?.resolve(!closed);
    this.#room = undefined;
  }
}
