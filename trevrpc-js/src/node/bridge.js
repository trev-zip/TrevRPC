// The way to trevrpc-rust: @trevrpc/native, a Node-API addon whose threads run the channels and
// servers. JavaScript calls into it, and it answers with events, which it hands over in batches: it
// wakes the event loop once for however many there are. trevrpc-rust/crates/trevrpc-napi is the
// other half.
import { createRequire } from "node:module";

import { cancelled, failedPrecondition, invalidArgument } from "../status.js";
import { hold, release } from "./keep-alive.js";
import { Outbox } from "./outbox.js";
import { applyRuntimeLog, configureRuntimeLog, runtimeLogged } from "./runtime-log.js";
import { unmarshalMetadata, unmarshalStatus } from "./wire.js";

/** The version of the addon's interface, which must be the one this module was written for. */
const Abi = 12;

const utf8 = new TextDecoder();

/** What a send did; see `sent` in the addon. */
export const Sent = Object.freeze({ Done: 0, Wait: 1, Closed: 2 });

/** The names of transports by the numbers that events give them. */
const TransportNames = Object.freeze([undefined, "quic", "qmux", "webtransport", "websocket"]);

/** Why the server's call `cancelled` events are about ended, by their numbers. */
export const CancelReason = Object.freeze({
  Client: 0,
  Deadline: 1,
  ConnectionLost: 2,
  Shutdown: 3,
  /** The server ended the call by itself, with the error that comes with this. */
  Failed: 4,
});

let bridge;

/**
 * The bridge of this thread, which loads the addon the first time. Importing the package loads
 * nothing, so a program that never connects or serves runs where there is no addon too.
 */
export function nativeBridge() {
  return (bridge ??= new Bridge(loadAddon()));
}

/**
 * Sets what of the runtime's log this thread hears, and how; see server.d.ts. It loads the addon, as
 * the thread gets the events from now on, even if only others have servers and channels.
 */
export function setRuntimeLog(options) {
  configureRuntimeLog(options);
  if (bridge === undefined) {
    // It applies the options as it is made.
    nativeBridge();
  } else {
    applyRuntimeLog(bridge.native);
  }
}

function loadAddon() {
  let addon;
  try {
    addon = createRequire(import.meta.url)("@trevrpc/native");
  } catch (cause) {
    throw failedPrecondition(
      `cannot load @trevrpc/native, which runs TrevRPC in Node.js: ${cause?.message ?? cause}`,
      cause,
    );
  }
  if (addon.ABI !== Abi) {
    throw failedPrecondition(
      "@trevrpc/native and trevrpc are of versions that do not work together; install the same version of both",
    );
  }
  return addon;
}

/**
 * Calls the addon with options from the application, and turns what it throws, which says what is
 * wrong with them, into InvalidArgument.
 */
export function checked(call) {
  try {
    return call();
  } catch (error) {
    throw invalidArgument(error?.message ?? String(error), error);
  }
}

class Bridge {
  /** The addon's classes. */
  addon;
  /** The addon's half of the bridge. */
  native;
  /** The messages on their way to it. */
  outbox;
  /**
   * What events are about, by ID: the operations and calls this side started, numbered from one up,
   * and the calls that arrived at its servers, numbered from minus one down.
   */
  #targets = new Map();
  #lastId = 0;
  /** The targets to tell that the batch is over. */
  #touched = [];

  constructor(addon) {
    this.addon = addon;
    this.native = new addon.Bridge(() => this.#deliver());
    this.outbox = new Outbox(this.native);
    applyRuntimeLog(this.native);
  }

  /** Registers what hears about a new operation or call, and returns its ID. */
  register(target) {
    this.#lastId += 1;
    this.#targets.set(this.#lastId, target);
    return this.#lastId;
  }

  /** Registers what hears about something that arrived at a server, which the addon numbered. */
  adopt(id, target) {
    this.#targets.set(id, target);
  }

  forget(id) {
    this.#targets.delete(id);
  }

  /**
   * Starts an operation with `start(id)`, and settles once it ended: with the two numbers it ended
   * with, or its status error. Aborting `signal` cancels it, and rejects with Cancelled. It keeps the
   * process running unless it is in the `background`.
   */
  operation(start, { signal, background = false } = {}) {
    return new Promise((resolve, reject) => {
      const settled = () => {
        this.forget(id);
        if (!background) {
          release();
        }
        signal?.removeEventListener("abort", cancel);
      };
      const id = this.register({
        done: (first, second) => {
          settled();
          resolve([first, second]);
        },
        failed: (error) => {
          settled();
          reject(error);
        },
      });
      const cancel = () => {
        settled();
        this.native.cancel(id);
        reject(cancelled("connection cancelled", signal.reason));
      };
      if (!background) {
        hold();
      }
      try {
        start(id);
      } catch (error) {
        settled();
        throw error;
      }
      signal?.addEventListener("abort", cancel, { once: true });
    });
  }

  /** Calls `flush()` of `target` once the events of the current batch are delivered. */
  touch(target) {
    this.#touched.push(target);
  }

  /** Hands every event that is there to what it is about. */
  #deliver() {
    const [words, buffers] = this.native.take();
    const batch = new Batch(words, buffers);
    while (batch.more()) {
      const kind = batch.number();
      const id = batch.number();
      try {
        this.#event(kind, id, batch);
      } catch (error) {
        // Targets report failures to whoever waits for them, so this is a bug, or what the
        // application's log function threw. The event was read in full before anyone heard of it, so
        // the ones behind it are still delivered.
        reportUncaught(error);
      }
    }
    const touched = this.#touched;
    if (touched.length > 0) {
      this.#touched = [];
      for (const target of touched) {
        target.flush();
      }
    }
  }

  /** One event; see `Event` in the addon. One for a target that is gone is only read. */
  #event(kind, id, batch) {
    const target = this.#targets.get(id);
    switch (kind) {
      case 1: {
        const first = batch.number();
        const second = batch.number();
        target?.done(first, second);
        break;
      }
      case 2: {
        const status = batch.bytes();
        target?.failed(unmarshalStatus(status).error);
        break;
      }
      case 3: {
        const body = batch.bytes();
        const headers = batch.bytes();
        const trailers = batch.bytes();
        target?.response(body, headers, trailers);
        break;
      }
      case 4: {
        const headers = batch.bytes();
        target?.headersArrived(unmarshalMetadata(headers));
        break;
      }
      case 5:
        batch.message(target, false);
        break;
      case 6:
        batch.message(target, true);
        break;
      case 7: {
        const status = batch.bytes();
        target?.ended(unmarshalStatus(status));
        break;
      }
      case 8: {
        const closed = batch.number() !== 0;
        target?.room(closed);
        break;
      }
      case 9: {
        const status = batch.bytes();
        target?.sendFailed(unmarshalStatus(status).error);
        break;
      }
      case 10: {
        const server = this.#targets.get(batch.number());
        const authorization = this.#targets.get(batch.number());
        const call = {
          id,
          route: batch.number(),
          body: batch.bytes(),
          metadata: batch.bytes(),
          ...batch.origin(),
        };
        server?.call(call, authorization);
        break;
      }
      case 11: {
        const reason = batch.number();
        const status = batch.bytes();
        target?.cancelled(reason, unmarshalStatus(status).error);
        break;
      }
      case 12: {
        const server = this.#targets.get(batch.number());
        const head = batch.bytes();
        server?.request(id, head);
        break;
      }
      case 13: {
        const server = this.#targets.get(batch.number());
        const call = {
          id,
          rpcKind: batch.number(),
          path: batch.string(),
          metadata: batch.bytes(),
          address: batch.string(),
          port: batch.number(),
          ...batch.origin(),
        };
        server?.authorize(call);
        break;
      }
      case 14: {
        const call = batch.report();
        target?.callStarted(call);
        break;
      }
      case 15: {
        const call = batch.report();
        call.responseBytes = batch.number();
        call.elapsedMs = batch.number();
        call.code = batch.number();
        call.message = batch.string();
        target?.callFinished(call);
        break;
      }
      case 16: {
        const level = batch.number();
        const target = batch.string();
        const message = batch.string();
        const fields = {};
        for (let count = batch.number(); count > 0; count -= 1) {
          const name = batch.string();
          fields[name] = batch.string();
        }
        runtimeLogged(level, { target, message, fields });
        break;
      }
      case 17: {
        const server = this.#targets.get(batch.number());
        const session = {
          head: batch.bytes(),
          origin: batch.string(),
          address: batch.string(),
          port: batch.number(),
        };
        server?.admit(id, session);
        break;
      }
      default:
        // An addon of another interface does not load.
        throw new Error(`unknown event ${kind}`);
    }
  }
}

/** Reads the events of a batch; see `Batch` in the addon. */
class Batch {
  #words;
  #buffers;
  #at = 0;

  constructor(words, buffers) {
    this.#words = words;
    this.#buffers = buffers;
  }

  more() {
    return this.#at < this.#words.length;
  }

  number() {
    return this.#words[this.#at++];
  }

  /** Bytes, or undefined for none. */
  bytes() {
    const at = this.#at;
    this.#at = at + 3;
    const buffer = this.#words[at];
    return buffer < 0
      ? undefined
      : new Uint8Array(this.#buffers[buffer], this.#words[at + 1], this.#words[at + 2]);
  }

  /** A string, or undefined for none. */
  string() {
    const bytes = this.bytes();
    return bytes === undefined ? undefined : utf8.decode(bytes);
  }

  /** What is left of a call's timeout, or -1 without one, and how the call arrived. */
  origin() {
    return {
      timeoutMs: this.number(),
      transport: TransportNames[this.number()],
      earlyData: this.number() !== 0,
    };
  }

  /** What is reported of a call that started, or of one that ended before how it did. */
  report() {
    return {
      id: this.number(),
      unreported: this.number(),
      rpcKind: this.number(),
      registered: this.number() !== 0,
      transport: TransportNames[this.number()],
      requestBytes: this.number(),
      path: this.string(),
      address: this.string(),
      port: this.number(),
    };
  }

  message(target, timed) {
    const body = this.bytes();
    if (!timed) {
      target?.message(body, undefined);
      return;
    }
    const at = this.#at;
    this.#at = at + 4;
    target?.message(body, {
      firstByteAt: this.#words[at],
      lastByteAt: this.#words[at + 1],
      wireSize: this.#words[at + 2],
      laterBytes: this.#words[at + 3],
    });
  }
}

/** Reports an error that nobody waits for as uncaught. */
export function reportUncaught(error) {
  queueMicrotask(() => {
    throw error;
  });
}
