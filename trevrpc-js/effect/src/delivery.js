// What the requests of a delivery client can be besides messages, and how it uploads them: without
// waiting for each message to be sent before it pulls the next, so that a supersede reaches the
// messages that it overtakes.
import { Effect, Stream } from "effect";

import { toTrevRpcError } from "./convert.js";

/** How many requests of a call wait to be sent, at most, before it stops pulling its requests. */
export const DefaultMaxWaitingRequests = 256;

/** A request message with the options of the plain client's `send()`; see requestWithOptions(). */
class RequestWithOptions {
  _tag = "RequestWithOptions";

  constructor(message, options) {
    this.message = message;
    this.options = options;
  }
}

/** An instruction to supersede the requests before it; see supersedeRequests(). */
class SupersedeRequests {
  _tag = "SupersedeRequests";

  constructor(filters) {
    this.filters = filters;
  }
}

/** A request message that is sent with `options`, `{ group, layer, urgency }`. */
export function requestWithOptions(message, options) {
  return new RequestWithOptions(message, options);
}

/**
 * Has the call abandon the requests that came before it in the request stream and that `filters`
 * select, or all of them without any, as the plain client's `supersedeRequests()` does.
 */
export function supersedeRequests(...filters) {
  return new SupersedeRequests(filters);
}

/**
 * Whether `stream`, a call of the plain client, has ended, as a function: the call then reports its
 * outcome, and the sends that its end rejects need not.
 */
export function endOf(stream) {
  // The call settles its status as it ends, before the sends that its end rejects fail.
  let hasEnded = false;
  const end = () => {
    hasEnded = true;
  };
  stream.status.then(end, end);
  return () => hasEnded;
}

/**
 * Uploads `requests`, messages and instructions, in order. It pulls the next one while the messages
 * before it still wait to be sent, up to `limit` of them, so a supersede takes effect right away.
 * Succeeds once every message was sent, or the call ended, and fails as `requests` or a send does.
 */
export function uploadAhead(stream, requests, limit) {
  return Effect.suspend(() => {
    const sends = new Sends(stream, limit);
    const upload = Stream.runForEachWhile(requests, (request) => sends.take(request)).pipe(
      Effect.andThen(Effect.promise(() => sends.fewerThan(1))),
    );
    // A send fails, or finds that the call ended, while the next request may be long in coming.
    return Effect.raceFirst(
      upload,
      Effect.tryPromise({ try: () => sends.stopped, catch: toTrevRpcError }),
    );
  });
}

/** The sends of a call that have not been accepted yet. */
class Sends {
  #stream;
  #hasEnded;
  #limit;
  #waiting = 0;
  /** `{ count, resolve }` of the one who waits for fewer than `count` sends to wait, if anyone. */
  #waiter;
  #stop;
  /** Resolves once a send found that the call ended, and rejects with what a send failed with. */
  stopped;

  constructor(stream, limit) {
    this.#stream = stream;
    this.#hasEnded = endOf(stream);
    this.#limit = limit;
    this.stopped = new Promise((resolve, reject) => {
      this.#stop = { resolve, reject };
    });
    // A failure after the upload was interrupted is nobody's.
    this.stopped.catch(() => {});
  }

  /**
   * Does what `request` says: only a message waits, and only while `limit` others do. Succeeds with
   * whether the next request may follow.
   */
  take(request) {
    return Effect.suspend(() => {
      if (request instanceof SupersedeRequests) {
        return Effect.try({
          try: () => {
            this.#stream.supersedeRequests(...request.filters);
            return true;
          },
          catch: toTrevRpcError,
        });
      }
      const send = Effect.promise(() => this.#start(request));
      return this.#waiting < this.#limit
        ? send
        : Effect.andThen(
            Effect.promise(() => this.fewerThan(this.#limit)),
            send,
          );
    });
  }

  /** Resolves once fewer than `count` sends wait. */
  fewerThan(count) {
    return new Promise((resolve) => {
      if (this.#waiting < count) {
        resolve();
      } else {
        this.#waiter = { count, resolve };
      }
    });
  }

  /**
   * Starts to send the message of `request`, and resolves with whether the client took it, without
   * waiting until it was sent. `stopped` says why if it did not.
   */
  #start(request) {
    this.#waiting += 1;
    const sent =
      request instanceof RequestWithOptions
        ? this.#stream.send(request.message, request.options)
        : this.#stream.send(request);
    sent.then(
      () => this.#accepted(),
      (error) => {
        if (this.#hasEnded()) {
          this.#stop.resolve();
        } else {
          this.#stop.reject(error);
        }
      },
    );
    // The client refuses a message before send() returns, with a promise that is rejected already
    // and wins this race. Nothing may go out after a request that the server never gets.
    return Promise.race([sent, Promise.resolve()]).then(
      () => true,
      () => false,
    );
  }

  #accepted() {
    this.#waiting -= 1;
    if (this.#waiter !== undefined && this.#waiting < this.#waiter.count) {
      this.#waiter.resolve();
      this.#waiter = undefined;
    }
  }
}
