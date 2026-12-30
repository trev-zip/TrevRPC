// The browser sessions that the `admit` function of a server's `webTransport` option decides on;
// server.d.ts documents what it gets and returns.
import { cancelled, deadlineExceeded, unavailable } from "../status.js";
import { CancelReason } from "./bridge.js";
import { addressOf } from "./context.js";
import { decodeHead } from "./http.js";

/** Why nobody waits any more for whether a session is admitted. */
function givenUp(reason) {
  switch (reason) {
    case CancelReason.Deadline:
      return deadlineExceeded("the session was not admitted in time");
    case CancelReason.Shutdown:
      return unavailable("the server is shutting down");
    default:
      return cancelled("the client gave the session up");
  }
}

/** One session that waits: asks `admit` about it, and answers with what that returns. */
export class Admission {
  #bridge;
  #id;
  #arrived;
  #onError;
  #controller = new AbortController();
  #ended = false;

  constructor(bridge, id, arrived, onError) {
    this.#bridge = bridge;
    this.#id = id;
    this.#arrived = arrived;
    this.#onError = onError;
  }

  /** Resolves once `admit` is done, even if nobody waits for its answer any more. */
  async run(admit) {
    if (this.#ended) {
      return;
    }
    let admitted;
    try {
      admitted = await admit(this.#request());
      if (typeof admitted !== "boolean") {
        throw new TypeError("admit must return true or false, or a promise of either");
      }
    } catch (error) {
      if (!this.#ended) {
        this.#onError(error);
      }
      admitted = false;
    }
    this.#answer(admitted);
  }

  refuse() {
    this.#answer(false);
  }

  #answer(admitted) {
    if (!this.#ended) {
      this.#ended = true;
      this.#bridge.forget(this.#id);
      this.#bridge.native.admit(this.#id, admitted);
    }
  }

  #request() {
    const { method, authority, path, headers } = decodeHead(this.#arrived.head);
    return {
      method,
      authority,
      path,
      origin: this.#arrived.origin,
      headers: new Headers(headers),
      remoteAddress: addressOf(this.#arrived),
      signal: this.#controller.signal,
    };
  }

  // Events.

  /** Nobody waits for the answer any more. */
  cancelled(reason) {
    this.#ended = true;
    this.#bridge.forget(this.#id);
    this.#controller.abort(givenUp(reason));
  }
}
