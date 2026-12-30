// The outgoing side of a call that trevrpc-rust runs: the requests of a client's call, or the
// responses of a server's.
import { Sent } from "./bridge.js";

/** The messages that one call sends. */
export class Outgoing {
  #outbox;
  #isReliable;
  /** Whether the addon took the last message it was given and has room for more. */
  #hasRoom = false;
  id;

  /** `isReliable` says that no newer message supersedes one of these. */
  constructor(outbox, id, isReliable) {
    this.#outbox = outbox;
    this.id = id;
    this.#isReliable = isReliable;
  }

  /**
   * Sends the message that the outbox encoded last, with `options` if it has any, and returns one of
   * Sent. A message that is gathered counts as Done: if the addon then turns out to have no room for
   * more, or the call to be over, the first one after the outbox sent it learns it.
   */
  send(options) {
    if (this.#hasRoom && options === undefined && this.#outbox.gather(this)) {
      return Sent.Done;
    }
    const sent = this.#outbox.send(this.id, options);
    // One that a newer message may supersede has to be where that finds it.
    this.#hasRoom = sent === Sent.Done && this.#isReliable;
    return sent;
  }

  /** The addon has no room behind the messages it was given, or the call is over. */
  full() {
    this.#hasRoom = false;
  }
}
