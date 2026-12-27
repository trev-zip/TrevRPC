// Lets the event loop turn while a call sends.
import { setImmediate as nextTurn } from "node:timers/promises";

/** The most messages, or bytes, that a call sends in one turn of the event loop. */
const TurnMessages = 64;
const TurnBytes = 256 * 1024;

/**
 * Counts what one sender hands to the addon. What the addon takes at once is awaited without leaving
 * the current turn, so a sender that waits for nothing else would hold up every other call, timer
 * and event for as long as the network keeps up with it.
 */
export class Turns {
  #messages = 0;
  #bytes = 0;

  /** Counts a message that was taken at once. Returns what to await before the next, if anything. */
  taken(bytes) {
    this.#messages += 1;
    this.#bytes += bytes;
    if (this.#messages < TurnMessages && this.#bytes < TurnBytes) {
      return undefined;
    }
    this.waited();
    return nextTurn();
  }

  /** The sender waits for an event, which only another turn brings. */
  waited() {
    this.#messages = 0;
    this.#bytes = 0;
  }
}
