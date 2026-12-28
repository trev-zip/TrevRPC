// Lets the event loop turn while a call sends.
import { setImmediate as nextTurn } from "node:timers/promises";

/** The most messages, or bytes, that a call sends in one turn of the event loop. */
const TurnMessages = 64;
const TurnBytes = 256 * 1024;

/** Counts the turns of the event loop while something asks for the current one. */
let turn = 0;
let isCounting = false;

/** The current turn of the event loop, which ends once the immediates that are due run. */
function currentTurn() {
  if (!isCounting) {
    isCounting = true;
    setImmediate(() => {
      turn += 1;
      isCounting = false;
    });
  }
  return turn;
}

/**
 * Counts what one sender hands to the addon. What the addon takes at once is awaited without leaving
 * the current turn, so a sender that waits for nothing else would hold up every other call, timer
 * and event for as long as the network keeps up with it.
 *
 * Waiting for room is no turn either: the addon may report room several times in one, so a sender
 * that waits for it after every message is counted like any other.
 */
export class Turns {
  #turn = -1;
  #messages = 0;
  #bytes = 0;

  /**
   * Counts a message that the addon took, whether or not the next one has to wait for room. Returns
   * what to await before the next, besides that room, if anything.
   */
  taken(bytes) {
    const now = currentTurn();
    if (now !== this.#turn) {
      this.#turn = now;
      this.#messages = 0;
      this.#bytes = 0;
    }
    this.#messages += 1;
    this.#bytes += bytes;
    if (this.#messages < TurnMessages && this.#bytes < TurnBytes) {
      return undefined;
    }
    // The immediate that ends this turn was set before this one, so the next message counts anew.
    return nextTurn();
  }
}
