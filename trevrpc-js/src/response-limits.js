// The limits a call sets on its response stream: how many messages it may have, how large they may
// be together, and how long it may stay quiet.
import { invalidArgument, resourceExhausted, unavailable } from "./status.js";

/** Longest delay setTimeout can represent; it fires immediately beyond this. */
export const MaxTimerDelayMs = 2_147_483_647;

/**
 * The limits that a call's options set, `{ messages, bodySize, idleTimeoutMs }`, or undefined
 * without any. Throws InvalidArgument for a value that is no limit.
 */
export function responseLimits(options) {
  const messages = count(options.maxResponseMessages, "maxResponseMessages");
  const bodySize = count(options.maxResponseStreamBodySize, "maxResponseStreamBodySize");
  const idleTimeoutMs = options.streamIdleTimeoutMs ?? undefined;
  if (idleTimeoutMs !== undefined && !(idleTimeoutMs > 0 && Number.isFinite(idleTimeoutMs))) {
    throw invalidArgument("streamIdleTimeoutMs must be a positive finite number of milliseconds");
  }
  return messages === undefined && bodySize === undefined && idleTimeoutMs === undefined
    ? undefined
    : { messages, bodySize, idleTimeoutMs };
}

function count(value, name) {
  if (value == null) {
    return undefined;
  }
  if (!(Number.isInteger(value) && value >= 0)) {
    throw invalidArgument(`${name} must be a non-negative integer`);
  }
  return value;
}

/** Counts response messages and their bytes against the limits of responseLimits(). */
export class ResponseTally {
  #maxMessages;
  #maxBodySize;
  #messages = 0;
  #bodySize = 0;

  constructor({ messages = Infinity, bodySize = Infinity } = {}) {
    this.#maxMessages = messages;
    this.#maxBodySize = bodySize;
  }

  /** Counts one more message; throws ResourceExhausted if that is one too many. */
  chargeMessage() {
    if (this.#messages >= this.#maxMessages) {
      throw resourceExhausted(`response stream exceeded maximum of ${this.#maxMessages} messages`);
    }
    this.#messages += 1;
  }

  /** Counts `size` more bytes; throws ResourceExhausted if those are too many. */
  chargeBytes(size) {
    this.#bodySize += size;
    if (this.#bodySize > this.#maxBodySize) {
      throw resourceExhausted(
        `response stream exceeded maximum body size of ${this.#maxBodySize} bytes`,
      );
    }
  }
}

/**
 * Times how long a receiver waits for the next part of a response. The time starts once someone
 * waits and nothing is there, and starts over with every part that arrives, so an application that
 * takes its time between receives does not use it up.
 */
export class IdleTimer {
  #timeoutMs;
  #isAwaited;
  #expired;
  #timer;
  #stopped = false;

  /**
   * `isAwaited()` says whether someone waits right now, which ends only as a part arrives or the
   * timer is stopped, and `expired(error)` hears of the wait that took too long, once.
   */
  constructor(timeoutMs, isAwaited, expired) {
    this.#timeoutMs = timeoutMs;
    this.#isAwaited = isAwaited;
    this.#expired = expired;
  }

  /** Someone may have started to wait. */
  waits() {
    // One too long for a timer, more than 24 days, never ends, as a deadline does not.
    const canEnd = !this.#stopped && this.#timeoutMs <= MaxTimerDelayMs;
    if (canEnd && this.#timer === undefined && this.#isAwaited()) {
      this.#timer = setTimeout(() => {
        // What arrived while something kept the event loop busy may be heard of only after the
        // timers that are due, so it gets one turn.
        this.#timer = setTimeout(() => {
          this.stop();
          this.#expired(unavailable("response stream idle timeout"));
        }, 0);
      }, this.#timeoutMs);
    }
  }

  /** A part of the response arrived. */
  arrived() {
    clearTimeout(this.#timer);
    this.#timer = undefined;
    this.waits();
  }

  stop() {
    this.#stopped = true;
    clearTimeout(this.#timer);
  }
}
