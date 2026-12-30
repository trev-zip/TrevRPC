// The incoming side of a call that trevrpc-rust runs: the responses of a client's call, or the
// requests of a server's.

/**
 * The addon stops reading a call once this side holds 128 of its messages or 1 MiB of them that
 * nobody received; see flow.rs in the addon. It is told what was received once that is half of
 * either, so that it never waits while there is nothing left to receive here.
 */
const ReportMessages = 64;
const ReportBytes = 512 * 1024;

/** What a receive returns. */
const Kind = Object.freeze({ Message: 0, Timed: 1, Batch: 2 });

/** The messages of a call in the order they arrived, and those who wait for them. */
export class Incoming {
  #native;
  #id;
  #decode;
  /** `[body, arrival]` of the messages that nobody received. */
  #queue = [];
  /** `{ kind, resolve, reject }` of the receives that wait, in order. */
  #waiters = [];
  /** `{ error }` once the last message arrived, with what fails the receives after it, if any. */
  #end;
  /** What fails every receive from now on, whatever is queued. */
  #failure;
  #receivedMessages = 0;
  #receivedBytes = 0;
  #awaits;
  /** How many messages arrived, and the last one that `awaits` was told about. */
  #arrived = 0;
  #awaited = 0;

  /**
   * `decode` returns the message of a body, or throws what fails the receives from it on. `awaits`,
   * if any, is told the number of the message, from one up, that the last receive waits for.
   */
  constructor(native, id, decode, awaits) {
    this.#native = native;
    this.#id = id;
    this.#decode = decode;
    this.#awaits = awaits;
  }

  /** Whether everything that will arrive was received. */
  get drained() {
    return this.#end !== undefined && this.#queue.length === 0;
  }

  /** Queues a message; flush() hands it to who waits. */
  push(body, arrival) {
    this.#arrived += 1;
    if (this.#failure === undefined) {
      this.#queue.push([body, arrival]);
    }
  }

  /** Ends the messages; flush() tells who waits. */
  end(error) {
    this.#end ??= { error };
  }

  /** Drops the messages nobody received, and fails every receive with `error`. */
  fail(error) {
    if (this.#failure !== undefined) {
      return;
    }
    this.#failure = error;
    this.#queue = [];
    for (const { reject } of this.#waiters.splice(0)) {
      reject(error);
    }
  }

  /** Hands what is there to the receives that wait. */
  flush() {
    while (this.#waiters.length > 0 && (this.#queue.length > 0 || this.#end !== undefined)) {
      const { kind, resolve, reject } = this.#waiters.shift();
      try {
        resolve(this.#take(kind));
      } catch (error) {
        reject(error);
      }
    }
    this.#tellAwaited();
  }

  #tellAwaited() {
    if (this.#awaits === undefined || this.#waiters.length === 0) {
      return;
    }
    const message = this.#arrived + this.#waiters.length;
    if (message > this.#awaited) {
      this.#awaited = message;
      this.#awaits(message);
    }
  }

  /** The next message, or undefined after the last. */
  recv() {
    return this.#receive(Kind.Message);
  }

  /** The next message with when it arrived, `{ message, timing }`, or undefined after the last. */
  recvTimed() {
    return this.#receive(Kind.Timed);
  }

  /** All the messages that are there, once there is one, or undefined after the last. */
  recvAvailable() {
    return this.#receive(Kind.Batch);
  }

  #receive(kind) {
    return new Promise((resolve, reject) => {
      if (this.#failure !== undefined) {
        reject(this.#failure);
      } else if (
        this.#waiters.length > 0 ||
        (this.#queue.length === 0 && this.#end === undefined)
      ) {
        this.#waiters.push({ kind, resolve, reject });
        this.#tellAwaited();
      } else {
        // What it throws rejects the promise.
        resolve(this.#take(kind));
      }
    });
  }

  /** What a receive returns now that there is something: a message or the end. */
  #take(kind) {
    if (this.#queue.length === 0) {
      if (this.#end.error !== undefined) {
        throw this.#end.error;
      }
      return undefined;
    }
    if (kind === Kind.Batch) {
      return this.#takeAll();
    }
    const [body, timing] = this.#queue.shift();
    this.#received(body);
    const message = this.#message(body);
    return kind === Kind.Timed ? { message, timing } : message;
  }

  /** Every queued message, or those before one that does not decode, which fails the next receive. */
  #takeAll() {
    const messages = [];
    const queue = this.#queue;
    this.#queue = [];
    for (const [body] of queue) {
      this.#received(body);
      try {
        messages.push(this.#message(body));
      } catch (error) {
        if (messages.length === 0) {
          throw error;
        }
        break;
      }
    }
    return messages;
  }

  /** The message of a body. After one that does not decode, there is nothing left to receive. */
  #message(body) {
    try {
      return this.#decode(body);
    } catch (error) {
      this.fail(error);
      throw error;
    }
  }

  #received(body) {
    this.#receivedMessages += 1;
    this.#receivedBytes += body.byteLength;
    if (this.#receivedMessages >= ReportMessages || this.#receivedBytes >= ReportBytes) {
      this.#native.consumed(this.#id, this.#receivedMessages, this.#receivedBytes);
      this.#receivedMessages = 0;
      this.#receivedBytes = 0;
    }
  }
}
