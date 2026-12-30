// The streamed messages on their way into the addon. A trip there costs more than what the addon does
// with a small message, so messages that follow each other quickly, of whichever calls, are encoded
// one behind the other into one buffer, and cross together. They wait for no others: they go once
// the callback that runs and the promises that it settles are done, before the event loop goes on.
import { create } from "@bufbuild/protobuf";

import { Writer } from "../codec.js";
import { marshalMessage } from "../framing.js";

/** Messages go once this many of them, or this many bytes, are gathered. */
const GatheredMessages = 1024;
const GatheredBytes = 64 * 1024;
/** A message of at least this many bytes goes alone, as its trip matters little. */
const LargeBody = 16 * 1024;
/**
 * A message goes at once if nothing was sent for more than this many milliseconds before it. A
 * sender may compute something for each of its messages without ever waiting, which would keep the
 * one before from going meanwhile.
 */
const Pause = 0.1;
/** After this many milliseconds, a gathered message goes with the next one at the latest. */
const MostWait = 1;
/** A buffer that grew past this is kept only while messages use a quarter of it. */
const RetainedBytes = 1024 * 1024;

/** The messages of all calls that did not cross into the addon yet. */
export class Outbox {
  #native;
  /** The gathered messages, one behind the other, and behind them the one that encode() left. */
  #writer = new Writer();
  /** Where the gathered messages end. */
  #end = 0;
  /** The ID of the call, and the length, of each gathered message. */
  #words = new Float64Array(2 * GatheredMessages);
  /** The Outgoing of each gathered message. */
  #senders = [];
  /** Where the encoded message starts in the buffer, or the message itself if it is not there. */
  #start = 0;
  #apart;
  /** Whether a message is being written into the buffer. */
  #isWriting = false;
  /** When the last message was sent, and when the first of the gathered ones was. */
  #lastAt = -Infinity;
  #since = 0;
  #isScheduled = false;
  #turned = () => {
    this.#isScheduled = false;
    this.flush();
  };

  constructor(native) {
    this.#native = native;
  }

  /** Encodes the next message as marshalMessage() does; see there. Returns its size. */
  encode(schema, message, validate, codec) {
    // A getter of a message may send another one, and a codec may be somebody else's.
    if (!this.#isWriting && typeof codec?.write === "function") {
      const start = this.#end;
      const { buf, pos } = this.#writer;
      if (buf.length > RetainedBytes && pos < buf.length / 4 && start === 0) {
        this.#writer = new Writer();
      }
      const writer = this.#writer;
      this.#isWriting = true;
      try {
        const value = this.#write(writer, start, schema, message, codec);
        if (value !== undefined) {
          validate?.(value);
          this.#start = start;
          this.#apart = undefined;
          return writer.pos - start;
        }
      } finally {
        this.#isWriting = false;
      }
    }
    this.#apart = marshalMessage(schema, message, validate, codec);
    return this.#apart.byteLength;
  }

  /** Writes a message at `start`, and returns it, or undefined if its codec rejects it. */
  #write(writer, start, schema, message, codec) {
    try {
      const value = create(schema, message);
      writer.pos = start;
      codec.write(writer, value);
      return value;
    } catch {
      return undefined;
    }
  }

  /** The encoded message, until the next one. */
  get #body() {
    return this.#apart ?? this.#writer.buf.subarray(this.#start, this.#writer.pos);
  }

  /**
   * Gathers the encoded message, without options, of `sender`, an Outgoing. Returns false if it
   * should rather go now.
   */
  gather(sender) {
    const now = performance.now();
    const sinceLast = now - this.#lastAt;
    this.#lastAt = now;
    const writer = this.#writer;
    const apart = this.#apart;
    const size = apart === undefined ? writer.pos - this.#start : apart.byteLength;
    if (
      sinceLast > Pause ||
      size >= LargeBody ||
      this.#isWriting ||
      // What was gathered as this message was encoded went since.
      (apart === undefined && this.#start !== this.#end)
    ) {
      return false;
    }
    if (apart !== undefined) {
      writer.pos = this.#end;
      writer.raw(apart);
    }
    const count = this.#senders.push(sender);
    this.#words[2 * count - 2] = sender.id;
    this.#words[2 * count - 1] = size;
    this.#end = writer.pos;
    if (count === 1) {
      this.#since = now;
    }
    if (count === GatheredMessages || this.#end >= GatheredBytes || now - this.#since > MostWait) {
      this.flush();
    } else if (!this.#isScheduled) {
      this.#isScheduled = true;
      // It runs once no promise is left to settle, and before any other event.
      process.nextTick(this.#turned);
    }
    return true;
  }

  /** Sends the encoded message now, behind the gathered ones. Returns what it did, a Sent. */
  send(id, options) {
    const body = this.#body;
    this.flush();
    this.#lastAt = performance.now();
    return this.#native.send(
      id,
      body,
      options !== undefined,
      options?.group ?? 0,
      options?.layer ?? 0,
      options?.urgency ?? -1,
    );
  }

  /**
   * Sends the gathered messages now. Whoever tells the addon something about a call that has to come
   * behind the messages of the call, such as its end, does this first.
   */
  flush() {
    const senders = this.#senders;
    if (senders.length === 0) {
      return;
    }
    this.#senders = [];
    this.#end = 0;
    const full = this.#native.sendGathered(this.#words, senders.length, this.#writer.buf);
    if (full != null) {
      for (const last of full) {
        senders[last].full();
      }
    }
  }
}
