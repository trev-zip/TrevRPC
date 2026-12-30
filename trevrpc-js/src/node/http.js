// The HTTP requests that reach a server and are no calls, which its `fetch` option answers as the
// handlers of other servers do: with a Response for a Request.
import { deferred } from "../async.js";
import { cancelled } from "../status.js";
import { Sent } from "./bridge.js";
import { certificatesOf } from "./context.js";
import { Incoming } from "./incoming.js";
import { Turns } from "./turns.js";

/** The strings of a request's head; see `encode_head` in the addon. */
export function decodeHead(head) {
  const view = Buffer.from(head.buffer, head.byteOffset, head.byteLength);
  const strings = [];
  for (let at = 0; at < head.byteLength;) {
    const end = at + 4 + view.readUInt32LE(at);
    // Header values are bytes, which JavaScript has as code points up to 255. A TextDecoder would take
    // "latin1" for windows-1252.
    strings.push(view.toString("latin1", at + 4, end));
    at = end;
  }
  const [method, authority, path, protocol, ...pairs] = strings;
  const headers = [];
  for (let index = 0; index < pairs.length; index += 2) {
    headers.push([pairs[index], pairs[index + 1]]);
  }
  return { method, authority, path, protocol, headers };
}

export class HttpExchange {
  #bridge;
  #native;
  #id;
  #head;
  #report;
  #incoming;
  #controller = new AbortController();
  #ended = false;
  #isTouched = false;
  #room;
  /** The reader of the response body, which stops once the client is gone. */
  #reader;
  /** Settles once the body cleaned up, after the client was gone. */
  #left;

  constructor(bridge, id, head, report) {
    this.#bridge = bridge;
    this.#native = bridge.native;
    this.#id = id;
    this.#head = decodeHead(head);
    this.#report = report;
    this.#incoming = new Incoming(bridge.native, id, (body) => body);
  }

  /** Answers the request with what `fetch` returns, and resolves once that is done. */
  async run(fetch) {
    try {
      const response = await fetch(this.#request(), this.#info());
      if (!(response instanceof Response)) {
        throw new TypeError("fetch must return a Response");
      }
      await this.#respond(response);
      this.#end(false);
    } catch (error) {
      if (!this.#ended) {
        this.#report(error);
        this.#end(true);
      }
    }
    await this.#left;
  }

  /** What `fetch` is told besides the request. */
  #info() {
    const native = this.#native;
    const id = this.#id;
    let certificates;
    return {
      protocol: this.#head.protocol,
      get clientCertificates() {
        certificates ??= certificatesOf(native, id);
        if (certificates === undefined) {
          throw cancelled("the request is over");
        }
        return certificates;
      },
    };
  }

  #request() {
    const { method, authority, path, headers } = this.#head;
    const init = { method, headers, signal: this.#controller.signal };
    if (method !== "GET" && method !== "HEAD") {
      init.duplex = "half";
      init.body = new ReadableStream(
        {
          pull: async (controller) => {
            const part = await this.#incoming.recv();
            if (part === undefined) {
              controller.close();
            } else {
              controller.enqueue(part);
            }
          },
        },
        { highWaterMark: 0 },
      );
    }
    return new Request(`https://${authority || "localhost"}${path}`, init);
  }

  async #respond(response) {
    if (this.#ended) {
      // The client gave up while `fetch` ran, which may hold a file or connection open for the body.
      await response.body?.cancel();
      return;
    }
    this.#native.respondHead(this.#id, response.status, [...response.headers].flat());
    if (response.body === null || this.#head.method === "HEAD") {
      await response.body?.cancel();
      return;
    }
    this.#reader = response.body.getReader();
    const turns = new Turns();
    while (!this.#ended) {
      const { done, value } = await this.#reader.read();
      if (done) {
        return;
      }
      const sent = this.#native.respondPart(this.#id, value);
      const turn = sent === Sent.Closed ? undefined : turns.taken(value.byteLength);
      if (sent !== Sent.Done) {
        this.#room ??= deferred();
        await this.#room.promise;
      }
      await turn;
    }
  }

  #end(failed) {
    if (!this.#ended) {
      this.#ended = true;
      this.#bridge.forget(this.#id);
      this.#native.respondEnd(this.#id, failed);
    }
  }

  // Events.

  message(body) {
    this.#incoming.push(body, undefined);
    this.#touch();
  }

  /** The request body ended. It fails only with the client's stream, so the client is gone then. */
  ended({ error }) {
    if (error === undefined) {
      this.#incoming.end(undefined);
      this.#touch();
    } else {
      this.cancelled();
    }
  }

  #touch() {
    if (!this.#isTouched) {
      this.#isTouched = true;
      this.#bridge.touch(this);
    }
  }

  flush() {
    this.#isTouched = false;
    this.#incoming.flush();
  }

  room() {
    this.#room?.resolve();
    this.#room = undefined;
  }

  /** The client gave the request up. */
  cancelled() {
    const error = cancelled("the client cancelled the request");
    this.#end(true);
    this.#controller.abort(error);
    this.#incoming.fail(error);
    this.#left = this.#reader?.cancel(error).catch(() => {});
    this.room();
  }
}
