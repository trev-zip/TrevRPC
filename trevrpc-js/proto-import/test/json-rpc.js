// A client of a server that speaks JSON-RPC over standard input and output, as TypeScript's content
// mappers and its language server do.
import { spawn } from "node:child_process";

/**
 * Starts Node.js with `args` until the end of the test `t`. `handlers` gets the server's
 * notifications and requests by their methods, and answers the requests; the others get null.
 */
export function connect(t, args, handlers = {}) {
  const child = spawn(process.execPath, args, { stdio: ["pipe", "pipe", "inherit"] });
  t.after(() => child.kill());
  const waiting = new Map();
  const encode = (message) => {
    const body = JSON.stringify({ jsonrpc: "2.0", ...message });
    return Buffer.from(`Content-Length: ${Buffer.byteLength(body)}\r\n\r\n${body}`);
  };
  const receive = ({ id, method, params, result, error }) => {
    if (method !== undefined) {
      const result = handlers[method]?.(params);
      if (id !== undefined) {
        write(encode({ id, result: result ?? null }));
      }
    } else if (error === undefined) {
      waiting.get(id).resolve(result);
    } else {
      waiting.get(id).reject(new Error(error.message));
    }
  };

  let buffered = Buffer.alloc(0);
  child.stdout.on("data", (chunk) => {
    buffered = Buffer.concat([buffered, chunk]);
    for (;;) {
      const start = buffered.indexOf("\r\n\r\n") + 4;
      if (start < 4) {
        return;
      }
      const end =
        start + Number(/Content-Length: (\d+)/.exec(buffered.toString("latin1", 0, start))[1]);
      if (buffered.length < end) {
        return;
      }
      const message = JSON.parse(buffered.toString("utf8", start, end));
      buffered = buffered.subarray(end);
      receive(message);
    }
  });

  let lastId = 0;
  const write = (bytes) => child.stdin.write(bytes);
  /** A request that isn't sent yet: its bytes, for write(), and the promise of its result. */
  const prepare = (method, params) => {
    const id = ++lastId;
    const result = new Promise((resolve, reject) => waiting.set(id, { resolve, reject }));
    return { message: encode({ id, method, params }), result };
  };
  return {
    prepare,
    write,
    /** Sends a request and returns its result. */
    request: async (method, params) => {
      const { message, result } = prepare(method, params);
      write(message);
      return await result;
    },
    notify: (method, params) => write(encode({ method, params })),
  };
}
