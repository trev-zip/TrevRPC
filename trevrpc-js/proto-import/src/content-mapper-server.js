// TypeScript's content mapper for .proto files. TypeScript starts it, as the typescript field of
// package.json says, and sends JSON-RPC requests over standard input:
// https://www.typescriptlang.org/docs/handbook/content-mappers/implementation.html
//
// TypeScript gives up on a mapper that takes 5 seconds to answer initialize, and has no option to
// wait longer. So this file only imports what Node.js has built in: the compiler and the generators
// take most of the time the mapper takes to start, which is several times as long on a busy machine.

/** What the other requests do, loaded at the first of them. */
const mapper = () => import("./content-mapper.js");

const handlers = {
  initialize: () => ({ positionEncoding: "utf-16", diagnosticSource: "proto" }),
};
for (const method of ["openProject", "transform", "closeProject"]) {
  handlers[method] = async (params) => (await mapper()).handlers[method](params);
}

// JSON-RPC messages, each after a Content-Length header, as in the language server protocol.
let buffered = Buffer.alloc(0);
process.stdin.on("data", (chunk) => {
  buffered = Buffer.concat([buffered, chunk]);
  for (;;) {
    const headerEnd = buffered.indexOf("\r\n\r\n");
    if (headerEnd < 0) {
      return;
    }
    const start = headerEnd + 4;
    const [, length] = /content-length: *(\d+)/i.exec(buffered.toString("latin1", 0, headerEnd));
    const end = start + Number(length);
    if (buffered.length < end) {
      return;
    }
    void respond(JSON.parse(buffered.toString("utf8", start, end)));
    buffered = buffered.subarray(end);
  }
});

async function respond({ id, method, params }) {
  let outcome;
  try {
    if (!Object.hasOwn(handlers, method)) {
      outcome = { error: { code: -32601, message: `unknown method ${method}` } };
    } else {
      outcome = { result: await handlers[method](params) };
    }
  } catch (error) {
    outcome = { error: { code: -32603, message: String(error?.stack ?? error) } };
  }
  const message = JSON.stringify({ jsonrpc: "2.0", id, ...outcome });
  process.stdout.write(`Content-Length: ${Buffer.byteLength(message)}\r\n\r\n${message}`);
}
