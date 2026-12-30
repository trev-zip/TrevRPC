import { readFile } from "node:fs/promises";

import { createServer } from "trevrpc/server";

import { Parrot } from "./gen/parrot_pb.js";

const server = createServer({
  tls: {
    cert: await readFile("cert.pem"),
    key: await readFile("key.pem"),
  },
});

server.addService(Parrot, {
  async *repeat(phrases) {
    for await (const { text } of phrases) {
      yield { text: `${text}!` };
    }
  },
});

await server.listen({ port: 50051 });
