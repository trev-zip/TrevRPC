import { readFile } from "node:fs/promises";
import { setTimeout } from "node:timers/promises";

import { createServer } from "trevrpc/server";

import { Countdown } from "./gen/countdown_pb.js";

const server = createServer({
  tls: {
    cert: await readFile("cert.pem"),
    key: await readFile("key.pem"),
  },
});

server.addService(Countdown, {
  async *start({ seconds }) {
    for (
      let remaining = seconds - 1;
      remaining >= 0;
      remaining--
    ) {
      await setTimeout(1000);
      yield { remaining };
    }
  },
});

await server.listen({ port: 50051 });
