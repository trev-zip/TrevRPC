import { connect, createClient } from "trevrpc/client";

import { Countdown } from "./gen/countdown_pb.js";

const channel = await connect(
  "https://example.com:50051/trevrpc",
);
const client = createClient(Countdown, channel);

for await (const tick of await client.start({
  seconds: 3,
})) {
  console.log(tick.remaining);
}

channel.close();
