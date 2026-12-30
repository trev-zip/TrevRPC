import { connect, createClient } from "trevrpc/client";

import { Parrot } from "./gen/parrot_pb.js";

const channel = await connect(
  "https://example.com:50051/trevrpc",
);
const client = createClient(Parrot, channel);

const call = await client.repeat();
for (const text of ["hello", "pretty bird"]) {
  await call.send({ text });
  const reply = await call.recv();
  console.log(reply?.text);
}
await call.closeSend();
// The call succeeded once its replies end.
await call.recv();

channel.close();
