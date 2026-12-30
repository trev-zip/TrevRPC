import { readFile } from "node:fs/promises";

import { createServer } from "trevrpc/server";

import { Weather } from "./gen/weather_pb.js";

const server = createServer({
  tls: {
    cert: await readFile("cert.pem"),
    key: await readFile("key.pem"),
  },
});

server.addService(Weather, {
  getForecast({ city }) {
    return { summary: `Sunny in ${city}`, celsius: 21 };
  },
});

await server.listen({ port: 50051 });
