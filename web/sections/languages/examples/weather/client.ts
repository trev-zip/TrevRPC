import { connect, createClient } from "trevrpc/client";

import { Weather } from "./gen/weather_pb.js";

const channel = await connect(
  "https://example.com:50051/trevrpc",
);
const client = createClient(Weather, channel);

const forecast = await client.getForecast({ city: "Oslo" });
console.log(`${forecast.summary}, ${forecast.celsius} °C`);

channel.close();
