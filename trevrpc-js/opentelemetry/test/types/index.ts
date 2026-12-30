import { metrics, propagation, trace } from "@opentelemetry/api";
import { connect } from "trevrpc/client";
import { createServer, type ServerInterceptor, type ServerMetrics } from "trevrpc/server";

import {
  createClientPropagation,
  createServerMetrics,
  createServerTracing,
} from "../../src/index.js";

createServerMetrics() satisfies ServerMetrics;
createServerTracing() satisfies ServerInterceptor;
createServer({
  developmentCertificate: true,
  metrics: createServerMetrics({ meterProvider: metrics.getMeterProvider() }),
  interceptors: [
    createServerTracing({
      tracerProvider: trace.getTracerProvider(),
      propagator: propagation,
      trustRemote: true,
    }),
  ],
});
// @ts-expect-error a string is no answer
createServerTracing({ trustRemote: "yes" });
await connect("https://example.com", {
  interceptors: [createClientPropagation(), createClientPropagation({ propagator: propagation })],
});
