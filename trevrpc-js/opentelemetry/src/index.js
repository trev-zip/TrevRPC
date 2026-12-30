// `@trevrpc/opentelemetry`: metrics and server spans for the server of trevrpc/server, and trace
// context for the calls of clients, on @opentelemetry/api. It has the metrics, spans and attributes of
// trevrpc-rust/crates/trevrpc-opentelemetry and trevrpc-go/oteltrevrpc.
export { createServerMetrics } from "./metrics.js";
export { createClientPropagation, createServerTracing } from "./tracing.js";
