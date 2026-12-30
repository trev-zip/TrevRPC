// What the tests share: SDKs that keep what is recorded.
import { context } from "@opentelemetry/api";
import { AsyncLocalStorageContextManager } from "@opentelemetry/context-async-hooks";
import {
  CompositePropagator,
  W3CBaggagePropagator,
  W3CTraceContextPropagator,
} from "@opentelemetry/core";
import { AggregationTemporality, MeterProvider, MetricReader } from "@opentelemetry/sdk-metrics";
import {
  InMemorySpanExporter,
  SimpleSpanProcessor,
  TracerProvider,
} from "@opentelemetry/sdk-trace";

export const propagator = new CompositePropagator({
  propagators: [new W3CTraceContextPropagator(), new W3CBaggagePropagator()],
});

context.setGlobalContextManager(new AsyncLocalStorageContextManager());

class Reader extends MetricReader {
  onForceFlush() {}
  onShutdown() {}
}

/** A meter provider, and measured() for what its instruments recorded, by name. */
export function meter() {
  const reader = new Reader({
    aggregationTemporalitySelector: () => AggregationTemporality.CUMULATIVE,
  });
  const meterProvider = new MeterProvider({ readers: [reader] });
  return {
    meterProvider,
    measured: async () => {
      const { resourceMetrics, errors } = await reader.collect();
      if (errors.length > 0) {
        throw errors[0];
      }
      const scopes = resourceMetrics.scopeMetrics.map(({ scope, metrics }) => ({
        scope,
        metrics: Object.fromEntries(metrics.map((metric) => [metric.descriptor.name, metric])),
      }));
      return scopes[0];
    },
  };
}

/** A tracer provider, and the exporter that keeps its spans. */
export function tracer() {
  const exporter = new InMemorySpanExporter();
  const tracerProvider = new TracerProvider({
    spanProcessors: [new SimpleSpanProcessor({ exporter })],
  });
  return { tracerProvider, exporter, spans: () => exporter.getFinishedSpans() };
}
