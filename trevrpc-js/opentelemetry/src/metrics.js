import { ValueType, metrics } from "@opentelemetry/api";

import {
  ScopeName,
  ScopeOptions,
  SystemName,
  endAttributes,
  transportAttributes,
} from "./attributes.js";

/** The bucket boundaries of the duration in seconds, from the semantic conventions. */
const DurationBuckets = [0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10];
/** The bucket boundaries of the sizes, in bytes. */
const SizeBuckets = [
  0,
  64,
  256,
  1 << 10,
  4 << 10,
  16 << 10,
  64 << 10,
  256 << 10,
  1 << 20,
  4 << 20,
  16 << 20,
];

/** The `rpc.method` of a call of a method that the server does not have, whose name clients choose. */
const OtherMethod = "_OTHER";

/** Returns the `metrics` of a server; see index.d.ts. */
export function createServerMetrics({ meterProvider } = {}) {
  let instruments;
  return {
    callFinished(call) {
      // Not before, as a global meter provider that is set later is not known yet.
      instruments ??= createInstruments(meterProvider ?? metrics.getMeterProvider());
      const attributes = {
        "rpc.system.name": SystemName,
        "rpc.method": call.registered ? `${call.service}/${call.name}` : OtherMethod,
        ...endAttributes(call.code),
        ...transportAttributes(call.transport),
      };
      instruments.duration.record(call.elapsedMs / 1000, attributes);
      instruments.requestSize.record(call.requestBytes, attributes);
      instruments.responseSize.record(call.responseBytes, attributes);
    },
  };
}

function createInstruments(provider) {
  const meter = provider.getMeter(ScopeName, undefined, ScopeOptions);
  const size = (name, description) =>
    meter.createHistogram(name, {
      description,
      unit: "By",
      valueType: ValueType.INT,
      advice: { explicitBucketBoundaries: SizeBuckets },
    });
  return {
    duration: meter.createHistogram("rpc.server.call.duration", {
      description: "Measures the duration of an incoming Remote Procedure Call (RPC).",
      unit: "s",
      advice: { explicitBucketBoundaries: DurationBuckets },
    }),
    requestSize: size("rpc.server.request.size", "Measures the size of RPC request bodies."),
    responseSize: size("rpc.server.response.size", "Measures the size of RPC response bodies."),
  };
}
