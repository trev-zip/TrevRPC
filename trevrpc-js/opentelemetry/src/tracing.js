import {
  ROOT_CONTEXT,
  SpanKind,
  SpanStatusCode,
  context as contexts,
  isSpanContextValid,
  propagation,
  trace,
} from "@opentelemetry/api";
import { Code } from "trevrpc/client";

import {
  ScopeName,
  ScopeOptions,
  SystemName,
  endAttributes,
  transportAttributes,
} from "./attributes.js";

const utf8 = new TextDecoder("utf-8", { fatal: true });

/** Reads what a propagator left in the metadata of a call, whose keys are in lowercase. */
const metadataGetter = Object.freeze({
  keys: (metadata) => Object.keys(metadata),
  get(metadata, key) {
    const value = metadata[key.toLowerCase()];
    if (value === undefined) {
      return undefined;
    }
    try {
      return utf8.decode(value);
    } catch {
      return undefined;
    }
  },
});

const metadataSetter = Object.freeze({
  set(metadata, key, value) {
    metadata[key.toLowerCase()] = value;
  },
});

/** Returns the interceptor of a server that traces its calls; see index.d.ts. */
export function createServerTracing({
  // Not the API itself, whose getTracer() drops the options. A provider that is set later has its spans.
  tracerProvider = trace.getTracerProvider(),
  propagator = propagation,
  trustRemote = false,
} = {}) {
  const tracer = tracerProvider.getTracer(ScopeName, undefined, ScopeOptions);
  return (call) => {
    const method = `${call.service}/${call.name}`;
    const attributes = {
      "rpc.system.name": SystemName,
      "rpc.method": method,
      ...transportAttributes(call.transport),
    };
    const { remoteAddress, metadata } = call;
    if (remoteAddress !== undefined) {
      attributes["client.address"] = remoteAddress.address;
      attributes["client.port"] = remoteAddress.port;
    }
    const options = { kind: SpanKind.SERVER, attributes };
    let context = contexts.active();
    if (trustRemote) {
      context = propagator.extract(context, metadata, metadataGetter);
    } else {
      // Apart from the active context, so that nothing else of what the client sent gets there.
      const remote = trace.getSpanContext(
        propagator.extract(ROOT_CONTEXT, metadata, metadataGetter),
      );
      options.root = true;
      options.links =
        remote !== undefined && isSpanContextValid(remote) ? [{ context: remote }] : [];
    }
    const span = tracer.startSpan(method, options, context);
    contexts.with(trace.setSpan(context, span), () => call.adoptAsyncContext());
    return (end) => finish(span, end);
  };
}

function finish(span, { code, error }) {
  const attributes = endAttributes(code);
  span.setAttributes(attributes);
  const type = attributes["error.type"];
  if (type !== undefined) {
    span.setStatus({ code: SpanStatusCode.ERROR, message: type });
    span.recordException(exception(error));
  }
  span.end();
}

/**
 * What failed a call. An error that is no status, which the client only learns of as an internal one,
 * is the cause of the status that the server made of it.
 */
function exception(error) {
  const { code, statusMessage, cause } = error;
  const thrown =
    code === Code.Internal && statusMessage === "internal server error" && cause !== undefined
      ? cause
      : error;
  return thrown instanceof Error ? thrown : String(thrown);
}

/** Returns the interceptor of a client that sends its trace context; see index.d.ts. */
export function createClientPropagation({ propagator = propagation } = {}) {
  return (call) => {
    propagator.inject(contexts.active(), call.metadata, metadataSetter);
  };
}
