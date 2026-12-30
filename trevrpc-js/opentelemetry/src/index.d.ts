import type { MeterProvider, TextMapPropagator, TracerProvider } from "@opentelemetry/api";
import type { CallInterceptor } from "trevrpc/client";
import type { FinishedCall, ServerInterceptor, ServerMetrics } from "trevrpc/server";

/** Options of `createServerMetrics()`. */
export interface ServerMetricsOptions {
  /** Has the meter that records; by default the global provider when the first call ends. */
  meterProvider?: MeterProvider;
}

/**
 * Returns the `metrics` of a server that record, for every call, those that the server refuses before a
 * handler runs included:
 *
 * - `rpc.server.call.duration`, the duration of the call in seconds;
 * - `rpc.server.request.size` and `rpc.server.response.size`, the bytes of its request message, unless
 *   the call streams them, and of its response messages.
 *
 * Each has the attributes `rpc.system.name` (`trevrpc`), `rpc.method` (`package.Service/Method`, or
 * `_OTHER` for a method that the server does not have, so that clients cannot add series),
 * `rpc.response.status_code` (such as `NOT_FOUND`), `error.type`, the same code, if it means that the
 * server failed (see `createServerTracing()`), `network.transport` (`quic`, or `tcp` for the fallbacks)
 * and `trevrpc.transport` (`quic`, `qmux`, `webtransport` or `websocket`).
 */
export function createServerMetrics(
  options?: ServerMetricsOptions,
): ServerMetrics & { callFinished(call: FinishedCall): void };

/** Options of `createServerTracing()`. */
export interface ServerTracingOptions {
  /** Has the tracer that starts the spans; the global provider by default. */
  tracerProvider?: TracerProvider;
  /** Reads the client's trace context from the request metadata; the global one by default. */
  propagator?: TextMapPropagator;
  /**
   * Whether to continue the trace of the client, with its baggage. False by default, as suits a public
   * API: each span then starts a trace, and links to the client's span, so that clients choose neither
   * the trace that the server records its work in nor its sampling.
   */
  trustRemote?: boolean;
}

/**
 * Returns an interceptor that traces each call that a handler serves in a server span. The span is the
 * active one in the handler and the interceptors after this one, so what they trace belongs to it. For
 * that the application needs a context manager, such as the SDK for Node.js sets up. Put the interceptor
 * first in the server's `interceptors`. Calls that the server refuses before that have no span.
 *
 * The span is named after the method, `package.Service/Method`, and has the attributes
 * `rpc.system.name`, `rpc.method`, `network.transport` and `trevrpc.transport` like the metrics, and
 * `client.address` and `client.port`. When the call ends it gets `rpc.response.status_code`, and an
 * error status, `error.type` and an `exception` event with the error if the code means that the server
 * failed: `UNKNOWN`, `DEADLINE_EXCEEDED`, `UNIMPLEMENTED`, `INTERNAL`, `UNAVAILABLE` or `DATA_LOSS`.
 * The event has the error that the handler threw, also when the client is only told of an internal one.
 */
export function createServerTracing(options?: ServerTracingOptions): ServerInterceptor;

/** Options of `createClientPropagation()`. */
export interface ClientPropagationOptions {
  /** Writes the trace context to the request metadata; the global one by default. */
  propagator?: TextMapPropagator;
}

/**
 * Returns an interceptor for a channel or client, in browsers and Node.js, that sends the active trace
 * context and baggage with each call. A server that trusts them continues the trace.
 */
export function createClientPropagation(options?: ClientPropagationOptions): CallInterceptor;
