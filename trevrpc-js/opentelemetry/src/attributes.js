// What the metrics and spans of calls have in common, by the names of the semantic conventions for
// RPC, https://opentelemetry.io/docs/specs/semconv/rpc/, and those of the other TrevRPC servers.
import { Code } from "trevrpc/client";

/** What this package names its meter and tracer. */
export const ScopeName = "@trevrpc/opentelemetry";

/** The version of the semantic conventions, as the options of a meter or tracer. */
export const ScopeOptions = Object.freeze({
  schemaUrl: "https://opentelemetry.io/schemas/1.43.0",
});

/** The `rpc.system.name` of every call. */
export const SystemName = "trevrpc";

/** The values of `rpc.response.status_code`, which are the names that gRPC gives its codes. */
const StatusCodes = Object.freeze({
  __proto__: null,
  [Code.Ok]: "OK",
  [Code.Cancelled]: "CANCELLED",
  [Code.Unknown]: "UNKNOWN",
  [Code.InvalidArgument]: "INVALID_ARGUMENT",
  [Code.DeadlineExceeded]: "DEADLINE_EXCEEDED",
  [Code.NotFound]: "NOT_FOUND",
  [Code.AlreadyExists]: "ALREADY_EXISTS",
  [Code.PermissionDenied]: "PERMISSION_DENIED",
  [Code.ResourceExhausted]: "RESOURCE_EXHAUSTED",
  [Code.FailedPrecondition]: "FAILED_PRECONDITION",
  [Code.Aborted]: "ABORTED",
  [Code.OutOfRange]: "OUT_OF_RANGE",
  [Code.Unimplemented]: "UNIMPLEMENTED",
  [Code.Internal]: "INTERNAL",
  [Code.Unavailable]: "UNAVAILABLE",
  [Code.DataLoss]: "DATA_LOSS",
  [Code.Unauthenticated]: "UNAUTHENTICATED",
});

/** The codes that mean that the server failed, rather than the client or the call. */
const ServerErrors = new Set([
  Code.Unknown,
  Code.DeadlineExceeded,
  Code.Unimplemented,
  Code.Internal,
  Code.Unavailable,
  Code.DataLoss,
]);

/** The attributes of how a call ended, among them `error.type` if the server failed. */
export function endAttributes(code) {
  const status = StatusCodes[code] ?? "UNKNOWN";
  const attributes = { "rpc.response.status_code": status };
  if (ServerErrors.has(code)) {
    attributes["error.type"] = status;
  }
  return attributes;
}

/** The transports that run over TCP. */
const TcpTransports = new Set(["qmux", "websocket"]);

/** The attributes of how a call arrived. `trevrpc.transport` tells apart those of one protocol. */
export function transportAttributes(transport) {
  return {
    "network.transport": TcpTransports.has(transport) ? "tcp" : "quic",
    "trevrpc.transport": transport,
  };
}
