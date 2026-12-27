// What crosses to and from trevrpc-rust besides messages: metadata and statuses, as the payloads of
// HEADERS and STATUS frames, and priorities and message options as numbers.
import { decodeWireMessage } from "../framing.js";
import { Code, statusError } from "../status.js";
import * as server from "../wire-server.js";
import { RpcHeaders, RpcStatus } from "../wire.js";

/** The metadata `payload` holds, or none if it is undefined. */
export function unmarshalMetadata(payload) {
  return payload === undefined ? {} : decodeWireMessage(RpcHeaders, payload).metadata;
}

/** Encodes metadata with bytes as values; undefined for none. */
export function marshalMetadata(metadata) {
  for (const _ in metadata) {
    return server.RpcHeaders.encode({ metadata });
  }
  return undefined;
}

/**
 * The final status `payload` holds, `{ code, message, metadata }`, with the TrevRpcError it is as
 * `error` unless it is OK. No payload is OK.
 */
export function unmarshalStatus(payload) {
  if (payload === undefined) {
    return { status: { code: Code.Ok, message: "", metadata: {} }, error: undefined };
  }
  const { code, message, metadata, details } = decodeWireMessage(RpcStatus, payload);
  return {
    status: { code, message, metadata },
    error: code === Code.Ok ? undefined : statusError(code, message, metadata, undefined, details),
  };
}

/** Encodes a TrevRpcError as a status. */
export function marshalStatus(error) {
  return server.RpcStatus.encode({
    code: error.code,
    message: error.statusMessage,
    metadata: error.metadata,
    details: error.details,
  });
}

/** A checked priority as a number: its urgency, plus eight if it is incremental. */
export function priorityCode({ urgency, incremental }) {
  return incremental ? urgency + 8 : urgency;
}

/** The priority of a number from priorityCode(). */
export function priorityOf(code) {
  return { urgency: code & 7, incremental: code >= 8 };
}
