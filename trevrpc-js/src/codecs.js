import { invalidArgument } from "./status.js";

/**
 * The codecs of the `codecs` option of a client or server, by message type. A codec is used only for the very
 * schema it was generated with: the one its `_trevrpc.js` imports from the `_pb.js` the service
 * comes from. Of several codecs of one type, the first is used.
 */
export function codecsBySchema(codecs) {
  const bySchema = new Map();
  if (codecs == null) {
    return bySchema;
  }
  if (typeof codecs[Symbol.iterator] !== "function" || typeof codecs === "string") {
    throw invalidArgument("codecs must be an array of message codecs");
  }
  for (const codec of codecs) {
    if (
      codec?.schema?.kind !== "message" ||
      typeof codec.encode !== "function" ||
      typeof codec.decode !== "function"
    ) {
      throw invalidArgument(
        "codecs must hold the message codecs that protoc-gen-trevrpc-js generates",
      );
    }
    if (!bySchema.has(codec.schema)) {
      bySchema.set(codec.schema, codec);
    }
  }
  return bySchema;
}
