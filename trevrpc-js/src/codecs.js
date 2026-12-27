/**
 * Where withCodecs() keeps a service's codecs: a symbol of the global registry, so that every copy
 * of this package finds them, such as the one that @trevrpc/server depends on next to an
 * application's own.
 */
const ServiceCodecs = Symbol.for("@trevrpc/client.codecs");

/**
 * Gives `service` the codecs of its request and response types, and returns it. The services of a
 * `_pb.js` that protoc-gen-trevrpc-js generates run it, so that their clients and servers use the
 * codecs; those that protoc-gen-es generates have none, and use protobuf-es.
 */
export function withCodecs(service, codecs) {
  Object.defineProperty(service, ServiceCodecs, { value: codecs });
  return service;
}

/**
 * The codecs of a service's messages, by message type. A codec applies only to the very schema it
 * was generated with, the one in the same `_pb.js`, and of several codecs of one type, the first is
 * used.
 */
export function codecsOf(service) {
  const bySchema = new Map();
  for (const codec of service[ServiceCodecs] ?? []) {
    if (!bySchema.has(codec.schema)) {
      bySchema.set(codec.schema, codec);
    }
  }
  return bySchema;
}
