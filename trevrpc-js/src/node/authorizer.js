// The authorizers that servers come with, as the Go, Rust and Erlang ones do.
import { timingSafeEqual } from "node:crypto";

import { bearerMetadata } from "../bearer.js";
import { normalizeMetadata } from "../metadata.js";
import { invalidArgument, unauthenticated } from "../status.js";

/**
 * Returns an authorizer that accepts the calls whose metadata has exactly `value` under `key`, which
 * it compares in constant time, and refuses the others as Unauthenticated.
 */
export function metadataAuthorizer(key, value) {
  const [[name, expected]] = Object.entries(normalizeMetadata({ [key]: value }));
  return ({ metadata }) => {
    const actual = metadata[name];
    if (
      actual === undefined ||
      actual.byteLength !== expected.byteLength ||
      !timingSafeEqual(actual, expected)
    ) {
      throw unauthenticated("request is not authenticated");
    }
  };
}

/**
 * Returns an authorizer that accepts the calls that carry `token` as bearerMetadata() has them do.
 * Throws InvalidArgument for a token that no client could send, such as an empty one.
 */
export function bearerAuthorizer(token) {
  return metadataAuthorizer("authorization", bearerMetadata(token).authorization);
}

/**
 * Returns an authorizer that runs `authorizers` in order, each with the `values` that the ones before
 * it set, and accepts a call only if every one of them does. The first that refuses it ends that, and
 * so does the end of the call, with its reason.
 */
export function chainAuthorizers(...authorizers) {
  if (!authorizers.every((authorizer) => typeof authorizer === "function")) {
    throw invalidArgument("chainAuthorizers takes functions");
  }
  return async (context) => {
    for (const authorizer of authorizers) {
      // Whoever runs the chain must not take it for one that accepted the call.
      context.signal.throwIfAborted();
      checkAuthorized(await authorizer(context));
    }
  };
}

/**
 * Checks what an authorizer returned. One that returns whether it accepts the call, instead of
 * throwing if it does not, must not accept every call.
 */
export function checkAuthorized(result) {
  if (result !== undefined) {
    throw new TypeError("an authorizer must return nothing, and throw to refuse a call");
  }
}
