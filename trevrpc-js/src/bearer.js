// Bearer credentials in the `authorization` metadata, as RFC 6750 defines them: the server's parser and
// the client's builder share the token syntax.
import { invalidArgument, unauthenticated } from "./status.js";

// RFC 6750's b64token, as the servers' bearer token parsers accept it:
// 1*( ALPHA / DIGIT / "-" / "." / "_" / "~" / "+" / "/" ) *"=".
const b64Token = /^[A-Za-z0-9\-._~+/]+=*$/;

/** The scheme, whose case does not matter, and spaces, ahead of the token. */
const scheme = /^bearer +/i;

// A byte order mark is none of the credentials, so it must not be left out of them.
const utf8 = new TextDecoder("utf-8", { ignoreBOM: true });

/**
 * Returns the request metadata that carries `token` as bearer credentials: the `authorization` key
 * with the value `Bearer <token>`. It accepts the tokens that the servers' bearer token parsers do,
 * the RFC 6750 `b64token` syntax, and throws an InvalidArgument TrevRpcError for any other, such as
 * an empty one or one with whitespace, which a server would reject as Unauthenticated, and which a
 * client could not tell from an expired session.
 */
export function bearerMetadata(token) {
  if (typeof token !== "string" || !b64Token.test(token)) {
    throw invalidArgument("bearer token is not a b64token");
  }
  return { authorization: `Bearer ${token}` };
}

/**
 * Returns the token of the `authorization` entry of a call's request metadata, which must hold bearer
 * credentials: the case-insensitive scheme `Bearer`, one or more spaces, and a `b64token`. Throws an
 * Unauthenticated TrevRpcError when the entry is missing or holds anything else, whose message tells
 * the two apart.
 */
export function bearerToken(metadata) {
  const value = metadata.authorization;
  if (value === undefined) {
    throw unauthenticated("missing bearer token");
  }
  const credentials = utf8.decode(value);
  const token = credentials.replace(scheme, "");
  if (token === credentials || !b64Token.test(token)) {
    throw unauthenticated("malformed bearer token");
  }
  return token;
}
