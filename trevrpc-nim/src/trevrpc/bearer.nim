## Bearer credentials in the `authorization` metadata, as RFC 6750 defines them.

import std/strutils
import ./status

{.push raises: [], gcsafe.}

const
  Key = "authorization"
  Scheme = "Bearer "
  TokenChars = Letters + Digits + {'-', '.', '_', '~', '+', '/'}

func isToken(token: string): bool =
  ## Whether it is what RFC 6750 calls a `b64token`, which servers in every language take.
  let unpadded = token.strip(leading = false, chars = {'='})
  unpadded.len > 0 and unpadded.allCharsInSet(TokenChars)

proc bearerMetadata*(token: string): Metadata {.raises: [RpcError].} =
  ## The metadata that carries a token, for `CallOptions`, `ChannelOptions` or `setMetadata`. A token
  ## has ASCII letters, digits and `-._~+/`, and may end in `=`. Any other fails as
  ## `InvalidArgument`: a server would refuse it as it does one that expired.
  if not token.isToken:
    raise newRpcError(InvalidArgument, "bearer token is not a b64token")
  @[(Key, @(toOpenArrayByte(Scheme & token, 0, Scheme.len + token.high)))]

proc bearerToken*(metadata: Metadata): string {.raises: [RpcError].} =
  ## The token in the metadata of a call. Fails as `Unauthenticated` without one, or if it is
  ## malformed. Whether the token is a good one is for the caller to check.
  var credentials: seq[string]
  for (key, value) in metadata:
    if key == Key:
      var text = newStringOfCap(value.len)
      for character in value:
        text.add char(character)
      credentials.add text
  if credentials.len == 0:
    raise newRpcError(Unauthenticated, "missing bearer token")
  if credentials.len == 1 and
      cmpIgnoreCase(credentials[0].substr(0, Scheme.high), Scheme) == 0:
    result = credentials[0].substr(Scheme.len).strip(trailing = false, chars = {' '})
  if not result.isToken:
    raise newRpcError(Unauthenticated, "malformed bearer token")
