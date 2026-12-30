## What makes and reads bearer tokens, with the cases of trevrpc-rust/src/bearer.rs.

import trevrpc

proc bytes(text: string): seq[byte] =
  @(text.toOpenArrayByte(0, text.high))

template expectError(expected: StatusCode, reason: string, body: untyped) =
  try:
    discard body
    doAssert false, "it should fail as " & $expected
  except RpcError as error:
    doAssert error.status == Status(code: expected, message: reason), error.msg

proc testRead() =
  for (value, token) in [
    ("Bearer abc.DEF-123_~+/==", "abc.DEF-123_~+/=="),
    ("bEaReR token", "token"),
    ("Bearer   token", "token"),
  ]:
    doAssert bearerToken(@[("authorization", bytes(value))]) == token, value
  # Other metadata does not matter.
  doAssert bearerToken(
    @[("a", @[]), ("authorization", bytes("Bearer token")), ("z", bytes("Bearer z"))]
  ) == "token"

  expectError(Unauthenticated, "missing bearer token", bearerToken(@[]))
  expectError(
    Unauthenticated,
    "missing bearer token",
    bearerToken(@[("other", bytes("Bearer token"))]),
  )
  for value in [
    "", "token", "Bearer", "Bearer ", "Basic dXNlcjpwYXNz", "Bearertoken",
    "Bearer\ttoken", "Bearer token ", "Bearer to ken", "Bearer ==", "Bearer a=b",
    "Bearer a,b", "Bearer t\xffken", "Bearer token\0",
  ]:
    expectError(
      Unauthenticated,
      "malformed bearer token",
      bearerToken(@[("authorization", bytes(value))]),
    )
  # None of several is the one.
  let entry = bearerMetadata("token")
  expectError(Unauthenticated, "malformed bearer token", bearerToken(entry & entry))

proc testMake() =
  for token in ["abc", "abc.DEF-123_~+/", "abc.DEF-123_~+/==", "a", "a="]:
    let metadata = bearerMetadata(token)
    doAssert metadata == @[("authorization", bytes("Bearer " & token))]
    doAssert bearerToken(metadata) == token
  for token in [
    "", "==", " token", "token ", "to ken", "token\n", "tökén", "١", "a=b", "a,b"
  ]:
    expectError(
      InvalidArgument, "bearer token is not a b64token", bearerMetadata(token)
    )

testRead()
testMake()
echo "ok"
