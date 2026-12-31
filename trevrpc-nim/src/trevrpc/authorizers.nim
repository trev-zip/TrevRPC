## The authorizers that servers come with.

import chronos
import ./bearer, ./handlers, ./status

{.push raises: [], gcsafe.}

func isSame(left, right: openArray[byte]): bool =
  ## Whether they are, which takes as long wherever they differ.
  var difference = left.len xor right.len
  for index in 0 ..< max(left.len, right.len):
    let
      a =
        if index < left.len:
          left[index]
        else:
          0
      b =
        if index < right.len:
          right[index]
        else:
          0
    difference = difference or int(a xor b)
  difference == 0

proc bearerAuthorizer*(
    token: string
): proc(request: AuthorizationRequest): Future[void].Raising([RpcError]) {.
  gcsafe, raises: []
.} {.raises: [RpcError].} =
  ## Accepts the calls that carry `token` as `bearerMetadata` has them do, and refuses the others as
  ## `Unauthenticated`. Fails as `InvalidArgument` for a token that no client could send, such as an
  ## empty one.
  let expected = bearerMetadata(token)[0]
  proc authorize(request: AuthorizationRequest) {.async: (raises: [RpcError]).} =
    for (key, value) in request.metadata:
      if key == expected.key and value.isSame(expected.value):
        return
    raise newRpcError(Unauthenticated, "request is not authenticated")

  authorize
