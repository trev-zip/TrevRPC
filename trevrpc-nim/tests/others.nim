## Serves and calls methods with messages of a proto that is not imported here.

import chronos
import trevrpc

when defined(generated):
  import other_pb, other_trevrpc
else:
  importProto("proto/other.proto", roots = ["proto"])

proc serveOthers*(server: Server) =
  server.handle(OthersGet) do(call: ServerCall, request: Id) -> Future[OthersGet.Res] {.
    async
  .}:
    result.text = "hi"
  server.handle(OthersEcho) do(call: MessageStream[OthersEcho.Req, OthersEcho.Res]) {.
    async
  .}:
    while (let request = await call.receive(); request.isSome):
      doAssert await call.send(request.get)

proc callOthers*(channel: RpcChannel) {.async.} =
  let
    others = OthersClient(channel: channel)
    got = (await others.get(Id())).message
    call = others.echo()
  doAssert got.text == "hi"
  doAssert await call.send(got)
  call.finish()
  doAssert (await call.receive()) == some(got)
