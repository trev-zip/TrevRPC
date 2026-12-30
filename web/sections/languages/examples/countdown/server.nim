import chronos, trevrpc

importProto "countdown.proto"

proc main() {.async.} =
  let server = newServer(
    ServerOptions(
      port: 50051,
      certificate: readFile("cert.pem"),
      privateKey: readFile("key.pem"),
    )
  )

  server.handle(CountdownStart) do(
    call: ResponseStream[Tick], request: StartRequest
  ) {.async.}:
    for remaining in countdown(request.seconds - 1, 0):
      await sleepAsync(1.seconds)
      discard await call.send(Tick(remaining: remaining))

  await server.start()
  await server.join()

waitFor main()
