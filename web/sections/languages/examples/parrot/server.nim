import chronos, trevrpc

importProto "parrot.proto"

proc main() {.async.} =
  let server = newServer(
    ServerOptions(
      port: 50051,
      certificate: readFile("cert.pem"),
      privateKey: readFile("key.pem"),
    )
  )

  server.handle(ParrotRepeat) do(
    call: MessageStream[Phrase, Phrase]
  ) {.async.}:
    while (let heard = await call.receive(); heard.isSome):
      let reply = Phrase(text: heard.get.text & "!")
      discard await call.send(reply)

  await server.start()
  await server.join()

waitFor main()
