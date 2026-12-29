## A program of a user, whom the package comes to without the rest of the repository: native/release.nix
## compiles it with what a release has.

import chronos, trevrpc

importProto "greet.proto"

proc main() {.async.} =
  let certificate = newDevelopmentCertificate()
  let server =
    newServer(ServerOptions(address: "127.0.0.1", developmentCertificate: certificate))
  server.handle(GreeterGreet) do(
    call: ServerCall, request: GreetRequest
  ) -> Future[GreetReply] {.async.}:
    return GreetReply(text: "Hello, " & request.name)
  await server.start()

  let client = newClient()
  let channel = await client.connect(
    "https://127.0.0.1:" & $server.port,
    ChannelOptions(rootCertificates: certificate.pem),
  )
  let response = await GreeterClient(channel: channel).greet(GreetRequest(name: "Nim"))
  echo response.message.text

  await client.close()
  await server.stop()

waitFor main()
