import chronos, trevrpc

importProto "parrot.proto"

const url = "https://example.com:50051"

proc main() {.async.} =
  let client = newClient()
  let channel = await client.connect(url)
  let parrot = ParrotClient(channel: channel)

  let call = parrot.repeat()
  for text in ["hello", "pretty bird"]:
    discard await call.send(Phrase(text: text))
    let reply = await call.receive()
    echo reply.get.text
  call.finish()
  # The call succeeded once its replies end.
  discard await call.receive()

  await client.close()

waitFor main()
