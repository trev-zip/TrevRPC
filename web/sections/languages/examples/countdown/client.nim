import chronos, trevrpc

importProto "countdown.proto"

const url = "https://example.com:50051"

proc main() {.async.} =
  let client = newClient()
  let channel = await client.connect(url)
  let countdown = CountdownClient(channel: channel)

  let ticks = countdown.start(StartRequest(seconds: 3))
  while (let tick = await ticks.receive(); tick.isSome):
    echo tick.get.remaining

  await client.close()

waitFor main()
