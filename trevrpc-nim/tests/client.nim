## Drives the client against the Echo server of trevrpc-ffi's tests
## (trevrpc-rust/crates/trevrpc-ffi/tests/support), which answers with the bytes of the request.
##
## usage: client URL ROOTS.pem

import std/[importutils, os]
import chronos, chronos/threadsync
import trevrpc

privateAccess(Client)

const
  Unary = "/trevrpc.interop.v1.Echo/Unary"
  Bidi = "/trevrpc.interop.v1.Echo/Bidi"
  ReadAhead = 64 ## How many messages of a call the library lets wait.

proc message(index: int, size = 4): seq[byte] =
  ## An EchoRequest whose message is unlike the others'.
  result = newSeq[byte](max(size, 4))
  for shift in 0 .. 3:
    result[shift] = byte((index shr (8 * shift)) and 0xff)

template expectError(expected: StatusCode, body: untyped): Status =
  var status: Status
  try:
    discard body
    doAssert false, "it should fail as " & $expected
  except RpcError as error:
    doAssert error.status.code == expected, error.msg
    status = error.status
  status

proc testUnary(channel: RpcChannel) {.async.} =
  let response = await channel.unary(Unary, message(1))
  doAssert response.body == message(1)
  doAssert (await channel.unary(Unary, @[])).body.len == 0

  discard expectError(Unimplemented, await channel.unary("/trevrpc.interop.v1.Echo/No", @[]))
  # An EchoRequest that asks to fail with RESOURCE_EXHAUSTED, which says when to retry.
  let status = expectError(ResourceExhausted, await channel.unary(Unary, @[0x18'u8, 8]))
  doAssert status.message == "asked to"
  doAssert status.details.len == 1
  doAssert status.details[0].typeName == "google.rpc.RetryInfo"

proc testMetadata(channel: RpcChannel) {.async.} =
  let options = CallOptions(metadata: @[("Interop-Header", @[1'u8, 0, 2])])
  let response = await channel.unary(Unary, message(1), options)
  doAssert response.headers == @[("interop-header", @[1'u8, 0, 2])]
  doAssert response.trailers == @[("interop-trailer", @[1'u8, 0, 2])]

  let call = channel.bidi(Bidi, options)
  doAssert await call.send(message(2))
  call.finish()
  doAssert (await call.receive()) == some(message(2))
  doAssert call.headers == response.headers
  doAssert (await call.receive()).isNone
  doAssert call.trailers == response.trailers

proc testConcurrent(channel: RpcChannel) {.async.} =
  var calls: seq[Future[Response].Raising([CancelledError, RpcError])]
  for index in 0 ..< 500:
    calls.add channel.unary(Unary, message(index))
  for index, call in calls:
    doAssert (await call).body == message(index)

proc testBidi(channel: RpcChannel) {.async.} =
  let call = channel.bidi(Bidi)
  for index in 0 ..< 200:
    doAssert await call.send(message(index))
    doAssert (await call.receive()) == some(message(index))
  call.finish()
  doAssert (await call.receive()).isNone
  doAssert not await call.send(message(0))

proc testBackpressure(channel: RpcChannel) {.async.} =
  ## Nobody receives, so sends stop finding room, and the messages that wait here stay few. A send
  ## that is cancelled then is not sent, and the others that wait keep their order.
  const Size = 16 * 1024
  let call = channel.bidi(Bidi)
  var sent = 0
  # `withTimeout` cancels the send that finds no room, since the server stopped reading as well.
  while await call.send(message(sent, Size)).withTimeout(200.milliseconds):
    inc sent
    doAssert sent < 100_000
  var waiting: seq[Future[bool].Raising([CancelledError])]
  for index in sent ..< sent + 10:
    waiting.add call.send(message(index, Size))
  await sleepAsync(100.milliseconds)
  doAssert not waiting[0].finished
  doAssert call.waiting <= ReadAhead, $call.waiting

  for index in 0 ..< sent + waiting.len:
    doAssert (await call.receive()) == some(message(index, Size)), $index
  for send in waiting:
    doAssert await send
  call.finish()
  doAssert (await call.receive()).isNone
  echo "backpressure: ", sent, " messages sent before the first refusal"

proc testCancel(channel: RpcChannel) {.async.} =
  # Receives that are cancelled lose no message.
  let call = channel.bidi(Bidi)
  doAssert not await call.receive().withTimeout(20.milliseconds)
  doAssert await call.send(message(1))
  doAssert (await call.receive()) == some(message(1))
  call.cancel()
  discard expectError(Cancelled, await call.receive())
  doAssert not await call.send(message(2))

  # Calls whose futures are cancelled, before and after they are on their way.
  for index in 0 ..< 200:
    let request = channel.unary(Unary, message(index))
    if index mod 2 == 0:
      await sleepAsync(ZeroDuration)
    await request.cancelAndWait()
    doAssert request.finished

  let late = channel.bidi(Bidi, CallOptions(timeout: 50.milliseconds))
  discard expectError(DeadlineExceeded, await late.receive())

proc testConnect(client: Client, url, roots: string) {.async.} =
  discard expectError(InvalidArgument, await client.connect("http://localhost"))
  # Its certificate is signed by nobody else trusted.
  discard expectError(
    Unavailable, await client.connect(url, ChannelOptions(serverName: "localhost", quicOnly: true))
  )
  # Nobody answers.
  let connecting = client.connect("https://192.0.2.1:1", ChannelOptions(quicOnly: true))
  doAssert not await connecting.withTimeout(20.milliseconds)
  doAssert connecting.cancelled

  let channel = await client.connect(
    url, ChannelOptions(serverName: "localhost", rootCertificates: roots, quicOnly: true)
  )
  await channel.close()
  await channel.close()
  discard expectError(Cancelled, await channel.unary(Unary, @[]))

proc testClose(client: Client, channel: RpcChannel) {.async.} =
  ## Closing the client ends what is still going on.
  let
    call = channel.bidi(Bidi)
    receiving = call.receive()
    abandoned = channel.bidi(Bidi)
  doAssert await abandoned.send(message(1))
  await client.close()
  discard expectError(Cancelled, await receiving)
  discard expectError(Cancelled, await channel.unary(Unary, @[]))
  doAssert not await call.send(message(1))
  call.finish()
  call.cancel()
  await channel.close()
  await client.close()

proc testCloseWhileWoken(url, roots: string) {.async.} =
  ## Closes clients in the turns of the event loop around the one in which it hears of their events.
  for turns in 0 .. 4:
    let client = newClient()
    let channel = await client.connect(
      url, ChannelOptions(serverName: "localhost", rootCertificates: roots, quicOnly: true)
    )
    let call = channel.unary(Unary, message(turns))
    # Holds up the event loop until the library signals the answer, and leaves the signal for its next
    # turn.
    doAssert client.signal.waitSync(10.seconds).get()
    doAssert client.signal.fireSync().get()
    for _ in 1 .. turns:
      await sleepAsync(ZeroDuration)
    await client.close()
    try:
      doAssert (await call).body == message(turns)
    except RpcError as error:
      doAssert error.status.code == Cancelled, error.msg

proc main(url, roots: string) {.async.} =
  for _ in 1 .. 2:
    let client = newClient()
    let channel = await client.connect(
      url, ChannelOptions(serverName: "localhost", rootCertificates: roots, quicOnly: true)
    )
    await channel.testUnary()
    await channel.testMetadata()
    await channel.testConcurrent()
    await channel.testBidi()
    await channel.testBackpressure()
    await channel.testCancel()
    await client.testConnect(url, roots)
    await client.testClose(channel)
  await testCloseWhileWoken(url, roots)
  echo "ok"

waitFor main(paramStr(1), readFile(paramStr(2)))
