## Drives the client against the Echo server of trevrpc-ffi's tests
## (trevrpc-rust/crates/trevrpc-ffi/tests/support), which answers with the bytes of the request.
##
## usage: client URL ROOTS.pem

import std/[importutils, os, sequtils]
import chronos, chronos/threadsync
import trevrpc, trevrpc/[events, ffi]
import ./support

privateAccess(EventQueue)

let
  Echo = newMethod("/trevrpc.interop.v1.Echo/Unary", Unary)
  EchoClient = newMethod("/trevrpc.interop.v1.Echo/ClientStream", ClientStreaming)
  EchoServer = newMethod("/trevrpc.interop.v1.Echo/ServerStream", ServerStreaming)
  Missing = newMethod("/trevrpc.interop.v1.Echo/No", Unary)
  EchoBidi = newMethod("/trevrpc.interop.v1.Echo/Bidi", BidirectionalStreaming)

proc message(index: int, size = 4): seq[byte] =
  ## An EchoRequest whose message is unlike the others'.
  result = newSeq[byte](max(size, 4))
  for shift in 0 .. 3:
    result[shift] = byte((index shr (8 * shift)) and 0xff)

proc testUnary(channel: RpcChannel) {.async.} =
  let response = await channel.unary(Echo, message(1))
  doAssert response.body == message(1)
  doAssert (await channel.unary(Echo, @[])).body.len == 0

  discard expectError(Unimplemented, await channel.unary(Missing, @[]))
  # An EchoRequest that asks to fail with RESOURCE_EXHAUSTED, which says when to retry.
  let status = expectError(ResourceExhausted, await channel.unary(Echo, @[0x18'u8, 8]))
  doAssert status.message == "asked to"
  doAssert status.details.len == 1
  doAssert status.details[0].typeName == "google.rpc.RetryInfo"

proc testMetadata(channel: RpcChannel) {.async.} =
  let options = CallOptions(metadata: @[("Interop-Header", @[1'u8, 0, 2])])
  let response = await channel.unary(Echo, message(1), options)
  doAssert response.headers == @[("interop-header", @[1'u8, 0, 2])]
  doAssert response.trailers == @[("interop-trailer", @[1'u8, 0, 2])]

  let call = channel.stream(EchoBidi, options = options)
  doAssert await call.send(message(2))
  call.finish()
  doAssert (await call.receive()) == some(message(2))
  doAssert call.headers == response.headers
  doAssert (await call.receive()).isNone
  doAssert call.trailers == response.trailers

proc testConcurrent(channel: RpcChannel) {.async.} =
  var calls: seq[Future[Response].Raising([CancelledError, RpcError])]
  for index in 0 ..< 500:
    calls.add channel.unary(Echo, message(index))
  for index, call in calls:
    doAssert (await call).body == message(index)

proc testBidi(channel: RpcChannel) {.async.} =
  let call = channel.stream(EchoBidi)
  for index in 0 ..< 200:
    doAssert await call.send(message(index))
    doAssert (await call.receive()) == some(message(index))
  call.finish()
  doAssert (await call.receive()).isNone
  doAssert not await call.send(message(0))

proc testReceives(channel: RpcChannel) {.async.} =
  ## Several receives wait at once, and each message goes to one of them.
  let call = channel.stream(EchoBidi)
  for index in 0 ..< 100:
    let
      first = call.receive()
      second = call.receive()
      timed = call.receiveTimed()
    await sleepAsync(ZeroDuration)
    var received: seq[seq[byte]]
    for part in 0 .. 2:
      doAssert await call.send(message(3 * index + part))
      if index mod 2 == 0:
        await sleepAsync(1.milliseconds)
    received.add (await first).get
    received.add (await second).get
    received.add (await timed).get.body
    for part in 0 .. 2:
      doAssert message(3 * index + part) in received
  let last = [call.receive(), call.receive()]
  call.finish()
  for receiving in last:
    doAssert (await receiving).isNone

proc testClientStream(channel: RpcChannel) {.async.} =
  let call = channel.stream(EchoClient)
  var all: seq[byte]
  for index in 0 ..< 10:
    doAssert await call.send(message(index))
    all.add message(index)
  call.finish()
  doAssert (await call.receive()) == some(all)
  doAssert (await call.receive()).isNone

proc testServerStream(channel: RpcChannel) {.async.} =
  const Count = 20_000
  let call = channel.stream(
    EchoServer,
    message(7),
    CallOptions(metadata: @[("interop-count", @(($Count).toOpenArrayByte(0, 4)))]),
  )
  doAssert not await call.send(message(0))
  for index in 0 ..< Count:
    doAssert (await call.receive()) == some(message(7)), $index
  doAssert (await call.receive()).isNone

  let timed = channel.stream(EchoServer, message(7), CallOptions(messageTiming: true))
  let received = (await timed.receiveTimed()).get
  doAssert received.body == message(7) and received.wireSize >= 4
  doAssert received.firstByteAt.get <= received.lastByteAt.get
  doAssert (await timed.receiveTimed()).isNone

proc setBackups(channel: RpcChannel, addresses: seq[string]): StatusCode =
  try:
    channel.setBackupAddresses(addresses)
    Ok
  except RpcError as error:
    error.status.code

proc testOptions(client: Client, channel: RpcChannel, url, roots: string) {.async.} =
  let stats = channel.stats
  doAssert stats.transport == some(Quic) and stats.bytesSent.get > 0
  doAssert stats.smoothedRtt.get > ZeroDuration
  doAssert channel.isConnected

  let metadata: Metadata = @[("interop-header", @[9'u8])]
  channel.setMetadata(metadata)
  doAssert (await channel.unary(Echo, message(1))).headers == metadata
  channel.setMetadata(@[])
  doAssert (await channel.unary(Echo, message(1))).headers.len == 0

  let call = channel.stream(
    EchoBidi,
    options = CallOptions(priority: some(Priority(urgency: 1)), priorityUpdates: true),
  )
  call.setPriority(Priority(urgency: 7, incremental: true))
  doAssert await call.send(message(1), MessageOptions(group: 1, urgency: some(0'u8)))
  # Larger ones than there are count as the least urgent.
  call.setPriority(Priority(urgency: 255))
  doAssert await call.send(message(1), MessageOptions(group: 1, urgency: some(8'u8)))
  call.supersede(beforeGroup = 1)
  call.finish()
  for _ in 1 .. 2:
    doAssert (await call.receive()) == some(message(1))
  doAssert (await call.receive()).isNone

  # A channel that trusts nobody but the server, and says so of a dictionary that is none.
  var options = ChannelOptions(
    serverName: "localhost",
    rootCertificates: roots,
    onlyRootCertificates: true,
    transport: Quic,
    connectTimeout: 5.seconds,
    idleTimeout: 20.seconds,
    maxQuicConnections: 1,
    maxMessageSize: 1024,
    metadata: metadata,
  )
  let other = await client.connect(url, options)
  doAssert (await other.unary(Echo, message(1))).headers == metadata
  discard expectError(ResourceExhausted, await other.unary(Echo, message(1, 2048)))
  # Backup paths need a channel that allows them.
  doAssert other.setBackups(@["127.0.0.2"]) == InvalidArgument
  await other.close()
  options.dictionaries = @[Dictionary(data: @[1'u8], messages: @["a.B", "a.C"])]
  discard expectError(InvalidArgument, await client.connect(url, options))

proc testMultipath(client: Client, url, roots: string) {.async.} =
  ## That calls go on over a backup path is for trevrpc-ffi's own test, whose server can lose one.
  let channel = await client.connect(
    url,
    ChannelOptions(
      serverName: "localhost", rootCertificates: roots, transport: Quic, multipath: true
    ),
  )
  for addresses in [@["127.0.0.2", "2001:db8::1"], @["127.0.0.2"], @[]]:
    doAssert channel.setBackups(addresses) == Ok
    doAssert (await channel.unary(Echo, message(1))).body == message(1)
  for refused in [@["nonsense"], @["0.0.0.0"], @["127.0.0.2", "127.0.0.3", "127.0.0.4"]]:
    doAssert channel.setBackups(refused) == InvalidArgument
  await channel.close()
  doAssert channel.setBackups(@["127.0.0.2"]) == Cancelled

proc testBackpressure(channel: RpcChannel) {.async.} =
  ## Nobody receives, so sends stop finding room. A send that is cancelled then is not sent, and the
  ## others that wait keep their order.
  const Size = 16 * 1024
  let call = channel.stream(EchoBidi)
  var sent = 0
  # `withTimeout` cancels the send that finds no room, since the server stopped reading as well. On a busy
  # machine it may only be slow, and there may be room again later.
  while await call.send(message(sent, Size)).withTimeout(200.milliseconds):
    inc sent
    doAssert sent < 100_000
  # None that waits goes on before this returns to the event loop, so these fill the call.
  var
    waiting: seq[Future[bool].Raising([CancelledError])]
    unfinished = 0
  while unfinished < 10:
    let send = call.send(message(sent + waiting.len, Size))
    waiting.add send
    if not send.finished:
      inc unfinished
    else:
      # Otherwise the call ended, and none would ever wait.
      doAssert send.value, "the call ended"
    doAssert sent + waiting.len < 100_000

  for index in 0 ..< sent + waiting.len:
    doAssert (await call.receive()) == some(message(index, Size)), $index
  for send in waiting:
    doAssert await send
  call.finish()
  doAssert (await call.receive()).isNone
  echo "backpressure: ", sent, " messages sent before the first refusal"

proc testCancel(channel: RpcChannel) {.async.} =
  # Receives that are cancelled lose no message.
  let call = channel.stream(EchoBidi)
  doAssert not await call.receive().withTimeout(20.milliseconds)
  doAssert await call.send(message(1))
  doAssert (await call.receive()) == some(message(1))
  call.cancel()
  discard expectError(Cancelled, await call.receive())
  doAssert not await call.send(message(2))

  # Calls whose futures are cancelled, before and after they are on their way.
  for index in 0 ..< 200:
    let request = channel.unary(Echo, message(index))
    if index mod 2 == 0:
      await sleepAsync(ZeroDuration)
    await request.cancelAndWait()
    doAssert request.finished

  let late = channel.stream(EchoBidi, options = CallOptions(timeout: 50.milliseconds))
  discard expectError(DeadlineExceeded, await late.receive())

proc testConnect(client: Client, url, roots: string) {.async.} =
  discard expectError(InvalidArgument, await client.connect("http://localhost"))
  # Its certificate is signed by nobody else trusted.
  discard expectError(
    Unavailable,
    await client.connect(url, ChannelOptions(serverName: "localhost", transport: Quic)),
  )
  # Nobody answers.
  let connecting =
    client.connect("https://192.0.2.1:1", ChannelOptions(transport: Quic))
  doAssert not await connecting.withTimeout(20.milliseconds)
  doAssert connecting.cancelled

  let channel = await client.connect(
    url,
    ChannelOptions(serverName: "localhost", rootCertificates: roots, transport: Quic),
  )
  await channel.close()
  await channel.close()
  discard expectError(Cancelled, await channel.unary(Echo, @[]))

proc testClose(client: Client, channel: RpcChannel) {.async.} =
  ## Closing the client ends what is still going on.
  let
    call = channel.stream(EchoBidi)
    receiving = call.receive()
    abandoned = channel.stream(EchoBidi)
  doAssert await abandoned.send(message(1))
  await client.close()
  discard expectError(Cancelled, await receiving)
  discard expectError(Cancelled, await channel.unary(Echo, @[]))
  doAssert not await call.send(message(1))
  call.finish()
  call.cancel()
  await channel.close()
  await client.close()

type Woken = object ## Whom the library signals an event.
  loop, test: ThreadSignalPtr

{.push stackTrace: off.}
proc wakeBoth(context: pointer) {.cdecl, gcsafe, raises: [].} =
  ## Runs on the library's threads.
  let woken = cast[ptr Woken](context)
  discard woken.loop.fireSync()
  discard woken.test.fireSync()

{.pop.}

proc reuseMemory() =
  ## Frees what nobody refers to and fills that memory, so that whoever still uses it fails.
  GC_fullCollect()
  var blocks: seq[seq[byte]]
  for size in 1 .. 100:
    for _ in 1 .. 200:
      blocks.add newSeqWith(8 * size, 0xff'u8)

proc testCloseWhileWoken(url, roots: string) {.async.} =
  ## Closes clients in the turns of the event loop around the one in which it hears of their events.
  for turns in 0 .. 4:
    let client = newClient()
    let channel = await client.connect(
      url,
      ChannelOptions(serverName: "localhost", rootCertificates: roots, transport: Quic),
    )
    var woken = Woken(loop: client.signal, test: ThreadSignalPtr.new().get())
    doAssert trevrpc_queue_set_wake(client.raw, wakeBoth, addr woken) == resOk
    let call = channel.unary(Echo, message(turns))
    # Holds up the event loop until the library signals the answer, which it hears of in its next turn.
    doAssert woken.test.waitSync(10.seconds).get()
    # On Windows, another thread hands the signal to the event loop. Nothing says when it did.
    os.sleep(5)
    for _ in 1 .. turns:
      await sleepAsync(ZeroDuration)
    let closing = client.close()
    # On Windows, the event loop's next turn still uses what the wait for the signal had.
    reuseMemory()
    await closing
    try:
      doAssert (await call).body == message(turns)
    except RpcError as error:
      doAssert error.status.code == Cancelled, error.msg
    discard woken.test.close()

type Server = object
  url, roots: string

proc clientThread(server: Server) {.thread.} =
  ## A client of its own, on an event loop of its own, that calls the same methods.
  proc calls() {.async.} =
    let client = newClient()
    let channel = await client.connect(
      server.url,
      ChannelOptions(
        serverName: "localhost", rootCertificates: server.roots, transport: Quic
      ),
    )
    await channel.testConcurrent()
    await channel.testBidi()
    await client.close()

  {.cast(gcsafe).}:
    waitFor calls()

proc testThreads(url, roots: string) =
  var threads: array[4, Thread[Server]]
  for thread in threads.mitems:
    createThread(thread, clientThread, Server(url: url, roots: roots))
  joinThreads(threads)

proc main(url, roots: string) {.async.} =
  for _ in 1 .. 2:
    let client = newClient()
    let channel = await client.connect(
      url,
      ChannelOptions(serverName: "localhost", rootCertificates: roots, transport: Quic),
    )
    await channel.testUnary()
    await channel.testMetadata()
    await channel.testConcurrent()
    await channel.testBidi()
    await channel.testReceives()
    await channel.testClientStream()
    await channel.testServerStream()
    await client.testOptions(channel, url, roots)
    await client.testMultipath(url, roots)
    await channel.testBackpressure()
    await channel.testCancel()
    await client.testConnect(url, roots)
    await client.testClose(channel)
  await testCloseWhileWoken(url, roots)
  testThreads(url, roots)
  echo "ok"

waitFor main(paramStr(1), readFile(paramStr(2)))
