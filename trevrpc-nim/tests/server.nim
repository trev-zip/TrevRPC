## Serves, and calls the server, on one event loop.

import std/[os, strutils]
when defined(posix):
  from std/posix import SIGTERM, getpid, kill
import chronos
import trevrpc, trevrpc/calls
import ./support

let
  Echo = newMethod("/test.v1.Test/Echo", Unary)
  Fail = newMethod("/test.v1.Test/Fail", Unary)
  Crash = newMethod("/test.v1.Test/Crash", Unary)
  Describe = newMethod("/test.v1.Test/Describe", Unary)
  Slow = newMethod("/test.v1.Test/Slow", Unary)
  Collect = newMethod("/test.v1.Test/Collect", ClientStreaming)
  Count = newMethod("/test.v1.Test/Count", ServerStreaming)
  Chat = newMethod(
    "/test.v1.Test/Chat",
    BidirectionalStreaming,
    options = MethodOptions(priority: some(Priority(urgency: 1))),
  )
  State = newMethod(
    "/test.v1.Test/State",
    ServerStreaming,
    options = MethodOptions(responseDelivery: Droppable),
  )
  Missing = newMethod("/test.v1.Test/Missing", Unary)

type Seen = ref object
  cancelled: int ## Handlers that were.
  failed: int ## Handlers that heard from `receive` or `send` that their call is over.
  waiting: int ## Handlers that wait for nothing to come.
  errors: seq[string]

proc wait(seen: Seen) {.async: (raises: [CancelledError]).} =
  ## Until the handler is cancelled.
  inc seen.waiting
  try:
    await newAsyncEvent().wait()
  finally:
    dec seen.waiting

template counted(seen: Seen, body: untyped) =
  ## Counts the handler if it is cancelled in `body`, or its requests fail.
  try:
    body
  except CancelledError as error:
    inc seen.cancelled
    raise error
  except RpcError as error:
    inc seen.failed
    raise error

proc newTestServer(seen: Seen, options: ServerOptions): Server =
  result = newServer(options)
  result.onError = proc(call: Call, error: ref CatchableError) =
    seen.errors.add error.msg

  result.handle(Echo) do(call: ServerCall) -> Future[seq[byte]] {.async.}:
    if call.request.len > 0 and call.request[0] == byte('s'):
      await sleepAsync(5.milliseconds)
    return call.request

  result.handle(Fail) do(call: ServerCall) -> Future[seq[byte]] {.
    async: (raises: [RpcError])
  .}:
    call.setTrailers(@[("set", bytes("trailer"))])
    raise newRpcError(
      Status(
        code: ResourceExhausted,
        message: "too much",
        metadata: @[("raised", bytes("trailer"))],
        details: @[StatusDetail(typeName: "test.v1.Detail", value: @[10'u8, 1, 0])],
      )
    )

  result.handle(Crash) do(call: ServerCall) -> Future[seq[byte]] {.async.}:
    if call.request == bytes("metadata"):
      call.setTrailers(@[("no spaces", bytes("value"))])
      return bytes("response")
    raise newException(ValueError, "a secret")

  result.handle(Describe) do(call: ServerCall) -> Future[seq[byte]] {.async.}:
    let info = call.info
    doAssert call.stats.transport == some(info.transport)
    call.sendHeaders(call.metadata)
    try:
      call.sendHeaders(@[])
      doAssert false, "the headers are sent once"
    except RpcError as error:
      doAssert error.status.code == FailedPrecondition
    call.setTrailers(call.metadata)
    doAssert (await call.receive()).isNone
    doAssert call.trySend(@[]) == Ended
    return bytes(
      [
        $info.transport,
        info.peer.get.host,
        $info.priority.get.urgency,
        $info.earlyData,
        $(info.timeLeft.get > 50.seconds),
      ].join(" ")
    )

  result.handle(Slow) do(call: ServerCall) -> Future[seq[byte]] {.async.}:
    seen.counted:
      await seen.wait()

  result.handle(Collect) do(call: ServerCall) -> Future[seq[byte]] {.async.}:
    var all: seq[byte]
    while (let request = await call.receive(); request.isSome):
      all.add request.get
    return all

  result.handle(Count) do(call: ServerCall) {.async.}:
    seen.counted:
      for index in 0 ..< parseInt(call.request.text):
        if not await call.send(bytes($index)):
          inc seen.failed
          return

  result.handle(Chat) do(call: ServerCall) {.async.}:
    call.sendHeaders(@[("greeting", bytes("hello"))])
    seen.counted:
      while (let request = await call.receive(); request.isSome):
        doAssert await call.send(request.get)
        if request.get == bytes("wait"):
          await seen.wait()
    call.setTrailers(@[("farewell", bytes("bye"))])

  result.handle(State) do(call: ServerCall) {.async.}:
    for tick in 1'u64 .. 200'u64:
      call.supersede(beforeGroup = tick)
      doAssert await call.send(@[byte(tick)], MessageOptions(group: tick))

proc testUnary(channel: RpcChannel, seen: Seen) {.async.} =
  doAssert (await channel.unary(Echo, bytes("hi"))).body == bytes("hi")
  doAssert (await channel.unary(Echo, @[])).body.len == 0
  let options = CallOptions(
    metadata: @[("Test-Key", bytes("value"))],
    timeout: 1.minutes,
    priority: some(Priority(urgency: 2)),
  )
  let response = await channel.unary(Describe, @[], options)
  doAssert response.body.text == "Quic 127.0.0.1 2 false true", response.body.text
  doAssert response.headers == @[("test-key", bytes("value"))]
  doAssert response.trailers == response.headers

  let status = expectError(ResourceExhausted, await channel.unary(Fail, @[]))
  doAssert status.message == "too much"
  doAssert status.details ==
    @[StatusDetail(typeName: "test.v1.Detail", value: @[10'u8, 1, 0])]
  doAssert status.metadata.len == 2
  for key in ["raised", "set"]:
    doAssert (key, bytes("trailer")) in status.metadata
  # The client does not hear what else a handler raised.
  let failed = expectError(Internal, await channel.unary(Crash, @[]))
  doAssert "secret" notin failed.message
  doAssert seen.errors.len == 1 and seen.errors[0].startsWith("a secret"), $seen.errors
  discard expectError(Internal, await channel.unary(Crash, bytes("metadata")))
  discard expectError(Unimplemented, await channel.unary(Missing, @[]))

proc testConcurrent(channel: RpcChannel) {.async.} =
  var calls: seq[Future[Response].Raising([CancelledError, RpcError])]
  for index in 0 ..< 500:
    calls.add channel.unary(
      Echo, bytes((if index mod 2 == 0: "slow" else: "") & $index)
    )
  for index, call in calls:
    doAssert (await call).body.text.endsWith($index)

proc testStreams(channel: RpcChannel) {.async.} =
  let collect = channel.stream(Collect)
  for part in ["one", "two", "three"]:
    doAssert await collect.send(bytes(part))
  collect.finish()
  doAssert (await collect.receive()) == some(bytes("onetwothree"))
  doAssert (await collect.receive()).isNone

  const Messages = 50_000
  let count = channel.stream(Count, bytes($Messages))
  # The server fills what is read ahead, and waits.
  await sleepAsync(50.milliseconds)
  for index in 0 ..< Messages:
    doAssert (await count.receive()) == some(bytes($index)), $index
  doAssert (await count.receive()).isNone

  let chat = channel.stream(Chat)
  for index in 0 ..< 200:
    doAssert await chat.send(bytes($index))
    doAssert (await chat.receive()) == some(bytes($index))
  doAssert chat.headers == @[("greeting", bytes("hello"))]
  chat.finish()
  doAssert (await chat.receive()).isNone
  doAssert chat.trailers == @[("farewell", bytes("bye"))]

  let state = channel.stream(State)
  var newest = 0'u8
  while (let tick = await state.receive(); tick.isSome):
    newest = max(newest, tick.get[0])
  doAssert newest == 200

proc until(condition: proc(): bool {.gcsafe, raises: [].}) {.async.} =
  let started = Moment.now
  while not condition():
    doAssert Moment.now - started < 10.seconds
    await sleepAsync(1.milliseconds)

proc testCancelled(channel: RpcChannel, seen: Seen) {.async.} =
  ## The handler of a call that ends is cancelled, whatever it waits for.
  let before = seen.cancelled
  seen.failed = 0
  let slow = channel.unary(Slow, @[])
  await until(
    proc(): bool =
      seen.waiting == 1
  )
  await slow.cancelAndWait()
  await until(
    proc(): bool =
      seen.cancelled == before + 1
  )

  let chat = channel.stream(Chat)
  doAssert await chat.send(bytes("wait"))
  doAssert (await chat.receive()).isSome
  chat.cancel()
  await until(
    proc(): bool =
      seen.cancelled == before + 2
  )

  # Long enough for the handler to start before.
  let late = channel.unary(Slow, @[], CallOptions(timeout: 2.seconds))
  await until(
    proc(): bool =
      seen.waiting == 1
  )
  discard expectError(DeadlineExceeded, await late)
  await until(
    proc(): bool =
      seen.cancelled == before + 3 and seen.waiting == 0
  )

  # Those that wait for a message, or for room.
  let receiving = channel.stream(Chat)
  doAssert await receiving.send(bytes("hi"))
  doAssert (await receiving.receive()).isSome
  receiving.cancel()
  # They may hear first that the requests failed, or that the call takes no more.
  await until(
    proc(): bool =
      seen.cancelled + seen.failed == before + 4
  )
  let sending = channel.stream(Count, bytes("1000000000"))
  doAssert (await sending.receive()).isSome
  sending.cancel()
  await until(
    proc(): bool =
      seen.cancelled + seen.failed == before + 5
  )
  doAssert (await channel.unary(Echo, bytes("still"))).body == bytes("still")

proc testReadiness(certificate: DevelopmentCertificate) {.async.} =
  ## Whoever waits for a channel hears that it lost its connection, has another, and is closed.
  let
    client = newClient()
    seen = Seen()
  var options = ServerOptions(address: "127.0.0.1", developmentCertificate: certificate)
  let first = newTestServer(seen, options)
  await first.start()
  # The next one is where the channel looks for it.
  options.port = first.port
  let second = newTestServer(seen, options)

  let channel = await client.connect(first, certificate)
  await channel.waitUntilConnected()
  let
    initial = ChannelState(connected: true, generation: 1)
    lost = ChannelState(connected: false, generation: 1)
    replaced = ChannelState(connected: true, generation: 2)
  doAssert channel.state == initial and channel.isConnected

  var states: seq[ChannelState]
  proc watch() {.async.} =
    var state = channel.state
    try:
      while true:
        states.add state
        state = await channel.nextState(state)
    except RpcError as error:
      doAssert error.status.code == Cancelled, error.msg

  let
    watching = watch()
    losing = [channel.nextState(initial), channel.nextState(initial)]
    given = channel.nextState(initial)
  await given.cancelAndWait()
  doAssert given.cancelled and not losing[0].finished
  await first.stop()
  for waiting in losing:
    doAssert (await waiting) == lost
  doAssert channel.state == lost and not channel.isConnected

  let
    connecting = [channel.waitUntilConnected(), channel.waitUntilConnected()]
    abandoned = channel.waitUntilConnected()
  await abandoned.cancelAndWait()
  doAssert abandoned.cancelled and not connecting[0].finished
  await second.start()
  for waiting in connecting:
    await waiting
  doAssert channel.state == replaced
  # It was connected before too, but not as it is now.
  doAssert (await channel.nextState(initial)) == replaced
  doAssert (await channel.unary(Echo, bytes("again"))).body == bytes("again")

  let closing = channel.nextState(replaced)
  await channel.close()
  discard expectError(Cancelled, await closing)
  await watching
  doAssert states == @[initial, lost, replaced], $states
  # It has another state than then, but it is over.
  discard expectError(Cancelled, await channel.nextState(replaced))
  discard expectError(
    Cancelled,
    block:
      await channel.waitUntilConnected()
      0,
  )

  # So does closing the client.
  let
    other = await client.connect(second, certificate)
    ending = other.nextState(other.state)
  await client.close()
  discard expectError(Cancelled, await ending)
  await second.stop()

proc testReplaced(certificate: DevelopmentCertificate) {.async.} =
  ## A connection that got calls early gives way to the one that a server answers, over TCP here, as
  ## nobody answers over UDP.
  proc ignore(
      transport: DatagramTransport, remote: TransportAddress
  ) {.async: (raises: []).} =
    discard

  let
    client = newClient()
    server = newTestServer(
      Seen(),
      ServerOptions(
        address: "127.0.0.1", developmentCertificate: certificate, earlyData: true
      ),
    )
    silent = newDatagramTransport(ignore, local = initTAddress("127.0.0.1:0"))
  await server.start()
  let
    earlier = await client.connect(server, certificate)
    channel = await client.connect(
      "https://127.0.0.1:" & $silent.localAddress.port,
      ChannelOptions(
        rootCertificates: certificate.pem,
        onlyRootCertificates: true,
        tcpHost: "127.0.0.1",
        tcpPort: server.tcpPort,
        earlyData: true,
        session: await earlier.session(),
      ),
    )
  var state = channel.state
  while state != ChannelState(connected: true, generation: 2):
    doAssert state.generation == 1, $state
    state = await channel.nextState(state)
  doAssert channel.stats.transport == some(Qmux)
  doAssert (await channel.unary(Echo, bytes("answered"))).body == bytes("answered")
  await client.close()
  await server.stop()
  await silent.closeWait()

proc testStart(certificate: DevelopmentCertificate, port: uint16) {.async.} =
  template startFails(expected: StatusCode, server: Server): string =
    var message: string
    try:
      await server.start()
      doAssert false, "it should not start"
    except RpcError as error:
      doAssert error.status.code == expected, error.msg
      message = error.status.message
    message

  let listen = ServerOptions(address: "127.0.0.1", developmentCertificate: certificate)
  doAssert "certificate" in
    startFails(InvalidArgument, newServer(ServerOptions(address: "127.0.0.1")))
  var options = listen
  options.port = port
  doAssert "cannot listen on UDP" in startFails(Unavailable, newServer(options))
  options = listen
  options.webTransport = true
  options.allowedOrigins = @["example.com"]
  doAssert "origin" in startFails(InvalidArgument, newServer(options))

  # Bounds of every kind, and starting that is given up.
  options = listen
  options.maxCalls = noLimit
  options.maxConnections = 2
  options.idleTimeout = InfiniteDuration
  options.requestTimeout = 5.seconds
  options.trustedTcpProxies = @["10.0.0.0/8"]
  options.noMultipath = true
  let server = newServer(options)
  for turns in 0 .. 3:
    let starting = server.start()
    for _ in 0 ..< turns:
      await sleepAsync(ZeroDuration)
    await starting.cancelAndWait()
    await server.stop()
  await server.start()
  let first = server.port
  await server.stop()
  await server.stop()
  await server.start()
  doAssert first != 0 and server.port != 0 and server.tcpPort != 0
  await server.stop()

proc testStop(
    client: Client, server: Server, certificate: DevelopmentCertificate, seen: Seen
) {.async.} =
  ## Stopping cancels the handlers, and frees the port.
  let
    channel = await client.connect(server, certificate)
    before = seen.cancelled
    slow = channel.unary(Slow, @[])
    joined = server.join()
  await until(
    proc(): bool =
      seen.waiting == 1
  )
  doAssert not joined.finished
  await server.stop()
  doAssert seen.waiting == 0 and seen.cancelled == before + 1
  await joined
  try:
    discard await slow
    doAssert false, "the server is gone"
  except RpcError as error:
    doAssert error.status.code in {Cancelled, Unavailable}, error.msg

proc testKept(client: Client, certificate: DevelopmentCertificate) {.async.} =
  ## A call that outlives its server does not become one of the next, whose calls have the same
  ## handles.
  var calls: seq[ServerCall]
  let server =
    newServer(ServerOptions(address: "127.0.0.1", developmentCertificate: certificate))
  server.handle(Chat) do(call: ServerCall) {.async.}:
    calls.add call
    discard await call.send(bytes("hello"))
    await newAsyncEvent().wait()
  for turn in 0 .. 1:
    await server.start()
    let
      channel = await client.connect(server, certificate)
      chat = channel.stream(Chat)
    doAssert (await chat.receive()) == some(bytes("hello"))
    doAssert calls.len == turn + 1
    if turn == 1:
      doAssert calls[0].handle == calls[1].handle, "the test needs the same handle"
      doAssert calls[0].trySend(bytes("stray")) == Ended
      doAssert not await calls[0].send(bytes("stray"))
      calls[0].supersede()
      discard expectError(Cancelled, calls[0].info)
      doAssert calls[1].trySend(bytes("own")) == Sent
      doAssert (await chat.receive()) == some(bytes("own"))
    # Several stops wait for the same end, and starting again waits for them.
    let stops = [server.stop(), server.stop()]
    if turn == 1:
      let starting = server.start()
      for stopping in stops:
        await stopping
      await starting
      let again = await client.connect(server, certificate)
      await again.close()
      await server.stop()
    for stopping in stops:
      await stopping
    await channel.close()

type
  UserName = distinct string

  Watched = ref object ## What the server of `testInterceptors` did.
    log: seq[string] ## The interceptors and handlers that ran, and how calls ended.
    trailers: Metadata ## Of the last call that ended.
    seen: Seen
    chat: StreamingCall ## The one that its own handler cancels.

proc newWatchedServer(watched: Watched, certificate: DevelopmentCertificate): Server =
  let server =
    newServer(ServerOptions(address: "127.0.0.1", developmentCertificate: certificate))
  result = server
  server.onError = proc(call: Call, error: ref CatchableError) =
    watched.seen.errors.add error.msg

  server.addInterceptor do(call: ServerCall) -> Future[CallFinish] {.async.}:
    watched.log.add "outer " & call.rpcMethod.path
    return proc(status: Status) =
      watched.log.add "outer " & $status.code & " " & status.message
      watched.trailers = status.metadata

  # Without a finish function.
  server.addInterceptor do(call: ServerCall) {.async.}:
    doAssert call.value(UserName).isNone and call.value(string).isNone
    for (key, value) in call.metadata:
      case key
      of "user":
        call.setValue("nobody")
        call.setValue(UserName("nobody"))
        call.setValue(UserName(value.text))
      of "refuse":
        raise newRpcError(Unauthenticated, "who are you?")
      of "crash":
        raise newException(ValueError, "a secret")
      of "wait":
        await watched.seen.wait()
      of "swallow":
        try:
          await watched.seen.wait()
        except CancelledError:
          discard
      else:
        discard

  server.addInterceptor do(call: ServerCall) -> Future[CallFinish] {.
    async: (raises: [])
  .}:
    watched.log.add "inner"
    if call.rpcMethod.kind == Unary:
      return proc(status: Status) =
        doAssert call.rpcMethod == Echo or call.rpcMethod == Crash
        watched.log.add "inner " & $status.code

  server.handle(Echo) do(call: ServerCall) -> Future[seq[byte]] {.async.}:
    watched.log.add "handler"
    call.setTrailers(@[("set", bytes("trailer"))])
    if call.request == bytes("wait"):
      await watched.seen.wait()
    let user = call.value(UserName).get(UserName("")).string
    return bytes(user & " " & call.value(string).get(""))

  server.handle(Crash) do(call: ServerCall) -> Future[seq[byte]] {.async.}:
    call.setTrailers(@[("no spaces", bytes("value"))])

  server.handle(Chat) do(call: ServerCall) {.async.}:
    watched.log.add "handler"
    discard await call.receive()
    watched.chat.cancel()
    # Without a turn of the event loop, so that nobody here heard yet how the call ended.
    while call.trySend(bytes("more")) != Ended:
      os.sleep(1)

proc testInterceptors(client: Client, certificate: DevelopmentCertificate) {.async.} =
  let
    watched = Watched(seen: Seen())
    seen = watched.seen
    server = newWatchedServer(watched, certificate)
  await server.start()
  let channel = await client.connect(server, certificate)

  template expectLog(expected: varargs[string]) =
    ## What the calls since the last time did, the last of which may only be ending.
    await until(
      proc(): bool =
        watched.log.len >= expected.len
    )
    doAssert watched.log == @expected, $watched.log
    watched.log.setLen(0)

  proc with(key: string, value = ""): CallOptions =
    CallOptions(metadata: @[(key, bytes(value))])

  # In order, and backwards once the call ended.
  let response = await channel.unary(Echo, @[], with("user", "nim"))
  doAssert response.body.text == "nim nobody"
  expectLog("outer /test.v1.Test/Echo", "inner", "handler", "inner Ok", "outer Ok ")
  doAssert watched.trailers == @[("set", bytes("trailer"))]
  # The values are of one call.
  doAssert (await channel.unary(Echo, @[])).body.text == " "
  watched.log.setLen(0)

  # One that raises ends the call, for which neither later ones nor the handler run.
  let refused =
    expectError(Unauthenticated, await channel.unary(Echo, @[], with("refuse")))
  doAssert refused.message == "who are you?"
  expectLog("outer /test.v1.Test/Echo", "outer Unauthenticated who are you?")
  let crashed = expectError(Internal, await channel.unary(Echo, @[], with("crash")))
  doAssert "secret" notin crashed.message
  doAssert seen.errors.len == 1 and seen.errors[0].startsWith("a secret"), $seen.errors
  expectLog("outer /test.v1.Test/Echo", "outer Internal the handler failed")

  # What the client gets, not what the handler returned.
  discard expectError(Internal, await channel.unary(Crash, @[]))
  expectLog(
    "outer /test.v1.Test/Crash", "inner", "inner Internal",
    "outer Internal the handler set invalid metadata",
  )

  # They do not see calls of what the server does not have.
  discard expectError(Unimplemented, await channel.unary(Missing, @[]))
  expectLog()

  # A call that ends while one waits, also if that returns nonetheless.
  for how in ["wait", "swallow"]:
    let waiting = channel.unary(Echo, @[], with(how))
    await until(
      proc(): bool =
        seen.waiting == 1
    )
    await waiting.cancelAndWait()
    expectLog(
      "outer /test.v1.Test/Echo", "outer Cancelled the client cancelled the call"
    )
    doAssert seen.waiting == 0

  # A call that ends while its handler waits, which is done before.
  let slow = channel.unary(Echo, bytes("wait"))
  await until(
    proc(): bool =
      seen.waiting == 1
  )
  await slow.cancelAndWait()
  expectLog(
    "outer /test.v1.Test/Echo", "inner", "handler", "inner Cancelled",
    "outer Cancelled the client cancelled the call",
  )
  doAssert seen.waiting == 0

  # One that ended before its handler returned, which did not hear of it.
  watched.chat = channel.stream(Chat)
  doAssert await watched.chat.send(bytes("hi"))
  expectLog(
    "outer /test.v1.Test/Chat", "inner", "handler",
    "outer Cancelled the client cancelled the call",
  )

  # Stopping waits for all of them.
  let stopped = channel.unary(Echo, bytes("wait"))
  await until(
    proc(): bool =
      seen.waiting == 1
  )
  await server.stop()
  doAssert watched.log ==
    @[
      "outer /test.v1.Test/Echo", "inner", "handler", "inner Unavailable",
      "outer Unavailable the server stops",
    ], $watched.log
  await stopped.cancelAndWait()
  await channel.close()

when defined(posix):
  proc testSignals(certificate: DevelopmentCertificate) {.async.} =
    ## Whoever waits for a signal of the process gets it, not the library's threads, on which it would
    ## end the process. On Windows, no thread gets a signal in place of another.
    let server = newServer(
      ServerOptions(address: "127.0.0.1", developmentCertificate: certificate)
    )
    await server.start()
    for _ in 1 .. 20:
      let told = waitSignal(SIGTERM)
      doAssert kill(getpid(), SIGTERM) == 0
      await told.wait(10.seconds)
    await server.stop()

proc testUrgencies(client: Client, certificate: DevelopmentCertificate) {.async.} =
  ## Those above 7 count as 7, for a method, a call and one that changes.
  let
    Watched = newMethod(
      "/test.v1.Test/Watched",
      BidirectionalStreaming,
      options = MethodOptions(priority: some(Priority(urgency: 8))),
    )
    server = newServer(
      ServerOptions(address: "127.0.0.1", developmentCertificate: certificate)
    )
  server.handle(Watched) do(call: ServerCall) {.async.}:
    while (await call.receive()).isSome:
      doAssert await call.send(bytes($call.info.priority.get.urgency))
  await server.start()
  let
    channel = await client.connect(server, certificate)
    options = CallOptions(priority: some(Priority(urgency: 200)), priorityUpdates: true)
    call = channel.stream(Watched, options = options)

  proc becomes(urgency: string) {.async.} =
    ## Asks until the server has heard of it.
    while true:
      doAssert await call.send(bytes("which?"))
      if (await call.receive()) == some(bytes(urgency)):
        break

  await becomes("7").wait(10.seconds)
  call.setPriority(Priority(urgency: 0))
  await becomes("0").wait(10.seconds)
  call.setPriority(Priority(urgency: 255))
  await becomes("7").wait(10.seconds)
  call.finish()
  doAssert (await call.receive()).isNone
  # A call without one has the method's.
  let own = channel.stream(Watched)
  doAssert await own.send(bytes("which?"))
  doAssert (await own.receive()) == some(bytes("7"))
  own.cancel()
  await channel.close()
  await server.stop()

proc testIdle(client: Client, certificate: DevelopmentCertificate) {.async.} =
  ## The idle timeout of a server counts while a handler waits for a request, and not while it is busy
  ## with something else. Only messages that take almost 3 seconds would fail this on a busy machine.
  type Before = enum
    Nothing ## The handler asks for no request before it is busy.
    Received ## It got one.
    GaveUp ## It stopped waiting for the next one.

  let
    log = newAsyncQueue[string]()
    resume = newAsyncEvent()
    server = newServer(
      ServerOptions(
        address: "127.0.0.1",
        developmentCertificate: certificate,
        streamIdleTimeout: 3.seconds,
      )
    )
  server.handle(Collect) do(call: ServerCall) -> Future[seq[byte]] {.async.}:
    let before = Before(call.metadata[0][1][0])
    if before != Nothing:
      doAssert (await call.receive()) == some(bytes("one"))
    if before == GaveUp:
      doAssert not await call.receive().withTimeout(100.milliseconds)
    log.add "busy"
    await resume.wait()
    try:
      log.add (await call.receive()).get.text
    except RpcError as error:
      log.add error.msg
    # The client is silent from here on.
    discard await call.receive()
    raiseAssert "no request came"
  await server.start()
  let channel = await client.connect(server, certificate)

  var calls: seq[StreamingCall]
  for before in Before:
    let options = CallOptions(metadata: @[("before", @[byte(before.ord)])])
    calls.add channel.stream(Collect, options = options)
    if before != Nothing:
      doAssert await calls[^1].send(bytes("one"))
    await log.expect(@["busy"])
  await sleepAsync(4.seconds)
  for call in calls:
    doAssert await call.send(bytes("two"))
  resume.fire()
  await log.expect(@["two", "two", "two"])
  for call in calls:
    let status = expectError(Unavailable, await call.receive().wait(Patience))
    doAssert status.message == "request stream idle timeout", status.message
  await channel.close()
  await server.stop()

proc testEndedByServer(client: Client, certificate: DevelopmentCertificate) {.async.} =
  ## Interceptors hear how the server ended a call whose handler had not, as the client does.
  let
    log = newAsyncQueue[string]()
    server = newServer(
      ServerOptions(
        address: "127.0.0.1",
        developmentCertificate: certificate,
        streamIdleTimeout: 200.milliseconds,
      )
    )
  server.addInterceptor do(call: ServerCall) -> Future[CallFinish] {.async.}:
    return proc(status: Status) =
      log.add $status.code & " " & status.message
  server.handle(Chat) do(call: ServerCall) {.async.}:
    if call.metadata.len > 0:
      doAssert await call.send(bytes("one"))
    await waitForever()
  await server.start()
  let channel = await client.connect(server, certificate)
  for metadata in [@[], @[("send", bytes("one"))]]:
    let call = channel.stream(Chat, options = CallOptions(metadata: metadata))
    if metadata.len > 0:
      doAssert (await call.receive()) == some(bytes("one"))
    let status = expectError(Unavailable, await call.receive().wait(Patience))
    doAssert status.message == "response stream idle timeout", status.message
    await log.expect(@["Unavailable response stream idle timeout"])
  await channel.close()
  await server.stop()

proc testStops(certificate: DevelopmentCertificate) {.async.} =
  ## Whoever asks last wins, however stops and starts overlap.
  let server =
    newServer(ServerOptions(address: "127.0.0.1", developmentCertificate: certificate))
  # Once as fast as it goes, and once with the server's threads always done before the next turn, as
  # when this thread is not scheduled for a while.
  for step in 0 ..< 24:
    let
      turns = step mod 12
      blocked = step >= 12
    await server.start()
    let
      joined = server.join()
      first = server.stop()
      starting = server.start()
    for _ in 0 ..< turns:
      if blocked:
        os.sleep(5)
      await sleepAsync(ZeroDuration)
    let
      second = server.stop()
      # Begins as soon as that stopped, when the one before may not have heard yet that it was.
      again = server.start()
    await second
    # Without a turn between them, the second waited for the same stop as the first.
    doAssert first.finished or turns > 0
    await first
    await joined
    # It listened before it was stopped, or did not get to.
    try:
      await starting
    except RpcError as error:
      doAssert error.status.code == Cancelled, error.msg
    await again
    await server.stop()
  # One that is cancelled while its server is being stopped does not stop the next.
  let
    given = server.start()
    stopping = server.stop()
    next = server.start()
  await given.cancelAndWait()
  await stopping
  await next
  doAssert not server.raw.isNil and not server.join().finished
  await server.stop()

  # Whoever waits for the end of a server that was not started yet waits for that of its first run.
  let
    early = newServer(
      ServerOptions(address: "127.0.0.1", developmentCertificate: certificate)
    )
    joined = early.join()
  await early.start()
  doAssert not joined.finished
  await early.stop()
  doAssert await joined.withTimeout(10.seconds)

  # It would refuse to if it still ran.
  await server.start()

  # One that fails to listen says why, though the next start begins before it is done.
  let other = newServer(
    ServerOptions(
      address: "127.0.0.1", port: server.port, developmentCertificate: certificate
    )
  )
  var starts = @[other.start()]
  for _ in 0 ..< 5:
    while not other.raw.isNil:
      await sleepAsync(ZeroDuration)
    starts.add other.start()
  for starting in starts:
    try:
      await starting
      doAssert false, "the port is taken"
    except RpcError as error:
      doAssert error.status.code == Unavailable, error.msg
  await server.stop()

proc main() {.async.} =
  let certificate = newDevelopmentCertificate()
  doAssert certificate.pem.startsWith("-----BEGIN CERTIFICATE-----")
  doAssert certificate.hashes[0] != certificate.hashes[1]
  let
    seen = Seen()
    client = newClient()
  var options = ServerOptions(address: "127.0.0.1", developmentCertificate: certificate)
  # More than the test has open at once.
  options.maxCalls = 4096
  options.maxCallsPerConnection = 4096
  for _ in 1 .. 2:
    let server = newTestServer(seen, options)
    await server.start()
    # The next one takes the port of the first.
    options.port = server.port
    for transport in [Quic, Qmux]:
      let channel = await client.connect(server, certificate, transport)
      if transport == Quic:
        await channel.testUnary(seen)
      await channel.testConcurrent()
      await channel.testStreams()
      await channel.testCancelled(seen)
      await channel.close()
    await testStart(certificate, server.port)
    await client.testStop(server, certificate, seen)
    seen.errors.setLen(0)
  await testReadiness(certificate)
  await testReplaced(certificate)
  await client.testKept(certificate)
  await client.testInterceptors(certificate)
  when defined(posix):
    await testSignals(certificate)
  await client.testUrgencies(certificate)
  await client.testIdle(certificate)
  await client.testEndedByServer(certificate)
  await testStops(certificate)
  await client.close()
  echo "ok"

waitFor main()
