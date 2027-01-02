## Serves from several threads, and calls the server from this one.

import std/[atomics, importutils, locks, options, os, sequtils, sets, strutils, tables]
when defined(posix):
  from std/posix import SIGTERM, getpid, kill
import chronos, chronos/threadsync
import trevrpc, trevrpc/[threads, values]
import ./support

privateAccess(Server)

let
  Echo = newMethod("/test.v1.Test/Echo", Unary)
  Compute = newMethod("/test.v1.Test/Compute", Unary)
  Where = newMethod("/test.v1.Test/Where", Unary)
  Hold = newMethod("/test.v1.Test/Hold", Unary)
  Fail = newMethod("/test.v1.Test/Fail", Unary)
  Halt = newMethod("/test.v1.Test/Halt", Unary)
  Chat = newMethod("/test.v1.Test/Chat", BidirectionalStreaming)
  Collect = newMethod("/test.v1.Test/Collect", ClientStreaming)

type Gate = object ## What a thread waits at, without its event loop.
  lock: Lock
  opened: Cond
  isOpen: bool

proc init(gate: var Gate) =
  initLock(gate.lock)
  initCond(gate.opened)

proc shut(gate: var Gate) =
  withLock gate.lock:
    gate.isOpen = false

proc open(gate: var Gate) =
  withLock gate.lock:
    gate.isOpen = true
    gate.opened.broadcast()

proc pass(gate: var Gate) =
  withLock gate.lock:
    while not gate.isOpen:
      gate.opened.wait(gate.lock)

# What the threads have in common with this one, which is all of the test's: no global variable of theirs
# can have garbage-collected memory.
var
  told: Channel[string] ## What threads did, in order.
  telling: ThreadSignalPtr
  computing: Gate ## What handlers wait at that compute.
  settingUp: Gate ## What the set-up procs do that are told to.
  setUps: Atomic[int] ## How many set-up procs ran.

proc tell(what: string) =
  told.send(what)
  discard telling.fireSync()

proc hear(): Future[string] {.async.} =
  ## The next thing that a thread did.
  while true:
    let (there, what) = told.tryRecv()
    if there:
      return what
    try:
      await telling.wait().wait(Patience)
    except AsyncTimeoutError:
      raiseAssert "nothing more happened"

proc hear(count: int): Future[seq[string]] {.async.} =
  for _ in 1 .. count:
    result.add await hear()

proc heardAll(): seq[string] =
  ## What threads did and nobody heard yet.
  while (let (there, what) = told.tryRecv(); there):
    result.add what

proc thread(): string =
  $getThreadId()

type Kind = distinct string

proc setUp(handlers: Handlers) =
  ## What most of the tests' servers do.
  discard setUps.fetchAdd(1)
  let errors = new int # Which only this thread has.
  handlers.onError = proc(call: Call, error: ref CatchableError) =
    inc errors[]
    tell "error " & $errors[] & " on " & thread()
  handlers.addAuthorizer do(request: AuthorizationRequest) {.async.}:
    if request.metadata.len > 0:
      raise newRpcError(Unauthenticated, "who are you?")
    request.setValue(Kind($request.kind & " " & thread()))
  handlers.addInterceptor do(call: ServerCall) -> Future[CallFinish] {.async.}:
    # The call stayed on its thread.
    doAssert call.value(Kind).get.string == $call.rpcMethod.kind & " " & thread()
    let here = thread()
    return proc(status: Status) =
      doAssert thread() == here
      if call.rpcMethod == Hold:
        tell "finished " & $status.code
  handlers.handle(Echo) do(call: ServerCall) -> Future[seq[byte]] {.async.}:
    return call.request
  handlers.handle(Where) do(call: ServerCall) -> Future[seq[byte]] {.async.}:
    return bytes(thread())
  handlers.handle(Compute) do(call: ServerCall) -> Future[seq[byte]] {.async.}:
    tell "computing"
    computing.pass()
    return bytes(thread())
  handlers.handle(Hold) do(call: ServerCall) -> Future[seq[byte]] {.async.}:
    tell "holding"
    try:
      await waitForever()
    finally:
      tell "cancelled"
  handlers.handle(Fail) do(call: ServerCall) -> Future[seq[byte]] {.async.}:
    raise newException(ValueError, "a secret")
  handlers.handle(Halt) do(call: ServerCall) -> Future[seq[byte]] {.async.}:
    handlers.stopSoon()
    return call.request
  handlers.handle(Chat) do(call: ServerCall) {.async.}:
    while (let request = await call.receive(); request.isSome):
      doAssert await call.send(request.get)
  handlers.handle(Collect) do(call: ServerCall) -> Future[seq[byte]] {.async.}:
    while (let request = await call.receive(); request.isSome):
      result.add request.get

proc local(certificate: DevelopmentCertificate): ServerOptions =
  ServerOptions(address: "127.0.0.1", developmentCertificate: certificate)

proc within[T](future: Future[T]): Future[T] {.async.} =
  try:
    when T is void:
      await future.wait(Patience)
    else:
      return await future.wait(Patience)
  except AsyncTimeoutError:
    raiseAssert "it takes too long"

proc startFails(server: Server, code: StatusCode): Future[string] {.async.} =
  try:
    await server.start()
  except RpcError as error:
    doAssert error.status.code == code, error.msg
    return error.status.message
  raiseAssert "it should not start"

proc testComputing(client: Client, certificate: DevelopmentCertificate) {.async.} =
  ## A handler that computes holds up no other call while a thread is free.
  for transport in [Quic, Qmux]:
    computing.shut()
    let server = newServer(certificate.local, 3, setUp)
    await server.start()
    let channel = await client.connect(server, certificate, transport)
    var held: seq[Future[Response].Raising([CancelledError, RpcError])]
    for _ in 1 .. 2:
      held.add channel.unary(Compute, @[])
      doAssert (await hear()) == "computing"
    var others: HashSet[string]
    for index in 1 .. 12:
      # One after the other, so that none is behind another, on the thread that is left.
      others.incl (await within(channel.unary(Where, @[]))).body.text
    doAssert others.len == 1, $others
    doAssert not held[0].finished and not held[1].finished
    computing.open()
    for call in held:
      others.incl (await within(call)).body.text
    doAssert others.len == 3 and thread() notin others, $others
    await channel.close()
    await server.stop()

proc testCalls(client: Client, certificate: DevelopmentCertificate) {.async.} =
  ## Each thread has all of the handlers, and what goes with them.
  let server = newServer(certificate.local, 3, setUp)
  await server.start()
  let channel = await client.connect(server, certificate)
  # As many at a time as there are threads, each of which gets one.
  var holding: seq[Future[Response].Raising([CancelledError, RpcError])]
  for _ in 1 .. 3:
    holding.add channel.unary(Hold, @[])
    doAssert (await hear()) == "holding"

  var
    errors: seq[string]
    threads: HashSet[string]
  for _ in 1 .. 3:
    let failed = expectError(Internal, await within(channel.unary(Fail, @[])))
    doAssert "secret" notin failed.message
    let error = await hear()
    errors.add error
    threads.incl error.split(" on ")[1]
  # Each counted its own, in turns.
  doAssert threads.len == 3, $errors
  for error in errors:
    doAssert error.startsWith("error 1 "), $errors
  for _ in 1 .. 3:
    let options = CallOptions(metadata: @[("any", bytes("thing"))])
    discard expectError(Unauthenticated, await channel.unary(Echo, @[], options))

  proc chat(index: int) {.async.} =
    let call = channel.stream(Chat)
    for part in 0 ..< 200:
      let message = bytes($index & " " & $part)
      doAssert await call.send(message)
      doAssert (await call.receive()) == some(message)
    call.finish()
    doAssert (await call.receive()).isNone

  var chats: seq[Future[void]]
  for index in 0 ..< 12:
    chats.add chat(index)
  for chat in chats:
    await within(chat)

  # A client that gives up is heard of on the thread that has the call.
  for call in holding:
    await call.cancelAndWait()
    doAssert (await hear(2)) == @["cancelled", "finished Cancelled"]
  await channel.close()
  await server.stop()

proc testIdle(client: Client, certificate: DevelopmentCertificate) {.async.} =
  ## The idle timeout of the options counts on each thread while a handler waits for a request.
  var options = certificate.local
  options.streamIdleTimeout = 200.milliseconds
  let server = newServer(options, 3, setUp)
  await server.start()
  let channel = await client.connect(server, certificate)
  # As many at a time as there are threads, each of which gets one.
  var calls: seq[StreamingCall]
  for _ in 1 .. 3:
    calls.add channel.stream(Collect)
  for call in calls:
    let status = expectError(Unavailable, await within(call.receive()))
    doAssert status.message == "request stream idle timeout", status.message
  await channel.close()
  await server.stop()

type
  Nested = object
    names: seq[string]

  Settings = object
    greeting: string
    nested: Table[string, Nested]

proc testArgument(client: Client, certificate: DevelopmentCertificate) {.async.} =
  ## Each thread has a copy, which it may change.
  let settings = Settings(
    greeting: "hello".repeat(3), nested: {"all": Nested(names: @["a", "b"])}.toTable
  )
  let server = newServer(certificate.local, 3, settings) do(
    handlers: Handlers, argument: Settings
  ):
    let own = new Settings
    own[] = argument
    handlers.handle(Echo) do(call: ServerCall) -> Future[seq[byte]] {.async.}:
      own.greeting.add "!"
      own.nested["all"] = Nested(names: own.nested["all"].names & "c")
      return bytes(own.greeting & " " & own.nested["all"].names.join(","))
  await server.start()
  let channel = await client.connect(server, certificate)
  for turn in 1 .. 2:
    for _ in 1 .. 3:
      let response = await within(channel.unary(Echo, @[]))
      doAssert response.body.text ==
        "hellohellohello" & "!".repeat(turn) & " a,b" & ",c".repeat(turn),
        response.body.text
  await channel.close()
  await server.stop()
  doAssert settings.greeting == "hello".repeat(3)
  doAssert settings.nested["all"].names == @["a", "b"]

var shared = new int ## Which a set-up proc must not use.

proc testMistakes(certificate: DevelopmentCertificate) {.async.} =
  ## What threads would share does not compile.
  let
    options = certificate.local
    captured = new int

  proc uses(handlers: Handlers) =
    discard

  proc usesGlobal(handlers: Handlers) =
    inc shared[]

  doAssert compiles(newServer(options, 2, uses))
  doAssert not compiles(newServer(options, 2, usesGlobal))
  proc captures(handlers: Handlers) =
    inc captured[]

  doAssert not compiles(newServer(options, 2, captures))

  proc takesText(handlers: Handlers, argument: string) =
    discard

  proc takesRef(handlers: Handlers, argument: seq[ref int]) =
    discard

  doAssert compiles(newServer(options, 2, "text", takesText))
  doAssert not compiles(newServer(options, 2, @[captured], takesRef))

  # Handlers that would never run.
  template refused(body: untyped) =
    var refusal: string
    try:
      body
    except AssertionDefect as error:
      refusal = error.msg
    doAssert "set-up proc" in refusal, refusal

  let server = newServer(options, 2, setUp)
  refused:
    server.handle(Echo) do(call: ServerCall) -> Future[seq[byte]] {.async.}:
      return call.request
  refused:
    server.addInterceptor do(call: ServerCall) {.async.}:
      discard
  server.onError = proc(call: Call, error: ref CatchableError) =
    discard
  refused:
    await server.start()

type
  Leaf = ref object
  Inherited = object of RootObj
    leaf: Leaf

  Heir = object of Inherited
  Tree = object
    name: string
    branches: seq[Tree]

  RefTree = object
    branches: seq[RefTree]
    leaf: Leaf

  Either = object
    case named: bool
    of true: name: string
    of false: leaf: Leaf

  Plain = object
    texts: Table[string, Option[seq[string]]]
    pair: tuple[a: array[2, cstring], b: set[char]]
    pointers: (pointer, ptr Leaf)
    call: proc() {.nimcall.}

proc testValues() =
  doAssert isValue(int) and isValue(string) and isValue(Tree) and isValue(Plain)
  doAssert isValue(Kind) and isValue((int, string)) and isValue(ThreadSignalPtr)
  doAssert not isValue(Leaf) and not isValue(Heir) and not isValue(RefTree)
  doAssert not isValue(Either) and not isValue(proc()) and not isValue((int, Leaf))
  doAssert not isValue(Option[Leaf]) and not isValue(Table[int, Leaf])
  # Of a certificate for development, which is a `ref`.
  doAssert not isValue(ServerOptions)

proc testFailures(client: Client, certificate: DevelopmentCertificate) {.async.} =
  ## What a set-up proc raises, `start` does, once the threads are gone.
  var failing {.global.}: Atomic[int]
  let crashing = newServer(certificate.local, 3) do(handlers: Handlers):
    handlers.setUp()
    # One of the first three.
    if failing.fetchAdd(1) == 1:
      raise newException(ValueError, "no database")
  setUps.store(0)
  let message = await within(crashing.startFails(Internal))
  doAssert "no database" in message, message
  doAssert setUps.load == 3
  # The next time, it works.
  await within(crashing.start())
  doAssert setUps.load == 6
  let channel = await client.connect(crashing, certificate)
  doAssert (await within(channel.unary(Echo, bytes("hi")))).body == bytes("hi")
  await channel.close()
  await crashing.stop()

  let refusing = newServer(certificate.local, 2) do(handlers: Handlers):
    raise newRpcError(PermissionDenied, "not here")
  doAssert (await within(refusing.startFails(PermissionDenied))) == "not here"

  # Not the same on each thread.
  var turn {.global.}: Atomic[int]
  let differing = newServer(certificate.local, 2) do(handlers: Handlers):
    # Which each of them may make for itself.
    let Own = newMethod("/test.v1.Test/Own", Unary)
    let methods =
      if turn.fetchAdd(1) == 1:
        @[Own, Echo]
      else:
        @[Own]
    for rpcMethod in methods:
      handlers.handle(rpcMethod) do(call: ServerCall) -> Future[seq[byte]] {.async.}:
        return call.request
  let same = await within(differing.startFails(FailedPrecondition))
  doAssert "the same handlers" in same, same
  await within(differing.start())
  await differing.stop()

  # What is wrong with the server itself.
  var options = certificate.local
  options.port = differing.port
  let first = newServer(options, 1, setUp)
  await first.start()
  doAssert "cannot listen on UDP" in
    await within(newServer(options, 2, setUp).startFails(Unavailable))
  await first.stop()

proc testStop(client: Client, certificate: DevelopmentCertificate) {.async.} =
  ## Stopping cancels the handlers of every thread, and waits for them.
  let server = newServer(certificate.local, 3, setUp)
  await server.start()
  let joined = server.join()
  var channel = await client.connect(server, certificate)
  var calls: seq[Future[Response].Raising([CancelledError, RpcError])]
  for _ in 1 .. 3:
    calls.add channel.unary(Hold, @[])
    doAssert (await hear()) == "holding"
  await within(server.stop())
  # Without waiting for it.
  let heard = heardAll()
  doAssert heard.count("cancelled") == 3 and heard.count("finished Unavailable") == 3,
    $heard
  await joined
  for call in calls:
    await call.cancelAndWait()
  await channel.close()

  # Also for one that computes, and does not hear of it.
  computing.shut()
  await server.start()
  channel = await client.connect(server, certificate)
  calls = @[channel.unary(Compute, @[])]
  doAssert (await hear()) == "computing"
  calls.add channel.unary(Hold, @[])
  doAssert (await hear()) == "holding"
  let
    ended = server.join()
    stopping = server.stop()
  doAssert (await hear(2)) == @["cancelled", "finished Unavailable"]
  # The server took its last call, so only the handler can be what this waits for.
  await within(ended)
  discard await race(stopping, sleepAsync(200.milliseconds))
  doAssert not stopping.finished
  computing.open()
  await within(stopping)
  for call in calls:
    await call.cancelAndWait()
  await channel.close()

proc testStopSoon(client: Client, certificate: DevelopmentCertificate) {.async.} =
  ## A handler stops its server, on a thread of its own or not.
  let single = newServer(certificate.local)
  single.setUp()
  for server in [single, newServer(certificate.local, 2, setUp)]:
    # Before there is anything to stop.
    server.stopSoon()
    for _ in 1 .. 2:
      await server.start()
      let
        joined = server.join()
        channel = await client.connect(server, certificate)
        # The server may be gone before it answers.
        halting = channel.unary(Halt, @[])
      await within(joined)
      await within(server.stop())
      await halting.cancelAndWait()
      await channel.close()

proc testStopSoonWhileSettingUp(certificate: DevelopmentCertificate) {.async.} =
  ## A server that is to stop before its threads are ready does not start, whichever thread says so.
  let hasty = newServer(certificate.local, 2) do(handlers: Handlers):
    handlers.setUp()
    handlers.stopSoon()
  for _ in 1 .. 2:
    doAssert (await within(hasty.startFails(Cancelled))) == "the server was stopped"

  let server = newServer(certificate.local, 2) do(handlers: Handlers):
    handlers.setUp()
    tell "setting up"
    settingUp.pass()
  settingUp.shut()
  let failing = server.startFails(Cancelled)
  doAssert (await hear(2)) == @["setting up", "setting up"]
  server.stopSoon()
  settingUp.open()
  doAssert (await within(failing)) == "the server was stopped"
  # That was for the one start.
  await server.start()
  doAssert (await hear(2)) == @["setting up", "setting up"]
  await within(server.stop())
  discard heardAll()

proc testOverlaps(client: Client, certificate: DevelopmentCertificate) {.async.} =
  ## Stops, and starts that are given up, while the threads set up their handlers.
  let server = newServer(certificate.local, 2) do(handlers: Handlers):
    handlers.setUp()
    tell "setting up"
    settingUp.pass()

  settingUp.shut()
  let
    joined = server.join()
    first = server.start()
  doAssert (await hear(2)) == @["setting up", "setting up"]
  let
    stopping = server.stop()
    # Begins once that stopped, and is not what the first one gives up.
    second = server.start()
  # The threads cannot be told now, so whoever stops the server waits for them.
  await sleepAsync(ZeroDuration)
  doAssert not stopping.finished
  settingUp.open()
  await within(stopping)
  let given = await noCancel first.withTimeout(Patience)
  doAssert given and first.failed and
    (ref RpcError)(first.error).status.code == Cancelled
  doAssert (await hear(2)) == @["setting up", "setting up"]
  await within(second)
  doAssert not joined.finished
  let channel = await client.connect(server, certificate)
  doAssert (await within(channel.unary(Echo, bytes("hi")))).body == bytes("hi")
  await channel.close()
  await within(server.stop())
  await within(joined)

  settingUp.shut()
  let cancelled = server.start()
  doAssert (await hear(2)) == @["setting up", "setting up"]
  let cancelling = cancelled.cancelAndWait()
  settingUp.open()
  await within(cancelling)
  doAssert cancelled.cancelled
  for turns in 0 .. 5:
    let starting = server.start()
    for _ in 0 ..< turns:
      await sleepAsync(ZeroDuration)
    await starting.cancelAndWait()
    await within(server.stop())
  await within(server.start())
  await within(server.stop())
  discard heardAll()

proc testStopOnceReady(certificate: DevelopmentCertificate) {.async.} =
  ## Stops in the steps of the event loop around those in which it hears that the threads are ready.
  let server = newServer(certificate.local, 2, setUp)
  for steps in 0 .. 12:
    let starting = server.start()
    # Holds up the event loop until then.
    while not server.threads.areReady:
      os.sleep(1)
    if steps > 0:
      # The event loop takes no more steps once it has nothing to do.
      discard await race(stepsAsync(steps), starting)
    let stopping = server.stop()
    doAssert await noCancel starting.withTimeout(Patience)
    await within(stopping)
    if starting.failed:
      doAssert (ref RpcError)(starting.error).status.code == Cancelled
  discard heardAll()

proc testRateLimit(client: Client, certificate: DevelopmentCertificate) {.async.} =
  ## The threads count the calls of a client together, however the limit names it.
  let server = newServer(certificate.local, 3) do(handlers: Handlers):
    handlers.addInterceptor newRateLimit(
      RateLimitOptions(
        policies: @{Echo.path: RatePolicy(requests: 10, window: 1.hours)},
        default: some(RatePolicy(requests: 20, window: 1.hours)),
      )
    )
    let byKey = newRateLimit(
      RateLimitOptions(
        policies: @{Hold.path: RatePolicy(requests: 3, window: 1.hours)},
        key: proc(call: ServerCall): string =
          call.request.text,
      )
    )
    handlers.addInterceptor do(call: ServerCall) {.async.}:
      await byKey(call)
    for rpcMethod in [Echo, Where, Compute, Hold]:
      handlers.handle(rpcMethod) do(call: ServerCall) -> Future[seq[byte]] {.async.}:
        return bytes(thread())

  await server.start()
  let channel = await client.connect(server, certificate)

  proc allowed(
      rpcMethod: RpcMethod, calls: int, request = newSeq[byte]()
  ): Future[tuple[calls, threads: int]] {.async.} =
    ## How many of the calls got to a handler, and on how many threads. One comes after the other, so
    ## that the threads take turns.
    var threads: HashSet[string]
    for _ in 1 .. calls:
      try:
        threads.incl (await within(channel.unary(rpcMethod, request))).body.text
        inc result.calls
      except RpcError as error:
        doAssert error.status.code == ResourceExhausted, error.msg
        doAssert error.status.retryDelay.isSome
    result.threads = threads.len

  doAssert (await allowed(Echo, 40)) == (10, 3)
  # Each method under the default has its own.
  for rpcMethod in [Where, Compute]:
    doAssert (await allowed(rpcMethod, 40)) == (20, 3)
  for client in ["one", "two"]:
    doAssert (await allowed(Hold, 9, bytes(client))) == (3, 3)
  await channel.close()
  await server.stop()

proc testReports(client: Client, certificate: DevelopmentCertificate) {.async.} =
  ## Whoever started the server hears of the calls of all threads.
  let
    server = newServer(certificate.local, 3, setUp)
    here = thread()
    finished = newAsyncQueue[CallReport]()
    started = new int
  server.onCallStarted = proc(report: CallReport) =
    doAssert thread() == here
    inc started[]
  server.onCallFinished = proc(report: CallReport) =
    doAssert thread() == here
    try:
      finished.putNoWait(report)
    except AsyncQueueFullError:
      raiseAssert "the queue has no limit"
  await server.start()
  let channel = await client.connect(server, certificate)
  for _ in 1 .. 9:
    discard await within(channel.unary(Echo, bytes("hello")))
  var calls: HashSet[uint64]
  for _ in 1 .. 9:
    let report = await within(finished.get())
    doAssert report.path == Echo.path and report.responseSize == 5
    calls.incl report.call
  doAssert calls.len == 9 and started[] == 9
  await channel.close()
  await server.stop()

proc newCertificate(directory, name: string): tuple[certificate, key: string] =
  ## Another one each time.
  let
    certificate = directory / name & ".pem"
    key = directory / name & ".key"
    made = execShellCmd(
      "openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes " &
        "-days 2 -subj /CN=localhost -addext subjectAltName=IP:127.0.0.1 " &
        "-addext basicConstraints=critical,CA:FALSE -keyout " & quoteShell(key) &
        " -out " & quoteShell(certificate) & " 2>/dev/null"
    )
  doAssert made == 0, "openssl failed"
  (readFile(certificate), readFile(key))

proc testCertificate(client: Client) {.async.} =
  let directory = getTempDir() / "trevrpc-threads-" & $getCurrentProcessId()
  createDir(directory)
  defer:
    removeDir(directory)
  let
    old = newCertificate(directory, "old")
    renewed = newCertificate(directory, "renewed")
    server = newServer(
      ServerOptions(
        address: "127.0.0.1", certificate: old.certificate, privateKey: old.key
      ),
      2,
      setUp,
    )

  proc reaches(trusted: string): Future[bool] {.async.} =
    let options = ChannelOptions(
      rootCertificates: trusted,
      onlyRootCertificates: true,
      transport: Quic,
      connectTimeout: 10.seconds,
    )
    try:
      let channel = await client.connect("https://127.0.0.1:" & $server.port, options)
      doAssert (await within(channel.unary(Echo, bytes("hi")))).body == bytes("hi")
      await channel.close()
      return true
    except RpcError:
      return false

  await server.start()
  doAssert await reaches(old.certificate)
  server.setCertificate(renewed.certificate, renewed.key)
  doAssert await reaches(renewed.certificate)
  doAssert not await reaches(old.certificate)
  await server.stop()
  # It keeps it.
  await server.start()
  doAssert await reaches(renewed.certificate)
  await server.stop()

when defined(posix):
  proc testSignals(certificate: DevelopmentCertificate) {.async.} =
    ## Whoever waits for a signal of the process gets it, not the threads, on which it would end the
    ## process, though they were there before.
    let server = newServer(certificate.local, 4, setUp)
    await server.start()
    for _ in 1 .. 20:
      let waiting = waitSignal(SIGTERM)
      doAssert kill(getpid(), SIGTERM) == 0
      await waiting.wait(10.seconds)
    await server.stop()

proc testLeaks(certificate: DevelopmentCertificate) {.async.} =
  ## Starting and stopping leaves none of the threads' descriptors behind.
  when defined(linux):
    proc descriptors(): int =
      for _ in walkDir("/proc/self/fd"):
        inc result

    let server = newServer(certificate.local, 3, setUp)
    # Those that the first start opens for good are the library's.
    await server.start()
    await server.stop()
    let before = descriptors()
    for _ in 1 .. 10:
      await server.start()
      # An event loop, a queue and the end that it waits for, on each thread.
      doAssert descriptors() >= before + 9
      await server.stop()
    doAssert descriptors() == before

proc main() {.async.} =
  let
    certificate = newDevelopmentCertificate()
    client = newClient()
  testValues()
  # Before there are channels, whose sockets close some time after them.
  await testLeaks(certificate)
  await testMistakes(certificate)
  await client.testComputing(certificate)
  await client.testCalls(certificate)
  await client.testIdle(certificate)
  await client.testArgument(certificate)
  await client.testFailures(certificate)
  await client.testStop(certificate)
  await client.testStopSoon(certificate)
  await testStopSoonWhileSettingUp(certificate)
  await client.testOverlaps(certificate)
  await testStopOnceReady(certificate)
  await client.testRateLimit(certificate)
  await client.testReports(certificate)
  await client.testCertificate()
  when defined(posix):
    await testSignals(certificate)
  doAssert heardAll().len == 0

  # The process can end while a server runs, whatever its handlers do.
  computing.shut()
  let left = newServer(certificate.local, 3, setUp)
  await left.start()
  let channel = await client.connect(left, certificate)
  asyncSpawn (
    proc() {.async: (raises: []).} =
      try:
        discard await channel.unary(Compute, @[])
      except CancelledError, RpcError:
        discard
  )()
  doAssert (await hear()) == "computing"
  echo "ok"

told.open()
telling = ThreadSignalPtr.new().expect("a signal")
computing.init()
settingUp.init()
waitFor main()
