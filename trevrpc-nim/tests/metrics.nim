## What a server reports of its calls: each that starts, and how it finishes.

import chronos
import trevrpc
import ./support

let
  Echo = newMethod("/test.v1.Test/Echo", Unary)
  Fail = newMethod("/test.v1.Test/Fail", Unary)
  Slow = newMethod("/test.v1.Test/Slow", Unary)
  Double = newMethod("/test.v1.Test/Double", BidirectionalStreaming)
  Missing = newMethod("/test.v1.Test/Missing", Unary)

const Silent = [("silent", newSeq[byte]())]
  ## Metadata of calls that the authorizer refuses.

type Reports = ref object
  started: AsyncQueue[CallReport]
  finished: AsyncQueue[CallReport]
  handling: Log ## The handlers that began to wait.

proc put(queue: AsyncQueue[CallReport], report: CallReport) {.gcsafe, raises: [].} =
  try:
    queue.addLastNoWait(report)
  except AsyncQueueFullError:
    raiseAssert "the queue has no limit"

proc next(queue: AsyncQueue[CallReport]): Future[CallReport] {.async.} =
  try:
    return await queue.popFirst().wait(Patience)
  except AsyncTimeoutError:
    raiseAssert "nothing more was reported"

proc newReportingServer(certificate: DevelopmentCertificate, reports: Reports): Server =
  result = newLocalServer(certificate)
  result.onCallStarted = proc(report: CallReport) =
    reports.started.put(report)
  result.onCallFinished = proc(report: CallReport) =
    reports.finished.put(report)
  result.onError = proc(call: Call, error: ref CatchableError) =
    discard
  result.addAuthorizer do(request: AuthorizationRequest) {.async.}:
    if request.metadata == @Silent:
      raise newRpcError(Unauthenticated, "who are you?")
  result.handle(Echo) do(call: ServerCall) -> Future[seq[byte]] {.async.}:
    return call.request
  result.handle(Fail) do(call: ServerCall) -> Future[seq[byte]] {.async.}:
    if call.request.len > 0:
      raise newException(ValueError, "a secret")
    raise newRpcError(
      Status(
        code: ResourceExhausted,
        message: "too much",
        metadata: @[("why", bytes("because"))],
      )
    )
  result.handle(Slow) do(call: ServerCall) -> Future[seq[byte]] {.async.}:
    reports.handling.add "slow"
    await waitForever()
  result.handle(Double) do(call: ServerCall) {.async.}:
    while (let request = await call.receive(); request.isSome):
      discard await call.send(request.get & request.get)

proc newReports(): Reports =
  Reports(
    started: newAsyncQueue[CallReport](),
    finished: newAsyncQueue[CallReport](),
    handling: newAsyncQueue[string](),
  )

proc next(
    reports: Reports, rpcMethod: RpcMethod, transport: Transport, code: StatusCode
): Future[CallReport] {.async.} =
  ## The end of the next call, whose start came before.
  let
    finished = await reports.finished.next()
    started = await reports.started.next()
  for report in [started, finished]:
    doAssert report.call == started.call and report.path == rpcMethod.path, $report
    doAssert report.registered == (rpcMethod != Missing)
    doAssert report.kind == some(rpcMethod.kind) and report.transport == transport
    doAssert report.peer.get.host == "127.0.0.1" and report.peer.get.port != Port(0)
    doAssert report.requestSize == started.requestSize and report.unreported == 0
  doAssert started.status == Status() and started.elapsed == ZeroDuration
  doAssert started.responseSize == 0
  doAssert finished.status.code == code, $finished.status
  doAssert finished.elapsed > ZeroDuration
  return finished

proc testEnds(
    client: Client, certificate: DevelopmentCertificate, transport: Transport
) {.async.} =
  ## Each way in which a call can end.
  let
    reports = newReports()
    server = newReportingServer(certificate, reports)
  await server.start()
  let channel = await client.connect(server, certificate, transport)

  discard await channel.unary(Echo, bytes("hello"))
  let echoed = await reports.next(Echo, transport, Ok)
  doAssert echoed.requestSize == 5 and echoed.responseSize == 5
  doAssert echoed.status == Status()

  let double = channel.stream(Double)
  for _ in 0 ..< 3:
    doAssert await double.send(bytes("four"))
    doAssert (await double.receive()).isSome
  double.finish()
  doAssert (await double.receive()).isNone
  doAssert (await reports.next(Double, transport, Ok)).responseSize == 24

  discard expectError(ResourceExhausted, await channel.unary(Fail, @[]))
  let failed = await reports.next(Fail, transport, ResourceExhausted)
  doAssert failed.status == Status(code: ResourceExhausted, message: "too much")
  # What the client does not hear.
  discard expectError(Internal, await channel.unary(Fail, bytes("crash")))
  let crashed = await reports.next(Fail, transport, Internal)
  doAssert crashed.status.message == "the handler failed"

  # Those that no handler gets.
  discard expectError(Unimplemented, await channel.unary(Missing, @[]))
  discard await reports.next(Missing, transport, Unimplemented)
  let silent = CallOptions(metadata: @Silent)
  for rpcMethod in [Echo, Missing]:
    discard expectError(Unauthenticated, await channel.unary(rpcMethod, @[], silent))
    let refused = await reports.next(rpcMethod, transport, Unauthenticated)
    doAssert refused.status.message == "who are you?"

  # Those that end before their handler does.
  let given = channel.unary(Slow, @[])
  await reports.handling.expect(@["slow"])
  # The start is reported while the call runs.
  doAssert reports.started.len == 1 and reports.finished.empty
  await given.cancelAndWait()
  discard await reports.next(Slow, transport, Cancelled)

  # Long enough to get to the handler before.
  let late = channel.unary(Slow, @[], CallOptions(timeout: 2.seconds))
  await reports.handling.expect(@["slow"])
  discard expectError(DeadlineExceeded, await late)
  let expired = await reports.finished.next()
  # The client gives up at its deadline too, which can be what the server hears of first.
  doAssert expired.status.code in {DeadlineExceeded, Cancelled}, $expired.status
  doAssert (await reports.started.next()).call == expired.call

  let left = channel.unary(Slow, @[])
  await reports.handling.expect(@["slow"])
  await server.stop()
  # No turn of the event loop later.
  doAssert reports.started.len == 1 and reports.finished.len == 1
  discard await reports.next(Slow, transport, Unavailable)
  await left.cancelAndWait()
  await channel.close()

proc testUnset(client: Client, certificate: DevelopmentCertificate) {.async.} =
  ## One of the two can be left out.
  let
    finished = newAsyncQueue[CallReport]()
    server = newLocalServer(certificate)
  server.onCallFinished = proc(report: CallReport) =
    finished.put(report)
  await server.start()
  let channel = await client.connect(server, certificate)
  discard expectError(Unimplemented, await channel.unary(Echo, @[]))
  let report = await finished.next()
  doAssert report.path == Echo.path and not report.registered
  await channel.close()
  await server.stop()

proc testUnsetLater(client: Client, certificate: DevelopmentCertificate) {.async.} =
  ## Nobody hears of what is reported to nobody any more.
  let
    reports = newReports()
    server = newReportingServer(certificate, reports)
  await server.start()
  server.onCallStarted = nil
  let channel = await client.connect(server, certificate)
  discard await channel.unary(Echo, @[])
  # The start came before.
  discard await reports.finished.next()
  doAssert reports.started.empty
  await channel.close()
  await server.stop()

const Flood = 200 ## Calls, each of which is reported twice.

var flooding: Thread[tuple[port: uint16, roots: string]]

proc flood(target: tuple[port: uint16, roots: string]) {.thread.} =
  ## Makes calls that the server answers without its event loop.
  proc run() {.async.} =
    let
      client = newClient()
      channel = await client.connect(
        "https://127.0.0.1:" & $target.port,
        ChannelOptions(rootCertificates: target.roots, onlyRootCertificates: true),
      )
    for _ in 1 .. Flood:
      discard expectError(Unimplemented, await channel.unary(Missing, @[]))
    await client.close()

  waitFor run()

proc testFairness(certificate: DevelopmentCertificate) {.async.} =
  ## However many reports there are, the event loop gets to other things in between.
  let
    server = newLocalServer(certificate)
    handled = new int
    seen = newAsyncEvent()
  var others = -1
  proc count(report: CallReport) =
    if handled[] == 0:
      # All the others are there once this returns.
      {.cast(gcsafe).}:
        joinThread(flooding)
    inc handled[]
    if handled[] == 100:
      callSoon do(_: pointer):
        others = handled[]
    # The ends of the last calls may come a little later.
    if handled[] == 2 * Flood:
      seen.fire()

  server.onCallStarted = count
  server.onCallFinished = count
  await server.start()
  {.cast(gcsafe).}:
    flooding.createThread(flood, (server.port, certificate.pem))
  await seen.wait().wait(Patience)
  doAssert others in 100 .. 200, $others
  await server.stop()

proc main() {.async.} =
  let
    certificate = newDevelopmentCertificate()
    client = newClient()
  for transport in [Quic, Qmux]:
    await client.testEnds(certificate, transport)
  await client.testUnset(certificate)
  await client.testUnsetLater(certificate)
  await testFairness(certificate)
  await client.close()
  echo "ok"

waitFor main()
