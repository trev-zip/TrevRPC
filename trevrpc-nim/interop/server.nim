## The server of the interop tests, whose services are as interop/README.md says.

import std/[json, options, strutils]
from std/posix import nil
import chronos
import chronos/threadsync
import trevrpc
import ./[frames, protos, web]

type
  ServeOptions* = object
    host*, certificate*, privateKey*, dictionary*, webRoot*: string
    port*: uint16
    handlerThreads*: int
      ## How many threads the handlers have for themselves, or none for that of the server.

  Streamed = RequestStream[EchoRequest] | MessageStream[EchoRequest, EchoResponse]

proc answerHeader(call: ServerCall, trailers: Metadata = @[]) =
  ## Answers `interop-header` with a header and a trailer, next to `trailers`.
  var trailers = trailers
  let value = call.metadata.find("interop-header")
  if value.isSome:
    call.sendHeaders(@[entry("interop-header", value.get)])
    trailers.add entry("interop-trailer", value.get)
  call.setTrailers(trailers)

proc clientPriority(call: ServerCall): string =
  ## The priority that the client gave the call, as the scenarios want it.
  let priority = call.info.priority
  if priority.isNone:
    return "none"
  result = "u=" & $priority.get.urgency
  if priority.get.incremental:
    result.add ", i"

proc failAsAsked(request: EchoRequest) =
  if request.failCode == 0:
    return
  var status = Status(code: request.failCode.toStatusCode, message: request.failMessage)
  if status.code == ResourceExhausted:
    status.details.add newRetryInfo(1500.milliseconds)
  raise newRpcError(status)

proc concatenate(call: RequestStream[EchoRequest]): Future[EchoResponse] {.async.} =
  while (let request = await call.receive(); request.isSome):
    request.get.failAsAsked()
    result.message.add request.get.message
    result.records.add request.get.records
    inc result.index

proc echoEach(call: MessageStream[EchoRequest, EchoResponse]) {.async.} =
  var index = 0'u32
  while (let request = await call.receive(); request.isSome):
    request.get.failAsAsked()
    let response = EchoResponse(
      message: request.get.message, index: index, records: request.get.records
    )
    for _ in 1 .. max(int(request.get.count), 1):
      if not await call.send(response):
        return
    inc index

proc unary(call: ServerCall, request: EchoRequest): Future[EchoResponse] {.async.} =
  request.failAsAsked()
  var trailers: Metadata
  if call.metadata.find("interop-transport").isSome:
    trailers.add entry("interop-transport", toLowerAscii($call.info.transport))
  if call.metadata.find("interop-priority").isSome:
    trailers.add entry("interop-priority", call.clientPriority)
  call.answerHeader(trailers)
  EchoResponse(
    message: request.message & call.metadata.find("interop-suffix").get(""),
    records: request.records,
  )

proc clientStream(call: RequestStream[EchoRequest]): Future[EchoResponse] {.async.} =
  let response = await call.concatenate()
  call.raw.answerHeader()
  response

proc serverStream(call: ResponseStream[EchoResponse], request: EchoRequest) {.async.} =
  call.raw.answerHeader()
  let target = call.raw.metadata.find("interop-priority-update")
  if target.isSome:
    discard await call.send(EchoResponse(message: call.raw.clientPriority))
    let deadline = Moment.fromNow(5.seconds)
    while call.raw.clientPriority != target.get and Moment.now() < deadline:
      await sleepAsync(2.milliseconds)
    discard await call.send(EchoResponse(message: call.raw.clientPriority, index: 1))
    return
  var response = EchoResponse(message: request.message, records: request.records)
  for index in 0'u32 ..< request.count:
    response.index = index
    if not await call.send(response):
      return
  request.failAsAsked()

proc bidi(call: MessageStream[EchoRequest, EchoResponse]) {.async.} =
  call.raw.answerHeader()
  if call.raw.metadata.find("interop-priority-update").isNone:
    await call.echoEach()
    return
  var index = 0'u32
  while (await call.receive()).isSome:
    discard
      await call.send(EchoResponse(message: call.raw.clientPriority, index: index))
    inc index

proc addTrailers(call: ServerCall, trailers: Metadata) =
  ## Ends the call with these and with what answers `interop-header`, whose header was sent.
  var trailers = trailers
  let value = call.metadata.find("interop-header")
  if value.isSome:
    trailers.add entry("interop-trailer", value.get)
  call.setTrailers(trailers)

proc compressedReceived(call: ServerCall): Metadata =
  let received = call.requestsReceived
  @[
    entry("interop-stream-compressed-received", $received.streamCompressed),
    entry("interop-field-compressed-received", $received.fieldCompressed),
  ]

proc compressedBidi(call: MessageStream[EchoRequest, EchoResponse]) {.async.} =
  call.raw.answerHeader()
  await call.echoEach()
  call.raw.addTrailers(call.raw.compressedReceived)

proc compressedClientStream(
    call: RequestStream[EchoRequest]
): Future[EchoResponse] {.async.} =
  let response = await call.concatenate()
  call.raw.answerHeader(call.raw.compressedReceived)
  response

proc plain(call: ServerCall, request: PlainMessage): Future[PlainMessage] {.async.} =
  let received = call.requestsReceived.plainCompressed
  call.answerHeader(@[entry("interop-plain-compressed-received", $received)])
  request

proc unreliable(call: MessageStream[EchoRequest, EchoResponse]) {.async.} =
  call.raw.answerHeader()
  var received = 0
  while (let request = await call.receive(); request.isSome):
    for index in 0'u32 ..< request.get.count:
      if not await call.send(EchoResponse(message: request.get.message, index: index)):
        return
    inc received
  call.raw.addTrailers(
    @[
      entry("interop-received", $received),
      entry("interop-datagrams-received", $call.raw.requestsReceived.datagrams),
    ]
  )

proc droppable(call: MessageStream[EchoRequest, EchoResponse]) {.async.} =
  call.raw.answerHeader()
  var received = 0
  while (let next = await call.receive(); next.isSome):
    let request = next.get
    if request.supersede:
      call.raw.supersede(
        request.supersedeBeforeGroup, uint8(request.supersedeFromLayer)
      )
    var options = MessageOptions(group: request.group, layer: uint8(request.layer))
    if request.urgency.isSome:
      options.urgency = some(uint8(min(request.urgency.get, 7)))
    for index in 0'u32 ..< request.count:
      let response = EchoResponse(message: request.message, index: index)
      if not await call.send(response, options):
        return
    inc received
  let streams = call.raw.requestsReceived.messageStreams
  call.raw.addTrailers(
    @[
      entry("interop-received", $received),
      entry("interop-message-streams-received", $streams),
    ]
  )

proc earlyData(call: ServerCall, request: EchoRequest): Future[EchoResponse] {.async.} =
  let early = if call.info.earlyData: "1" else: "0"
  call.answerHeader(@[entry("interop-early-data", early)])
  EchoResponse(message: request.message)

proc swapped(point: EditionsPoint): EditionsPoint =
  EditionsPoint(x: point.y, y: point.x)

proc editions(
    call: ServerCall, request: EditionsRequest
): Future[EditionsResponse] {.async.} =
  ## What the request held, changed so that a field that was not read cannot come back.
  result = EditionsResponse(
    textPresent: request.text.isSome,
    text: request.text,
    count: request.count +% 1,
    packed: request.expanded,
    expanded: request.packed,
    openLevel: request.openLevel,
    closedLevel: request.closedLevel,
  )
  if request.point.isSome:
    result.point = some(request.point.get.swapped)
  for index in countdown(request.points.high, 0):
    result.points.add request.points[index]

proc validatedUnary[T](call: ServerCall, request: T): Future[EchoResponse] {.async.} =
  ## What breaks the rules of ValidatedEcho and ValidationBench does not get here.
  EchoResponse(message: request.message)

proc validatedClientStream[T](call: RequestStream[T]): Future[EchoResponse] {.async.} =
  while (let request = await call.receive(); request.isSome):
    result.message.add request.get.message
    inc result.index

proc addServices(handlers: Handlers) =
  handlers.handle(EchoUnary, unary)
  handlers.handle(EchoClientStream, clientStream)
  handlers.handle(EchoServerStream, serverStream)
  handlers.handle(EchoBidi, bidi)
  handlers.handle(CompressedEchoUnary, unary)
  handlers.handle(CompressedEchoClientStream, compressedClientStream)
  handlers.handle(CompressedEchoBidi, compressedBidi)
  handlers.handle(CompressedEchoPlain, plain)
  # As a schema without COMPRESSION_STREAM would have it, so that the server refuses the calls of
  # clients that compress before they know.
  let refusing = ClientStreamingMethod[EchoRequest, EchoResponse](
    raw: newMethod(
      "/trevrpc.interop.v1.RefusingEcho/ClientStream",
      ClientStreaming,
      protoName(EchoRequest),
      protoName(EchoResponse),
    ),
    rules: EchoClientStream.rules,
  )
  handlers.handle(refusing, concatenate)
  handlers.handle(UnreliableEchoBidi, unreliable)
  handlers.handle(DroppableEchoBidi, droppable)
  handlers.handle(EarlyDataEchoUnary, earlyData)
  handlers.handle(EditionsEchoUnary, editions)
  handlers.handle(ValidatedEchoUnary, validatedUnary)
  handlers.handle(ValidatedEchoClientStream, validatedClientStream)
  handlers.handle(ValidationBenchUnary, validatedUnary)
  handlers.handle(ValidationBenchClientStream, validatedClientStream)
  handlers.handle(ValidationBenchStandardUnary, validatedUnary)
  handlers.handle(ValidationBenchStandardClientStream, validatedClientStream)
  handlers.handle(ValidationBenchCelUnary, validatedUnary)
  handlers.handle(ValidationBenchCelClientStream, validatedClientStream)
  handlers.addLiveBench()

proc setUp(handlers: Handlers, options: ServeOptions) =
  handlers.addServices()
  if options.webRoot.len > 0:
    handlers.serveFiles(options.webRoot)

proc readToEnd(signal: ThreadSignalPtr) {.thread.} =
  ## Fires once the standard input ends.
  # Not with `stdin`, whose lock this would hold while it waits, and exiting the process would wait for.
  var buffer: array[256, char]
  while posix.read(posix.STDIN_FILENO, addr buffer[0], buffer.len) > 0:
    discard
  discard signal.fireSync()

proc serve*(options: ServeOptions, scenarios: seq[string]) {.async.} =
  ## Serves until the standard input ends or a signal says so. `scenarios` are all there are.
  let
    serverOptions = ServerOptions(
      address: options.host,
      port: options.port,
      certificate: readFile(options.certificate),
      privateKey: readFile(options.privateKey),
      webTransport: true,
      # Browsers connect from arbitrary origins.
      allowAnyOrigin: true,
      earlyData: true,
      dictionaries: interopDictionaries(options.dictionary),
      validateRequests: true,
    )
    server =
      if options.handlerThreads > 0:
        newServer(serverOptions, options.handlerThreads, options, setUp)
      else:
        newServer(serverOptions)
  if options.handlerThreads == 0:
    server.setUp(options)
  # Before anyone hears that the server is ready, and before the thread below is there, which would take
  # them otherwise.
  let told = [waitSignal(SIGTERM), waitSignal(SIGINT)]
  await server.start()
  let ready = %*{
    "native": server.port,
    "http3": server.port,
    "webtransport": server.port,
    "qmux": server.tcpPort,
    "http2": server.tcpPort,
    "websocket": server.tcpPort,
  }
  ready["scenarios"] = newJArray()
  for name in scenarios:
    ready["scenarios"].add %name
  echo $ready
  flushFile(stdout)

  let ended = ThreadSignalPtr.new().expect("a signal")
  var reader: Thread[ThreadSignalPtr]
  reader.createThread(readToEnd, ended)
  discard await race(ended.wait(), told[0], told[1])
  await server.stop()
