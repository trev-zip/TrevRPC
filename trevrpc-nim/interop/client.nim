## The client of the interop tests, which runs the scenarios of interop/README.md.

import std/[options, sequtils, sets, strutils, tables]
import chronos
import trevrpc
import ./protos

type
  RunOptions* = object
    address*, earlyAddress*: string ## `host:port`
    tcpAddress*: tuple[host: string, port: uint16]
    rootCertificates*, serverName*, dictionary*: string
    transport*: Transport
    expected*: Option[Transport]
    scenarios*: seq[string] ## Those to run, or all if there are none.

  ScenarioError = object of CatchableError

  Clients = ref object
    options: RunOptions
    client: Client
    channel: RpcChannel
    echo: EchoClient
    compressed: CompressedEchoClient

  Scenario = proc(clients: Clients): Future[void] {.nimcall, gcsafe, raises: [].}

  Change = proc(options: var ChannelOptions) {.gcsafe, raises: [].}

const deadline = 10.seconds

proc fail(message: string) {.noreturn, raises: [ScenarioError].} =
  raise newException(ScenarioError, message)

proc expect[T](actual, expected: T, what: string) =
  if actual != expected:
    fail(what & ": expected " & $expected & ", got " & $actual)

proc expectEcho(
    response: EchoResponse, message: string, index: int, what = "response"
) =
  # Not all of a long message.
  if response.message != message or int(response.index) != index:
    fail(
      what & ": expected (" & message[0 ..< min(message.len, 32)] & ", " & $index &
        "), got (" & response.message[0 ..< min(response.message.len, 32)] & ", " &
        $response.index & ")"
    )

proc next[Call](call: Call, message: string, index: int) {.async.} =
  ## The next response is this one.
  let response = await call.receive()
  if response.isNone:
    fail("the responses ended before (" & message & ", " & $index & ")")
  response.get.expectEcho(message, index)

proc ended[Call](call: Call) {.async.} =
  ## There are no more responses, and the call succeeded.
  if (await call.receive()).isSome:
    fail("a response after the last one")

template expectStatus(expected: StatusCode, text: string, body: untyped): Status =
  ## How `body` fails.
  var status: Status
  try:
    body
  except RpcError as error:
    status = error.status
  expect((status.code, status.message), (expected, text), "status")
  status

proc count(metadata: Metadata, key: string): int =
  let value = metadata.find(key)
  if value.isNone or value.get.len == 0 or not value.get.allCharsInSet(Digits):
    fail("trailing metadata " & key & " is no count: " & $value)
  parseInt(value.get)

proc usedTransport(channel: RpcChannel): Transport =
  channel.stats.transport.get(Auto)

proc connect(
    clients: Clients, address: string, change: Change = nil
): Future[RpcChannel] {.async.} =
  ## Another channel as the options say, but for what `change` changes.
  let options = clients.options
  var settings = ChannelOptions(
    serverName: options.serverName,
    rootCertificates: readFile(options.rootCertificates),
    onlyRootCertificates: true,
    transport: options.transport,
    tcpHost: options.tcpAddress.host,
    tcpPort: options.tcpAddress.port,
    dictionaries: interopDictionaries(options.dictionary),
  )
  if not change.isNil:
    change(settings)
  await clients.client.connect("https://" & address, settings)

# Unary calls.

proc unary(clients: Clients) {.async.} =
  (await clients.echo.unary(EchoRequest(message: "hello"))).message.expectEcho(
    "hello", 0
  )

proc unaryMetadata(clients: Clients) {.async.} =
  let options = CallOptions(metadata: @[entry("interop-suffix", "!")])
  (await clients.echo.unary(EchoRequest(message: "hello"), options)).message.expectEcho(
    "hello!", 0
  )

proc unaryError(clients: Clients) {.async.} =
  discard expectStatus(NotFound, "missing"):
    discard await clients.echo.unary(EchoRequest(failCode: 5, failMessage: "missing"))

proc unaryRetryDelay(clients: Clients) {.async.} =
  let exhausted = expectStatus(ResourceExhausted, "slow down"):
    discard await clients.echo.unary(EchoRequest(failCode: 8, failMessage: "slow down"))
  expect(exhausted.retryDelay, some(1500.milliseconds), "retry delay")
  let missing = expectStatus(NotFound, "missing"):
    discard await clients.echo.unary(EchoRequest(failCode: 5, failMessage: "missing"))
  expect(missing.retryDelay, none(Duration), "retry delay")

proc unaryLarge(clients: Clients) {.async.} =
  let large = repeat('x', 1048576)
  (await clients.echo.unary(EchoRequest(message: large))).message.expectEcho(large, 0)

# Streaming calls.

proc clientStream(clients: Clients) {.async.} =
  let call = clients.echo.clientStream()
  for message in ["a", "b", "c"]:
    discard await call.send(EchoRequest(message: message))
  call.finish()
  await call.next("abc", 3)
  await call.ended()

proc serverStream(clients: Clients) {.async.} =
  let call = clients.echo.serverStream(EchoRequest(message: "s", count: 3))
  for index in 0 .. 2:
    await call.next("s", index)
  await call.ended()

proc serverStreamError(clients: Clients) {.async.} =
  let call = clients.echo.serverStream(
    EchoRequest(message: "s", count: 2, failCode: 9, failMessage: "stop")
  )
  for index in 0 .. 1:
    await call.next("s", index)
  discard expectStatus(FailedPrecondition, "stop"):
    discard await call.receive()

proc bidi(clients: Clients) {.async.} =
  let call = clients.echo.bidi()
  for index, message in ["1", "2", "3"]:
    discard await call.send(EchoRequest(message: message))
    await call.next(message, index)
  call.finish()
  await call.ended()

proc bidiError(clients: Clients) {.async.} =
  let call = clients.echo.bidi()
  discard await call.send(EchoRequest(message: "1"))
  await call.next("1", 0)
  # False if the server ended the call first.
  discard await call.send(EchoRequest(failCode: 10, failMessage: "abort"))
  discard expectStatus(Aborted, "abort"):
    discard await call.receive()

# Headers.

let
  headerOptions = CallOptions(metadata: @[entry("interop-header", "h")])
  wantedHeaders = @[entry("interop-header", "h")]
  wantedTrailers = @[entry("interop-trailer", "h")]

proc unaryHeaders(clients: Clients) {.async.} =
  {.cast(gcsafe).}:
    let response =
      await clients.echo.unary(EchoRequest(message: "hello"), headerOptions)
    response.message.expectEcho("hello", 0)
    expect(response.headers, wantedHeaders, "headers")
    expect(response.trailers, wantedTrailers, "trailers")

proc serverStreamHeaders(clients: Clients) {.async.} =
  {.cast(gcsafe).}:
    let call =
      clients.echo.serverStream(EchoRequest(message: "s", count: 2), headerOptions)
    expect(await call.raw.receiveHeaders(), wantedHeaders, "headers")
    for index in 0 .. 1:
      await call.next("s", index)
    await call.ended()
    expect(call.raw.trailers, wantedTrailers, "trailers")

# Delivery.

proc incompressible(size: int): string =
  ## The same base64 digits as in the other clients.
  const digits = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
  var state = 0x9E3779B97F4A7C15'u64
  for _ in 1 .. size:
    state = state xor (state shl 13)
    state = state xor (state shr 7)
    state = state xor (state shl 17)
    result.add digits[int(state mod 64)]

proc unreliable(clients: Clients) {.async.} =
  ## Small messages that may go as datagrams both ways, and one that is too large for that.
  const small = 50
  let large = incompressible(4096)
  var messages = toSeq(0 ..< small).mapIt($it)
  messages.add large
  var
    missing = messages.toHashSet
    responses = 0
  let call = UnreliableEchoClient(channel: clients.channel).bidi()

  proc receive(): Future[bool] {.async.} =
    let response = await call.receive()
    if response.isNone:
      return false
    if response.get.index != 0 or missing.missingOrExcl(response.get.message):
      fail("a response that was not asked for, or came twice")
    inc responses
    return true

  for message in messages[0 ..< small]:
    discard await call.send(EchoRequest(message: message, count: 1))
  # The stream may overtake datagrams that still wait, and the server drops those that arrive after
  # the requests ended: so one came back before that.
  if not await receive():
    fail("the call ended before the first response")
  discard await call.send(EchoRequest(message: large, count: 1))
  call.finish()
  while await receive():
    discard
  if large in missing:
    fail("the large message, which cannot be a datagram, is missing")
  let
    received = call.raw.trailers.count("interop-received")
    datagrams = call.raw.trailers.count("interop-datagrams-received")
  if clients.channel.usedTransport != Quic:
    expect(
      (responses, received, datagrams),
      (messages.len, messages.len, 0),
      "responses, received, datagrams",
    )
    return
  if received notin 1 .. messages.len or datagrams < 1:
    fail(
      "the server received " & $received & " messages, " & $datagrams & " as datagrams"
    )
  if clients.channel.wire.datagramsReceived == 0:
    fail("no response came as a datagram")

proc droppableScenario(clients: Clients, tagged: bool) {.async.} =
  ## Large requests, which are superseded while they may still be sent, as are their responses. Which
  ## ones arrive depends on timing, but those that nothing supersedes must. Tagged ones are of a group
  ## and a layer, by which a later one, the key, is spared.
  const count = 20
  let
    digits = incompressible(16384)[2 ..^ 1]
    larges = toSeq(0 ..< count).mapIt(align($it, 2, '0') & digits)
    key = $count & digits
    requests = count + (if tagged: 4 else: 2)
    call = DroppableEchoClient(channel: clients.channel).bidi()
    old = MessageOptions(group: 1, layer: 1)
  var counts: CountTable[(string, uint32)]

  proc receive(): Future[bool] {.async.} =
    let response = await call.receive()
    if response.isNone:
      return false
    counts.inc (response.get.message, response.get.index)
    return true

  discard await call.send(EchoRequest(message: "first", count: 1))
  if not await receive():
    fail("the call ended before the first response")
  if tagged:
    for large in larges:
      discard
        await call.send(EchoRequest(message: large, count: 1, group: 1, layer: 1), old)
    discard await call.send(
      EchoRequest(message: key, count: 1, group: 2, urgency: some(0'u32)),
      MessageOptions(group: 2, urgency: some(0'u8)),
    )
    call.raw.supersede(beforeGroup = 2)
    # Of a group that was superseded, so it is not even sent where messages have their own streams.
    discard
      await call.send(EchoRequest(message: "late", count: 1, group: 1, layer: 1), old)
    discard await call.send(
      EchoRequest(
        message: "last", count: 3, group: 2, supersede: true, supersedeFromLayer: 1
      ),
      MessageOptions(group: 2),
    )
  else:
    for large in larges:
      discard await call.send(EchoRequest(message: large, count: 1))
    call.raw.supersede()
    discard await call.send(EchoRequest(message: "last", count: 3, supersede: true))
  call.finish()
  while await receive():
    discard

  var always = @[("first", 0'u32), ("last", 0'u32), ("last", 1'u32), ("last", 2'u32)]
  if tagged:
    always.add (key, 0'u32)
  var sent = always.toHashSet
  for large in larges:
    sent.incl (large, 0'u32)
  if tagged:
    sent.incl ("late", 0'u32)
  for response, times in counts:
    if times > 1 or response notin sent:
      fail(
        "a response that was not asked for, or came twice: " &
          response[0][0 ..< min(response[0].len, 32)]
      )
  for response in always:
    if response notin counts:
      fail("missing: " & response[0][0 ..< min(response[0].len, 32)])
  let
    received = call.raw.trailers.count("interop-received")
    streams = call.raw.trailers.count("interop-message-streams-received")
    reliable = clients.channel.usedTransport != Quic
    late = ("late", 0'u32) in counts
  if tagged and late != reliable:
    fail("the late request arrived: " & $late)
  if reliable:
    var responses = 0
    for times in counts.values:
      responses += times
    expect(
      (responses, received, streams),
      (requests + 2, requests, 0),
      "responses, received, message streams",
    )
    return
  # The late request never leaves the client.
  let most =
    if tagged:
      requests - 1
    else:
      requests
  if received notin most - count .. most or streams < 1:
    fail(
      "the server received " & $received & " messages, " & $streams &
        " on their own streams"
    )

proc droppable(clients: Clients) {.async.} =
  await clients.droppableScenario(tagged = false)

proc droppableTagged(clients: Clients) {.async.} =
  await clients.droppableScenario(tagged = true)

# Compression.

const streamMessages = 8

proc compressible(index: int): string =
  ## Like what the interop dictionary was trained on.
  """{"service":"search","region":"us-east-1","status":404,"latency_ms":""" &
    $(100 + index) & "}"

proc compressed(clients: Clients) {.async.} =
  for index in 0 .. 1:
    let request = EchoRequest(message: compressible(index))
    (await clients.echo.unary(request)).message.expectEcho(compressible(index), 0)
  let call = clients.echo.bidi()
  for index in 0 .. 2:
    discard await call.send(EchoRequest(message: compressible(index)))
  call.finish()
  for index in 0 .. 2:
    await call.next(compressible(index), index)
  await call.ended()

proc expectCompressed(trailers: Metadata, key: string, least: int) =
  let received = trailers.count(key)
  if received < least:
    fail(key & " is " & $received & ", and should be at least " & $least)

proc compressedBidi(
    clients: Clients, streamCompressed, fieldCompressed: int
) {.async.} =
  ## At least this many requests arrive compressed, those of fields only at a server that says so.
  {.cast(gcsafe).}:
    let call = clients.compressed.bidi(headerOptions)
    for index in 0 ..< streamMessages:
      discard await call.send(EchoRequest(message: compressible(index)))
      if index == 0:
        expect(await call.raw.receiveHeaders(), wantedHeaders, "headers")
      await call.next(compressible(index), index)
    call.finish()
    await call.ended()
    let trailers = call.raw.trailers
    expect(trailers.find("interop-trailer"), some("h"), "interop-trailer")
    trailers.expectCompressed("interop-stream-compressed-received", streamCompressed)
    if trailers.find("interop-field-compressed-received").isSome:
      trailers.expectCompressed("interop-field-compressed-received", fieldCompressed)

proc compressedUpload(
    call: RequestCall[EchoRequest, EchoResponse], streamCompressed: int
) {.async.} =
  var all = ""
  for index in 0 ..< streamMessages:
    discard await call.send(EchoRequest(message: compressible(index)))
    all.add compressible(index)
  call.finish()
  await call.next(all, streamMessages)
  await call.ended()
  if streamCompressed > 0:
    call.raw.trailers.expectCompressed(
      "interop-stream-compressed-received", streamCompressed
    )

proc compressedStream(clients: Clients) {.async.} =
  ## The client compresses without waiting for the server's answer.
  await clients.compressedBidi(streamMessages - 2, streamMessages - 1)
  await clients.compressed.clientStream().compressedUpload(streamMessages - 2)

proc refusedStream(clients: Clients) {.async.} =
  ## The server refuses a call that was compressed before its answer, and the client sends it again.
  ## The next one waits for the answer, after which the client no longer does.
  await RefusingEchoClient(channel: clients.channel).clientStream().compressedUpload(0)
  await clients.compressedBidi(1, 0)
  await clients.compressed.clientStream().compressedUpload(streamMessages - 2)

proc compressedPlain(clients: Clients) {.async.} =
  # The message of the golden vector plain.records.
  const record =
    """{"service":"search","region":"us-east-1","status":200,"latency_ms":118,""" &
    """"path":"/v1/search","query":"wireless headphones","results":[{"id":"p-1001",""" &
    """"title":"Wireless headphones","price":59.99},{"id":"p-1002","title":""" &
    """"Wireless earbuds","price":39.99},{"id":"p-1003","title":""" &
    """"Wireless headphones pro","price":129.99}]}"""
  static:
    doAssert record.len == 315
  for round in 0 .. 1:
    let response = await clients.compressed.plain(PlainMessage(text: record & record))
    if response.message.text != record & record:
      fail("another text came back")
    let received = response.trailers.count("interop-plain-compressed-received")
    # The answer to the first call says that the server can read it.
    if round == 1:
      expect(received, 1, "interop-plain-compressed-received")

# What connections and calls carry.

proc connectionMetadata(clients: Clients) {.async.} =
  let channel = await clients.connect(
    clients.options.address,
    proc(options: var ChannelOptions) =
      options.metadata = @[entry("interop-suffix", "!")],
  )
  let echo = EchoClient(channel: channel)
  for message in ["a", "b", "c"]:
    (await echo.unary(EchoRequest(message: message))).message.expectEcho(
      message & "!", 0
    )
  let own = CallOptions(metadata: @[entry("interop-suffix", "?")])
  (await echo.unary(EchoRequest(message: "d"), own)).message.expectEcho("d?", 0)
  channel.setMetadata(@[entry("interop-suffix", "#")])
  (await echo.unary(EchoRequest(message: "e"))).message.expectEcho("e#", 0)
  await channel.close()

template expectViolation(wantedRule, wantedField: string, body: untyped) =
  ## `body` fails as its request breaks this rule on this field.
  var status: Status
  try:
    body
  except RpcError as error:
    status = error.status
  expect(status.code, InvalidArgument, "status")
  var violations: seq[Violation]
  for detail in status.findDetails(Violations):
    violations.add detail.violations
  expect(violations.len, 1, "violations")
  var path: seq[string]
  if violations[0].field.isSome:
    for element in violations[0].field.get.elements:
      path.add element.fieldName.get("")
  expect(
    (violations[0].ruleId.get(""), path.join(".")),
    (wantedRule, wantedField),
    "rule and field",
  )

proc validation(clients: Clients) {.async.} =
  let validated = ValidatedEchoClient(channel: clients.channel)
  (await validated.unary(ValidatedRequest(message: "hello"))).message.expectEcho(
    "hello", 0
  )
  expectViolation("string.min_len", "message"):
    discard await validated.unary(ValidatedRequest())
  expectViolation("message.not_forbidden", ""):
    discard await validated.unary(ValidatedRequest(message: "forbidden"))
  let call = validated.clientStream()
  discard await call.send(ValidatedRequest(message: "a"))
  discard await call.send(ValidatedRequest())
  call.finish()
  expectViolation("string.min_len", "message"):
    discard await call.receive()

  # Once more on a channel that checks requests itself.
  let channel = await clients.connect(
    clients.options.address,
    proc(options: var ChannelOptions) =
      options.validateRequests = true,
  )
  let checked = ValidatedEchoClient(channel: channel)
  (await checked.unary(ValidatedRequest(message: "hello"))).message.expectEcho(
    "hello", 0
  )
  expectViolation("string.min_len", "message"):
    discard await checked.unary(ValidatedRequest())
  expectViolation("message.not_forbidden", ""):
    discard await checked.unary(ValidatedRequest(message: "forbidden"))
  let going = checked.clientStream()
  expect(await going.send(ValidatedRequest(message: "a")), true, "sent")
  expectViolation("string.min_len", "message"):
    discard await going.send(ValidatedRequest())
  # The call goes on without it.
  going.finish()
  (await going.receive()).get.expectEcho("a", 1)
  await channel.close()

proc transport(clients: Clients) {.async.} =
  let
    options = CallOptions(metadata: @[entry("interop-transport", "1")])
    response = await clients.echo.unary(EchoRequest(message: "t"), options)
    used = toLowerAscii($clients.channel.usedTransport)
  response.message.expectEcho("t", 0)
  expect(response.trailers, @[entry("interop-transport", used)], "trailers")

proc priority(clients: Clients) {.async.} =
  for (priority, wanted) in [
    (some(trevrpc.Priority(urgency: 6, incremental: true)), "u=6, i"),
    (some(trevrpc.Priority(urgency: 1)), "u=1"),
    (none(trevrpc.Priority), "none"),
  ]:
    let
      options =
        CallOptions(metadata: @[entry("interop-priority", "1")], priority: priority)
      response = await clients.echo.unary(EchoRequest(message: "p"), options)
    response.message.expectEcho("p", 0)
    expect(response.trailers, @[entry("interop-priority", wanted)], "trailers")

proc priorityUpdate(clients: Clients) {.async.} =
  let
    options = CallOptions(
      metadata: @[entry("interop-priority-update", "u=1")],
      priority: some(trevrpc.Priority(urgency: 6, incremental: true)),
      priorityUpdates: true,
    )
    updated = trevrpc.Priority(urgency: 1)
  let stream = clients.echo.serverStream(EchoRequest(), options)
  await stream.next("u=6, i", 0)
  stream.raw.setPriority(updated)
  await stream.next("u=1", 1)
  await stream.ended()

  let call = clients.echo.bidi(options)
  discard await call.send(EchoRequest(message: "a"))
  await call.next("u=6, i", 0)
  call.raw.setPriority(updated)
  discard await call.send(EchoRequest(message: "b"))
  await call.next("u=1", 1)
  call.finish()
  await call.ended()

proc editions(clients: Clients) {.async.} =
  let
    client = EditionsEchoClient(channel: clients.channel)
    request = EditionsRequest(
      text: some(""),
      count: 41,
      point: some(EditionsPoint(x: some(-1'i32), y: some(2'i32))),
      packed: @[1'i32, 2, 300],
      expanded: @[4'i32, 5, 70000],
      openLevel: some(OpenLevel.HIGH),
      closedLevel: some(ClosedLevel.HIGH),
      points: @[
        EditionsPoint(x: some(1'i32), y: some(2'i32)),
        EditionsPoint(x: some(3'i32), y: some(4'i32)),
      ],
    )
    full = EditionsResponse(
      textPresent: true,
      text: some(""),
      count: 42,
      point: some(EditionsPoint(x: some(2'i32), y: some(-1'i32))),
      packed: @[4'i32, 5, 70000],
      expanded: @[1'i32, 2, 300],
      openLevel: some(OpenLevel.HIGH),
      closedLevel: some(ClosedLevel.HIGH),
      points: @[
        EditionsPoint(x: some(3'i32), y: some(4'i32)),
        EditionsPoint(x: some(1'i32), y: some(2'i32)),
      ],
    )
  expect((await client.unary(request)).message, full, "full request")
  expect(
    (await client.unary(EditionsRequest())).message,
    EditionsResponse(count: 1),
    "empty request",
  )

proc callEarly(channel: RpcChannel, message, early: string) {.async.} =
  let response =
    await EarlyDataEchoClient(channel: channel).unary(EchoRequest(message: message))
  response.message.expectEcho(message, 0)
  expect(
    response.trailers, @[entry("interop-early-data", early)], message & ": trailers"
  )

proc earlyData(clients: Clients) {.async.} =
  ## The relay at the early address holds back what the server answers until the call is out, so that
  ## the handshake cannot be over before.
  if clients.options.earlyAddress.len == 0:
    await clients.channel.callEarly("late", "0")
    return
  let first = await clients.connect(
    clients.options.address,
    proc(options: var ChannelOptions) =
      options.transport = Quic
      options.earlyData = true,
  )
  await first.callEarly("prime", "0")
  let session = await first.session()
  await first.close()
  let second = await clients.connect(
    clients.options.earlyAddress,
    proc(options: var ChannelOptions) =
      options.transport = Quic
      options.earlyData = true
      options.session = session,
  )
  await second.callEarly("early", "1")
  await second.close()

const scenarios: seq[tuple[name: string, run: Scenario]] = @[
  ("unary", Scenario(unary)),
  ("unary-metadata", unaryMetadata),
  ("unary-error", unaryError),
  ("unary-retry-delay", unaryRetryDelay),
  ("unary-large", unaryLarge),
  ("client-stream", clientStream),
  ("server-stream", serverStream),
  ("server-stream-error", serverStreamError),
  ("bidi", bidi),
  ("bidi-error", bidiError),
  ("unary-headers", unaryHeaders),
  ("server-stream-headers", serverStreamHeaders),
  ("unreliable", unreliable),
  ("droppable", droppable),
  ("droppable-tagged", droppableTagged),
  ("compressed", compressed),
  ("compressed-stream", compressedStream),
  ("refused-stream", refusedStream),
  ("compressed-plain", compressedPlain),
  ("connection-metadata", connectionMetadata),
  ("validation", validation),
  ("transport", transport),
  ("priority", priority),
  ("priority-update", priorityUpdate),
  ("editions", editions),
  ("early-data", earlyData),
]

const scenarioNames* = scenarios.mapIt(it.name) ## Of all scenarios, in order.

proc runScenarios*(options: RunOptions): Future[bool] {.async.} =
  ## Runs the scenarios and prints what became of each. Whether all passed.
  let
    client = newClient()
    clients = Clients(options: options, client: client)
  result = true
  try:
    let channel = await clients.connect(options.address)
    if options.expected.isSome and channel.usedTransport != options.expected.get:
      stderr.writeLine "client: connected over ",
        channel.usedTransport, ", expected ", options.expected.get
      return false
    clients.channel = channel
    clients.echo = EchoClient(channel: channel)
    clients.compressed = CompressedEchoClient(channel: channel)
    for (name, run) in scenarios:
      if options.scenarios.len > 0 and name notin options.scenarios:
        echo "skip ", name, ": the server does not support it"
        continue
      try:
        let running = clients.run()
        if not await running.withTimeout(deadline):
          fail("no result within " & $deadline)
        await running
        echo "ok ", name
      except CatchableError as error:
        result = false
        echo "fail ", name, ": ", error.msg.replace("\n", " ")
      flushFile(stdout)
  except RpcError as error:
    stderr.writeLine "client: could not connect: ", error.msg
    return false
  finally:
    await client.close()
