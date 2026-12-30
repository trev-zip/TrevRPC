## What the workers of the load benchmarks do, by scenario ("Client" in bench/README.md).

import std/[options, strutils]
import chronos
import trevrpc
import ../[clocks, protos]
import ./[payloads, settings, staleness, tallies]

type
  EchoCall = RequestCall[EchoRequest, EchoResponse]

  Connector* = proc(session: Session): Future[RpcChannel] {.gcsafe, raises: [].}
    ## Connects another channel, which resumes a session unless it is nil.

const
  errorBackoff = 1.milliseconds
    ## What a worker waits after a failure, so that a dead connection does not keep the loop busy.
  pacedDeadline* = 500.milliseconds
    ## How long after its request a paced echo still counts as delivered.
  sessionTimeout = 5.seconds
  bulkSize = 16 * 1024
  bulkCount = 1'u32 shl 20 ## More than any run receives.
  padKey* = "bench-pad"

proc fail(message: string) {.noreturn, raises: [BenchError].} =
  raise newException(BenchError, message)

proc callOptions(run: Run): CallOptions =
  if run.settings.metadataSize > 0 and run.settings.metadataScope == MetadataScope.Call:
    result.metadata = @[entry(padKey, repeat('x', run.settings.metadataSize))]

proc check(request: EchoRequest, response: EchoResponse) =
  ## The response echoes the request: as much of a message, and as many records.
  if response.message.len != request.message.len or
      response.records.len != request.records.len:
    fail(
      "a response has " & $response.message.len & " bytes and " & $response.records.len &
        " records, want " & $request.message.len & " and " & $request.records.len
    )

template operate(run: Run, worker: Worker, body: untyped) =
  ## Does `body`, which is one operation, over and over until the window ends.
  while true:
    let began = Moment.now()
    run.observe(began)
    if began >= run.finish:
      break
    worker.begin()
    var failure: ref CatchableError
    try:
      body
    except CancelledError as error:
      raise error
    except CatchableError as error:
      failure = error
    if failure.isNil:
      run.succeed(worker, began)
    else:
      run.fail(worker, failure)
      await sleepAsync(errorBackoff)

template wrapped[Req](request: EchoRequest, _: typedesc[Req]): Req =
  ## The request that a method takes: that of ValidationBench has the message of the other, among values
  ## that keep every rule.
  when Req is EchoRequest:
    request
  else:
    Req(
      requestId: "0b6e8f3c-2d4a-4e7b-9c1f-5a8d7e6b3c20",
      email: "alice@example.com",
      region: "eu-west-1",
      quantity: 3,
      tags: @["checkout", "mobile", "beta"],
      startMs: 1_790_000_000_000,
      endMs: 1_790_000_060_000,
      message: request.message,
    )

# Calls one after another.

proc unary[Req](
    run: Run,
    worker: Worker,
    channel: RpcChannel,
    payload: Payload,
    echo: UnaryMethod[Req, EchoResponse],
) {.async.} =
  let options = run.callOptions
  run.operate(worker):
    let request = payload.next()
    let response = await channel.call(echo, request.wrapped(Req), options)
    request.check(response.message)

proc serverStream(
    run: Run, worker: Worker, channel: RpcChannel, payload: Payload
) {.async.} =
  let
    options = run.callOptions
    client = EchoClient(channel: channel)
  run.operate(worker):
    var request = payload.next()
    request.count = uint32(run.settings.messages)
    let call = client.serverStream(request, options)
    defer:
      call.cancel()
    while (let response = await call.receive(); response.isSome):
      request.check(response.get)
      worker.move()
    if worker.moved.len != run.settings.messages:
      fail("received " & $worker.moved.len & " responses")

proc clientStream[Req](
    run: Run,
    worker: Worker,
    channel: RpcChannel,
    payload: Payload,
    echo: ClientStreamingMethod[Req, EchoResponse],
) {.async.} =
  let options = run.callOptions
  run.operate(worker):
    let call = channel.call(echo, options)
    defer:
      call.cancel()
    var bytes, records = 0
    for _ in 1 .. run.settings.messages:
      let request = payload.next()
      bytes += request.message.len
      records += request.records.len
      if not await call.send(request.wrapped(Req)):
        # The response, or the failure, is there already.
        break
      worker.move()
    call.finish()
    let response = await call.receive()
    if response.isNone or int(response.get.index) != run.settings.messages or
        response.get.message.len != bytes or response.get.records.len != records:
      fail("the response does not cover the requests")
    if (await call.receive()).isSome:
      fail("a second response")

proc bidi(run: Run, worker: Worker, channel: RpcChannel, payload: Payload) {.async.} =
  ## Round trips on one call, or on another one after a failure.
  let
    options = run.callOptions
    echo =
      if run.settings.compression in streamCompressions:
        CompressedEchoBidi
      else:
        EchoBidi
  var call: EchoCall
  try:
    run.operate(worker):
      if call.raw.isNil:
        call = channel.call(echo, options)
      let request = payload.next()
      var echoed = false
      try:
        discard await call.send(request)
        let response = await call.receive()
        if response.isNone:
          fail("the stream ended before the echo")
        request.check(response.get)
        echoed = true
      finally:
        if not echoed:
          call.cancel()
          call.raw = nil
  finally:
    if not call.raw.isNil:
      call.cancel()

proc receivedCount(call: EchoCall): int =
  let received = call.raw.trailers.find("interop-received")
  if received.isNone or received.get.len == 0 or not received.get.allCharsInSet(Digits):
    fail("the trailing metadata does not say how many requests were received")
  parseInt(received.get)

proc unreliableServerStream(
    run: Run, worker: Worker, channel: RpcChannel, payload: Payload
) {.async.} =
  let
    options = run.callOptions
    count = run.settings.messages
    client = UnreliableEchoClient(channel: channel)
  var request = payload.next()
  request.count = uint32(count)
  run.operate(worker):
    let call = client.bidi(options)
    defer:
      call.cancel()
    discard await call.send(request)
    call.finish()
    while (let response = await call.receive(); response.isSome):
      request.check(response.get)
      worker.move()
    let received = worker.moved.len
    if received > count:
      fail("received " & $received & " responses, want at most " & $count)
    worker.carried = received
    worker.missing = count - received

proc unreliableClientStream(
    run: Run, worker: Worker, channel: RpcChannel, payload: Payload
) {.async.} =
  let
    options = run.callOptions
    count = run.settings.messages
    client = UnreliableEchoClient(channel: channel)
    request = payload.next()
  run.operate(worker):
    let call = client.bidi(options)
    defer:
      call.cancel()
    for _ in 1 .. count:
      if not await call.send(request):
        break
    call.finish()
    if (await call.receive()).isSome:
      fail("a response to requests that ask for none")
    let received = call.receivedCount
    if received > count:
      fail("the server received " & $received & " requests, want at most " & $count)
    worker.carried = received
    worker.missing = count - received

# Calls on new connections.

proc firstCall(
    run: Run, worker: Worker, connect: Connector, payload: Payload
) {.async.} =
  let
    options = run.callOptions
    resumes = run.settings.scenario != Scenario.FirstCall
    early = run.settings.scenario == Scenario.FirstCallEarly
  var session: Session
  run.operate(worker):
    let request = payload.next()
    # Only one connection can resume a session.
    let resumed = move(session)
    let channel = await connect(resumed)
    try:
      let response =
        if early:
          await EarlyDataEchoClient(channel: channel).unary(request, options)
        else:
          await EchoClient(channel: channel).unary(request, options)
      worker.finished = some(Moment.now())
      request.check(response.message)
      if early:
        let ran = response.trailers.find("interop-early-data").get("")
        if ran notin ["0", "1"]:
          fail("the trailing metadata does not say whether the call ran early")
        worker.wasEarly = ran == "1"
      if resumes:
        let ticket = channel.session()
        if not await ticket.withTimeout(sessionTimeout):
          fail("no new session ticket within " & $sessionTimeout)
        session = await ticket
    finally:
      await channel.close()

# Paced messages.

proc paced(run: Run, worker: Worker, channel: RpcChannel, payload: Payload) {.async.} =
  ## Sends messages on a schedule, on one call or on another one after a failure, and takes the time
  ## until the echo of each. It goes on past the window, so that the last echoes arrive under the same
  ## load.
  let
    options = run.callOptions
    echo =
      if run.settings.scenario == Scenario.UnreliablePaced:
        UnreliableEchoBidi
      else:
        EchoBidi
    base = Moment.now()
    interval = 1e9 / run.settings.rate
    total = int(float((run.finish + pacedDeadline - base).nanoseconds) / interval) + 1
  var
    sent = newSeq[Option[Moment]](total)
    trips = newSeq[Option[Duration]](total)
    next = 0

  proc due(index: int): Moment =
    base + nanoseconds(int64(float(index) * interval))

  proc receiveEchoes(call: EchoCall) {.async.} =
    while (let response = await call.receive(); response.isSome):
      let
        now = Moment.now()
        index = response.get.message.pacedSequence
      if index notin 0 ..< total or sent[index].isNone:
        fail("an echo of a message that was not sent")
      if trips[index].isNone:
        let trip = now - sent[index].get
        trips[index] = some(trip)
        if trip <= pacedDeadline:
          inc worker.delivered
          run.timeline.add(now)

  proc stream() {.async.} =
    ## Sends what is left on a call, until all is sent and echoed, or the call fails.
    let
      call = channel.call(echo, options)
      receiving = call.receiveEchoes()
    try:
      while next < total and not receiving.finished:
        let wait = next.due - Moment.now()
        if wait > ZeroDuration:
          await sleepAsync(wait)
          if receiving.finished:
            break
        var request = payload.next()
        request.message = pacedMessage(next, request.message)
        request.count = 1
        let now = Moment.now()
        run.observe(now)
        sent[next] = some(now)
        inc next
        if not await call.send(request):
          break
      if next == total:
        call.finish()
      await receiving
      if next < total:
        fail("the server ended the stream")
    finally:
      call.cancel()
      if not receiving.finished:
        await receiving.cancelAndWait()

  try:
    while next < total:
      var failure: ref CatchableError
      try:
        await stream()
      except CancelledError as error:
        raise error
      except CatchableError as error:
        failure = error
      if not failure.isNil:
        run.fail(worker, failure)
        await sleepAsync(errorBackoff)
        # What was due in between is lost, not late.
        while next < total and next.due <= Moment.now():
          inc next
  finally:
    # Also if the run cancels a call that takes too long.
    for index in 0 ..< total:
      if index.due notin run:
        continue
      if trips[index].isSome and trips[index].get <= pacedDeadline:
        worker.latencies.add trips[index].get.nanoseconds
        inc worker.messages
      else:
        inc worker.lost

proc bulk*(run: Run, channel: RpcChannel, received: ref int) {.async.} =
  ## Keeps the server sending on the channel until it is cancelled, and counts the responses.
  var options = run.callOptions
  if run.settings.scenario == Scenario.PacedBackground:
    options.priority = some(trevrpc.Priority(urgency: 7, incremental: true))
  let
    client = EchoClient(channel: channel)
    request = EchoRequest(message: repeat('b', bulkSize), count: bulkCount)
  while true:
    let call = client.serverStream(request, options)
    try:
      while (await call.receive()).isSome:
        inc received[]
    except RpcError:
      discard
    finally:
      call.cancel()
    await sleepAsync(errorBackoff)

# Bursts.

proc bursts(run: Run, worker: Worker, channel: RpcChannel, payload: Payload) {.async.} =
  ## Asks for a burst of echoes on one call, or on another one after a failure, and leaves it idle
  ## until the next.
  let
    options = run.callOptions
    client = EchoClient(channel: channel)
    pause = fseconds(run.settings.pause)
  var
    call: EchoCall
    asked = 0'u32 ## On this call, which the echoes give back.
    pausing = false

  proc burst() {.async.} =
    var request = payload.next()
    request.count = uint32(run.settings.messages)
    discard await call.send(request)
    for _ in 1 .. run.settings.messages:
      let response = await call.receive()
      if response.isNone:
        fail("the stream ended within a burst")
      request.check(response.get)
      if response.get.index != asked:
        fail("an echo of another request")
      worker.move()

  try:
    while true:
      if pausing:
        # A pause that would outlast the window ends with it.
        await sleepAsync(min(pause, run.finish - Moment.now()))
      pausing = true
      if call.raw.isNil:
        call = client.bidi(options)
        asked = 0
      let began = Moment.now()
      run.observe(began)
      if began >= run.finish:
        break
      worker.begin()
      var failure: ref CatchableError
      try:
        await burst()
      except CancelledError as error:
        raise error
      except CatchableError as error:
        failure = error
      if not failure.isNil:
        run.fail(worker, failure)
        call.cancel()
        call.raw = nil
        await sleepAsync(errorBackoff)
        continue
      inc asked
      let finished = Moment.now()
      run.count(worker)
      worker.busy += run.overlap(began, finished)
      if finished in run:
        inc worker.bursts
        for at in worker.moved:
          worker.latencies.add nanoseconds(at - began)
  finally:
    if not call.raw.isNil:
      call.cancel()

# Live frames.

proc liveRequest(settings: Settings): LiveRequest =
  result = LiveRequest(size: uint32(settings.size), rate: settings.rate)
  if settings.scenario in videoScenarios:
    result.gop = uint32(settings.videoGroup)
    result.keyframeSize = uint32(settings.size * keyframeScale)
    if settings.scenario != Scenario.LiveVideo:
      result.shed = LiveShed.LAYERS
    if settings.scenario == Scenario.LiveVideoUrgent:
      result.keyframeUrgency = some(0'u32)

proc live(run: Run, worker: Worker, channel: RpcChannel) {.async.} =
  ## Receives frames for the whole run, on one call or on another one after a failure. What they say is
  ## only worked out after it.
  let
    options = run.callOptions
    client = LiveBenchClient(channel: channel)
    request = run.settings.liveRequest
    finish = run.startUnixUs + fseconds(run.settings.duration).microseconds
  var calls: seq[LiveCall]

  proc receiveFrames(call: ResponseCall[Frame], record: LiveCall) {.async.} =
    while (let frame = await call.receive(); frame.isSome):
      let at = wallMicros()
      if frame.get.payload.len != request.frameSize(frame.get.index):
        fail("a frame has " & $frame.get.payload.len & " bytes")
      record.arrivals.add Arrival(
        index: frame.get.index, at: at, due: frame.get.dueUnixUs
      )
    fail("the server ended the frames")

  try:
    while Moment.now() < run.finish:
      let
        record = LiveCall(began: wallMicros())
        call =
          if run.settings.scenario == Scenario.Live:
            client.frames(request, options)
          else:
            client.droppableFrames(request, options)
        receiving = call.receiveFrames(record)
      calls.add record
      try:
        let left = run.finish + microseconds(drain) - Moment.now()
        if not await receiving.withTimeout(left):
          break
        await receiving
      except CancelledError as error:
        raise error
      except CatchableError as error:
        run.fail(worker, error)
      finally:
        record.ended = some(wallMicros())
        call.cancel()
        if not receiving.finished:
          await receiving.cancelAndWait()
      await sleepAsync(errorBackoff)
  finally:
    let measured = calls.measure(request, run.startUnixUs, finish)
    for staleness in measured.staleness:
      worker.latencies.add staleness * 1000
    for latency in measured.keyframes:
      worker.keyframes.add latency * 1000
    worker.keyframesLost += measured.keyframesLost
    worker.messages += measured.arrived.len
    worker.lost += measured.lost
    for at in measured.arrived:
      run.timeline.add(run.start + microseconds(at - run.startUnixUs))

proc work*(
    run: Run, worker: Worker, channel: RpcChannel, connect: Connector, payload: Payload
): Future[void] =
  ## What a worker does from the start of the warmup until the end of the window. The scenarios of first
  ## calls `connect` channels of their own, and have no `channel`.
  case run.settings.scenario
  of Scenario.Unary:
    let echo =
      if run.settings.compression in streamCompressions:
        CompressedEchoUnary
      else:
        EchoUnary
    run.unary(worker, channel, payload, echo)
  of Scenario.ServerStream:
    run.serverStream(worker, channel, payload)
  of Scenario.ClientStream:
    let echo =
      if run.settings.compression in streamCompressions:
        CompressedEchoClientStream
      else:
        EchoClientStream
    run.clientStream(worker, channel, payload, echo)
  of Scenario.Bidi:
    run.bidi(worker, channel, payload)
  of Scenario.UnreliableServerStream:
    run.unreliableServerStream(worker, channel, payload)
  of Scenario.UnreliableClientStream:
    run.unreliableClientStream(worker, channel, payload)
  of pacedScenarios:
    run.paced(worker, channel, payload)
  of Scenario.BurstStream:
    run.bursts(worker, channel, payload)
  of liveScenarios:
    run.live(worker, channel)
  of firstCallScenarios:
    run.firstCall(worker, connect, payload)
  of Scenario.ValidationUnary:
    case run.settings.validation
    of Validation.None:
      run.unary(worker, channel, payload, ValidationBenchUnary)
    of Validation.Standard:
      run.unary(worker, channel, payload, ValidationBenchStandardUnary)
    of Validation.Cel:
      run.unary(worker, channel, payload, ValidationBenchCelUnary)
  of Scenario.ValidationClientStream:
    case run.settings.validation
    of Validation.None:
      run.clientStream(worker, channel, payload, ValidationBenchClientStream)
    of Validation.Standard:
      run.clientStream(worker, channel, payload, ValidationBenchStandardClientStream)
    of Validation.Cel:
      run.clientStream(worker, channel, payload, ValidationBenchCelClientStream)
