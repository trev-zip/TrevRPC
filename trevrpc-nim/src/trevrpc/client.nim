## The client: channels and calls of encoded messages.
##
## A `Client` belongs to the thread that made it, whose chronos event loop it wakes. The library's
## threads never run Nim code but `wake`, which touches no garbage-collected memory.

import std/[deques, options, tables]
import chronos, chronos/threadsync
import ./ffi, ./status

export options, status

{.push raises: [], gcsafe.}

const PollBatch = 64

type
  Event = object
    ## An event of the library. The call it is a message of has room for another once it is gone.
    raw: FfiEvent

  Client* = ref object
    ## Connects channels. `close` it, or its threads go on.
    runtime: ptr FfiRuntime ## Nil once closed.
    signal: ThreadSignalPtr
    channels: Table[uint64, RpcChannel]
    calls: Table[uint64, CallState]
    pump: Future[void].Raising([])

  RpcChannel* = ref object
    ## A connection to a server, which reconnects by itself. Not just `Channel`, which is in Nim's
    ## `system` module already.
    client: Client
    handle: uint64
    connected: bool
    ended: Option[Status]
    changed: AsyncEvent

  CallState = ref object
    client: Client
    handle: uint64
    headers: Metadata
    messages: Deque[Event]
    ended: Option[Status]
    readable: AsyncEvent ## Fires for a message and for the end.
    writable: AsyncEvent ## Fires for room and for the end.
    sending: AsyncLock ## Held by a send that waits for room, so that later ones stay behind it.

  BidiCall* = distinct CallState ## A bidirectional-streaming call.

  Delivery* = enum
    Reliable = 0 ## In order, none lost.
    Droppable = 1 ## Each on a stream of its own.
    Unreliable = 2 ## In datagrams where they fit.

  ChannelOptions* = object
    serverName*: string ## The name in the server's certificate, or empty for the URL's host.
    rootCertificates*: string ## PEM certificates to trust besides the Mozilla roots.
    connectTimeout*: Duration ## Zero for the default.
    quicOnly*: bool ## Whether to never fall back to TCP.
    metadata*: Metadata ## Joins every call's own.

  CallOptions* = object
    timeout*: Duration ## Zero for none.
    metadata*: Metadata
    requestDelivery*, responseDelivery*: Delivery

  Response* = object ## What a unary call returned.
    body*: seq[byte]
    headers*, trailers*: Metadata

  SendResult* = enum
    Sent
    Full ## The call has no room now.
    Ended ## The call takes no more messages.

proc `=copy`(target: var Event, source: Event) {.error.}

proc `=destroy`(event: Event) =
  trevrpc_event_release(unsafeAddr event.raw)

func data(event: Event): FfiBytes =
  ## The message or status message, until the event is gone.
  FfiBytes(data: event.raw.data, len: event.raw.len)

proc takeMessage(call: CallState): seq[byte] =
  let event = call.messages.popFirst()
  event.data.copy

proc metadata(event: Event): Metadata =
  for index in 0 ..< event.raw.metadata_len:
    var key, value: FfiBytes
    if trevrpc_event_metadata(unsafeAddr event.raw, index, addr key, addr value) == resOk:
      result.add (key.copyText, value.copy)

proc status(event: Event): Status =
  result = Status(
    code: event.raw.code.toStatusCode,
    message: event.data.copyText,
    metadata: event.metadata,
  )
  for index in 0 ..< event.raw.details_len:
    var name, value: FfiBytes
    if trevrpc_event_detail(unsafeAddr event.raw, index, addr name, addr value) == resOk:
      result.details.add StatusDetail(typeName: name.copyText, value: value.copy)

proc finish(channel: RpcChannel, status: Status) =
  channel.ended = some(status)
  channel.changed.fire()

proc finish(call: CallState, status: Status) =
  call.ended = some(status)
  call.readable.fire()
  call.writable.fire()

proc handle(client: Client, event: sink Event) =
  let handle = event.raw.handle
  case event.raw.kind
  of evChannelConnected:
    client.channels.withValue(handle, channel):
      channel.connected = true
      channel.changed.fire()
  of evChannelClosed:
    var channel: RpcChannel
    if client.channels.pop(handle, channel):
      channel.finish(event.status)
  of evHeaders:
    client.calls.withValue(handle, call):
      call.headers = event.metadata
  of evMessage:
    client.calls.withValue(handle, call):
      call.messages.addLast(event)
      call.readable.fire()
  of evSendReady:
    client.calls.withValue(handle, call):
      call.writable.fire()
  of evCallEnded:
    var call: CallState
    if client.calls.pop(handle, call):
      call.finish(event.status)

proc drain(client: Client) =
  ## Handles every event that arrived.
  while true:
    var
      events {.noinit.}: array[PollBatch, FfiEvent]
      count: csize_t
    let polled =
      trevrpc_runtime_poll(client.runtime, addr events[0], PollBatch, 0, addr count)
    doAssert polled == resOk, "trevrpc_runtime_poll: " & $polled
    for index in 0 ..< count:
      client.handle(Event(raw: events[index]))
    if count < PollBatch:
      break

proc run(client: Client) {.async: (raises: []).} =
  try:
    while true:
      await client.signal.wait()
      if client.runtime.isNil:
        # The signal came just before `close`, whose cancellation is lost then: this must end by
        # itself, as `close` waits for it.
        break
      client.drain()
  except CancelledError:
    discard
  except AsyncError as error:
    raiseAssert "waiting for TrevRPC's events failed: " & error.msg

{.push stackTrace: off.}
proc wake(context: pointer) {.cdecl.} =
  ## Runs on the library's threads.
  discard cast[ThreadSignalPtr](context).fireSync()
{.pop.}

proc newClient*(threads = 1): Client {.raises: [RpcError].} =
  ## Starts a client with this many network threads.
  doAssert trevrpc_abi_version() == abiVersion, "trevrpc_ffi is not the library of its header"
  let signal = ThreadSignalPtr.new().valueOr:
    raise newRpcError(Internal, "no signal for TrevRPC's events: " & error)
  let runtime = trevrpc_runtime_new(uint32(threads))
  if runtime.isNil:
    discard signal.close()
    raise newRpcError(ResourceExhausted, "the system gave TrevRPC no threads")
  result = Client(runtime: runtime, signal: signal)
  discard trevrpc_runtime_set_wake(runtime, wake, signal)
  result.pump = result.run()

proc close*(client: Client) {.async: (raises: []).} =
  ## Ends every call and channel as cancelled, and stops the client's threads, which it waits for
  ## without the event loop: up to 1.25 seconds, and usually far less.
  let runtime = client.runtime
  if runtime.isNil:
    return
  client.runtime = nil
  await client.pump.cancelAndWait()
  # Nothing calls `wake` after this.
  trevrpc_runtime_free(runtime)
  discard client.signal.close()
  let closed = Status(code: Cancelled, message: "the client was closed")
  for call in client.calls.values:
    call.finish(closed)
  for channel in client.channels.values:
    channel.finish(closed)
  client.calls.clear()
  client.channels.clear()

proc check(res: FfiResult) {.raises: [RpcError].} =
  case res
  of resOk:
    discard
  of resInvalidArgument:
    raise newRpcError(InvalidArgument, "TrevRPC refused an argument")
  of resEnded:
    raise newRpcError(Cancelled, "the channel is closed")
  of resNotConnected:
    raise newRpcError(Unavailable, "the channel is not connected")
  of resWouldBlock, resFinished, resInternal:
    raise newRpcError(Internal, "TrevRPC: " & $res)

proc checkOpen(client: Client) {.raises: [RpcError].} =
  if client.runtime.isNil:
    raise newRpcError(Cancelled, "the client is closed")

proc milliseconds(duration: Duration): uint32 =
  ## Rounded up, since zero means none.
  if duration == ZeroDuration or duration.isInfinite:
    return 0
  let whole = duration.nanoseconds div 1_000_000
  let rounded = if duration.nanoseconds mod 1_000_000 > 0: whole + 1 else: whole
  uint32(clamp(rounded, 1, int64(uint32.high)))

proc view(metadata: Metadata): seq[FfiMetadata] =
  ## Points at `metadata`, which must outlive it.
  result = newSeqOfCap[FfiMetadata](metadata.len)
  for index in 0 ..< metadata.len:
    result.add FfiMetadata(key: metadata[index].key.view, value: metadata[index].value.view)

template first(entries: seq[FfiMetadata]): ptr FfiMetadata =
  if entries.len > 0: unsafeAddr entries[0] else: nil

proc startConnect(
    client: Client, url: string, options: ChannelOptions
): RpcChannel {.raises: [RpcError].} =
  client.checkOpen()
  let metadata = options.metadata.view
  var native = FfiChannelOptions(
    url: url.view,
    server_name: options.serverName.view,
    root_certificates: options.rootCertificates.view,
    connect_timeout_ms: options.connectTimeout.milliseconds,
    quic_only: uint32(options.quicOnly),
    metadata: metadata.first,
    metadata_len: csize_t(metadata.len),
  )
  result = RpcChannel(client: client, changed: newAsyncEvent())
  check trevrpc_channel_connect(client.runtime, addr native, addr result.handle)
  # Its events are only handled once this returned to the event loop.
  client.channels[result.handle] = result

proc connect*(
    client: Client, url: string, options = ChannelOptions()
): Future[RpcChannel] {.async: (raises: [CancelledError, RpcError]).} =
  ## Connects to `https://host:port`.
  let channel = client.startConnect(url, options)
  try:
    while not channel.connected and channel.ended.isNone:
      channel.changed.clear()
      await channel.changed.wait()
  except CancelledError as error:
    if not client.runtime.isNil:
      discard trevrpc_channel_close(client.runtime, channel.handle)
    raise error
  if channel.ended.isSome:
    raise newRpcError(channel.ended.get)
  channel

proc close*(channel: RpcChannel) {.async: (raises: [CancelledError]).} =
  ## Closes the channel, whose calls fail, and waits until it is.
  if not channel.client.runtime.isNil:
    discard trevrpc_channel_close(channel.client.runtime, channel.handle)
  while channel.ended.isNone:
    channel.changed.clear()
    await channel.changed.wait()

proc startCall(
    channel: RpcChannel, path: string, options: CallOptions, request: Option[seq[byte]]
): CallState {.raises: [RpcError].} =
  ## A unary call with a request, otherwise a bidirectional one.
  let client = channel.client
  client.checkOpen()
  let metadata = options.metadata.view
  var native = FfiCallOptions(
    `method`: path.view,
    request_delivery: uint32(options.requestDelivery.ord),
    response_delivery: uint32(options.responseDelivery.ord),
    timeout_ms: options.timeout.milliseconds,
    metadata: metadata.first,
    metadata_len: csize_t(metadata.len),
  )
  result = CallState(client: client, readable: newAsyncEvent(), writable: newAsyncEvent())
  if request.isSome:
    check trevrpc_call_unary(
      client.runtime, channel.handle, addr native, request.get.view, addr result.handle
    )
  else:
    result.sending = newAsyncLock()
    check trevrpc_call_bidi(
      client.runtime, channel.handle, addr native, addr result.handle
    )
  client.calls[result.handle] = result

proc cancel(call: CallState) =
  if not call.client.runtime.isNil and call.ended.isNone:
    discard trevrpc_call_cancel(call.client.runtime, call.handle)

proc unary*(
    channel: RpcChannel, path: string, request: seq[byte], options = CallOptions()
): Future[Response] {.async: (raises: [CancelledError, RpcError]).} =
  ## Calls `/package.Service/Method` with an encoded message. Cancelling the future cancels the
  ## call.
  let call = channel.startCall(path, options, some(request))
  try:
    while call.ended.isNone:
      call.readable.clear()
      await call.readable.wait()
  except CancelledError as error:
    call.cancel()
    raise error
  let status = call.ended.get
  if status.code != Ok:
    raise newRpcError(status)
  if call.messages.len == 0:
    raise newRpcError(Internal, "the call succeeded without a response")
  Response(
    body: call.takeMessage,
    headers: call.headers,
    trailers: status.metadata,
  )

proc bidi*(
    channel: RpcChannel, path: string, options = CallOptions()
): BidiCall {.raises: [RpcError].} =
  ## Starts a bidirectional-streaming call. `receive` until its end, or `cancel` it.
  BidiCall(channel.startCall(path, options, none(seq[byte])))

proc trySend*(call: BidiCall, message: openArray[byte]): SendResult =
  ## Sends an encoded message if the call has room now.
  let state = CallState(call)
  if state.client.runtime.isNil:
    return Ended
  let sent = trevrpc_call_send(state.client.runtime, state.handle, message.view, nil)
  case sent
  of resOk:
    Sent
  of resWouldBlock:
    Full
  of resEnded, resFinished:
    Ended
  of resInvalidArgument, resNotConnected, resInternal:
    raiseAssert "trevrpc_call_send: " & $sent

proc sendWaiting(
    call: BidiCall, message: seq[byte]
): Future[bool] {.async: (raises: [CancelledError]).} =
  let state = CallState(call)
  await state.sending.acquire()
  defer:
    state.sending.release2()
  while true:
    state.writable.clear()
    case call.trySend(message)
    of Sent:
      return true
    of Ended:
      return false
    of Full:
      await state.writable.wait()

proc send*(
    call: BidiCall, message: seq[byte]
): Future[bool] {.async: (raises: [CancelledError], raw: true).} =
  ## Sends an encoded message once the call has room, in the order of the sends. Returns false when
  ## the call takes no more messages; `receive` then says why. Cancelled, it did not send it.
  if not CallState(call).sending.locked:
    let sent = call.trySend(message)
    if sent != Full:
      let done = Future[bool].Raising([CancelledError]).init("trevrpc.send")
      done.complete(sent == Sent)
      return done
  call.sendWaiting(message)

proc finish*(call: BidiCall) =
  ## Ends the requests, after the messages that were sent. Sends that still wait return false.
  let state = CallState(call)
  if not state.client.runtime.isNil:
    discard trevrpc_call_finish(state.client.runtime, state.handle)
  # One that waits for room hears of none any more.
  state.writable.fire()

proc receive*(
    call: BidiCall
): Future[Option[seq[byte]]] {.async: (raises: [CancelledError, RpcError]).} =
  ## The next encoded message, or none after the last one of a call that succeeded. Cancelled, it
  ## loses no message.
  let state = CallState(call)
  while state.messages.len == 0:
    if state.ended.isSome:
      if state.ended.get.code != Ok:
        raise newRpcError(state.ended.get)
      return none(seq[byte])
    state.readable.clear()
    await state.readable.wait()
  some(state.takeMessage)

proc cancel*(call: BidiCall) =
  ## Cancels the call unless it ended. Messages that already arrived can still be received.
  CallState(call).cancel()

proc headers*(call: BidiCall): Metadata =
  ## The response headers, which are there once a message is received.
  CallState(call).headers

proc trailers*(call: BidiCall): Metadata =
  ## The trailing metadata, which is there once the call ended.
  let ended = CallState(call).ended
  if ended.isSome: ended.get.metadata else: @[]

proc waiting*(call: BidiCall): int =
  ## How many messages arrived that nobody received yet.
  CallState(call).messages.len
