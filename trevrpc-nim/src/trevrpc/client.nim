## The client: channels and calls of encoded messages.
##
## A `Client` belongs to the thread that made it, whose chronos event loop it wakes. The library's
## threads never run Nim code but `wake`, which touches no garbage-collected memory.

import std/[exitprocs, locks, options, tables]
import chronos, chronos/threadsync
import ./ffi, ./options, ./status

export options, status

{.push raises: [], gcsafe.}

const PollBatch = 64

type
  Event = object ## An event of the library, which it frees once this is gone.
    raw: FfiEvent

  Batch = object ## Response messages of the library, which it frees once this is gone.
    raw: FfiMessages
    next: csize_t ## The next one to hand out.

  Client* = ref object ## Connects channels.
    queue: ptr FfiQueue ## Nil once closed.
    signal: ThreadSignalPtr
    channels: Table[uint64, RpcChannel]
    calls: Table[uint64, CallState]
    events: Future[void].Raising([])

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
    ended: Option[Status]
    response: seq[byte] ## Of a unary call.
    headers: Metadata
    changed: AsyncEvent ## Fires for messages and for the end.
    writable: AsyncEvent ## Fires for room and for the end.
    batch: Batch ## The messages that were taken, but not received yet.
    readable: bool ## Whether the library has more to take.
    sending: AsyncLock ## Held by a send that waits for room, so that later ones stay behind it.

  StreamingCall* = distinct CallState
    ## A client-, server- or bidirectional-streaming call. `receive` until its end, or `cancel` it.

  Response* = object ## What a unary call returned.
    body*: seq[byte]
    headers*, trailers*: Metadata

  TimedMessage* = object
    ## A response message, and when it arrived, since the call started. The times are only there if
    ## the call has `messageTiming`.
    body*: seq[byte]
    firstByteAt*, lastByteAt*: Option[Duration]
    wireSize*: int ## The bytes of the message as it was sent.
    laterBytes*: int ## The bytes that had arrived after it by `lastByteAt`.

  ConnectionStats* = object
    ## What the transport knows about a connection, and none for what it does not.
    transport*: Option[Transport] ## None while the channel has no connection.
    smoothedRtt*, minRtt*, latestRtt*, rttVariation*: Option[Duration]
    congestionWindow*: Option[uint64] ## In bytes.
    bytesSent*, packetsSent*, bytesLost*, packetsLost*: Option[uint64]

  SendResult* = enum
    Sent
    Full ## The call has not opened yet, or has no room now.
    Ended ## The call takes no more messages.

proc `=copy`(target: var Event, source: Event) {.error.}
proc `=destroy`(event: Event) =
  trevrpc_event_release(unsafeAddr event.raw)

proc `=copy`(target: var Batch, source: Batch) {.error.}
proc `=destroy`(batch: Batch) =
  trevrpc_messages_release(unsafeAddr batch.raw)

# The runtime, whose threads carry every client of the process.

var
  runtimeLock: Lock
  runtime {.guard: runtimeLock.}: ptr FfiRuntime

initLock(runtimeLock)

proc freeRuntime() {.noconv.} =
  ## Tells the servers of channels that were closed so before the process exits.
  withLock runtimeLock:
    trevrpc_runtime_free(runtime)
    runtime = nil

proc newQueue(): ptr FfiQueue {.raises: [RpcError].} =
  withLock runtimeLock:
    if runtime.isNil:
      doAssert trevrpc_abi_version() == abiVersion,
        "trevrpc_ffi is not the library of its header"
      runtime = trevrpc_runtime_new(0)
      if runtime.isNil:
        raise newRpcError(ResourceExhausted, "the system gave TrevRPC no threads")
      {.cast(gcsafe).}:
        addExitProc(freeRuntime)
    result = trevrpc_queue_new(runtime)

# Events.

proc entries(items: ptr UncheckedArray[FfiMetadata], len: csize_t): Metadata =
  for index in 0 ..< int(len):
    result.add (items[index].key.copyText, items[index].value.copy)

proc status(event: Event): Status =
  result = Status(
    code: event.raw.code.toStatusCode,
    message: event.raw.text.copyText,
    metadata: entries(event.raw.trailers, event.raw.trailers_len),
  )
  for index in 0 ..< int(event.raw.details_len):
    let detail = event.raw.details[index]
    result.details.add StatusDetail(
      typeName: detail.key.copyText, value: detail.value.copy
    )

proc finish(channel: RpcChannel, status: Status) =
  channel.connected = false
  channel.ended = some(status)
  channel.changed.fire()

proc finish(call: CallState, status: Status) =
  call.ended = some(status)
  call.changed.fire()
  call.writable.fire()

proc handle(client: Client, event: Event) =
  let handle = event.raw.handle
  case event.raw.kind
  of evChannelConnected, evChannelDisconnected:
    client.channels.withValue(handle, channel):
      channel.connected = event.raw.kind == evChannelConnected
      channel.changed.fire()
  of evChannelClosed:
    var channel: RpcChannel
    if client.channels.pop(handle, channel):
      channel.finish(event.status)
  of evHeaders:
    client.calls.withValue(handle, call):
      call.headers = entries(event.raw.headers, event.raw.headers_len)
      call.changed.fire()
  of evReadable:
    client.calls.withValue(handle, call):
      call.readable = true
      call.changed.fire()
  of evSendReady:
    client.calls.withValue(handle, call):
      call.writable.fire()
  of evCallEnded:
    var call: CallState
    if client.calls.pop(handle, call):
      if event.raw.code == 0 and call.sending.isNil:
        # A unary call has its response here.
        call.response = event.raw.message.copy
        call.headers = entries(event.raw.headers, event.raw.headers_len)
      call.finish(event.status)

proc drain(client: Client) =
  ## Handles every event that arrived.
  while true:
    var
      events {.noinit.}: array[PollBatch, FfiEvent]
      count: csize_t
    let polled = trevrpc_queue_poll(client.queue, addr events[0], PollBatch, 0, addr count)
    doAssert polled == resOk, "trevrpc_queue_poll: " & $polled
    for index in 0 ..< int(count):
      client.handle(Event(raw: events[index]))
    if count < PollBatch:
      break

proc run(client: Client) {.async: (raises: []).} =
  try:
    while true:
      await client.signal.wait()
      if client.queue.isNil:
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

proc newClient*(): Client {.raises: [RpcError].} =
  ## A client for this thread. The clients of a process share the library's threads, of which there is
  ## one, unless the environment variable `TREVRPC_WORKER_THREADS` says otherwise.
  let queue = newQueue()
  let signal = ThreadSignalPtr.new().valueOr:
    trevrpc_queue_free(queue)
    raise newRpcError(Internal, "no signal for TrevRPC's events: " & error)
  result = Client(queue: queue, signal: signal)
  discard trevrpc_queue_set_wake(queue, wake, signal)
  result.events = result.run()

proc close*(client: Client) {.async: (raises: []).} =
  ## Ends every call and channel as cancelled.
  let queue = client.queue
  if queue.isNil:
    return
  client.queue = nil
  await client.events.cancelAndWait()
  # Nothing calls `wake` after this.
  trevrpc_queue_free(queue)
  discard client.signal.close()
  let closed = Status(code: Cancelled, message: "the client was closed")
  for call in client.calls.values:
    call.finish(closed)
  for channel in client.channels.values:
    channel.finish(closed)
  client.calls.clear()
  client.channels.clear()

proc toCount(value: uint64): Option[uint64] =
  if value == unknown: none(uint64) else: some(value)

proc toDuration(nanos: uint64): Option[Duration] =
  if nanos == unknown: none(Duration) else: some(nanoseconds(int64(nanos)))

# Channels.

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
  if client.queue.isNil:
    raise newRpcError(Cancelled, "the client is closed")

proc startConnect(
    client: Client, url: string, options: ChannelOptions
): RpcChannel {.raises: [RpcError].} =
  client.checkOpen()
  let metadata = options.metadata.view
  var
    names = newSeqOfCap[seq[FfiBytes]](options.dictionaries.len)
    dictionaries = newSeqOfCap[FfiDictionary](options.dictionaries.len)
  for index in 0 ..< options.dictionaries.len:
    names.add newSeqOfCap[FfiBytes](options.dictionaries[index].messages.len)
    for name in 0 ..< options.dictionaries[index].messages.len:
      names[index].add options.dictionaries[index].messages[name].view
    dictionaries.add FfiDictionary(
      data: options.dictionaries[index].data.view,
      messages: names[index].first,
      messages_len: csize_t(names[index].len),
    )
  var native = FfiChannelOptions(
    url: url.view,
    server_name: options.serverName.view,
    root_certificates: options.rootCertificates.view,
    only_root_certificates: uint32(options.onlyRootCertificates),
    transport: uint32(options.transport.ord),
    tcp_host: options.tcpHost.view,
    tcp_port: options.tcpPort,
    connect_timeout_ms: options.connectTimeout.timeoutMs,
    idle_timeout_ms: options.idleTimeout.timeoutMs,
    tcp_user_timeout_ms: options.tcpUserTimeout.timeoutMs,
    fallback_delay_ms: options.fallbackDelay.timeoutMs,
    reprobe_interval_ms: options.reprobeInterval.timeoutMs,
    congestion_control: uint32(options.congestionControl.ord),
    min_quic_connections: options.minQuicConnections,
    max_quic_connections: options.maxQuicConnections,
    max_message_size: csize_t(options.maxMessageSize),
    compression_level: options.compressionLevel,
    no_field_compression: uint32(options.noFieldCompression),
    dictionaries: dictionaries.first,
    dictionaries_len: csize_t(dictionaries.len),
    stream_compression_memory: csize_t(options.streamCompressionMemory),
    early_data: uint32(options.earlyData),
    metadata: metadata.first,
    metadata_len: csize_t(metadata.len),
  )
  result = RpcChannel(client: client, changed: newAsyncEvent())
  check trevrpc_channel_connect(client.queue, addr native, addr result.handle)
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
    if not client.queue.isNil:
      discard trevrpc_channel_close(client.queue, channel.handle)
    raise error
  if channel.ended.isSome:
    raise newRpcError(channel.ended.get)
  channel

proc close*(channel: RpcChannel) {.async: (raises: [CancelledError]).} =
  ## Closes the channel, whose calls end as cancelled, and waits until it is.
  if not channel.client.queue.isNil:
    discard trevrpc_channel_close(channel.client.queue, channel.handle)
  while channel.ended.isNone:
    channel.changed.clear()
    await channel.changed.wait()

proc isConnected*(channel: RpcChannel): bool =
  ## Whether the channel has a connection now. Without one, a call has it try to connect at once, and
  ## fails if that attempt does.
  channel.connected

proc setMetadata*(channel: RpcChannel, metadata: Metadata) {.raises: [RpcError].} =
  ## Replaces the metadata that joins every call, for the calls that start from now on.
  channel.client.checkOpen()
  let entries = metadata.view
  check trevrpc_channel_set_metadata(
    channel.client.queue, channel.handle, entries.first, csize_t(entries.len)
  )

proc stats*(channel: RpcChannel): ConnectionStats {.raises: [RpcError].} =
  ## What the transport knows about the channel's connection now.
  channel.client.checkOpen()
  var stats: FfiStats
  check trevrpc_channel_stats(channel.client.queue, channel.handle, addr stats)
  ConnectionStats(
    transport:
      if stats.transport == 0: none(Transport) else: some(Transport(stats.transport)),
    smoothedRtt: stats.smoothed_rtt.toDuration,
    minRtt: stats.min_rtt.toDuration,
    latestRtt: stats.latest_rtt.toDuration,
    rttVariation: stats.rtt_variation.toDuration,
    congestionWindow: stats.congestion_window.toCount,
    bytesSent: stats.bytes_sent.toCount,
    packetsSent: stats.packets_sent.toCount,
    bytesLost: stats.bytes_lost.toCount,
    packetsLost: stats.packets_lost.toCount,
  )

# Calls.

proc start(
    channel: RpcChannel,
    rpcMethod: RpcMethod,
    request: openArray[byte],
    options: CallOptions,
): CallState {.raises: [RpcError].} =
  let client = channel.client
  client.checkOpen()
  let metadata = options.metadata.view
  var native = FfiCallOptions(
    timeout_ms: options.timeout.timeoutMs,
    priority_updates: uint32(options.priorityUpdates),
    message_timing: uint32(options.messageTiming),
    metadata: metadata.first,
    metadata_len: csize_t(metadata.len),
  )
  if options.priority.isSome:
    native.has_priority = 1
    native.urgency = options.priority.get.urgency
    native.incremental = uint32(options.priority.get.incremental)
  result = CallState(client: client, changed: newAsyncEvent(), writable: newAsyncEvent())
  if rpcMethod.kind != Unary:
    result.sending = newAsyncLock()
  check trevrpc_call_start(
    client.queue, channel.handle, rpcMethod.raw, request.view, addr native,
    addr result.handle,
  )
  client.calls[result.handle] = result

proc cancel(call: CallState) =
  if not call.client.queue.isNil:
    discard trevrpc_call_cancel(call.client.queue, call.handle)

proc unary*(
    channel: RpcChannel, rpcMethod: RpcMethod, request: seq[byte], options = CallOptions()
): Future[Response] {.async: (raises: [CancelledError, RpcError]).} =
  ## Makes a unary call with an encoded message. Cancelling the future cancels the call.
  doAssert rpcMethod.kind == Unary, "not a unary method"
  let call = channel.start(rpcMethod, request, options)
  try:
    while call.ended.isNone:
      call.changed.clear()
      await call.changed.wait()
  except CancelledError as error:
    call.cancel()
    raise error
  if call.ended.get.code != Ok:
    raise newRpcError(call.ended.get)
  Response(
    body: move(call.response),
    headers: move(call.headers),
    trailers: move(call.ended.get.metadata),
  )

proc stream*(
    channel: RpcChannel,
    rpcMethod: RpcMethod,
    request: openArray[byte] = [],
    options = CallOptions(),
): StreamingCall {.raises: [RpcError].} =
  ## Starts a streaming call. `request` is the encoded message of a server-streaming one.
  doAssert rpcMethod.kind != Unary, "not a streaming method"
  StreamingCall(channel.start(rpcMethod, request, options))

proc trySend*(
    call: StreamingCall, message: openArray[byte], options = MessageOptions()
): SendResult =
  ## Sends an encoded message if the call has room now.
  let state = CallState(call)
  if state.client.queue.isNil:
    return Ended
  var native = FfiMessageOptions(group: options.group, layer: options.layer)
  if options.urgency.isSome:
    native.has_urgency = 1
    native.urgency = options.urgency.get
  let sent =
    trevrpc_call_send(state.client.queue, state.handle, message.view, addr native)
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
    call: StreamingCall, message: seq[byte], options: MessageOptions
): Future[bool] {.async: (raises: [CancelledError]).} =
  let state = CallState(call)
  await state.sending.acquire()
  defer:
    state.sending.release2()
  while true:
    state.writable.clear()
    case call.trySend(message, options)
    of Sent:
      return true
    of Ended:
      return false
    of Full:
      await state.writable.wait()

proc send*(
    call: StreamingCall, message: seq[byte], options = MessageOptions()
): Future[bool] {.async: (raises: [CancelledError], raw: true).} =
  ## Sends an encoded message once the call has room, in the order of the sends. Returns false when
  ## the call takes no more messages; `receive` then says why. Cancelled, it did not send it.
  if not CallState(call).sending.locked:
    let sent = call.trySend(message, options)
    if sent != Full:
      let done = Future[bool].Raising([CancelledError]).init("trevrpc.send")
      done.complete(sent == Sent)
      return done
  call.sendWaiting(message, options)

proc finish*(call: StreamingCall) =
  ## Ends the requests, after the messages that were sent. Sends that still wait return false.
  let state = CallState(call)
  if not state.client.queue.isNil:
    discard trevrpc_call_finish(state.client.queue, state.handle)
  # One that waits for room hears of none any more.
  state.writable.fire()

proc supersede*(call: StreamingCall, beforeGroup = 0'u64, fromLayer = 0'u8) =
  ## Abandons the messages that are not fully sent yet and that newer ones replace: those of the
  ## groups below `beforeGroup`, and those of `fromLayer` and above, or all without either. Call it
  ## before sending the newer one.
  let state = CallState(call)
  if not state.client.queue.isNil:
    discard
      trevrpc_call_supersede(state.client.queue, state.handle, beforeGroup, fromLayer)

proc setPriority*(call: StreamingCall, priority: Priority) =
  ## Changes the priority of a call that has `priorityUpdates`.
  let state = CallState(call)
  if not state.client.queue.isNil:
    discard trevrpc_call_set_priority(
      state.client.queue, state.handle, priority.urgency, uint32(priority.incremental)
    )

proc take(call: CallState): bool =
  ## Makes `batch.next` the next message, if there is one now.
  while call.batch.next >= call.batch.raw.len:
    if not call.readable or call.client.queue.isNil:
      return false
    call.readable = false
    call.batch = Batch()
    # It may have ended since, which its last event says.
    discard
      trevrpc_call_receive(call.client.queue, call.handle, addr call.batch.raw)
  true

proc arrived(
    call: CallState
): Future[bool] {.async: (raises: [CancelledError, RpcError]).} =
  ## Waits until `take` has a message. False after the last one of a call that succeeded.
  while not call.take():
    if call.ended.isSome:
      if call.ended.get.code != Ok:
        raise newRpcError(call.ended.get)
      return false
    call.changed.clear()
    await call.changed.wait()
  true

proc next(call: CallState): FfiMessage =
  ## The message that `take` found. Its body is there until the next `take`.
  result = call.batch.raw.items[call.batch.next]
  inc call.batch.next

proc receive*(
    call: StreamingCall
): Future[Option[seq[byte]]] {.async: (raises: [CancelledError, RpcError]).} =
  ## The next encoded message, or none after the last one of a call that succeeded. A
  ## client-streaming call has one. Cancelled, it loses no message.
  let state = CallState(call)
  # Another `receive` may take the message first that this one was woken for.
  while not state.take():
    if not await state.arrived():
      return none(seq[byte])
  some(state.next.body.copy)

proc receiveTimed*(
    call: StreamingCall
): Future[Option[TimedMessage]] {.async: (raises: [CancelledError, RpcError]).} =
  ## As `receive`, with when the message arrived, for a call that has `messageTiming`.
  let state = CallState(call)
  while not state.take():
    if not await state.arrived():
      return none(TimedMessage)
  let message = state.next
  some(
    TimedMessage(
      body: message.body.copy,
      firstByteAt: message.first_byte_at.toDuration,
      lastByteAt: message.last_byte_at.toDuration,
      wireSize: int(message.wire_size),
      laterBytes: int(message.later_bytes),
    )
  )

proc cancel*(call: StreamingCall) =
  ## Cancels the call unless it ended.
  CallState(call).cancel()

proc headers*(call: StreamingCall): Metadata =
  ## The response headers, which are there once a message is received.
  CallState(call).headers

proc trailers*(call: StreamingCall): Metadata =
  ## The trailing metadata, which is there once the call ended.
  let ended = CallState(call).ended
  if ended.isSome: ended.get.metadata else: @[]
