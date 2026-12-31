## The client: channels and calls of encoded messages.
##
## A `Client` belongs to the thread that made it, whose chronos event loop handles its events.

import std/[options, tables]
import chronos
import ./calls, ./events, ./ffi, ./options, ./sessions, ./status

{.push raises: [], gcsafe.}

type
  Client* = ref object of CallQueue ## Connects channels.
    channels: Table[uint64, RpcChannel]

  RpcChannel* = ref object
    ## A connection to a server, which reconnects by itself. Not just `Channel`, which is in Nim's
    ## `system` module already.
    client: Client
    handle: uint64
    current: ChannelState
    ended: Option[Status]
    changed: AsyncEvent
    validatesRequests*: bool ## Private.

  ChannelState* = object ## Whether a channel has a connection.
    connected*: bool
    generation*: uint64
      ## Counts its connections: 1 for the first, and more whenever it has another. So two states also
      ## differ if a connection was lost and replaced between them.

  Wire* = object ## What the open QUIC connections of a channel carried.
    bytesSent*, bytesReceived*: uint64 ## Of the payloads of UDP packets.
    datagramsReceived*: uint64
      ## The datagrams of QUIC, each of which has one message of an unreliable stream.

  UnaryCall* = ref object of Call ## Private.
    response: Response

  StreamingCall* = ref object of Call
    ## A client-, server- or bidirectional-streaming call. `receive` until its end, or `cancel` it.
    headers*: Metadata
      ## The response headers, which are there once a message is received, or `receiveHeaders` returned.

  Response* = object ## What a unary call returned.
    body*: seq[byte]
    headers*, trailers*: Metadata

# Events.

proc finish(channel: RpcChannel, status: Status) =
  channel.current.connected = false
  channel.ended = some(status)
  channel.changed.fire()

proc handle(queue: EventQueue, event: Event) =
  let
    client = Client(queue)
    handle = event.raw.handle
  case event.raw.kind
  of evChannelConnected, evChannelDisconnected:
    client.channels.withValue(handle, channel):
      channel.current.connected = event.raw.kind == evChannelConnected
      if channel.current.connected:
        inc channel.current.generation
      channel.changed.fire()
  of evChannelSession:
    client.channels.withValue(handle, channel):
      channel.changed.fire()
  of evChannelClosed:
    var channel: RpcChannel
    if client.channels.pop(handle, channel):
      channel.finish(event.status)
  of evHeaders:
    client.calls.withValue(handle, call):
      StreamingCall(call[]).headers = event.headers
      call.changed.fire()
  of evCallEnded:
    var call: Call
    if client.calls.pop(handle, call):
      if call of UnaryCall:
        UnaryCall(call).response =
          Response(body: event.raw.message.copy, headers: event.headers)
      call.over(event.status)
  else:
    client.handleCall(event)

proc newClient*(): Client {.raises: [RpcError].} =
  ## A client for this thread. The clients and servers of a process share the library's threads, of
  ## which there are two, unless the environment variable `TREVRPC_WORKER_THREADS` says otherwise.
  result = Client()
  result.open(handle)

proc close*(client: Client) {.async: (raises: []).} =
  ## Ends every call and channel as cancelled.
  if client.raw.isNil:
    return
  await client.closeQueue()
  let closed = Status(code: Cancelled, message: "the client was closed")
  client.overAll(closed)
  for channel in client.channels.values:
    channel.finish(closed)
  client.channels.clear()

# Channels.

const ChannelClosed = "the channel is closed"

proc checkOpen(client: Client) {.raises: [RpcError].} =
  if client.raw.isNil:
    raise newRpcError(Cancelled, "the client is closed")

proc startConnect(
    client: Client, url: string, options: ChannelOptions
): RpcChannel {.raises: [RpcError].} =
  client.checkOpen()
  let
    metadata = options.metadata.view
    views = options.dictionaries.view
  var native = FfiChannelOptions(
    url: url.view,
    server_name: options.serverName.view,
    root_certificates: options.rootCertificates.view,
    only_root_certificates: uint32(options.onlyRootCertificates),
    certificate: options.certificate.view,
    private_key: options.privateKey.view,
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
    multipath: uint32(options.multipath),
    max_message_size: csize_t(options.maxMessageSize),
    compression_level: options.compressionLevel,
    no_field_compression: uint32(options.noFieldCompression),
    dictionaries: views.dictionaries.first,
    dictionaries_len: csize_t(views.dictionaries.len),
    stream_compression_memory: csize_t(options.streamCompressionMemory),
    early_data: uint32(options.earlyData),
    session: options.session.raw,
    metadata: metadata.first,
    metadata_len: csize_t(metadata.len),
  )
  result = RpcChannel(
    client: client,
    changed: newAsyncEvent(),
    validatesRequests: options.validateRequests,
  )
  trevrpc_channel_connect(client.raw, addr native, addr result.handle).check(
    ChannelClosed
  )
  # Its events are only handled once this returned to the event loop.
  client.channels[result.handle] = result

proc change(
    channel: RpcChannel
): Future[void] {.async: (raises: [CancelledError], raw: true).} =
  ## Waits for the next event of the channel. Several may wait at once, each for something else, so
  ## that they have to check whether it happened, and wait again if not.
  channel.changed.clear()
  channel.changed.wait()

proc connect*(
    client: Client, url: string, options = ChannelOptions()
): Future[RpcChannel] {.async: (raises: [CancelledError, RpcError]).} =
  ## Connects to `https://host:port`.
  let channel = client.startConnect(url, options)
  try:
    while not channel.current.connected and channel.ended.isNone:
      await channel.change()
  except CancelledError as error:
    if not client.raw.isNil:
      discard trevrpc_channel_close(client.raw, channel.handle)
    raise error
  if channel.ended.isSome:
    raise newRpcError(channel.ended.get)
  channel

proc close*(channel: RpcChannel) {.async: (raises: [CancelledError]).} =
  ## Closes the channel, whose calls end as cancelled, and waits until it is.
  if not channel.client.raw.isNil:
    discard trevrpc_channel_close(channel.client.raw, channel.handle)
  while channel.ended.isNone:
    await channel.change()

proc isConnected*(channel: RpcChannel): bool =
  ## Whether the channel has a connection now. Without one, a call has it try to connect at once, and
  ## fails if that attempt does.
  channel.current.connected

proc state*(channel: RpcChannel): ChannelState =
  ## The latest state, which `nextState` waits for a change of.
  channel.current

proc nextState*(
    channel: RpcChannel, last: ChannelState
): Future[ChannelState] {.async: (raises: [CancelledError, RpcError]).} =
  ## Waits until the state is another than `last`, and returns the latest, at once if it changed
  ## before. Fails as `Cancelled` once the channel is closed.
  while true:
    if channel.ended.isSome:
      raise newRpcError(Cancelled, ChannelClosed)
    if channel.current != last:
      return channel.current
    await channel.change()

proc waitUntilConnected*(
    channel: RpcChannel
) {.async: (raises: [CancelledError, RpcError]).} =
  ## Waits until the channel has a connection, which it may have already. It reconnects by itself,
  ## with growing pauses, and this does not make it try sooner. Fails as `Cancelled` once the
  ## channel is closed.
  var state = channel.state
  while not state.connected:
    state = await channel.nextState(state)

proc setMetadata*(channel: RpcChannel, metadata: Metadata) {.raises: [RpcError].} =
  ## Replaces the metadata that joins every call, for the calls that start from now on.
  channel.client.checkOpen()
  let entries = metadata.view
  trevrpc_channel_set_metadata(
    channel.client.raw, channel.handle, entries.first, csize_t(entries.len)
  )
    .check(ChannelClosed)

proc setBackupAddresses*(
    channel: RpcChannel, addresses: seq[string]
) {.raises: [RpcError].} =
  ## Replaces the local IP addresses, two at most, that each QUIC connection of a channel with
  ## `multipath` keeps a backup path from, such as that of a second network interface. None closes the
  ## backup paths. The channel keeps the addresses when it reconnects, and one may be named before an
  ## interface has it.
  ##
  ## Fails as `InvalidArgument`, which leaves the addresses as they were, if there are too many, one is
  ## not an address that an interface can have, or the channel was connected without `multipath`.
  channel.client.checkOpen()
  let views = addresses.views
  trevrpc_channel_set_backup_addresses(
    channel.client.raw, channel.handle, views.first, csize_t(views.len)
  )
    .check(ChannelClosed)

proc stats*(channel: RpcChannel): ConnectionStats {.raises: [RpcError].} =
  ## What the transport knows about the channel's connection now.
  channel.client.checkOpen()
  var stats: FfiStats
  trevrpc_channel_stats(channel.client.raw, channel.handle, addr stats).check(
    ChannelClosed
  )
  stats.toStats

proc wire*(channel: RpcChannel): Wire {.raises: [RpcError].} =
  ## What the channel's open QUIC connections carried so far, which is nothing over TCP.
  channel.client.checkOpen()
  var wire: FfiWire
  trevrpc_channel_wire(channel.client.raw, channel.handle, addr wire).check(
    ChannelClosed
  )
  Wire(
    bytesSent: wire.bytes_sent,
    bytesReceived: wire.bytes_received,
    datagramsReceived: wire.datagrams_received,
  )

proc session*(
    channel: RpcChannel
): Future[Session] {.async: (raises: [CancelledError, RpcError]).} =
  ## The TLS session that the channel would resume next, for another channel to resume it instead. The
  ## server sends one soon after a connection is up, which this waits for. Over TCP there is none, so
  ## that it waits until the channel closes.
  while true:
    channel.client.checkOpen()
    var raw: ptr FfiSession
    let found = trevrpc_channel_session(channel.client.raw, channel.handle, addr raw)
    if found != resWouldBlock:
      found.check(ChannelClosed)
      return newSession(raw)
    await channel.change()

# Calls.

proc start(
    channel: RpcChannel,
    call: Call,
    rpcMethod: RpcMethod,
    request: openArray[byte],
    options: CallOptions,
) {.raises: [RpcError].} =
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
  let priority = if options.priority.isSome: options.priority else: rpcMethod.priority
  if priority.isSome:
    native.has_priority = 1
    native.urgency = priority.get.urgency.urgencyOf
    native.incremental = uint32(priority.get.incremental)
  call.init(client)
  trevrpc_call_start(
    client.raw,
    channel.handle,
    rpcMethod.raw,
    request.view,
    addr native,
    addr call.handle,
  )
    .check(ChannelClosed)
  client.calls[call.handle] = call

proc cancelCall(call: Call) =
  if call.isOpen:
    discard trevrpc_call_cancel(call.queue.raw, call.handle)

proc startUnary*(
    channel: RpcChannel,
    rpcMethod: RpcMethod,
    request: openArray[byte],
    options: CallOptions,
): UnaryCall {.raises: [RpcError].} =
  doAssert rpcMethod.kind == Unary, "not a unary method"
  result = UnaryCall()
  channel.start(result, rpcMethod, request, options)

proc answer*(
    call: UnaryCall
): Future[Response] {.async: (raises: [CancelledError, RpcError]).} =
  ## Waits for the response. Cancelling the future cancels the call.
  try:
    while call.ended.isNone:
      call.changed.clear()
      await call.changed.wait()
  except CancelledError as error:
    call.cancelCall()
    raise error
  if call.ended.get.code != Ok:
    raise newRpcError(call.ended.get)
  result = move(call.response)
  result.trailers = move(call.ended.get.metadata)

proc unary*(
    channel: RpcChannel,
    rpcMethod: RpcMethod,
    request: seq[byte],
    options = CallOptions(),
): Future[Response] {.async: (raises: [CancelledError, RpcError], raw: true).} =
  ## Makes a unary call with an encoded message. Cancelling the future cancels the call.
  try:
    channel.startUnary(rpcMethod, request, options).answer
  except RpcError as error:
    failed[Response](error)

proc stream*(
    channel: RpcChannel,
    rpcMethod: RpcMethod,
    request: openArray[byte] = [],
    options = CallOptions(),
): StreamingCall {.raises: [RpcError].} =
  ## Starts a streaming call. `request` is the encoded message of a server-streaming one.
  doAssert rpcMethod.kind != Unary, "not a streaming method"
  result = StreamingCall()
  channel.start(result, rpcMethod, request, options)

proc receiveHeaders*(
    call: StreamingCall
): Future[Metadata] {.async: (raises: [CancelledError]).} =
  ## Waits for the response headers, which a server may send long before the first message. Empty once
  ## it is known that there are none, as a message arrived or the call ended.
  while call.headers.len == 0 and call.finished.isNone:
    # Another `receive` may have taken the message already.
    if call.begun or call.take():
      break
    call.changed.clear()
    await call.changed.wait()
  call.headers

proc finish*(call: StreamingCall) =
  ## Ends the requests, after the messages that were sent. Sends that still wait return false.
  if call.isOpen:
    discard trevrpc_call_finish(call.queue.raw, call.handle)
  call.lastSent()

proc cancel*(call: StreamingCall) =
  ## Cancels the call unless it ended.
  call.cancelCall()

proc trailers*(call: StreamingCall): Metadata =
  ## The trailing metadata, which is there once the call ended.
  if call.ended.isSome:
    call.ended.get.metadata
  else:
    @[]
