## The server, whose handlers run on the event loop of the thread that made it.

import std/[options, tables]
import chronos
import ./calls, ./certificates, ./events, ./ffi, ./http, ./options, ./status

{.push raises: [], gcsafe.}

type
  ServerCall* = ref object of Call
    ## A call as its handler has it. `receive` the requests that a client- or bidirectional-streaming
    ## one has, and `send` the responses that a server- or bidirectional-streaming one has.
    request*: seq[byte]
      ## The encoded request message of a unary or server-streaming call.
    metadata*: Metadata ## What the client sent with the call.
    rpcMethod*: RpcMethod ## The method that it is a call of.
    trailers: Metadata
    values: seq[RootRef] ## A `Value` of each type.
    finishes: seq[CallFinish]
    handled: bool ## Whether its handler is done.

  AuthorizationRequest* = ref object
    ## A call as its authorizers have it, before the server looks up its method.
    path*: string
      ## Of the method, as in `/package.Service/Method`. The server may not have it.
    kind*: MethodKind ## That the client called it as.
    metadata*: Metadata ## What the client sent with the call.
    server: Server
    handle: uint64
    values: seq[RootRef] ## As those of the `ServerCall`, which gets them.
    over: bool ## Whether the call ended, was refused or has its handler.

  Value[T] = ref object of RootObj
    value: T

  CallFinish* = proc(status: Status) {.gcsafe, raises: [].}
    ## Hears how a call ended, once it is over and its handler is done. An interceptor returns it.

  CallInfo* = object ## What is known of a call.
    transport*: Transport
    peer*: Option[TransportAddress]
    earlyData*: bool
      ## Whether somebody on the path may have repeated the call, as it came before the connection was
      ## up.
    priority*: Option[Priority] ## That the client gave it last.
    timeLeft*: Option[Duration] ## Until its deadline.

  RequestsReceived* = object
    ## How many requests of a call that streams them arrived in which way. One may count more than once.
    datagrams*: uint64
    messageStreams*: uint64 ## On streams of their own.
    streamCompressed*: uint64 ## Compressed against the earlier ones of the call.
    fieldCompressed*: uint64
      ## With field compression, which count as `streamCompressed` too.
    plainCompressed*, dictionaryCompressed*: uint64
      ## Compressed on their own, without a dictionary and with one.

  CallReport* = object
    ## What the server says of a call, once as it starts and once as it finishes, for metrics.
    call*: uint64 ## A number that both have, and those of no other call.
    path*: string
      ## Of the method, as in `/package.Service/Method`, or empty if the call named none.
    registered*: bool
      ## Whether the server has the method. Otherwise the path is whatever the client sent, up to 256
      ## bytes of it: metrics with a label for each would grow without end.
    kind*: Option[MethodKind]
      ## That the client called it as, or none if the request could not be read.
    transport*: Transport
    peer*: Option[TransportAddress]
    requestSize*: int ## The bytes of the request message, of a method that takes one.
    responseSize*: int ## The bytes of all response messages, once the call finished.
    status*: Status
      ## How the call finished, without metadata and details. It may say what the client does not hear.
    elapsed*: Duration ## How long the call took, once it finished.
    unreported*: uint64
      ## How many calls of the server were left out so far, since this thread was too slow for them:
      ## 16384 reports wait at most, besides the ends of calls that run.

  CallReporter* = proc(report: CallReport) {.gcsafe, raises: [].}

  Handler = proc(call: ServerCall): Future[seq[byte]].Raising([CatchableError]) {.
    gcsafe, raises: []
  .}

  Authorizer = proc(
    request: AuthorizationRequest
  ): Future[void].Raising([CatchableError]) {.gcsafe, raises: [].}

  Interceptor = proc(call: ServerCall): Future[CallFinish].Raising([CatchableError]) {.
    gcsafe, raises: []
  .}

  Route = object
    rpcMethod: RpcMethod
    handler: Handler

  HttpHandler = proc(
    request: HttpRequest
  ): Future[Option[HttpResponse]].Raising([CatchableError]) {.gcsafe, raises: [].}

  ErrorHandler* = proc(call: Call, error: ref CatchableError) {.gcsafe, raises: [].}
    ## `call` is a `ServerCall`, or an `HttpRequest` whose handler failed.

  AuthorizerErrorHandler* = proc(
    request: AuthorizationRequest, error: ref CatchableError
  ) {.gcsafe, raises: [].}

  Run = ref object
    ## A server from a start to its end. Whoever waits for something of it keeps this, as the server may
    ## have been started again when they go on.
    listening: bool
    ended: Option[Status]
    changed: AsyncEvent

  Server* = ref object of CallQueue ## Takes calls. Register its handlers before `start`.
    options: ServerOptions
    routes: seq[Route]
    authorizers: seq[Authorizer]
    interceptors: seq[Interceptor]
    httpHandler: HttpHandler ## Nil if the server takes no HTTP requests.
    asked: Table[uint64, AuthorizationRequest]
      ## The calls that are being authorized, or were accepted and have no handler yet.
    running: Table[uint64, Future[void].Raising([])] ## The authorizers and handlers.
    id: uint64
    run: Run ## The last one, or the one that the next start begins.
    stopping: Future[void].Raising([]) ## Nil unless the server is being stopped.
    stops: uint64 ## How often `stop` was called.
    udpPort, tcpPort: uint16
    onError*: ErrorHandler
      ## Hears what a handler or an interceptor raised that was no `RpcError`, and whatever the handler
      ## of HTTP requests raised, of which the client only hears that the handler failed. By default it
      ## goes to the standard error output.
    onAuthorizerError*: AuthorizerErrorHandler ## The same for the authorizers.
    onCallStarted*, onCallFinished*: CallReporter
      ## Hear of every call, also of those that are refused or whose method the server does not have.
      ## Set them before `start`: what nobody hears of is not reported, which saves some time.

const CallOver = "the call is over"

proc newServer*(options: ServerOptions): Server =
  ## A server that listens once it is started, on the event loop of the thread that starts it.
  Server(options: options, run: Run(changed: newAsyncEvent()))

proc validatesRequests*(server: Server): bool =
  ## Private.
  server.options.validateRequests

proc handle*[F](
    server: Server,
    rpcMethod: RpcMethod,
    handler: proc(call: ServerCall): F {.gcsafe, raises: [].},
) =
  ## Has `handler`, an async proc, answer the calls of a method. For a unary or client-streaming one it
  ## returns the encoded response, and for the others nothing. The call fails with the status of an
  ## `RpcError` that it raises, and as `Internal` with anything else. The handler of a call that ends
  ## before is cancelled, unless it first hears of that from `receive`, which raises an `RpcError`, or
  ## from `send`, which returns false.
  doAssert server.raw.isNil, "the server was started already"
  const responds = compiles:
    let response: seq[byte] = waitFor handler(default(ServerCall))
  doAssert responds == (rpcMethod.kind in {Unary, ClientStreaming}),
    "the handler of a unary or client-streaming method returns a response, and others nothing"

  proc respond(
      call: ServerCall
  ): Future[seq[byte]] {.async: (raises: [CatchableError]).} =
    when responds:
      return await handler(call)
    else:
      await handler(call)

  server.routes.add Route(rpcMethod: rpcMethod, handler: respond)

proc addAuthorizer*[F](
    server: Server,
    authorizer: proc(request: AuthorizationRequest): F {.gcsafe, raises: [].},
) =
  ## Has `authorizer`, an async proc, decide on every call before the server looks up its method, so
  ## that callers it refuses cannot tell which methods there are. It accepts a call by returning, and
  ## refuses it by raising, as a handler fails one. All of them must accept a call, in the order in
  ## which they were added, and none runs after the first that refuses it. What one finds, it passes on
  ## with `setValue`, to later ones, the interceptors and the handler.
  ##
  ## It can wait, and is cancelled when the call ends before. It must have no side effects: a client may
  ## send a call again whose compression the server does not take, which is authorized again.
  doAssert server.raw.isNil, "the server was started already"
  when compiles(
    block:
      let answer = waitFor authorizer(default(AuthorizationRequest))
  ):
    {.error: "an authorizer returns nothing, and raises to refuse a call".}
  else:
    proc authorize(
        request: AuthorizationRequest
    ) {.async: (raises: [CatchableError]).} =
      await authorizer(request)

    server.authorizers.add authorize

proc addInterceptor*[F](
    server: Server, interceptor: proc(call: ServerCall): F {.gcsafe, raises: [].}
) =
  ## Has `interceptor`, an async proc, run before the handler of every call, after those that were
  ## added earlier. It can wait, pass on what it found with `setValue`, and fail the call by raising, as
  ## a handler does. Then neither the later ones nor the handler run. It may return a `CallFinish`,
  ## which is called once when the call ended, however it did, and before those of earlier interceptors.
  ##
  ## An interceptor leaves the messages of the call to the handler. It does not see calls of methods
  ## that the server does not have. As a handler, it is cancelled when the call ends before.
  doAssert server.raw.isNil, "the server was started already"
  const finishes = compiles:
    let finish: CallFinish = waitFor interceptor(default(ServerCall))

  proc intercept(
      call: ServerCall
  ): Future[CallFinish] {.async: (raises: [CatchableError]).} =
    when finishes:
      return await interceptor(call)
    else:
      await interceptor(call)

  server.interceptors.add intercept

proc handleHttp*[F](
    server: Server, handler: proc(request: HttpRequest): F {.gcsafe, raises: [].}
) =
  ## Has `handler`, an async proc, answer the HTTP requests that are no calls, such as those of a browser
  ## for a web page. It returns an `HttpResponse`, or nothing if it `respond`s and `send`s the body by
  ## itself. Without one, the server takes no such requests.
  ##
  ## Whatever it raises goes to `onError`. The client gets status 500, or, once the response has begun,
  ## sees that it was cut off. As the handler of a call, it is cancelled when its client is gone or the
  ## server stops. Interceptors do not see these requests, and `maxCalls` does not count them.
  doAssert server.raw.isNil, "the server was started already"
  doAssert server.httpHandler.isNil, "the server handles HTTP requests already"
  const returns = compiles:
    let response: HttpResponse = waitFor handler(default(HttpRequest))

  proc answer(
      request: HttpRequest
  ): Future[Option[HttpResponse]] {.async: (raises: [CatchableError]).} =
    when returns:
      return some(await handler(request))
    else:
      await handler(request)

  server.httpHandler = answer

# Calls.

proc setValue*[T](call: ServerCall | AuthorizationRequest, value: T) =
  ## Passes something on to later authorizers and interceptors and the handler, such as the user that a
  ## token is of. A call has one value of each type, which this replaces.
  for kept in call.values:
    if kept of Value[T]:
      Value[T](kept).value = value
      return
  call.values.add Value[T](value: value)

proc value*[T](call: ServerCall | AuthorizationRequest, _: typedesc[T]): Option[T] =
  ## The value of this type that an authorizer or interceptor set, if one did.
  for kept in call.values:
    if kept of Value[T]:
      return some(Value[T](kept).value)

proc conclude(call: ServerCall) =
  ## Says how the call ended, once that is known and its handler is done.
  if not call.handled or call.ended.isNone:
    return
  while call.finishes.len > 0:
    call.finishes.pop()(call.ended.get)

proc print(failed: string, error: ref CatchableError) =
  try:
    stderr.writeLine "a TrevRPC ", failed, " failed: ", error.msg, " [", error.name, "]"
  except IOError:
    discard

proc report(server: Server, call: Call, error: ref CatchableError) =
  if server.onError.isNil:
    print("handler", error)
  else:
    server.onError(call, error)

proc report(server: Server, request: AuthorizationRequest, error: ref CatchableError) =
  if server.onAuthorizerError.isNil:
    print("authorizer", error)
  else:
    server.onAuthorizerError(request, error)

proc failure(error: ref RpcError): Status =
  ## What a call ends with that this was raised for, which is no success whatever it says.
  result = error.status
  if result.code == Ok:
    result.code = Unknown

proc endCall(
    server: Server, handle: uint64, status: var Status, response: seq[byte], by: string
): bool =
  ## Ends a call, or refuses one that is to be authorized. False if it ended before, which its last
  ## event says.
  let trailers = status.metadata.view
  var details = newSeqOfCap[FfiMetadata](status.details.len)
  for index in 0 ..< status.details.len:
    details.add FfiMetadata(
      key: status.details[index].typeName.view, value: status.details[index].value.view
    )
  var native = FfiCallEnd(
    code: uint32(status.code.ord),
    text: status.message.view,
    message: response.view,
    trailers: trailers.first,
    trailers_len: csize_t(trailers.len),
    details: details.first,
    details_len: csize_t(details.len),
  )
  var ended = trevrpc_call_end(server.raw, handle, addr native)
  if ended == resInvalidArgument:
    status = Status(code: Internal, message: "the " & by & " set invalid metadata")
    native = FfiCallEnd(code: uint32(status.code.ord), text: status.message.view)
    ended = trevrpc_call_end(server.raw, handle, addr native)
  ended != resEnded

proc finish(server: Server, call: ServerCall, status: Status, response: seq[byte]) =
  ## Ends the call as its handler did, unless it ended before.
  server.running.del(call.handle)
  call.handled = true
  if call.ended.isSome:
    call.conclude()
    return
  var status = status
  status.metadata.add call.trailers
  if not server.endCall(call.handle, status, response, by = "handler"):
    return
  server.calls.del(call.handle)
  call.over(status)
  call.conclude()

proc answer(
    server: Server, call: ServerCall, handler: Handler
) {.async: (raises: []).} =
  var
    status = Status()
    response: seq[byte]
  try:
    for interceptor in server.interceptors:
      let finish = await interceptor(call)
      if not finish.isNil:
        call.finishes.add finish
      # One that was cancelled may still return.
      if call.ended.isSome:
        break
    if call.ended.isNone:
      response = await handler(call)
  except CancelledError:
    status = Status(code: Cancelled, message: "the handler was cancelled")
  except RpcError as error:
    status = error.failure
  except CatchableError as error:
    server.report(call, error)
    status = Status(code: Internal, message: "the handler failed")
  server.finish(call, status, response)

proc received(server: Server, event: Event) =
  let
    handle = event.raw.handle
    route = server.routes[int(event.raw.user_data)]
    call = ServerCall(
      request: event.raw.message.copy,
      metadata: event.headers,
      rpcMethod: route.rpcMethod,
    )
  call.init(server)
  call.handle = handle
  var request: AuthorizationRequest
  if server.asked.pop(handle, request):
    call.values = move request.values
    request.over = true
  if route.rpcMethod.kind in {Unary, ServerStreaming}:
    call.lastReceived(Status())
  server.calls[handle] = call
  let handling = server.answer(call, route.handler)
  if not handling.finished:
    server.running[handle] = handling

proc answer(server: Server, request: HttpRequest) {.async: (raises: []).} =
  ## Has the handler answer an HTTP request, and ends that unless it ended before.
  var ended = false
  try:
    let response = await server.httpHandler(request)
    if response.isSome:
      ended = request.finish(response.get)
    elif request.responded or not request.isOpen:
      ended = request.finish(Ok)
    else:
      raise newException(ValueError, "the handler gave no response")
  except CancelledError:
    ended = request.finish(Cancelled)
  except CatchableError as error:
    ended = request.finish(Internal)
    # One that the end of the request or of its body raised is not the handler's.
    let gone = not ended or request.finished.get(Status()).code != Ok
    if not (gone and error of RpcError):
      server.report(request, error)
  server.running.del(request.handle)
  # Otherwise its last event is on the way, or came already.
  if ended:
    server.calls.del(request.handle)
    request.over(Status())

proc requested(server: Server, event: Event) =
  let request = newHttpRequest(server, event)
  server.calls[request.handle] = request
  let handling = server.answer(request)
  if not handling.finished:
    server.running[request.handle] = handling

proc decide(server: Server, request: AuthorizationRequest, status: Status) =
  ## Lets the call go on, or refuses it, unless it ended before.
  server.running.del(request.handle)
  if request.over:
    return
  if status.code == Ok:
    # If it ended before, its last event says so.
    let accepted = trevrpc_call_accept(server.raw, request.handle)
    doAssert accepted in {resOk, resEnded}, "trevrpc_call_accept: " & $accepted
    return
  var status = status
  if server.endCall(request.handle, status, @[], by = "authorizer"):
    server.asked.del(request.handle)
    request.over = true

proc authorize(server: Server, request: AuthorizationRequest) {.async: (raises: []).} =
  var status = Status()
  try:
    for authorizer in server.authorizers:
      await authorizer(request)
      # One that was cancelled may still return.
      if request.over:
        break
  except CancelledError:
    status = Status(code: Cancelled, message: "the authorizer was cancelled")
  except RpcError as error:
    status = error.failure
  except CatchableError as error:
    server.report(request, error)
    status = Status(code: Internal, message: "the authorizer failed")
  server.decide(request, status)

proc ask(server: Server, event: Event) =
  let
    handle = event.raw.handle
    request = AuthorizationRequest(
      path: event.raw.text.copyText,
      metadata: event.headers,
      server: server,
      handle: handle,
    )
  var info: FfiCallInfo
  let read = trevrpc_call_info(server.raw, handle, addr info)
  if read == resEnded:
    return # Its last event is among those that were taken with this one.
  doAssert read == resOk, "trevrpc_call_info: " & $read
  request.kind = MethodKind(info.kind)
  server.asked[handle] = request
  let authorizing = server.authorize(request)
  if not authorizing.finished:
    server.running[handle] = authorizing

proc report(reporter: CallReporter, event: Event) =
  if reporter.isNil:
    # It was unset since the start.
    return
  let report = event.raw.report
  reporter(
    CallReport(
      call: report.call,
      path: report.path.copyText,
      registered: report.registered != 0,
      kind:
        if report.kind == noBound:
          none(MethodKind)
        else:
          some(MethodKind(report.kind)),
      transport: Transport(report.transport),
      peer: toAddress(report.address, report.address_len, report.port),
      requestSize: int(report.request_size),
      responseSize: int(report.response_size),
      status: event.status,
      elapsed: report.elapsed.toDuration.get(ZeroDuration),
      unreported: report.unreported,
    )
  )

proc handle(queue: EventQueue, event: Event) =
  let server = Server(queue)
  case event.raw.kind
  of evServerListening:
    var udp, tcp: uint32
    discard trevrpc_server_ports(server.raw, server.id, addr udp, addr tcp)
    server.udpPort = uint16(udp)
    server.tcpPort = uint16(tcp)
    server.run.listening = true
    server.run.changed.fire()
  of evServerStopped:
    server.run.ended = some(event.status)
    server.run.changed.fire()
  of evCallStarted:
    server.onCallStarted.report(event)
  of evCallFinished:
    server.onCallFinished.report(event)
  of evCallAuthorize:
    server.ask(event)
  of evCallReceived:
    server.received(event)
  of evHttpRequest:
    server.requested(event)
  of evCallEnded:
    var
      request: AuthorizationRequest
      call: Call
    if server.asked.pop(event.raw.handle, request):
      request.over = true
      server.running.withValue(event.raw.handle, authorizing):
        authorizing[].cancelSoon()
    elif server.calls.pop(event.raw.handle, call):
      # Before those that wait in the call are woken, so that the handler does not see how it ended.
      server.running.withValue(event.raw.handle, handling):
        handling[].cancelSoon()
      call.over(event.status)
      if call of ServerCall:
        ServerCall(call).conclude()
  else:
    server.handleCall(event)

proc sendHeaders*(call: ServerCall, headers: Metadata) {.raises: [RpcError].} =
  ## Sends the response headers, once, before the first response.
  if not call.isOpen:
    raise newRpcError(Cancelled, CallOver)
  let entries = headers.view
  let sent = trevrpc_call_send_headers(
    call.queue.raw, call.handle, entries.first, csize_t(entries.len)
  )
  if sent == resFinished:
    raise newRpcError(FailedPrecondition, "the response headers were sent already")
  sent.check(CallOver)

proc setTrailers*(call: ServerCall, trailers: Metadata) =
  ## Sets the metadata that the call ends with.
  call.trailers = trailers

proc callInfo(server: EventQueue, handle: uint64): CallInfo {.raises: [RpcError].} =
  var info: FfiCallInfo
  trevrpc_call_info(server.raw, handle, addr info).check(CallOver)
  CallInfo(
    transport: Transport(info.transport),
    peer: toAddress(info.address, info.address_len, info.port),
    earlyData: info.early_data != 0,
    priority:
      if info.has_priority == 0:
        none(Priority)
      else:
        some(Priority(urgency: uint8(info.urgency), incremental: info.incremental != 0)),
    timeLeft: info.time_left.toDuration,
  )

proc info*(call: ServerCall): CallInfo {.raises: [RpcError].} =
  ## What is known of the call now.
  if not call.isOpen:
    raise newRpcError(Cancelled, CallOver)
  call.queue.callInfo(call.handle)

proc info*(request: AuthorizationRequest): CallInfo {.raises: [RpcError].} =
  ## What is known of the call now, while it is being authorized.
  if request.over:
    raise newRpcError(Cancelled, CallOver)
  request.server.callInfo(request.handle)

proc stats*(call: ServerCall): ConnectionStats {.raises: [RpcError].} =
  ## What the transport knows about the call's connection now.
  if not call.isOpen:
    raise newRpcError(Cancelled, CallOver)
  var stats: FfiStats
  trevrpc_call_stats(call.queue.raw, call.handle, addr stats).check(CallOver)
  stats.toStats

proc requestsReceived*(call: ServerCall): RequestsReceived {.raises: [RpcError].} =
  ## How the requests arrived so far, for tests and to see what the settings of clients do.
  if not call.isOpen:
    raise newRpcError(Cancelled, CallOver)
  var received: FfiRequestsReceived
  trevrpc_call_requests_received(call.queue.raw, call.handle, addr received).check(
    CallOver
  )
  RequestsReceived(
    datagrams: received.datagrams,
    messageStreams: received.message_streams,
    streamCompressed: received.stream_compressed,
    fieldCompressed: received.field_compressed,
    plainCompressed: received.plain_compressed,
    dictionaryCompressed: received.dictionary_compressed,
  )

# Servers.

proc startServing(server: Server) {.raises: [RpcError].} =
  let options = server.options
  var routes = newSeqOfCap[FfiRoute](server.routes.len)
  for index, route in server.routes:
    var native = FfiRoute(`method`: route.rpcMethod.raw, user_data: uint64(index))
    if route.rpcMethod.priority.isSome:
      native.has_priority = 1
      native.urgency = route.rpcMethod.priority.get.urgency.urgencyOf
      native.incremental = uint32(route.rpcMethod.priority.get.incremental)
    routes.add native
  let
    origins = options.allowedOrigins.views
    udpProxies = options.trustedUdpProxies.views
    tcpProxies = options.trustedTcpProxies.views
    views = options.dictionaries.view
  var native = FfiServerOptions(
    address: options.address.view,
    port: options.port,
    tcp_port: options.tcpPort,
    no_tcp: uint32(options.noTcp),
    certificate: options.certificate.view,
    private_key: options.privateKey.view,
    certificate_later: uint32(options.certificateLater),
    development_certificate: options.developmentCertificate.raw,
    routes: routes.first,
    routes_len: csize_t(routes.len),
    web_transport: uint32(options.webTransport),
    http_path: options.httpPath.view,
    allowed_origins: origins.first,
    allowed_origins_len: csize_t(origins.len),
    allow_any_origin: uint32(options.allowAnyOrigin),
    early_data: uint32(options.earlyData),
    max_message_size: csize_t(options.maxMessageSize),
    max_connections: options.maxConnections,
    max_calls_per_connection: options.maxCallsPerConnection,
    max_calls: options.maxCalls,
    max_call_messages: options.maxCallMessages,
    max_call_bytes: options.maxCallBytes,
    request_timeout_ms: options.requestTimeout.boundMs,
    stream_idle_timeout_ms: options.streamIdleTimeout.boundMs,
    idle_timeout_ms: options.idleTimeout.boundMs,
    shutdown_timeout_ms: options.shutdownTimeout.boundMs,
    tcp_user_timeout_ms: options.tcpUserTimeout.boundMs,
    no_misdirected_request_check: uint32(options.noMisdirectedRequestCheck),
    http_requests: uint32(not server.httpHandler.isNil),
    address_validation_rate: options.addressValidationRate,
    validate_all_addresses: uint32(options.validateAllAddresses),
    trusted_udp_proxies: udpProxies.first,
    trusted_udp_proxies_len: csize_t(udpProxies.len),
    trusted_tcp_proxies: tcpProxies.first,
    trusted_tcp_proxies_len: csize_t(tcpProxies.len),
    congestion_control: uint32(options.congestionControl.ord),
    no_multipath: uint32(options.noMultipath),
    compression_level: options.compressionLevel,
    no_field_compression: uint32(options.noFieldCompression),
    dictionaries: views.dictionaries.first,
    dictionaries_len: csize_t(views.dictionaries.len),
    stream_compression_memory: csize_t(options.streamCompressionMemory),
    authorize: uint32(server.authorizers.len > 0),
    report_starts: uint32(not server.onCallStarted.isNil),
    report_ends: uint32(not server.onCallFinished.isNil),
  )
  server.open(handle)
  # Its events are only handled once this returned to the event loop.
  trevrpc_server_start(server.raw, addr native, addr server.id).check("")

proc stopped(run: Run) {.async: (raises: [CancelledError]).} =
  while run.ended.isNone:
    run.changed.clear()
    await run.changed.wait()

proc stopOnce(server: Server) {.async: (raises: []).} =
  discard trevrpc_server_stop(server.raw, server.id)
  await noCancel server.run.stopped()
  while server.running.len > 0:
    var running: seq[Future[void].Raising([])]
    for handling in server.running.values:
      running.add handling
    for handling in running:
      await handling.cancelAndWait()
  await server.closeQueue()
  for request in server.asked.values:
    request.over = true
  server.asked.clear()
  var left: seq[ServerCall]
  for call in server.calls.values:
    if call of ServerCall:
      left.add ServerCall(call)
  server.overAll(Status(code: Unavailable, message: "the server stops"))
  for call in left:
    call.conclude()
  server.stopping = nil

proc stop(server: Server, run: Run) {.async: (raises: []).} =
  ## Stops `run` unless it is over, and nothing that was started after it.
  while server.run == run and not server.stopping.isNil:
    await noCancel server.stopping
  # From here on, nothing else comes in between.
  if server.run != run or server.raw.isNil:
    return
  let stopping = server.stopOnce()
  if not stopping.finished:
    server.stopping = stopping
  await noCancel stopping

proc stop*(server: Server) {.async: (raises: []).} =
  ## Stops the server: tells its clients, cancels its handlers, and waits until these ended and its
  ## ports are free, also when it is being stopped already. It can be started again. A handler must
  ## not wait for this, which waits for it.
  # A `start` that still waits for an earlier stop gives up when it sees this.
  inc server.stops
  await server.stop(server.run)

proc start*(server: Server) {.async: (raises: [CancelledError, RpcError]).} =
  ## Listens, after which the server takes calls until it is stopped. Raises when it cannot, or when
  ## it is stopped before.
  let stops = server.stops
  while not server.stopping.isNil:
    await noCancel server.stopping
  # This goes on a while after the server stopped, when a later `start` may already have begun.
  if server.stops != stops:
    raise newRpcError(Cancelled, "the server was stopped")
  doAssert server.raw.isNil, "the server was started already"
  # One that did not end never began, and somebody may wait for it.
  if server.run.ended.isSome:
    server.run = Run(changed: newAsyncEvent())
  let run = server.run
  try:
    server.startServing()
    while not run.listening and run.ended.isNone:
      run.changed.clear()
      await run.changed.wait()
  except CancelledError as error:
    await server.stop(run)
    raise error
  except RpcError as error:
    await server.closeQueue()
    raise error
  if not run.listening:
    if server.run == run:
      await server.closeQueue()
    if run.ended.get.code == Ok:
      raise newRpcError(Cancelled, "the server was stopped")
    raise newRpcError(run.ended.get)

proc join*(server: Server) {.async: (raises: [CancelledError, RpcError]).} =
  ## Waits until the server ended, and raises why unless it was stopped. One that was not started yet
  ## first has to be.
  let run = server.run
  await run.stopped()
  if run.ended.get.code != Ok:
    raise newRpcError(run.ended.get)

proc port*(server: Server): uint16 =
  ## The UDP port of a server that was started.
  server.udpPort

proc tcpPort*(server: Server): uint16 =
  ## The TCP port of a server that was started, or 0 if it has none.
  server.tcpPort

proc checkOwnCertificate(server: Server) {.raises: [RpcError].} =
  if not server.options.developmentCertificate.isNil:
    raise newRpcError(FailedPrecondition, "the server has a development certificate")

proc setCertificate*(
    server: Server, certificate, privateKey: string
) {.raises: [RpcError].} =
  ## Presents another certificate, in PEM, to the clients that connect from now on, and once the
  ## server is started again. A server that is running refuses an invalid one, and keeps the one it has.
  server.checkOwnCertificate()
  if not server.raw.isNil:
    trevrpc_server_set_certificate(
      server.raw, server.id, certificate.view, privateKey.view
    )
      .check("the server is stopped")
  server.options.certificate = certificate
  server.options.privateKey = privateKey

proc setAcmeChallenge*(
    server: Server, serverName, certificate, privateKey: string
) {.raises: [RpcError].} =
  ## Answers the TLS-ALPN-01 challenges (RFC 8737) of an ACME certificate authority for `serverName`
  ## with this certificate, in PEM, which an ACME client makes, until `removeAcmeChallenge` or until the
  ## server stops. Only connections that offer the protocol of these challenges, `acme-tls/1`, and no
  ## other see it. The server must listen on TCP, on port 443 as clients on the internet see it.
  server.checkOwnCertificate()
  if server.raw.isNil or not server.run.listening:
    raise newRpcError(FailedPrecondition, "the server does not listen")
  if server.tcpPort == 0:
    raise newRpcError(
      FailedPrecondition, "challenges come over TCP, where the server does not listen"
    )
  let answered = trevrpc_server_set_challenge(
    server.raw, server.id, serverName.view, certificate.view, privateKey.view
  )
  if answered == resInvalidArgument:
    raise newRpcError(
      InvalidArgument, "invalid server name, certificate or private key for challenges"
    )
  answered.check("the server is stopped")

proc removeAcmeChallenge*(server: Server, serverName: string) {.raises: [RpcError].} =
  ## Fails the challenges for `serverName` again, as before `setAcmeChallenge`.
  server.checkOwnCertificate()
  if not server.raw.isNil:
    # One that ended answers none.
    discard trevrpc_server_remove_challenge(server.raw, server.id, serverName.view)
