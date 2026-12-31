## The handlers of a server, and the calls to it, on the event loop of one thread.

import std/[options, tables]
import chronos
import ./calls, ./events, ./ffi, ./http, ./options, ./status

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
    handlers: Handlers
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

  Handlers* = ref object of CallQueue
    ## What answers the calls of a server, on the event loop of one thread: all of a `Server`'s, which is
    ## one of these, or a share of them, on each of the threads of one that has several.
    validatesRequests*: bool ## Private, as is the next one.
    elsewhere*: bool ## Whether this is a server whose handlers are on other threads.
    routes: seq[Route]
    authorizers: seq[Authorizer]
    interceptors: seq[Interceptor]
    httpHandler: HttpHandler ## Nil if the server takes no HTTP requests.
    asked: Table[uint64, AuthorizationRequest]
      ## The calls that are being authorized, or were accepted and have no handler yet.
    running: Table[uint64, Future[void].Raising([])] ## The authorizers and handlers.
    onError*: ErrorHandler
      ## Hears what a handler or an interceptor raised that was no `RpcError`, and whatever the handler
      ## of HTTP requests raised, of which the client only hears that the handler failed. By default it
      ## goes to the standard error output.
    onAuthorizerError*: AuthorizerErrorHandler ## The same for the authorizers.

  Registered* = object
    ## Private. What the server has to know of its handlers, which are the same on each of its threads.
    methods*: seq[RpcMethod]
    authorizers*, interceptors*: int
    http*: bool

const CallOver = "the call is over"

proc `==`*(a, b: Registered): bool =
  ## Whether calls are the same to both. A set-up proc may make methods, which each thread has its own of.
  if (a.methods.len, a.authorizers, a.interceptors, a.http) !=
      (b.methods.len, b.authorizers, b.interceptors, b.http):
    return false
  for index, rpcMethod in a.methods:
    let other = b.methods[index]
    if (rpcMethod.path, rpcMethod.kind, rpcMethod.priority) !=
        (other.path, other.kind, other.priority):
      return false
  true

template mayChange(handlers: Handlers) =
  doAssert handlers.raw.isNil, "the server was started already"
  doAssert not handlers.elsewhere,
    "a server with threads for its handlers gets them from its set-up proc"

proc registered*(handlers: Handlers): Registered =
  ## Private.
  for route in handlers.routes:
    result.methods.add route.rpcMethod
  result.authorizers = handlers.authorizers.len
  result.interceptors = handlers.interceptors.len
  result.http = not handlers.httpHandler.isNil

proc handle*[F](
    handlers: Handlers,
    rpcMethod: RpcMethod,
    handler: proc(call: ServerCall): F {.gcsafe, raises: [].},
) =
  ## Has `handler`, an async proc, answer the calls of a method. For a unary or client-streaming one it
  ## returns the encoded response, and for the others nothing. The call fails with the status of an
  ## `RpcError` that it raises, and as `Internal` with anything else. The handler of a call that ends
  ## before is cancelled, unless it first hears of that from `receive`, which raises an `RpcError`, or
  ## from `send`, which returns false.
  handlers.mayChange()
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

  handlers.routes.add Route(rpcMethod: rpcMethod, handler: respond)

proc addAuthorizer*[F](
    handlers: Handlers,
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
  handlers.mayChange()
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

    handlers.authorizers.add authorize

proc addInterceptor*[F](
    handlers: Handlers, interceptor: proc(call: ServerCall): F {.gcsafe, raises: [].}
) =
  ## Has `interceptor`, an async proc, run before the handler of every call, after those that were
  ## added earlier. It can wait, pass on what it found with `setValue`, and fail the call by raising, as
  ## a handler does. Then neither the later ones nor the handler run. It may return a `CallFinish`,
  ## which is called once when the call ended, however it did, and before those of earlier interceptors.
  ##
  ## An interceptor leaves the messages of the call to the handler. It does not see calls of methods
  ## that the server does not have. As a handler, it is cancelled when the call ends before.
  handlers.mayChange()
  const finishes = compiles:
    let finish: CallFinish = waitFor interceptor(default(ServerCall))

  proc intercept(
      call: ServerCall
  ): Future[CallFinish] {.async: (raises: [CatchableError]).} =
    when finishes:
      return await interceptor(call)
    else:
      await interceptor(call)

  handlers.interceptors.add intercept

proc handleHttp*[F](
    handlers: Handlers, handler: proc(request: HttpRequest): F {.gcsafe, raises: [].}
) =
  ## Has `handler`, an async proc, answer the HTTP requests that are no calls, such as those of a browser
  ## for a web page. It returns an `HttpResponse`, or nothing if it `respond`s and `send`s the body by
  ## itself. Without one, the server takes no such requests.
  ##
  ## Whatever it raises goes to `onError`. The client gets status 500, or, once the response has begun,
  ## sees that it was cut off. As the handler of a call, it is cancelled when its client is gone or the
  ## server stops. Interceptors do not see these requests, and `maxCalls` does not count them.
  handlers.mayChange()
  doAssert handlers.httpHandler.isNil, "the server handles HTTP requests already"
  const returns = compiles:
    let response: HttpResponse = waitFor handler(default(HttpRequest))

  proc answer(
      request: HttpRequest
  ): Future[Option[HttpResponse]] {.async: (raises: [CatchableError]).} =
    when returns:
      return some(await handler(request))
    else:
      await handler(request)

  handlers.httpHandler = answer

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

proc report(handlers: Handlers, call: Call, error: ref CatchableError) =
  if handlers.onError.isNil:
    print("handler", error)
  else:
    handlers.onError(call, error)

proc report(
    handlers: Handlers, request: AuthorizationRequest, error: ref CatchableError
) =
  if handlers.onAuthorizerError.isNil:
    print("authorizer", error)
  else:
    handlers.onAuthorizerError(request, error)

proc failure(error: ref RpcError): Status =
  ## What a call ends with that this was raised for, which is no success whatever it says.
  result = error.status
  if result.code == Ok:
    result.code = Unknown

proc endCall(
    handlers: Handlers,
    handle: uint64,
    status: var Status,
    response: seq[byte],
    by: string,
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
  var ended = trevrpc_call_end(handlers.raw, handle, addr native)
  if ended == resInvalidArgument:
    status = Status(code: Internal, message: "the " & by & " set invalid metadata")
    native = FfiCallEnd(code: uint32(status.code.ord), text: status.message.view)
    ended = trevrpc_call_end(handlers.raw, handle, addr native)
  ended != resEnded

proc finish(handlers: Handlers, call: ServerCall, status: Status, response: seq[byte]) =
  ## Ends the call as its handler did, unless it ended before.
  handlers.running.del(call.handle)
  call.handled = true
  if call.ended.isSome:
    call.conclude()
    return
  var status = status
  status.metadata.add call.trailers
  if not handlers.endCall(call.handle, status, response, by = "handler"):
    return
  handlers.calls.del(call.handle)
  call.over(status)
  call.conclude()

proc answer(
    handlers: Handlers, call: ServerCall, handler: Handler
) {.async: (raises: []).} =
  var
    status = Status()
    response: seq[byte]
  try:
    for interceptor in handlers.interceptors:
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
    handlers.report(call, error)
    status = Status(code: Internal, message: "the handler failed")
  handlers.finish(call, status, response)

proc received(handlers: Handlers, event: Event) =
  let
    handle = event.raw.handle
    route = handlers.routes[int(event.raw.user_data)]
    call = ServerCall(
      request: event.raw.message.copy,
      metadata: event.headers,
      rpcMethod: route.rpcMethod,
    )
  call.init(handlers)
  call.handle = handle
  var request: AuthorizationRequest
  if handlers.asked.pop(handle, request):
    call.values = move request.values
    request.over = true
  if route.rpcMethod.kind in {Unary, ServerStreaming}:
    call.lastReceived(Status())
  handlers.calls[handle] = call
  let handling = handlers.answer(call, route.handler)
  if not handling.finished:
    handlers.running[handle] = handling

proc answer(handlers: Handlers, request: HttpRequest) {.async: (raises: []).} =
  ## Has the handler answer an HTTP request, and ends that unless it ended before.
  var ended = false
  try:
    let response = await handlers.httpHandler(request)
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
      handlers.report(request, error)
  handlers.running.del(request.handle)
  # Otherwise its last event is on the way, or came already.
  if ended:
    handlers.calls.del(request.handle)
    request.over(Status())

proc requested(handlers: Handlers, event: Event) =
  let request = newHttpRequest(handlers, event)
  handlers.calls[request.handle] = request
  let handling = handlers.answer(request)
  if not handling.finished:
    handlers.running[request.handle] = handling

proc decide(handlers: Handlers, request: AuthorizationRequest, status: Status) =
  ## Lets the call go on, or refuses it, unless it ended before.
  handlers.running.del(request.handle)
  if request.over:
    return
  if status.code == Ok:
    # If it ended before, its last event says so.
    let accepted = trevrpc_call_accept(handlers.raw, request.handle)
    doAssert accepted in {resOk, resEnded}, "trevrpc_call_accept: " & $accepted
    return
  var status = status
  if handlers.endCall(request.handle, status, @[], by = "authorizer"):
    handlers.asked.del(request.handle)
    request.over = true

proc authorize(
    handlers: Handlers, request: AuthorizationRequest
) {.async: (raises: []).} =
  var status = Status()
  try:
    for authorizer in handlers.authorizers:
      await authorizer(request)
      # One that was cancelled may still return.
      if request.over:
        break
  except CancelledError:
    status = Status(code: Cancelled, message: "the authorizer was cancelled")
  except RpcError as error:
    status = error.failure
  except CatchableError as error:
    handlers.report(request, error)
    status = Status(code: Internal, message: "the authorizer failed")
  handlers.decide(request, status)

proc ask(handlers: Handlers, event: Event) =
  let
    handle = event.raw.handle
    request = AuthorizationRequest(
      path: event.raw.text.copyText,
      metadata: event.headers,
      handlers: handlers,
      handle: handle,
    )
  var info: FfiCallInfo
  let read = trevrpc_call_info(handlers.raw, handle, addr info)
  if read == resEnded:
    return # Its last event is among those that were taken with this one.
  doAssert read == resOk, "trevrpc_call_info: " & $read
  request.kind = MethodKind(info.kind)
  handlers.asked[handle] = request
  let authorizing = handlers.authorize(request)
  if not authorizing.finished:
    handlers.running[handle] = authorizing

proc handleEvent*(handlers: Handlers, event: Event) =
  ## Private. Handles an event of a call or an HTTP request.
  case event.raw.kind
  of evCallAuthorize:
    handlers.ask(event)
  of evCallReceived:
    handlers.received(event)
  of evHttpRequest:
    handlers.requested(event)
  of evCallEnded:
    var
      request: AuthorizationRequest
      call: Call
    if handlers.asked.pop(event.raw.handle, request):
      request.over = true
      handlers.running.withValue(event.raw.handle, authorizing):
        authorizing[].cancelSoon()
    elif handlers.calls.pop(event.raw.handle, call):
      # Before those that wait in the call are woken, so that the handler does not see how it ended.
      handlers.running.withValue(event.raw.handle, handling):
        handling[].cancelSoon()
      call.over(event.status)
      if call of ServerCall:
        ServerCall(call).conclude()
  else:
    handlers.handleCall(event)

proc finishAll*(handlers: Handlers) {.async: (raises: []).} =
  ## Private. Cancels the handlers, waits until they ended, and closes the queue, once the server took its
  ## last call.
  while handlers.running.len > 0:
    var running: seq[Future[void].Raising([])]
    for handling in handlers.running.values:
      running.add handling
    for handling in running:
      await handling.cancelAndWait()
  await handlers.closeQueue()
  for request in handlers.asked.values:
    request.over = true
  handlers.asked.clear()
  var left: seq[ServerCall]
  for call in handlers.calls.values:
    if call of ServerCall:
      left.add ServerCall(call)
  handlers.overAll(Status(code: Unavailable, message: "the server stops"))
  for call in left:
    call.conclude()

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

proc callInfo(queue: EventQueue, handle: uint64): CallInfo {.raises: [RpcError].} =
  var info: FfiCallInfo
  trevrpc_call_info(queue.raw, handle, addr info).check(CallOver)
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
  request.handlers.callInfo(request.handle)

proc certificatesOf(
    queue: EventQueue, handle: uint64
): seq[seq[byte]] {.raises: [RpcError].} =
  ## Those of the client of a call, or of an HTTP request, that is not over.
  while true:
    var
      certificate: seq[byte]
      len: csize_t
    # The first time only asks how long it is.
    for _ in 1 .. 2:
      certificate.setLen(int(len))
      trevrpc_call_client_certificate(
        queue.raw,
        handle,
        csize_t(result.len),
        certificate.first,
        csize_t(certificate.len),
        addr len,
      )
        .check(CallOver)
    if len == 0:
      return
    result.add certificate

proc clientCertificates*(
    call: ServerCall | HttpRequest
): seq[seq[byte]] {.raises: [RpcError].} =
  ## The certificates, in DER, that the client showed and the server verified, if its options have it ask
  ## for one: first the client's own, and then those that it sent along, or none if it has none. They stay
  ## the same while the connection lasts.
  if not call.isOpen:
    raise newRpcError(Cancelled, CallOver)
  call.queue.certificatesOf(call.handle)

proc clientCertificates*(
    request: AuthorizationRequest
): seq[seq[byte]] {.raises: [RpcError].} =
  ## As those of the `ServerCall`, while it is being authorized.
  if request.over:
    raise newRpcError(Cancelled, CallOver)
  request.handlers.certificatesOf(request.handle)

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
