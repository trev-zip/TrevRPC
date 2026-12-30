## Methods, calls and handlers with the messages of a schema instead of encoded ones.
##
## `importProto` makes the methods from a proto's services.

import std/options
import chronos
import protobuf_nim/runtime
import ./calls, ./client, ./ffi, ./options, ./server, ./status

{.push raises: [], gcsafe.}

type
  UnaryMethod*[Req, Res] = object ## One message each way.
    raw*: RpcMethod

  ClientStreamingMethod*[Req, Res] = object ## Messages to the server, and one back.
    raw*: RpcMethod

  ServerStreamingMethod*[Req, Res] = object
    ## One message to the server, and messages back.
    raw*: RpcMethod

  BidirectionalMethod*[Req, Res] = object ## Messages both ways, at the same time.
    raw*: RpcMethod

  UnaryResponse*[Res] = object ## What a unary call returned.
    message*: Res
    headers*, trailers*: Metadata

  ResponseCall*[Res] = object ## A server-streaming call, which `receive`s.
    raw*: StreamingCall

  RequestCall*[Req, Res] = object
    ## A client- or bidirectional-streaming call, which `send`s and `receive`s.
    raw*: StreamingCall

  ResponseStream*[Res] = object
    ## The call of a server-streaming method as its handler has it, which `send`s.
    raw*: ServerCall

  RequestStream*[Req] = object
    ## The call of a client-streaming method as its handler has it, which `receive`s.
    raw*: ServerCall

  MessageStream*[Req, Res] = object
    ## The call of a bidirectional method as its handler has it, which `receive`s and `send`s.
    raw*: ServerCall

proc path*(
    rpcMethod:
      UnaryMethod | ClientStreamingMethod | ServerStreamingMethod | BidirectionalMethod
): string =
  ## As in `/package.Service/Method`.
  rpcMethod.raw.path

# These are always called as `encodeMessage(message)`: after a dot, a field of the message with the
# name of the proc would be meant instead.

proc encodeMessage[T](message: T): seq[byte] {.raises: [RpcError].} =
  mixin protoName
  try:
    encode(message)
  except ProtobufError as error:
    raise newRpcError(Internal, "cannot encode " & protoName(T) & ": " & error.msg)

proc decodeMessage[T](
    data: openArray[byte], code: StatusCode
): T {.raises: [RpcError].} =
  ## A message that arrived. `code` says whose fault it is when it is none.
  mixin protoName
  try:
    decode(T, data)
  except ProtobufError as error:
    raise newRpcError(code, "cannot decode " & protoName(T) & ": " & error.msg)

# Clients.

# What is encoded is so before anything waits, since what waits needs a copy of what it is given.

proc answerMessage[Res](
    call: UnaryCall
): Future[UnaryResponse[Res]] {.async: (raises: [CancelledError, RpcError]).} =
  let response = await call.answer
  UnaryResponse[Res](
    message: decodeMessage[Res](response.body, Internal),
    headers: response.headers,
    trailers: response.trailers,
  )

proc call*[Req, Res](
    channel: RpcChannel,
    rpcMethod: UnaryMethod[Req, Res],
    request: Req,
    options = CallOptions(),
): Future[UnaryResponse[Res]] {.async: (raises: [CancelledError, RpcError], raw: true).} =
  ## Makes a unary call. Cancelling the future cancels the call.
  try:
    answerMessage[Res](
      channel.startUnary(rpcMethod.raw, encodeMessage(request), options)
    )
  except RpcError as error:
    failed[UnaryResponse[Res]](error)

proc call*[Req, Res](
    channel: RpcChannel,
    rpcMethod: ServerStreamingMethod[Req, Res],
    request: Req,
    options = CallOptions(),
): ResponseCall[Res] {.raises: [RpcError].} =
  ## Starts a server-streaming call.
  ResponseCall[Res](raw: channel.stream(rpcMethod.raw, encodeMessage(request), options))

proc call*[Req, Res](
    channel: RpcChannel,
    rpcMethod: ClientStreamingMethod[Req, Res] | BidirectionalMethod[Req, Res],
    options = CallOptions(),
): RequestCall[Req, Res] {.raises: [RpcError].} =
  ## Starts a call that streams its requests.
  RequestCall[Req, Res](raw: channel.stream(rpcMethod.raw, options = options))

# What the calls of clients and servers do.

proc sendLater(
    call: Call, message: seq[byte], options: MessageOptions
): Future[bool] {.async: (raises: [CancelledError, RpcError]).} =
  await call.sendWaiting(message, options)

proc sendMessage[T](
    call: Call, message: T, options: MessageOptions
): Future[bool] {.async: (raises: [CancelledError, RpcError], raw: true).} =
  try:
    let encoded = encodeMessage(message)
    let sent = call.sendNow(encoded, options)
    if sent == Full:
      return sendLater(call, encoded, options)
    result = Future[bool].Raising([CancelledError, RpcError]).init("trevrpc.send")
    result.complete(sent == Sent)
  except RpcError as error:
    result = failed[bool](error)

proc receiveMessage[C, T](
    call: C
): Future[Option[T]] {.async: (raises: [CancelledError, RpcError]).} =
  ## As `receive` of an encoded message, but decodes it where the library has it.
  while not call.take():
    if not await call.arrived():
      return none(T)
  const failure = when C is StreamingCall: Internal else: InvalidArgument
  let message = call.next
  try:
    result = some(decodeMessage[T](message.body.content, failure))
  except RpcError as error:
    call.stopReading(error.status)
    when C is StreamingCall:
      # The call is over for whoever gets an error, so it must not stay open.
      call.cancel()
    raise error

proc send*[Req, Res](
    call: RequestCall[Req, Res], message: Req, options = MessageOptions()
): Future[bool] {.async: (raises: [CancelledError, RpcError], raw: true).} =
  ## Sends a request once the call has room. Returns false when the call takes no more; `receive` then
  ## says why.
  sendMessage(call.raw, message, options)

proc send*[Res](
    call: ResponseStream[Res], message: Res, options = MessageOptions()
): Future[bool] {.async: (raises: [CancelledError, RpcError], raw: true).} =
  ## Sends a response once the call has room. Returns false when the call is over.
  sendMessage(call.raw, message, options)

proc send*[Req, Res](
    call: MessageStream[Req, Res], message: Res, options = MessageOptions()
): Future[bool] {.async: (raises: [CancelledError, RpcError], raw: true).} =
  ## Sends a response once the call has room. Returns false when the call is over.
  sendMessage(call.raw, message, options)

proc receive*[Res](
    call: ResponseCall[Res]
): Future[Option[Res]] {.async: (raises: [CancelledError, RpcError], raw: true).} =
  ## The next response, or none after the last one of a call that succeeded.
  receiveMessage[StreamingCall, Res](call.raw)

proc receive*[Req, Res](
    call: RequestCall[Req, Res]
): Future[Option[Res]] {.async: (raises: [CancelledError, RpcError], raw: true).} =
  ## The next response, or none after the last one of a call that succeeded. A client-streaming call
  ## has one.
  receiveMessage[StreamingCall, Res](call.raw)

proc receive*[Req](
    call: RequestStream[Req]
): Future[Option[Req]] {.async: (raises: [CancelledError, RpcError], raw: true).} =
  ## The next request, or none after the last one.
  receiveMessage[ServerCall, Req](call.raw)

proc receive*[Req, Res](
    call: MessageStream[Req, Res]
): Future[Option[Req]] {.async: (raises: [CancelledError, RpcError], raw: true).} =
  ## The next request, or none after the last one.
  receiveMessage[ServerCall, Req](call.raw)

proc finish*[Req, Res](call: RequestCall[Req, Res]) =
  ## Ends the requests, after those that were sent.
  call.raw.finish()

proc cancel*(call: ResponseCall | RequestCall) =
  ## Cancels the call unless it ended.
  call.raw.cancel()

# Servers.

proc handle*[Req, Res, F](
    server: Server,
    rpcMethod: UnaryMethod[Req, Res],
    handler: proc(call: ServerCall, request: Req): F {.gcsafe, raises: [].},
) =
  ## Has `handler`, an async proc, answer the calls of a method with the response that it returns. How
  ## it fails is as for a handler of encoded messages.
  server.handle(rpcMethod.raw) do(call: ServerCall) -> Future[seq[byte]] {.async.}:
    let response: Res =
      await handler(call, decodeMessage[Req](call.request, InvalidArgument))
    return encodeMessage(response)

proc handle*[Req, Res, F](
    server: Server,
    rpcMethod: ServerStreamingMethod[Req, Res],
    handler: proc(call: ResponseStream[Res], request: Req): F {.gcsafe, raises: [].},
) =
  ## As above, for a handler that `send`s the responses.
  server.handle(rpcMethod.raw) do(call: ServerCall) {.async.}:
    await handler(
      ResponseStream[Res](raw: call), decodeMessage[Req](call.request, InvalidArgument)
    )

proc handle*[Req, Res, F](
    server: Server,
    rpcMethod: ClientStreamingMethod[Req, Res],
    handler: proc(call: RequestStream[Req]): F {.gcsafe, raises: [].},
) =
  ## As above, for a handler that `receive`s the requests and returns the response.
  server.handle(rpcMethod.raw) do(call: ServerCall) -> Future[seq[byte]] {.async.}:
    let response: Res = await handler(RequestStream[Req](raw: call))
    return encodeMessage(response)

proc handle*[Req, Res, F](
    server: Server,
    rpcMethod: BidirectionalMethod[Req, Res],
    handler: proc(call: MessageStream[Req, Res]): F {.gcsafe, raises: [].},
) =
  ## As above, for a handler that `receive`s the requests and `send`s the responses.
  server.handle(rpcMethod.raw) do(call: ServerCall) {.async.}:
    await handler(MessageStream[Req, Res](raw: call))
