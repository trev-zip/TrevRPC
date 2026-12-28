## Methods, calls and handlers with the messages of a schema instead of encoded ones.
##
## `importProto` makes the methods from a proto's services.

import std/options
import chronos
import protobuf_nim/runtime
import ./calls, ./client, ./options, ./server, ./status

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

proc encoded[T](message: T): seq[byte] {.raises: [RpcError].} =
  try:
    message.encode
  except ProtobufError as error:
    raise newRpcError(Internal, "cannot encode " & T.protoName & ": " & error.msg)

proc decoded[T](data: openArray[byte], code: StatusCode): T {.raises: [RpcError].} =
  ## A message that arrived. `code` says whose fault it is when it is none.
  try:
    T.decode(data)
  except ProtobufError as error:
    raise newRpcError(code, "cannot decode " & T.protoName & ": " & error.msg)

# Clients.

proc call*[Req, Res](
    channel: RpcChannel,
    rpcMethod: UnaryMethod[Req, Res],
    request: Req,
    options = CallOptions(),
): Future[UnaryResponse[Res]] {.async: (raises: [CancelledError, RpcError]).} =
  ## Makes a unary call. Cancelling the future cancels the call.
  let response = await channel.unary(rpcMethod.raw, request.encoded, options)
  UnaryResponse[Res](
    message: decoded[Res](response.body, Internal),
    headers: response.headers,
    trailers: response.trailers,
  )

proc call*[Req, Res](
    channel: RpcChannel,
    rpcMethod: ServerStreamingMethod[Req, Res],
    request: Req,
    options = CallOptions(),
): ResponseCall[Res] {.raises: [RpcError].} =
  ## Starts a server-streaming call.
  ResponseCall[Res](raw: channel.stream(rpcMethod.raw, request.encoded, options))

proc call*[Req, Res](
    channel: RpcChannel,
    rpcMethod: ClientStreamingMethod[Req, Res] | BidirectionalMethod[Req, Res],
    options = CallOptions(),
): RequestCall[Req, Res] {.raises: [RpcError].} =
  ## Starts a call that streams its requests.
  RequestCall[Req, Res](raw: channel.stream(rpcMethod.raw, options = options))

# What the calls of clients and servers do.

proc sendTo[T](
    call: Call, message: T, options: MessageOptions
): Future[bool] {.async: (raises: [CancelledError, RpcError]).} =
  await call.send(message.encoded, options)

proc receiveFrom[T](
    call: Call, code: StatusCode
): Future[Option[T]] {.async: (raises: [CancelledError, RpcError]).} =
  let body = await call.receive()
  if body.isSome:
    result = some(decoded[T](body.get, code))

proc send*[Req, Res](
    call: RequestCall[Req, Res], message: Req, options = MessageOptions()
): Future[bool] {.async: (raises: [CancelledError, RpcError], raw: true).} =
  ## Sends a request once the call has room. Returns false when the call takes no more; `receive` then
  ## says why.
  sendTo(call.raw, message, options)

proc send*[Res](
    call: ResponseStream[Res], message: Res, options = MessageOptions()
): Future[bool] {.async: (raises: [CancelledError, RpcError], raw: true).} =
  ## Sends a response once the call has room. Returns false when the call is over.
  sendTo(call.raw, message, options)

proc send*[Req, Res](
    call: MessageStream[Req, Res], message: Res, options = MessageOptions()
): Future[bool] {.async: (raises: [CancelledError, RpcError], raw: true).} =
  ## Sends a response once the call has room. Returns false when the call is over.
  sendTo(call.raw, message, options)

proc receive*[Res](
    call: ResponseCall[Res]
): Future[Option[Res]] {.async: (raises: [CancelledError, RpcError], raw: true).} =
  ## The next response, or none after the last one of a call that succeeded.
  receiveFrom[Res](call.raw, Internal)

proc receive*[Req, Res](
    call: RequestCall[Req, Res]
): Future[Option[Res]] {.async: (raises: [CancelledError, RpcError], raw: true).} =
  ## The next response, or none after the last one of a call that succeeded. A client-streaming call
  ## has one.
  receiveFrom[Res](call.raw, Internal)

proc receive*[Req](
    call: RequestStream[Req]
): Future[Option[Req]] {.async: (raises: [CancelledError, RpcError], raw: true).} =
  ## The next request, or none after the last one.
  receiveFrom[Req](call.raw, InvalidArgument)

proc receive*[Req, Res](
    call: MessageStream[Req, Res]
): Future[Option[Req]] {.async: (raises: [CancelledError, RpcError], raw: true).} =
  ## The next request, or none after the last one.
  receiveFrom[Req](call.raw, InvalidArgument)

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
    let response: Res = await handler(call, decoded[Req](call.request, InvalidArgument))
    return response.encoded

proc handle*[Req, Res, F](
    server: Server,
    rpcMethod: ServerStreamingMethod[Req, Res],
    handler: proc(call: ResponseStream[Res], request: Req): F {.gcsafe, raises: [].},
) =
  ## As above, for a handler that `send`s the responses.
  server.handle(rpcMethod.raw) do(call: ServerCall) {.async.}:
    await handler(
      ResponseStream[Res](raw: call), decoded[Req](call.request, InvalidArgument)
    )

proc handle*[Req, Res, F](
    server: Server,
    rpcMethod: ClientStreamingMethod[Req, Res],
    handler: proc(call: RequestStream[Req]): F {.gcsafe, raises: [].},
) =
  ## As above, for a handler that `receive`s the requests and returns the response.
  server.handle(rpcMethod.raw) do(call: ServerCall) -> Future[seq[byte]] {.async.}:
    let response: Res = await handler(RequestStream[Req](raw: call))
    return response.encoded

proc handle*[Req, Res, F](
    server: Server,
    rpcMethod: BidirectionalMethod[Req, Res],
    handler: proc(call: MessageStream[Req, Res]): F {.gcsafe, raises: [].},
) =
  ## As above, for a handler that `receive`s the requests and `send`s the responses.
  server.handle(rpcMethod.raw) do(call: ServerCall) {.async.}:
    await handler(MessageStream[Req, Res](raw: call))
