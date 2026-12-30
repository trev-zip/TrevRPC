## The HTTP requests that are no calls, as the handler of a server has them.

import std/[options, strutils]
import chronos
import ./calls, ./events, ./ffi, ./status

{.push raises: [], gcsafe.}

type
  HttpVersion* = enum ## The version of HTTP that a request came over.
    Http1 = 1 ## HTTP/1.1 or 1.0, over TLS on TCP.
    Http2 = 2 ## Over TLS on TCP.
    Http3 = 3 ## Over QUIC.

  HttpHeaders* = seq[tuple[name, value: string]]
    ## In order. Several can have the same name, whose case does not matter.

  HttpRequest* = ref object of Call
    ## A request as its handler has it. `receive` the parts of its body, whose end or failure is as
    ## that of a call's requests.
    httpMethod*: string ## Such as `GET`.
    authority*: string
      ## The host that the client names, with the port if it does so, or empty.
    path*, query*: string ## As they were sent, without the `?` between them.
    version*: HttpVersion
    headers*: HttpHeaders ## Whose names are in lowercase.
    peer*: Option[TransportAddress]
    responded: bool ## Whether the head of the response was sent.

  HttpResponse* = object
    status*: int ## 0 is 200.
    headers*: HttpHeaders
    body*: seq[byte]

const RequestOver = "the request is over"

proc newHttpResponse*(
    body = "", status = 200, headers: HttpHeaders = @[]
): HttpResponse =
  ## A response whose body is text, or bytes in a string.
  HttpResponse(
    status: status, headers: headers, body: @(body.toOpenArrayByte(0, body.high))
  )

proc newHttpRequest*(queue: CallQueue, event: Event): HttpRequest =
  ## The request that arrived with `event`.
  let
    asked = event.raw.http
    target = asked.path.copyText.split('?', maxsplit = 1)
  result = HttpRequest(
    httpMethod: asked.`method`.copyText,
    authority: asked.authority.copyText,
    path: target[0],
    query:
      if target.len > 1:
        target[1]
      else:
        "",
    version: HttpVersion(asked.version),
    peer: toAddress(asked.address, asked.address_len, asked.port),
  )
  for index in 0 ..< int(event.raw.headers_len):
    let header = event.raw.headers[index]
    result.headers.add (header.key.copyText, header.value.copyText)
  result.init(queue)
  result.handle = event.raw.handle

proc header*(headers: HttpHeaders, name: string): string =
  ## The first value of a header, or an empty one if there is none.
  for (key, value) in headers:
    if cmpIgnoreCase(key, name) == 0:
      return value

proc contains(headers: HttpHeaders, name: string): bool =
  for (key, _) in headers:
    if cmpIgnoreCase(key, name) == 0:
      return true

proc responded*(request: HttpRequest): bool =
  ## Whether the response has begun, and so has its status and headers.
  request.responded

proc respond*(
    request: HttpRequest, status = 200, headers: HttpHeaders = @[]
) {.raises: [RpcError].} =
  ## Begins a response, once, whose body `send` sends. Fails as `Cancelled` when the request is over,
  ## and as `InvalidArgument` for what HTTP does not allow. A response that has no body, as one to
  ## `HEAD` or with status 204 or 304, may end the request, and so cancel the handler, as soon as this
  ## went out, so do what is left before that.
  if not request.isOpen:
    raise newRpcError(Cancelled, RequestOver)
  var entries = newSeqOfCap[FfiMetadata](headers.len)
  for index in 0 ..< headers.len:
    entries.add FfiMetadata(
      key: headers[index].name.view, value: headers[index].value.view
    )
  # The library refuses 0, as it does others that are none.
  let sent = trevrpc_http_respond(
    request.queue.raw,
    request.handle,
    uint32(clamp(status, 0, int(int32.high))),
    entries.first,
    csize_t(entries.len),
  )
  case sent
  of resFinished:
    raise newRpcError(FailedPrecondition, "the request has a response already")
  of resInvalidArgument:
    raise newRpcError(
      InvalidArgument, "HTTP does not allow the status " & $status & " or a header"
    )
  else:
    sent.check(RequestOver)
  request.responded = true

proc begin(request: HttpRequest) =
  ## Responds with status 200, unless the handler did.
  if not request.responded and request.isOpen:
    # If it is over, sending says so.
    discard trevrpc_http_respond(request.queue.raw, request.handle, 200, nil, 0)
    request.responded = true

proc trySend*(request: HttpRequest, part: openArray[byte]): SendResult =
  ## Sends part of the response's body if there is room now, after a status of 200 if the handler did
  ## not `respond`. The response to `HEAD` has no body, so it takes none.
  request.begin()
  if request.httpMethod == "HEAD":
    return Ended
  Call(request).trySend(part)

proc send*(
    request: HttpRequest, part: seq[byte]
): Future[bool] {.async: (raises: [CancelledError], raw: true).} =
  ## Sends part of the response's body once there is room, as `trySend` does, in the order of the
  ## sends. Returns false when it takes no more: the request is over, or is one of `HEAD`, whose
  ## response has no body.
  request.begin()
  if request.httpMethod == "HEAD":
    result = Future[bool].Raising([CancelledError]).init("trevrpc.send")
    result.complete(false)
    return
  Call(request).send(part)

proc send*(
    request: HttpRequest, part: string
): Future[bool] {.async: (raises: [CancelledError], raw: true).} =
  request.send(@(part.toOpenArrayByte(0, part.high)))

proc finish*(request: HttpRequest, code: StatusCode, last: openArray[byte] = []): bool =
  ## Private. Ends the response, after `last` if it succeeded, and returns whether it had not ended.
  if not request.isOpen:
    return false
  var native = FfiCallEnd(code: uint32(code.ord), message: last.view)
  let ended = trevrpc_call_end(request.queue.raw, request.handle, addr native)
  doAssert ended in {resOk, resEnded}, "trevrpc_call_end: " & $ended
  ended == resOk

proc finish*(
    request: HttpRequest, response: HttpResponse
): bool {.raises: [RpcError].} =
  ## Private. Sends the whole response, and returns whether the request was not over before its end.
  let
    status = if response.status == 0: 200 else: response.status
    bodiless = status in [204, 304]
  var headers = response.headers
  # HTTP/1.1 would send it in chunks otherwise.
  if not bodiless and "content-length" notin headers and
      "transfer-encoding" notin headers:
    headers.add ("content-length", $response.body.len)
  request.respond(status, headers)
  if bodiless or request.httpMethod == "HEAD":
    request.finish(Ok)
  else:
    request.finish(Ok, response.body)
