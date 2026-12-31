## What authorizes the calls of a server, before it looks up their method.

import std/strutils
import chronos
import trevrpc
import trevrpc/[events, ffi]
from trevrpc/handlers {.all.} import ask
import ./support

const Service = "/test.v1.Test/"

let
  Echo = newMethod(Service & "Echo", Unary)
  Collect = newMethod(Service & "Collect", ClientStreaming)
  Count = newMethod(Service & "Count", ServerStreaming)
  Chat = newMethod(Service & "Chat", BidirectionalStreaming)

type
  User = object
    name: string

  Visits = distinct int

proc addHandlers(server: Server, log: Log) =
  ## Of a method of each kind, which say so and answer with the user.
  proc answer(call: ServerCall): seq[byte] =
    log.add "handler " & call.rpcMethod.path
    bytes(call.value(User).get(User(name: "nobody")).name)

  server.handle(Echo) do(call: ServerCall) -> Future[seq[byte]] {.async.}:
    return call.answer
  server.handle(Collect) do(call: ServerCall) -> Future[seq[byte]] {.async.}:
    while (await call.receive()).isSome:
      discard
    return call.answer
  server.handle(Count) do(call: ServerCall) {.async.}:
    discard await call.send(call.answer)
  server.handle(Chat) do(call: ServerCall) {.async.}:
    while (await call.receive()).isSome:
      discard
    discard await call.send(call.answer)

proc call(
    channel: RpcChannel, path: string, kind: MethodKind, options = CallOptions()
): Future[string] {.async.} =
  ## The response of a call with one message each way.
  let rpcMethod = newMethod(path, kind)
  if kind == Unary:
    return (await channel.unary(rpcMethod, bytes("request"), options)).body.text
  let call =
    if kind == ServerStreaming:
      channel.stream(rpcMethod, bytes("request"), options)
    else:
      channel.stream(rpcMethod, options = options)
  if kind != ServerStreaming:
    # It takes none when it was refused before, which `receive` says.
    discard await call.send(bytes("request"))
    call.finish()
  let response = await call.receive()
  doAssert (await call.receive()).isNone
  return response.get.text

proc testRefused(
    client: Client, certificate: DevelopmentCertificate, transport: Transport
) {.async.} =
  ## Whoever is refused cannot tell which methods there are.
  let
    log = newAsyncQueue[string]()
    server = newLocalServer(certificate)
  server.addAuthorizer bearerAuthorizer("secret")
  server.addHandlers(log)
  await server.start()
  let channel = await client.connect(server, certificate, transport)
  for rpcMethod in [Echo, Collect, Count, Chat]:
    let missing = Service & "Missing"
    for metadata in [
      @[],
      bearerMetadata("secreT"),
      bearerMetadata("Secret"),
      bearerMetadata("secre"),
      bearerMetadata("secrets"),
      @[("authorization", bytes("secret"))],
      @[("authorization", newSeq[byte]())],
      @[("other", bytes("Bearer secret"))],
    ]:
      let options = CallOptions(metadata: metadata)
      for path in [rpcMethod.path, missing]:
        let refused = expectError(
          Unauthenticated, await channel.call(path, rpcMethod.kind, options)
        )
        doAssert refused ==
          Status(code: Unauthenticated, message: "request is not authenticated"),
          $refused
    let options = CallOptions(metadata: bearerMetadata("secret"))
    doAssert (await channel.call(rpcMethod.path, rpcMethod.kind, options)) == "nobody"
    # The first of all these calls that got to a handler.
    await log.expect(@["handler " & rpcMethod.path])
    discard
      expectError(Unimplemented, await channel.call(missing, rpcMethod.kind, options))
  doAssert log.empty
  await channel.close()
  await server.stop()

proc testValues(
    client: Client, certificate: DevelopmentCertificate, transport: Transport
) {.async.} =
  ## What authorizers see, and that what they find gets to the interceptors and the handler.
  let
    log = newAsyncQueue[string]()
    server = newLocalServer(certificate)
  server.addAuthorizer do(request: AuthorizationRequest) {.async.}:
    let info = request.info
    log.add [request.path, $request.kind, $info.transport, info.peer.get.host].join(" ")
    doAssert not info.earlyData and info.priority == some(Priority(urgency: 2))
    doAssert info.timeLeft.get > ZeroDuration and info.timeLeft.get <= 1.minutes
    doAssert request.value(User).isNone and request.value(Visits).isNone
    # Also after a turn of the event loop.
    await sleepAsync(ZeroDuration)
    request.setValue(User(name: bearerToken(request.metadata)))
    request.setValue(Visits(1))
  # One that has nothing to wait for.
  server.addAuthorizer do(request: AuthorizationRequest) {.async: (raises: []).}:
    let name = request.value(User).get.name
    log.add "second " & name
    request.setValue(User(name: name & "!"))
  server.addInterceptor do(call: ServerCall) {.async.}:
    doAssert int(call.value(Visits).get) == 1
    log.add "interceptor " & call.value(User).get.name
    call.setValue(User(name: call.value(User).get.name & "?"))
  server.addHandlers(log)
  await server.start()
  let channel = await client.connect(server, certificate, transport)
  for rpcMethod in [Echo, Collect, Count, Chat]:
    for name in ["ada", "bob"]:
      let options = CallOptions(
        metadata: bearerMetadata(name),
        timeout: 1.minutes,
        priority: some(Priority(urgency: 2)),
      )
      let response = await channel.call(rpcMethod.path, rpcMethod.kind, options)
      doAssert response == name & "!?", response
      await log.expect(
        @[
          [rpcMethod.path, $rpcMethod.kind, $transport, "127.0.0.1"].join(" "),
          "second " & name,
          "interceptor " & name & "!",
          "handler " & rpcMethod.path,
        ]
      )
  doAssert log.empty
  await channel.close()
  await server.stop()

proc testEnds(
    client: Client, certificate: DevelopmentCertificate, transport: Transport
) {.async.} =
  ## The authorizer of a call that ends is cancelled, and lets it no further, whatever it does then.
  let
    log = newAsyncQueue[string]()
    server = newLocalServer(certificate)
  var kept: seq[AuthorizationRequest] ## Those that were asked about.
  server.onAuthorizerError = proc(
      request: AuthorizationRequest, error: ref CatchableError
  ) =
    log.add "error " & error.msg
  server.addAuthorizer do(request: AuthorizationRequest) {.async.}:
    kept.add request
    log.add "waiting"
    try:
      await waitForever()
    except CancelledError as error:
      # Some turns later, for which `stop` waits too.
      for _ in 0 ..< 3:
        await noCancel sleepAsync(ZeroDuration)
      log.add "cancelled"
      # One may return nonetheless.
      if request.metadata.len == 0:
        raise error
  server.addAuthorizer do(request: AuthorizationRequest) {.async.}:
    log.add "second"
  server.addHandlers(log)
  await server.start()
  let channel = await client.connect(server, certificate, transport)

  for metadata in [@[], @[("swallow", bytes("yes"))]]:
    for path in [Echo.path, Service & "Missing"]:
      for kind in [Unary, BidirectionalStreaming]:
        let options = CallOptions(metadata: metadata)
        if kind == Unary:
          let given = channel.call(path, kind, options)
          await log.expect(@["waiting"])
          await given.cancelAndWait()
        else:
          let given = channel.stream(newMethod(path, kind), options = options)
          await log.expect(@["waiting"])
          given.cancel()
        await log.expect(@["cancelled"])
        discard expectError(Cancelled, kept[^1].info)

    # Long enough to get to the authorizer before.
    let options = CallOptions(metadata: metadata, timeout: 2.seconds)
    let late = channel.call(Echo.path, Unary, options)
    await log.expect(@["waiting"])
    doAssert kept[^1].info.timeLeft.isSome
    discard expectError(DeadlineExceeded, await late)
    await log.expect(@["cancelled"])
  doAssert log.empty

  for metadata in [@[], @[("swallow", bytes("yes"))]]:
    let again = await client.connect(server, certificate, transport)
    let left = again.call(Echo.path, Unary, CallOptions(metadata: metadata))
    await log.expect(@["waiting"])
    await server.stop()
    # No turn of the event loop later.
    doAssert log.len == 1 and log.popFirstNoWait() == "cancelled"
    await left.cancelAndWait()
    await again.close()
    # The calls of the next run have the handles of this one's.
    await server.start()
    for request in kept:
      discard expectError(Cancelled, request.info)
  await channel.close()
  await server.stop()
  doAssert log.empty

proc testErrors(client: Client, certificate: DevelopmentCertificate) {.async.} =
  ## The client gets the status that an authorizer raises, and hears of nothing else that it does.
  let
    log = newAsyncQueue[string]()
    server = newLocalServer(certificate)
  server.onAuthorizerError = proc(
      request: AuthorizationRequest, error: ref CatchableError
  ) =
    log.add request.path & " " & error.msg.splitLines[0]
  server.addAuthorizer do(request: AuthorizationRequest) {.async.}:
    case request.metadata[0].value.text
    of "status":
      raise newRpcError(
        Status(
          code: PermissionDenied,
          message: "not you",
          metadata: @[("why", bytes("because"))],
          details: @[StatusDetail(typeName: "test.v1.Detail", value: @[10'u8, 1, 0])],
        )
      )
    of "ok":
      raise newRpcError(Ok, "what?")
    of "metadata":
      raise newRpcError(
        Status(code: PermissionDenied, metadata: @[("no spaces", bytes("value"))])
      )
    of "text":
      raise newRpcError(PermissionDenied, "\xff is no UTF-8")
    of "gives up":
      raise newException(CancelledError, "of its own")
    else:
      raise newException(ValueError, "a secret")
  server.addAuthorizer do(request: AuthorizationRequest) {.async.}:
    log.add "second"
  server.addHandlers(log)
  await server.start()
  let channel = await client.connect(server, certificate)
  proc call(how: string): Future[string] =
    channel.call(Echo.path, Unary, CallOptions(metadata: @[("how", bytes(how))]))

  let refused = expectError(PermissionDenied, await call("status"))
  doAssert refused.message == "not you"
  doAssert refused.metadata == @[("why", bytes("because"))]
  doAssert refused.details.len == 1 and refused.details[0].typeName == "test.v1.Detail"
  discard expectError(Unknown, await call("ok"))
  discard expectError(Internal, await call("metadata"))
  discard expectError(Internal, await call("text"))
  discard expectError(Cancelled, await call("gives up"))
  doAssert log.empty
  let failed = expectError(Internal, await call("crash"))
  doAssert "secret" notin failed.message
  await log.expect(@[Echo.path & " a secret"])
  doAssert log.empty
  await channel.close()
  await server.stop()

proc testReplay(client: Client, certificate: DevelopmentCertificate) {.async.} =
  ## A call that the client sends again, as the server does not take its compression, is authorized
  ## again, and its handler gets what the second time found.
  let
    log = newAsyncQueue[string]()
    server = newLocalServer(certificate)
    compressed = newMethod(
      Collect.path,
      ClientStreaming,
      options = MethodOptions(compressRequests: true, compressRequestStream: true),
    )
  var asked = 0
  server.addAuthorizer do(request: AuthorizationRequest) {.async.}:
    inc asked
    request.setValue(User(name: $asked))
  server.addHandlers(log)
  await server.start()
  let
    channel = await client.connect(server, certificate)
    call = channel.stream(compressed)
  doAssert await call.send(bytes("request"))
  call.finish()
  doAssert (await call.receive()) == some(bytes("2"))
  doAssert asked == 2
  await log.expect(@["handler " & Collect.path])
  doAssert log.empty
  await channel.close()
  await server.stop()

proc testEnded(certificate: DevelopmentCertificate) {.async.} =
  ## A call can end while the library takes the events, among which are both that one asks about it and
  ## that it ended. Then nobody asks.
  let server = newLocalServer(certificate)
  server.addAuthorizer do(request: AuthorizationRequest) {.async.}:
    doAssert false, "there is no such call"
  await server.start()
  server.ask Event(raw: FfiEvent(kind: evCallAuthorize, handle: high(uint64)))
  await server.stop()

proc testMistakes(certificate: DevelopmentCertificate) =
  # An unset variable must not become a token that anybody can guess.
  for token in ["", "to ken"]:
    discard expectError(InvalidArgument, bearerAuthorizer(token))
  # One that returns whether it accepts a call must not accept all of them.
  proc answers(request: AuthorizationRequest): Future[bool] {.async.} =
    return false

  proc accepts(request: AuthorizationRequest) {.async.} =
    discard

  let server = newLocalServer(certificate)
  doAssert compiles(server.addAuthorizer(accepts))
  doAssert not compiles(server.addAuthorizer(answers))

proc main() {.async.} =
  let
    certificate = newDevelopmentCertificate()
    client = newClient()
  testMistakes(certificate)
  for transport in [Quic, Qmux]:
    await client.testRefused(certificate, transport)
    await client.testValues(certificate, transport)
    await client.testEnds(certificate, transport)
  await client.testErrors(certificate)
  await client.testReplay(certificate)
  await testEnded(certificate)
  await client.close()
  echo "ok"

waitFor main()
