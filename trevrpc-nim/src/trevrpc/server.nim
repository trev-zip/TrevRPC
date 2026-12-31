## The server, whose handlers run on the event loop of the thread that starts it, or on threads of their
## own.

import std/options
import chronos
import
  ./certificates, ./events, ./ffi, ./handlers, ./options, ./status, ./threads, ./values

{.push raises: [], gcsafe.}

type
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

  Run = ref object
    ## A server from a start to its end. Whoever waits for something of it keeps this, as the server may
    ## have been started again when they go on.
    listening: bool
    ended: Option[Status]
    changed: AsyncEvent

  Server* = ref object of Handlers ## Takes calls. Register its handlers before `start`.
    options: ServerOptions
    setUp: SetUp ## What sets up the handlers of its threads, if it has any.
    threadCount: int
    threads: Threads ## Nil without them, or while it is stopped.
    id: uint64
    serving: bool ## Whether `id` is that of a server in the library.
    run: Run ## The last one, or the one that the next start begins.
    stopping: Future[void].Raising([]) ## Nil unless the server is being stopped.
    stops: uint64 ## How often `stop` was called.
    udpPort, tcpPort: uint16
    onCallStarted*, onCallFinished*: CallReporter
      ## Hear of every call, also of those that are refused or whose method the server does not have, on
      ## the event loop of the thread that starts the server. Set them before `start`: what nobody hears
      ## of is not reported, which saves some time.

proc newServer*(options: ServerOptions): Server =
  ## A server that listens once it is started, on the event loop of the thread that starts it.
  Server(
    options: options,
    validatesRequests: options.validateRequests,
    idles: options.streamIdleTimeout.boundMs notin [0'u32, noBound],
    run: Run(changed: newAsyncEvent()),
  )

proc newThreadedServer(options: ServerOptions, threads: int, setUp: SetUp): Server =
  result = newServer(options)
  result.elsewhere = true
  result.threadCount = threads
  result.setUp = setUp

proc newServer*(
    options: ServerOptions,
    threads: Positive,
    setUp: proc(handlers: Handlers) {.nimcall, gcsafe, raises: [CatchableError].},
): Server =
  ## A server whose handlers run on this many threads of their own, so that calls go past one that
  ## computes for long:
  ##
  ## ```nim
  ## let server = newServer(options, threads = 4) do(handlers: Handlers):
  ##   handlers.handle(GreeterGreet, greet)
  ## ```
  ##
  ## `start` calls `setUp` on each of them, which gives it its handlers, authorizers and interceptors, the
  ## same ones on each. What `setUp` makes belongs to its thread, so threads share no garbage-collected
  ## memory: it is no closure, and the compiler refuses one that uses a global variable with such memory.
  ## It may `waitFor` something. What it raises, `start` does.
  ##
  ## A call stays on its thread. It goes to the one that has the least to do.
  newThreadedServer(options, threads, newSetUp(setUp))

proc newServer*[T](
    options: ServerOptions,
    threads: Positive,
    argument: T,
    setUp: proc(handlers: Handlers, argument: T) {.
      nimcall, gcsafe, raises: [CatchableError]
    .},
): Server =
  ## As above, for a `setUp` that needs to know something, such as the settings of the program. Each thread
  ## gets a copy of `argument`, which must be values all the way down: no `ref` and no closure, which
  ## threads would share. A pointer is for the program to look after.
  when not T.isValue:
    {.
      error: "the threads of a server would share a ref or a closure that is in " & $T
    .}
  newThreadedServer(options, threads, newSetUp(setUp, argument))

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
  else:
    server.handleEvent(event)

proc stopSoon*(handlers: Handlers) =
  ## Has the server stop that these are the handlers of, without waiting for it: from a handler, which
  ## `stop` would wait for, or from any other proc of its thread. Whoever waits in `join` hears of that,
  ## and calls `stop` for the rest. A `start` that waits for the server's threads or to listen raises
  ## instead, as it does for `stop`. One that still waits for an earlier `stop` goes on.
  if handlers of Server:
    let server = Server(handlers)
    if server.serving:
      discard trevrpc_server_stop(server.raw, server.id)
    elif not server.threads.isNil:
      server.threads.stopServer()
  else:
    stopServer()

# Servers.

proc startServing(
    server: Server, registered: Registered, queues: seq[ptr FfiQueue]
) {.raises: [RpcError].} =
  ## Without `queues`, the server's own has the calls. Its events are only handled once this returned to
  ## the event loop.
  let options = server.options
  var routes = newSeqOfCap[FfiRoute](registered.methods.len)
  for index, rpcMethod in registered.methods:
    var native = FfiRoute(`method`: rpcMethod.raw, user_data: uint64(index))
    if rpcMethod.priority.isSome:
      native.has_priority = 1
      native.urgency = rpcMethod.priority.get.urgency.urgencyOf
      native.incremental = uint32(rpcMethod.priority.get.incremental)
    routes.add native
  let
    origins = options.allowedOrigins.views
    udpProxies = options.trustedUdpProxies.views
    tcpProxies = options.trustedTcpProxies.views
    views = options.dictionaries.view
    named = options.namedCertificates.view
    clients = options.clientCertificates.get(ClientCertificates())
  var native = FfiServerOptions(
    address: options.address.view,
    port: options.port,
    tcp_port: options.tcpPort,
    no_tcp: uint32(options.noTcp),
    certificate: options.certificate.view,
    private_key: options.privateKey.view,
    named_certificates: FfiNamedCertificates(named.first),
    named_certificates_len: csize_t(named.len),
    certificate_later: uint32(options.certificateLater),
    development_certificate: options.developmentCertificate.raw,
    verify_clients: uint32(options.clientCertificates.isSome),
    client_authorities: clients.authorities.view,
    optional_client_certificates: uint32(clients.optional),
    routes: routes.first,
    routes_len: csize_t(routes.len),
    queues: FfiQueues(queues.first),
    queues_len: csize_t(queues.len),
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
    http_requests: uint32(registered.http),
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
    authorize: uint32(registered.authorizers > 0),
    report_starts: uint32(not server.onCallStarted.isNil),
    report_ends: uint32(not server.onCallFinished.isNil),
  )
  trevrpc_server_start(server.raw, addr native, addr server.id).check("")
  server.serving = true

proc stopped(run: Run) {.async: (raises: [CancelledError]).} =
  while run.ended.isNone:
    run.changed.clear()
    await run.changed.wait()

proc stopOnce(server: Server) {.async: (raises: []).} =
  if server.serving:
    discard trevrpc_server_stop(server.raw, server.id)
    await noCancel server.run.stopped()
    server.serving = false
  let threads = server.threads
  if not threads.isNil:
    # A `start` that waits for them gives up.
    threads.wake()
    await threads.finish()
    server.threads = nil
  await server.finishAll()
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

proc setUpThreads(
    server: Server, stops: uint64
): Future[Registered] {.async: (raises: [CancelledError, RpcError]).} =
  ## Has the threads of the server set up their handlers.
  let threads = startThreads(
    server.threadCount, server.setUp, server.validatesRequests, server.idles
  )
  server.threads = threads
  while not threads.areReady:
    await threads.change()
    # From then on, the threads are for whoever stops the server.
    if server.stops != stops:
      raise newRpcError(Cancelled, "the server was stopped")
  threads.check()

proc giveUp(server: Server, run: Run, stops: uint64) {.async: (raises: []).} =
  ## Ends what a start began, unless somebody else does or did, after whom another one may have begun.
  if server.stops != stops:
    if not server.stopping.isNil:
      await noCancel server.stopping
  elif server.threads.isNil and (not server.serving or run.ended.isSome):
    # There is only the queue, whose end the next start need not wait for.
    server.serving = false
    await server.closeQueue()
  else:
    await server.stop(run)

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
  doAssert not server.elsewhere or
    (server.onError.isNil and server.onAuthorizerError.isNil),
    "the set-up proc of a server's threads has to set onError and onAuthorizerError"
  # One that did not end never began, and somebody may wait for it.
  if server.run.ended.isSome:
    server.run = Run(changed: newAsyncEvent())
  let run = server.run
  try:
    server.open(handle)
    if not server.elsewhere:
      server.startServing(server.registered, @[])
    else:
      let registered = await server.setUpThreads(stops)
      # The event loop may have done something else between the end of that and this.
      if server.stops != stops:
        raise newRpcError(Cancelled, "the server was stopped")
      server.threads.serve(
        server.raw,
        proc(): uint64 {.raises: [RpcError].} =
          server.startServing(registered, server.threads.queues)
          server.id,
      )
    while not run.listening and run.ended.isNone:
      run.changed.clear()
      await run.changed.wait()
  except CancelledError as error:
    await server.giveUp(run, stops)
    raise error
  except RpcError as error:
    await server.giveUp(run, stops)
    raise error
  if not run.listening:
    await server.giveUp(run, stops)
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
    server: Server,
    certificate, privateKey: string,
    namedCertificates: seq[NamedCertificate] = @[],
) {.raises: [RpcError].} =
  ## Presents other certificates, in PEM, to the clients that connect from now on, and once the server is
  ## started again. They take the place of all that it has, so give it the named ones that stay, too. A
  ## server that is running refuses them if one is invalid, and keeps those it has.
  server.checkOwnCertificate()
  if server.serving:
    let
      named = namedCertificates.view
      replaced = trevrpc_server_set_certificate(
        server.raw,
        server.id,
        certificate.view,
        privateKey.view,
        FfiNamedCertificates(named.first),
        csize_t(named.len),
      )
    if replaced == resInvalidArgument:
      raise newRpcError(InvalidArgument, "invalid certificate, private key or name")
    replaced.check("the server is stopped")
  server.options.certificate = certificate
  server.options.privateKey = privateKey
  server.options.namedCertificates = namedCertificates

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
  if server.serving:
    # One that ended answers none.
    discard trevrpc_server_remove_challenge(server.raw, server.id, serverName.view)
