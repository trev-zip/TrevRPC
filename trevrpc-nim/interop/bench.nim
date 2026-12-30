## The client of the load benchmarks, `bench` in bench/README.md, which runs one cell and prints its
## result as a line of JSON. Every worker runs on the one event loop, and the connections on the
## library's threads.

import std/[json, options, strutils]
import chronos
import trevrpc
import ./[clocks, protos]
import ./bench/[payloads, settings, tallies, workloads]

const
  connectTimeout = 10.seconds
  grace = 10.seconds
    ## How long operations that still run after the window may take before they are cancelled.

proc complain(message: string) =
  stderr.writeLine "bench: ", message.replace("\n", " ")

proc channelOptions(settings: Settings): ChannelOptions {.raises: [IOError].} =
  result = ChannelOptions(
    serverName: settings.serverName,
    rootCertificates: readFile(settings.rootCertificates),
    onlyRootCertificates: true,
    transport: settings.transport,
    tcpHost: settings.tcpAddress.host,
    tcpPort: settings.tcpAddress.port,
    connectTimeout: connectTimeout,
    dictionaries: interopDictionaries(settings.dictionary),
    noFieldCompression: settings.compression == Compression.StreamZstd,
    earlyData: settings.scenario == Scenario.FirstCallEarly,
    validateRequests: settings.clientValidation,
    minQuicConnections: uint32(settings.minQuicConnections),
    maxQuicConnections: uint32(settings.maxQuicConnections),
  )
  if settings.scenario in bulkScenarios:
    # The bulk call must share its connection with the paced calls.
    result.minQuicConnections = 1
    result.maxQuicConnections = 1
  if settings.metadataSize > 0 and settings.metadataScope == MetadataScope.Connection:
    result.metadata = @[entry(padKey, repeat('x', settings.metadataSize))]

proc measure(
    settings: Settings, channels: seq[RpcChannel], connect: Connector
): Future[JsonNode] {.async.} =
  let
    start = Moment.now() + fseconds(settings.warmup)
    finish = start + fseconds(settings.duration)
    run = Run(
      settings: settings,
      start: start,
      finish: finish,
      startUnixUs: wallMicros() + (start - Moment.now()).microseconds,
    )
    bulkMessages = new int
  if settings.timelineMs > 0:
    run.timeline = newTimeline(start, finish - start, settings.timelineMs)
  # TCP counts no bytes. Those of the bulk calls and frames would say nothing.
  if settings.transport == Quic and
      settings.scenario notin bulkScenarios + liveScenarios + firstCallScenarios:
    run.sampler = newWireSampler(channels.len) do(channel: int) -> uint64:
      try:
        let wire = channels[channel].wire
        wire.bytesSent + wire.bytesReceived
      except RpcError:
        0

  var working, bulks: seq[Future[void]]
  if settings.scenario in bulkScenarios:
    for channel in channels:
      bulks.add run.bulk(channel, bulkMessages)
  for index in 0 ..< settings.concurrency:
    run.workers.add Worker()
  for index, worker in run.workers:
    let channel =
      if channels.len > 0:
        channels[index mod channels.len]
      else:
        nil
    working.add run.work(
      worker, channel, connect, newPayload(settings.payload, settings.size, index)
    )
  await sleepAsync(start - Moment.now())
  run.observe(Moment.now())
  await sleepAsync(finish - Moment.now())
  run.observe(Moment.now())
  discard await allFutures(working).withTimeout(grace)
  for running in working & bulks:
    if not running.finished:
      await running.cancelAndWait()
  # They fail only when something is wrong with this program.
  for ended in working & bulks:
    if ended.failed:
      raise ended.error

  run.reportFailures()
  run.summarize(toLowerAscii($settings.transport), bulkMessages[])

proc runBench*(settings: Settings): Future[bool] {.async.} =
  ## Runs the cell and prints its result. Whether there is one.
  let
    client = newClient()
    options = settings.channelOptions
    url = "https://" & settings.address

  proc connect(session: Session): Future[RpcChannel] {.async.} =
    var own = options
    own.session = session
    # Each call has a connection of its own, which is this one.
    own.maxQuicConnections = 1
    await client.connect(url, own)

  try:
    var channels: seq[RpcChannel]
    if settings.scenario notin firstCallScenarios:
      # Each has an endpoint and connections of its own.
      for _ in 1 .. settings.connections:
        channels.add await client.connect(url, options)
      for channel in channels:
        let transport = channel.stats.transport
        if transport.isNone:
          complain("could not connect: a channel lost its connection again")
          return false
        if transport.get != settings.transport:
          complain(
            "connected over " & $transport.get & " instead of " & $settings.transport
          )
          return false
    echo await settings.measure(channels, connect)
    flushFile(stdout)
    return true
  except RpcError as error:
    complain("could not connect: " & error.msg)
  except CatchableError as error:
    complain(error.msg)
  finally:
    await client.close()
