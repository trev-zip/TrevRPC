## The queues of the library's events, each of which a thread's event loop handles.
##
## The library's threads never run Nim code but `wake`, which touches no garbage-collected memory.

import std/[exitprocs, locks, options]
import chronos, chronos/threadsync
import ./ffi, ./options, ./status

{.push raises: [], gcsafe.}

const PollBatch = 64

type
  Event* = object ## An event of the library, which it frees once this is gone.
    raw*: FfiEvent

  EventQueue* = ref object of RootObj ## Belongs to the thread that opened it.
    raw*: ptr FfiQueue ## Nil once closed.
    signal: ThreadSignalPtr
    handling: Future[void].Raising([])
    handle: EventHandler

  EventHandler* = proc(queue: EventQueue, event: Event) {.nimcall, gcsafe, raises: [].}

  ConnectionStats* = object
    ## What the transport knows about a connection, and none for what it does not.
    transport*: Option[Transport] ## None while the channel has no connection.
    smoothedRtt*, minRtt*, latestRtt*, rttVariation*: Option[Duration]
    congestionWindow*: Option[uint64] ## In bytes.
    bytesSent*, packetsSent*, bytesLost*, packetsLost*: Option[uint64]

proc `=copy`(target: var Event, source: Event) {.error.}
proc `=destroy`(event: Event) =
  trevrpc_event_release(unsafeAddr event.raw)

# The runtime, whose threads carry every client and server of the process.

var
  runtimeLock: Lock
  runtime {.guard: runtimeLock.}: ptr FfiRuntime

initLock(runtimeLock)

proc freeRuntime() {.noconv.} =
  ## Tells the peers of what was closed so before the process exits.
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

# Queues.

proc handleBatch(queue: EventQueue): bool =
  ## Handles the events that arrived, or as many of them as a batch has, and says whether there may be
  ## more.
  var
    events {.noinit.}: array[PollBatch, FfiEvent]
    count: csize_t
  let polled = trevrpc_queue_poll(queue.raw, addr events[0], PollBatch, 0, addr count)
  doAssert polled == resOk, "trevrpc_queue_poll: " & $polled
  for index in 0 ..< int(count):
    queue.handle(queue, Event(raw: events[index]))
  count == PollBatch

proc run(queue: EventQueue) {.async: (raises: []).} =
  ## Handles the events until the queue is closed, whose `closeQueue` waits for this to end. It may be
  ## open again by then, with another task that does this.
  let
    raw = queue.raw
    signal = queue.signal
  try:
    while true:
      await signal.wait()
      if queue.raw != raw:
        break
      while queue.handleBatch():
        # Peers can have events come faster than they are handled, which must not keep the event loop
        # from anything else.
        await sleepAsync(ZeroDuration)
        if queue.raw != raw:
          return
  except CancelledError:
    discard
  except AsyncError as error:
    raiseAssert "waiting for TrevRPC's events failed: " & error.msg

{.push stackTrace: off.}
proc wake(context: pointer) {.cdecl.} =
  ## Runs on the library's threads.
  discard cast[ThreadSignalPtr](context).fireSync()

{.pop.}

proc open*(queue: EventQueue, handle: EventHandler) {.raises: [RpcError].} =
  ## Has this thread's event loop handle the events with `handle`.
  let raw = newQueue()
  queue.signal = ThreadSignalPtr.new().valueOr:
    trevrpc_queue_free(raw)
    raise newRpcError(Internal, "no signal for TrevRPC's events: " & error)
  queue.raw = raw
  queue.handle = handle
  discard trevrpc_queue_set_wake(raw, wake, queue.signal)
  queue.handling = queue.run()

proc closeQueue*(queue: EventQueue) {.async: (raises: []).} =
  ## Ends everything in the queue, whose events are no longer handled.
  let
    raw = queue.raw
    signal = queue.signal
  if raw.isNil:
    return
  queue.raw = nil
  # Not by cancelling it. On Windows, chronos frees what a cancelled wait for a signal has, even if the
  # event loop is about to use that because the signal came just before.
  discard signal.fireSync().expect("a signal can be fired")
  await noCancel queue.handling
  # Nothing calls `wake` after this.
  trevrpc_queue_free(raw)
  discard signal.close()

# What events and structs have in them.

proc entries*(items: ptr UncheckedArray[FfiMetadata], len: csize_t): Metadata =
  for index in 0 ..< int(len):
    result.add (items[index].key.copyText, items[index].value.copy)

proc headers*(event: Event): Metadata =
  entries(event.raw.headers, event.raw.headers_len)

proc status*(event: Event): Status =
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

proc toCount(value: uint64): Option[uint64] =
  if value == unknown:
    none(uint64)
  else:
    some(value)

proc toDuration*(nanos: uint64): Option[Duration] =
  if nanos == unknown:
    none(Duration)
  else:
    some(nanoseconds(int64(nanos)))

proc toStats*(stats: FfiStats): ConnectionStats =
  ConnectionStats(
    transport:
      if stats.transport == 0:
        none(Transport)
      else:
        some(Transport(stats.transport)),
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

proc toAddress*(address: array[16, byte], len, port: uint32): Option[TransportAddress] =
  var peer: TransportAddress
  case len
  of 4:
    peer = TransportAddress(family: AddressFamily.IPv4, port: Port(port))
    copyMem(addr peer.address_v4[0], unsafeAddr address[0], 4)
  of 16:
    peer = TransportAddress(family: AddressFamily.IPv6, port: Port(port))
    copyMem(addr peer.address_v6[0], unsafeAddr address[0], 16)
  else:
    return none(TransportAddress)
  some(peer)

proc check*(res: FfiResult, ended: string) {.raises: [RpcError].} =
  ## Raises unless `res` is a success. `ended` says what a handle that is gone means.
  case res
  of resOk:
    discard
  of resInvalidArgument:
    raise newRpcError(InvalidArgument, "TrevRPC refused an argument")
  of resEnded:
    raise newRpcError(Cancelled, ended)
  of resNotConnected:
    raise newRpcError(Unavailable, "the channel is not connected")
  of resWouldBlock, resFinished, resInternal:
    raise newRpcError(Internal, "TrevRPC: " & $res)
