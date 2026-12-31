## Streaming calls of encoded messages, which clients and servers have in common.

import std/[options, tables]
import chronos
import ./events, ./ffi, ./options, ./status

{.push raises: [], gcsafe.}

type
  Batch = object ## Messages of the library, which it frees once this is gone.
    raw: FfiMessages
    next: csize_t ## The next one to hand out.

  CallQueue* = ref object of EventQueue ## A queue with calls in it.
    calls*: Table[uint64, Call]
    idles*: bool
      ## Whether requests have an idle timeout, for which the library has to know when a handler waits.

  Call* = ref object of RootObj ## A call, of a client or to a server.
    queue*: CallQueue ## Private, as are the others that only the package uses.
    handle*: uint64
    ended*: Option[Status] ## How the call ended.
    finished*: Option[Status] ## How the messages that this side receives ended.
    changed*: AsyncEvent ## Fires for messages, headers and ends.
    writable: AsyncEvent ## Fires for room and for the end.
    batch: Batch ## The messages that were taken, but not received yet.
    readable: bool ## Whether the library has more to take.
    receivers: int ## How many wait for a message, if the queue `idles`.
    begun*: bool ## Whether a message arrived, also if it was received since.
    unreadable: bool
      ## Whether a message made no sense, so that later ones are not taken.
    sending: AsyncLock
      ## Held by a send that waits for room, so that later ones stay behind it. Nil until one does.

  TimedMessage* = object
    ## A message, and when it arrived, since the call started. The times are only there if the call
    ## has `messageTiming`.
    body*: seq[byte]
    firstByteAt*, lastByteAt*: Option[Duration]
    wireSize*: int ## The bytes of the message as it was sent.
    laterBytes*: int
      ## The bytes of it that arrived after the read that brought its first one.

  SendResult* = enum
    Sent
    Full ## The call has not opened yet, or has no room now.
    Ended ## The call takes no more messages.

proc `=copy`(target: var Batch, source: Batch) {.error.}
proc `=destroy`(batch: Batch) =
  trevrpc_messages_release(unsafeAddr batch.raw)

proc failed*[T](error: ref RpcError): Future[T].Raising([CancelledError, RpcError]) =
  ## What a proc returns that failed before it had to wait.
  result = Future[T].Raising([CancelledError, RpcError]).init("trevrpc.failed")
  result.fail(error)

proc init*(call: Call, queue: CallQueue) =
  ## Sets the call up, which joins the queue once it has a handle.
  call.queue = queue
  call.changed = newAsyncEvent()
  call.writable = newAsyncEvent()

proc lastReceived*(call: Call, status: Status) =
  ## The peer finished its messages, or they failed.
  if call.finished.isNone:
    call.finished = some(status)
  call.changed.fire()

proc lastSent*(call: Call) =
  ## Sends that wait for room hear that there will be none.
  call.writable.fire()

proc over*(call: Call, status: Status) =
  ## The call ended.
  call.ended = some(status)
  call.lastReceived(status)
  call.lastSent()

proc overAll*(queue: CallQueue, status: Status) =
  ## Every call ended.
  for call in queue.calls.values:
    call.over(status)
  queue.calls.clear()

proc handleCall*(queue: CallQueue, event: Event) =
  ## Handles the events that calls of clients and to servers have in common.
  queue.calls.withValue(event.raw.handle, call):
    case event.raw.kind
    of evReadable:
      call.readable = true
      call.changed.fire()
    of evSendReady:
      call.writable.fire()
    of evRequestsEnded:
      call[].lastReceived(event.status)
    else:
      discard

proc isOpen*(call: Call): bool =
  ## Whether the library may still know the call. One that ended is over for good, though a server
  ## that is started again gives its handle to another.
  call.ended.isNone and not call.queue.raw.isNil

proc trySend*(
    call: Call, message: openArray[byte], options = MessageOptions()
): SendResult =
  ## Sends an encoded message if the call has room now.
  if not call.isOpen:
    return Ended
  var native = FfiMessageOptions(group: options.group, layer: options.layer)
  if options.urgency.isSome:
    native.has_urgency = 1
    native.urgency = options.urgency.get.urgencyOf
  let sent = trevrpc_call_send(call.queue.raw, call.handle, message.view, addr native)
  case sent
  of resOk:
    Sent
  of resWouldBlock:
    Full
  of resEnded, resFinished:
    Ended
  of resInvalidArgument, resNotConnected, resInternal:
    raiseAssert "trevrpc_call_send: " & $sent

proc sendNow*(
    call: Call, message: openArray[byte], options: MessageOptions
): SendResult =
  ## As `trySend`, but there is no room for one that would overtake sends that wait.
  if call.sending.isNil or not call.sending.locked:
    call.trySend(message, options)
  else:
    Full

proc sendWaiting*(
    call: Call, message: seq[byte], options: MessageOptions
): Future[bool] {.async: (raises: [CancelledError]).} =
  if call.sending.isNil:
    call.sending = newAsyncLock()
  await call.sending.acquire()
  defer:
    call.sending.release2()
  while true:
    call.writable.clear()
    case call.trySend(message, options)
    of Sent:
      return true
    of Ended:
      return false
    of Full:
      await call.writable.wait()

proc send*(
    call: Call, message: seq[byte], options = MessageOptions()
): Future[bool] {.async: (raises: [CancelledError], raw: true).} =
  ## Sends an encoded message once the call has room, in the order of the sends. Returns false when
  ## the call takes no more messages; `receive` of a client then says why. Cancelled, it did not send
  ## it.
  let sent = call.sendNow(message, options)
  if sent == Full:
    return call.sendWaiting(message, options)
  result = Future[bool].Raising([CancelledError]).init("trevrpc.send")
  result.complete(sent == Sent)

proc supersede*(call: Call, beforeGroup = 0'u64, fromLayer = 0'u8) =
  ## Abandons the messages that are not fully sent yet and that newer ones replace: those of the
  ## groups below `beforeGroup`, and those of `fromLayer` and above, or all without either. Call it
  ## before sending the newer one.
  if call.isOpen:
    discard trevrpc_call_supersede(call.queue.raw, call.handle, beforeGroup, fromLayer)

proc setPriority*(call: Call, priority: Priority) =
  ## Changes the priority of a client's call that has `priorityUpdates`, or of the responses of a call
  ## to a server.
  if call.isOpen:
    discard trevrpc_call_set_priority(
      call.queue.raw,
      call.handle,
      priority.urgency.urgencyOf,
      uint32(priority.incremental),
    )

proc take*(call: Call): bool =
  ## Makes `batch.next` the next message, if there is one now.
  if call.unreadable:
    return false
  while call.batch.next >= call.batch.raw.len:
    if not call.readable or not call.isOpen:
      return false
    call.readable = false
    call.batch = Batch()
    # It may have ended since, which its last event says.
    discard trevrpc_call_receive(call.queue.raw, call.handle, addr call.batch.raw)
    if call.batch.raw.len > 0:
      call.begun = true
  true

proc setAwaited(call: Call, awaited: bool) =
  ## Tells the library, which reads ahead, whether somebody waits for the next message.
  if call.isOpen:
    # An HTTP request has no idle timeout, and refuses this.
    discard trevrpc_call_await(call.queue.raw, call.handle, uint32(awaited))

proc waitAwaited(call: Call) {.async: (raises: [CancelledError]).} =
  ## Waits for `changed`, which the idle timeout of the requests counts.
  inc call.receivers
  call.setAwaited(true)
  try:
    await call.changed.wait()
  except CancelledError as error:
    # Others may still wait.
    if call.receivers == 1:
      call.setAwaited(false)
    raise error
  finally:
    dec call.receivers

proc arrived*(
    call: Call
): Future[bool] {.async: (raises: [CancelledError, RpcError]).} =
  ## Waits until `take` has a message. False after the last one, unless they failed.
  while not call.take():
    if call.finished.isSome:
      if call.finished.get.code != Ok:
        raise newRpcError(call.finished.get)
      return false
    call.changed.clear()
    if call.queue.idles:
      await call.waitAwaited()
    else:
      await call.changed.wait()
  true

proc next*(call: Call): FfiMessage =
  ## The message that `take` found. Its body is there until the next `take`.
  result = call.batch.raw.items[call.batch.next]
  inc call.batch.next

proc stopReading*(call: Call, status: Status) =
  ## The last message made no sense. Whoever receives after it hears that too, not the one behind it.
  call.batch = Batch()
  call.unreadable = true
  call.finished = some(status)
  call.changed.fire()

proc receive*(
    call: Call
): Future[Option[seq[byte]]] {.async: (raises: [CancelledError, RpcError]).} =
  ## The next encoded message, or none after the last one. A client's call has responses, of which a
  ## client-streaming one has one, and raises how it failed. A call to a server has requests, and
  ## raises when these failed. Cancelled, it loses no message.
  # Another `receive` may take the message first that this one was woken for.
  while not call.take():
    if not await call.arrived():
      return none(seq[byte])
  some(call.next.body.copy)

proc receiveTimed*(
    call: Call
): Future[Option[TimedMessage]] {.async: (raises: [CancelledError, RpcError]).} =
  ## As `receive`, with when the message arrived, for a call that has `messageTiming`.
  while not call.take():
    if not await call.arrived():
      return none(TimedMessage)
  let message = call.next
  some(
    TimedMessage(
      body: message.body.copy,
      firstByteAt: message.first_byte_at.toDuration,
      lastByteAt: message.last_byte_at.toDuration,
      wireSize: int(message.wire_size),
      laterBytes: int(message.later_bytes),
    )
  )
