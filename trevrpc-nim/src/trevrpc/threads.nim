## The threads of a server that has several for its handlers: each has an event loop, a queue of the
## library, and handlers of its own, which a proc of the program sets up there.
##
## Garbage-collected memory stays with its thread. What threads have in common is a `Crew`, whose
## strings and seqs one of them writes while no other looks, or holds its lock. It is freed once all of
## the threads are done, which end together, so that none uses what another had allocated and took along.

import std/locks
import chronos, chronos/threadsync
import ./events, ./ffi, ./handlers, ./status

when defined(posix):
  from std/posix import nil

{.push raises: [], gcsafe.}

type
  SetUp* = object ## What a program sets up the handlers of a thread with.
    run: proc(handlers: Handlers, setUp, argument: pointer) {.
      nimcall, gcsafe, raises: [CatchableError]
    .}
    setUp: pointer ## The program's proc.
    argument: pointer ## Points into `kept`. Threads make a copy of it.
    kept: RootRef

  Argument[T] = ref object of RootObj
    value: T

  Shared = object ## Something that the handlers of all threads use.
    value: pointer
    free: FreeShared

  FreeShared* = proc(value: pointer) {.nimcall, gcsafe, raises: [].}

  Member = object
    crew: ptr Crew
    thread: Thread[ptr Member]
    started: bool ## Whether the system had a thread for it.
    queue: ptr FfiQueue ## Nil if its set-up failed.
    told: ThreadSignalPtr ## Fires when its handlers are to end.
    failure: Status
    registered: Registered

  Crew = object
    setUp: SetUp ## Without `kept`, which stays with the thread that made it.
    validates, idles: bool ## What the handlers of each thread are told.
    lock: Lock
    freed: Cond ## Signaled once `isFreed`.
    isFreed: bool ## Whether the threads may end, as what is shared is gone.
    heard: ThreadSignalPtr ## Fires when one of the next two changed.
    ready, done: int ## How many threads tried to set up their handlers, and ended these.
    server: uint64
    serving: ptr FfiQueue ## The queue of `server`, or nil while there is none.
    isStopped: bool ## Whether it was to stop before it was there, and must not start.
    shared: seq[Shared]
    members: seq[Member] ## Which does not grow, so that they stay where they are.

  Threads* = ref object ## Those of a server, as the thread that started it has them.
    crew: ptr Crew
    kept: RootRef
    changed: AsyncEvent
    listening: Future[void].Raising([])

var
  crew {.threadvar.}: ptr Crew ## Of a thread that has handlers of a server.
  settingUp {.threadvar.}: bool
  sharing {.threadvar.}: int ## How many things this thread's set-up shares by now.

proc newSetUp*[T](
    setUp: proc(handlers: Handlers, argument: T) {.
      nimcall, gcsafe, raises: [CatchableError]
    .},
    argument: T,
): SetUp =
  proc run(
      handlers: Handlers, setUp, argument: pointer
  ) {.nimcall, raises: [CatchableError].} =
    # A copy of this thread's, while others may make theirs.
    let own = cast[ptr T](argument)[]
    cast[proc(handlers: Handlers, argument: T) {.
      nimcall, gcsafe, raises: [CatchableError]
    .}](setUp)(handlers, own)

  let kept = Argument[T](value: argument)
  SetUp(run: run, setUp: cast[pointer](setUp), argument: addr kept.value, kept: kept)

proc newSetUp*(
    setUp: proc(handlers: Handlers) {.nimcall, gcsafe, raises: [CatchableError].}
): SetUp =
  proc run(
      handlers: Handlers, setUp, argument: pointer
  ) {.nimcall, raises: [CatchableError].} =
    cast[proc(handlers: Handlers) {.nimcall, gcsafe, raises: [CatchableError].}](setUp)(
      handlers
    )

  SetUp(run: run, setUp: cast[pointer](setUp))

# What a thread does.

proc sharedBySetUps*(
    make: proc(): pointer {.gcsafe, raises: [].}, free: FreeShared
): pointer =
  ## What the threads of a server have in common that call this at the same place of their set-up, of
  ## which the first one makes it. Nil if this is no such thread, or it is set up already. It has to
  ## bring its own lock, and `free` runs once the handlers of all threads ended.
  if not settingUp:
    return nil
  withLock crew.lock:
    if sharing == crew.shared.len:
      crew.shared.add Shared(value: make(), free: free)
    doAssert crew.shared[sharing].free == free,
      "the set-up proc of a server must do the same on each thread"
    result = crew.shared[sharing].value
  inc sharing

proc stopServer(crew: ptr Crew) =
  if crew.isNil:
    return
  withLock crew.lock:
    if crew.serving.isNil:
      crew.isStopped = true
    else:
      discard trevrpc_server_stop(crew.serving, crew.server)

proc stopServer*() =
  ## Stops the server that this thread has handlers of, without waiting for it. One that still waits for
  ## the threads does not start.
  crew.stopServer()

proc tell(crew: ptr Crew, count: var int) =
  withLock crew.lock:
    inc count
  discard crew.heard.fireSync().expect("the signal is open while there are threads")

proc closeEventLoop() =
  ## Gives back what this thread's event loop has of the system. It would refuse to, by a defect, if the
  ## program left something open that it waits for.
  when not compileOption("panics"):
    try:
      discard closeThreadDispatcher()
    except AssertionDefect:
      discard

proc handle(queue: EventQueue, event: Event) =
  Handlers(queue).handleEvent(event)

proc prepare(member: ptr Member, handlers: Handlers) {.raises: [CatchableError].} =
  let setUp = addr member.crew.setUp
  settingUp = true
  try:
    setUp.run(handlers, setUp.setUp, setUp.argument)
  finally:
    settingUp = false
  member.registered = handlers.registered
  let told = ThreadSignalPtr.new().valueOr:
    raise newRpcError(ResourceExhausted, "no signal for a thread: " & error)
  try:
    handlers.open(handle)
  except RpcError as error:
    discard told.close()
    raise error
  member.told = told
  member.queue = handlers.raw

proc serveUntil(
    handlers: Handlers, told: ThreadSignalPtr
) {.async: (raises: [CancelledError, AsyncError]).} =
  await told.wait()
  await handlers.finishAll()

proc work(member: ptr Member) {.thread.} =
  crew = member.crew
  block:
    let handlers = Handlers(validatesRequests: crew.validates, idles: crew.idles)
    try:
      member.prepare(handlers)
    except RpcError as error:
      member.failure = error.status
      if member.failure.code == Ok:
        member.failure.code = Unknown
    except CatchableError as error:
      member.failure = Status(
        code: Internal,
        message:
          "setting up the handlers of a thread failed: " & error.msg & " [" & $error.name &
          "]",
      )
    crew.tell(crew.ready)
    if not member.queue.isNil:
      try:
        waitFor handlers.serveUntil(member.told)
      except CancelledError, AsyncError:
        raiseAssert "waiting for the end of a server failed: " & getCurrentExceptionMsg()
      discard member.told.close()
  crew.tell(crew.done)
  withLock crew.lock:
    while not crew.isFreed:
      crew.freed.wait(crew.lock)
  # What this thread allocated goes with it.
  reset(member.failure)
  reset(member.registered)
  closeEventLoop()
  GC_fullCollect()

# What the thread does that starts the server.

template withSignalsBlocked(body: untyped) =
  ## Threads that are started in `body` leave the signals of the process to others, as the library's do:
  ## to whoever waits for one, also from now on.
  when defined(posix):
    var signals, before: posix.Sigset
    discard posix.sigfillset(signals)
    for fault in [
      posix.SIGABRT, posix.SIGBUS, posix.SIGFPE, posix.SIGILL, posix.SIGSEGV,
      posix.SIGSYS, posix.SIGTRAP,
    ]:
      discard posix.sigdelset(signals, fault)
    discard posix.pthread_sigmask(posix.SIG_BLOCK, signals, before)
    try:
      body
    finally:
      var ignored: posix.Sigset
      discard posix.pthread_sigmask(posix.SIG_SETMASK, before, ignored)
  else:
    body

proc free(crew: ptr Crew) =
  discard crew.heard.close()
  deinitLock(crew.lock)
  deinitCond(crew.freed)
  reset(crew[])
  deallocShared(crew)

proc areReady*(threads: Threads): bool =
  ## Whether each of them has its handlers, or failed.
  withLock threads.crew.lock:
    result = threads.crew.ready == threads.crew.members.len

proc areDone(threads: Threads): bool =
  withLock threads.crew.lock:
    result = threads.crew.done == threads.crew.members.len

proc stopServer*(threads: Threads) =
  ## As above, from the thread that starts the server.
  threads.crew.stopServer()

proc wake*(threads: Threads) =
  ## Has those that wait for `change` look again.
  threads.changed.fire()

proc change*(threads: Threads) {.async: (raises: [CancelledError]).} =
  ## Until one of the threads is ready or done, or `wake`. Look first whether there is something to wait
  ## for.
  threads.changed.clear()
  await threads.changed.wait()

proc listen(threads: Threads) {.async: (raises: []).} =
  while not threads.areDone:
    try:
      await noCancel threads.crew.heard.wait()
    except AsyncError as error:
      raiseAssert "waiting for the threads of a server failed: " & error.msg
    threads.wake()

proc startThreads*(
    count: int, setUp: SetUp, validatesRequests, idles: bool
): Threads {.raises: [RpcError].} =
  ## Starts the threads, which set up their handlers.
  let heard = ThreadSignalPtr.new().valueOr:
    raise newRpcError(ResourceExhausted, "no signal for a server's threads: " & error)
  let crew = createShared(Crew)
  crew.setUp = SetUp(run: setUp.run, setUp: setUp.setUp, argument: setUp.argument)
  crew.validates = validatesRequests
  crew.idles = idles
  crew.heard = heard
  initLock(crew.lock)
  initCond(crew.freed)
  crew.members = newSeq[Member](count)
  result = Threads(crew: crew, kept: setUp.kept, changed: newAsyncEvent())
  withSignalsBlocked:
    for index in 0 ..< count:
      let member = addr crew.members[index]
      member.crew = crew
      try:
        member.thread.createThread(work, member)
        member.started = true
      except ResourceExhaustedError as error:
        # As if it had set up its handlers in vain, and ended.
        member.failure = Status(
          code: ResourceExhausted, message: "no thread for a server: " & error.msg
        )
        crew.tell(crew.ready)
        crew.tell(crew.done)
  result.listening = result.listen()

proc check*(threads: Threads): Registered {.raises: [RpcError].} =
  ## What the handlers are of the threads, which are all ready. Raises if one of them has none, or
  ## others than the first.
  for member in threads.crew.members.mitems:
    if member.queue.isNil:
      raise newRpcError(member.failure)
  result = threads.crew.members[0].registered
  for member in threads.crew.members.mitems:
    if member.registered != result:
      raise newRpcError(
        FailedPrecondition,
        "the set-up proc of a server must set up the same handlers, in the same order, on each thread",
      )

proc queues*(threads: Threads): seq[ptr FfiQueue] =
  ## Of the threads, which are all ready.
  for member in threads.crew.members.mitems:
    result.add member.queue

proc serve*(
    threads: Threads,
    queue: ptr FfiQueue,
    start: proc(): uint64 {.gcsafe, raises: [RpcError].},
) {.raises: [RpcError].} =
  ## Has the threads know the server that `start` starts from `queue` before one of them handles a call,
  ## which may be to stop it. Raises if one of them already did.
  withLock threads.crew.lock:
    if threads.crew.isStopped:
      raise newRpcError(Cancelled, "the server was stopped")
    threads.crew.server = start()
    threads.crew.serving = queue

proc finish*(threads: Threads) {.async: (raises: []).} =
  ## Ends the handlers of every thread, and the threads. The server took its last call before.
  withLock threads.crew.lock:
    threads.crew.serving = nil
  # A set-up that runs cannot be told.
  while not threads.areReady:
    await noCancel threads.change()
  for member in threads.crew.members.mitems:
    if not member.queue.isNil:
      discard member.told.fireSync().expect("the thread waits for its signal")
  await threads.listening
  let crew = threads.crew
  for shared in crew.shared:
    shared.free(shared.value)
  reset(crew.shared)
  withLock crew.lock:
    crew.isFreed = true
    crew.freed.broadcast()
  for member in crew.members.mitems:
    if member.started:
      joinThread(member.thread)
  threads.crew = nil
  crew.free()
