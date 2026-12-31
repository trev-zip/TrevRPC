## The server of the live scenarios of the load benchmarks ("Live frames" in bench/README.md): frames
## on a schedule, until the client cancels the call.

import std/[math, options, sequtils]
import chronos
import trevrpc
import ./[clocks, protos]

type
  Shape* = object ## Where a frame stands in its group of pictures.
    group*: uint64
    layer*: uint8
    keyframe*: bool

  Plan* = object ## What becomes of the older frames before one is sent, and how it is.
    supersedes*: bool ## Those of `beforeGroup` and `fromLayer`, or all without either.
    beforeGroup*: uint64
    fromLayer*: uint8
    options*: MessageOptions

const
  maxPayload = 4 shl 20
  minRate = 0.001
  maxRate = 1e6

func shape*(index: uint64, gop: uint32): Shape =
  if gop == 0:
    return Shape()
  let position = index mod gop
  Shape(group: index div gop, layer: uint8(position mod 2), keyframe: position == 0)

func plan*(request: LiveRequest, shape: Shape): Plan =
  ## Of a droppable frame.
  if request.gop == 0:
    return Plan(supersedes: true)
  result.options = MessageOptions(group: shape.group, layer: shape.layer)
  if shape.keyframe:
    # Nothing of the older groups is worth sending after it. Before group 0 there is nothing, so that
    # it does not matter that 0 stands for all.
    result.supersedes = true
    result.beforeGroup = shape.group
    if request.keyframeUrgency.isSome:
      result.options.urgency = some(uint8(min(request.keyframeUrgency.get, 7)))
  elif request.shed == LiveShed.LAYERS:
    result.supersedes = true
    result.fromLayer = 1

proc send(
    call: ResponseStream[Frame], request: LiveRequest, droppable: bool
) {.async.} =
  if request.size > maxPayload or request.keyframeSize > maxPayload:
    raise newRpcError(InvalidArgument, "a frame may have at most 4 MiB")
  if not (request.rate >= minRate and request.rate <= maxRate):
    raise newRpcError(
      InvalidArgument, "rate must be between 0.001 and 1000000 frames per second"
    )
  let
    start = Moment.now()
    startUnixUs = wallMicros()
  # What frames have in common is made once.
  var
    delta = Frame(payload: newSeqWith(int(request.size), byte('x')))
    keyframe =
      if request.gop != 0 and request.keyframeSize != 0:
        Frame(payload: newSeqWith(int(request.keyframeSize), byte('x')))
      else:
        delta
    index = 0'u64
  while true:
    let
      offset = int64(round(float(index) * 1e6 / request.rate))
      due = start + microseconds(offset)
    # Also when it is behind the schedule: there may always be room for a frame, which superseded the one
    # before, and the event loop has to go on nevertheless.
    await sleepAsync(due - Moment.now())
    let shape = index.shape(request.gop)
    var options: MessageOptions
    if droppable:
      let plan = request.plan(shape)
      if plan.supersedes:
        call.raw.supersede(plan.beforeGroup, plan.fromLayer)
      options = plan.options
    template sendFrame(frame: var Frame): bool =
      frame.index = index
      frame.dueUnixUs = startUnixUs + offset
      await call.send(frame, options)

    let sent =
      if shape.keyframe:
        sendFrame(keyframe)
      else:
        sendFrame(delta)
    if not sent:
      return
    inc index

proc reliableFrames(call: ResponseStream[Frame], request: LiveRequest) {.async.} =
  await call.send(request, droppable = false)

proc droppableFrames(call: ResponseStream[Frame], request: LiveRequest) {.async.} =
  await call.send(request, droppable = true)

proc addLiveBench*(handlers: Handlers) =
  handlers.handle(LiveBenchFrames, reliableFrames)
  handlers.handle(LiveBenchDroppableFrames, droppableFrames)
