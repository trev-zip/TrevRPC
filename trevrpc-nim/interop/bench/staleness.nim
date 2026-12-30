## How stale the newest frame was that the client of the live scenarios had, and how long keyframes
## took, from when the frames arrived ("Live frames" in bench/README.md).

import std/[algorithm, math, options, sets, tables]
import ../protos

type
  Arrival* = object ## Of a frame. The times are microseconds of the wall clock.
    index*: uint64
    at*, due*: int64

  LiveCall* = ref object ## What one call received, in that order.
    began*: int64
    ended*: Option[int64] ## None while it runs.
    arrivals*: seq[Arrival]

  Measured* = object ## What the calls of a worker measured in the window.
    staleness*: seq[int64] ## Microseconds, at each millisecond after the first frame.
    arrived*: seq[int64] ## When the frames in the window did.
    lost*: int
    keyframes*: seq[int64] ## Microseconds from when each was due.
    keyframesLost*: int

  Due = object ## The frames of a call that were due in the window.
    origin: float ## When frame 0 was.
    first, after: uint64

const
  sampleInterval = 1000 ## Microseconds.
  drain* = 500_000
    ## Microseconds that a call goes on after the window, for the frames due at its end.

func frameSize*(request: LiveRequest, index: uint64): int =
  if request.gop != 0 and request.keyframeSize != 0 and index mod request.gop == 0:
    int(request.keyframeSize)
  else:
    int(request.size)

proc decodable*(arrivals: seq[Arrival], group: uint64): seq[Arrival] =
  ## The frames that can be decoded, each at the time when it and all that it depends on had arrived: in
  ## its group, the even ones before it, of layer 0, back to the keyframe.
  var arrivedAt: Table[uint64, int64]
  for arrival in arrivals:
    arrivedAt[arrival.index] = arrival.at
  for arrival in arrivals:
    var
      ready = arrival
      index = arrival.index - arrival.index mod group
      complete = true
    while complete and index < arrival.index:
      arrivedAt.withValue(index, at):
        ready.at = max(ready.at, at[])
      do:
        complete = false
      index += 2
    if complete:
      result.add ready
  result.sort(
    proc(a, b: Arrival): int =
      cmp(a.at, b.at)
  )

func dueIn(call: LiveCall, rate: float, start, finish: int64): Due =
  ## A frame that arrived gives away when the server began. One that ended early is held to what was due
  ## before that.
  let
    last = min(finish, call.ended.get(finish))
    origin =
      if call.arrivals.len > 0:
        let arrival = call.arrivals[0]
        float(arrival.due) - float(arrival.index) * 1e6 / rate
      else:
        float(call.began)
    first = max(ceil((float(start) - origin) * rate / 1e6), 0)
    after = max(ceil((float(last) - origin) * rate / 1e6), first)
  Due(origin: origin, first: uint64(first), after: uint64(after))

proc measureKeyframes(
    measured: var Measured,
    call: LiveCall,
    group: uint64,
    due: Due,
    rate: float,
    cutoff: int64,
) =
  ## One that never arrived counts until the end of its call.
  var arrivedAt: Table[uint64, int64]
  for arrival in call.arrivals:
    if arrival.index mod group == 0:
      arrivedAt[arrival.index] = arrival.at
  let ended = min(call.ended.get(cutoff), cutoff)
  var index = (due.first + group - 1) div group * group
  while index < due.after:
    let at = arrivedAt.getOrDefault(index, ended)
    if index notin arrivedAt:
      inc measured.keyframesLost
    measured.keyframes.add int64(
      round(float(at) - due.origin - float(index) * 1e6 / rate)
    )
    index += group

proc measure*(
    calls: seq[LiveCall], request: LiveRequest, start, finish: int64
): Measured =
  ## What the calls of a worker measured in the window [start, finish).
  var arrivals: seq[Arrival]
  for call in calls:
    # The first arrival says when the server began, also if it could not be decoded.
    let due = call.dueIn(request.rate, start, finish)
    var counted = call.arrivals
    if request.gop != 0:
      counted = decodable(counted, request.gop)
      result.measureKeyframes(call, request.gop, due, request.rate, finish + drain)
    var received: HashSet[uint64]
    for arrival in counted:
      if arrival.index in due.first ..< due.after:
        received.incl arrival.index
      if arrival.at in start ..< finish:
        result.arrived.add arrival.at
    result.lost += int(due.after - due.first) - received.len
    arrivals.add counted
  arrivals.sort(
    proc(a, b: Arrival): int =
      cmp(a.at, b.at)
  )
  var
    next = 0
    newest = none(int64)
    at = start
  while at < finish:
    while next < arrivals.len and arrivals[next].at <= at:
      newest = some(max(newest.get(low(int64)), arrivals[next].due))
      inc next
    if newest.isSome:
      result.staleness.add at - newest.get
    at += sampleInterval
