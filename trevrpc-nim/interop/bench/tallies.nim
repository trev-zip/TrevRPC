## What the workers of a load benchmark measure, and the result that they make.

import std/[algorithm, json, math, options, tables]
import chronos/timer
import ./payloads, ./settings

type
  BenchError* = object of CatchableError
    ## An operation did not do what it should, or there is nothing to report.

  Timeline* = ref object ## The messages delivered in each interval of the window.
    start: Moment
    interval: Duration
    messages*: seq[int]

  Worker* = ref object ## What one worker measured.
    latencies*: seq[int64]
      ## Nanoseconds: of operations, of the round trips of paced messages, of the echoes of bursts, or
      ## the staleness at each millisecond of the live scenarios.
    messages*, lost*, errors*: int
    early*: int ## The operations whose call ran from early data.
    bursts*: int ## Those that finished in the window.
    busy*: Duration ## The time within the window of the bursts that succeeded.
    keyframes*: seq[int64]
      ## Nanoseconds from when each keyframe was due until it arrived, or until its call ended.
    keyframesLost*: int
    delivered*: int
      ## The messages that moved, in the window or not, for `WireSampler` to read with the bytes.
    # Of the operation that runs.
    moved*: seq[Moment] ## When each message moved, if they do one by one.
    carried*: int ## The messages that it carries otherwise, which move when it finishes.
    missing*: int ## The messages that it lost.
    wasEarly*: bool
    finished*: Option[Moment]
      ## When it finished, if it goes on with what is not measured.

  Sample = object
    bytes: uint64
    messages: int

  WireSampler* = ref object
    ## Reads the bytes that the channels carried, and the messages delivered, at the start and at the
    ## end of the window. Whoever first sees one of them pass does so, as a busy event loop is late with
    ## its timers.
    read: proc(channel: int): uint64 {.gcsafe, raises: [].}
    last: seq[uint64] ## Of each channel.
    ended: uint64 ## Of connections that are gone.
    nextRead: Moment
    samples: array[2, Option[Sample]]

  Run* = ref object ## What the workers share.
    settings*: Settings
    start*, finish*: Moment ## The window, without its end.
    startUnixUs*: int64 ## Its start by the wall clock.
    workers*: seq[Worker]
    sampler*: WireSampler ## Nil without.
    timeline*: Timeline ## Nil without.
    failures: CountTable[string]

const readInterval = 50.milliseconds
  ## How often the bytes are read, since a connection takes its count along when it ends. Every
  ## operation would slow down the calls.

# Timelines.

proc newTimeline*(start: Moment, duration: Duration, intervalMs: int): Timeline =
  let interval = intervalMs.milliseconds
  Timeline(
    start: start,
    interval: interval,
    messages: newSeq[int](ceilDiv(duration.nanoseconds, interval.nanoseconds)),
  )

proc add*(timeline: Timeline, at: Moment, messages = 1) =
  if timeline.isNil or at < timeline.start:
    return
  let index = (at - timeline.start).nanoseconds div timeline.interval.nanoseconds
  if index < timeline.messages.len:
    timeline.messages[index] += messages

# Wire bytes.

proc newWireSampler*(
    channels: int, read: proc(channel: int): uint64 {.gcsafe, raises: [].}
): WireSampler =
  WireSampler(read: read, last: newSeq[uint64](channels))

proc total(sampler: WireSampler): uint64 =
  for index in 0 ..< sampler.last.len:
    let bytes = sampler.read(index)
    if bytes < sampler.last[index]:
      sampler.ended += sampler.last[index]
    sampler.last[index] = bytes
    result += bytes
  result += sampler.ended

proc sample(run: Run): Option[Sample] =
  var messages = 0
  for worker in run.workers:
    messages += worker.delivered
  some(Sample(bytes: run.sampler.total(), messages: messages))

proc observe*(run: Run, now: Moment) =
  ## To be called with the time before every operation.
  let sampler = run.sampler
  if sampler.isNil:
    return
  if now >= sampler.nextRead:
    sampler.nextRead = now + readInterval
    discard sampler.total()
  if now >= run.start and sampler.samples[0].isNone:
    sampler.samples[0] = run.sample()
  if now >= run.finish and sampler.samples[1].isNone:
    sampler.samples[1] = run.sample()

proc wireBytesPerMessage(sampler: WireSampler, counted: int): Option[float] =
  if sampler.isNil or sampler.samples[0].isNone or sampler.samples[1].isNone:
    return
  let
    first = sampler.samples[0].get
    last = sampler.samples[1].get
    messages =
      if last.messages > first.messages:
        last.messages - first.messages
      else:
        counted
  if messages > 0:
    return some(float(last.bytes - first.bytes) / float(messages))

# Operations.

func contains*(run: Run, at: Moment): bool =
  at >= run.start and at < run.finish

func overlap*(run: Run, began, finished: Moment): Duration =
  ## How much of the time between these is in the window.
  min(finished, run.finish) - max(began, run.start)

proc move*(worker: Worker) =
  ## A message moved now. It counts as delivered before the time is read, so that one that moves in the
  ## window is in the sample at its end.
  inc worker.delivered
  worker.moved.add Moment.now()

proc count*(run: Run, worker: Worker) =
  ## Counts the messages of an operation that succeeded which moved in the window.
  for at in worker.moved:
    if at in run:
      inc worker.messages
      run.timeline.add(at)

proc begin*(worker: Worker) =
  worker.moved.setLen(0)
  worker.carried = 1
  worker.missing = 0
  worker.wasEarly = false
  worker.finished = none(Moment)

proc succeed*(run: Run, worker: Worker, began: Moment) =
  ## An operation succeeded. It counts if it finished in the window, whenever it began.
  if worker.moved.len == 0:
    worker.delivered += worker.carried
  let
    finished =
      if worker.finished.isSome:
        worker.finished.get
      else:
        Moment.now()
    counts = finished in run
  if counts:
    worker.latencies.add nanoseconds(finished - began)
    worker.lost += worker.missing
    worker.early += int(worker.wasEarly)
  if worker.moved.len > 0:
    run.count(worker)
  elif counts:
    worker.messages += worker.carried
    run.timeline.add(finished, worker.carried)

proc fail*(run: Run, worker: Worker, error: ref CatchableError) =
  ## An operation failed, which counts if it did so in the window.
  if Moment.now() in run:
    inc worker.errors
    run.failures.inc error.msg

proc reportFailures*(run: Run) =
  ## Says why operations failed, for the most frequent reasons.
  const mostReasons = 5
  run.failures.sort()
  var reasons = 0
  for reason, count in run.failures:
    if reasons == mostReasons:
      break
    stderr.writeLine "bench: ", count, " x ", reason
    inc reasons

# The result.

func percentile*(ordered: seq[int64], share: float): float =
  ## The nearest rank, in microseconds, of sorted nanoseconds.
  let rank = max(int(ceil(share * float(ordered.len))), 1)
  float(ordered[rank - 1]) / 1000

func percentiles(ordered: seq[int64]): JsonNode =
  %*{
    "p50": ordered.percentile(0.5),
    "p90": ordered.percentile(0.9),
    "p99": ordered.percentile(0.99),
    "p999": ordered.percentile(0.999),
  }

template total(workers: seq[Worker], field: untyped): int =
  var sum = 0
  for worker in workers:
    sum += worker.field
  sum

proc summarize*(run: Run, transport: string, bulkMessages: int): JsonNode =
  ## The result that bench/README.md describes. Raises if nothing happened in the window.
  let
    settings = run.settings
    scenario = settings.scenario
    workers = run.workers
    messages = workers.total(messages)
    errors = workers.total(errors)
  var latencies, keyframes: seq[int64]
  for worker in workers:
    latencies.add worker.latencies
    keyframes.add worker.keyframes
  latencies.sort()
  keyframes.sort()
  if latencies.len == 0 and messages == 0:
    raise newException(
      BenchError,
      "no operation completed in the " & $settings.duration & "s measured window (" &
        $errors & " failed)",
    )
  var
    operations = latencies.len
    messageRate = float(messages) / settings.duration
    busy = ZeroDuration
  if scenario in liveScenarios:
    # A frame is an operation, and the latencies are how stale the newest one was.
    operations = messages
  elif scenario == Scenario.BurstStream:
    operations = workers.total(bursts)
    for worker in workers:
      busy += worker.busy
    # Only the time in bursts counts: the mean of the workers'.
    messageRate =
      if busy > ZeroDuration:
        float(messages) / (busy.fseconds / float(settings.concurrency))
      else:
        0.0
  result = %*{
    "scenario": $scenario,
    "transport": transport,
    "size": settings.size,
    "metadata_size": settings.metadataSize,
    "metadata_scope": $settings.metadataScope,
    "concurrency": settings.concurrency,
    "connections": settings.connections,
    "duration_s": settings.duration,
    "window_start_unix_us": run.startUnixUs,
    "ops": operations,
    "msgs": messages,
    "errors": errors,
    "ops_per_sec": float(operations) / settings.duration,
    "msgs_per_sec": messageRate,
    "bytes_per_sec": messageRate * settings.meanSize,
    "lost": workers.total(lost),
    "payload": $settings.payload,
    "compression": $settings.compression,
  }
  if latencies.len > 0:
    result["latency_us"] = percentiles(latencies)
  let wire = run.sampler.wireBytesPerMessage(messages)
  if wire.isSome:
    result["wire_bytes_per_msg"] = %wire.get
  if scenario notin liveScenarios:
    result["payload_bytes"] = %payloadBytes(settings.payload, settings.size)
  if scenario in videoScenarios:
    result["keyframes"] = %keyframes.len
    result["keyframes_lost"] = %workers.total(keyframesLost)
    if keyframes.len > 0:
      result["keyframe_us"] = percentiles(keyframes)
  if settings.scenario in validationScenarios:
    result["validation"] = %($settings.validation)
    result["client_validation"] = %(if settings.clientValidation: "on" else: "off")
  if scenario in pacedScenarios + liveScenarios:
    result["rate"] = %settings.rate
  if scenario in bulkScenarios:
    result["bulk_msgs"] = %bulkMessages
  if scenario == Scenario.FirstCallEarly:
    result["early_ops"] = %workers.total(early)
  if scenario == Scenario.BurstStream:
    result["pause_s"] = %settings.pause
    result["busy_s"] = %busy.fseconds
  if settings.slowUs > 0:
    let slow = int64(settings.slowUs) * 1000
    result["slow"] = %(latencies.len - latencies.upperBound(slow))
  if not run.timeline.isNil:
    result["timeline"] = %*{
      "start_unix_us": run.startUnixUs,
      "bucket_ms": settings.timelineMs,
      "msgs": run.timeline.messages,
    }
