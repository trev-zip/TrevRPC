## Tests what the load-benchmark client measures and sends, and the schedule of the server's live
## frames, without a connection. The bench checks run both.

import std/[json, options, strutils, tables]
import bearssl/hash
import chronos/timer
import trevrpc
import ./[flags, frames, protos]
import ./bench/[payloads, settings, staleness, tallies]

# Settings.

proc parse(changes: openArray[(string, string)]): Settings =
  var flags = {
    "addr": "127.0.0.1:1", "ca": "ca", "transport": "quic", "scenario": "unary"
  }.toTable
  for (name, value) in changes:
    flags[name] = value
  readSettings(flags)

template refuses(changes: openArray[(string, string)], why: string) =
  var message: string
  try:
    discard parse(changes)
  except UsageError as error:
    message = error.msg
  doAssert why in message, "expected " & why & ", got " & message

block:
  let settings = parse({:})
  doAssert (settings.size, settings.concurrency, settings.connections) == (64, 1, 1)
  doAssert (settings.messages, settings.metadataSize) == (100, 0)
  doAssert (settings.duration, settings.warmup) == (5.0, 1.0)
  doAssert (settings.pause, settings.rate) == (1.0, 100.0)
  doAssert settings.serverName == "localhost"
  doAssert settings.address == settings.tcpAddress.host & ":" & $settings.tcpAddress.port
  doAssert parse({"tcp-addr": "[::1]:443"}).tcpAddress == ("[::1]", 443'u16)
  let checked = parse(
    {"scenario": "validation-unary", "validation": "cel", "client-validation": "on"}
  )
  doAssert (checked.validation, checked.clientValidation) == (Validation.Cel, true)
  doAssert parse({"compression": "stream-zstd"}).compression == Compression.StreamZstd

refuses {"scenario": "Unary"}, "--scenario must be one of"
refuses {"validation": "cel"}, "validation scenarios only"
refuses {"client-validation": "on"}, "validation scenarios only"
refuses {"scenario": "validation-unary", "validation": "all"},
  "--validation must be one of"
refuses {"transport": "tcp", "scenario": "first-call"}, "--transport quic only"
refuses {"compression": "stream", "scenario": "server-stream"}, "does not run"
refuses {"compression": "dictionary"}, "go together"
refuses {"dictionary": "file"}, "go together"
refuses {"payload": "structured", "scenario": "paced"}, "does not run"
refuses {"payload": "records", "scenario": "live"}, "does not run"
refuses {"connections": "2"}, "--connections"
refuses {"rate": "nan"}, "--rate takes a finite number"
refuses {"rate": "0"}, "--rate must be positive"
refuses {"duration": "0"}, "--duration must be positive"
refuses {"metadata-size": "8193"}, "--metadata-size"
refuses {"scenario": "live-video", "size": "1048577"}, "--size must be at most"
refuses {"size": "x"}, "--size takes a whole number"
for address in ["localhost", ":443", "localhost:", "localhost:x", "localhost:65536"]:
  refuses {"tcp-addr": address}, "--tcp-addr takes host:port"

# Payloads.

proc sha256(text: string): string =
  var
    context: Sha256Context
    digest: array[sha256SIZE, byte]
  sha256Init(context)
  sha256Update(context, unsafeAddr text[0], uint(text.len))
  sha256Out(context, addr digest[0])
  for value in digest:
    result.add toHex(value).toLowerAscii

proc hash(kind: PayloadKind): string =
  ## Of the messages of these sizes from one generator, as in bench/payload.py.
  let payload = newPayload(kind, 0, worker = 0)
  var text: string
  for size in [64, 256, 1024, 4096]:
    payload.size = size
    let request = payload.next()
    text.add request.message
    for record in request.records:
      let start = text.len
      text.addLine(record)
      doAssert text.len - start == record.lineLen
    if kind == PayloadKind.Structured:
      text.add "\n"
  sha256(text)

# GOLDEN_SHA256 and STRUCTURED_GOLDEN_SHA256 of bench/payload.py.
doAssert hash(PayloadKind.Records) ==
  "1414f2e3835a891eecc8579d6736157e456eee7f4f3547b5a326b48f625a8a98"
doAssert hash(PayloadKind.Structured) ==
  "5c1aa5815d5e53e98e6ded378e9e1f037f778077b83c116fa064b0d641c1bd6c"
doAssert newPayload(PayloadKind.Records, 256, 0).next() !=
  newPayload(PayloadKind.Records, 256, 1).next()
doAssert newPayload(PayloadKind.Structured, 0, 0).next().records.len == 1

# What the other clients report.
doAssert payloadBytes(PayloadKind.Repeat, 64) == 66
doAssert payloadBytes(PayloadKind.Records, 1024) == 1027
doAssert abs(payloadBytes(PayloadKind.Structured, 64) - 96.93) < 0.005
doAssert abs(payloadBytes(PayloadKind.Structured, 1024) - 483.07) < 0.005

doAssert pacedMessage(12, "xxxxxxxx") == "12 xxxxx"
doAssert pacedMessage(12345, "xxx") == "12345 "
for (message, sequence) in {
  "12 xxxxx": 12,
  "0 ": 0,
  "xxx": -1,
  " x": -1,
  "12": -1,
  "": -1,
  "9".repeat(30) & " ": -1,
}:
  doAssert pacedSequence(message) == sequence, message

# Tallies. The window is from 1 to 3 seconds.

func at(ms: int): Moment =
  Moment.init(ms, Millisecond)

proc newRun(changes: openArray[(string, string)] = {:}): Run =
  result = Run(
    settings: parse(@changes & @{"duration": "2"}),
    start: at(1000),
    finish: at(3000),
    startUnixUs: 7_000_000,
    workers: @[Worker()],
  )

proc operation(run: Run, began, finished: int, carried = 1, moved: seq[int] = @[]) =
  let worker = run.workers[0]
  worker.begin()
  worker.finished = some(at(finished))
  worker.carried = carried
  for ms in moved:
    worker.moved.add at(ms)
  run.succeed(worker, at(began))

proc near(value: JsonNode, expected: float): bool =
  abs(value.getFloat - expected) < 1e-6

block: # An operation counts when it finishes in the window, whenever it began.
  let run = newRun()
  run.operation(500, 999)
  run.operation(900, 1000)
  run.operation(1000, 1300)
  run.operation(2900, 3000)
  let result = run.summarize("quic", 0)
  doAssert result["ops"].getInt == 2 and result["msgs"].getInt == 2
  doAssert result["msgs_per_sec"].near(1)
  doAssert result["bytes_per_sec"].near(64)
  doAssert result["latency_us"]["p50"].near(100_000)
  doAssert result["latency_us"]["p99"].near(300_000)
  doAssert result["window_start_unix_us"].getInt == 7_000_000
  for name in [
    "wire_bytes_per_msg", "slow", "timeline", "rate", "early_ops", "bulk_msgs"
  ]:
    doAssert name notin result

block: # Messages count when they move in it, whenever their operation finishes.
  let run = newRun()
  run.operation(500, 4000, moved = @[999, 1000, 2999, 3000])
  let result = run.summarize("quic", 0)
  doAssert result["ops"].getInt == 0 and result["msgs"].getInt == 2
  doAssert "latency_us" notin result

block:
  let run = newRun()
  run.operation(3000, 4000)
  try:
    discard run.summarize("quic", 0)
    doAssert false
  except BenchError as error:
    doAssert "no operation completed" in error.msg

block: # Late operations, and when messages were delivered.
  let run = newRun({"slow-us": "100000", "timeline-ms": "300"})
  run.timeline = newTimeline(run.start, run.finish - run.start, 300)
  run.operation(1000, 1100)
  run.operation(1000, 1101)
  run.operation(1000, 2999, moved = @[1299, 1300, 2999, 3000])
  let result = run.summarize("quic", 0)
  doAssert result["slow"].getInt == 2
  doAssert result["timeline"]["start_unix_us"].getInt == 7_000_000
  doAssert result["timeline"]["bucket_ms"].getInt == 300
  doAssert result["timeline"]["msgs"] == %[3, 1, 0, 0, 0, 0, 1]

block: # Only the time in bursts counts, that within the window.
  let run = newRun({"scenario": "burst-stream"})
  doAssert run.overlap(at(500), at(1500)) == 500.milliseconds
  doAssert run.overlap(at(100), at(200)) == ZeroDuration
  run.workers[0].messages = 100
  run.workers[0].bursts = 2
  run.workers[0].busy = 500.milliseconds
  let result = run.summarize("quic", 0)
  doAssert result["ops"].getInt == 2 and result["busy_s"].near(0.5)
  doAssert result["msgs_per_sec"].near(200)

proc testWireBytes() =
  ## Bytes are those between the samples, over the messages between them.
  let
    run = newRun()
    counted = new uint64
  counted[] = 1000
  run.sampler = newWireSampler(1) do(channel: int) -> uint64:
    counted[]
  run.workers[0].delivered = 5
  run.observe(at(500))
  run.observe(at(1000))
  counted[] = 1500
  run.observe(at(1500))
  # Another connection counts from 0.
  counted[] = 500
  run.workers[0].delivered = 15
  run.observe(at(3000))
  counted[] = 9000
  run.observe(at(3500))
  run.operation(1000, 1100)
  doAssert run.summarize("quic", 0)["wire_bytes_per_msg"].near(100)

testWireBytes()

doAssert percentile(@[1000'i64, 2000, 3000, 4000], 0.5) == 2
doAssert percentile(@[1000'i64, 2000, 3000, 4000], 0.999) == 4

# Live frames, 10 a second. The window is the second from 1,000,000 µs.

proc measured(call: LiveCall, gop = 0'u32): Measured =
  @[call].measure(LiveRequest(rate: 10, gop: gop), 1_000_000, 2_000_000)

func arrival(index: int, late: int64 = 5000, began: int64 = 1_000_000): Arrival =
  let due = began + int64(index) * 100_000
  Arrival(index: uint64(index), at: due + late, due: due)

block:
  let call = LiveCall(began: 990_000)
  for index in 0 ..< 10:
    # The third one never comes, and the fifth after the sixth.
    if index != 3:
      call.arrivals.add arrival(index, if index == 5: 120_000 else: 5000)
  let measured = call.measured
  doAssert measured.arrived.len == 9 and measured.lost == 1
  # None before the first frame.
  doAssert measured.staleness.len == 995
  doAssert measured.staleness[0] == 5000 and max(measured.staleness) == 204_000

block: # Every frame that a failed call sent before its end was due.
  let call = LiveCall(began: 1_000_000, ended: some(1_500_000'i64))
  call.arrivals.add arrival(0)
  doAssert call.measured.lost == 4

block:
  # Groups of 5: frame 2 is lost, on which 3 and 4 depend. The keyframe 5 is late, and 6 waits.
  let call = LiveCall(began: 1_000_000)
  for index in [0, 1, 3, 4, 6, 5, 7, 8, 9]:
    call.arrivals.add arrival(index, if index == 5: 150_000 else: 5000)
  let measured = call.measured(gop = 5)
  doAssert decodable(call.arrivals, 5).len == 7
  doAssert measured.lost == 3
  doAssert measured.keyframes == @[5000'i64, 150_000]
  doAssert measured.keyframesLost == 0

block: # A keyframe that never comes counts until the end of the call.
  let call = LiveCall(began: 1_000_000, ended: some(2_500_000'i64))
  call.arrivals.add arrival(0)
  let measured = call.measured(gop = 5)
  doAssert measured.keyframes == @[5000'i64, 1_000_000]
  doAssert measured.keyframesLost == 1

# What the server does before each frame.

doAssert shape(7, 0) == Shape()
doAssert shape(5, 5) == Shape(group: 1, layer: 0, keyframe: true)
doAssert shape(6, 5) == Shape(group: 1, layer: 1)
block:
  var request = LiveRequest()
  doAssert request.plan(Shape()) == Plan(supersedes: true)
  request.gop = 5
  let delta = MessageOptions(group: 1, layer: 1)
  doAssert request.plan(shape(6, 5)) == Plan(options: delta)
  request.shed = LiveShed.LAYERS
  doAssert request.plan(shape(6, 5)) ==
    Plan(supersedes: true, fromLayer: 1, options: delta)
  request.keyframeUrgency = some(0'u32)
  doAssert request.plan(shape(5, 5)) ==
    Plan(
      supersedes: true,
      beforeGroup: 1,
      options: MessageOptions(group: 1, urgency: some(0'u8)),
    )
  # Any client can ask for more than there is.
  request.keyframeUrgency = some(1000'u32)
  doAssert request.plan(shape(5, 5)).options.urgency == some(7'u8)

echo "ok"
