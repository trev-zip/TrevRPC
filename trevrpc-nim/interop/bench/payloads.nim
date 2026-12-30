## What the requests of the load benchmarks carry, as bench/payload.py generates it.

import std/strutils
import trevrpc
import ../protos, ./settings

type
  RecordGenerator = object ## Draws the records from an xorshift64 state.
    state, count: uint64

  Payload* = ref object ## The requests of one worker, one after another.
    kind: PayloadKind
    size*: int
    generator: RecordGenerator
    text: string ## Of `Repeat`, which is the same in every request.

const
  workerSeed = 0x9E3779B97F4A7C15'u64
  baseTimestamp = 1_790_000_000_000'u64
  services = [
    "checkout", "cart", "payments", "inventory", "search", "auth", "gateway", "notifier"
  ]
  regions = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1", "ap-southeast-1"]
  verbs = ["GET", "POST", "PUT", "DELETE"]
  routes = [
    "/api/v1/orders", "/api/v1/orders/{id}", "/api/v1/cart", "/api/v1/users/{id}",
    "/api/v1/search", "/healthz",
  ]
  statuses = [200'u32, 200, 200, 200, 200, 201, 204, 400, 404, 500]
  hexDigits = "0123456789abcdef"
  sampledRequests = 100 ## How many requests `payloadBytes` measures.

proc step(generator: var RecordGenerator): uint64 =
  var x = generator.state
  x = x xor (x shl 13)
  x = x xor (x shr 7)
  x = x xor (x shl 17)
  generator.state = x
  x

proc between(generator: var RecordGenerator, low, high: uint64): uint64 =
  low + generator.step() mod (high - low + 1)

proc pick[T](generator: var RecordGenerator, values: openArray[T]): T =
  values[int(generator.step() mod uint64(values.len))]

proc next(generator: var RecordGenerator): LogRecord =
  ## The next record, whose fields are drawn in this order.
  result.ts = baseTimestamp + generator.count * 13 + generator.between(0, 12)
  inc generator.count
  result.service = generator.pick(services)
  result.region = generator.pick(regions)
  result.`method` = generator.pick(verbs)
  result.route = generator.pick(routes)
  result.status = generator.pick(statuses)
  result.latencyMs = uint32(generator.between(1, 2000))
  result.trace = newString(32)
  for digit in result.trace.mitems:
    digit = hexDigits[int(generator.step() mod 16)]
  result.user = uint32(generator.between(1, 1_000_000))

proc addLine*(text: var string, record: LogRecord) =
  ## The record as a line of the `records` payload.
  text.add "{\"ts\":"
  text.addInt record.ts
  text.add ",\"service\":\""
  text.add record.service
  text.add "\",\"region\":\""
  text.add record.region
  text.add "\",\"method\":\""
  text.add record.`method`
  text.add "\",\"route\":\""
  text.add record.route
  text.add "\",\"status\":"
  text.addInt record.status
  text.add ",\"latency_ms\":"
  text.addInt record.latencyMs
  text.add ",\"trace\":\""
  text.add record.trace
  text.add "\",\"user\":"
  text.addInt record.user
  text.add "}\n"

func digits(value: uint64): int =
  result = 1
  var rest = value div 10
  while rest > 0:
    inc result
    rest = rest div 10

func lineLen*(record: LogRecord): int =
  ## How long the record's line is.
  const constant = static:
    var line: string
    line.addLine(LogRecord())
    line.len - 4 # The numbers, which are one digit each here.
  constant + digits(record.ts) + digits(record.status) + digits(record.latencyMs) +
    digits(record.user) + record.service.len + record.region.len + record.`method`.len +
    record.route.len + record.trace.len

proc newPayload*(kind: PayloadKind, size, worker: int): Payload =
  ## The payload of a worker, from its own seed.
  result = Payload(
    kind: kind,
    size: size,
    generator: RecordGenerator(state: workerSeed + uint64(worker)),
  )
  if kind == PayloadKind.Repeat:
    result.text = repeat('x', size)

proc next*(payload: Payload): EchoRequest =
  ## The next request, with nothing but its payload.
  case payload.kind
  of PayloadKind.Repeat:
    result.message = payload.text
  of PayloadKind.Records:
    # The rest of the last record is discarded.
    while result.message.len < payload.size:
      result.message.addLine(payload.generator.next())
    result.message.setLen(payload.size)
  of PayloadKind.Structured:
    # As many whole records as fit as text, and at least one. The one that does not fit is discarded.
    var len = 0
    while true:
      var record = payload.generator.next()
      len += record.lineLen
      if result.records.len > 0 and len > payload.size:
        break
      result.records.add move(record)

proc payloadBytes*(kind: PayloadKind, size: int): float =
  ## The mean encoded size of a request that carries only the payload.
  let payload = newPayload(kind, size, worker = 0)
  var total = 0
  for _ in 1 .. sampledRequests:
    total += payload.next().encode().len
  total / sampledRequests

proc pacedMessage*(sequence: int, payload: string): string =
  ## The number and a space in place of the start of the payload.
  result = $sequence & " "
  if payload.len > result.len:
    result.add payload[result.len .. ^1]

proc pacedSequence*(message: string): int =
  ## The number of a paced message, or -1 if it has none.
  const mostDigits = 18
  var index = 0
  while index < message.len and message[index] in Digits:
    if index == mostDigits:
      return -1
    result = result * 10 + (ord(message[index]) - ord('0'))
    inc index
  if index == 0 or index == message.len or message[index] != ' ':
    return -1
