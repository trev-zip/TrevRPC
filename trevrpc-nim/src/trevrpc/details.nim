## The details of a status, which are protobuf messages.

import std/options
import chronos/timer
import protobuf_nim/runtime
import protobuf_nim/google/protobuf/duration_pb as duration_pb
import ./status

{.push raises: [], gcsafe.}

const
  retryInfo = "google.rpc.RetryInfo"
  longest = days(36500) ## However long the server says, it can be waited for.

proc newDetail*[T](message: T): StatusDetail {.raises: [ProtobufError].} =
  ## A message as a detail of a status.
  mixin protoName
  StatusDetail(typeName: protoName(T), value: encode(message))

proc findDetails*[T](
    status: Status, _: typedesc[T]
): seq[T] {.raises: [ProtobufError].} =
  ## The details of a status that are messages of this type.
  mixin protoName
  for detail in status.details:
    if detail.typeName == protoName(T):
      result.add decode(T, detail.value)

proc newRetryInfo*(delay: timer.Duration): StatusDetail {.raises: [ProtobufError].} =
  ## The detail with which a server says how long to wait before trying again, a
  ## `google.rpc.RetryInfo`. A negative delay is none.
  let
    nanos = max(delay.nanoseconds, 0)
    value = encode(
      duration_pb.Duration(
        seconds: nanos div 1_000_000_000, nanos: int32(nanos mod 1_000_000_000)
      )
    )
  # Its only field is the duration, whose length takes one byte.
  StatusDetail(typeName: retryInfo, value: @[0x0a'u8, byte(value.len)] & value)

proc readRetryInfo(
    value: seq[byte]
): Option[timer.Duration] {.raises: [ProtobufError].} =
  ## The delay, or none if there is none or it is no valid one, as in the other languages.
  var
    reader = initReader(value)
    seconds: int64
    nanos: int32
    found = false
  while (let tag = reader.readTag(); tag != 0):
    if tag shr 3 != 1:
      reader.skip(tag)
      continue
    if tag != 0x0a:
      return none(timer.Duration)
    let limit = reader.enter()
    while (let part = reader.readTag(); part != 0):
      case part
      of 0x08:
        seconds = reader.getInt64()
      of 0x10:
        nanos = reader.getInt32()
      elif part shr 3 in 1'u32 .. 2'u32:
        return none(timer.Duration)
      else:
        reader.skip(part)
    reader.leave(limit)
    found = true
  if not found or seconds < 0 or nanos notin 0'i32 .. 999_999_999'i32:
    return none(timer.Duration)
  some(timer.seconds(min(seconds, longest.seconds)) + nanoseconds(int64(nanos)))

proc retryDelay*(status: Status): Option[timer.Duration] =
  ## How long the server asks to wait before trying again, if it does: the first valid delay in the
  ## details, and a century at most.
  for detail in status.details:
    if detail.typeName == retryInfo:
      try:
        result = readRetryInfo(detail.value)
      except ProtobufError:
        continue
      if result.isSome:
        return
