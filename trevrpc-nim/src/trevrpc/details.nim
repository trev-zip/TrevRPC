## The details of a status, which are protobuf messages.

import std/options
import chronos/timer
import protobuf_nim/runtime
import protobuf_nim/google/protobuf/duration_pb as duration_pb
import ./status

{.push raises: [], gcsafe.}

const
  retryInfo = "google.rpc.RetryInfo"
  longest = days(36500) ## The longest delay, however long the server says.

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
  ## `google.rpc.RetryInfo`.
  let value = encode(
    duration_pb.Duration(
      seconds: delay.nanoseconds div 1_000_000_000,
      nanos: int32(delay.nanoseconds mod 1_000_000_000),
    )
  )
  # Its only field is the duration, whose length takes one byte.
  StatusDetail(typeName: retryInfo, value: @[0x0a'u8, byte(value.len)] & value)

proc readRetryInfo(value: seq[byte]): timer.Duration {.raises: [ProtobufError].} =
  var
    reader = initReader(value)
    delay: duration_pb.Duration
  while (let tag = reader.readTag(); tag != 0):
    if tag == 0x0a:
      let limit = reader.enter()
      mergeFields(delay, reader, 0)
      reader.leave(limit)
    else:
      reader.skip(tag)
  # Whatever the server says, it can be waited for.
  if delay.seconds < 0:
    return ZeroDuration
  let seconds = min(delay.seconds, longest.seconds)
  timer.seconds(seconds) + nanoseconds(int64(clamp(delay.nanos, 0, 999_999_999)))

proc retryDelay*(status: Status): Option[timer.Duration] =
  ## How long the server asks to wait before trying again, if it does.
  for detail in status.details:
    if detail.typeName == retryInfo:
      try:
        return some(readRetryInfo(detail.value))
      except ProtobufError:
        return none(timer.Duration)
