## The interop services (interop/proto), and what the server and the client have in common.

import trevrpc

# Some of the protos have services and no messages.
{.warning[UnusedImport]: off.}

const roots = ["../../interop/proto", "../../proto"]

importProto("interop.proto", roots)
importProto("unreliable.proto", roots)
importProto("compressed.proto", roots)
importProto("early_data.proto", roots)
importProto("editions.proto", roots)
importProto("live_bench.proto", roots)
importProto("validated.proto", roots)
importProto("buf/validate/validate.proto", roots)

export
  interop_pb, interop_trevrpc, unreliable_trevrpc, compressed_pb, compressed_trevrpc
export
  early_data_trevrpc, editions_pb, editions_trevrpc, validated_pb, validated_trevrpc
export live_bench_pb, live_bench_trevrpc, validate_pb

proc interopDictionaries*(path: string): seq[Dictionary] {.raises: [IOError].} =
  ## The dictionary at `path` for the messages of Echo, or none without a path.
  if path.len == 0:
    return
  let content = readFile(path)
  @[
    Dictionary(
      data: @(content.toOpenArrayByte(0, content.high)),
      messages: @[protoName(EchoRequest), protoName(EchoResponse)],
    )
  ]

proc find*(metadata: Metadata, key: string): Option[string] =
  ## The value of an entry, as text.
  for entry in metadata:
    if entry.key == key:
      var text = newString(entry.value.len)
      for index, value in entry.value:
        text[index] = char(value)
      return some(text)

proc entry*(key, value: string): tuple[key: string, value: seq[byte]] =
  (key, @(value.toOpenArrayByte(0, value.high)))
