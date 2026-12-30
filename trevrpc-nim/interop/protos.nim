## The interop services (interop/proto), and what the server and the client have in common.

import trevrpc, trevrpc/protovalidate

# Some of the protos have services and no messages.
{.warning[UnusedImport]: off.}

const roots = ["../../interop/proto", "../../proto"]

# The server validates requests, so it has to know of all of them what their rules are, or that they have
# none.
importProtoWithRules("interop.proto", roots)
importProtoWithRules("unreliable.proto", roots)
importProtoWithRules("compressed.proto", roots)
importProtoWithRules("early_data.proto", roots)
importProtoWithRules("editions.proto", roots)
importProtoWithRules("live_bench.proto", roots)
importProtoWithRules("validated.proto", roots)
importProtoWithRules("validation_bench.proto", roots)
importProto("buf/validate/validate.proto", roots)

export
  interop_pb, interop_trevrpc_rules, unreliable_trevrpc_rules, compressed_pb,
  compressed_trevrpc_rules
export
  early_data_trevrpc_rules, editions_pb, editions_trevrpc_rules, validated_pb,
  validated_trevrpc_rules
export
  live_bench_pb, live_bench_trevrpc_rules, validation_bench_pb,
  validation_bench_trevrpc_rules, validate_pb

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
