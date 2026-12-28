## What the options of methods in a schema give, and which ones are refused.

import std/strutils
import protobuf_nim
import protobuf_nim/[codegen, descriptors]
import trevrpc/services

importProto "google/protobuf/descriptor.proto"
importProto("trevrpc/options.proto", roots = ["../../proto"])

type Kind = enum
  unary
  clientStreaming
  serverStreaming
  bidirectional

proc generated(
    kind: Kind,
    settings: options_pb.MethodOptions,
    input = "test.Plain",
    output = "test.Plain",
): string =
  ## The code for a service that has one such method.
  var
    options: descriptor_pb.MethodOptions
    redacted: descriptor_pb.FieldOptions
  options.`method` = some(settings)
  redacted.debugRedact = some(true)
  proc text(bytes: seq[byte]): string =
    for value in bytes:
      result.add char(value)

  proc message(name: string, fields: varargs[Field]): Message =
    Message(name: name, fullName: "test." & name, fields: @fields)

  let file = ProtoFile(
    name: "test.proto",
    package: "test",
    messages: @[
      message("Plain", Field(name: "text", number: 1, kind: typeString)),
      message(
        "Secret",
        Field(name: "text", number: 1, kind: typeString, options: text(redacted.encode)),
      ),
      # It contains itself before what it contains of the other.
      message(
        "Outer",
        Field(name: "outer", number: 1, kind: typeMessage, typeName: "test.Outer"),
        Field(name: "secret", number: 2, kind: typeMessage, typeName: "test.Secret"),
      ),
    ],
    services: @[
      Service(
        name: "Service",
        fullName: "test.Service",
        methods: @[
          Method(
            name: "Call",
            input: input,
            output: output,
            clientStreaming: kind in {clientStreaming, bidirectional},
            serverStreaming: kind in {serverStreaming, bidirectional},
            options: text(options.encode),
          )
        ],
      )
    ],
  )
  servicesCompanion.generate(initGenerator(@[file]), file)

proc settings(code: string): string =
  ## What the method's options are in the code.
  let start = code.find("MethodOptions(")
  code[start + "MethodOptions(".len ..< code.find(",\n", start)].strip(
    leading = false, chars = {')'}
  )

template refuses(kind: Kind, settings: options_pb.MethodOptions, why: string) =
  try:
    discard generated(kind, settings)
    doAssert false, "it should be refused: " & why
  except DescriptorError as error:
    doAssert error.msg == "test.Service.Call: " & why, error.msg

const
  message = Compression.MESSAGE
  stream = Compression.STREAM
  droppable = Delivery.DROPPABLE
  unreliable = Delivery.UNRELIABLE

type Options = options_pb.MethodOptions

doAssert generated(unary, Options()).settings == ""

# Compression, which messages with a redacted field do not have, in the direction they are in.
doAssert generated(unary, Options(compression: message)).settings ==
  "compressRequests: true, compressResponses: true"
doAssert generated(bidirectional, Options(compression: message)).settings ==
  "compressRequests: true, compressResponses: true"
doAssert generated(serverStreaming, Options(compression: stream)).settings ==
  "compressRequests: true, compressResponses: true, compressResponseStream: true"
doAssert generated(bidirectional, Options(compression: stream), input = "test.Secret").settings ==
  "compressResponses: true, compressResponseStream: true"
doAssert generated(bidirectional, Options(compression: stream), output = "test.Outer").settings ==
  "compressRequests: true, compressRequestStream: true"
refuses(
  unary, Options(compression: stream), "COMPRESSION_STREAM requires a streaming method"
)
refuses(unary, Options(compression: Compression(3)), "unknown compression 3")

# Delivery.
doAssert generated(
  bidirectional, Options(requestDelivery: droppable, responseDelivery: unreliable)
).settings ==
  "requestDelivery: trevrpc_options.Droppable, " &
  "responseDelivery: trevrpc_options.Unreliable"
for kind in [unary, serverStreaming]:
  refuses(
    kind,
    Options(requestDelivery: droppable),
    "a request_delivery other than DELIVERY_UNSPECIFIED requires a client-streaming or " &
      "bidirectional method",
  )
for kind in [unary, clientStreaming]:
  refuses(
    kind,
    Options(responseDelivery: unreliable),
    "a response_delivery other than DELIVERY_UNSPECIFIED requires a server-streaming or " &
      "bidirectional method",
  )

# Early data needs a request that is complete when it is sent.
doAssert generated(serverStreaming, Options(earlyData: true)).settings ==
  "earlyData: true"
for kind in [clientStreaming, bidirectional]:
  refuses(
    kind,
    Options(earlyData: true),
    "early_data requires a unary or server-streaming method",
  )

# Priority.
doAssert "urgency: 3, incremental: true" in
  generated(unary, Options(priority: some(options_pb.Priority(incremental: true)))).settings
doAssert "urgency: 0, incremental: false" in
  generated(unary, Options(priority: some(options_pb.Priority(urgency: some(0'u32))))).settings
refuses(
  unary,
  Options(priority: some(options_pb.Priority(urgency: some(8'u32)))),
  "priority urgency 8 is above 7",
)

echo "ok"
