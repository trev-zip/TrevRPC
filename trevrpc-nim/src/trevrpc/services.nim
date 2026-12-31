## Generates the methods and clients of a proto's services: while Nim compiles, for `importProto`, and as
## files, for `protoc-gen-trevrpc-nim`.

import std/[options, sets, strutils]
import protobuf_nim/[codegen, descriptors, names]

const
  methodOptions = 58247 ## The number of `(trevrpc.method)`.
  debugRedact = 16 ## The number of the option of fields that are not to be shown.

type Settings = object ## What `(trevrpc.method)` says, in proto/trevrpc/options.proto.
  requestDelivery, responseDelivery, compression: uint64
  urgency: Option[uint64]
  incremental, hasPriority, earlyData: bool

proc readSettings(options: string): Settings =
  for (number, _, extension) in options.fields:
    if number != methodOptions:
      continue
    # One that is there twice is merged.
    for (number, value, bytes) in extension.fields:
      case number
      of 5:
        result.compression = value
      of 6:
        result.hasPriority = true
        for (number, value, _) in bytes.fields:
          case number
          of 1:
            result.urgency = some(value)
          of 2:
            result.incremental = value != 0
          else:
            discard
      of 7:
        result.requestDelivery = value
      of 8:
        result.responseDelivery = value
      of 9:
        result.earlyData = value != 0
      else:
        discard

proc isRedacted(generator: Generator, message: string): bool =
  ## Whether a message has a field marked `debug_redact`, itself or in one that it contains. The size
  ## of what is compressed says something about its content, so `compression` leaves these out.
  var seen = [message].toHashSet
  var pending = @[message]
  while pending.len > 0:
    for field in generator.message(pending.pop()).fields:
      for (number, value, _) in field.options.fields:
        if number == debugRedact and value != 0:
          return true
      if field.kind in {typeMessage, typeGroup} and
          not seen.containsOrIncl(field.typeName):
        pending.add field.typeName

proc settingsCode(generator: Generator, rpc: Method, fullName: string): string =
  ## The options of a method, or an error if it cannot have them.
  let settings = readSettings(rpc.options)
  template refuse(what: string) =
    raise newException(DescriptorError, fullName & ": " & what)

  var fields: seq[string]
  # One that this does not know is reliable, as is a missing one.
  const deliveries = ["", "trevrpc_options.Droppable", "trevrpc_options.Unreliable"]
  if settings.requestDelivery in 1'u64 .. 2'u64:
    if not rpc.clientStreaming:
      refuse "a request_delivery other than DELIVERY_UNSPECIFIED requires a client-streaming or bidirectional method"
    fields.add "requestDelivery: " & deliveries[int(settings.requestDelivery)]
  if settings.responseDelivery in 1'u64 .. 2'u64:
    if not rpc.serverStreaming:
      refuse "a response_delivery other than DELIVERY_UNSPECIFIED requires a server-streaming or bidirectional method"
    fields.add "responseDelivery: " & deliveries[int(settings.responseDelivery)]
  if settings.compression > 2:
    refuse "unknown compression " & $settings.compression
  if settings.compression > 0:
    let stream = settings.compression == 2
    if stream and not (rpc.clientStreaming or rpc.serverStreaming):
      refuse "COMPRESSION_STREAM requires a streaming method"
    if not generator.isRedacted(rpc.input):
      fields.add "compressRequests: true"
      if stream and rpc.clientStreaming:
        fields.add "compressRequestStream: true"
    if not generator.isRedacted(rpc.output):
      fields.add "compressResponses: true"
      if stream and rpc.serverStreaming:
        fields.add "compressResponseStream: true"
  if settings.earlyData:
    if rpc.clientStreaming:
      refuse "early_data requires a unary or server-streaming method"
    fields.add "earlyData: true"
  if settings.hasPriority:
    let urgency = settings.urgency.get(3)
    if urgency > 7:
      refuse "priority urgency " & $urgency & " is above 7"
    fields.add "priority: options.some(trevrpc_options.Priority(urgency: " & $urgency &
      ", incremental: " & $settings.incremental & "))"
  "MethodOptions(" & fields.join(", ") & ")"

const libraryTypes = [
  "AuthorizationRequest", "AuthorizerErrorHandler", "BidirectionalMethod", "Call",
  "CallFinish", "CallInfo", "CallOptions", "CallReport", "CallReporter",
  "ChannelOptions", "ChannelState", "Client", "ClientCertificates",
  "ClientStreamingMethod", "CongestionControl", "ConnectionStats", "Delivery",
  "DevelopmentCertificate", "Dictionary", "DictionaryViews", "ErrorHandler", "Handlers",
  "HttpHeaders", "HttpRequest", "HttpResponse", "HttpVersion", "MessageOptions",
  "MessageStream", "Metadata", "MethodKind", "MethodOptions", "NamedCertificate",
  "Priority", "ProtoMap", "ProtobufError", "RateLimit", "RateLimitOptions",
  "RatePolicy", "RequestCall", "RequestRules", "RequestStream", "RequestsReceived",
  "Response", "ResponseCall", "ResponseStream", "RpcChannel", "RpcError", "RpcMethod",
  "SendResult", "Server", "ServerCall", "ServerOptions", "ServerStreamingMethod",
  "Session", "Status", "StatusCode", "StatusDetail", "StreamingCall", "TimedMessage",
  "Transport", "UnaryMethod", "UnaryResponse", "UnknownFields", "Wire",
] ## What a program that imports `trevrpc` has already.

proc splitReference(generator: Generator, fullName: string): (string, string) =
  ## The module of a message or an enum, as it is imported, and its name there.
  let parts = generator.reference(fullName).split('.', maxsplit = 1)
  (parts[0], parts[1].strip(chars = {'`'}))

proc addNames(
    names: var HashSet[string], generator: Generator, messages: seq[Message]
) =
  ## Adds the names of the types that messages have in Nim.
  for message in messages:
    if message.mapEntry:
      continue
    let name = generator.splitReference(message.fullName)[1]
    names.incl name
    for oneof in message.oneofs:
      let choice = name & typeName(oneof.name)
      names.incl choice
      names.incl choice & "Kind"
    for enumType in message.enums:
      names.incl generator.splitReference(enumType.fullName)[1]
    names.addNames(generator, message.messages)

proc takenNames(generator: Generator, file: ProtoFile, types: seq[string]): Scope =
  ## The names that a program has besides those of the services, which must not be the same.
  var names = libraryTypes.toHashSet
  names.addNames(generator, file.messages)
  for enumType in file.enums:
    names.incl generator.splitReference(enumType.fullName)[1]
  for fullName in types:
    names.incl generator.splitReference(fullName)[1]
  for name in names:
    discard result.take(name)

proc generateServices(
    generator: Generator, file: ProtoFile, rulesSuffix: string
): string =
  ## With a `rulesSuffix`, methods have the rules of their requests, which protovalidate-nim's companion
  ## of that suffix checks.
  if file.services.len == 0:
    return
  var types: seq[string]
  for service in file.services:
    for rpc in service.methods:
      types.add [rpc.input, rpc.output]
  result = "# Generated by trevrpc-nim from " & file.name & ". Do not edit.\n\n"
  result.add "{.warning[UnusedImport]: off, warning[Deprecated]: off.}\n\n"
  # The names of these are used with their module in front where a schema may have the same ones.
  result.add "import std/options\nimport trevrpc/client as trevrpc_client\n"
  result.add "import trevrpc/options as trevrpc_options\nimport trevrpc/typed as trevrpc_typed\n"
  result.add generator.imports(file, types)
  # Calls and handlers find these where they are used, which need not import the protos of all types.
  var modules: seq[string]
  for fullName in types:
    let module = generator.splitReference(fullName)[0]
    if module notin modules:
      modules.add module
      result.add "export " & module & ".protoName, " & module & ".mergeFields, " & module &
        ".fieldsLen, " & module & ".writeFields,\n  " & module & ".missingRequired, " &
        module & ".`==`, " & module & ".`$`\n"
  if rulesSuffix.len > 0:
    result.add "import trevrpc/protovalidate as trevrpc_protovalidate\n"
    var checked: seq[string]
    for service in file.services:
      for rpc in service.methods:
        let name = generator.fileOf(rpc.input).name
        if name notin checked:
          checked.add name
          result.add generator.importCompanion(file, name, rulesSuffix)
  var scope = generator.takenNames(file, types)
  for service in file.services:
    var clientProcs: string
    let client = scope.take(typeName(service.name) & "Client", "Service")
    # The client's field is found before a proc of its name.
    var procs: Scope
    discard procs.take("channel")
    for rpc in service.methods:
      let
        fullName = service.fullName & "." & rpc.name
        (kind, typed) =
          if rpc.clientStreaming and rpc.serverStreaming:
            ("BidirectionalStreaming", "BidirectionalMethod")
          elif rpc.clientStreaming:
            ("ClientStreaming", "ClientStreamingMethod")
          elif rpc.serverStreaming:
            ("ServerStreaming", "ServerStreamingMethod")
          else:
            ("Unary", "UnaryMethod")
        messages =
          "[" & generator.reference(rpc.input) & ", " & generator.reference(rpc.output) &
          "]"
        name = scope.take(typeName(service.name) & typeName(rpc.name), "Method")
        comment = commentLines(rpc.comment, "  ")
        rules =
          if rulesSuffix.len > 0:
            ",\n  rules: trevrpc_protovalidate.rulesOf(" & generator.reference(
              rpc.input
            ) & ")"
          else:
            ""
      result.add "\nlet " & quoted(name) & "* = trevrpc_typed." & typed & messages &
        "(\n  raw: trevrpc_options.newMethod(\n    \"/" & service.fullName & "/" &
        rpc.name & "\",\n    trevrpc_options." & kind & ",\n    \"" & rpc.input &
        "\",\n    \"" & rpc.output & "\",\n    trevrpc_options." &
        settingsCode(generator, rpc, fullName) & ",\n  )" & rules & "\n)\n"
      result.add if comment.len > 0:
        comment
      else:
        "  ## " & fullName & "\n"

      let request =
        if rpc.clientStreaming:
          ""
        else:
          ", request: " & generator.reference(rpc.input)
      clientProcs.add "\ntemplate " & quoted(procs.take(fieldName(rpc.name), "Method")) &
        "*(\n    client: " & quoted(client) & request &
        ", options = trevrpc_options.CallOptions()\n): untyped =\n"
      clientProcs.add if comment.len > 0:
        comment
      else:
        "  ## Calls " & fullName & ".\n"
      clientProcs.add "  trevrpc_typed.call(client.channel, " & quoted(name) &
        (if rpc.clientStreaming: "" else: ", request") & ", options)\n"
    result.add "\ntype " & quoted(client) & "* = object\n"
    let comment = commentLines(service.comment, "  ")
    result.add if comment.len > 0:
      comment
    else:
      "  ## Calls " & service.fullName & ".\n"
    result.add "  channel*: trevrpc_client.RpcChannel\n"
    result.add clientProcs

proc servicesCompanion*(rulesSuffix = ""): Companion =
  ## The modules of services. `rulesSuffix` is that of protovalidate-nim's companion, if methods are to
  ## have the rules of their requests.
  Companion(
    suffix:
      if rulesSuffix.len > 0:
        "trevrpc_" & rulesSuffix
      else:
        "trevrpc",
    generate: proc(generator: Generator, file: ProtoFile): string =
      generateServices(generator, file, rulesSuffix),
  )
