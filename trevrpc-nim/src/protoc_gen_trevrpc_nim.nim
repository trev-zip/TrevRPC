## protoc-gen-trevrpc-nim: a plugin of protoc that writes the modules of services, which `importProto`
## makes while Nim compiles.
##
##   protoc --nim_out=gen --trevrpc-nim_out=gen -Iproto proto/greet.proto
##
## They import the modules of the messages, which protobuf-nim's protoc-gen-nim writes. With the option
## `rules`, methods have the rules of their requests, as `importProtoWithRules` gives them, and the modules
## import those that protovalidate-nim's protoc-gen-nim-rules writes:
##
##   protoc --nim_out=gen --nim-rules_out=gen --trevrpc-nim_out=rules:gen -Iproto proto/greet.proto
##
## `rules_deferred` is for those that it writes with `defer_errors`.

import std/[options, os, strutils]
import protobuf_nim/[codegen, descriptors]
import protobuf_nim/google/protobuf/compiler/plugin_pb
import protobuf_nim/runtime
import trevrpc/services

const
  NimblePkgVersion {.strdefine.} = "(devel)" ## Nimble and Nix say which one they build.
  proto3Optional = 1
  editions = 2

proc generate(request: Request): seq[CodeGeneratorResponse_File] =
  var rulesSuffix: string
  for option in request.parameter.split(','):
    case option
    of "":
      discard
    of "rules", "rules_deferred":
      # What the names of protovalidate-nim's modules end with, the latter with its `defer_errors`.
      rulesSuffix = option
    else:
      raise newException(
        DescriptorError,
        "protoc-gen-trevrpc-nim takes rules or rules_deferred, got " & option.escape,
      )
  let services = servicesCompanion(rulesSuffix)
  let generator = initGenerator(request.files)
  for file in request.files:
    if file.name notin request.generate:
      continue
    let content = services.generate(generator, file)
    # A file without services has none.
    if content.len > 0:
      result.add CodeGeneratorResponse_File(
        name: some(modulePath(file.name, services.suffix) & ".nim"),
        content: some(content),
      )

proc respond(input: string): CodeGeneratorResponse =
  ## The response to an encoded `CodeGeneratorRequest`.
  result = CodeGeneratorResponse(
    supportedFeatures: some(uint64(proto3Optional or editions)),
    minimumEdition: some(int32(editionProto2)),
    maximumEdition: some(int32(edition2024)),
  )
  try:
    result.file = generate(readRequest(input))
  except DescriptorError as error:
    result.error = some(error.msg)

if paramCount() > 0 and paramStr(1) == "--version":
  echo "protoc-gen-trevrpc-nim ", NimblePkgVersion
else:
  let response = respond(stdin.readAll()).encode
  if stdout.writeBytes(response, 0, response.len) != response.len:
    quit "protoc-gen-trevrpc-nim: cannot write the response"
