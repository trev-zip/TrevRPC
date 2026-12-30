## protoc-gen-trevrpc-nim: a plugin of protoc that writes the modules of services, which `importProto`
## makes while Nim compiles.
##
##   protoc --nim_out=gen --trevrpc-nim_out=gen -Iproto proto/greet.proto
##
## They import the modules of the messages, which protobuf-nim's protoc-gen-nim writes.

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
  if request.parameter.len > 0:
    raise newException(
      DescriptorError,
      "protoc-gen-trevrpc-nim takes no parameters, got " & request.parameter.escape,
    )
  let generator = initGenerator(request.files)
  for file in request.files:
    if file.name notin request.generate:
      continue
    let content = servicesCompanion.generate(generator, file)
    # A file without services has none.
    if content.len > 0:
      result.add CodeGeneratorResponse_File(
        name: some(modulePath(file.name, servicesCompanion.suffix) & ".nim"),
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
