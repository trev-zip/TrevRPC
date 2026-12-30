## `importProto`, which imports the services of a proto with its messages.

import std/[compilesettings, macros, os, strutils]
import protobuf_nim/importing
import ./services

const bundled* = currentSourcePath().parentDir.replace('\\', '/') & "/protos"
  ## Private. Has `trevrpc/options.proto`, a copy of the one in proto/, for protos to import.

macro importServicesFor*(
    path: static string, roots: static openArray[string], importer: static string
): untyped =
  ## What `importProto` is for the file `importer`.
  let project = querySetting(projectPath)
  result = newTree(nnkImportStmt)
  for module in modulesOf(
    path, importer.parentDir, project, roots, [servicesCompanion()], [bundled]
  ):
    result.add newLit(module)

template importProto*(path: static string, roots: static openArray[string] = []) =
  ## Imports a proto as `protobuf_nim`'s does, with the methods and clients of its services:
  ##
  ## ```nim
  ## importProto "../proto/greet.proto"
  ##
  ## let greeter = GreeterClient(channel: channel)
  ## echo (await greeter.greet(GreetRequest(name: "Nim"))).message
  ##
  ## server.handle(GreeterGreet) do(
  ##   call: ServerCall, request: GreetRequest
  ## ) -> Future[GreetReply] {.async.}:
  ##   return GreetReply(message: "Hello, " & request.name)
  ## ```
  ##
  ## `trevrpc/options.proto` is there for it to import, in every root.
  importServicesFor(path, roots, instantiationInfo(-1, fullPaths = true).filename)
