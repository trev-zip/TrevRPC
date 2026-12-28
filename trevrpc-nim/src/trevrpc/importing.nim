## `importProto`, which imports the services of a proto with its messages.

import std/[compilesettings, macros, os]
import protobuf_nim/importing
import ./services

macro importServicesFor*(
    path: static string, roots: static openArray[string], importer: static string
): untyped =
  ## What `importProto` is for the file `importer`.
  let project = querySetting(projectPath)
  result = newTree(nnkImportStmt)
  for module in modulesOf(path, importer.parentDir, project, roots, [servicesCompanion]):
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
  importServicesFor(path, roots, instantiationInfo(-1, fullPaths = true).filename)
