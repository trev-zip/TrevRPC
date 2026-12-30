## Checks requests against the `buf.validate` rules of their schema, with protovalidate-nim, whose code is
## generated while Nim compiles. `trevrpc` does not import this module, so that only programs that do
## compile it.

import std/[compilesettings, macros, os]
import protobuf_nim/importing as protobuf_importing
import protovalidate_nim
import protovalidate_nim/importing as rules_importing
import protovalidate_nim/rules
import ./importing, ./services, ./status, ./typed

const
  deferErrors {.booldefine: "protovalidateDeferErrors".} = false
    ## Whether rules that make no sense fail requests, instead of the compiler.
  maxDetailViolations* = 100 ## The most violations that the detail of a status lists.

macro importServicesWithRulesFor*(
    path: static string, roots: static openArray[string], importer: static string
): untyped =
  ## What `importProtoWithRules` is for the file `importer`.
  let
    project = querySetting(projectPath)
    checks = rulesCompanion(deferErrors)
  result = newTree(nnkImportStmt)
  for module in modulesOf(
    path,
    importer.parentDir,
    project,
    roots,
    [checks, servicesCompanion(checks.suffix)],
    [bundled, rulesRoot],
  ):
    result.add newLit(module)

template importProtoWithRules*(
    path: static string, roots: static openArray[string] = []
) =
  ## Imports a proto as `importProto` does, with the rules of its messages, which servers and channels
  ## with `validateRequests` check:
  ##
  ## ```nim
  ## importProtoWithRules "../proto/greet.proto"
  ##
  ## let server = newServer(ServerOptions(validateRequests: true, certificate: ...))
  ## ```
  ##
  ## A request that breaks them fails as `InvalidArgument`, with a `buf.validate.Violations` as a detail.
  ## `buf/validate/validate.proto` is there for it to import, in every root. Rules that make no sense,
  ## such as an expression that names a field that is not there, are errors of the compiler.
  importServicesWithRulesFor(
    path, roots, instantiationInfo(-1, fullPaths = true).filename
  )

{.push raises: [], gcsafe.}

proc toStatus(violations: seq[Violation]): Status =
  result = Status(
    code: InvalidArgument,
    message: "validation error: " & $violations[0],
    details: @[
      StatusDetail(
        typeName: violationsType,
        value: encodeViolations(
          violations.toOpenArray(0, min(violations.len, maxDetailViolations) - 1)
        ),
      )
    ],
  )
  if violations.len > 1:
    result.message.add " (and " & $(violations.len - 1) & " more)"

proc checkRequest*[T](request: T) {.raises: [RpcError].} =
  ## Raises what a server with `validateRequests` fails a call with whose request this is, or nothing if
  ## it is valid, such as for the tests of a schema. Its proto must have been imported with
  ## `importProtoWithRules`.
  mixin hasRules, checkRules
  let violations =
    try:
      validate(request)
    except RuleError as error:
      raise newRpcError(Internal, "request validation failed: " & error.msg)
  if violations.len > 0:
    raise newRpcError(violations.toStatus)

proc rulesOf*[T](_: typedesc[T]): RequestRules[T] =
  ## The rules that the schema of a message has, for the methods that `importProtoWithRules` makes.
  mixin hasRules, checkRules
  if ruleCheck(T).isNil:
    # Neither the message nor what is in it has any.
    requestRules[T](nil)
  else:
    requestRules[T](checkRequest[T])
