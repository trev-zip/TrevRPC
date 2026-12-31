## Checks the requests of a service against the rules of its schema, on servers and on channels. With
## `generated`, its modules are those that the plugins of protoc wrote.

import std/[sequtils, strutils]
import chronos
import trevrpc
import trevrpc/protovalidate
import ./support

when defined(generated):
  import protobuf_nim/google/protobuf/empty_pb
  import people_pb, people_rules
  import accounts_pb, accounts_rules, accounts_trevrpc_rules
else:
  importProto "google/protobuf/empty.proto"
  importProtoWithRules("rules/people.proto", roots = ["rules"])
  importProtoWithRules("rules/accounts.proto", roots = ["rules"])

const Violations = "buf.validate.Violations"

proc handleAccounts(handlers: Handlers, handled: ref int) =
  handlers.handle(AccountsCreate) do(
    call: ServerCall, request: Account
  ) -> Future[Account] {.async.}:
    inc handled[]
    return request
  handlers.handle(AccountsCreateAll) do(call: RequestStream[Account]) -> Future[Account] {.
    async
  .}:
    while (let request = await call.receive(); request.isSome):
      inc handled[]
      result.name.add request.get.name
  handlers.handle(AccountsWatch) do(call: ResponseStream[Account], request: Account) {.
    async
  .}:
    inc handled[]
    doAssert await call.send(request)
  handlers.handle(AccountsEdit) do(call: MessageStream[Account, Account]) {.async.}:
    while (let request = await call.receive(); request.isSome):
      inc handled[]
      doAssert await call.send(request.get)
  handlers.handle(AccountsGreet) do(call: ServerCall, request: Person) -> Future[Empty] {.
    async
  .}:
    inc handled[]
  handlers.handle(AccountsClear) do(call: ServerCall, request: Empty) -> Future[Empty] {.
    async
  .}:
    inc handled[]

proc newAccountsServer(
    certificate: DevelopmentCertificate, validates: bool, handled: ref int
): Server =
  result = newServer(
    ServerOptions(
      address: "127.0.0.1",
      developmentCertificate: certificate,
      validateRequests: validates,
    )
  )
  result.handleAccounts(handled)

proc check(status: Status, message: string) =
  ## A request broke a rule, which the detail says too.
  doAssert status.code == InvalidArgument, $status
  doAssert status.message == message, status.message
  doAssert status.details.len == 1 and status.details[0].typeName == Violations
  doAssert "string.min_len" in status.details[0].value.text

const nameless = "validation error: name: must be at least 1 characters"

proc testUnary(accounts: AccountsClient, handled: ref int, failed: string) {.async.} =
  ## What calls with one request get, whoever checks it. `failed` is what clients hear of rules that
  ## fail.
  handled[] = 0
  discard await accounts.create(Account(name: "a"))
  doAssert handled[] == 1
  check(expectError(InvalidArgument, await accounts.create(Account())), nameless)
  let several = expectError(
    InvalidArgument, await accounts.create(Account(tags: @["long", "too long", "ok"]))
  )
  check(several, nameless & " (and 2 more)")
  let watched =
    expectError(InvalidArgument, await accounts.watch(Account(name: "")).receive())
  check(watched, nameless)
  # The rules of a message of another proto.
  let young = expectError(InvalidArgument, await accounts.greet(Person(age: 17)))
  doAssert young.message.startsWith("validation error: age: "), young.message
  # Nobody can say whether this one is valid.
  let unknown =
    expectError(Internal, await accounts.create(Account(name: "a", parts: some(0'i32))))
  doAssert unknown.message.startsWith(failed), unknown.message
  doAssert handled[] == 1
  discard await accounts.greet(Person(age: 18))
  discard await accounts.clear(Empty())
  doAssert handled[] == 3

proc testServer(client: Client, certificate: DevelopmentCertificate) {.async.} =
  let
    handled = new int
    server = newAccountsServer(certificate, validates = true, handled)
  await server.start()
  let
    channel = await client.connect(server, certificate)
    accounts = AccountsClient(channel: channel)
  await accounts.testUnary(handled, "internal server error")
  # A request in a stream fails the call once the handler gets to it.
  for count in 0 .. 1:
    handled[] = 0
    let call = accounts.createAll()
    for _ in 1 .. count:
      doAssert await call.send(Account(name: "a"))
    discard await call.send(Account())
    check(expectError(InvalidArgument, await call.receive()), nameless)
    doAssert handled[] == count
  let edited = accounts.edit()
  doAssert await edited.send(Account(name: "a"))
  doAssert (await edited.receive()).get.name == "a"
  discard await edited.send(Account())
  check(expectError(InvalidArgument, await edited.receive()), nameless)
  await channel.close()
  await server.stop()

proc testThreads(client: Client, certificate: DevelopmentCertificate) {.async.} =
  ## The rules, and the methods that have them, are for every thread of a server.
  let server = newServer(
    ServerOptions(
      address: "127.0.0.1", developmentCertificate: certificate, validateRequests: true
    ),
    2,
    proc(handlers: Handlers) =
      handlers.handleAccounts(new int),
  )
  await server.start()
  let
    channel = await client.connect(server, certificate)
    accounts = AccountsClient(channel: channel)
  # Each of them takes one of two.
  for _ in 1 .. 2:
    check(expectError(InvalidArgument, await accounts.create(Account())), nameless)
  for _ in 1 .. 2:
    doAssert (await accounts.create(Account(name: "a"))).message.name == "a"
  await channel.close()
  await server.stop()

proc testChannel(client: Client, certificate: DevelopmentCertificate) {.async.} =
  let
    handled = new int
    # It takes everything, so what fails did on the client.
    server = newAccountsServer(certificate, validates = false, handled)
  await server.start()
  let
    options = ChannelOptions(
      rootCertificates: certificate.pem,
      onlyRootCertificates: true,
      validateRequests: true,
    )
    channel = await client.connect("https://127.0.0.1:" & $server.port, options)
    accounts = AccountsClient(channel: channel)
  await accounts.testUnary(handled, "request validation failed: ")
  handled[] = 0
  # The call goes on without the request that was not sent.
  let call = accounts.createAll()
  doAssert await call.send(Account(name: "a"))
  check(expectError(InvalidArgument, await call.send(Account())), nameless)
  doAssert await call.send(Account(name: "b"))
  call.finish()
  doAssert (await call.receive()).get.name == "ab"
  doAssert handled[] == 2

  # Without the option, nobody checks.
  let trusting = await client.connect(server, certificate)
  discard await AccountsClient(channel: trusting).create(Account())
  doAssert handled[] == 3

  # A method of which nobody said what the rules are is no method without any.
  let raw = UnaryMethod[Account, Account](raw: AccountsCreate.raw)
  let unknown = expectError(Internal, await channel.call(raw, Account(name: "a")))
  doAssert "its rules are not known" in unknown.message, unknown.message
  doAssert handled[] == 3
  await channel.close()
  await trusting.close()
  await server.stop()

proc testOwnRules(client: Client, certificate: DevelopmentCertificate) {.async.} =
  ## An application can check what no schema says.
  var create = AccountsCreate
  create.rules = requestRules(
    proc(request: Account) {.gcsafe, raises: [RpcError].} =
      if request.name == "root":
        raise newRpcError(PermissionDenied, "not that one")
  )
  let server = newServer(
    ServerOptions(
      address: "127.0.0.1", developmentCertificate: certificate, validateRequests: true
    )
  )
  server.handle(create) do(call: ServerCall, request: Account) -> Future[Account] {.
    async
  .}:
    return request
  let unknown = UnaryMethod[Account, Account](raw: AccountsGreet.raw)
  var refused = false
  try:
    server.handle(unknown) do(call: ServerCall, request: Account) -> Future[Account] {.
      async
    .}:
      return request
  except AssertionDefect as error:
    refused = "its rules are not known" in error.msg
  doAssert refused
  await server.start()
  let channel = await client.connect(server, certificate)
  discard await channel.call(AccountsCreate, Account())
  let status =
    expectError(PermissionDenied, await channel.call(create, Account(name: "root")))
  doAssert status.message == "not that one"
  await channel.close()
  await server.stop()

proc testDetail() =
  ## However much is wrong, the detail does not get longer than this.
  proc failure(tags: int): Status =
    try:
      checkRequest(Account(name: "a", tags: newSeq[string](tags).mapIt("long")))
    except RpcError as error:
      result = error.status

  doAssert failure(0).code == Ok
  let some = failure(maxDetailViolations)
  let more = failure(10_000)
  doAssert more.message.endsWith("(and 9999 more)"), more.message
  # The paths have the indexes of the items, which take no more room than here.
  doAssert more.details[0].value == some.details[0].value

proc main() {.async.} =
  let
    certificate = newDevelopmentCertificate()
    client = newClient()
  testDetail()
  await client.testServer(certificate)
  await client.testThreads(certificate)
  await client.testChannel(certificate)
  await client.testOwnRules(certificate)
  await client.close()
  echo "ok"

waitFor main()
