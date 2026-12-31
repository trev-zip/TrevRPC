## The certificates that a server presents by name, and those of its clients. `openssl` makes them, and
## looks at some of the former.

import std/[options, os, osproc, strutils]
import chronos
import trevrpc
import ./[issuing, support]

let Who = newMethod("/test.v1.Test/Who", Unary)

const Local = "127.0.0.1"

proc issueFor(name: string): Issued =
  ## A server's certificate that signed itself.
  issue(name, ["basicConstraints=critical,CA:FALSE", "subjectAltName=DNS:" & name])

proc named(name: string, issued: Issued): NamedCertificate =
  NamedCertificate(name: name, certificate: issued.certificate, privateKey: issued.key)

proc reach(
    client: Client,
    server: Server,
    roots: Issued,
    transport = Quic,
    name = Local,
    own = Issued(),
): Future[RpcChannel] {.async.} =
  ## A channel that takes the server for `name`, and trusts `roots` alone.
  let port = if transport == Transport.Qmux: server.tcpPort else: server.port
  return await client.connect(
    "https://" & Local & ":" & $port,
    ChannelOptions(
      serverName: name,
      rootCertificates: roots.certificate,
      onlyRootCertificates: true,
      certificate: own.certificate,
      privateKey: own.key,
      transport: transport,
    ),
  )

template refuses(expected: StatusCode, body: untyped) =
  discard expectError(expected, (body; true))

# Of the server.

proc testNames(client: Client) {.async.} =
  let
    default = issue(
      "default.test",
      [
        "basicConstraints=critical,CA:FALSE",
        "subjectAltName=IP:" & Local & ",DNS:c.test",
      ],
    )
    a = issueFor("a.test")
    wildcard = issueFor("*.b.test")
    server = newServer(
      ServerOptions(
        address: Local,
        certificate: default.certificate,
        privateKey: default.key,
        namedCertificates: @[named("a.test", a), named("*.b.test", wildcard)],
      )
    )

  proc expect(name, presented: string, roots: Issued) {.async.} =
    ## Over TCP, `openssl` says what it was shown, and a client only connects over both if it trusts that.
    doAssert server.presents(name).name == presented, name
    for transport in [Quic, Transport.Qmux]:
      await (await client.reach(server, roots, transport, name)).close()

  await server.start()
  await expect("a.test", "a.test", a)
  await expect("x.b.test", "*.b.test", wildcard)
  # Whoever asks for another name, or for none with an address.
  await expect("c.test", "default.test", default)
  await expect(Local, "default.test", default)
  refuses(Unavailable):
    discard await client.reach(server, default, name = "a.test")

  # All of them are replaced together, or none.
  let renewed = issue(
    "renewed.test",
    ["basicConstraints=critical,CA:FALSE", "subjectAltName=DNS:a.test,DNS:c.test"],
  )
  for refused in [
    named("*.b.test", Issued(certificate: wildcard.certificate, key: a.key)),
    named(Local, wildcard),
    named("a.test", wildcard),
  ]:
    refuses(InvalidArgument):
      server.setCertificate(
        renewed.certificate, renewed.key, @[named("a.test", renewed), refused]
      )
  await expect("a.test", "a.test", a)
  await expect("c.test", "default.test", default)
  server.setCertificate(default.certificate, default.key, @[named("a.test", renewed)])
  # The server keeps them when it is started again.
  for _ in 1 .. 2:
    await expect("a.test", "renewed.test", renewed)
    await expect("c.test", "default.test", default)
    doAssert server.presents("x.b.test").name == "default.test"
    await server.stop()
    await server.start()
  server.setCertificate(renewed.certificate, renewed.key)
  await expect("a.test", "renewed.test", renewed)
  await expect("c.test", "renewed.test", renewed)
  await server.stop()

# Of its clients.

proc identify(certificates: seq[seq[byte]]): string =
  ## Whose they are, as the servers of these tests say.
  if certificates.len == 0:
    return "nobody"
  for name in ["billing.test", "shipping.test"]:
    if certificates[0].isFor(name):
      return name & " of " & $certificates.len
  "somebody"

type Identity = distinct string

proc setUp(handlers: Handlers) {.raises: [CatchableError].} =
  handlers.addAuthorizer do(request: AuthorizationRequest) {.async.}:
    request.setValue(Identity(request.clientCertificates.identify))
    if request.clientCertificates.identify.startsWith("shipping.test"):
      raise newRpcError(PermissionDenied, "not for you")
  handlers.addInterceptor do(call: ServerCall) {.async.}:
    doAssert call.clientCertificates.identify == call.value(Identity).get.string
  handlers.handle(Who) do(call: ServerCall) -> Future[seq[byte]] {.async.}:
    return call.clientCertificates.identify.bytes
  handlers.handleHttp do(request: HttpRequest) -> Future[HttpResponse] {.async.}:
    return newHttpResponse(request.clientCertificates.identify)

type Clients = object
  server, authority: Issued
  billing, shipping, chained, stranger, expired: Issued

proc issueClients(): Clients =
  proc issueAuthority(name: string, issuer = Issued()): Issued =
    issue(name, ["keyUsage=critical,keyCertSign"], issuer)

  proc issueClient(
      name: string, issuer: Issued, options: openArray[string] = []
  ): Issued =
    issue(
      name,
      ["basicConstraints=critical,CA:FALSE", "subjectAltName=DNS:" & name],
      issuer,
      options,
    )

  let
    authority = issueAuthority("authority.test")
    intermediate = issueAuthority("intermediate.test", authority)
  result = Clients(
    server: issue(
      "server.test",
      ["basicConstraints=critical,CA:FALSE", "subjectAltName=IP:" & Local],
    ),
    authority: authority,
    billing: issueClient("billing.test", authority),
    shipping: issueClient("shipping.test", authority),
    chained: issueClient("billing.test", intermediate),
    stranger: issueClient("billing.test", issueAuthority("other.test")),
    expired: issueClient(
      "billing.test",
      authority,
      ["-not_before", "20200101000000Z", "-not_after", "20200102000000Z"],
    ),
  )
  result.chained.certificate.add intermediate.certificate

proc ask(
    client: Client, server: Server, clients: Clients, transport: Transport, own: Issued
): Future[string] {.async.} =
  ## Whom the server takes the client for that has the certificate `own`, or how it refuses it. With TLS
  ## 1.3, a client that is refused may only hear of that once it is connected.
  var channel: RpcChannel
  try:
    channel = await client.reach(server, clients.server, transport, own = own)
    result = (await channel.unary(Who, @[])).body.text
  except RpcError as error:
    result = $error.status.code
  if not channel.isNil:
    await channel.close()

proc curl(server: Server, clients: Clients, own: Issued): string =
  ## The same for an HTTP request. The handlers of the server have threads of their own, which this does
  ## not hold up.
  let prefix = getTempDir() / "trevrpc-nim-http-" & $getCurrentProcessId()
  var
    files: seq[string]
    arguments = @["curl", "--silent", "--max-time", "30"]
  defer:
    for file in files:
      removeFile(file)
  for (option, content) in {
    "--cacert": clients.server.certificate, "--cert": own.certificate, "--key": own.key
  }:
    if content.len > 0:
      files.add prefix & option & ".pem"
      writeFile(files[^1], content)
      arguments.add [option, files[^1]]
  arguments.add "https://" & Local & ":" & $server.tcpPort & "/"
  execCmdEx(quoteShellCommand(arguments)).output.strip

proc testClients(client: Client, clients: Clients) {.async.} =
  for optional in [false, true]:
    let
      options = ServerOptions(
        address: Local,
        certificate: clients.server.certificate,
        privateKey: clients.server.key,
        clientCertificates: some(
          ClientCertificates(
            authorities: clients.authority.certificate, optional: optional
          )
        ),
      )
      single = newServer(options)
      threaded = newServer(options, 2, setUp)
      nobody = if optional: "nobody" else: "Unavailable"
    single.setUp()
    for server in [single, threaded]:
      await server.start()
      for transport in [Quic, Transport.Qmux]:
        for (own, expected) in {
          clients.billing: "billing.test of 1",
          clients.chained: "billing.test of 2",
          clients.shipping: "PermissionDenied",
          # Whoever shows one that is not good is refused whether or not it needs one.
          clients.stranger: "Unavailable",
          clients.expired: "Unavailable",
          Issued(): nobody,
        }:
          let answer = await client.ask(server, clients, transport, own)
          doAssert answer == expected, answer & " instead of " & expected
    doAssert threaded.curl(clients, clients.billing) == "billing.test of 1"
    doAssert threaded.curl(clients, Issued()) == (if optional: "nobody" else: "")
    # Its own certificate has nothing to do with whom it lets in.
    single.setCertificate(clients.server.certificate, clients.server.key)
    doAssert (await client.ask(single, clients, Quic, Issued())) == nobody
    await single.stop()
    await threaded.stop()

proc testUnasked(client: Client, clients: Clients) {.async.} =
  ## A server that asks for no certificates sees none.
  let server = newServer(
    ServerOptions(
      address: Local,
      certificate: clients.server.certificate,
      privateKey: clients.server.key,
    )
  )
  server.setUp()
  await server.start()
  for transport in [Quic, Transport.Qmux]:
    doAssert (await client.ask(server, clients, transport, clients.billing)) == "nobody"
  await server.stop()

proc testOver(client: Client, clients: Clients) {.async.} =
  ## Calls that are over have no certificates any more.
  var kept: seq[ServerCall]
  let server = newServer(
    ServerOptions(
      address: Local,
      certificate: clients.server.certificate,
      privateKey: clients.server.key,
      clientCertificates:
        some(ClientCertificates(authorities: clients.authority.certificate)),
    )
  )
  server.handle(Who) do(call: ServerCall) -> Future[seq[byte]] {.async.}:
    {.gcsafe.}:
      kept.add call
  await server.start()
  doAssert (await client.ask(server, clients, Quic, clients.billing)) == ""
  refuses(Cancelled):
    discard kept[0].clientCertificates
  await server.stop()

# Mistakes.

proc testMistakes(client: Client, clients: Clients) {.async.} =
  ## None of them lets in clients that should not be, or goes by without a word.
  let own = clients.server

  proc fails(options: ServerOptions) {.async.} =
    let server = newServer(options)
    refuses(InvalidArgument):
      await server.start()

  var options = ServerOptions(address: Local)
  options.certificate = own.certificate
  options.privateKey = own.key
  for authorities in ["", "no authority", own.key]:
    for optional in [false, true]:
      options.clientCertificates =
        some(ClientCertificates(authorities: authorities, optional: optional))
      await options.fails()
  options.clientCertificates = none(ClientCertificates)
  for name in ["", Local, "*.*.test", "a b"]:
    options.namedCertificates = @[named(name, own)]
    await options.fails()
  # There is one for a name, but none for the others.
  await ServerOptions(
    address: Local, certificateLater: true, namedCertificates: @[named("a.test", own)]
  ).fails()

  for (certificate, key) in [
    (own.certificate, ""), ("", own.key), (own.certificate, clients.billing.key)
  ]:
    refuses(InvalidArgument):
      discard await client.connect(
        "https://" & Local & ":1",
        ChannelOptions(certificate: certificate, privateKey: key),
      )

proc main() {.async.} =
  let
    client = newClient()
    clients = issueClients()
  await client.testNames()
  await client.testClients(clients)
  await client.testUnasked(clients)
  await client.testOver(clients)
  await client.testMistakes(clients)
  await client.close()
  echo "ok"

waitFor main()
