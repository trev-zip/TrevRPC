## Answers the TLS-ALPN-01 challenges of an ACME certificate authority, as whom `openssl` connects. It
## also makes the certificates. The library's threads shake hands, so nothing here has to wait for
## `openssl` on the event loop.

import std/[os, osproc, strutils]
import chronos
import trevrpc
import ./support

const
  Challenge = "acme-tls/1"
  Qmux = "qmux-02.trevrpc-1"

type
  Issued = object ## In PEM.
    certificate, key: string

  Presented = object ## What a client saw, or nothing if the handshake failed.
    name, alpn: string

const Nothing = Presented()

proc openssl(arguments: varargs[string]): tuple[output: string, exitCode: int] =
  execCmdEx(quoteShellCommand(@["openssl"] & @arguments))

proc issue(name: string, extensions: varargs[string]): Issued =
  ## A certificate that signed itself, whose subject is `name`.
  let key = getTempDir() / "trevrpc-nim-acme-" & $getCurrentProcessId() & ".pem"
  defer:
    removeFile(key)
  var arguments =
    @["req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1"] &
    @["-nodes", "-days", "10", "-subj", "/CN=" & name, "-keyout", key]
  for extension in @["basicConstraints=critical,CA:FALSE"] & @extensions:
    arguments.add ["-addext", extension]
  let (output, exitCode) = openssl(arguments)
  doAssert exitCode == 0, output
  Issued(
    certificate: output.substr(output.find("-----BEGIN CERTIFICATE-----")),
    key: readFile(key),
  )

proc issueOwn(name: string): Issued =
  issue(name, "subjectAltName=IP:127.0.0.1")

proc issueChallenge(name: string): Issued =
  ## What an ACME client answers a challenge with. rustls does not read a certificate that has this
  ## critical extension.
  issue(
    name,
    "subjectAltName=DNS:a.test",
    "1.3.6.1.5.5.7.1.31=critical,DER:0420" & "ab".repeat(32),
  )

proc presents(server: Server, name: string, alpn = Qmux): Presented =
  ## What a client is presented that asks for `name`, over TCP, and offers `alpn`.
  let (output, exitCode) = openssl(
    "s_client",
    "-connect",
    "127.0.0.1:" & $server.tcpPort,
    "-servername",
    name,
    "-alpn",
    alpn,
  )
  if exitCode != 0:
    doAssert "no peer certificate available" in output, output
    return Nothing
  for line in output.splitLines:
    if line.startsWith("subject="):
      result.name = line.split('=')[^1].strip
    elif line.startsWith("ALPN protocol: "):
      result.alpn = line.split(": ")[1]

template refuses(expected: StatusCode, body: untyped) =
  discard expectError(expected, (body; true))

proc connects(client: Client, server: Server, own: Issued) {.async.} =
  ## Clients that trust the server's certificate do.
  for (transport, port) in [(Quic, server.port), (Transport.Qmux, server.tcpPort)]:
    let channel = await client.connect(
      "https://127.0.0.1:" & $port,
      ChannelOptions(
        rootCertificates: own.certificate,
        onlyRootCertificates: true,
        transport: transport,
      ),
    )
    await channel.close()

proc testAnswers() {.async.} =
  let
    own = issueOwn("own.test")
    challenge = issueChallenge("challenge.test")
    server = newServer(
      ServerOptions(
        address: "127.0.0.1", certificate: own.certificate, privateKey: own.key
      )
    )
    answered = Presented(name: "challenge.test", alpn: Challenge)
    normal = Presented(name: "own.test", alpn: Qmux)
  await server.start()
  doAssert server.presents("a.test", Challenge) == Nothing
  server.setAcmeChallenge("A.test", challenge.certificate, challenge.key)
  doAssert server.presents("a.test", Challenge) == answered
  doAssert server.presents("b.test", Challenge) == Nothing
  # Everyone else sees the certificate of the server.
  doAssert server.presents("a.test") == normal
  doAssert server.presents("a.test", Challenge & "," & Qmux) == normal

  # A new certificate leaves the challenges as they are, and so does what is refused.
  let renewed = issueOwn("renewed.test")
  server.setCertificate(renewed.certificate, renewed.key)
  refuses(InvalidArgument):
    server.setCertificate(own.certificate, renewed.key)
  doAssert server.presents("a.test").name == "renewed.test"
  for (name, certificate, key) in [
    ("*.a.test", challenge.certificate, challenge.key),
    ("127.0.0.1", challenge.certificate, challenge.key),
    ("a.test", challenge.certificate, own.key),
    ("a.test", own.certificate, challenge.key),
    ("a.test", challenge.certificate, ""),
  ]:
    refuses(InvalidArgument):
      server.setAcmeChallenge(name, certificate, key)
  doAssert server.presents("a.test", Challenge) == answered
  for _ in 1 .. 2:
    server.removeAcmeChallenge("a.test")
    doAssert server.presents("a.test", Challenge) == Nothing
  await server.stop()

proc setUpNothing(handlers: Handlers) {.raises: [CatchableError].} =
  discard

proc testFirstCertificate(client: Client, server: Server) {.async.} =
  ## A server can start before it has a certificate.
  let
    own = issueOwn("own.test")
    challenge = issueChallenge("challenge.test")
  await server.start()
  doAssert server.presents("a.test") == Nothing
  server.setAcmeChallenge("a.test", challenge.certificate, challenge.key)
  doAssert server.presents("a.test", Challenge).name == "challenge.test"
  doAssert server.presents("a.test") == Nothing
  server.setCertificate(own.certificate, own.key)
  await client.connects(server, own)

  # It keeps the certificate when it is started again, but no challenges.
  await server.stop()
  server.removeAcmeChallenge("a.test")
  await server.start()
  await client.connects(server, own)
  doAssert server.presents("a.test", Challenge) == Nothing
  await server.stop()

proc testNotNow() {.async.} =
  ## A server says when it cannot answer challenges.
  let
    own = issueOwn("own.test")
    challenge = issueChallenge("challenge.test")
  template refusesChallenges(server: Server) =
    refuses(FailedPrecondition):
      server.setAcmeChallenge("a.test", challenge.certificate, challenge.key)

  var options = ServerOptions(address: "127.0.0.1", certificateLater: true)
  let server = newServer(options)
  server.refusesChallenges()
  server.removeAcmeChallenge("a.test")
  await server.start()
  server.setAcmeChallenge("a.test", challenge.certificate, challenge.key)
  await server.stop()
  server.refusesChallenges()

  options.noTcp = true
  let udp = newServer(options)
  await udp.start()
  udp.refusesChallenges()
  await udp.stop()

  let development = newServer(
    ServerOptions(
      address: "127.0.0.1", developmentCertificate: newDevelopmentCertificate()
    )
  )
  for started in [false, true]:
    if started:
      await development.start()
    development.refusesChallenges()
    refuses(FailedPrecondition):
      development.removeAcmeChallenge("a.test")
    refuses(FailedPrecondition):
      development.setCertificate(own.certificate, own.key)
  await development.stop()

proc main() {.async.} =
  let client = newClient()
  await testAnswers()
  let options = ServerOptions(address: "127.0.0.1", certificateLater: true)
  await client.testFirstCertificate(newServer(options))
  await client.testFirstCertificate(newServer(options, 2, setUpNothing))
  await testNotNow()
  await client.close()
  echo "ok"

waitFor main()
