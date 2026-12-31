## Makes certificates with `openssl`, and looks at those of servers.

import std/[os, osproc, strutils]
import trevrpc

const QmuxAlpn* = "qmux-02.trevrpc-1"

type
  Issued* = object ## In PEM.
    certificate*, key*: string

  Presented* = object ## What a client saw, or nothing if the handshake failed.
    name*, alpn*: string

const Nothing* = Presented()

proc openssl(arguments: varargs[string]): tuple[output: string, exitCode: int] =
  execCmdEx(quoteShellCommand(@["openssl"] & @arguments))

proc issue*(
    name: string,
    extensions: openArray[string] = [],
    issuer = Issued(),
    options: openArray[string] = [],
): Issued =
  ## A certificate whose subject is `name`, which `issuer` signed, or it itself without one. It has these
  ## X.509 extensions.
  let prefix = getTempDir() / "trevrpc-nim-" & $getCurrentProcessId()
  var files = @[prefix & ".key"]
  defer:
    for file in files:
      removeFile(file)
  var arguments =
    @["req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1"] &
    @["-nodes", "-subj", "/CN=" & name, "-keyout", files[0]] & @options
  if "-not_after" notin options:
    arguments.add ["-days", "10"]
  if issuer != Issued():
    for (option, content) in {"-CA": issuer.certificate, "-CAkey": issuer.key}:
      files.add prefix & option & ".pem"
      writeFile(files[^1], content)
      arguments.add [option, files[^1]]
  for extension in extensions:
    arguments.add ["-addext", extension]
  let (output, exitCode) = openssl(arguments)
  doAssert exitCode == 0, output
  Issued(
    certificate: output.substr(output.find("-----BEGIN CERTIFICATE-----")),
    key: readFile(files[0]),
  )

proc presents*(server: Server, name: string, alpn = QmuxAlpn): Presented =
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
