## The interop executable of trevrpc-nim, with the `server` and `client` of interop/README.md.

import std/[options, os, strutils, tables]
import chronos
import trevrpc
import ./client, ./server

const usage = """
usage: trevrpc-interop-nim server --cert <cert.pem> --key <key.pem> [--host 127.0.0.1]
                                  [--port 0] [--web-root <dir>] [--dictionary <file>]
       trevrpc-interop-nim client --addr <host:port> --ca <cert.pem>
                                  [--server-name localhost] [--transport quic|tcp|auto]
                                  [--tcp-addr <host:port>] [--expect-transport quic|qmux]
                                  [--dictionary <file>] [--scenarios <name,...>]
                                  [--early-addr <host:port>]"""

type UsageError = object of CatchableError

proc refuse(message: string) {.noreturn, raises: [UsageError].} =
  raise newException(UsageError, message)

proc readFlags(
    arguments: seq[string], known: openArray[string]
): Table[string, string] =
  ## `--name value` pairs.
  var index = 0
  while index < arguments.len:
    let name = arguments[index]
    if not name.startsWith("--") or name[2 .. ^1] notin known:
      refuse("unknown argument " & name)
    if index + 1 == arguments.len:
      refuse(name & " needs a value")
    result[name[2 .. ^1]] = arguments[index + 1]
    index += 2

proc required(flags: Table[string, string], name: string): string =
  if name notin flags:
    refuse("--" & name & " is required")
  flags[name]

proc runServer(arguments: seq[string]) =
  let
    flags =
      readFlags(arguments, ["cert", "key", "host", "port", "web-root", "dictionary"])
    port =
      try:
        parseUInt(flags.getOrDefault("port", "0"))
      except ValueError:
        refuse("--port is not a number")
  if port > uint(high(uint16)):
    refuse("--port is not a port")
  waitFor serve(
    ServeOptions(
      host: flags.getOrDefault("host", "127.0.0.1"),
      port: uint16(port),
      certificate: flags.required("cert"),
      privateKey: flags.required("key"),
      dictionary: flags.getOrDefault("dictionary"),
    ),
    scenarioNames,
  )

proc runClient(arguments: seq[string]): bool =
  let flags = readFlags(
    arguments,
    [
      "addr", "ca", "server-name", "transport", "tcp-addr", "expect-transport",
      "dictionary", "scenarios", "early-addr",
    ],
  )
  var options = RunOptions(
    address: flags.required("addr"),
    rootCertificates: flags.required("ca"),
    serverName: flags.getOrDefault("server-name", "localhost"),
    dictionary: flags.getOrDefault("dictionary"),
    earlyAddress: flags.getOrDefault("early-addr"),
  )
  options.tcpAddress = flags.getOrDefault("tcp-addr", options.address)
  options.transport =
    case flags.getOrDefault("transport", "quic")
    of "quic":
      Quic
    of "tcp":
      Qmux
    of "auto":
      Auto
    else:
      refuse("--transport must be quic, tcp or auto")
  if "expect-transport" in flags:
    options.expected =
      case flags["expect-transport"]
      of "quic":
        some(Quic)
      of "qmux":
        some(Qmux)
      else:
        refuse("--expect-transport must be quic or qmux")
  if "scenarios" in flags:
    for name in flags["scenarios"].split(','):
      if name.len > 0:
        if name notin scenarioNames:
          refuse("unknown scenario " & name)
        options.scenarios.add name
  waitFor runScenarios(options)

try:
  let arguments = commandLineParams()
  case (if arguments.len > 0: arguments[0] else: "")
  of "server":
    runServer(arguments[1 .. ^1])
  of "client":
    if not runClient(arguments[1 .. ^1]):
      quit(1)
  else:
    refuse("the first argument must be server or client")
except UsageError as error:
  stderr.writeLine "trevrpc-interop-nim: ", error.msg, "\n", usage
  quit(2)
