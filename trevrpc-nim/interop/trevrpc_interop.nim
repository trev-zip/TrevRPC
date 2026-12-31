## The interop executable of trevrpc-nim, with the `server` and `client` of interop/README.md
## and the `bench` of bench/README.md.

import std/[options, os, strutils, tables]
import chronos
import trevrpc
import ./[bench, client, flags, server]
import ./bench/settings

const usage = """
usage: trevrpc-interop-nim server --cert <cert.pem> --key <key.pem> [--host 127.0.0.1]
                                  [--port 0] [--web-root <dir>] [--dictionary <file>]
                                  [--handler-threads <n>]
       trevrpc-interop-nim client --addr <host:port> --ca <cert.pem>
                                  [--server-name localhost] [--transport quic|tcp|auto]
                                  [--tcp-addr <host:port>] [--expect-transport quic|qmux]
                                  [--dictionary <file>] [--scenarios <name,...>]
                                  [--early-addr <host:port>]
       trevrpc-interop-nim bench --addr <host:port> --ca <cert.pem> --transport quic|tcp
                                 --scenario <name> [--tcp-addr <host:port>]
                                 [--server-name localhost] [--size <bytes>]
                                 [--concurrency <n>] [--connections <n>]
                                 [--duration <seconds>] [--warmup <seconds>]
                                 [--messages <n>] [--rate <n>] [--pause <seconds>]
                                 [--metadata-size <bytes>]
                                 [--metadata-scope call|connection]
                                 [--payload repeat|records|structured]
                                 [--compression <mode>] [--dictionary <file>]
                                 [--slow-us <microseconds>] [--timeline-ms <milliseconds>]
                                 [--min-quic-connections <n>] [--max-quic-connections <n>]"""

proc runServer(arguments: seq[string]) =
  let
    flags = readFlags(
      arguments,
      ["cert", "key", "host", "port", "web-root", "dictionary", "handler-threads"],
    )
    port = flags.bounded("port", int(high(uint16)))
    handlerThreads = flags.bounded("handler-threads", 1024)
  waitFor serve(
    ServeOptions(
      host: flags.getOrDefault("host", "127.0.0.1"),
      port: uint16(port),
      certificate: flags.required("cert"),
      privateKey: flags.required("key"),
      dictionary: flags.getOrDefault("dictionary"),
      webRoot: flags.getOrDefault("web-root"),
      handlerThreads: handlerThreads,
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
  options.tcpAddress =
    flags.getOrDefault("tcp-addr", options.address).splitAddress("tcp-addr")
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
  of "bench":
    if not waitFor runBench(readSettings(readFlags(arguments[1 .. ^1], benchFlags))):
      quit(1)
  else:
    refuse("the first argument must be server, client or bench")
except UsageError as error:
  stderr.writeLine "trevrpc-interop-nim: ", error.msg, "\n", usage
  quit(2)
