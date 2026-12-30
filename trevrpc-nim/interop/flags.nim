## The command line of the interop executable: `--name value` pairs.

import std/[strutils, tables]

type
  Flags* = Table[string, string] ## The values by the names, without the dashes.

  UsageError* = object of CatchableError ## The command line makes no sense.

proc refuse*(message: string) {.noreturn, raises: [UsageError].} =
  raise newException(UsageError, message)

proc readFlags*(arguments: seq[string], known: openArray[string]): Flags =
  var index = 0
  while index < arguments.len:
    let name = arguments[index]
    if not name.startsWith("--") or name[2 .. ^1] notin known:
      refuse("unknown argument " & name)
    if index + 1 == arguments.len:
      refuse(name & " needs a value")
    result[name[2 .. ^1]] = arguments[index + 1]
    index += 2

proc splitAddress*(
    address, name: string
): tuple[host: string, port: uint16] {.raises: [UsageError].} =
  ## The parts of the `host:port` that `--name` gives.
  let colon = address.rfind(':')
  if colon > 0:
    try:
      let port = parseUInt(address[colon + 1 .. ^1])
      if port in 1'u .. 65535'u:
        return (address[0 ..< colon], uint16(port))
    except ValueError:
      discard
  refuse("--" & name & " takes host:port, got " & address)

proc required*(flags: Flags, name: string): string =
  if name notin flags:
    refuse("--" & name & " is required")
  flags.getOrDefault(name)
