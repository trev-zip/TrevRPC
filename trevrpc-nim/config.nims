import std/os

# The build of trevrpc-ffi that this checkout uses: the directory that TREVRPC_FFI names, or what cargo
# built. The former also has the executable that runs the tests, with a server for the client's.
let
  ffi = getEnv("TREVRPC_FFI")
  rust = thisDir() / "../trevrpc-rust"
  # Wine, to test on Linux what is compiled for Windows, with the options for Nim that do that. TREVRPC_FFI
  # is a build for Windows then (see windows.nix).
  wine = getEnv("TREVRPC_WINE")
  windowsFlags = getEnv("TREVRPC_WINDOWS_FLAGS")

proc testProgram(path: string): string =
  ## The file of a program that the tests run.
  if wine.len > 0:
    path & ".exe"
  else:
    path.toExe

let testClient = testProgram(
  if ffi.len > 0:
    ffi / "libexec/test_ffi_client"
  else:
    rust / "target/debug/test_ffi_client"
)

switch("path", thisDir() / "src")
if ffi.len > 0:
  switch("define", "trevrpcFfi=" & ffi)

proc compile(source, program: string, options = "") =
  exec "nim c --hints:off " & options & " --nimcache:" & quoteShell(program & "-cache") &
    " -o:" & quoteShell(program) & " " & quoteShell(thisDir() / source)

proc check(program: string, finished = 0) =
  ## Runs a test, next to the server for the client's, which must have seen this many calls finish
  ## their requests at least.
  # The other tests do not call that server. They only get the time limit, and must print no errors.
  let run =
    if wine.len > 0:
      quoteShell(wine) & " "
    else:
      ""
  exec run & quoteShell(testClient) & " --finished=" & $finished & " " &
    quoteShell(program)

proc test(name, program, options: string, finished = 0) =
  ## Compiles a test, for Windows if Wine is to run it, and runs it.
  compile "tests" / name & ".nim", testProgram(program), windowsFlags & " " & options
  check testProgram(program), finished

proc generate(directory: string) =
  ## Writes the modules of the tests' protos with the plugins of protoc.
  let
    messages = directory / "protoc-gen-nim"
    services = directory / "protoc-gen-trevrpc-nim"
    rules = directory / "protoc-gen-nim-rules"
    output = directory / "modules"
    protos = thisDir() / "tests/proto"
    checked = thisDir() / "tests/rules"
  compile "tests/messages_plugin.nim", messages
  compile "src/protoc_gen_trevrpc_nim.nim", services
  compile "tests/rules_plugin.nim", rules
  mkDir output

  proc protoc(arguments: seq[string]) =
    var command = "protoc"
    for argument in arguments:
      command.add " " & quoteShell(argument)
    exec command

  protoc @[
    "--plugin=" & messages.toExe,
    "--plugin=" & services.toExe,
    "--nim_out=" & output,
    "--trevrpc-nim_out=" & output,
    "-I" & protos,
    "-I" & thisDir() / "../proto",
    "trevrpc/options.proto",
  ] & listFiles(protos)

  # Of messages with rules, and of those that their services have besides.
  let (validate, _) = gorgeEx(quoteShell(rules.toExe) & " --protos")
  protoc @[
    "--plugin=" & messages.toExe,
    "--plugin=" & services.toExe,
    "--nim_out=" & output,
    "--trevrpc-nim_out=rules:" & output,
    "-I" & checked,
    "-I" & validate,
    "buf/validate/validate.proto",
  ] & listFiles(checked)
  protoc @[
    "--plugin=" & rules.toExe,
    "--nim-rules_out=" & output,
    "-I" & checked,
    "-I" & validate,
    "google/protobuf/empty.proto",
  ] & listFiles(checked)

task test, "compile the tests, as debug and as release builds, and run them":
  let dir = thisDir() / "build"
  for mode in ["debug", "release"]:
    for (name, finished) in [
      ("client", 6),
      ("server", 0),
      ("threads", 0),
      ("http", 0),
      ("services", 0),
      ("schema", 0),
      ("bearer", 0),
      ("ratelimit", 0),
      ("authorizers", 0),
      ("metrics", 0),
      ("validation", 0),
      ("acme", 0),
      ("certificates", 0),
    ]:
      echo mode, " ", name
      test name, dir / mode / name, "-d:" & mode, finished

  # Once more with modules that are files.
  generate dir / "generated"
  for name in ["services", "validation"]:
    echo "generated ", name
    test name,
      dir / "generated" / name,
      "-d:generated --path:" & quoteShell(dir / "generated/modules")

# begin Nimble config (version 2)
--noNimblePath
when withDir(thisDir(), system.fileExists("nimble.paths")):
  include "nimble.paths"
# end Nimble config
