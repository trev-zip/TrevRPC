import std/os

# The C header and the static library of trevrpc-ffi, and the executable that runs the tests, with a
# server for the client's: those in the directory that TREVRPC_FFI names, or what cargo built in this checkout.
let
  ffi = getEnv("TREVRPC_FFI")
  rust = thisDir() / "../trevrpc-rust"
  includes =
    if ffi.len > 0:
      ffi / "include"
    else:
      rust / "crates/trevrpc-ffi/include"
  library =
    if ffi.len > 0:
      ffi / "lib/libtrevrpc_ffi.a"
    else:
      rust / "target/debug/libtrevrpc_ffi.a"
  testClient =
    if ffi.len > 0:
      ffi / "libexec/test_ffi_client"
    else:
      rust / "target/debug/test_ffi_client"

switch("path", thisDir() / "src")
switch("passC", "-I" & includes)
switch("passL", library & " -lm -lpthread -ldl")

task test, "compile the tests, as debug and as release builds, and run them":
  let dir = thisDir() / "build"
  for mode in ["debug", "release"]:
    # With how many calls the server must have seen finish their requests at least.
    for (name, finished) in [
      ("client", 6), ("server", 0), ("services", 0), ("schema", 0)
    ]:
      let program = dir / mode / name
      exec "nim c --hints:off -d:" & mode & " --nimcache:" &
        quoteShell(program & "-cache") & " -o:" & quoteShell(program) & " " &
        quoteShell(thisDir() / "tests" / name & ".nim")
      echo mode, " ", name
      # The others do not call that server. They only get the time limit, and must print no errors.
      exec quoteShell(testClient) & " --finished=" & $finished & " " &
        quoteShell(program)

# begin Nimble config (version 2)
--noNimblePath
when withDir(thisDir(), system.fileExists("nimble.paths")):
  include "nimble.paths"
# end Nimble config
