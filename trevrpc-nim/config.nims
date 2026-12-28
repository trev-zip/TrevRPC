import std/os

# The C header and the static library of trevrpc-ffi, and the executable that gives the client's test
# a server: those in the directory that TREVRPC_FFI names, or what cargo built in this checkout.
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
  let dir = getTempDir() / "trevrpc-nim-tests"
  for mode in ["debug", "release"]:
    for name in ["client", "server"]:
      let program = dir / mode / name
      exec "nim c --hints:off -d:" & mode & " --nimcache:" &
        quoteShell(program & "-cache") & " -o:" & quoteShell(program) & " " &
        quoteShell(thisDir() / "tests" / name & ".nim")
      echo mode, " ", name
      # Each fails if the library prints an error, such as of a panic that it caught.
      if name == "client":
        exec quoteShell(testClient) & " " & quoteShell(program)
      else:
        let printed = gorgeEx(quoteShell(program))
        if printed.exitCode != 0 or printed.output != "ok":
          quit printed.output, 1
        echo printed.output

# begin Nimble config (version 2)
--noNimblePath
when withDir(thisDir(), system.fileExists("nimble.paths")):
  include "nimble.paths"
# end Nimble config
