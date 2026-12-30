version = "1.14.1"
author = "trev"
description = "TrevRPC client and server on trevrpc-rust"
license = "MIT"
srcDir = "src"

requires "nim >= 2.2.0", "chronos >= 4.6.0"
requires "https://trev.zip/llc/protobuf-nim >= 0.4.0 & < 0.5.0"
requires "https://trev.zip/llc/protovalidate-nim >= 0.1.0 & < 0.2.0"

# The plugin of protoc, which Nimble builds with the library, and what makes that a library still.
namedBin["protoc_gen_trevrpc_nim"] = "protoc-gen-trevrpc-nim"
installExt = @["nim", "proto"]
