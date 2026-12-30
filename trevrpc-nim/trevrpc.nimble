version = "1.14.1"
author = "trev"
description = "TrevRPC client and server on trevrpc-rust"
license = "MIT"
srcDir = "src"

requires "nim >= 2.2.0", "chronos >= 4.6.0"
requires "https://trev.zip/llc/protobuf-nim >= 0.3.0 & < 0.4.0"
requires "https://trev.zip/llc/protovalidate-nim#f17935e0199682f50ce5068901f6a27d509c79a4"

# The plugin of protoc, which Nimble builds with the library, and what makes that a library still.
namedBin["protoc_gen_trevrpc_nim"] = "protoc-gen-trevrpc-nim"
installExt = @["nim", "proto"]
