## protobuf-nim's protoc-gen-nim, from the package that is on Nim's path.

from protoc_gen_nim import respond

stdout.write respond(stdin.readAll())
