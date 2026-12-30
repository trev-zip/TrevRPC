## protovalidate-nim's protoc-gen-nim-rules, from the package that is on Nim's path. With an argument, it
## says where that has `buf/validate/validate.proto` instead.

import std/os
from protoc_gen_nim_rules import respond
from protovalidate_nim/importing import rulesRoot

if paramCount() > 0:
  echo rulesRoot
else:
  let response = respond(stdin.readAll())
  doAssert stdout.writeBytes(response, 0, response.len) == response.len
