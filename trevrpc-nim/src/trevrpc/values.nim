## Which types are values, that a copy has all of.

import std/macros

proc hasShared(node: NimNode, seen: var seq[NimNode]): bool

proc fieldsHaveShared(node: NimNode, seen: var seq[NimNode]): bool =
  ## Whether a field in a list or a branch has.
  case node.kind
  of nnkIdentDefs:
    node[^2].hasShared(seen)
  of nnkRecList, nnkRecCase, nnkOfBranch, nnkElse:
    for child in node:
      if child.fieldsHaveShared(seen):
        return true
    false
  else:
    false

proc hasShared(node: NimNode, seen: var seq[NimNode]): bool =
  ## Whether a value of a type has something that a copy of it would have too, or may have it.
  for other in seen:
    if other == node:
      return false
  seen.add node
  let definition = node.getTypeImpl
  case definition.kind
  of nnkSym:
    # One that has no parts, such as `int` or `string`.
    definition.typeKind in {ntyRef, ntyProc, ntyForward, ntyGenericParam, ntyNone}
  of nnkEnumTy, nnkPtrTy:
    false
  of nnkObjectTy:
    (definition[1].kind == nnkOfInherit and definition[1][0].hasShared(seen)) or
      definition[2].fieldsHaveShared(seen)
  of nnkTupleTy:
    for field in definition:
      if field.fieldsHaveShared(seen):
        return true
    false
  of nnkTupleConstr:
    for item in definition:
      if item.hasShared(seen):
        return true
    false
  of nnkDistinctTy:
    definition[0].hasShared(seen)
  of nnkBracketExpr:
    # A `seq`, `array`, `set` or the like, whose last parameter is what it consists of.
    definition[^1].hasShared(seen)
  of nnkProcTy:
    for pragma in definition[1]:
      if pragma.kind == nnkIdent or pragma.kind == nnkSym:
        if pragma.eqIdent("nimcall") or pragma.eqIdent("cdecl"):
          return false
    true
  else:
    true

macro isValue*(T: typedesc): bool =
  ## Whether a copy of a `T` shares no garbage-collected memory with it: there is no `ref` and no closure
  ## in it.
  var seen: seq[NimNode]
  newLit(not T.getTypeInst[1].hasShared(seen))
