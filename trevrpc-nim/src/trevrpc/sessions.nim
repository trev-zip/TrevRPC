## TLS sessions, which a connection to the same server can resume.

import ./ffi

{.push raises: [], gcsafe.}

type
  SessionObj = object
    raw: ptr FfiSession

  Session* = ref SessionObj
    ## A TLS session of a channel, with which another one's first connection takes a round trip less, and
    ## calls of methods that allow it can go early. Only one connection can resume it.

proc `=copy`(target: var SessionObj, source: SessionObj) {.error.}
proc `=destroy`(session: SessionObj) =
  trevrpc_session_free(session.raw)

proc newSession*(raw: ptr FfiSession): Session =
  ## Private.
  Session(raw: raw)

proc raw*(session: Session): ptr FfiSession =
  ## Private.
  if session.isNil: nil else: session.raw
