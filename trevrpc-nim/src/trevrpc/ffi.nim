## The declarations of `trevrpc.h` (trevrpc-rust/crates/trevrpc-ffi). The C compiler sees the header
## too, so a field or function that changed there does not compile here.

{.push raises: [], gcsafe.}

const header = "trevrpc.h"

type
  FfiResult* {.importc: "TrevrpcResult", header: header, size: sizeof(cint).} = enum
    resOk = 0
    resWouldBlock = 1
    resInvalidArgument = 2
    resEnded = 3
    resNotConnected = 4
    resFinished = 5
    resInternal = 6

  FfiEventKind* {.importc: "TrevrpcEventKind", header: header, size: sizeof(cint).} = enum
    evChannelConnected = 1
    evChannelClosed = 2
    evMessage = 3
    evSendReady = 4
    evCallEnded = 5
    evHeaders = 6

  FfiRuntime* {.importc: "TrevrpcRuntime", header: header, incompleteStruct.} = object
  FfiBuffer* {.importc: "TrevrpcBuffer", header: header, incompleteStruct.} = object

  FfiBytes* {.importc: "TrevrpcBytes", header: header.} = object
    data*: ptr byte
    len*: csize_t

  FfiMetadata* {.importc: "TrevrpcMetadata", header: header.} = object
    key*, value*: FfiBytes

  FfiEvent* {.importc: "TrevrpcEvent", header: header.} = object
    kind*: FfiEventKind
    code*: uint32
    handle*, user_data*: uint64
    data*: ptr byte
    len*, metadata_len*, details_len*: csize_t
    buffer*: ptr FfiBuffer

  FfiChannelOptions* {.importc: "TrevrpcChannelOptions", header: header.} = object
    url*, server_name*, root_certificates*: FfiBytes
    connect_timeout_ms*, quic_only*, congestion_control*: uint32
    metadata*: ptr FfiMetadata
    metadata_len*: csize_t
    user_data*: uint64

  FfiCallOptions* {.importc: "TrevrpcCallOptions", header: header.} = object
    `method`*: FfiBytes
    request_delivery*, response_delivery*, timeout_ms*: uint32
    metadata*: ptr FfiMetadata
    metadata_len*: csize_t
    user_data*: uint64

  FfiMessageOptions* {.importc: "TrevrpcMessageOptions", header: header.} = object
    group*: uint64
    layer*, has_urgency*, urgency*: uint32

  FfiWake* = proc(context: pointer) {.cdecl, gcsafe, raises: [].}

let abiVersion* {.importc: "TREVRPC_ABI_VERSION", header: header, nodecl.}: uint32
  ## The version of the header, where the function has the library's.

{.push importc, header: header, cdecl.}

proc trevrpc_abi_version*(): uint32
proc trevrpc_runtime_new*(worker_threads: uint32): ptr FfiRuntime
proc trevrpc_runtime_free*(runtime: ptr FfiRuntime)
proc trevrpc_runtime_set_wake*(
  runtime: ptr FfiRuntime, wake: FfiWake, context: pointer
): FfiResult

proc trevrpc_runtime_poll*(
  runtime: ptr FfiRuntime,
  events: ptr FfiEvent,
  capacity: csize_t,
  timeout_ms: uint32,
  count: ptr csize_t,
): FfiResult

proc trevrpc_event_release*(event: ptr FfiEvent)
proc trevrpc_event_metadata*(
  event: ptr FfiEvent, index: csize_t, key, value: ptr FfiBytes
): FfiResult

proc trevrpc_event_detail*(
  event: ptr FfiEvent, index: csize_t, type_name, value: ptr FfiBytes
): FfiResult

proc trevrpc_channel_connect*(
  runtime: ptr FfiRuntime, options: ptr FfiChannelOptions, channel: ptr uint64
): FfiResult

proc trevrpc_channel_close*(runtime: ptr FfiRuntime, channel: uint64): FfiResult
proc trevrpc_call_unary*(
  runtime: ptr FfiRuntime,
  channel: uint64,
  options: ptr FfiCallOptions,
  request: FfiBytes,
  call: ptr uint64,
): FfiResult

proc trevrpc_call_bidi*(
  runtime: ptr FfiRuntime,
  channel: uint64,
  options: ptr FfiCallOptions,
  call: ptr uint64,
): FfiResult

proc trevrpc_call_send*(
  runtime: ptr FfiRuntime,
  call: uint64,
  message: FfiBytes,
  options: ptr FfiMessageOptions,
): FfiResult

proc trevrpc_call_finish*(runtime: ptr FfiRuntime, call: uint64): FfiResult
proc trevrpc_call_cancel*(runtime: ptr FfiRuntime, call: uint64): FfiResult

{.pop.}

proc view*(data: openArray[byte]): FfiBytes =
  ## Points at `data`, which must outlive it.
  if data.len > 0:
    result = FfiBytes(data: unsafeAddr data[0], len: csize_t(data.len))

proc view*(text: string): FfiBytes =
  text.toOpenArrayByte(0, text.high).view

proc copy*(bytes: FfiBytes): seq[byte] =
  if bytes.len > 0:
    result = newSeqUninit[byte](int(bytes.len))
    copyMem(addr result[0], bytes.data, bytes.len)

proc copyText*(bytes: FfiBytes): string =
  if bytes.len > 0:
    result = newString(int(bytes.len))
    copyMem(addr result[0], bytes.data, bytes.len)
