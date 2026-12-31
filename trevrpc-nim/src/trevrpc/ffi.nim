## The declarations of `trevrpc.h` (trevrpc-rust/crates/trevrpc-ffi). The C compiler sees the header
## too, so a field or function that changed there does not compile here. A struct that Nim makes must
## have all of its fields here, or those that are missing are not zeroed.

import ./native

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
    evReadable = 3
    evSendReady = 4
    evCallEnded = 5
    evHeaders = 6
    evChannelDisconnected = 7
    evServerListening = 8
    evServerStopped = 9
    evCallReceived = 10
    evRequestsEnded = 11
    evChannelSession = 12
    evHttpRequest = 13
    evCallAuthorize = 14
    evCallStarted = 15
    evCallFinished = 16

  FfiRuntime* {.importc: "TrevrpcRuntime", header: header, incompleteStruct.} = object
  FfiQueue* {.importc: "TrevrpcQueue", header: header, incompleteStruct.} = object
  FfiQueues* {.importc: "const TrevrpcQueue *const *", header: header.} =
    distinct pointer ## The first of some.
  FfiSession* {.importc: "TrevrpcSession", header: header, incompleteStruct.} = object
  FfiMethod* {.importc: "TrevrpcMethod", header: header, incompleteStruct.} = object

  FfiDevelopmentCertificate* {.
    importc: "TrevrpcDevelopmentCertificate", header: header, incompleteStruct
  .} = object

  FfiBytes* {.importc: "TrevrpcBytes", header: header.} = object
    data*: ptr byte
    len*: csize_t

  FfiMetadata* {.importc: "TrevrpcMetadata", header: header.} = object
    key*, value*: FfiBytes

  FfiDictionary* {.importc: "TrevrpcDictionary", header: header.} = object
    data*: FfiBytes
    messages*: ptr FfiBytes
    messages_len*: csize_t

  FfiHttpRequest* {.importc: "TrevrpcHttpRequest", header: header.} = object
    `method`*, authority*, path*: FfiBytes
    version*: uint32
    address*: array[16, byte]
    address_len*, port*: uint32

  FfiCallReport* {.importc: "TrevrpcCallReport", header: header.} = object
    call*: uint64
    path*: FfiBytes
    registered*, kind*, transport*: uint32
    address*: array[16, byte]
    address_len*, port*: uint32
    request_size*, response_size*: csize_t
    elapsed*, unreported*: uint64

  FfiEvent* {.importc: "TrevrpcEvent", header: header, incompleteStruct.} = object
    kind*: FfiEventKind
    code*: uint32
    handle*, user_data*: uint64
    text*, message*: FfiBytes
    headers*, trailers*, details*: ptr UncheckedArray[FfiMetadata]
    headers_len*, trailers_len*, details_len*: csize_t
    http*: ptr FfiHttpRequest
    report*: ptr FfiCallReport

  FfiMessage* {.importc: "TrevrpcMessage", header: header.} = object
    body*: FfiBytes
    first_byte_at*, last_byte_at*: uint64
    wire_size*, later_bytes*: csize_t

  FfiMessages* {.importc: "TrevrpcMessages", header: header, incompleteStruct.} = object
    items*: ptr UncheckedArray[FfiMessage]
    len*: csize_t

  FfiChannelOptions* {.importc: "TrevrpcChannelOptions", header: header.} = object
    url*, server_name*, root_certificates*: FfiBytes
    only_root_certificates*: uint32
    certificate*, private_key*: FfiBytes
    transport*: uint32
    tcp_host*: FfiBytes
    tcp_port*: uint32
    connect_timeout_ms*, idle_timeout_ms*, tcp_user_timeout_ms*: uint32
    fallback_delay_ms*, reprobe_interval_ms*, congestion_control*: uint32
    min_quic_connections*, max_quic_connections*: uint32
    multipath*: uint32
    max_message_size*: csize_t
    compression_level*: int32
    no_field_compression*: uint32
    dictionaries*: ptr FfiDictionary
    dictionaries_len*, stream_compression_memory*: csize_t
    early_data*: uint32
    session*: ptr FfiSession
    metadata*: ptr FfiMetadata
    metadata_len*: csize_t
    user_data*: uint64

  FfiMethodOptions* {.importc: "TrevrpcMethodOptions", header: header.} = object
    path*: FfiBytes
    kind*: uint32
    request_type*, response_type*: FfiBytes
    request_delivery*, response_delivery*: uint32
    compress_requests*, compress_responses*: uint32
    compress_request_stream*, compress_response_stream*: uint32
    early_data*: uint32

  FfiCallOptions* {.importc: "TrevrpcCallOptions", header: header.} = object
    timeout_ms*, has_priority*, urgency*, incremental*: uint32
    priority_updates*, message_timing*: uint32
    metadata*: ptr FfiMetadata
    metadata_len*: csize_t
    user_data*: uint64

  FfiMessageOptions* {.importc: "TrevrpcMessageOptions", header: header.} = object
    group*: uint64
    layer*, has_urgency*, urgency*: uint32

  FfiStats* {.importc: "TrevrpcStats", header: header.} = object
    transport*: uint32
    smoothed_rtt*, min_rtt*, latest_rtt*, rtt_variation*, congestion_window*: uint64
    bytes_sent*, packets_sent*, bytes_lost*, packets_lost*: uint64

  FfiWire* {.importc: "TrevrpcWire", header: header.} = object
    bytes_sent*, bytes_received*, datagrams_received*: uint64

  FfiRequestsReceived* {.importc: "TrevrpcRequestsReceived", header: header.} = object
    datagrams*, message_streams*, stream_compressed*, field_compressed*: uint64
    plain_compressed*, dictionary_compressed*: uint64

  FfiRoute* {.importc: "TrevrpcRoute", header: header.} = object
    `method`*: ptr FfiMethod
    has_priority*, urgency*, incremental*: uint32
    user_data*: uint64

  FfiNamedCertificate* {.importc: "TrevrpcNamedCertificate", header: header.} = object
    server_name*, certificate*, private_key*: FfiBytes

  FfiNamedCertificates* {.importc: "const TrevrpcNamedCertificate *", header: header.} =
    distinct pointer ## The first of some.

  FfiServerOptions* {.importc: "TrevrpcServerOptions", header: header.} = object
    address*: FfiBytes
    port*, tcp_port*, no_tcp*: uint32
    certificate*, private_key*: FfiBytes
    named_certificates*: FfiNamedCertificates
    named_certificates_len*: csize_t
    certificate_later*: uint32
    development_certificate*: ptr FfiDevelopmentCertificate
    verify_clients*: uint32
    client_authorities*: FfiBytes
    optional_client_certificates*: uint32
    routes*: ptr FfiRoute
    routes_len*: csize_t
    queues*: FfiQueues
    queues_len*: csize_t
    web_transport*: uint32
    http_path*: FfiBytes
    allowed_origins*: ptr FfiBytes
    allowed_origins_len*: csize_t
    allow_any_origin*, early_data*: uint32
    max_message_size*: csize_t
    max_connections*, max_calls_per_connection*, max_calls*: uint32
    max_call_messages*, max_call_bytes*: uint32
    request_timeout_ms*, stream_idle_timeout_ms*, idle_timeout_ms*: uint32
    shutdown_timeout_ms*, tcp_user_timeout_ms*: uint32
    no_misdirected_request_check*, http_requests*: uint32
    address_validation_rate*, validate_all_addresses*: uint32
    trusted_udp_proxies*: ptr FfiBytes
    trusted_udp_proxies_len*: csize_t
    trusted_tcp_proxies*: ptr FfiBytes
    trusted_tcp_proxies_len*: csize_t
    congestion_control*, no_multipath*: uint32
    compression_level*: int32
    no_field_compression*: uint32
    dictionaries*: ptr FfiDictionary
    dictionaries_len*, stream_compression_memory*: csize_t
    authorize*, report_starts*, report_ends*: uint32
    user_data*: uint64

  FfiCallInfo* {.importc: "TrevrpcCallInfo", header: header.} = object
    transport*: uint32
    address*: array[16, byte]
    address_len*, port*, early_data*: uint32
    has_priority*, urgency*, incremental*: uint32
    time_left*: uint64
    kind*: uint32

  FfiCallEnd* {.importc: "TrevrpcCallEnd", header: header.} = object
    code*: uint32
    text*, message*: FfiBytes
    trailers*: ptr FfiMetadata
    trailers_len*: csize_t
    details*: ptr FfiMetadata
    details_len*: csize_t

  FfiWake* = proc(context: pointer) {.cdecl, gcsafe, raises: [].}

let abiVersion* {.importc: "TREVRPC_ABI_VERSION", header: header, nodecl.}: uint32
  ## The version of the header, where the function has the library's.

const
  unknown* = high(uint64) ## TREVRPC_UNKNOWN
  noBound* = high(uint32) ## TREVRPC_NONE
  hashLen* = 32 ## TREVRPC_HASH_LEN

{.push importc, header: header, cdecl.}

proc trevrpc_abi_version*(): uint32
proc trevrpc_runtime_new*(worker_threads: uint32): ptr FfiRuntime
proc trevrpc_runtime_free*(runtime: ptr FfiRuntime)
proc trevrpc_queue_new*(runtime: ptr FfiRuntime): ptr FfiQueue
proc trevrpc_queue_free*(queue: ptr FfiQueue)
proc trevrpc_queue_set_wake*(
  queue: ptr FfiQueue, wake: FfiWake, context: pointer
): FfiResult

proc trevrpc_queue_poll*(
  queue: ptr FfiQueue,
  events: ptr FfiEvent,
  capacity: csize_t,
  timeout_ms: uint32,
  count: ptr csize_t,
): FfiResult

proc trevrpc_event_release*(event: ptr FfiEvent)
proc trevrpc_channel_connect*(
  queue: ptr FfiQueue, options: ptr FfiChannelOptions, channel: ptr uint64
): FfiResult

proc trevrpc_channel_set_metadata*(
  queue: ptr FfiQueue, channel: uint64, metadata: ptr FfiMetadata, len: csize_t
): FfiResult

proc trevrpc_channel_set_backup_addresses*(
  queue: ptr FfiQueue, channel: uint64, addresses: ptr FfiBytes, len: csize_t
): FfiResult

proc trevrpc_channel_stats*(
  queue: ptr FfiQueue, channel: uint64, stats: ptr FfiStats
): FfiResult

proc trevrpc_channel_wire*(
  queue: ptr FfiQueue, channel: uint64, wire: ptr FfiWire
): FfiResult

proc trevrpc_channel_session*(
  queue: ptr FfiQueue, channel: uint64, session: ptr ptr FfiSession
): FfiResult

proc trevrpc_session_free*(session: ptr FfiSession)
proc trevrpc_channel_close*(queue: ptr FfiQueue, channel: uint64): FfiResult
proc trevrpc_method_new*(
  options: ptr FfiMethodOptions, rpcMethod: ptr ptr FfiMethod
): FfiResult

proc trevrpc_call_start*(
  queue: ptr FfiQueue,
  channel: uint64,
  rpcMethod: ptr FfiMethod,
  request: FfiBytes,
  options: ptr FfiCallOptions,
  call: ptr uint64,
): FfiResult

proc trevrpc_call_receive*(
  queue: ptr FfiQueue, call: uint64, messages: ptr FfiMessages
): FfiResult

proc trevrpc_messages_release*(messages: ptr FfiMessages)
proc trevrpc_call_send*(
  queue: ptr FfiQueue, call: uint64, message: FfiBytes, options: ptr FfiMessageOptions
): FfiResult

proc trevrpc_call_supersede*(
  queue: ptr FfiQueue, call: uint64, before_group: uint64, from_layer: uint32
): FfiResult

proc trevrpc_call_set_priority*(
  queue: ptr FfiQueue, call: uint64, urgency, incremental: uint32
): FfiResult

proc trevrpc_call_finish*(queue: ptr FfiQueue, call: uint64): FfiResult
proc trevrpc_call_cancel*(queue: ptr FfiQueue, call: uint64): FfiResult
proc trevrpc_development_certificate_new*(
  hosts: ptr FfiBytes, len: csize_t, certificate: ptr ptr FfiDevelopmentCertificate
): FfiResult

proc trevrpc_development_certificate_pem*(
  certificate: ptr FfiDevelopmentCertificate,
  pem: ptr byte,
  capacity: csize_t,
  len: ptr csize_t,
): FfiResult

proc trevrpc_development_certificate_hashes*(
  certificate: ptr FfiDevelopmentCertificate, hashes: ptr byte
): FfiResult

proc trevrpc_development_certificate_free*(certificate: ptr FfiDevelopmentCertificate)
proc trevrpc_server_start*(
  queue: ptr FfiQueue, options: ptr FfiServerOptions, server: ptr uint64
): FfiResult

proc trevrpc_server_ports*(
  queue: ptr FfiQueue, server: uint64, udp: ptr uint32, tcp: ptr uint32
): FfiResult

proc trevrpc_server_set_certificate*(
  queue: ptr FfiQueue,
  server: uint64,
  certificate: FfiBytes,
  private_key: FfiBytes,
  named: FfiNamedCertificates,
  named_len: csize_t,
): FfiResult

proc trevrpc_server_set_challenge*(
  queue: ptr FfiQueue,
  server: uint64,
  server_name: FfiBytes,
  certificate: FfiBytes,
  private_key: FfiBytes,
): FfiResult

proc trevrpc_server_remove_challenge*(
  queue: ptr FfiQueue, server: uint64, server_name: FfiBytes
): FfiResult

proc trevrpc_server_stop*(queue: ptr FfiQueue, server: uint64): FfiResult
proc trevrpc_call_info*(
  queue: ptr FfiQueue, call: uint64, info: ptr FfiCallInfo
): FfiResult

proc trevrpc_call_client_certificate*(
  queue: ptr FfiQueue,
  call: uint64,
  index: csize_t,
  certificate: ptr byte,
  capacity: csize_t,
  len: ptr csize_t,
): FfiResult

proc trevrpc_certificate_is_for*(certificate: FfiBytes, name: FfiBytes): uint32
proc trevrpc_call_stats*(
  queue: ptr FfiQueue, call: uint64, stats: ptr FfiStats
): FfiResult

proc trevrpc_call_requests_received*(
  queue: ptr FfiQueue, call: uint64, received: ptr FfiRequestsReceived
): FfiResult

proc trevrpc_call_await*(queue: ptr FfiQueue, call: uint64, waits: uint32): FfiResult
proc trevrpc_call_send_headers*(
  queue: ptr FfiQueue, call: uint64, headers: ptr FfiMetadata, len: csize_t
): FfiResult

proc trevrpc_http_respond*(
  queue: ptr FfiQueue,
  request: uint64,
  status: uint32,
  headers: ptr FfiMetadata,
  len: csize_t,
): FfiResult

proc trevrpc_call_accept*(queue: ptr FfiQueue, call: uint64): FfiResult
proc trevrpc_call_end*(
  queue: ptr FfiQueue, call: uint64, `end`: ptr FfiCallEnd
): FfiResult

{.pop.}

proc view*(data: openArray[byte]): FfiBytes =
  ## Points at `data`, which must outlive it.
  if data.len > 0:
    result = FfiBytes(data: unsafeAddr data[0], len: csize_t(data.len))

proc view*(text: string): FfiBytes =
  text.toOpenArrayByte(0, text.high).view

proc views*(texts: seq[string]): seq[FfiBytes] =
  ## Points at `texts`, which must outlive it.
  result = newSeqOfCap[FfiBytes](texts.len)
  for index in 0 ..< texts.len:
    result.add texts[index].view

proc first*[T](items: seq[T]): ptr T =
  ## Points at `items`, which must outlive it.
  if items.len > 0:
    unsafeAddr items[0]
  else:
    nil

template content*(bytes: FfiBytes): openArray[byte] =
  ## What it points at, without a copy. `bytes` is a variable, since it is evaluated twice.
  toOpenArray(cast[ptr UncheckedArray[byte]](bytes.data), 0, int(bytes.len) - 1)

proc copy*(bytes: FfiBytes): seq[byte] =
  if bytes.len > 0:
    result = newSeqUninit[byte](int(bytes.len))
    copyMem(addr result[0], bytes.data, bytes.len)

proc copyText*(bytes: FfiBytes): string =
  if bytes.len > 0:
    result = newString(int(bytes.len))
    copyMem(addr result[0], bytes.data, bytes.len)
