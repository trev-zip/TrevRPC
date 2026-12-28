## How to connect channels and make calls, and what methods are.

import std/options
import chronos/timer
import ./ffi, ./status

export options, timer.Duration

{.push raises: [], gcsafe.}

type
  Transport* = enum
    Auto = 0 ## QUIC, and QMux over TLS on TCP where UDP is blocked.
    Quic = 1
    Qmux = 2 ## QMux over TLS on TCP.

  CongestionControl* = enum
    Cubic = 0
    Bbr3 = 1 ## Experimental, for links that lose packets without being congested.

  Delivery* = enum
    Reliable = 0 ## In order, none lost.
    Droppable = 1 ## Each on a stream of its own.
    Unreliable = 2 ## In datagrams where they fit.

  Dictionary* = object ## A zstd dictionary, in zstd's format.
    data*: seq[byte]
    messages*: seq[string] ## The full protobuf names of the messages it compresses.

  ChannelOptions* = object ## Zero, or empty, is the default of each.
    serverName*: string ## The name in the server's certificate, if not the URL's host.
    rootCertificates*: string ## PEM certificates to trust besides the Mozilla roots.
    onlyRootCertificates*: bool ## Whether to trust `rootCertificates` alone.
    transport*: Transport
    tcpHost*: string ## Where the server listens on TCP, if not at the URL's host and port.
    tcpPort*: uint16
    connectTimeout*: Duration ## Bounds each connection attempt.
    idleTimeout*: Duration ## After how long without a sign of the server a connection is lost.
    tcpUserTimeout*: Duration ## How long sent data may go unacknowledged on TCP.
    fallbackDelay*: Duration ## How long QUIC gets before TCP is tried next to it.
    reprobeInterval*: Duration ## How often a channel on TCP tries QUIC again.
    congestionControl*: CongestionControl
    minQuicConnections*, maxQuicConnections*: uint32
      ## How many connections a busy channel spreads its calls over.
    maxMessageSize*: int
    compressionLevel*: int32 ## The zstd level of the messages that methods compress.
    noFieldCompression*: bool
    dictionaries*: seq[Dictionary]
    streamCompressionMemory*: int
    earlyData*: bool
      ## Whether calls of methods that allow it go a round trip early when the channel reconnects.
    metadata*: Metadata ## Joins every call's own.

  Priority* = object ## The rank of a call among those of its connection.
    urgency*: uint8 ## From 0, the most urgent, to 7.
    incremental*: bool ## Whether to share with calls as urgent instead of taking turns.

  CallOptions* = object
    timeout*: Duration ## Zero for none.
    metadata*: Metadata
    priority*: Option[Priority]
    priorityUpdates*: bool ## Whether `setPriority` will change it.
    messageTiming*: bool ## Whether `receiveTimed` says when messages arrived.

  MessageOptions* = object
    ## What a message is, for `supersede`. It matters only to messages on streams of their own.
    group*: uint64 ## The run of messages it belongs to. Groups should increase.
    layer*: uint8 ## How little the other messages need it.
    urgency*: Option[uint8] ## From 0 to 7, instead of the call's.

  MethodKind* = enum
    Unary = 0
    ClientStreaming = 1
    ServerStreaming = 2
    BidirectionalStreaming = 3

  MethodOptions* = object ## What the schema says about a method.
    requestDelivery*, responseDelivery*: Delivery
    compressRequests*, compressResponses*: bool
    compressRequestStream*, compressResponseStream*: bool
    earlyData*: bool

  RpcMethod* = object
    ## A method. Make it once, such as in a global `let`, which any thread may use: it is never freed.
    raw*: ptr FfiMethod ## Private.
    kind*: MethodKind

proc timeoutMs*(duration: Duration): uint32 =
  ## Rounded up, since zero means none.
  if duration == ZeroDuration or duration.isInfinite:
    return 0
  let whole = duration.nanoseconds div 1_000_000
  let rounded = if duration.nanoseconds mod 1_000_000 > 0: whole + 1 else: whole
  uint32(clamp(rounded, 1, int64(uint32.high)))

proc view*(metadata: Metadata): seq[FfiMetadata] =
  ## Points at `metadata`, which must outlive it.
  result = newSeqOfCap[FfiMetadata](metadata.len)
  for index in 0 ..< metadata.len:
    result.add FfiMetadata(key: metadata[index].key.view, value: metadata[index].value.view)

proc newMethod*(
    path: string,
    kind: MethodKind,
    requestType = "",
    responseType = "",
    options = MethodOptions(),
): RpcMethod =
  ## The method at `/package.Service/Method`. The full protobuf names of its messages are what the
  ## dictionaries of a channel are for.
  var native = FfiMethodOptions(
    path: path.view,
    kind: uint32(kind.ord),
    request_type: requestType.view,
    response_type: responseType.view,
    request_delivery: uint32(options.requestDelivery.ord),
    response_delivery: uint32(options.responseDelivery.ord),
    compress_requests: uint32(options.compressRequests),
    compress_responses: uint32(options.compressResponses),
    compress_request_stream: uint32(options.compressRequestStream),
    compress_response_stream: uint32(options.compressResponseStream),
    early_data: uint32(options.earlyData),
  )
  result = RpcMethod(kind: kind)
  let made = trevrpc_method_new(addr native, addr result.raw)
  doAssert made == resOk, "not a method: " & path
