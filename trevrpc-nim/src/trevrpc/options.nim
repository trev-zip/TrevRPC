## How to connect channels, serve and make calls, and what methods are.

import std/options
import chronos/timer
import ./certificates, ./ffi, ./sessions, ./status

export options, timer.Duration

{.push raises: [], gcsafe.}

type
  Transport* = enum
    ## How a connection reaches its peer. A channel takes the first three.
    Auto = 0 ## QUIC, and QMux over TLS on TCP where UDP is blocked.
    Quic = 1
    Qmux = 2 ## QMux over TLS on TCP.
    WebTransport = 3 ## Of browsers.
    WebSocket = 4 ## Of browsers, on TCP.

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
    certificate*, privateKey*: string
      ## The client's own certificate and those that signed it, and its key, in PEM, for servers that ask
      ## for one.
    transport*: Transport
    tcpHost*: string
      ## Where the server listens on TCP, if not at the URL's host and port.
    tcpPort*: uint16
    connectTimeout*: Duration ## Bounds each connection attempt.
    idleTimeout*: Duration
      ## After how long without a sign of the server a connection is lost.
    tcpUserTimeout*: Duration ## How long sent data may go unacknowledged on TCP.
    fallbackDelay*: Duration ## How long QUIC gets before TCP is tried next to it.
    reprobeInterval*: Duration ## How often a channel on TCP tries QUIC again.
    congestionControl*: CongestionControl
    minQuicConnections*, maxQuicConnections*: uint32
      ## How many connections a busy channel spreads its calls over.
    multipath*: bool
      ## Whether connections over QUIC keep backup paths open, from the addresses that
      ## `setBackupAddresses` names, so that calls go on when the network they use fails.
    maxMessageSize*: int
    compressionLevel*: int32 ## The zstd level of the messages that methods compress.
    noFieldCompression*: bool
    dictionaries*: seq[Dictionary]
    streamCompressionMemory*: int
    earlyData*: bool
      ## Whether calls of methods that allow it go a round trip early when the channel reconnects.
    session*: Session
      ## What the first connection resumes: that of an earlier channel to the same server name, which
      ## trusted the same certificates, and had the same one itself.
    metadata*: Metadata ## Joins every call's own.
    validateRequests*: bool
      ## Whether to check requests against the rules of their method before they are sent.

  ServerOptions* = object
    ## Zero, or empty, is the default of each. `InfiniteDuration` and `noLimit` are none.
    address*: string ## The IP address to listen on, instead of all of the machine's.
    port*: uint16 ## The UDP port, or 0 for one that is free.
    tcpPort*: uint16 ## The TCP port, if not the UDP port's number.
    noTcp*: bool
    certificate*, privateKey*: string
      ## The certificate and those that signed it, and its key, in PEM, for all clients but those that
      ## ask for a name in `namedCertificates`.
    namedCertificates*: seq[NamedCertificate]
    certificateLater*: bool
      ## Whether to start also without any of these, such as for an ACME client to get the first ones (see
      ## `setAcmeChallenge`). No client can connect until `setCertificate`.
    developmentCertificate*: DevelopmentCertificate ## Instead of those.
    clientCertificates*: Option[ClientCertificates]
      ## Whether to ask clients for a certificate, on both ports. A call has the ones of its client in
      ## `clientCertificates`.
    webTransport*: bool
      ## Whether to take calls over WebTransport and WebSocket, for browsers.
    httpPath*: string ## The path that browsers call at, if not `/trevrpc`.
    allowedOrigins*: seq[string]
      ## The origins whose pages may call, such as `https://example.com`, besides the server's own.
    allowAnyOrigin*: bool
    earlyData*: bool
      ## Whether to take calls of methods that allow it a round trip early, which somebody on the path
      ## can repeat.
    maxMessageSize*: int
    maxConnections*, maxCallsPerConnection*, maxCalls*: uint32
      ## How many there may be at a time: 256, 64 and 1024.
    maxCallMessages*, maxCallBytes*: uint32 ## Of the requests of a call.
    requestTimeout*: Duration ## How long a client may take to send the start of a call.
    streamIdleTimeout*: Duration
      ## How long a streaming call may go without a request while its handler waits for one in
      ## `receive`, and, if it streams responses, without a response. The first fails that `receive`, and
      ## the second the call, as `Unavailable`. The time that a handler takes over a request does not
      ## count for the first. The default is no such limit.
    idleTimeout*: Duration
      ## After how long without a sign of the client a connection is lost.
    shutdownTimeout*: Duration ## How long stopping waits for connections to close.
    tcpUserTimeout*: Duration ## How long sent data may go unacknowledged on TCP.
    noMisdirectedRequestCheck*: bool
      ## Whether to take HTTP requests for names that the certificate is not for.
    addressValidationRate*: uint32
      ## After how many attempts to connect in a second clients must prove their address first.
    validateAllAddresses*: bool
    trustedUdpProxies*, trustedTcpProxies*: seq[string]
      ## The networks, such as `10.0.0.0/8`, of the load balancers that speak the PROXY protocol.
    congestionControl*: CongestionControl
    noMultipath*: bool
      ## Whether to not let clients keep backup paths open, with which their calls go on when the
      ## network they use fails.
    compressionLevel*: int32 ## The zstd level of the messages that methods compress.
    noFieldCompression*: bool
    dictionaries*: seq[Dictionary]
    streamCompressionMemory*: int
    validateRequests*: bool
      ## Whether to check requests against the rules of their method before its handler gets them. Such a
      ## method must have been imported with `importProtoWithRules`, or have others. Requests of
      ## handlers that take encoded messages are not checked.

  Priority* = object ## The rank of a call among those of its connection.
    urgency*: uint8 ## From 0, the most urgent, to 7. Larger ones count as 7.
    incremental*: bool ## Whether to share with calls as urgent instead of taking turns.

  CallOptions* = object
    timeout*: Duration ## Zero for none.
    metadata*: Metadata
    priority*: Option[Priority] ## Instead of the method's.
    priorityUpdates*: bool ## Whether `setPriority` will change it.
    messageTiming*: bool ## Whether `receiveTimed` says when messages arrived.

  MessageOptions* = object
    ## What a message is, for `supersede`. It matters only to messages on streams of their own.
    group*: uint64 ## The run of messages it belongs to. Groups should increase.
    layer*: uint8 ## How little the other messages need it.
    urgency*: Option[uint8]
      ## From 0 to 7, instead of the call's. Larger ones count as 7.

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
    priority*: Option[Priority]
      ## Of the calls of a client without one of their own, and of a server's responses to clients that
      ## gave none.

  RpcMethod* = object
    ## A method. Make it once, such as in a global `let`, which any thread may use: it is never freed.
    raw*: ptr FfiMethod ## Private.
    name: cstring ## Its path, never freed either.
    kind*: MethodKind
    priority*: Option[Priority]

const noLimit* = noBound ## As a limit of a server, that there is none.

proc urgencyOf*(value: uint8): uint32 =
  ## As the library takes it, which refuses larger ones than the least urgent.
  uint32(min(value, 7))

proc timeoutMs*(duration: Duration): uint32 =
  ## Rounded up, since zero means none.
  if duration == ZeroDuration or duration.isInfinite:
    return 0
  let whole = duration.nanoseconds div 1_000_000
  let rounded =
    if duration.nanoseconds mod 1_000_000 > 0:
      whole + 1
    else:
      whole
  uint32(clamp(rounded, 1, int64(uint32.high)))

proc boundMs*(duration: Duration): uint32 =
  ## A timeout of a server, of which zero is the default instead of none.
  if duration.isInfinite: noBound else: duration.timeoutMs

type DictionaryViews* = object ## Dictionaries as the library takes them.
  names: seq[seq[FfiBytes]]
  dictionaries*: seq[FfiDictionary]

proc view*(dictionaries: seq[Dictionary]): DictionaryViews =
  ## Points at `dictionaries`, which must outlive it.
  for index in 0 ..< dictionaries.len:
    result.names.add dictionaries[index].messages.views
    result.dictionaries.add FfiDictionary(
      data: dictionaries[index].data.view,
      messages: result.names[index].first,
      messages_len: csize_t(result.names[index].len),
    )

proc view*(metadata: Metadata): seq[FfiMetadata] =
  ## Points at `metadata`, which must outlive it.
  result = newSeqOfCap[FfiMetadata](metadata.len)
  for index in 0 ..< metadata.len:
    result.add FfiMetadata(
      key: metadata[index].key.view, value: metadata[index].value.view
    )

proc keep(text: string): cstring =
  ## A copy that is never freed. Unlike a string, any thread may use it.
  let kept = cast[ptr UncheckedArray[char]](allocShared0(text.len + 1))
  for index, character in text:
    kept[index] = character
  cast[cstring](kept)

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
  result = RpcMethod(name: path.keep, kind: kind, priority: options.priority)
  let made = trevrpc_method_new(addr native, addr result.raw)
  doAssert made == resOk, "not a method: " & path

proc path*(rpcMethod: RpcMethod): string =
  ## As in `/package.Service/Method`.
  $rpcMethod.name
