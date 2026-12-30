// Channels: a connection to one server, which generated clients make calls on.

import SwiftProtobuf
import Synchronization
internal import TrevRPCNative

/// Largest frame accepted or sent by default, in bytes.
public let defaultMaxFrameSize = 4 * 1024 * 1024

/// The transports a channel connects over.
public enum TransportPolicy: Sendable, Hashable {
    /// Native QUIC, and QMux over TLS on the server's TCP listener for networks that block UDP: it
    /// joins the race when QUIC has not connected within ``ChannelOptions/fallbackDelay``, or failed.
    case auto
    /// Native QUIC only.
    case quic
    /// QMux over TLS only.
    case tcp

    fileprivate var native: TrvTransport {
        switch self {
        case .auto: TRV_TRANSPORT_AUTO
        case .quic: TRV_TRANSPORT_QUIC
        case .tcp: TRV_TRANSPORT_QMUX
        }
    }
}

/// The congestion controller of a channel's QUIC connections, which decides how fast the client sends.
/// The server picks its own for what it sends, and QMux over TLS uses the kernel's.
public enum CongestionControl: Sendable, Hashable {
    /// Cubic (RFC 9438), which grows its window until packets are lost, and then cuts it.
    case cubic
    /// BBRv3, which is experimental. It paces packets to the bandwidth it measures, and is meant for
    /// links that lose packets without being congested, such as Wi-Fi and cellular.
    case bbr3

    fileprivate var native: TrvCongestionControl {
        switch self {
        case .cubic: TRV_CONGESTION_CONTROL_CUBIC
        case .bbr3: TRV_CONGESTION_CONTROL_BBR3
        }
    }
}

/// How a channel connects.
public struct ChannelOptions: Sendable {
    /// The transports the channel connects over; ``TransportPolicy/auto`` by default.
    public var transport: TransportPolicy
    /// The name to verify the server's certificate against and to send as SNI; the host by default.
    public var serverName: String?
    /// PEM certificates to trust instead of whom the system trusts, which is the default: on Apple
    /// platforms that includes the certificates the device's owner or its management added.
    public var trustRoots: [UInt8]?
    /// The server's TCP listener as `host:port`; the channel's address by default.
    public var tcpAddress: String?
    /// How long QUIC may take to connect before QMux over TLS races it; 300 ms by default.
    public var fallbackDelay: Duration
    /// How long reconnects keep using QMux over TLS after it won a race, before QUIC is tried again;
    /// 5 minutes by default.
    public var reprobeInterval: Duration
    /// How long the server may stay silent before the client gives the connection up; 30 seconds by
    /// default. The client sends keep-alives, so a connection to a server that is there stays open.
    public var idleTimeout: Duration
    /// How long data sent on a QMux over TLS connection may stay unacknowledged before the kernel
    /// drops it, so that a server that vanished is noticed. `nil`, the default, is ``idleTimeout``;
    /// zero leaves it to the kernel.
    public var tcpUserTimeout: Duration?
    /// Whether a QUIC connection that resumes a session sends calls as 0-RTT early data, a round trip
    /// before its handshake completes; off by default. Anyone on the path can replay early data, so
    /// only the calls of methods with the `early_data` option go early, and only without
    /// datagrams, message streams or priority updates. It is not forward secret, and that includes
    /// the connection metadata.
    public var earlyData: Bool
    /// A TLS session for the channel's first QUIC connection to resume, from another channel's
    /// ``Channel/session``, which must be for the same server name and the same ``trustRoots``. Give
    /// it to one channel only, as a server may accept a session once.
    public var session: Session?
    /// Largest frame accepted or sent, in bytes; 4 MiB by default.
    public var maxFrameSize: Int
    /// How long a connection attempt may take; 10 seconds by default.
    public var connectTimeout: Duration
    /// Request metadata for every call of the channel, such as a bearer token. Each connection
    /// carries it until the server confirms it stored it, and calls refer to it after that. A
    /// call's own metadata wins for a key both have. ``Channel/setConnectionMetadata(_:)`` replaces
    /// it.
    public var connectionMetadata: Metadata
    /// Dictionaries to compress messages with, and the zstd level. Compression without a
    /// dictionary and stream compression, on the methods whose schema allows them, need none:
    /// without settings they run at level 1.
    public var compression: Compression?
    /// The memory, in bytes, that stream compression may hold for the channel's calls: about 350
    /// KiB for a direction it decodes and 585 KiB for one it compresses, and the requests an
    /// optimistic call keeps until the server answers, up to 1 MiB per call. Calls beyond it
    /// compress per message. 96 MiB by default; 0, or a negative value, turns stream compression and field
    /// compression off.
    public var streamCompressionMemory: Int
    /// Whether calls to `COMPRESSION_STREAM` methods also offer field compression, which encodes each
    /// streamed direction's messages field by field against its earlier ones, in the same memory
    /// budget (up to about 250 KiB for a direction it decodes, and what the state of one it
    /// compresses holds, usually a few KiB, in steps of 32 KiB). Zstd is not needed. On by default.
    public var fieldCompression: Bool
    /// The most native QUIC connections the channel spreads its calls over while it works them hard
    /// (see ``Channel``); by default as many as the device's processors make useful, up to four. One
    /// keeps a single connection.
    public var maxQUICConnections: Int?
    /// The QUIC connections the channel keeps open from the start and spreads every call over,
    /// whatever the load; 1 by default. Each brings its own congestion controller, which takes a
    /// larger share of a slow or lossy link than one connection would.
    public var minQUICConnections: Int?
    /// The calls per second, per connection, at which the channel spreads its calls and adds
    /// connections; 5,000 by default.
    public var quicConnectionCallRate: Int?
    /// The bytes per second, per connection, at which the channel spreads its calls and adds
    /// connections; 100 MB/s by default.
    public var quicConnectionByteRate: Int?
    /// How long a streaming call that finds every connection crowded waits for the connection the
    /// channel dials; 100 ms by default, and zero never waits.
    public var quicCrowdedDialWait: Duration?
    /// How long a connection the channel added may go unused before it closes; 30 s by default.
    public var quicConnectionIdleTimeout: Duration?
    /// The congestion controller of the channel's QUIC connections; ``CongestionControl/cubic`` by
    /// default. ``CongestionControl/bbr3`` is experimental.
    public var congestionControl: CongestionControl
    /// Whether the channel follows the device from one network to another, and keeps a backup path to
    /// the server over mobile data while the device is on Wi-Fi, so that calls go on when Wi-Fi stops
    /// getting through, without waiting for the system to notice; off by default. It takes battery and
    /// some mobile data. There is no backup path under a VPN, in Low Data Mode, or where the user
    /// turned mobile data off for the app. The server has to support it too, as those on TrevRPC's Rust
    /// runtime do; with any other, the channel only follows the device. It concerns QUIC connections, on
    /// Apple's platforms.
    public var multipath: Bool
    /// Checks every request message before it is sent, such as `TrevRPCProtoValidate`'s
    /// `ProtoValidateValidator()` for `buf.validate` rules. A request it rejects is not sent: a
    /// unary or server-streaming call fails with its error, and `send(_:)` of a client-streaming or
    /// bidirectional call throws it while the call goes on. The channel asks it for each request
    /// type's check the first time a call sends the type, in the task that starts the call, which
    /// waits for it. `nil` by default.
    public var validator: (any RequestValidator)?

    public init(
        transport: TransportPolicy = .auto,
        serverName: String? = nil,
        trustRoots: [UInt8]? = nil,
        tcpAddress: String? = nil,
        fallbackDelay: Duration = .milliseconds(300),
        reprobeInterval: Duration = .seconds(300),
        idleTimeout: Duration = .seconds(30),
        tcpUserTimeout: Duration? = nil,
        earlyData: Bool = false,
        session: Session? = nil,
        maxFrameSize: Int = defaultMaxFrameSize,
        connectTimeout: Duration = .seconds(10),
        connectionMetadata: Metadata = [:],
        compression: Compression? = nil,
        streamCompressionMemory: Int = defaultStreamCompressionMemory,
        fieldCompression: Bool = true,
        maxQUICConnections: Int? = nil,
        minQUICConnections: Int? = nil,
        quicConnectionCallRate: Int? = nil,
        quicConnectionByteRate: Int? = nil,
        quicCrowdedDialWait: Duration? = nil,
        quicConnectionIdleTimeout: Duration? = nil,
        congestionControl: CongestionControl = .cubic,
        multipath: Bool = false,
        validator: (any RequestValidator)? = nil
    ) {
        self.transport = transport
        self.serverName = serverName
        self.trustRoots = trustRoots
        self.tcpAddress = tcpAddress
        self.fallbackDelay = fallbackDelay
        self.reprobeInterval = reprobeInterval
        self.idleTimeout = idleTimeout
        self.tcpUserTimeout = tcpUserTimeout
        self.earlyData = earlyData
        self.session = session
        self.maxFrameSize = maxFrameSize
        self.connectTimeout = connectTimeout
        self.connectionMetadata = connectionMetadata
        self.compression = compression
        self.streamCompressionMemory = streamCompressionMemory
        self.fieldCompression = fieldCompression
        self.maxQUICConnections = maxQUICConnections
        self.minQUICConnections = minQUICConnections
        self.quicConnectionCallRate = quicConnectionCallRate
        self.quicConnectionByteRate = quicConnectionByteRate
        self.quicCrowdedDialWait = quicCrowdedDialWait
        self.quicConnectionIdleTimeout = quicConnectionIdleTimeout
        self.congestionControl = congestionControl
        self.multipath = multipath
        self.validator = validator
    }
}

/// A TLS session that a QUIC connection can resume, which saves a round trip of its handshake. It
/// lives in memory only.
public final class Session: Sendable {
    let native: NativePointer
    /// The server name the session is for.
    public let serverName: String

    fileprivate init(_ raw: OpaquePointer) {
        native = NativePointer(raw: raw)
        serverName = trv_session_server_name(raw).text
    }

    deinit {
        trv_session_free(native.raw)
    }
}

/// A connection to one server, opened when first needed, and again by itself after it fails. A call
/// never moves between connections: one that was running when its connection failed fails too. A call
/// made while the channel reconnects has it dial at once, and fails if that dial does.
///
/// Over native QUIC, a channel that starts calls faster than ``ChannelOptions/quicConnectionCallRate``
/// or moves bytes faster than ``ChannelOptions/quicConnectionByteRate`` spreads its calls over
/// several connections, up to ``ChannelOptions/maxQUICConnections``. Below both rates every call goes
/// to the channel's own connection, and the others close once idle. Streaming calls stay on the
/// connection they start on. QMux over TLS always uses one connection.
///
/// Generated clients take a channel; its ``unary(_:_:options:)``, ``serverStream(_:_:options:)``,
/// ``clientStream(_:options:)`` and ``bidiStream(_:options:)`` methods are what they call. A streaming
/// call keeps its channel; without calls or other references, it closes.
public final class Channel: Sendable {
    let options: ChannelOptions
    let native: NativePointer
    /// Checks request messages with ``ChannelOptions/validator``, if there is one.
    let validator: MessageValidator?
    /// Watches the device's networks, with ``ChannelOptions/multipath``, until the channel closes.
    private let follower = Mutex<NetworkFollower?>(nil)

    /// Creates a channel to `address`, the server's `host:port`, which connects at the first call.
    /// Throws `INVALID_ARGUMENT` for an address or options it cannot use.
    public init(address: String, options: ChannelOptions = ChannelOptions()) throws(RPCError) {
        let (host, _) = try parseAddress(address)
        guard options.maxFrameSize > 0 else {
            throw RPCError(.invalidArgument, "maxFrameSize must be positive")
        }
        let serverName = options.serverName ?? host
        if let session = options.session, session.serverName != serverName {
            // TLS 1.3 resumes only with the same server name.
            throw RPCError(
                .invalidArgument, "the session is for server name \(session.serverName), not \(serverName)")
        }
        let metadata = try normalizeMetadata(options.connectionMetadata)
        self.options = options
        validator = options.validator.map(MessageValidator.init)
        native = try Self.create(address, serverName, metadata, options)
        if options.multipath {
            let networks = NetworkFollower { [weak self] in self?.follow($0) }
            follower.withLock { $0 = networks }
        }
    }

    private static func create(
        _ address: String, _ serverName: String, _ metadata: Metadata, _ options: ChannelOptions
    ) throws(RPCError) -> NativePointer {
        var arena = Arena()
        let (address, serverName) = (arena.add(address), arena.add(serverName))
        let (tcpHost, tcpPort) = try options.tcpAddress.map(parseAddress) ?? ("", 0)
        let tcp = arena.add(tcpHost)
        let roots = options.trustRoots.map { arena.add($0) }
        let userTimeout = options.tcpUserTimeout ?? options.idleTimeout
        let compression = options.compression ?? .standard
        func rate(_ perSecond: Int?) -> UInt64 {
            perSecond.map { UInt64(max($0, 0)) } ?? .max
        }
        var failure: OpaquePointer?
        let raw = arena.withSlices { slice in
            withEntries(metadata) { entries, count in
                // Null for the system's.
                withUnsafePointer(to: roots.map(slice) ?? TrvSlice(data: nil, len: 0)) { trusted in
                    var native = TrvChannelOptions(
                        address: slice(address),
                        server_name: slice(serverName),
                        roots: roots == nil ? nil : trusted,
                        transport: UInt8(options.transport.native.rawValue),
                        tcp_host: slice(tcp),
                        tcp_port: UInt16(tcpPort),
                        connect_timeout: options.connectTimeout.nanoseconds,
                        idle_timeout: options.idleTimeout.nanoseconds,
                        tcp_user_timeout: userTimeout > .zero ? userTimeout.nanoseconds : .max,
                        fallback_delay: options.fallbackDelay.nanoseconds,
                        reprobe_interval: options.reprobeInterval.nanoseconds,
                        max_frame_size: options.maxFrameSize,
                        max_quic_connections: options.maxQUICConnections.map { max($0, 1) } ?? 0,
                        min_quic_connections: options.minQUICConnections.map { max($0, 1) } ?? 0,
                        quic_connection_call_rate: rate(options.quicConnectionCallRate),
                        quic_connection_byte_rate: rate(options.quicConnectionByteRate),
                        quic_crowded_dial_wait: options.quicCrowdedDialWait?.nanoseconds ?? .max,
                        quic_connection_idle_timeout: options.quicConnectionIdleTimeout?.nanoseconds ?? .max,
                        congestion_control: UInt8(options.congestionControl.native.rawValue),
                        multipath: options.multipath,
                        compression: compression.native.raw,
                        stream_compression_memory: max(options.streamCompressionMemory, 0),
                        field_compression: options.fieldCompression,
                        early_data: options.earlyData,
                        session: options.session?.native.raw,
                        metadata: entries,
                        metadata_count: count)
                    return trv_channel_new(&native, &failure)
                }
            }
        }
        withExtendedLifetime(compression) {}
        guard let raw else { throw RPCError(taking: failure!) }
        return NativePointer(raw: raw)
    }

    deinit {
        trv_channel_free(native.raw)
    }

    /// The transport of the current connection, or `nil` while there is none.
    public var transport: TransportKind? {
        TransportKind(native: trv_channel_transport(native.raw))
    }

    /// A snapshot of the stats of the channel's own connection, read now: its round-trip time, congestion
    /// window and loss, as the client sees them (see ``ConnectionStats``), or `nil` while there is
    /// none. It reads a few counters, or makes one getsockopt call over QMux, so it is cheap enough to
    /// call for every message.
    public func connectionStats() -> ConnectionStats? {
        var stats = TrvStats()
        let transport = trv_channel_stats(native.raw, &stats)
        return TransportKind(native: transport).map { ConnectionStats(transport: $0, native: stats) }
    }

    /// The DATAGRAM frames that the channel's open QUIC connections received, for diagnostics; `0`
    /// without any.
    public var datagramsReceived: Int {
        Int(clamping: trv_channel_datagrams_received(native.raw))
    }

    /// The TLS session that the channel's next QUIC connection would resume, or `nil` before one
    /// arrives, and after a new connection used it: the newest its connections received, or
    /// ``ChannelOptions/session`` before the first connection used that. The server sends sessions after
    /// the handshake, so one may arrive a little after the first response: ``waitForSession()`` waits
    /// for it. Reading it does not use it up.
    public var session: Session? {
        trv_channel_session(native.raw).map { Session($0) }
    }

    /// The channel's ``session``, as soon as there is one. It does not connect, and a server may never
    /// send one. Throws `CANCELLED` once the channel is closed without one, or the task is cancelled.
    public func waitForSession() async throws(RPCError) -> Session {
        while true {
            if let session { return session }
            if trv_channel_is_closed(native.raw) { throw RPCError(.cancelled, "channel closed") }
            if Task.isCancelled { throw RPCError(.cancelled, "the wait for a session was cancelled") }
            await withTaskCancellationHandler {
                await waitForWake {
                    trv_channel_wait_session(native.raw, $0, $1)
                    // The handler may have run before the wait began.
                    if Task.isCancelled { trv_channel_wake_sessions(native.raw) }
                }
            } onCancel: {
                trv_channel_wake_sessions(native.raw)
            }
        }
    }

    /// Replaces the channel's connection metadata, for example when a token is refreshed; empty
    /// metadata removes it. Calls that start afterwards carry the new set, which each connection
    /// offers until its server confirms it, and calls in flight keep theirs. Throws
    /// `INVALID_ARGUMENT` for metadata that breaks the limits of request metadata.
    public func setConnectionMetadata(_ metadata: Metadata) throws(RPCError) {
        withEntries(try normalizeMetadata(metadata)) { entries, count in
            trv_channel_set_metadata(native.raw, entries, count)
        }
    }

    /// Connects now instead of at the first call; throws an `UNAVAILABLE` ``RPCError`` if the
    /// server cannot be reached.
    public func connect() async throws(RPCError) {
        if let failure = await connectFailure({ trv_channel_connect(native.raw, $0, $1) }) { throw failure }
    }

    /// Does what a change of the device's networks asks for.
    func follow(_ action: NetworkState.Action) {
        switch action {
        case .follow:
            trv_channel_network_changed(native.raw)
        case .backUp(let interface):
            var arena = Arena()
            let name = arena.add(interface ?? "")
            arena.withSlices { trv_channel_set_backup_interface(native.raw, $0(name)) }
        }
    }

    /// Closes the connections; calls still running fail with `CANCELLED`.
    public func close() {
        follower.withLock { $0 = nil }
        trv_channel_close(native.raw)
    }

    // MARK: Calls, which generated clients make

    /// Sends one request and returns the response. Cancelling the task cancels the call unless it
    /// already finished; a task cancelled once it finished still gets the response.
    public func unary<Request, Response>(
        _ method: MethodDescriptor<Request, Response>, _ request: Request, options: CallOptions = CallOptions()
    ) async throws(RPCError) -> Response {
        try checkKind(method.kind, .unary, method.path)
        let payload = try encode(request, validateFunc(for: method))
        let settings = try CallSettings(
            options, kind: .unary, defaultPriority: method.priority, channel: self.options)
        try settings.check(payload)
        // Checked here, since a call that was started may reach the server before it is cancelled.
        if Task.isCancelled { throw RPCError(.cancelled, "call cancelled") }
        let response = await unaryResponse { context, respond in
            payload.withUnsafeBufferPointer { payload in
                settings.withNative { options in
                    trv_unary(
                        native.raw, method.native.raw, TrvSlice(data: payload.baseAddress, len: payload.count),
                        options, context, respond)
                }
            }
        }
        if let failure = response.failure { throw failure }
        options.onResponseHeaders?(response.headers)
        options.onResponseMetadata?(response.trailers)
        return try response.body.decode()
    }

    /// Sends one request and returns the stream of responses.
    public func serverStream<Request, Response>(
        _ method: MethodDescriptor<Request, Response>, _ request: Request, options: CallOptions = CallOptions()
    ) -> ServerStreamingCall<Response> {
        let validate = validateFunc(for: method)
        return ServerStreamingCall(
            start(method, .serverStreaming, options) { () throws(RPCError) in try encode(request, validate) })
    }

    /// Starts a call that sends a stream of requests and receives one response.
    public func clientStream<Request, Response>(
        _ method: MethodDescriptor<Request, Response>, options: CallOptions = CallOptions()
    ) -> ClientStreamingCall<Request, Response> {
        ClientStreamingCall(start(method, .clientStreaming, options), validate: validateFunc(for: method))
    }

    /// Starts a call that sends and receives streams of messages.
    public func bidiStream<Request, Response>(
        _ method: MethodDescriptor<Request, Response>, options: CallOptions = CallOptions()
    ) -> BidiStreamingCall<Request, Response> {
        BidiStreamingCall(start(method, .bidiStreaming, options), validate: validateFunc(for: method))
    }

    private func start<Request, Response>(
        _ method: MethodDescriptor<Request, Response>, _ kind: MethodKind, _ options: CallOptions,
        first: () throws(RPCError) -> [UInt8] = { [] }
    ) -> CallCore {
        CallCore(
            channel: self, method: method.native, kind: kind, defaultPriority: method.priority, options: options
        ) { () throws(RPCError) in
            try checkKind(method.kind, kind, method.path)
            return try first()
        }
    }
}

extension Channel {
    /// The function that checks `method`'s requests, `nil` without a validator or for a type it
    /// does not check.
    fileprivate func validateFunc<Request, Response>(for method: MethodDescriptor<Request, Response>) -> ValidateFunc? {
        validator?.validateFunc(for: method)
    }
}

private func checkKind(_ actual: MethodKind, _ expected: MethodKind, _ path: String) throws(RPCError) {
    guard actual == expected else {
        throw RPCError(.invalidArgument, "\(path) is \(actual), not \(expected)")
    }
}

/// A request message's bytes.
func serialize(_ message: some SwiftProtobuf.Message) throws(RPCError) -> [UInt8] {
    do {
        return try message.serializedBytes()
    } catch {
        throw RPCError(.invalidArgument, "failed to encode request message: \(error)")
    }
}

/// A request message's bytes, once `validate`, if any, found it valid.
func encode(_ message: some SwiftProtobuf.Message, _ validate: ValidateFunc?) throws(RPCError) -> [UInt8] {
    let encoded = try serialize(message)
    try validate?(message, encoded)
    return encoded
}

/// Splits `host:port` or `[ipv6]:port`.
func parseAddress(_ address: String) throws(RPCError) -> (String, Int) {
    guard let colon = address.lastIndex(of: ":") else {
        throw RPCError(.invalidArgument, "address \"\(address)\" is not host:port")
    }
    var host = String(address[..<colon])
    let portText = address[address.index(after: colon)...]
    guard !host.isEmpty, let port = Int(portText), portText.allSatisfy(\.isASCII), 0 < port && port < 65536 else {
        throw RPCError(.invalidArgument, "address \"\(address)\" is not host:port")
    }
    if host.hasPrefix("[") && host.hasSuffix("]") {
        host = String(host.dropFirst().dropLast())
    } else if host.contains(":") {
        throw RPCError(.invalidArgument, "address \"\(address)\": put an IPv6 host in brackets")
    }
    return (host, port)
}
