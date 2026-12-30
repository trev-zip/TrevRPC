package zip.trev.trevrpc

import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlinx.coroutines.withContext
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.coroutines.resume
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.nanoseconds
import kotlin.time.Duration.Companion.seconds

/** The most networks that [RpcChannel.setBackupNetworks] takes. */
private const val MAX_BACKUP_NETWORKS = 2

/** Which transports a channel uses. */
enum class TransportPolicy(
    internal val value: Int,
) {
    /** QUIC, and QMux over TLS where QUIC does not connect. */
    AUTO(0),
    QUIC(1),
    QMUX(2),
}

/** What decides how fast a channel's QUIC connections send. */
enum class CongestionControl(
    internal val value: Long,
) {
    CUBIC(0),

    /** BBRv3, which is experimental. */
    BBR3(1),
}

/** How an [RpcChannel] connects, and what its calls have in common. */
data class RpcChannelOptions(
    val transport: TransportPolicy = TransportPolicy.AUTO,
    /** The name to verify the server's certificate against; the URL's host by default. */
    val serverName: String? = null,
    /** Which servers to trust; those that the platform does by default. */
    val verifier: ServerVerifier = ServerVerifier.PLATFORM,
    /** The `host:port` of the server's TCP listener, for QMux; the URL's by default. */
    val tcpAddress: String? = null,
    /** How long an attempt to connect may take. */
    val connectTimeout: Duration = 10.seconds,
    /**
     * How long the server may stay silent before the client gives a connection up, unless the server
     * closes it sooner. The client sends keep-alives well within it, so a connection to a server that is
     * there stays open. Zero leaves it to the server.
     */
    val idleTimeout: Duration = 30.seconds,
    /**
     * How long data sent over QMux may stay unacknowledged before the kernel gives the connection up,
     * so that a server that vanished is noticed. Zero leaves it to the kernel.
     */
    val tcpUserTimeout: Duration = 30.seconds,
    /**
     * How long QUIC may take to connect before QMux over TLS races it. An attempt that fails starts the
     * race at once.
     */
    val fallbackDelay: Duration = 300.milliseconds,
    /** How long reconnects keep using QMux over TLS after it won a race, before QUIC is tried again. */
    val reprobeInterval: Duration = 5.minutes,
    /**
     * The congestion controller of the QUIC connections. The server picks its own for what it sends, and
     * QMux over TLS uses the kernel's.
     */
    val congestionControl: CongestionControl = CongestionControl.CUBIC,
    /** The largest message sent or received, in bytes, as it is on the wire. */
    val maxFrameSize: Int = DEFAULT_MAX_FRAME_SIZE,
    /**
     * Dictionaries to compress messages with, and the zstd level. The other ways to compress, on the
     * methods whose schema allows them, need no settings.
     */
    val compression: Compression = Compression(),
    /**
     * The memory, in bytes, that stream compression and field compression may hold for the channel's
     * calls. Calls beyond it compress each message on its own. Zero turns both off.
     */
    val streamCompressionMemory: Long = DEFAULT_STREAM_COMPRESSION_MEMORY,
    /**
     * Whether calls may also encode the messages of a stream-compressed direction field by field
     * against its earlier ones.
     */
    val fieldCompression: Boolean = true,
    /** Request metadata for every call; see [RpcChannel.setConnectionMetadata]. */
    val connectionMetadata: Metadata = Metadata.EMPTY,
    /**
     * Whether a QUIC connection that resumes a TLS session sends calls a round trip before its
     * handshake completes, as 0-RTT early data. Anyone on the path can replay those, so only unary and
     * server-streaming calls of methods with [Method.earlyData] go early. They are not forward
     * secret, and that includes the connection metadata.
     */
    val earlyData: Boolean = false,
    /** The TLS sessions that QUIC connections resume; the channel's own by default. */
    val sessions: SessionCache? = null,
    /**
     * Whether QUIC connections may keep a backup path to the server over a second network, so that calls
     * go on when the one they use fails, without waiting for Android to notice. [followNetwork] then
     * keeps mobile data up next to Wi-Fi for it, which takes battery and some data. The server has to
     * support it too, as those on TrevRPC's Rust runtime do; with any other, the channel works as
     * without it.
     */
    val multipath: Boolean = false,
    /**
     * Checks every request message before it is sent, such as with the `buf.validate` rules of
     * `zip.trev.trevrpc:protovalidate-javalite`. A request it rejects is not sent: a unary or
     * server-streaming call fails, and `send` of a client-streaming or bidirectional call throws while
     * the call goes on.
     */
    val validator: RequestValidator? = null,
) {
    /** The host and port of [tcpAddress]. */
    internal val tcpHostAndPort: Pair<String, Int>? =
        tcpAddress?.let { address ->
            val host = address.substringBeforeLast(':', "")
            val port = address.substringAfterLast(':').toIntOrNull()
            val bracketed = host.startsWith("[") && host.endsWith("]")
            require(port in 1..65535 && host.isNotEmpty() && (bracketed || ':' !in host)) {
                "tcpAddress \"$address\" is not host:port"
            }
            host.removeSurrounding("[", "]") to port!!
        }

    init {
        val durations = listOf(connectTimeout, idleTimeout, tcpUserTimeout, fallbackDelay, reprobeInterval)
        require(durations.all { it.isFinite() && !it.isNegative() }) { "a timeout is negative or infinite" }
        require(maxFrameSize > 0) { "maxFrameSize must be positive" }
        require(streamCompressionMemory >= 0) { "streamCompressionMemory must be non-negative" }
    }

    /** In the order that `Settings` in the native library has them. */
    internal fun settings(): LongArray =
        longArrayOf(
            connectTimeout.inWholeNanoseconds,
            idleTimeout.inWholeNanoseconds,
            tcpUserTimeout.inWholeNanoseconds,
            fallbackDelay.inWholeNanoseconds,
            reprobeInterval.inWholeNanoseconds,
            maxFrameSize.toLong(),
            streamCompressionMemory,
            compression.level.toLong(),
            if (fieldCompression) 1 else 0,
            if (earlyData) 1 else 0,
            congestionControl.value,
            if (multipath) 1 else 0,
        )
}

/**
 * A connection to the server at [url], such as `https://rpc.example.com` or `localhost:4433`, that
 * generated clients make their calls on: native QUIC, with QMux over TLS where UDP is blocked. Port 443
 * is the default.
 *
 * It connects at the first call, or at [connect], and again by itself after a connection fails. A call
 * never moves between connections: one that was running when its connection failed fails too, and none
 * is retried. A call made while the channel has no connection waits for one, and fails if that attempt
 * does.
 *
 * An application keeps one channel for each server, for as long as it needs it, and closes it
 * afterwards. On Android, [followNetwork] moves its connection when the device changes networks.
 *
 * @throws IllegalArgumentException for a URL or a dictionary that is not valid.
 */
class RpcChannel(
    url: String,
    options: RpcChannelOptions = RpcChannelOptions(),
) : RpcTransport {
    private val channel =
        Native.channel(
            url,
            options.serverName,
            options.tcpHostAndPort?.first,
            options.tcpHostAndPort?.second ?: 0,
            options.transport.value,
            options.settings(),
            options.compression.toArrays(),
            options.connectionMetadata.toArrays(),
            options.verifier,
            options.sessions?.handle ?: 0,
        )
    private val maxFrameSize = options.maxFrameSize
    internal val multipath = options.multipath

    private val isClosed = AtomicBoolean()
    private val resources = ConcurrentLinkedQueue<AutoCloseable>()

    override val messageValidator: MessageValidator? = options.validator?.let(::MessageValidator)

    /** The transport of the current connection, or null while there is none. */
    val transport: Transport?
        get() =
            when (Native.transport(channel)) {
                1 -> Transport.QUIC
                2 -> Transport.QMUX
                else -> null
            }

    /**
     * A snapshot of the stats of the current connection, or null while there is none. It reads a few
     * counters, so it is cheap enough to call for every message.
     */
    fun connectionStats(): ConnectionStats? {
        val transport = transport ?: return null
        val stats = Native.stats(channel)

        fun count(index: Int): Long? = stats[index].takeIf { it >= 0 }

        fun time(index: Int): Duration? = count(index)?.nanoseconds
        return ConnectionStats(transport, time(0), time(1), time(2), time(3), count(4), count(5), count(6), count(7), count(8))
    }

    /**
     * The UDP payload bytes that the QUIC connections sent and received, and the DATAGRAM frames they
     * received, for the benchmark and interop clients.
     */
    @InternalTrevRpcApi
    fun wire(): LongArray = Native.wire(channel)

    /**
     * Replaces the channel's connection metadata, request metadata sent with every call, such as a
     * bearer token; empty metadata removes it. Calls opened afterwards use the new set, a call's own
     * metadata wins over the set, and calls in flight keep the set they opened with. A connection
     * carries it until the server has stored it, and calls refer to it after that.
     */
    fun setConnectionMetadata(metadata: Metadata) = Native.setConnectionMetadata(channel, metadata.toArrays())

    /**
     * Connects now instead of at the first call, or waits for the connection after one was lost. Throws
     * a [TrevRpcException], normally with [Code.UNAVAILABLE], if the server cannot be reached.
     */
    suspend fun connect() {
        val failure =
            suspendCancellableCoroutine { continuation ->
                Native.connect(channel) { continuation.resume(it) }
            }
        failure?.let { throw TrevRpcException(statusOf(it)) }
    }

    /**
     * Moves the QUIC connection to the network that is the device's default now, with the calls that
     * run on it. A connection that does not get through there is replaced. [followNetwork] calls it when
     * that changes. Does nothing without a QUIC connection.
     */
    fun networkChanged() {
        // Without a socket the connection stays on the old network for as long as that works.
        Native.networkChanged(channel)
    }

    /**
     * Replaces the networks that each QUIC connection keeps a backup path over, by the handles that
     * `android.net.Network.getNetworkHandle()` gives, two at most. Data takes a backup path only when the
     * default network's does not work. Leave a network out once Android says that it is lost.
     * [followNetwork] calls it with mobile data; an application that watches networks itself calls it
     * instead.
     *
     * @throws IllegalStateException without [RpcChannelOptions.multipath].
     * @throws IllegalArgumentException for more than two networks.
     */
    fun setBackupNetworks(vararg handles: Long) {
        check(multipath) { "backup networks need RpcChannelOptions.multipath" }
        require(handles.size <= MAX_BACKUP_NETWORKS) { "more than $MAX_BACKUP_NETWORKS backup networks" }
        Native.setBackupNetworks(channel, handles)?.let { throw IllegalStateException(it) }
    }

    /**
     * Closes the channel, and returns once the server was told so, which takes a quarter of a second at
     * the most, and is not cut short by cancellation. Its calls end with [Code.CANCELLED], and so do
     * later ones.
     */
    suspend fun close() {
        if (!isClosed.compareAndSet(false, true)) return
        // Also in a coroutine that was cancelled, which may be why it closes the channel.
        withContext(NonCancellable) {
            suspendCancellableCoroutine { continuation ->
                Native.closeChannel(channel) { continuation.resume(Unit) }
            }
            // Only now, as one of them may keep the network up over which the server is told.
            while (true) (resources.poll() ?: break).close()
        }
    }

    /** Closes [resource] once the channel is closed, or now if it is. */
    internal fun own(resource: AutoCloseable) {
        resources.add(resource)
        if (isClosed.get() && resources.remove(resource)) resource.close()
    }

    override suspend fun unary(
        method: Method<*, *>,
        request: ByteArray,
        options: CallOptions,
    ): UnaryResponse {
        checkSize(request, maxFrameSize)
        val result =
            suspendCancellableCoroutine<UnaryResult?> { continuation ->
                val call =
                    Native.unary(
                        channel,
                        method.handle,
                        request,
                        options.timeout?.inWholeNanoseconds ?: 0,
                        options.maxResponseBodySize,
                        rank(method, options),
                        options.metadata.toArrays(),
                    ) { body, headers, trailers, failure -> continuation.resume(UnaryResult(body, headers, trailers, failure)) }
                if (call == 0L) {
                    continuation.resume(null)
                } else {
                    continuation.invokeOnCancellation { Native.cancelUnary(call) }
                }
            } ?: throw closed()
        result.failure?.let { throw TrevRpcException(statusOf(it)) }
        return UnaryResponse(
            checkNotNull(result.body),
            Metadata.fromArrays(result.headers),
            Metadata.fromArrays(result.trailers),
        )
    }

    override fun open(
        method: Method<*, *>,
        request: ByteArray?,
        options: CallOptions,
    ): RpcStream {
        if (request != null) checkSize(request, maxFrameSize)
        val stream = NativeStream(maxFrameSize)
        stream.timed = options.messageTiming
        stream.call =
            Native.openStream(
                channel,
                method.handle,
                request,
                options.timeout?.inWholeNanoseconds ?: 0,
                options.maxResponseBodySize,
                options.maxResponseMessages ?: -1,
                options.maxResponseStreamBodySize ?: -1,
                options.streamIdleTimeout?.inWholeNanoseconds ?: 0,
                rank(method, options),
                (if (options.messageTiming) 1 else 0) or (if (options.priorityUpdates) 2 else 0),
                options.metadata.toArrays(),
                stream,
            )
        if (stream.call == 0L) throw closed()
        return stream
    }

    private fun rank(
        method: Method<*, *>,
        options: CallOptions,
    ): Int = (options.priority ?: method.priority)?.rank ?: -1

    private fun closed() = TrevRpcException(Status.cancelled("channel closed"))

    private class UnaryResult(
        val body: ByteArray?,
        val headers: Array<ByteArray>?,
        val trailers: Array<ByteArray>?,
        val failure: Array<ByteArray>?,
    )
}

/**
 * TLS sessions for the QUIC connections of the channels that share it to resume, which saves a round
 * trip of the handshake, and more with [RpcChannelOptions.earlyData]. A channel without one keeps its
 * own sessions, for its later connections. Sessions live in memory only, and QMux over TLS resumes
 * none. Share it only among channels that trust the same servers.
 */
class SessionCache : AutoCloseable {
    internal val handle = Native.sessions()

    /**
     * Waits until there is a session, or the cache is closed. A server sends them a little after the
     * handshake, or never.
     */
    suspend fun awaitSession() =
        suspendCancellableCoroutine { continuation ->
            val wait = Native.waitSession(handle) { continuation.resume(Unit) }
            if (wait == 0L) {
                continuation.resume(Unit)
            } else {
                continuation.invokeOnCancellation { Native.forgetSessionWait(handle, wait) }
            }
        }

    /** Ends every [awaitSession], and drops the sessions once the channels that use them are closed. */
    override fun close() = Native.closeSessions(handle)
}

/** Marks what TrevRPC's own tools use, which may change in any release. */
@RequiresOptIn("This is for TrevRPC's own benchmark and interop clients")
@Retention(AnnotationRetention.BINARY)
annotation class InternalTrevRpcApi
