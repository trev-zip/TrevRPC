package zip.trev.trevrpc

import java.nio.ByteBuffer
import java.util.concurrent.ConcurrentHashMap

/**
 * The native methods of `trevrpc-rust/crates/trevrpc-jni`, which documents them. Channels, methods and
 * calls are numbers that are never reused, so one that is gone does nothing.
 */
internal object Native {
    init {
        // An Android app packages the library. A JVM, as in tests, is told where it is.
        val library = System.getProperty("zip.trev.trevrpc.library")
        if (library != null) System.load(library) else System.loadLibrary("trevrpc_jni")
        load()
    }

    /** What to add to a time of [now] to get one of [System.nanoTime]. */
    private val clockOffset: Long =
        (0 until 5)
            .map {
                val before = System.nanoTime()
                val now = now()
                val after = System.nanoTime()
                // The thread may have been descheduled in between, so take the closest of a few.
                (after - before) to (before + (after - before) / 2 - now)
            }.minBy { it.first }
            .second

    /** The timing at [index] of the packed ones that [take] returned, or null for a message without. */
    fun timing(
        packed: ByteBuffer,
        index: Int,
    ): MessageTiming? {
        val at = index * 32
        val wireSize = packed.getLong(at + 16)
        if (wireSize == 0L) return null
        return MessageTiming(
            packed.getLong(at) + clockOffset,
            packed.getLong(at + 8) + clockOffset,
            wireSize.toInt(),
            packed.getLong(at + 24).toInt(),
        )
    }

    @JvmStatic
    private external fun load()

    @JvmStatic
    private external fun now(): Long

    @JvmStatic
    external fun sessions(): Long

    @JvmStatic
    external fun waitSession(
        sessions: Long,
        callback: SignalCallback,
    ): Long

    @JvmStatic
    external fun forgetSessionWait(
        sessions: Long,
        wait: Long,
    )

    @JvmStatic
    external fun closeSessions(sessions: Long)

    @JvmStatic
    external fun channel(
        url: String,
        serverName: String?,
        tcpHost: String?,
        tcpPort: Int,
        transport: Int,
        settings: LongArray,
        dictionaries: Array<ByteArray>,
        metadata: Array<ByteArray>?,
        verifier: ServerVerifier,
        sessions: Long,
    ): Long

    @JvmStatic
    external fun connect(
        channel: Long,
        callback: DoneCallback,
    )

    @JvmStatic
    external fun closeChannel(
        channel: Long,
        callback: DoneCallback,
    )

    @JvmStatic
    external fun setConnectionMetadata(
        channel: Long,
        metadata: Array<ByteArray>?,
    )

    @JvmStatic
    external fun networkChanged(channel: Long): String?

    @JvmStatic
    external fun setBackupNetworks(
        channel: Long,
        handles: LongArray,
    ): String?

    @JvmStatic
    external fun transport(channel: Long): Int

    @JvmStatic
    external fun stats(channel: Long): LongArray

    @JvmStatic
    external fun wire(channel: Long): LongArray

    @JvmStatic
    external fun method(
        path: String,
        kind: Int,
        requestType: String,
        responseType: String,
        flags: Int,
    ): Long

    @JvmStatic
    external fun unary(
        channel: Long,
        method: Long,
        body: ByteArray,
        timeoutNanos: Long,
        maxResponseSize: Int,
        rank: Int,
        metadata: Array<ByteArray>?,
        callback: UnaryCallback,
    ): Long

    @JvmStatic
    external fun cancelUnary(call: Long)

    @JvmStatic
    external fun openStream(
        channel: Long,
        method: Long,
        body: ByteArray?,
        timeoutNanos: Long,
        maxResponseSize: Int,
        maxMessages: Int,
        maxStreamSize: Long,
        idleNanos: Long,
        rank: Int,
        flags: Int,
        metadata: Array<ByteArray>?,
        callback: SignalCallback,
    ): Long

    @JvmStatic
    external fun take(stream: Long): Any?

    @JvmStatic
    external fun headers(
        stream: Long,
        awaited: Boolean,
    ): Array<ByteArray>?

    @JvmStatic
    external fun status(
        stream: Long,
        awaited: Boolean,
    ): Array<ByteArray>?

    @JvmStatic
    external fun forget(
        stream: Long,
        wait: Int,
    )

    @JvmStatic
    external fun send(
        stream: Long,
        body: ByteArray,
        group: Long,
        layer: Int,
        urgency: Int,
    ): Int

    @JvmStatic
    external fun sending(stream: Long): Boolean

    @JvmStatic
    external fun sendFailure(stream: Long): Array<ByteArray>?

    @JvmStatic
    external fun finish(stream: Long)

    @JvmStatic
    external fun supersede(
        stream: Long,
        filters: LongArray,
    )

    @JvmStatic
    external fun setPriority(
        stream: Long,
        rank: Int,
    )

    @JvmStatic
    external fun closeStream(stream: Long)
}

/** What the native library calls runs on one of its network threads, so it only resumes coroutines. */
internal fun interface UnaryCallback {
    fun done(
        body: ByteArray?,
        headers: Array<ByteArray>?,
        trailers: Array<ByteArray>?,
        failure: Array<ByteArray>?,
    )
}

/** As [UnaryCallback]. */
internal fun interface SignalCallback {
    fun wake()
}

/** As [UnaryCallback]. */
internal fun interface DoneCallback {
    fun done(failure: Array<ByteArray>?)
}

/** What the native library knows of a method, and keeps for as long as the process lives. */
internal data class NativeMethod(
    val path: String,
    val kind: Int,
    val requestType: String,
    val responseType: String,
    val flags: Int,
) {
    fun handle(): Long =
        HANDLES[this] ?: HANDLES.computeIfAbsent(this) {
            Native.method(path, kind, requestType, responseType, flags)
        }

    private companion object {
        /** One for each method, however often a program makes the [Method]. */
        val HANDLES = ConcurrentHashMap<NativeMethod, Long>()
    }
}

/** The inverse of `java::status` in the native library. */
internal fun statusOf(parts: Array<ByteArray>): Status {
    val head = ByteBuffer.wrap(parts[0])
    val code = Code.fromValue(head.getInt().toUInt())
    val details = 2 + 2 * head.getInt()
    return Status(
        code,
        parts[1].decodeToString(),
        if (details > 2) Metadata.fromArrays(parts.copyOfRange(2, details)) else Metadata.EMPTY,
        (details until parts.size step 2).map { StatusDetail(parts[it].decodeToString(), parts[it + 1]) },
    )
}
