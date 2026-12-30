package zip.trev.trevrpc

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import java.nio.ByteBuffer

/**
 * A streaming call in the native library. That wakes it once when there may be something new for
 * whoever waits, who then looks again.
 */
internal class NativeStream(
    private val maxFrameSize: Int,
) : RpcStream,
    SignalCallback {
    /** Set before anyone else has the stream. */
    var call = 0L

    /** Whether the call asked for the times of its messages. Set with [call]. */
    var timed = false

    // One coroutine at a time waits for either, under its lock. A signal left over from before costs
    // one more look.
    private val readable = Channel<Unit>(Channel.CONFLATED)
    private val writable = Channel<Unit>(Channel.CONFLATED)
    private val reading = Mutex()
    private val writing = Mutex()

    /** Changes at every wake, for the rare waits that any number of coroutines may make. */
    private val wakes = MutableStateFlow(0)

    /** Responses that were taken together and are still to be received. */
    private var batch: Batch = Batch.EMPTY

    /** The response headers, if they were known, once [close] was called, as [closed]. */
    @Volatile
    private var closedHeaders: Array<ByteArray>? = null

    /** How the call ended, once [close] was called. The native library knows it no more then. */
    @Volatile
    private var closed: Status? = null

    override fun wake() {
        readable.trySend(Unit)
        writable.trySend(Unit)
        wakes.update { it + 1 }
    }

    /** Waits until [look] finds something, which a wake follows when it does not. */
    private suspend fun <T : Any> await(look: () -> T?): T {
        while (true) {
            val seen = wakes.value
            look()?.let { return it }
            wakes.first { it != seen }
        }
    }

    /**
     * As [await], for an application that waits as [wait] says. The runtime's idle timeout counts the
     * time that it does, so one that gives up says so.
     */
    private suspend fun <T : Any> await(
        wait: Int,
        look: () -> T?,
    ): T {
        try {
            return await(look)
        } catch (error: CancellationException) {
            Native.forget(call, wait)
            throw error
        }
    }

    /** How the call ended, if it did, for an application that waits for that if it is [awaited]. */
    private fun ended(awaited: Boolean = false): Status? = closed ?: Native.status(call, awaited)?.let(::statusOf)

    override suspend fun send(
        message: ByteArray,
        options: MessageOptions,
    ): Boolean {
        checkSize(message, maxFrameSize)
        return writing.withLock { sendNext(message, options) }
    }

    private suspend fun sendNext(
        message: ByteArray,
        options: MessageOptions,
    ): Boolean {
        while (true) {
            when (Native.send(call, message, options.group.toLong(), options.layer, options.urgency ?: -1)) {
                QUEUED -> {
                    return true
                }

                WAITING -> {
                    while (Native.sending(call)) writable.receive()
                    if (closed != null) return false
                    val failure = Native.sendFailure(call) ?: return true
                    return failed(statusOf(failure))
                }

                // A send that was cancelled left its message waiting.
                BUSY -> {
                    writable.receive()
                }

                else -> {
                    val failure = Native.sendFailure(call) ?: return false
                    return failed(statusOf(failure))
                }
            }
        }
    }

    /** What a send does whose message failed with [failure]. */
    private fun failed(failure: Status): Boolean {
        // Any other means that the call ended, or is about to.
        val sendable = failure.code != Code.INVALID_ARGUMENT && failure.code != Code.RESOURCE_EXHAUSTED
        if (sendable || ended() != null) return false
        throw TrevRpcException(failure)
    }

    override fun closeSend() = Native.finish(call)

    override suspend fun headers(): Metadata = await(HEADERS) { headersOrEnd(awaited = true) }

    override suspend fun reportedHeaders(): Metadata = await { headersOrEnd(awaited = false) }

    private fun headersOrEnd(awaited: Boolean): Metadata? {
        val headers = Native.headers(call, awaited) ?: closedHeaders
        return headers?.let { Metadata.fromArrays(it) } ?: ended()?.let { throw TrevRpcException(it) }
    }

    override suspend fun receive(): TimedMessage<ByteArray>? = reading.withLock { receiveNext() }

    private suspend fun receiveNext(): TimedMessage<ByteArray>? {
        while (true) {
            batch.next()?.let { return it }
            when (val taken = Native.take(call)) {
                null -> {
                    try {
                        readable.receive()
                    } catch (error: CancellationException) {
                        Native.forget(call, RESPONSE)
                        throw error
                    }
                }

                is ByteArray -> {
                    if (taken.isEmpty()) {
                        val status = status()
                        if (status.isOk) return null
                        throw TrevRpcException(status)
                    }
                    batch = Packed(ByteBuffer.wrap(taken))
                }

                else -> {
                    @Suppress("UNCHECKED_CAST")
                    batch = Separate(taken as Array<ByteArray>, timed)
                }
            }
        }
    }

    override suspend fun status(): Status = await(END) { ended(awaited = true) }

    override fun supersede(filters: List<SupersedeFilter>) =
        Native.supersede(call, filters.flatMap { listOf(it.kind, it.value) }.toLongArray())

    override fun setPriority(priority: Priority) = Native.setPriority(call, priority.rank)

    // The reader closes the call at its end, perhaps while the application does.
    @Synchronized
    override fun close() {
        if (closed != null) return
        // Before the call is gone, so that whoever does not find them there finds them here.
        closedHeaders = Native.headers(call, false)
        closed = Native.status(call, false)?.let(::statusOf) ?: CLOSED
        Native.closeStream(call)
        wake()
    }

    private companion object {
        const val QUEUED = 0
        const val WAITING = 1
        const val BUSY = 2

        // What the application waits for, as Native.forget has it.
        const val RESPONSE = 0
        const val HEADERS = 1
        const val END = 2
        val CLOSED = Status.cancelled("the call was closed before its final status")
    }
}

/** Throws for a request that no frame of the channel can carry. */
internal fun checkSize(
    message: ByteArray,
    maxFrameSize: Int,
) {
    if (message.size <= maxFrameSize) return
    throw TrevRpcException(Status.resourceExhausted("request message is ${message.size} bytes, maximum is $maxFrameSize"))
}

private interface Batch {
    fun next(): TimedMessage<ByteArray>?

    companion object {
        val EMPTY =
            object : Batch {
                override fun next(): TimedMessage<ByteArray>? = null
            }
    }
}

/** Messages in arrays of their own, and their times in one more when the call is [timed]. */
private class Separate(
    private val items: Array<ByteArray>,
    timed: Boolean,
) : Batch {
    private val size = if (timed) items.size - 1 else items.size
    private val timings = if (timed) ByteBuffer.wrap(items[size]) else null
    private var index = 0

    override fun next(): TimedMessage<ByteArray>? {
        if (index == size) return null
        val at = index++
        return TimedMessage(items[at], timings?.let { Native.timing(it, at) })
    }
}

/** Small messages in one array, each after its length. */
private class Packed(
    private val buffer: ByteBuffer,
) : Batch {
    override fun next(): TimedMessage<ByteArray>? {
        if (!buffer.hasRemaining()) return null
        return TimedMessage(ByteArray(buffer.getInt()).also { buffer.get(it) }, null)
    }
}
