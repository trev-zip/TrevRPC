package zip.trev.trevrpc

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withTimeoutOrNull
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/**
 * Options of one call. By default a call has no deadline and no metadata, and a response stream is
 * bounded only by [maxResponseBodySize] per message: [maxResponseMessages],
 * [maxResponseStreamBodySize], and [streamIdleTimeout] are off until set. The time of
 * [streamIdleTimeout] counts while the application waits for a message, the headers or the end, which
 * [onResponseHeaders] does not. A wait that is cancelled leaves the next one the rest of the time.
 *
 * [timeout] is the call's deadline, which includes the time that a channel without a connection takes
 * to make one.
 *
 * [onResponseHeaders] is called once with the response headers, empty when the server sent none: for
 * the functions of [Client] that take or return a flow as soon as they arrive, also while the requests
 * are still being sent, and for a call object when `receive` or `headers` first gets that far.
 * [onResponseMetadata] is called with the trailing metadata of the final status when the call
 * succeeds, before its result is returned or its response flow completes; a failed call carries
 * its metadata on the [TrevRpcException] instead. A callback that throws fails the call.
 *
 * [priority] ranks the call against the other calls on its connection (see [Priority]), instead of the
 * [Method.priority] of its method. With [priorityUpdates], [ServerStreamingCall.setPriority] and
 * [BidirectionalStreamingCall.setPriority] also tell the server of a change, which costs a call
 * that never changes it a little.
 *
 * [messageTiming] makes a server-streaming or bidirectional call record when each response message
 * arrived, which [ServerStreamingCall.receiveTimed] and [BidirectionalStreamingCall.receiveTimed]
 * return as a [MessageTiming].
 */
data class CallOptions(
    val timeout: Duration? = null,
    val maxResponseBodySize: Int = DEFAULT_MAX_FRAME_SIZE,
    val maxResponseMessages: Int? = null,
    val maxResponseStreamBodySize: Long? = null,
    val streamIdleTimeout: Duration? = null,
    val metadata: Metadata = Metadata.EMPTY,
    val onResponseHeaders: ((Metadata) -> Unit)? = null,
    val onResponseMetadata: ((Metadata) -> Unit)? = null,
    val priority: Priority? = null,
    val priorityUpdates: Boolean = false,
    val messageTiming: Boolean = false,
) {
    init {
        require(timeout == null || (timeout.isFinite() && timeout.isPositive())) {
            "timeout must be positive and finite"
        }
        require(maxResponseBodySize >= 0) { "maxResponseBodySize must be non-negative" }
        require(maxResponseMessages == null || maxResponseMessages >= 0) {
            "maxResponseMessages must be non-negative"
        }
        require(maxResponseStreamBodySize == null || maxResponseStreamBodySize >= 0) {
            "maxResponseStreamBodySize must be non-negative"
        }
        require(streamIdleTimeout == null || (streamIdleTimeout.isFinite() && streamIdleTimeout.isPositive())) {
            "streamIdleTimeout must be positive and finite"
        }
    }
}

/**
 * Makes calls on [transport], normally an [RpcChannel]. Generated clients use one.
 *
 * Requests are checked with the transport's [RpcTransport.messageValidator], when it has one, before
 * they are encoded. A unary or server-streaming call whose request it rejects fails with its error
 * before anything is sent. A client-streaming or bidirectional call keeps going when `send` throws
 * it, but [clientStreaming] and [bidirectionalStreaming], which send for the caller, fail with it.
 */
class Client(
    private val transport: RpcTransport,
) {
    /** Calls a unary method and returns its response. */
    suspend fun <Req, Res> unary(
        method: Method<Req, Res>,
        request: Req,
        options: CallOptions = CallOptions(),
    ): Res {
        val response = transport.unary(method, encoder(method)(request), options)
        options.onResponseHeaders?.invoke(response.headers)
        val message = decode(method.response, response.body)
        options.onResponseMetadata?.invoke(response.trailers)
        return message
    }

    /**
     * Calls a server-streaming method when the returned flow is collected, and emits its responses.
     * Cancelling the collection cancels the call.
     */
    fun <Req, Res> serverStreaming(
        method: Method<Req, Res>,
        request: Req,
        options: CallOptions = CallOptions(),
    ): Flow<Res> =
        flow {
            val call = openServerStreaming(method, request, options)
            try {
                while (true) emit((call.receiveTimed() ?: break).message)
            } finally {
                call.close()
            }
        }

    /**
     * Calls a client-streaming method, sends it every request of [requests], and returns its
     * response. If the server ends the call before [requests] is exhausted, the rest is dropped and
     * the server's outcome is returned or thrown.
     */
    suspend fun <Req, Res> clientStreaming(
        method: Method<Req, Res>,
        requests: Flow<Req>,
        options: CallOptions = CallOptions(),
    ): Res =
        coroutineScope {
            val call = openClientStreaming(method, options)
            val headers = if (options.onResponseHeaders == null) null else launch { call.reader.reportHeaders(awaited = false) }
            try {
                call.sendAll(requests)
                call.receive()
            } finally {
                headers?.cancel()
                call.close()
            }
        }

    /**
     * Calls a bidirectional-streaming method when the returned flow is collected: it sends every
     * request of [requests] while it emits the responses. Cancelling the collection cancels the
     * call.
     */
    fun <Req, Res> bidirectionalStreaming(
        method: Method<Req, Res>,
        requests: Flow<Req>,
        options: CallOptions = CallOptions(),
    ): Flow<Res> =
        flow {
            coroutineScope {
                val call = openBidirectionalStreaming(method, options)
                val sender = launch { call.sendAll(requests) }
                try {
                    while (true) emit((call.receiveTimed() ?: break).message)
                } finally {
                    sender.cancel()
                    call.close()
                }
            }
        }

    /**
     * Opens a server-streaming call and returns it, for reading its responses, headers, and final
     * status one at a time. The caller closes it. It does not wait for the server: a call that cannot
     * be made fails when it is read.
     */
    fun <Req, Res> openServerStreaming(
        method: Method<Req, Res>,
        request: Req,
        options: CallOptions = CallOptions(),
    ): ServerStreamingCall<Res> {
        val stream = transport.open(method, encoder(method)(request), options)
        return ServerStreamingCall(stream, ResponseReader(stream, method.response, options))
    }

    /** As [openServerStreaming] for a client-streaming call, for sending its requests one at a time. */
    fun <Req, Res> openClientStreaming(
        method: Method<Req, Res>,
        options: CallOptions = CallOptions(),
    ): ClientStreamingCall<Req, Res> {
        val stream = transport.open(method, null, options)
        return ClientStreamingCall(stream, RequestWriter(stream, encoder(method)), ResponseReader(stream, method.response, options))
    }

    /** As [openServerStreaming] for a bidirectional call, for sending and receiving one at a time. */
    fun <Req, Res> openBidirectionalStreaming(
        method: Method<Req, Res>,
        options: CallOptions = CallOptions(),
    ): BidirectionalStreamingCall<Req, Res> {
        val stream = transport.open(method, null, options)
        return BidirectionalStreamingCall(stream, RequestWriter(stream, encoder(method)), ResponseReader(stream, method.response, options))
    }

    /**
     * Encodes the requests of [method], each after the transport's [RpcTransport.messageValidator]
     * found it valid; it throws the error of one it rejects.
     */
    private fun <Req> encoder(method: Method<Req, *>): (Req) -> ByteArray {
        val encode = method.request.encode
        val validator = transport.messageValidator ?: return encode
        return { request ->
            if (request != null) validator.validate(request)
            encode(request)
        }
    }
}

private fun <T> decode(
    codec: MessageCodec<T>,
    body: ByteArray,
): T =
    try {
        codec.decode(body)
    } catch (error: TrevRpcException) {
        throw error
    } catch (error: Exception) {
        throw TrevRpcException(Status.internal("failed to decode response body"), error)
    }

/** Sends the requests of a call. */
internal class RequestWriter<Req>(
    private val stream: RpcStream,
    private val encode: (Req) -> ByteArray,
) {
    private val finished = AtomicBoolean()

    suspend fun send(
        request: Req,
        options: MessageOptions,
    ) {
        if (finished.get()) throw closed()
        if (stream.send(encode(request), options)) return
        if (finished.get()) throw closed()
        // The end of the call is usually known already, or about to be.
        val status = withTimeoutOrNull(EXPLANATION_TIMEOUT) { stream.status() }
        throw TrevRpcException(
            if (status == null || status.isOk) Status.cancelled("the call ended before the message was sent") else status,
        )
    }

    /** Sends the requests until the call takes no more, then half-closes it. */
    suspend fun sendAll(requests: Flow<Req>) {
        if (finished.get()) throw closed()
        try {
            requests.collect { if (!stream.send(encode(it))) throw CallEnded(this) }
        } catch (error: CallEnded) {
            if (error.writer !== this) throw error
        }
        closeSend()
    }

    fun closeSend() {
        if (finished.compareAndSet(false, true)) stream.closeSend()
    }

    private fun closed() = TrevRpcException(Status.cancelled("request stream is closed"))

    /** Stops collecting the requests for [writer], whose call has ended. */
    private class CallEnded(
        val writer: RequestWriter<*>,
    ) : CancellationException("the call ended") {
        override fun fillInStackTrace(): Throwable = this
    }

    private companion object {
        /** How long a failed send waits for the call to end, which says why. */
        val EXPLANATION_TIMEOUT = 5.seconds
    }
}

/**
 * Reads the responses of a call, and calls the callbacks of its options. Its outcome is recorded once,
 * and replayed by every later [receive].
 */
internal class ResponseReader<T>(
    private val stream: RpcStream,
    private val codec: MessageCodec<T>,
    private val options: CallOptions,
) {
    private class Outcome(
        /** The status the call ended with. */
        val status: Status,
        /** What reading it throws, or null for a clean end. */
        val error: Throwable?,
    )

    private val lock = Mutex()
    private val outcome = AtomicReference<Outcome?>()
    private val headersReported = AtomicBoolean(options.onResponseHeaders == null)

    val status: Status?
        get() = outcome.get()?.status

    suspend fun receive(): TimedMessage<T>? =
        lock.withLock {
            outcome.get()?.let { return replay(it) }
            try {
                if (!headersReported.get()) reportHeaders()
                val message = stream.receive()
                if (message != null) return TimedMessage(decode(codec, message.message), message.timing)
                val status = stream.status()
                options.onResponseMetadata?.invoke(status.metadata)
                replay(end(Outcome(status, null)))
            } catch (error: CancellationException) {
                throw error
            } catch (error: Throwable) {
                val status = (error as? TrevRpcException)?.status ?: Status.internal(error.message ?: error.toString())
                val ended = end(Outcome(status, error))
                // It may have been closed meanwhile, which is why reading it failed.
                throw ended.error ?: error
            }
        }

    /** Records how the call ended unless that is so already, and releases it. */
    private fun end(outcome: Outcome): Outcome {
        val ended = if (this.outcome.compareAndSet(null, outcome)) outcome else checkNotNull(this.outcome.get())
        stream.close()
        return ended
    }

    private fun replay(outcome: Outcome): Nothing? {
        outcome.error?.let { throw it }
        return null
    }

    suspend fun headers(): Metadata = stream.headers().also(::report)

    /**
     * Waits for the headers and passes them on, unless the call ends before they come. The application
     * waits for them too if they are [awaited].
     */
    suspend fun reportHeaders(awaited: Boolean = true) {
        val headers =
            try {
                if (awaited) stream.headers() else stream.reportedHeaders()
            } catch (_: TrevRpcException) {
                // Whoever reads the responses gets that error.
                return
            }
        report(headers)
    }

    private fun report(headers: Metadata) {
        if (headersReported.compareAndSet(false, true)) options.onResponseHeaders?.invoke(headers)
    }

    fun close() {
        val status = Status.cancelled("the call was closed before its final status")
        end(Outcome(status, TrevRpcException(status)))
    }
}

/** A server-streaming call. Every function may be called from any coroutine. The caller closes it. */
class ServerStreamingCall<T> internal constructor(
    private val stream: RpcStream,
    private val reader: ResponseReader<T>,
) {
    /**
     * How the call ended, whichever side ended it, or null until [receive] returned null or threw, or
     * the call was closed.
     */
    val terminalStatus: Status?
        get() = reader.status

    /** Trailing metadata from the terminal status; empty until there is one. */
    val responseMetadata: Metadata
        get() = reader.status?.metadata ?: Metadata.EMPTY

    /**
     * The response headers, which it waits for. They are empty when the server sent none, which is
     * known once the first message or the final status arrives. If the call ended before they did, it
     * throws what [receive] throws.
     */
    suspend fun headers(): Metadata = reader.headers()

    /**
     * Receives the next response message, or null at the end of the stream, which only a final
     * status OK from the server makes. A call that ends any other way throws, and keeps throwing the
     * same error from every later [receive]: a [TrevRpcException] with the call's status, or what a
     * callback of its options threw.
     *
     * Cancelling a [receive] that waits, as `withTimeout` does, leaves the call alone and loses no
     * message. A [close] from another coroutine fails it with [Code.CANCELLED].
     */
    suspend fun receive(): T? = reader.receive()?.message

    /**
     * [receive] that also returns when the message arrived, and how many bytes it took on the wire;
     * see [MessageTiming]. The timing is null unless the call was opened with
     * [CallOptions.messageTiming].
     */
    suspend fun receiveTimed(): TimedMessage<T>? = reader.receive()

    /**
     * Changes the call's priority, which the client tells the server when the call was opened with
     * [CallOptions.priorityUpdates].
     */
    fun setPriority(priority: Priority) = stream.setPriority(priority)

    /**
     * Closes the call and releases it. A call that has not received the final status ends as
     * [Code.CANCELLED]; one that has keeps its outcome. Repeated closes have no effect.
     */
    fun close() = reader.close()
}

/** A client-streaming call. Every function may be called from any coroutine. The caller closes it. */
class ClientStreamingCall<Req, Res> internal constructor(
    private val stream: RpcStream,
    private val writer: RequestWriter<Req>,
    internal val reader: ResponseReader<Res>,
) {
    private val received = AtomicBoolean()

    /** How the call ended; see [ServerStreamingCall.terminalStatus]. */
    val terminalStatus: Status?
        get() = reader.status

    /** Trailing metadata from the terminal status; empty until there is one. */
    val responseMetadata: Metadata
        get() = reader.status?.metadata ?: Metadata.EMPTY

    /**
     * Sends one request message, and returns once it is queued, which waits while the server does not
     * read. [options] are those of a message of a droppable or unreliable direction.
     *
     * It fails as soon as the server ends the call, even when nobody is receiving:
     *
     * - A status other than OK, or a failure such as a lost connection, is the [TrevRpcException] that
     *   [receive] throws too.
     * - An OK status that ends the call before the message was sent is a [TrevRpcException] with
     *   [Code.CANCELLED]; the response is still available from [receive].
     * - After [closeSend] or [close] it fails with [Code.CANCELLED].
     * - A request that is too large, or that the transport's [RpcTransport.messageValidator] rejects,
     *   is not sent: [send] throws the error, and the call goes on.
     *
     * Cancelling a [send] that waits does not take the message back.
     */
    suspend fun send(
        request: Req,
        options: MessageOptions = MessageOptions.NONE,
    ) = writer.send(request, options)

    /**
     * Sends every request of [requests], then half-closes the request side. If the server ends the
     * call first the remaining requests are dropped and nothing is thrown; [receive] reports the
     * outcome. A rejected request is thrown, which leaves the request side open.
     */
    suspend fun sendAll(requests: Flow<Req>) = writer.sendAll(requests)

    /** Half-closes the request side. Does nothing if the call already ended. */
    fun closeSend() = writer.closeSend()

    /** See [BidirectionalStreamingCall.supersedeRequests]. */
    fun supersedeRequests(vararg filters: SupersedeFilter) = stream.supersede(filters.asList())

    /** Changes the call's priority; see [ServerStreamingCall.setPriority]. */
    fun setPriority(priority: Priority) = stream.setPriority(priority)

    /** Response header metadata; see [ServerStreamingCall.headers]. */
    suspend fun headers(): Metadata = reader.headers()

    /** Half-closes the request side and returns the response, once. */
    suspend fun receive(): Res {
        if (!received.compareAndSet(false, true)) {
            throw TrevRpcException(Status.failedPrecondition("client-streaming response was already received"))
        }
        closeSend()
        val response = reader.receive() ?: throw TrevRpcException(Status.internal("response stream ended without a response message"))
        reader.receive()
        return response.message
    }

    /** Closes the call; see [ServerStreamingCall.close]. */
    fun close() = reader.close()
}

/** A bidirectional call. Every function may be called from any coroutine. The caller closes it. */
class BidirectionalStreamingCall<Req, Res> internal constructor(
    private val stream: RpcStream,
    private val writer: RequestWriter<Req>,
    private val reader: ResponseReader<Res>,
) {
    /** How the call ended; see [ServerStreamingCall.terminalStatus]. */
    val terminalStatus: Status?
        get() = reader.status

    /** Trailing metadata from the terminal status; empty until there is one. */
    val responseMetadata: Metadata
        get() = reader.status?.metadata ?: Metadata.EMPTY

    /** Response header metadata; see [ServerStreamingCall.headers]. */
    suspend fun headers(): Metadata = reader.headers()

    /** Sends one request message; see [ClientStreamingCall.send]. */
    suspend fun send(
        request: Req,
        options: MessageOptions = MessageOptions.NONE,
    ) = writer.send(request, options)

    /** Sends every request of [requests], then half-closes; see [ClientStreamingCall.sendAll]. */
    suspend fun sendAll(requests: Flow<Req>) = writer.sendAll(requests)

    /** Half-closes the request side. Does nothing if the call already ended. */
    fun closeSend() = writer.closeSend()

    /**
     * Abandons the requests of a [Delivery.DROPPABLE] or [Delivery.UNRELIABLE] direction that were not
     * fully sent: those that any of [filters] selects, or all without any. The server never sees them.
     * Requests on the call's stream are not affected.
     */
    fun supersedeRequests(vararg filters: SupersedeFilter) = stream.supersede(filters.asList())

    /** Changes the call's priority; see [ServerStreamingCall.setPriority]. */
    fun setPriority(priority: Priority) = stream.setPriority(priority)

    /** Receives the next response message, or null at the end of the stream; see [ServerStreamingCall.receive]. */
    suspend fun receive(): Res? = reader.receive()?.message

    /** [receive] that also returns when the message arrived; see [ServerStreamingCall.receiveTimed]. */
    suspend fun receiveTimed(): TimedMessage<Res>? = reader.receive()

    /** Closes the call; see [ServerStreamingCall.close]. */
    fun close() = reader.close()
}
