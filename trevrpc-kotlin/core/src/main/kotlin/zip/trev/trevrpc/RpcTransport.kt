package zip.trev.trevrpc

/**
 * What a [Client], and so a generated client, makes its calls on: an [RpcChannel], or in a test
 * something that answers them itself. It carries encoded messages, which [Client] encodes, validates
 * and decodes.
 */
interface RpcTransport {
    /**
     * Checks every request message of the calls on this transport before [Client] encodes it, or
     * null for none; see [RequestValidator].
     */
    val messageValidator: MessageValidator?
        get() = null

    /** Calls a unary method. Throws a [TrevRpcException] with the status of a call that fails. */
    suspend fun unary(
        method: Method<*, *>,
        request: ByteArray,
        options: CallOptions,
    ): UnaryResponse

    /**
     * Opens a streaming call, without waiting for the server. [request] is the one of a
     * server-streaming call. The limits and the deadline of [options] are the transport's to enforce,
     * and their callbacks are [Client]'s to call.
     */
    fun open(
        method: Method<*, *>,
        request: ByteArray?,
        options: CallOptions,
    ): RpcStream
}

/** The response of a unary call that succeeded, whose [body] nobody else holds. */
class UnaryResponse(
    val body: ByteArray,
    val headers: Metadata = Metadata.EMPTY,
    val trailers: Metadata = Metadata.EMPTY,
)

/** A streaming call of an [RpcTransport]. All of it may be used from several coroutines at once. */
interface RpcStream {
    /**
     * Sends a message, and returns once the transport has queued it. Returns false when the call takes
     * no more messages, since it ended or [closeSend] was called: [status] tells how it ended. Throws
     * a [TrevRpcException] for a message that cannot be sent while the call goes on, such as one that
     * is too large.
     */
    suspend fun send(
        message: ByteArray,
        options: MessageOptions = MessageOptions.NONE,
    ): Boolean

    /** Ends the requests after those that were sent. */
    fun closeSend()

    /** Waits for the response headers. Throws the status of a call that ended before they came. */
    suspend fun headers(): Metadata

    /**
     * As [headers], to hand them to [CallOptions.onResponseHeaders] while the application does something
     * else: [CallOptions.streamIdleTimeout] does not count this wait.
     */
    suspend fun reportedHeaders(): Metadata = headers()

    /**
     * Waits for the next response, whose bytes nobody else holds, or returns null once the call ended
     * with OK. Throws the status of one that ended otherwise. Cancelling it loses no message.
     */
    suspend fun receive(): TimedMessage<ByteArray>?

    /** Waits until the call has ended, and returns how, which does not wait for [receive]. */
    suspend fun status(): Status

    /** See [BidirectionalStreamingCall.supersedeRequests]. */
    fun supersede(filters: List<SupersedeFilter>)

    /** See [BidirectionalStreamingCall.setPriority]. */
    fun setPriority(priority: Priority)

    /** Releases the call, and cancels it unless it ended. */
    fun close()
}
