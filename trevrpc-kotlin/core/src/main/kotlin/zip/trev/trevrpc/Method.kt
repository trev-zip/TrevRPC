package zip.trev.trevrpc

/** How many messages a method takes and returns. */
enum class RpcKind(
    val value: Int,
) {
    UNARY(0),
    CLIENT_STREAMING(1),
    SERVER_STREAMING(2),
    BIDIRECTIONAL_STREAMING(3),
}

/**
 * How the messages of a streamed direction travel, from a method's `request_delivery` and
 * `response_delivery` options.
 *
 * Only native QUIC has datagrams and streams for single messages. Over QMux, and until the server
 * accepts message streams, the messages of every direction go on the call's stream, as those of a
 * [RELIABLE] one do.
 */
enum class Delivery(
    internal val value: Int,
) {
    /** In order, on the call's stream. */
    RELIABLE(0),

    /** Each on a stream of its own, in any order, which the sender may abandon. */
    DROPPABLE(1),

    /** In datagrams where they fit, which may be lost, and otherwise as [DROPPABLE] ones. */
    UNRELIABLE(2),
}

/**
 * How a call ranks against the other calls on its connection, with the meaning of RFC 9218's
 * urgency and incremental parameters: [urgency] runs from 0, most urgent, to 7, least urgent
 * (larger values count as 7, as in every TrevRPC runtime), and an [incremental] call shares bandwidth
 * with the other incremental calls of its urgency, while one that is not goes ahead of them, one call
 * at a time. A call without a priority ranks as urgency 3, incremental. Priority is advisory: the
 * client and the server order the data they have queued by it.
 */
data class Priority(
    val urgency: Int = 3,
    val incremental: Boolean = false,
) {
    init {
        require(urgency >= 0) { "urgency $urgency is negative" }
    }

    /** As the native library takes it: the urgency, with 8 added when it is incremental. */
    internal val rank: Int
        get() = minOf(urgency, MAX_URGENCY) or if (incremental) 8 else 0

    companion object {
        /** The least urgent urgency. */
        const val MAX_URGENCY = 7
    }
}

/**
 * The directions of a method whose messages may be compressed without a dictionary where none
 * applies to their type. Generated clients pass it for methods whose schema sets
 * `COMPRESSION_MESSAGE` or `COMPRESSION_STREAM`, leaving out directions whose message type has a field
 * marked `debug_redact`.
 */
data class CompressMessages(
    val requests: Boolean = false,
    val responses: Boolean = false,
) {
    companion object {
        val NONE = CompressMessages()
        val REQUESTS = CompressMessages(requests = true)
        val RESPONSES = CompressMessages(responses = true)
        val BOTH = CompressMessages(requests = true, responses = true)
    }
}

/**
 * The streamed directions of a method whose messages may be compressed against the call's earlier
 * ones, with stream compression and field compression. Generated clients pass it for methods whose
 * schema sets `COMPRESSION_STREAM`, leaving out directions that do not stream, that the schema marks
 * unreliable, or whose message type has a field marked `debug_redact`.
 */
data class CompressStream(
    val requests: Boolean = false,
    val responses: Boolean = false,
) {
    companion object {
        val NONE = CompressStream()
        val REQUESTS = CompressStream(requests = true)
        val RESPONSES = CompressStream(responses = true)
        val BOTH = CompressStream(requests = true, responses = true)
    }
}

/**
 * Encodes and decodes the messages of one type. [messageType] is the full protobuf name of the
 * type, such as `example.v1.Position`, which picks its [Dictionary]; generated codecs set it, and
 * messages of a codec without one are never compressed with a dictionary.
 *
 * [encode] returns an array that nobody changes afterwards, and [decode] gets one that nobody else
 * holds.
 */
class MessageCodec<T>(
    val encode: (T) -> ByteArray,
    val decode: (ByteArray) -> T,
    val messageType: String? = null,
) {
    companion object {
        val BYTE_ARRAY: MessageCodec<ByteArray> = MessageCodec({ it }, { it })
    }
}

/**
 * A method of a service, which generated clients make one of for each: its [path], such as
 * `/example.v1.Greeter/SayHello`, its [kind], how to encode its messages, and its `(trevrpc.method)`
 * options.
 *
 * [priority] is the priority of its calls unless their [CallOptions.priority] is set. [earlyData]
 * lets its unary and server-streaming calls go as 0-RTT early data on a channel with
 * [RpcChannelOptions.earlyData], which anyone on the path can replay.
 */
class Method<Req, Res>(
    val path: String,
    val kind: RpcKind,
    val request: MessageCodec<Req>,
    val response: MessageCodec<Res>,
    val requestDelivery: Delivery = Delivery.RELIABLE,
    val responseDelivery: Delivery = Delivery.RELIABLE,
    val compressMessages: CompressMessages = CompressMessages.NONE,
    val compressStream: CompressStream = CompressStream.NONE,
    val priority: Priority? = null,
    val earlyData: Boolean = false,
) {
    /** The method in the native library, which is loaded when a channel first calls it. */
    internal val handle: Long by lazy {
        fun bit(
            set: Boolean,
            index: Int,
        ) = if (set) 1 shl index else 0
        NativeMethod(
            path,
            kind.value,
            request.messageType.orEmpty(),
            response.messageType.orEmpty(),
            requestDelivery.value or
                (responseDelivery.value shl 2) or
                bit(compressMessages.requests, 4) or
                bit(compressMessages.responses, 5) or
                bit(compressStream.requests, 6) or
                bit(compressStream.responses, 7) or
                bit(earlyData, 8),
        ).handle()
    }

    override fun toString(): String = "Method($path)"
}
