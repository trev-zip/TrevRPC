package zip.trev.trevrpc

/**
 * When a received response message arrived, and how many bytes it took on the wire. A call opts in
 * with [CallOptions.messageTiming], and [ServerStreamingCall.receiveTimed] and
 * [BidirectionalStreamingCall.receiveTimed] return it with each message.
 *
 * The times are [System.nanoTime] values, taken when the client read the bytes from the network. Only
 * their differences, and differences to other [System.nanoTime] values of this process, mean anything.
 *
 * The client reads up to 128 messages, or a mebibyte, ahead of the caller, so the times say when the
 * bytes arrived rather than when the caller asked for the message, until a caller that falls behind
 * fills that: from then on reading waits for the caller, and a rate estimated from the times comes out
 * too high.
 *
 * To estimate how fast the network delivers, divide [laterBytes] by the time from [firstByteAt] to
 * [lastByteAt]: the bytes of the first read may have waited in a buffer, so they say nothing about how
 * long they took to arrive. A message that arrived in one read has no later bytes, and gives no
 * estimate.
 */
data class MessageTiming(
    /** When the first byte of the message was read, in [System.nanoTime] nanoseconds. */
    val firstByteAt: Long,
    /** When the last byte of the message was read, in [System.nanoTime] nanoseconds. */
    val lastByteAt: Long,
    /** The size of the message as it arrived, its frame's header included, and compressed if it was. */
    val wireSize: Int,
    /** How many of the [wireSize] bytes arrived after the read that brought the first byte. */
    val laterBytes: Int,
)

/** A response message with its [timing], null when the call did not opt in with [CallOptions.messageTiming]. */
class TimedMessage<out T>(
    val message: T,
    val timing: MessageTiming?,
) {
    operator fun component1(): T = message

    operator fun component2(): MessageTiming? = timing

    override fun toString(): String = "TimedMessage($message, $timing)"
}
