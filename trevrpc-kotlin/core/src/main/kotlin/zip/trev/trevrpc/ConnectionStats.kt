package zip.trev.trevrpc

import kotlin.time.Duration

/** What a channel's connection runs over. */
enum class Transport(
    /** The name that the other runtimes and the interop scenarios use. */
    val transportName: String,
) {
    /** Native QUIC. */
    QUIC("quic"),

    /** QMux over TLS, on TCP, for networks that block UDP. */
    QMUX("qmux"),
}

/**
 * A snapshot of what the transport knows about a channel's connection, as the client sees it: its
 * round-trip time, congestion window and loss. Every TrevRPC runtime reports the same fields (see
 * the wiki's Connection Stats section), and each one is null when the transport does not know it.
 *
 * Over QUIC they come from the QUIC connection, which has no latest sample or variation of the
 * round-trip time. Over QMux they come from the kernel, which has all but the latest sample. A channel
 * that spreads its calls over several QUIC connections reports its first.
 */
class ConnectionStats(
    /** The transport of the connection, the same as [RpcChannel.transport]. */
    val transport: Transport,
    /** The smoothed round-trip time (RFC 9002, Section 5.3). */
    val smoothedRtt: Duration? = null,
    /** The smallest round-trip time seen on the connection's path. */
    val minRtt: Duration? = null,
    /** The most recent round-trip time sample. */
    val latestRtt: Duration? = null,
    /** The variation of the round-trip time samples (rttvar). */
    val rttVariation: Duration? = null,
    /** The client's congestion window toward the server, in bytes. */
    val congestionWindow: Long? = null,
    /** The bytes the client sent on the connection, retransmissions included. */
    val bytesSent: Long? = null,
    /** The packets the client sent on the connection, lost ones included. */
    val packetsSent: Long? = null,
    /** The bytes sent that were declared lost. */
    val bytesLost: Long? = null,
    /** The packets sent that were declared lost. */
    val packetsLost: Long? = null,
) {
    override fun toString(): String =
        listOf(
            "transport" to transport,
            "smoothedRtt" to smoothedRtt,
            "minRtt" to minRtt,
            "latestRtt" to latestRtt,
            "rttVariation" to rttVariation,
            "congestionWindow" to congestionWindow,
            "bytesSent" to bytesSent,
            "packetsSent" to packetsSent,
            "bytesLost" to bytesLost,
            "packetsLost" to packetsLost,
        ).filter { it.second != null }
            .joinToString(", ", "ConnectionStats(", ")") { "${it.first}=${it.second}" }
}
