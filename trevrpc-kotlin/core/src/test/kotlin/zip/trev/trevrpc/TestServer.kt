package zip.trev.trevrpc

import com.google.protobuf.StringValue
import kotlinx.coroutines.delay
import org.junit.jupiter.api.Assumptions.assumeTrue
import java.io.BufferedReader
import java.io.File
import java.net.DatagramPacket
import java.net.DatagramSocket
import java.net.InetAddress
import java.net.SocketAddress
import java.net.SocketException
import java.nio.ByteBuffer
import java.security.cert.CertificateFactory
import java.security.cert.X509Certificate
import kotlin.concurrent.thread

/** The methods of the test server, which its source, trevrpc-pyo3's `src/bin/test_server.rs`, documents. */
internal object Echo {
    private val text =
        MessageCodec(
            encode = { value: String -> StringValue.of(value).toByteArray() },
            decode = { StringValue.parseFrom(it).value },
            messageType = "google.protobuf.StringValue",
        )
    private val bidi = RpcKind.BIDIRECTIONAL_STREAMING

    val unary = method("Unary")
    val missing = method("Missing")
    val undecodable = method("Undecodable")
    val early = Method("/test.Echo/Early", RpcKind.UNARY, text, text, earlyData = true)
    val serverStream = method("ServerStream", RpcKind.SERVER_STREAMING)
    val clientStream = method("ClientStream", RpcKind.CLIENT_STREAMING)
    val bidirectional = method("Bidi", bidi)
    val prioritized = method("Prioritized", RpcKind.SERVER_STREAMING)
    val droppable =
        Method("/test.Echo/Droppable", bidi, text, text, Delivery.DROPPABLE, Delivery.DROPPABLE)
    val unreliable =
        Method("/test.Echo/Unreliable", bidi, text, text, Delivery.UNRELIABLE, Delivery.UNRELIABLE)
    val compressed =
        Method("/test.Echo/Compressed", bidi, text, text, compressStream = CompressStream.BOTH, compressMessages = CompressMessages.BOTH)

    private fun method(
        name: String,
        kind: RpcKind = RpcKind.UNARY,
    ) = Method("/test.Echo/$name", kind, text, text)
}

internal fun readCertificate(file: File) =
    file.inputStream().use { CertificateFactory.getInstance("X.509").generateCertificate(it) as X509Certificate }

/** The server that the tests of [RpcChannel] call. */
internal class TestServer : AutoCloseable {
    private val directory =
        kotlin.io.path
            .createTempDirectory("trevrpc")
            .toFile()
    private val process: Process
    private val output: BufferedReader
    val certificateFile = File(directory, "certificate")
    val certificate: X509Certificate
    val quicPort: Int
    val tcpPort: Int

    init {
        val command = System.getenv("TREVRPC_TEST_SERVER")
        assumeTrue(command != null && System.getProperty("zip.trev.trevrpc.library") != null) {
            "set TREVRPC_JNI_LIBRARY and TREVRPC_TEST_SERVER (see README.md)"
        }
        process = ProcessBuilder(command, certificateFile.path).redirectError(ProcessBuilder.Redirect.INHERIT).start()
        output = process.inputStream.bufferedReader()
        val ports = checkNotNull(output.readLine()) { "the test server did not start" }

        fun port(name: String) = checkNotNull(Regex("\"$name\": ?(\\d+)").find(ports)) { ports }.groupValues[1].toInt()
        quicPort = port("quic")
        tcpPort = port("tcp")
        certificate = readCertificate(certificateFile)
    }

    fun options(transport: TransportPolicy = TransportPolicy.QUIC) =
        RpcChannelOptions(
            transport = transport,
            serverName = "localhost",
            tcpAddress = "127.0.0.1:$tcpPort",
            verifier = ServerVerifier.trusting(certificate),
        )

    fun channel(options: RpcChannelOptions = options()) = RpcChannel("https://127.0.0.1:$quicPort", options)

    /** Runs a command that the server's source documents. */
    @Synchronized
    fun run(command: String): String {
        process.outputStream.write("$command\n".encodeToByteArray())
        process.outputStream.flush()
        return checkNotNull(output.readLine()) { "the test server ended" }
    }

    /** Waits until the server got a call of [method] since it was last asked. */
    suspend fun awaitCall(method: String) {
        while (method !in run("stats").substringBefore("cancelled")) delay(5)
    }

    override fun close() {
        process.outputStream.close()
        if (!process.waitFor(10, java.util.concurrent.TimeUnit.SECONDS)) process.destroyForcibly()
        directory.deleteRecursively()
    }
}

/**
 * A UDP relay to [server] for one connection that sends early data. It holds the server's datagrams
 * until the client sent a 0-RTT packet, and what the client sends after it heard from the server until
 * [release], so that the handshake cannot complete before.
 */
internal class EarlyDataRelay(
    private val server: Int,
) : AutoCloseable {
    private val loopback = InetAddress.getLoopbackAddress()
    private val front = DatagramSocket(0, loopback)
    private val back = DatagramSocket(0, loopback)
    private val fromClient = mutableListOf<ByteArray>()
    private val fromServer = mutableListOf<ByteArray>()
    private var client: SocketAddress? = null
    private var sentEarly = false
    private var answered = false
    private var released = false
    val port: Int
        get() = front.localPort

    init {
        relay(front) { packet ->
            client = packet.socketAddress
            if (hasEarlyData(ByteBuffer.wrap(packet.data, 0, packet.length))) sentEarly = true
            fromClient += packet.data.copyOf(packet.length)
        }
        relay(back) { packet -> fromServer += packet.data.copyOf(packet.length) }
    }

    /** Whether [datagram] is a 0-RTT packet, or has one after its Initial packet. */
    private fun hasEarlyData(datagram: ByteBuffer): Boolean {
        fun skip(bytes: Int) = datagram.position(datagram.position() + bytes)

        /** Reads a QUIC variable-length integer. */
        fun length(): Int {
            val first = datagram.get().toInt() and 0xff
            var value = first and 0x3f
            repeat((1 shl (first shr 6)) - 1) { value = (value shl 8) or (datagram.get().toInt() and 0xff) }
            return value
        }
        while (datagram.remaining() > 0) {
            val type = datagram.get().toInt() and 0xB0
            if (type == 0x90) return true
            if (type != 0x80) return false
            // The version, the connection IDs, the token, and the rest of the packet.
            skip(4)
            repeat(2) { skip(datagram.get().toInt()) }
            skip(length())
            skip(length())
        }
        return false
    }

    private fun relay(
        socket: DatagramSocket,
        received: (DatagramPacket) -> Unit,
    ) = thread(isDaemon = true) {
        try {
            while (true) {
                val packet = DatagramPacket(ByteArray(65536), 65536)
                socket.receive(packet)
                synchronized(this) {
                    received(packet)
                    forward()
                }
            }
        } catch (_: SocketException) {
            // Closed.
        }
    }

    private fun forward() {
        if (released || !answered) {
            fromClient.forEach { back.send(DatagramPacket(it, it.size, loopback, server)) }
            fromClient.clear()
        }
        if (sentEarly && fromServer.isNotEmpty()) {
            answered = true
            fromServer.forEach { front.send(DatagramPacket(it, it.size, client)) }
            fromServer.clear()
        }
    }

    @Synchronized
    fun release() {
        released = true
        forward()
    }

    override fun close() {
        front.close()
        back.close()
    }
}
