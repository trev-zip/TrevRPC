package zip.trev.trevrpc.interop

import android.net.ConnectivityManager
import android.net.Network
import android.net.NetworkCapabilities
import android.os.Bundle
import android.os.ParcelFileDescriptor
import android.os.SystemClock
import android.util.Base64
import androidx.test.platform.app.InstrumentationRegistry
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.consumeAsFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.junit.Test
import trevrpc.interop.v1.EchoClient
import trevrpc.interop.v1.Interop.EchoRequest
import zip.trev.trevrpc.RpcChannel
import zip.trev.trevrpc.RpcChannelOptions
import zip.trev.trevrpc.ServerVerifier
import zip.trev.trevrpc.TransportPolicy
import zip.trev.trevrpc.followNetwork
import java.net.DatagramPacket
import java.net.DatagramSocket
import java.net.InetSocketAddress
import java.security.cert.CertificateFactory
import java.security.cert.X509Certificate
import java.util.Collections

/**
 * Sends a message every 20 ms on a stream of a channel that connected over Wi-Fi, while Wi-Fi goes
 * away and comes back, and reports how long each kept the echoes from arriving and how many streams
 * it broke. Starting on mobile data would show nothing: Android keeps it up for a while next to
 * Wi-Fi, so connections on it go on.
 * Runs alone, with `-e class`, `host`, `port`, `transport` (`quic` or `qmux`), `follow` (`off` keeps
 * the channel from being told of the networks), `multipath` (`on` keeps a backup path over mobile
 * data), `cut` and `certificate` (the server's, in base64, unless Android trusts it), on an emulator or
 * a phone. With `cut` as `silent`, which needs root, Wi-Fi stays up and loses every packet, so that
 * Android notices only much later. As `relay`, for a phone without root, the test asks a relay in front
 * of the server to do that, with datagrams of `cut` and `restore` over Wi-Fi to the UDP port `control`.
 *
 * With `close` as `lost`, it instead closes the channel while Wi-Fi is lost, under a running stream, and
 * reports when, in milliseconds since 1970. The server's log says when it learned of that: at once, or
 * only from its idle timeout.
 */
class NetworkSwitchTest {
    @Test
    fun switchNetworks() {
        val arguments = InstrumentationRegistry.getArguments()
        val origin = "https://${arguments.getString("host")}:${arguments.getString("port")}"
        val transport = checkNotNull(arguments.getString("transport"))
        shell("svc wifi enable")
        val networks = Collections.synchronizedList(mutableListOf<String>())
        val connectivity =
            InstrumentationRegistry.getInstrumentation().targetContext.getSystemService(ConnectivityManager::class.java)
        val deadline = SystemClock.elapsedRealtime() + 60_000

        fun onWifi() =
            connectivity.getNetworkCapabilities(connectivity.activeNetwork)?.hasTransport(NetworkCapabilities.TRANSPORT_WIFI) == true
        while (!onWifi()) {
            check(SystemClock.elapsedRealtime() < deadline) { "Wi-Fi did not become the default network" }
            SystemClock.sleep(200)
        }
        SystemClock.sleep(2_000)
        val began = SystemClock.elapsedRealtime()
        val callback =
            object : ConnectivityManager.NetworkCallback() {
                override fun onAvailable(network: Network) {
                    networks += "$network at ${SystemClock.elapsedRealtime() - began} ms"
                }
            }
        connectivity.registerDefaultNetworkCallback(callback)
        val policy = if (transport == "qmux") TransportPolicy.QMUX else TransportPolicy.QUIC
        val multipath = arguments.getString("multipath") == "on"
        val channel =
            RpcChannel(
                origin,
                RpcChannelOptions(transport = policy, multipath = multipath).let { options ->
                    val certificate = arguments.getString("certificate") ?: return@let options
                    options.copy(serverName = "localhost", verifier = ServerVerifier.trusting(certificateOf(certificate)))
                },
            )
        val context = InstrumentationRegistry.getInstrumentation().targetContext
        if (arguments.getString("follow") != "off") channel.followNetwork(context)
        val (lose, restore) =
            when (arguments.getString("cut")) {
                "silent" -> {
                    listOf("I", "D").map { action -> { shell("su 0 iptables -$action OUTPUT -o wlan0 -j DROP") } }
                }

                "relay" -> {
                    val relay = InetSocketAddress(arguments.getString("host"), checkNotNull(arguments.getString("control")).toInt())
                    listOf("cut", "restore").map { command -> { tell(relay, command) } }
                }

                else -> {
                    listOf("disable", "enable").map { state -> { shell("svc wifi $state") } }
                }
            }
        val arrivals = Collections.synchronizedList(mutableListOf<Long>())
        val failures = Collections.synchronizedList(mutableListOf<String>())
        val marks = mutableListOf<Pair<String, Long>>()
        if (arguments.getString("close") == "lost") {
            try {
                report("$transport; ${closeWhileLost(channel, lose, arrivals, failures)}; default networks $networks")
            } finally {
                runCatching(restore)
                connectivity.unregisterNetworkCallback(callback)
            }
            return
        }
        try {
            runBlocking(Dispatchers.Default) {
                val calls = launch { keepCalling(EchoClient(channel), arrivals, failures) }
                val steps = listOf<Pair<String, (() -> Unit)?>>("start" to null, "Wi-Fi lost" to lose, "Wi-Fi back" to restore)
                for ((name, command) in steps) {
                    marks += name to SystemClock.elapsedRealtime()
                    command?.invoke()
                    delay(if (command == null) 3_000 else 15_000)
                }
                calls.cancel()
            }
        } finally {
            // Whether or not it got that far.
            runCatching(restore)
            runBlocking { channel.close() }
            connectivity.unregisterNetworkCallback(callback)
        }
        val end = SystemClock.elapsedRealtime()
        val times = arrivals.toList()
        val gaps =
            marks.mapIndexed { index, (name, from) ->
                val to = marks.getOrNull(index + 1)?.second ?: (end - 1_000)
                val seen = listOf(from) + times.filter { it in from..to } + to
                "$name: longest gap ${seen.zipWithNext { a, b -> b - a }.max()} ms"
            }
        report(
            (listOf(transport) + gaps + "${times.size} echoes" + "failures $failures" + "default networks $networks").joinToString("; "),
        )
    }

    private fun report(result: String) =
        InstrumentationRegistry.getInstrumentation().sendStatus(2, Bundle().apply { putString("trevrpc-bench", result) })

    private fun closeWhileLost(
        channel: RpcChannel,
        lose: () -> Unit,
        arrivals: MutableList<Long>,
        failures: MutableList<String>,
    ): String =
        runBlocking(Dispatchers.Default) {
            val calls = launch { keepCalling(EchoClient(channel), arrivals, failures) }
            delay(3_000)
            lose()
            delay(3_000)
            val silence = SystemClock.elapsedRealtime() - (arrivals.lastOrNull() ?: 0)
            val closed = System.currentTimeMillis()
            val began = SystemClock.elapsedRealtime()
            channel.close()
            val took = SystemClock.elapsedRealtime() - began
            calls.cancel()
            // Until the connection has stopped sending, so that Wi-Fi tells the server nothing.
            delay(5_000)
            "last echo $silence ms before; closed at $closed; close took $took ms"
        }

    private suspend fun keepCalling(
        echo: EchoClient,
        arrivals: MutableList<Long>,
        failures: MutableList<String>,
    ) {
        while (true) {
            try {
                coroutineScope {
                    val requests = Channel<EchoRequest>(Channel.UNLIMITED)
                    val sender =
                        launch {
                            while (true) {
                                requests.send(EchoRequest.newBuilder().setMessage("x".repeat(64)).build())
                                delay(20)
                            }
                        }
                    try {
                        echo.bidi(requests.consumeAsFlow()).collect { arrivals += SystemClock.elapsedRealtime() }
                    } finally {
                        sender.cancel()
                    }
                }
            } catch (error: CancellationException) {
                throw error
            } catch (error: Exception) {
                failures += error.message.orEmpty().take(120)
            }
            delay(50)
        }
    }

    private fun certificateOf(base64: String) =
        CertificateFactory
            .getInstance("X.509")
            .generateCertificate(Base64.decode(base64, Base64.DEFAULT).inputStream()) as X509Certificate

    /** Sent more than once, as one may be lost. */
    private fun tell(
        relay: InetSocketAddress,
        command: String,
    ) = DatagramSocket().use { socket ->
        val bytes = command.encodeToByteArray()
        repeat(3) { socket.send(DatagramPacket(bytes, bytes.size, relay)) }
    }

    private fun shell(command: String) {
        val output = InstrumentationRegistry.getInstrumentation().uiAutomation.executeShellCommand(command)
        ParcelFileDescriptor.AutoCloseInputStream(output).use { stream -> while (stream.read() >= 0) continue }
    }
}
