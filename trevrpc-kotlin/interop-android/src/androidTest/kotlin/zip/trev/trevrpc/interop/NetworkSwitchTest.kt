package zip.trev.trevrpc.interop

import android.net.ConnectivityManager
import android.net.Network
import android.net.NetworkCapabilities
import android.os.Bundle
import android.os.ParcelFileDescriptor
import android.os.SystemClock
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
import zip.trev.trevrpc.TransportPolicy
import zip.trev.trevrpc.followNetwork
import java.util.Collections

/**
 * Sends a message every 20 ms on a stream of a channel that connected over Wi-Fi, while Wi-Fi goes
 * away and comes back, and reports how long each kept the echoes from arriving and how many streams
 * it broke. Starting on mobile data would show nothing: Android keeps it up for a while next to
 * Wi-Fi, so connections on it go on.
 * Runs alone, with `-e class`, `host`, `port`, `transport` (`quic` or `qmux`) and `follow` (`off` keeps
 * the channel from being told of the networks), on an emulator or a phone.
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
        val channel = RpcChannel(origin, RpcChannelOptions(transport = policy))
        val context = InstrumentationRegistry.getInstrumentation().targetContext
        if (arguments.getString("follow") != "off") channel.followNetwork(context)
        val arrivals = Collections.synchronizedList(mutableListOf<Long>())
        val failures = Collections.synchronizedList(mutableListOf<String>())
        val marks = mutableListOf<Pair<String, Long>>()
        try {
            runBlocking(Dispatchers.Default) {
                val calls = launch { keepCalling(EchoClient(channel), arrivals, failures) }
                for ((name, command) in listOf("start" to null, "Wi-Fi lost" to "svc wifi disable", "Wi-Fi back" to "svc wifi enable")) {
                    marks += name to SystemClock.elapsedRealtime()
                    command?.let(::shell)
                    delay(if (command == null) 3_000 else 15_000)
                }
                calls.cancel()
            }
        } finally {
            shell("svc wifi disable")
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
        val report =
            (listOf(transport) + gaps + "${times.size} echoes" + "failures $failures" + "default networks $networks").joinToString("; ")
        InstrumentationRegistry.getInstrumentation().sendStatus(2, Bundle().apply { putString("trevrpc-bench", report) })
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

    private fun shell(command: String) {
        val output = InstrumentationRegistry.getInstrumentation().uiAutomation.executeShellCommand(command)
        ParcelFileDescriptor.AutoCloseInputStream(output).use { stream -> while (stream.read() >= 0) continue }
    }
}
