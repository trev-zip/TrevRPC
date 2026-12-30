package zip.trev.trevrpc

import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

/** Calls through the native library to a server of `trevrpc-rust`. */
class RpcChannelTest {
    companion object {
        private lateinit var server: TestServer

        @BeforeAll
        @JvmStatic
        fun start() {
            server = TestServer()
        }

        @AfterAll
        @JvmStatic
        fun stop() {
            if (::server.isInitialized) server.close()
        }
    }

    /** Runs [test] with a client of a new channel, against a deadline that ends a test that hangs. */
    private fun test(
        options: RpcChannelOptions = server.options(),
        timeout: Duration = 30.seconds,
        test: suspend (Client, RpcChannel) -> Unit,
    ) = runBlocking {
        val channel = server.channel(options)
        try {
            withTimeout(timeout) { test(Client(channel), channel) }
        } finally {
            channel.close()
        }
    }

    private suspend fun failure(call: suspend () -> Unit): Status =
        try {
            call()
            throw AssertionError("the call succeeded")
        } catch (error: TrevRpcException) {
            error.status
        }

    private fun metadata(vararg keys: String) = CallOptions(metadata = Metadata.from(keys.associateWith { "1".encodeToByteArray() }))

    @ParameterizedTest
    @EnumSource(TransportPolicy::class)
    fun `every kind of call works over every transport`(transport: TransportPolicy) =
        test(server.options(transport)) { client, channel ->
            assertNull(channel.transport)
            assertNull(channel.connectionStats())
            assertEquals("a", client.unary(Echo.unary, "a"))
            assertEquals(listOf("0", "1", "2"), client.serverStreaming(Echo.serverStream, "3").toList())
            assertEquals("abc", client.clientStreaming(Echo.clientStream, flowOf("a", "b", "c")))
            assertEquals(listOf("a", "b"), client.bidirectionalStreaming(Echo.bidirectional, flowOf("a", "b")).toList())

            val expected = if (transport == TransportPolicy.QMUX) Transport.QMUX else Transport.QUIC
            assertEquals(expected, channel.transport)
            val stats = checkNotNull(channel.connectionStats())
            assertEquals(expected, stats.transport)
            assertTrue(checkNotNull(stats.smoothedRtt).isPositive(), "$stats")
        }

    @Test
    fun `calls work with either congestion controller`() {
        for (control in CongestionControl.entries) {
            test(server.options().copy(congestionControl = control)) { client, _ ->
                val requests = List(50) { "x".repeat(20_000) }
                assertEquals(requests, client.bidirectionalStreaming(Echo.bidirectional, requests.asFlow()).toList())
            }
        }
    }

    @Test
    fun `a channel falls back to QMux where nothing answers over UDP`() =
        runBlocking {
            val silent = java.net.DatagramSocket(0, java.net.InetAddress.getLoopbackAddress())
            val channel = RpcChannel("https://127.0.0.1:${silent.localPort}", server.options(TransportPolicy.AUTO))
            try {
                assertEquals("a", withTimeout(20.seconds) { Client(channel).unary(Echo.unary, "a") })
                assertEquals(Transport.QMUX, channel.transport)
            } finally {
                channel.close()
                silent.close()
            }
        }

    @Test
    fun `headers and trailers reach the callbacks and the call objects`() =
        test { client, _ ->
            val seen = mutableListOf<String>()
            val options =
                CallOptions(
                    onResponseHeaders = { seen += "headers ${it["h"]?.decodeToString()}" },
                    onResponseMetadata = { seen += "trailers ${(it["t"] ?: it["received"])?.decodeToString()}" },
                )
            assertEquals("headers", client.unary(Echo.unary, "headers", options))
            assertEquals(listOf("headers 1", "trailers 2"), seen)

            seen.clear()
            val streaming = options.copy(metadata = Metadata.of("headers" to "1".encodeToByteArray()))
            val call = client.openBidirectionalStreaming(Echo.bidirectional, streaming)
            assertEquals("1", call.headers()["h"]?.decodeToString())
            call.send("a")
            assertEquals("a", call.receive())
            assertNull(call.terminalStatus)
            call.closeSend()
            assertNull(call.receive())
            assertNull(call.receive())
            assertEquals(Code.OK, call.terminalStatus?.code)
            assertEquals("1", call.responseMetadata["received"]?.decodeToString())
            assertEquals(listOf("headers 1", "trailers 1"), seen)
            call.close()
        }

    @Test
    fun `a call that fails has the server's status`() =
        test { client, _ ->
            val status = failure { client.unary(Echo.unary, "fail:9:no") }
            assertEquals(Code.FAILED_PRECONDITION, status.code)
            assertEquals("no", status.message)
            assertEquals("2", status.metadata["t"]?.decodeToString())
            assertEquals(1500.milliseconds, status.retryDelay)

            assertEquals(Code.UNIMPLEMENTED, failure { client.unary(Echo.missing, "a") }.code)
            assertEquals(Code.INTERNAL, failure { client.unary(Echo.undecodable, "a") }.code)
            assertEquals(Code.FAILED_PRECONDITION, failure { client.clientStreaming(Echo.clientStream, flowOf("fail:9:no")) }.code)

            val received = mutableListOf<String>()
            val failed = failure { client.serverStreaming(Echo.serverStream, "fail").collect { received += it } }
            assertFalse(failed.isOk)
            assertEquals(listOf("0", "1"), received)
        }

    @Test
    fun `a call fails at its deadline`() =
        test { client, _ ->
            val options = CallOptions(timeout = 200.milliseconds)
            assertEquals(Code.DEADLINE_EXCEEDED, failure { client.unary(Echo.unary, "hang", options) }.code)
            val call = client.openBidirectionalStreaming(Echo.bidirectional, options)
            assertEquals(Code.DEADLINE_EXCEEDED, failure { call.receive() }.code)
            assertEquals(Code.DEADLINE_EXCEEDED, call.terminalStatus?.code)
            call.close()
        }

    @Test
    fun `responses are limited`() =
        test { client, _ ->
            val large = "x".repeat(2000)
            assertEquals(Code.RESOURCE_EXHAUSTED, failure { client.unary(Echo.unary, large, CallOptions(maxResponseBodySize = 1000)) }.code)
            val messages = CallOptions(maxResponseMessages = 2)
            assertEquals(Code.RESOURCE_EXHAUSTED, failure { client.serverStreaming(Echo.serverStream, "5", messages).toList() }.code)
            val bytes = CallOptions(maxResponseStreamBodySize = 200_000)
            assertEquals(Code.RESOURCE_EXHAUSTED, failure { client.serverStreaming(Echo.serverStream, "flood", bytes).toList() }.code)
            val idle = CallOptions(streamIdleTimeout = 200.milliseconds)
            val call = client.openBidirectionalStreaming(Echo.bidirectional, idle)
            assertFalse(failure { call.receive() }.isOk)
            call.close()
        }

    @Test
    fun `the idle timeout does not count the wait of the headers callback`() =
        test { client, _ ->
            var goesOn = false
            val requests =
                flow {
                    emit("a")
                    // Longer than the timeout, in which the caller waits for nothing.
                    delay(1.seconds)
                    // A call that ended takes no more, and stops this.
                    emit("b")
                    goesOn = true
                    error("enough")
                }
            var reported = false
            val options = CallOptions(streamIdleTimeout = 200.milliseconds, onResponseHeaders = { reported = true })
            runCatching { client.clientStreaming(Echo.clientStream, requests, options) }
            assertTrue(goesOn)
            assertFalse(reported)
        }

    @Test
    fun `the idle timeout does not count a wait that was given up`() =
        test { client, _ ->
            val options = CallOptions(streamIdleTimeout = 2.seconds)
            val received = client.openBidirectionalStreaming(Echo.bidirectional, options)
            assertNull(withTimeoutOrNull(100.milliseconds) { received.receive() })
            val headers = client.openBidirectionalStreaming(Echo.bidirectional, options)
            assertNull(withTimeoutOrNull(100.milliseconds) { headers.headers() })
            delay(3.seconds)
            for (call in listOf(received, headers)) {
                // A call that ended would refuse it.
                call.send("a")
                call.close()
            }
        }

    @Test
    fun `a request that is too large fails and the call goes on`() =
        test(server.options().copy(maxFrameSize = 10_000)) { client, _ ->
            val call = client.openBidirectionalStreaming(Echo.bidirectional)
            // The first message may wait for the call to open, and later ones do not.
            repeat(2) {
                val status = failure { call.send("x".repeat(20_000)) }
                assertTrue(status.code == Code.RESOURCE_EXHAUSTED || status.code == Code.INVALID_ARGUMENT, "$status")
                call.send("a")
                assertEquals("a", call.receive())
            }
            call.close()
        }

    @Test
    fun `cancelling a call cancels it at the server`() =
        test { client, _ ->
            server.run("stats")
            assertNull(withTimeoutOrNull(200.milliseconds) { client.unary(Echo.unary, "hang") })
            assertEquals("0", client.serverStreaming(Echo.prioritized, "1").first())
            val call = client.openBidirectionalStreaming(Echo.bidirectional)
            call.send("a")
            assertEquals("a", call.receive())
            call.close()
            assertEquals(Code.CANCELLED, failure { call.receive() }.code)
            assertEquals(Code.CANCELLED, failure { call.send("b") }.code)
            assertEquals(Code.CANCELLED, call.terminalStatus?.code)
            withTimeout(5.seconds) {
                var seen = server.run("stats")
                while ("Bidi" !in seen.substringAfter("cancelled")) {
                    delay(20)
                    seen = server.run("stats")
                }
            }
        }

    @Test
    fun `cancelling a receive loses no message`() =
        test { client, _ ->
            val call = client.openBidirectionalStreaming(Echo.bidirectional)
            repeat(50) { index ->
                assertNull(withTimeoutOrNull(1.milliseconds) { call.receive() })
                call.send("$index")
                assertEquals("$index", call.receive())
            }
            call.close()
        }

    @Test
    fun `a send that waits fails when the server or the client ends the call`() =
        test { client, _ ->
            val options = metadata("stall")
            for (deadline in listOf(null, 500.milliseconds)) {
                val call = client.openBidirectionalStreaming(Echo.bidirectional, options.copy(timeout = deadline))
                // It opened, so later sends wait only for room.
                call.send("a")
                kotlinx.coroutines.coroutineScope {
                    // Runs until a send has to wait.
                    val sending =
                        async(start = CoroutineStart.UNDISPATCHED) { failure { while (true) call.send("x".repeat(100_000)) } }
                    if (deadline == null) {
                        assertFalse(sending.isCompleted)
                        call.close()
                    }
                    val expected = if (deadline == null) Code.CANCELLED else Code.DEADLINE_EXCEEDED
                    assertEquals(expected, sending.await().code)
                }
                call.close()
            }
        }

    @Test
    fun `the server's status stops an upload`() =
        test { client, _ ->
            val endless: Flow<String> =
                flow {
                    emit("fail:9:enough")
                    while (true) emit("x".repeat(1000))
                }
            assertEquals("enough", failure { client.clientStreaming(Echo.clientStream, endless) }.message)
            assertEquals("enough", failure { client.bidirectionalStreaming(Echo.bidirectional, endless).toList() }.message)

            val call = client.openClientStreaming(Echo.clientStream)
            call.send("fail:9:enough")
            assertEquals("enough", failure { while (true) call.send("x") }.message)
            assertEquals("enough", failure { call.receive() }.message)
            call.close()
        }

    @Test
    fun `messages keep their order and content whatever their size`() =
        test { client, _ ->
            val sizes = (0 until 2000).map { (it * 37) % 3000 } + listOf(1_000_000, 0, 1, 300_000)
            val requests = sizes.map { "x".repeat(it) }
            val responses = client.bidirectionalStreaming(Echo.bidirectional, requests.asFlow()).toList()
            assertEquals(sizes, responses.map { it.length })
        }

    @Test
    fun `a slow reader holds the server back and gets everything in time`() =
        test { client, channel ->
            val call = client.openServerStreaming(Echo.serverStream, "flood", CallOptions(messageTiming = true))
            val before = System.nanoTime()
            var last = 0L
            repeat(100) {
                val (message, timing) = checkNotNull(call.receiveTimed())
                assertEquals(64 * 1024, message.length)
                checkNotNull(timing)
                assertTrue(timing.firstByteAt <= timing.lastByteAt)
                assertTrue(timing.wireSize > message.length)
                assertTrue(timing.lastByteAt >= last)
                last = timing.lastByteAt
                delay(1)
            }
            val second = 1_000_000_000L
            assertTrue(last - before in 0..60 * second && last <= System.nanoTime(), "$before $last")
            // The read-ahead and the flow control windows are a few MiB; the server would send gigabytes.
            assertTrue(channel.wireBytesReceived() < 64 * 1024 * 1024)
            call.close()
        }

    @OptIn(InternalTrevRpcApi::class)
    private fun RpcChannel.wireBytesReceived() = wire()[1]

    @Test
    fun `connection metadata goes with every call until it is replaced`() {
        fun suffix(value: String) = Metadata.of("suffix" to value.encodeToByteArray())
        test(server.options().copy(connectionMetadata = suffix("!"))) { client, channel ->
            assertEquals("a!", client.unary(Echo.unary, "a"))
            assertEquals("b!", client.unary(Echo.unary, "b"))
            assertEquals("c?", client.unary(Echo.unary, "c", CallOptions(metadata = suffix("?"))))
            channel.setConnectionMetadata(suffix("#"))
            assertEquals("d#", client.unary(Echo.unary, "d"))
            channel.setConnectionMetadata(Metadata.EMPTY)
            assertEquals("e", client.unary(Echo.unary, "e"))
        }
        test { client, channel ->
            // Before the channel connects.
            channel.setConnectionMetadata(suffix("+"))
            assertEquals("a+", client.unary(Echo.unary, "a"))
        }
    }

    @Test
    fun `messages compress with and without a dictionary`() {
        // A raw content dictionary has no ID, so a trained one is needed: this checks the errors.
        val untrained = Compression(listOf(Dictionary("not a dictionary".encodeToByteArray(), listOf("a.B"))))
        assertThrows<IllegalArgumentException> { server.channel(server.options().copy(compression = untrained)) }
        test { client, _ ->
            val call = client.openBidirectionalStreaming(Echo.compressed)
            val requests = (0 until 50).map { """{"service":"search","region":"us-east-1","latency_ms":$it}""" }
            for (request in requests) {
                call.send(request)
                assertEquals(request, call.receive())
            }
            call.closeSend()
            assertNull(call.receive())
            val compressed = checkNotNull(call.responseMetadata["compressed"]).decodeToString().toInt()
            assertTrue(compressed > 40, "$compressed")
            call.close()
        }
    }

    @Test
    fun `droppable and unreliable messages leave the call's stream`() =
        test { client, _ ->
            for ((method, key) in listOf(Echo.droppable to "streams", Echo.unreliable to "datagrams")) {
                val call = client.openBidirectionalStreaming(method)
                // The first go on the stream until the server has accepted the others.
                call.send("0", MessageOptions(group = 1uL, layer = 1, urgency = 0))
                assertEquals("0", call.receive())
                repeat(20) {
                    call.send("$it", MessageOptions(group = 1uL))
                    withTimeout(5.seconds) { call.receive() }
                }
                call.supersedeRequests(SupersedeFilter.beforeGroup(1uL), SupersedeFilter.fromLayer(255))
                call.supersedeRequests()
                call.closeSend()
                while (call.receive() != null) continue
                assertTrue(checkNotNull(call.responseMetadata[key]).decodeToString().toInt() > 0, "$key: ${call.terminalStatus}")
                call.close()
            }
        }

    @Test
    fun `the server learns a call's priority and its changes`() =
        test { client, _ ->
            val options = CallOptions(priority = Priority(6, true), priorityUpdates = true)
            val call = client.openServerStreaming(Echo.prioritized, "1", options)
            assertEquals("0", call.receive())
            assertEquals("\"6 true\"", server.run("priority"))
            call.setPriority(Priority(1))
            assertEquals("\"1 false\"", server.run("priority"))
            call.close()
        }

    @Test
    fun `a channel reconnects after the server restarts`() =
        test { client, channel ->
            assertEquals("a", client.unary(Echo.unary, "a"))
            server.run("stop")
            try {
                assertFalse(failure { client.unary(Echo.unary, "b", CallOptions(timeout = 2.seconds)) }.isOk)
            } finally {
                server.run("start")
            }
            withTimeout(10.seconds) {
                while (runCatching { channel.connect() }.isFailure) delay(50)
            }
            assertEquals("c", client.unary(Echo.unary, "c"))
        }

    @Test
    fun `a channel that could not connect tries again at the next call`() =
        runBlocking {
            val port = java.net.DatagramSocket(0).use { it.localPort }
            val channel = RpcChannel("https://127.0.0.1:$port", server.options().copy(connectTimeout = 300.milliseconds))
            repeat(2) { assertEquals(Code.UNAVAILABLE, failure { Client(channel).unary(Echo.unary, "a") }.code) }
            assertEquals(Code.UNAVAILABLE, failure { channel.connect() }.code)
            channel.close()
        }

    @Test
    fun `a resumed connection sends early calls`() {
        SessionCache().use { sessions ->
            val options = server.options().copy(sessions = sessions, earlyData = true)
            test(options) { client, _ ->
                assertEquals("late", client.unary(Echo.early, "a"))
                withTimeout(5.seconds) { sessions.awaitSession() }
            }
            EarlyDataRelay(server.quicPort).use { relay ->
                runBlocking {
                    val channel = RpcChannel("https://127.0.0.1:${relay.port}", options)
                    val client = Client(channel)
                    // The server answers it while the client's side of the handshake is held back.
                    assertEquals("early", withTimeout(10.seconds) { client.unary(Echo.early, "a") })
                    relay.release()
                    assertEquals("a", withTimeout(10.seconds) { client.unary(Echo.unary, "a") })
                    channel.close()
                }
            }
        }
    }

    @Test
    fun `closing a session cache ends the waits for a session`() =
        runBlocking {
            val sessions = SessionCache()
            assertNull(withTimeoutOrNull(1.milliseconds) { sessions.awaitSession() })
            val waiting = async(start = CoroutineStart.UNDISPATCHED) { sessions.awaitSession() }
            assertFalse(waiting.isCompleted)
            sessions.close()
            withTimeout(5.seconds) { waiting.await() }
            withTimeout(5.seconds) { sessions.awaitSession() }
        }

    @Test
    fun `only servers that the verifier trusts are connected to`() {
        val options = server.options()
        val platform = options.copy(verifier = ServerVerifier.PLATFORM)
        test(platform) { client, _ -> assertEquals(Code.UNAVAILABLE, failure { client.unary(Echo.unary, "a") }.code) }
        val otherName = options.copy(serverName = "example.com")
        test(otherName) { client, _ -> assertEquals(Code.UNAVAILABLE, failure { client.unary(Echo.unary, "a") }.code) }
        val hosts = mutableListOf<String>()
        val custom =
            server.options().copy(
                verifier = { chain, host ->
                    assertArrayEquals(server.certificate.encoded, chain[0])
                    hosts += host
                    null
                },
            )
        test(custom) { client, _ -> assertEquals("a", client.unary(Echo.unary, "a")) }
        assertEquals("localhost", hosts.first())
    }

    @Test
    fun `invalid options are refused`() {
        for (url in listOf("", "ftp://localhost", "https://localhost/path")) {
            assertThrows(IllegalArgumentException::class.java, { RpcChannel(url) }, url)
        }
        for (address in listOf("", "localhost", "localhost:0", "localhost:70000", "::1:443")) {
            assertThrows(IllegalArgumentException::class.java, { RpcChannelOptions(tcpAddress = address) }, address)
        }
        assertEquals("::1" to 443, RpcChannelOptions(tcpAddress = "[::1]:443").tcpHostAndPort)
        assertThrows<IllegalArgumentException> { RpcChannelOptions(connectTimeout = (-1).seconds) }
    }

    @Test
    fun `closing a channel ends its calls`() =
        test { client, channel ->
            val call = client.openBidirectionalStreaming(Echo.bidirectional)
            call.send("a")
            assertEquals("a", call.receive())
            kotlinx.coroutines.coroutineScope {
                server.run("stats")
                // Runs until it has to wait.
                val receiving = async(start = CoroutineStart.UNDISPATCHED) { failure { call.receive() } }
                val unary = async { failure { client.unary(Echo.unary, "hang") } }
                server.awaitCall("Unary")
                assertFalse(receiving.isCompleted || unary.isCompleted)
                channel.close()
                assertEquals(Code.CANCELLED, receiving.await().code)
                assertEquals(Code.CANCELLED, unary.await().code)
            }
            assertEquals(Code.CANCELLED, failure { client.unary(Echo.unary, "a") }.code)
            assertEquals(Code.CANCELLED, failure { client.openServerStreaming(Echo.serverStream, "1") }.code)
            assertEquals(Code.CANCELLED, failure { channel.connect() }.code)
            assertNull(channel.transport)
            channel.close()
            call.close()
        }

    /** Such as the mobile data that [followNetwork] keeps up, which the close may have to go over. */
    @Test
    fun `what a channel owns is closed after its connections`() =
        runBlocking {
            val channel = server.channel()
            channel.connect()
            val transports = mutableListOf<Transport?>()
            channel.own { transports += channel.transport }
            assertEquals(Transport.QUIC, channel.transport)
            channel.close()
            assertEquals(listOf<Transport?>(null), transports)
            channel.own { transports += channel.transport }
            assertEquals(2, transports.size)
        }

    /** As in a `finally` of a coroutine that was cancelled. */
    @Test
    fun `a cancelled coroutine closes a channel all the same`() =
        runBlocking {
            var waited = 0
            repeat(10) {
                val channel = server.channel()
                channel.connect()
                var closed = false
                channel.own { closed = true }
                val closing =
                    launch(start = CoroutineStart.UNDISPATCHED) {
                        cancel()
                        channel.close()
                    }
                // What resumes it runs on this thread. The server may be told before it could wait at all.
                if (!closed) waited++
                closing.join()
                assertTrue(closed)
            }
            assertTrue(waited > 0, "it did not wait for the server to be told")
        }

    @Test
    fun `closing a channel that connects ends the attempt`() =
        runBlocking {
            val silent = java.net.DatagramSocket(0, java.net.InetAddress.getLoopbackAddress())
            val channel = RpcChannel("https://127.0.0.1:${silent.localPort}", server.options())
            val call = async(Dispatchers.Default) { failure { Client(channel).unary(Echo.unary, "a") } }
            silent.soTimeout = 10_000
            // The first packet of the handshake.
            withContext(Dispatchers.IO) { silent.receive(java.net.DatagramPacket(ByteArray(2048), 2048)) }
            channel.close()
            assertEquals(Code.CANCELLED, withTimeout(5.seconds) { call.await() }.code)
            silent.close()
        }

    @Test
    fun `calls survive a change of the network`() =
        test { client, channel ->
            val call = client.openBidirectionalStreaming(Echo.bidirectional)
            repeat(20) {
                call.send("$it")
                assertEquals("$it", call.receive())
                channel.networkChanged()
            }
            call.close()
        }

    /** No socket can join a network here, but on Android alone. The channel works without its backups. */
    @Test
    fun `backup networks that fail leave the channel alone`() =
        runBlocking {
            val channel = server.channel(server.options().copy(multipath = true))
            channel.setBackupNetworks(1)
            val client = Client(channel)
            assertEquals("a", client.unary(Echo.unary, "a"))
            channel.setBackupNetworks(1, 2)
            channel.networkChanged()
            assertEquals("b", client.unary(Echo.unary, "b"))
            channel.setBackupNetworks()
            assertThrows<IllegalArgumentException> { channel.setBackupNetworks(1, 2, 3) }
            channel.close()

            val without = server.channel()
            assertThrows<IllegalStateException> { without.setBackupNetworks(1) }
            without.close()
        }

    /** The server takes 64 calls at a time on a connection, and counts cancelled ones until it notices. */
    @Test
    fun `many threads can call and cancel at once`() =
        test(timeout = 120.seconds) { client, _ ->
            kotlinx.coroutines.coroutineScope {
                (0 until 16)
                    .map { worker ->
                        async(Dispatchers.Default) {
                            repeat(300) { index ->
                                when ((worker + index) % 4) {
                                    0 -> {
                                        assertEquals("$index", client.unary(Echo.unary, "$index"))
                                    }

                                    1 -> {
                                        assertEquals(20, client.serverStreaming(Echo.serverStream, "20").toList().size)
                                    }

                                    2 -> {
                                        assertEquals("0", client.serverStreaming(Echo.serverStream, "20").first())
                                    }

                                    else -> {
                                        assertEquals(
                                            (0 until 10).map { "$it" },
                                            client.bidirectionalStreaming(Echo.bidirectional, (0 until 10).asFlow().map { "$it" }).toList(),
                                        )
                                    }
                                }
                            }
                        }
                    }.awaitAll()
            }
        }

    @Test
    fun `headers can be read after a call ended`() =
        test { client, _ ->
            val upload = client.openClientStreaming(Echo.clientStream)
            upload.send("a")
            upload.closeSend()
            assertEquals("a", upload.receive())
            assertNull(upload.headers()["h"])
            val call = client.openBidirectionalStreaming(Echo.bidirectional, metadata("headers"))
            call.closeSend()
            assertNull(call.receive())
            assertNotNull(call.headers()["h"])
            val failed = client.openBidirectionalStreaming(Echo.bidirectional, metadata("headers"))
            failed.send("fail:9:no")
            assertEquals(Code.FAILED_PRECONDITION, failure { failed.receive() }.code)
            assertNotNull(failed.headers()["h"])
            val missing = client.openServerStreaming(Echo.missing, "a")
            val status = failure { missing.receive() }
            assertEquals(status.code, failure { missing.headers() }.code)
        }

    @Test
    fun `a call that is closed twice at once keeps how it ended`() =
        test { _, channel ->
            repeat(300) {
                val call = channel.open(Echo.bidirectional, null, metadata("headers"))
                call.closeSend()
                assertNull(call.receive())
                kotlinx.coroutines.coroutineScope { repeat(4) { launch(Dispatchers.Default) { call.close() } } }
                assertNotNull(call.headers()["h"])
                assertTrue(call.status().isOk)
            }
        }

    @Test
    fun `headers can be awaited by several coroutines`() =
        test { client, _ ->
            val call = client.openBidirectionalStreaming(Echo.bidirectional, metadata("headers"))
            kotlinx.coroutines.coroutineScope {
                repeat(4) { launch { assertNotNull(call.headers()["h"]) } }
            }
            call.close()
        }
}
