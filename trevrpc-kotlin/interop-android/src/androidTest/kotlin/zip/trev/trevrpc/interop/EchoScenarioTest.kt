package zip.trev.trevrpc.interop

import androidx.test.platform.app.InstrumentationRegistry
import build.buf.validate.Violations
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.flow.consumeAsFlow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.AfterClass
import org.junit.Assume.assumeTrue
import org.junit.BeforeClass
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.Parameterized
import trevrpc.interop.v1.ClosedLevel
import trevrpc.interop.v1.Compressed.PlainMessage
import trevrpc.interop.v1.CompressedEchoClient
import trevrpc.interop.v1.DROPPABLE_ECHO_BIDI_METHOD
import trevrpc.interop.v1.DroppableEchoClient
import trevrpc.interop.v1.ECHO_BIDI_METHOD
import trevrpc.interop.v1.ECHO_SERVER_STREAM_METHOD
import trevrpc.interop.v1.EarlyDataEchoClient
import trevrpc.interop.v1.EchoClient
import trevrpc.interop.v1.EditionsEchoClient
import trevrpc.interop.v1.EditionsPoint
import trevrpc.interop.v1.EditionsRequest
import trevrpc.interop.v1.EditionsResponse
import trevrpc.interop.v1.Interop.EchoRequest
import trevrpc.interop.v1.Interop.EchoResponse
import trevrpc.interop.v1.OpenLevel
import trevrpc.interop.v1.RefusingEchoClient
import trevrpc.interop.v1.UNRELIABLE_ECHO_BIDI_METHOD
import trevrpc.interop.v1.UnreliableEchoClient
import trevrpc.interop.v1.Validated.ValidatedRequest
import trevrpc.interop.v1.ValidatedEchoClient
import trevrpc.interop.v1.ValidatedValidationRules
import zip.trev.llc.protovalidatejavalite.Validator
import zip.trev.trevrpc.BidirectionalStreamingCall
import zip.trev.trevrpc.CallOptions
import zip.trev.trevrpc.Client
import zip.trev.trevrpc.Code
import zip.trev.trevrpc.Compression
import zip.trev.trevrpc.Dictionary
import zip.trev.trevrpc.InternalTrevRpcApi
import zip.trev.trevrpc.MessageOptions
import zip.trev.trevrpc.Metadata
import zip.trev.trevrpc.Priority
import zip.trev.trevrpc.RequestValidator
import zip.trev.trevrpc.RpcChannel
import zip.trev.trevrpc.RpcChannelOptions
import zip.trev.trevrpc.ServerStreamingCall
import zip.trev.trevrpc.SessionCache
import zip.trev.trevrpc.SupersedeFilter
import zip.trev.trevrpc.Transport
import zip.trev.trevrpc.TransportPolicy
import zip.trev.trevrpc.TrevRpcException
import zip.trev.trevrpc.followNetwork
import zip.trev.trevrpc.protovalidate.ProtovalidateValidator
import java.util.concurrent.atomic.AtomicInteger
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

/**
 * Runs the scenarios from interop/README.md against the host's interop server, over QUIC or QMux as
 * the `transport` argument says. Each scenario is one test case named `scenario[<name>]`, which the runner reports as
 * `ok <name>` or `fail <name>: <reason>`. With the `scenarios` argument, the comma-separated
 * scenarios a server supports, the others are skipped as failed assumptions, which the runner
 * reports as `skip <name>: <reason>`.
 */
@RunWith(Parameterized::class)
class EchoScenarioTest(
    private val name: String,
) {
    @Test(timeout = 60_000)
    fun scenario() {
        val listed = InstrumentationRegistry.getArguments().getString("scenarios")?.split(',')
        assumeTrue("not in --scenarios", listed == null || name in listed)
        val body = checkNotNull(SCENARIOS[name]) { "unknown scenario $name" }
        val options = CallOptions(timeout = 10.seconds)
        runBlocking {
            withTimeout(30.seconds) {
                body(
                    Clients(
                        EchoClient(channel, options),
                        UnreliableEchoClient(channel, options),
                        CompressedEchoClient(channel, options),
                        RefusingEchoClient(channel, options),
                        ValidatedEchoClient(channel, options),
                        ValidatedEchoClient(validatingChannel, options),
                        ::newChannel,
                        "$host:$port",
                        channel,
                        earlyPort?.let { "$host:$it" },
                        DroppableEchoClient(channel, options),
                        EditionsEchoClient(channel, options),
                        EarlyDataEchoClient(channel, options),
                    ),
                )
            }
        }
    }

    companion object {
        private lateinit var channel: RpcChannel

        /** Checks requests with [checked] before sending them, as an app with protovalidate-javalite does. */
        private lateinit var validatingChannel: RpcChannel
        private lateinit var host: String
        private lateinit var port: String
        private lateinit var transport: TransportPolicy

        /** The host's relay for the resumed connection of `early-data`, or null without one. */
        private var earlyPort: String? = null

        @JvmStatic
        @Parameterized.Parameters(name = "{0}")
        fun names(): List<String> = SCENARIOS.keys.toList()

        @JvmStatic
        @BeforeClass
        fun connect() {
            val arguments = InstrumentationRegistry.getArguments()
            host = requireNotNull(arguments.getString("host")) { "the host argument is required" }
            port = requireNotNull(arguments.getString("port")) { "the port argument is required" }
            earlyPort = arguments.getString("early-port")
            transport = if (arguments.getString("transport") == "tcp") TransportPolicy.QMUX else TransportPolicy.QUIC
            channel = newChannel()
            channel.followNetwork(InstrumentationRegistry.getInstrumentation().targetContext)
            validatingChannel = newChannel { copy(compression = Compression(), validator = checked) }
        }

        /** A channel to the interop server; the caller closes it. */
        private fun newChannel(
            address: String = "$host:$port",
            change: RpcChannelOptions.() -> RpcChannelOptions = { this },
        ): RpcChannel {
            val options = RpcChannelOptions(transport = transport, serverName = host, compression = interopCompression())
            return RpcChannel("https://$address", options.change())
        }

        @JvmStatic
        @AfterClass
        fun disconnect() {
            runBlocking {
                withTimeout(10.seconds) {
                    channel.close()
                    validatingChannel.close()
                }
            }
        }
    }
}

/**
 * Compression with the interop dictionary, `dict.d1` of the compression golden vectors, which the
 * runner hands the server too. It compresses the Echo messages.
 */
private fun interopCompression(): Compression {
    val dictionary = goldenVector("dict.d1.dictionary")
    return Compression(
        listOf(Dictionary(dictionary, listOf("trevrpc.interop.v1.EchoRequest", "trevrpc.interop.v1.EchoResponse"))),
    )
}

/** The value of entry [name] of the compression golden vectors. */
private fun goldenVector(name: String): ByteArray {
    val prefix = "$name = "
    val vectors = checkNotNull(Clients::class.java.classLoader?.getResourceAsStream("zstd-golden-vectors.txt"))
    val hex = vectors.bufferedReader().useLines { lines -> lines.first { it.startsWith(prefix) }.removePrefix(prefix) }
    return hex.chunked(2).map { it.toInt(16).toByte() }.toByteArray()
}

/** The text of `compressed-plain`: the `plain.records` JSON record, twice over. */
private val plainText = goldenVector("plain.records.message").decodeToString().repeat(2)

/** The generated clients a scenario can call; scenarios destructure the ones they use. */
private data class Clients(
    val echo: EchoClient,
    val unreliable: UnreliableEchoClient,
    val compressed: CompressedEchoClient,
    val refusing: RefusingEchoClient,
    val validated: ValidatedEchoClient,
    /** ValidatedEcho on a channel that checks requests on the client, with [checked]. */
    val checkedValidated: ValidatedEchoClient,
    /** Opens a channel of its own to an address, with options changed as given, which the scenario closes. */
    val newChannel: (String, RpcChannelOptions.() -> RpcChannelOptions) -> RpcChannel,
    val address: String,
    /** The shared channel the clients above call through. */
    val channel: RpcChannel,
    /** The address of the relay through which `early-data` resumes a session, or null without one. */
    val earlyAddress: String?,
    val droppable: DroppableEchoClient,
    val editions: EditionsEchoClient,
    val earlyData: EarlyDataEchoClient,
)

/** The i-th message of the compressed scenarios: like the documents the interop dictionary was trained on. */
private fun compressedMessage(index: Int) = """{"service":"search","region":"us-east-1","status":404,"latency_ms":${100 + index}}"""

private val SCENARIOS: Map<String, suspend (Clients) -> Unit> =
    linkedMapOf(
        "unary" to { (client) ->
            expectEcho(client.unary(request("hello")), "hello", 0)
        },
        "unary-metadata" to { (client) ->
            val response = client.unary(request("hello")) { copy(metadata = Metadata.of("interop-suffix" to "!".encodeToByteArray())) }
            expectEcho(response, "hello!", 0)
        },
        "connection-metadata" to { clients ->
            val channel = clients.newChannel(clients.address) { copy(connectionMetadata = suffix("!")) }
            try {
                val echo = EchoClient(channel, CallOptions(timeout = 10.seconds))
                for (message in listOf("a", "b", "c")) expectEcho(echo.unary(request(message)), "$message!", 0)
                // The call's own entry wins over the connection metadata's.
                expectEcho(echo.unary(request("d")) { copy(metadata = suffix("?")) }, "d?", 0)
                channel.setConnectionMetadata(suffix("#"))
                expectEcho(echo.unary(request("e")), "e#", 0)
            } finally {
                channel.close()
            }
        },
        // ValidatedEcho calls that keep and break its standard and CEL rules.
        "validation" to { clients ->
            val validated = clients.validated
            expectEcho(validated.unary(validatedRequest("hello")), "hello", 0)
            expectViolation("empty message", "string.min_len", "message") { validated.unary(validatedRequest("")) }
            expectViolation("forbidden message", "message.not_forbidden", "") { validated.unary(validatedRequest("forbidden")) }
            expectViolation("streamed empty message", "string.min_len", "message") {
                validated.clientStream(flowOf(validatedRequest("a"), validatedRequest("")))
            }

            // The same calls on a channel that checks requests with protovalidate-javalite: each
            // request that breaks a rule fails on the client, with the violation the server reports.
            val checkedValidated = clients.checkedValidated
            val rejected = checked.rejected.get()
            expectEcho(checkedValidated.unary(validatedRequest("hello")), "hello", 0)
            expectViolation("checked empty message", "string.min_len", "message") { checkedValidated.unary(validatedRequest("")) }
            expectViolation("checked forbidden message", "message.not_forbidden", "") {
                checkedValidated.unary(validatedRequest("forbidden"))
            }
            expectViolation("checked streamed empty message", "string.min_len", "message") {
                checkedValidated.clientStream(flowOf(validatedRequest("a"), validatedRequest("")))
            }
            val checkedHere = checked.rejected.get() - rejected
            expect(checkedHere == 3) { "expected the client to reject 3 requests, it rejected $checkedHere" }
        },
        // The server names the transport the call arrived over in its trailing metadata.
        "transport" to { clients ->
            val response = ResponseMetadata()
            val metadata = Metadata.of("interop-transport" to "1".encodeToByteArray())
            expectEcho(clients.echo.unary(request("t")) { response.capture(copy(metadata = metadata)) }, "t", 0)
            expectCounter(response.trailers, "interop-transport", checkNotNull(clients.channel.transport).transportName)
        },
        // The server reads back the priority each call carries, from its REQUEST, and none for a
        // call without one.
        "priority" to { clients ->
            val metadata = Metadata.of("interop-priority" to "1".encodeToByteArray())
            for ((priority, expected) in listOf(Priority(6, incremental = true) to "u=6, i", Priority(1) to "u=1", null to "none")) {
                val response = ResponseMetadata()
                expectEcho(
                    clients.echo.unary(request("p")) { response.capture(copy(metadata = metadata, priority = priority)) },
                    "p",
                    0,
                )
                expectCounter(response.trailers, "interop-priority", expected)
            }
        },
        // The server reads back each call's latest priority, which a priority update changes.
        "priority-update" to { clients ->
            val options =
                CallOptions(
                    timeout = 10.seconds,
                    metadata = Metadata.of("interop-priority-update" to "u=1".encodeToByteArray()),
                    priority = Priority(6, incremental = true),
                    priorityUpdates = true,
                )
            val client = Client(clients.channel)
            client.openServerStreaming(ECHO_SERVER_STREAM_METHOD, EchoRequest.getDefaultInstance(), options).use { call ->
                expectEcho(call.receive(), "u=6, i", 0)
                call.setPriority(Priority(1))
                expectEcho(call.receive(), "u=1", 1)
                expect(call.receive() == null) { "expected no more server-streaming responses" }
            }
            client.openBidirectionalStreaming(ECHO_BIDI_METHOD, options).use { call ->
                call.send(request("a"))
                expectEcho(call.receive(), "u=6, i", 0)
                call.setPriority(Priority(1))
                call.send(request("b"))
                expectEcho(call.receive(), "u=1", 1)
                call.closeSend()
                expect(call.receive() == null) { "expected no more bidirectional responses" }
            }
        },
        "unary-error" to { (client) ->
            expectStatus(Code.NOT_FOUND, "missing") { client.unary(request("", failCode = 5, failMessage = "missing")) }
        },
        // A ResourceExhausted failure carries a google.rpc.RetryInfo of 1.5 seconds, a NotFound one none.
        "unary-retry-delay" to { (client) ->
            val exhausted =
                expectStatus(Code.RESOURCE_EXHAUSTED, "slow down") { client.unary(request("", failCode = 8, failMessage = "slow down")) }
            expect(exhausted.retryDelay == 1500.milliseconds) { "expected retry delay 1.5s, got ${exhausted.retryDelay}" }
            val missing = expectStatus(Code.NOT_FOUND, "missing") { client.unary(request("", failCode = 5, failMessage = "missing")) }
            expect(missing.retryDelay == null) { "a NOT_FOUND failure has retry delay ${missing.retryDelay}" }
        },
        "unary-large" to { (client) ->
            val message = "x".repeat(1 shl 20)
            expectEcho(client.unary(request(message)), message, 0)
        },
        "client-stream" to { (client) ->
            expectEcho(client.clientStream(flowOf(request("a"), request("b"), request("c"))), "abc", 3)
        },
        "server-stream" to { (client) ->
            val responses = client.serverStream(request("s", count = 3)).toList()
            expect(responses.size == 3) { "expected 3 responses, got ${responses.size}" }
            responses.forEachIndexed { index, response -> expectEcho(response, "s", index) }
        },
        "server-stream-error" to { (client) ->
            val received = mutableListOf<EchoResponse>()
            expectStatus(Code.FAILED_PRECONDITION, "stop") {
                client.serverStream(request("s", count = 2, failCode = 9, failMessage = "stop")).collect { received += it }
            }
            expect(received.size == 2) { "expected 2 responses before the status, got ${received.size}" }
            received.forEachIndexed { index, response -> expectEcho(response, "s", index) }
        },
        "bidi" to { (client) ->
            // Each request is sent once the echo of the one before arrived.
            val messages = listOf("1", "2", "3")
            val requests = Channel<EchoRequest>(Channel.UNLIMITED)
            requests.send(request(messages[0]))
            var echoed = 0
            client.bidi(requests.consumeAsFlow()).collect { response ->
                expectEcho(response, messages[echoed], echoed)
                echoed++
                if (echoed < messages.size) requests.send(request(messages[echoed])) else requests.close()
            }
            expect(echoed == messages.size) { "expected ${messages.size} echoes, got $echoed" }
        },
        "bidi-error" to { (client) ->
            val requests = Channel<EchoRequest>(Channel.UNLIMITED)
            requests.send(request("1"))
            var echoed = 0
            expectStatus(Code.ABORTED, "abort") {
                client.bidi(requests.consumeAsFlow()).collect { response ->
                    expectEcho(response, "1", echoed)
                    echoed++
                    requests.send(request("", failCode = 10, failMessage = "abort"))
                }
            }
            expect(echoed == 1) { "expected 1 echo before the status, got $echoed" }
        },
        "unary-headers" to { (client) ->
            val response = ResponseMetadata()
            expectEcho(client.unary(request("hello")) { response.capture(withHeaderRequest()) }, "hello", 0)
            expectMetadata("headers", response.headers, "interop-header")
            expectMetadata("trailing metadata", response.trailers, "interop-trailer")
        },
        "server-stream-headers" to { (client) ->
            val response = ResponseMetadata()
            var index = 0
            client.serverStream(request("s", count = 2)) { response.capture(withHeaderRequest()) }.collect { echo ->
                // The headers arrive before the first message.
                expectMetadata("headers", response.headers, "interop-header")
                expectEcho(echo, "s", index++)
            }
            expect(index == 2) { "expected 2 responses, got $index" }
            expectMetadata("trailing metadata", response.trailers, "interop-trailer")
        },
        "compressed" to { (client) ->
            for (index in 0 until 2) expectEcho(client.unary(request(compressedMessage(index))), compressedMessage(index), 0)
            val sent = (0 until 3).map(::compressedMessage)
            val responses = client.bidi(sent.map { request(it) }.asFlow()).toList()
            expect(responses.size == sent.size) { "expected ${sent.size} responses, got ${responses.size}" }
            responses.forEachIndexed { index, response -> expectEcho(response, sent[index], index) }
        },
        "unreliable" to { clients -> unreliable(clients) },
        "droppable" to { clients -> droppable(clients, tagged = false) },
        // droppable with message options: neither supersede selects the key, on either side.
        "droppable-tagged" to { clients -> droppable(clients, tagged = true) },
        // EditionsEcho, an edition 2024 schema, whose wire format the generated Java messages read
        // and write: presence of a string (present when empty), of messages and of enums, delimited
        // (group) fields, packed and expanded repeated fields, and a closed enum.
        "editions" to { clients ->
            val everything =
                EditionsRequest
                    .newBuilder()
                    .setText("")
                    .setCount(41)
                    .setPoint(point(-1, 2))
                    .addAllPacked(listOf(1, 2, 300))
                    .addAllExpanded(listOf(4, 5, 70000))
                    .setOpenLevel(OpenLevel.OPEN_LEVEL_HIGH)
                    .setClosedLevel(ClosedLevel.CLOSED_LEVEL_HIGH)
                    .addPoints(point(1, 2))
                    .addPoints(point(3, 4))
                    .build()
            expectEditions(
                "a request with every field",
                clients.editions.unary(everything),
                ExpectedEditions(
                    textPresent = true,
                    text = "",
                    count = 42,
                    point = point(2, -1),
                    packed = listOf(4, 5, 70000),
                    expanded = listOf(1, 2, 300),
                    openLevel = OpenLevel.OPEN_LEVEL_HIGH,
                    closedLevel = ClosedLevel.CLOSED_LEVEL_HIGH,
                    points = listOf(point(3, 4), point(1, 2)),
                ),
            )
            // Nothing set: the fields with presence stay absent, and the repeated ones empty.
            expectEditions("an empty request", clients.editions.unary(EditionsRequest.getDefaultInstance()), ExpectedEditions(count = 1))
        },
        "compressed-stream" to { (_, _, client) ->
            // Requests compress optimistically from the third message, without waiting for the answer,
            // and the handler still sends its headers. Field compression is never optimistic: the bidi
            // call waits for each echo, so every request after the first goes after the server's answer.
            val trailers = compressedBidi(client, headers = true)
            expectStreamCompressed("bidi", trailers, 6)
            expectFieldCompressed("bidi", trailers, compressedMessages.size - 1)
            expectStreamCompressed("client-stream", upload { requests, options -> client.clientStream(requests) { options(this) } }, 6)
        },
        "refused-stream" to { (_, _, client, refusing) ->
            // The server refuses the optimistic call and the client replays it, so each message
            // arrives once.
            upload { requests, options -> refusing.clientStream(requests) { options(this) } }
            // After the refusal the bidi call waits for the answer, which the server's ANSWER at
            // dispatch brings before its third message; that answer makes the client optimistic again.
            expectStreamCompressed("bidi", compressedBidi(client), 1)
            expectStreamCompressed("client-stream", upload { requests, options -> client.clientStream(requests) { options(this) } }, 6)
        },
        "compressed-plain" to { (_, _, client) ->
            repeat(2) { call ->
                val response = ResponseMetadata()
                val echo = client.plain(PlainMessage.newBuilder().setText(plainText).build()) { response.capture(this) }
                expect(echo.text == plainText) { "call $call: expected the ${plainText.length}-character text echoed" }
                // The first call's answer lets the client compress without a dictionary.
                if (call == 1) expectCounter(response.trailers, "interop-plain-compressed-received", "1")
            }
        },
        "early-data" to { clients ->
            val earlyAddress = clients.earlyAddress
            if (earlyAddress == null) {
                expectEarlyData(clients.earlyData, "late", "0")
            } else {
                SessionCache().use { sessions ->
                    val options: RpcChannelOptions.() -> RpcChannelOptions = { copy(earlyData = true, sessions = sessions) }
                    clients.newChannel(clients.address, options).let { channel ->
                        expectEarlyData(EarlyDataEchoClient(channel), "prime", "0")
                        withTimeout(5.seconds) { sessions.awaitSession() }
                        channel.close()
                    }
                    // The relay holds back the server's first flight until the call is out.
                    clients.newChannel(earlyAddress, options).let { channel ->
                        expectEarlyData(EarlyDataEchoClient(channel), "early", "1")
                        channel.close()
                    }
                }
            }
        },
    )

/** Checks that the server says whether it ran the call from 0-RTT early data. */
private suspend fun expectEarlyData(
    client: EarlyDataEchoClient,
    message: String,
    early: String,
) {
    val response = ResponseMetadata()
    expectEcho(client.unary(request(message)) { response.capture(copy(timeout = 10.seconds)) }, message, 0)
    expectCounter(response.trailers, "interop-early-data", early)
}

private inline fun <T> BidirectionalStreamingCall<EchoRequest, EchoResponse>.use(
    block: (BidirectionalStreamingCall<EchoRequest, EchoResponse>) -> T,
): T =
    try {
        block(this)
    } finally {
        close()
    }

private inline fun <T> ServerStreamingCall<EchoResponse>.use(block: (ServerStreamingCall<EchoResponse>) -> T): T =
    try {
        block(this)
    } finally {
        close()
    }

private fun point(
    x: Int,
    y: Int,
): EditionsPoint =
    EditionsPoint
        .newBuilder()
        .setX(x)
        .setY(y)
        .build()

/**
 * What an `EditionsEcho.Unary` response holds. A field with presence, `text`, `point`, `open_level`
 * or `closed_level`, is null when the response must leave it absent.
 */
private data class ExpectedEditions(
    val textPresent: Boolean = false,
    val text: String? = null,
    val count: Int = 0,
    val point: EditionsPoint? = null,
    val packed: List<Int> = emptyList(),
    val expanded: List<Int> = emptyList(),
    val openLevel: OpenLevel? = null,
    val closedLevel: ClosedLevel? = null,
    val points: List<EditionsPoint> = emptyList(),
)

/** Checks every field of [response], and the presence of each field that has it, against [expected]. */
private fun expectEditions(
    what: String,
    response: EditionsResponse,
    expected: ExpectedEditions,
) {
    fun <T> field(
        name: String,
        want: T,
        got: T,
    ) = expect(got == want) { "$what: expected $name ${describe(want)}, got ${describe(got)}" }
    field("text_present", expected.textPresent, response.textPresent)
    field("text", expected.text, response.text.takeIf { response.hasText() })
    field("count", expected.count, response.count)
    field("point", expected.point, response.point.takeIf { response.hasPoint() })
    field("packed", expected.packed, response.packedList)
    field("expanded", expected.expanded, response.expandedList)
    field("open_level", expected.openLevel, response.openLevel.takeIf { response.hasOpenLevel() })
    field("closed_level", expected.closedLevel, response.closedLevel.takeIf { response.hasClosedLevel() })
    field("points", expected.points, response.pointsList)
}

/** [value] as a failure message shows it: absent when null, and a string in quotes. */
private fun describe(value: Any?): String =
    when (value) {
        null -> "absent"
        is String -> "\"$value\""
        else -> value.toString().trim().replace('\n', ' ')
    }

/** The response headers and trailing metadata of one call, reported through its options. */
private class ResponseMetadata {
    @Volatile
    private var headersOrNull: Metadata? = null

    @Volatile
    private var trailersOrNull: Metadata? = null

    val headers: Metadata
        get() = headersOrNull ?: throw AssertionError("no response headers were reported")

    val trailers: Metadata
        get() = trailersOrNull ?: throw AssertionError("no trailing metadata was reported")

    fun capture(options: CallOptions): CallOptions =
        options.copy(
            onResponseHeaders = { headersOrNull = it },
            onResponseMetadata = { trailersOrNull = it },
        )
}

/** The eight messages of the stream compression scenarios. */
private val compressedMessages = (0 until 8).map(::compressedMessage)

/**
 * `CompressedEcho.Bidi` sending [compressedMessages], each after the echo of the one before; returns
 * the trailing metadata. With [headers] the call asks for response headers and checks them, before
 * the first message, and the trailer that comes with them.
 */
private suspend fun compressedBidi(
    client: CompressedEchoClient,
    headers: Boolean = false,
): Metadata {
    val requests = Channel<EchoRequest>(Channel.UNLIMITED)
    requests.send(request(compressedMessages[0]))
    val response = ResponseMetadata()
    var echoed = 0
    client.bidi(requests.consumeAsFlow()) { response.capture(if (headers) withHeaderRequest() else this) }.collect { echo ->
        if (headers && echoed == 0) expectMetadata("headers", response.headers, "interop-header")
        expectEcho(echo, compressedMessages[echoed], echoed)
        echoed++
        if (echoed < compressedMessages.size) requests.send(request(compressedMessages[echoed])) else requests.close()
    }
    expect(echoed == compressedMessages.size) { "expected ${compressedMessages.size} echoes, got $echoed" }
    if (headers) expectCounter(response.trailers, "interop-trailer", "h")
    return response.trailers
}

/**
 * A client-streaming echo of [compressedMessages], sent without waiting through [call], which gets
 * the requests and the call options to apply; checks the echo and returns the trailing metadata.
 */
private suspend fun upload(call: suspend (Flow<EchoRequest>, (CallOptions) -> CallOptions) -> EchoResponse): Metadata {
    val response = ResponseMetadata()
    val echo = call(compressedMessages.map(::request).asFlow()) { response.capture(it) }
    expectEcho(echo, compressedMessages.joinToString(""), compressedMessages.size)
    return response.trailers
}

/**
 * Checks that a server that reports field-compressed requests, as one that implements field
 * compression does, received at least [minimum] of the call's requests so: more than zstd alone,
 * which starts from the third message, could have compressed. Servers without the report are not
 * checked.
 */
private fun expectFieldCompressed(
    what: String,
    trailers: Metadata,
    minimum: Int,
) {
    val value = trailers["interop-field-compressed-received"] ?: return
    val received = value.decodeToString().toIntOrNull()
    expect(received != null && received >= minimum) {
        "$what: expected trailing metadata interop-field-compressed-received of at least $minimum, got ${value.decodeToString()}"
    }
}

/**
 * Checks that the server received at least [minimum] requests of the call stream-compressed. The
 * server counts field-compressed requests too, so this holds whichever of them the call used.
 */
private fun expectStreamCompressed(
    what: String,
    trailers: Metadata,
    minimum: Int,
) {
    val compressed = trailers["interop-stream-compressed-received"]?.decodeToString()?.toIntOrNull()
    expect(compressed != null && compressed >= minimum) {
        "$what: expected trailing metadata interop-stream-compressed-received of at least $minimum, got $compressed"
    }
}

private fun expectCounter(
    metadata: Metadata,
    key: String,
    expected: String,
) {
    val actual = metadata[key]?.decodeToString()
    expect(actual == expected) { "expected trailing metadata $key=$expected, got $actual" }
}

private fun suffix(value: String): Metadata = Metadata.of("interop-suffix" to value.encodeToByteArray())

private fun CallOptions.withHeaderRequest(): CallOptions = copy(metadata = Metadata.of("interop-header" to "h".encodeToByteArray()))

private fun expectMetadata(
    what: String,
    actual: Metadata,
    key: String,
) {
    expect(actual == Metadata.of(key to "h".encodeToByteArray())) { "expected $what {$key: h}, got $actual" }
}

/** [length] base64 digits of a fixed xorshift generator, which no compression makes small. */
private fun incompressible(length: Int): String {
    var state = 0x9e3779b97f4a7c15uL
    return String(
        CharArray(length) {
            state = state xor (state shl 13)
            state = state xor (state shr 7)
            state = state xor (state shl 17)
            BASE64[(state and 63uL).toInt()]
        },
    )
}

private const val BASE64 = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"

/** The value of a counter in trailing metadata. */
private fun counter(
    metadata: Metadata,
    key: String,
): Int = metadata[key]?.decodeToString()?.toIntOrNull() ?: throw AssertionError("no trailing metadata $key in $metadata")

/** Small messages that may travel as datagrams both ways, and one too large for a datagram. */
@OptIn(InternalTrevRpcApi::class)
private suspend fun unreliable(clients: Clients) {
    val large = incompressible(4096)
    val sent = (0 until 50).map { "$it" } + large
    val pending = sent.toMutableSet()
    val options = CallOptions(timeout = 10.seconds)
    val trailers =
        Client(clients.channel).openBidirectionalStreaming(UNRELIABLE_ECHO_BIDI_METHOD, options).use { call ->
            suspend fun receive(): Boolean {
                val response = call.receive() ?: return false
                expect(response.index == 0 && pending.remove(response.message)) {
                    "unexpected or repeated response (${response.message.take(32)}, ${response.index})"
                }
                return true
            }
            for (message in sent.dropLast(1)) call.send(request(message, count = 1))
            // The stream may overtake the datagrams still queued, and the server drops those that arrive
            // after the requests end: send the rest once one came back.
            expect(receive()) { "the stream ended before the first response" }
            call.send(request(large, count = 1))
            call.closeSend()
            while (receive()) continue
            call.responseMetadata
        }
    expect(large !in pending) { "the 4096-byte echo, which cannot be a datagram, is missing" }
    val received = counter(trailers, "interop-received")
    val datagrams = counter(trailers, "interop-datagrams-received")
    if (clients.channel.transport != Transport.QUIC) {
        expect(pending.isEmpty() && received == sent.size && datagrams == 0) {
            "on a reliable transport: ${pending.size} responses missing, received $received, datagrams $datagrams"
        }
        return
    }
    expect(received in 1..sent.size && datagrams >= 1) { "on QUIC: received $received, datagrams $datagrams" }
    expect(clients.channel.wire()[2] > 0) { "the connection received no DATAGRAM frames" }
}

/**
 * The droppable scenario, or droppable-tagged when [tagged] is set: twenty large requests sent
 * without waiting, then superseded, then a last one that has the server supersede the large responses
 * it is still writing. With tags, the large requests are of group 1 and layer 1, a key of group 2
 * follows them, and a late request of group 1, sent after the groups below 2 were superseded, is
 * dropped by the client wherever it would go on a message stream.
 */
private suspend fun droppable(
    clients: Clients,
    tagged: Boolean,
) {
    // Distinct messages of the full size, so that a repeated response is told from a repeated request.
    val digits = incompressible(16382)
    val large = (0 until 20).map { "%02d".format(it) + digits }
    val key = "20$digits"
    val requests = large.size + if (tagged) 4 else 2
    val responses = mutableSetOf<Pair<String, Int>>()
    val options = CallOptions(timeout = 20.seconds)
    val trailers =
        Client(clients.channel).openBidirectionalStreaming(DROPPABLE_ECHO_BIDI_METHOD, options).use { call ->
            suspend fun receive(): Boolean {
                val response = call.receive() ?: return false
                expect(responses.add(response.message to response.index)) {
                    "received the response ${response.message.take(16)} ${response.index} twice"
                }
                return true
            }
            call.send(request("first", count = 1))
            expect(receive()) { "the stream ended before the first response" }
            if (tagged) {
                val old = MessageOptions(group = 1uL, layer = 1)
                for (message in large) call.send(request(message, count = 1, group = 1, layer = 1), old)
                // The key has an urgency of its own, and asks the server to answer with one.
                call.send(request(key, count = 1, group = 2, urgency = 0), MessageOptions(group = 2uL, urgency = 0))
                call.supersedeRequests(SupersedeFilter.beforeGroup(2uL))
                call.send(request("late", count = 1, group = 1, layer = 1), old)
                call.send(
                    request("last", count = 3, supersede = true, group = 2, supersedeFromLayer = 1),
                    MessageOptions(group = 2uL),
                )
            } else {
                for (message in large) call.send(request(message, count = 1))
                call.supersedeRequests()
                call.send(request("last", count = 3, supersede = true))
            }
            call.closeSend()
            while (receive()) continue
            call.responseMetadata
        }

    val always = listOf("first" to 0, "last" to 0, "last" to 1, "last" to 2) + if (tagged) listOf(key to 0) else emptyList()
    val late = "late" to 0
    val sent = always + large.map { it to 0 } + if (tagged) listOf(late) else emptyList()
    for ((message, index) in responses) {
        expect((message to index) in sent) { "received a response that was never requested: ${message.take(16)} $index" }
    }
    for ((message, index) in always) {
        expect((message to index) in responses) { "the response (${message.take(16)}, $index) is missing" }
    }
    val reliable = clients.channel.transport != Transport.QUIC
    if (tagged) expect((late in responses) == reliable) { "the late request's response arrived: ${late in responses}, want $reliable" }
    val received = counter(trailers, "interop-received")
    val streams = counter(trailers, "interop-message-streams-received")
    if (reliable) {
        expect(responses.size == requests + 2 && received == requests && streams == 0) {
            "on a reliable transport: ${responses.size} responses, received $received, message streams $streams"
        }
        return
    }
    // The late request never leaves the client.
    val most = if (tagged) requests - 1 else requests
    expect(received in most - large.size..most && streams >= 1) { "on QUIC: received $received, message streams $streams" }
}

private fun request(
    message: String,
    count: Int = 0,
    failCode: Int = 0,
    failMessage: String = "",
    supersede: Boolean = false,
    group: Long = 0,
    layer: Int = 0,
    supersedeFromLayer: Int = 0,
    urgency: Int? = null,
): EchoRequest =
    EchoRequest
        .newBuilder()
        .apply { if (urgency != null) setUrgency(urgency) }
        .setMessage(message)
        .setCount(count)
        .setFailCode(failCode)
        .setFailMessage(failMessage)
        .setSupersede(supersede)
        .setGroup(group)
        .setLayer(layer)
        .setSupersedeFromLayer(supersedeFromLayer)
        .build()

private fun expect(
    condition: Boolean,
    message: () -> String,
) {
    if (!condition) throw AssertionError(message())
}

private fun expectEcho(
    response: EchoResponse?,
    message: String,
    index: Int,
) {
    expect(response != null && response.message == message && response.index == index) {
        "expected (${message.take(32)}, $index), got (${response?.message?.take(32)}, ${response?.index})"
    }
}

private suspend fun expectStatus(
    code: Code,
    message: String,
    call: suspend () -> Unit,
): TrevRpcException {
    val failure =
        try {
            call()
            null
        } catch (error: TrevRpcException) {
            error
        } ?: throw AssertionError("expected status $code \"$message\", but the call succeeded")
    expect(failure.status.code == code && failure.status.message == message) {
        "expected status $code \"$message\", got ${failure.status.code} \"${failure.status.message}\""
    }
    return failure
}

private fun validatedRequest(message: String): ValidatedRequest = ValidatedRequest.newBuilder().setMessage(message).build()

/**
 * The validation scenario's client-side check: protovalidate-javalite with the rules of
 * `validated.proto`, which protoc-gen-protovalidate-javalite compiled with the interop client. It
 * counts the requests it rejects, so the scenario can tell its rejections from the server's.
 */
private val checked = RejectionCounter(ProtovalidateValidator(Validator.fromEncoded(ValidatedValidationRules.encoded())))

/** [validator], counting the requests it rejects in [rejected]. */
private class RejectionCounter(
    private val validator: RequestValidator,
) : RequestValidator {
    val rejected = AtomicInteger()

    override fun <T : Any> validateFunc(messageClass: Class<T>): ((T) -> Unit)? {
        val validate = validator.validateFunc(messageClass) ?: return null
        return { message ->
            try {
                validate(message)
            } catch (error: TrevRpcException) {
                rejected.incrementAndGet()
                throw error
            }
        }
    }
}

/**
 * Runs a call that must fail with `INVALID_ARGUMENT` and a `buf.validate.Violations` detail
 * holding one violation of [rule], on the field named [field], or on the message itself when
 * [field] is empty.
 */
private suspend fun expectViolation(
    what: String,
    rule: String,
    field: String,
    call: suspend () -> Unit,
) {
    val failure =
        try {
            call()
            null
        } catch (error: TrevRpcException) {
            error
        } ?: throw AssertionError("$what: expected INVALID_ARGUMENT, but the call succeeded")
    expect(failure.status.code == Code.INVALID_ARGUMENT) {
        "$what: expected INVALID_ARGUMENT, got ${failure.status.code} \"${failure.status.message}\""
    }
    val violations = failure.status.findDetails("buf.validate.Violations", Violations.parser()).flatMap { it.violationsList }
    expect(violations.size == 1) { "$what: expected one violation, got ${violations.size} in ${failure.status.details}" }
    val violation = violations.single()
    val path = violation.field.elementsList.joinToString(".") { it.fieldName }
    expect(violation.ruleId == rule && path == field) {
        "$what: got rule \"${violation.ruleId}\" on field \"$path\", want \"$rule\" on \"$field\""
    }
}
