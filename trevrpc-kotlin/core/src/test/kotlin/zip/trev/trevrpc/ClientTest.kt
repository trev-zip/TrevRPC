package zip.trev.trevrpc

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.emptyFlow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows

/** What [Client] adds to a transport. */
@OptIn(ExperimentalCoroutinesApi::class)
class ClientTest {
    private val transport = FakeTransport()
    private val client = Client(transport)
    private val stream get() = transport.streams.last()

    @Test
    fun `a callback that throws fails the call`() =
        runTest {
            val thrown = IllegalStateException("callback")
            for (options in listOf(
                CallOptions(onResponseHeaders = { throw thrown }),
                CallOptions(onResponseMetadata = { throw thrown }),
            )) {
                assertSame(thrown, assertThrows<IllegalStateException> { client.unary(Strings.unary, "a", options) })
                val call = client.openServerStreaming(Strings.serverStream, "a", options)
                stream.end(Status.ok())
                repeat(2) { assertSame(thrown, assertThrows<IllegalStateException> { call.receive() }) }
                assertTrue(stream.isClosed)
                assertEquals(Code.INTERNAL, call.terminalStatus?.code)
            }
        }

    @Test
    fun `the headers of an upload are reported while it goes on`() =
        runTest {
            val reported = CompletableDeferred<Metadata>()
            val options = CallOptions(onResponseHeaders = { reported.complete(it) })
            val metadata = Metadata.of("h" to byteArrayOf(1))
            val requests =
                flow {
                    emit("a")
                    // Would wait forever if the headers waited for the upload.
                    assertEquals(metadata, reported.await())
                    emit("b")
                }
            val call = async { client.clientStreaming(Strings.clientStream, requests, options) }
            runCurrent()
            stream.headers.complete(metadata)
            runCurrent()
            stream.respond("ab")
            stream.end(Status.ok())
            assertEquals("ab", call.await())
            assertEquals(listOf("a", "b"), stream.sent)
        }

    @Test
    fun `an upload drops the rest once the call ended`() =
        runTest {
            val call = async { runCatching { client.clientStreaming(Strings.clientStream, flowOf("a", "b", "c")) } }
            transport.opened = { it.end(Status.notFound("gone")) }
            val error = call.await().exceptionOrNull() as TrevRpcException
            assertEquals(Code.NOT_FOUND, error.status.code)
            assertEquals(emptyList<String>(), stream.sent)
        }

    @Test
    fun `a send after the end says why`() =
        runTest {
            for ((status, expected) in listOf(
                Status.ok() to Code.CANCELLED,
                Status.notFound("gone") to Code.NOT_FOUND,
            )) {
                val call = client.openBidirectionalStreaming(Strings.bidirectional)
                stream.end(status)
                assertEquals(expected, assertThrows<TrevRpcException> { call.send("a") }.status.code)
                call.closeSend()
                assertEquals(Code.CANCELLED, assertThrows<TrevRpcException> { call.send("a") }.status.code)
            }
        }

    @Test
    fun `the requests of a call that failed to collect are not swallowed`() =
        runTest {
            val failing =
                flow {
                    emit("a")
                    throw IllegalStateException("source")
                }
            assertEquals(
                "source",
                assertThrows<IllegalStateException> { client.bidirectionalStreaming(Strings.bidirectional, failing).toList() }.message,
            )
            assertTrue(stream.isClosed)
            assertEquals("source", assertThrows<IllegalStateException> { client.clientStreaming(Strings.clientStream, failing) }.message)
        }

    @Test
    fun `an outcome is recorded once`() =
        runTest {
            val call = client.openServerStreaming(Strings.serverStream, "a")
            stream.respond("1")
            stream.end(Status.ok(Metadata.of("t" to byteArrayOf(1))))
            assertNull(call.terminalStatus)
            assertEquals("1", call.receive())
            assertNull(call.receive())
            call.close()
            assertNull(call.receive())
            assertEquals(setOf("t"), call.responseMetadata.toMap().keys)

            // Closing one that still has messages is not a clean end.
            val closed = client.openServerStreaming(Strings.serverStream, "a")
            stream.respond("1")
            stream.end(Status.ok())
            closed.close()
            repeat(2) { assertEquals(Code.CANCELLED, assertThrows<TrevRpcException> { closed.receive() }.status.code) }
        }

    @Test
    fun `a response that does not decode ends the call`() =
        runTest {
            val broken = MessageCodec<String>({ it.encodeToByteArray() }, { throw IllegalStateException("broken") })
            val method = Method("/a.B/C", RpcKind.SERVER_STREAMING, Strings.codec, broken)
            val call = client.openServerStreaming(method, "a")
            stream.respond("1")
            assertEquals(Code.INTERNAL, assertThrows<TrevRpcException> { call.receive() }.status.code)
            assertTrue(stream.isClosed)
        }

    @Test
    fun `a client-streaming response is received once`() =
        runTest {
            val call = client.openClientStreaming(Strings.clientStream)
            stream.respond("a")
            stream.end(Status.ok())
            assertEquals("a", call.receive())
            assertEquals(Code.FAILED_PRECONDITION, assertThrows<TrevRpcException> { call.receive() }.status.code)
            assertEquals(Code.OK, call.terminalStatus?.code)
        }

    @Test
    fun `ending a flow early closes the call`() =
        runTest {
            val responses = async { client.bidirectionalStreaming(Strings.bidirectional, flow { awaitCancellation() }).toList() }
            runCurrent()
            responses.cancel()
            runCurrent()
            assertTrue(stream.isClosed)
            val empty = async { client.bidirectionalStreaming(Strings.bidirectional, emptyFlow()).toList() }
            runCurrent()
            assertTrue(stream.isFinished)
            stream.end(Status.ok())
            assertEquals(emptyList<String>(), empty.await())
        }
}

internal object Strings {
    val codec: MessageCodec<String> = MessageCodec(String::encodeToByteArray, ByteArray::decodeToString, "test.String")
    val unary = Method("/test.Service/Unary", RpcKind.UNARY, codec, codec)
    val serverStream = Method("/test.Service/ServerStream", RpcKind.SERVER_STREAMING, codec, codec)
    val clientStream = Method("/test.Service/ClientStream", RpcKind.CLIENT_STREAMING, codec, codec)
    val bidirectional = Method("/test.Service/Bidi", RpcKind.BIDIRECTIONAL_STREAMING, codec, codec)
}

/** Echoes unary calls, and leaves streaming ones to the test. */
internal class FakeTransport(
    override val messageValidator: MessageValidator? = null,
) : RpcTransport {
    val unaryRequests = mutableListOf<String>()
    val streams = mutableListOf<FakeStream>()

    /** Called with each stream when it opens. */
    var opened: (FakeStream) -> Unit = {}

    override suspend fun unary(
        method: Method<*, *>,
        request: ByteArray,
        options: CallOptions,
    ): UnaryResponse {
        unaryRequests += request.decodeToString()
        return UnaryResponse(request)
    }

    override fun open(
        method: Method<*, *>,
        request: ByteArray?,
        options: CallOptions,
    ): RpcStream = FakeStream(request?.decodeToString()).also(streams::add).also(opened)
}

internal class FakeStream(
    val request: String?,
) : RpcStream {
    val sent = mutableListOf<String>()
    val headers = CompletableDeferred<Metadata>()
    var isFinished = false
    var isClosed = false
    private val ended = CompletableDeferred<Status>()
    private val responses = Channel<ByteArray>(Channel.UNLIMITED)

    fun respond(message: String) {
        headers.complete(Metadata.EMPTY)
        responses.trySend(message.encodeToByteArray())
    }

    fun end(status: Status) {
        headers.complete(Metadata.EMPTY)
        ended.complete(status)
        responses.close()
    }

    override suspend fun send(
        message: ByteArray,
        options: MessageOptions,
    ): Boolean {
        if (ended.isCompleted || isFinished) return false
        sent += message.decodeToString()
        return true
    }

    override fun closeSend() {
        isFinished = true
    }

    override suspend fun headers(): Metadata = headers.await()

    override suspend fun receive(): TimedMessage<ByteArray>? {
        responses.receiveCatching().getOrNull()?.let { return TimedMessage(it, null) }
        val status = ended.await()
        if (!status.isOk) throw TrevRpcException(status)
        return null
    }

    override suspend fun status(): Status = ended.await()

    override fun supersede(filters: List<SupersedeFilter>) = Unit

    override fun setPriority(priority: Priority) = Unit

    override fun close() {
        isClosed = true
        end(Status.cancelled("closed"))
    }
}
