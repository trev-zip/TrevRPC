package zip.trev.trevrpc

import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.util.concurrent.atomic.AtomicInteger

class ValidatorTest {
    /** The detail a [rejectingEmpty] rejection carries, so tests can tell it arrives unchanged. */
    private val detail = StatusDetail("test.Rejection", byteArrayOf(1, 2, 3))

    /** Rejects empty strings with INVALID_ARGUMENT and [detail]; counts how often it is asked for a function. */
    private class RejectingEmpty(
        private val detail: StatusDetail,
    ) : RequestValidator {
        val asked = AtomicInteger()

        override fun <T : Any> validateFunc(messageClass: Class<T>): ((T) -> Unit)? {
            asked.incrementAndGet()
            if (messageClass != String::class.java) return null
            return { message ->
                if ((message as String).isEmpty()) {
                    throw TrevRpcException(Status(Code.INVALID_ARGUMENT, "empty request", details = listOf(detail)))
                }
            }
        }
    }

    private fun rejectingEmpty() = RejectingEmpty(detail)

    private fun transport(validator: RequestValidator) = FakeTransport(MessageValidator(validator))

    @Test
    fun `a request the validator rejects is not sent`() =
        runBlocking {
            val validator = rejectingEmpty()
            val transport = transport(validator)
            val client = Client(transport)

            assertEquals("x", client.unary(Strings.unary, "x"))
            val unary = assertThrows<TrevRpcException> { client.unary(Strings.unary, "") }
            assertEquals(Code.INVALID_ARGUMENT, unary.status.code)
            assertEquals("empty request", unary.status.message)
            assertEquals(listOf(detail), unary.status.details)
            assertThrows<TrevRpcException> { client.serverStreaming(Strings.serverStream, "").toList() }
            assertThrows<TrevRpcException> { client.openServerStreaming(Strings.serverStream, "") }

            assertEquals(listOf("x"), transport.unaryRequests)
            assertEquals(0, transport.streams.size)
            // It was asked once for String.
            assertEquals(1, validator.asked.get())
        }

    @Test
    fun `a call goes on after a streamed request the validator rejects`() =
        runBlocking {
            val transport = transport(rejectingEmpty())
            val call = Client(transport).openBidirectionalStreaming(Strings.bidirectional)
            call.send("a")
            assertEquals(Code.INVALID_ARGUMENT, assertThrows<TrevRpcException> { call.send("") }.status.code)
            assertThrows<TrevRpcException> { call.sendAll(flowOf("b", "", "c")) }
            call.send("d")
            assertEquals(listOf("a", "b", "d"), transport.streams.single().sent)
        }

    @Test
    fun `the calls that send for the caller fail with the rejection`() =
        runBlocking {
            val client = Client(transport(rejectingEmpty()))
            val upload = assertThrows<TrevRpcException> { client.clientStreaming(Strings.clientStream, flowOf("a", "", "b")) }
            assertEquals(listOf(detail), upload.status.details)
            val bidi = assertThrows<TrevRpcException> { client.bidirectionalStreaming(Strings.bidirectional, flowOf("a", "")).toList() }
            assertEquals(Code.INVALID_ARGUMENT, bidi.status.code)
        }

    @Test
    fun `a class the validator does not check is never invalid and costs one question`() {
        val validator = rejectingEmpty()
        val messages = MessageValidator(validator)
        repeat(3) { messages.validate(byteArrayOf()) }
        repeat(3) { messages.validate(42) }
        assertEquals(2, validator.asked.get())
    }

    @Test
    fun `any other exception the function throws is INVALID_ARGUMENT with it as the cause`() {
        val cause = IllegalArgumentException("name is too long")
        val messages =
            MessageValidator(
                object : RequestValidator {
                    override fun <T : Any> validateFunc(messageClass: Class<T>): ((T) -> Unit) = { throw cause }
                },
            )
        val error = assertThrows(TrevRpcException::class.java) { messages.validate("request") }
        assertEquals(Code.INVALID_ARGUMENT, error.status.code)
        assertEquals("name is too long", error.status.message)
        assertSame(cause, error.cause)

        val unnamed =
            MessageValidator(
                object : RequestValidator {
                    override fun <T : Any> validateFunc(messageClass: Class<T>): ((T) -> Unit) = { throw IllegalStateException() }
                },
            )
        assertEquals("java.lang.IllegalStateException", assertThrows(TrevRpcException::class.java) { unnamed.validate("x") }.status.message)
    }

    @Test
    fun `a class whose rules cannot be enforced fails every call with INTERNAL and is asked about once`() =
        runBlocking {
            val asked = AtomicInteger()
            val cause = IllegalStateException("rule does not compile")
            val validator =
                object : RequestValidator {
                    override fun <T : Any> validateFunc(messageClass: Class<T>): ((T) -> Unit)? {
                        asked.incrementAndGet()
                        throw cause
                    }
                }
            val transport = transport(validator)
            val client = Client(transport)
            repeat(2) {
                val error = assertThrows<TrevRpcException> { client.unary(Strings.unary, "x") }
                assertEquals(Code.INTERNAL, error.status.code)
                assertEquals("cannot validate java.lang.String: rule does not compile", error.status.message)
                assertSame(cause, error.cause)
            }
            assertEquals(1, asked.get())
            assertEquals(0, transport.unaryRequests.size)
        }

    @Test
    fun `a TrevRpcException from validateFunc fails every call with its own status`() {
        val unavailable = TrevRpcException(Status(Code.FAILED_PRECONDITION, "rules not loaded yet"))
        val asked = AtomicInteger()
        val messages =
            MessageValidator(
                object : RequestValidator {
                    override fun <T : Any> validateFunc(messageClass: Class<T>): ((T) -> Unit)? {
                        asked.incrementAndGet()
                        throw unavailable
                    }
                },
            )
        repeat(2) { assertSame(unavailable, assertThrows(TrevRpcException::class.java) { messages.validate("x") }) }
        assertEquals(1, asked.get())
    }
}
