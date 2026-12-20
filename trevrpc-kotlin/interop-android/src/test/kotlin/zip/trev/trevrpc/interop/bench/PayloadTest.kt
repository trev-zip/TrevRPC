@file:OptIn(ExperimentalCoroutinesApi::class)

package zip.trev.trevrpc.interop.bench

import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import trevrpc.interop.v1.Interop.EchoRequest
import trevrpc.interop.v1.Interop.EchoResponse
import trevrpc.interop.v1.Interop.LogRecord
import java.security.MessageDigest

/** `payload.STRUCTURED_GOLDEN_SHA256` of bench/payload.py. */
private const val STRUCTURED_GOLDEN_SHA256 = "5c1aa5815d5e53e98e6ded378e9e1f037f778077b83c116fa064b0d641c1bd6c"

/** The record's line, as `Record.line()` of bench/payload.py writes it. */
private fun Record.text(): String = appendLine(StringBuilder()).toString()

private fun record(
    number: Int,
    user: Int = 1,
): LogRecord =
    LogRecord
        .newBuilder()
        .setTs(1_790_000_000_000L + number)
        .setService("cart")
        .setUser(user)
        .build()

class PayloadTest {
    @Test
    fun structuredMessagesMatchTheGoldenDigest() {
        val digest = MessageDigest.getInstance("SHA-256")
        val records = Records(WORKER_SEED)
        for (size in listOf(64, 256, 1024, 4096)) {
            for (record in records.structured(size)) digest.update(record.text().encodeToByteArray())
            digest.update("\n".encodeToByteArray())
        }

        assertEquals(STRUCTURED_GOLDEN_SHA256, digest.digest().joinToString("") { "%02x".format(it) })
    }

    @Test
    fun aMessageHoldsTheWholeRecordsThatFitAndAtLeastOne() {
        for (size in listOf(1, 64, 256, 1024, 4096)) {
            val generator = Records(WORKER_SEED)
            repeat(20) {
                val records = generator.structured(size)
                val length = records.sumOf { it.text().length }
                assertTrue(records.isNotEmpty(), "size $size")
                assertTrue(records.size == 1 || length <= size, "size $size has $length bytes of text")
            }
        }
        // A record comes to about 190 bytes of text: 64 and 256 are one, 1024 is five.
        assertEquals(listOf(1, 1, 5), listOf(64, 256, 1024).map { Records(WORKER_SEED).structured(it).size })
    }

    @Test
    fun theRecordThatDoesNotFitIsDiscardedAndTheNextMessageStartsANewOne() {
        val generator = Records(WORKER_SEED)
        val first = generator.structured(1024)
        val second = generator.structured(1024)
        // The records of one generator are numbered: the first message's, the discarded one, then the second's.
        val reference = Records(WORKER_SEED)
        val drawn = List(first.size + 1 + second.size) { reference.next() }

        assertEquals(drawn.take(first.size).map { it.text() }, first.map { it.text() })
        assertEquals(drawn.drop(first.size + 1).map { it.text() }, second.map { it.text() })
        assertNotEquals(first.first().text(), second.first().text())
    }

    @Test
    fun workersDrawRecordsOfTheirOwn() {
        assertNotEquals(
            Records(WORKER_SEED).structured(64).single().text(),
            Records(WORKER_SEED + 1uL).structured(64).single().text(),
        )
    }

    @Test
    fun aMessageCarriesTheRecordsAsTypedFields() {
        val record = Records(WORKER_SEED).structured(64).single()
        val message = StructuredPayload(64).next().records.single()

        assertEquals(
            LogRecord
                .newBuilder()
                .setTs(record.ts)
                .setService(record.service)
                .setRegion(record.region)
                .setMethod(record.method)
                .setRoute(record.route)
                .setStatus(record.status)
                .setLatencyMs(record.latencyMs)
                .setTrace(record.trace)
                .setUser(record.user)
                .build(),
            message,
        )
        assertEquals(32, message.trace.length)
        assertTrue(message.ts >= 1_790_000_000_000L)
        val request = StructuredPayload(64).next().echoRequest()
        assertEquals("", request.message)
        assertEquals(listOf(message), request.recordsList)
    }

    @Test
    fun theRepeatPayloadIsTheSameLettersEveryTime() {
        val payload = RepeatPayload(5)

        assertEquals("xxxxx", payload.next().text)
        assertEquals("xxxxx", payload.next().echoRequest().message)
        assertTrue(payload.next().records.isEmpty())
    }

    @Test
    fun payloadBytesIsTheEncodedSizeOfARequestThatCarriesOnlyThePayload() {
        // The tag and the length of the message field, and what the other Protobuf clients report.
        assertEquals(66.0, payloadBytes("repeat", 64))
        assertEquals(1027.0, payloadBytes("repeat", 1024))
        assertEquals(96.93, payloadBytes("structured", 64), 0.0)
        assertEquals(483.07, payloadBytes("structured", 1024), 0.0)
        assertEquals(payloadBytes("structured", 64), payloadBytes("structured", 64))
    }

    @Test
    fun anEchoMustHoldTheBytesAndTheRecordsOfItsRequest() {
        val message = BenchMessage("abc", listOf(record(1), record(2)))

        message.checkEcho(
            EchoResponse
                .newBuilder()
                .setMessage("xyz")
                .addAllRecords(listOf(record(1), record(2)))
                .build(),
        )
        val fewer =
            EchoResponse
                .newBuilder()
                .setMessage("abc")
                .addRecords(record(1))
                .build()
        assertEquals("response has 3 bytes and 1 records, want 3 and 2", assertThrows<BenchException> { message.checkEcho(fewer) }.message)
        assertThrows<BenchException> { message.checkEcho(EchoResponse.newBuilder().addAllRecords(message.records).build()) }
    }

    @Test
    fun theConfigRunsStructuredInTheEchoScenariosOnly() {
        for (scenario in STRUCTURED_SCENARIOS) {
            val config = BenchConfig.parse(mapOf("scenario" to scenario, "transport" to "http3", "payload" to "structured")::get)
            assertEquals("structured", config.payload, scenario)
        }
        assertEquals("repeat", BenchConfig.parse(mapOf("scenario" to "paced", "transport" to "http3")::get).payload)
        for (scenario in listOf("paced", "burst-stream", "validation-unary", "validation-client-stream")) {
            assertThrows<IllegalArgumentException>(scenario) {
                BenchConfig.parse(mapOf("scenario" to scenario, "transport" to "http3", "payload" to "structured")::get)
            }
        }
        // The records payload is for compression, which this client does not run.
        for (payload in listOf("records", "nothing")) {
            assertThrows<IllegalArgumentException>(payload) {
                BenchConfig.parse(mapOf("scenario" to "unary", "transport" to "http3", "payload" to payload)::get)
            }
        }
    }

    @Test
    fun theResultNamesThePayloadAndItsSize() =
        runTest {
            val clock = VirtualClock(testScheduler)
            for ((payload, bytes) in listOf("repeat" to "66.0", "structured" to "96.93")) {
                val config =
                    BenchConfig(
                        scenario = "unary",
                        transport = "http3",
                        payload = payload,
                        durationSeconds = 0.1,
                        warmupSeconds = 0.0,
                    )
                val measured = measure(config, listOf(OperationLoop(Scripted(listOf(10)), clock)), clock)

                val json = summarize(config, measured, 0)

                assertTrue(json.contains(""""payload_bytes":$bytes,"lost":0,"payload":"$payload","compression":"none""""), json)
            }
        }

    @Test
    fun structuredOperationsCheckTheRecordsOfEveryEcho() =
        runTest {
            val clock = VirtualClock(testScheduler)
            val moments = Moments(clock)
            val echo = FakeEcho()
            val operations =
                listOf(
                    UnaryOperation(echo::unary, StructuredPayload(1024)) { it.echoRequest() },
                    ServerStreamOperation(echo, StructuredPayload(1024), 3),
                    ClientStreamOperation(echo::clientStream, StructuredPayload(1024), 3) { it.echoRequest() },
                    BidiOperation(::echoBidi, StructuredPayload(1024), this),
                )
            for (operation in operations) {
                operation.run(moments)
                operation.close()
            }

            // A server that drops the records, or answers a client stream with the last request's only.
            val dropping =
                object : FakeEcho() {
                    override suspend fun unary(request: EchoRequest): EchoResponse =
                        EchoResponse.newBuilder().setMessage(request.message).build()

                    override suspend fun clientStream(requests: Flow<EchoRequest>): EchoResponse {
                        var last: EchoRequest? = null
                        requests.collect { last = it }
                        return EchoResponse
                            .newBuilder()
                            .addAllRecords(last?.recordsList.orEmpty())
                            .setIndex(3)
                            .build()
                    }
                }
            assertThrows<BenchException> { UnaryOperation(dropping::unary, StructuredPayload(1024)) { it.echoRequest() }.run(moments) }
            val error =
                assertThrows<BenchException> {
                    ClientStreamOperation(dropping::clientStream, StructuredPayload(1024), 3) { it.echoRequest() }.run(moments)
                }
            assertTrue(error.message!!.startsWith("response covers 3 messages, 0 bytes and 5 records, want 3, 0 and 15"), error.message)
        }

    @Test
    fun everyWorkerOfTheStructuredPayloadDrawsItsOwnRecords() =
        runTest {
            val clock = VirtualClock(testScheduler)
            val seen = mutableListOf<List<LogRecord>>()
            val echo =
                object : FakeEcho() {
                    override suspend fun unary(request: EchoRequest): EchoResponse {
                        seen += request.recordsList
                        return super.unary(request)
                    }
                }
            val config = BenchConfig(scenario = "unary", transport = "http3", concurrency = 2, size = 64, payload = "structured")
            for (workload in workloads(config, echo, this, clock)) {
                val start = clock.nanoTime()
                val window = Window(start, start + 15 * MS)
                workload.work(Tally(window), window)
            }

            assertEquals(
                2,
                seen
                    .map { it.first() }
                    .take(2)
                    .toSet()
                    .size,
            )
            // A worker's requests differ from each other.
            assertTrue(seen.distinct().size > 2, seen.toString())
        }
}

private fun echoBidi(requests: Flow<EchoRequest>): Flow<EchoResponse> =
    requests.map { request ->
        EchoResponse
            .newBuilder()
            .setMessage(request.message)
            .addAllRecords(request.recordsList)
            .build()
    }
