package zip.trev.trevrpc.interop.bench

import trevrpc.interop.v1.Interop.EchoRequest
import trevrpc.interop.v1.Interop.EchoResponse
import trevrpc.interop.v1.Interop.LogRecord

/** The payloads the Android client runs, as `--payload` names them; see bench/README.md. */
val BENCH_PAYLOADS = listOf("repeat", "structured")

/** The scenarios that run the structured payload: the four Echo calls, whose requests and responses carry it. */
val STRUCTURED_SCENARIOS = listOf("unary", "server-stream", "client-stream", "bidi")

/** How many messages [payloadBytes] measures. */
const val PAYLOAD_SAMPLE_MESSAGES = 100

/** The generator seed of worker 0 (bench/payload.py's `WORKER_SEED`); worker i uses it plus i. */
const val WORKER_SEED = 0x9E3779B97F4A7C15uL

/** The `ts` of the first record, before its jitter. */
private const val BASE_TIMESTAMP_MS = 1_790_000_000_000L

// The value lists records draw from, as in bench/payload.py.
private val SERVICES = listOf("checkout", "cart", "payments", "inventory", "search", "auth", "gateway", "notifier")
private val REGIONS = listOf("us-east-1", "us-west-2", "eu-west-1", "eu-central-1", "ap-southeast-1")
private val METHODS = listOf("GET", "POST", "PUT", "DELETE")
private val ROUTES =
    listOf("/api/v1/orders", "/api/v1/orders/{id}", "/api/v1/cart", "/api/v1/users/{id}", "/api/v1/search", "/healthz")
private val STATUSES = listOf(200, 200, 200, 200, 200, 201, 204, 400, 404, 500)
private const val HEX = "0123456789abcdef"
private const val TRACE_LENGTH = 32

/**
 * What one request carries: [text] in `EchoRequest.message` for the repeat payload, or [records]
 * in `EchoRequest.records` for the structured one.
 */
class BenchMessage(
    val text: String,
    val records: List<LogRecord> = emptyList(),
) {
    private var cached: EchoRequest? = null

    /** The `EchoRequest` that carries this message, asking for [count] echoes where the call does. */
    fun echoRequest(count: Int = 0): EchoRequest {
        cached?.let { if (it.count == count) return it }
        return EchoRequest
            .newBuilder()
            .setMessage(text)
            .addAllRecords(records)
            .setCount(count)
            .build()
            .also { cached = it }
    }

    /** Throws [BenchException] unless [response] echoes this message: as many bytes of message and records. */
    fun checkEcho(response: EchoResponse) {
        if (response.message.length != text.length || response.recordsCount != records.size) {
            throw BenchException(
                "response has ${response.message.length} bytes and ${response.recordsCount} records, " +
                    "want ${text.length} and ${records.size}",
            )
        }
    }
}

/** Supplies the payload of every request one worker sends. */
fun interface BenchPayload {
    /** The payload of the next request. */
    fun next(): BenchMessage
}

/** The repeat payload: [size] times the letter x, the same in every request. */
class RepeatPayload(
    size: Int,
) : BenchPayload {
    private val message = BenchMessage("x".repeat(size))

    override fun next(): BenchMessage = message
}

/** A payload that sends [message] every time, such as the validation scenarios' message. */
fun fixedPayload(message: String): BenchPayload {
    val fixed = BenchMessage(message)
    return BenchPayload { fixed }
}

/** One generated log record: bench/payload.py's `Record`. */
class Record(
    val ts: Long,
    val service: String,
    val region: String,
    val method: String,
    val route: String,
    val status: Int,
    val latencyMs: Int,
    val trace: String,
    val user: Int,
) {
    /** Appends the record as a line of `records` text: a JSON object and a newline. */
    fun appendLine(out: StringBuilder): StringBuilder =
        out
            .append("{\"ts\":")
            .append(ts)
            .append(",\"service\":\"")
            .append(service)
            .append("\",\"region\":\"")
            .append(region)
            .append("\",\"method\":\"")
            .append(method)
            .append("\",\"route\":\"")
            .append(route)
            .append("\",\"status\":")
            .append(status)
            .append(",\"latency_ms\":")
            .append(latencyMs)
            .append(",\"trace\":\"")
            .append(trace)
            .append("\",\"user\":")
            .append(user)
            .append("}\n")

    /** The record as the `LogRecord` of a structured message. */
    fun toMessage(): LogRecord =
        LogRecord
            .newBuilder()
            .setTs(ts)
            .setService(service)
            .setRegion(region)
            .setMethod(method)
            .setRoute(route)
            .setStatus(status)
            .setLatencyMs(latencyMs)
            .setTrace(trace)
            .setUser(user)
            .build()
}

/** The generator of bench/payload.py's records, record for record: an xorshift64 state. */
class Records(
    seed: ULong,
) {
    private var state = seed

    /** The number of records generated so far. */
    private var count = 0L

    private fun step(): ULong {
        var x = state
        x = x xor (x shl 13)
        x = x xor (x shr 7)
        x = x xor (x shl 17)
        state = x
        return x
    }

    private fun between(
        low: Int,
        high: Int,
    ): Int = low + (step() % (high - low + 1).toULong()).toInt()

    private fun <T> pick(values: List<T>): T = values[(step() % values.size.toULong()).toInt()]

    /** The next record, its fields drawn in order. */
    fun next(): Record {
        val ts = BASE_TIMESTAMP_MS + count * 13 + between(0, 12)
        count++
        val service = pick(SERVICES)
        val region = pick(REGIONS)
        val method = pick(METHODS)
        val route = pick(ROUTES)
        val status = pick(STATUSES)
        val latencyMs = between(1, 2000)
        val trace = CharArray(TRACE_LENGTH) { HEX[(step() % 16uL).toInt()] }
        val user = between(1, 1_000_000)
        return Record(ts, service, region, method, route, status, latencyMs, String(trace), user)
    }

    /** The text of the record being measured by [structured]. */
    private val line = StringBuilder()

    /**
     * The next structured message: the records whose lines fit in [size] bytes of records text,
     * and at least one. The first record that does not fit is drawn and discarded.
     */
    fun structured(size: Int): List<Record> {
        val kept = ArrayList<Record>()
        var length = 0
        while (true) {
            val record = next()
            line.setLength(0)
            length += record.appendLine(line).length
            if (kept.isNotEmpty() && length > size) return kept
            kept.add(record)
        }
    }
}

/**
 * The structured payload of bench/README.md: the records of bench/payload.py as typed fields, as
 * many whole records as fit in [size] bytes of records text, and at least one. The first record
 * that does not fit is drawn and discarded; the next message starts with a new record.
 */
class StructuredPayload(
    private val size: Int,
    worker: Int = 0,
) : BenchPayload {
    private val records = Records(WORKER_SEED + worker.toULong())

    override fun next(): BenchMessage = BenchMessage("", records.structured(size).map(Record::toMessage))
}

/** The payload of worker number [worker], from 0, of the kind `payload` names (see [BENCH_PAYLOADS]). */
fun newBenchPayload(
    payload: String,
    size: Int,
    worker: Int,
): BenchPayload =
    when (payload) {
        "repeat" -> RepeatPayload(size)
        "structured" -> StructuredPayload(size, worker)
        else -> throw IllegalArgumentException("unknown payload $payload")
    }

/**
 * The result's `payload_bytes`: the mean encoded size of an `EchoRequest` that carries only the
 * payload, over the first [PAYLOAD_SAMPLE_MESSAGES] messages of a fresh worker 0 payload.
 */
fun payloadBytes(
    payload: String,
    size: Int,
): Double {
    val source = newBenchPayload(payload, size, 0)
    var total = 0L
    repeat(PAYLOAD_SAMPLE_MESSAGES) { total += source.next().echoRequest().serializedSize }
    return total.toDouble() / PAYLOAD_SAMPLE_MESSAGES
}
