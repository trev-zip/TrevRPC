// The messages of the requests, as --payload makes them: the same generator as the TrevRPC Swift
// bench client's (trevrpc-swift/interop/BenchMeasure.swift) and bench/payload.py, duplicated
// because this package does not depend on TrevRPC. Tests check it against the reference digests.

import Foundation
import SwiftProtobuf

typealias LogRecord = Trevrpc_Interop_V1_LogRecord

/// What one request carries as its payload: `EchoRequest.message` for the repeat and records
/// payloads, `EchoRequest.records` for the structured one.
struct BenchMessage {
    var text = ""
    var records: [LogRecord] = []

    /// The EchoRequest that carries the payload, asking for `count` echoes if it is a server
    /// stream's.
    func echoRequest(count: Int = 0) -> EchoRequest {
        var request = EchoRequest()
        request.message = text
        request.records = records
        request.count = UInt32(count)
        return request
    }

    /// Throws unless `response` echoes the payload: the same number of bytes of message and of
    /// records.
    func checkEcho(_ response: some EchoedMessage) throws {
        let (bytes, echoed) = (response.echoedBytes, response.echoedRecords)
        guard bytes == text.utf8.count, echoed == records.count else {
            throw BenchFailure(
                description:
                    "response has \(bytes) bytes and \(echoed) records, want \(text.utf8.count) and \(records.count)"
            )
        }
    }
}

/// A response of either API, gRPC's EchoResponse or the JSON API's, which checkEcho compares with
/// what was sent.
protocol EchoedMessage {
    /// The bytes of the echoed message.
    var echoedBytes: Int { get }
    /// How many records it echoed.
    var echoedRecords: Int { get }
}

extension EchoResponse: EchoedMessage {
    var echoedBytes: Int { message.utf8.count }
    var echoedRecords: Int { records.count }
}

/// What requests carry, one request after another.
protocol BenchPayload {
    mutating func next() -> BenchMessage
}

/// The letter x, `size` times, in every request.
struct RepeatPayload: BenchPayload {
    let message: String

    init(size: Int) {
        message = String(repeating: "x", count: size)
    }

    func next() -> BenchMessage { BenchMessage(text: message) }
}

/// The generator of bench/payload.py's records, record for record: an xorshift64 state and the
/// draws of one record, which the records and structured payloads write as they need.
struct RecordGenerator {
    static let workerSeed: UInt64 = 0x9E37_79B9_7F4A_7C15
    static let services = ["checkout", "cart", "payments", "inventory", "search", "auth", "gateway", "notifier"]
    static let regions = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1", "ap-southeast-1"]
    static let methods = ["GET", "POST", "PUT", "DELETE"]
    static let routes = [
        "/api/v1/orders", "/api/v1/orders/{id}", "/api/v1/cart", "/api/v1/users/{id}", "/api/v1/search", "/healthz",
    ]
    static let statuses: [UInt64] = [200, 200, 200, 200, 200, 201, 204, 400, 404, 500]
    private static let hex = Array("0123456789abcdef".utf8)
    private static let baseTimestamp: UInt64 = 1_790_000_000_000

    /// One record as the generator drew it: the lists' fields as indexes into them. Its trace is
    /// in `RecordGenerator.trace`, until the next draw.
    struct Draw {
        var ts: UInt64
        var service: Int
        var region: Int
        var method: Int
        var route: Int
        var status: UInt64
        var latencyMs: UInt64
        var user: UInt64
    }

    var state: UInt64
    private var count: UInt64 = 0
    /// The 32 hex digits of the last record's trace, drawn into a buffer of its own so that a
    /// draw allocates nothing.
    private(set) var trace = [UInt8](repeating: 0, count: 32)

    init(state: UInt64) {
        self.state = state
    }

    private mutating func step() -> UInt64 {
        var x = state
        x ^= x << 13
        x ^= x >> 7
        x ^= x << 17
        state = x
        return x
    }

    private mutating func between(_ low: UInt64, _ high: UInt64) -> UInt64 {
        low + step() % (high - low + 1)
    }

    private mutating func pick(_ count: Int) -> Int {
        Int(step() % UInt64(count))
    }

    /// Draws the next record.
    mutating func next() -> Draw {
        let ts = Self.baseTimestamp + count * 13 + between(0, 12)
        count += 1
        let service = pick(Self.services.count)
        let region = pick(Self.regions.count)
        let method = pick(Self.methods.count)
        let route = pick(Self.routes.count)
        let status = Self.statuses[pick(Self.statuses.count)]
        let latencyMs = between(1, 2000)
        for index in trace.indices {
            trace[index] = Self.hex[pick(16)]
        }
        let user = between(1, 1_000_000)
        return Draw(
            ts: ts, service: service, region: region, method: method, route: route, status: status,
            latencyMs: latencyMs, user: user)
    }

    /// The record as the LogRecord of a structured message.
    func logRecord(_ draw: Draw) -> LogRecord {
        var record = LogRecord()
        record.ts = draw.ts
        record.service = Self.services[draw.service]
        record.region = Self.regions[draw.region]
        record.method = Self.methods[draw.method]
        record.route = Self.routes[draw.route]
        record.status = UInt32(draw.status)
        record.latencyMs = UInt32(draw.latencyMs)
        record.trace = String(decoding: trace, as: UTF8.self)
        record.user = UInt32(draw.user)
        return record
    }
}

/// Appends records to a byte buffer as lines of records text: a JSON object and a newline.
struct RecordLines {
    private static let services = RecordGenerator.services.map { Array($0.utf8) }
    private static let regions = RecordGenerator.regions.map { Array($0.utf8) }
    private static let methods = RecordGenerator.methods.map { Array($0.utf8) }
    private static let routes = RecordGenerator.routes.map { Array($0.utf8) }

    var buffer: [UInt8] = []

    /// Appends the line of the record `generator` has just drawn as `draw`.
    mutating func append(_ draw: RecordGenerator.Draw, trace: [UInt8]) {
        append(#"{"ts":"#)
        appendDecimal(draw.ts)
        append(#","service":""#)
        buffer += Self.services[draw.service]
        append(#"","region":""#)
        buffer += Self.regions[draw.region]
        append(#"","method":""#)
        buffer += Self.methods[draw.method]
        append(#"","route":""#)
        buffer += Self.routes[draw.route]
        append(#"","status":"#)
        appendDecimal(draw.status)
        append(#","latency_ms":"#)
        appendDecimal(draw.latencyMs)
        append(#","trace":""#)
        buffer += trace
        append(#"","user":"#)
        appendDecimal(draw.user)
        append("}\n")
    }

    private mutating func append(_ text: StaticString) {
        text.withUTF8Buffer { buffer += $0 }
    }

    private mutating func appendDecimal(_ value: UInt64) {
        var digits:
            (
                UInt8, UInt8, UInt8, UInt8, UInt8, UInt8, UInt8, UInt8, UInt8, UInt8,
                UInt8, UInt8, UInt8, UInt8, UInt8, UInt8, UInt8, UInt8, UInt8, UInt8
            ) =
                (0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0)
        var count = 0
        var rest = value
        withUnsafeMutableBytes(of: &digits) { out in
            repeat {
                out[count] = UInt8(ascii: "0") + UInt8(rest % 10)
                rest /= 10
                count += 1
            } while rest > 0
            for index in stride(from: count - 1, through: 0, by: -1) {
                buffer.append(out[index])
            }
        }
    }
}

/// New log records for every request, cut to `size` bytes, as bench/payload.py generates them byte
/// for byte.
struct RecordsPayload: BenchPayload {
    static let workerSeed = RecordGenerator.workerSeed

    var size: Int
    private var generator: RecordGenerator
    private var lines = RecordLines()

    init(state: UInt64, size: Int) {
        generator = RecordGenerator(state: state)
        self.size = size
    }

    /// The payload of worker `worker`, from its own seed.
    init(worker: Int, size: Int) {
        self.init(state: Self.workerSeed &+ UInt64(worker), size: size)
    }

    mutating func next() -> BenchMessage {
        lines.buffer.removeAll(keepingCapacity: true)
        while lines.buffer.count < size {
            lines.append(generator.next(), trace: generator.trace)
        }
        return BenchMessage(text: String(decoding: lines.buffer[..<size], as: UTF8.self))
    }
}

/// The structured payload of bench/README.md: bench/payload.py's records as typed fields, as many
/// whole records as fit in `size` bytes of records text, and at least one. The record that does
/// not fit is drawn and discarded, and the next message starts a new record.
struct StructuredPayload: BenchPayload {
    var size: Int
    private var generator: RecordGenerator
    /// Holds the text of the record being measured.
    private var line = RecordLines()

    init(state: UInt64, size: Int) {
        generator = RecordGenerator(state: state)
        self.size = size
    }

    /// The payload of worker `worker`, from its own seed.
    init(worker: Int, size: Int) {
        self.init(state: RecordGenerator.workerSeed &+ UInt64(worker), size: size)
    }

    mutating func next() -> BenchMessage {
        var records: [LogRecord] = []
        var length = 0
        while true {
            let draw = generator.next()
            line.buffer.removeAll(keepingCapacity: true)
            line.append(draw, trace: generator.trace)
            length += line.buffer.count
            if !records.isEmpty && length > size { return BenchMessage(records: records) }
            records.append(generator.logRecord(draw))
        }
    }
}

/// The payload `kind` of worker `worker`, `size` bytes long.
func newPayload(_ kind: String, size: Int, worker: Int) -> any BenchPayload {
    switch kind {
    case "records": RecordsPayload(worker: worker, size: size)
    case "structured": StructuredPayload(worker: worker, size: size)
    default: RepeatPayload(size: size)
    }
}

/// How many messages `payloadBytes` measures.
let payloadSampleMessages = 100

/// The result's payload_bytes: the mean encoded size of an EchoRequest that carries only the
/// payload, over the first `payloadSampleMessages` messages of worker 0. It measures a payload of
/// its own, outside the measured window.
func payloadBytes(_ kind: String, size: Int) throws -> Double {
    var payload = newPayload(kind, size: size, worker: 0)
    var total = 0
    for _ in 0..<payloadSampleMessages {
        do {
            total += try payload.next().echoRequest().serializedData().count
        } catch {
            throw BenchFailure(description: "encoding a request: \(error)")
        }
    }
    return Double(total) / Double(payloadSampleMessages)
}
