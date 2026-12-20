package main

import (
	"fmt"
	"strconv"
	"strings"

	"google.golang.org/protobuf/proto"

	"trev.zip/llc/trevrpc/bench/baseline/go/echopb"
)

// benchPayload supplies the payload of every request one worker sends; see
// --payload in bench/README.md. It is the same generator as the TrevRPC Go
// bench client's, duplicated because this module does not depend on
// trevrpc-go.
type benchPayload interface {
	// next returns the payload of the next request.
	next() benchMessage
}

// benchMessage is the payload of one request: EchoRequest.message for the
// repeat and records payloads, EchoRequest.records for the structured one.
type benchMessage struct {
	text    string
	records []*echopb.LogRecord
}

// echoRequest returns the EchoRequest that carries m.
func (m benchMessage) echoRequest() *echopb.EchoRequest {
	return &echopb.EchoRequest{Message: m.text, Records: m.records}
}

// checkEcho returns an error unless response echoes m: the same number of
// bytes of message and of records.
func (m benchMessage) checkEcho(response *echopb.EchoResponse) error {
	if len(response.Message) != len(m.text) || len(response.Records) != len(m.records) {
		return fmt.Errorf("response has %d bytes and %d records, want %d and %d",
			len(response.Message), len(response.Records), len(m.text), len(m.records))
	}
	return nil
}

// benchPayloads are the --payload values.
var benchPayloads = []string{"repeat", "records", "structured"}

// structuredScenarios are the scenarios that run the structured payload: the
// four Echo calls, whose requests and responses carry it.
var structuredScenarios = []string{"unary", "server-stream", "client-stream", "bidi"}

// newBenchPayload returns the payload of worker number worker, from 0.
func newBenchPayload(kind string, size, worker int) benchPayload {
	switch kind {
	case "records":
		return &recordsPayload{records: newRecords(worker), size: size}
	case "structured":
		return &structuredPayload{records: newRecords(worker), size: size}
	}
	return repeatPayload(strings.Repeat("x", size))
}

// payloadSampleMessages is how many messages payloadBytes measures.
const payloadSampleMessages = 100

// payloadBytes returns the result's payload_bytes: the mean encoded size of
// an EchoRequest that carries only the payload, over the first
// payloadSampleMessages messages of worker 0. It measures a payload of its
// own, outside the measured window.
func payloadBytes(kind string, size int) float64 {
	payload := newBenchPayload(kind, size, 0)
	total := 0
	for range payloadSampleMessages {
		total += proto.Size(payload.next().echoRequest())
	}
	return float64(total) / payloadSampleMessages
}

// repeatPayload is the repeat payload: the same size letters x in every
// request.
type repeatPayload string

func (p repeatPayload) next() benchMessage { return benchMessage{text: string(p)} }

// recordsWorkerSeed is the generator seed of worker 0; worker i uses it plus
// i.
const recordsWorkerSeed = 0x9E3779B97F4A7C15

// The value lists records draw from, as in bench/payload.py.
var (
	recordServices = []string{"checkout", "cart", "payments", "inventory", "search", "auth", "gateway", "notifier"}
	recordRegions  = []string{"us-east-1", "us-west-2", "eu-west-1", "eu-central-1", "ap-southeast-1"}
	recordMethods  = []string{"GET", "POST", "PUT", "DELETE"}
	recordRoutes   = []string{"/api/v1/orders", "/api/v1/orders/{id}", "/api/v1/cart", "/api/v1/users/{id}", "/api/v1/search", "/healthz"}
	recordStatuses = []uint32{200, 200, 200, 200, 200, 201, 204, 400, 404, 500}
)

// recordsBaseTimestampMS is the ts of the first record, before its jitter.
const recordsBaseTimestampMS = 1_790_000_000_000

// records is the generator of bench/payload.py's records, record for record.
type records struct {
	state uint64
	// count is the number of records generated so far.
	count uint64
}

func newRecords(worker int) records {
	return records{state: recordsWorkerSeed + uint64(worker)}
}

// step advances the xorshift64 state and returns it.
func (r *records) step() uint64 {
	x := r.state
	x ^= x << 13
	x ^= x >> 7
	x ^= x << 17
	r.state = x
	return x
}

func (r *records) between(low, high uint64) uint64 {
	return low + r.step()%(high-low+1)
}

func pick[T any](r *records, values []T) T {
	return values[r.step()%uint64(len(values))]
}

// logRecord is one generated record, kept off the heap until a message needs
// it.
type logRecord struct {
	ts                             uint64
	service, region, method, route string
	status, latencyMS, user        uint32
	trace                          [32]byte
}

// next generates the next record.
func (r *records) next() logRecord {
	var record logRecord
	record.ts = recordsBaseTimestampMS + r.count*13 + r.between(0, 12)
	r.count++
	record.service = pick(r, recordServices)
	record.region = pick(r, recordRegions)
	record.method = pick(r, recordMethods)
	record.route = pick(r, recordRoutes)
	record.status = pick(r, recordStatuses)
	record.latencyMS = uint32(r.between(1, 2000))
	for i := range record.trace {
		record.trace[i] = "0123456789abcdef"[r.step()%16]
	}
	record.user = uint32(r.between(1, 1_000_000))
	return record
}

// appendLine appends the record as a line of records text: a JSON object and
// a newline.
func (l *logRecord) appendLine(b []byte) []byte {
	b = append(b, `{"ts":`...)
	b = strconv.AppendUint(b, l.ts, 10)
	b = append(b, `,"service":"`...)
	b = append(b, l.service...)
	b = append(b, `","region":"`...)
	b = append(b, l.region...)
	b = append(b, `","method":"`...)
	b = append(b, l.method...)
	b = append(b, `","route":"`...)
	b = append(b, l.route...)
	b = append(b, `","status":`...)
	b = strconv.AppendUint(b, uint64(l.status), 10)
	b = append(b, `,"latency_ms":`...)
	b = strconv.AppendUint(b, uint64(l.latencyMS), 10)
	b = append(b, `,"trace":"`...)
	b = append(b, l.trace[:]...)
	b = append(b, `","user":`...)
	b = strconv.AppendUint(b, uint64(l.user), 10)
	return append(b, "}\n"...)
}

// message returns the record as the LogRecord of a structured message.
func (l *logRecord) message() *echopb.LogRecord {
	return &echopb.LogRecord{
		Ts: l.ts, Service: l.service, Region: l.region, Method: l.method, Route: l.route,
		Status: l.status, LatencyMs: l.latencyMS, Trace: string(l.trace[:]), User: l.user,
	}
}

// recordsPayload is the records payload of bench/README.md, generated byte for
// byte as bench/payload.py does: every message is new log records, cut to
// size bytes.
type recordsPayload struct {
	records records
	size    int
	buf     []byte
}

func (p *recordsPayload) next() benchMessage {
	p.buf = p.buf[:0]
	for len(p.buf) < p.size {
		record := p.records.next()
		p.buf = record.appendLine(p.buf)
	}
	return benchMessage{text: string(p.buf[:p.size])}
}

// structuredPayload is the structured payload of bench/README.md: the
// records of bench/payload.py as typed fields, as many whole records as fit
// in size bytes of records text, and at least one. The record that does not
// fit is discarded.
type structuredPayload struct {
	records records
	size    int
	// line holds the text of the record being measured.
	line []byte
}

func (p *structuredPayload) next() benchMessage {
	var messages []*echopb.LogRecord
	length := 0
	for {
		record := p.records.next()
		p.line = record.appendLine(p.line[:0])
		length += len(p.line)
		if len(messages) > 0 && length > p.size {
			return benchMessage{records: messages}
		}
		messages = append(messages, record.message())
	}
}
