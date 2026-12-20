package main

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"

	"google.golang.org/protobuf/proto"
)

// TestRecordsPayloadMatchesTheReference checks the generator against
// bench/payload.py: the SHA-256 of the messages of sizes 64, 256, 1024 and 4096
// in order from worker 0's seed.
func TestRecordsPayloadMatchesTheReference(t *testing.T) {
	const golden = "1414f2e3835a891eecc8579d6736157e456eee7f4f3547b5a326b48f625a8a98"
	payload := &recordsPayload{records: newRecords(0)}
	digest := sha256.New()
	for _, size := range []int{64, 256, 1024, 4096} {
		payload.size = size
		message := payload.next().text
		if len(message) != size {
			t.Fatalf("message has %d bytes, want %d", len(message), size)
		}
		digest.Write([]byte(message))
	}
	if got := hex.EncodeToString(digest.Sum(nil)); got != golden {
		t.Fatalf("records digest %s, want %s", got, golden)
	}
}

// TestStructuredPayloadMatchesTheReference checks the structured generator
// against bench/payload.py's STRUCTURED_GOLDEN_SHA256: the SHA-256 of the
// messages of sizes 64, 256, 1024 and 4096 in order from worker 0's seed, each
// as its records' lines and an empty line.
func TestStructuredPayloadMatchesTheReference(t *testing.T) {
	const golden = "5c1aa5815d5e53e98e6ded378e9e1f037f778077b83c116fa064b0d641c1bd6c"
	payload := &structuredPayload{records: newRecords(0)}
	digest := sha256.New()
	for _, size := range []int{64, 256, 1024, 4096} {
		payload.size = size
		message := payload.next()
		if message.text != "" || len(message.records) == 0 {
			t.Fatalf("message %+v carries text or no records", message)
		}
		for _, record := range message.records {
			line := logRecord{
				ts: record.Ts, service: record.Service, region: record.Region, method: record.Method, route: record.Route,
				status: record.Status, latencyMS: record.LatencyMs, user: record.User,
			}
			copy(line.trace[:], record.Trace)
			digest.Write(line.appendLine(nil))
		}
		digest.Write([]byte("\n"))
	}
	if got := hex.EncodeToString(digest.Sum(nil)); got != golden {
		t.Fatalf("structured digest %s, want %s", got, golden)
	}
}

func TestPayloadsDifferPerWorkerAndPerMessage(t *testing.T) {
	first := newBenchPayload("records", 256, 0)
	second := newBenchPayload("records", 256, 1)
	a, b := first.next(), first.next()
	if a.text == b.text || a.text == second.next().text {
		t.Fatal("records messages repeat")
	}
	structured := newBenchPayload("structured", 256, 0)
	c, d := structured.next(), structured.next()
	if proto.Equal(c.echoRequest(), d.echoRequest()) || proto.Equal(c.echoRequest(), newBenchPayload("structured", 256, 1).next().echoRequest()) {
		t.Fatal("structured messages repeat")
	}
	repeat := newBenchPayload("repeat", 4, 0)
	if repeat.next().text != "xxxx" || repeat.next().text != "xxxx" {
		t.Fatal("repeat payload is not x repeated")
	}
}

// TestPayloadBytesIsTheEncodedRequest checks payload_bytes: a text payload's
// is its message field, tag and length included, and a structured one's
// grows with the size, to about half the records text it stands for.
func TestPayloadBytesIsTheEncodedRequest(t *testing.T) {
	if got := payloadBytes("repeat", 64); got != 66 {
		t.Errorf("repeat payload_bytes = %g, want 66", got)
	}
	if got := payloadBytes("records", 1024); got != 1027 {
		t.Errorf("records payload_bytes = %g, want 1027", got)
	}
	small, large := payloadBytes("structured", 64), payloadBytes("structured", 4096)
	if !(small > 0 && small < large && large < 4096) {
		t.Errorf("structured payload_bytes = %g at 64 and %g at 4096, want 0 < small < large < 4096", small, large)
	}
}
