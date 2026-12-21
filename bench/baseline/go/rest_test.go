package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/tls"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"trev.zip/llc/trevrpc/bench/baseline/go/echopb"
)

// restServer serves the REST handler over TLS until the test ends, counting
// the connections it accepts and the HTTP versions of their requests.
type restServer struct {
	addr, ca    string
	connections atomic.Int64
	mu          sync.Mutex
	protos      map[string]int
}

func startRESTServer(t *testing.T) *restServer {
	t.Helper()
	certPath, keyPath := writeCert(t)
	certificate, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		t.Fatal(err)
	}
	lis, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &restServer{addr: lis.Addr().String(), ca: certPath, protos: make(map[string]int)}
	handler := newRESTHandler()
	srv := newHTTPServer(certificate, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		s.protos[r.Proto]++
		s.mu.Unlock()
		handler.ServeHTTP(w, r)
	}))
	srv.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			s.connections.Add(1)
		}
	}
	go func() { _ = srv.ServeTLS(lis, "", "") }()
	t.Cleanup(func() { _ = srv.Close() })
	return s
}

// TestRESTConnections checks that rest runs every worker over one HTTP/2
// connection, and that rest-h1 keeps a pool of at most one HTTP/1.1
// connection per worker, rather than opening new ones as net/http's default
// of two idle connections per host would.
func TestRESTConnections(t *testing.T) {
	const concurrency = 8
	for _, test := range []struct {
		transport      string
		proto          string
		maxConnections int64
	}{
		{restTransport, "HTTP/2.0", 1},
		{restH1Transport, "HTTP/1.1", concurrency},
	} {
		t.Run(test.transport, func(t *testing.T) {
			t.Parallel()
			srv := startRESTServer(t)
			args := []string{
				"bench", "--addr", srv.addr, "--ca", srv.ca, "--transport", test.transport,
				"--scenario", "unary", "--size", "100", "--concurrency", strconv.Itoa(concurrency),
				"--duration", "0.2", "--warmup", "0.05",
			}
			checkResult(t, benchLine(t, args...), test.transport, "unary", "repeat", concurrency, 0)
			if got := srv.connections.Load(); got < 1 || got > test.maxConnections {
				t.Errorf("the server accepted %d connections, want 1 to %d", got, test.maxConnections)
			}
			srv.mu.Lock()
			defer srv.mu.Unlock()
			if len(srv.protos) != 1 || srv.protos[test.proto] == 0 {
				t.Errorf("requests came over %v, want %s only", srv.protos, test.proto)
			}
		})
	}
}

// TestRESTClosedStreamFreesItsConnection checks that closing a rest-h1 server
// stream before its end frees its place in a pool of one connection, so that
// the next call gets a connection instead of waiting for one.
func TestRESTClosedStreamFreesItsConnection(t *testing.T) {
	srv := startRESTServer(t)
	cfg := benchConfig{addr: srv.addr, ca: srv.ca, serverName: "localhost", transport: restH1Transport, concurrency: 1, compression: "none"}
	tlsConfig, err := clientTLS(cfg)
	if err != nil {
		t.Fatal(err)
	}
	conn := newREST(cfg, tlsConfig)
	defer conn.close()
	stream, err := conn.client.ServerStream(t.Context(), &echopb.EchoRequest{Message: "x", Count: 1000})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); err != nil {
		t.Fatal(err)
	}
	stream.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err := conn.client.Unary(ctx, &echopb.EchoRequest{Message: "x"}); err != nil {
		t.Fatalf("the call after the closed stream: %v", err)
	}
}

// TestRESTCompressionShrinksBothDirections runs unary calls of 1 KiB records
// messages with and without gzip. Compressing only the requests would leave
// more than 60% of the uncompressed bytes, so a smaller share shows that the
// server gzips its responses too.
func TestRESTCompressionShrinksBothDirections(t *testing.T) {
	srv := startServer(t)
	for _, transport := range []string{restTransport, restH1Transport} {
		wire := make(map[string]float64)
		for _, compression := range restCompressions {
			args := []string{
				"bench", "--addr", srv.addrs[transport], "--ca", srv.ca, "--transport", transport,
				"--scenario", "unary", "--size", "1024", "--duration", "0.2", "--warmup", "0.05",
				"--payload", "records", "--compression", compression,
			}
			out := benchLine(t, args...)
			var result struct {
				Compression     string
				WireBytesPerMsg float64 `json:"wire_bytes_per_msg"`
				Errors          float64
			}
			if err := json.Unmarshal(out, &result); err != nil {
				t.Fatal(err)
			}
			if result.Compression != compression || result.Errors != 0 {
				t.Errorf("%s %s: result %s", transport, compression, out)
			}
			wire[compression] = result.WireBytesPerMsg
		}
		if wire["gzip"] > 0.6*wire["none"] {
			t.Errorf("%s gzip carried %.0f bytes per call, more than 60%% of none's %.0f", transport, wire["gzip"], wire["none"])
		}
	}
}

func TestRESTRejectsRequestStreamsAndZstd(t *testing.T) {
	for _, transport := range []string{restTransport, restH1Transport} {
		for _, extra := range [][]string{
			{"--scenario", "client-stream"},
			{"--scenario", "bidi"},
			{"--scenario", "unary", "--compression", "zstd"},
		} {
			args := append([]string{"bench", "--addr", "x:1", "--ca", "ca.pem", "--transport", transport}, extra...)
			if err := run(t.Context(), args, nil, io.Discard); err == nil {
				t.Errorf("%s %v: want an error", transport, extra)
			}
		}
	}
}

func TestAcceptsGzip(t *testing.T) {
	for _, test := range []struct {
		values []string
		want   bool
	}{
		{nil, false},
		{[]string{"identity"}, false},
		{[]string{"gzip"}, true},
		{[]string{"br, gzip;q=0.5"}, true},
		{[]string{"deflate", "GZIP"}, true},
		{[]string{"gzip;q=0"}, false},
		{[]string{"gzip; q=0.000"}, false},
		{[]string{"*"}, true},
		{[]string{"gzip;q=1.0"}, true},
	} {
		if got := acceptsGzip(test.values); got != test.want {
			t.Errorf("acceptsGzip(%q) = %v, want %v", test.values, got, test.want)
		}
	}
}

// TestGzipContentDecompressesRequestsAndFlushesEachLine checks that the REST
// handler reads a gzipped request, and answers a server stream gzipped,
// flushing the compressed stream after every line so that each arrives as
// it is written.
func TestGzipContentDecompressesRequestsAndFlushesEachLine(t *testing.T) {
	recorder := &flushRecorder{ResponseRecorder: httptest.NewRecorder()}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, jsonServerStreamPath,
		bytes.NewReader(gzipBody([]byte(`{"message":"s","count":3}`))))
	req.Header.Set("Content-Encoding", "gzip")
	req.Header.Set("Accept-Encoding", "gzip")
	newRESTHandler().ServeHTTP(recorder, req)

	if recorder.Code != http.StatusOK || recorder.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("answered %d with Content-Encoding %q", recorder.Code, recorder.Header().Get("Content-Encoding"))
	}
	if len(recorder.flushedLines) != 3 {
		t.Errorf("flushed %d times, want once per line", len(recorder.flushedLines))
	}
	reader, err := gzip.NewReader(recorder.Body)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"message":"s","index":0}` + "\n" + `{"message":"s","index":1}` + "\n" + `{"message":"s","index":2}` + "\n"
	if string(body) != want {
		t.Errorf("body %q, want %q", body, want)
	}
}

// TestGzipContentLeavesUncompressedCallsAlone checks that a request that
// neither sends nor takes gzip is answered as mountJSON answers it, and that
// an encoding the server does not have is refused.
func TestGzipContentLeavesUncompressedCallsAlone(t *testing.T) {
	recorder := httptest.NewRecorder()
	newRESTHandler().ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodPost, jsonUnaryPath,
		strings.NewReader(`{"message":"m"}`)))
	if recorder.Code != http.StatusOK || recorder.Header().Get("Content-Encoding") != "" ||
		recorder.Body.String() != `{"message":"m","index":0}`+"\n" {
		t.Errorf("answered %d %q with Content-Encoding %q", recorder.Code, recorder.Body, recorder.Header().Get("Content-Encoding"))
	}
	recorder = httptest.NewRecorder()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, jsonUnaryPath, strings.NewReader(`{}`))
	req.Header.Set("Content-Encoding", "br")
	newRESTHandler().ServeHTTP(recorder, req)
	if recorder.Code != http.StatusUnsupportedMediaType {
		t.Errorf("a br request answered %d, want %d", recorder.Code, http.StatusUnsupportedMediaType)
	}
}
