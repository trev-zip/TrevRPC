package main

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// clientHelperArgs names the environment variable that makes
// TestBenchClientHelperProcess run the bench client with these JSON-encoded
// arguments.
const clientHelperArgs = "TREVRPC_BENCH_CLIENT_HELPER_ARGS"

// TestBenchClientHelperProcess is the bench client of
// TestGRPCClientAcceptsOnlyItsModesEncoding, in a process of its own; it does
// nothing unless that test started it.
func TestBenchClientHelperProcess(t *testing.T) {
	encoded := os.Getenv(clientHelperArgs)
	if encoded == "" {
		t.Skip("run by TestGRPCClientAcceptsOnlyItsModesEncoding")
	}
	var args []string
	if err := json.Unmarshal([]byte(encoded), &args); err != nil {
		t.Fatal(err)
	}
	// The calls fail, which is all the test needs of them.
	_ = run(context.Background(), args, nil, io.Discard)
}

// TestGRPCClientAcceptsOnlyItsModesEncoding checks that the gRPC client
// advertises only its compression mode's encoding in grpc-accept-encoding, and
// none without compression, since servers such as tonic and grpcbox compress
// their responses with any encoding the client accepts. The client runs in a
// process of its own, as run.py runs it, because the in-process tests' server
// registers every compressor, and grpc-go advertises every registered one.
func TestGRPCClientAcceptsOnlyItsModesEncoding(t *testing.T) {
	var (
		mu      sync.Mutex
		headers []string
	)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		headers = append(headers, strings.Join(r.Header.Values("Grpc-Accept-Encoding"), ","))
		mu.Unlock()
		w.Header().Set("Content-Type", "application/grpc")
		w.Header().Set("Grpc-Status", "12")
		w.WriteHeader(http.StatusOK)
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	t.Cleanup(srv.Close)
	ca := filepath.Join(t.TempDir(), "ca.pem")
	certificate := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	if err := os.WriteFile(ca, certificate, 0o600); err != nil {
		t.Fatal(err)
	}
	addr := strings.TrimPrefix(srv.URL, "https://")

	for _, tc := range []struct{ compression, want string }{
		{"none", ""},
		{"gzip", "gzip"},
		{"zstd", "zstd"},
	} {
		t.Run(tc.compression, func(t *testing.T) {
			mu.Lock()
			headers = nil
			mu.Unlock()
			args, err := json.Marshal([]string{
				"bench", "--addr", addr, "--ca", ca, "--server-name", "example.com",
				"--transport", "grpc", "--scenario", "unary", "--compression", tc.compression,
				"--duration", "0.1", "--warmup", "0",
			})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestBenchClientHelperProcess$")
			cmd.Env = append(os.Environ(), clientHelperArgs+"="+string(args))
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("client: %v\n%s", err, out)
			}
			mu.Lock()
			defer mu.Unlock()
			if len(headers) == 0 {
				t.Fatal("the client made no call")
			}
			for _, got := range headers {
				if got != tc.want {
					t.Fatalf("grpc-accept-encoding = %q, want %q", got, tc.want)
				}
			}
		})
	}
}
