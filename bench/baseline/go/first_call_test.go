package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"trev.zip/llc/trevrpc/bench/baseline/go/echopb"
	"trev.zip/llc/trevrpc/bench/baseline/go/echopb/echopbconnect"
)

// resumptionCounter counts the TLS connections a server accepts and those of
// them that resumed a session.
type resumptionCounter struct {
	accepted, resumed atomic.Int64
}

func (c *resumptionCounter) verify(state tls.ConnectionState) error {
	c.accepted.Add(1)
	if state.DidResume {
		c.resumed.Add(1)
	}
	return nil
}

// TestFirstCallWorkerResumesOnlyInFirstCallResumed runs a few operations of
// each first-call scenario over each transport against a server that counts
// the TLS connections it accepts and those that resumed a session: every
// operation opens a connection of its own, and in first-call-resumed every
// one after the first resumes.
func TestFirstCallWorkerResumesOnlyInFirstCallResumed(t *testing.T) {
	var counter resumptionCounter
	server := connect.NewServer()
	echopbconnect.RegisterEchoHandler(server, connectEcho{})
	mux := http.NewServeMux()
	connecthttp.Mount(mux, server)
	mountJSON(mux) // the REST transports' API, over HTTP/2 or HTTP/1.1
	srv := httptest.NewUnstartedServer(mux)
	srv.EnableHTTP2 = true
	srv.TLS = &tls.Config{VerifyConnection: counter.verify}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	tlsConfig := srv.Client().Transport.(*http.Transport).TLSClientConfig

	// A gRPC server with the same certificate, which the client trusts.
	grpcServer := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: srv.TLS.Certificates, VerifyConnection: counter.verify})))
	echopb.RegisterEchoServer(grpcServer, echoServer{})
	listener, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = grpcServer.Serve(listener) }()
	t.Cleanup(grpcServer.Stop)
	addrs := map[string]string{
		"connect":       srv.Listener.Addr().String(),
		restTransport:   srv.Listener.Addr().String(),
		restH1Transport: srv.Listener.Addr().String(),
		"grpc":          listener.Addr().String(),
	}

	const operations = 4
	for _, transport := range transports {
		for _, tc := range []struct {
			scenario    string
			wantResumed int64
		}{
			{"first-call", 0},
			{"first-call-resumed", operations - 1},
		} {
			t.Run(transport+"/"+tc.scenario, func(t *testing.T) {
				counter.accepted.Store(0)
				counter.resumed.Store(0)
				cfg := benchConfig{addr: addrs[transport], serverName: "example.com", transport: transport, scenario: tc.scenario, compression: "none"}
				w := newFirstCallWorker(cfg, tlsConfig, newBenchPayload("repeat", 8, 0))
				defer w.close()
				for range operations {
					msgs, err := w.do(t.Context(), nil)
					if err := w.settle(t.Context(), err == nil); err != nil {
						t.Fatalf("settle: %v", err)
					}
					if err != nil || msgs != 1 {
						t.Fatalf("do = %d, %v, want 1 message", msgs, err)
					}
				}
				if counter.accepted.Load() != operations || counter.resumed.Load() != tc.wantResumed {
					t.Errorf("accepted %d connections, %d resumed, want %d and %d", counter.accepted.Load(), counter.resumed.Load(), operations, tc.wantResumed)
				}
			})
		}
	}
}

// settledWorker carries one message per operation after runTime on a fake
// clock, then settles after settleTime, failing with settleErr.
type settledWorker struct {
	clock               *fakeClock
	runTime, settleTime time.Duration
	settleErr           error
	settled             int
}

func (w *settledWorker) do(context.Context, *benchMoments) (int, error) {
	w.clock.advance(w.runTime)
	return 1, nil
}

func (w *settledWorker) settle(_ context.Context, succeeded bool) error {
	w.clock.advance(w.settleTime)
	if succeeded {
		w.settled++
	}
	return w.settleErr
}

func (*settledWorker) close() {}

// TestRunWorkerSettlesOutsideTheLatency checks that a settler's settle stays
// out of its latency, and that one that fails counts as an error when it
// fails and delivers nothing.
func TestRunWorkerSettlesOutsideTheLatency(t *testing.T) {
	for _, settleErr := range []error{nil, errors.New("no session ticket")} {
		t.Run(fmt.Sprint(settleErr), func(t *testing.T) {
			clock := newFakeClock()
			w := &settledWorker{clock: clock, runTime: 10 * time.Millisecond, settleTime: 40 * time.Millisecond, settleErr: settleErr}
			// Operations start every 50 ms; the window holds the responses at
			// 60, 110 and 160 ms, and the settles that end at 100 and 150 ms.
			start, end := clock.in(55*time.Millisecond), clock.in(200*time.Millisecond)
			sampler := newWireSampler(new(wireCounter), 1, start, end)
			result := runWorker(t.Context(), w, sampler, 0, start, end, workerOptions{now: clock.now})
			if w.settled != 4 {
				t.Errorf("settled %d operations, want 4", w.settled)
			}
			delivered := sampler.delivered[0].Load()
			if settleErr != nil {
				if len(result.latencies) != 0 || result.errors != 2 || result.msgs != 0 || delivered != 0 {
					t.Errorf("latencies, errors, msgs, delivered = %v, %d, %d, %d, want none, 2, 0, 0", result.latencies, result.errors, result.msgs, delivered)
				}
				return
			}
			want := []time.Duration{10 * time.Millisecond, 10 * time.Millisecond, 10 * time.Millisecond}
			if !slices.Equal(result.latencies, want) || result.errors != 0 || result.msgs != 3 || delivered != 4 {
				t.Errorf("latencies, errors, msgs, delivered = %v, %d, %d, %d, want %v, 0, 3, 4", result.latencies, result.errors, result.msgs, delivered, want)
			}
		})
	}
}
