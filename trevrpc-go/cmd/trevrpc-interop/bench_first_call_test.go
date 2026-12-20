package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	trevrpc "trev.zip/llc/trevrpc/trevrpc-go"
)

// TestBenchFirstCallScenariosReportTheContractFields runs each first-call
// scenario against the test's server over QUIC and checks its result line:
// what unary reports, without wire bytes, and for first-call-early how many
// calls ran from early data. The client may send a call after its handshake
// completed when the handshake outruns it, as on a busy machine, so none
// need to have here; the bench check runs this client's first-call-early
// cells through the early-data relay (run.py --early-hold), where every call
// must go early.
func TestBenchFirstCallScenariosReportTheContractFields(t *testing.T) {
	certFile, ports := startBenchServer(t)
	const size = 100
	for _, scenario := range []string{"first-call", "first-call-resumed", "first-call-early"} {
		t.Run(scenario, func(t *testing.T) {
			t.Parallel()
			stdout := benchLine(t,
				"bench",
				"--addr", net.JoinHostPort("127.0.0.1", strconv.Itoa(ports.Native)),
				"--ca", certFile,
				"--transport", "quic",
				"--scenario", scenario,
				"--size", strconv.Itoa(size),
				"--concurrency", "2",
				"--duration", "0.2",
				"--warmup", "0.05",
			)
			checkBenchLine(t, stdout, scenario, "quic", size, 0, 1, false, false)
			var got struct {
				Ops      uint64
				EarlyOps *uint64 `json:"early_ops"`
			}
			if err := json.Unmarshal([]byte(stdout), &got); err != nil {
				t.Fatal(err)
			}
			switch {
			case scenario != "first-call-early" && got.EarlyOps != nil:
				t.Errorf("early_ops = %d, want none outside first-call-early", *got.EarlyOps)
			case scenario == "first-call-early" && (got.EarlyOps == nil || *got.EarlyOps > got.Ops):
				t.Errorf("early_ops = %v of %d ops, want at most the ops", got.EarlyOps, got.Ops)
			}
		})
	}
}

// settledOperation runs its steps on a fake clock: each run takes runTime and
// carries one message, each settle takes settleTime and fails with settleErr, and
// every run says its call went early.
type settledOperation struct {
	clock       *fakeBenchClock
	runTime     time.Duration
	settleTime  time.Duration
	settleErr   error
	settled     []bool
	early       bool
	closedCalls int
}

func (o *settledOperation) run(context.Context, *benchMoments) (int, error) {
	o.clock.at = o.clock.at.Add(o.runTime)
	return 1, nil
}

func (o *settledOperation) settle(_ context.Context, succeeded bool) error {
	o.clock.at = o.clock.at.Add(o.settleTime)
	o.settled = append(o.settled, succeeded)
	return o.settleErr
}

func (o *settledOperation) wentEarly() bool { return o.early }

func (o *settledOperation) close() { o.closedCalls++ }

// TestOperationLoopSettlesOutsideTheLatency checks that what an operation
// does after its run, such as waiting for a session ticket, stays out of its
// latency, that a failed settle fails the operation, and that the early
// operations count.
func TestOperationLoopSettlesOutsideTheLatency(t *testing.T) {
	for _, tc := range []struct {
		name      string
		settleErr error
		early     bool
	}{
		{"settled", nil, false},
		{"early", nil, true},
		{"no ticket", errors.New("no session ticket"), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := newFakeBenchClock()
			operation := &settledOperation{clock: clock, runTime: 10 * time.Millisecond, settleTime: 40 * time.Millisecond, settleErr: tc.settleErr, early: tc.early}
			// Runs start every 50 ms, and their settles end 50 ms later; the
			// window holds the runs that end at 60, 110 and 160 ms, and the
			// failed settles that end at 100 and 150 ms.
			start, end := clock.in(55*time.Millisecond), clock.in(200*time.Millisecond)
			var w benchWorker
			operationLoop{operation: operation, now: clock.now}.work(t.Context(), &w, start, end)

			if len(operation.settled) != 4 || slices.Contains(operation.settled, false) {
				t.Errorf("settled = %v, want four successful runs settled", operation.settled)
			}
			if operation.closedCalls != 1 {
				t.Errorf("closed %d times, want once", operation.closedCalls)
			}
			if tc.settleErr != nil {
				if len(w.latencies) != 0 || w.errors != 2 || w.messages != 0 || w.earlyOps != 0 || w.delivered.Load() != 0 {
					t.Errorf("latencies, errors, messages, early, delivered = %v, %d, %d, %d, %d, want none, 2, 0, 0, 0", w.latencies, w.errors, w.messages, w.earlyOps, w.delivered.Load())
				}
				return
			}
			if want := []time.Duration{10 * time.Millisecond, 10 * time.Millisecond, 10 * time.Millisecond}; !slices.Equal(w.latencies, want) {
				t.Errorf("latencies = %v, want %v", w.latencies, want)
			}
			wantEarly := uint64(0)
			if tc.early {
				wantEarly = 3
			}
			if w.messages != 3 || w.errors != 0 || w.earlyOps != wantEarly {
				t.Errorf("messages, errors, early = %d, %d, %d, want 3, 0, %d", w.messages, w.errors, w.earlyOps, wantEarly)
			}
		})
	}
}

// TestTicketCacheAwaitsATicketStoredAfterACount checks that await returns
// once a session beyond the count it was given is stored, ignores the nil
// sessions that only delete one, and gives up when its context ends.
func TestTicketCacheAwaitsATicketStoredAfterACount(t *testing.T) {
	cache := newTicketCache()
	before := cache.count()
	cache.Put("server", nil)
	stored := make(chan struct{})
	go func() {
		defer close(stored)
		time.Sleep(10 * time.Millisecond)
		cache.Put("server", &tls.ClientSessionState{})
	}()
	if err := cache.await(t.Context(), before); err != nil {
		t.Fatalf("await = %v, want the ticket stored later", err)
	}
	<-stored
	if got := cache.count(); got != before+1 {
		t.Errorf("count = %d, want %d: a nil session stores nothing", got, before+1)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := cache.await(ctx, cache.count()); !errors.Is(err, context.Canceled) {
		t.Errorf("await with an ended context = %v, want context.Canceled", err)
	}
}

// TestFirstCallOperationsResumeOnlyWhenTheyShould runs a few operations of
// each first-call scenario against the interop server, whose TLS config
// counts the connections it accepts and those that resumed a session: every
// operation opens a connection of its own, and in the scenarios that resume
// every one after the first resumes.
func TestFirstCallOperationsResumeOnlyWhenTheyShould(t *testing.T) {
	certFile, keyFile := writeTestCertificate(t)
	certificate, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		t.Fatal(err)
	}
	var accepted, resumed atomic.Int64
	tlsConfig := &tls.Config{Certificates: []tls.Certificate{certificate}, VerifyConnection: func(state tls.ConnectionState) error {
		accepted.Add(1)
		if state.DidResume {
			resumed.Add(1)
		}
		return nil
	}}
	listener, err := newServer("127.0.0.1:0", tlsConfig, "", nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan struct{})
	go func() { defer close(served); _ = listener.Serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		<-served
		_ = listener.Close()
	})
	config := benchConfig{connectionConfig: connectionConfig{addr: listener.Addr().String(), caFile: certFile, serverName: "localhost", transport: "quic"}}
	roots, err := config.roots()
	if err != nil {
		t.Fatal(err)
	}
	clients := benchClients{dialFirst: func(ctx context.Context, sessions tls.ClientSessionCache, early bool) (*trevrpc.Channel, error) {
		return config.dialRoots(ctx, config.addr, trevrpc.DialOptions{EarlyData: early}, roots, sessions)
	}}

	const operations = 4
	for _, tc := range []struct {
		scenario    string
		wantResumed int64
	}{
		{"first-call", 0},
		{"first-call-resumed", operations - 1},
		{"first-call-early", operations - 1},
	} {
		t.Run(tc.scenario, func(t *testing.T) {
			accepted.Store(0)
			resumed.Store(0)
			config := config
			config.scenario = tc.scenario
			operation := firstCallWorkload(clients, config, newBenchPayload("repeat", 8, 0)).(operationLoop).operation.(*firstCallOperation)
			defer operation.close()
			early := 0
			for range operations {
				messages, err := operation.run(t.Context(), nil)
				if err := operation.settle(t.Context(), err == nil); err != nil {
					t.Fatalf("settle: %v", err)
				}
				if err != nil || messages != 1 {
					t.Fatalf("run = %d, %v, want 1 message", messages, err)
				}
				if operation.wentEarly() {
					early++
				}
			}
			if accepted.Load() != operations || resumed.Load() != tc.wantResumed {
				t.Errorf("accepted %d connections, %d resumed, want %d and %d", accepted.Load(), resumed.Load(), operations, tc.wantResumed)
			}
			// The first connection has no session to send early data with,
			// and the others may complete their handshake before their call.
			if tc.scenario != "first-call-early" && early != 0 || early >= operations {
				t.Errorf("%d calls ran from early data, want none in %s and fewer than %d", early, tc.scenario, operations)
			}
		})
	}
}
