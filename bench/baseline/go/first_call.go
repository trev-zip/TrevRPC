package main

import (
	"context"
	"crypto/tls"

	"trev.zip/llc/trevrpc/bench/baseline/go/echopb"
)

// firstCallScenarios are the scenarios of bench/README.md's First calls that
// the baseline runs, each with whether it resumes the worker's previous TLS
// session. Neither grpc-go nor net/http sends TLS early data, so
// first-call-early has no baseline.
var firstCallScenarios = map[string]bool{"first-call": false, "first-call-resumed": true}

// firstCall reports whether the scenario opens a new connection for every
// call.
func firstCall(scenario string) bool {
	_, ok := firstCallScenarios[scenario]
	return ok
}

// firstCallWorker opens a new connection for every call: a new gRPC channel
// or HTTP client, whose call connects, and closes it once the call is done.
// Its latency runs from creating the client to the response, so it covers
// the TCP, TLS and HTTP/2 handshakes. In first-call-resumed its connections
// share the worker's session cache, and settle waits for each one's session
// ticket before closing it, so that the next connection resumes.
type firstCallWorker struct {
	cfg       benchConfig
	tlsConfig *tls.Config
	sessions  *ticketCache
	payload   benchPayload

	// conn is the last call's connection until settle closes it, and stored
	// the sessions the cache held before it connected.
	conn   *connection
	stored uint64
}

func newFirstCallWorker(cfg benchConfig, tlsConfig *tls.Config, payload benchPayload) *firstCallWorker {
	w := &firstCallWorker{cfg: cfg, tlsConfig: tlsConfig.Clone(), payload: payload}
	if firstCallScenarios[cfg.scenario] {
		w.sessions = newTicketCache()
		w.tlsConfig.ClientSessionCache = w.sessions
	}
	return w
}

func (w *firstCallWorker) do(ctx context.Context, _ *benchMoments) (int, error) {
	if w.sessions != nil {
		w.stored = w.sessions.count()
	}
	conn, err := newConnection(w.cfg, w.tlsConfig)
	if err != nil {
		return 0, err
	}
	w.conn = &conn
	req := &echopb.EchoRequest{Message: w.payload.next()}
	resp, err := conn.client.Unary(ctx, req)
	if err != nil {
		return 0, err
	}
	return 1, checkSize(len(resp.GetMessage()), len(req.GetMessage()))
}

// settle waits, after a successful call that resumes, for the session ticket
// of its connection, and fails without one, since the next connection would
// not resume. It always closes the connection.
func (w *firstCallWorker) settle(ctx context.Context, succeeded bool) error {
	conn := w.conn
	w.conn = nil
	if conn == nil {
		return nil
	}
	defer conn.close()
	if !succeeded || w.sessions == nil {
		return nil
	}
	return w.sessions.await(ctx, w.stored)
}

func (w *firstCallWorker) close() {
	if w.conn != nil {
		w.conn.close()
		w.conn = nil
	}
}

// settler is implemented by the workers that have work to finish after each
// operation, outside its latency.
type settler interface {
	// settle finishes the last operation, which succeeded or not, and fails a
	// successful one whose aftermath failed.
	settle(ctx context.Context, succeeded bool) error
}
