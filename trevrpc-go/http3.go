package trevrpc

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	"github.com/quic-go/webtransport-go"
)

// http3Linger is how long a connection stays open at shutdown for a response of
// the fallback that has just ended to reach the client, unless the client closes
// it sooner. net/http gives HTTP/2 connections as long.
const http3Linger = time.Second

// setupHTTP3 prepares the HTTP/3 server shared by every h3 connection. Its
// connections are accepted by the Listener and handed over with ServeQUICConn.
func (l *Listener) setupHTTP3() {
	options := l.runtime.options
	l.h3 = &http3.Server{
		Handler: http.HandlerFunc(l.handleHTTP3),
		ConnContext: func(ctx context.Context, conn *quic.Conn) context.Context {
			peer := l.newQUICPeer(conn)
			state := &httpConnState{streamLimit: newSemaphore(options.MaxConcurrentStreamsPerConnection), quic: peer, stats: peer.stats}
			ctx, cancel := context.WithCancelCause(context.WithValue(ctx, httpConnStateKey{}, state))
			// Once the listener shuts down, the requests end, with the cause that
			// says why, and then the connection.
			stop := context.AfterFunc(l.ctx, func() {
				state.requests.refuse()
				cancel(context.Cause(l.ctx))
				if state.requests.wait() {
					select {
					case <-conn.Context().Done():
					case <-time.After(http3Linger):
					}
				}
				_ = conn.CloseWithError(0, "server shutdown")
			})
			context.AfterFunc(ctx, func() { stop() })
			return ctx
		},
	}
	if options.EnableWebTransport {
		// Admission decides which sessions are allowed; the same-origin default
		// would reject browsers served from another origin.
		l.wt = &webtransport.Server{
			H3:          l.h3,
			Config:      serverWebTransportConfig(options),
			CheckOrigin: func(*http.Request) bool { return true },
			// Selects webTransportProtocol for clients that offer it, through
			// WT-Protocol on the CONNECT response.
			ApplicationProtocols: []string{webTransportProtocol},
		}
		return
	}
	// Sends GOAWAY, so that clients open no more requests on a connection that
	// waits for those in progress. webtransport-go serves the connections of
	// its server itself, and has no way to send one.
	h3 := l.h3
	context.AfterFunc(l.ctx, func() { _ = h3.Shutdown(context.Background()) })
}

// serveHTTP3Conn serves HTTP/3 requests, and WebTransport sessions when
// enabled, on one connection until it closes, which it does once its requests
// have ended when the listener shuts down.
func (l *Listener) serveHTTP3Conn(conn *quic.Conn) {
	var err error
	if l.wt != nil {
		err = l.wt.ServeQUICConn(conn)
	} else {
		err = l.h3.ServeQUICConn(conn)
	}
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		l.runtime.emitDiagnostic(ServerDiagnostic{
			Phase:      ServerDiagnosticHTTP3ConnectionClosed,
			Err:        err,
			RemoteAddr: conn.RemoteAddr().String(),
		})
	}
	// Make sure CONNECTION_CLOSE reaches the peer before the socket is released.
	_ = conn.CloseWithError(0, "server closed connection")
}

// closeHTTP3 releases the HTTP/3 servers. Connections are already closed by
// the caller; the servers are closed asynchronously so that a handler that
// ignores cancellation cannot block teardown.
// The servers are captured first: a retried bind replaces them while these
// goroutines may still run.
func (l *Listener) closeHTTP3() {
	switch wt, h3 := l.wt, l.h3; {
	case wt != nil:
		go func() { _ = wt.Close() }()
	case h3 != nil:
		go func() { _ = h3.Close() }()
	}
}

// requestDrain counts the requests in progress on a connection, so that a
// shutdown can wait for them once it refuses new ones.
type requestDrain struct {
	mu       sync.Mutex
	refusing bool
	// unsent says that a response ended after refuse, part of which may still
	// have to be sent.
	unsent bool
	active sync.WaitGroup
}

// begin counts a request until end, or reports false after refuse.
func (d *requestDrain) begin() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.refusing {
		return false
	}
	d.active.Add(1)
	return true
}

func (d *requestDrain) end() { d.active.Done() }

// answered says that a request in progress, whose response the client must get
// even at shutdown, has its response.
func (d *requestDrain) answered() {
	d.mu.Lock()
	d.unsent = d.refusing
	d.mu.Unlock()
}

// refuse makes begin fail from now on.
func (d *requestDrain) refuse() {
	d.mu.Lock()
	d.refusing = true
	d.mu.Unlock()
}

// wait waits, after refuse, until the requests in progress have ended, and
// reports whether one of them was answered.
func (d *requestDrain) wait() (unsent bool) {
	d.active.Wait()
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.unsent
}

func (l *Listener) handleHTTP3(w http.ResponseWriter, r *http.Request) {
	state, _ := r.Context().Value(httpConnStateKey{}).(*httpConnState)
	if state != nil {
		if !state.requests.begin() {
			// The client did not get a GOAWAY, or not yet.
			http.Error(w, errServerShutdown.Error(), http.StatusServiceUnavailable)
			return
		}
		defer state.requests.end()
		if state.quic.proxied() {
			// Behind a trusted UDP proxy, the request is from the client its
			// PROXY headers name, for admission, handlers and the fallback alike.
			r.RemoteAddr = state.quic.remoteAddr().String()
		}
	}
	if l.rejectMisdirected(w, r) {
		return
	}
	if !l.runtime.options.claimsPath(r.URL.Path) {
		l.serveUnclaimed(w, r)
		if state != nil {
			state.requests.answered()
		}
		return
	}
	if r.Method == http.MethodConnect && l.wt != nil {
		l.handleWebTransport(w, r)
		return
	}
	l.handleHTTPRPC(w, r)
}
