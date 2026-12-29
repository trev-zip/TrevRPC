package trevrpc

import (
	"context"
	"errors"
	"io"
	"mime"
	"net"
	"net/http"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
)

const (
	// DefaultHTTPPath is the default endpoint for TrevRPC over HTTP and browser sessions.
	DefaultHTTPPath = "/trevrpc"
	// httpContentType is the media type for TrevRPC request and response bodies.
	httpContentType = "application/trevrpc"
)

// httpConnState is per-connection state shared by every HTTP request on it.
type httpConnState struct {
	streamLimit semaphore
	// conn is the TCP listener's connection; it is nil over HTTP/3.
	conn net.Conn
	// quic is the client of an HTTP/3 connection; it is nil over TCP.
	quic *quicPeer
	// stats reads the connection's stats, nil when it has none.
	stats connectionStatsSource
	// requestWatcher watches the request sides of an HTTP/3 connection's calls;
	// see requestWatch.
	requestWatcher requestWatcher
	// requests counts the requests in progress on an HTTP/3 connection.
	requests requestDrain
}

type httpConnStateKey struct{}

// httpConnStats returns the stats source of the connection r arrived on.
func httpConnStats(r *http.Request) connectionStatsSource {
	if state, ok := r.Context().Value(httpConnStateKey{}).(*httpConnState); ok {
		return state.stats
	}
	return nil
}

func (l *Listener) handleHTTPRPC(w http.ResponseWriter, r *http.Request) {
	runtime := l.runtime
	options := runtime.options
	if !options.EnableHTTP || r.URL.Path != options.HTTPPath {
		http.Error(w, "404 page not found", http.StatusNotFound)
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "method must be POST", http.StatusMethodNotAllowed)
		return
	}
	if !isTrevRPCMediaType(r.Header.Values("Content-Type")) {
		http.Error(w, "unsupported media type", http.StatusUnsupportedMediaType)
		return
	}
	if !runtime.admit(w, r, options.HTTPAdmission, true, "HTTP admission denied") {
		return
	}
	slot, ok := acquireHTTPStreamSlot(r)
	if !ok {
		http.Error(w, "too many concurrent RPCs on HTTP connection", http.StatusServiceUnavailable)
		return
	}
	defer slot.release()

	w.Header().Set("Content-Type", httpContentType)
	w.WriteHeader(http.StatusOK)
	controller := http.NewResponseController(w)
	if err := controller.Flush(); err != nil {
		return
	}
	body := &httpBody{body: r.Body, writer: w, controller: controller, peer: callPeer{remoteAddrOf(r.RemoteAddr), httpTransport(r), httpConnStats(r)}}
	if streamer, ok := w.(http3.HTTPStreamer); ok {
		// quic-go's HTTP/3 server gives the response stream the priority of
		// the client's Priority header, and no other. Taking the stream
		// over once the header is out lets the call's priority, the route's
		// default and SetResponsePriority apply as on native QUIC. The
		// response body goes out the same, in DATA frames, but ends here
		// rather than when the handler returns.
		body.stream = streamer.HTTPStream()
		if state, ok := r.Context().Value(httpConnStateKey{}).(*httpConnState); ok {
			body.requestWatcher = &state.requestWatcher
		}
		defer endHTTP3Response(body.stream)
	}
	handleRPCStream(r.Context(), l.serveCtx, l.server, body, slot, l.workers)
}

// endHTTP3Response ends the response on a stream taken over from quic-go's
// HTTP/3 server, which leaves that to the handler, as the server would have:
// with FIN, after stopping what is left of the request, or with a reset of
// both directions when the handler panics.
func endHTTP3Response(stream *http3.Stream) {
	if recovered := recover(); recovered != nil {
		stream.CancelRead(quic.StreamErrorCode(http3.ErrCodeInternalError))
		stream.CancelWrite(quic.StreamErrorCode(http3.ErrCodeInternalError))
		panic(recovered)
	}
	// A no-op once the request was read to its end.
	stream.CancelRead(quic.StreamErrorCode(http3.ErrCodeNoError))
	// Close resets the stream instead if a write failed partway through a
	// DATA frame.
	_ = stream.Close()
}

// acquireHTTPStreamSlot takes a stream slot of the connection r arrived on.
// It returns false when the connection is at its stream limit.
func acquireHTTPStreamSlot(r *http.Request) (*streamSlot, bool) {
	var streamLimit semaphore
	if state, ok := r.Context().Value(httpConnStateKey{}).(*httpConnState); ok {
		streamLimit = state.streamLimit
	}
	return acquireStreamSlot(streamLimit)
}

func isTrevRPCMediaType(values []string) bool {
	if len(values) != 1 {
		return false
	}
	mediaType, parameters, err := mime.ParseMediaType(values[0])
	return err == nil && strings.EqualFold(mediaType, httpContentType) && len(parameters) == 0
}

// httpBody exposes the request body and response of one HTTP request as an
// RPC stream. Over HTTP/2 every write goes to the response writer and is
// flushed, so frames reach the peer promptly, and the HTTP server finishes the
// response only when the handler returns. Over HTTP/3 writes go straight to
// the stream taken over from the server, and endHTTP3Response finishes it as
// handleHTTPRPC returns. Either way Close releases the request body, which
// aborts the receive direction if the peer is still sending, so unlike
// multiplexed-transport streams the request side cannot be drained after the
// response ends.
type httpBody struct {
	body       io.ReadCloser
	writer     http.ResponseWriter
	controller *http.ResponseController
	peer       callPeer
	closeOnce  sync.Once
	// stream is the HTTP/3 stream taken over from the server once the
	// response header was sent, which the response is written to instead of
	// writer; nil over HTTP/2.
	stream *http3.Stream
	// requestWatcher is the connection's, set with stream.
	requestWatcher *requestWatcher
	// abortStopped says that the watch of trevrpcAbortOnContext has ended.
	abortMu      sync.Mutex
	abortStopped bool
}

func (b *httpBody) Read(p []byte) (int, error) { return b.body.Read(p) }

func (b *httpBody) Write(p []byte) (int, error) {
	if b.stream != nil {
		// It writes to the QUIC stream directly, with nothing to flush.
		return b.stream.Write(p)
	}
	n, err := b.writer.Write(p)
	if err == nil {
		err = b.controller.Flush()
	}
	return n, err
}

func (b *httpBody) Close() error {
	var err error
	b.closeOnce.Do(func() { err = b.body.Close() })
	return err
}

func (b *httpBody) SetReadDeadline(deadline time.Time) error {
	return b.controller.SetReadDeadline(deadline)
}

func (b *httpBody) trevrpcCancelRead() { _ = b.Close() }

func (b *httpBody) trevrpcPeer() callPeer { return b.peer }

// trevrpcPriorityStream returns the HTTP/3 stream of the response, or nil over
// HTTP/2, whose server has no stream priorities.
func (b *httpBody) trevrpcPriorityStream() rfc9218Stream {
	if b.stream == nil {
		return nil
	}
	return b.stream
}

// trevrpcRequestProbe returns the QUIC stream of an HTTP/3 request, because a
// Read of the body waits for the next DATA frame. It returns no watcher over
// HTTP/2, where a client resets both directions, which ends the request's
// context.
func (b *httpBody) trevrpcRequestProbe() (io.Reader, *requestWatcher) {
	if b.stream == nil {
		return nil, nil
	}
	return b.stream.QUICStream(), b.requestWatcher
}

// httpTransport returns the transport of an HTTP RPC request, which arrives
// over HTTP/3 or HTTP/2.
func httpTransport(r *http.Request) TransportKind {
	if r.ProtoMajor == 3 {
		return TransportHTTP3
	}
	return TransportHTTP2
}

func (b *httpBody) trevrpcCancelReadOnContext(ctx context.Context) func() {
	return watchContextCancellation(ctx, b.trevrpcCancelRead)
}

// admitBrowserSession validates the path and offered protocols of a browser
// session request and runs WebTransportAdmission, writing the HTTP rejection when the session is not
// admitted. A nil WebTransportAdmission rejects every session.
func (r *serverRuntime) admitBrowserSession(w http.ResponseWriter, request *http.Request) bool {
	options := r.options
	if request.URL.Path != options.HTTPPath {
		http.Error(w, "404 page not found", http.StatusNotFound)
		return false
	}
	r.emitDiagnostic(ServerDiagnostic{
		Phase:      ServerDiagnosticSessionConnect,
		Message:    "proto=" + request.Proto + " path=" + request.URL.Path + " authority=" + request.Host + " origin=" + request.Header.Get("Origin"),
		RemoteAddr: request.RemoteAddr,
	})

	if offersOnlyOtherWebTransportProtocols(request.Header) {
		r.emitDiagnostic(ServerDiagnostic{
			Phase:      ServerDiagnosticSessionAdmission,
			Message:    "unsupported WebTransport protocol; offered " + truncateDiagnostic(request.Header.Get(wtAvailableProtocolsHeader)),
			RemoteAddr: request.RemoteAddr,
		})
		http.Error(w, "unsupported WebTransport protocol; this server speaks "+webTransportProtocol, http.StatusBadRequest)
		return false
	}

	admitted, err := r.invokeAdmission(options.WebTransportAdmission, false, request)
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, errAdmissionSaturated) {
			status = http.StatusServiceUnavailable
		}
		r.emitDiagnostic(ServerDiagnostic{Phase: ServerDiagnosticSessionAdmission, Message: "error", Err: err})
		http.Error(w, "internal server error", status)
		return false
	}
	if !admitted {
		r.emitDiagnostic(ServerDiagnostic{Phase: ServerDiagnosticSessionAdmission, Message: "denied"})
		http.Error(w, "browser session admission denied", http.StatusForbidden)
		return false
	}
	r.emitDiagnostic(ServerDiagnostic{Phase: ServerDiagnosticSessionAdmission, Message: "accepted"})
	return true
}

var errAdmissionSaturated = errors.New("server admission callbacks saturated")

// admit runs an admission callback for r and writes the HTTP rejection when
// the request is not admitted. A nil callback admits iff defaultAdmit.
func (r *serverRuntime) admit(w http.ResponseWriter, request *http.Request, callback Admission, defaultAdmit bool, deniedMessage string) bool {
	admitted, err := r.invokeAdmission(callback, defaultAdmit, request)
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, errAdmissionSaturated) {
			status = http.StatusServiceUnavailable
		}
		http.Error(w, "internal server error", status)
		return false
	}
	if !admitted {
		http.Error(w, deniedMessage, http.StatusForbidden)
	}
	return admitted
}

func (r *serverRuntime) invokeAdmission(callback Admission, defaultAdmit bool, request *http.Request) (admitted bool, err error) {
	if callback == nil {
		return defaultAdmit, nil
	}
	if !tryAcquire(r.admissionLimit) {
		return false, errAdmissionSaturated
	}
	defer release(r.admissionLimit)
	defer func() {
		if recovered := recover(); recovered != nil {
			err = &serverPanicError{
				phase:     ServerDiagnosticAdmissionPanic,
				recovered: recovered,
				stack:     debug.Stack(),
			}
			r.emitDiagnostic(ServerDiagnostic{
				Phase: ServerDiagnosticAdmissionPanic,
				Panic: recovered,
				Stack: debug.Stack(),
				Err:   err,
			})
		}
	}()
	return callback(AdmissionRequest{
		Header:     request.Header.Clone(),
		Path:       request.URL.Path,
		Method:     request.Method,
		Proto:      request.Proto,
		Authority:  request.Host,
		Origin:     request.Header.Get("Origin"),
		Secure:     request.TLS != nil,
		RemoteAddr: remoteAddrOf(request.RemoteAddr),
	}), nil
}
