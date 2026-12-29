package trevrpc

import (
	"errors"
	"net"
	"net/http"
	"runtime/debug"
)

// DefaultHTTPPath is the default endpoint for browser sessions.
const DefaultHTTPPath = "/trevrpc"

// httpConnState is per-connection state shared by every HTTP request on it.
type httpConnState struct {
	streamLimit semaphore
	// conn is the TCP listener's connection; it is nil over HTTP/3.
	conn net.Conn
	// quic is the client of an HTTP/3 connection; it is nil over TCP.
	quic *quicPeer
	// stats reads the stats of a TCP connection; it is nil when it has none,
	// and over HTTP/3, where quic reads them.
	stats connectionStatsSource
	// requests counts the requests in progress on an HTTP/3 connection.
	requests requestDrain
}

type httpConnStateKey struct{}

// httpConnStats returns the stats source of the TCP connection r arrived on.
func httpConnStats(r *http.Request) connectionStatsSource {
	if state, ok := r.Context().Value(httpConnStateKey{}).(*httpConnState); ok {
		return state.stats
	}
	return nil
}

// refuseWithoutSession answers a request to HTTPPath that opens no browser
// session. Sessions are the only thing the path serves: WebTransport's CONNECT
// over HTTP/3 and WebSocket upgrades, which are GET requests, over HTTP/1.1.
// HTTP/2 has neither, so there the path allows no method.
func refuseWithoutSession(w http.ResponseWriter, r *http.Request) {
	header := w.Header()
	switch {
	case r.ProtoMajor == 1 && r.Method == http.MethodGet:
		header.Set("Connection", "Upgrade")
		header.Set("Upgrade", "websocket")
		http.Error(w, "a WebSocket upgrade is required", http.StatusUpgradeRequired)
		return
	case r.ProtoMajor == 1:
		header.Set("Allow", http.MethodGet)
	case r.ProtoMajor == 2:
		header.Set("Allow", "")
	default:
		header.Set("Allow", http.MethodConnect)
	}
	http.Error(w, "this path serves browser sessions only", http.StatusMethodNotAllowed)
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

	admitted, err := r.invokeAdmission(options.WebTransportAdmission, request)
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

// invokeAdmission runs an admission callback for request. A nil callback
// admits nothing.
func (r *serverRuntime) invokeAdmission(callback Admission, request *http.Request) (admitted bool, err error) {
	if callback == nil {
		return false, nil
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
