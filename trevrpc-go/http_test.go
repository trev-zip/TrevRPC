package trevrpc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
)

func TestHTTPDefaults(t *testing.T) {
	options := DefaultServerOptions()
	if options.EnableWebTransport || options.HTTPFallback != nil {
		t.Fatal("WebTransport and the HTTP fallback should be opt-in")
	}
	if options.HTTPPath != DefaultHTTPPath {
		t.Fatalf("default HTTP path = %q", options.HTTPPath)
	}
}

// newHandlerTestListener returns a Listener with browser sessions enabled that
// has no socket. It is enough to drive the HTTP request handlers directly with
// httptest.
func newHandlerTestListener(configure func(*ServerOptions)) *Listener {
	server := NewServer()
	options := server.Options()
	options.EnableWebTransport = true
	if configure != nil {
		configure(&options)
	}
	server.SetOptions(options)
	return &Listener{server: server, runtime: server.freeze()}
}

func newHTTPTestRequest(t *testing.T, method, path string) *http.Request {
	t.Helper()
	return httptest.NewRequestWithContext(t.Context(), method, "https://example.test"+path, nil)
}

// postTestCall posts a call of the test service's Echo method to url as the
// HTTP mapping that servers used to have carried it.
func postTestCall(t *testing.T, client *http.Client, url string) (fallbackTestResponse, error) {
	t.Helper()
	body := testRequestBytes(t, requestFor("Echo", RPCKindUnary), encodedTestMessage(t, "x"))
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/trevrpc")
	response, err := client.Do(request)
	if err != nil {
		return fallbackTestResponse{}, err
	}
	defer func() { _ = response.Body.Close() }()
	content, err := io.ReadAll(response.Body)
	return fallbackTestResponse{status: response.StatusCode, proto: response.Proto, header: response.Header, body: string(content)}, err
}

// A call posted as a plain HTTP request never runs: a server with browser
// sessions refuses it at their path, and the path is the fallback's otherwise.
func TestCallsOverPlainHTTPAreRefused(t *testing.T) {
	pki := newTestPKI(t)
	refusals := map[string]string{"HTTP/3.0": http.MethodConnect, "HTTP/2.0": "", "HTTP/1.1": http.MethodGet}
	for name, test := range map[string]struct {
		webTransport bool
		fallback     http.Handler
		// served are the HTTP versions the listener speaks.
		served []string
	}{
		"nothing over HTTP":          {},
		"webtransport":               {webTransport: true, served: []string{"HTTP/3.0", "HTTP/1.1"}},
		"fallback":                   {fallback: fallbackTestHandler, served: []string{"HTTP/3.0", "HTTP/2.0", "HTTP/1.1"}},
		"webtransport with fallback": {webTransport: true, fallback: fallbackTestHandler, served: []string{"HTTP/3.0", "HTTP/2.0", "HTTP/1.1"}},
	} {
		t.Run(name, func(t *testing.T) {
			metrics := &recordingMetrics{}
			listener := startTestListenerWith(t, pki, func(options *ServerOptions) {
				options.EnableWebTransport = test.webTransport
				options.HTTPFallback = test.fallback
			}, func(server *Server) {
				registerTestService(server)
				server.SetMetrics(metrics)
			})
			for proto, c := range fallbackTestClients(t, pki, listener) {
				response, err := postTestCall(t, c.client, c.origin+DefaultHTTPPath)
				if !slices.Contains(test.served, proto) {
					if err == nil {
						t.Errorf("%s: a listener without it answered %d", proto, response.status)
					}
					continue
				}
				if err != nil {
					t.Fatalf("%s: %v", proto, err)
				}
				if response.proto != proto {
					t.Errorf("response over %s, want %s", response.proto, proto)
				}
				if !test.webTransport {
					if want := "fallback " + proto + " " + DefaultHTTPPath; response.status != http.StatusOK || response.body != want {
						t.Errorf("%s: %d %q, want the fallback's %q", proto, response.status, response.body, want)
					}
					continue
				}
				allow, listed := response.header["Allow"]
				if response.status != http.StatusMethodNotAllowed || !listed || strings.Join(allow, ", ") != refusals[proto] {
					t.Errorf("%s: %d with Allow %q, want 405 with %q", proto, response.status, allow, refusals[proto])
				}
			}
			if started, _ := metrics.snapshot(); len(started) != 0 {
				t.Errorf("%d calls started: %+v", len(started), started)
			}
		})
	}
}

// A GET to the path of the browser sessions that is no WebSocket upgrade learns
// what the path wants over HTTP/1.1, which can upgrade.
func TestGetWithoutAnUpgradeIsToldToUpgrade(t *testing.T) {
	recorder := httptest.NewRecorder()
	request := newHTTPTestRequest(t, http.MethodGet, DefaultHTTPPath)
	refuseWithoutSession(recorder, request)
	if recorder.Code != http.StatusUpgradeRequired || recorder.Header().Get("Upgrade") != "websocket" || recorder.Header().Get("Connection") != "Upgrade" {
		t.Fatalf("status = %d with %v, want 426 that names websocket", recorder.Code, recorder.Header())
	}
}

func TestAdmissionReceivesSnapshotAndCanDeny(t *testing.T) {
	var seen AdmissionRequest
	listener := newHandlerTestListener(func(options *ServerOptions) {
		options.WebTransportAdmission = func(request AdmissionRequest) bool {
			seen = request
			request.Header.Set("X-Kept", "mutated")
			return request.Header.Get("X-Allow") == "yes"
		}
	})
	request := newHTTPTestRequest(t, http.MethodGet, DefaultHTTPPath)
	request.Header.Set("X-Allow", "no")
	request.Header.Set("X-Kept", "original")
	request.Header.Set("Origin", "https://app.example.test")
	recorder := httptest.NewRecorder()
	if listener.runtime.admitBrowserSession(recorder, request) || recorder.Code != http.StatusForbidden {
		t.Fatalf("denied status = %d, want %d", recorder.Code, http.StatusForbidden)
	}
	if request.Header.Get("X-Kept") != "original" {
		t.Fatalf("admission callback mutated the original headers: %v", request.Header)
	}
	if seen.Path != DefaultHTTPPath || seen.Method != http.MethodGet || seen.Authority != "example.test" || seen.Origin != "https://app.example.test" || !seen.Secure {
		t.Fatalf("incomplete admission snapshot: %#v", seen)
	}

	request.Header.Set("X-Allow", "yes")
	if recorder := httptest.NewRecorder(); !listener.runtime.admitBrowserSession(recorder, request) {
		t.Fatalf("allowed request was rejected with %d", recorder.Code)
	}
}

func TestAdmissionSaturationIsBounded(t *testing.T) {
	entered := make(chan struct{})
	releaseCallback := make(chan struct{})
	listener := newHandlerTestListener(func(options *ServerOptions) {
		options.MaxConcurrentAdmissionCallbacks = 1
		options.WebTransportAdmission = func(AdmissionRequest) bool {
			close(entered)
			<-releaseCallback
			return true
		}
	})
	runtime := listener.runtime
	request := newHTTPTestRequest(t, http.MethodGet, DefaultHTTPPath)
	first := make(chan error, 1)
	go func() {
		_, err := runtime.invokeAdmission(runtime.options.WebTransportAdmission, request)
		first <- err
	}()

	select {
	case <-entered:
	case <-time.After(rpcTestTimeout):
		t.Fatal("admission callback did not start")
	}
	if admitted, err := runtime.invokeAdmission(runtime.options.WebTransportAdmission, request); admitted || !errors.Is(err, errAdmissionSaturated) {
		t.Fatalf("saturated admission = %t, %v", admitted, err)
	}
	recorder := httptest.NewRecorder()
	if runtime.admitBrowserSession(recorder, request) || recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("saturated admission status = %d, want %d", recorder.Code, http.StatusServiceUnavailable)
	}
	close(releaseCallback)
	select {
	case err := <-first:
		if err != nil {
			t.Fatalf("first admission: %v", err)
		}
	case <-time.After(rpcTestTimeout):
		t.Fatal("first admission did not finish")
	}
}

func TestAdmissionPanicIsContainedAndFutureRequestsContinue(t *testing.T) {
	var calls atomic.Int64
	listener := newHandlerTestListener(func(options *ServerOptions) {
		options.WebTransportAdmission = func(AdmissionRequest) bool {
			if calls.Add(1) == 1 {
				panic("secret admission panic")
			}
			return true
		}
	})
	request := newHTTPTestRequest(t, http.MethodGet, DefaultHTTPPath)

	recorder := httptest.NewRecorder()
	if listener.runtime.admitBrowserSession(recorder, request) || recorder.Code != http.StatusInternalServerError || strings.Contains(recorder.Body.String(), "secret") {
		t.Fatalf("admission panic leaked: status=%d body=%q", recorder.Code, recorder.Body.String())
	}
	if recorder := httptest.NewRecorder(); !listener.runtime.admitBrowserSession(recorder, request) {
		t.Fatalf("request after admission panic was rejected with %d", recorder.Code)
	}
}

// While a shutdown waits for a request of an HTTP/3 connection, that request
// runs to its end, and new ones on the connection are refused: with a GOAWAY,
// after which the client sends none, or a 503 where webtransport-go serves the
// connection, which cannot send one. A client that does not close the connection
// then has http3Linger to receive the end of the response.
func TestShutdownRefusesNewRequestsOnABusyHTTP3Connection(t *testing.T) {
	for name, test := range map[string]struct {
		webTransport bool
		// deaf is a client that does not read the server's control stream, and
		// so ignores a GOAWAY.
		deaf bool
	}{
		"goaway":                              {},
		"ignored goaway":                      {deaf: true},
		"with webtransport":                   {webTransport: true},
		"with webtransport and a deaf client": {webTransport: true, deaf: true},
	} {
		t.Run(name, func(t *testing.T) {
			pki := newTestPKI(t)
			started, cancelled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
			releaseHandler := sync.OnceFunc(func() { close(release) })
			var late atomic.Int64
			server := NewServer()
			options := server.Options()
			options.EnableWebTransport = test.webTransport
			options.HTTPFallback = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/busy" {
					late.Add(1)
					return
				}
				close(started)
				<-r.Context().Done()
				close(cancelled)
				<-release
				_, _ = io.WriteString(w, "finished")
			})
			server.SetOptions(options)
			parent, shutdown := context.WithCancel(t.Context())
			defer shutdown()
			listener := serveTestListenerContext(parent, t, server, ListenOptions{TLSConfig: pki.server})
			// Before the listener's cleanup, which waits for the handler.
			t.Cleanup(releaseHandler)

			ctx, cancel := context.WithTimeout(t.Context(), rpcTestTimeout)
			defer cancel()
			conn, err := quic.DialAddr(ctx, listener.Addr().String(), http3.ConfigureTLSConfig(pki.client.Clone()), withTestHandshakeTimeout(nil))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = conn.CloseWithError(0, "") }()
			var client http.RoundTripper
			if test.deaf {
				client = (&http3.Transport{}).NewRawClientConn(conn)
			} else {
				client = (&http3.Transport{}).NewClientConn(conn)
			}
			get := func(path string) (int, string, error) {
				request, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://localhost"+path, nil)
				if err != nil {
					return 0, "", err
				}
				response, err := client.RoundTrip(request)
				if err != nil {
					return 0, "", err
				}
				defer func() { _ = response.Body.Close() }()
				body, err := io.ReadAll(response.Body)
				return response.StatusCode, string(body), err
			}
			await := func(what string, event <-chan struct{}) {
				t.Helper()
				select {
				case <-event:
				case <-ctx.Done():
					t.Fatalf("timed out waiting for %s", what)
				}
			}

			busy := make(chan error, 1)
			go func() {
				status, body, err := get("/busy")
				if err == nil && (status != http.StatusOK || body != "finished") {
					err = fmt.Errorf("status %d with %q", status, body)
				}
				busy <- err
			}()
			await("the request to start", started)
			shutdown()
			await("the request's context to end", cancelled)

			if test.webTransport {
				if status, _, err := get("/late"); err != nil || status != http.StatusServiceUnavailable {
					t.Fatalf("a new request got status %d, %v; want 503", status, err)
				}
			} else {
				// The GOAWAY may take a moment to arrive. The server rejects the
				// requests of a client that ignores it.
				eventually(t, "new requests to fail", func() bool {
					status, _, err := get("/late")
					if err == nil && status != http.StatusServiceUnavailable {
						t.Fatalf("a new request got status %d, want 503", status)
					}
					return err != nil
				})
			}
			if err := conn.Context().Err(); err != nil {
				t.Fatalf("the connection closed with a request in progress: %v", context.Cause(conn.Context()))
			}
			if late.Load() != 0 {
				t.Fatal("a new request reached its handler")
			}
			released := time.Now()
			releaseHandler()
			if err := <-busy; err != nil {
				t.Fatalf("the request in progress: %v", err)
			}
			if test.deaf {
				await("the server to close the connection", conn.Context().Done())
				if open := time.Since(released); open < http3Linger {
					t.Fatalf("the connection closed %v after the response, want at least %v", open, http3Linger)
				}
			}
		})
	}
}
