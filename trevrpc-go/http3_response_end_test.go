package trevrpc

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	"github.com/quic-go/quic-go/qlog"
	"github.com/quic-go/quic-go/qlogwriter"
)

// serveHTTP3TakeOver serves HTTP/3 on loopback with a handler that sends the
// response header, takes the stream over as handleHTTPRPC does, and passes it
// to handle, which ends it with endHTTP3Response. It returns the address.
func serveHTTP3TakeOver(t *testing.T, pki testPKI, handle func(*http3.Stream)) string {
	t.Helper()
	tlsConfig := pki.server.Clone()
	tlsConfig.NextProtos = []string{http3.NextProtoH3}
	listener, err := quic.ListenAddr("127.0.0.1:0", tlsConfig, withTestHandshakeTimeout(nil))
	if err != nil {
		t.Fatal(err)
	}
	server := &http3.Server{
		// quic-go logs a handler's panic; the panic test makes one on purpose.
		Logger: slog.New(slog.DiscardHandler),
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
			if err := http.NewResponseController(w).Flush(); err != nil {
				return
			}
			handle(w.(http3.HTTPStreamer).HTTPStream())
		}),
	}
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = server.ServeListener(listener)
	}()
	t.Cleanup(func() {
		_ = server.Close()
		_ = listener.Close()
		<-served
	})
	return listener.Addr().String()
}

// openHTTP3TestRequest sends the header of a GET with an open-ended body to
// addr over a connection of its own, and returns the request stream and the
// response body, which the test's cleanup closes, or the error that ended the
// response before its header. GET leaves the request without a
// content-length, so the client can go on writing to the stream. The body is
// left to the test, because the server's STOP_SENDING may fail any write once
// the header is out.
func openHTTP3TestRequest(ctx context.Context, t *testing.T, pki testPKI, addr string) (*http3.RequestStream, io.Reader, error) {
	t.Helper()
	tlsConfig := clientTLSConfig(pki.client, "localhost")
	tlsConfig.NextProtos = []string{http3.NextProtoH3}
	conn, err := quic.DialAddr(ctx, addr, tlsConfig, withTestHandshakeTimeout(nil))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.CloseWithError(0, "") })
	stream, err := (&http3.Transport{}).NewClientConn(conn).OpenRequestStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+addr+"/", http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.SendRequestHeader(request); err != nil {
		t.Fatal(err)
	}
	response, err := stream.ReadResponse()
	if err != nil {
		return stream, nil, err
	}
	t.Cleanup(func() { _ = response.Body.Close() })
	if response.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", response.StatusCode)
	}
	return stream, response.Body, nil
}

// readHTTP3TestResponse returns what is left of a response body that
// openHTTP3TestRequest opened, and the error that ended it, nil for FIN.
func readHTTP3TestResponse(t *testing.T, body io.Reader, err error) ([]byte, error) {
	t.Helper()
	if err != nil {
		return nil, err
	}
	return io.ReadAll(body)
}

// http3StreamErrorCode returns the HTTP/3 error code of a stream error the
// peer sent, as quic-go or its http3 package reports it, or false for any
// other error.
func http3StreamErrorCode(err error) (http3.ErrCode, bool) {
	if streamErr, ok := errors.AsType[*quic.StreamError](err); ok {
		return http3.ErrCode(streamErr.ErrorCode), streamErr.Remote
	}
	if httpErr, ok := errors.AsType[*http3.Error](err); ok {
		return httpErr.ErrorCode, httpErr.Remote
	}
	return 0, false
}

// writeUntilStopped writes to the request side of stream until the server's
// STOP_SENDING fails the write, and returns that error.
func writeUntilStopped(t *testing.T, stream *http3.RequestStream) error {
	t.Helper()
	if err := stream.SetWriteDeadline(time.Now().Add(rpcTestTimeout)); err != nil {
		t.Fatal(err)
	}
	chunk := make([]byte, 16<<10)
	for {
		if _, err := stream.Write(chunk); err != nil {
			return err
		}
	}
}

// TestEndHTTP3Response checks that a response on a stream taken over from
// quic-go's HTTP/3 server ends as the server would have ended it: with FIN and
// STOP_SENDING H3_NO_ERROR for the unread request, with H3_INTERNAL_ERROR both
// ways when the handler panics, and with a reset, not FIN, after a write that
// failed partway through a DATA frame.
func TestEndHTTP3Response(t *testing.T) {
	pki := newTestPKI(t)

	t.Run("fin", func(t *testing.T) {
		addr := serveHTTP3TakeOver(t, pki, func(stream *http3.Stream) {
			defer endHTTP3Response(stream)
			_, _ = stream.Write([]byte("response"))
		})
		ctx, cancel := context.WithTimeout(t.Context(), rpcTestTimeout)
		defer cancel()
		stream, body, err := openHTTP3TestRequest(ctx, t, pki, addr)
		got, err := readHTTP3TestResponse(t, body, err)
		if err != nil || string(got) != "response" {
			t.Fatalf("response body = %q, %v; want %q and FIN", got, err, "response")
		}
		err = writeUntilStopped(t, stream)
		if code, ok := http3StreamErrorCode(err); !ok || code != http3.ErrCodeNoError {
			t.Fatalf("request write failed with %v, want STOP_SENDING H3_NO_ERROR", err)
		}
	})

	t.Run("panic", func(t *testing.T) {
		addr := serveHTTP3TakeOver(t, pki, func(stream *http3.Stream) {
			defer endHTTP3Response(stream)
			panic("handler panic")
		})
		ctx, cancel := context.WithTimeout(t.Context(), rpcTestTimeout)
		defer cancel()
		// The reset may overtake the response header.
		stream, body, err := openHTTP3TestRequest(ctx, t, pki, addr)
		_, err = readHTTP3TestResponse(t, body, err)
		if code, ok := http3StreamErrorCode(err); !ok || code != http3.ErrCodeInternalError {
			t.Fatalf("response read failed with %v, want RESET_STREAM H3_INTERNAL_ERROR", err)
		}
		err = writeUntilStopped(t, stream)
		if code, ok := http3StreamErrorCode(err); !ok || code != http3.ErrCodeInternalError {
			t.Fatalf("request write failed with %v, want STOP_SENDING H3_INTERNAL_ERROR", err)
		}
	})

	t.Run("partial data frame", func(t *testing.T) {
		// The handler writes more than the client's flow-control window lets
		// through, so the write passes its deadline partway through its DATA
		// frame; the client reads nothing until the handler has ended.
		written := make(chan error, 1)
		addr := serveHTTP3TakeOver(t, pki, func(stream *http3.Stream) {
			defer endHTTP3Response(stream)
			_ = stream.SetWriteDeadline(time.Now().Add(100 * time.Millisecond))
			_, err := stream.Write(make([]byte, 16<<20))
			written <- err
		})
		ctx, cancel := context.WithTimeout(t.Context(), rpcTestTimeout)
		defer cancel()
		_, body, err := openHTTP3TestRequest(ctx, t, pki, addr)
		if err != nil {
			t.Fatalf("response header: %v", err)
		}
		select {
		case err := <-written:
			if !errors.Is(err, context.DeadlineExceeded) {
				var netErr interface{ Timeout() bool }
				if !errors.As(err, &netErr) || !netErr.Timeout() {
					t.Fatalf("handler write = %v, want a deadline error", err)
				}
			}
		case <-ctx.Done():
			t.Fatal("the handler's write never ended")
		}
		_, err = readHTTP3TestResponse(t, body, nil)
		if code, ok := http3StreamErrorCode(err); !ok || code != http3.ErrCodeRequestCanceled {
			t.Fatalf("response read failed with %v, want RESET_STREAM H3_REQUEST_CANCELLED", err)
		}
	})
}

// streamPriorityRecorder is a quic.Config Tracer that records the priorities
// the traced connections give their streams.
type streamPriorityRecorder struct {
	mu      sync.Mutex
	updates map[quic.StreamID][]callPriority
}

func (r *streamPriorityRecorder) AddProducer() qlogwriter.Recorder { return r }

func (*streamPriorityRecorder) SupportsSchemas(schema string) bool {
	return schema == qlog.EventSchema
}

func (r *streamPriorityRecorder) RecordEvent(event qlogwriter.Event) {
	update, ok := event.(qlog.StreamPriorityUpdated)
	if !ok {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.updates == nil {
		r.updates = make(map[quic.StreamID][]callPriority)
	}
	r.updates[update.StreamID] = append(r.updates[update.StreamID], callPriority{Urgency: uint8(update.Urgency), Incremental: update.Incremental})
}

func (*streamPriorityRecorder) Close() error { return nil }

func (r *streamPriorityRecorder) tracer(context.Context, bool, quic.ConnectionID) qlogwriter.Trace {
	return r
}

// priorities returns the priorities stream was given, in order.
func (r *streamPriorityRecorder) priorities(stream quic.StreamID) []callPriority {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.updates[stream])
}

// TestHTTP3ResponseTakesTheCallPriority makes calls over the ordinary HTTP/3
// mapping with RFC 9218's Priority request header, and reads the priorities
// the server's QUIC stack gave each response stream. quic-go applies the
// header when the request arrives; after it the REQUEST's priority, or else
// the route's default, takes precedence, and a handler's change after that.
// Without either, the header's stays.
func TestHTTP3ResponseTakesTheCallPriority(t *testing.T) {
	pki := newTestPKI(t)
	header := newCallPriority(1, false)
	routeDefault := newCallPriority(5, false)
	requested := newCallPriority(6, true)
	handlerSet := newCallPriority(2, true)

	streams := make(chan quic.StreamID, 1)
	handler := func(change bool) func(context.Context, *testMessage) (*testMessage, error) {
		return func(ctx context.Context, request *testMessage) (*testMessage, error) {
			state := ctx.Value(handlerContextKey{}).(*callState)
			stream, ok := state.request.priorityStream.(*http3.Stream)
			if !ok {
				return nil, Internal("the server does not reach the HTTP/3 stream")
			}
			if change {
				if err := SetResponsePriority(ctx, handlerSet.Urgency, handlerSet.Incremental); err != nil {
					return nil, err
				}
			}
			streams <- stream.StreamID()
			return request, nil
		}
	}
	recorder := new(streamPriorityRecorder)
	server := NewServer()
	options := server.Options()
	options.EnableHTTP = true
	server.SetOptions(options)
	RegisterUnary(server, testPath("Plain"), newTestMessage, handler(false))
	RegisterUnary(server, testPath("Default"), newTestMessage, handler(false), RoutePriority(routeDefault.Urgency, routeDefault.Incremental))
	RegisterUnary(server, testPath("Change"), newTestMessage, handler(true), RoutePriority(routeDefault.Urgency, routeDefault.Incremental))
	listener := serveTestListener(t, server, ListenOptions{TLSConfig: pki.server, QUICConfig: &quic.Config{Tracer: recorder.tracer}})

	roundTripper := &http3.Transport{TLSClientConfig: pki.client.Clone()}
	t.Cleanup(func() { _ = roundTripper.Close() })
	for _, tt := range []struct {
		name     string
		method   string
		priority *callPriority
		want     callPriority
	}{
		{"header only", "Plain", nil, header},
		{"route default", "Default", nil, routeDefault},
		{"request", "Default", &requested, requested},
		{"handler", "Change", &requested, handlerSet},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), rpcTestTimeout)
			defer cancel()
			request := newWireRequest(testPath(tt.method))
			if tt.priority != nil {
				request.Priority = tt.priority.wire()
			}
			body := testRequestBytes(t, request, "")
			httpRequest, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+listener.Addr().String()+DefaultHTTPPath, bytes.NewReader(body))
			if err != nil {
				t.Fatal(err)
			}
			httpRequest.Header.Set("Content-Type", httpContentType)
			httpRequest.Header.Set("Priority", "u=1")
			response, err := roundTripper.RoundTrip(httpRequest)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = response.Body.Close() }()
			reader := newFrameReader(response.Body, DefaultMaxFrameSize, -1)
			var status testFrame
			for {
				next, err := reader.next()
				if err != nil {
					t.Fatalf("response ended before its STATUS: %v", err)
				}
				if next.typ == frameTypeStatus {
					if status, err = decodeTestFrame(next); err != nil {
						t.Fatal(err)
					}
					break
				}
			}
			if code := CodeFromUint32(status.Status); code != CodeOK {
				t.Fatalf("STATUS = %v (%s), want OK", code, status.Message)
			}
			// quic-go records a priority as the stream takes it, so the
			// response stream has every one the handler saw by now.
			stream := <-streams
			got := recorder.priorities(stream)
			if len(got) == 0 || got[0] != header {
				t.Fatalf("priorities of the response stream = %+v, want the header's %+v first", got, header)
			}
			if last := got[len(got)-1]; last != tt.want {
				t.Fatalf("priorities of the response stream = %+v, want %+v last", got, tt.want)
			}
		})
	}
}
