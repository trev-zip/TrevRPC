package trevrpc

import (
	"context"
	"errors"
	"io"
	"maps"
	"net/http"
	"os"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
)

// httpResettableStream writes the body of an HTTP request. A body that fails
// resets the request side alone over HTTP/3, and the whole stream over HTTP/2,
// which cannot end one direction of it.
type httpResettableStream struct{ *io.PipeWriter }

func (httpResettableStream) Read([]byte) (int, error) { return 0, errors.New("not read") }
func (s httpResettableStream) resetRequest(uint64) {
	_ = s.CloseWithError(errors.New("upload abandoned"))
}

// openHTTPTestStreams returns a function per HTTP version that sends a request
// to listener whose body is the client's side of a stream.
func openHTTPTestStreams(t *testing.T, pki testPKI, listener *Listener) map[string]func(context.Context) (resettableTestStream, error) {
	t.Helper()
	open := func(roundTripper http.RoundTripper, addr string) func(context.Context) (resettableTestStream, error) {
		return func(ctx context.Context) (resettableTestStream, error) {
			body, writer := io.Pipe()
			request, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+addr+DefaultHTTPPath, body)
			if err != nil {
				return nil, err
			}
			request.Header.Set("Content-Type", httpContentType)
			go func() {
				// The response stays open: the client gives up its upload alone.
				if response, err := roundTripper.RoundTrip(request); err == nil {
					_, _ = io.Copy(io.Discard, response.Body)
					_ = response.Body.Close()
				}
			}()
			return httpResettableStream{writer}, nil
		}
	}
	http3Transport := &http3.Transport{TLSClientConfig: pki.client.Clone()}
	t.Cleanup(func() { _ = http3Transport.Close() })
	protocols := new(http.Protocols)
	protocols.SetHTTP2(true)
	http2Transport := &http.Transport{TLSClientConfig: pki.client.Clone(), Protocols: protocols}
	t.Cleanup(http2Transport.CloseIdleConnections)
	return map[string]func(context.Context) (resettableTestStream, error){
		"http3": open(http3Transport, listener.Addr().String()),
		"http2": open(http2Transport, listener.TCPAddr().String()),
	}
}

// requestHabit is what a handler does with its requests before it waits for
// its context.
type requestHabit struct {
	name string
	// use receives from requests, and reports how that failed.
	use func(MessageStream[*testMessage]) error
	// unread is how many messages the client sends that the handler does not
	// receive, which wait in the transport ahead of the reset.
	unread int
}

func requestHabits() []requestHabit {
	receiveOne := func(requests MessageStream[*testMessage]) error {
		_, err := requests.Recv()
		return err
	}
	return []requestHabit{
		{name: "never receives", use: func(MessageStream[*testMessage]) error { return nil }},
		{name: "stops receiving", use: receiveOne},
		{name: "leaves messages unread", use: receiveOne, unread: 3},
		{name: "closes its requests", use: func(requests MessageStream[*testMessage]) error {
			return errors.Join(receiveOne(requests), requests.Close())
		}},
		{name: "receives on another goroutine", use: func(requests MessageStream[*testMessage]) error {
			go func() {
				for {
					if _, err := requests.Recv(); err != nil {
						return
					}
				}
			}()
			return nil
		}},
	}
}

// TestPeerResetOfTheRequestStreamCancelsAHandlerThatDoesNotReceive resets the
// request side alone of streaming calls whose handlers wait for something
// other than their next request: the context of each ends all the same, and the
// call is Cancelled, on every transport and whatever is left unread.
func TestPeerResetOfTheRequestStreamCancelsAHandlerThatDoesNotReceive(t *testing.T) {
	pki := newTestPKI(t)
	waiting := make(chan error, 1)
	cancelled := make(chan struct{}, 1)
	var capture *finishedCapture
	habits := requestHabits()
	listener := startTestListenerWith(t, pki, nil, func(server *Server) {
		capture = newFinishedCapture(server)
		for i, habit := range habits {
			wait := func(ctx context.Context, requests MessageStream[*testMessage]) {
				waiting <- habit.use(requests)
				select {
				case <-ctx.Done():
					cancelled <- struct{}{}
				case <-time.After(rpcTestTimeout):
				}
			}
			RegisterClientStreaming(server, testPath("Upload"+string(rune('A'+i))), newTestMessage, func(ctx context.Context, requests MessageStream[*testMessage]) (*testMessage, error) {
				wait(ctx, requests)
				return &testMessage{}, nil
			})
			RegisterBidirectionalStreaming(server, testPath("Chat"+string(rune('A'+i))), newTestMessage, func(ctx context.Context, requests MessageStream[*testMessage]) (MessageStream[*testMessage], error) {
				wait(ctx, requests)
				return newEmptyStream[*testMessage](), nil
			})
		}
	})
	transports := openRawTestStreams(t, pki, listener)
	maps.Copy(transports, openHTTPTestStreams(t, pki, listener))
	// The requests of a call with a flow are read by a goroutine of their own.
	transports["quic with datagrams"] = transports["quic"]
	var flow uint64

	for name, openStream := range transports {
		for i, habit := range habits {
			for method, kind := range map[string]RPCKind{"Upload": RPCKindClientStreaming, "Chat": RPCKindBidirectionalStreaming} {
				t.Run(name+"/"+method+"/"+habit.name, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), rpcTestTimeout)
					defer cancel()
					stream, err := openStream(ctx)
					if err != nil {
						t.Fatal(err)
					}
					request := newWireRequest(testPath(method + string(rune('A'+i))))
					request.Kind = kind
					if name == "quic with datagrams" {
						flow++
						request.DatagramFlow = flow
					}
					messages := []string{encodedTestMessage(t, "first")}
					for range habit.unread {
						messages = append(messages, encodedTestMessage(t, "unread"))
					}
					if _, err := stream.Write(testRequestBytes(t, request, messages...)); err != nil {
						t.Fatalf("write request: %v", err)
					}
					select {
					case err := <-waiting:
						if err != nil {
							t.Fatalf("handler: %v", err)
						}
					case <-ctx.Done():
						t.Fatal("the handler never ran")
					}
					stream.resetRequest(streamErrorCancelled)

					select {
					case <-cancelled:
					case <-ctx.Done():
						t.Fatal("the handler's context never ended")
					}
					if event := capture.next(t); event.Code != CodeCancelled {
						t.Fatalf("finished %v with %v, want Cancelled", event.Code, event.Err)
					}
				})
			}
		}
	}
}

// scriptedProbe is the receive stream of a requestWatch, which counts its
// probes.
type scriptedProbe struct {
	probes atomic.Int32
	err    atomic.Pointer[error]
}

func (p *scriptedProbe) Read(data []byte) (int, error) {
	if len(data) > 0 {
		panic("a probe consumed data")
	}
	p.probes.Add(1)
	if err := p.err.Load(); err != nil {
		return 0, *err
	}
	return 0, nil
}

type scriptedProbeStream struct {
	rpcStream
	probe   *scriptedProbe
	watcher *requestWatcher
}

func (s scriptedProbeStream) trevrpcRequestProbe() (io.Reader, *requestWatcher) {
	return s.probe, s.watcher
}

// TestRequestWatchProbesOnlyWhileNothingReads checks that a call costs no
// probes while its handler waits for a request, however long, that they go on
// once it stops receiving, and that they end with the request side or the call.
func TestRequestWatchProbesOnlyWhileNothingReads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		probe := &scriptedProbe{}
		ctx, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)
		expectProbes := func(when string, want int32) {
			t.Helper()
			synctest.Wait()
			if got := probe.probes.Swap(0); got != want {
				t.Fatalf("%s: %d probes, want %d", when, got, want)
			}
		}
		watch := watchRequest(scriptedProbeStream{probe: probe, watcher: new(requestWatcher)}, cancel)
		time.Sleep(2*requestProbeInterval + time.Millisecond)
		expectProbes("before the first receive", 2)

		watch.beginRead()
		time.Sleep(100 * requestProbeInterval)
		expectProbes("during a receive", 0)
		watch.endRead(nil)
		time.Sleep(requestProbeInterval)
		expectProbes("after a receive", 1)

		// A read that a deadline interrupts leaves the request side open.
		watch.beginRead()
		watch.endRead(os.ErrDeadlineExceeded)
		expectProbes("after an interrupted receive", 1)
		if ctx.Err() != nil {
			t.Fatal("the call was cancelled while its request side was open")
		}

		reset := error(&quic.StreamError{ErrorCode: streamErrorCancelled, Remote: true})
		probe.err.Store(&reset)
		time.Sleep(requestProbeInterval)
		expectProbes("after the reset", 1)
		if status := contextStatus(ctx); ctx.Err() == nil || status.Code != CodeCancelled {
			t.Fatalf("the call ended as %v, want Cancelled", status)
		}
		time.Sleep(10 * requestProbeInterval)
		expectProbes("after the end", 0)
	})
}

// TestRequestWatchLeavesACallThatWasNotReset checks that a request side that
// ends otherwise, or a call that is over, ends the watch without cancelling.
func TestRequestWatchLeavesACallThatWasNotReset(t *testing.T) {
	stopped := error(&quic.StreamError{ErrorCode: streamErrorCancelled})
	finished := io.EOF
	for name, end := range map[string]*error{"finished": &finished, "stopped by the server": &stopped, "call over": nil} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				probe := &scriptedProbe{}
				ctx, cancel := context.WithCancelCause(t.Context())
				defer cancel(nil)
				watch := watchRequest(scriptedProbeStream{probe: probe, watcher: new(requestWatcher)}, cancel)
				want := int32(0)
				if probe.err.Store(end); end == nil {
					watch.stop()
				} else {
					want = 1
				}
				time.Sleep(10 * requestProbeInterval)
				synctest.Wait()
				if got := probe.probes.Load(); got != want || ctx.Err() != nil {
					t.Fatalf("%d probes, context %v; want %d and a running call", got, ctx.Err(), want)
				}
			})
		})
	}
}

// TestRequestWatcherServesTheCallsOfAConnection checks that the calls of one
// connection are probed whatever the others do: some receive, some end between
// or during sweeps, and a reset cancels only its own call.
func TestRequestWatcherServesTheCallsOfAConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		type call struct {
			probe *scriptedProbe
			ctx   context.Context
			watch *requestWatch
		}
		watcher := new(requestWatcher)
		start := func() call {
			probe := &scriptedProbe{}
			ctx, cancel := context.WithCancelCause(t.Context())
			t.Cleanup(func() { cancel(nil) })
			return call{probe, ctx, watchRequest(scriptedProbeStream{probe: probe, watcher: watcher}, cancel)}
		}
		sweep := func() {
			time.Sleep(requestProbeInterval)
			synctest.Wait()
		}
		calls := make([]call, 6)
		for i := range calls {
			calls[i] = start()
		}
		reset := error(&quic.StreamError{ErrorCode: streamErrorCancelled, Remote: true})
		calls[0].watch.stop()
		calls[3].watch.stop()
		calls[3].watch.stop()
		calls[2].watch.beginRead()
		calls[4].probe.err.Store(&reset)
		time.Sleep(time.Millisecond)
		sweep()
		for i, want := range []int32{0, 1, 0, 0, 1, 1} {
			if got := calls[i].probe.probes.Load(); got != want {
				t.Fatalf("call %d: %d probes, want %d", i, got, want)
			}
			if cancelled := calls[i].ctx.Err() != nil; cancelled != (i == 4) {
				t.Fatalf("call %d: cancelled = %v", i, cancelled)
			}
		}

		// With every other call over, the receiving one stops the timer, and a
		// new call starts it again.
		calls[1].watch.stop()
		calls[5].watch.stop()
		sweep()
		watcher.mu.Lock()
		running, watches := watcher.running, len(watcher.watches)
		watcher.mu.Unlock()
		if running || watches != 1 {
			t.Fatalf("running = %v with %d watches, want a stopped timer and the receiving call", running, watches)
		}
		late := start()
		late.probe.err.Store(&reset)
		sweep()
		if late.ctx.Err() == nil {
			t.Fatal("the reset of a call that started on an idle connection was missed")
		}
		calls[2].watch.endRead(nil)
		calls[2].probe.err.Store(&reset)
		sweep()
		if calls[2].ctx.Err() == nil {
			t.Fatal("the reset after a long receive was missed")
		}
	})
}
