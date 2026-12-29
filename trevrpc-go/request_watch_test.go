package trevrpc

import (
	"context"
	"errors"
	"io"
	"maps"
	"net/http"
	"os"
	"sync"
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

// startHTTPCall is a raw client of an HTTP version: it sends body as an RPC
// request to the listener it was made for, and returns the response.
type startHTTPCall func(ctx context.Context, body io.Reader) (*http.Response, error)

// rawHTTPClients returns a client of listener per HTTP version.
func rawHTTPClients(t *testing.T, pki testPKI, listener *Listener) map[string]startHTTPCall {
	t.Helper()
	start := func(roundTripper http.RoundTripper, addr string) startHTTPCall {
		return func(ctx context.Context, body io.Reader) (*http.Response, error) {
			request, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+addr+DefaultHTTPPath, body)
			if err != nil {
				return nil, err
			}
			request.Header.Set("Content-Type", httpContentType)
			return roundTripper.RoundTrip(request)
		}
	}
	http3Transport := &http3.Transport{TLSClientConfig: pki.client.Clone()}
	t.Cleanup(func() { _ = http3Transport.Close() })
	protocols := new(http.Protocols)
	protocols.SetHTTP2(true)
	http2Transport := &http.Transport{TLSClientConfig: pki.client.Clone(), Protocols: protocols}
	t.Cleanup(http2Transport.CloseIdleConnections)
	return map[string]startHTTPCall{
		"http3": start(http3Transport, listener.Addr().String()),
		"http2": start(http2Transport, listener.TCPAddr().String()),
	}
}

// openHTTPTestStreams returns a function per HTTP version that sends a request
// to listener whose body is the client's side of a stream.
func openHTTPTestStreams(t *testing.T, pki testPKI, listener *Listener) map[string]func(context.Context) (resettableTestStream, error) {
	t.Helper()
	streams := map[string]func(context.Context) (resettableTestStream, error){}
	for version, start := range rawHTTPClients(t, pki, listener) {
		streams[version] = func(ctx context.Context) (resettableTestStream, error) {
			body, writer := io.Pipe()
			go func() {
				// The response stays open: the client gives up its upload alone.
				if response, err := start(ctx, body); err == nil {
					_, _ = io.Copy(io.Discard, response.Body)
					_ = response.Body.Close()
				}
			}()
			return httpResettableStream{writer}, nil
		}
	}
	return streams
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

// habitMethods are the methods that registerHabits registers for each habit, and
// the kinds of their calls.
var habitMethods = map[string]RPCKind{"Upload": RPCKindClientStreaming, "Chat": RPCKindBidirectionalStreaming}

func habitPath(method string, habit int) string { return testPath(method + string(rune('A'+habit))) }

// registerHabits registers the methods for each of requestHabits, whose
// handlers call handle and then succeed.
func registerHabits(server *Server, handle func(context.Context, requestHabit, MessageStream[*testMessage])) {
	for i, habit := range requestHabits() {
		RegisterClientStreaming(server, habitPath("Upload", i), newTestMessage, func(ctx context.Context, requests MessageStream[*testMessage]) (*testMessage, error) {
			handle(ctx, habit, requests)
			return &testMessage{}, nil
		})
		RegisterBidirectionalStreaming(server, habitPath("Chat", i), newTestMessage, func(ctx context.Context, requests MessageStream[*testMessage]) (MessageStream[*testMessage], error) {
			handle(ctx, habit, requests)
			return newEmptyStream[*testMessage](), nil
		})
	}
}

// startHabitCall opens a stream and sends the request of a method of
// registerHabits on it, with as many messages as the habit asks for. flow is the
// call's datagram flow, or 0.
func startHabitCall(ctx context.Context, t *testing.T, open func(context.Context) (resettableTestStream, error), method string, habit int, flow uint64) resettableTestStream {
	t.Helper()
	stream, err := open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	request := newWireRequest(habitPath(method, habit))
	request.Kind = habitMethods[method]
	request.DatagramFlow = flow
	messages := []string{encodedTestMessage(t, "first")}
	for range requestHabits()[habit].unread {
		messages = append(messages, encodedTestMessage(t, "unread"))
	}
	if _, err := stream.Write(testRequestBytes(t, request, messages...)); err != nil {
		t.Fatalf("write request: %v", err)
	}
	return stream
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
	listener := startTestListenerWith(t, pki, nil, func(server *Server) {
		capture = newFinishedCapture(server)
		registerHabits(server, func(ctx context.Context, habit requestHabit, requests MessageStream[*testMessage]) {
			waiting <- habit.use(requests)
			select {
			case <-ctx.Done():
				cancelled <- struct{}{}
			case <-time.After(rpcTestTimeout):
			}
		})
	})
	transports := openRawTestStreams(t, pki, listener)
	maps.Copy(transports, openHTTPTestStreams(t, pki, listener))
	// The requests of a call with a flow are read by a goroutine of their own.
	transports["quic with datagrams"] = transports["quic"]
	var flows uint64

	for name, openStream := range transports {
		for i, habit := range requestHabits() {
			for method := range habitMethods {
				t.Run(name+"/"+method+"/"+habit.name, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), rpcTestTimeout)
					defer cancel()
					var flow uint64
					if name == "quic with datagrams" {
						flows++
						flow = flows
					}
					stream := startHabitCall(ctx, t, openStream, method, i, flow)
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

// TestShutdownEndsCallsWhoseHandlersDoNotReceive shuts a server down while the
// request sides of its calls are watched for resets, on every transport with a
// watch. Every call ends once, as Unavailable unless its client reset it first,
// and the server stops, whether the resets arrive before the shutdown, while
// the handlers still run after it, or not at all.
func TestShutdownEndsCallsWhoseHandlersDoNotReceive(t *testing.T) {
	// probes is long enough for the watch to look at every call.
	const probes = requestProbeInterval + requestProbeInterval/2
	for name, test := range map[string]struct {
		// resetBefore and resetAfter say when the clients reset their request
		// sides, if they do.
		resetBefore, resetAfter bool
		// outlive makes the handlers run on past GracefulShutdownTimeout.
		outlive bool
	}{
		"without a reset":                     {},
		"reset just before":                   {resetBefore: true},
		"reset while handlers wind up":        {resetAfter: true},
		"handlers outlive the timeout":        {outlive: true},
		"reset, handlers outlive the timeout": {resetBefore: true, outlive: true},
	} {
		t.Run(name, func(t *testing.T) {
			pki := newTestPKI(t)
			metrics := &recordingMetrics{}
			var server *Server
			waiting := make(chan error)
			finish := make(chan struct{})
			finishHandlers := sync.OnceFunc(func() { close(finish) })
			defer finishHandlers()
			var cancelled atomic.Int64
			listener, stop := serveForShutdownTest(t, pki, func(s *Server) {
				server = s
				if test.outlive {
					options := s.Options()
					options.GracefulShutdownTimeout = 100 * time.Millisecond
					s.SetOptions(options)
				}
				s.SetMetrics(metrics)
				registerHabits(s, func(ctx context.Context, habit requestHabit, requests MessageStream[*testMessage]) {
					waiting <- habit.use(requests)
					<-ctx.Done()
					cancelled.Add(1)
					<-finish
				})
			})
			ctx, cancel := context.WithTimeout(t.Context(), rpcTestTimeout)
			defer cancel()

			transports := openRawTestStreams(t, pki, listener)
			transports["http3"] = openHTTPTestStreams(t, pki, listener)["http3"]
			var streams []resettableTestStream
			start := func(open func(context.Context) (resettableTestStream, error), method string, habit int, flow uint64) {
				streams = append(streams, startHabitCall(ctx, t, open, method, habit, flow))
				select {
				case err := <-waiting:
					if err != nil {
						t.Fatalf("handler: %v", err)
					}
				case <-ctx.Done():
					t.Fatal("the handler never ran")
				}
			}
			for method := range habitMethods {
				for habit := range requestHabits() {
					for _, open := range transports {
						start(open, method, habit, 0)
					}
					start(transports["quic"], method, habit, uint64(len(streams)+1))
				}
			}
			calls := int64(len(streams))
			reset := func() {
				for _, stream := range streams {
					stream.resetRequest(streamErrorCancelled)
				}
			}

			if test.resetBefore {
				reset()
			}
			switch {
			case test.resetAfter:
				go func() {
					defer finishHandlers()
					if waitUntil(func() bool { return cancelled.Load() == calls }) {
						reset()
						time.Sleep(probes)
					}
				}()
			case !test.outlive:
				finishHandlers()
			}
			stop()
			if test.outlive {
				// The watches of calls that still run find closed connections.
				time.Sleep(probes)
				finishHandlers()
			}

			waitForServerExecutionCount(t, server, 0)
			var finished []RPCFinished
			eventually(t, "every call to finish", func() bool {
				_, finished = metrics.snapshot()
				return int64(len(finished)) >= calls
			})
			if got := cancelled.Load(); int64(len(finished)) != calls || got != calls {
				t.Fatalf("%d calls finished and %d handlers saw their context end, want %d", len(finished), got, calls)
			}
			for _, event := range finished {
				if event.Code != CodeUnavailable && (!test.resetBefore || event.Code != CodeCancelled) {
					t.Errorf("%s over %v finished %v (%v)", event.Method, event.Transport, event.Code, event.Err)
				}
			}
			if held := len(listener.runtime.requestLimit); held != 0 {
				t.Fatalf("%d request slots are still held", held)
			}
		})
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
