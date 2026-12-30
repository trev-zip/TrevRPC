package trevrpc

import (
	"context"
	"errors"
	"io"
	"math"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

const (
	limitedStreamPath    = "/example.Greeter/LimitedStream"
	limitedDroppablePath = "/example.Greeter/LimitedDroppable"
	limitedDatagramPath  = "/example.Greeter/LimitedDatagrams"
)

// numberedStream sends numbered messages until the call ends, or as many as
// count says, if it is positive.
type numberedStream struct {
	ctx   context.Context
	count int
	sent  int
	// large pads the messages.
	large bool
}

func (s *numberedStream) Recv() (*testMessage, error) {
	if err := s.ctx.Err(); err != nil {
		return nil, err
	}
	if s.count > 0 && s.sent == s.count {
		return nil, io.EOF
	}
	s.sent++
	if s.large {
		return &testMessage{Value: strings.Repeat("x", 1000)}, nil
	}
	return &testMessage{Value: strconv.Itoa(s.sent)}, nil
}

func (*numberedStream) Close() error { return nil }

// registerLimitedService registers server-streaming calls that go on until
// the client ends them, which ended hears of, or send as many messages as the
// request says.
func registerLimitedService(server *Server, ended chan<- string) {
	for path, delivery := range map[string]Delivery{
		limitedStreamPath:    DeliveryReliable,
		limitedDroppablePath: DeliveryDroppable,
		limitedDatagramPath:  DeliveryUnreliable,
	} {
		RegisterServerStreaming(server, path, newTestMessage,
			func(ctx context.Context, request *testMessage) (MessageStream[*testMessage], error) {
				count, _ := strconv.Atoi(request.Value)
				if count == 0 {
					context.AfterFunc(ctx, func() { ended <- path })
				}
				return &numberedStream{ctx: ctx, count: count, large: request.Value == "large"}, nil
			}, RouteDelivery(MethodDelivery{Responses: delivery}))
	}
}

func requireLimitError(t *testing.T, err error, code Code, message string) {
	t.Helper()
	status := StatusFromError(err)
	if err == nil || status.Code != code || status.Message != message {
		t.Fatalf("call ended with %v, want %v: %s", err, code, message)
	}
}

func TestResponseLimitsEndTheCallOverEveryTransport(t *testing.T) {
	pki := newTestPKI(t)
	ended := make(chan string, 100)
	listener := startTestListenerWith(t, pki, func(options *ServerOptions) { options.EnableWebTransport = true },
		func(server *Server) { registerLimitedService(server, ended) })
	datagrams, _ := dialDatagramChannel(t, pki, listener)
	clients := map[string]Transport{
		"quic":         datagrams,
		"qmux":         newQMuxTestClient(t, pki, listener),
		"webtransport": newWebTransportTestClient(t, pki, listener, testOrigin, nil),
		"websocket":    newWebSocketTestClient(t, pki, listener, testOrigin),
	}
	paths := map[string]Delivery{
		limitedStreamPath:    DeliveryReliable,
		limitedDroppablePath: DeliveryDroppable,
		limitedDatagramPath:  DeliveryUnreliable,
	}
	// A message with a value of one digit has three bytes.
	limits := []struct {
		name, message string
		option        CallOption
	}{
		{"messages", "response stream exceeded maximum of 4 messages", WithMaxResponseMessages(4)},
		{"bytes", "response stream exceeded maximum body size of 14 bytes", WithMaxResponseStreamBodySize(14)},
	}
	for name, client := range clients {
		for path, delivery := range paths {
			for _, limit := range limits {
				t.Run(name+path+"/"+limit.name, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(context.Background(), rpcTestTimeout)
					defer cancel()
					options := []CallOption{limit.option, WithDelivery(MethodDelivery{Responses: delivery})}
					// As many as the limit lets through are no error, and nor is their end.
					exact, err := ServerStreaming[*testMessage, *testMessage](ctx, client, path, &testMessage{Value: "4"}, newTestMessage, options...)
					if err != nil {
						t.Fatal(err)
					}
					for _, err := range Messages(exact) {
						if err != nil {
							t.Fatalf("a stream within its limit failed: %v", err)
						}
					}

					call, err := ServerStreaming[*testMessage, *testMessage](ctx, client, path, &testMessage{}, newTestMessage, options...)
					if err != nil {
						t.Fatal(err)
					}
					received := 0
					for err == nil {
						if _, err = call.Recv(); err == nil {
							received++
						}
					}
					requireLimitError(t, err, CodeResourceExhausted, limit.message)
					// The messages of message streams that wait are dropped with the call.
					if received > 4 || (delivery == DeliveryReliable && received != 4) {
						t.Fatalf("received %d messages, want 4", received)
					}
					if _, again := call.Recv(); !errors.Is(again, err) {
						t.Fatalf("later Recv() = %v, want %v again", again, err)
					}
					select {
					case got := <-ended:
						if got != path {
							t.Fatalf("%s ended, want %s", got, path)
						}
					case <-ctx.Done():
						t.Fatal("the server did not hear that the call is over")
					}
				})
			}
		}
	}
}

// A call that fails for what a response frame has, not for the stream's end,
// tells the server, which would otherwise go on with it.
func TestACallThatRefusesAResponseFrameCancelsItOnTheServer(t *testing.T) {
	pki := newTestPKI(t)
	ended := make(chan string, 1)
	listener := startTestListenerWith(t, pki, nil, func(server *Server) { registerLimitedService(server, ended) })
	ctx, cancel := context.WithTimeout(context.Background(), rpcTestTimeout)
	defer cancel()
	channel, err := Dial(ctx, listener.Addr().String(), DialOptions{TLSConfig: pki.client, MaxFrameSize: 64})
	if err != nil {
		t.Fatal(err)
	}
	closeOnCleanup(t, channel)
	call, err := ServerStreaming[*testMessage, *testMessage](ctx, channel, limitedStreamPath, &testMessage{Value: "large"}, newTestMessage)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := call.Recv(); err == nil || StatusFromError(err).Code != CodeResourceExhausted {
		t.Fatalf("Recv() = %v, want ResourceExhausted", err)
	}
	select {
	case <-ended:
	case <-ctx.Done():
		t.Fatal("the server did not hear that the call is over")
	}
}

func TestResponseLimitsOfOtherKindsOfCalls(t *testing.T) {
	pki := newTestPKI(t)
	listener := startTestListenerWith(t, pki, nil, func(server *Server) {
		RegisterUnary(server, "/example.Greeter/LimitedUnary", newTestMessage,
			func(_ context.Context, request *testMessage) (*testMessage, error) { return request, nil })
		RegisterClientStreaming(server, "/example.Greeter/LimitedUpload", newTestMessage,
			func(context.Context, MessageStream[*testMessage]) (*testMessage, error) {
				return &testMessage{Value: "a"}, nil
			})
	})
	channel := dialNative(t, pki, listener)
	ctx, cancel := context.WithTimeout(context.Background(), rpcTestTimeout)
	defer cancel()

	// A unary call has no response stream.
	none := []CallOption{WithMaxResponseMessages(0), WithMaxResponseStreamBodySize(0)}
	if _, err := Unary(ctx, channel, "/example.Greeter/LimitedUnary", &testMessage{Value: "a"}, newTestMessage, none...); err != nil {
		t.Fatal(err)
	}
	for limit, code := range map[int]Code{0: CodeResourceExhausted, 1: CodeOK} {
		_, err := runTestClientStreaming(ctx, channel, "/example.Greeter/LimitedUpload", []string{"b"}, WithMaxResponseMessages(limit))
		if status := StatusFromError(err); (err == nil) != (code == CodeOK) || (err != nil && status.Code != code) {
			t.Fatalf("a limit of %d messages gives %v, want %v", limit, err, code)
		}
	}
}

func TestInvalidResponseLimitsFailEveryKindOfCall(t *testing.T) {
	for name, option := range map[string]CallOption{
		"messages": WithMaxResponseMessages(-1),
		"bytes":    WithMaxResponseStreamBodySize(-1),
		"zero":     WithStreamIdleTimeout(0),
		"idle":     WithStreamIdleTimeout(-time.Second),
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			transport := contextBlockingTransport{}
			_, unary := Unary(ctx, transport, "/s.S/M", &testMessage{}, newTestMessage, option)
			_, server := ServerStreaming[*testMessage, *testMessage](ctx, transport, "/s.S/M", &testMessage{}, newTestMessage, option)
			_, client := ClientStreaming[*testMessage, *testMessage](ctx, transport, "/s.S/M", newTestMessage, option)
			_, bidi := BidirectionalStreaming[*testMessage, *testMessage](ctx, transport, "/s.S/M", newTestMessage, option)
			for _, err := range []error{unary, server, client, bidi} {
				if err == nil || StatusFromError(err).Code != CodeInvalidArgument {
					t.Fatalf("call failed with %v, want InvalidArgument", err)
				}
			}
		})
	}
}

// chanFrameStream has the response frames that a test sends it.
type chanFrameStream struct {
	frames chan responseFrame
	closed chan struct{}
}

func (s *chanFrameStream) Recv() (responseFrame, error) {
	select {
	case frame := <-s.frames:
		return frame, nil
	case <-s.closed:
		return responseFrame{}, io.EOF
	}
}

func (s *chanFrameStream) Close() error {
	close(s.closed)
	return nil
}

func (*chanFrameStream) trevrpcContextCancelsRecv() bool { return true }

const testIdleTimeout = time.Second

// idleStream returns a response stream with testIdleTimeout, whose frames
// the test sends.
func idleStream() (*responseMessageStream[*testMessage], *chanFrameStream) {
	inner := &chanFrameStream{frames: make(chan responseFrame), closed: make(chan struct{})}
	config := applyCallOptions([]CallOption{WithStreamIdleTimeout(testIdleTimeout)})
	return newResponseMessageStream[*testMessage](context.Background(), inner, newTestMessage, config, func() {}), inner
}

const idleMessage = "response stream idle timeout"

func TestTheStreamIdleTimeoutCountsWhileTheCallerWaits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stream, inner := idleStream()
		body, err := marshalMessage(&testMessage{Value: "message"})
		if err != nil {
			t.Fatal(err)
		}
		// Nobody waits yet.
		time.Sleep(5 * testIdleTimeout)
		go func() {
			time.Sleep(testIdleTimeout - 1)
			inner.frames <- headersFrame(nil)
			time.Sleep(testIdleTimeout - 1)
			inner.frames <- messageFrame(body)
		}()
		// The headers start the time over.
		if _, err := stream.Recv(); err != nil {
			t.Fatal(err)
		}
		// The caller takes its time.
		time.Sleep(5 * testIdleTimeout)
		go func() { inner.frames <- messageFrame(body) }()
		if _, err := stream.Recv(); err != nil {
			t.Fatal(err)
		}

		waited := time.Now()
		_, err = stream.Recv()
		requireLimitError(t, err, CodeUnavailable, idleMessage)
		if got := time.Since(waited); got != testIdleTimeout {
			t.Fatalf("Recv() gave up after %v, want %v", got, testIdleTimeout)
		}
		if _, again := stream.Recv(); !errors.Is(again, err) {
			t.Fatalf("later Recv() = %v, want %v again", again, err)
		}
		select {
		case <-inner.closed:
		default:
			t.Fatal("the call was not cancelled")
		}
	})
}

func TestTheStreamIdleTimeoutCountsWhileTheCallerWaitsForTheHeaders(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stream, _ := idleStream()
		_, err := stream.Headers()
		requireLimitError(t, err, CodeUnavailable, idleMessage)
		_, err = stream.Recv()
		requireLimitError(t, err, CodeUnavailable, idleMessage)
	})
}

// The end of the stream may be missing, but the call ended with its status.
func TestTheStreamIdleTimeoutKeepsTheStatusThatArrived(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, status := range []*Status{OK(), NotFound("missing")} {
			stream, inner := idleStream()
			go func() { inner.frames <- statusFrame(status) }()
			_, err := stream.Recv()
			if status.IsOK() {
				if !errors.Is(err, io.EOF) {
					t.Fatalf("Recv() = %v, want io.EOF", err)
				}
			} else {
				requireLimitError(t, err, status.Code, status.Message)
			}
		}
	})
}

func TestResponseMessageStreamsOverALimitFailTheCallBeforeTheirPayload(t *testing.T) {
	limit := func(options ...CallOption) *bodyBudget { return applyCallOptions(options).responses.budget() }
	if limit() != nil {
		t.Fatal("a call without limits has a budget")
	}
	// header is a message stream that stalls after the header of its message.
	header := func(typ frameType, size int) []byte {
		return appendFrameHeader(appendMessageStreamPrefix(nil, 5), typ, size)
	}
	unknown := appendFrameHeader(appendMessageStreamPrefix(nil, 5), frameType(0x1f*3+0x21), 4)
	unknown = append(unknown, 1, 2, 3, 4)
	for name, test := range map[string]struct {
		budget  *bodyBudget
		last    []byte
		message string
	}{
		"messages":            {limit(WithMaxResponseMessages(1)), header(frameTypeMessage, 1), "response stream exceeded maximum of 1 messages"},
		"compressed messages": {limit(WithMaxResponseMessages(1)), header(frameTypeZstdMessage, 100), "response stream exceeded maximum of 1 messages"},
		"bytes":               {limit(WithMaxResponseStreamBodySize(5)), header(frameTypeMessage, 3), "response stream exceeded maximum body size of 5 bytes"},
		"skipped frames":      {limit(WithMaxResponseStreamBodySize(8)), unknown, "response stream exceeded maximum body size of 8 bytes"},
		"both":                {limit(WithMaxResponseMessages(math.MaxInt), WithMaxResponseStreamBodySize(5)), header(frameTypeMessage, 3), "response stream exceeded maximum body size of 5 bytes"},
	} {
		t.Run(name, func(t *testing.T) {
			uni := newFakeUniStreams()
			mux := meshWithStreams(t, false, uni)
			flow := receivingFlow(t, mux, 5, test.budget)
			uni.deliver(messageStreamOf(5, "abc"))
			if got := takeMessage(t, flow.sink); got != "abc" {
				t.Fatalf("message = %q", got)
			}
			uni.deliver(test.last)
			select {
			case <-flow.sink.failedSignal:
			case <-time.After(testTimeout):
				t.Fatal("a stream over the limit did not fail the call")
			}
			requireLimitError(t, flow.sink.failed(), CodeResourceExhausted, test.message)
		})
	}
}
