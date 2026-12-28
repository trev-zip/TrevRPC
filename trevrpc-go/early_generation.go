package trevrpc

import (
	"context"
	"sync"
)

// A QUIC connection that resumes a session holds 0-RTT keys at once, so the
// calls that may go as early data need not wait for the handshake. But holding
// the keys says nothing about whether the server can be reached: on a network
// that blocks UDP it never answers. So the dial goes on behind such a
// connection, with the TCP fallback, until one connection is answered. When
// that is another one, the calls that the first got no answer to move to it.

// earlyConnector connects with connector, and returns a connection that can
// carry early data as soon as there is one, as an earlyGeneration.
type earlyConnector struct{ connector channelConnector }

// earlyOfferKey is the context key of the function that takes a connection
// that holds 0-RTT keys, before its server has answered.
type earlyOfferKey struct{}

// offerEarly offers generation, which can carry early data, to the connector
// that dials with ctx, and reports whether that took it. It takes the first.
func offerEarly(ctx context.Context, generation *streamGeneration) bool {
	offer, ok := ctx.Value(earlyOfferKey{}).(func(*streamGeneration) bool)
	return ok && offer(generation)
}

type connectResult struct {
	generation channelGeneration
	err        error
}

func (c earlyConnector) Connect(ctx context.Context) (channelGeneration, error) {
	// The dial may outlive ctx, which the caller of Dial cancels once that
	// returned, but not its deadline.
	dialCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	if deadline, ok := ctx.Deadline(); ok {
		cancel()
		dialCtx, cancel = context.WithDeadline(context.WithoutCancel(ctx), deadline)
	}
	stop := context.AfterFunc(ctx, cancel)
	defer stop()

	first := make(chan *streamGeneration, 1)
	var once sync.Once
	offer := func(generation *streamGeneration) (taken bool) {
		once.Do(func() {
			taken = true
			first <- generation
		})
		return taken
	}
	result := make(chan connectResult, 1)
	go func() {
		generation, err := c.connector.Connect(context.WithValue(dialCtx, earlyOfferKey{}, offer))
		result <- connectResult{generation, err}
	}()
	select {
	case connected := <-result:
		cancel()
		select {
		case generation := <-first:
			// It was offered as the dial ended.
			if connected.generation != channelGeneration(generation) {
				_ = generation.Close()
			}
		default:
		}
		return connected.generation, connected.err
	case generation := <-first:
		return newEarlyGeneration(generation, result, cancel), nil
	}
}

// earlyGeneration is a connection whose server has yet to answer, while the
// dial goes on.
type earlyGeneration struct {
	// first is the connection that holds 0-RTT keys.
	first *streamGeneration
	// cancel ends the dial.
	cancel context.CancelFunc
	// settled is closed once the dial ended, with winner, the connection that
	// was answered, or err, which are written under mu before.
	settled chan struct{}
	winner  channelGeneration
	err     error
	// left ends once the dial ended without first, which its calls then leave.
	left  context.Context
	leave context.CancelFunc
	// failed is closed once the dial failed, or the generation was closed.
	failed chan struct{}

	mu sync.Mutex
	// calls is how many calls use first.
	calls  int
	closed bool
	// ended is whether the dial ended without first, which is closed after its
	// last call.
	ended bool
}

func newEarlyGeneration(first *streamGeneration, result <-chan connectResult, cancel context.CancelFunc) *earlyGeneration {
	g := &earlyGeneration{first: first, cancel: cancel, settled: make(chan struct{}), failed: make(chan struct{})}
	g.left, g.leave = context.WithCancel(context.Background())
	go g.settle(result)
	return g
}

func (g *earlyGeneration) settle(result <-chan connectResult) {
	connected := <-result
	g.cancel()
	g.mu.Lock()
	g.winner, g.err = connected.generation, connected.err
	if g.closed {
		if g.winner != nil {
			_ = g.winner.Close()
		}
		g.winner, g.err = nil, Unavailable("channel closed")
	}
	g.ended = g.moved()
	unused := g.ended && g.calls == 0
	g.mu.Unlock()
	if g.err != nil {
		close(g.failed)
	}
	close(g.settled)
	if g.moved() {
		g.leave()
	}
	if unused {
		_ = g.first.Close()
	}
}

// moved reports whether the dial, which has ended, ended without first.
func (g *earlyGeneration) moved() bool { return g.winner != channelGeneration(g.first) }

// wait waits until the dial ended, and returns the connection that was
// answered.
func (g *earlyGeneration) wait(ctx context.Context) (channelGeneration, error) {
	select {
	case <-g.settled:
		return g.winner, g.err
	case <-ctx.Done():
		return nil, statusFromContextError(ctx.Err())
	}
}

// begin starts a call on first, which end ends, unless it has been answered or
// the dial ended.
func (g *earlyGeneration) begin() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed || g.ended || !g.first.early.pending() {
		return false
	}
	g.calls++
	return true
}

func (g *earlyGeneration) end() {
	g.mu.Lock()
	g.calls--
	unused := g.ended && g.calls == 0
	g.mu.Unlock()
	if unused {
		_ = g.first.Close()
	}
}

// abandoned reports whether a call that failed on first with err has to go
// again over another connection: the dial ended without first, or first failed
// before the server answered. It waits until it knows, or ctx ends.
func (g *earlyGeneration) abandoned(ctx context.Context, err error) bool {
	if g.left.Err() != nil {
		return true
	}
	if StatusFromError(err).Code != CodeUnavailable {
		return false
	}
	// quic-go fails the streams of a connection before it reports that the
	// connection ended, so this one may not know that yet. Any other failure
	// comes from a server that has answered.
	select {
	case <-g.first.early.settled:
	case <-g.left.Done():
		return true
	case <-ctx.Done():
		return false
	}
	if g.first.early.failed {
		return true
	}
	if _, err := g.wait(ctx); ctx.Err() != nil && err != nil {
		return false
	}
	return g.moved()
}

func (g *earlyGeneration) call(ctx context.Context, request *wireRequest, message ProtoMessage) (frameStream, error) {
	if !sendsEarly(request) || !g.begin() {
		winner, err := g.wait(ctx)
		if err != nil {
			return nil, err
		}
		return winner.call(ctx, request, message)
	}
	// Sending prepares request for its connection; a resend starts afresh.
	r := &movingResponse{generation: g, request: *request, message: message}
	r.ctx, r.end = context.WithCancel(ctx)
	callCtx, cancel := context.WithCancel(r.ctx)
	r.cancel = cancel
	r.stay = context.AfterFunc(g.left, cancel)
	response, err := g.first.call(callCtx, request, message)
	if err != nil {
		abandoned := g.abandoned(r.ctx, err)
		r.finish()
		if abandoned && r.ctx.Err() == nil {
			r.settled = true
			response, err = r.resend()
		}
	}
	if err != nil {
		r.end()
		return nil, err
	}
	r.current = response
	return r, nil
}

func (g *earlyGeneration) streamingCall(ctx context.Context, request *wireRequest, requests encodedStream) (frameStream, error) {
	winner, err := g.wait(ctx)
	if err != nil {
		return nil, err
	}
	return winner.streamingCall(ctx, request, requests)
}

func (g *earlyGeneration) Close() error {
	g.mu.Lock()
	g.closed = true
	// A dial that ends later closes its connection itself.
	winner := g.winner
	g.mu.Unlock()
	g.cancel()
	err := g.first.Close()
	if winner != nil && winner != channelGeneration(g.first) {
		return winner.Close()
	}
	return err
}

func (g *earlyGeneration) Done() <-chan struct{} { return g.failed }

func (g *earlyGeneration) Err() error {
	<-g.settled
	return g.err
}

// current returns the connection that was answered, or first before that.
func (g *earlyGeneration) current() channelGeneration {
	select {
	case <-g.settled:
		if g.winner != nil {
			return g.winner
		}
	default:
	}
	return g.first
}

func (g *earlyGeneration) transportKind() TransportKind { return g.current().transportKind() }

func (g *earlyGeneration) connectionStats() ConnectionStats { return g.current().connectionStats() }

// movingResponse is the response of a call sent on a connection whose server
// had yet to answer. Until it delivers a frame, the call moves to the
// connection that was answered instead, if that is another one.
type movingResponse struct {
	resentResponse
	// ctx ends with the call, and end ends it.
	ctx        context.Context
	end        context.CancelFunc
	generation *earlyGeneration
	request    wireRequest
	message    ProtoMessage
	// cancel ends the call on the first connection, which happens by itself
	// when the calls have to leave it. stay keeps that from happening, and
	// returns false when it is too late.
	cancel context.CancelFunc
	stay   func() bool
	// settled is whether the response is the one the call keeps.
	settled  bool
	finished sync.Once
}

// finish ends the call's use of the first connection.
func (r *movingResponse) finish() {
	r.finished.Do(func() {
		r.stay()
		r.cancel()
		r.generation.end()
	})
}

// resend sends the call again over the connection that was answered.
func (r *movingResponse) resend() (frameStream, error) {
	winner, err := r.generation.wait(r.ctx)
	if err != nil {
		return nil, err
	}
	request := r.request
	return winner.call(r.ctx, &request, r.message)
}

func (r *movingResponse) Recv() (responseFrame, error) {
	first := r.stream()
	frame, err := first.Recv()
	if r.settled {
		return frame, err
	}
	r.settled = true
	if err == nil {
		if r.stay() {
			return frame, nil
		}
		// The call was cancelled on this connection as the frame came.
	} else if !r.generation.abandoned(r.ctx, err) {
		return frame, err
	}
	if r.isClosed() {
		return responseFrame{}, Cancelled("call closed")
	}
	_ = first.Close()
	r.finish()
	response, err := r.resend()
	if err != nil {
		return responseFrame{}, err
	}
	if err := r.replace(response); err != nil {
		return responseFrame{}, err
	}
	return response.Recv()
}

func (r *movingResponse) Close() error {
	err := r.resentResponse.Close()
	r.finish()
	// A Recv that waits for the connection to move to, or calls over it.
	r.end()
	return err
}
