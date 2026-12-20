package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"slices"

	trevrpc "trev.zip/llc/trevrpc/trevrpc-go"
	"trev.zip/llc/trevrpc/trevrpc-go/cmd/trevrpc-interop/interoppb"
)

// firstCallDial dials a new channel whose TLS sessions go to sessions, or to
// a cache of the channel's own for nil, with early data on for early.
type firstCallDial func(ctx context.Context, sessions tls.ClientSessionCache, early bool) (*trevrpc.Channel, error)

// firstCallScenarios are the scenarios of bench/README.md's First calls, each
// with whether it resumes the worker's previous session and whether it sends
// its call as 0-RTT early data.
var firstCallScenarios = map[string]struct{ resume, early bool }{
	"first-call":         {},
	"first-call-resumed": {resume: true},
	"first-call-early":   {resume: true, early: true},
}

// firstCall reports whether the scenario dials a new connection for every
// call.
func (c *benchConfig) firstCall() bool {
	_, ok := firstCallScenarios[c.scenario]
	return ok
}

// early reports whether the scenario sends its calls as early data, and so
// reports how many ran from it.
func (c *benchConfig) early() bool { return firstCallScenarios[c.scenario].early }

// firstCallWorkload is the workload of a first-call scenario: one operation
// after another, each on a new channel.
func firstCallWorkload(clients benchClients, config benchConfig, payload benchPayload) benchWorkload {
	mode := firstCallScenarios[config.scenario]
	operation := &firstCallOperation{dial: clients.dialFirst, early: mode.early, options: config.callOptions(), payload: payload}
	if mode.resume {
		operation.sessions = newTicketCache()
	}
	return operationLoop{operation: operation}
}

// firstCallOperation dials a new channel, makes one unary call on it and
// reads the response, which is what its latency covers. settle then waits,
// in the scenarios that resume, for the server's session ticket, which the
// next operation resumes, and closes the channel.
type firstCallOperation struct {
	dial firstCallDial
	// sessions is the worker's session cache, which its channels share, or
	// nil in first-call, whose every channel has a cache of its own and so
	// resumes nothing.
	sessions *ticketCache
	// early sends the call as early data, on EarlyDataEcho.Unary, whose method
	// takes it, instead of Echo.Unary.
	early   bool
	options []trevrpc.CallOption
	payload benchPayload

	// channel is the channel of the last run until settle closes it, stored
	// the number of sessions sessions held before its dial, and ranEarly
	// whether its call ran from early data, as the server says.
	channel  *trevrpc.Channel
	stored   uint64
	ranEarly bool
}

func (o *firstCallOperation) run(ctx context.Context, _ *benchMoments) (int, error) {
	o.ranEarly = false
	var sessions tls.ClientSessionCache
	if o.sessions != nil {
		o.stored = o.sessions.count()
		sessions = o.sessions
	}
	channel, err := o.dial(ctx, sessions, o.early)
	if err != nil {
		return 0, err
	}
	o.channel = channel
	request := &interoppb.EchoRequest{Message: o.payload.next().text}
	var response *interoppb.EchoResponse
	if o.early {
		var trailers trevrpc.Metadata
		response, err = interoppb.NewEarlyDataEchoClient(channel).Unary(ctx, request, slices.Concat(o.options, []trevrpc.CallOption{trevrpc.CaptureResponseMetadata(&trailers)})...)
		o.ranEarly = string(trailers[earlyDataKey]) == "1"
	} else {
		response, err = interoppb.NewEchoClient(channel).Unary(ctx, request, o.options...)
	}
	if err != nil {
		return 0, err
	}
	if len(response.Message) != len(request.Message) {
		return 0, fmt.Errorf("response has %d bytes, want %d", len(response.Message), len(request.Message))
	}
	return 1, nil
}

// settle finishes the last run outside its latency: after a successful one
// that resumes, it waits for the session ticket of its connection, and fails
// without one, since the next connection would not resume. It always closes
// the channel.
func (o *firstCallOperation) settle(ctx context.Context, succeeded bool) error {
	channel := o.channel
	o.channel = nil
	if channel == nil {
		return nil
	}
	defer closeQuietly(channel)
	if !succeeded || o.sessions == nil {
		return nil
	}
	return o.sessions.await(ctx, o.stored)
}

func (o *firstCallOperation) wentEarly() bool { return o.ranEarly }

func (o *firstCallOperation) close() {
	if o.channel != nil {
		closeQuietly(o.channel)
		o.channel = nil
	}
}
