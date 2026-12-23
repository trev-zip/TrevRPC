package main

import (
	"context"
	"fmt"

	trevrpc "trev.zip/llc/trevrpc/trevrpc-go"
	"trev.zip/llc/trevrpc/trevrpc-go/cmd/trevrpc-interop/interoppb"
)

// earlyDataKey is the trailing metadata key in which EarlyDataEcho says
// whether the call ran from 0-RTT early data: "1" or "0".
const earlyDataKey = "interop-early-data"

// earlyDataEchoServer implements EarlyDataEcho in interop/README.md, whose
// one method takes early data.
type earlyDataEchoServer struct{}

func (earlyDataEchoServer) Unary(ctx context.Context, request *interoppb.EchoRequest) (*interoppb.EchoResponse, error) {
	if err := answerHeader(ctx); err != nil {
		return nil, err
	}
	info, _ := trevrpc.HandlerContextFromContext(ctx)
	early := "0"
	if info.EarlyData {
		early = "1"
	}
	if err := trevrpc.SetResponseMetadata(ctx, earlyDataKey, []byte(early)); err != nil {
		return nil, err
	}
	return &interoppb.EchoResponse{Message: request.Message}, nil
}

// runEarlyData is the early-data scenario. Without --early-addr it calls
// EarlyDataEcho.Unary on the scenarios' channel, which does not send early
// data, and expects the server to say the call did not run from it. With
// it, it connects to the server once, for a session ticket, and then through
// the relay at that address, resuming the session, and expects the call it
// makes at once to run from early data: the relay holds back the server's
// first flight until the call is out, so the client cannot complete the
// handshake before.
func runEarlyData(ctx context.Context, env *scenarioEnv) error {
	if env.dialEarly == nil {
		return callEarlyData(ctx, interoppb.NewEarlyDataEchoClient(env.channel), "late", "0")
	}
	sessions := newTicketCache()
	if err := primeEarlyData(ctx, env, sessions); err != nil {
		return fmt.Errorf("first connection: %w", err)
	}
	channel, err := env.dialEarly(ctx, env.earlyAddr, sessions)
	if err != nil {
		return fmt.Errorf("resumed connection: %w", err)
	}
	defer closeQuietly(channel)
	if err := callEarlyData(ctx, interoppb.NewEarlyDataEchoClient(channel), "early", "1"); err != nil {
		return fmt.Errorf("resumed connection: %w", err)
	}
	return nil
}

// primeEarlyData connects once with sessions, which holds no session yet, so
// that its call cannot run from early data, and waits until sessions holds
// the ticket the server sends after the handshake. It connects past the
// relay, which would wait in vain for early data.
func primeEarlyData(ctx context.Context, env *scenarioEnv, sessions *ticketCache) error {
	channel, err := env.dialEarly(ctx, env.addr, sessions)
	if err != nil {
		return err
	}
	defer closeQuietly(channel)
	if err := callEarlyData(ctx, interoppb.NewEarlyDataEchoClient(channel), "prime", "0"); err != nil {
		return err
	}
	return sessions.await(ctx, 0)
}

// callEarlyData calls EarlyDataEcho.Unary with message and expects its echo
// and the trailing metadata {interop-early-data: early}.
func callEarlyData(ctx context.Context, c *interoppb.EarlyDataEchoClient, message, early string) error {
	var trailers trevrpc.Metadata
	response, err := c.Unary(ctx, &interoppb.EchoRequest{Message: message}, trevrpc.CaptureResponseMetadata(&trailers))
	if err != nil {
		return err
	}
	if err := expectResponse(response, message, 0); err != nil {
		return err
	}
	return expectMetadata("trailing metadata", trailers, earlyDataKey, early)
}
