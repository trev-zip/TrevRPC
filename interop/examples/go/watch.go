package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"os"
	"time"

	trevrpc "trev.zip/llc/trevrpc/trevrpc-go"
)

// call is the context of the one call that a watched server gets.
var call context.Context

// watch has the server print how its call ended, as it saw it.
func watch(server *trevrpc.Server) {
	server.SetInterceptors(trevrpc.InterceptorFunc(
		func(ctx context.Context, _ trevrpc.HandlerContext) (context.Context, func(trevrpc.RPCFinished), error) {
			call = ctx
			return ctx, func(finished trevrpc.RPCFinished) {
				fmt.Println("ended", finished.Code)
			}, nil
		},
	))
}

var lines = bufio.NewScanner(os.Stdin)

// released stands in for time.After: it returns once the runner writes a line, so that the runner
// decides when the next message is sent.
func released(time.Duration) <-chan struct{} {
	next := make(chan struct{})
	go func() {
		if lines.Scan() {
			close(next)
		}
	}()
	return next
}

// held stands in for trevrpc.StreamFromSeq: its stream only ends once the runner writes a line, so
// that a client that doesn't wait for the end is gone by then.
func held[T any](messages iter.Seq2[T, error]) trevrpc.MessageStream[T] {
	return heldStream[T]{trevrpc.StreamFromSeq(messages)}
}

type heldStream[T any] struct {
	trevrpc.MessageStream[T]
}

func (s heldStream[T]) Recv() (T, error) {
	message, err := s.MessageStream.Recv()
	if errors.Is(err, io.EOF) {
		select {
		case <-released(0):
		case <-call.Done():
		}
	}
	return message, err
}
