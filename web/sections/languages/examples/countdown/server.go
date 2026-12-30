package main

import (
	"context"
	"crypto/tls"
	"log"
	"time"

	"example.com/gen/countdown"
	trevrpc "trev.zip/llc/trevrpc/trevrpc-go"
)

type service struct{}

func (service) Start(
	ctx context.Context,
	request *countdown.StartRequest,
) (trevrpc.MessageStream[*countdown.Tick], error) {
	ticks := func(yield func(*countdown.Tick, error) bool) {
		for left := request.Seconds - 1; left >= 0; left-- {
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
			tick := &countdown.Tick{Remaining: left}
			if !yield(tick, nil) {
				return
			}
		}
	}
	return trevrpc.StreamFromSeq(ticks), nil
}

func main() {
	cert, err := tls.LoadX509KeyPair("cert.pem", "key.pem")
	if err != nil {
		log.Fatal(err)
	}

	server := trevrpc.NewServer()
	countdown.RegisterCountdownServer(server, service{})

	opts := trevrpc.ListenOptions{
		TLSConfig: &tls.Config{
			Certificates: []tls.Certificate{cert},
		},
	}
	listener, err := trevrpc.Listen(":50051", server, opts)
	if err != nil {
		log.Fatal(err)
	}
	log.Fatal(listener.Serve(context.Background()))
}
