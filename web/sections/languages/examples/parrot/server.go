package main

import (
	"context"
	"crypto/tls"
	"log"

	"example.com/gen/parrot"
	trevrpc "trev.zip/llc/trevrpc/trevrpc-go"
)

type service struct{}

func (service) Repeat(
	_ context.Context,
	phrases trevrpc.MessageStream[*parrot.Phrase],
) (trevrpc.MessageStream[*parrot.Phrase], error) {
	talk := func(yield func(*parrot.Phrase, error) bool) {
		for phrase, err := range trevrpc.Messages(phrases) {
			if err != nil {
				yield(nil, err)
				return
			}
			reply := &parrot.Phrase{Text: phrase.Text + "!"}
			if !yield(reply, nil) {
				return
			}
		}
	}
	return trevrpc.StreamFromSeq(talk), nil
}

func main() {
	cert, err := tls.LoadX509KeyPair("cert.pem", "key.pem")
	if err != nil {
		log.Fatal(err)
	}

	server := trevrpc.NewServer()
	parrot.RegisterParrotServer(server, service{})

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
