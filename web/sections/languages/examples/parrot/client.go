package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"

	"example.com/gen/parrot"
	trevrpc "trev.zip/llc/trevrpc/trevrpc-go"
)

func main() {
	ctx := context.Background()
	channel, err := trevrpc.Dial(
		ctx, "example.com:50051", trevrpc.DialOptions{},
	)
	if err != nil {
		log.Fatal(err)
	}
	defer channel.Close()

	client := parrot.NewParrotClient(channel)
	call, err := client.Repeat(ctx)
	if err != nil {
		log.Fatal(err)
	}
	for _, text := range []string{"hello", "pretty bird"} {
		phrase := &parrot.Phrase{Text: text}
		if err := call.Send(phrase); err != nil {
			log.Fatal(err)
		}
		reply, err := call.Recv()
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(reply.Text)
	}
	if err := call.CloseSend(); err != nil {
		log.Fatal(err)
	}
	// The call succeeded once its replies end.
	if _, err := call.Recv(); !errors.Is(err, io.EOF) {
		log.Fatal(err)
	}
}
