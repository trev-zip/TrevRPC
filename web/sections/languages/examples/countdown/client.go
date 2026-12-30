package main

import (
	"context"
	"fmt"
	"log"

	"example.com/gen/countdown"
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

	client := countdown.NewCountdownClient(channel)
	request := &countdown.StartRequest{Seconds: 3}
	ticks, err := client.Start(ctx, request)
	if err != nil {
		log.Fatal(err)
	}
	for tick, err := range trevrpc.Messages(ticks) {
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(tick.Remaining)
	}
}
