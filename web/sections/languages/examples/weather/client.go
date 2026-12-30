package main

import (
	"context"
	"fmt"
	"log"

	"example.com/gen/weather"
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

	client := weather.NewWeatherClient(channel)
	request := &weather.GetForecastRequest{City: "Oslo"}
	forecast, err := client.GetForecast(ctx, request)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf(
		"%s, %d °C\n", forecast.Summary, forecast.Celsius,
	)
}
