package main

import (
	"context"
	"crypto/tls"
	"log"

	"example.com/gen/weather"
	trevrpc "trev.zip/llc/trevrpc/trevrpc-go"
)

type service struct{}

func (service) GetForecast(
	_ context.Context,
	request *weather.GetForecastRequest,
) (*weather.Forecast, error) {
	return &weather.Forecast{
		Summary: "Sunny in " + request.City,
		Celsius: 21,
	}, nil
}

func main() {
	cert, err := tls.LoadX509KeyPair("cert.pem", "key.pem")
	if err != nil {
		log.Fatal(err)
	}

	server := trevrpc.NewServer()
	weather.RegisterWeatherServer(server, service{})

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
