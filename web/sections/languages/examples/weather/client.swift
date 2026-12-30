import TrevRPC

let channel = try Channel(address: "example.com:50051")
defer { channel.close() }
let client = Weather_V1_WeatherClient(channel)

let forecast = try await client.getForecast(
    .with { $0.city = "Oslo" }
)
print("\(forecast.summary), \(forecast.celsius) °C")
