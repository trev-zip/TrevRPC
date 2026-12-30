import chronos, trevrpc

importProto "weather.proto"

const url = "https://example.com:50051"

proc main() {.async.} =
  let client = newClient()
  let channel = await client.connect(url)
  let weather = WeatherClient(channel: channel)

  let request = GetForecastRequest(city: "Oslo")
  let response = await weather.getForecast(request)
  let forecast = response.message
  echo forecast.summary, ", ", forecast.celsius, " °C"

  await client.close()

waitFor main()
