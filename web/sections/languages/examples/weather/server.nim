import chronos, trevrpc

importProto "weather.proto"

proc main() {.async.} =
  let server = newServer(
    ServerOptions(
      port: 50051,
      certificate: readFile("cert.pem"),
      privateKey: readFile("key.pem"),
    )
  )

  server.handle(WeatherGetForecast) do(
    call: ServerCall, request: GetForecastRequest
  ) -> Future[Forecast] {.async.}:
    return Forecast(
      summary: "Sunny in " & request.city,
      celsius: 21,
    )

  await server.start()
  await server.join()

waitFor main()
