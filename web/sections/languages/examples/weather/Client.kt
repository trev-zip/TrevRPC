import weather.v1.GetForecastRequest
import weather.v1.WeatherClient
import zip.trev.trevrpc.RpcChannel

suspend fun showForecast() {
    val channel = RpcChannel("https://example.com:50051")
    val client = WeatherClient(channel)

    val request =
        GetForecastRequest
            .newBuilder()
            .setCity("Oslo")
            .build()
    val forecast = client.getForecast(request)
    println("${forecast.summary}, ${forecast.celsius} °C")

    channel.close()
}
