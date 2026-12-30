import gleam/int
import gleam/io
import trevrpc/channel
import trevrpc/client
import weather.{GetForecastRequest}
import weather_trevrpc

pub fn main() {
  let config = channel.config("example.com", 50_051)
  let assert Ok(conn) = channel.connect(config, 5000)

  let options = client.options()
  let assert Ok(reply) =
    GetForecastRequest(city: "Oslo")
    |> weather_trevrpc.get_forecast(conn, _, options)

  let forecast = reply.message
  let celsius = int.to_string(forecast.celsius)
  io.println(forecast.summary <> ", " <> celsius <> " °C")
}
