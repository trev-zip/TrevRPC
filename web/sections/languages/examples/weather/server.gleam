import gleam/erlang/process
import trevrpc/server
import weather.{type GetForecastRequest, Forecast}
import weather_trevrpc

pub fn main() {
  let handlers = weather_trevrpc.Handlers(get_forecast:)
  let routes = weather_trevrpc.routes(handlers)
  let assert Ok(_server) =
    server.config(50_051, "cert.pem", "key.pem", routes)
    |> server.start
  process.sleep_forever()
}

fn get_forecast(request: GetForecastRequest, _call) {
  let summary = "Sunny in " <> request.city
  Ok(Forecast(summary:, celsius: 21))
}
