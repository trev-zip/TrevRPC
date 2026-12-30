defmodule WeatherServer do
  @behaviour Weather.V1.Weather

  def start_link do
    :trevrpc_server.start_link(%{
      port: 50051,
      certfile: ~c"cert.pem",
      keyfile: ~c"key.pem",
      routes: Weather.V1.Weather.routes(__MODULE__)
    })
  end

  @impl true
  def get_forecast(%{city: city}, _call) do
    {:ok, %{summary: "Sunny in #{city}", celsius: 21}}
  end
end
