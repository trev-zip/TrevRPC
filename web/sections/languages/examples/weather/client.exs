server = %{host: ~c"example.com", port: 50051}
{:ok, channel} = :trevrpc_channel.connect(server, 5000)

{:ok, forecast, _metadata} =
  Weather.V1.Weather.get_forecast(channel, %{city: "Oslo"})

IO.puts("#{forecast.summary}, #{forecast.celsius} °C")

:trevrpc_channel.close(channel)
