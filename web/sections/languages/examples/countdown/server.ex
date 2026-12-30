defmodule CountdownServer do
  @behaviour Countdown.V1.Countdown

  def start_link do
    :trevrpc_server.start_link(%{
      port: 50051,
      certfile: ~c"cert.pem",
      keyfile: ~c"key.pem",
      routes: Countdown.V1.Countdown.routes(__MODULE__)
    })
  end

  @impl true
  def start(%{seconds: seconds}, call) do
    for remaining <- (seconds - 1)..0//-1 do
      Process.sleep(1000)
      tick = %{remaining: remaining}
      :ok = :trevrpc_call.send(call, tick)
    end

    :ok
  end
end
