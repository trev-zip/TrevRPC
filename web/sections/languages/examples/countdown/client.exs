server = %{host: ~c"example.com", port: 50051}
{:ok, channel} = :trevrpc_channel.connect(server, 5000)

{:ok, call} =
  Countdown.V1.Countdown.start(channel, %{seconds: 3})

ticks =
  Stream.unfold(call, fn call ->
    case :trevrpc_client.recv(call) do
      {:ok, tick} -> {tick, call}
      {:eof, _trailers} -> nil
    end
  end)

Enum.each(ticks, &IO.puts(&1.remaining))

:trevrpc_channel.close(channel)
