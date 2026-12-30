server = %{host: ~c"example.com", port: 50051}
{:ok, channel} = :trevrpc_channel.connect(server, 5000)

{:ok, call} = Parrot.V1.Parrot.repeat(channel)

for text <- ["hello", "pretty bird"] do
  :ok = :trevrpc_client.send(call, %{text: text})
  {:ok, reply} = :trevrpc_client.recv(call)
  IO.puts(reply.text)
end

:ok = :trevrpc_client.close_send(call)
# The call succeeded once its replies end.
{:eof, _trailers} = :trevrpc_client.recv(call)

:trevrpc_channel.close(channel)
