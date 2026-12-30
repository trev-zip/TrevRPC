defmodule ParrotServer do
  @behaviour Parrot.V1.Parrot

  def start_link do
    :trevrpc_server.start_link(%{
      port: 50051,
      certfile: ~c"cert.pem",
      keyfile: ~c"key.pem",
      routes: Parrot.V1.Parrot.routes(__MODULE__)
    })
  end

  @impl true
  def repeat(call) do
    case :trevrpc_call.recv(call) do
      {:ok, %{text: text}} ->
        :ok = :trevrpc_call.send(call, %{text: text <> "!"})
        repeat(call)

      :eof ->
        :ok

      {:error, status} ->
        {:error, status}
    end
  end
end
