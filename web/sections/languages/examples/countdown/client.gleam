import countdown.{StartRequest, Tick}
import countdown_trevrpc
import gleam/int
import gleam/io
import trevrpc/channel
import trevrpc/client

pub fn main() {
  let config = channel.config("example.com", 50_051)
  let assert Ok(conn) = channel.connect(config, 5000)

  let assert Ok(call) =
    StartRequest(seconds: 3)
    |> countdown_trevrpc.start(conn, _, client.options())
  print_ticks(call)
}

fn print_ticks(call) {
  let assert Ok(received) = client.recv(call)
  case received {
    client.Message(Tick(remaining:)) -> {
      io.println(int.to_string(remaining))
      print_ticks(call)
    }
    client.End(_trailers) -> Nil
  }
}
