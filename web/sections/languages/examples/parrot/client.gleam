import gleam/io
import gleam/list
import parrot.{Phrase}
import parrot_trevrpc
import trevrpc/channel
import trevrpc/client

pub fn main() {
  let config = channel.config("example.com", 50_051)
  let assert Ok(conn) = channel.connect(config, 5000)

  let options = client.options()
  let assert Ok(call) = parrot_trevrpc.repeat(conn, options)
  list.each(["hello", "pretty bird"], fn(text) {
    let assert Ok(Nil) = client.send(call, Phrase(text:))
    let assert Ok(client.Message(reply)) = client.recv(call)
    io.println(reply.text)
  })
  let assert Ok(Nil) = client.close_send(call)
  // The call succeeded once its replies end.
  let assert Ok(client.End(_trailers)) = client.recv(call)
}
