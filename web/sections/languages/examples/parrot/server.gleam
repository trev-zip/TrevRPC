import gleam/erlang/process
import gleam/option.{None, Some}
import gleam/result
import parrot.{Phrase}
import parrot_trevrpc
import trevrpc/handler
import trevrpc/server

pub fn main() {
  let handlers = parrot_trevrpc.Handlers(repeat:)
  let routes = parrot_trevrpc.routes(handlers)
  let assert Ok(_server) =
    server.config(50_051, "cert.pem", "key.pem", routes)
    |> server.start
  process.sleep_forever()
}

fn repeat(call) {
  use phrase <- result.try(handler.recv(call))
  case phrase {
    None -> Ok(Nil)
    Some(Phrase(text:)) -> {
      let reply = Phrase(text: text <> "!")
      use _ <- result.try(handler.send(call, reply))
      repeat(call)
    }
  }
}
