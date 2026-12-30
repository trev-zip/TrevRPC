import countdown.{type StartRequest, Tick}
import countdown_trevrpc
import gleam/erlang/process
import gleam/result
import trevrpc/handler
import trevrpc/server

pub fn main() {
  let handlers = countdown_trevrpc.Handlers(start:)
  let routes = countdown_trevrpc.routes(handlers)
  let assert Ok(_server) =
    server.config(50_051, "cert.pem", "key.pem", routes)
    |> server.start
  process.sleep_forever()
}

fn start(request: StartRequest, call) {
  count_down(request.seconds - 1, call)
}

fn count_down(remaining, call) {
  case remaining < 0 {
    True -> Ok(Nil)
    False -> {
      process.sleep(1000)
      let tick = Tick(remaining:)
      use _ <- result.try(handler.send(call, tick))
      count_down(remaining - 1, call)
    }
  }
}
