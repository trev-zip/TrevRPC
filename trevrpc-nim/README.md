# trevrpc-nim

A prototype of a TrevRPC client and server for Nim, on [chronos](https://github.com/status-im/nim-chronos) and [`trevrpc-rust`](../trevrpc-rust), through the C ABI of [`trevrpc-ffi`](../trevrpc-rust/crates/trevrpc-ffi). It is not published. Its calls, of every kind, take and return encoded messages.

## Client

```nim
import chronos, trevrpc

let
  Greet = newMethod("/greet.v1.Greeter/Greet", Unary)
  Chat = newMethod("/greet.v1.Greeter/Chat", BidirectionalStreaming)

proc main() {.async.} =
  let client = newClient()
  let channel = await client.connect("https://example.com")

  let response = await channel.unary(Greet, request)

  let call = channel.stream(Chat)
  doAssert await call.send(message)
  call.finish()
  while (let received = await call.receive(); received.isSome):
    handle(received.get)

  await client.close()

waitFor main()
```

## Server

```nim
import chronos, trevrpc

let
  Greet = newMethod("/greet.v1.Greeter/Greet", Unary)
  Chat = newMethod("/greet.v1.Greeter/Chat", BidirectionalStreaming)

proc main() {.async.} =
  let server = newServer(
    ServerOptions(
      port: 443,
      certificate: readFile("cert.pem"),
      privateKey: readFile("key.pem"),
    )
  )
  server.handle(Greet) do(call: ServerCall) -> Future[seq[byte]] {.async.}:
    if call.metadata.len == 0:
      raise newRpcError(Unauthenticated, "who are you?")
    return call.request
  server.handle(Chat) do(call: ServerCall) {.async.}:
    while (let received = await call.receive(); received.isSome):
      discard await call.send(received.get)

  await server.start()
  await server.join()

waitFor main()
```

A handler is an async proc. It returns the response of a unary or client-streaming method, and nothing for the others, which `send` theirs. An `RpcError` that it raises is how the call fails. Anything else that it raises fails the call as `INTERNAL`, and goes to `onError`, or to the standard error output without one. `newDevelopmentCertificate` makes a certificate for local development.

## Model

- **Clients and servers belong to their thread.** The library's threads, which all of the process share, only signal that thread's event loop, which then takes the events. They run no Nim code that touches garbage-collected memory. Methods belong to no thread: make them once, as global `let`s.
- **Backpressure.** The library reads a call up to 128 messages or 1 MiB ahead of `receive`, and `send` waits while the call has no room, for clients and servers alike.
- **Cancellation.** Cancelling the future of `unary` or `connect` cancels what it does. A cancelled `receive` loses no message, and a cancelled `send` sent none. The handler of a call that ends early, because its client cancelled it or is gone, its deadline passed or the server stops, is cancelled. One that waits in `receive` or `send` may hear of it there first, by an `RpcError` or by false.
- **Failures** raise an `RpcError`, whose `status` has the code, message, trailing metadata and details.
- **Closing.** `close` ends the calls of a client at once. `stop` cancels the handlers of a server, and waits until they ended and its ports are free. As the process exits, it waits until servers heard that their channels closed: a few milliseconds, and a quarter of a second at most.

## Not there yet

Protobuf messages and generated code, and a server whose handlers run on several threads, for which the C ABI is ready. It has only been tried on Linux with Nim 2.2 and its default memory management, ORC.

## Tests

`tests/client.nim` runs against the server of `trevrpc-ffi`'s tests, and `tests/server.nim` serves and calls itself. The `trevrpc-nim` package runs both, as debug and as release builds, and so does `nim test`, with the library that cargo built. The dev shell has Nim, nimble and nph, which formats the code.

```sh
cargo build --manifest-path trevrpc-rust/Cargo.toml -p trevrpc-ffi --features test-server
cd trevrpc-nim
nimble setup
nim test
```

`TREVRPC_FFI` names a directory with another build of the library, such as the output of `nix build .#trevrpc-ffi`.
