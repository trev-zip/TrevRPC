# trevrpc-nim

A prototype of a TrevRPC client for Nim, on [chronos](https://github.com/status-im/nim-chronos) and [`trevrpc-rust`](../trevrpc-rust), through the C ABI of [`trevrpc-ffi`](../trevrpc-rust/crates/trevrpc-ffi). It is not published. Its calls, of every kind, take and return encoded messages.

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

## Model

- **A client belongs to its thread.** The library's threads, which all clients of the process share, only signal that thread's event loop, which then takes the events. They run no Nim code that touches garbage-collected memory. Methods belong to no thread: make them once, as global `let`s.
- **Backpressure.** The library reads a call up to 128 messages or 1 MiB ahead of `receive`, and `send` waits while the call has no room.
- **Cancellation.** Cancelling the future of `unary` or `connect` cancels what it does. A cancelled `receive` loses no message, and a cancelled `send` sent none.
- **Failures** raise an `RpcError`, whose `status` has the code, message, trailing metadata and details.
- **Closing.** `close` ends the calls of a client at once. As the process exits, it waits until servers heard that their channels closed: a few milliseconds, and a quarter of a second at most.

## Not there yet

A server, protobuf messages and generated code. It has only been tried on Linux with Nim 2.2 and its default memory management, ORC.

## Tests

`tests/client.nim` runs against the server of `trevrpc-ffi`'s tests, on Linux with Nim 2.2 and chronos installed. CI does not run it yet.

```sh
cd trevrpc-rust && cargo test -p trevrpc-ffi --test nim -- --ignored
```

`TREVRPC_NIMBLE_PACKAGES` says where chronos is, if not in `~/.nimble/pkgs2`.
