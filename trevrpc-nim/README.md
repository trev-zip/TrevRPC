# trevrpc-nim

A prototype of a TrevRPC client for Nim, on [chronos](https://github.com/status-im/nim-chronos) and [`trevrpc-rust`](../trevrpc-rust), through the C ABI of [`trevrpc-ffi`](../trevrpc-rust/crates/trevrpc-ffi). It is not published. It makes unary and bidirectional-streaming calls of encoded messages.

```nim
import chronos, trevrpc

proc main() {.async.} =
  let client = newClient()
  let channel = await client.connect("https://example.com")

  let response = await channel.unary("/greet.v1.Greeter/Greet", request)

  let call = channel.bidi("/greet.v1.Greeter/Chat")
  doAssert await call.send(message)
  call.finish()
  while (let received = await call.receive(); received.isSome):
    handle(received.get)

  await client.close()

waitFor main()
```

## Model

- **A client belongs to its thread.** The library's threads only signal that thread's event loop, which then takes the events. They run no Nim code that touches garbage-collected memory.
- **Backpressure.** The library stops reading a call while about 64 of its messages wait for `receive`, and `send` waits while the call has no room.
- **Cancellation.** Cancelling the future of `unary` or `connect` cancels what it does. A cancelled `receive` loses no message, and a cancelled `send` sent none.
- **Failures** raise an `RpcError`, whose `status` has the code, message, trailing metadata and details.
- **`close` blocks the event loop** while the library's threads stop, for up to 1.25 seconds and usually far less.

## Not there yet

A server, client- and server-streaming calls, protobuf messages and generated code, and what [`trevrpc-ffi`](../trevrpc-rust/crates/trevrpc-ffi/README.md#not-there-yet) lacks. It has only been tried on Linux with Nim 2.2 and its default memory management, ORC.

## Tests

`tests/client.nim` runs against the server of `trevrpc-ffi`'s tests, on Linux with Nim 2.2 and chronos installed. CI does not run it yet.

```sh
cd trevrpc-rust && cargo test -p trevrpc-ffi --test nim -- --ignored
```

`TREVRPC_NIMBLE_PACKAGES` says where chronos is, if not in `~/.nimble/pkgs2`.
