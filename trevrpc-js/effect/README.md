# @trevrpc/effect

[Effect](https://effect.website) adapter for TrevRPC in JavaScript: clients for browsers and Node.js, whose calls are effects and streams, and [servers](#servers) for Node.js, whose handlers are, on [`trevrpc`](https://www.npmjs.com/package/trevrpc).

> **Versioning:** this package has a version of its own. Each release depends on the `trevrpc` release it was built
> with, and every `trevrpc` release is followed by one of this package. The TrevRPC runtimes share one version, and
> runtimes of the same version are compatible with each other; compatibility across different versions isn't
> guaranteed yet, a milestone for 2.0.

```sh
npm install @trevrpc/effect trevrpc @bufbuild/protobuf effect
npm install @effect/platform-node # for servers only
```

## Clients

```ts
import { createEffectClient } from "@trevrpc/effect";
import { Stream } from "effect";
import { createChannel } from "trevrpc/client";

import { Greeter } from "./gen/greeter/v1/greeter_pb.js";

const channel = createChannel("https://example.com/trevrpc");
const greeter = createEffectClient(Greeter, channel);

// Effect<HelloReply, TrevRpcError>
const reply = greeter.sayHello({ name: "Ada" });
// Stream<Update, TrevRpcError>
const updates = greeter.watch({ name: "Ada" });
// Effect<UploadReply, TrevRpcError>
const upload = greeter.upload(Stream.make({ chunk: "a" }, { chunk: "b" }));
// Stream<ChatReply, TrevRpcError>
const replies = greeter.chat(
  Stream.fromIterable(["hi", "bye"]).pipe(Stream.map((text) => ({ text }))),
);
```

`createEffectClient(service, transport, options?)` takes what `createClient` of `trevrpc/client` takes: a [protobuf-es](https://github.com/bufbuild/protobuf-es) service descriptor, which [`protoc-gen-trevrpc-js`](https://www.npmjs.com/package/@trevrpc/protoc-gen-trevrpc-js) generates with message codecs, a transport such as a channel, and default call options and interceptors. It returns a client with one method per RPC, named by its `localName`:

| RPC kind                | Effect method                                                                           |
| ----------------------- | --------------------------------------------------------------------------------------- |
| unary                   | `(request, options?) => Effect<Response, TrevRpcError>`                                 |
| server streaming        | `(request, options?) => Stream<Response, TrevRpcError>`                                 |
| client streaming        | `(requests: Stream<Request, E, R>, options?) => Effect<Response, TrevRpcError \| E, R>` |
| bidirectional streaming | `(requests: Stream<Request, E, R>, options?) => Stream<Response, TrevRpcError \| E, R>` |

`options` are the usual [call options](https://trev.zip/llc/TrevRPC/wiki/JavaScript-Guide#call-options).

- **Cancellation.** Interrupting an effect or stream cancels its call, which the server sees as `CANCELLED`; so does taking part of a response stream (`Stream.take`) or a failure elsewhere in the program. A `signal` in the call options also cancels the call.
- **Request streams.** Client-streaming and bidirectional calls pull their requests from the stream as the transport accepts them, so a request stream is only consumed as fast as the server reads it. When the server ends the call first, the rest of the stream is not pulled, and the server's outcome is the result: its response or response stream if it succeeded, or its `TrevRpcError`. A request stream that fails cancels the call, and the call fails with the request stream's error. So does a request that does not encode or that the client's [validator](https://trev.zip/llc/TrevRPC/wiki/JavaScript-Guide#request-validation) rejects: the call fails with its `TrevRpcError`.
- **Errors.** Calls fail with the `TrevRpcError` of the [client](https://trev.zip/llc/TrevRPC/wiki/JavaScript-Guide#errors-cancellation-and-streams), whose `_tag` is `"TrevRpcError"`, so `Effect.catchTag("TrevRpcError", ...)` handles it. Anything else a call rejects with becomes a `TrevRpcError` with `Code.Unknown` and the original as `cause`, as `toTrevRpcError(error)` does.
- **Chunks.** Each chunk of a response stream holds the messages that arrived together, those of the [client's](https://trev.zip/llc/TrevRPC/wiki/JavaScript-Guide#errors-cancellation-and-streams) `batches()`, so chunk boundaries follow the network: `Stream.runForEachArray(responses, (chunk) => ...)` handles every message that has arrived in one go, and costs one effect per chunk rather than one per message. A chunk is never empty, and a failure comes after the chunk of the messages before it.
- **Rendering.** Response streams deliver buffered messages without returning to the event loop, as the client does; see [Rendering long streams](https://trev.zip/llc/TrevRPC/wiki/JavaScript-Guide#rendering-long-streams) before rendering a long stream, and update a view once per chunk.

### Superseding requests and arrival timing

`createEffectDeliveryClient(service, transport, options?)` makes a client whose calls control how their messages are delivered, and see how they were. Its request streams yield messages, `requestWithOptions(message, { group, layer, urgency })` and `supersedeRequests(...filters)`, which do what the options of [`send()` and `supersedeRequests()`](https://trev.zip/llc/TrevRPC/wiki/JavaScript-Guide#message-streams) of the plain client do, in order with the messages:

```ts
const track = createEffectDeliveryClient(Track, channel, { messageTiming: true });

// Each position makes those before it worthless.
const replies = track.follow(
  positions.pipe(Stream.flatMap((position) => Stream.make(supersedeRequests(), position))),
);
```

So that a supersede does not wait behind the messages that it abandons, calls whose requests are droppable or unreliable pull the next one while up to `maxWaitingRequests` of those before (256 by default) wait to be sent. With `messageTiming`, response streams yield `{ message, timing }`, with [when each message arrived](https://trev.zip/llc/TrevRPC/wiki/JavaScript-Guide#message-arrival-timing). The [guide](https://trev.zip/llc/TrevRPC/wiki/JavaScript-Guide#effect) has more.

## Servers

`@trevrpc/effect/server` makes the server a `Layer`. It runs on `trevrpc/server`, so a browser cannot import it.

```ts
import { NodeRuntime } from "@effect/platform-node";
import { serverLayer, service } from "@trevrpc/effect/server";
import { Effect, Layer, Stream } from "effect";

import { Greeter } from "./gen/greeter/v1/greeter_pb.js";

const ServerLive = serverLayer({
  tls: { cert, key },
  listen: { port: 4433 },
  services: [
    service(Greeter, {
      sayHello: ({ name }) => Effect.succeed({ message: `hello, ${name}` }),
      chat: (requests) => Stream.map(requests, ({ text }) => ({ text: text.toUpperCase() })),
    }),
  ],
});

NodeRuntime.runMain(Layer.launch(ServerLive));
```

`service(descriptor, handlers, options?)` pairs a service descriptor with one handler per RPC, named by its `localName`; an RPC without one is `Unimplemented`. Each also gets the [context](https://trev.zip/llc/TrevRPC/wiki/JavaScript-Guide#server) of `trevrpc/server`'s handlers:

| RPC kind                | Handler                                                                                   |
| ----------------------- | ----------------------------------------------------------------------------------------- |
| unary                   | `(request, context) => Effect<Response, TrevRpcError, R>`                                 |
| server streaming        | `(request, context) => Stream<Response, TrevRpcError, R>`                                 |
| client streaming        | `(requests: Stream<Request, TrevRpcError>, context) => Effect<Response, TrevRpcError, R>` |
| bidirectional streaming | `(requests: Stream<Request, TrevRpcError>, context) => Stream<Response, TrevRpcError, R>` |

`serverLayer(options)` takes the `services`, `listen` for where to listen, and the options of `createServer`. Its layer requires what the handlers do, and provides `TrevRpcServer`, with the `address` it listens on and the plain `server`. The [JavaScript guide](https://trev.zip/llc/TrevRPC/wiki/JavaScript-Guide#effect-servers) covers errors, cancellation, scopes and shutdown.

## Development

The package is developed against the trevrpc-js of this checkout, which it links as `file:..`, so install that first:

```sh
npm ci --prefix ..
npm ci
npm run check      # format check, lint, typecheck, tests
npm test           # the client's tests alone, after npm run build
npm run test:node  # the server's, on the addon built from the checkout (see ../native/README.md)
```

`npm run bench` measures what a server stream costs per message and how many chunks it arrives in, over the same in-memory server (options: `--messages`, `--size`, `--chunk`, `--runs`).

The client's tests run the real client against the in-memory server of trevrpc-js's own tests. `nix build .#trevrpc-js-effect` runs them against the built trevrpc-js, and checks the published files. The server's tests in `test/node/` need the addon, so a check of their own runs them, `nix build .#checks.x86_64-linux.trevrpc-js-effect-node`.
