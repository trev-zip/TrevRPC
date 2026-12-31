# Current Limitations

TrevRPC is early-stage and has no external users yet. This page lists the current boundaries.

## Scope

- **Servers:** Go, Rust, Erlang, with Gleam and Elixir on top of it, and JavaScript in [Node.js](JavaScript-Guide.md#server) and an early one in [Nim](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-nim), both on top of Rust. The Nim server has no ACME client library to go with it.
- **Clients:** Go, Rust, Erlang, Python, Kotlin for Android, [Swift](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-swift) for iOS, tvOS and visionOS, and [Nim](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-nim#client) (native QUIC, with QMux over TLS as the TCP fallback), JavaScript in browsers (WebTransport, with QMux over WebSocket as the fallback) and in Node.js (native QUIC, with QMux over TLS). Each client speaks one primary transport and its own fallback; none speaks all of them.
- **Not provided:** servers in other languages, and client transports beyond those listed (for example, the native QUIC clients have no WebTransport transport).
- **Generators:** Go, Rust, Erlang, Gleam, Elixir, and Nim have plugins that generate both servers and clients (the Erlang, Gleam, and Elixir ones generate messages through gpb as well; Nim's is for the messages of [protobuf-nim](https://trev.zip/llc/protobuf-nim), and `importProto` makes the same code while Nim compiles); the Kotlin, Python, and Swift plugins generate clients only, Python's for the messages protobuf-py generates and Swift's for swift-protobuf's. JavaScript's client and server take the service descriptors protobuf-es generates; its TrevRPC plugin generates them, by running protobuf-es's generator, with message codecs that make messages encode and decode faster. The codecs cover proto3, proto2 and editions messages; messages with wrapper or `Struct` fields are left to protobuf-es.

## Protocol Compatibility

TrevRPC is not wire-compatible with Connect, gRPC, or gRPC-Web. Existing gRPC or Connect clients cannot call TrevRPC servers without a gateway, and TrevRPC clients cannot call gRPC or Connect servers. Protobuf service definitions are portable; the generated transport bindings are TrevRPC-specific. See [Protocol and Wire Format](Protocol-and-Wire-Format.md).

The wire version is `1`, negotiated per connection (see [Wire Version](Protocol-and-Wire-Format.md#wire-version)). The project is pre-stable, so generated API shapes and non-wire runtime APIs may change.

## Channels and Retries

- Reconnection restores availability for future calls only. Every RPC is pinned to one connection and fails if it dies; TrevRPC never retries or resumes an RPC, and replays one only when a server refused it before running any application code (see [Optimistic Stream Compression](Protocol-and-Wire-Format.md#optimistic-stream-compression)) or rejected the 0-RTT early data that carried it, or when another connection was answered before the one that carried it early. See [Connection Lifecycle](Connection-Lifecycle.md).
- 0-RTT early data is opt-in on native QUIC, for methods with the `early_data` method option, in the Go, Rust, Erlang, Node.js and Nim servers and the Go, Rust, Erlang, Python, Kotlin, Swift, Node.js and Nim clients. The browser client never sends it. See [TLS Resumption and 0-RTT](Connection-Lifecycle.md#tls-resumption-and-0-rtt).
- The Python, Kotlin and Swift channels have no readiness events.

## Transport Notes

- Servers serve WebTransport only when enabled (Go `EnableWebTransport`, Rust `with_webtransport_enabled`, Erlang `webtransport => true`, Node.js and Nim `webTransport`). They differ when no admission policy is configured: Go rejects every session, Rust and Erlang reject requests that carry an `Origin`, and Node.js and Nim admit pages of the server's own origin. See [WebTransport](WebTransport.md#admission).
- The Rust server, and those that run on it (Erlang, Node.js and Nim), allow one WebTransport session per HTTP/3 connection.
- No client limits response streams by message count, cumulative body, or idle time by default. All but the Nim client can [set those limits per call](Operations-Limits-and-Security.md#client-defaults); the Nim client enforces only deadlines and frame size.
- Browser certificate-hash trust requires an ECDSA certificate valid for at most 14 days, and applies to WebTransport only. The WebSocket fallback needs a certificate the browser trusts.

## TCP Fallback

See [TCP Fallback](TCP-Fallback.md) for the design.

- **Head-of-line blocking:** QMux runs over one TCP connection, so packet loss stalls every RPC on it. QUIC streams are independent.
- **No upgrade on a live connection:** a channel that fell back returns to QUIC only when it reconnects after the reprobe interval (5 minutes by default).
- **Drafts may change:** QMux follows draft-ietf-quic-qmux-02 and draft-lcurley-qmux-websocket-00. The identifier `qmux-02.trevrpc-1` encodes the version, so a new draft is a new identifier.
- **Some of it is opt-in:** a Rust server serves TCP only with `serve_with_tcp`, where Go and Erlang bind it by default; and a Rust channel from `connect_with_config` falls back only with `with_tcp_fallback`, where `Channel::builder` does by default. The Rust `QmuxTransport` is a single connection without reconnection.
- **JavaScript backpressure** polls `WebSocket.bufferedAmount` against a 1 MiB limit.
- **No datagrams or unidirectional streams** on QMux. Unreliable methods are delivered reliably over QMux.

## Python

The Python client ([Python Guide](Python-Guide.md)) is a client only, for asyncio, on Python 3.14 or newer:

- **Throughput:** one event loop encodes, decodes and handles every message, so the Python client carries fewer small messages than the Rust client whose transport it runs on ([Benchmarks](Benchmarks.md#python)).
- **Platforms:** there are wheels for Linux (x86-64 and ARM64, on glibc 2.34 or newer and on musl), macOS 14 or newer on Apple silicon, and Windows on x86-64, and no source distribution, so it does not install elsewhere. The free-threaded build of Python cannot load them.
- **Leaving a stream early:** breaking out of an `async for` over responses does not cancel the call, since Python gives the iterator no signal; use the call as an `async with` block or call `aclose()`. A call that is dropped is cancelled when it is garbage-collected.

## Swift

- **Platforms:** the package builds for iOS 18, tvOS 18, visionOS 2 and macOS 15 or newer, and for Linux with glibc 2.34 or newer or with Swift's static Linux SDK. It does not support watchOS, where [Apple doesn't let BSD sockets work](https://developer.apple.com/documentation/technotes/tn3135-low-level-networking-on-watchos), which every connection of the client uses.

## Message Delivery

[Message streams](Protocol-and-Wire-Format.md#message-streams) carry droppable directions, and the messages of unreliable directions that do not fit a datagram, between Go, Rust, Erlang (Gleam, Elixir), Node.js and Nim peers and the browser, Python, Kotlin and Swift clients, on native QUIC and WebTransport. Every runtime reads `request_delivery` and `response_delivery`, and calls work between all of them, reliably and in order on the call's stream wherever message streams are not used:

- **Order among a call's streams:** quinn and quic-go schedule the message streams of one priority in turns (quic-go sends a non-incremental call's oldest first), and a browser sends the streams of one `sendOrder` in an order of its choosing: a call's older message streams do not always go first.

[Datagram messages](Protocol-and-Wire-Format.md#datagram-messages) for unreliable directions are used only on native QUIC and WebTransport. Everywhere else the same calls work, reliably, over the stream:

- **Extension number:** `trevrpc.method` uses extension field `58247` from the in-house range and is not yet in protobuf's global extension registry.
- **[Arrival timing](Connection-Lifecycle.md#message-arrival-timing):** Kotlin's response flows (and so its generated clients), and the batch receives (`recvAvailable()` and `batches()` in JavaScript) return messages without their timing, as does `receive` in Nim, whose timed receive returns them encoded; only the timed receives of call objects and streams have it.
- Runtimes expose how many request messages arrived as datagrams per call. Handlers and channels can also read the [stats of their connection](Connection-Lifecycle.md#connection-stats), but browsers have no congestion window, and no runtime counts the datagrams it dropped.

## Call Priority

[Call priority](Protocol-and-Wire-Format.md#priority) is advisory, and some transports cannot honour it:

- **Go WebTransport** ignores it: webtransport-go has no stream priorities and hides the QUIC stream.
- **JavaScript** gives a call's WebTransport stream its priority as the stream's `sendOrder`, which a browser may not honour. QMux over WebSocket does.
- **A message's own urgency** (message options, for message streams) follows the same rules: it reorders message streams on native QUIC, and on WebTransport from Rust and from browsers that honour `sendOrder`, and does nothing from the Go server over WebTransport. Datagrams have no priority anywhere.
- **Priority only reorders what a sender still holds.** A call that sends as fast as it can fills the link's own queue, which no sender can reorder, so it still delays the calls beside it at any urgency, and small messages already get the next turn without one: over a 20 ms round trip at 50 Mbit/s, a bulk server stream raises 64-byte paced echoes from 20 ms at p99 to 33 ms on Go's QUIC, at urgency 7 or not. Priority shows for larger messages, which a bulk call of the same priority shares the link with ([Benchmarks](Benchmarks.md#call-priority)).
- **QMux over TLS** queues what TCP has accepted ahead of every call. Each runtime caps the unsent part at 16 KiB, but the data in flight still counts, so a bulk call adds about 30 ms at 50 Mbit/s whatever the priorities, against 9 ms on QUIC.

## Compressed Messages

[Compressed messages](Compression.md) work in every runtime, with these limits:

- **Go** without cgo compresses with the pure-Go `klauspost/compress`, which on 64 B to 4 KiB records is 3-6x slower than libzstd to compress with a dictionary, 2-4x slower to decompress with one from 256 B up, and 1.5-3.7x slower for stream compression, with dictionary frames up to 20% larger. Build with cgo where compression matters.
- **Swift** learns which message types contain a field marked `debug_redact` from the generated method descriptors, since SwiftProtobuf keeps no field options at run time: a hand-written `MethodDescriptor` compresses such types unless it sets `requestRedacted` or `responseRedacted`.
- **JavaScript** ships libzstd as WebAssembly, `@trevrpc/zstd`, with only the strategies of levels 1 to 4, which only the separate `trevrpc/zstd` entry point loads (about 130 KB gzipped).
- Messages without a protobuf type name (Go messages that are not generated protobuf-go types, Rust routes and calls without message types, Kotlin codecs without `messageType`) are sent uncompressed. Erlang routes and calls without message types get no dictionary, but still compress without one where the method allows it.
- **Gleam** has no compression settings: methods compress as their schema allows without a dictionary, but dictionaries and the stream compression budget cannot be configured from the binding.
- **[Stream compression](Compression.md#stream-compression)** starts at each direction's third message and never applies to unary calls or directions marked droppable or unreliable. JavaScript clients need compression settings (no dictionaries) to use it, since their codec is optional.

## Response Metadata

Response headers (sent before the first message) and trailing metadata (sent with the final status) are exposed everywhere, but not uniformly:

- Go: `trevrpc.CaptureResponseHeaders` and `trevrpc.CaptureResponseMetadata` for unary and client-streaming calls, `Headers()` and `TerminalStatus()` on streams, and `trevrpc.SetResponseHeader` / `trevrpc.SetResponseMetadata` on the handler's context.
- Rust: `.with_response()` on calls, `headers()` on streams, and `RequestContext::set_response_header` / `set_response_metadata` in handlers.
- JavaScript: the `onResponseHeaders` and `onResponseMetadata` call options, and `stream.headers` and `stream.status` for streams.
- Kotlin: the `onResponseHeaders` and `onResponseMetadata` fields of `CallOptions`, and `headers()` on `Client`'s call objects.
- Python: the `on_response_headers` and `on_response_metadata` call options, and `headers()` and `status()` on streaming calls.
- Swift: the `onResponseHeaders` and `onResponseMetadata` fields of `CallOptions`, and `headers()` and `status()` on streaming calls.
- Nim: `headers` and `trailers` of a unary call's response, `receiveHeaders()` and `trailers` on `call.raw` of a streaming call, and `sendHeaders` / `setTrailers` in handlers.
- The Python, Kotlin, Swift and Nim clients report no response headers of a unary call that failed, only the metadata of its status.
- Erlang: the `headers` and `trailers` of a unary call's result, `trevrpc_client:headers/1` and `{eof, Trailers}` on streams, and `trevrpc_call:send_headers/2` / `set_trailers/2` in handlers.

## Generator Limitations

- Rust emits one file per protobuf package.
- Editions files are supported up to edition 2024 by the Go, Rust, Python, Swift, Kotlin, and JavaScript plugins, and refused by the Erlang, Gleam, and Elixir ones (see below).
- The Rust plugin generates services for editions files only with `codec=buffa`: `prost` cannot read editions, so with `codec=prost`, the default, it refuses them.
- JavaScript reads the `trevrpc.method` option when a client is created, so an option a method's kind cannot use fails `createClient()` rather than code generation.
- Kotlin generates against protobuf Java message classes, and an unresolved type is a generator error.
- Python generates against protobuf-py, which is pre-1.0: generated code and the runtime require the same protobuf-py minor version (`>=0.7,<0.8`).
- The Erlang, Gleam, and Elixir plugins refuse editions files, which gpb cannot represent ([#1111](https://trev.zip/llc/TrevRPC/issues/1111)), so the Erlang runtime skips the interop `editions` scenario; the Gleam one also refuses groups and names Gleam cannot take or tell apart.

## Platform Evidence

`nix flake check` runs in CI on Ubuntu 26.04 (Forgejo), with no macOS run. The desktop browser interop in it runs for Chromium and Firefox only on Linux, where the Playwright browsers are available. The Android emulator interop runs in a separate Forgejo workflow on Ubuntu 26.04 with KVM, Safari in another on macOS 27, and the Swift client in the iOS Simulator in a third on macOS 27, which also builds the Swift package for tvOS and visionOS but does not run it there. The tests of the Nim package run in a fourth, on macOS 27 and, compiled for Windows, under Wine. There is no CI on Windows itself. The check builds and runs the native library of the Erlang, Node.js, Kotlin, Python, Swift and Nim runtimes for Linux with glibc on x86-64 only. `flake-release --build releases.x86_64-linux`, which the `bump` workflow runs before a release, builds the ones for the other platforms, but doesn't run them. The Erlang one for Windows has only run under Wine, as a client over TCP. For Nim, it also compiles an example with the library of each platform. That program has run by hand on Linux (glibc and musl, on x86-64 and emulated ARM64) and macOS, and under Wine for Windows, as has the Windows build of Nim that compiled it. On macOS, the `nim` workflow runs it too, with a library built there. Nothing of it has run on Windows itself.

## Releases

The runtimes, their code generators, and the root share one version, set by the version group in `bumper.toml`. The website, the `trevrpc` CLI and its `libprotoc` crate, the QMux packages (`trevrpc-go/qmux` and `@trevrpc/qmux`), `@trevrpc/zstd`, the Hex `autocert`, `@trevrpc/proto-import`, and the integrations (`oteltrevrpc`, `protovalidatetrevrpc`, `trevrpc-opentelemetry`, `trevrpc-protovalidate`, `@trevrpc/effect`, `@trevrpc/opentelemetry`, `@trevrpc/protovalidate`, the Kotlin `zip.trev.trevrpc:protovalidate` and `zip.trev.trevrpc:protovalidate-javalite`, and the Hex `trevrpc_opentelemetry` and `trevrpc_protovalidate`) have versions of their own: a QMux package, `@trevrpc/zstd` or `autocert` is released only when it changes, and `@trevrpc/proto-import` or an integration whenever it or its runtime changes, depending on the runtime release it was built with. A change to a package of a runtime's directory with its own version, such as a QMux package or an integration, also releases the runtimes with a patch, since each sits inside its runtime's directory. Bumper tags each released package directory (`trevrpc-go/v1.14.0`, `trevrpc-go/qmux/v1.13.2`, …) along with a bare `v*` tag carrying the shared version, and pushing the bare tag releases every package tagged with it: the Go modules (`trevrpc-go`, `qmux`, `oteltrevrpc`, and `protovalidatetrevrpc`) are seeded on `proxy.golang.org`/pkg.go.dev, the Rust crates `trevrpc`, `trevrpc-opentelemetry`, `trevrpc-protovalidate`, `protoc-gen-trevrpc-rust`, `trevrpc-build`, and `libprotoc` go to crates.io, the JavaScript packages `trevrpc`, `@trevrpc/qmux`, `@trevrpc/zstd`, `@trevrpc/effect`, `@trevrpc/opentelemetry`, `@trevrpc/protovalidate`, `@trevrpc/protoc-gen-trevrpc-js`, `@trevrpc/proto-import`, and `@trevrpc/native`, with a `@trevrpc/native-<platform>` for each platform that has the addon of Node.js, to npm, the Kotlin modules `core`, `protoc-gen-trevrpc-kotlin`, `protovalidate`, and `protovalidate-javalite` to Maven Central under `zip.trev.trevrpc`, the Python packages `trevrpc` and `protoc-gen-trevrpc-py` to PyPI, the Erlang, Gleam, and Elixir packages `trevrpc`, a `trevrpc_native_<platform>` with its native library for each platform, `trevrpc_opentelemetry`, `trevrpc_protovalidate`, `autocert`, `protoc_gen_trevrpc_erlang`, `protoc_gen_trevrpc_gleam`, and `protoc_gen_trevrpc_elixir` to Hex, the Swift package `trevrpc-swift` to trev.zip's Swift registry and its [GitHub mirror](https://github.com/trev-zip/trevrpc-swift), the Nim package `trevrpc` to [its repository](https://trev.zip/llc/trevrpc-nim), from which Nimble installs it, and its native library for each platform to trev.zip's generic package registry, the `trevrpc` CLI as executables for Linux (static), macOS and Windows on its `cli/v*` release, to npm as `@trevrpc/cli`, with a package for each platform, and to PyPI as `trevrpc-cli`, the website as the container image `trev.zip/llc/trevrpc/web`, and `trevrpc/options.proto` to the Buf Schema Registry. Each runtime guide lists its packages under Packages ([Go](Go-Guide.md#packages), [Rust](Rust-Guide.md#packages), [JavaScript](JavaScript-Guide.md#packages), [Kotlin](Kotlin-Guide.md#packages), [Python](Python-Guide.md#packages), [Erlang](Erlang-Guide.md#packages), [Swift](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-swift#products)). Runtimes of the same version are compatible with each other, but compatibility across different versions isn't guaranteed yet: a release may change the protocol or APIs incompatibly despite the 1.x numbers, so deploy every client and server on the same runtime version. Cross-version compatibility is a milestone for 2.0.
