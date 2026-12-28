# TrevRPC

TrevRPC is an early-stage RPC framework for protobuf services over QUIC. You write a protobuf service, generate typed glue, and run it over native QUIC, ordinary HTTP/3, or WebTransport, with TCP fallbacks (QMux over TLS, HTTP/2, and QMux over WebSocket) for networks that block UDP.

It is not a Connect or gRPC compatibility layer: it speaks its own small protobuf protocol (see [Protocol and Wire Format](Protocol-and-Wire-Format.md)). The TrevRPC runtimes share one version, and runtimes of the same version are compatible with each other, whatever their language; compatibility across different versions is a milestone for 2.0. The QMux packages and the integrations have versions of their own. Each runtime guide lists the packages it publishes, under Packages.

## Support Matrix

| Runtime                                                             | Server                                                                                   | Client                                      | Notes                                                                              |
| ------------------------------------------------------------------- | ---------------------------------------------------------------------------------------- | ------------------------------------------- | ---------------------------------------------------------------------------------- |
| [Go](Go-Guide.md)                                                   | native QUIC, HTTP/3, WebTransport; fallbacks: QMux over TLS, HTTP/2, QMux over WebSocket | native QUIC; fallback: QMux over TLS        | quic-go, webtransport-go, and an in-tree QMux                                      |
| [Rust](Rust-Guide.md)                                               | native QUIC, HTTP/3, WebTransport; fallbacks: QMux over TLS, HTTP/2, QMux over WebSocket | native QUIC; fallback: QMux over TLS        | `trev-quinn` (a Quinn fork), `trev-h3` (an h3 fork), h2, and its own QMux          |
| [JavaScript](JavaScript-Guide.md), browsers                         | none                                                                                     | WebTransport; fallback: QMux over WebSocket | Chromium, Firefox, and Safari                                                      |
| [JavaScript](JavaScript-Guide.md#nodejs), Node.js                   | native QUIC, HTTP/3, WebTransport; fallbacks: QMux over TLS, HTTP/2, QMux over WebSocket | native QUIC; fallback: QMux over TLS        | Node.js 24 or later; the Rust runtime as a Node-API addon                          |
| [Kotlin](Kotlin-Guide.md)                                           | none                                                                                     | HTTP/3; fallback: HTTP/2                    | Android only, through Cronet                                                       |
| [Python](Python-Guide.md)                                           | none                                                                                     | native QUIC; fallback: QMux over TLS        | asyncio, Python 3.14+; the Rust client, through PyO3                               |
| [Swift](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-swift) | none                                                                                     | native QUIC; fallback: QMux over TLS        | iOS 27 and macOS 27 or later, and Linux; early; swift-nio-quic and an in-tree QMux |
| [Erlang, Gleam, and Elixir](Erlang-Guide.md)                        | native QUIC, HTTP/3, WebTransport; fallbacks: QMux over TLS, HTTP/2, QMux over WebSocket | native QUIC; fallback: QMux over TLS        | The Rust runtime, as a NIF                                                         |

- Servers serve QUIC on **one UDP port** and dispatch on the negotiated ALPN: `trevrpc/1` for native QUIC, `h3` for HTTP/3 and WebTransport.
- They also serve the TCP fallbacks on **one TCP port** (the same number as the UDP port in Go and Erlang), dispatching on the TLS ALPN: `qmux-02.trevrpc-1` for native QMux over TLS, `h2` for HTTP/2, and `http/1.1` for QMux over WebSocket. See [TCP Fallback](TCP-Fallback.md).
- Each client prefers QUIC and can fall back to TCP when UDP is blocked or WebTransport is unavailable. All do on their own but two: a Swift channel needs a `FallbackDialer`, and a Rust one made with `connect_with_config` needs `with_tcp_fallback`. See [TCP Fallback](TCP-Fallback.md), and [HTTP/3 and HTTP/2](HTTP3.md) for Android and [WebTransport](WebTransport.md) for browsers.
- Every client is tested against every server over every transport it speaks by the [interop suite](Local-Development.md#interop-tests).
- Servers can be written in Go, Rust, Erlang (and Gleam or Elixir on top of it), or JavaScript in Node.js; Kotlin, Python and Swift are client runtimes.

## Documentation

Start here:

- [Getting Started](Getting-Started.md): define a service, generate code, run a server and client.

Runtimes:

- [Go Guide](Go-Guide.md)
- [Rust Guide](Rust-Guide.md)
- [JavaScript Guide](JavaScript-Guide.md)
- [Kotlin Guide](Kotlin-Guide.md)
- [Python Guide](Python-Guide.md)
- [Swift README](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-swift/README.md)
- [Erlang, Gleam, and Elixir Guide](Erlang-Guide.md)

Transports and behavior:

- [HTTP/3 and HTTP/2](HTTP3.md)
- [WebTransport](WebTransport.md)
- [TCP Fallback](TCP-Fallback.md)
- [Connection Lifecycle](Connection-Lifecycle.md)
- [Compression](Compression.md)
- [Congestion Control](Congestion-Control.md): the controllers QUIC connections send with, and how to pick one
- [Streaming Media](Streaming-Media.md): carry live audio and video, and hand it to each platform's decoder
- [Protocol and Wire Format](Protocol-and-Wire-Format.md)

Production and project:

- [Operations, Limits, and Security](Operations-Limits-and-Security.md)
- [Current Limitations](Current-Limitations.md)
- [Local Development](Local-Development.md)
- [Benchmarks](Benchmarks.md)

## Features

- Unary, client-streaming, server-streaming, and bidirectional-streaming RPCs.
- Per-call deadlines, request and response metadata, and canonical status codes.
- Optional message compression with zstd and trained dictionaries, negotiated per connection.
- Reconnecting client channels that fall back to TCP when UDP is blocked. Each RPC is pinned to one connection and is never retried, and its handler runs at most once, unless its method opts into [0-RTT early data](Connection-Lifecycle.md#tls-resumption-and-0-rtt), which an attacker can replay.
- Server limits, authorization hooks, metrics, and graceful shutdown.
