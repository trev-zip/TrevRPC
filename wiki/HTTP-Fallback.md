# HTTP Fallback

A server can serve every HTTP request that TrevRPC does not claim with an **HTTP fallback**, so that one port carries both TrevRPC and, for example, the HTML and JavaScript of the web application that calls it. The fallback serves HTTP/3 on the UDP socket, and HTTP/2 and HTTP/1.1 on the TCP listener. It is for other HTTP content only: calls travel over native QUIC, [WebTransport](WebTransport.md) and the [TCP fallbacks](TCP-Fallback.md), and no server takes them as plain HTTP requests.

Go takes an `http.Handler`; Rust takes any `tower_service::Service` over `http::Request<FallbackBody>`, such as an `axum` router or `tower_http::services::ServeDir`; Node.js takes a `fetch` function (see the [JavaScript Guide](JavaScript-Guide.md#server)); Nim takes an async proc through `handleHttp` (see its [README](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-nim/README.md#http-requests)); Erlang takes a fun that answers through `trevrpc_http_request`, in the manner of Cowboy's `cowboy_req`, and Gleam a function over `trevrpc/http_request` (see the [Erlang Guide](Erlang-Guide.md#http-fallback)):

```go
options.EnableWebTransport = true
options.HTTPFallback = http.FileServerFS(dist)
```

```rust
let options = trevrpc::server::ServerOptions::new()
    .with_webtransport_enabled(true)
    .with_http_fallback(Some(trevrpc::fallback::HttpFallback::new(ServeDir::new("dist"))));
```

```erlang
trevrpc_server:start_link(#{..., webtransport => true, http_fallback => fun my_app:serve/1}).
```

```gleam
server.start(server.Config(..config, webtransport: True, http_fallback: Some(my_app.serve)))
```

```nim
server.handleHttp do(request: HttpRequest) -> Future[HttpResponse] {.async.}:
  return newHttpResponse(page, headers = @[("content-type", "text/html; charset=utf-8")])
```

- **Routing.** TrevRPC claims the HTTP path (`/trevrpc` by default) while WebTransport is enabled, for WebTransport `CONNECT` and WebSocket upgrades. Every other path goes to the fallback, over HTTP/3, HTTP/2 and HTTP/1.1, or gets `404` without one. The [certificate hashes](WebTransport.md#development-certificates) path is TrevRPC's either way.
- **Other requests to the HTTP path** get `405`, with an `Allow` header that names the method that opens a session over that HTTP version: `CONNECT` over HTTP/3, `GET` over HTTP/1.1, and none over HTTP/2. An HTTP/1.1 `GET` that is not a WebSocket upgrade gets `426`.
- **Protocols.** A fallback turns on `h3` on the UDP socket and `h2` and `http/1.1` on the TCP listener, even with WebTransport disabled; then TrevRPC claims no path and the fallback receives every HTTP request. Only a fallback turns on `h2`. Native QUIC and QMux over TLS are unchanged.
- **`Alt-Svc`.** HTTP/1.1 and HTTP/2 fallback responses advertise HTTP/3 with `Alt-Svc: h3=":<udp port>"; ma=86400`, so browsers move to HTTP/3 after their first page load. The advertised port can be overridden for servers behind a proxy (see [TCP Fallback](TCP-Fallback.md)). A fallback may set its own `Alt-Svc`.
- **Limits.** A fallback request takes a stream slot of its HTTP/2 or HTTP/3 connection like an RPC, so a connection at `MaxConcurrentStreamsPerConnection` answers it with `503`. It does not count toward `MaxConcurrentRequests`, admission does not apply to it, and it shares the connection limit and timeouts of its connection. Rust and Erlang close HTTP/1.1 connections that stay idle for 10 seconds. HTTP/2 allows one stream more than the limit at the protocol level, so that the `503` can go out, and its flow-control windows mirror the QUIC windows.
- **Client certificates.** On a server that [asks clients for one](Operations-Limits-and-Security.md#client-certificates), the fallback gets the verified certificates of the client: in Rust as `trevrpc::ClientCertificates` in the request's extensions, in Erlang with `trevrpc_http_request:client_certificates/1`, in Gleam with `http_request.client_certificates`, in Node.js as `clientCertificates` of the second argument of `fetch`, and in Nim with `request.clientCertificates`. In Go, they are in `r.TLS.PeerCertificates`, verified only if `r.TLS.VerifiedChains` is not empty.
- **Clients that go away.** A client that resets its request or closes its connection ends the handler, whether or not the response has begun: Go cancels the request's context, Rust drops the service's future or the response body, Erlang stops the handler's process, Node.js aborts the request's signal, and Nim cancels the handler.
- **Shutdown.** Fallback requests get the same graceful shutdown timeout as RPCs; Go cancels their contexts when shutdown begins, and Erlang answers new ones with `503`. Nim gives them no time: it cancels their handlers, as it does those of calls, and answers `503` to those without a response yet. While a Go server waits for the requests of an HTTP/3 connection, it answers new requests on that connection with `503`, WebTransport `CONNECT` included. It also sends a `GOAWAY`, so that clients open a new connection instead, unless `EnableWebTransport` is set: webtransport-go cannot send one.

## Misdirected Requests

When a server's certificate covers several names served from the same IP address, browsers reuse its HTTP/2 and HTTP/3 connections for all of them (connection coalescing, RFC 9113 §9.1.1 and RFC 9114 §3.3). Behind a proxy that routes TLS and QUIC by SNI, a request for another name would then reach the wrong server. So every server answers `421 Misdirected Request` (RFC 9110 §15.5.20) to an HTTP request whose host (`:authority`, or `Host`) is another name than the SNI its client sent for the connection. Browsers retry such a request on a new connection, which the proxy routes by its SNI.

- **Coverage.** The check runs first, before admission, WebTransport `CONNECT`, WebSocket upgrades, the certificate hashes and the fallback, over HTTP/3, HTTP/2 and HTTP/1.1. Native QUIC and QMux over TLS carry no HTTP host and are not checked.
- **Matching.** The port, a trailing dot and case do not count.
- **What is always served.** A connection without SNI is never checked: clients send none when they connect to an IP address, as local development at `https://127.0.0.1:<port>` and the browser interop client do. A request for an IP address is always served too, since browsers coalesce connections between names only and a client that reaches the server by address and names it in TLS is not misdirected. An SNI that is an IP address, which RFC 6066 forbids but Erlang's `ssl` sends, counts as none.
- **Turning it off.** It is on by default. A server whose clients reach it through a proxy that terminates TLS and sends a server name of its own turns it off: `ServerOptions.DisableMisdirectedRequestCheck` (Go), `with_misdirected_request_check(false)` (Rust), `misdirected_request_check => false` (Erlang), and `misdirected_request_check: False` (Gleam).
- **Logs.** Go reports each `421` as a `misdirected_request` diagnostic, and Rust and Erlang log it at debug level, naming the host and the SNI.
