# Operations, Limits, and Security

TrevRPC exposes explicit runtime knobs instead of hiding transport behavior. Production deployments should configure TLS, deadlines, concurrency limits, authorization, and metrics deliberately.

## TLS and Transport Negotiation

Every transport requires TLS. QUIC transports (native QUIC and WebTransport) use TLS 1.3, a QUIC requirement. The TCP fallbacks (QMux over TLS and QMux over WebSocket) run on a TLS listener and are negotiated by ALPN, so the TCP port needs the same certificate and trust setup. See [TCP Fallback](TCP-Fallback.md).

| Transport              | ALPN                | Who configures it                                                                                                                                                             |
| ---------------------- | ------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Native QUIC            | `trevrpc/1`         | Go `Dial`/`Listen` and Rust `ChannelConfig::quic_config`/`Server::quic_config` set it.                                                                                        |
| HTTP/3                 | `h3`                | Set by `Listen` / `Server::quic_config` when WebTransport or an HTTP fallback is on.                                                                                          |
| WebTransport           | `h3`                | Same as HTTP/3; the browser negotiates it.                                                                                                                                    |
| QMux over TLS (native) | `qmux-02.trevrpc-1` | Always served on the TCP listener. Go `Dial`/`Listen` set it; Rust uses `Server::tcp_tls_config` and `ChannelConfig::with_tcp_fallback`.                                      |
| HTTP/2                 | `h2`                | Served on the TCP listener when an HTTP fallback is set, which alone uses it.                                                                                                 |
| QMux over WebSocket    | `http/1.1`          | Served on the TCP listener when WebTransport is enabled or an HTTP fallback is set; the WebSocket subprotocol is `qmux-02.trevrpc-1`.                                         |
| ACME TLS-ALPN-01       | `acme-tls/1`        | Kept on the TCP listener when your server TLS configuration lists it, for an ACME client, and always in Node.js and Nim; never on QUIC. See [below](#certificates-from-acme). |

You supply the TLS material: `ListenOptions.TLSConfig` in Go, a `quinn::rustls::ServerConfig` in Rust (cloned for the TCP listener, which `Server::tcp_tls_config` finishes), `certfile` and `keyfile` (or `cert` and `key`) in Erlang, `tls` in Node.js, and `certificate` and `privateKey` in Nim. Go and Rust clients take `DialOptions.TLSConfig` and a `quinn::rustls::ClientConfig` respectively (reused by `with_tcp_fallback`), which is also where a client's own certificate goes ([mTLS](#client-certificates)); Erlang channels take `cacertfile` or `cacerts`, and use the OS trust store without them; and Nim channels take their own certificate in the `certificate` and `privateKey` of the `ChannelOptions`.

The TLS handshake on TCP is bounded to 10 seconds (Go: `ListenOptions.TLSHandshakeTimeout`).

Use real certificates and trust roots in production. Self-signed certificates and `serverCertificateHashes` (browsers, ECDSA, at most 14 days) are for development and tests. `serverCertificateHashes` applies to WebTransport only; the browser WebSocket fallback needs a certificate the browser trusts. Android clients use the device trust store.

### Client certificates

A server can ask its clients for a certificate, and accept only those that your authorities issued (mTLS):

| Server  | Authorities                                                                        | Let in clients without a certificate          |
| ------- | ---------------------------------------------------------------------------------- | --------------------------------------------- |
| Go      | `ClientCAs` of the `tls.Config`, with `ClientAuth: tls.RequireAndVerifyClientCert` | `ClientAuth: tls.VerifyClientCertIfGiven`     |
| Rust    | A rustls `WebPkiClientVerifier` in the `ServerConfig`                              | Its builder's `allow_unauthenticated()`       |
| Erlang  | `client_cacertfile`, or `client_cacerts` in DER                                    | `client_certificate_required => false`        |
| Gleam   | `client_certificates: Some(server.ClientCertificates(ca_file, required))`          | `required: False`                             |
| Node.js | `clientCertificates: { ca }`                                                       | `clientCertificates: { ca, required: false }` |
| Nim     | `clientCertificates: some(ClientCertificates(authorities: pem))`                   | `optional: true` of the `ClientCertificates`  |

- **It covers everything on the server's two ports,** as browsers and native clients share them: native calls over QUIC and TCP, browser sessions, and the requests of the [HTTP fallback](HTTP-Fallback.md). A browser without a certificate can then not even load a page from the server, and whether one presents a certificate for a WebTransport session is up to the browser. Serve browsers from another server if only native clients have certificates.
- **A client with a certificate of another authority, or an expired one,** is refused also where a certificate isn't required.
- **Refused clients** fail their calls with `Unavailable`, as for any connection that is lost. With TLS 1.3, the client's side of the handshake is done before the server has seen the certificate, so a channel can report that it is ready first.
- **It says that the client may connect, not what it may do.** [Authorize calls by certificate](#authorizing-by-certificate), or by their [metadata](#request-metadata-authorization), if clients differ in that.
- **Resumed sessions** began with a certificate that was verified, so no client gets around that by [resuming one](Connection-Lifecycle.md#tls-resumption-and-0-rtt), also with 0-RTT early data. Once the certificate or an intermediate one has expired, the servers don't resume the client's sessions any more, but do a full handshake: a client that has renewed its certificate connects, one that hasn't is refused, and no call runs from the early data of either. The Rust, Erlang, Node.js and Nim servers go by all the certificates that the client sent, so a client that also sends an expired one that isn't needed connects, but never resumes; Go goes by those that it verified the client with. A Rust server applies this in the configurations that `quic_config` and `tcp_tls_config` make, to a `session_storage` and a `ticketer` of your own too, with the clock of the `ServerConfig`; a configuration that you build without them gets no such check. A certificate that expires during a connection doesn't end it. None of this covers a certificate that was revoked since, for which see the next point.
- **Revoked certificates** aren't checked for in Erlang, Node.js and Nim.
  - **In Go,** check in the `VerifyConnection` of the `tls.Config`, which `crypto/tls` also calls for clients that resume a session, before any of their calls runs from early data. It doesn't call `VerifyPeerCertificate` for those.
  - **In Rust,** give the verifier revocation lists, and build the configuration with [`ServerTlsConfig`](Rust-Guide.md#revoked-certificates), which has the verifier asked about clients that resume a session too. One that it refuses gets a full handshake, which refuses it again, and none of its early data is accepted. With a plain `ServerConfig`, the verifier is asked in full handshakes only: a client whose certificate was revoked can go on resuming sessions until the certificate expires or the server no longer has them, such as after a restart.
  - **Open connections stay open,** in every server, when their client's certificate is revoked. An [authorizer](#authorizing-by-certificate) is asked about each call, so it can refuse the calls of such a client.
- **Mistakes fail the start** in Erlang, Node.js and Nim: authorities that are missing, empty or can't be read never let every client in. The authorities stay the same while the server runs, whatever becomes of its own certificate.
- **ACME challenges** need no client certificate with TLS 1.3, which certificate authorities use.

#### Authorizing by certificate

Authorizers, interceptors and handlers get the certificate chain that the client of a call presented and the server verified, so that a service whose clients have certificates needs no second credential to tell them apart:

| Server  | Authorizer                                  | Interceptor                             | Handler                              | [HTTP fallback](HTTP-Fallback.md)                |
| ------- | ------------------------------------------- | --------------------------------------- | ------------------------------------ | ------------------------------------------------ |
| Go      | `HandlerContext.ClientCertificates`         | The same                                | The same                             | `Request.TLS` of `net/http`                      |
| Rust    | `AuthorizationRequest::client_certificates` | `RequestContext::client_certificates()` | The same                             | `ClientCertificates` in the request's extensions |
| Erlang  | `client_certificates` in `call_info()`      | The same                                | `trevrpc_call:client_certificates/1` | `trevrpc_http_request:client_certificates/1`     |
| Gleam   | `CallInfo.client_certificates`              | The same                                | `handler.client_certificates`        | `http_request.client_certificates`               |
| Node.js | `context.clientCertificates`                | The same                                | The same                             | `clientCertificates` of the second argument      |
| Nim     | `request.clientCertificates`                | `call.clientCertificates`               | The same                             | `request.clientCertificates`                     |

- **The client's own certificate comes first,** then what it sent along with that, usually the intermediate certificates. Only the first says who the client is: a client may send any others, whether or not they lead to an authority. They are DER, but parsed in Go.
- **It is empty for a client without a certificate,** where the server lets those in, and on a server that asks for none.
- **It is the same over every transport,** for a client that resumed a TLS session, and for a call that runs from [0-RTT early data](Connection-Lifecycle.md#tls-resumption-and-0-rtt), whose session came with the certificate. An early call may be a replay by somebody else, though, as with any credential.
- **Only verified certificates are there.** In Go, `tls.RequestClientCert` and `tls.RequireAnyClientCert` let clients in whose certificate `crypto/tls` did not verify, and calls don't see it. A `tls.Config` that verifies them itself, in `VerifyPeerCertificate` or `VerifyConnection`, needs [`ListenOptions.TLSConfigVerifiesClients`](Go-Guide.md#client-certificates) for calls to see them. In Rust, it is what your `ClientCertVerifier` accepted.
- **Behind a proxy that terminates TLS, the certificate is the proxy's,** if it presents one to the server, and not the client's. Have the proxy verify the clients and pass on who they are, such as in metadata that it removes from what clients send, or pass TLS through to the server.
- **The calls of a connection share the certificates.** Only Node.js and Nim copy them: Node.js once for each call that reads them or is cancelled, and Nim whenever a call asks for them.

The guides have an authorizer for each server: [Go](Go-Guide.md#client-certificates), [Rust](Rust-Guide.md#client-certificates), [Erlang and Gleam](Erlang-Guide.md#client-certificates), [Node.js](JavaScript-Guide.md#client-certificates) and [Nim](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-nim#client-certificates).

### Certificates from ACME

The servers take their certificates from your TLS configuration, or the Erlang server from its [`certificate` resolver](Erlang-Guide.md#certificate-resolvers-and-acme), so an ACME client library (Go [`autocert`](https://pkg.go.dev/golang.org/x/crypto/acme/autocert), Rust [`rustls-acme`](https://crates.io/crates/rustls-acme), Erlang and Gleam [`autocert`](Erlang-Guide.md#autocert), Node.js [`acme-client`](JavaScript-Guide.md#certificates-from-acme)), or for Nim a program such as [dehydrated](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-nim#certificates-from-acme), can get them from Let's Encrypt or another ACME certificate authority and keep them renewed. The TrevRPC runtimes have no ACME client of their own; the Erlang one is a package of its own, in TrevRPC's repository, that any TLS server on the BEAM can use.

The libraries answer the **TLS-ALPN-01** challenge (RFC 8737) from their certificate resolver: the certificate authority opens a TLS connection that offers only the ALPN `acme-tls/1`, and the resolver presents a challenge certificate. In Node.js and Nim, the application hands the server that certificate with `setAcmeChallenge()`. The TCP listener keeps `acme-tls/1` when your TLS configuration lists it, as `autocert.Manager.TLSConfig()` and `rustls-acme`'s `AcmeState::challenge_rustls_config()` do, or the Erlang server's `acme_tls_alpn` is on, or always in Node.js and Nim, and closes the connection after the handshake. QUIC never offers it. See the [Go Guide](Go-Guide.md#certificates-from-acme), the [Rust Guide](Rust-Guide.md#certificates-from-acme), the [Erlang Guide](Erlang-Guide.md#autocert), the [JavaScript Guide](JavaScript-Guide.md#certificates-from-acme) and [`trevrpc-nim`](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-nim#certificates-from-acme) for the code.

TLS-ALPN-01 only works when:

- **The certificate authority reaches the TCP listener on port 443** of the name being validated. It always validates over TCP, so a QUIC-only server (Go `DisableTCP`, Rust without `serve_with_tcp`, Erlang `tcp => false`, Node.js `tcp: false`, or Nim `noTcp`) can't use it; use HTTP-01, which needs a plain-HTTP listener on port 80 outside TrevRPC, or DNS-01 instead.
- **Nothing terminates TLS in front of the listener.** A load balancer that passes TLS through, with or without a PROXY header, is fine.
- **Every replica can answer the challenge.** The certificate authority may reach any instance behind the name, so with several replicas the ACME client's state, including its pending challenges, must be shared, or one instance must get the certificate and distribute it.

No server caches the leaf certificate: each handshake asks the resolver, so renewed certificates are served at once. An Erlang server given `cert` or `certfile` reads its certificate once, when it starts; give it a `certificate` resolver to renew it. Node.js and Nim servers present the certificates of the last `setCertificate()`.

## Request Metadata Authorization

Authorization runs after metadata and protocol validation but before route lookup, so unauthenticated callers cannot probe which methods exist. Rejections return `Unauthenticated`. An authorizer runs again when a client replays a call the server refused for [optimistic stream compression](Protocol-and-Wire-Format.md#optimistic-stream-compression), so it must have no side effects. Put side effects such as [rate limits](#rate-limiting) in an interceptor ([Go](Go-Guide.md#server), [Rust](Rust-Guide.md#request-context-authorization-metrics), [Erlang](Erlang-Guide.md#authorization-and-interceptors), [Node.js](JavaScript-Guide.md#authorization), [Nim](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-nim#interceptors)), which runs once per handler invocation, after the refusal. The Erlang server refuses such a call before it authorizes it, so its authorizer sees only the replay.

```go
server.SetAuthorizer(trevrpc.BearerAuthorizer("expected-token"))
```

```rust
server.set_authorizer(trevrpc::server::MetadataValueAuthorizer::bearer("expected-token"));
```

```erlang
trevrpc_server:start_link(#{authorizer => trevrpc_authorizer:bearer(<<"expected-token">>), ...})
```

```ts
createServer({ authorizer: bearerAuthorizer("expected-token"), ...options });
```

```nim
server.addAuthorizer bearerAuthorizer("expected-token")
```

All of these check the `authorization` metadata value (`Bearer <token>`). Implement `trevrpc.Authorizer` (Go) or `trevrpc::server::Authorizer` (Rust), or write an Erlang `authorizer` fun, a Node.js `authorizer` function or a Nim async proc for `addAuthorizer`, for anything richer: `BearerToken` (Go), `bearer_token` (Rust), `trevrpc_bearer:token/1` (Erlang) and `bearerToken` (Node.js and Nim) parse a bearer token for the application to check, and `ChainAuthorizers` (Go), `AuthorizerChain` (Rust), `trevrpc_authorizer:chain/1` (Erlang) and `chainAuthorizers` (Node.js) run several authorizers in order, as Nim runs those that `addAuthorizer` adds. An authorizer that looks up a session to verify it can hand the user it found to the handler, so the call needs one lookup, not two: a Go `Authorizer` returns the context the call continues with, a Rust authorizer's `authorize_with_extensions` adds values to the call's request extensions, an Erlang authorizer returns `{ok, Context}`, which the handler reads with `trevrpc_call:context/1`, a Node.js one sets `context.values`, and a Nim one calls `setValue`, whose value the handler reads with `call.value(User)`. An authorizer that waits stops when its call ends, because the client cancelled it, its deadline passed, its connection was lost or the server shuts down: Go cancels its context, Rust drops its future, Erlang stops its process, Node.js aborts `context.signal` and Nim cancels its future. Clients attach the metadata per call. `trevrpc.BearerMetadata(token)` (Go), `trevrpc::bearer_metadata(token)` (Rust), `bearerMetadata(token)` (JavaScript) and `Metadata.bearer(token)` (Kotlin), and `trevrpc_bearer:metadata/1` (Erlang), `bearer.metadata` (Gleam) and `bearerMetadata(token)` (Nim) build it for a bearer token, and fail with `InvalidArgument` on the client for a token that is not an RFC 6750 `b64token`, which the servers' `BearerToken` and `bearer_token` would otherwise reject as `Unauthenticated`: a client bug that looks like an expired session.

```go
client.SayHello(ctx, request, trevrpc.WithMetadata("authorization", []byte("Bearer expected-token")))
```

```rust
CallOptions::new().with_metadata("authorization", b"Bearer expected-token".to_vec())
```

```js
await client.sayHello(request, { metadata: { authorization: "Bearer expected-token" } });
```

```kotlin
CallOptions(metadata = Metadata.of("authorization" to "Bearer expected-token".encodeToByteArray()))
```

```python
await client.say_hello(request, metadata={"authorization": "Bearer expected-token"})
```

Or once per channel, as [connection metadata](Protocol-and-Wire-Format.md#connection-metadata), which crosses each connection in its first calls instead of in every call (`DialOptions.ConnectionMetadata` in Go, `ChannelConfig::with_connection_metadata` in Rust, `connect(url, { connectionMetadata })` in JavaScript, `RpcChannelOptions.connectionMetadata` in Kotlin, the `connection_metadata` channel option and `Channel.set_connection_metadata()` in Python, the `connection_metadata` channel option and `trevrpc_channel:set_connection_metadata/2` in Erlang). Servers merge it into the call's metadata before validation, so authorizers see the token as if the call carried it. A server keeps a set only for the connection, QMux session or WebTransport session that offered it, never across connections. It holds at most 4 sets per connection, each within the metadata limits.

Browser sessions additionally have a transport-level gate: [WebTransport admission](WebTransport.md#go-server) (required in Go, origin-checked in Rust and Node.js), which also decides QMux over WebSocket sessions. The `Origin` check on WebSocket upgrades is the defence against cross-site WebSocket hijacking. The request's method (`AdmissionRequest.Method` in Go) tells the two apart: `CONNECT` for WebTransport and `GET` for WebSocket.

## Client Addresses

Handlers, authorizers, and admission callbacks see the client's address, for per-client limits such as on login attempts: `HandlerContext.RemoteAddr` and `AdmissionRequest.RemoteAddr` (`netip.AddrPort`) in Go, `RequestContext::remote_addr()`, `AuthorizationRequest::remote_addr`, and the admission requests' `remote_addr` in Rust, and the `peer` of the call info, the admission requests and the HTTP fallback's requests in Erlang, and the `remoteAddress` of the contexts and of `admit`'s request in Node.js.

- **QUIC** (native, HTTP/3, WebTransport) reports the UDP source address, unless it is a trusted UDP proxy (Go: `ListenOptions.TrustedUDPProxies`; Rust: `trevrpc::udp::QuicEndpoint::server`; Erlang: `trusted_udp_proxies`). Every datagram from a trusted UDP proxy must start with a PROXY protocol version 2 header, which the socket strips before QUIC reads the datagram; the client is looked up when the connection completes its handshake (Erlang: the first time a call asks for it), and again only when the connection's address changes (Erlang: never), so a header forged in the proxy's name later does not move a connection to another client; QUIC keeps talking to the proxy. A datagram without a valid header is dropped and reported (Go: a `proxy_header_failed` diagnostic; Rust: a `tracing` warning; Erlang: a `proxy_header_failed` warning), at most once every 10 seconds. A `LOCAL` header, or an address family other than UDP over IPv4 or IPv6, leaves the proxy's own address. Datagrams from anywhere else are never read for a header. UDP source addresses can be spoofed, so trust only networks that the internet cannot send packets from. The header takes 28 bytes (IPv4) or 52 bytes (IPv6) of every datagram, plus any extensions: a client packet that no longer fits the server's receive buffer (1452 bytes in Go, 1472 in Rust) or the path from the proxy is lost, so clients' path MTU discovery settles below it. The Erlang server's receive buffers are 64 KiB (`gen_udp`) or 8 KiB (`socket`), so only the path limits it.
- **TCP** (QMux over TLS, HTTP/2, WebSocket) reports the TCP peer address, unless the peer is a trusted TCP proxy (Go: `ListenOptions.TrustedTCPProxies`; Rust: `TcpFallback::with_trusted_proxies`; Erlang: `trusted_tcp_proxies`). A connection from a trusted proxy must start with a [PROXY protocol](https://www.haproxy.org/download/3.0/doc/proxy-protocol.txt) header, version 1 or 2, before the TLS handshake and within its timeout; the client the header names is reported, and a connection without a valid header is closed (Go: a `proxy_header_failed` diagnostic; Erlang: a `proxy_header_failed` warning). A version 2 `LOCAL` header (as health checks send), version 1 `UNKNOWN`, or an address family other than TCP over IPv4 or IPv6 leaves the proxy's own address. Connections from anywhere else are never read for a header, so clients cannot claim another address.
- **Spoofed addresses.** A single UDP datagram can claim any source address, but a QUIC connection cannot: its handshake only completes if the client receives the server's replies at that address, and until then the server sends at most three times what it received. Once a call runs, its QUIC address is as sound as a TCP peer's, except for the calls of `early_data` methods on a server that accepts [0-RTT early data](Connection-Lifecycle.md#tls-resumption-and-0-rtt): they run before the handshake completes, so a replay of a client's early data can run them from any source address, unless address validation made the client prove it first. Against a flood of handshakes from spoofed addresses, address validation makes clients prove their address with a Retry packet, at the cost of one round trip, before the server keeps any state for the connection (Go: `ServerOptions.AddressValidationRate`, or `ValidateAllAddresses` for every attempt; Rust: `ServerOptions::with_address_validation`; Erlang: `address_validation_rate`, or `validate_all_addresses` for every attempt). The rate is a token bucket over attempts from addresses not yet validated, with bursts of up to a second's worth; a client that kept an address validation token from an earlier connection skips it. It is off by default.
- **Rate-limiting keys.** Limit authenticated calls by identity (an API key or user from the authorizer or metadata). Do not key the limits of `early_data` methods on the address, which a replay of early data can spoof. Use the address for anonymous work such as login attempts, by network rather than by exact address: IPv4 clients often share an address behind NAT, and one IPv6 client can use a whole /64. The [rate-limit interceptor](#rate-limiting) does this by default.
- An IPv4 client has an IPv4 address on every transport, even on a dual-stack socket, and trusted networks are matched the same way.
- `X-Forwarded-For` and `Forwarded` are not read: TrevRPC terminates TLS itself, so a proxy that sets them would also have to terminate TLS, which breaks QMux over TLS (see [TCP Fallback](TCP-Fallback.md#operations)). Behind such a proxy, WebSocket calls report the proxy's address; the headers are still in `AdmissionRequest.Header` (Go) and the admission requests' `headers` (Rust) for callbacks that trust the proxy.

## Metadata Limits

| Limit        | Value     |
| ------------ | --------- |
| Entries      | 64        |
| Key length   | 128 bytes |
| Value length | 8 KiB     |
| Total size   | 64 KiB    |

Keys are lowercase ASCII letters, digits, `.`, `_`, or `-`; the `trevrpc-` prefix is reserved. Clients validate before sending and servers validate before route lookup. Servers validate a call's request metadata with its connection metadata merged in, so the limits apply to the merged map.

## Client Defaults

| Setting                             | Rust / Kotlin   | Go / JavaScript                                                     | Erlang                                 | Python                                                  |
| ----------------------------------- | --------------- | ------------------------------------------------------------------- | -------------------------------------- | ------------------------------------------------------- |
| Timeout                             | None            | None (`WithTimeout`; `timeoutMs`)                                   | None (`timeout`, `deadline`)           | None (`timeout`)                                        |
| Max frame size                      | 4 MiB           | 4 MiB (`DialOptions.MaxFrameSize`; `maxFrameSize`)                  | 4 MiB (`max_frame_size`)               | 4 MiB (`max_frame_size`, per channel or lower per call) |
| Max unary response body             | 4 MiB           | Frame limit                                                         | Frame limit                            | Frame limit                                             |
| Max response messages               | None (settable) | None (`WithMaxResponseMessages`; `maxResponseMessages`)             | None (`max_response_messages`)         | None (`max_response_messages`)                          |
| Max cumulative response stream body | None (settable) | None (`WithMaxResponseStreamBodySize`; `maxResponseStreamBodySize`) | None (`max_response_stream_body_size`) | None (`max_response_stream_body_size`)                  |
| Stream idle timeout                 | None (settable) | None (`WithStreamIdleTimeout`; `streamIdleTimeoutMs`)               | None (`stream_idle_timeout`)           | None (`stream_idle_timeout`)                            |
| Stream compression memory           | 96 MiB          | 96 MiB                                                              | 96 MiB (`stream_compression_memory`)   | 96 MiB (`stream_compression_memory`)                    |

No client limits how many messages a response stream carries, how much it carries in total, or how long it stays quiet, so long-lived streams work everywhere by default. All but the Nim client can set those limits per call: Rust (`CallOptions::with_max_response_messages`, `with_max_response_stream_body_size`, `with_stream_idle_timeout`), Go (`WithMaxResponseMessages`, `WithMaxResponseStreamBodySize`, `WithStreamIdleTimeout`), JavaScript in browsers and in Node.js (`maxResponseMessages`, `maxResponseStreamBodySize`, `streamIdleTimeoutMs`), Kotlin and Swift (`maxResponseMessages`, `maxResponseStreamBodySize`, `streamIdleTimeout`), and Erlang and Python (`max_response_messages`, `max_response_stream_body_size`, `stream_idle_timeout`). Go, JavaScript and Kotlin also take them as defaults of a client. Set them on calls to a server that you don't trust, and an idle timeout on a subscription whose server sends something regularly, to tell one that stopped from one with nothing to say. Set a deadline on production clients that make bounded calls; without one, a call can wait indefinitely if the connection stays open but progress stops.

The limits mean the same in every client:

- A limit of n messages lets n through, and the next one fails the call with `ResourceExhausted`. So does a message that takes the stream past its limit of bytes. Each message counts at its decompressed size, whether it comes on the call's stream, on a message stream or in a datagram; one that a datagram queue without room dropped does not count.
- A [message stream](Protocol-and-Wire-Format.md#message-streams) counts as soon as its frame's header arrives, before the application receives its message, and what it skips of unknown frames counts as bytes. One that goes past a limit fails the call at once, so the application may not get the messages that it has not received yet. On the call's stream and in datagrams, it gets every message before the one that went past the limit first.
- The idle timeout counts while the application waits: for the next message, the end or the status, or for the headers. It starts over with everything that arrives, so an application that takes its time between messages does not use it up. A callback for the headers or the trailing metadata is no wait. If the application gives up a wait, as Python's and Kotlin's can by cancelling it and Erlang's with the timeout of `recv/2`, the time until the next one does not count, and the next one gets what is left. A Rust client can't tell, so a receive whose future was dropped counts on until something arrives. The `status` promise of a JavaScript call does not say whether anyone waits for it, so it does not count: receive too. It fails the call with `Unavailable` (`response stream idle timeout`).
- A call that a limit ends is cancelled on the server. Rust cancels it once the application drops the response stream.
- They apply to every call but unary ones, which ignore them.

## Server Defaults

Go, Rust, and Erlang servers share the same defaults.

| Setting                               | Default    |
| ------------------------------------- | ---------- |
| Max frame size                        | 4 MiB      |
| Max concurrent connections            | 256        |
| Max concurrent streams per connection | 64         |
| Max concurrent requests               | 1024       |
| Graceful shutdown timeout             | 30 seconds |
| Initial request timeout               | 10 seconds |
| Max stream messages                   | None       |
| Max cumulative stream body            | None       |
| Stream idle timeout                   | None       |
| Connection idle timeout               | 30 seconds |
| HTTP path                             | `/trevrpc` |
| TLS handshake timeout (TCP)           | 10 seconds |
| Stream compression memory             | 384 MiB    |

Streams are not limited in message count, cumulative body, or idle time by default, so long-lived subscriptions and streams that stay quiet between messages work out of the box. Set those limits (`MaxStreamMessages`, `MaxStreamBodySize`, `StreamIdleTimeout` in Go; `with_max_stream_messages`, `with_max_stream_body_size`, `with_stream_idle_timeout` in Rust; `max_stream_messages`, `max_stream_body_size`, `stream_idle_timeout` in Erlang) when every stream of a server should be bounded. A stream idle timeout ends a call whose request or response side is quiet for longer, including a subscription waiting for its next event. The request side counts only while the handler waits for a request, so a handler may take longer than that over one. The response side of a client-streaming call doesn't count: its one response comes after the requests, however long they take. A Rust handler that gives up a wait, as `tokio::select!` does with the other branches, can't say so, nor can a Node.js one that abandons a `recv()`: that wait counts on until the next request arrives. The connection idle timeout (`ConnectionIdleTimeout`; `with_connection_idle_timeout`) closes a QUIC connection whose peer stopped answering, and keep-alives at half of it hold healthy connections open, so it does not affect quiet streams. QMux restarts it on every record sent, keep-alives included (draft-ietf-quic-qmux-02 §7.1), so a QMux peer that vanishes while its connection still takes writes would hold the connection until TCP gives up retransmitting. The Go, Rust, Erlang and Node.js servers and clients and the Python, Kotlin and Swift clients therefore also set `TCP_USER_TIMEOUT` on Linux, to the connection idle timeout on servers and to 30 seconds or the channel's idle timeout on clients, so the kernel drops a TCP connection whose data stays unacknowledged that long; the Rust, Node.js, Python and Swift clients set `TCP_RXT_CONNDROPTIME` on Darwin likewise (Go: `ListenOptions.TCPUserTimeout`, `DialOptions.TCPUserTimeout`; Rust: `ServerOptions::with_tcp_user_timeout`, `ChannelConfig::with_tcp_user_timeout`; Erlang and Python: `tcp_user_timeout`; Kotlin: `RpcChannelOptions.tcpUserTimeout`; Swift: `ChannelOptions.tcpUserTimeout`; Node.js clients: `tcpUserTimeoutMs`). Go also uses it for HTTP/2 pings and the HTTP idle timeout.

Go additionally bounds concurrent admission callbacks (`MaxConcurrentAdmissionCallbacks`, default 64) and enables browser sessions separately (`EnableWebTransport`: WebTransport and QMux over WebSocket). In the other servers, a session that waits for its admission counts against the concurrent connections. Tune limits for payload size, client count, streaming duration, and memory budget.

### Disabling limits

| Runtime                   | How                                                                                                                                                               |
| ------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Go                        | Server: stream limits are off unless positive; `Disable...` booleans turn the other timeouts off. A client's calls have no response limits without their options. |
| Rust                      | `None` disables optional limits and timeouts.                                                                                                                     |
| Kotlin, Swift, JavaScript | `null` (Swift: `nil`) disables the optional message-count, body, and idle limits of a client's calls.                                                             |
| Erlang                    | `infinity` disables the stream limits and timeouts, the connection idle timeout, and a client call's response limits.                                             |

Keep the connection-level limits (frame size, concurrency, connection idle timeout) on; they bound memory and dead peers. Per-stream limits are for servers whose streams all have a known size or cadence.

## Receive Memory

Budget memory as the product of frame size and stream concurrency. Every server derives conservative QUIC receive windows from these options (one frame per stream, scaled by streams per connection and capped at 16 MiB per connection, or at the cumulative body limit when that is smaller, but never below one frame) rather than exposing a "bigger buffers" switch. QMux and HTTP/2 use the same windows: a QMux stream window is the max frame size + 16 (the largest frame header), and the connection window is computed as for QUIC. Widen windows or concurrency only with a matching connection-level memory envelope, and test slow readers and overload.

Clients size their windows from their own max frame size: one frame per stream, and 64 frames per connection, capped at 16 MiB but never below one frame, over QUIC and QMux alike. WebTransport in browsers keeps its own windows. A connection window larger than a stream's keeps one response that fills its stream window, such as a large server stream the client reads slowly, from taking all of the connection's credit. Otherwise the server's other responses on that connection wait for credit.

The Go and Rust servers read up to 32 messages or 64 KiB, plus one message, ahead of a streaming response's network writes, and Rust buffers request bodies the same way.

[Datagram messages](Protocol-and-Wire-Format.md#datagram-messages) bypass flow control, so their memory is bounded separately. Each connection has the transport's datagram receive buffer (quic-go: 128 datagrams per connection and 32 per WebTransport session; Rust: 128 KiB per connection) and a holding area for datagrams that overtake their REQUEST (64 datagrams and 64 KiB, each kept at most 500 ms). Each call queues at most 128 datagram messages or 64 KiB (four times the stream read-ahead's message count, since datagram senders are not paced by flow control) and drops further ones until the handler or client catches up. They count toward the per-call message and cumulative body limits. On the sending side, Rust buffers 16 KiB of datagrams per connection, and a call that finds it full waits up to 100 ms before it drops all but its newest datagram ([details](Rust-Guide.md#message-delivery)).

[Compressed messages](Protocol-and-Wire-Format.md#compressed-messages) need no separate budget: the max frame size bounds both the compressed frame and the message it decompresses to, and decompressed messages count toward every limit above.

[Stream compression](Protocol-and-Wire-Format.md#stream-compression) holds zstd contexts for as long as a call lasts: about 585 KiB for a compressing context and 350 KiB for a decompressing one with the 64 KiB window runtimes use, so up to about 0.9 MiB per call when both directions compress, and about 1.2 MiB with [field compression](Compression.md#field-compression), which reserves up to 250 KiB for each direction it decodes. The defaults hold 64 such calls per client channel and 256 per server. Each server and each client channel has a budget for them (above), counted as follows:

- A receiver reserves its decompressing context when it enables a direction: a client when it offers `stream_compression` on a call whose responses stream, a server when it answers. The peer may start sending at any time after that, so the reservation covers the worst case.
- A sender reserves its compressing context when it creates it, from a direction's third message.
- When the budget is spent, a peer stops offering and answering, and new compressing contexts are not created; those calls fall back to per-message compression. Reservations end with the call.
- A client's budget also holds the requests an [optimistic](Protocol-and-Wire-Format.md#optimistic-stream-compression) call keeps until the server accepts, up to 1 MiB per call (a send without room waits for the server's answer); a server out of budget refuses optimistic calls, which clients replay without stream compression.
- A budget of zero disables stream compression for that server or channel; Go takes a negative value for that, since zero means the default.

| Budget input                          | Meaning                                                         |
| ------------------------------------- | --------------------------------------------------------------- |
| Max frame size                        | Minimum per-stream receive window for one complete frame        |
| Max concurrent streams per connection | Bound on simultaneously buffered request streams per connection |
| Max concurrent requests               | Bound on handlers retaining decoded request or response state   |
| Max cumulative stream body            | Optional per-RPC cap on streamed bytes                          |
| Stream idle timeout                   | Optional time bound for quiet streams                           |

## Load Shedding

- Too many connections are refused or closed.
- Too many streams per connection, or too many concurrent requests, return `Unavailable` (HTTP returns `503` before accepting an RPC). The server enforces the per-connection stream limit itself, so a peer may open more streams than it allows, and the over-limit RPC receives a status:
  - QUIC (including HTTP/3 and WebTransport) and QMux allow four times the configured value. A stream's credit comes back to the client about two round trips after it opened the stream: the call takes one, the server frees the stream once the client acknowledges its last data, and the MAX_STREAMS frame takes the rest. A client running as many one-round-trip calls as the configured value therefore needs more than twice it: with twice, Rust's server, whose QUIC stack also announces credit in batches, held some of 64 unary calls over a 20 ms round trip up to another 17 ms. The spare streams cost per-stream state only, since the connection receive window still bounds buffered data.
  - HTTP/2, which carries requests of the [HTTP fallback](HTTP-Fallback.md) only, frees a stream as soon as both ends finish it, so it allows the configured value plus one spare stream.
- Oversized frames and stream bodies return `ResourceExhausted`.
- With a stream idle timeout set, a stream quiet for longer fails with `Unavailable`; its request side counts only while the handler waits for a request.

## Rate Limiting

The Go, Rust, Erlang, Node.js and Nim servers ship a rate-limit interceptor, which limits calls with a token bucket per method and client (Go: the package `trev.zip/llc/trevrpc/trevrpc-go/ratelimit`, see the [Go Guide](Go-Guide.md#rate-limiting); Rust: `trevrpc::server::RateLimit`, see the [Rust Guide](Rust-Guide.md#rate-limiting); Erlang: `trevrpc_rate_limit`, and `trevrpc/rate_limit` in Gleam, see the [Erlang Guide](Erlang-Guide.md#rate-limiting); Node.js: `createRateLimit()` of `trevrpc/server`, see the [JavaScript Guide](JavaScript-Guide.md#rate-limiting); Nim: `newRateLimit`, see its [README](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-nim/README.md#rate-limiting)). A method's policy is a number of requests per window: the bucket holds that many tokens, which a client may spend at once, and refills at that rate. Methods without a policy are unlimited unless a default policy is set.

- **Why an interceptor.** It runs once per handler invocation, after authorization, route lookup and the negotiation of stream compression. An authorizer runs again for a call the client replays after the server refused its [optimistic stream compression](Protocol-and-Wire-Format.md#optimistic-stream-compression), and would charge that call two tokens.
- **Keys.** By default a client is its address from `RemoteAddr`, which is the real client behind a load balancer only once its [PROXY header is trusted](#client-addresses) (Go: `TrustedTCPProxies`, `TrustedUDPProxies`; Rust: `TcpFallback::with_trusted_proxies` and the trusted prefixes of `QuicEndpoint::server`; Erlang: `trusted_tcp_proxies` and `trusted_udp_proxies`; Node.js and Nim: `trustedTcpProxies` and `trustedUdpProxies`); without that every client behind it shares the load balancer's buckets. IPv4 addresses are keyed whole, IPv6 addresses by their first 64 bits (configurable), because one IPv6 client controls a whole /64 and could otherwise change address with every call and never reach the limit, filling the table and evicting honest clients' buckets as it went. Calls without a known address share one bucket per method. A custom key (a user or API key) replaces the address; see [rate-limiting keys](#client-addresses).
- **Memory.** The interceptor keeps at most 10,000 buckets (configurable). Go and Rust keep them in sharded tables and Node.js and Nim in one, replace the least recently used when full, and run no background task. In Nim, the handler threads of a server count together, while servers on different threads need a rate limit each, which count on their own. Erlang keeps them in an ETS table owned by the limiter's process, which, once the table is over the bound, drops the full buckets, then those closest to full. A client whose bucket was replaced starts with a full one, so a flood from many networks can reset an abusive client's limit: size the table for the clients you expect, and limit abusive networks at the edge too.
- **Rejections.** A call that finds its bucket empty fails with `ResourceExhausted` and a standard `google.rpc.RetryInfo` [status detail](Protocol-and-Wire-Format.md#status-message) with the time until a token is available, rounded up to a millisecond. Every client reads it, so applications can wait or say "try again in 40 s": Go `trevrpc.RetryDelay(err)`, Rust `error.retry_delay()` or `status.retry_delay()`, JavaScript `error.retryDelayMs`, Kotlin `exception.retryDelay`, Python `error.retry_delay`, Swift `error.retryDelay`, Erlang `trevrpc_status:retry_delay(Status)`, Gleam `status.retry_delay(status)`, Nim `status.retryDelay`. A client that retries should wait at least that long, and a client that retries every `ResourceExhausted` without it is still limited, but keeps the server busy rejecting it.

## Graceful Shutdown

- **Go:** cancel the context passed to `Listener.Serve`, or call `Close`. In-flight RPCs are cancelled and handlers get up to `GracefulShutdownTimeout` to return. A call cut off this way is reported to metrics and interceptors as `Unavailable` (the client sees its stream reset), and a response write blocked on a client that stopped reading is interrupted. The TCP listener shuts down together with the QUIC endpoint.
- **Rust:** `Server::serve_with_shutdown(endpoint, future)` (or `serve_with_tcp` when a TCP listener is configured) stops accepting when the future completes and cancels in-flight RPCs: handler futures are dropped, their streams are reset, and their finish functions and metrics see `Unavailable`. It waits up to `graceful_shutdown_timeout` for the call tasks to end before closing the connections.
- **Erlang:** `trevrpc_server:stop/1` stops taking connections and calls, cancels the calls in flight, gives their handlers' processes up to `graceful_shutdown_timeout` to exit, then closes every connection; HTTP/2 clients get a `GOAWAY` and WebTransport sessions a `WT_DRAIN_SESSION` first.
- **Node.js:** `server.close()` stops accepting calls, cancels those in flight, whose `context.signal` aborts, and resolves once their handlers are done or `shutdownTimeoutMs` passed. A handler cannot be killed: one that ignores its signal goes on after that, and `onError` is told how many do.
- **Go and Rust:** waits before an RPC starts have nothing to drain, so shutdown ends them at once instead of letting them run to their timeouts. That covers the TLS, QUIC and QMux handshakes, the HTTP/2 preface, the first HTTP/1.1 request, and a stream's REQUEST frame. A stream whose REQUEST frame has not fully arrived fails with `Unavailable`: no handler has run, so the client may retry the call elsewhere.
- **Clients:** close the channel; see [Connection Lifecycle](Connection-Lifecycle.md#shutdown).

## Metrics and Diagnostics

Go (`SetMetrics`) and Rust (`set_metrics`) servers report RPC start and finish events, Erlang servers started with `telemetry => true` emit them as `telemetry` events ([Erlang Guide](Erlang-Guide.md#metrics-and-diagnostics)), Node.js servers hand them to the `metrics` option ([JavaScript Guide](JavaScript-Guide.md#metrics-and-opentelemetry)), and Nim servers pass them to `onCallStarted` and `onCallFinished` ([README](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-nim#metrics)), with the service, method, request and response body lengths, final status code, elapsed time, and the [transport](TCP-Fallback.md#which-transport-is-in-use) the call arrived over, so metrics can tell calls on QUIC from those on a TCP fallback. Callbacks run inline on RPC tasks, or on the event loop in Node.js and Nim, and must not block. A Node.js or Nim server whose event loop falls behind leaves out both events of the calls that start while 16,384 wait, and counts these calls in `unreported`. Events also report whether the method is registered: calls the authorizer rejects arrive before route lookup, with whatever method name the client sent, so labelling metrics with unregistered names would let clients create unbounded series. The Go module `oteltrevrpc`, the Rust crate `trevrpc-opentelemetry`, the Hex package `trevrpc_opentelemetry` and the npm package `@trevrpc/opentelemetry` record OpenTelemetry metrics and server spans from these hooks; see the [Go Guide](Go-Guide.md#opentelemetry), the [Rust Guide](Rust-Guide.md#observability), the [Erlang Guide](Erlang-Guide.md#opentelemetry) and the [JavaScript Guide](JavaScript-Guide.md#metrics-and-opentelemetry). Nim has no OpenTelemetry SDK: its [README](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-nim#metrics) shows how to count the calls for Prometheus.

The finish event carries the error the call ended with: `RPCFinished.Err` (Go) and `RpcFinished::error` (Rust), before the server redacts it for the caller, for a logging or tracing interceptor to record. It stays on the server and is never sent. Go's `oteltrevrpc` and Rust's `trevrpc-opentelemetry` record it on the server span when the call failed with a server error. Erlang's finish functions get the status the call ended with, whose message an `internal` status keeps, and `trevrpc_opentelemetry` records that message the same way. In Node.js, `callFinished` gets the code and that message, the finish functions of interceptors get the error itself, with what the handler threw as its `cause`, and `@trevrpc/opentelemetry` records what was thrown.

Go also offers `SetDiagnostics` for local failures (handler and admission panics, browser session events `session_connect`, `session_admission`, `session_upgrade`, `session_upgrade_success`, and `session_closed`, `tls_handshake_failed` on TCP, `misdirected_request` for an HTTP request answered `421` ([Misdirected Requests](HTTP-Fallback.md#misdirected-requests)), incomplete shutdown); `LogDiagnostics` logs them to `log/slog` at a recommended level per phase. A `tls_handshake_failed` message says how long after accept the handshake ended and, on Linux, how far the TCP connection got: the bytes it received and how long ago the last arrived, and the bytes it sent and the client acknowledged. That tells a connection that waited to be accepted (a ClientHello that arrived long before a handshake that ended at once) from a client that stalled mid-handshake (a server flight it acknowledged but never answered). A diagnostic about a call carries its context (`ServerDiagnostic.Context`), which `LogDiagnostics` logs with, so handlers that read trace IDs from the context tie the record to the call; the context may already be done. Rust emits `tracing` events for server warnings and lifecycle information; configure a `tracing` subscriber to see them. Erlang servers log these events with `logger`, and Node.js servers on the `console` or as [`setRuntimeLog()`](JavaScript-Guide.md#what-the-runtime-logs) says, from warnings up by default. At `DEBUG`, the `trevrpc::connections` target logs each connection opening, what it negotiated, and its close, plus the start and end of a shutdown's drain, and other targets log each QUIC or TLS handshake that failed. A connection that holds up a shutdown shows as one that never closed. Neither includes request bodies or metadata values.

## Non-Cooperative Work

Deadlines, cancellation, shutdown, and stream resets are enforced at runtime boundaries. They cannot stop CPU-bound handler code that never yields.

- Keep handlers and streams cancellation-aware (Go: watch the context; Rust: `RequestContext::cancelled`).
- Treat the shutdown timeout as a hard service-level bound, not proof that every task was joined.
- Test deadline and cancellation racing remote terminal statuses for every streaming shape you use.

## Error Mapping

| Status              | Typical cause                                                                        |
| ------------------- | ------------------------------------------------------------------------------------ |
| `InvalidArgument`   | Bad metadata, malformed method path or request body, wrong streaming kind            |
| `DeadlineExceeded`  | Client or server deadline expired                                                    |
| `ResourceExhausted` | Frame, message count, or stream body limit exceeded; rate limit (with a retry delay) |
| `Unauthenticated`   | Authorizer rejected the request                                                      |
| `Unimplemented`     | Unknown service or method                                                            |
| `Internal`          | Protocol violation, unexpected decode failure, handler bug                           |
| `Unavailable`       | Concurrency limit, idle timeout, connection loss, channel reconnecting               |

`Internal` messages never reach clients. The servers answer every call that ends with an `Internal` status, and (Go) every error that is not a status of another code, or (Erlang) whose handler crashed, with `Internal` and the message `internal server error`, and keep the original for the server's logs, so a handler's own message does not leak implementation details. A handler that writes `Internal("could not load user")` loses its cause: return the wrapped error instead (Go `fmt.Errorf("load user: %w", err)`; Rust a status whose message carries the cause), and log it through `RPCFinished.Err` / `RpcFinished::error` in an interceptor. Statuses of other codes, and their messages, are sent as they are, so do not put secrets in them.

## Deployment Checklist

- TLS certificates and trust roots configured, from ACME or otherwise ([Certificates from ACME](#certificates-from-acme)); HTTP and WebTransport enabled only where needed.
- WebTransport admission set to your real origins; it also guards the WebSocket fallback.
- The TCP port open in firewalls next to the UDP port, and load balancers passing TLS through to the listener (see [TCP Fallback](TCP-Fallback.md#operations)). A proxy that terminates TLS and sends a server name of its own needs the [misdirected request check](HTTP-Fallback.md#misdirected-requests) turned off.
- Client deadlines set.
- Server concurrency and stream limits sized for your memory budget.
- Authorization configured before exposing public endpoints, and [rate limits](#rate-limiting) on the methods anonymous callers can reach.
- Non-blocking metrics installed.
- Graceful shutdown tested with active unary and streaming calls.
- Oversized payload, invalid metadata, unauthenticated, and deadline paths exercised.
