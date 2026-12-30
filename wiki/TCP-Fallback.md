# TCP Fallback

QUIC runs over UDP. Some networks block or throttle UDP, and some browsers have no WebTransport. TrevRPC therefore gives every client a TCP fallback. QUIC stays the primary transport, and the fallback costs nothing when QUIC works. Clients try it on their own, with one exception that asks for it: a Rust channel made with `connect_with_config`, rather than `Channel::builder`, has one only when its configuration has `with_tcp_fallback`.

## The Two Fallbacks

| Client                                                | Primary                   | Fallback                                  | Server side                                                    |
| ----------------------------------------------------- | ------------------------- | ----------------------------------------- | -------------------------------------------------------------- |
| Go, Rust, Erlang, Python, Kotlin, Swift, Node.js, Nim | Native QUIC (`trevrpc/1`) | QMux over TLS (ALPN `qmux-02.trevrpc-1`)  | TLS on the TCP listener, always served                         |
| Browser (JS)                                          | WebTransport (`h3`)       | QMux over WebSocket (`qmux-02.trevrpc-1`) | WebSocket upgrade on the HTTP path, needs WebTransport enabled |

The TrevRPC wire format is identical on every transport: the same frames, one RPC per bidirectional stream, the same FIN and reset semantics, and cancel code `1`. See [Protocol and Wire Format](Protocol-and-Wire-Format.md). Only the transport underneath changes, so services, call options, statuses, and limits behave the same.

## QMux

QMux carries QUIC's stream and flow-control frames over a reliable byte stream, so a TCP connection (or a WebSocket) gets the same multiplexed bidirectional streams as QUIC without a QUIC stack.

- **Native** uses [draft-ietf-quic-qmux-02](https://datatracker.ietf.org/doc/draft-ietf-quic-qmux/): records with a `Size` prefix over TLS.
- **WebSocket** uses [draft-lcurley-qmux-websocket-00](https://datatracker.ietf.org/doc/draft-lcurley-qmux-websocket/): one record per binary message, no `Size`, and text messages are forbidden.

One identifier names both: **`qmux-02.trevrpc-1`**. It is the TLS ALPN of QMux over TLS and the WebSocket subprotocol of QMux over WebSocket. The identifier and the codepoints are keyed on the draft version, so a future `-03` draft is one new identifier. Every implementation is in-tree (`trevrpc-go/qmux`, `trevrpc-js/qmux`, the Rust crate's `trevrpc-rust/src/qmux`, which Erlang and the Python, Kotlin and Swift clients share). The Go and JavaScript ones are also published on their own, as the Go module `trev.zip/llc/trevrpc/trevrpc-go/qmux` and the npm package [`@trevrpc/qmux`](https://www.npmjs.com/package/@trevrpc/qmux), with unidirectional streams and datagrams that TrevRPC itself leaves off. All of them are checked against the shared [`testdata/qmux-golden-vectors.txt`](https://trev.zip/llc/TrevRPC/src/branch/main/testdata/qmux-golden-vectors.txt) (Go, JavaScript, Erlang and Rust tests).

## Ports and ALPN Dispatch

A server has one UDP socket for QUIC and, for the fallbacks, **one TCP listener**. Connections on the TCP listener are dispatched on the TLS ALPN:

| ALPN                | Served as                                                                                                              | When                                                       |
| ------------------- | ---------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------- |
| `qmux-02.trevrpc-1` | Native TrevRPC over QMux over TLS                                                                                      | Always                                                     |
| `h2`                | The [HTTP fallback](HTTP-Fallback.md) over HTTP/2                                                                      | An HTTP fallback                                           |
| `http/1.1` or none  | WebSocket upgrade on the HTTP path, carrying QMux. The upgrade must offer subprotocol `qmux-02.trevrpc-1` (else `400`) | WebTransport enabled, or a fallback                        |
| `acme-tls/1`        | An ACME TLS-ALPN-01 challenge: closed after the handshake, which presented the challenge's certificate                 | Your TLS configuration lists it; always in Node.js and Nim |

With an [HTTP fallback](HTTP-Fallback.md), HTTP/1.1 also serves every request for another path. See [Certificates from ACME](Operations-Limits-and-Security.md#certificates-from-acme) for `acme-tls/1`.

- HTTP fallback responses carry `Alt-Svc: h3=":<udp port>"; ma=86400`, so browsers can move to HTTP/3. When clients reach the UDP socket on another port, such as through a reverse proxy, load balancer or NAT, set the advertised port (Go: `ListenOptions.AltSvcPort`; Rust: `TcpFallback::with_alt_svc_port`).
- Extended CONNECT (RFC 8441) is never advertised, so browsers open WebSocket sessions over HTTP/1.1.
- Requests to the HTTP path that are not WebSocket upgrades are [refused](HTTP-Fallback.md).
- **Go** binds TCP by default on the same host and the **same port number** as the UDP socket. With port `0` it retries until a port is free for both. Override with `ListenOptions.TCPAddr` or turn TCP off with `ListenOptions.DisableTCP`. `Listener.TCPAddr()` returns the TCP address (nil when disabled).
- **Rust** TCP is opt-in: bind a `tokio::net::TcpListener` and pass it to `Server::serve_with_tcp`. Its port may differ from the UDP port. See the [Rust Guide](Rust-Guide.md#tcp-fallback).
- **Erlang** binds TCP by default on the same port number as the UDP socket, or on any free port if that one is taken. Override with `tcp_port` or turn TCP off with `tcp => false`; `trevrpc_server:tcp_port/1` returns the port. It has no Alt-Svc port override yet. See the [Erlang Guide](Erlang-Guide.md#tcp-fallback).

## Racing and Memory

Go, Rust, Erlang, Python, Kotlin, Swift, Nim, and JavaScript channels use the same policy:

1. Start the primary transport (QUIC or WebTransport).
2. Start the fallback after the **fallback delay** (300 ms), or immediately if the primary fails or is missing (for example no `WebTransport` API).
3. The first transport to become ready wins and the loser is closed.
4. If the fallback won, later reconnects use it directly until the **reprobe interval** (5 minutes) has passed since the primary was lost, then race again.

| Runtime    | Fallback delay                       | Reprobe interval                       | Transport policy                                                                                            | Which transport won                                         |
| ---------- | ------------------------------------ | -------------------------------------- | ----------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------- |
| Go         | `DialOptions.FallbackDelay`          | `DialOptions.ReprobeInterval`          | `DialOptions.Transport`: `TransportAuto`, `TransportQUICOnly`, `TransportTCPOnly`                           | `Channel.Transport()`, `ChannelEvent.Transport`             |
| Rust       | `ChannelConfig::with_fallback_delay` | `ChannelConfig::with_reprobe_interval` | `with_transport_policy(TransportPolicy::{Auto, QuicOnly, TcpOnly})`; the fallback needs `with_tcp_fallback` | `Channel::transport()`, `ChannelEvent::Ready { transport }` |
| JavaScript | `fallbackDelayMs`                    | `reprobeIntervalMs`                    | `transports`; in Node.js, `tcpAddress` names the TCP listener                                               | `channel.transport`, `ChannelStateChange.transport`         |
| Erlang     | `fallback_delay`                     | `reprobe_interval`                     | `transport`: `auto`, `quic`, `tcp`                                                                          | `trevrpc_channel:transport/1`                               |
| Python     | `fallback_delay` (seconds)           | `reprobe_interval` (seconds)           | `transport`: `"auto"`, `"quic"`, `"tcp"`; `tcp_address` names the TCP listener                              | `channel.transport` (`"quic"` or `"qmux"`)                  |
| Swift      | `ChannelOptions.fallbackDelay`       | `ChannelOptions.reprobeInterval`       | `ChannelOptions.transport` (`.auto`, `.quic`, `.tcp`), and `tcpAddress` for another TCP listener            | `channel.transport` (`.quic` or `.qmux`)                    |
| Kotlin     | `RpcChannelOptions.fallbackDelay`    | `RpcChannelOptions.reprobeInterval`    | `RpcChannelOptions.transport`: `AUTO`, `QUIC`, `QMUX`; `tcpAddress` names the TCP listener                  | `channel.transport` (`QUIC` or `QMUX`)                      |
| Nim        | `ChannelOptions.fallbackDelay`       | `ChannelOptions.reprobeInterval`       | `ChannelOptions.transport`: `Auto`, `Quic`, `Qmux`; `tcpHost` and `tcpPort` name the TCP listener           | `channel.stats.transport` (`Quic` or `Qmux`)                |

A call never moves between transports: like any other generation change, it fails and is not replayed. Only the calls made before the server answered a connection that resumes a session with 0-RTT early data move to the transport that wins. See [Connection Lifecycle](Connection-Lifecycle.md#tls-resumption-and-0-rtt).

## Which Transport Is in Use

Clients and server handlers can both tell whether a call is on QUIC or a TCP fallback. Every runtime uses the same four names for a transport: `quic` (native QUIC), `qmux` (QMux over TLS), `webtransport`, and `websocket` (QMux over WebSocket). The TCP fallbacks are `qmux` and `websocket`.

| Runtime    | Client                                                      | Server: the call's transport                                                                                           |
| ---------- | ----------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------- |
| Go         | `Channel.Transport()`, `ChannelEvent.Transport`             | `HandlerContext.Transport`, which authorizers get too                                                                  |
| Rust       | `Channel::transport()`, `ChannelEvent::Ready { transport }` | `RequestContext::transport()`, `AuthorizationRequest::transport`                                                       |
| Erlang     | `trevrpc_channel:transport/1`                               | `trevrpc_call:transport/1`, and `transport` in the call info of authorizers and interceptors                           |
| Gleam      | `channel.transport`                                         | `handler.transport`, and `transport` in `server.CallInfo`                                                              |
| Elixir     | `:trevrpc_channel.transport/1`                              | `:trevrpc_call.transport/1`                                                                                            |
| Python     | `channel.transport`                                         |                                                                                                                        |
| Swift      | `channel.transport`                                         |                                                                                                                        |
| JavaScript | `channel.transport`, `ChannelStateChange.transport`         |                                                                                                                        |
| Kotlin     | `channel.transport` (`Transport.QUIC` or `Transport.QMUX`)  |                                                                                                                        |
| Nim        | `channel.stats.transport`                                   | `call.info.transport` (`call.raw.info.transport` in handlers that stream), and `request.info.transport` in authorizers |

A channel reports the transport of its current connection, which every call on it uses, since calls never move between connections. Go's `TransportKind.TCPFallback()` and Rust's `TransportKind::is_tcp_fallback()` tell a fallback apart directly.

## Limits Mapping

QMux sessions use the same server options as QUIC, so the limits in [Operations, Limits, and Security](Operations-Limits-and-Security.md) apply unchanged.

| Limit                      | QMux value                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| -------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Stream receive window      | Max frame size + 16                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| Connection receive window  | Computed as for QUIC                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| Max bidirectional streams  | Four times the per-connection stream limit, as for QUIC (see [Load Shedding](Operations-Limits-and-Security.md#load-shedding))                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| Unidirectional streams     | None                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| Idle timeout               | The connection idle timeout, with keep-alive pings                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| Unacknowledged data on TCP | As `TCP_USER_TIMEOUT` on Linux: on servers the connection idle timeout (Go: `ListenOptions.TCPUserTimeout`; Rust: `ServerOptions::with_tcp_user_timeout`; Erlang: `tcp_user_timeout`; Nim: `ServerOptions.tcpUserTimeout`), on clients 30 s (Go: `DialOptions.TCPUserTimeout`; Rust: `ChannelConfig::with_tcp_user_timeout`; Kotlin: `RpcChannelOptions.tcpUserTimeout`; Nim: `ChannelOptions.tcpUserTimeout`) or the channel's idle timeout (Erlang and Python: `tcp_user_timeout`; Swift: `ChannelOptions.tcpUserTimeout`; Node.js: `tcpUserTimeoutMs`). Rust, and what runs on it, also sets `TCP_RXT_CONNDROPTIME` on Darwin |
| Unsent data on TCP         | 16 KiB, as `TCP_NOTSENT_LOWAT` on both ends, on Linux and macOS (Rust, and what runs on it: also Android and iOS)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| Data queued for the socket | Erlang: what the socket drains in 2 ms, 16 to 256 KiB, in records of stream data no larger                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| Max record size            | 64 KiB                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| Datagrams                  | None: messages of droppable and unreliable directions travel as MESSAGE frames, reliably and in order                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| TLS handshake on TCP       | 10 seconds (Go: `ListenOptions.TLSHandshakeTimeout`)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |

The TCP listener shares the connection limit, the request limit, and graceful shutdown with the QUIC endpoint, so a server cannot be overcommitted by splitting clients across transports.

## Admission and Security

- **WebSocket sessions pass the same admission as WebTransport sessions.** In Go that is `WebTransportAdmission` (a nil callback rejects everything; `SameOriginAdmission` suits a server that serves its own web app); in Rust it is the WebTransport allowed origins and authorities, or the WebTransport admission callback; in Erlang it is `webtransport_admission`, in Node.js the `webTransport` option, and in Nim `allowedOrigins`. `AdmissionRequest.Method` is `GET` for a WebSocket upgrade. See [WebTransport](WebTransport.md#admission).
- The `Origin` check is the defence against cross-site WebSocket hijacking. Always configure it before serving browsers.
- **Certificates.** `serverCertificateHashes` applies to WebTransport only. The WebSocket fallback needs a certificate the browser already trusts. Native QMux over TLS verifies certificates like native QUIC (`DialOptions.TLSConfig`, a rustls `ClientConfig`, the Python channel's `ca`, `cadata` and `verify` options, Swift's `ChannelOptions.serverName` and `trustRoots`).
- Go reports `tls_handshake_failed`, `proxy_header_failed`, and the `session_*` [diagnostic phases](Operations-Limits-and-Security.md#metrics-and-diagnostics) for TCP connections.

## Operations

- **Open the TCP port** in firewalls and security groups alongside the UDP port. Go and Erlang use the same number for both unless you override it.
- **Load balancers must pass TLS through**, or terminate TLS and forward WebSocket or HTTP/2 to the listener. Terminating TLS in front of the server breaks QMux over TLS: the `qmux-02.trevrpc-1` ALPN has to reach TrevRPC. Browser WebSocket and HTTP/2 traffic can be terminated and forwarded if the load balancer supports WebSocket upgrades (HTTP/1.1) or HTTP/2 to the backend.
- **A pass-through load balancer can name the client with a PROXY protocol header.** List its networks as trusted proxies (Go: `ListenOptions.TrustedTCPProxies`; Rust: `TcpFallback::with_trusted_proxies`; Erlang: `trusted_tcp_proxies`); see [Client Addresses](Operations-Limits-and-Security.md#client-addresses).
- Balance QUIC and TCP independently: a client may use either, and a long-lived channel that fell back stays on TCP until it reconnects after the reprobe interval.
- Test the fallback by blocking UDP to the server (or pointing the QUIC address at a port that nothing answers, as the [interop suite](Local-Development.md#interop-tests) does) and checking `Channel.Transport()`.

## Limitations

- **Head-of-line blocking.** QMux runs over one TCP connection, so a lost packet stalls every RPC on that connection. QUIC streams are independent. Expect higher tail latency on lossy networks.
- **No upgrade on a live connection.** A channel that fell back to TCP returns to QUIC only when it reconnects after the reprobe interval; a healthy QMux connection is never migrated.
- **JavaScript backpressure.** The browser WebSocket API has no send-side flow control, so the client polls `bufferedAmount` against a 1 MiB limit.
- **No WebTransport features.** There are no datagrams and no unidirectional streams on QMux, so [droppable and unreliable directions](Protocol-and-Wire-Format.md#delivery) are delivered reliably and in order there.
- **Drafts may change.** Both QMux drafts are young and the identifier encodes the version, so a future draft will be a new identifier and may require upgrading clients and servers together.

See also [Current Limitations](Current-Limitations.md).
