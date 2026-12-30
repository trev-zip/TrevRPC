# Connection Lifecycle

Every client runtime exposes a long-lived channel: create one, share it between generated clients, and close it on shutdown.

| Runtime    | Channel                                                                  | Transport                                                                                                | Readiness                            |
| ---------- | ------------------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------- | ------------------------------------ |
| Go         | `trevrpc.Dial(ctx, addr, options)` returning `*trevrpc.Channel`          | Native QUIC, falling back to QMux over TLS                                                               | `WaitUntilReady(ctx)`                |
| Rust       | `trevrpc::client::Channel::builder(url)?.connect()`                      | Native QUIC, falling back to QMux over TLS                                                               | `wait_until_ready()`                 |
| JavaScript | `connect(url, options)` or `createChannel(url, options)`                 | WebTransport, falling back to QMux over WebSocket; in Node.js native QUIC, falling back to QMux over TLS | `waitUntilReady()`                   |
| Kotlin     | `RpcChannel(url, options)`, connecting at the first call or `connect()`  | Native QUIC, falling back to QMux over TLS                                                               | None                                 |
| Erlang     | `trevrpc_channel:connect(Options, Timeout)`                              | Native QUIC, falling back to QMux over TLS                                                               | `wait_until_ready/2`                 |
| Python     | `trevrpc.Channel(address, ...)` or `await trevrpc.connect(address, ...)` | Native QUIC, falling back to QMux over TLS                                                               | `await channel.connect()`            |
| Swift      | `try Channel(address:options:)`                                          | Native QUIC, falling back to QMux over TLS                                                               | `try await channel.connect()`        |
| Nim        | `await client.connect(url, options)`, of a `newClient()`                 | Native QUIC, falling back to QMux over TLS                                                               | `await channel.waitUntilConnected()` |

Go, Rust, Erlang, Python, Kotlin, Swift, Nim, and JavaScript channels reconnect on their own. The Python, Kotlin and Swift channels connect at their first call, or at `connect()`. Go, Rust, Erlang, Nim, and JavaScript `connect`/`Dial` wait for the first ready connection; bound that wait with the runtime's normal context, timeout, or abort mechanism. JavaScript `createChannel` instead returns the channel at once and connects in the background: calls started before the first connection is ready wait for that attempt, within their own deadline, and fail with its error if it fails. Its `connectTimeoutMs`, 10 seconds by default, bounds every attempt of either, also those of a reconnect. Erlang's `trevrpc_channel:start_link/1` also returns at once, but its calls fail with `Unavailable` until the first connection is ready, so call `wait_until_ready/2` first.

## Call Contract

For a reconnecting channel, each ready connection is a **generation**. A new RPC snapshots exactly one ready generation when it starts.

- The RPC stays on that generation for its whole lifetime.
- If the generation dies, every in-flight RPC on it fails through the normal transport error path.
- TrevRPC never retries, resumes, or moves a call to a later generation. The one replay is transparent and stays on the generation: a client replays an optimistic stream-compression call that the server refused before running any application code (see [Optimistic Stream Compression](Protocol-and-Wire-Format.md#optimistic-stream-compression)).
- The channel reconnects in the background for future calls.
- A call made while the channel is reconnecting fails immediately with `Unavailable`. Wait for readiness first when waiting is intended. The one exception is an Erlang channel with [0-RTT early data](#tls-resumption-and-0-rtt) that holds a session ticket: while it dials a connection that resumes the session, it holds every call made meanwhile, those that may go early until the connection can take them, the others until its handshake completes. A held call fails with `deadline_exceeded` at its deadline, or with `unavailable` if the reconnect ends without a connection, which with no deadline only the connect timeouts of its attempts bound. The Go and Rust channels fail such calls at once, as at any other point of a reconnect. A call on a Python, Kotlin, Swift or Nim channel has the channel dial at once, waits for that dial, and fails with its error; Rust's `Channel::connected()` does the same for a caller that awaits it before a call.
- A remote `Unavailable` status never triggers a reconnect or replay.
- Closing a channel is terminal and stops reconnection.

Applications own RPC retry policy. This keeps idempotency and duplicate-side-effect decisions above the connection layer.

A generation uses exactly one transport. A call never moves between QUIC and a TCP fallback; if the connection dies, in-flight calls fail like any other generation loss. The one exception is a call made on a connection that resumes a session with [0-RTT early data](#tls-resumption-and-0-rtt) before the server has answered.

Go's `Dial` and Rust's `Channel::builder` resolve the host name again for every reconnect, so each generation may go to a different address. Go dials the first address the name resolves to; Rust tries every one of them ([Connecting](Rust-Guide.md#connecting)). Rust's `Channel::connect_with_config` always dials the one address it was given.

A generation over QUIC of a channel on the Rust runtime, which are all but Go's and the browser's, may spread its calls over several connections ([Rust](Rust-Guide.md#several-quic-connections), [Erlang](Erlang-Guide.md#several-quic-connections), [Node.js](JavaScript-Guide.md#nodejs), [Swift](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-swift/README.md#channel-options), Nim with `minQuicConnections` and `maxQuicConnections` of `ChannelOptions`). The generation lives as long as its first connection. The connections it added take no new calls once it ends, and close after their last call, which can still finish normally. A connection the channel added that fails on its own fails only its own calls, and does not end the generation.

## Reconnect Backoff

Every runtime uses the same defaults, reset after a generation becomes ready:

- Initial delay 100 ms, doubling each attempt.
- 20 percent jitter.
- Maximum delay 30 seconds.

Rust lets you replace the policy with `ChannelConfig::with_reconnect_backoff`; the other runtimes do not expose it.

## Observing State

| Runtime    | Mechanism                                                                                               |
| ---------- | ------------------------------------------------------------------------------------------------------- |
| Go         | `Channel.State()`, `Generation()`, `Snapshot()`, and `DialOptions.OnEvent` (bounded asynchronous queue) |
| Rust       | `Channel::state()`, `subscribe_state()` (latest state), and `subscribe_events()` (lifecycle events)     |
| JavaScript | `channel.state` and the `onStateChange` connect option                                                  |
| Erlang     | `trevrpc_channel:generation/1`, `transport/1`, and `subscribe/1` (a message per state change)           |
| Nim        | `channel.state`, and `await channel.nextState(state)`, which returns the next one that is different     |

Keep event callbacks non-blocking. Bounded queues may drop detail for a slow observer, but the latest state stays authoritative.

## Connection Stats

Server handlers can read what the transport knows about the connection a call runs on, and clients about their channel's current connection, to pick a bit rate or message rate, show connection quality, or log why a peer is slow. Each end reports its own side: its round-trip time estimates, its congestion window, and what it sent and lost. Each read is a snapshot taken when it is made. In Go, Rust, Python, Kotlin, Swift and Nim, and over TCP in Erlang, it is cheap enough to take for every message: a few counters, or one `getsockopt` over TCP. An Erlang read over QUIC is two synchronous calls into the process that handles the connection's packets, with no timeout, so Erlang and Gleam handlers and channels should sample QUIC stats on a timer instead. An Erlang channel makes those calls from the calling process, so the channel itself never waits on them.

| Runtime    | Accessor                                                                                                                                                                                                                                                           |
| ---------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Go         | `HandlerContext.ConnectionStats()` and `Channel.ConnectionStats()`, whose fields are methods returning `(value, ok)`                                                                                                                                               |
| Rust       | `RequestContext::connection_stats()` and `Channel::connection_stats()`, returning `ConnectionStats` with an `Option` per field                                                                                                                                     |
| Erlang     | `trevrpc_call:connection_stats/1` and `trevrpc_channel:connection_stats/1`, returning a map without the unknown fields; Gleam `handler.connection_stats` and `channel.connection_stats`, returning a `connection_stats.ConnectionStats` with an `Option` per field |
| Python     | `Channel.connection_stats()`, returning `ConnectionStats` with an optional value per field                                                                                                                                                                         |
| Swift      | `channel.connectionStats()`, returning a `ConnectionStats` whose fields are camelCase and optional                                                                                                                                                                 |
| Nim        | `channel.stats`, and `call.stats` in handlers (`call.raw.stats` in those that stream), returning a `ConnectionStats` whose fields are camelCase `Option`s                                                                                                          |
| JavaScript | `await channel.connectionStats()`, resolving with a `ConnectionStats` whose fields are camelCase and absent when unknown                                                                                                                                           |
| Kotlin     | `RpcChannel.connectionStats()`, returning `ConnectionStats` with a nullable value per field                                                                                                                                                                        |

A channel that is not ready reports an empty snapshot, whose transport is `""` in Go and `None` in Rust; an Erlang channel returns `none` and a Gleam one `None` while it connects and once closed. A Rust, Erlang, Node.js, Python, Kotlin, Swift or Nim channel over QUIC reads the generation's own connection, the first of its pool; with Rust's `with_max_quic_connections` above 1, `quic_connections()` gives the others, whose `quinn::Connection::stats()` tell about each. Rust's `QuicTransport` and `QmuxTransport` have `connection_stats()` too. A Python channel returns `None` without a connection, a Kotlin channel null, a Swift channel `nil`, a Nim channel an empty snapshot whose transport is none, though it raises an `RpcError` once closed, and a JavaScript channel's promise resolves with `undefined` while it is not ready. Durations are `time.Duration` in Go, `Duration` in Rust, Kotlin, Swift and Nim, float seconds in Python, milliseconds in JavaScript, and integer microseconds in Erlang and Gleam.

Every runtime has the same fields, and each one may be unknown:

| Field             | Go                   | Rust, Python        | Erlang, Gleam       | Meaning                                                                                                                                 |
| ----------------- | -------------------- | ------------------- | ------------------- | --------------------------------------------------------------------------------------------------------------------------------------- |
| transport         | `Transport()`        | `transport`         | `transport`         | The transport of the connection, as the handler's or channel's transport; always known on a call that arrived over a connection         |
| smoothed RTT      | `SmoothedRTT()`      | `smoothed_rtt`      | `smoothed_rtt`      | The smoothed round-trip time ([RFC 9002, Section 5.3](https://www.rfc-editor.org/rfc/rfc9002#section-5.3)), or TCP's srtt               |
| min RTT           | `MinRTT()`           | `min_rtt`           | `min_rtt`           | The smallest round-trip time seen on the connection's path                                                                              |
| latest RTT        | `LatestRTT()`        | `latest_rtt`        | `latest_rtt`        | The most recent round-trip time sample                                                                                                  |
| RTT variation     | `RTTVariation()`     | `rtt_variation`     | `rtt_variation`     | The variation of the round-trip time samples (rttvar)                                                                                   |
| congestion window | `CongestionWindow()` | `congestion_window` | `congestion_window` | How many bytes this end may have in flight toward the peer                                                                              |
| bytes sent        | `BytesSent()`        | `bytes_sent`        | `bytes_sent`        | The bytes this end sent on the connection, retransmissions included: QUIC packet bytes without UDP and IP headers, or TCP payload bytes |
| packets sent      | `PacketsSent()`      | `packets_sent`      | `packets_sent`      | The QUIC packets or TCP segments this end sent, lost ones included                                                                      |
| bytes lost        | `BytesLost()`        | `bytes_lost`        | `bytes_lost`        | The bytes sent that were declared lost; on TCP, the bytes retransmitted, spurious retransmissions included                              |
| packets lost      | `PacketsLost()`      | `packets_lost`      | `packets_lost`      | The packets sent that were declared lost; on TCP, the segments retransmitted, spurious retransmissions included                         |

What a call or channel reports depends on its transport:

- **Native QUIC and WebTransport** read the numbers of their QUIC connection, which the calls on it share. quic-go has every field; it can take a loss back when a packet declared lost arrives after all, so its loss counts can go down. quinn, which every runtime built on trevrpc-rust uses (Rust, Erlang, Python, Kotlin, Swift, Node.js and Nim), has every field too, and its loss counts only go up while the connection stays on one [path](#backup-paths). Browsers report what `WebTransport.getStats()` has: Chromium has the smoothed and minimum RTT, the RTT variation and the sent and lost counts, but no latest RTT or congestion window, and its bytes sent are payload bytes without retransmissions. QMux over WebSocket in a browser reports only the transport.
- **The [TCP fallbacks](TCP-Fallback.md)** (QMux over TLS and QMux over WebSocket) read the kernel's `TCP_INFO` on Linux, which has every field but the latest RTT. The Rust runtime, and those that run on it, read `TCP_CONNECTION_INFO` on Apple platforms, which has every field but the minimum RTT, in whole milliseconds. Elsewhere they report only the transport, as does a TCP call that outlives its connection.

Behind a [trusted proxy](Operations-Limits-and-Security.md#client-addresses), the stats describe the connection between the proxy and the server, not the client's own path.

## Message Arrival Timing

A client that adapts what its server sends to how fast the network delivers it, such as a video receiver telling the sender which bit rate to use, needs to know how each response message arrived. A call started with the message timing option records it, and a timed receive returns, with each streamed response message, when its first and last bytes arrived and how many bytes it took. Recording reads the clock once per read of the call's stream that returns bytes (about 23 ns each in Go), so calls that do not use the times leave it off, and their timed receives return no timing. The option has no effect on unary and client-streaming calls, which have no timed receive:

| Runtime    | Option, and timed receive                                                                                                                                                                                                                              |
| ---------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Go         | `WithMessageTiming()`; `RecvTimed()` on `ServerStreamingCall` and `BidirectionalStreamingCall`, returning the message, a `MessageTiming` and the error, as `Recv` returns the message and the error; the zero `MessageTiming` without the option       |
| Rust       | `CallOptions::with_message_timing()` or `Call::message_timing()`; `recv_timed()` and `timed()` on `ResponseStream`, and `BidirectionalCall::recv_timed()`, returning each message with an `Option<MessageTiming>`                                      |
| Erlang     | `message_timing => true`; `trevrpc_client:recv_timed/1,2`, returning `{ok, Response, Timing}` with a map or `none`; Gleam `message_timing: True` in `client.Options`, and `client.recv_timed` and `recv_timed_within`, with an `Option(MessageTiming)` |
| Python     | `message_timing=True`; `recv_timed()` and the `timed()` iterator on the response stream, returning each message with a `MessageTiming` or `None`                                                                                                       |
| JavaScript | `messageTiming: true`; `recvTimed()`, resolving with `{ message, timing }`, `timing` a `MessageTiming` or `undefined`                                                                                                                                  |
| Kotlin     | `CallOptions(messageTiming = true)`; `receiveTimed()` on the call objects of `openServerStreaming` and `openBidirectionalStreaming`, returning a `TimedMessage` whose `timing` is null without the option                                              |
| Swift      | `CallOptions(messageTiming: true)`; `receiveTimed()` and the `timed()` sequence on `ServerStreamingCall` and `BidiStreamingCall`, returning each message with a `MessageTiming` or `nil`                                                               |
| Nim        | `CallOptions(messageTiming: true)`; `receiveTimed()` on `call.raw` of a streaming call, returning a `TimedMessage` with the encoded message, whose `firstByteAt` and `lastByteAt` are `Option`s                                                        |

Every runtime has the same fields:

| Field         | Go            | Rust, Erlang, Gleam, Python | JavaScript, Kotlin, Swift, Nim | Meaning                                                                                                                                                                            |
| ------------- | ------------- | --------------------------- | ------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| first byte at | `FirstByteAt` | `first_byte_at`             | `firstByteAt`                  | When the read that brought the first byte of the message's frame returned                                                                                                          |
| last byte at  | `LastByteAt`  | `last_byte_at`              | `lastByteAt`                   | When the read that brought the last byte of the message's frame returned                                                                                                           |
| wire size     | `WireSize`    | `wire_size`                 | `wireSize`                     | The size of the message's frame as it arrived, header included, and compressed if the message was; the prefix of a message stream and the flow ID of a datagram are not part of it |
| later bytes   | `LaterBytes`  | `later_bytes`               | `laterBytes`                   | How many of those bytes arrived after the read that brought the first one                                                                                                          |

The times are monotonic, so only their differences mean anything: Go's are `time.Time` values with a monotonic reading, Rust's `std::time::Instant`s from tokio's clock, Erlang's and Gleam's integer microseconds of `erlang:monotonic_time(microsecond)`, Python's float seconds of the event loop's clock, JavaScript's milliseconds of `performance.now()`, Kotlin's `System.nanoTime()` nanoseconds, Swift's `ContinuousClock.Instant`s, and Nim's `Duration`s since the call started. They are taken when the runtime reads the bytes from its transport, which may have held them for a while. To estimate how fast the network delivers, divide the later bytes by the time from the first byte to the last: the bytes of the first read may have waited in a buffer, so they say nothing about how long they took to arrive, and a message that came in one read has no later bytes and gives no estimate. A message that arrived in a [datagram](Protocol-and-Wire-Format.md#datagram-messages) arrived at once: its two times are equal and it has no later bytes.

How closely the times follow the network depends on where the message travels:

- **[Message streams](Protocol-and-Wire-Format.md#message-streams)**, which carry droppable messages and the unreliable ones that do not fit a datagram, are read as they arrive, up to 16 per call at a time, whether or not the caller is receiving.
- **The call's stream** is stamped where its bytes enter the runtime, which differs:
  - Go, Rust and JavaScript in a browser read it when the caller receives, unless the call reads its response ahead: Go does while the call streams its request and on calls with a datagram flow, Rust on client-streaming and bidirectional calls, and JavaScript while the call streams its request or has a flow. A caller that falls behind finds the bytes already buffered and reads them in quick succession, which delays both times and squeezes them together, so the estimate comes out too high. Receive promptly, or use droppable delivery for the messages whose timing matters. Over QMux on a WebSocket, the browser stamps the bytes when the call takes them from the QMux session, which queues them as they arrive.
  - JavaScript in Node.js reads every streaming call ahead on the addon's threads, up to 128 messages or 1 MiB that the caller has not received, and stamps the bytes there, so a caller that falls behind does not squeeze the times until then.
  - Python stamps the bytes as its runtime's threads receive them, and Erlang reads every streaming call ahead, up to four batches of 64 messages or 256 KiB, and stamps the bytes as its runtime reads them, so a caller that falls behind does not squeeze the times, until flow control or the call's read-ahead holds the server back.
  - Swift reads every streaming call ahead, up to 128 messages or 1 MiB, with the Rust client, whose stamps it takes. So a caller that falls behind does not squeeze the times, until the read-ahead and flow control hold the server back. The clock behind the stamps stops while a device sleeps, which `ContinuousClock` does not, so the messages a call receives after that count as earlier than they were.
  - Kotlin reads every call ahead, up to 128 messages or 1 MiB, and gives the times as `System.nanoTime()` values.
  - Nim reads every call ahead by as much, on the library's threads, which stamp the bytes, so a caller that falls behind does not squeeze the times until then.

## Transport Fallback

Go, Rust, Erlang, Python, Kotlin, Swift, Nim, and JavaScript channels race a primary transport (QUIC or WebTransport) against a TCP fallback (QMux over TLS or QMux over WebSocket). See [TCP Fallback](TCP-Fallback.md) for the full policy.

- The primary starts first. The fallback starts after the **fallback delay** (300 ms), or immediately when the primary fails or is missing. The first transport to become ready becomes the generation and the loser is closed.
- If the fallback won, reconnects use it directly until the **reprobe interval** (5 minutes) has passed since the primary was lost, then race again. A healthy fallback connection is never migrated back to QUIC.
- Rust only races when the channel has a TCP fallback, which `Channel::builder` enables by default and `connect_with_config` takes from `with_tcp_fallback`; otherwise it is QUIC only. `TransportPolicy`, Go's `DialOptions.Transport`, and Erlang's, Python's, Swift's and Nim's `transport` can pin one transport.
- The winning transport is observable: Go `Channel.Transport()` and `ChannelEvent.Transport`, Rust `Channel::transport()` and `ChannelEvent::Ready { transport }`, Erlang `trevrpc_channel:transport/1`, Gleam `channel.transport`, Python, Kotlin, Swift and JavaScript `channel.transport`, JavaScript `ChannelStateChange.transport`, and Nim `channel.stats.transport`. Servers tell handlers which transport each call arrived over; see [Which Transport Is in Use](TCP-Fallback.md#which-transport-is-in-use).

## TLS Resumption and 0-RTT

A missing, expired, or rejected resumption ticket falls back to a full handshake without changing RPC semantics. Resumption only speeds up a later handshake; it never recovers or moves an RPC. The Go client keeps separate TLS session caches for QUIC and QMux over TLS. Browsers manage their own TLS state, which TrevRPC does not rely on.

0-RTT early data is off by default. It can be turned on for native QUIC: on servers with `ListenOptions.EarlyData` (Go), `ServerOptions::with_early_data` (Rust), the `early_data` server option (Erlang, Elixir and Gleam) and `ServerOptions.earlyData` (Nim), and on clients with `DialOptions.EarlyData` (Go), `ChannelConfig::with_early_data` (Rust), the `early_data` channel option (Erlang, Elixir and Gleam), `early_data=True` (Python) and `ChannelOptions.earlyData` (Nim). Then a client that resumes a session sends some calls before the handshake completes, one round trip sooner. Anyone on the path can capture early data and replay it, and it is not forward secret, so only the methods the schema opts in go early:

```proto
rpc GetUser(GetUserRequest) returns (User) {
  option (trevrpc.method) = {early_data: true};
}
```

Set it only on methods that may run again harmlessly and whose requests are not secret. `idempotency_level` plays no part: a method without side effects can still be one to keep out of early data, because its request is sensitive, because it is expensive to run, or because quotas, billing or audit logs count every call; and a method with side effects can be safe to replay, such as a write the server deduplicates by a request ID. Only unary and server-streaming methods can set it; the code generators reject it on the others.

- **The server decides, from its own schema.** A call that arrives before the handshake completes runs at once only when its method sets `early_data`. Every other call, and every call to an unknown method, waits until the handshake completes, which a replayed flight never does: the attacker does not hold the keys. So a client with an older or newer schema, or one that lies, can never get any other method run from early data. HTTP/3, WebTransport, and connections from trusted UDP proxies are served only once their handshake completes. An Erlang server without `early_data` issues session tickets without 0-RTT, so its clients send nothing early, and rejects early data a client offers anyway, with a ticket from before: the client sends the calls again once the handshake completes. An Erlang server with it holds every call of a method without the option until the handshake completes. The Go, Rust and Erlang servers send the response of an early call as soon as it is ready, before the client's Finished completes the handshake (0.5-RTT data, [RFC 9001 Section 5.7](https://www.rfc-editor.org/rfc/rfc9001#section-5.7)), so the response arrives one round trip after the client's first flight. Until the client's address is validated, what they send counts against the anti-amplification limit, three times what the client sent, and the rest of a larger response follows once the client's address is validated.
- **The client sends early only what may go early.** On a resumed connection the channel is ready before the handshake completes, and so before it is known whether the server can be reached. Clients send unary and server-streaming calls of methods that set `early_data` early, when they have no datagram messages, message streams or priority updates, which a call sent again after a rejection could not carry over. Every other call waits for the handshake. An Erlang channel that starts with the session of another holds the calls made while it dials rather than fail them, so a call made right after it started can go early.
- **The dial goes on until a server answers.** Behind a connection that can send early data, the client goes on as for any other: within the connect timeout it tries the host's other addresses (Rust, and the clients on its runtime) and, after the fallback delay, [QMux over TLS](TCP-Fallback.md#racing-and-memory). When another connection is answered first, such as on a network that blocks UDP, the calls that got no answer move to it, those sent early included, and the channel reports the first connection as lost and the other as its next generation. When none is, the calls fail with `Unavailable`, and the channel is ready again only once a server has answered.
- **When a call is sent twice.** A call sent early goes again when another connection was answered instead, which the server may see as a second call, as it may see a replay. It also goes again when the server rejects 0-RTT. When the server rejects 0-RTT, it never sees the calls sent early, and the client sends them again on the same connection once the handshake completes. The clients send each such call again on a new stream.
- **Replays.** A replayed call of a method that sets `early_data` can run again. rustls accepts early data only from sessions it stores, never from session tickets it encrypts, and takes each session out of its store when a client resumes it, so a Rust or Erlang server never resumes a replayed flight; quic-go keeps no such record. Clients resume on another server behind a load balancer only when the servers share a session store (Rust) or session ticket keys (Go); Erlang servers share neither.
- **Security.** Early data is not forward secret: whoever later learns the session's keys can read it, connection metadata such as a bearer token included. A call that runs from early data runs before the client proved its address, and a replay can come from any source address unless [address validation](Operations-Limits-and-Security.md#client-addresses) made the client prove it first, so do not key the rate limits or authorization of `early_data` methods on the client's address.
- **Handlers can tell.** A handler, and the server's interceptors and authorizer where they run after the hold, can read whether the call runs from early data, before the handshake completed: `HandlerContext.EarlyData` (Go), `RequestContext::early_data()` (Rust), `trevrpc_call:early_data/1` and `early_data` in the call info (Erlang and Elixir), `handler.early_data` (Gleam), `context.earlyData` (Node.js), and `call.info.earlyData` (Nim, `call.raw.info.earlyData` in handlers that stream). Only a call of a method that sets `early_data` on a server that accepts early data can be one; a call that waited for the handshake, a call on a connection that resumed without early data, and a call over any other transport are not. Treat such a call as one that may be a replay, as HTTP servers treat a request with `Early-Data: 1` ([RFC 8470](https://www.rfc-editor.org/rfc/rfc8470)). The [interop](https://trev.zip/llc/TrevRPC/src/branch/main/interop/README.md) `early-data` scenario checks it between every pair of runtimes that send and accept early data.
- It helps only resumed connections: reconnects, and new channels to a server whose session the client still holds. Go and Rust clients keep sessions in their TLS library's session store, which an application can share between channels (the `ClientSessionCache` of `DialOptions.TLSConfig`, and the `resumption` of the rustls `ClientConfig` a Rust channel is built with). An Erlang channel hands its session to a new one with `trevrpc_channel:session/1` and the `session` channel option, a Python, Swift or Nim channel with its `session` and the `session` option, and Kotlin channels share a `SessionCache`. In Node.js, the channels of a process that trust the same share their sessions. QMux over TLS never sends early data, and neither does the browser client: browsers manage their own.

## Path Migration

Path migration preserves a living QUIC connection; reconnection replaces a dead one. A successful path change keeps the same generation.

- **Rust:** `Channel::rebind(socket)` switches the Quinn endpoint's UDP socket: for a channel from `Channel::builder`, the endpoint of its most recent QUIC connection. It is endpoint-wide and does not change the generation. `Channel::migrate()` does the same with a new socket on the system's default network, with the buffers the channel gives its own.
- **QMux over TCP:** a TCP connection cannot migrate; a lost connection is replaced through the normal reconnect.
- **Go:** no migration control is exposed.
- **Kotlin:** `RpcChannel.followNetwork(context)` moves the channel's QUIC connections to a new socket whenever the default network of the Android device changes, and `networkChanged()` does it once. A connection that does not hear from its server there within 2 seconds is replaced.
- **Swift:** with `ChannelOptions(multipath: true)`, a channel does the same by itself on Apple's platforms, until it is closed.
- **Browsers:** the platform owns path changes.

Migration depends on peer transport parameters, routing, NAT behavior, and load-balancer connection-ID support. A failed migration can close the generation and trigger a normal reconnect.

### Backup Paths

Migration needs somebody to notice that the network changed. With multipath QUIC ([RFC 10069](https://www.rfc-editor.org/rfc/rfc10069)), a Rust, Kotlin, Swift, Node.js or Nim channel can instead keep further paths to the server open, such as one over a cellular network next to the one over Wi-Fi. When the path in use stops working, its connection goes on over another by itself, on the same generation: calls do not fail, and what their streams had in flight is sent again. Messages that went as [datagrams](Protocol-and-Wire-Format.md#datagram-messages), in unreliable directions, are never sent again, so those under way when the path failed are lost.

```rust
let channel = Channel::builder("https://example.com")?
    .config(ChannelConfig::new().with_multipath(true))
    .connect()
    .await?;
channel.set_backup_networks([Network::interface("wlan1")])?;
```

- **Which ends support it.** The servers on the Rust runtime (Rust, Erlang, Node.js and Nim) do by default; `ServerOptions::with_multipath(false)` turns it off in Rust, `multipath: false` in Node.js, and `ServerOptions.noMultipath` in Nim. Channels leave it off: `ChannelConfig::with_multipath` turns it on in Rust, `RpcChannelOptions.multipath` in Kotlin, `ChannelOptions.multipath` in Swift and Nim, and the option `multipath` in Node.js. The other clients cannot yet, and the Go server and client and browsers do not support it. When either end does not, a connection has one path. On the [bench host](Benchmarks.md#the-bench-host), having it on made no measurable difference to throughput, latency or CPU time, and took the server about 5 KiB more for each connection whose client has it on too.
- **`Channel::set_backup_networks`** names the networks, two at most, that each of the channel's QUIC connections keeps a backup path over, through a socket of its own. `Network::interface("wlan1")` is that of an interface on Linux and on Apple's platforms, which needs a route to the server through it, such as the default route that network managers give each interface. `Network::new` takes a function that attaches a socket to any other kind of network. It needs a channel that binds its own endpoint, as `Channel::builder` makes.
- **`Channel::set_backup_addrs`** names local addresses instead, whose packets go through the channel's own socket. IPv4 addresses are used with servers reached over IPv4, and IPv6 addresses with those reached over IPv6. The system's routing decides which interface the packets leave through: Linux sends them all through the default route unless a rule says otherwise, such as `ip rule add from 198.51.100.7 table 100` with a default route through the second interface in table 100. An endpoint of your own, for `Channel::connect_with_config`, must be bound to the unspecified address (`0.0.0.0` or `[::]`).
- **They can change at any time.** Each of the two replaces what either set before. The channel opens the paths again after a reconnect, and tries one that fails again after a second at first and a minute at most, so an address or a network may be named before it is up. In Rust, `ChannelConfig::with_backup_paths` gives a channel a `BackupPaths` to keep, which can be set before it connects and which several channels can share.
- **Kotlin:** with `RpcChannelOptions(multipath = true)`, `followNetwork(context)` also keeps mobile data up next to Wi-Fi, and has the channel keep a backup path over it; see [Changing networks](Kotlin-Guide.md#changing-networks).
- **Swift:** with `ChannelOptions(multipath: true)`, a channel watches the networks of an iPhone or iPad by itself, and keeps a backup path over mobile data while the default network is Wi-Fi or Ethernet. It keeps none under a VPN, which iOS would let it go around, in Low Data Mode, or where the user turned mobile data off for the app. It is new, and has not run on a device yet.
- **Node.js:** with `connect(url, { multipath: true })`, `channel.setBackupInterfaces(["wwan0"])` does what `Channel::set_backup_networks` does with interfaces, on Linux and macOS, and `channel.setBackupAddresses()` what `Channel::set_backup_addrs` does. Both can be called before the channel connects.
- **Nim:** with `ChannelOptions(multipath: true)`, `setBackupAddresses` does what `Channel::set_backup_addrs` does. There is nothing like `Channel::set_backup_networks`.
- **It is failover, not more bandwidth.** All data takes one path at a time: the connection's first while that works, and that again once it does.
- **How fast it notices.** A path is given up after two probe timeouts in a row, which takes a few round trips, and only while something is being sent. A backup path that stopped working is not noticed until it is needed, and nothing keeps it alive in a NAT on the way.
- **Load balancers** in front of several servers must send every path of a connection to the same one, although the paths come from different addresses. A path that reaches another server is never used.
- **What handlers see.** A client's address is that of the path in use when it is read, so it can change during a call, as with migration. The [connection stats](#connection-stats) are those of the path in use too, except the bytes sent, which are the connection's.

## Shutdown

Closing a channel stops future generations and closes the current connection; existing cancellation rules apply to calls still attached to it. For servers, see graceful shutdown in [Operations, Limits, and Security](Operations-Limits-and-Security.md#graceful-shutdown).

## Testing Guidance

Test connection loss separately from RPC status failures:

1. Start every RPC shape on one generation.
2. Terminate the connection after the server receives at least one request.
3. Verify each affected RPC fails exactly once and no request appears on the next generation.
4. Verify new calls fail immediately during reconnection.
5. Wait for readiness and verify a new RPC succeeds on the later generation.
