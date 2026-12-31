# Benchmarks

## At a glance

TrevRPC, gRPC, and Connect all carry protobuf messages over streams, and all three are fast on a quiet network. They differ in what carries the streams, and that shows most on the networks phones and browsers actually use:

```mermaid
flowchart TB
    subgraph trevrpc["TrevRPC"]
        direction TB
        t1["Protobuf messages"] --> t2["QUIC streams and datagrams, TLS built in"] --> t3["UDP"]
        t2 -. "UDP blocked" .-> t4["QMux, HTTP/2, or WebSocket over TCP"]
    end
    subgraph connect["Connect"]
        direction TB
        c1["Protobuf or JSON messages"] --> c2["HTTP/1.1 or HTTP/2"] --> c3["TLS"] --> c4["TCP: one byte stream"]
    end
    subgraph grpc["gRPC"]
        direction TB
        g1["Protobuf messages"] --> g2["HTTP/2 streams"] --> g3["TLS"] --> g4["TCP: one byte stream"]
    end
```

|                              | gRPC                         | Connect                      | TrevRPC                                                        |
| ---------------------------- | ---------------------------- | ---------------------------- | -------------------------------------------------------------- |
| A lost packet delays         | every call on the connection | every call on the connection | only the stream it belonged to (QUIC)                          |
| Compression                  | each message on its own      | each message on its own      | zstd against a trained dictionary or the stream's earlier data |
| Messages that may be dropped | no                           | no                           | datagrams (QUIC)                                               |
| Metadata repeated every call | compressed by HPACK          | compressed by HPACK (HTTP/2) | sent once per connection as connection metadata                |
| First call on a connection   | 3 or 4 round trips           | 3 round trips                | 2, or 1 with 0-RTT early data ([First calls](#first-calls))    |
| Browsers                     | gRPC-Web, usually via proxy  | `fetch`                      | WebTransport, or QMux over WebSocket                           |

Four typical uses, from the tables further down this page. TrevRPC's bars are each runtime's client against its own server, and the Python and Swift clients, which have no server, against the Go server; gRPC and Connect are the Go libraries, grpc-go and connect-go, over HTTP/2 with TLS, unless a bar names another.

### Out of the box: calls over a poor connection

At the edge of coverage, or on a congested link, a phone loses packets in bursts. With 64 calls in flight over a 20 ms round trip and about 3% loss in bursts, gRPC and Connect stall whenever TCP waits out a burst, while QUIC recovers each call on its own ([Lossy links](#lossy-links)):

```mermaid
---
config:
  themeVariables:
    xyChart:
      plotColorPalette: "#2a7de1"
---
xychart-beta horizontal
    title "Unary calls per second, 20 ms round trip, ~3% loss in bursts"
    x-axis ["grpc-go: 405", "connect-go: 465", "TrevRPC Rust: 621", "TrevRPC Python: 633", "TrevRPC Swift: 666", "TrevRPC Erlang: 713", "TrevRPC Go: 777"]
    y-axis "calls per second" 0 --> 900
    bar [405, 465, 621, 633, 666, 713, 777]
```

On a quiet network the advantage moves to streaming. Over loopback, 64 streams of 64-byte messages, such as a feed of events ([Comparison with gRPC and Connect](#comparison-with-grpc-and-connect)):

```mermaid
---
config:
  themeVariables:
    xyChart:
      plotColorPalette: "#2a7de1"
---
xychart-beta horizontal
    title "Thousands of streamed messages per second, loopback, 64 streams"
    x-axis ["TrevRPC Python: 102k", "connect-go: 299k", "TrevRPC Erlang: 670k", "TrevRPC Swift: 1,358k", "grpc-go: 1,507k", "TrevRPC Go: 2,038k", "tonic: 3,740k", "TrevRPC Rust: 5,311k"]
    y-axis "thousands of messages per second" 0 --> 6000
    bar [102, 299, 670, 1358, 1507, 2038, 3740, 5311]
```

- On a typical Wi-Fi, LTE or 5G link, which hides radio loss as delay, every transport carries calls at about the same rate: the round trip and the bottleneck set it. QUIC's lead there is in the tail on LTE, whose rare losses hold every stream of a TCP connection: unary calls take 119-165 ms at p99 over Go's, Rust's, Erlang's and Swift's QUIC, against 216-248 ms over gRPC, Connect, REST and QMux, which share one TCP connection ([Access networks](#access-networks)).
- On both lossy links measured, each language's QUIC carries more than the faster of its own gRPC and Connect libraries does, in every scenario: at about 1% loss in bursts Go's carries 1.4-1.6 times as much, Erlang's 1.5-1.8 times, Swift's 1.3-1.6 times, Rust's 1.0-1.25 times and Python's, on aioquic, 1.1-1.5 times; at about 3%, 1.7-2.1, 1.9-2.9, 1.5-5.0, 1.3-1.5 and 1.2-2.1 times. QMux, the TCP fallback, runs from 0.65 to 1.4 times the libraries' rate at 1% and from 0.3 to 1.7 times at 3%, where every lane over TCP spreads widely.
- One lane over TCP does better than QUIC there: REST over HTTP/1.1, which carries 2.6k unary calls per second at about 1% loss and 1.9-2.2k at about 3%, 2-3.3 times what one QUIC connection does for Go, Rust, Erlang and Swift. It is 64 TCP connections against one: its pool gives each of the 64 workers a connection and a congestion window of its own, so a burst stalls one worker, where it stalls every call on a single connection.
- grpc-go still leads round trips on an open stream (`bidi`) with 64 workers (380k against 280k for Go over QMux and 204k over QUIC), and Go's TrevRPC trails it on concurrent unary calls (73k over QUIC and 89k over QMux against 101k) and on 4 KiB messages. With 64 workers Rust's clients lead tonic and connect-rust everywhere but `bidi` of 64-byte messages over QUIC, where they run level (190k round trips against 199-201k). The Erlang runtime, on pure-Erlang QUIC, runs behind Go's and Rust's on loopback, except with 4 KiB messages, where it is about level with Go's ([Erlang](#erlang)); the Python client, on one asyncio thread, runs at 5-37% of Go's client over QUIC ([Python](#python)); and the Swift client, on swift-nio-quic, at 14-68% of it with 64-byte messages ([Swift](#swift)).

### With compression: shipping logs over a constrained link

Log records, metrics, and other structured messages repeat their keys and much of their values. gRPC and Connect compress each message on its own, which finds little in a small one; TrevRPC compresses against a dictionary trained on similar messages, or against the stream's earlier messages ([Compression](#compression)). Bytes on the wire for one 256-byte log record sent to the server and echoed back, both ways together, so about twice what sending it one way takes:

```mermaid
---
config:
  themeVariables:
    xyChart:
      plotColorPalette: "#2a7de1"
---
xychart-beta horizontal
    title "Wire bytes per echoed 256-byte log record, both ways"
    x-axis ["grpc-go, uncompressed: 556", "connect-go, zstd: 461", "grpc-go, zstd: 438", "TrevRPC Go, stream: 217", "TrevRPC Go, dictionary: 185"]
    y-axis "bytes" 0 --> 600
    bar [556, 461, 438, 217, 185]
```

Over a 100 Mbit/s link with a 20 ms round trip, where bandwidth is the limit, smaller messages are more messages. Uploading 1 KiB records on 64 streams (`client-stream`), whose calls each end with a response that returns every record they sent. Both directions share the link's 100 Mbit/s, so it carries each record twice, up and back:

```mermaid
---
config:
  themeVariables:
    xyChart:
      plotColorPalette: "#2a7de1"
---
xychart-beta horizontal
    title "Thousands of 1 KiB records per second, up and back over 100 Mbit/s"
    x-axis ["Uncompressed: 5.6k", "connect-go, gzip: 15.1k", "grpc-go, gzip: 17.1k", "TrevRPC Rust, stream: 22.5k", "TrevRPC Rust, dictionary: 25.0k"]
    y-axis "thousands of messages per second" 0 --> 26
    bar [5.6, 15.1, 17.1, 22.5, 25.0]
```

- Stream compression needs nothing trained or deployed and comes within 2-17% of a dictionary's size.
- Compression costs CPU: over loopback, where CPU rather than bandwidth is the limit, it costs Go and Rust 9-57% of their 1 KiB round trips and grpc-go 61-73%.

### With datagrams: real-time state over a lossy link

Game state, voice, and telemetry are sent at a fixed rate, and a message that arrives late is worth no more than one that never arrives. Datagram messages are never retransmitted, so none waits for a lost packet; gRPC and Connect have nothing like them ([Datagram messages](#datagram-messages)). 64 Go streams each sending 25 messages a second over a 20 ms round trip with about 3% loss in bursts:

```mermaid
---
config:
  themeVariables:
    xyChart:
      plotColorPalette: "#2a7de1"
---
xychart-beta horizontal
    title "99th-percentile round trip, 20 ms link, ~3% loss in bursts"
    x-axis ["Stream over TCP: 391 ms", "Stream over QUIC: 61 ms", "Datagrams over QUIC: 40 ms"]
    y-axis "milliseconds" 0 --> 400
    bar [391, 61, 40]
```

- The stream over TCP is TrevRPC's QMux transport, standing in for gRPC and Connect, which also share one TCP connection but have no fixed-rate benchmark: one lost segment stalls every stream on it, so that its p90 is 68 ms and its p99 391 ms. How many of its echoes take longer than 500 ms differs widely from run to run, from almost none for Go to 40% for Rust ([Access networks](#access-networks) and [Datagram messages](#at-a-fixed-rate)).
- The datagrams drop the 6% of messages the link loses instead of waiting for them. A QUIC stream of its own loses nothing and answers 90% of messages within 1.2 ms of the datagrams' time; at p99 Go's stream is 21 ms behind its datagrams (61 ms against 40), and Rust's close to level with them (42 ms against 39), so datagrams pay off when a late message is worthless.

### In the browser: TrevRPC against JSON, connect-web and gRPC-Web

Most web apps get data from their server as JSON through `fetch`, with no RPC framework; one that uses Connect calls through `fetch` too, as connect-web or gRPC-Web. TrevRPC's browser client opens a WebTransport session, or a WebSocket where it has none. 64 streams of 64-byte messages over loopback, in Chromium ([Browsers](#browsers)):

```mermaid
---
config:
  themeVariables:
    xyChart:
      plotColorPalette: "#2a7de1"
---
xychart-beta horizontal
    title "Streamed messages per second in Chromium, 64 streams"
    x-axis ["connect-web: 74k", "gRPC-Web: 75k", "connect-web, HTTP/3: 83k", "JSON: 101k", "JSON, HTTP/3: 146k", "TrevRPC, WebSocket: 208k", "TrevRPC, WebTransport: 248k"]
    y-axis "thousands of messages per second" 0 --> 300
    bar [74, 75, 83, 101, 146, 208, 248]
```

- Plain JSON runs ahead of connect-web and gRPC-Web in Chromium on small messages: 1.5k unary calls per second with 64 workers against 1.4k (over HTTP/3, 2.1k against 1.7k), 0.8k against 0.7k for one call at a time, and 101k small streamed messages, as newline-delimited JSON, against 74-75k (146k against 83k over HTTP/3). On [structured records](#structured-payloads-in-the-browser), which connect-web and gRPC-Web decode in JavaScript and JSON with the browser's native parser, with 64 streams over HTTP/2 it streams 1.4-1.5 times what they do, where on the same records as text it runs from 0.9 to 1.25 times. TrevRPC runs 3.3-4.0 times JSON's unary calls with 64 workers and 2.1-2.5 times its small streamed messages, over WebTransport 1.6-2.0 times its streamed structured ones, and is the only one of them that streams requests: `fetch` cannot, so the others have no client-streaming or bidirectional calls in a browser.
- With 4 KiB strings, JSON over HTTP/2 streams the most of any browser lane: 46k messages per second with 64 streams, against 37-38k for connect-web and gRPC-Web and 35k for TrevRPC. With 4 KiB of structured records, TrevRPC over WebTransport streams the most, 61k against JSON's 37k and connect-web's 25k.
- On a lossy link the transport decides: TrevRPC over WebTransport, and JSON and connect-web over HTTP/3, carry 1.5-2.8 times what the lanes over TCP do on unary calls and 1.5-8 times on downloads, and WebTransport about as much as a native client over QUIC.
- Chromium is far slower than a native client for every protocol: at most about 5-6.5k unary calls per second over TrevRPC's lanes, whichever TrevRPC server answers, against 73k from TrevRPC's Go client.

## About these benchmarks

TrevRPC has two layers of benchmarks: microbenchmarks inside the Go and Rust runtimes, and a load tool that runs the native clients against the servers over QUIC and QMux, next to each language's stock gRPC and Connect libraries as baselines. The Go, Rust and Erlang runtimes and the Python and Swift clients take part in the load tool; the [Node.js](#nodejs) and [Nim](#nim) clients and servers do too, with figures in sections of their own; the browser client runs in Chromium, next to plain JSON, connect-web and gRPC-Web ([Browsers](#browsers)); and the Kotlin client runs in an Android emulator ([Android](#android)), whose figures are still from when it ran on Cronet, over HTTP/3 and HTTP/2.

Timings depend on the machine and on whatever else runs on it, so compare results from the same machine only. CI never gates on timings: `nix flake check` runs each benchmark once, and the load tool with a very short matrix, only to keep them working.

## Microbenchmarks

```sh
nix run .#trevrpc-bench-micro
```

This runs [`bench/micro.py`](https://trev.zip/llc/TrevRPC/src/branch/main/bench/micro.py), which runs `go test -run '^$' -bench . -count 5 ./...` in `trevrpc-go` and in its interop module `trevrpc-go/cmd/trevrpc-interop`, and `cargo bench --workspace --bench '*'` in `trevrpc-rust`, from the checkout, and saves their output as `go.txt` and `rust.txt` in a new directory under `$TMPDIR` (`--out DIR` picks it). `--runtime go` or `--runtime rust` runs one runtime, `--bench REGEX` picks the Go benchmarks, and `--count N` sets how often each runs. To run one directly:

```sh
go -C trevrpc-go test -run '^$' -bench 'BenchmarkUnary/quic' -benchmem ./
(cd trevrpc-rust && cargo bench --bench loopback -- quic::raw)
```

| Go benchmark                                                                    | Measures                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| ------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `BenchmarkFrameWriteMessage`, `FrameAppendMessage`                              | Encoding a MESSAGE frame, at 16 B, 1 KiB, and 64 KiB                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `BenchmarkFrameReadMessage`, `FrameDecodeMessage`                               | Reading and decoding a MESSAGE frame                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `BenchmarkFrameDecodeStatus`, `FrameDecodeHeaders`                              | Decoding STATUS and HEADERS payloads                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `BenchmarkUnary`                                                                | One unary round trip, per transport and size                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `BenchmarkServerStream`, `BenchmarkClientStream`                                | Time per streamed message (with a `msgs/s` metric), per transport and size                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `BenchmarkDroppableServerStream`                                                | Time per streamed message (with a `msgs/s` metric) of a server stream whose responses are droppable, each on a message stream of its own, over native QUIC, at 1, 4, 16 and 60 KiB                                                                                                                                                                                                                                                                                                                                        |
| `BenchmarkBidiPingPong`                                                         | One round trip on an open bidirectional stream, per transport and size                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `BenchmarkUnaryParallel`, `BenchmarkBidiPingPongParallel`                       | Unary calls, and round trips on open bidirectional streams, with 64 calls in flight on one connection: throughput under concurrency, not one call's latency                                                                                                                                                                                                                                                                                                                                                               |
| `BenchmarkUnaryValidator`                                                       | 16 B unary calls over QUIC to a route without rules, with and without a validator on the server                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `BenchmarkValidateBenchRequest`                                                 | `protovalidatetrevrpc`'s check of the [validation](#request-validation) scenarios' request, with standard rules and with CEL, at 64 B and 4 KiB (interop module)                                                                                                                                                                                                                                                                                                                                                          |
| `BenchmarkDecodeBenchRequest`                                                   | Decoding that request, for scale (interop module)                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `BenchmarkIntercept*` (`ratelimit`)                                             | The rate limiter's `Intercept` from every CPU at once, as a busy server's connections call it, with a policy generous enough that no call is rejected: `UnlimitedMethod` (a method without a policy, a map lookup), `IPv4`, `IPv6` (grouped into its prefix), `OneClient` (every call contends for one bucket), `Key` (a key function picks the bucket), and `Evicting` (more clients than buckets, so each call replaces the oldest bucket); `Rejecting` times a call that finds its bucket empty, which builds a status |
| `BenchmarkCompress`, `BenchmarkDecompress` (`internal/zstd`)                    | One small message with a dictionary                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `BenchmarkCorpusCompress`, `CorpusDecompress`, `CorpusStream` (`internal/zstd`) | The load benchmark's `records` payload at 64 B to 4 KiB, per message and over one stream, with and without the dictionary; skipped unless `$TREVRPC_ZSTD_CORPUS` points at the payload corpus                                                                                                                                                                                                                                                                                                                             |

The end-to-end Go benchmarks run in-process over loopback as `/{transport}/{size}`, with transports `quic`, `qmux`, `h3`, `h2`, `webtransport`, and `websocket`. They report allocations, which count client and server together.

| Rust bench   | Measures                                                                                                                                                                                                                                                          |
| ------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `frames`     | `encode_message_frame`, `encode_protobuf_frame`, `decode_payload` at 16 B, 1 KiB, and 64 KiB; QUIC varint encode and decode                                                                                                                                       |
| `loopback`   | `{quic,qmux}::{raw,greeter}::{unary,server_stream,client_stream,bidi}` at 16 B, 1 KiB, and 64 KiB; `raw` uses byte routes, `greeter` the generated protobuf code                                                                                                  |
| `validation` | In `trevrpc-interop`: `trevrpc-protovalidate`'s `validate_standard` and `validate_cel` of the [validation](#request-validation) scenarios' request at 64 B and 4 KiB, and for scale its `decode` into the prost type and `decode_dynamic` into a `DynamicMessage` |

Rust benches use [divan](https://docs.rs/divan) with its allocation profiler, which counts allocations on the benchmarking thread only (the client side). HTTP/3, HTTP/2, and WebTransport have no Rust client, so only the Go benchmarks cover them.

The JavaScript client has one benchmark, [`trevrpc-js/effect/bench/stream-batches.js`](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-js/effect/bench/stream-batches.js), which `npm run bench` runs in `trevrpc-js/effect`; `micro.py` does not run it. It times what a server-streamed message costs through `@trevrpc/effect` and through the plain client, over the in-memory server of trevrpc-js's tests, which writes the response in transport-sized chunks that carry many frames each: `for await` and `batches()` of the plain client, and the Effect stream consumed one effect per message (`runForEach`) or one per chunk (`runForEachArray`). It prints the median and best time per message of each lane and how many chunks the consumer saw (`--messages`, `--size`, `--chunk` and `--runs` set the load).

### Comparing commits

Go output is standard `go test -bench` output, so [benchstat](https://pkg.go.dev/golang.org/x/perf/cmd/benchstat) compares two runs. `--baseline DIR` compares an earlier run's `go.txt` with this run's and saves the comparison as `benchstat.txt`:

```sh
git checkout main && nix run .#trevrpc-bench-micro -- --runtime go --count 10 --out /tmp/old
git checkout my-branch && nix run .#trevrpc-bench-micro -- --runtime go --count 10 --out /tmp/new --baseline /tmp/old
```

`nix develop` puts the same benchstat on `PATH`, so `benchstat /tmp/old/go.txt /tmp/new/go.txt` compares two saved runs directly. Use at least `--count 10` and keep the machine idle. divan prints its own table of medians; compare two runs side by side.

## Load benchmarks

```sh
nix run .#trevrpc-bench
nix run .#trevrpc-bench -- --scenarios unary,bidi --sizes 64,4096 --concurrency 1,16,256 --duration 10
nix run .#trevrpc-bench -- --table comparison --repeat 3 --tolerance 3
```

The load tool uses the interop servers and adds a `bench` subcommand to the Go, Rust, Erlang, Python, Swift, Node.js and Nim interop executables, plus a baseline for each of those languages but Nim: its stock gRPC and Connect libraries, over HTTP/2 with TLS and their default settings except where a README says otherwise ([`bench/baseline/README.md`](https://trev.zip/llc/TrevRPC/src/branch/main/bench/baseline/README.md)). Those are grpc-go and connect-go (`trevrpc-bench-baseline-go`), tonic and connect-rust (`-rust`), grpcbox (`-erlang`), grpcio and connect-py (`-python`), grpc-swift (`-swift`), and grpc-js and connect-node (`-node`), whose figures are under [Node.js](#nodejs); Erlang has no Connect library, and connect-swift does not build on Linux. Every baseline but Node.js's also has [REST](https://trev.zip/llc/TrevRPC/src/branch/main/bench/baseline/README.md#rest): plain JSON with no RPC framework, the way most services that do not use gRPC talk, on each language's usual HTTP stack (`net/http` and `encoding/json`, axum and reqwest, cowboy and gun, httpx, AsyncHTTPClient and Codable), over HTTP/2 on one connection (`rest`) and over HTTP/1.1 with a pool of connections (`rest-h1`), for unary calls and server streams, so that this page's tables have REST columns for those two scenarios only. Every client runs against every server over QUIC and QMux over TLS, and every baseline's clients against every baseline server of their protocol, for every combination of scenario, message size, and concurrency; with `--baseline-pairs home`, which the flake check runs, each baseline's clients run against its own servers only, or Python's and Swift's, which have none, against Go's. The baselines' clients and servers are named after the protocol and the language, as `grpc-go`, `connect-rust` or `rest-h1-erlang`. [`bench/README.md`](https://trev.zip/llc/TrevRPC/src/branch/main/bench/README.md) is the contract: flags, scenarios, and the JSON output.

The packaged `trevrpc-bench` runs the Go, Rust, Node.js and Nim servers and clients, the Python and Swift clients, and the Go, Rust, Python, Swift and Node.js baselines. The Erlang interop executable and the Erlang baseline are not packaged in, so name every runtime to include them:

```sh
nix shell .#trevrpc-bench .#trevrpc-erlang-interop .#trevrpc-go-interop .#trevrpc-rust .#trevrpc-py-interop .#trevrpc-swift \
  .#trevrpc-js-interop-node .#trevrpc-nim-interop .#trevrpc-bench-baseline-{go,rust,erlang,python,swift,node} --command \
  trevrpc-bench --table comparison --repeat 3 --tolerance 3 \
  --server go=trevrpc-interop-go --server rust=trevrpc-interop-rust --server erlang=trevrpc-interop-erlang \
  --server node=trevrpc-interop-js --server nim=trevrpc-interop-nim \
  --client go=trevrpc-interop-go --client rust=trevrpc-interop-rust --client erlang=trevrpc-interop-erlang \
  --client python=trevrpc-interop-python --client swift=trevrpc-interop-swift --client node=trevrpc-interop-js \
  --client nim=trevrpc-interop-nim \
  --baseline go=trevrpc-bench-baseline-go --baseline rust=trevrpc-bench-baseline-rust \
  --baseline erlang=trevrpc-bench-baseline-erlang --baseline python=trevrpc-bench-baseline-python \
  --baseline swift=trevrpc-bench-baseline-swift --baseline node=trevrpc-bench-baseline-node \
  --browser chromium
```

The Android client runs on an emulator that the runner boots inside the emulated network, against the Go server ([Android](#android)):

```sh
EMULATOR=$(nix build --no-link --print-out-paths .#trevrpc-kotlin.benchAndroidEmulator)/bin/trevrpc-bench-android
nix run .#trevrpc-bench -- --table comparison --repeat 3 --tolerance 3 \
  --server go=trevrpc-interop-go --client android=$EMULATOR --android-emulator
```

The Erlang, Swift and Android clients report no wire bytes.

| Scenario                   | One operation                                                       |
| -------------------------- | ------------------------------------------------------------------- |
| `unary`                    | A unary echo                                                        |
| `server-stream`            | A call streaming `--messages` responses (100)                       |
| `client-stream`            | A call uploading `--messages` requests (100)                        |
| `bidi`                     | One round trip on a stream each worker keeps open                   |
| `unreliable-server-stream` | `server-stream` on a method whose responses may travel as datagrams |
| `unreliable-client-stream` | `client-stream` on a method whose requests may travel as datagrams  |
| `paced`                    | One echo of a message sent at a fixed rate on a stream              |
| `unreliable-paced`         | `paced` on a method whose messages may travel as datagrams          |
| `burst-stream`             | A burst of `--messages` echoes on a stream, then `--pause` idle     |
| `validation-unary`         | `unary` with a request whose rules `--validation` picks             |
| `validation-client-stream` | `client-stream` with requests whose rules `--validation` picks      |

`--concurrency` is the number of workers sharing one channel, each with one call or stream in flight. The channel uses one connection, except that the clients on the Rust runtime (all but Go's and the browser's) spread QUIC calls over several once they work them hard enough ([Rust](Rust-Guide.md#several-quic-connections), [Erlang](Erlang-Guide.md#several-quic-connections)). The defaults (64-byte messages, concurrency 1 and 64, 5 s runs after 1 s of warmup) take a few minutes.

- **Repeats.** `--repeat N` runs each cell up to N times and reports the run with the median messages per second. With `--tolerance PERCENT`, a cell stops repeating once two of its runs agree within that share.
- **Tables.** `--table NAME` runs only the cells one table on this page reads, with its options: `comparison`, `compression`, `structured`, `structured-compression`, `pairs`, `link`, `lossy`, `metadata`, `datagrams`, `validation`, `burst`, `priority`, `live`, `video`, `browser`, `browser-compression`, `browser-structured`, `browser-lossy`, `access`, `coverage`, or `first-call` (see [`bench/tables.py`](https://trev.zip/llc/TrevRPC/src/branch/main/bench/tables.py)).
- **Run length.** The loopback tables run 3 s per cell after 0.5 s of warmup, which measured the same as 5 s after 1 s within the runs' spread; the tables of impaired links, [Lossy links](#lossy-links), [Access networks](#access-networks), [Poor coverage](#poor-coverage) and the browsers' lossy link, run 20 s after 3 s, since deep queues take seconds to settle and outages and TCP's backoffs need several per window. An operation counts, with its latency, when it finishes inside the window, whenever it started. A streaming message counts when it moves inside the window, provided its call succeeds: a server-stream response when it arrives, a client-stream request when it is sent. So a call that straddles either end of the window still counts the messages it moved inside it, and cells whose calls take a sizeable part of the window, or run longer than it, read their real rate.
- **Total time.** The session of 2026-12-22 ([The bench host](#the-bench-host)) ran every table but `pairs` with `--repeat 3 --tolerance 3`, with the Erlang runtime named, in 26 hours 21 minutes. The native clients, the baselines and Chromium took 23 hours 50 minutes: 5 hours 22 minutes for the lossy links, 5 hours 7 minutes for the access networks, 1 hour 16 minutes for poor coverage, 3 hours 13 minutes for the five browser tables, 1 hour 57 minutes for the three structured tables (`structured`, its `records` control, and `structured-compression`), 1 hour 29 minutes for `live`, 1 hour 9 minutes for `video`, and 4 hours 17 minutes for the other nine (`comparison`, `compression`, `metadata`, `validation`, `datagrams`, `link`, `first-call`, `priority` and `burst`). The Android client's pass over the tables with Android cells took another 2 hours 31 minutes, 45 minutes of it for the access networks and 29 for the lossy links.

The summary table has one row per cell. Its columns:

- `ops/s` and `msgs/s`: operations and application messages per second. A streaming operation carries `--messages` messages.
- `MB/s`: payload throughput, `msgs/s * size`.
- `p50us` and `p99us`: whole-operation latency percentiles in microseconds, of the operations that finished inside the window. For `bidi` that is one ping-pong; for streaming scenarios it is a whole call. A cell in which no call finished inside the window, but messages moved there, shows `-`.
- `wire_B/msg`: bytes the client's connections sent and received per message, including framing, acknowledgements, flow control, and encryption overhead. Both directions count, so a message that comes back takes about twice its size: a `unary` or `bidi` message is an echo, and `client-stream` ends with a response that returns every request. A `server-stream` message crosses once. QUIC counts packet bytes, and gRPC and Connect count bytes on the TCP connection under TLS; the QMux clients and the Erlang, Swift and Android clients do not report it.
- `payload_B`: the mean encoded size of a request that carries only the payload, its `message` or, for the `structured` payload, its records. It shows `-` for the live scenarios, whose frames carry no payload, and for clients that do not report it.
- `lost%`: for the `unreliable-*` scenarios, the share of messages sent but not delivered.
- `key_p99us`: for the [video scenarios](#video-frames), the p99 of how long after it was due each keyframe arrived, in microseconds, counting one that never arrived until its call ended.
- `key_lost%`: for the video scenarios, the share of the keyframes due in the window that never arrived.
- `late%`: over a link with a delay, the share of `unary`, `bidi` and paced operations that took longer than twice the link's round trip, or for the paced scenarios the share of messages that did or never arrived in time.
- `recov_ms`: over a link with outages or pauses, the median over the outages of how long the client took to get back to 90% of its throughput before the outage.
- `spread%`: with `--repeat`, the range of the runs' messages per second as a share of the median.

The JSON results (`results.jsonl` in the output directory) carry the same fields plus `p90` and `p999`, and with `--repeat`, `repeats` and every run's `msgs_per_sec_runs`.

### The bench host

The results on this page come from one machine, the bench host: a dedicated Ryzen 7 5800X (8 cores, 16 threads) with 27 GB of memory, running NixOS with Linux 6.18. Benchmarks run through `bench-run`, which pins them to 7 of the 8 cores (both threads of each, 14 in all) and keeps the host's CI jobs off those cores while a benchmark runs. The cores run at their base clock, 3.8 GHz, with boost turned off and the `performance` governor, so that runs repeat. The benchmark's client and server share the 14 threads.

The Rust executables, TrevRPC's and the baselines', are built with Cargo's default release profile, which is what an application gets unless it sets its own. Link-time optimization makes both faster, and on unary calls the baselines more so: with fat LTO and one codegen unit, 64-byte unary calls with 64 workers gained 15% over TrevRPC QUIC and 12% over QMux, 24% on tonic, 23% on connect-rust, and 24% (HTTP/2) and 18% (HTTP/1.1) on axum and reqwest. Those gains come from a session of their own on 2026-12-27, at `e9346c3f` ([results](https://trev.zip/llc/TrevRPC/issues/1355)). [Build Profile](Rust-Guide.md#build-profile) in the Rust guide has the settings and what they cost.

Every table is the median of up to three runs (`--table NAME --repeat 3 --tolerance 3`) of TrevRPC at `bf11639c` (`main` after [#1284](https://trev.zip/llc/TrevRPC/pulls/1284), version 1.14.1), from one session on the bench host, from 2026-12-22 04:30 to 2026-12-23 06:52 (26 hours 21 minutes), holding the 7 cores throughout. Seven sets of cells come from other sessions: everything under [Node.js](#nodejs) and under [Nim](#nim), both from 2026-12-30; [Every client against every server](#every-client-against-every-server), from one of its own on 2026-12-21 with `main` after [#1279](https://trev.zip/llc/TrevRPC/pulls/1279); the Android client's two builds of [Android and #867](#android-and-867), from 2026-12-06; the validation microbenchmarks of [Request validation](#request-validation), from 2026-11-09; the Rust client's 16 KiB droppable frames at about 3% loss in [Live frames](#live-frames), the median of 16 runs of the same build on 2026-12-23; and the Swift client's rows of [Datagram messages](#datagram-messages) and of the paced messages under [Access networks](#access-networks), measured on 2026-12-23 with a newer Swift client ([Swift](#swift)). The session ran every table first with the Go, Rust and Erlang servers and clients, the Python and Swift clients, each language's gRPC, Connect and REST baselines and Chromium, then the Android client's pass of each table with only the Go server, so that the emulator never ran next to another client's cells. Each language's baselines run in the language's own libraries: grpc-go and connect-go, tonic and connect-rust, grpcbox, grpcio and connect-py, and grpc-swift, with REST on each language's usual HTTP stack. The Swift client is trevrpc-swift at `bf11639c` built on swift-network-evolution 0.9.0 with [apple/swift-network-evolution#421](https://github.com/apple/swift-network-evolution/pull/421), the fix of [#1107](https://trev.zip/llc/TrevRPC/issues/1107), which is merged upstream and unreleased ([Swift](#swift)). Most loopback cells spread under 3% across their runs (93% of those of the native clients and the baselines, 88% of Erlang's), Android's more; lossy links, where a run can hit a burst at the wrong moment, spread far more, over TCP most.

Earlier revisions of this page ran on the same machine with boost on and the benchmark free to use all 16 threads, and before 2026-11-06 on a shared container; and until this one, they counted only operations that started and ended inside the window ([#817](https://trev.zip/llc/TrevRPC/issues/817)), which read cells whose calls take a sizeable part of the window low. So do not compare numbers with older revisions; compare a change by alternating old and new binaries in one session.

## Comparison with gRPC and Connect

`--table comparison`: loopback on the [bench host](#the-bench-host), in thousands of messages per second, one table per scenario. Each language has up to six columns: its own gRPC, Connect and REST libraries, and TrevRPC over QUIC and QMux, each a client against its home server, which is the language's own, or the Go server for the Python and Swift clients (and Android, below). The gRPC and Connect columns are grpc-go and connect-go for Go, tonic and connect-rust for Rust, grpcbox for Erlang, grpcio and connect-py for Python, and grpc-swift for Swift; the REST columns are plain JSON over HTTP/2 on one connection (`REST`) and over HTTP/1.1 with a pool of up to 64 connections, one per worker (`REST HTTP/1.1`), on `net/http`, axum and reqwest, cowboy and gun, httpx, and AsyncHTTPClient, as [Load benchmarks](#load-benchmarks) describes. Erlang and Swift have no Connect library, and a REST service streams no requests, so `client-stream` and `bidi` have no REST columns. The Android client's columns are under [Android](#android), and [Node.js](#nodejs) and [Nim](#nim), measured later, have tables of their own.

`unary`:

| Language, size, workers | gRPC | Connect | REST | REST HTTP/1.1 | TrevRPC QUIC | TrevRPC QMux |
| ----------------------- | ---- | ------- | ---- | ------------- | ------------ | ------------ |
| Go, 64 B, 1             | 10.2 | 6.6     | 7.3  | 12.1          | 7.7          | 11.6         |
| Go, 64 B, 64            | 101  | 25      | 26   | 106           | 73           | 89           |
| Go, 4 KiB, 64           | 78   | 15.8    | 12.2 | 40            | 31           | 44           |
| Rust, 64 B, 1           | 10.3 | 11.0    | 9.3  | 16.2          | 13.0         | 12.6         |
| Rust, 64 B, 64          | 60   | 66      | 68   | 136           | 127          | 166          |
| Rust, 4 KiB, 64         | 34   | 37      | 38   | 102           | 87           | 113          |
| Erlang, 64 B, 1         | 2.7  |         | 4.4  | 6.4           | 4.7          | 5.0          |
| Erlang, 64 B, 64        | 6.4  |         | 11.3 | 51            | 57           | 51           |
| Erlang, 4 KiB, 64       | 5.9  |         | 9.6  | 42            | 30           | 44           |
| Python, 64 B, 1         | 4.1  | 3.0     | 0.7  | 1.0           | 2.9          | 4.4          |
| Python, 64 B, 64        | 14.5 | 9.2     | 0.8  | 0.4           | 10.6         | 14.4         |
| Python, 4 KiB, 64       | 12.9 | 7.3     | 0.6  | 0.4           | 3.2          | 10.7         |
| Swift, 64 B, 1          | 2.8  |         | 3.8  | 6.5           | 4.4          | 8.2          |
| Swift, 64 B, 64         | 18.5 |         | 9.0  | 47            | 48           | 78           |
| Swift, 4 KiB, 64        | 16.4 |         | 7.4  | 32            | 16.3         | 43           |

`server-stream`:

| Language, size, workers | gRPC  | Connect | REST | REST HTTP/1.1 | TrevRPC QUIC | TrevRPC QMux |
| ----------------------- | ----- | ------- | ---- | ------------- | ------------ | ------------ |
| Go, 64 B, 1             | 421   | 61      | 62   | 118           | 338          | 444          |
| Go, 64 B, 64            | 1,507 | 299     | 370  | 814           | 2,038        | 1,812        |
| Go, 4 KiB, 64           | 191   | 56      | 54   | 240           | 120          | 177          |
| Rust, 64 B, 1           | 698   | 702     | 406  | 104           | 571          | 673          |
| Rust, 64 B, 64          | 3,740 | 3,586   | 586  | 970           | 5,311        | 6,359        |
| Rust, 4 KiB, 64         | 228   | 223     | 104  | 434           | 392          | 312          |
| Erlang, 64 B, 1         | 21    |         | 41   | 46            | 156          | 213          |
| Erlang, 64 B, 64        | 26    |         | 31   | 290           | 670          | 907          |
| Erlang, 4 KiB, 64       | 11.0  |         | 39   | 155           | 119          | 119          |
| Python, 64 B, 1         | 27    | 21      | 9.0  | 16.5          | 65           | 98           |
| Python, 64 B, 64        | 59    | 73      | 9.2  | 13.5          | 102          | 141          |
| Python, 4 KiB, 64       | 46    | 60      | 7.7  | 6.8           | 7.8          | 38           |
| Swift, 64 B, 1          | 128   |         | 61   | 108           | 228          | 366          |
| Swift, 64 B, 64         | 324   |         | 195  | 629           | 1,358        | 2,094        |
| Swift, 4 KiB, 64        | 87    |         | 72   | 242           | 49           | 190          |

`client-stream`:

| Language, size, workers | gRPC  | Connect | TrevRPC QUIC | TrevRPC QMux |
| ----------------------- | ----- | ------- | ------------ | ------------ |
| Go, 64 B, 1             | 353   | 78      | 197          | 329          |
| Go, 64 B, 64            | 1,052 | 88      | 1,134        | 1,162        |
| Go, 4 KiB, 64           | 116   | 64      | 54           | 82           |
| Rust, 64 B, 1           | 607   | 480     | 421          | 562          |
| Rust, 64 B, 64          | 1,359 | 711     | 3,040        | 4,496        |
| Rust, 4 KiB, 64         | 116   | 71      | 143          | 166          |
| Erlang, 64 B, 1         | 24    |         | 143          | 196          |
| Erlang, 64 B, 64        | 33    |         | 802          | 936          |
| Erlang, 4 KiB, 64       | 8.5   |         | 67           | 86           |
| Python, 64 B, 1         | 13.3  | 85      | 54           | 93           |
| Python, 64 B, 64        | 36    | 114     | 72           | 128          |
| Python, 4 KiB, 64       | 21    | 46      | 3.4          | 31           |
| Swift, 64 B, 1          | 126   |         | 29           | 64           |
| Swift, 64 B, 64         | 171   |         | 154          | 504          |
| Swift, 4 KiB, 64        | 59    |         | 30           | 80           |

`bidi`:

| Language, size, workers | gRPC | Connect | TrevRPC QUIC | TrevRPC QMux |
| ----------------------- | ---- | ------- | ------------ | ------------ |
| Go, 64 B, 1             | 16.9 | 16.9    | 10.3         | 18.6         |
| Go, 64 B, 64            | 380  | 84      | 204          | 280          |
| Go, 4 KiB, 64           | 149  | 34      | 48           | 93           |
| Rust, 64 B, 1           | 21   | 20      | 15.4         | 19.5         |
| Rust, 64 B, 64          | 199  | 201     | 190          | 254          |
| Rust, 4 KiB, 64         | 59   | 59      | 113          | 145          |
| Erlang, 64 B, 1         | 6.0  |         | 6.7          | 7.5          |
| Erlang, 64 B, 64        | 16.4 |         | 133          | 120          |
| Erlang, 4 KiB, 64       | 14.0 |         | 45           | 75           |
| Python, 64 B, 1         | 7.2  | 8.0     | 3.0          | 6.1          |
| Python, 64 B, 64        | 24   | 33      | 18.4         | 31           |
| Python, 4 KiB, 64       | 20   | 27      | 3.6          | 18.6         |
| Swift, 64 B, 1          | 5.8  |         | 7.0          | 12.8         |
| Swift, 64 B, 64         | 64   |         | 100          | 189          |
| Swift, 4 KiB, 64        | 38   |         | 26           | 71           |

- **Small streamed messages.** With 64 workers each language's TrevRPC streams more 64-byte `server-stream` messages than its own gRPC and Connect libraries do, over QUIC and QMux alike: Rust over QUIC streams 5.3 million per second against tonic's 3.7 million (1.4 times) and connect-rust's 3.6 million, and uploads 3.0 million `client-stream` messages against tonic's 1.4 million (2.2 times); Go over QUIC streams 2.0 million against grpc-go's 1.5 million (1.35 times), and uploads 1.13 million against 1.05 million. Erlang over QUIC streams 26 times what grpcbox does and uploads 24 times, Swift over QMux 6.5 times grpc-swift's `server-stream` and 2.9 times its `client-stream`, and Python over QUIC 1.7 and 2.0 times grpcio's.
- **Concurrent unary calls.** With 64 workers Rust leads the other libraries: 127k calls per second over QUIC and 166k over QMux, against 60k for tonic, 66k for connect-rust and 68k for REST over HTTP/2, and 136k for REST over HTTP/1.1. In Go grpc-go leads the TrevRPC lanes at 101k, ahead of Go over QMux (89k) and QUIC (73k); REST over HTTP/1.1 carries 106k. With 4 KiB messages Rust over QMux leads every Rust lane (113k against tonic's 34k), and grpc-go every Go one (78k against 44k and 31k).
- **`bidi` round trips.** grpc-go leads Go's lanes with 64 workers (380k round trips against 280k over QMux and 204k over QUIC) and with 4 KiB messages (149k against 93k and 48k). In Rust, TrevRPC over QMux leads with 64-byte messages (254k against 199k for tonic and 201k for connect-rust), Rust over QUIC runs level with them (190k), and with 4 KiB messages Rust over QUIC and QMux carry 1.9 and 2.5 times what they do (113k and 145k against 59k).
- **One worker.** The libraries' lead is wider with one call or stream at a time: grpc-go and tonic upload 353k and 607k messages per second against 329k and 562k for TrevRPC over QMux and 197k and 421k over QUIC, and connect-rust and tonic stream 702k and 698k 64-byte messages against 673k over QMux and 571k over QUIC. The median unary call takes 73 µs over Rust's QUIC and 80 µs over its QMux, against 90 µs for connect-rust and 94 µs for tonic, and 127 µs over Go's QUIC and 84 µs over its QMux, against 96 µs for grpc-go and 148 µs for connect-go. REST over HTTP/1.1 takes 61 µs in Rust and 78 µs in Go.
- **REST.** A pool of 64 HTTP/1.1 connections is the fastest lane of Go's `unary` calls with 64 workers (106k) and of the 4 KiB `server-stream` of Go (240k against 191k for grpc-go and 177k over QMux), Rust (434k against 392k over QUIC) and Swift (242k against 190k): on loopback, where nothing is lost, 64 connections spread the work over more threads than one connection can. One HTTP/2 connection carries the same REST calls at a fraction: 26k unary calls in Go, 68k in Rust.
- **Connect.** In Go it runs on `net/http`'s HTTP/2, as the REST lane does, and both carry 25-26k unary calls with 64 workers against grpc-go's 101k, spending 79-90 µs of CPU per call on the client and as much on the server against grpc-go's 34 and 43 µs ([CPU and memory](#cpu-and-memory)). It is the slowest or second slowest lane in every Go cell with 64 workers, and its `client-stream` stays near 78-88k messages per second whatever the concurrency, since it flushes each streamed message separately. connect-rust runs level with tonic, from 0.9 to 1.1 times its rate in every cell with 64 workers but `client-stream`, where it uploads 711k against 1.36 million.
- **Wire bytes.** Wire bytes per message are within 4% across protocols for 4 KiB messages. At 64 bytes, a Go `server-stream` message costs 74 bytes over QUIC, 83 over gRPC, 86 over Connect, 103 over REST on one HTTP/2 connection and 122 over HTTP/1.1, and a `unary` call with 64 workers 211, 207, 233, 269 and 478 bytes, request and response together.

### CPU and memory

The runner measures what each run costs its client and its server from outside their processes ([`bench/usage.py`](https://trev.zip/llc/TrevRPC/src/branch/main/bench/usage.py)): it reads `/proc` every 0.1 s for the process tree of each, the process it started and everything descended from it, and takes the CPU time and the resident set of each tree in the measured window. Both trees run on the one host, on the same 14 threads, so a cell's CPU time is what its client and its server use together there, in the runtime's own threads, such as garbage collection and TLS, and in the system calls that send and receive; the kernel's softirq work counts against whichever process it interrupts, or against none, so system time is approximate. The Python and Swift clients' servers are the Go ones, and for a browser it would be Chromium's processes. Microseconds of CPU time per message, client and then server, with 64 workers and 64-byte messages:

| Language, scenario      | gRPC          | Connect       | REST           | REST HTTP/1.1 | TrevRPC QUIC  | TrevRPC QMux |
| ----------------------- | ------------- | ------------- | -------------- | ------------- | ------------- | ------------ |
| Go, `unary`             | 34.4 / 43.3   | 90.1 / 93.6   | 79.1 / 80.8    | 54.1 / 47.4   | 32.3 / 50.3   | 25.9 / 42.5  |
| Rust, `unary`           | 70.3 / 53.0   | 58.9 / 37.2   | 66.4 / 40.8    | 40.2 / 25.5   | 38.1 / 42.4   | 22.5 / 26.0  |
| Erlang, `unary`         | 438.8 / 273.8 |               | 153.1 / 152.5  | 114.8 / 143.3 | 100.7 / 130.8 | 98.8 / 112.9 |
| Python, `unary`         | 99.5 / 61.0   | 224.2 / 144.2 | 1218.9 / 161.3 | 2386.4 / 88.8 | 92.7 / 35.1   | 68.2 / 26.0  |
| Swift, `unary`          | 124.9 / 48.5  |               | 178.4 / 141.8  | 180.8 / 68.7  | 152.0 / 61.6  | 59.4 / 34.6  |
| Go, `server-stream`     | 3.3 / 2.3     | 6.6 / 10.5    | 6.6 / 10.2     | 4.6 / 7.8     | 2.3 / 2.8     | 1.9 / 2.6    |
| Rust, `server-stream`   | 0.9 / 0.7     | 0.9 / 0.7     | 3.9 / 12.4     | 2.8 / 7.0     | 1.1 / 1.0     | 0.9 / 0.7    |
| Erlang, `server-stream` | 70.7 / 59.1   |               | 30.1 / 44.3    | 12.2 / 29.6   | 10.2 / 9.7    | 4.5 / 8.8    |
| Python, `server-stream` | 21.5 / 2.4    | 20.5 / 10.2   | 108.1 / 18.1   | 73.2 / 6.4    | 9.7 / 2.7     | 7.1 / 2.5    |
| Swift, `server-stream`  | 6.8 / 2.4     |               | 9.0 / 8.9      | 9.6 / 8.3     | 5.6 / 3.3     | 2.5 / 2.4    |
| Go, `bidi`              | 8.2 / 8.3     | 22.9 / 23.4   |                |               | 17.0 / 15.9   | 12.5 / 12.3  |
| Rust, `bidi`            | 15.6 / 19.1   | 15.9 / 19.5   |                |               | 25.8 / 25.2   | 12.3 / 15.5  |
| Erlang, `bidi`          | 102.7 / 151.5 |               |                |               | 49.4 / 48.4   | 36.0 / 33.7  |
| Python, `bidi`          | 60.9 / 21.6   | 59.1 / 30.2   |                |               | 53.0 / 12.4   | 31.9 / 8.9   |
| Swift, `bidi`           | 51.1 / 10.5   |               |                |               | 64.3 / 27.8   | 23.0 / 12.6  |

Peak resident set in MiB, client and then server, for the same cells (a server's is the largest a sample saw while the client ran):

| Language, scenario      | gRPC     | Connect | REST     | REST HTTP/1.1 | TrevRPC QUIC | TrevRPC QMux |
| ----------------------- | -------- | ------- | -------- | ------------- | ------------ | ------------ |
| Go, `unary`             | 37 / 27  | 30 / 30 | 29 / 30  | 36 / 34       | 36 / 35      | 35 / 37      |
| Rust, `unary`           | 21 / 18  | 22 / 27 | 22 / 36  | 29 / 40       | 29 / 32      | 30 / 94      |
| Erlang, `unary`         | 96 / 81  |         | 99 / 102 | 141 / 132     | 204 / 221    | 106 / 285    |
| Python, `unary`         | 66 / 30  | 65 / 30 | 64 / 31  | 64 / 31       | 60 / 39      | 59 / 38      |
| Swift, `unary`          | 39 / 30  |         | 38 / 32  | 46 / 37       | 48 / 41      | 42 / 44      |
| Go, `server-stream`     | 29 / 28  | 30 / 32 | 28 / 32  | 32 / 35       | 34 / 39      | 34 / 42      |
| Rust, `server-stream`   | 20 / 20  | 23 / 27 | 17 / 36  | 23 / 40       | 28 / 36      | 28 / 94      |
| Erlang, `server-stream` | 98 / 102 |         | 95 / 108 | 170 / 180     | 160 / 223    | 157 / 191    |
| Python, `server-stream` | 67 / 30  | 68 / 32 | 65 / 31  | 64 / 31       | 66 / 40      | 68 / 40      |
| Swift, `server-stream`  | 40 / 31  |         | 39 / 33  | 46 / 38       | 51 / 48      | 38 / 47      |
| Go, `bidi`              | 71 / 30  | 63 / 34 |          |               | 52 / 41      | 56 / 42      |
| Rust, `bidi`            | 29 / 26  | 28 / 36 |          |               | 33 / 121     | 36 / 85      |
| Erlang, `bidi`          | 97 / 100 |         |          |               | 206 / 301    | 177 / 159    |
| Python, `bidi`          | 68 / 31  | 69 / 34 |          |               | 61 / 42      | 62 / 42      |
| Swift, `bidi`           | 45 / 33  |         |          |               | 52 / 49      | 51 / 44      |

- **TrevRPC costs about what the language's gRPC does.** In `unary` calls Go over QUIC spends 32 and 50 µs on the client and the server and over QMux 26 and 43 µs, against grpc-go's 34 and 43; Rust over QUIC spends 38 and 42 µs and over QMux 23 and 26 against tonic's 70 and 53. Streaming 64-byte messages costs a microsecond or three: 0.9-1.1 µs for Rust's clients and tonic alike, 1.9-2.3 µs for Go's TrevRPC against grpc-go's 3.3.
- **The baselines that run behind spend most.** Erlang over QUIC spends 101 µs on the client and 131 on the server for a unary call, against grpcbox's 439 and 274, and Python's httpx 1,219 µs on the client for a REST call over HTTP/2 and 2,386 µs over HTTP/1.1, against grpcio's 100: a whole core's work at 0.4-0.8k calls per second, which is what it carries with 64 workers.
- **Memory.** In these cells Go's clients and servers peak at 27-71 MiB and Rust's at 17-121 (its TrevRPC servers at 32-121 MiB, 94 MiB over QMux in `unary` and `server-stream`), Python's clients at 59-69 MiB and Swift's at 38-52, both against Go servers of 30-49, and Erlang's at 81-301 MiB, TrevRPC's at 106-301 against grpcbox's 81-102. The Android app peaks at 160-300 MiB.

### Erlang

These numbers are of the runtime before it became the [Rust runtime as a NIF](Erlang-Guide.md#the-native-library), and have yet to be measured again. It ran on erlang_quic, which is pure Erlang, and a connection's packets all go through one process. It runs its connections and listeners on OTP's `socket` module wherever erlang_quic finds it (Linux), which sends packets in GSO batches and receives them with GRO, and, since the 2026-12-03 session, on TrevRPC's own releases of erlang_quic and its HTTP libraries (`trevrpc_quic` 3.4.7, [#1207](https://trev.zip/llc/TrevRPC/pulls/1207), [#1219](https://trev.zip/llc/TrevRPC/pulls/1219), [#1222](https://trev.zip/llc/TrevRPC/pulls/1222)). Over QUIC one Erlang stream carries 156k 64-byte `server-stream` messages per second, against Go's 338k, so with one worker it runs at 46-73% of Go over QUIC (the 2026-12-03 session measured 14-16% of it for streams), and with 64 workers at 33% for streams and 65-77% for small unary calls and round trips and uploads. With 4 KiB messages and 64 workers it runs level with Go over QUIC, at 94-125% (`client-stream` 67k messages per second against Go's 54k). Its channel spreads busy calls over up to four connections ([Several QUIC connections](Erlang-Guide.md#several-quic-connections)), and the server runs one process for each.

Over QMux, which is in-tree and runs on OTP's `ssl`, Erlang runs from 0.9 to 1.7 times its QUIC throughput, and at 41-106% of Go over QMux (102-106% with 4 KiB `unary` and `client-stream`, 67% of its 4 KiB `server-stream`), and at 14-52% of Rust over QMux. One call at a time, an Erlang unary call takes 197 µs at the median over QMux and 207 µs over QUIC. Against grpcbox, which runs behind every other gRPC library here (see [Every client against every server](#every-client-against-every-server)), Erlang over QUIC carries 1.1-26 times the messages in every cell, and 8.8 times its unary calls with 64 workers. grpcbox runs with chatterbox's stock flow-control settings, as the other baselines run with their libraries' defaults, and they limit it: its 64 KiB connection window is smaller than one round of 64 workers' 1 KiB messages, the per-frame work in its connection and `ssl` processes caps 1 KiB streaming at about 12-15k messages per second, and `stream_0_coalesce_window_update_time` adds waits of up to 500 ms ([`bench/baseline/erlang/README.md`](https://trev.zip/llc/TrevRPC/src/branch/main/bench/baseline/erlang/README.md)). The baseline carries two patches for races in chatterbox, the rollback that queues a body twice when a send overdraws the connection's window ([tsloughter/chatterbox#39](https://github.com/tsloughter/chatterbox/issues/39)) and the race between senders of one stream, which cast their bytes out of order and roll the stream back over each other's work ([tsloughter/chatterbox#40](https://github.com/tsloughter/chatterbox/issues/40)), which a send lock fixes ([#1284](https://trev.zip/llc/TrevRPC/pulls/1284), closing [#1282](https://trev.zip/llc/TrevRPC/issues/1282)).

Erlang's cells spread more across runs than the others' do, but little: one of its twelve QUIC cells spreads by 16% (4 KiB `server-stream` with 64 workers, 102k to 121k messages per second) and none of its QMux cells by more than 7%. One busy Erlang QUIC connection runs in one process, which caps what it carries ([#798](https://trev.zip/llc/TrevRPC/issues/798)).

### Python

> The Python figures on this page are from before `trevrpc-py` moved from aioquic to the Rust client's transport, and are to be measured again. So are the Android ones, which are from before `trevrpc-kotlin` moved from Cronet to the Rust client: they show Cronet's HTTP/3 and HTTP/2.

The Python client (`trevrpc-py`, on aioquic 1.10 and protobuf-py) runs every worker as a task on one asyncio event loop, which also runs its connections, and has no server, so its cells run against the Go server. aioquic processes every QUIC packet in Python, which caps one event loop at about 30,000 packets per second ([#816](https://trev.zip/llc/TrevRPC/issues/816)): its 4 KiB cells with 64 workers carry 27-33 MB per second, 22,000-28,000 packets of 1,200 bytes. So the Python client runs at 5-37% of Go's client over QUIC: 19-37% with one worker and 5-15% with 64. 4 KiB messages, which take three packets each, suffer most: 3.2-7.8k messages per second with 64 workers. aioquic 1.10 ([#1243](https://trev.zip/llc/TrevRPC/pulls/1243)) runs these cells within 12% below to 3% above what the 2026-12-03 session measured with aioquic before it, so the limit stands.

Over QMux, which runs on asyncio's TLS streams, the kernel and OpenSSL carry the bytes, and the Python client runs 1.4-9.1 times its QUIC throughput: 14.4k unary calls per second with 64 workers against 10.6k, and 38k 4 KiB `server-stream` messages against 7.8k. One call at a time, a unary call takes 224 µs at the median over QMux and 339 µs over QUIC, against 84 µs and 127 µs for Go's client.

Python's own libraries run level with it where the work is unary: grpcio carries 14.5k calls per second with 64 workers, connect-py 9.2k, and TrevRPC over QMux 14.4k and over QUIC 10.6k. TrevRPC streams more small messages (102k `server-stream` messages over QUIC and 141k over QMux against grpcio's 59k and connect-py's 73k), and uploads more over QMux (128k) than grpcio (36k) and connect-py (114k), and over QUIC (72k) more than grpcio but fewer than connect-py. httpx, which carries REST, is the slowest Python lane by far (0.4-0.8k unary calls per second), at 1.2-2.4 ms of CPU per call.

On a link, where the link rather than the client is the limit, the Python client keeps up: on the [lossy links](#lossy-links) its QUIC carries 1.1-1.5 times what the faster of grpcio and connect-py does at about 1% loss and 1.2-2.1 times at about 3%, and on the [access networks](#access-networks) its QUIC runs within 11% of the fastest native lane, except on uploads over Wi-Fi, where it runs 19% behind it. Over a 20 ms round trip without loss, its QUIC streams 18.2k 1 KiB `server-stream` messages per second and 11.3k `client-stream` ones, against 30-32k from Go's, Rust's and Erlang's QUIC clients, since 64 workers' messages are more packets than one event loop handles.

### Swift

> The Swift figures on this page are from before `trevrpc-swift` moved from swift-nio-quic to the Rust client's transport, and are to be measured again.

The Swift client (`trevrpc-swift`, on swift-nio-quic, swift-nio-ssl and swift-protobuf) runs every worker as a task on Swift's global concurrent executor, and its connections on swift-nio's event loops, and has no server, so its cells run against the Go server, as the Python client's do. It runs every scenario and compression mode but `stream-zstd`, and reports no wire bytes, since its connection stats count no bytes received. Its build for these tables is trevrpc-swift at `bf11639c` on swift-network-evolution 0.9.0 with [apple/swift-network-evolution#421](https://github.com/apple/swift-network-evolution/pull/421) applied, the fix of [#1107](https://trev.zip/llc/TrevRPC/issues/1107): without it, swift-nio-quic's read-loop batches lost the immediate acknowledgements, and a Swift QUIC stream carried about 5 MB per second. The fix is merged upstream and unreleased, and no upstream commit that has it builds against swift-nio-quic 0.9.1, because of the `NetworkDuration` change in `2fb283e`. Its figures on emulated links in [Datagram messages](#datagram-messages) and its paced messages under [Access networks](#access-networks) are from a later build, trevrpc-swift at `ef41bb03` with the same upstream fix, against the session's own Go server on the same links: at `bf11639c` a client that sent many datagrams stopped reading its socket, and its calls got no answers ([#1292](https://trev.zip/llc/TrevRPC/issues/1292), fixed in [#1318](https://trev.zip/llc/TrevRPC/pulls/1318)). Its loopback figures in [Datagram messages](#datagram-messages) are from a build later still, with the fix of [#1333](https://trev.zip/llc/TrevRPC/issues/1333), on 2026-12-23 against the same Go server. Swift takes part in every table of this page but [First calls](#first-calls), whose 0-RTT and resumption it does not support ([#1253](https://trev.zip/llc/TrevRPC/issues/1253)), and the 100 Mbit/s link table under [Compression](#compression), which runs only Rust's client next to gRPC and Connect; [Every client against every server](#every-client-against-every-server), from its session of 2026-12-21, ran the stock build, without the fix.

Over QUIC the Swift client carries 41-68% of what Go's client does with one worker and with 64 workers except in uploads of small messages (14-15%): swift-nio-quic runs all of a connection's work on one swift-nio event loop thread, which 64 workers keep busy (opening each stream and attaching its protocol stack, a packet for each write, delivering its events). The client hands the event loop each connection's reads and writes in batches and reads what arrives without waiting to be asked, and, like the Rust and Erlang channels, a Swift channel spreads its QUIC calls over several connections once it starts more than 5,000 calls a second per connection, or its streams crowd one ([#985](https://trev.zip/llc/TrevRPC/issues/985)). With both, 64 workers carry 47.9k unary 64 B calls a second (65% of Go's client), 100k `bidi` round trips (49%) and 1.36 million `server-stream` messages (67%), and one worker 4.4k unary calls and 7.0k round trips (57% and 68%). Its uploads of small messages are the weak spot: one worker sends 29k 64-byte messages per second over QUIC and 64k over QMux, against 197k and 329k for Go's client, and the Swift client's `unreliable-client-stream` with one worker, at 33k, shows the same cost per message ([Datagram messages](#as-fast-as-possible)). Over QMux, where the kernel and BoringSSL carry the bytes, it carries 68-99% of what Go's client does, and more than it with 64 workers streaming (116% and 107% of Go's `server-stream` messages), except in uploads of small messages (19% with one worker, 43% with 64).

The Swift client's QUIC figures outside the loopback tables of [Datagram messages](#datagram-messages) predate the fix of [#1333](https://trev.zip/llc/TrevRPC/issues/1333), which has it read up to 128 packets each time it polls its socket rather than 4, and are low for it. Before and after the fix, on loopback against the same Go server, medians of three runs each, both built with the fix of [#1107](https://trev.zip/llc/TrevRPC/issues/1107) like the tables, 64 workers carry 49.6k and 108k 4 KiB `server-stream` messages per second, 16.1k and 29.9k 4 KiB unary calls, 25.7k and 44.4k 4 KiB `bidi` round trips and 30.0k and 47.4k 4 KiB `client-stream` messages, and with 64-byte messages 1.36 and 1.81 million, 47.8k and 52.2k, 101k and 105k, and 158k and 246k. One worker carries 16.7k and 39.7k 4 KiB `server-stream` messages and 8.3k and 11.9k 4 KiB `client-stream` ones, and about the same otherwise.

The stock build, without the fix of [#1107](https://trev.zip/llc/TrevRPC/issues/1107), stays far slower where late acknowledgements hold its streams back: 64 workers carry 3.95k and 4.96k 4 KiB `server-stream` messages per second before and after the fix of [#1333](https://trev.zip/llc/TrevRPC/issues/1333) and 3.2k and 3.45k 4 KiB `client-stream` ones, and one worker 1.10k and 1.30k, and 0.80k and 1.25k. Elsewhere it ends at about the same rates as the other build, though from a higher start in 4 KiB unary calls and `bidi` round trips: 64 workers carry 20.4k and 31.1k 4 KiB unary calls, 33.9k and 45.0k 4 KiB `bidi` round trips and 166k and 250k 64-byte `client-stream` messages. Its paced streams no longer collapse either: 64 workers at 10,000 messages per second each, which got no echo in time before, get every one, in 4.5 ms at the median.

grpc-swift, the baseline, carries 18.5k unary calls per second with 64 workers, against 47.9k for TrevRPC over QUIC and 78k over QMux; it streams fewer messages than TrevRPC over QUIC with 64 workers (324k `server-stream` messages against 1.36 million), and carries more with 4 KiB messages (87k `server-stream` messages against 49k, 59k `client-stream` against 30k, 38k `bidi` round trips against 26k), and with 64-byte uploads (171k against 154k).

### Node.js

The Node.js client and server (`trevrpc-js`) are JavaScript on the Rust runtime, which carries the connections on threads of its own through a [Node-API addon](JavaScript-Guide.md#nodejs). Interceptors, handlers and the messages' encoding all run on the one JavaScript thread. The figures below come from sessions of their own on the [bench host](#the-bench-host), on 2026-12-30, at `b0ecb08c` (`main` after [#1541](https://trev.zip/llc/TrevRPC/pulls/1541)) on Node.js 26.15, medians of up to three runs unless a table says otherwise. The code is newer than the other tables', and so are the figures of the Rust client and server here, so compare them with each other only.

The baselines are [grpc-js](https://www.npmjs.com/package/@grpc/grpc-js) 1.14.7, with `@grpc/proto-loader`'s messages, and [connect-node](https://www.npmjs.com/package/@connectrpc/connect-node) 2.4.2, with protobuf-es's, which TrevRPC uses too. Both run on Node.js's own `http2` and `tls`, on the JavaScript thread, with their defaults but for what [their README](https://trev.zip/llc/TrevRPC/src/branch/main/bench/baseline/node/README.md#defaults) lists. There is no REST baseline for Node.js. The cells of `--table comparison`, each client against its own server, in thousands of messages per second:

| Scenario, size, workers    | grpc-js | connect-node | TrevRPC QUIC | TrevRPC QMux |
| -------------------------- | ------- | ------------ | ------------ | ------------ |
| `unary`, 64 B, 1           | 3.4     | 1.9          | 7.7          | 8.0          |
| `unary`, 64 B, 64          | 8.7     | 4.0          | 118          | 112          |
| `unary`, 4 KiB, 64         | 7.9     | 5.0          | 75           | 76           |
| `server-stream`, 64 B, 1   | 60      | 52           | 331          | 361          |
| `server-stream`, 64 B, 64  | 191     | 82           | 969          | 949          |
| `server-stream`, 4 KiB, 64 | 56      | 30           | 257          | 275          |
| `client-stream`, 64 B, 1   | 51      | 29           | 272          | 316          |
| `client-stream`, 64 B, 64  | 148     | 68           | 709          | 710          |
| `client-stream`, 4 KiB, 64 | 33      | 21           | 77           | 83           |
| `bidi`, 64 B, 1            | 11.6    | 6.5          | 7.9          | 9.4          |
| `bidi`, 64 B, 64           | 59      | 13.3         | 161          | 126          |
| `bidi`, 4 KiB, 64          | 35      | 14.8         | 96           | 69           |

- **With 64 workers TrevRPC leads both libraries in every cell.** Over QUIC it carries 13.6 times grpc-js's 64-byte unary calls and 30 times connect-node's, about 5 times grpc-js's streamed 64-byte messages in either direction, and 2.7 times its `bidi` round trips. The lead is smallest in 4 KiB uploads, at 2.3 times grpc-js and 3.7 times connect-node.
- **With one worker grpc-js wins `bidi`,** at 11.6k round trips per second against 9.4k over QMux and 7.9k over QUIC: each message crosses between the network threads and the JavaScript thread, and wakes them each time when there are no others to share that with. In the other cells with one worker TrevRPC carries 2.3-6.2 times what grpc-js does.
- **QUIC and QMux** are within 17% of each other, except in `bidi`: with one worker QMux carries 1.2 times as many round trips, and with 64 QUIC 1.3-1.4 times as many.

Microseconds of CPU time per message, client and then server, with 64 workers and 64-byte messages, measured as in [CPU and memory](#cpu-and-memory):

| Scenario        | grpc-js      | connect-node  | TrevRPC QUIC | TrevRPC QMux |
| --------------- | ------------ | ------------- | ------------ | ------------ |
| `unary`         | 123.0 / 56.6 | 207.3 / 127.9 | 20.7 / 21.2  | 19.4 / 20.9  |
| `server-stream` | 5.6 / 3.8    | 11.9 / 14.8   | 2.1 / 2.1    | 1.9 / 1.8    |
| `client-stream` | 6.4 / 5.3    | 16.3 / 15.1   | 2.7 / 2.9    | 2.4 / 2.5    |
| `bidi`          | 11.5 / 8.0   | 50.4 / 39.4   | 14.5 / 14.0  | 14.2 / 14.5  |

A TrevRPC process spends more CPU time than one thread has, since the network's share runs next to JavaScript. That is how its `bidi` over QUIC carries 2.7 times grpc-js's round trips, though each takes 1.3 times the CPU time on the client and 1.8 times on the server. In these cells the clients of all four lanes peak at 128-243 MiB and their servers at 213-319 MiB.

With [structured payloads](#structured-payloads), whose typed fields JavaScript has to encode and decode, that work takes a larger part of each message, and TrevRPC's lead over QUIC with 64 workers shrinks to 2.0-8.0 times grpc-js and 2.0-15.6 times connect-node. With one `bidi` worker, grpc-js lands between QUIC and QMux. Thousands of messages per second, `--table structured`:

| Scenario, size, workers    | grpc-js | connect-node | TrevRPC QUIC | TrevRPC QMux |
| -------------------------- | ------- | ------------ | ------------ | ------------ |
| `unary`, 1 KiB, 1          | 2.8     | 1.8          | 5.8          | 6.3          |
| `unary`, 1 KiB, 64         | 6.1     | 3.1          | 48           | 48           |
| `unary`, 4 KiB, 64         | 4.3     | 3.5          | 15.9         | 16.1         |
| `server-stream`, 1 KiB, 1  | 33      | 34           | 157          | 168          |
| `server-stream`, 1 KiB, 64 | 66      | 45           | 324          | 320          |
| `server-stream`, 4 KiB, 64 | 22      | 21           | 97           | 97           |
| `client-stream`, 1 KiB, 1  | 17.4    | 14.1         | 46           | 47           |
| `client-stream`, 1 KiB, 64 | 24      | 22           | 58           | 58           |
| `client-stream`, 4 KiB, 64 | 6.2     | 7.9          | 15.6         | 15.6         |
| `bidi`, 1 KiB, 1           | 7.1     | 5.2          | 6.8          | 7.5          |
| `bidi`, 1 KiB, 64          | 24      | 12.6         | 54           | 53           |
| `bidi`, 4 KiB, 64          | 8.4     | 6.7          | 16.4         | 15.8         |

Against the Rust client and server, which show what JavaScript costs, in thousands of 64-byte messages per second, over QUIC and then QMux:

| Scenario, workers   | Node.js client, Node.js server | Node.js client, Rust server | Rust client, Node.js server | Rust client, Rust server |
| ------------------- | ------------------------------ | --------------------------- | --------------------------- | ------------------------ |
| `unary`, 1          | 7.7 / 8.0                      | 8.7 / 9.7                   | 9.6 / 10.5                  | 11.7 / 12.7              |
| `unary`, 64         | 118 / 112                      | 91 / 116                    | 100 / 114                   | 153 / 164                |
| `server-stream`, 1  | 331 / 361                      | 418 / 435                   | 426 / 491                   | 606 / 643                |
| `server-stream`, 64 | 969 / 949                      | 697 / 894                   | 930 / 971                   | 5,547 / 6,188            |
| `client-stream`, 1  | 272 / 316                      | 313 / 377                   | 340 / 408                   | 412 / 559                |
| `client-stream`, 64 | 709 / 710                      | 653 / 675                   | 680 / 755                   | 3,756 / 4,434            |
| `bidi`, 1           | 7.9 / 9.4                      | 10.4 / 12.8                 | 10.1 / 11.8                 | 14.0 / 19.4              |
| `bidi`, 64          | 161 / 126                      | 133 / 138                   | 124 / 165                   | 232 / 251                |

- **Calls and round trips** run at 49-77% of Rust's when both ends are Node.js. A median unary call with one worker takes 127 µs over QUIC, against 83 µs between Rust's.
- **Many small streamed messages** are where one JavaScript thread is the limit: a Node.js client or server sends and receives 0.65-0.97 million 64-byte messages per second, whichever the other end is, while Rust's reach 3.8-6.2 million on several threads. With 4 KiB messages and 64 workers they come closer: Rust's client and server carry 397k `server-stream` messages per second over QUIC and 303k over QMux, of which Node.js carries 65% and 91%, and 160k and 158k `client-stream` ones, of which it carries about half.

The [first call](#first-calls) on a new connection, median latency in ms, over links with a 20 ms and a 100 ms round trip:

| Client          | 20 ms: new | 20 ms: resumed | 20 ms: 0-RTT | 100 ms: new | 100 ms: resumed | 100 ms: 0-RTT |
| --------------- | ---------- | -------------- | ------------ | ----------- | --------------- | ------------- |
| TrevRPC Node.js | 41.4       | 41.3           | 21.0         | 203.1       | 202.9           | 102.0         |
| TrevRPC Rust    | 41.0       | 40.9           | 21.0         | 202.3       | 202.3           | 101.2         |
| grpc-js         | 87.0       |                |              | 407.8       |                 |               |
| connect-node    | 64.4       | 63.7           |              | 306.8       | 305.8           |               |

TrevRPC's first call takes two round trips, or one with 0-RTT, as in the other languages, where connect-node takes three and grpc-js four. grpc-js cannot resume a TLS session, and neither library sends early data. In every 0-RTT cell, every call ran from early data.

On a link with a 20 ms round trip and burst loss, as in [Lossy links](#lossy-links), with 64 workers and 1 KiB messages, 10 to a stream, in messages per second. The cells with loss are medians of up to nine runs:

| Scenario, link                 | grpc-js | connect-node | TrevRPC QUIC | TrevRPC QMux |
| ------------------------------ | ------- | ------------ | ------------ | ------------ |
| `unary`, no loss               | 1.5k    | 1.6k         | 3.2k         | 3.2k         |
| `unary`, about 1% loss         | 717     | 696          | 978          | 843          |
| `unary`, about 3% loss         | 350     | 341          | 632          | 436          |
| `server-stream`, no loss       | 1.5k    | 1.6k         | 31.6k        | 31.4k        |
| `server-stream`, about 1% loss | 925     | 944          | 1.2k         | 1.2k         |
| `server-stream`, about 3% loss | 378     | 400          | 768          | 225          |

- **Without loss, flow control holds the libraries back.** Node.js's `http2` gives a connection a window of 64 KiB by default, less than 64 workers have under way, so their unary calls take two round trips and their streams about 20. grpc-js has an option for it: with `grpc-node.flow_control_window` at 1 MiB in the client, its `server-stream` carried 15.2k messages per second, about ten times as many, in a run of 5 s. Its unary calls stayed at 1.5k, as the server's window limits the requests.
- **With loss, every run of TrevRPC over QUIC beat every run of either library.** At the medians it carries 1.3-1.4 times what the faster of them does at about 1% loss, and 1.8-1.9 times at about 3%.
- **The lanes over TCP vary widely at about 3% loss,** where a burst can stall the whole connection: QMux's `server-stream` runs range from 114 to 587 messages per second, grpc-js's from 47 to 548 and connect-node's from 16 to 633, so their order there means little. QUIC's stay within 9% of each other.

### Nim

The Nim client and server (`trevrpc-nim`) run on the Rust runtime too, through a C library whose two network threads carry all connections of the process. Handlers, and the encoding and decoding of messages, run on the one thread of the program's event loop. The figures below come from a session of their own on the [bench host](#the-bench-host), on 2026-12-30, at `7f117d3e` (`main` after [#1544](https://trev.zip/llc/TrevRPC/pulls/1544)) with Nim 2.2.12, medians of up to three runs unless said otherwise, which spread by less than 10% without loss, except where noted. The Rust client and server ran in the same session, so compare the figures with each other only. The page has no gRPC baseline for Nim. The cells of `--table comparison`, each client against its own server, in thousands of messages per second:

| Scenario, size, workers    | Nim QUIC | Nim QMux | Rust QUIC | Rust QMux |
| -------------------------- | -------- | -------- | --------- | --------- |
| `unary`, 64 B, 1           | 8.4      | 9.3      | 12.2      | 12.6      |
| `unary`, 64 B, 64          | 126      | 131      | 153       | 166       |
| `unary`, 4 KiB, 64         | 78       | 91       | 95        | 114       |
| `server-stream`, 64 B, 1   | 426      | 478      | 607       | 636       |
| `server-stream`, 64 B, 64  | 2,256    | 2,406    | 5,574     | 6,226     |
| `server-stream`, 4 KiB, 64 | 314      | 320      | 397       | 313       |
| `client-stream`, 64 B, 1   | 340      | 405      | 411       | 557       |
| `client-stream`, 64 B, 64  | 1,693    | 1,752    | 3,773     | 4,448     |
| `client-stream`, 4 KiB, 64 | 131      | 138      | 162       | 165       |
| `bidi`, 64 B, 1            | 9.0      | 9.8      | 13.7      | 17.7      |
| `bidi`, 64 B, 64           | 162      | 126      | 231       | 250       |
| `bidi`, 4 KiB, 64          | 98       | 70       | 120       | 143       |

- **Calls, round trips and large messages** run at 66-83% of Rust's over QUIC. Over QMux they run at 73-102%, but for `bidi`, at 49-55%.
- **Many small streamed messages** are where one event loop is the limit: with 64 workers, Nim streams 1.7-2.4 million 64-byte messages per second, 39-45% of what Rust does on several threads.

Microseconds of CPU time per message, client and then server, with 64 workers and 64-byte messages, measured as in [CPU and memory](#cpu-and-memory):

| Scenario        | Nim QUIC    | Nim QMux    | Rust QUIC   | Rust QMux   |
| --------------- | ----------- | ----------- | ----------- | ----------- |
| `unary`         | 17.1 / 18.8 | 14.9 / 17.3 | 30.9 / 36.7 | 22.1 / 25.5 |
| `server-stream` | 1.1 / 1.2   | 1.0 / 1.1   | 1.2 / 1.0   | 0.9 / 0.7   |
| `client-stream` | 1.5 / 1.6   | 1.4 / 1.4   | 1.6 / 1.6   | 1.1 / 1.3   |
| `bidi`          | 13.8 / 13.4 | 13.8 / 14.3 | 19.8 / 18.9 | 12.5 / 15.9 |

A Nim process is slower than a Rust one here, but takes no more CPU time over QUIC, save for a server's `server-stream`: it uses 2.2-2.7 cores, where Rust spreads the work over 4.4-6.5. In the cells with 64 workers its client peaks at 16-52 MiB and its server at 13-137 MiB, and Rust's at 26-93 and 36-97 MiB.

With [structured payloads](#structured-payloads), one thread has to encode or decode all of the messages' fields, and falls further behind the more there are in a second. Thousands of messages per second, `--table structured`:

| Scenario, size, workers    | Nim QUIC | Nim QMux | Rust QUIC | Rust QMux |
| -------------------------- | -------- | -------- | --------- | --------- |
| `unary`, 1 KiB, 1          | 8.0      | 8.3      | 9.9       | 11.0      |
| `unary`, 1 KiB, 64         | 109      | 104      | 122       | 134       |
| `unary`, 4 KiB, 64         | 61       | 62       | 75        | 82        |
| `server-stream`, 1 KiB, 1  | 276      | 321      | 254       | 241       |
| `server-stream`, 1 KiB, 64 | 580      | 587      | 1,523     | 1,803     |
| `server-stream`, 4 KiB, 64 | 174      | 170      | 397       | 451       |
| `client-stream`, 1 KiB, 1  | 112      | 101      | 108       | 120       |
| `client-stream`, 1 KiB, 64 | 155      | 124      | 660       | 730       |
| `client-stream`, 4 KiB, 64 | 30       | 28       | 160       | 184       |
| `bidi`, 1 KiB, 1           | 8.5      | 9.5      | 11.6      | 14.7      |
| `bidi`, 1 KiB, 64          | 152      | 98       | 165       | 178       |
| `bidi`, 4 KiB, 64          | 54       | 51       | 91        | 101       |

With one worker, where Rust's encoding is on one thread as well, Nim streams 84-133% of what Rust does. With 64 it carries 33-44% of Rust's `server-stream` messages and 15-24% of its `client-stream` ones. The runs of `client-stream` with 4 KiB over QUIC spread by 22%.

Against the Rust client and server, in thousands of 64-byte messages per second, over QUIC and then QMux:

| Scenario, workers   | Nim client, Nim server | Nim client, Rust server | Rust client, Nim server | Rust client, Rust server |
| ------------------- | ---------------------- | ----------------------- | ----------------------- | ------------------------ |
| `unary`, 1          | 8.4 / 9.3              | 8.8 / 10.2              | 10.5 / 10.9             | 12.2 / 12.6              |
| `unary`, 64         | 126 / 131              | 93 / 145                | 102 / 113               | 153 / 166                |
| `server-stream`, 1  | 426 / 478              | 505 / 523               | 481 / 581               | 607 / 636                |
| `server-stream`, 64 | 2,256 / 2,406          | 2,152 / 2,300           | 2,002 / 2,105           | 5,574 / 6,226            |
| `client-stream`, 1  | 340 / 405              | 385 / 451               | 374 / 439               | 411 / 557                |
| `client-stream`, 64 | 1,693 / 1,752          | 1,329 / 1,385           | 1,719 / 1,843           | 3,773 / 4,448            |
| `bidi`, 1           | 9.0 / 9.8              | 10.9 / 14.3             | 11.2 / 12.7             | 13.7 / 17.7              |
| `bidi`, 64          | 162 / 126              | 132 / 133               | 124 / 162               | 231 / 250                |

The [first call](#first-calls) on a new connection takes as long as Rust's, within 1 ms: a median of 41.1 ms on a link with a 20 ms round trip and 202.9 ms with 100 ms, and with 0-RTT 21.0 and 102.0 ms. Every call of the 0-RTT cells ran from early data. A resumed session without 0-RTT makes no difference to it.

On a link with a 20 ms round trip and burst loss, as in [Lossy links](#lossy-links), with 64 workers and 1 KiB messages, 10 to a stream, in messages per second:

| Scenario, link                 | Nim QUIC | Nim QMux | Rust QUIC | Rust QMux |
| ------------------------------ | -------- | -------- | --------- | --------- |
| `unary`, no loss               | 3.2k     | 3.2k     | 3.2k      | 3.2k      |
| `unary`, about 1% loss         | 943      | 868      | 963       | 902       |
| `unary`, about 3% loss         | 589      | 318      | 593       | 504       |
| `server-stream`, no loss       | 31.7k    | 31.5k    | 31.7k     | 31.7k     |
| `server-stream`, about 1% loss | 1,204    | 1,098    | 1,262     | 996       |
| `server-stream`, about 3% loss | 728      | 138      | 760       | 340       |

There the network is the limit, and Nim is within 5% of Rust over QUIC. Over QMux at about 3% loss the three runs of a cell range up to 2.6-fold, so the differences there mean little.

What the server's check of requests costs, as in [Request validation](#request-validation), in thousands of messages per second and the change from no rules, over QUIC, with each client against its own server. Nim ran again for this after the rest of the session, at `eeb05084`, the branch of [#1553](https://trev.zip/llc/TrevRPC/pulls/1553), which was merged as `cfb27915`, with protovalidate-nim 0.1.1:

| Scenario, size, workers    | Nim, no rules | Nim, standard |   Nim, CEL | Rust, no rules | Rust, standard |  Rust, CEL |
| -------------------------- | ------------: | ------------: | ---------: | -------------: | -------------: | ---------: |
| `unary`, 64 B, 1           |           8.4 |     8.1 (-3%) |  8.2 (-2%) |           11.2 |    10.1 (-10%) | 8.0 (-29%) |
| `unary`, 64 B, 64          |           120 |     123 (+2%) |  123 (+2%) |            149 |     129 (-13%) | 100 (-33%) |
| `unary`, 4 KiB, 1          |           6.5 |     6.5 (-1%) |  6.5 (+1%) |            9.0 |     7.9 (-12%) | 6.5 (-28%) |
| `unary`, 4 KiB, 64         |            76 |      75 (-1%) |   78 (+2%) |             92 |       84 (-9%) |  70 (-23%) |
| `client-stream`, 64 B, 1   |           320 |    257 (-20%) | 256 (-20%) |            369 |     168 (-54%) |  53 (-86%) |
| `client-stream`, 64 B, 64  |         1,266 |    654 (-48%) | 659 (-48%) |          2,784 |   1,159 (-58%) | 436 (-84%) |
| `client-stream`, 4 KiB, 1  |            57 |      56 (-3%) |   56 (-2%) |             65 |       61 (-7%) |  33 (-49%) |
| `client-stream`, 4 KiB, 64 |           121 |    109 (-10%) | 109 (-10%) |            160 |      148 (-8%) | 125 (-22%) |

- **CEL rules cost Nim no more than standard ones,** as [protovalidate-nim](https://trev.zip/llc/protovalidate-nim) compiles both to Nim code. Rust evaluates them while it runs, so with them Nim streams 1.5-4.8 times as many 64-byte messages, though without any rules it streams fewer.
- **A check takes about 0.75 µs** of the event loop for a message of 64 bytes, and 0.5-0.9 µs for one of 4 KiB. That halves the uploads of small messages with 64 workers, and is within the noise for unary calls.
- **The client's own check** costs up to 10% of the 64-byte uploads, and at most 5% elsewhere.

What [reports of calls](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-nim#metrics) cost a Nim server, with both `onCallStarted` and `onCallFinished` adding up numbers, medians of five alternating runs with the Rust client and 64-byte messages: 16% of its unary calls over QUIC with 64 workers (103k to 86k per second) and 18% over QMux, 2-4% with one worker, and 2-4% of the messages of a `client-stream`, which has 100 to a call. A server without these procs reports nothing.

### Android

The Android client (`trevrpc-kotlin`, on Cronet when this was measured) runs in an Android emulator on the bench host: an x86_64 guest under KVM, with a software GPU and QEMU's user-mode networking, which carries the guest's packets over sockets on the host. It calls the Go server over HTTP/3, in the QUIC columns, and over HTTP/2 with QUIC off, in the QMux columns, and runs `unary`, `server-stream`, `client-stream`, `bidi` and `paced` over one connection, without compression, as well as the [validation scenarios](#checking-on-the-client). So its numbers measure the emulator as much as Cronet, and they spread widely between runs over loopback: its three single-worker `unary` runs over HTTP/3 carried 188 to 821 calls per second.

`--table comparison` for the Android client, in thousands of messages per second, next to Go's client against the same server:

| Scenario, size, workers    | Android HTTP/3 | Android HTTP/2 | Go QUIC | Go QMux |
| -------------------------- | -------------- | -------------- | ------- | ------- |
| `unary`, 64 B, 1           | 0.2            | 1.6            | 7.7     | 11.6    |
| `unary`, 64 B, 64          | 2.1            | 4.2            | 73      | 89      |
| `unary`, 4 KiB, 64         | 1.9            | 3.5            | 31      | 44      |
| `server-stream`, 64 B, 1   | 56             | 58             | 338     | 444     |
| `server-stream`, 64 B, 64  | 124            | 168            | 2,038   | 1,812   |
| `server-stream`, 4 KiB, 64 | 16.1           | 24             | 120     | 177     |
| `client-stream`, 64 B, 1   | 5.6            | 6.3            | 197     | 329     |
| `client-stream`, 64 B, 64  | 19.0           | 26             | 1,134   | 1,162   |
| `client-stream`, 4 KiB, 64 | 6.3            | 9.1            | 54      | 82      |
| `bidi`, 64 B, 1            | 2.4            | 0.6            | 10.3    | 18.6    |
| `bidi`, 64 B, 64           | 7.5            | 8.0            | 204     | 280     |
| `bidi`, 4 KiB, 64          | 4.6            | 5.9            | 48      | 93      |

- **Over loopback the emulator is the limit.** Every Android cell runs at 2-23% of Go's client, and its unary calls (0.2-4.2k per second) below Chromium's TrevRPC lanes (2.3-6.0k). A single unary call takes 2.2 ms at the median over HTTP/3 and 0.56 ms over HTTP/2, and an upload of 100 64-byte messages 16-18 ms, about 160-180 µs per message. HTTP/2 runs ahead of HTTP/3 in most cells; a single `bidi` stream over HTTP/2 waits about 1.6 ms per round trip, against 0.4 ms over HTTP/3.
- **On a link the emulator stops mattering.** On the [lossy links](#lossy-links) Cronet's HTTP/3 carries 1.35-1.5 times what the faster of grpc-go and connect-go does at about 1% loss in bursts and 1.7-2.1 times at about 3%, about what Go's QUIC does. Its tails are close to Go's QUIC's: unary p99 of 123 and 212 ms at about 1% and 3%, against 122 and 268 ms, and `bidi` of 141 and 206 ms, against 113 and 203. Its HTTP/2 runs about level with the baselines (0.8-1.1 times). On the [access networks](#access-networks) Cronet's HTTP/3 stays within 6% of the fastest native lane on `bidi` and on downloads while driving and on 5G, and falls behind on uploads (69-85% of the fastest lane), on unary calls on every profile but 5G (85-92%), and on downloads over Wi-Fi, where it carries 4.8k messages per second against 6.9-7.6k (4.0k against 5.8-6.2k while roaming); on LTE a unary call takes 134 ms at the median against 118-123 ms.

## Structured payloads

Every other table on this page sends one string per message, which Protobuf writes as a tag, a length and a copy of its bytes, about the cheapest work a codec can do. The `structured` payload sends the same log records as the [`records`](#compression) payload, but as typed fields: a `LogRecord` message per record, with a timestamp, five strings and three numbers, so that encoding and decoding real data is part of the measurement. A message holds the whole records that fit in its size as `records` text: five at 1 KiB, which Protobuf encodes in 483 bytes, and about 21 at 4 KiB, in 2,025. Each cell runs twice, on `structured` and on `records`, the same records as one string of 1,024 or 4,096 bytes, so that each cell shows its share of the `records` rate, which tells what the fields cost each client next to carrying the same data as text (see [`bench/README.md`](https://trev.zip/llc/TrevRPC/src/branch/main/bench/README.md#structured)).

`--table structured` comes from the same session as the other tables, with the same settings. Thousands of messages per second, one table per scenario, with each cell's share of its `records` rate in parentheses; the columns are the same as in [Comparison with gRPC and Connect](#comparison-with-grpc-and-connect), each language's libraries against its TrevRPC client. The Android client ran only the `structured` payload, which its table shows without shares.

`unary`:

| Language, size, workers | gRPC       | Connect     | REST        | REST HTTP/1.1 | TrevRPC QUIC | TrevRPC QMux |
| ----------------------- | ---------- | ----------- | ----------- | ------------- | ------------ | ------------ |
| Go, 1 KiB, 1            | 9.0 (90%)  | 6.0 (96%)   | 5.4 (97%)   | 8.3 (95%)     | 6.6 (92%)    | 9.2 (89%)    |
| Go, 1 KiB, 64           | 76 (83%)   | 22 (104%)   | 17.8 (100%) | 60 (100%)     | 51 (89%)     | 64 (102%)    |
| Go, 4 KiB, 64           | 55 (73%)   | 16.9 (107%) | 10.6 (97%)  | 26 (87%)      | 32 (108%)    | 40 (95%)     |
| Rust, 1 KiB, 1          | 7.6 (91%)  | 9.1 (97%)   | 8.0 (97%)   | 12.1 (91%)    | 10.9 (92%)   | 11.2 (94%)   |
| Rust, 1 KiB, 64         | 41 (102%)  | 47 (105%)   | 45 (102%)   | 102 (94%)     | 101 (93%)    | 135 (92%)    |
| Rust, 4 KiB, 64         | 36 (109%)  | 41 (111%)   | 35 (101%)   | 62 (84%)      | 70 (86%)     | 84 (76%)     |
| Erlang, 1 KiB, 1        | 2.1 (94%)  |             | 2.9 (105%)  | 3.6 (102%)    | 3.3 (94%)    | 3.4 (91%)    |
| Erlang, 1 KiB, 64       | 6.0 (100%) |             | 7.9 (102%)  | 26 (107%)     | 30 (92%)     | 26 (85%)     |
| Erlang, 4 KiB, 64       | 4.9 (90%)  |             | 5.2 (114%)  | 12.3 (111%)   | 13.8 (93%)   | 13.8 (82%)   |
| Python, 1 KiB, 1        | 2.5 (95%)  | 2.0 (96%)   | 0.6 (97%)   | 0.8 (98%)     | 1.9 (95%)    | 2.6 (96%)    |
| Python, 1 KiB, 64       | 4.7 (92%)  | 4.1 (96%)   | 0.7 (99%)   | 0.4 (99%)     | 4.0 (104%)   | 4.8 (92%)    |
| Python, 4 KiB, 64       | 1.8 (89%)  | 1.7 (89%)   | 0.5 (103%)  | 0.3 (99%)     | 1.5 (105%)   | 1.8 (89%)    |
| Swift, 1 KiB, 1         | 2.7 (93%)  |             | 2.8 (88%)   | 4.3 (82%)     | 4.2 (97%)    | 6.9 (93%)    |
| Swift, 1 KiB, 64        | 17.6 (98%) |             | 7.9 (97%)   | 31 (86%)      | 38 (118%)    | 61 (98%)     |
| Swift, 4 KiB, 64        | 16.0 (98%) |             | 7.0 (98%)   | 15.8 (70%)    | 19.0 (118%)  | 38 (96%)     |

`server-stream`:

| Language, size, workers | gRPC         | Connect      | REST        | REST HTTP/1.1 | TrevRPC QUIC | TrevRPC QMux |
| ----------------------- | ------------ | ------------ | ----------- | ------------- | ------------ | ------------ |
| Go, 1 KiB, 1            | 195 (68%)    | 50 (92%)     | 48 (97%)    | 76 (95%)      | 124 (72%)    | 146 (62%)    |
| Go, 1 KiB, 64           | 590 (112%)   | 200 (133%)   | 134 (111%)  | 332 (95%)     | 461 (118%)   | 513 (97%)    |
| Go, 4 KiB, 64           | 250 (128%)   | 81 (143%)    | 52 (103%)   | 119 (90%)     | 140 (115%)   | 183 (102%)   |
| Rust, 1 KiB, 1          | 219 (56%)    | 300 (76%)    | 109 (103%)  | 88 (107%)     | 254 (82%)    | 236 (51%)    |
| Rust, 1 KiB, 64         | 1,215 (176%) | 1,248 (158%) | 111 (103%)  | 558 (101%)    | 1,493 (113%) | 1,810 (157%) |
| Rust, 4 KiB, 64         | 315 (140%)   | 319 (143%)   | 88 (98%)    | 247 (91%)     | 388 (100%)   | 451 (145%)   |
| Erlang, 1 KiB, 1        | 18.2 (56%)   |              | 30 (115%)   | 33 (109%)     | 67 (87%)     | 89 (70%)     |
| Erlang, 1 KiB, 64       | 19.8 (62%)   |              | 27 (120%)   | 146 (117%)    | 330 (85%)    | 329 (101%)   |
| Erlang, 4 KiB, 64       | 14.0 (127%)  |              | 10.8 (173%) | 56 (112%)     | 111 (94%)    | 121 (100%)   |
| Python, 1 KiB, 1        | 25 (102%)    | 18.7 (88%)   | 7.7 (96%)   | 13.6 (95%)    | 29 (123%)    | 57 (80%)     |
| Python, 1 KiB, 64       | 47 (96%)     | 49 (80%)     | 7.2 (92%)   | 11.1 (99%)    | 33 (138%)    | 56 (76%)     |
| Python, 4 KiB, 64       | 35 (92%)     | 24 (50%)     | 5.6 (84%)   | 6.4 (110%)    | 9.5 (125%)   | 17.3 (46%)   |
| Swift, 1 KiB, 1         | 94 (88%)     |              | 29 (70%)    | 32 (61%)      | 90 (156%)    | 159 (73%)    |
| Swift, 1 KiB, 64        | 243 (127%)   |              | 133 (84%)   | 171 (62%)     | 331 (188%)   | 717 (118%)   |
| Swift, 4 KiB, 64        | 129 (145%)   |              | 47 (61%)    | 54 (54%)      | 89 (181%)    | 256 (140%)   |

`client-stream`:

| Language, size, workers | gRPC       | Connect    | TrevRPC QUIC | TrevRPC QMux |
| ----------------------- | ---------- | ---------- | ------------ | ------------ |
| Go, 1 KiB, 1            | 84 (77%)   | 46 (92%)   | 54 (95%)     | 72 (67%)     |
| Go, 1 KiB, 64           | 384 (133%) | 71 (98%)   | 237 (150%)   | 277 (116%)   |
| Go, 4 KiB, 64           | 151 (134%) | 61 (102%)  | 67 (132%)    | 95 (120%)    |
| Rust, 1 KiB, 1          | 90 (41%)   | 82 (93%)   | 114 (74%)    | 121 (55%)    |
| Rust, 1 KiB, 64         | 488 (113%) | 104 (103%) | 634 (109%)   | 745 (118%)   |
| Rust, 4 KiB, 64         | 136 (117%) | 70 (102%)  | 159 (116%)   | 187 (118%)   |
| Erlang, 1 KiB, 1        | 11.2 (91%) |            | 10.9 (100%)  | 12.7 (90%)   |
| Erlang, 1 KiB, 64       | 12.7 (96%) |            | 77 (90%)     | 91 (93%)     |
| Erlang, 4 KiB, 64       | 7.1 (133%) |            | 21 (86%)     | 24 (84%)     |
| Python, 1 KiB, 1        | 4.8 (97%)  | 7.2 (97%)  | 5.8 (110%)   | 7.0 (93%)    |
| Python, 1 KiB, 64       | 5.3 (92%)  | 7.3 (93%)  | 5.9 (107%)   | 7.4 (89%)    |
| Python, 4 KiB, 64       | 1.9 (87%)  | 2.0 (86%)  | 1.8 (101%)   | 2.1 (87%)    |
| Swift, 1 KiB, 1         | 61 (82%)   |            | 18.1 (100%)  | 37 (83%)     |
| Swift, 1 KiB, 64        | 125 (117%) |            | 105 (133%)   | 239 (143%)   |
| Swift, 4 KiB, 64        | 73 (124%)  |            | 46 (155%)    | 88 (112%)    |

`bidi`:

| Language, size, workers | gRPC       | Connect    | TrevRPC QUIC | TrevRPC QMux |
| ----------------------- | ---------- | ---------- | ------------ | ------------ |
| Go, 1 KiB, 1            | 13.0 (87%) | 13.0 (90%) | 8.7 (92%)    | 13.3 (79%)   |
| Go, 1 KiB, 64           | 173 (71%)  | 57 (115%)  | 114 (98%)    | 150 (89%)    |
| Go, 4 KiB, 64           | 85 (63%)   | 38 (120%)  | 54 (116%)    | 66 (76%)     |
| Rust, 1 KiB, 1          | 16.1 (86%) | 16.3 (92%) | 12.6 (86%)   | 15.1 (89%)   |
| Rust, 1 KiB, 64         | 79 (102%)  | 78 (101%)  | 136 (89%)    | 182 (90%)    |
| Rust, 4 KiB, 64         | 64 (112%)  | 65 (115%)  | 84 (82%)     | 102 (77%)    |
| Erlang, 1 KiB, 1        | 3.9 (90%)  |            | 4.1 (87%)    | 4.4 (91%)    |
| Erlang, 1 KiB, 64       | 10.5 (86%) |            | 43 (85%)     | 41 (79%)     |
| Erlang, 4 KiB, 64       | 8.6 (89%)  |            | 16.8 (92%)   | 17.7 (85%)   |
| Python, 1 KiB, 1        | 3.5 (93%)  | 3.7 (93%)  | 2.0 (97%)    | 3.2 (93%)    |
| Python, 1 KiB, 64       | 5.6 (91%)  | 6.0 (87%)  | 4.8 (103%)   | 5.9 (89%)    |
| Python, 4 KiB, 64       | 1.9 (88%)  | 1.9 (84%)  | 1.6 (103%)   | 1.9 (86%)    |
| Swift, 1 KiB, 1         | 5.8 (101%) |            | 6.2 (93%)    | 10.6 (87%)   |
| Swift, 1 KiB, 64        | 57 (100%)  |            | 77 (119%)    | 134 (105%)   |
| Swift, 4 KiB, 64        | 44 (118%)  |            | 37 (134%)    | 64 (91%)     |

The Android client, next to Go's client against the same server, for which it has no `records` cells to take shares of:

| Scenario, size, workers    | Android HTTP/3 | Android HTTP/2 | Go QUIC    | Go QMux    |
| -------------------------- | -------------- | -------------- | ---------- | ---------- |
| `unary`, 1 KiB, 1          | 0.2            | 1.5            | 6.6 (92%)  | 9.2 (89%)  |
| `unary`, 1 KiB, 64         | 1.8            | 3.9            | 51 (89%)   | 64 (102%)  |
| `unary`, 4 KiB, 64         | 1.7            | 3.3            | 32 (108%)  | 40 (95%)   |
| `server-stream`, 1 KiB, 1  | 31             | 30             | 124 (72%)  | 146 (62%)  |
| `server-stream`, 1 KiB, 64 | 67             | 73             | 461 (118%) | 513 (97%)  |
| `server-stream`, 4 KiB, 64 | 26             | 31             | 140 (115%) | 183 (102%) |
| `client-stream`, 1 KiB, 1  | 4.0            | 4.1            | 54 (95%)   | 72 (67%)   |
| `client-stream`, 1 KiB, 64 | 13.4           | 15.1           | 237 (150%) | 277 (116%) |
| `client-stream`, 4 KiB, 64 | 7.7            | 9.1            | 67 (132%)  | 95 (120%)  |
| `bidi`, 1 KiB, 1           | 2.0            | 0.6            | 8.7 (92%)  | 13.3 (79%) |
| `bidi`, 1 KiB, 64          | 6.8            | 7.0            | 114 (98%)  | 150 (89%)  |
| `bidi`, 4 KiB, 64          | 5.0            | 5.8            | 54 (116%)  | 66 (76%)   |

- **What the fields cost.** One worker at a time, where encoding and decoding take a share of each call, the fields cost most where the messages stream: Go's client and server stream 72% as many 1 KiB `server-stream` messages over QUIC and 62% over QMux as on `records`, Rust's 82% and 51%, grpc-go 68% and tonic 56%; uploads cost the most in Rust, at 74% over QUIC, 55% over QMux and 41% over tonic. Unary calls and `bidi` round trips, which wait on the round trip more than on the codec, keep 79-97% over TrevRPC, whichever language.
- **What fewer bytes save.** A structured message is half the size of the same records as text, so with 64 workers, where the connection's bytes are the limit, most clients carry more messages than on `records`: Rust over QMux carries 145-157% of its downloaded ones and over QUIC 100-113%, tonic and connect-rust 140-176%, Go over QUIC 115-150% of its streamed ones, grpc-go 112-134% and connect-go 98-143%. 64 workers' unary calls and round trips run closer to their `records` rates (76-134% over TrevRPC), since each waits for its reply.
- **Rust leads with 64 workers.** It streams 1.49 million 1 KiB messages per second over QUIC and 1.81 million over QMux, against tonic's 1.22 million and connect-rust's 1.25 million, uploads 634k and 745k against tonic's 488k, runs 101k and 135k unary calls against 41k and 47k (REST over HTTP/1.1 carries 102k), and 136k and 182k round trips against 79k and 78k. Go's client runs behind grpc-go in every 64-worker cell here, over QMux closest (84-87% of its 1 KiB `unary`, `server-stream` and `bidi`, 72% of its 1 KiB uploads, and 63-78% at 4 KiB).
- **Erlang, Python and Swift.** Erlang's client and server, which encode with gpb, keep 79-101% in every 64-worker cell, more evenly than the others, since there the fields' cost and the smaller messages' saving come close. Python's client over QUIC, limited by the packets it handles in Python, carries 101-138% of `records`, and over QMux, where decoding is the limit, 46-92%. Swift's QUIC downloads carry 181-188% of their `records` rate with 64 workers: they stop at about 180-200 MB per second whatever the message, which `records` messages reach at half the messages per second of `structured` ones.
- **REST.** Its bodies are JSON either way, objects in an array against one string, and keep 84-120% of their `records` rates in nearly every cell. The exceptions are Swift's AsyncHTTPClient, whose `server-stream` cells keep 54-62% of `records` over HTTP/1.1 in every cell and 61-70% over HTTP/2 with 1 worker or 4 KiB, and whose unary calls over HTTP/1.1 keep 70-82% with 1 worker or 4 KiB, and the 4 KiB `server-stream` of Erlang's cowboy over HTTP/2 (173%).
- **Not noise.** grpc-go's `bidi` with 64 workers carries 173k round trips of 1 KiB here and 212k in the [compression table](#structured-payloads-compressed)'s uncompressed run of the same cell, as it did in the structured session of 2026-12-20 (172k and 210k): the difference between the two tables reproduces, and its cause is not known. The share shown above for that cell, 71% of `records`, is this table's own.

## Every client against every server

A client of one language often talks to a server of another, and a framework's numbers against its own server say little about that: a Swift app with a Rust backend gets what grpc-swift does against tonic, or what TrevRPC's Swift client does against the Rust server. `--table pairs` runs every client against every server: the TrevRPC clients against the Go, Rust and Erlang servers over QUIC and QMux, and every baseline's gRPC, Connect and REST clients against every baseline server of their protocol. It uses the [structured](#structured-payloads) payload at 1 KiB (five records), with one worker and 64, without compression. A cell whose compression mode the server's library does not have is skipped, as grpcbox has no zstd, but this table runs none.

These tables come from a session of its own on the [bench host](#the-bench-host), on 2026-12-21, which took 1 hour 9 minutes with `--repeat 3 --tolerance 3`, with the same settings as the others but newer code (`main` after [#1279](https://trev.zip/llc/TrevRPC/pulls/1279), with the Go and Python gRPC clients accepting only their compression mode's encoding), so compare their cells with each other rather than with the other tables; their home pairs, such as Go → Go, ran again here. The Swift client is the stock build ([#1107](https://trev.zip/llc/TrevRPC/issues/1107)), and the Android client did not run. Every pair of libraries interoperated, on every cell; one call of grpcbox's `client-stream` to its own server failed in one run of three ([#1282](https://trev.zip/llc/TrevRPC/issues/1282)), and the other two kept the cell. The one pairing that needed a change was gun's HTTP/2 against the Go and Rust servers, whose calls took 40 ms each until the Erlang baseline set `TCP_NODELAY` on gun's sockets ([`bench/baseline/erlang/README.md`](https://trev.zip/llc/TrevRPC/src/branch/main/bench/baseline/erlang/README.md#rest)).

Thousands of messages per second. Rows are client → server, by language; the gRPC, Connect and REST columns are each language's baseline (grpc-go, tonic, grpcbox, grpcio and grpc-swift for gRPC; connect-go, connect-rust and connect-py for Connect; `net/http`, axum and reqwest, cowboy and gun, httpx, and AsyncHTTPClient for REST), and a language without a Connect library has an empty Connect cell. REST runs only `unary` and `server-stream`, over HTTP/2 on one connection and over HTTP/1.1 with a pool of 64. The tables leave out `server-stream`, `client-stream` and `bidi` with one worker.

`unary`, 1 worker:

| Client → server | gRPC | Connect | REST | REST HTTP/1.1 | TrevRPC QUIC | TrevRPC QMux |
| --------------- | ---- | ------- | ---- | ------------- | ------------ | ------------ |
| Go → Go         | 9.1  | 5.9     | 5.3  | 8.3           | 6.6          | 9.3          |
| Go → Rust       | 9.3  | 7.8     | 7.5  | 9.9           | 8.2          | 10.7         |
| Go → Erlang     | 3.6  |         | 3.6  | 5.2           | 4.9          | 5.8          |
| Rust → Go       | 7.7  | 6.8     | 5.6  | 9.9           | 9.0          | 12.7         |
| Rust → Rust     | 7.4  | 9.0     | 8.0  | 12.3          | 10.2         | 11.1         |
| Rust → Erlang   | 3.4  |         | 3.9  | 5.8           | 6.0          | 6.1          |
| Erlang → Go     | 2.4  |         | 3.4  | 4.9           | 3.6          | 4.1          |
| Erlang → Rust   | 2.8  |         | 4.4  | 5.4           | 4.3          | 4.7          |
| Erlang → Erlang | 2.2  |         | 2.9  | 3.7           | 3.3          | 3.4          |
| Python → Go     | 2.5  | 2.0     | 0.6  | 0.8           | 1.9          | 2.6          |
| Python → Rust   | 2.6  | 2.0     | 0.7  | 0.8           | 2.0          | 2.8          |
| Python → Erlang | 1.8  |         | 0.6  | 0.8           | 1.8          | 2.3          |
| Swift → Go      | 2.6  |         | 2.8  | 4.3           | 4.2          | 6.8          |
| Swift → Rust    | 2.7  |         | 3.4  | 4.4           | 4.3          | 6.3          |
| Swift → Erlang  | 2.1  |         | 2.3  | 2.9           | 3.3          | 4.4          |

`unary`, 64 workers:

| Client → server | gRPC | Connect | REST | REST HTTP/1.1 | TrevRPC QUIC | TrevRPC QMux |
| --------------- | ---- | ------- | ---- | ------------- | ------------ | ------------ |
| Go → Go         | 76   | 22      | 17.4 | 60            | 51           | 64           |
| Go → Rust       | 49   | 23      | 19.1 | 78            | 40           | 93           |
| Go → Erlang     | 8.1  |         | 8.0  | 36            | 39           | 48           |
| Rust → Go       | 44   | 24      | 19.5 | 80            | 86           | 73           |
| Rust → Rust     | 42   | 46      | 45   | 103           | 100          | 134          |
| Rust → Erlang   | 8.2  |         | 8.4  | 43            | 58           | 53           |
| Erlang → Go     | 8.2  |         | 8.7  | 32            | 33           | 35           |
| Erlang → Rust   | 8.9  |         | 10.8 | 39            | 40           | 42           |
| Erlang → Erlang | 6.1  |         | 8.0  | 26            | 29           | 26           |
| Python → Go     | 4.7  | 4.1     | 0.7  | 0.4           | 4.0          | 4.8          |
| Python → Rust   | 4.7  | 4.3     | 0.7  | 0.4           | 3.9          | 4.7          |
| Python → Erlang | 4.7  |         | 0.7  | 0.4           | 3.8          | 4.8          |
| Swift → Go      | 17.4 |         | 7.7  | 31            | 46           | 61           |
| Swift → Rust    | 17.6 |         | 8.6  | 37            | 46           | 76           |
| Swift → Erlang  | 8.4  |         | 7.1  | 22            | 37           | 43           |

`server-stream`, 64 workers:

| Client → server | gRPC  | Connect | REST | REST HTTP/1.1 | TrevRPC QUIC | TrevRPC QMux |
| --------------- | ----- | ------- | ---- | ------------- | ------------ | ------------ |
| Go → Go         | 621   | 200     | 133  | 328           | 461          | 514          |
| Go → Rust       | 1,032 | 232     | 98   | 367           | 542          | 621          |
| Go → Erlang     | 40    |         | 27   | 163           | 192          | 336          |
| Rust → Go       | 599   | 304     | 189  | 481           | 1,050        | 902          |
| Rust → Rust     | 1,198 | 1,251   | 110  | 549           | 1,487        | 1,829        |
| Rust → Erlang   | 49    |         | 28   | 197           | 223          | 385          |
| Erlang → Go     | 29    |         | 159  | 274           | 586          | 615          |
| Erlang → Rust   | 274   |         | 102  | 297           | 832          | 752          |
| Erlang → Erlang | 23    |         | 27   | 145           | 329          | 330          |
| Python → Go     | 47    | 48      | 7.4  | 11.0          | 33           | 57           |
| Python → Rust   | 48    | 73      | 7.2  | 11.1          | 33           | 57           |
| Python → Erlang | 38    |         | 7.1  | 10.6          | 23           | 50           |
| Swift → Go      | 245   |         | 136  | 169           | 172          | 728          |
| Swift → Rust    | 502   |         | 107  | 184           | 114          | 1,140        |
| Swift → Erlang  | 42    |         | 24   | 106           | 144          | 351          |

`client-stream`, 64 workers:

| Client → server | gRPC | Connect | TrevRPC QUIC | TrevRPC QMux |
| --------------- | ---- | ------- | ------------ | ------------ |
| Go → Go         | 387  | 71      | 236          | 277          |
| Go → Rust       | 371  | 71      | 268          | 328          |
| Go → Erlang     | 30   |         | 179          | 230          |
| Rust → Go       | 429  | 103     | 452          | 341          |
| Rust → Rust     | 485  | 104     | 627          | 732          |
| Rust → Erlang   | 177  |         | 368          | 384          |
| Erlang → Go     | 42   |         | 84           | 94           |
| Erlang → Rust   | 44   |         | 89           | 102          |
| Erlang → Erlang | 11.7 |         | 77           | 91           |
| Python → Go     | 5.3  | 7.1     | 5.9          | 7.3          |
| Python → Rust   | 5.4  | 7.3     | 5.9          | 7.3          |
| Python → Erlang | 5.4  |         | 5.9          | 7.3          |
| Swift → Go      | 124  |         | 44           | 242          |
| Swift → Rust    | 123  |         | 68           | 243          |
| Swift → Erlang  | 32   |         | 79           | 193          |

`bidi`, 64 workers:

| Client → server | gRPC | Connect | TrevRPC QUIC | TrevRPC QMux |
| --------------- | ---- | ------- | ------------ | ------------ |
| Go → Go         | 172  | 58      | 113          | 151          |
| Go → Rust       | 80   | 56      | 73           | 161          |
| Go → Erlang     | 17.9 |         | 70           | 79           |
| Rust → Go       | 82   | 72      | 122          | 165          |
| Rust → Rust     | 78   | 79      | 134          | 183          |
| Rust → Erlang   | 21   |         | 90           | 90           |
| Erlang → Go     | 16.2 |         | 48           | 49           |
| Erlang → Rust   | 18.0 |         | 53           | 49           |
| Erlang → Erlang | 15.2 |         | 43           | 42           |
| Python → Go     | 5.5  | 5.9     | 4.8          | 5.8          |
| Python → Rust   | 5.5  | 6.1     | 4.7          | 5.8          |
| Python → Erlang | 5.5  |         | 4.7          | 5.8          |
| Swift → Go      | 57   |         | 85           | 133          |
| Swift → Rust    | 56   |         | 86           | 141          |
| Swift → Erlang  | 18.8 |         | 69           | 87           |

- **The server can matter more than the protocol.** grpcbox's server holds every gRPC client to 4.7-8.4k unary calls per second with 64 workers and 23-49k `server-stream` messages, whatever the client's language, while the same clients run 29-58k unary calls against TrevRPC's Erlang server over QUIC and stream 144-385k messages over QUIC or QMux (Python aside). Against the Go and Rust servers, grpc-go's and tonic's clients run 42-76k unary calls.
- **Swift.** A Swift app calling a Rust server makes 17.6k unary calls per second with grpc-swift at 64 workers, 8.6k with AsyncHTTPClient over HTTP/2 and 37k over its HTTP/1.1 pool, and 46k with TrevRPC over QUIC and 76k over QMux; against the Go server the same columns read 17.4k, 7.7k, 31k, 46k and 61k. grpc-swift streams more from servers that send fast (502k messages from tonic) than TrevRPC's Swift client does over QUIC (114k, [#1107](https://trev.zip/llc/TrevRPC/issues/1107)), but not over QMux (1.14 million).
- **REST over HTTP/1.1.** With 64 workers, a pool of 64 HTTP/1.1 connections, one per worker, runs more unary calls than one HTTP/2 connection carrying gRPC against the Rust server: 78k from Go's client against 49k over gRPC, and 103k from Rust's against 42k. Over one HTTP/2 connection, the same REST calls run 19k and 45k.
- **Python.** The client is the limit: grpcio, connect-py and TrevRPC's Python client run 3.8-4.8k unary calls with 64 workers against every server, and httpx 0.4-0.7k.
- **Pairings that run slow.** grpcbox's client streams 29k messages per second from grpc-go's server, with 64 workers or one, against 274k (64 workers) and 103k (one) from tonic's. chatterbox, its HTTP/2 library, answers every DATA frame with a `WINDOW_UPDATE` of its own, and grpc-go sends each message in a frame of its own where tonic packs many into each, so the client does a write per message ([#1281](https://trev.zip/llc/TrevRPC/issues/1281)). grpc-go's client, which streamed from tonic at a fraction of its own server's rate in an earlier run of this table, now gets 1.03 million messages per second from it with 64 workers, against 621k from grpc-go: that run's Go → Rust, Go → Erlang and Python → Rust gRPC cells were gzipped, since grpc-go's client accepted every compressor its process had registered and grpcio's deflate and gzip, and tonic and grpcbox compress responses with any encoding a client accepts. Both clients now accept only their compression mode's encoding ([#1280](https://trev.zip/llc/TrevRPC/issues/1280)).
- **TrevRPC.** Every TrevRPC client runs against every server, and Rust's client runs the most unary calls against each: 86k per second against the Go server over QUIC, ahead of Go's own client (51k), and 58k against the Erlang server.

## Browsers

`--browser chromium` runs the browser client in Chromium, next to connect-web and gRPC-Web, which call a connect-go server through `fetch`, and plain JSON, which calls a `net/http` handler with `encoding/json` on the same server (see [`bench/README.md`](https://trev.zip/llc/TrevRPC/src/branch/main/bench/README.md#browsers)). Each cell opens a page in headless Chromium whose workers share one channel, or one connect-web transport; every run first checks that it runs over its lane: the channel's transport, or the HTTP version of a first call. `fetch` cannot stream a request, so connect-web, gRPC-Web and JSON run `unary` and `server-stream` only.

The JSON lanes are what most web apps do: the page posts `JSON.stringify` of the request and reads `response.json()`, and `server-stream` answers with newline-delimited JSON, one line per message, which the page parses as the body arrives. They carry Echo's fields, `{"message": ...}`, and compress nothing, as connect-web and gRPC-Web here do not.

The numbers measure the browser as much as the protocol: Chromium's network service runs in a process of its own, every message crosses into the page, and the client runs on the page's one JavaScript thread. Browsers expose no byte counts, so there are no wire bytes here, and the page is cross-origin isolated so that its timers resolve to 5 µs. The browser client encodes and decodes with the message codecs that [`protoc-gen-trevrpc-js`](JavaScript-Guide.md#message-codecs) generates.

`--table browser` on the [bench host](#the-bench-host), in thousands of messages per second: the native clients over QUIC and connect-go's client for reference, each against its own server (Python, Swift and Android against the Go server), then Chromium's lanes, TrevRPC's against the Go server:

| Scenario, size, workers    | Go QUIC | Rust QUIC | Erlang QUIC | Python QUIC | Swift QUIC | Android HTTP/3 | connect-go | WebTransport | WebSocket | connect-web | connect-web, HTTP/3 | gRPC-Web | JSON | JSON, HTTP/3 |
| -------------------------- | ------- | --------- | ----------- | ----------- | ---------- | -------------- | ---------- | ------------ | --------- | ----------- | ------------------- | -------- | ---- | ------------ |
| `unary`, 64 B, 1           | 7.7     | 13.1      | 4.7         | 2.8         | 4.3        | 0.3            | 6.6        | 2.8          | 4.5       | 0.7         | 1.0                 | 0.7      | 0.8  | 1.2          |
| `unary`, 64 B, 64          | 73      | 126       | 56          | 10.6        | 48         | 2.1            | 25         | 4.9          | 6.0       | 1.4         | 1.7                 | 1.4      | 1.5  | 2.1          |
| `unary`, 4 KiB, 1          | 5.4     | 9.8       | 3.4         | 1.7         | 3.4        | 0.7            | 5.2        | 2.3          | 3.7       | 0.6         | 0.9                 | 0.6      | 0.7  | 1.0          |
| `unary`, 4 KiB, 64         | 30      | 87        | 30          | 3.2         | 16.1       | 2.5            | 15.8       | 4.4          | 4.6       | 1.3         | 1.5                 | 1.3      | 1.3  | 1.8          |
| `server-stream`, 64 B, 1   | 340     | 573       | 156         | 64          | 229        | 57             | 59         | 168          | 181       | 31          | 62                  | 31       | 38   | 95           |
| `server-stream`, 64 B, 64  | 2,023   | 5,289     | 677         | 101         | 1,355      | 127            | 291        | 248          | 208       | 74          | 83                  | 75       | 101  | 146          |
| `server-stream`, 4 KiB, 1  | 72      | 126       | 29          | 8.4         | 17.0       | 11.8           | 38         | 49           | 29        | 23          | 24                  | 23       | 22   | 25           |
| `server-stream`, 4 KiB, 64 | 119     | 391       | 117         | 7.8         | 50         | 16.1           | 56         | 35           | 35        | 38          | 16.3                | 37       | 46   | 17.8         |
| `client-stream`, 64 B, 1   | 198     | 422       | 141         | 54          | 29         | 5.5            | 78         | 53           | 38        |             |                     |          |      |              |
| `client-stream`, 64 B, 64  | 1,132   | 3,024     | 795         | 72          | 151        | 18.9           | 89         | 83           | 43        |             |                     |          |      |              |
| `client-stream`, 4 KiB, 1  | 25      | 64        | 14.7        | 3.9         | 8.5        | 2.9            | 35         | 13.8         | 12.2      |             |                     |          |      |              |
| `client-stream`, 4 KiB, 64 | 54      | 140       | 66          | 3.2         | 30         | 5.9            | 64         | 17.5         | 15.2      |             |                     |          |      |              |
| `bidi`, 64 B, 1            | 10.3    | 15.7      | 6.7         | 3.1         | 7.1        | 2.4            | 16.9       | 8.1          | 7.3       |             |                     |          |      |              |
| `bidi`, 64 B, 64           | 204     | 189       | 134         | 18.5        | 101        | 7.3            | 85         | 30           | 14.7      |             |                     |          |      |              |
| `bidi`, 4 KiB, 1           | 6.6     | 11.1      | 4.9         | 2.0         | 5.3        | 1.7            | 10.0       | 5.5          | 5.2       |             |                     |          |      |              |
| `bidi`, 4 KiB, 64          | 48      | 112       | 43          | 3.5         | 26         | 4.8            | 34         | 15.8         | 8.9       |             |                     |          |      |              |

TrevRPC's browser lanes against each server, WebTransport then WebSocket, in thousands of messages per second:

| Scenario, size, workers    | WebTransport, Go | WebTransport, Rust | WebTransport, Erlang | WebSocket, Go | WebSocket, Rust | WebSocket, Erlang |
| -------------------------- | ---------------- | ------------------ | -------------------- | ------------- | --------------- | ----------------- |
| `unary`, 64 B, 1           | 2.8              | 3.1                | 1.7                  | 4.5           | 4.8             | 3.0               |
| `unary`, 64 B, 64          | 4.9              | 5.3                | 5.3                  | 6.0           | 6.3             | 6.5               |
| `unary`, 4 KiB, 1          | 2.3              | 2.5                | 1.5                  | 3.7           | 4.0             | 2.7               |
| `unary`, 4 KiB, 64         | 4.4              | 4.9                | 4.7                  | 4.6           | 4.9             | 5.0               |
| `server-stream`, 64 B, 1   | 168              | 181                | 35                   | 181           | 241             | 106               |
| `server-stream`, 64 B, 64  | 248              | 263                | 47                   | 208           | 283             | 107               |
| `server-stream`, 4 KiB, 1  | 49               | 55                 | 21                   | 29            | 32              | 27                |
| `server-stream`, 4 KiB, 64 | 35               | 38                 | 27                   | 35            | 36              | 32                |
| `client-stream`, 64 B, 1   | 53               | 60                 | 57                   | 38            | 40              | 44                |
| `client-stream`, 64 B, 64  | 83               | 90                 | 80                   | 43            | 54              | 50                |
| `client-stream`, 4 KiB, 1  | 13.8             | 15.7               | 14.8                 | 12.2          | 13.5            | 13.3              |
| `client-stream`, 4 KiB, 64 | 17.5             | 16.8               | 22                   | 15.2          | 15.3            | 13.5              |
| `bidi`, 64 B, 1            | 8.1              | 8.3                | 4.9                  | 7.3           | 7.2             | 5.4               |
| `bidi`, 64 B, 64           | 30               | 31                 | 23                   | 14.7          | 15.5            | 16.2              |
| `bidi`, 4 KiB, 1           | 5.5              | 5.6                | 3.4                  | 5.2           | 5.5             | 3.8               |
| `bidi`, 4 KiB, 64          | 15.8             | 16.0               | 13.1                 | 8.9           | 10.0            | 9.7               |

`--table browser-lossy`: 64 workers, 1 KiB messages, 10 per streaming call, over a 20 ms round trip with about 3% loss in bursts ([Lossy links](#lossy-links)), in 20 s windows, in messages per second. TrevRPC's browser lanes show the Go, Rust and Erlang servers:

| Scenario        | Go QUIC | Rust QUIC | Erlang QUIC | Python QUIC | Swift QUIC | Android HTTP/3 | connect-go | WebTransport (Go / Rust / Erlang) | WebSocket (Go / Rust / Erlang) | connect-web | connect-web, HTTP/3 | gRPC-Web | JSON | JSON, HTTP/3 |
| --------------- | ------- | --------- | ----------- | ----------- | ---------- | -------------- | ---------- | --------------------------------- | ------------------------------ | ----------- | ------------------- | -------- | ---- | ------------ |
| `unary`         | 744     | 615       | 711         | 612         | 637        | 740            | 400        | 816 / 651 / 751                   | 288 / 401 / 421                | 331         | 777                 | 289      | 300  | 728          |
| `server-stream` | 1.0k    | 715       | 854         | 895         | 947        | 882            | 392        | 917 / 688 / 808                   | 136 / 161 / 469                | 113         | 917                 | 308      | 312  | 943          |
| `client-stream` | 851     | 610       | 796         | 512         | 688        | 834            | 480        | 813 / 674 / 894                   | 499 / 332 / 376                |             |                     |          |      |              |
| `bidi`          | 796     | 653       | 734         | 650         | 631        | 877            | 424        | 859 / 694 / 766                   | 237 / 406 / 395                |             |                     |          |      |              |

Cells over TCP spread widely under this loss: connect-web's three `server-stream` runs carried 55 to 332 messages per second, and WebSocket's against the Go server 108 to 400 for `server-stream` and 73 to 412 for `unary`; one of three runs of WebSocket's `unary` against the Rust server carried 1.3 calls per second, and the median of the others, 401, is what the table shows.

- **Small messages.** TrevRPC runs 2.8-4.3 times connect-web and gRPC-Web: with 64 workers, 4.9-6.0k unary calls per second against 1.4k, and 208-248k streamed 64-byte messages against 74-75k. One call at a time, a unary call takes 200 µs at the median over WebSocket and 340 µs over WebTransport, against 820 µs to 1.4 ms (JSON 1.2 ms over HTTP/2 and 0.82 ms over HTTP/3, connect-web and gRPC-Web 1.4 ms, connect-web over HTTP/3 0.95 ms).
- **Plain JSON.** JSON through `fetch` runs ahead of connect-web and gRPC-Web in nearly every cell, over the same HTTP version: 1.5k unary calls per second with 64 workers against 1.4k (over HTTP/3, 2.1k against 1.7k), 1.2 ms for one call against 1.4 ms, and 101k streamed 64-byte messages against 74-75k (146k against 83k over HTTP/3). The exception is one stream of 4 KiB messages, where it runs 6% behind (22k against 23k). TrevRPC still runs 3.3-4.0 times its unary calls and 2.1-2.5 times its small streamed messages with 64 workers. On structured records JSON's lead over connect-web and gRPC-Web is larger than on the same records as text (see [below](#structured-payloads-in-the-browser)).
- **Large messages.** With 4 KiB messages and 64 streams, JSON over HTTP/2 streams 46k messages per second, connect-web over HTTP/2 and gRPC-Web 37-38k, and TrevRPC 35k; over HTTP/3, JSON and connect-web fall to 16-18k. These messages are one string; with [structured records](#structured-payloads-in-the-browser) TrevRPC leads.
- **Streaming requests.** Only TrevRPC streams requests from a browser: connect-web, gRPC-Web and JSON reach the server through `fetch`, which sends a request body whole.
- **WebSocket and WebTransport.** WebSocket leads unary calls (6.0k per second against 4.9k with 64 workers, 200 µs against 340 µs for one), and WebTransport leads with many small streamed messages: `server-stream` at 248k messages per second against 208k, `client-stream` at 83k against 43k, and `bidi` at 30k round trips against 15k. Opening a WebTransport stream, writing to it and closing it each cross into Chromium's network service, where a QMux stream lives in the page.
- **The server.** Against the Rust server the WebTransport lanes run 0.96-1.14 times as fast as against the Go server, and the WebSocket lanes 0.99-1.37 times (1.33-1.37 times for 64-byte downloads). Against the Erlang server unary calls with 64 workers run level (1.07-1.09 times, 5.3k and 4.7k calls per second over WebTransport and 6.5k and 5.0k over WebSocket), though with one worker at 0.61-0.73 times, and uploads at 0.89-1.27 times, with 64 uploads of 4 KiB at once now at 22k messages per second against 17.5k for the Go server, where they ran at 4.6k against 16-17k before the session returned each stream's credit as calls read ([#609](https://trev.zip/llc/TrevRPC/issues/609)). Its downloads are the slow cells: 0.19-0.78 times the Go server's over WebTransport (47k and 35k 64-byte messages per second with 64 workers and one, against 248k and 168k) and 0.52-0.93 over WebSocket, and its `bidi` round trips 0.60-0.83 times (WebTransport) and 0.73-1.10 times (WebSocket).
- **The browser is the limit.** Every lane runs far below a native client: Chromium tops out at about 5-6.5k unary calls per second over TrevRPC's lanes, whichever TrevRPC server answers, where TrevRPC's Go client runs 73k and connect-go's 25k over loopback.
- **Lossy links.** On the lossy link the transport decides, not the RPC protocol. TrevRPC over WebTransport carries 1.6-6.7 times what it does over WebSocket against the same server, and 0.9-1.1 times what that server's native client does over QUIC, since the link is now the limit. JSON and connect-web over HTTP/3 keep up on the calls they can make (728-777 unary calls per second against 816 over WebTransport to the Go server, and 917-943 `server-stream` messages against 917), while connect-web, gRPC-Web and JSON over HTTP/2 carry 113-331, about what TrevRPC over WebSocket does (136-499).

### Structured payloads in the browser

The browser table sends one string per message, which hides what decoding real data costs each lane. `--table browser-structured` runs its cells on the [`structured`](#structured-payloads) payload at 1 KiB and 4 KiB, from the same session as the native tables, and again on `records`, the same records as one string. The JSON lanes post the records as an array of objects, with the keys of a `records` line, and decode them with `JSON.parse`: their bodies take 973 bytes at 1 KiB and 4,042 at 4 KiB, twice what Protobuf takes (483 and 2,025). connect-web and gRPC-Web decode with protobuf-es and TrevRPC's lanes with the codecs `protoc-gen-trevrpc-js` generates, both in JavaScript. Thousands of messages per second, and each cell's share of what it carries on `records`; TrevRPC's lanes against the Go server, and Go's client over QUIC and connect-go's for reference (the other native clients' cells are in the results, not here):

| Scenario, size, workers    | Go QUIC    | connect-go  | WebTransport | WebSocket   | connect-web | connect-web, HTTP/3 | gRPC-Web   | JSON       | JSON, HTTP/3 |
| -------------------------- | ---------- | ----------- | ------------ | ----------- | ----------- | ------------------- | ---------- | ---------- | ------------ |
| `unary`, 1 KiB, 1          | 6.6 (92%)  | 6.0 (97%)   | 2.5 (101%)   | 3.9 (98%)   | 0.6 (102%)  | 0.9 (98%)           | 0.7 (100%) | 0.8 (100%) | 1.1 (100%)   |
| `unary`, 1 KiB, 64         | 50 (88%)   | 22 (104%)   | 4.4 (103%)   | 4.9 (105%)  | 1.4 (100%)  | 1.6 (101%)          | 1.4 (102%) | 1.4 (99%)  | 1.9 (101%)   |
| `unary`, 4 KiB, 1          | 4.4 (84%)  | 4.9 (97%)   | 2.1 (103%)   | 2.9 (94%)   | 0.6 (98%)   | 0.8 (100%)          | 0.6 (99%)  | 0.6 (96%)  | 0.9 (102%)   |
| `unary`, 4 KiB, 64         | 32 (109%)  | 16.9 (107%) | 3.6 (102%)   | 3.8 (102%)  | 1.3 (99%)   | 1.4 (102%)          | 1.2 (100%) | 1.3 (100%) | 1.6 (101%)   |
| `server-stream`, 1 KiB, 1  | 126 (74%)  | 54 (94%)    | 102 (101%)   | 93 (108%)   | 25 (87%)    | 41 (93%)            | 25 (87%)   | 30 (106%)  | 46 (98%)     |
| `server-stream`, 1 KiB, 64 | 461 (119%) | 199 (133%)  | 153 (126%)   | 125 (124%)  | 52 (91%)    | 53 (132%)           | 52 (89%)   | 75 (105%)  | 39 (115%)    |
| `server-stream`, 4 KiB, 1  | 44 (62%)   | 42 (109%)   | 49 (104%)    | 33 (115%)   | 18.2 (78%)  | 21 (89%)            | 18.1 (79%) | 20 (102%)  | 20.0 (99%)   |
| `server-stream`, 4 KiB, 64 | 139 (115%) | 79 (142%)   | 61 (163%)    | 42 (123%)   | 25 (70%)    | 25 (152%)           | 25 (70%)   | 37 (112%)  | 16.2 (112%)  |
| `client-stream`, 1 KiB, 1  | 54 (95%)   | 45 (89%)    | 28 (101%)    | 22 (112%)   |             |                     |            |            |              |
| `client-stream`, 1 KiB, 64 | 235 (151%) | 70 (98%)    | 33 (102%)    | 26 (109%)   |             |                     |            |            |              |
| `client-stream`, 4 KiB, 1  | 15.6 (73%) | 23 (73%)    | 10.9 (100%)  | 8.9 (110%)  |             |                     |            |            |              |
| `client-stream`, 4 KiB, 64 | 66 (130%)  | 61 (103%)   | 12.6 (98%)   | 10.2 (112%) |             |                     |            |            |              |
| `bidi`, 1 KiB, 1           | 8.6 (90%)  | 13.0 (90%)  | 6.5 (98%)    | 5.7 (97%)   |             |                     |            |            |              |
| `bidi`, 1 KiB, 64          | 112 (98%)  | 58 (117%)   | 19.6 (103%)  | 10.2 (105%) |             |                     |            |            |              |
| `bidi`, 4 KiB, 1           | 5.4 (85%)  | 8.8 (93%)   | 4.1 (94%)    | 4.0 (98%)   |             |                     |            |            |              |
| `bidi`, 4 KiB, 64          | 54 (118%)  | 38 (121%)   | 10.0 (101%)  | 6.7 (109%)  |             |                     |            |            |              |

- **JSON pulls ahead of connect-web.** With 64 streams, JSON over HTTP/2 streams 75k structured 1 KiB messages per second against connect-web's 52k and gRPC-Web's 52k, 1.4 times as many, and 37k 4 KiB ones against 25k, 1.5 times. On `records` its lead was 1.25 times at 1 KiB, and at 4 KiB connect-web was slightly ahead (0.91 times). Over HTTP/2, connect-web and gRPC-Web stream 70-91% of what they do on `records` with 64 streams, while JSON, which parses twice the bytes but in the browser's native code, streams 105-112%.
- **HTTP/3 and unary calls.** Over HTTP/3 every fetch lane streams more structured messages than `records` with 64 streams, since the messages are smaller (connect-web 132-152%, JSON 112-115%), but they stay at 16-53k. Unary calls run 0.6-1.9k per second on every fetch lane whatever the payload (96-102% of `records`): `fetch` is the limit.
- **TrevRPC leads on structured data.** WebTransport streams 153k structured 1 KiB messages per second with 64 streams, twice JSON's 75k, and 61k at 4 KiB, 1.6 times JSON's 37k; with one stream, 102k at 1 KiB against JSON's 30k. TrevRPC's lanes carry 101-163% of their `records` rate over WebTransport when downloading and 108-124% over WebSocket, since a structured message is half the bytes, and 94-112% of it on the calls only they can make, uploads and `bidi`.

### Compression in the browser

The browser client runs the same [compression modes](#compression) as the native clients, on the `records` payload, with the zstd codec trevrpc-js runs as WebAssembly on the page's thread; connect-web and gRPC-Web have no compression of their own, and the JSON API sends its JSON as it is, so only the TrevRPC lanes run here. `--table browser-compression` on the [bench host](#the-bench-host), in thousands of messages per second with 64 workers: Chromium's lanes against the Go, Rust and Erlang servers, and the native clients over QUIC against their own server, or the Python and Swift clients against the Go server, for reference. The Android client compresses nothing, so it has no row.

| Client, scenario, size               | `none`             | `dictionary`       | `stream`           | `stream-dictionary` |
| ------------------------------------ | ------------------ | ------------------ | ------------------ | ------------------- |
| WebTransport, `bidi`, 256 B          | 26 / 29 / 22       | 20 / 22 / 21       | 15.8 / 16.5 / 16.7 | 15.2 / 16.0 / 16.2  |
| Go QUIC, `bidi`, 256 B               | 185                | 141                | 120                | 117                 |
| Rust QUIC, `bidi`, 256 B             | 179                | 135                | 126                | 114                 |
| Erlang QUIC, `bidi`, 256 B           | 84                 | 68                 | 57                 | 56                  |
| Python QUIC, `bidi`, 256 B           | 9.5                | 8.9                | 7.2                | 7.0                 |
| Swift QUIC, `bidi`, 256 B            | 97                 | 84                 | 82                 | 81                  |
| WebTransport, `bidi`, 1 KiB          | 19.2 / 21 / 21     | 13.9 / 15.4 / 15.3 | 9.5 / 10.1 / 10.2  | 9.6 / 10.2 / 10.3   |
| WebSocket, `bidi`, 1 KiB             | 10.0 / 10.2 / 10.5 | 7.8 / 8.3 / 8.6    | 5.9 / 6.3 / 6.3    | 6.0 / 6.4 / 6.5     |
| Go QUIC, `bidi`, 1 KiB               | 115                | 105                | 70                 | 70                  |
| Rust QUIC, `bidi`, 1 KiB             | 154                | 112                | 89                 | 75                  |
| Erlang QUIC, `bidi`, 1 KiB           | 51                 | 42                 | 34                 | 34                  |
| Python QUIC, `bidi`, 1 KiB           | 4.6                | 4.9                | 4.1                | 4.1                 |
| Swift QUIC, `bidi`, 1 KiB            | 65                 | 78                 | 64                 | 63                  |
| WebTransport, `bidi`, 4 KiB          | 10.0 / 11.2 / 10.8 | 6.8 / 7.4 / 7.5    | 5.0 / 5.4 / 5.5    | 4.8 / 5.0 / 5.1     |
| Go QUIC, `bidi`, 4 KiB               | 46                 | 55                 | 35                 | 31                  |
| Rust QUIC, `bidi`, 4 KiB             | 103                | 77                 | 57                 | 36                  |
| Erlang QUIC, `bidi`, 4 KiB           | 18.2               | 16.9               | 15.7               | 15.0                |
| Python QUIC, `bidi`, 4 KiB           | 1.5                | 1.9                | 1.7                | 1.6                 |
| Swift QUIC, `bidi`, 4 KiB            | 27                 | 53                 | 37                 | 31                  |
| WebTransport, `client-stream`, 1 KiB | 32 / 36 / 36       | 24 / 27 / 27       | 22 / 24 / 25       | 22 / 25 / 24        |
| WebSocket, `client-stream`, 1 KiB    | 24 / 25 / 22       | 26 / 26 / 24       | 21 / 22 / 21       | 21 / 21 / 21        |
| Go QUIC, `client-stream`, 1 KiB      | 156                | 242                | 187                | 182                 |
| Rust QUIC, `client-stream`, 1 KiB    | 568                | 574                | 530                | 474                 |
| Erlang QUIC, `client-stream`, 1 KiB  | 85                 | 82                 | 74                 | 74                  |
| Python QUIC, `client-stream`, 1 KiB  | 5.6                | 6.5                | 6.5                | 6.4                 |
| Swift QUIC, `client-stream`, 1 KiB   | 77                 | 117                | 100                | 113                 |
| WebTransport, `unary`, 1 KiB         | 4.4 / 4.7 / 4.6    | 3.8 / 3.9 / 4.0    | 3.8 / 3.8 / 3.9    | 3.6 / 3.8 / 3.9     |
| WebSocket, `unary`, 1 KiB            | 4.8 / 4.9 / 5.3    | 4.1 / 4.1 / 4.4    | 3.8 / 4.1 / 4.4    | 3.9 / 4.1 / 4.4     |
| Go QUIC, `unary`, 1 KiB              | 57                 | 49                 | 46                 | 48                  |
| Rust QUIC, `unary`, 1 KiB            | 109                | 87                 | 83                 | 87                  |
| Erlang QUIC, `unary`, 1 KiB          | 32                 | 26                 | 26                 | 26                  |
| Python QUIC, `unary`, 1 KiB          | 3.8                | 3.9                | 3.7                | 3.8                 |
| Swift QUIC, `unary`, 1 KiB           | 32                 | 40                 | 38                 | 40                  |

Browsers count no bytes, but the codec and its level are the native clients', so messages shrink as much as in the [wire-byte table](#compression): the round trip of a 1 KiB message, there and back, takes about 520-560 bytes on the wire compressed, against 2,120 uncompressed. Most cells spread under 5% across their runs; one, WebSocket's `client-stream` with the dictionary against the Rust server, spread by 22%.

- **About the same share as natively.** Over WebTransport against the Go and Rust servers, the dictionary mode costs 22-34% of `bidi` round trips at 256 B to 4 KiB, and the stream modes 40-56%, against 9-27% and 29-51% for the Go and Rust clients at 256 B to 1 KiB. At 4 KiB Go's dictionary mode pays for itself on loopback (21% more round trips), where the browser's costs 32-34%.
- **Unary calls and WebSocket** lose less, since more of their time goes to each call or to the WebSocket itself: 12-21% of unary calls in any mode, and over WebSocket 18-22% of `bidi` round trips with the dictionary and 37-41% with stream compression; WebSocket's 1 KiB uploads gain 4-9% from the dictionary and lose 4-16% to the stream modes.
- **Where it pays.** Compressed, 1 KiB `bidi` over WebTransport runs out of CPU at 9-15k round trips per second; uncompressed messages need about 160-260 Mbit/s to carry as many, both directions together, or half that each way. Below that, compression carries more from the browser; on a [100 Mbit/s link](#compression) the native clients carried 2-5 times as many messages compressed.
- **The Erlang server.** Against it the WebTransport lanes lose less than against the Go and Rust servers at 256 B (3% to the dictionary and 24-26% to the stream modes), and the same at 1 and 4 KiB (26-31% and 49-53%). The Erlang client over QUIC loses 7-19% of its round trips to the dictionary and 14-33% to the stream modes.
- **Fewer bytes help Python and Swift.** aioquic's cost goes with packets, not bytes of protobuf, so the dictionary takes the Python client's 1 KiB `bidi` from 4.6k to 4.9k round trips, its 4 KiB `bidi` from 1.5k to 1.9k, and its 1 KiB `client-stream` from 5.6k to 6.5k messages per second. The Swift client gains more: 20% on 1 KiB `bidi`, 94% on 4 KiB `bidi` (27k to 53k) and 51% on 1 KiB `client-stream`.

## Compression

The [compression modes](https://trev.zip/llc/TrevRPC/src/branch/main/bench/README.md#compression) of the load benchmark compare TrevRPC's [dictionary and stream compression](Compression.md) with gRPC's and Connect's gzip and zstd, which compress each message on its own. Messages are the `records` payload: log records in JSON, every message different, so only repeated keys and values are compressible. The dictionary is 8 KiB, trained on separate samples of the same generator. TrevRPC compresses at zstd level 1 and the baselines' zstd at klauspost's fastest level; gzip uses each library's default. The `stream-zstd` mode is `stream` without [field compression](Compression.md#field-compression), which `stream` adds where both peers implement it: on `records` that is a few bytes, and the [structured](#structured-payloads-compressed) payload shows it.

`--table compression` and `--table link` on the [bench host](#the-bench-host). TrevRPC rows are each runtime's client against its own server, and the Python and Swift clients against the Go server; QMux, Erlang and Swift rows have no wire bytes, since those clients do not count them. The baselines are grpc-go and connect-go, and in the `link` table tonic and connect-rust; REST compresses with gzip only, and only in `unary` calls. The browser client's modes are under [Compression in the browser](#compression-in-the-browser).

Wire bytes per message, `bidi` with 64 workers. A message is an echo here, so each figure is the message to the server and back, both ways together, about twice what sending it one way takes:

| Runtime, size      | `none` | `gzip` | `zstd` | `dictionary` | `stream` | `stream-zstd` | `stream-dictionary` |
| ------------------ | ------ | ------ | ------ | ------------ | -------- | ------------- | ------------------- |
| Go QUIC, 256 B     | 558    |        |        | 185          | 217      | 219           | 173                 |
| Go gRPC, 256 B     | 556    | 451    | 438    |              |          |               |                     |
| Go Connect, 256 B  | 587    | 471    | 461    |              |          |               |                     |
| Go QUIC, 1 KiB     | 2,121  |        |        | 518          | 551      | 562           | 519                 |
| Rust QUIC, 1 KiB   | 2,145  |        |        | 547          | 579      | 590           | 547                 |
| Python QUIC, 1 KiB | 2,129  |        |        | 517          | 547      | 555           | 517                 |
| Go gRPC, 1 KiB     | 2,095  | 892    | 883    |              |          |               |                     |
| Go Connect, 1 KiB  | 2,146  | 915    | 908    |              |          |               |                     |
| Go QUIC, 4 KiB     | 8,391  |        |        | 1,844        | 1,875    | 1,878         | 1,871               |
| Go gRPC, 4 KiB     | 8,244  | 2,257  | 2,289  |              |          |               |                     |
| Go Connect, 4 KiB  | 8,356  | 2,292  | 2,317  |              |          |               |                     |

Thousands of messages per second over loopback, 1 KiB, 64 workers:

| Runtime, scenario          | `none` | `gzip` | `zstd` | `dictionary` | `stream` | `stream-zstd` | `stream-dictionary` |
| -------------------------- | ------ | ------ | ------ | ------------ | -------- | ------------- | ------------------- |
| Go gRPC, `bidi`            | 268    | 71     | 104    |              |          |               |                     |
| Go Connect, `bidi`         | 49     | 47     | 51     |              |          |               |                     |
| Go QUIC, `bidi`            | 116    |        |        | 105          | 71       | 78            | 71                  |
| Rust QUIC, `bidi`          | 154    |        |        | 113          | 91       | 92            | 77                  |
| Erlang QUIC, `bidi`        | 51     |        |        | 43           | 34       | 38            | 34                  |
| Python QUIC, `bidi`        | 4.6    |        |        | 5.0          | 4.1      | 4.6           | 4.1                 |
| Swift QUIC, `bidi`         | 65     |        |        | 78           | 64       |               | 63                  |
| Go QMux, `bidi`            | 170    |        |        | 130          | 82       | 91            | 82                  |
| Rust QMux, `bidi`          | 202    |        |        | 147          | 107      | 107           | 87                  |
| Erlang QMux, `bidi`        | 52     |        |        | 40           | 32       | 35            | 32                  |
| Python QMux, `bidi`        | 6.6    |        |        | 5.9          | 4.7      | 5.4           | 4.7                 |
| Swift QMux, `bidi`         | 129    |        |        | 122          | 85       |               | 80                  |
| Go gRPC, `unary`           | 90     | 53     | 71     |              |          |               |                     |
| Go REST, `unary`           | 18.8   | 19.3   |        |              |          |               |                     |
| Go REST HTTP/1.1, `unary`  | 70     | 43     |        |              |          |               |                     |
| Rust QUIC, `unary`         | 109    |        |        | 88           | 83       | 83            | 87                  |
| Go gRPC, `client-stream`   | 293    | 139    | 189    |              |          |               |                     |
| Rust QUIC, `client-stream` | 583    |        |        | 584          | 540      | 544           | 488                 |
| Rust QMux, `client-stream` | 608    |        |        | 646          | 599      | 599           | 544                 |

`unary` in the `stream` modes compresses each message on its own [without a dictionary](Compression.md#compression-without-a-dictionary) (the `stream-dictionary` mode with the dictionary), since a unary call has no stream to compress against.

Thousands of messages per second over a 100 Mbit/s link with a 20 ms round trip (`--netem 'delay 10ms rate 100mbit'`), 64 workers, 20 messages per streaming call, with the wire bytes per message in brackets. Both directions share the link's rate, and both scenarios send every message back, `client-stream` in one response that holds all of a call's messages, so the link carries each message twice:

| Runtime, scenario, size              | `none`       | `gzip`       | `zstd`       | `dictionary` | `stream`     | `stream-zstd` | `stream-dictionary` |
| ------------------------------------ | ------------ | ------------ | ------------ | ------------ | ------------ | ------------- | ------------------- |
| Rust QUIC, `client-stream`, 1 KiB    | 5.6k [2,138] |              |              | 25.0k [477]  | 22.5k [529]  | 22.5k [529]   | 24.6k [482]         |
| gRPC, `client-stream`, 1 KiB         | 5.6k [2,077] | 17.1k [667]  | 17.1k [662]  |              |              |               |                     |
| Connect, `client-stream`, 1 KiB      | 5.4k [2,119] | 15.1k [695]  | 15.2k [691]  |              |              |               |                     |
| tonic, `client-stream`, 1 KiB        | 5.6k [2,064] | 17.6k [650]  | 17.5k [649]  |              |              |               |                     |
| connect-rust, `client-stream`, 1 KiB | 5.5k [2,091] | 12.1k [921]  | 15.6k [681]  |              |              |               |                     |
| Rust QUIC, `client-stream`, 4 KiB    | 1.6k [7,975] |              |              | 6.6k [1,816] | 6.5k [1,852] | 6.5k [1,851]  | 6.5k [1,834]        |
| gRPC, `client-stream`, 4 KiB         | 1.4k [7,676] | 5.8k [1,986] | 5.8k [1,982] |              |              |               |                     |
| tonic, `client-stream`, 4 KiB        | 1.4k [8,042] | 6.0k [1,932] | 6.0k [1,963] |              |              |               |                     |
| Rust QUIC, `bidi`, 4 KiB             | 1.4k [8,521] |              |              | 3.1k [1,879] | 3.1k [1,910] | 3.1k [1,914]  | 3.1k [1,912]        |
| gRPC, `bidi`, 4 KiB                  | 1.4k [8,277] | 3.1k [2,284] | 3.1k [2,308] |              |              |               |                     |
| tonic, `bidi`, 4 KiB                 | 1.4k [8,273] | 3.1k [2,264] | 3.1k [2,264] |              |              |               |                     |

- **Size.** TrevRPC's modes carry 22-27% of the uncompressed bytes at 1-4 KiB, against 27-43% for gzip and zstd. Small messages show the difference most: at 256 B, a dictionary or stream context brings a message to 31-39% of its uncompressed wire bytes, while per-message gzip and zstd manage only 79-81%, since a lone small message has little to compress against. The Python client's messages take the same bytes as Go's, and field compression takes 0.2-2% fewer bytes than `stream-zstd` on this payload (551 against 562 at 1 KiB for Go).
- **Unary calls without a dictionary.** A unary call that echoes a 1 KiB message takes 948 bytes on the wire, request and response together, with each compressed on its own, against 2,182 uncompressed, about the same as gRPC's per-message zstd (913), and costs Rust 24% of its unary calls against grpc-go's 21% (41% with gzip). A trained dictionary brings it to 584. Over REST, gzip takes a 1 KiB unary call from 2,522 bytes to 994 over HTTP/2 and from 2,714 to 1,260 over HTTP/1.1.
- **Stream compression without a dictionary** comes within 6-17% of a trained dictionary's size at 256 B to 1 KiB and within 2% at 4 KiB, with nothing to train or deploy. Starting the stream from the dictionary adds little on this payload, whose 32-digit trace IDs and other unique values bound what either can find.
- **CPU.** Over loopback, where CPU is the limit, compression costs throughput almost everywhere: Go's and Rust's dictionary mode 9-27% of `bidi` round trips, their stream modes 33-57%, grpc-go's zstd 61% and its gzip 73%. Stream compression costs more CPU than a dictionary for about the same size: its encoders build entropy tables for every message, which a trained dictionary provides ready-made. Fewer bytes can pay for compression even on loopback: Rust's dictionary mode streams 6% more `client-stream` messages over QMux than without it (646k against 608k), and over QUIC level (584k against 583k).
- **Erlang, Python and Swift.** Erlang's round trips lose 16% to the dictionary and 33% to the stream modes over QUIC, and 23% and 38% over QMux. The Python client's QUIC, limited by packets, gains 9% from the dictionary and loses 11% to the stream modes; over QMux it loses 11% and 29%. The Swift client's QUIC gains 20% from the dictionary and loses 2% to the stream modes, and over QMux loses 5% and 34%.
- **Constrained links.** On the 100 Mbit/s link, where bandwidth is the limit, every compressed mode multiplies throughput. TrevRPC's dictionary mode streams 1 KiB messages 42-66% faster than the gzip and zstd of grpc-go, connect-go and tonic (25.0k against 15.1-17.6k), since they take 27-31% fewer bytes there, both ways together; connect-rust's gzip, at 12.1k, takes 921 bytes. `bidi` reaches the round-trip limit (64 workers per 20 ms) once compressed, whatever the method.
- **`client-stream` with `stream` compression.** Clients compress requests [optimistically](Protocol-and-Wire-Format.md#optimistic-stream-compression), without waiting for the server's answer, so a burst upload compresses from its third message, and the scenario's single response, the concatenation of every request, which crosses the same link, is compressed [without a dictionary](Compression.md#compression-without-a-dictionary). On the 100 Mbit/s link that takes the `stream` mode from 5.6k to 22.5k 1 KiB messages per second, past grpc-go's zstd (17.1k) and within about 10% of a trained dictionary.
- **Baseline memory.** The baseline's gRPC zstd uses a shared, bounded encoder and decoder: `mostynb/go-grpc-compression`'s own, with klauspost's default 8 MiB window and decoders returned to their pool only through finalizers, grew the gRPC server past 1 GB per cell.

### Structured payloads, compressed

The tables above compress `records`, log records as JSON text, where every message repeats the keys. `--table structured-compression` compresses the same records as typed fields, the [`structured`](#structured-payloads) payload, where Protobuf has already replaced the keys with one-byte tags. Its dictionary is trained the same way, on encoded `structured` messages. The `stream-zstd` mode is `stream` without [field compression](Compression.md#field-compression), which `stream` adds where both peers implement it (every runtime does); the load client of Swift, whose `stream` cells have it too, has no `stream-zstd` mode. These cells come from the same session as the other tables. The stream compression budgets of [#1247](https://trev.zip/llc/TrevRPC/pulls/1247) (96 MiB and 384 MiB, closing [#1238](https://trev.zip/llc/TrevRPC/issues/1238)) hold the contexts of 64 workers' streams, and with 64 workers `stream` takes fewer bytes than `stream-zstd` in every cell below.

Wire bytes per message, `bidi` with 64 workers, there and back as in the table above:

| Runtime, size      | `none` | `gzip` | `zstd` | `dictionary` | `stream` | `stream-zstd` | `stream-dictionary` |
| ------------------ | ------ | ------ | ------ | ------------ | -------- | ------------- | ------------------- |
| Go QUIC, 1 KiB     | 1,013  |        |        | 513          | 430      | 568           | 402                 |
| Rust QUIC, 1 KiB   | 1,040  |        |        | 541          | 455      | 595           | 428                 |
| Python QUIC, 1 KiB | 1,013  |        |        | 509          | 421      | 562           | 397                 |
| Go gRPC, 1 KiB     | 1,005  | 809    | 809    |              |          |               |                     |
| Go Connect, 1 KiB  | 1,040  | 831    | 832    |              |          |               |                     |
| Go QUIC, 4 KiB     | 4,161  |        |        | 1,920        | 1,471    | 1,984         | 1,495               |
| Rust QUIC, 4 KiB   | 4,195  |        |        | 1,943        | 1,495    | 2,005         | 1,517               |
| Python QUIC, 4 KiB | 4,162  |        |        | 1,928        | 1,469    | 1,994         | 1,496               |
| Go gRPC, 4 KiB     | 4,097  | 2,248  | 2,366  |              |          |               |                     |
| Go Connect, 4 KiB  | 4,152  | 2,282  | 2,391  |              |          |               |                     |

Thousands of messages per second over loopback, 1 KiB, 64 workers:

| Runtime, scenario            | `none` | `gzip` | `zstd` | `dictionary` | `stream` | `stream-zstd` | `stream-dictionary` |
| ---------------------------- | ------ | ------ | ------ | ------------ | -------- | ------------- | ------------------- |
| Go gRPC, `bidi`              | 212    | 65     | 94     |              |          |               |                     |
| Go Connect, `bidi`           | 58     | 46     | 50     |              |          |               |                     |
| Go QUIC, `bidi`              | 113    |        |        | 96           | 63       | 73            | 65                  |
| Rust QUIC, `bidi`            | 136    |        |        | 107          | 79       | 88            | 74                  |
| Erlang QUIC, `bidi`          | 44     |        |        | 38           | 17.9     | 34            | 17.9                |
| Python QUIC, `bidi`          | 4.8    |        |        | 4.6          | 2.0      | 4.2           | 1.9                 |
| Swift QUIC, `bidi`           | 77     |        |        | 76           | 51       |               | 51                  |
| Go QMux, `bidi`              | 151    |        |        | 114          | 71       | 83            | 71                  |
| Rust QMux, `bidi`            | 180    |        |        | 139          | 90       | 101           | 83                  |
| Erlang QMux, `bidi`          | 42     |        |        | 35           | 17.1     | 32            | 17.2                |
| Python QMux, `bidi`          | 5.9    |        |        | 5.3          | 2.1      | 4.8           | 2.1                 |
| Swift QMux, `bidi`           | 132    |        |        | 109          | 62       |               | 62                  |
| Go gRPC, `unary`             | 76     | 50     | 67     |              |          |               |                     |
| Go Connect, `unary`          | 24     | 22     | 23     |              |          |               |                     |
| Go REST, `unary`             | 19.0   | 19.5   |        |              |          |               |                     |
| Go REST HTTP/1.1, `unary`    | 69     | 43     |        |              |          |               |                     |
| Go QUIC, `unary`             | 51     |        |        | 44           | 42       | 42            | 44                  |
| Rust QUIC, `unary`           | 101    |        |        | 83           | 77       | 77            | 83                  |
| Erlang QUIC, `unary`         | 29     |        |        | 24           | 24       | 24            | 24                  |
| Python QUIC, `unary`         | 4.0    |        |        | 3.7          | 3.6      | 3.6           | 3.7                 |
| Swift QUIC, `unary`          | 39     |        |        | 40           | 39       |               | 40                  |
| Go QMux, `unary`             | 65     |        |        | 57           | 52       | 52            | 55                  |
| Rust QMux, `unary`           | 135    |        |        | 108          | 99       | 99            | 108                 |
| Erlang QMux, `unary`         | 25     |        |        | 21           | 21       | 21            | 21                  |
| Python QMux, `unary`         | 4.8    |        |        | 4.2          | 4.1      | 4.1           | 4.2                 |
| Swift QMux, `unary`          | 62     |        |        | 54           | 50       |               | 51                  |
| Go gRPC, `client-stream`     | 380    | 137    | 178    |              |          |               |                     |
| Go Connect, `client-stream`  | 71     | 63     | 65     |              |          |               |                     |
| Go QUIC, `client-stream`     | 235    |        |        | 219          | 150      | 175           | 151                 |
| Rust QUIC, `client-stream`   | 632    |        |        | 482          | 395      | 397           | 424                 |
| Erlang QUIC, `client-stream` | 78     |        |        | 72           | 39       | 66            | 40                  |
| Python QUIC, `client-stream` | 5.9    |        |        | 6.2          | 5.8      | 6.0           | 6.0                 |
| Swift QUIC, `client-stream`  | 107    |        |        | 124          | 116      |               | 112                 |
| Go QMux, `client-stream`     | 276    |        |        | 241          | 183      | 202           | 188                 |
| Rust QMux, `client-stream`   | 740    |        |        | 511          | 423      | 424           | 458                 |
| Erlang QMux, `client-stream` | 92     |        |        | 79           | 66       | 74            | 69                  |
| Python QMux, `client-stream` | 7.4    |        |        | 7.1          | 6.7      | 6.8           | 6.9                 |
| Swift QMux, `client-stream`  | 240    |        |        | 237          | 168      |               | 153                 |

- **Size.** Protobuf alone brings a 1 KiB message to half its size as text, so there is less left to compress: gRPC's and Connect's gzip and zstd take 80% of the uncompressed bytes at 1 KiB and 55-58% at 4 KiB, against 42-43% and 27-28% on `records`. TrevRPC's modes take 39-57% at 1 KiB and 35-48% at 4 KiB.
- **Field compression.** It does most here, where each field of a record is a value of its own: the `stream` mode carries 24-26% fewer bytes than `stream-zstd`, the same stream compression without it (430 bytes per round trip against 568 at 1 KiB, 1,471 against 1,984 at 4 KiB), and, without a dictionary to train or deploy, fewer than a trained dictionary (513 and 1,920). Starting the stream from the dictionary saves 6-7% more at 1 KiB and nothing at 4 KiB.
- **CPU.** Over loopback the bytes field compression saves cost throughput: Go's and Rust's `bidi` round trips run 10-14% slower with it than with `stream-zstd`, Erlang's 47% and Python's 52-56%. A trained dictionary costs Go and Rust 15-24% of their round trips, against 56% for grpc-go's zstd and 69% for its gzip, each next to its own table's uncompressed run (212k for grpc-go; against the [structured table](#structured-payloads)'s 173k it would be about 46% and 62%).

## Lossy links

Loopback has no loss and almost no latency, which hides what QUIC is for. `--netem PROFILE` runs the benchmark in a Linux network namespace whose loopback link applies [netem](https://man7.org/linux/man-pages/man8/tc-netem.8.html), such as `--netem 'delay 10ms loss 1%'`, without root. The link has a 1500-byte MTU and segments offloaded super-packets before netem, as a NIC would, so loss applies to each frame. The link of the sessions on this page, but for those of [Congestion control](#congestion-control), [Node.js](#nodejs) and [Nim](#nim), segmented only the super-packets larger than a frame, so a batch of datagrams that fit one was lost or delivered as a whole, such as the two probes the Erlang server sends at a probe timeout ([#1325](https://trev.zip/llc/TrevRPC/issues/1325)). The Erlang server's tail latencies under loss are therefore not comparable with those of later sessions. The link of every session on this page but those of [Node.js](#nodejs) and [Nim](#nim) also let some packets overtake others, mostly during the Wi-Fi profiles' episodes and at high rates, for which a sender takes packets for lost that weren't ([#1462](https://trev.zip/llc/TrevRPC/issues/1462)). In the cells compared, that hardly shows: with a link that keeps packets in order, on 2026-12-29, 46 of 48 cells of Go and Rust over QUIC and QMux were within about 5% of the old link's, as medians of three runs, on both Wi-Fi profiles, without loss and at about 1% loss. The other two are over QMux, whose runs vary most: Rust's uploads while roaming were 12% slower, and Go's downloads at about 1% loss 17% faster, where one of the old link's runs had stalled. For [sharing a link](#sharing-a-link), ten groups of Cubic, BBRv3 and TCP flows ended with shares within 3 points of the old link's at the median, but for one of 6 points between Cubic and TCP, whose runs differ by more. Other clients, profiles and tables weren't compared. Netem delays each direction, so `delay 10ms` is a 20 ms round trip. Given more than once, `--netem` runs the matrix once per profile. See [`bench/README.md`](https://trev.zip/llc/TrevRPC/src/branch/main/bench/README.md#network-emulation) for the details.

```sh
nix run .#trevrpc-bench -- --netem 'delay 10ms' --netem 'delay 10ms loss gemodel 1% 20% 60% 0%'
```

Random, independent loss is a poor model of real links: Wi-Fi and cellular retransmit below IP, so their losses mostly show up as delay, and what does get lost goes in bursts. The table therefore uses netem's Gilbert-Elliott model, which drops packets in bursts. It alternates between a good state that loses nothing and a bad one, entered with probability `p` per packet and left with probability `r`, that loses `1-h` of its packets:

- `loss gemodel 0.5% 25% 50% 0%` loses about 1%, half the packets of 4-packet bad runs.
- `loss gemodel 1% 20% 60% 0%` loses about 3%, 60% of 5-packet bad runs.

Even so, these are stress tests of loss recovery more than models of the networks phones use: measured IP-level loss on working Wi-Fi and LTE links is far lower, and about 3% in bursts is closer to the edge of coverage. [Access networks](#access-networks) models those links as they are measured.

`--table lossy` on the [bench host](#the-bench-host): 64 workers share one channel, a 20 ms round trip, and 1 KiB messages, with 10 messages per streaming call, in 20 s windows after 3 s of warmup. One table per loss profile, a row per language and scenario, and the six columns of [Comparison with gRPC and Connect](#comparison-with-grpc-and-connect): each language's own libraries, then its TrevRPC client over QUIC and over QMux. Python, Swift and Android run against the Go server, Android over HTTP/3 in the QUIC column and HTTP/2 in the QMux one; the baselines of Python and Swift run against Go's baseline servers. REST over HTTP/1.1 is a pool of 64 TCP connections, one for each worker, with a congestion window of its own each; every other column is one connection. Messages per second, without loss:

| Language, scenario       | gRPC  | Connect | REST  | REST HTTP/1.1 | TrevRPC QUIC | TrevRPC QMux |
| ------------------------ | ----- | ------- | ----- | ------------- | ------------ | ------------ |
| Go, `unary`              | 3.2k  | 3.2k    | 3.2k  | 3.2k          | 3.2k         | 3.2k         |
| Go, `bidi`               | 3.2k  | 3.2k    |       |               | 3.2k         | 3.2k         |
| Go, `server-stream`      | 31.7k | 28.7k   | 28.6k | 31.5k         | 31.6k        | 31.6k        |
| Go, `client-stream`      | 31.6k | 30.1k   |       |               | 30.1k        | 31.5k        |
| Rust, `unary`            | 3.2k  | 3.2k    | 3.2k  | 3.2k          | 3.2k         | 3.2k         |
| Rust, `bidi`             | 3.2k  | 3.2k    |       |               | 3.2k         | 3.2k         |
| Rust, `server-stream`    | 28.6k | 28.6k   | 26.1k | 30.9k         | 31.7k        | 31.7k        |
| Rust, `client-stream`    | 27.4k | 24.1k   |       |               | 31.6k        | 31.6k        |
| Erlang, `unary`          | 1.5k  |         | 3.2k  | 3.2k          | 3.2k         | 3.1k         |
| Erlang, `bidi`           | 1.6k  |         |       |               | 3.2k         | 3.1k         |
| Erlang, `server-stream`  | 1.7k  |         | 23.9k | 30.1k         | 30.7k        | 31.1k        |
| Erlang, `client-stream`  | 1.9k  |         |       |               | 30.5k        | 31.3k        |
| Python, `unary`          | 3.2k  | 3.1k    | 755   | 275           | 2.7k         | 3.1k         |
| Python, `bidi`           | 3.2k  | 3.2k    |       |               | 2.7k         | 3.1k         |
| Python, `server-stream`  | 26.5k | 26.8k   | 3.9k  | 2.3k          | 18.2k        | 30.3k        |
| Python, `client-stream`  | 14.5k | 27.7k   |       |               | 11.3k        | 28.5k        |
| Swift, `unary`           | 3.1k  |         | 3.2k  | 3.2k          | 3.1k         | 3.2k         |
| Swift, `bidi`            | 3.1k  |         |       |               | 3.2k         | 3.2k         |
| Swift, `server-stream`   | 30.0k |         | 30.8k | 31.3k         | 27.0k        | 31.5k        |
| Swift, `client-stream`   | 31.0k |         |       |               | 27.7k        | 30.9k        |
| Android, `unary`         |       |         |       |               | 2.5k         | 2.4k         |
| Android, `bidi`          |       |         |       |               | 3.0k         | 2.8k         |
| Android, `server-stream` |       |         |       |               | 13.9k        | 23.3k        |
| Android, `client-stream` |       |         |       |               | 9.1k         | 10.9k        |

About 1% loss in bursts:

| Language, scenario       | gRPC | Connect | REST | REST HTTP/1.1 | TrevRPC QUIC | TrevRPC QMux |
| ------------------------ | ---- | ------- | ---- | ------------- | ------------ | ------------ |
| Go, `unary`              | 764  | 813     | 746  | 2.6k          | 1.2k         | 811          |
| Go, `bidi`               | 833  | 757     |      |               | 1.3k         | 800          |
| Go, `server-stream`      | 1.1k | 1.0k    | 980  | 19.9k         | 1.6k         | 692          |
| Go, `client-stream`      | 846  | 958     |      |               | 1.4k         | 876          |
| Rust, `unary`            | 705  | 823     | 767  | 2.6k          | 1.0k         | 823          |
| Rust, `bidi`             | 844  | 802     |      |               | 1.0k         | 828          |
| Rust, `server-stream`    | 1.1k | 1.0k    | 909  | 20.5k         | 1.2k         | 1.0k         |
| Rust, `client-stream`    | 808  | 949     |      |               | 1.0k         | 932          |
| Erlang, `unary`          | 642  |         | 755  | 2.6k          | 1.1k         | 885          |
| Erlang, `bidi`           | 703  |         |      |               | 1.2k         | 852          |
| Erlang, `server-stream`  | 864  |         | 1.0k | 19.3k         | 1.3k         | 1.0k         |
| Erlang, `client-stream`  | 682  |         |      |               | 1.2k         | 916          |
| Python, `unary`          | 852  | 773     | 574  | 257           | 972          | 764          |
| Python, `bidi`           | 765  | 817     |      |               | 1.1k         | 755          |
| Python, `server-stream`  | 1.1k | 1.1k    | 880  | 2.2k          | 1.6k         | 1000         |
| Python, `client-stream`  | 873  | 929     |      |               | 989          | 715          |
| Swift, `unary`           | 735  |         | 724  | 2.7k          | 1.1k         | 793          |
| Swift, `bidi`            | 825  |         |      |               | 1.1k         | 845          |
| Swift, `server-stream`   | 1.1k |         | 936  | 20.8k         | 1.8k         | 971          |
| Swift, `client-stream`   | 811  |         |      |               | 1.1k         | 936          |
| Android, `unary`         |      |         |      |               | 1.2k         | 794          |
| Android, `bidi`          |      |         |      |               | 1.3k         | 847          |
| Android, `server-stream` |      |         |      |               | 1.6k         | 1.1k         |
| Android, `client-stream` |      |         |      |               | 1.3k         | 884          |

About 3% loss in bursts:

| Language, scenario       | gRPC | Connect | REST | REST HTTP/1.1 | TrevRPC QUIC | TrevRPC QMux |
| ------------------------ | ---- | ------- | ---- | ------------- | ------------ | ------------ |
| Go, `unary`              | 405  | 465     | 380  | 1.9k          | 777          | 344          |
| Go, `bidi`               | 360  | 449     |      |               | 845          | 353          |
| Go, `server-stream`      | 324  | 445     | 444  | 12.6k         | 951          | 301          |
| Go, `client-stream`      | 362  | 462     |      |               | 781          | 332          |
| Rust, `unary`            | 413  | 301     | 361  | 1.9k          | 621          | 349          |
| Rust, `bidi`             | 350  | 395     |      |               | 586          | 425          |
| Rust, `server-stream`    | 481  | 230     | 285  | 13.3k         | 640          | 157          |
| Rust, `client-stream`    | 433  | 486     |      |               | 656          | 466          |
| Erlang, `unary`          | 360  |         | 343  | 1.9k          | 713          | 387          |
| Erlang, `bidi`           | 388  |         |      |               | 751          | 453          |
| Erlang, `server-stream`  | 383  |         | 125  | 12.3k         | 856          | 333          |
| Erlang, `client-stream`  | 282  |         |      |               | 820          | 406          |
| Python, `unary`          | 440  | 301     | 156  | 209           | 633          | 155          |
| Python, `bidi`           | 378  | 370     |      |               | 664          | 421          |
| Python, `server-stream`  | 449  | 208     | 268  | 1.6k          | 955          | 133          |
| Python, `client-stream`  | 153  | 506     |      |               | 597          | 484          |
| Swift, `unary`           | 454  |         | 357  | 2.2k          | 666          | 416          |
| Swift, `bidi`            | 437  |         |      |               | 653          | 359          |
| Swift, `server-stream`   | 178  |         | 47   | 13.6k         | 885          | 308          |
| Swift, `client-stream`   | 414  |         |      |               | 631          | 428          |
| Android, `unary`         |      |         |      |               | 781          | 361          |
| Android, `bidi`          |      |         |      |               | 868          | 426          |
| Android, `server-stream` |      |         |      |               | 951          | 484          |
| Android, `client-stream` |      |         |      |               | 828          | 450          |

Round trips of `unary` and `bidi` at p99 / p999, in milliseconds, at about 1%:

| Language, scenario | gRPC      | Connect   | REST      | REST HTTP/1.1 | TrevRPC QUIC | TrevRPC QMux |
| ------------------ | --------- | --------- | --------- | ------------- | ------------ | ------------ |
| Go, `unary`        | 177 / 206 | 140 / 181 | 162 / 194 | 246 / 269     | 122 / 167    | 225 / 395    |
| Go, `bidi`         | 157 / 180 | 193 / 226 |           |               | 113 / 154    | 184 / 253    |
| Rust, `unary`      | 213 / 265 | 187 / 220 | 188 / 329 | 246 / 261     | 160 / 220    | 187 / 247    |
| Rust, `bidi`       | 208 / 837 | 177 / 229 |           |               | 186 / 400    | 191 / 279    |
| Erlang, `unary`    | 221 / 323 |           | 181 / 210 | 246 / 265     | 121 / 158    | 215 / 271    |
| Erlang, `bidi`     | 229 / 325 |           |           |               | 101 / 109    | 186 / 208    |
| Python, `unary`    | 218 / 273 | 176 / 261 | 213 / 222 | 1,391 / 2,436 | 205 / 296    | 234 / 384    |
| Python, `bidi`     | 205 / 476 | 182 / 221 |           |               | 186 / 252    | 186 / 207    |
| Swift, `unary`     | 189 / 233 |           | 208 / 242 | 242 / 249     | 128 / 156    | 183 / 351    |
| Swift, `bidi`      | 193 / 990 |           |           |               | 154 / 207    | 181 / 250    |
| Android, `unary`   |           |           |           |               | 123 / 162    | 179 / 209    |
| Android, `bidi`    |           |           |           |               | 141 / 227    | 200 / 296    |

and at about 3%:

| Language, scenario | gRPC          | Connect       | REST          | REST HTTP/1.1 | TrevRPC QUIC | TrevRPC QMux  |
| ------------------ | ------------- | ------------- | ------------- | ------------- | ------------ | ------------- |
| Go, `unary`        | 904 / 964     | 435 / 1,218   | 634 / 1,112   | 257 / 479     | 268 / 478    | 1,935 / 3,697 |
| Go, `bidi`         | 780 / 3,652   | 446 / 809     |               |               | 203 / 291    | 926 / 3,553   |
| Rust, `unary`      | 625 / 2,008   | 1,985 / 2,073 | 1,116 / 2,032 | 262 / 481     | 303 / 1,839  | 614 / 906     |
| Rust, `bidi`       | 439 / 3,438   | 995 / 1,922   |               |               | 347 / 603    | 1,175 / 1,805 |
| Erlang, `unary`    | 668 / 880     |               | 847 / 1,887   | 265 / 521     | 189 / 234    | 1,307 / 2,210 |
| Erlang, `bidi`     | 545 / 1,310   |               |               |               | 170 / 203    | 438 / 989     |
| Python, `unary`    | 554 / 918     | 442 / 552     | 7,278 / 7,283 | 1,641 / 2,960 | 347 / 636    | 3,486 / 3,505 |
| Python, `bidi`     | 1,825 / 2,040 | 1,854 / 3,681 |               |               | 299 / 465    | 815 / 1,887   |
| Swift, `unary`     | 511 / 1,487   |               | 346 / 3,866   | 249 / 466     | 232 / 308    | 1,828 / 1,912 |
| Swift, `bidi`      | 802 / 1,813   |               |               |               | 263 / 335    | 1,509 / 2,165 |
| Android, `unary`   |               |               |               |               | 212 / 318    | 581 / 731     |
| Android, `bidi`    |               |               |               |               | 206 / 295    | 691 / 1,588   |

Cells over TCP spread widely under loss, where TCP backs off its retransmission timer exponentially when a burst takes several packets in a row, and can wait out most of a 20 s window: 21 of the 76 cells over TCP spread by more than 15% across their three runs at about 1% in bursts and 51 at about 3%, 18 of those by more than 70% (grpc-go's `server-stream` runs carried 21 to 511 messages per second, Rust's QMux `server-stream` 123 to 386, and Python's over QMux 3 to 181). One run of Swift's QMux `client-stream` at about 1% carried no messages at all (against 937 and 1,016 for the others). The QUIC cells spread less: none by more than 15% at about 1%, and three of 24 at about 3% (Go's and Swift's `client-stream` by 16% and 25%, Rust's `unary` by 15%). No run failed.

- **Without loss.** Every native transport completes calls in one round trip (20.1-20.4 ms at the median) and runs at about 64 calls per round trip, except where a client's CPU or a library's windows are the limit: grpcbox carries 1.5-1.9k messages per second, with a 42 ms median unary call, where its stock flow control caps it ([Erlang](#erlang)); the Python client over QUIC streams 11.3-18.2k 1 KiB messages per second and takes 23.7 ms for a unary call, where the other native lanes reach 28-32k (Swift's QUIC 27.0-27.7k); httpx carries 0.3-0.8k unary calls; and the Android emulator 9-23k messages per second and 25-26 ms. QUIC and QMux let a client open four times the server's per-connection stream limit, since a stream's credit comes back about two round trips after the client opened it; with exactly the limit, 64 workers would start only about 32 calls per round trip (see [Load Shedding](Operations-Limits-and-Security.md#load-shedding)).
- **Bursts.** QUIC handles bursts best of the lanes that share one connection. At about 3% in bursts, each language's QUIC carries more than the faster of its own gRPC and Connect libraries in every scenario: Go's 1.7-2.1 times, Erlang's 1.9-2.9 times, Swift's 1.5-5.0 times, Rust's 1.3-1.5 times, the Python client's 1.2-2.1 times and Cronet's 1.7-2.1 times. At about 1%, Go's carries 1.4-1.6 times, Erlang's 1.5-1.8 times, Swift's 1.3-1.6 times, Rust's 1.0-1.25 times, Python's 1.1-1.5 times and Cronet's 1.35-1.5 times. Against the same language's QMux, QUIC carries 1.1-2.3 times at about 1% and 1.2-7.2 times at about 3%.
- **REST over HTTP/1.1 is 64 TCP connections against one.** A burst of loss stalls the worker whose connection it hit, where on one connection it stalls every call, so the pool carries 2.6k unary calls per second at about 1% and 1.9-2.2k at about 3% in Go, Rust, Erlang and Swift (2.1-3.3 times what their QUIC carries over one connection) and 11-21 times the QUIC `server-stream` messages (19.3-20.8k per second at 1% and 12.3-13.6k at 3%, against 1.2-1.8k and 0.64-0.95k). Its tail is the one TCP lane that keeps up with QUIC's at about 3%: unary calls take 249-265 ms at p99 against 189-303 ms for the QUIC lanes of Go, Rust, Erlang and Swift, and 346 ms to 7.3 s for the lanes over one connection. Python's httpx, which spends 1.2-2.4 ms of CPU a call, carries 257 and 209 unary calls per second over HTTP/1.1.
- **The tail.** QUIC's slowest calls finish soonest among the lanes over one connection: at about 3% in bursts, 1 in 100 unary calls takes longer than 189-347 ms over the QUIC lanes against 346 ms to 7.3 s over gRPC, Connect, REST over HTTP/2 and QMux, mostly 0.4-2 s; 1 in 1,000 takes longer than 234-636 ms over QUIC, Rust's 1.8 s aside, the tail of one run, against 0.5 to 7.3 s. Erlang's `bidi` round trips have the shortest tail of any lane at both rates (101 and 109 ms at p99 and p999 at about 1%, 170 and 203 ms at about 3%): the fix of [#1252](https://trev.zip/llc/TrevRPC/pulls/1252) ([#1239](https://trev.zip/llc/TrevRPC/issues/1239), `trevrpc_quic` 3.4.7) took it from 119 and 143 ms and 183 and 223 ms in the session before.
- **Go, Rust, Erlang, Swift and Cronet.** Go's QUIC and Cronet's HTTP/3 lead the lossy cells between them, but for `server-stream`, where Swift's QUIC leads at about 1% (1.8k messages per second against Go's 1.6k) and Python's at about 3% (by 0.4%). Erlang's QUIC comes next, ahead of Rust's in every lossy cell, by 3-34%. The Erlang channel uses erlang_quic's NewReno, set to leave recovery a round trip after a loss rather than erlang_quic's 100 ms ([Erlang](Erlang-Guide.md#delivery)). The Rust channel uses Cubic, counting a window recent bursts used half of as limited ([Datagram messages](#at-a-fixed-rate)); Quinn's BBR is unmaintained, and its replacement, BBRv3, has not yet been merged ([quinn#2481](https://github.com/quinn-rs/quinn/pull/2481), [#773](https://trev.zip/llc/TrevRPC/issues/773)). On the lossy links neither the Rust nor the Erlang channel opens a second connection, since none of them reaches the call or byte rate, or lets streams crowd a connection, that spreads their calls ([Rust](Rust-Guide.md#several-quic-connections), [Erlang](Erlang-Guide.md#several-quic-connections)). Go's QUIC carries about what it did in the session of 2026-12-03 at about 3% (777 unary calls per second against 782), but its unary tail is longer, p99 268 ms and p999 478 ms against 233 and 309 then. quic-go went from 0.66 to 0.67 in between, which reworked its loss recovery, but this session did not test whether that is the cause.
- **QMux** runs over TCP, so a lost segment stalls every stream on the connection, just as it does for gRPC, Connect and REST over HTTP/2. It runs from 0.65 to 1.4 times the faster of its language's gRPC and Connect at about 1%, and from 0.3 to 1.7 times at about 3% in bursts, where every transport over TCP spreads widely.
- Real-time traffic on these links is in [Datagram messages](#at-a-fixed-rate): `--table lossy` also runs `paced` and `unreliable-paced`.

## Access networks

Phones and laptops mostly reach a server over Wi-Fi or a cellular link, and those retransmit lost frames below IP, so what an application sees is delay, a bottleneck with a deep queue, a capacity that changes as the phone moves, and outages when a laptop roams between access points or a phone hands over between cells, far more than loss ([#734](https://trev.zip/llc/TrevRPC/issues/734) has the measurements). `--table access` runs the cells of [Lossy links](#lossy-links) over five profiles built from published measurements, which [`bench/tables.py`](https://trev.zip/llc/TrevRPC/src/branch/main/bench/tables.py) cites:

| Profile        | Round trip                                                          | Rate                                                            | Queue            | Loss  | Outages                         |
| -------------- | ------------------------------------------------------------------- | --------------------------------------------------------------- | ---------------- | ----- | ------------------------------- |
| Wi-Fi          | 20 ms, plus a few ms, and up to 60 ms in episodes 4 s of every 10 s | 100 Mbit/s, shared                                              | about 120 ms     | none  | none                            |
| Wi-Fi, roaming | the same                                                            | the same                                                        | the same         | none  | 400 ms every 5 s, dropped       |
| LTE            | 60 ms                                                               | 20 Mbit/s down, 5 Mbit/s up                                     | about 1 s each   | 0.05% | none                            |
| LTE, driving   | 60 ms                                                               | a recorded drive's, every 100 ms: 5.5 Mbit/s down at the median | up to 1 s each   | 0.05% | where the trace has no capacity |
| 5G             | 70 ms                                                               | 40 Mbit/s down, 12 Mbit/s up                                    | about 0.5 s each | none  | 170 ms every 5 s, held          |

Wi-Fi's extra delay comes from netem's `slot`, which holds packets and releases them in bursts, as an aggregating link layer does: small slots most of the time, which give the median measured on a campus network, and episodes of large ones, which give its tail of 250 ms and more at p99. One medium carries both directions, so they share one queue. The cellular profiles give each direction its own queue and rate. "LTE, driving" steps each direction's rate through 23 s of Mahimahi's Verizon LTE driving trace, which matches the whole trace's rates. A roaming outage drops every packet both ways; a 5G handover holds them and lets them go when it ends, as the network forwards what the old cell held to the new one. Handovers on a real phone are rarer than every 5 s; this rate gives each window four of them. The profile syntax is in [`bench/README.md`](https://trev.zip/llc/TrevRPC/src/branch/main/bench/README.md#network-emulation).

`--table access` on the [bench host](#the-bench-host): the same 64 workers, 1 KiB messages and 10 messages per streaming call as [Lossy links](#lossy-links), in 20 s windows after 3 s of warmup. Messages per second, TrevRPC's clients first: each runtime's client against its own server, Python, Swift and Android against the Go server, Android over HTTP/3 in the QUIC columns and HTTP/2 in the QMux ones.

| Scenario        | Profile        | Go QUIC | Rust QUIC | Erlang QUIC | Python QUIC | Swift QUIC | Android HTTP/3 | Go QMux | Rust QMux | Erlang QMux | Python QMux | Swift QMux | Android HTTP/2 |
| --------------- | -------------- | ------- | --------- | ----------- | ----------- | ---------- | -------------- | ------- | --------- | ----------- | ----------- | ---------- | -------------- |
| `unary`         | Wi-Fi          | 1.7k    | 1.8k      | 1.7k        | 1.6k        | 1.7k       | 1.5k           | 1.8k    | 1.7k      | 1.7k        | 1.6k        | 1.7k       | 1.5k           |
| `unary`         | Wi-Fi, roaming | 1.5k    | 1.5k      | 1.5k        | 1.5k        | 1.4k       | 1.4k           | 1.4k    | 1.4k      | 1.4k        | 1.3k        | 1.5k       | 1.1k           |
| `unary`         | LTE            | 532     | 544       | 539         | 520         | 529        | 465            | 514     | 522       | 517         | 499         | 512        | 475            |
| `unary`         | LTE, driving   | 453     | 475       | 465         | 442         | 456        | 404            | 414     | 440       | 426         | 413         | 413        | 384            |
| `unary`         | 5G             | 870     | 870       | 868         | 865         | 863        | 851            | 868     | 869       | 865         | 856         | 860        | 851            |
| `bidi`          | Wi-Fi          | 1.7k    | 1.8k      | 1.8k        | 1.7k        | 1.7k       | 1.7k           | 1.8k    | 1.8k      | 1.7k        | 1.5k        | 1.7k       | 1.6k           |
| `bidi`          | Wi-Fi, roaming | 1.5k    | 1.5k      | 1.5k        | 1.5k        | 1.4k       | 1.5k           | 1.4k    | 1.4k      | 1.4k        | 1.3k        | 1.4k       | 1.2k           |
| `bidi`          | LTE            | 562     | 558       | 558         | 533         | 552        | 562            | 530     | 527       | 530         | 503         | 536        | 528            |
| `bidi`          | LTE, driving   | 463     | 480       | 467         | 446         | 425        | 452            | 443     | 456       | 438         | 436         | 443        | 429            |
| `bidi`          | 5G             | 870     | 869       | 870         | 866         | 864        | 864            | 870     | 869       | 862         | 853         | 862        | 845            |
| `server-stream` | Wi-Fi          | 7.3k    | 6.9k      | 7.2k        | 7.2k        | 4.0k       | 4.8k           | 7.5k    | 7.5k      | 7.4k        | 7.5k        | 7.6k       | 7.4k           |
| `server-stream` | Wi-Fi, roaming | 5.8k    | 6.0k      | 6.1k        | 6.0k        | 2.7k       | 4.0k           | 5.8k    | 6.2k      | 6.2k        | 5.9k        | 6.2k       | 5.4k           |
| `server-stream` | LTE            | 1.6k    | 1.9k      | 1.8k        | 2.0k        | 1.7k       | 1.6k           | 1.4k    | 1.4k      | 1.5k        | 1.6k        | 1.7k       | 1.5k           |
| `server-stream` | LTE, driving   | 655     | 662       | 634         | 630         | 647        | 620            | 641     | 630       | 627         | 622         | 654        | 633            |
| `server-stream` | 5G             | 4.5k    | 4.5k      | 4.4k        | 4.4k        | 3.0k       | 4.3k           | 4.5k    | 4.5k      | 4.5k        | 4.4k        | 4.4k       | 4.4k           |
| `client-stream` | Wi-Fi          | 4.2k    | 4.0k      | 4.4k        | 3.8k        | 3.3k       | 3.2k           | 4.6k    | 4.6k      | 4.6k        | 4.6k        | 4.7k       | 4.3k           |
| `client-stream` | Wi-Fi, roaming | 3.4k    | 3.5k      | 4.1k        | 3.3k        | 2.7k       | 2.9k           | 3.8k    | 3.9k      | 3.8k        | 3.6k        | 3.4k       | 3.3k           |
| `client-stream` | LTE            | 548     | 576       | 544         | 554         | 529        | 488            | 558     | 484       | 560         | 562         | 508        | 536            |
| `client-stream` | LTE, driving   | 464     | 494       | 474         | 446         | 419        | 416            | 443     | 459       | 478         | 485         | 464        | 458            |
| `client-stream` | 5G             | 1.2k    | 1.4k      | 1.3k        | 1.4k        | 1.1k       | 1.1k           | 1.4k    | 1.4k      | 1.3k        | 1.4k        | 1.4k       | 1.3k           |

The baselines of this table are Go's: grpc-go, connect-go and Go's REST over HTTP/2 on one connection and over HTTP/1.1 with a pool of 64 (`bench/tables.py` runs no other language's on these links). `unary` and `server-stream`, messages per second:

| Scenario        | Profile        | Go gRPC | Go Connect | Go REST | Go REST HTTP/1.1 |
| --------------- | -------------- | ------- | ---------- | ------- | ---------------- |
| `unary`         | Wi-Fi          | 1.8k    | 1.8k       | 1.8k    | 1.8k             |
| `unary`         | Wi-Fi, roaming | 1.3k    | 1.4k       | 1.3k    | 1.6k             |
| `unary`         | LTE            | 529     | 500        | 485     | 494              |
| `unary`         | LTE, driving   | 448     | 403        | 400     | 423              |
| `unary`         | 5G             | 867     | 868        | 868     | 869              |
| `server-stream` | Wi-Fi          | 7.3k    | 7.1k       | 7.0k    | 7.1k             |
| `server-stream` | Wi-Fi, roaming | 6.2k    | 5.5k       | 5.6k    | 6.3k             |
| `server-stream` | LTE            | 1.5k    | 1.2k       | 1.1k    | 2.1k             |
| `server-stream` | LTE, driving   | 640     | 622        | 622     | 615              |
| `server-stream` | 5G             | 4.4k    | 4.2k       | 4.2k    | 4.2k             |

Round trips of `unary` and `bidi` at p99 / p999, in milliseconds:

| Scenario | Profile        | Go QUIC     | Rust QUIC   | Erlang QUIC | Python QUIC | Swift QUIC  | Android HTTP/3 | Go QMux     | Rust QMux   | Erlang QMux | Python QMux | Swift QMux  | Android HTTP/2 |
| -------- | -------------- | ----------- | ----------- | ----------- | ----------- | ----------- | -------------- | ----------- | ----------- | ----------- | ----------- | ----------- | -------------- |
| `unary`  | Wi-Fi          | 315 / 423   | 268 / 475   | 290 / 402   | 301 / 394   | 310 / 508   | 317 / 497      | 233 / 344   | 287 / 316   | 276 / 375   | 296 / 318   | 278 / 395   | 278 / 393      |
| `unary`  | Wi-Fi, roaming | 323 / 1,000 | 459 / 1,118 | 366 / 1,101 | 362 / 757   | 402 / 1,124 | 495 / 1,023    | 470 / 779   | 398 / 759   | 399 / 1,568 | 420 / 916   | 431 / 739   | 727 / 1,660    |
| `unary`  | LTE            | 165 / 236   | 145 / 207   | 119 / 119   | 194 / 253   | 157 / 196   | 219 / 289      | 226 / 243   | 218 / 235   | 226 / 293   | 232 / 241   | 242 / 325   | 248 / 269      |
| `unary`  | LTE, driving   | 497 / 2,710 | 501 / 2,684 | 506 / 2,701 | 517 / 2,730 | 516 / 2,698 | 551 / 2,741    | 522 / 2,738 | 511 / 2,682 | 516 / 3,208 | 516 / 2,703 | 518 / 2,726 | 569 / 2,806    |
| `unary`  | 5G             | 223 / 248   | 224 / 247   | 219 / 240   | 230 / 256   | 223 / 248   | 228 / 248      | 219 / 241   | 221 / 241   | 223 / 241   | 222 / 241   | 221 / 242   | 222 / 241      |
| `bidi`   | Wi-Fi          | 293 / 366   | 250 / 302   | 278 / 501   | 283 / 423   | 298 / 396   | 279 / 361      | 266 / 324   | 303 / 445   | 293 / 418   | 293 / 501   | 275 / 407   | 302 / 404      |
| `bidi`   | Wi-Fi, roaming | 330 / 1,266 | 342 / 904   | 396 / 978   | 357 / 789   | 388 / 1,009 | 364 / 950      | 479 / 1,008 | 381 / 747   | 351 / 1,484 | 518 / 1,184 | 501 / 733   | 731 / 1,331    |
| `bidi`   | LTE            | 159 / 214   | 163 / 232   | 115 / 116   | 174 / 288   | 164 / 226   | 154 / 199      | 223 / 255   | 222 / 235   | 214 / 229   | 236 / 282   | 217 / 256   | 213 / 232      |
| `bidi`   | LTE, driving   | 493 / 2,675 | 496 / 2,674 | 493 / 2,680 | 529 / 2,694 | 514 / 2,696 | 495 / 2,674    | 589 / 2,653 | 487 / 2,691 | 501 / 2,687 | 505 / 2,699 | 510 / 2,702 | 504 / 2,712    |
| `bidi`   | 5G             | 225 / 248   | 226 / 257   | 220 / 234   | 224 / 244   | 221 / 243   | 229 / 244      | 221 / 240   | 223 / 240   | 221 / 240   | 221 / 241   | 221 / 241   | 224 / 242      |

and of Go's baselines:

| Scenario | Profile        | Go gRPC     | Go Connect  | Go REST     | Go REST HTTP/1.1 |
| -------- | -------------- | ----------- | ----------- | ----------- | ---------------- |
| `unary`  | Wi-Fi          | 246 / 351   | 275 / 410   | 225 / 374   | 270 / 310        |
| `unary`  | Wi-Fi, roaming | 669 / 981   | 480 / 1,146 | 434 / 1,561 | 278 / 539        |
| `unary`  | LTE            | 216 / 232   | 233 / 310   | 238 / 256   | 130 / 457        |
| `unary`  | LTE, driving   | 479 / 770   | 535 / 2,737 | 595 / 2,896 | 532 / 2,855      |
| `unary`  | 5G             | 220 / 241   | 219 / 241   | 219 / 241   | 218 / 241        |
| `bidi`   | Wi-Fi          | 264 / 413   | 271 / 501   |             |                  |
| `bidi`   | Wi-Fi, roaming | 443 / 1,553 | 540 / 1,131 |             |                  |
| `bidi`   | LTE            | 210 / 231   | 223 / 244   |             |                  |
| `bidi`   | LTE, driving   | 483 / 2,689 | 647 / 2,743 |             |                  |
| `bidi`   | 5G             | 220 / 241   | 219 / 237   |             |                  |

How long each client took after an outage or handover to get back to 90% of its throughput before it, the median over the window's outages, in milliseconds:

| Scenario        | Profile        | Go QUIC | Rust QUIC | Erlang QUIC | Python QUIC | Swift QUIC | Android HTTP/3 | Go QMux | Rust QMux | Erlang QMux | Python QMux | Swift QMux | Android HTTP/2 |
| --------------- | -------------- | ------- | --------- | ----------- | ----------- | ---------- | -------------- | ------- | --------- | ----------- | ----------- | ---------- | -------------- |
| `unary`         | Wi-Fi, roaming | 334     | 428       | 387         | 201         | 340        | 40             | 73      | 170       | 459         | 402         | 181        | 648            |
| `unary`         | 5G             | 14      | 9         | 24          | 30          | 70         | 16             | 55      | 50        | 40          | 81          | 159        | 34             |
| `bidi`          | Wi-Fi, roaming | 234     | 131       | 337         | 153         | 341        | 10             | 474     | 175       | 459         | 548         | 178        | 659            |
| `bidi`          | 5G             | 14      | 59        | 17          | 32          | 70         | 28             | 55      | 49        | 31          | 284         | 108        | 39             |
| `server-stream` | Wi-Fi, roaming | 438     | 328       | 284         | 451         | 239        | 24             | 176     | 222       | 455         | 499         | 231        | 220            |
| `server-stream` | 5G             | 64      | 9         | 16          | 37          | 70         | 11             | 54      | 50        | 31          | 33          | 59         | 40             |
| `client-stream` | Wi-Fi, roaming | 183     | 431       | 90          | 303         | 189        | 181            | 178     | 318       | 552         | 408         | 376        | 642            |
| `client-stream` | 5G             | 14      | 10        | 13          | 38          | 20         | 36             | 6       | 50        | 32          | 29          | 10         | 30             |

Paced messages, 25 per second from each of 64 workers, as p50 / p90 / p99 with the share of echoes that did not arrive within 500 ms (lost, for a datagram; later than 500 ms, for a stream):

| Runtime | Profile        | QUIC datagrams            | QUIC stream               | QMux stream (unreliable-paced) |
| ------- | -------------- | ------------------------- | ------------------------- | ------------------------------ |
| Go      | Wi-Fi          | 22.9 / 175 / 322 ms, 9.9% | 24.0 / 171 / 373 ms, 0.2% | 23.9 / 157 / 335 ms            |
| Go      | Wi-Fi, roaming | 23.6 / 247 / 459 ms, 12%  | 23.9 / 287 / 476 ms, 8.6% | 24.4 / 255 / 471 ms, 14%       |
| Go      | LTE            | 65 / 69 / 71 ms, 0.2%     | 66 / 70 / 74 ms           | 66 / 81 / 142 ms               |
| Go      | LTE, driving   | 63 / 72 / 314 ms, 14%     | 64 / 164 / 410 ms, 6.7%   | 64 / 91 / 348 ms, 16%          |
| Go      | 5G             | 72 / 74 / 219 ms, 1.4%    | 72 / 74 / 221 ms          | 72 / 74 / 238 ms               |
| Rust    | Wi-Fi          | 24.1 / 191 / 303 ms       | 23.8 / 220 / 363 ms, 0.2% | 24.5 / 148 / 258 ms            |
| Rust    | Wi-Fi, roaming | 24.3 / 281 / 440 ms, 7.4% | 24.5 / 272 / 469 ms, 6.5% | 24.5 / 275 / 460 ms, 17%       |
| Rust    | LTE            | 65 / 70 / 72 ms, 0.1%     | 66 / 71 / 73 ms           | 68 / 82 / 142 ms               |
| Rust    | LTE, driving   | 63 / 73 / 391 ms, 16%     | 64 / 74 / 368 ms, 17%     | 64 / 82 / 260 ms, 17%          |
| Rust    | 5G             | 73 / 74 / 225 ms          | 73 / 74 / 226 ms          | 73 / 74 / 203 ms               |
| Erlang  | Wi-Fi          | 24.5 / 183 / 347 ms, 0.2% | 24.4 / 157 / 269 ms       | 24.6 / 208 / 349 ms            |
| Erlang  | Wi-Fi, roaming | 24.2 / 188 / 310 ms, 11%  | 24.7 / 245 / 441 ms, 3.5% | 25.4 / 304 / 465 ms, 12%       |
| Erlang  | LTE            | 65 / 68 / 69 ms, 0.1%     | 66 / 69 / 69 ms           | 67 / 69 / 116 ms               |
| Erlang  | LTE, driving   | 63 / 71 / 298 ms, 15%     | 63 / 71 / 276 ms, 16%     | 64 / 73 / 256 ms, 16%          |
| Erlang  | 5G             | 73 / 74 / 207 ms          | 72 / 73 / 207 ms          | 73 / 74 / 205 ms               |
| Python  | Wi-Fi          | 23.9 / 163 / 287 ms, 9.3% | 25.2 / 171 / 304 ms       | 25.0 / 166 / 293 ms            |
| Python  | Wi-Fi, roaming | 23.6 / 160 / 267 ms, 15%  | 25.2 / 253 / 470 ms, 7.6% | 24.9 / 230 / 452 ms, 14%       |
| Python  | LTE            | 65 / 68 / 68 ms, 0.1%     | 66 / 69 / 69 ms           | 68 / 70 / 108 ms               |
| Python  | LTE, driving   | 63 / 115 / 468 ms, 11%    | 63 / 70 / 210 ms, 16%     | 64 / 84 / 280 ms, 17%          |
| Python  | 5G             | 72 / 72 / 224 ms, 1.6%    | 72 / 73 / 221 ms          | 72 / 73 / 236 ms               |
| Swift   | Wi-Fi          | 23.3 / 183 / 346 ms, 9.8% | 24.6 / 202 / 336 ms       | 23.9 / 164 / 306 ms            |
| Swift   | Wi-Fi, roaming | 23.8 / 232 / 476 ms, 17%  | 24.7 / 233 / 466 ms, 13%  | 24.8 / 280 / 466 ms, 14%       |
| Swift   | LTE            | 66 / 69 / 77 ms, 0.2%     | 68 / 76 / 109 ms          | 67 / 70 / 85 ms                |
| Swift   | LTE, driving   | 63 / 75 / 319 ms, 15%     | 66 / 82 / 385 ms, 15%     | 64 / 80 / 286 ms, 15%          |
| Swift   | 5G             | 72 / 74 / 213 ms, 1.6%    | 74 / 76 / 213 ms          | 73 / 74 / 237 ms               |
| Android | Wi-Fi          |                           | 24.0 / 185 / 295 ms       |                                |
| Android | Wi-Fi, roaming |                           | 24.6 / 205 / 418 ms, 3.7% |                                |
| Android | LTE            |                           | 61 / 61 / 66 ms           |                                |
| Android | LTE, driving   |                           | 60 / 305 / 474 ms, 4.0%   |                                |
| Android | 5G             |                           | 71 / 71 / 220 ms          |                                |

- **On these links the round trip and the bottleneck set the rate, not the transport.** `unary` and `bidi` run within 2-18% of each other across the ten native lanes on every profile, within 2% on 5G. QUIC leads by a few percent on roaming Wi-Fi and on LTE, with and without the trace (1,432-1,546 calls and round trips per second over QUIC while roaming against 1,305-1,501 over QMux, and 442-475 `unary` against 413-440 while driving). What [Lossy links](#lossy-links) shows, QUIC carrying up to twice what one TCP connection does, is a property of random and burst loss, which these links mostly hide as delay.
- **REST over HTTP/1.1 is the one Go baseline that stands out, as 64 connections against one.** While roaming it makes 1.6k unary calls per second against 1.3-1.4k for grpc-go, connect-go and REST over HTTP/2, with a p99 of 278 ms against 434-669 ms; on LTE it makes 130 ms at p99 against 216-238 ms, though 457 ms at p999, and streams 2.1k messages per second against 1.1-1.5k. Each of its connections has a congestion window of its own, so a rare loss stalls one worker, not every call. On Wi-Fi, on 5G and while driving it is level with them.
- **LTE's 0.05% loss shows in the tail.** Over one TCP connection every lane's p99 is 210-248 ms, where a lost segment holds every stream on the connection; over Go's, Rust's, Erlang's and Swift's QUIC unary calls answer in 119-165 ms and `bidi` round trips in 115-164 ms, and Cronet's `bidi` in 154 ms (its unary calls at p99 219 ms, as the TCP lanes'). The Python client's QUIC, whose event loop runs behind, answers in 174-194 ms.
- **5G handovers cost every transport the same.** A 170 ms handover holds every packet and then lets it go, so nothing is lost and nothing needs recovering: every lane answers in 218-230 ms at p99, 1.5-1.6% of its calls take longer than twice the round trip, and most lanes are back at full rate 6-110 ms after the handover (Swift's QMux `unary` calls after 159 ms and Python's QMux `bidi` round trips after 284 ms).
- **Roaming outages** hold every call in flight for 400 ms; the slowest calls take 0.5-1.7 s at p999 on every lane, and how soon a lane is back at full rate swings from 10 ms to 660 ms without favouring either transport.
- **On Wi-Fi the episodes set the tail.** Every lane's p99 is 225-317 ms, from the episodes of large slots, and paced messages arrive in 148-220 ms at p90, so datagrams gain nothing there over a stream; Go's, Python's and Swift's datagrams lose 9-10% when the slots back up their queue, and Rust's and Erlang's almost none.
- **Datagrams don't wait out a capacity dip either.** On LTE while driving, every lane, datagrams or stream, loses 7-17% of paced messages to echoes later than 500 ms (Cronet's stream 4%), since the trace's capacity falls near zero; a datagram that cannot be sent is as late as a stream message waiting behind it. On LTE without the trace, paced echoes over QMux reach 85-142 ms at p99, where QUIC's stay within 68-77 ms (Swift's stream 109 ms).
- **Streams are mostly level.** On every profile downloads and uploads run within 7-24% of each other across the native lanes, with these exceptions: Swift's QUIC downloads, at 4.0k messages per second on Wi-Fi, 2.7k while roaming and 3.0k on 5G against 6.9-7.6k, 5.8-6.2k and 4.4-4.5k for the other lanes; the Android emulator's HTTP/3 downloads on Wi-Fi (4.8k against 6.9-7.6k, and 4.0k against 5.8-6.2k while roaming); uploads on Wi-Fi, from 3.2k (Cronet) and 3.3k (Swift's QUIC) to 4.7k; uploads while roaming, from 2.7k (Swift's QUIC) to 4.1k (Erlang over QUIC); and downloads behind LTE's second of queue, 1.1k to 2.1k, whose runs vary up to 53% (Go's QMux the most) and so rank nothing.
- **Limits of the profiles.** The p99 tail of real Wi-Fi comes in episodes of minutes, which a 20 s window either catches or misses; outages drop packets, where some roaming keeps them; and poor coverage, where 64 workers complete nothing, runs on its own ([Poor coverage](#poor-coverage)). Statistics that would summarize these links better than a median of three are [#740](https://trev.zip/llc/TrevRPC/issues/740).

## Poor coverage

`--table coverage` runs LTE at its 5th percentile ([#734](https://trev.zip/llc/TrevRPC/issues/734)'s sources): a 467 ms round trip, 0.5 Mbit/s down and 38 kbit/s up, behind byte-sized cellular buffers that hold 2.4 s down and 9.5 s up at these rates. 64 workers complete nothing there, so it runs one and four, with 1 KiB messages, 10 per streaming call, in 20 s windows after 3 s of warmup, and without the paced scenarios, whose messages would arrive right at their 500 ms deadline.

Messages per second, with the median call's time in brackets; TrevRPC's clients, each against its own server and the Python, Swift and Android clients against the Go server:

| Scenario, workers  | Go QUIC        | Rust QUIC      | Erlang QUIC    | Python QUIC    | Swift QUIC     | Android HTTP/3 | Go QMux        | Rust QMux      | Erlang QMux    | Python QMux    | Swift QMux     | Android HTTP/2 |
| ------------------ | -------------- | -------------- | -------------- | -------------- | -------------- | -------------- | -------------- | -------------- | -------------- | -------------- | -------------- | -------------- |
| `unary`, 1         | 1.3 (739 ms)   | 1.4 (726 ms)   | 1.4 (727 ms)   | 1.4 (724 ms)   | 1.4 (737 ms)   | 1.3 (771 ms)   | 1.3 (744 ms)   | 1.4 (729 ms)   | 1.4 (731 ms)   | 1.4 (743 ms)   | 1.4 (743 ms)   | 1.3 (781 ms)   |
| `unary`, 4         | 3.8 (1027 ms)  | 4.0 (966 ms)   | 3.9 (968 ms)   | 4.0 (1015 ms)  | 4.0 (1017 ms)  | 3.3 (1201 ms)  | 3.6 (1092 ms)  | 4.0 (976 ms)   | 4.0 (1003 ms)  | 3.6 (1087 ms)  | 3.6 (1087 ms)  | 3.2 (1255 ms)  |
| `server-stream`, 1 | 10.5 (907 ms)  | 11.0 (899 ms)  | 11.0 (904 ms)  | 11.0 (891 ms)  | 11.2 (897 ms)  | 10.4 (955 ms)  | 11.0 (902 ms)  | 11.0 (901 ms)  | 11.0 (902 ms)  | 11.0 (901 ms)  | 11.0 (901 ms)  | 10.5 (940 ms)  |
| `server-stream`, 4 | 29.3 (1310 ms) | 31.7 (1230 ms) | 29.4 (1294 ms) | 26.7 (1482 ms) | 31.6 (1256 ms) | 26.4 (1509 ms) | 31.5 (1268 ms) | 32.0 (1208 ms) | 32.5 (1213 ms) | 32.0 (1263 ms) | 32.0 (1263 ms) | 29.5 (1362 ms) |
| `client-stream`, 1 | 3.5 (3010 ms)  | 3.5 (2956 ms)  | 3.5 (3007 ms)  | 3.5 (2960 ms)  | 3.5 (3006 ms)  | 3.5 (3066 ms)  | 3.5 (2987 ms)  | 3.0 (2949 ms)  | 3.0 (2950 ms)  | 3.0 (2979 ms)  | 3.5 (3083 ms)  | 3.5 (3114 ms)  |
| `client-stream`, 4 | 3.9 (7716 ms)  | 4.0 (10085 ms) | 3.0 (10178 ms) | 4.0 (10859 ms) | 4.2 (9891 ms)  | 3.5 (9828 ms)  | 4.5 (10110 ms) | 4.0 (9721 ms)  | 3.5 (10266 ms) | 4.0 (9692 ms)  | 4.0 (10488 ms) | 4.0 (10506 ms) |

Go's baselines, `unary` and `server-stream` (REST streams no requests), in the same form:

| Scenario, workers  | Go gRPC        | Go Connect     | Go REST        | Go REST HTTP/1.1 |
| ------------------ | -------------- | -------------- | -------------- | ---------------- |
| `unary`, 1         | 1.3 (770 ms)   | 1.4 (762 ms)   | 1.4 (764 ms)   | 1.4 (753 ms)     |
| `unary`, 4         | 3.9 (1039 ms)  | 3.6 (1113 ms)  | 3.5 (1120 ms)  | 3.6 (1064 ms)    |
| `server-stream`, 1 | 10.5 (925 ms)  | 10.4 (959 ms)  | 10.4 (950 ms)  | 10.8 (936 ms)    |
| `server-stream`, 4 | 31.0 (1305 ms) | 25.1 (1588 ms) | 25.0 (1611 ms) | 27.7 (1358 ms)   |

- **Every lane is level.** One unary call at a time takes 724-781 ms at the median, a round trip and about a quarter second for its request's 1 KiB to cross the 38 kbit/s uplink, and four in flight take 966-1,255 ms. A download of ten 1 KiB messages takes 0.89-0.96 s with one worker and 1.2-1.6 s with four, and an upload of ten 2.9-3.1 s with one and 7.7-10.9 s with four, as the uplink's queue fills. Downloads with four workers carry 25-32 messages per second on every lane, the Go baselines over HTTP/2 other than gRPC (Connect and REST, 25.0-25.1) at the low end.
- **Too few calls to rank.** A 20 s window holds 6-81 calls here, so the runs of a cell spread by up to 28% (Cronet's HTTP/3 uploads with four workers, the most; Go's QMux's, 22%), and the differences between lanes are within that spread.

## Congestion control

The Rust runtime, and every runtime on it, can send with Cubic, its default, or with [BBRv3](Congestion-Control.md), which is experimental. Every other table on this page uses Cubic. These compare the two on the links of [Access networks](#access-networks) and [Lossy links](#lossy-links), Rust client against Rust server over QUIC, with the same controller on both ends:

```sh
nix run .#trevrpc-bench -- --table access --congestion-control bbr3
nix run .#trevrpc-bench -- --table lossy --congestion-control bbr3
```

They come from a session of their own on the [bench host](#the-bench-host) on 2026-12-29, with the BBRv3 of `trev-quinn` 0.1.6, as medians of five runs, each on two cores while others ran on the rest. Compare the two controllers with each other, not with the other tables. Messages per second, Cubic / BBRv3:

| Link                 | `unary`     | `bidi`      | `server-stream` | `client-stream` |
| -------------------- | ----------- | ----------- | --------------- | --------------- |
| Wi-Fi                | 1.8k / 1.8k | 1.8k / 1.8k | 7.5k / 7.5k     | 4.6k / 4.4k     |
| Wi-Fi, roaming       | 1.5k / 1.5k | 1.5k / 1.5k | 6.4k / 6.6k     | 3.9k / 4.0k     |
| LTE                  | 542 / 534   | 562 / 551   | 1.8k / 2.2k     | 584 / 560       |
| LTE, driving         | 472 / 475   | 478 / 480   | 662 / 633       | 506 / 473       |
| 5G                   | 869 / 870   | 869 / 870   | 4.5k / 4.5k     | 1.4k / 1.3k     |
| 20 ms, no loss       | 3.2k / 3.2k | 3.2k / 3.2k | 31.7k / 31.7k   | 31.5k / 31.5k   |
| 20 ms, about 1% loss | 990 / 2.0k  | 984 / 2.3k  | 1.2k / 15.6k    | 1.0k / 13.6k    |
| 20 ms, about 3% loss | 617 / 989   | 662 / 968   | 756 / 4.1k      | 641 / 1.0k      |

Latency at p99, in milliseconds, Cubic / BBRv3; for the streams, of a whole call of 10 messages:

| Link                 | `unary`     | `bidi`      | `server-stream` | `client-stream` | `paced`     | `unreliable-paced` |
| -------------------- | ----------- | ----------- | --------------- | --------------- | ----------- | ------------------ |
| Wi-Fi                | 278 / 263   | 282 / 273   | 342 / 333       | 437 / 399       | 342 / 327   | 334 / 307          |
| Wi-Fi, roaming       | 411 / 334   | 393 / 362   | 817 / 794       | 893 / 723       | 456 / 443   | 326 / 326          |
| LTE                  | 129 / 213   | 147 / 204   | 833 / 445       | 1,782 / 1,383   | 75 / 70     | 73 / 69            |
| LTE, driving         | 501 / 499   | 504 / 489   | 2,767 / 2,877   | 2,301 / 2,068   | 282 / 308   | 276 / 320          |
| 5G                   | 226 / 223   | 225 / 223   | 266 / 269       | 793 / 711       | 228 / 226   | 228 / 224          |
| 20 ms, no loss       | 20.2 / 20.2 | 20.2 / 20.2 | 20.3 / 20.3     | 20.6 / 20.5     | 20.4 / 20.4 | 20.3 / 20.3        |
| 20 ms, about 1% loss | 168 / 76    | 181 / 59    | 845 / 78        | 1,380 / 148     | 40 / 40     | 27.2 / 20.3        |
| 20 ms, about 3% loss | 297 / 201   | 328 / 189   | 1,424 / 506     | 1,885 / 1,205   | 52 / 43     | 27.3 / 20.3        |

- **BBRv3 fills LTE's downlink, where Cubic often leaves a part of it unused.** It downloads 27% more, with about half the latency at p99. The gain depends on Cubic, whose runs ranged from 1.4k to 2.1k messages per second, while BBRv3's were all within 1% of 2.2k. A session the day before had Cubic's median lower, and a gain of 55%. Uploads there are 4% slower, and were 1% slower in runs of 40 s.
- **Bursts of loss that are not congestion cost it far less.** Calls run about 1.5 to 2.3 times as fast, uploads 1.6-13 times and downloads 5-13 times. These two links have no rate limit, so there is always more bandwidth for BBRv3 to find; a real link's rate caps the gain. Its rates also vary more from run to run: 4.5k to 16.2k uploaded messages per second at about 1% loss.
- **On Wi-Fi, while roaming, on 5G and without loss, the two are close.** Every rate is within 5%, and all but one within 3%.
- **Small calls on LTE have a longer tail with it.** `unary` calls take 213 ms at p99 against Cubic's 129 ms, and `bidi` round trips 204 against 147 ms. They make 2% fewer calls. That is BBRv3 [measuring the round trip](#where-bbrv3-trails-cubic), and takes enough calls in flight to keep the uplink full.
- **On LTE while driving, downloads are 4% slower and uploads 7%,** though both vary by more than that from run to run. The link's rate changes faster than BBRv3 looks for more bandwidth. Messages at a fixed rate have a higher p99 there, but [no fewer of them arrive in time](#where-bbrv3-trails-cubic): 85.2% against 84.8% on a stream, and 86.2% against 85.6% in datagrams.
- **Elsewhere, messages at a fixed rate arrive as soon as with Cubic, or sooner.** On LTE, p99 is 69-70 ms against 73-75 ms. Under bursts of loss, datagrams take 20 ms against 27 ms, and messages on a stream 40-43 against 40-52 ms. On Wi-Fi and while roaming, the runs vary most.

The [`link` table](#compression) shows little difference either, on a 100 Mbit/s link with a 20 ms round trip: over five runs of each on 2026-12-30, 13 of its 15 cells for Rust over QUIC are within 1% of each other, and BBRv3 uploads 1-3% more in the other two. The slowest 1% of 4 KiB uploads take longer with it, though: 237-252 against 194-198 ms at p99 with compression, and 1,222 against 1,128 ms without.

### Where BBRv3 trails Cubic

To find out why, an earlier session on 2026-12-29 repeated those cells with `trev-quinn` 0.1.4, and with builds of its BBRv3 that had one part of it switched off or changed at a time. The gaps that remain follow from its design. The figures here are that session's own, those of unchanged BBRv3 included, so compare them with each other rather than with the tables above and below.

**Small calls on LTE.** When no round trip has come close to the shortest one for 10 s, BBRv3 sends less for at least 200 ms, to let the queue drain and measure the path without it. With 64 `unary` calls in flight, which is more than the uplink holds, the calls themselves keep a queue there, so this happens every 10 s and shows up in the slowest 1%: they took 210 ms, against Cubic's 161 ms, and 118 ms with the measurement switched off. But the measurement also drains the queue for others: in an earlier session, with calls like these next to a BBRv3 download on the 10 Mbit/s link with a 10 BDP queue, leaving it out raised the median of a small call on a third connection from 98 to 133 ms (three runs, on `trev-quinn` 0.1.2 with most of the later changes). Fewer calls leave the queue empty often enough to do without it. Latency at p99 in milliseconds, the median of three runs of 40 s, or five for 64 calls:

| Calls in flight | Cubic | BBRv3 |
| --------------- | ----- | ----- |
| 8               | 63    | 63    |
| 16              | 63    | 63    |
| 24              | 65    | 63    |
| 32              | 63    | 64    |
| 48              | 129   | 141   |
| 64              | 161   | 210   |

**Downloads on LTE while driving.** BBRv3 looks for more bandwidth every 2-3 s, or sooner once as many round trips have passed as the path holds packets, up to 63. The draft chose that pace to share links with Reno and Cubic. So it can miss part of what the link offers for a second or two. Looking every 0.5 s closed the gap, but next to a Cubic flow on the 50 Mbit/s link with a 1 BDP queue [below](#sharing-a-link), BBRv3 then took 85% instead of this session's 64%.

**Messages at a fixed rate on LTE while driving.** An echo that takes longer than 500 ms counts as lost and is not part of p99, and about 15% are, because the link's rate falls near zero for a while. The controller that loses more of them therefore looks better at p99, which here is Cubic. Counted over all messages sent, as many arrive in time with BBRv3 as with Cubic, or more. The share of messages back within a time, as the median of ten runs of 20 s:

| Messages  | Controller | 100 ms | 200 ms | 300 ms | 500 ms |
| --------- | ---------- | ------ | ------ | ------ | ------ |
| Stream    | Cubic      | 79.7%  | 81.2%  | 83.2%  | 83.9%  |
| Stream    | BBRv3      | 79.7%  | 81.7%  | 83.6%  | 84.6%  |
| Datagrams | Cubic      | 79.8%  | 81.5%  | 83.1%  | 83.9%  |
| Datagrams | BBRv3      | 79.8%  | 82.0%  | 84.2%  | 85.8%  |

**A deep queue next to Cubic, at first.** BBRv3 keeps at most about two bandwidth-delay products in flight, while Cubic fills the queue, so it starts with less than half of the link, and [catches up](#sharing-a-link) after half a minute. With three instead, its share of the 10 Mbit/s link with a 10 BDP queue, from 5 s to 35 s after the start, rose from this session's 28% to 38%, as medians of five runs, but with two BBRv3 flows on it a small call took 127 ms instead of 91 ms.

### Sharing a link

[`trevrpc-bench-fairness`](https://trev.zip/llc/TrevRPC/src/branch/main/bench/README.md#congestion-controllers) runs downloads with different controllers at once through one link, next to a probe that makes one small call at a time. "TCP" is QMux with the kernel's Cubic. The round trip is 40 ms unless noted, and a queue of 1 BDP, one bandwidth-delay product, holds another 40 ms. The runs with BBRv3 are of `trev-quinn` 0.1.6 on the [bench host](#the-bench-host), on 2026-12-29. Those with only Cubic or TCP are of 0.1.4, from two days up to then, since the versions differ in BBRv3 and not in Cubic:

```sh
nix run .#trevrpc-bench-fairness -- --repeat 5 --warmup 0 --duration 150 \
  --flows bbr3+cubic,bbr3+tcp,cubic+tcp,5xbbr3+5xcubic,bbr3~160ms+cubic
nix run .#trevrpc-bench-fairness -- --repeat 5 --duration 60 --flows bbr3@15s+cubic
```

The other groups in the tables are written the same way.

**Shares take up to a minute to settle.** The share of the link that the first of two flows gets, in the first 30 s and from 60 s to 150 s, as medians of five runs with the range of the latter:

| Link               | BBRv3 next to Cubic | BBRv3 next to TCP | Cubic next to TCP |
| ------------------ | ------------------- | ----------------- | ----------------- |
| 50 Mbit/s, 0.5 BDP | 61%, 65% (62-70)    | 63%, 65% (65-65)  | 55%, 48% (46-54)  |
| 50 Mbit/s, 1 BDP   | 59%, 72% (68-75)    | 69%, 69% (65-72)  | 66%, 51% (49-67)  |
| 10 Mbit/s, 1 BDP   | 53%, 56% (51-58)    | 58%, 55% (47-57)  | 52%, 48% (48-55)  |
| 50 Mbit/s, 5 BDP   | 35%, 56% (54-59)    | 40%, 59% (56-67)  | 78%, 51% (50-52)  |
| 10 Mbit/s, 10 BDP  | 25%, 54% (50-60)    | 32%, 59% (56-62)  | 77%, 54% (53-56)  |

- **In front of a short queue, BBRv3 takes more than its half,** 53-72%, from the start.
- **In front of a deep queue, it starts with 25-40% and ends with 54-59%,** because it loses sight of the real round trip. Cubic keeps the queue from ever draining, and BBRv3 forgets the shortest round trip it saw after 10 s, so it takes the queue for a part of the path: in traces on each of the two links, its estimate went from 40 ms to as much as 130 and 270 ms, and what it kept in flight rose with it. A build of BBRv3 that never raised its estimate ended with 1-5% of the link. So its share there rests on a wrong estimate, and it does not keep the queue short.
- **TrevRPC's Cubic starts with about three quarters of the link next to the kernel's when the queue is deep,** and ends with about half.

**Many flows.** Ten flows, some with each controller, and the share of the first kind together from 60 s to 150 s. An equal share is 50% for five of ten flows, and 10% for one:

| Flows               | 50 Mbit/s, 1 BDP | 50 Mbit/s, 5 BDP | 10 Mbit/s, 10 BDP |
| ------------------- | ---------------- | ---------------- | ----------------- |
| 5 BBRv3 and 5 Cubic | 72% (72-73)      | 61% (59-61)      | 49% (46-57)       |
| 5 BBRv3 and 5 TCP   | 70% (69-72)      | 66% (64-66)      | 59% (55-64)       |
| 1 BBRv3 and 9 Cubic | 20% (18-21)      | 36% (35-38)      | 16% (13-19)       |
| 1 Cubic and 9 BBRv3 | 5% (4-5)         | 33% (31-35)      | 29% (28-36)       |

- **Five and five share about as one and one do,** except on the 10 Mbit/s link with a 1 BDP queue, where five BBRv3 flows next to five Cubic ones got 46%, against one flow's 56%.
- **One flow among nine of the other kind can take several times its share** when the queue is deep: one BBRv3 flow 1.6-3.6 times, and one Cubic flow about 3 times. When it is short, one BBRv3 flow takes twice its share, and one Cubic flow half.
- **Ten of a kind share evenly,** and the slowest flow gets 81-95% of an equal share with BBRv3, and 85-93% with Cubic. BBRv3 keeps the deep queues shorter: a small call takes 103 ms against Cubic's 215 ms on the 50 Mbit/s link, and 144 against 393 ms on the 10 Mbit/s one. With a 1 BDP queue, both fill it, at 76-77 ms.

**Late joiners.** One flow starts 15 s after the other. The share it has in the first 10 s, from 20 s to 30 s and from 50 s to 60 s after it started, as medians of five runs:

| Joins, next to       | 50 Mbit/s, 1 BDP | 50 Mbit/s, 5 BDP | 10 Mbit/s, 1 BDP | 10 Mbit/s, 10 BDP |
| -------------------- | ---------------- | ---------------- | ---------------- | ----------------- |
| BBRv3, next to BBRv3 | 34%, 46%, 49%    | 23%, 43%, 49%    | 32%, 51%, 51%    | 41%, 50%, 51%     |
| Cubic, next to Cubic | 21%, 40%, 52%    | 21%, 33%, 43%    | 52%, 50%, 49%    | 30%, 39%, 48%     |
| TCP, next to TCP     | 34%, 49%, 52%    | 18%, 34%, 45%    | 34%, 46%, 47%    | 13%, 34%, 46%     |
| BBRv3, next to Cubic | 30%, 70%, 74%    | 31%, 63%, 58%    | 53%, 56%, 55%    | 30%, 47%, 55%     |
| Cubic, next to BBRv3 | 24%, 30%, 24%    | 65%, 35%, 46%    | 30%, 44%, 42%    | 70%, 56%, 41%     |

- **In front of a deep queue, BBRv3 lets a newcomer of its kind in sooner than Cubic does.** It has 43-50% from 20 s to 30 s, where Cubic's has 33-39% and takes about a minute. In front of a short one, neither is consistently sooner.
- **Next to the other kind, a newcomer ends near the share it has when both start together,** though Cubic takes 65-70% of a deep queue's link from BBRv3 at first.

**Unequal round trips.** One flow has a round trip of 160 ms and the other of 40 ms. The share of the one with 160 ms, from 60 s to 150 s:

| 160 ms, next to 40 ms | 50 Mbit/s, 1 BDP | 50 Mbit/s, 5 BDP | 10 Mbit/s, 10 BDP |
| --------------------- | ---------------- | ---------------- | ----------------- |
| BBRv3, next to BBRv3  | 49% (45-56)      | 84% (76-85)      | 88% (87-88)       |
| Cubic, next to Cubic  | 58% (46-61)      | 38% (35-42)      | 51% (45-54)       |
| TCP, next to TCP      | 34% (29-35)      | 34% (33-38)      | 41% (40-41)       |
| BBRv3, next to Cubic  | 80% (79-81)      | 89% (86-90)      | 66% (62-67)       |
| BBRv3, next to TCP    | 79% (79-81)      | 90% (89-91)      | 64% (63-68)       |
| Cubic, next to BBRv3  | 8% (6-9)         | 63% (56-65)      | 57% (55-61)       |
| TCP, next to BBRv3    | 7% (5-8)         | 61% (58-85)      | 55% (53-66)       |

- **In front of a deep queue, BBRv3 favors the longer round trip,** where Cubic and TCP favor the shorter one or neither. What BBRv3 keeps in flight grows with the round trip, so its flow with 160 ms ends with 84-90% on the 50 Mbit/s link with a 5 BDP queue, whatever is next to it, and with 88% on the 10 Mbit/s one next to another BBRv3 flow.
- **A Cubic or TCP flow with the longer round trip gets 7-8% next to BBRv3 when the queue is short.** Next to its own kind it gets 58% and 34%. In front of a deep queue it gets 55-63%. With `trev-quinn` 0.1.3 to 0.1.5 that was 9-42%: their BBRv3 kept taking the queue for a part of the path, because round trips close to its wrong estimate confirmed it.

The probe's latency in milliseconds, the median of the runs' medians, of which 40 are the round trip and the rest is the queue. They are from five runs of 30 s for each flow alone and each order of two, those with only Cubic or TCP on 2026-12-28:

| Link               | Cubic alone | BBRv3 alone | TCP alone | Cubic + Cubic | BBRv3 + BBRv3 | BBRv3 + Cubic |
| ------------------ | ----------- | ----------- | --------- | ------------- | ------------- | ------------- |
| 50 Mbit/s, 0.5 BDP | 50          | 41          | 51        | 55            | 51            | 51            |
| 50 Mbit/s, 1 BDP   | 67          | 41          | 67        | 73            | 56            | 62            |
| 10 Mbit/s, 1 BDP   | 67          | 42          | 70        | 72            | 60            | 66            |
| 50 Mbit/s, 5 BDP   | 201         | 41          | 204       | 205           | 85            | 189           |
| 10 Mbit/s, 10 BDP  | 249         | 42          | 376       | 366           | 89            | 348           |

- **Alone, BBRv3 leaves the queue almost empty,** where Cubic fills it: 41-42 ms against 201-249 ms in front of the deep ones. Next to a Cubic flow that advantage is gone, since the other flow fills the queue for both. A flow alone carries within about 2% of the same either way.
- **Shares vary from run to run,** in front of a deep queue also within a run. Compare medians of several long runs.
- **Limits.** Downloads that always have more to send, on emulated links that drop only what their queue has no room for.

## Metadata cost

`--metadata-sizes` measures what request metadata, such as a bearer token, costs. TrevRPC sends a call's metadata in its REQUEST frame without compression, while gRPC sends it as HTTP/2 headers, which HPACK's dynamic table reduces to a few bytes after the first call on a connection. `--metadata-scopes connection` sends it as TrevRPC's [connection metadata](Protocol-and-Wire-Format.md#connection-metadata) instead, which crosses each connection in its first calls and is referred to by ID after that.

`--table metadata` runs 64-byte messages with a 1 KiB `bench-pad` entry against none. Unary calls, in ops/s, with the change from no metadata and, with 64 calls in flight, the wire bytes per call:

| Client, transport, calls in flight |    No metadata |       1 KiB per call | 1 KiB per connection |
| ---------------------------------- | -------------: | -------------------: | -------------------: |
| Go, QUIC, 64                       |  73.7k (211 B) | 61.7k, -16% (1267 B) |   72.3k, -2% (215 B) |
| Go, QMux, 64                       |          89.5k |          65.2k, -27% |           87.0k, -3% |
| Rust, QUIC, 64                     | 126.2k (232 B) | 116.6k, -8% (1286 B) |  124.4k, -1% (236 B) |
| Rust, QMux, 64                     |         167.5k |          155.3k, -7% |          164.2k, -2% |
| Erlang, QUIC, 64                   |          57.4k |          51.4k, -10% |           56.5k, -2% |
| Erlang, QMux, 64                   |          50.7k |           48.8k, -4% |           49.4k, -3% |
| Python, QUIC, 64                   |  10.7k (197 B) |  7.7k, -28% (1260 B) |   10.0k, -6% (201 B) |
| Python, QMux, 64                   |          14.4k |          12.1k, -16% |           13.3k, -8% |
| Swift, QUIC, 64                    |          48.3k |           45.9k, -5% |           47.3k, -2% |
| Swift, QMux, 64                    |          78.4k |          62.3k, -20% |           75.2k, -4% |
| Android, QUIC, 64                  |           2.0k |           3.1k, +57% |           3.0k, +55% |
| Android, QMux, 64                  |           4.2k |            4.1k, -3% |            4.0k, -5% |
| Go gRPC, 64                        | 102.6k (207 B) |   97.1k, -5% (209 B) |                    - |
| Go Connect, 64                     |  25.2k (233 B) |   24.3k, -4% (235 B) |                    - |
| Go REST, 64                        |  26.0k (270 B) |   24.7k, -5% (272 B) |                    - |
| Go REST HTTP/1.1, 64               | 106.1k (478 B) |  96.1k, -9% (1515 B) |                    - |
| Go, QUIC, 1                        |           7.7k |            7.2k, -6% |            7.6k, -1% |
| Go, QMux, 1                        |          11.6k |           10.7k, -8% |           11.3k, -2% |
| Rust, QUIC, 1                      |          13.0k |           12.4k, -5% |           12.2k, -6% |
| Rust, QMux, 1                      |          12.7k |           12.6k, -1% |           13.2k, +4% |
| Erlang, QUIC, 1                    |           4.7k |            4.5k, -5% |            4.6k, -3% |
| Erlang, QMux, 1                    |           4.9k |            4.8k, -2% |            4.9k, -0% |
| Python, QUIC, 1                    |           2.8k |            2.7k, -6% |            2.7k, -3% |
| Python, QMux, 1                    |           4.4k |            4.1k, -7% |            4.2k, -4% |
| Swift, QUIC, 1                     |           4.4k |            4.3k, -1% |            4.3k, -1% |
| Swift, QMux, 1                     |           8.3k |            7.6k, -8% |            8.0k, -4% |
| Android, QUIC, 1                   |            307 |           922, +200% |          1.5k, +404% |
| Android, QMux, 1                   |           1.6k |            1.6k, -0% |            1.6k, -1% |
| Go gRPC, 1                         |          10.2k |            9.9k, -2% |                    - |
| Go Connect, 1                      |           6.6k |            6.5k, -2% |                    - |
| Go REST, 1                         |           7.4k |            7.2k, -3% |                    - |
| Go REST HTTP/1.1, 1                |          12.1k |           11.4k, -6% |                    - |

- A reference costs 4 bytes per call: per-connection metadata brings the wire bytes back to within a few bytes of none, as HPACK does for gRPC (207 bytes per call, 209 with the 1 KiB entry), Connect (233, 235) and REST over HTTP/2 (270, 272). REST over HTTP/1.1, which has no header compression, sends the entry with every request: 1,515 bytes per call against 478, and 9% of its unary calls with 64 in flight.
- Per-connection metadata runs within 1-4% of none with 64 calls in flight, for Go, Rust, Erlang and Swift over QUIC and QMux, where 1 KiB per call costs Go 16-27%, Rust 7-8%, Erlang 4-10% and Swift 5-20%: the server merges the connection's stored values into each call's map without copying them.
- The Python client pays the most for metadata in either scope: 1 KiB per call costs it 28% of its unary calls over QUIC (the 2026-12-03 session measured 33%), since aioquic's cost goes with packets, and per connection 6-8%, as encoding and merging the map runs on its one event loop.
- One call at a time, the metadata costs a few percent either way (1-8% per call), about what the run-to-run spread is.
- `bidi` showed no measurable change in any scope: metadata is sent once per stream, not per message.
- The Android client's runs over loopback spread too widely to show a cost: its HTTP/3 unary calls ran faster with 1 KiB of metadata than without, by 55-57% with 64 in flight and by three to five times with one (307 calls per second, 922 and 1.5k), runs that spread by 75% and 220%.

Streaming calls amortize metadata over their messages, so the cost matters mostly for many small unary calls with large metadata, which is what connection metadata is for.

## Request validation

`--table validation` measures what request validation with `buf.validate` rules costs on the server, for [Go](Go-Guide.md#request-validation), [Rust](Rust-Guide.md#request-validation) and [Erlang](Erlang-Guide.md#request-validation), and, with the Python and Swift clients, for Go's server. Its `validation-unary` and `validation-client-stream` scenarios send the same request to three methods of the interop servers' `ValidationBench` service, whose request types differ only in their rules: none, standard rules only (a UUID, an email address, a value from a list, a range, labels with a length each, and a maximum length on the 64 B or 4 KiB payload), or the same standard rules and two CEL rules, one comparing two fields and one iterating over the labels ([`validation_bench.proto`](https://trev.zip/llc/TrevRPC/src/branch/main/interop/proto/validation_bench.proto)). Each runtime's client runs against its own server over QUIC, and the Python and Swift clients against the Go server. The Go server checks each decoded request with `protovalidatetrevrpc`; the Rust server checks the encoded request with `trevrpc-protovalidate`, which decodes it a second time, into a `DynamicMessage`, copies it, and evaluates the rules with prost-protovalidate's runtime engine; the Erlang server checks it with `trevrpc_protovalidate`.

These tables are `--table validation` from the same session as the others, in the cells where the client does not check: thousands of messages per second, and the change from no rules, for Go and Rust:

| Scenario, size, workers    | Go, no rules | Go, standard |    Go, CEL | Rust, no rules | Rust, standard |  Rust, CEL |
| -------------------------- | -----------: | -----------: | ---------: | -------------: | -------------: | ---------: |
| `unary`, 64 B, 1           |          7.6 |    7.2 (-5%) | 6.8 (-10%) |           12.8 |    10.3 (-20%) | 8.4 (-35%) |
| `unary`, 64 B, 64          |           71 |     69 (-3%) |   66 (-7%) |            123 |     108 (-12%) |  89 (-28%) |
| `unary`, 4 KiB, 1          |          5.3 |    4.9 (-6%) | 4.7 (-10%) |            9.5 |     8.5 (-11%) | 6.6 (-31%) |
| `unary`, 4 KiB, 64         |           30 |     30 (+1%) |   30 (-1%) |             84 |      76 (-10%) |  65 (-24%) |
| `client-stream`, 64 B, 1   |          152 |   129 (-15%) | 104 (-32%) |            368 |     166 (-55%) |  53 (-85%) |
| `client-stream`, 64 B, 64  |          757 |   631 (-17%) | 514 (-32%) |          2,418 |   1,138 (-53%) | 436 (-82%) |
| `client-stream`, 4 KiB, 1  |           25 |     24 (-3%) |   23 (-4%) |             62 |       56 (-9%) |  33 (-47%) |
| `client-stream`, 4 KiB, 64 |           46 |     45 (-2%) |   45 (-2%) |            140 |      135 (-4%) | 117 (-17%) |

And for Erlang, and the Python and Swift clients against the Go server:

| Scenario, size, workers    | Erlang, no rules | Erlang, standard | Erlang, CEL | Python, no rules | Python, standard | Python, CEL | Swift, no rules | Swift, standard | Swift, CEL |
| -------------------------- | ---------------: | ---------------: | ----------: | ---------------: | ---------------: | ----------: | --------------: | --------------: | ---------: |
| `unary`, 64 B, 1           |              4.7 |        4.3 (-7%) |  4.0 (-14%) |              2.8 |        2.7 (-2%) |   2.6 (-4%) |             4.3 |       4.2 (-2%) |  4.1 (-5%) |
| `unary`, 64 B, 64          |               55 |        49 (-10%) |   47 (-14%) |             10.1 |       10.1 (-0%) |   9.9 (-2%) |              47 |        45 (-4%) |   44 (-7%) |
| `unary`, 4 KiB, 1          |              3.4 |        3.2 (-5%) |  3.1 (-10%) |              1.7 |        1.7 (-3%) |   1.6 (-6%) |             3.4 |       3.2 (-7%) |  3.1 (-7%) |
| `unary`, 4 KiB, 64         |               30 |         28 (-6%) |    27 (-8%) |              3.2 |        3.1 (-2%) |   3.2 (+0%) |            16.0 |      15.9 (-1%) | 15.8 (-1%) |
| `client-stream`, 64 B, 1   |              106 |        77 (-27%) |   60 (-44%) |               44 |         41 (-7%) |   36 (-17%) |              29 |        28 (-5%) |   27 (-8%) |
| `client-stream`, 64 B, 64  |              632 |       423 (-33%) |  352 (-44%) |               54 |         54 (+1%) |    53 (-0%) |             153 |       151 (-1%) |  152 (-1%) |
| `client-stream`, 4 KiB, 1  |             14.5 |       14.4 (-1%) |  14.4 (-1%) |              3.9 |        3.9 (+0%) |   3.9 (+0%) |             8.4 |       8.5 (+1%) |  8.3 (-1%) |
| `client-stream`, 4 KiB, 64 |               66 |         64 (-4%) |    62 (-7%) |              3.3 |        3.4 (+2%) |   3.3 (-2%) |              30 |        30 (+0%) |   30 (+2%) |

The microbenchmarks time the checks alone, and the session did not rerun them: they come from the same bench host before it ran benchmarks on pinned cores with boost off, with TrevRPC at `d5daa11` and the benchmark of #378, on 2026-11-09. They are Go's `BenchmarkValidateBenchRequest` and `BenchmarkDecodeBenchRequest` (`-count 10`, each within 1%), and Rust's `validation` bench (medians of 1,000 samples). Compare their rows with each other, not with the tables above. Per request, at 64 B and 4 KiB:

| Step                                  | Go                        | Rust                         |
| ------------------------------------- | ------------------------- | ---------------------------- |
| Decoding into the request type        | 0.47 / 1.13 µs            | 0.20 / 0.35 µs               |
| Decoding into a `DynamicMessage`      | -                         | 0.57 / 0.72 µs               |
| Checking standard rules               | 2.93 / 4.04 µs, 13 allocs | 2.20 / 2.60 µs, 31 allocs    |
| Checking standard rules and CEL rules | 4.64 / 5.75 µs, 36 allocs | 10.76 / 11.57 µs, 257 allocs |

- **Routes without rules cost nothing.** In Go, a server with a validator keeps the original handler of a route whose request type has no rules: `BenchmarkUnaryValidator` measured 76.07 µs per 16-byte unary call over QUIC with a validator and 76.16 µs without (benchstat: no difference, p = 0.81, n = 10), with 134 allocations each. In Rust, the generator's tests check that such a route's registration is the same code with `validate=true` as without it.
- **A check costs several decodes.** Go's check of standard rules takes 6 times as long as decoding the 64 B request, and Rust's 11 times. The rules here are on short fields, so the cost is mostly per message: the 4 KiB payload adds 0.4-1.1 µs, for counting its characters against the maximum length.
- **Small streamed messages pay the most.** With standard rules, Go streams 15-17% fewer 64 B client-stream messages, Erlang 27-33% fewer, and Rust 53-55% fewer. Unary calls lose up to 20%, and 4 KiB streams 1-9%, where the transport dominates.
- **Rust's CEL rules are expensive.** Its runtime engine takes 10.8 µs and 257 allocations per check with the two CEL rules, five times its standard rules and more than twice Go's 4.6 µs. They cost Rust 24-35% of its unary calls and 82-85% of its 64 B client-stream messages: with 64 workers it streams 436k against Go's 514k, and with one 53k against Go's 104k, where without rules it streams 2.4-3.2 times as many as Go.
- **Rust decodes twice.** A Rust check decodes the request into a `DynamicMessage` (0.57 µs at 64 B, three times the prost decode) and copies it before it evaluates anything. #378 names the follow-ups this justifies: validators generated at build time for request types with only standard rules, and evaluating the dynamic message without the copy.
- **Erlang's checks** cost 5-14% of its unary calls and 27-44% of its 64 B uploads. They show more than in the session of 2026-12-03 (14-20% of its uploads with 64 workers), where Erlang's uploads ran at 29k messages per second with one worker and 314k with 64; they run at 106k and 632k now.
- **The Python and Swift clients** are their own limit, so the Go server's checks cost them 0-8% in nearly every cell, except Python's one-worker 64 B uploads with CEL rules (17%).

### Checking on the client

`--client-validations off,on`, which the table runs, also runs each cell with the client checking every request against its rule set's rules before it sends it, as an app with client-side validation does, and the server checking it again. Each client checks with its runtime's request validation: Go with `protovalidatetrevrpc` as its `DialOptions.Validator`, Rust with `trevrpc-protovalidate`'s request check, Erlang with `trevrpc_protovalidate` as its channel's `validator`, Python with `trevrpc.protovalidate.RequestValidator`, Swift with `TrevRPCProtoValidate`'s `ProtoValidateValidator` (see [its README](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-swift/README.md#validating-requests)), the browser client with `@trevrpc/protovalidate`, and Android with `zip.trev.trevrpc:protovalidate-javalite` (see each guide's request validation section). The native clients ran against their own servers over QUIC, Python and Swift against the Go server, and Chromium over WebTransport against the Go server, all in the session of the other tables.

The change in messages per second that the client's check makes, against the same cell with the server checking alone, with request types that have no rules:

| Scenario, size, workers    |  Go | Rust | Erlang | Python | Swift | Chromium | Android |
| -------------------------- | --: | ---: | -----: | -----: | ----: | -------: | ------: |
| `unary`, 64 B, 1           | -1% |  -0% |    -2% |    +2% |   -0% |      -1% |       - |
| `unary`, 64 B, 64          | -0% |  +0% |    +0% |    -1% |   +0% |      -4% |     -1% |
| `unary`, 4 KiB, 1          | -0% |  -2% |    +2% |    -2% |   +0% |      +1% |     +2% |
| `unary`, 4 KiB, 64         | +1% |  -0% |    -1% |    +1% |   +0% |      -2% |     -2% |
| `client-stream`, 64 B, 1   | -1% |  +1% |    -2% |    -1% |   -7% |      +0% |     -1% |
| `client-stream`, 64 B, 64  | +1% |  +0% |    +0% |    -1% |   +2% |      -1% |     -1% |
| `client-stream`, 4 KiB, 1  | -1% |  +0% |    -1% |    +1% |   +0% |      -0% |     +3% |
| `client-stream`, 4 KiB, 64 | +1% |  +1% |    +1% |    +1% |   +3% |      -2% |     +1% |

With standard rules:

| Scenario, size, workers    |   Go | Rust | Erlang | Python | Swift | Chromium | Android |
| -------------------------- | ---: | ---: | -----: | -----: | ----: | -------: | ------: |
| `unary`, 64 B, 1           |  -6% | -11% |    -9% |    -3% |   -3% |      -2% |       - |
| `unary`, 64 B, 64          | -10% | -11% |   -10% |    -7% |   +2% |      -1% |     -4% |
| `unary`, 4 KiB, 1          |  -6% | -12% |    -6% |    -6% |   -3% |      -6% |    -17% |
| `unary`, 4 KiB, 64         |  -4% |  -9% |    -5% |    -2% |   -1% |     -13% |     -3% |
| `client-stream`, 64 B, 1   | -14% | -11% |   -25% |   -14% |  -21% |     -11% |    -30% |
| `client-stream`, 64 B, 64  | -13% | -31% |   -32% |   -14% |  -10% |     -22% |    -23% |
| `client-stream`, 4 KiB, 1  | -19% |  -2% |   -23% |    -2% |  -18% |      -9% |    -28% |
| `client-stream`, 4 KiB, 64 |  -2% |  -5% |    -7% |    -2% |   -3% |      +3% |    -15% |

And with the same standard rules and the two CEL rules:

| Scenario, size, workers    |   Go | Rust | Erlang | Python | Swift | Chromium | Android |
| -------------------------- | ---: | ---: | -----: | -----: | ----: | -------: | ------: |
| `unary`, 64 B, 1           | -12% | -26% |    -7% |   -12% |   -6% |      -8% |       - |
| `unary`, 64 B, 64          | -16% | -22% |   -13% |   -24% |   -0% |     -15% |     -5% |
| `unary`, 4 KiB, 1          |  -9% | -16% |    -6% |    -5% |   -7% |     -10% |    -26% |
| `unary`, 4 KiB, 64         |  -6% | -17% |    -7% |   -11% |   -2% |     -20% |     -6% |
| `client-stream`, 64 B, 1   | -20% | -20% |   -29% |   -40% |  -34% |     -26% |    -46% |
| `client-stream`, 64 B, 64  | -25% | -45% |   -40% |   -47% |  -12% |     -41% |    -40% |
| `client-stream`, 4 KiB, 1  | -24% | -11% |   -29% |   -10% |  -21% |     -17% |    -41% |
| `client-stream`, 4 KiB, 64 |  -2% | -17% |    -8% |    +0% |   -5% |     -15% |    -18% |

Android, on Cronet in the emulator, in thousands of messages per second, server-only and with the client's check:

| Scenario, size, workers    | No rules | No rules, client | Standard | Standard, client |  CEL | CEL, client |
| -------------------------- | -------: | ---------------: | -------: | ---------------: | ---: | ----------: |
| `client-stream`, 64 B, 1   |      5.4 |        5.4 (-1%) |      5.5 |       3.8 (-30%) |  5.4 |  2.9 (-46%) |
| `client-stream`, 64 B, 64  |     19.0 |       18.8 (-1%) |     18.4 |      14.1 (-23%) | 18.4 | 11.1 (-40%) |
| `client-stream`, 4 KiB, 1  |      2.9 |        3.0 (+3%) |      3.0 |       2.1 (-28%) |  3.1 |  1.8 (-41%) |
| `client-stream`, 4 KiB, 64 |      6.6 |        6.7 (+1%) |      6.6 |       5.6 (-15%) |  6.9 |  5.7 (-18%) |
| `unary`, 64 B, 64          |      3.2 |        3.2 (-1%) |      3.2 |        3.1 (-4%) |  3.2 |   3.0 (-5%) |
| `unary`, 4 KiB, 1          |      1.2 |        1.2 (+2%) |      1.2 |       1.0 (-17%) |  1.2 |  0.9 (-26%) |
| `unary`, 4 KiB, 64         |      2.6 |        2.6 (-2%) |      2.5 |        2.4 (-3%) |  2.5 |   2.3 (-6%) |

- **Types without rules cost nothing.** Every client asks once per request type and skips one without rules: its `none` cells are within 4% of the server-only ones, but for Swift's one-worker 64 B uploads (-7%) and Android's one-worker 64 B `unary` cell, whose runs spread by 108-118%.
- **A check costs microseconds per message.** One worker streaming 64 B messages spends this much more on each, with standard rules and then with CEL rules: Rust 0.7 and 4.6 µs, Go 1.3 and 2.5 µs, Chromium 2.3 and 7.2 µs, Erlang 4.3 and 6.9 µs, Python 3.8 and 18.6 µs, Swift 9.3 and 18.8 µs, and the Android emulator 79 and 156 µs. In Go the client's check costs as much as the server's (15% of these messages with standard rules on the server, 14% on the client). Rust's client pays less than its server: 11% of these messages against the server's 55%.
- **Small streamed messages pay the most**, as on the server: with CEL rules, 64 workers streaming 64 B messages lose 12% in Swift, 25% in Go and 40-47% in the other runtimes. Unary calls lose 0-26%, and 4 KiB streams up to 29% with one worker (41% on Android) but under a fifth with 64, where the transport dominates.
- **Android's numbers are upper bounds.** It runs the interop app's debug build on an emulator, and androidx.benchmark warns that a debuggable build runs much slower than a release build. protovalidate-javalite also encodes each request once more, since it reads messages from their encoding, which is why a 4 KiB check costs it more. Its single-worker 64 B `unary` cells are not comparable: their runs spread by 30-118%, the emulator's noise over loopback (see [Android](#android)).
- **Swift pays what the other native clients do** on 64 B streams, and loses less with 64 workers on unary calls (0-7% with either rule set), which spread over several QUIC connections whose event loops are the limit (see [Swift](#swift)). Its 4 KiB streams, which stalled on [#1107](https://trev.zip/llc/TrevRPC/issues/1107) in the session of 2026-12-15, now run at 8.4k messages per second with one worker and 30k with 64, and pay 18-21% with one worker and 3-5% with 64.

## Bursts after idle pauses

`--table burst` measures how a stream delivers a burst after it sat idle, the way a watch that is quiet for seconds delivers a batch of changes, or a feed a page at a time. Each worker keeps one `Bidi` stream open and asks for 100 echoes with one request (`burst-stream`), reads them, and leaves the stream idle for a second before the next request, about 20 bursts per worker in each 20 s window. Only the time in bursts counts: the columns are each worker's rate within its bursts, times the workers, so the 64-worker rows read what the workers carry together only while their bursts overlap. Latency is per echo, from the burst's request. Loopback on the [bench host](#the-bench-host), medians of up to three runs; each runtime's client against its own server, the Python, Swift and Android clients against the Go server. In thousands of messages per second while bursting:

| Size, workers | Go QUIC | Rust QUIC | Erlang QUIC | Python QUIC | Swift QUIC | Android HTTP/3 | Go QMux | Rust QMux | Erlang QMux | Python QMux | Swift QMux | Android HTTP/2 |
| ------------- | ------- | --------- | ----------- | ----------- | ---------- | -------------- | ------- | --------- | ----------- | ----------- | ---------- | -------------- |
| 64 B, 1       | 178     | 350       | 101         | 54          | 183        | 15.6           | 220     | 483       | 118         | 82          | 221        | 13.1           |
| 64 B, 64      | 4,918   | 10,173    | 3,928       | 434         | 10,836     | 2,689          | 6,542   | 8,268     | 3,116       | 732         | 12,159     | 1,454          |
| 4 KiB, 1      | 57      | 98        | 23          | 8.5         | 16.6       | 8.0            | 99      | 117       | 50          | 48          | 113        | 8.7            |
| 4 KiB, 64     | 723     | 2,411     | 501         | 22          | 304        | 42             | 1,042   | 1,289     | 2,038       | 430         | 1,437      | 404            |

- **The first echo after the pause takes most of a burst.** A burst of 100 64-byte echoes takes 0.21-0.56 ms on Go's and Rust's clients, while their median echo arrives 0.17-0.49 ms after the request; with the echoes spread evenly after the first, that puts the first at about 0.13-0.42 ms and the other 99 in the remaining 0.08-0.14 ms. A warm `bidi` round trip takes 0.05-0.1 ms in the [comparison](#comparison-with-grpc-and-connect), so most of a burst goes to the first round trip after a second of idle, which points at waking up (parked threads and cold caches on both ends) rather than at the wire. Back to back, a fresh `server-stream` call of the same 100 messages ran at 1.4-2.0 times these rates on Go's and Rust's clients in the comparison, from the same session.
- **Erlang** takes 1.0 ms per 64-byte burst over QUIC, against 0.85 ms over its QMux, and its 4 KiB cells with 64 workers spread up to 32% across runs. The Python client takes 2.7-3.3 times as long as Go's per 64-byte burst, and its 4 KiB bursts over aioquic run at 15% of Go's QUIC. Swift's QUIC bursts of 4 KiB carry 16.6k messages per second with one worker against Go's 57k, 29% of its rate, and 304k with 64 against 723k, where its 64-byte bursts run at 1.0 and 2.2 times Go's.
- **With 64 workers**, Swift carries the most 64-byte bursts (12.2 million messages per second over QMux and 10.8 million over QUIC), ahead of Rust (10.2 million over QUIC), and Rust over QUIC the most 4 KiB ones (2.4 million), ahead of Erlang over QMux (2.0 million). Bursts of 4 KiB from 64 workers that overlap are 26 MB at once, which the tails show: the p99 echo takes 8-80 ms over the QUIC lanes of Go, Rust, Erlang and Swift, against 1.1-6.6 ms with one worker. The 64-worker cells spread up to 46% across runs (Python over QMux), since how much the workers' bursts overlap changes from run to run.

### Android and #867

The Android client runs `burst-stream` too. [#867](https://trev.zip/llc/TrevRPC/pulls/867) sizes each of Cronet's HTTP/2 reads from how fast the last full read filled; the time a read waits includes the pause before a burst, so the first read after a pause looks slow and the next reads are sized smaller, down to half the last. To measure what that costs, a session on 2026-12-06 ran the table's Android cells in three alternating rounds of two builds against the Go server: `main` with #867's read sizing, and `main` with it turned off, so that every HTTP/2 read asks for the whole 64 KiB buffer, as before #867. HTTP/3 reads ask for the whole buffer in both builds, so its cells show how far two runs of the same code differ on the emulator. Medians of the three rounds, thousands of messages per second while bursting, with the p99 echo in ms:

| Size, workers | HTTP/2, #867 | HTTP/2, before | HTTP/3, #867 | HTTP/3, before |
| ------------- | ------------ | -------------- | ------------ | -------------- |
| 64 B, 1       | 13.9, 10.5   | 14.0, 9.9      | 9.2, 32      | 7.1, 77        |
| 64 B, 64      | 1,383, 10.2  | 1,382, 13.9    | 2,454, 18    | 1,394, 34      |
| 4 KiB, 1      | 9.0, 13.9    | 8.7, 15.0      | 8.2, 15.9    | 8.5, 14.3      |
| 4 KiB, 64     | 479, 75      | 389, 96        | 32, 339      | 40, 422        |

- **#867 costs bursts nothing measurable.** Over HTTP/2 the single-worker cells are within 3% of each other, with the same median echo (5.5 ms at 64 B, 7.4-7.7 ms at 4 KiB), and the 64-worker cells differ by less than their rounds do: the 4 KiB rounds ran 375-542k messages per second with #867 and 277-513k without. HTTP/3, whose code is the same in both builds, differed by more between the builds (0.79 to 1.76 times) than HTTP/2 did.
- **The emulator dominates.** A 64-byte burst takes about 7 ms over HTTP/2, against 0.4 ms for Go's client over QMux.

## First calls

`--table first-call` measures what the first call on a new connection costs: the call of a process that just started, such as a CLI, a job or a serverless function, or of a client whose idle connection timed out. Every other table connects before it measures. Here each operation opens a new connection, makes one 64-byte unary call and reads the response, and its latency runs from the start of the dial to the response. One worker makes them back to back, for 20 s after 3 s of warmup, over links without loss or a rate limit, so the latency is the round trips each protocol's handshakes take, plus a millisecond or two of work.

- **New**, `first-call`: a full handshake every time.
- **Resumed**, `first-call-resumed`: each connection resumes the TLS session of the one before with its session ticket. That skips the certificate and its check, but no round trip.
- **0-RTT**, `first-call-early`: a resumed connection with [0-RTT early data](Connection-Lifecycle.md#tls-resumption-and-0-rtt), calling a method with the `early_data` option, so the call goes out with the client's first flight. In every 0-RTT cell, every call ran from early data, as the server reported it.

The [bench host](#the-bench-host), medians of up to three runs. Each runtime's client is against its own server, the Python client against the Go server, and the baselines, gRPC, Connect and REST over HTTP/2 and HTTP/1.1, against their own servers; the Go and Rust baselines have this table, and the TLS libraries of their gRPC, Connect and REST clients send no early data, so they have no 0-RTT column. The Swift client sends none either, and runs none of these cells. Median latency in ms:

| Client            | 20 ms: new | 20 ms: resumed | 20 ms: 0-RTT | 100 ms: new | 100 ms: resumed | 100 ms: 0-RTT |
| ----------------- | ---------- | -------------- | ------------ | ----------- | --------------- | ------------- |
| TrevRPC Go        | 41.5       | 41.3           | 21.2         | 202.9       | 202.6           | 101.9         |
| TrevRPC Rust      | 41.1       | 40.9           | 20.8         | 202.1       | 202.1           | 101.1         |
| TrevRPC Erlang    | 42.6       | 42.3           | 21.5         | 204.4       | 203.8           | 102.4         |
| TrevRPC Python    | 43.9       | 43.2           | 22.9         | 206.0       | 205.3           | 103.9         |
| grpc-go           | 82.4       | 82.2           |              | 403.5       | 403.0           |               |
| connect-go        | 61.3       | 61.2           |              | 302.8       | 302.4           |               |
| rest-go           | 61.3       | 61.2           |              | 302.7       | 302.4           |               |
| rest-h1-go        | 61.8       | 61.3           |              | 302.8       | 302.5           |               |
| grpc-rust (tonic) | 60.9       | 60.6           |              | 302.2       | 302.1           |               |
| connect-rust      | 60.8       | 60.6           |              | 302.2       | 302.1           |               |
| rest-rust         | 60.8       | 60.6           |              | 302.3       | 302.2           |               |
| rest-h1-rust      | 60.8       | 60.7           |              | 302.2       | 302.1           |               |

- **Counted in round trips, TrevRPC's first call takes 2, or 1 with 0-RTT; Connect, tonic and REST take 3, and grpc-go 4.** QUIC sets up the connection and TLS in one round trip, where TCP and then TLS 1.3 take one each, before the call's own round trip, over HTTP/1.1 as over HTTP/2. grpc-go takes a fourth: its connection becomes ready only once the server's HTTP/2 SETTINGS frame has arrived, which the server sends after the handshake completes. So over a 100 ms round trip, a first call with 0-RTT returns in a third of the time Connect's or REST's takes and a quarter of grpc-go's, and without 0-RTT in two thirds and a half of theirs. The p99s are within 2 ms of the medians over the 20 ms round trip, and within 8 ms over 100 ms.
- **Resuming saves no round trip,** only the certificate and its check: up to 0.7 ms here, with a P-256 certificate from a test CA. 0-RTT is what saves one, and only on a connection that resumes, for methods whose schema opts in, since anyone on the path can replay early data (see [TLS Resumption and 0-RTT](Connection-Lifecycle.md#tls-resumption-and-0-rtt)). In every 0-RTT cell, every call ran from early data, as the server reported it.
- **Every server answers an early call one round trip after the client's first flight,** sending the response before the client's Finished completes the server's handshake (0.5-RTT data). The Erlang server did not until `trevrpc_quic` 3.4.6: before it, its own 0-RTT cells took as long as its resumed ones, 42.5 ms and 204.2 ms ([#1224](https://trev.zip/llc/TrevRPC/issues/1224)). The Swift, browser and Kotlin clients send no early data (see [Current Limitations](Current-Limitations.md)), and run none of these cells; those of the Node.js and Nim clients are under [Node.js](#nodejs) and [Nim](#nim).
- **Each client hands the session from one channel to the next,** as an application that keeps a session across runs would: Go and Rust through their TLS library's session store, shared between the worker's channels, and Erlang and Python through the channels' `session` option. A new Erlang channel holds a call made right after it started until its resumed connection takes it, so the call goes with the connection's first flight.

## Call priority

`--table priority` measures what [call priority](Protocol-and-Wire-Format.md#priority) does for a call that shares its connection with a bulk one. One paced worker sends messages at a fixed rate on a `Bidi` stream (`paced`); next to it, `paced-bulk` keeps a bulk `ServerStream` of 16 KiB responses running on the same connection at the default priority, and `paced-background` asks for urgency 7 for the bulk call. Each runtime's client runs against its own server, and the Python, Swift and Android clients against the Go server, over a 20 ms round trip at 50 Mbit/s each way, each direction behind a 100-packet queue (24 ms), on the [bench host](#the-bench-host), medians of up to three runs of 20 s.

64 B at 100/s, as p50 / p99 in ms, without the bulk call, next to it at the default priority and next to it at urgency 7 (the Android client runs only the paced call):

| Runtime, transport          |       Alone | Bulk, same priority | Bulk at urgency 7 |
| --------------------------- | ----------: | ------------------: | ----------------: |
| Go, QUIC                    | 20.2 / 20.7 |           29.0 / 34 |         28.8 / 33 |
| Go, QMux                    | 20.2 / 20.7 |             53 / 65 |           52 / 65 |
| Rust, QUIC                  | 20.8 / 21.1 |           29.9 / 34 |           31 / 34 |
| Rust, QMux                  | 20.8 / 21.1 |             56 / 74 |           52 / 65 |
| Erlang, QUIC                | 20.6 / 21.4 |           26.4 / 37 |         26.4 / 31 |
| Erlang, QMux                | 20.5 / 21.2 |            47 / 138 |          44 / 135 |
| Python (Go server), QUIC    | 20.5 / 20.7 |           28.9 / 34 |         28.8 / 34 |
| Python (Go server), QMux    | 21.0 / 21.6 |             52 / 64 |           52 / 65 |
| Swift (Go server), QUIC     | 20.3 / 21.0 |           29.0 / 34 |         28.8 / 33 |
| Swift (Go server), QMux     | 20.4 / 21.0 |             52 / 64 |           52 / 65 |
| Android (Go server), HTTP/3 | 20.7 / 27.7 |                     |                   |
| Android (Go server), HTTP/2 | 21.7 / 22.4 |                     |                   |

64 KiB at 10/s, as p50 / p99 in ms:

| Runtime, transport          |   Alone | Bulk, same priority | Bulk at urgency 7 |
| --------------------------- | ------: | ------------------: | ----------------: |
| Go, QUIC                    | 42 / 43 |             62 / 76 |           52 / 73 |
| Go, QMux                    | 42 / 43 |             78 / 98 |           69 / 84 |
| Rust, QUIC                  | 45 / 48 |             62 / 67 |           50 / 56 |
| Rust, QMux                  | 42 / 42 |             76 / 85 |           77 / 93 |
| Erlang, QUIC                | 43 / 43 |             54 / 60 |           43 / 44 |
| Erlang, QMux                | 43 / 43 |            71 / 167 |          57 / 159 |
| Python (Go server), QUIC    | 44 / 44 |             55 / 59 |           44 / 48 |
| Python (Go server), QMux    | 43 / 43 |             77 / 94 |           69 / 83 |
| Swift (Go server), QUIC     | 45 / 54 |             55 / 58 |           44 / 46 |
| Swift (Go server), QMux     | 43 / 43 |             77 / 94 |           69 / 83 |
| Android (Go server), HTTP/3 | 44 / 45 |                     |                   |
| Android (Go server), HTTP/2 | 46 / 47 |                     |                   |

- **Small messages gain nothing from priority.** A 64-byte echo takes the next turn even when the bulk call shares its urgency, since the QUIC stacks and QMux senders take turns between the streams of one urgency. What it waits for is the link's queue, which the bulk call keeps full and no sender can reorder: on QUIC, Go's, Rust's, Swift's and the Python client's echoes take 8-10 ms more at the median with the bulk call at either priority, and Erlang's 6 ms more.
- **Larger messages do.** A 64 KiB echo shares the link with a bulk call of the same priority, and goes ahead of one at urgency 7: on Go's QUIC its median drops from 62 to 52 ms, on Rust's from 62 to 50 ms, from the Python and Swift clients from 55 to 44 ms, on Go's QMux from 78 to 69 ms, on Python's QMux from 77 to 69 ms, and on Erlang's QMux from 71 to 57 ms, against 42-45 ms alone. Rust's QMux gains nothing (76 and 77 ms). The tail stays with the link's queue.
- **QMux over TLS** adds about 30 ms to small messages whatever the priorities, against 9 ms on QUIC: what TCP has accepted waits ahead of whatever the QMux scheduler picks next. Every runtime caps the unsent part at 16 KiB with `TCP_NOTSENT_LOWAT`, which cut the 64-byte medians next to the bulk call from about 192 to 49-53 ms on Go's, Rust's and the Python client's QMux, and Erlang's from 333 to 167 ms, with the bulk call's throughput within 1%. Erlang's QMux also let up to 256 KiB wait for its writer process, and about as much again in the socket's driver queue, where the scheduler could no longer reorder it; sizing that window to what the socket drains in 2 ms, between 16 and 256 KiB, brought its medians to 44-47 ms and lost none of the 64 KiB echoes, with loopback and 1 Gbit/s throughput within noise ([#916](https://trev.zip/llc/TrevRPC/issues/916)). Its p99, about 135 ms, stays above Go's 65 ms; Rust's, which was about 112 ms, is 65-74 ms in this session. Streaming throughput over a 20 ms round trip at 100 Mbit/s and a 50 ms one at 1 Gbit/s stayed within noise, except 64 concurrent 4 KiB uploads at 1 Gbit/s: their median fell 1% on Rust's QMux, 4% on Go's and 15% on Erlang's over six runs each. That is within Go's and Erlang's run-to-run spread (Erlang's runs ranged from 7,900 to 12,300 messages/s with the cap and without), so six runs cannot rule out a cost of that size either.
- **Rust over QUIC** adds the same 9-10 ms to small messages as the other QUIC lanes, at either priority, and its 64 KiB echo takes 62 ms at the median next to a bulk call at the default priority (45 ms alone). In the session of 2026-12-05 it added 20-30 ms at the median and about 95 ms at p99, since quinn admitted writes against the connection's flow-control credit and send window before it scheduled them, so the bulk call's writes held up the paced ones ([#892](https://trev.zip/llc/TrevRPC/issues/892)). This session's rows, with one bulk call, no longer show it, but several bulk calls on one connection still did: next to four, 64-byte echoes from the Rust client took 123 ms at the median and 457 ms at p99, and 1-5% of them did not arrive in time. `trev-quinn`, which TrevRPC has moved to since, takes that credit when it sends, in priority order: in the same session of 2026-12-27 they take 28 and 33 ms next to four bulk calls, none is lost, and the bulk calls' throughput is within 2%.
- **Erlang over QUIC** used to starve calls of the bulk call's urgency: erlang_quic sent the data of one urgency in the order it was written, so a paced echo waited behind the 8-16 MB the bulk call kept queued, and none arrived within 500 ms next to a bulk call at the default priority ([#893](https://trev.zip/llc/TrevRPC/issues/893)). TrevRPC's fork of erlang_quic shares an urgency among its streams, and these Erlang QUIC rows come with it (`trevrpc_quic` 3.4.7): a 64-byte echo next to the bulk call takes 26 ms at the median at either priority, against Go's 29 ms, and a 64 KiB echo 54 ms at the median and 60 ms at p99 at the default priority and 43 and 44 ms at urgency 7, the idle link's. Before 3.4.3, 12-18% of the 64 KiB echoes took over 500 ms, at either priority (12% and 18% in a same-session rerun on 3.4.1): erlang_quic refused any write that would take a connection's send queue past 16 MiB, which the bulk call kept between 8 and 16 MiB, and a refused write waited until the queue fell to half, about 1.5 s at the bulk call's rate. The fork keeps the queue's last MiB for streams with at most 256 KiB waiting, so the echo is admitted and takes its turn ([#1209](https://trev.zip/llc/TrevRPC/issues/1209)).

## Datagram messages

The `unreliable-*` scenarios measure [datagram messages](Protocol-and-Wire-Format.md#datagram-messages). Over QUIC the streamed messages travel as datagrams; over QMux they stay on the stream. `unreliable-server-stream` and `unreliable-client-stream` send as fast as they can, so they measure overload. The paced scenarios send at a fixed rate, as game state, voice, or telemetry would, and measure how many messages arrive and how late: each worker keeps one stream open and sends a message asking for one echo `--rate` times a second, as datagrams with `unreliable-paced` and on the reliable stream with `paced`. A message whose echo takes longer than 500 ms counts as lost, and its latency is its round trip.

### At a fixed rate

`--table datagrams` and the paced cells of `--table lossy` on the [bench host](#the-bench-host): 64 workers sending 64-byte messages, medians of up to three runs. Each runtime's datagrams over QUIC, its reliable stream over QUIC (`paced`), and its stream over QMux (`unreliable-paced` over TCP); the Python and Swift clients against the Go server.

Over loopback, as p50 / p99, with the share lost where there was any:

| Runtime, rate per worker (total) | QUIC datagrams         | QUIC stream             | QMux stream            |
| -------------------------------- | ---------------------- | ----------------------- | ---------------------- |
| Go, 100/s (6.4k/s)               | 0.27 / 0.59 ms         | 0.20 / 0.57 ms          | 0.14 / 0.44 ms         |
| Go, 1,000/s (64k/s)              | 0.34 / 0.84 ms         | 0.24 / 0.68 ms          | 0.19 / 0.51 ms         |
| Go, 10,000/s (640k/s)            | 2.2 / 5.3 ms, 6% lost  | 0.93 / 3.6 ms           | 0.60 / 2.3 ms          |
| Rust, 100/s (6.4k/s)             | 0.19 / 0.40 ms         | 0.23 / 0.46 ms          | 0.16 / 0.26 ms         |
| Rust, 1,000/s (64k/s)            | 0.25 / 0.62 ms         | 0.35 / 0.74 ms          | 0.23 / 0.45 ms         |
| Rust, 10,000/s (640k/s)          | 0.53 / 1.1 ms          | 0.52 / 1.1 ms           | 0.44 / 1.0 ms          |
| Erlang, 100/s (6.4k/s)           | 0.70 / 1.3 ms          | 0.45 / 0.73 ms          | 0.58 / 0.84 ms         |
| Erlang, 1,000/s (64k/s)          | 1.8 / 2.7 ms           | 0.38 / 0.64 ms          | 0.48 / 0.96 ms         |
| Erlang, 10,000/s (640k/s)        | 33 / 62 ms, 25% lost   | 88 / 431 ms, 33% lost   | 408 / 498 ms, 50% lost |
| Python, 100/s (6.4k/s)           | 1.2 / 2.0 ms           | 2.3 / 3.5 ms            | 1.3 / 2.0 ms           |
| Python, 1,000/s (64k/s)          | 17.5 / 40 ms           | 497 / 500 ms, 100% lost | 42 / 87 ms             |
| Python, 10,000/s (640k/s)        | 16.9 / 59 ms, 90% lost | none\*                  | none\*                 |
| Swift, 100/s (6.4k/s)            | 0.57 / 0.85 ms         | 0.55 / 0.80 ms          | 0.26 / 0.44 ms         |
| Swift, 1,000/s (64k/s)           | 0.61 / 1.4 ms          | 0.47 / 1.0 ms           | 0.26 / 0.52 ms         |
| Swift, 10,000/s (640k/s)         | 1.9 / 2.8 ms, 38% lost | 4.4 / 12.1 ms           | 222 / 411 ms           |
| Android, 100/s (6.4k/s)          |                        | 15.0 / 92 ms            |                        |
| Android, 1,000/s (64k/s)         |                        | 8.1 / 41 ms, 69% lost   |                        |

\* No result. The Python client has none for 10,000 messages per second per worker, over QUIC `paced` and over QMux `unreliable-paced`, as in the session of 2026-12-03, where no echo arrived within 500 ms in any of three attempts: one asyncio loop cannot send 640k messages per second.

Over a 20 ms round trip at 25 messages per second per worker (1,600/s), as p50 / p90 / p99, with the share of echoes that did not arrive within 500 ms (a datagram lost, or a stream's later than that):

| Runtime | Profile    | QUIC datagrams              | QUIC stream           | QMux stream (unreliable-paced) |
| ------- | ---------- | --------------------------- | --------------------- | ------------------------------ |
| Go      | none       | 20.3 / 20.4 / 20.7 ms       | 20.2 / 20.4 / 20.6 ms | 20.2 / 20.6 / 20.9 ms          |
| Go      | ~1% bursty | 20.3 / 20.4 / 20.8 ms, 2.5% | 20.2 / 20.4 / 40 ms   | 21.8 / 50 / 310 ms, 1.2%       |
| Go      | ~3% bursty | 20.3 / 20.4 / 40 ms, 6.1%   | 20.3 / 21.6 / 61 ms   | 40 / 68 / 391 ms, 0.1%         |
| Rust    | none       | 20.3 / 20.6 / 20.8 ms       | 20.2 / 20.5 / 20.7 ms | 20.6 / 21.0 / 21.1 ms          |
| Rust    | ~1% bursty | 20.3 / 20.6 / 20.9 ms, 1.6% | 20.2 / 20.5 / 40 ms   | 21.0 / 43 / 71 ms              |
| Rust    | ~3% bursty | 20.3 / 20.6 / 39 ms, 6.0%   | 20.2 / 20.6 / 42 ms   | 40 / 121 / 442 ms, 40%         |
| Erlang  | none       | 21.8 / 22.3 / 22.6 ms       | 21.2 / 21.8 / 22.0 ms | 21.4 / 21.9 / 22.2 ms          |
| Erlang  | ~1% bursty | 22.0 / 22.3 / 22.6 ms, 1.8% | 21.4 / 21.8 / 44 ms   | 21.4 / 40 / 91 ms              |
| Erlang  | ~3% bursty | 21.6 / 22.3 / 22.7 ms, 5.6% | 20.6 / 21.8 / 80 ms   | 21.8 / 145 / 396 ms, 25%       |
| Python  | none       | 20.5 / 20.8 / 21.0 ms       | 21.2 / 21.7 / 22.1 ms | 20.8 / 21.9 / 22.2 ms          |
| Python  | ~1% bursty | 20.6 / 20.8 / 21.7 ms, 2.0% | 21.2 / 21.8 / 43 ms   | 21.3 / 41 / 69 ms              |
| Python  | ~3% bursty | 20.6 / 21.5 / 42 ms, 6.2%   | 21.3 / 40 / 140 ms    | 39 / 136 / 437 ms, 7.3%        |
| Swift   | none       | 20.5 / 20.7 / 21.2 ms       | 21.0 / 21.3 / 21.5 ms | 20.4 / 21.2 / 21.3 ms          |
| Swift   | ~1% bursty | 20.5 / 20.7 / 21.7 ms, 2.2% | 21.1 / 21.7 / 45 ms   | 20.4 / 41 / 273 ms             |
| Swift   | ~3% bursty | 20.5 / 21.0 / 41 ms, 6.9%   | 21.1 / 41 / 83 ms     | 21.2 / 81 / 397 ms, 18%        |
| Android | none       |                             | 20.4 / 20.5 / 22.3 ms |                                |
| Android | ~1% bursty |                             | 20.4 / 20.6 / 42 ms   |                                |
| Android | ~3% bursty |                             | 20.4 / 25.3 / 48 ms   |                                |

The Android client sends paced messages on its HTTP/3 stream, which has no datagrams: 20.4 / 20.5 / 22.3 ms without loss, 20.4 / 20.6 / 42 ms at about 1% in bursts, and 20.4 / 25.3 / 48 ms at about 3%. Over loopback the emulator keeps up with 100 messages per second per worker, 6.4k/s in all, a little under the 7.5k round trips per second it manages on `bidi`, with a median echo of 15 ms and a p99 of 92 ms, and at 1,000 (64k/s in all) 69% of its echoes arrive later than 500 ms. At 10,000 (640k/s) it has no result: none of its three runs completed an echo in the 3 s window.

- **A QUIC stream is nearly as good as datagrams under loss, and loses almost nothing.** Each worker's stream recovers its own losses, so a lost packet delays only the messages it carried. At about 1% in bursts, for every runtime with datagrams the stream's p90 stays within 1.0 ms of the datagrams' and its p99 is a round trip later (40-45 ms against 21-23), where the datagrams drop 1.6-2.5% of messages instead; Cronet's stream answers as fast (42 ms at p99). At about 3%, for Go, Rust and Erlang the stream's p90 stays within 1.2 ms of the datagrams' and its p99 is 3-57 ms later (Go's 61 ms against 40, Rust's 42 against 39, Erlang's 80 against 23), where the datagrams drop 5.6-6.1%; Python's stream has a p90 of 40 ms against 21.5 and a p99 of 140 ms against 42, and Swift's 41 ms against 21.0 and 83 ms against 41, where their datagrams drop 6.2% and 6.9%. Over QMux one lost segment stalls every stream on the TCP connection: p90 40-50 ms with about 1% loss and 68-145 ms with 3% in bursts, and p99 273-310 ms at 1% for Go and Swift and 391-442 ms at 3%, with the share of echoes later than 500 ms at 3% from 0.1% (Go) and 7.3% (Python) to 25% (Erlang) and 40% (Rust), runs that differ widely.
- **Erlang's datagrams keep their time under loss in this session.** At about 3% in bursts they arrive in 21.6 ms at the median and 22.3 ms at p90, with 5.6% lost, like the other runtimes' (47 ms at p90 in the session of 2026-12-03, where erlang_quic refused a datagram that found its congestion window full and the runtime sent its messages on the stream, where they waited behind the same window: [#623](https://trev.zip/llc/TrevRPC/issues/623), [erlang_quic#605](https://github.com/benoitc/erlang_quic/issues/605)). quic-go instead queues up to 32 datagrams while its window is full.
- **Without loss, datagrams are no faster than a stream, but for Rust's at the lower rates.** On loopback Go's QUIC stream answers in 0.20-0.24 ms at the median at 100 and 1,000 messages per second per worker, where its datagrams take 0.27-0.34 ms, and Rust's datagrams answer in 0.19 and 0.25 ms against its stream's 0.23 and 0.35. At 640k messages per second Go's datagram path queues, with a 2.2 ms median and 6% lost, while every stream delivers everything. Rust's datagrams deliver everything there too: its channel spreads the 64 paced streams over [several connections](Rust-Guide.md#several-quic-connections), so each connection's datagram reader carries a share of them. QMux has the lowest median for Go at every rate.
- **Erlang at high rates.** A paced flow has one message at a time to pack, so each of its datagrams costs a packet through erlang_quic's one process per connection: at 64k/s they take a 1.8 ms median, and at 640k/s they queue to 33 ms, losing 25%. Its QUIC stream at 640k/s (88 ms at the median, 33% lost) and its QMux stream, one TCP connection through one process (408 ms, 50% lost), fall behind.
- **The Python client** keeps up at 6.4k messages per second on every lane (1.2-2.3 ms at the median). At 64k/s its datagrams (17.5 ms, none lost) and its QMux stream (42 ms) keep up, and its QUIC stream does not: every echo comes back later than 500 ms, past what aioquic handles on one event loop with a packet for each message ([#816](https://trev.zip/llc/TrevRPC/issues/816)). At 640k/s its datagrams lose 90%. On the lossy link, where it sends 1,600 a second, its datagrams and streams arrive within 1.5 ms of Go's at the median and p90, except for the p90 of its stream at about 3% (40 ms).
- **The Swift client** keeps up at 6.4k messages per second on every lane, with a median of 0.57 ms for its datagrams and 0.55 ms for its QUIC stream, and at 64k/s, with 0.61 ms and 0.47 ms. At 640k/s its QUIC stream delivers every message, in 4.4 ms at the median, and its datagrams take 1.9 ms and lose 38%. Until the fix of [#1333](https://trev.zip/llc/TrevRPC/issues/1333) it read too few packets between the writes of calls that send faster than its event loop runs, and above 128k/s in all its stream got no echo back in time. Its QMux stream takes 0.26 ms up to 64k/s and 222 ms at 640k/s. On the lossy link its datagrams arrive within 1 ms of Go's at the median, p90 and p99, and lose 2.2% and 6.9% at about 1% and 3% in bursts.
- **Where the datagram time goes.** A datagram is demultiplexed on its way in, and a stream message is not: each connection has one reader that takes every datagram and hands it to its call, where the transport hands a stream's data straight to the stream's reader. In Rust that reader also contends for the connection's lock with every stream; with [connection threads](Rust-Guide.md#connection-threads) on the server that contention goes. In Go, quic-go's `SendDatagram` blocks, without a context, when its queue of 32 datagrams is full, and quic-go puts at most one DATAGRAM frame in a packet.
- **When datagrams pay off**, then, is when a late message is worthless: at about 1% loss in bursts they trade the 1.6-2.5% they lose for a p99 a round trip earlier, and at about 3% the 5.6-6.9% they lose for a p99 3-98 ms earlier (Go's 21 ms, Rust's 3, Erlang's 57, Python's 98, Swift's 42). A paced sender that needs every message is better served by a QUIC stream of its own. On the [access networks](#access-networks), where the link delays rather than drops, datagrams gain nothing over a stream.
- **Sizing.** These rates stay well under what one lossy connection carries, roughly 1 MB/s. At 25 messages of 1 KiB per worker, 1.6 MB/s, the queues grew until nearly every echo took longer than 500 ms, over TCP as over QUIC; at 100 messages of 64 bytes the round trips were already up to twice as long.

### As fast as possible

`--table datagrams`: 64-byte messages, 100 per call, over QUIC. Nothing paces these senders except congestion control, which barely limits loopback, so they blast as fast as the receiver drains: loss at 64 workers is receiver overload, not something a paced sender sees.

| Scenario, workers              | Go msgs/s | Go lost | Rust msgs/s | Rust lost | Erlang msgs/s | Erlang lost | Python msgs/s | Python lost | Swift msgs/s | Swift lost | Wire B/msg |
| ------------------------------ | --------- | ------- | ----------- | --------- | ------------- | ----------- | ------------- | ----------- | ------------ | ---------- | ---------- |
| `unreliable-server-stream`, 1  | 261k      | 0       | 366k        | 0         | 179k          | 0           | 67k           | 0           | 201k         | 0.00%      | 78         |
| `unreliable-server-stream`, 64 | 978k      | 0.18%   | 3.51M       | 0         | 648k          | 0           | 101k          | 0           | 465k         | 0.21%      | 76         |
| `unreliable-client-stream`, 1  | 298k      | 0       | 450k        | 0         | 167k          | 0           | 60k           | 0           | 33k          | 0          | 74-75      |
| `unreliable-client-stream`, 64 | 1.24M     | 0.01%   | 3.13M       | 0         | 694k          | 0           | 80k           | 0           | 205k         | 0.09%      | 73         |
| `server-stream`, 1             | 339k      | 0       | 574k        | 0         | 155k          | 0           | 65k           | 0           | 229k         | 0          | 76         |
| `client-stream`, 1             | 200k      | 0       | 425k        | 0         | 142k          | 0           | 55k           | 0           | 29k          | 0          | 138-146    |

- **Almost no end-of-call loss.** A direction that sent datagrams ends with [DATAGRAM_COUNT](Protocol-and-Wire-Format.md#datagram-count) (#553), and the receiver waits up to 10 ms for those its stack had not handed over yet, so a call's STATUS, on the stream, does not overtake and drop its last datagrams. With one worker no runtime loses more than 0.01%, and with 64 workers 0.21% at most (Swift's `unreliable-server-stream`, Go's 0.18%), the receiver's queue overflowing.
- **Erlang carries 167-179k datagram messages per second with one worker and 648-694k with 64**, and loses none: 1.2 times what its streams carry with one worker (155k and 142k). A paced flow has one message at a time to pack, though, so at 640k/s each of its datagrams still costs a packet ([At a fixed rate](#at-a-fixed-rate)).
- **The Python client** carries 60-67k datagram messages per second with one worker, about what its streams do (55-65k), and 80-101k with 64, aioquic's packet rate.
- **The Swift client** carries 201k and 465k datagram messages per second of `unreliable-server-stream` with one worker and 64, and 33k and 205k of `unreliable-client-stream`: its uploads are the slow direction, as they are over a stream (29k with one worker).
- **Batching** matters most for Go: quic-go puts at most one DATAGRAM frame in a packet, and the Go, Rust and Erlang senders pack the messages already queued for a call into as few datagrams as fit; erlang_quic, like quic-go, puts each DATAGRAM frame in a packet of its own.

## Live frames

`--table live` measures what [droppable messages](Protocol-and-Wire-Format.md#message-streams) are for: live frames, such as video or state snapshots, where each new frame makes the older ones worthless. A server streams frames on a fixed schedule for 20 s, and the client measures how stale the newest frame it has is, every millisecond: a lost packet shows as a ramp that lasts until a newer frame gets through. `live` sends the frames on the call's stream, where a lost packet holds back every frame behind it; `live-droppable` sends each frame on a message stream of its own and supersedes the frames still being written before each new one. See [`bench/README.md`](https://trev.zip/llc/TrevRPC/src/branch/main/bench/README.md#live-frames) for the details.

One call, over QUIC from each runtime's client to its own server, the Python and Swift clients to the Go server, and Chromium over WebTransport to each server, on the [bench host](#the-bench-host) over a 20 ms round trip, without loss and with the two [bursty loss profiles](#lossy-links), medians of two or three runs. Staleness as p50 / p99 in ms, with the share of the frames due in the window that never arrived, superseded or still queued when the call ended.

100 KiB frames at 10/s (1 MB/s):

| Client                   | none, stream | none, droppable | ~1% bursty, stream | ~1% bursty, droppable |      ~3% bursty, stream |    ~3% bursty, droppable |
| ------------------------ | -----------: | --------------: | -----------------: | --------------------: | ----------------------: | -----------------------: |
| Go                       |     64 / 113 |        65 / 114 |          123 / 223 |    130 / 495, 8% lost |  1,363 / 1,962, 7% lost |    198 / 1,308, 48% lost |
| Rust                     |     74 / 123 |        74 / 123 |          124 / 262 |    144 / 349, 4% lost | 2,930 / 6,226, 29% lost |      256 / 951, 33% lost |
| Erlang                   |     62 / 111 |        64 / 113 |          109 / 178 |    125 / 305, 2% lost |  2,343 / 2,877, 8% lost |    220 / 1,207, 27% lost |
| Python (Go server)       |     64 / 113 |        65 / 114 |          129 / 337 |    128 / 506, 6% lost |  1,048 / 1,409, 3% lost |    194 / 1,578, 48% lost |
| Swift (Go server)        |     79 / 130 |        79 / 131 |          125 / 275 |    117 / 601, 6% lost |  1,824 / 2,496, 7% lost |    177 / 1,064, 42% lost |
| Chromium (Go server)     |     64 / 113 |        64 / 113 |          132 / 389 |   135 / 404, 10% lost |  2,027 / 2,531, 8% lost |    307 / 2,809, 60% lost |
| Chromium (Rust server)   |     74 / 123 |        73 / 123 |          147 / 791 |    155 / 404, 9% lost | 3,713 / 5,955, 28% lost |      249 / 579, 32% lost |
| Chromium (Erlang server) |     62 / 111 |        62 / 111 |          138 / 359 |    142 / 331, 5% lost | 1,121 / 2,795, 11% lost | 2,395 / 12,095, 72% lost |

16 KiB frames at 60/s (1 MB/s):

| Client                   | none, stream | none, droppable | ~1% bursty, stream | ~1% bursty, droppable |      ~3% bursty, stream | ~3% bursty, droppable |
| ------------------------ | -----------: | --------------: | -----------------: | --------------------: | ----------------------: | --------------------: |
| Go                       |  20.0 / 28.3 |     20.0 / 28.4 |          23.7 / 67 |    24.7 / 92, 6% lost |    723 / 2,144, 2% lost |    32 / 210, 26% lost |
| Rust\*                   |    21.0 / 31 |       20.8 / 31 |         24.1 / 129 |   25.1 / 149, 7% lost | 3,663 / 6,205, 29% lost |    48 / 849, 36% lost |
| Erlang                   |  20.4 / 28.8 |     20.8 / 29.1 |         23.9 / 143 |    24.2 / 73, 3% lost |                83 / 727 |    45 / 616, 32% lost |
| Python (Go server)       |  20.4 / 28.7 |     20.4 / 28.7 |         26.7 / 106 |    25.4 / 73, 4% lost |     113 / 498, <1% lost |    34 / 484, 29% lost |
| Swift (Go server)        |  21.2 / 29.5 |     21.1 / 29.4 |          23.5 / 84 |   25.1 / 132, 6% lost |             820 / 1,385 |    35 / 328, 32% lost |
| Chromium (Go server)     |  20.2 / 28.2 |     20.1 / 28.4 |         26.2 / 196 |    25.8 / 86, 8% lost |   232 / 3,354, 18% lost |    38 / 376, 37% lost |
| Chromium (Rust server)   |    20.7 / 31 |       20.5 / 30 |           42 / 299 |   26.4 / 192, 6% lost | 2,985 / 5,954, 28% lost |    49 / 803, 36% lost |
| Chromium (Erlang server) |  20.6 / 28.9 |     20.4 / 28.7 |         26.2 / 144 |    25.4 / 93, 5% lost |  1,161 / 2,209, 9% lost |    44 / 247, 27% lost |

\* The last cell is the median of 16 later runs of the same build and settings. The session's own three runs gave 103 / 5,965 ms with 61% lost, which did not reproduce ([#1324](https://trev.zip/llc/TrevRPC/issues/1324)): of 112 later runs under the same loss, across builds that send frames alike, four were as slow as its median run, and the build of 2026-12-17 measured the same as this one.

- **Under loss, droppable frames beat the call's stream from every server but one.** At about 3% in bursts, the median staleness of 16 KiB frames drops to 32-49 ms on every client, from 83-3,663 ms on the call's stream, and that of 100 KiB frames to 177-307 ms, from 1,048-3,713 ms: from the Go server to the Go client, 100 KiB frames go from 1,363 to 198 ms, and from the Rust server to its client, 16 KiB frames from 3,663 to 48 ms. The exception is Chromium's 100 KiB frames from the Erlang server, whose droppable frames take 2,395 ms at the median with 72% of them superseded, and whose runs differ widely. Most of that is chance and the emulated link of this session, not the server (see below). The price is the frames superseded, counted as lost: 26-37% of 16 KiB frames and 27-72% of 100 KiB ones. Where the call's stream kept up, p99 is worse with 100 KiB frames, such as from the Go server to the Python client (1,409 against 1,578 ms).
- **Supersede abandons the frames the sender still holds.** A sender may abandon only a message stream it has not ended with FIN ([Message Streams](Protocol-and-Wire-Format.md#message-streams)). Go writes a frame larger than a packet with quic-go's blocking write, so its stream stays abandonable until QUIC sends it ([#939](https://trev.zip/llc/TrevRPC/pulls/939)), and Rust holds frames back while the call's streams the peer has not acknowledged exceed two congestion windows ([#946](https://trev.zip/llc/TrevRPC/pulls/946)). Since these runs, Rust also sends a frame once the connection has sent everything before it ([#1328](https://trev.zip/llc/TrevRPC/issues/1328)), which delivers more frames under loss. Erlang does what Rust did in them, and since then also sends a frame beyond that once the connection has sent everything: erlang_quic tells its owner when the peer has acknowledged a stream (`quic:notify_stream_acked/2`), and the sender holds a frame back, where supersede can drop it without a stream, while the streams not yet acknowledged exceed two congestion windows ([#951](https://trev.zip/llc/TrevRPC/issues/951)). Before that, Erlang handed erlang_quic each frame with its FIN as soon as it had a stream, so superseding dropped almost none. Its droppable frames arrive at 45 and 220 ms at the median (16 and 100 KiB, about 3% in bursts) with 32% and 27% of the frames superseded, the price the Go and Rust servers pay too. The p99 of its 16 KiB frames at about 3% is above Go's (616 ms against 210), but tails here vary widely from run to run: over the 16 runs of the Rust client's cell, p99 ranged from 227 ms to 12.3 s. The long ones are stalls in which every probe or its acknowledgement was lost, while QUIC doubled the time to the next one.
- **At about 1% in bursts both scenarios keep up:** the medians stay within 20 ms of each other. Superseding drops 2-10% of the frames, and p99 moves either way.
- **At about 3% in bursts the link barely carries 1 MB/s,** so the call's stream falls behind and its staleness grows for as long as the call runs: these numbers are for a 20 s call. From the Rust server to its client the call's stream misses 29% of the frames, and from Chromium to the Rust server 28%. Runs differ widely on this profile; the Chromium cell on the Erlang server's 100 KiB droppable frames spread by 118% in its messages per second across runs (2.85, 6.15 and 2.8 frames a second). What sets a run apart is whether it has a stall: when a burst takes everything in flight, the server sends probes, waits twice as long after each round that gets no answer, and is silent for 6 or 12 seconds of a 20 s call once seven or eight rounds are lost. In this session the link also lost the Erlang server's two probes of a round together, since it did not split batches of datagrams that fit one frame. With that fixed, three calls of 300 s each to Chromium got 6.6-7.1 frames a second from the Erlang server and 6.1-6.6 from the Rust server, and both had stalls of about 16 s, one of which cost a call to the Rust server its connection ([#1325](https://trev.zip/llc/TrevRPC/issues/1325)).
- **Without loss the scenarios cost the same.** The staleness without loss is the time a frame takes to cross the link plus how long ago the newest one was due, which for frames 100 ms apart averages 50 ms: 62-74 ms at the median for 100 KiB frames and 20-21 ms for 16 KiB ones, with both scenarios within 2 ms of each other on every client. The Swift client's frames arrive later than the others' (79 ms for 100 KiB frames and 21.2 ms for 16 KiB ones).

## Video frames

`--table video` measures what [tagged supersede and per-message urgency](Streaming-Media.md#sending) do for video, where frames depend on each other. The server streams a group of pictures a second at 60 frames a second for 20 s: a 64 KiB keyframe, then 59 delta frames of 16 KiB, about 1 MB/s. The delta frames at odd positions are layer 1, which no other frame needs; those at even positions are layer 0, and each depends on the layer 0 frames before it, back to the keyframe. The client counts a frame once it and every frame it depends on have arrived, and measures every millisecond how stale the newest frame it could decode is. It also measures how long after it was due each keyframe arrived. Each frame goes on a message stream of its own, tagged with its group and layer, and the scenarios differ in what the server supersedes:

- `live-video`: before each keyframe, the older groups (`BeforeGroup`), which is safe without layers.
- `live-video-layers`: also layer 1 and up before each delta frame (`FromLayer(1)`), so the base layer stays decodable.
- `live-video-urgent`: `live-video-layers`, with each keyframe at urgency 0, ahead of the delta frames at the call's urgency, on senders that schedule by priority.

See [`bench/README.md`](https://trev.zip/llc/TrevRPC/src/branch/main/bench/README.md#video-frames) for the details.

One call, over QUIC from each runtime's client to its own server, the Python and Swift clients to the Go server, and Chromium over WebTransport to each server, on the [bench host](#the-bench-host) over a 20 ms round trip, with the two [bursty loss profiles](#lossy-links) below and without loss in the last point. Each cell ran two or three times and shows the run with the median rate of decodable frames: its figures all come from that one run. Staleness of the newest decodable frame as p50 / p99 in ms, with the share of the frames due in the window that never became decodable (shed and superseded frames included). Then the keyframes' latency, from when each was due to its arrival, as p50 / p99 in ms, with the share of the keyframes due in the window that never arrived. A keyframe that never arrived counts in the latency until its call ended, a lower bound, and with 20 keyframes in a window, p99 is the worst of them.

About 1% in bursts:

| Client                   |       Keyframes only |    Shedding layer 1 |     Urgent keyframes | Keyframe, keyframes only | Keyframe, shedding layer 1 | Keyframe, urgent keyframes |
| ------------------------ | -------------------: | ------------------: | -------------------: | -----------------------: | -------------------------: | -------------------------: |
| Go                       | 24.7 / 174, <1% lost | 25.0 / 113, 6% lost |  24.0 / 225, 5% lost |                 73 / 172 |                   74 / 160 |                   40 / 203 |
| Rust                     |  28.4 / 341, 4% lost | 27.4 / 208, 8% lost |  27.4 / 231, 9% lost |                 57 / 174 |                   57 / 157 |                   61 / 108 |
| Erlang                   |            24.2 / 90 | 25.7 / 189, 7% lost |  25.2 / 120, 5% lost |                  42 / 66 |                   60 / 158 |                   54 / 114 |
| Python (Go server)       |  27.0 / 282, 2% lost | 26.4 / 181, 6% lost |  25.0 / 102, 6% lost |                 83 / 263 |                   81 / 239 |                    54 / 93 |
| Swift (Go server)        |  25.8 / 429, 1% lost |  24.2 / 95, 3% lost |  24.8 / 126, 6% lost |                 92 / 570 |                   57 / 172 |                   52 / 148 |
| Chromium (Go server)\*   |  29.4 / 399, 4% lost | 27.7 / 138, 9% lost |  26.4 / 133, 8% lost |                 82 / 270 |                   94 / 159 |                   91 / 173 |
| Chromium (Rust server)   |    76 / 400, 6% lost | 28.5 / 166, 9% lost | 29.1 / 363, 12% lost |                 83 / 222 |                   55 / 155 |                   65 / 213 |
| Chromium (Erlang server) |    47 / 443, 5% lost | 25.6 / 305, 8% lost |  25.7 / 218, 5% lost |                 72 / 255 |                   67 / 164 |                   50 / 228 |

About 3% in bursts:

| Client                   |          Keyframes only |      Shedding layer 1 |      Urgent keyframes | Keyframe, keyframes only | Keyframe, shedding layer 1 | Keyframe, urgent keyframes |
| ------------------------ | ----------------------: | --------------------: | --------------------: | -----------------------: | -------------------------: | -------------------------: |
| Go                       |   185 / 4,322, 36% lost |    53 / 826, 30% lost |    48 / 790, 29% lost |   284 / 19,490, 30% lost |                  155 / 993 |                   76 / 424 |
| Rust                     | 2,138 / 3,539, 48% lost | 112 / 2,805, 44% lost | 101 / 1,074, 39% lost |            1,879 / 3,373 |       128 / 2,139, 5% lost |                  104 / 508 |
| Erlang                   | 1,023 / 1,951, 25% lost |    63 / 419, 30% lost |    58 / 461, 29% lost |              891 / 1,736 |                   99 / 257 |                  100 / 245 |
| Python (Go server)       |   295 / 4,814, 32% lost |    43 / 934, 26% lost |    53 / 331, 29% lost |    289 / 6,489, 20% lost |                121 / 1,035 |                   85 / 248 |
| Swift (Go server)        |   314 / 5,171, 40% lost |    45 / 615, 27% lost |    55 / 477, 33% lost |   464 / 14,489, 30% lost |                  128 / 716 |                   92 / 272 |
| Chromium (Go server)\*   |   249 / 2,635, 30% lost |    52 / 860, 30% lost |    82 / 519, 38% lost |   344 / 17,487, 15% lost |                  141 / 749 |                  150 / 441 |
| Chromium (Rust server)   |   504 / 1,112, 35% lost |    92 / 996, 37% lost | 119 / 1,123, 44% lost |                316 / 839 |                   97 / 938 |                  115 / 623 |
| Chromium (Erlang server) |   886 / 2,763, 28% lost |    78 / 468, 35% lost | 114 / 1,558, 37% lost |     780 / 2,547, 5% lost |                  110 / 205 |                143 / 1,133 |

\* The Go server ignores urgency over WebTransport ([Current Limitations](Current-Limitations.md#call-priority)), so its last two scenarios send the same way: the gap between them shows how far apart two measurements of the same path land.

- **With layers, video stays fresh under loss on every path.** At about 3% in bursts, the median staleness is 43-112 ms when the server also sheds layer 1, and 48-119 ms with urgent keyframes as well, against 185-2,138 ms when it supersedes only before keyframes. [Live frames](#live-frames) of 16 KiB that are each useful on their own are 32-49 ms old on the same link. The price is the frames that never became decodable: 26-44% of them.
- **Superseding only before keyframes loses keyframes.** At about 3% in bursts, 15-30% of the keyframes due never arrived on four paths (Go's, Swift's, Python's and Chromium's to the Go server, 15-30%) and 5% on a fifth (Chromium to the Erlang server), against none of them once the server sheds layer 1; only the Rust client lost keyframes then (5%). Without shedding, a keyframe queues behind every delta frame still being sent, and if it is still being written when the next keyframe is due, superseding the older groups abandons it with its group. Counted until their calls ended, those keyframes put keyframe p99 at 2.5-19.5 s on those paths, against 0.2-1.0 s with shedding.
- **Urgent keyframes go first where the sender schedules by priority, but shedding does most of the work.** At about 3% in bursts, the keyframes' median falls with urgency from 155 to 76 ms from the Go server to its client, from 121 to 85 ms to Python and from 128 to 92 ms to Swift, and from 128 to 104 ms from the Rust server to its client, but rises from 97 to 115 ms from the Rust server to Chromium and from 110 to 143 ms from the Erlang server to Chromium, and stays at 99 and 100 ms for the Erlang client. Over WebTransport the Go server ignores urgency, and its two measurements of the same path land at 141 and 150 ms in keyframe median and 749 and 441 ms at p99: differences in staleness between shedding alone and urgent keyframes on this profile, 52 against 82 ms, are within that spread.
- **Runs differ widely at about 3% in bursts.** In one of the three runs of Go's keyframes-only cell no frame became decodable in the window, and Swift's, Rust's and Erlang's cells of the same scenario spread by 76%, 63% and 36% in frames per second; the table shows each cell's median run.
- **At about 1% in bursts every path keeps up at the median** (24-29 ms, but for 47 and 76 ms with keyframes only from Chromium to the Erlang and Rust servers), and no keyframe went missing. Shedding and urgency show at p99: it is 90-443 ms with keyframes only, 95-305 ms when shedding layer 1, and 102-363 ms with urgent keyframes. A shed layer 1 frame counts as lost, so shedding raises the share of frames lost, such as from under 1% to 6% from the Go server to its client.
- **Without loss the scenarios cost the same:** the newest decodable frame is 19-21 ms old at the median and 27-29 ms at p99 on every path but Swift's (20.8 and 39-41 ms), and keyframes arrive 12-16 ms after they are due at the median, 12-21 ms at p99, except Swift's (31-34 and 34-42 ms): the 10 ms one-way delay plus the time to send 64 KiB.
