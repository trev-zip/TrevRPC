# trevrpc-ffi

A prototype of the TrevRPC client and server behind a C ABI, for Unity (the C# package in [`unity/`](unity)), Unreal (through [`include/trevrpc.h`](include/trevrpc.h)) and Nim ([`trevrpc-nim`](../../../trevrpc-nim), whose releases have it as a static library). It carries encoded messages, so a game brings its own protobuf library. It is not published by itself, and its ABI may change.

## Model

- **A runtime and its queues.** `TrevrpcRuntime` owns the network threads, and a process needs only one. A `TrevrpcQueue` on it owns channels, servers, calls and their events, for whoever polls it: a game has one, and a program with an event loop on each of several threads has one for each. Channels, servers and calls are numbers that are never reused, so using one that has ended returns `ENDED` instead of touching freed memory.
- **Methods** are made once, with what the schema says about them, and any number of calls are started with them, and any number of servers take calls of them. One function, `trevrpc_call_start`, starts unary, client-, server- and bidirectional-streaming calls.
- **No callbacks into the application.** Functions return at once. What happens later arrives as events, which the application takes with `trevrpc_queue_poll` on a thread of its choice, such as once per frame on the game thread. No network thread runs the application's code, except for one optional function: `trevrpc_queue_set_wake` takes one that wakes an event loop when events arrive, for applications that wait for other things too.
- **Messages come in batches.** A `READABLE` event says that a streaming call has messages, and `trevrpc_call_receive` takes all of them at once. A unary call has its response in its last event.
- **One last event.** Every channel gets exactly one `CHANNEL_CLOSED`, every server one `SERVER_STOPPED` and every call that this side started one `CALL_ENDED`, however it ended, and nothing after it. Before that, a channel says when it lost its connection and when it has one again.
- **Sessions.** `trevrpc_channel_session` gives the TLS session of a channel, which another channel can resume to connect in a round trip less and to send calls early. It has a `CHANNEL_SESSION` event for whoever asks before there is one.
- **Backup paths.** With `multipath`, the QUIC connections of a channel keep paths open from the local addresses that `trevrpc_channel_set_backup_addresses` names, and calls go on over one when the network in use fails. Rust's `Channel::set_backup_networks` has no counterpart: a `Network` is a function that attaches each new socket to a network, which a network thread would have to run in the application, and naming an interface instead only works on Linux, Android and Apple's platforms. So where packets go is up to the system's routing, which needs a rule for each address on Linux.
- **Memory.** Functions copy what they are given before they return. Events and messages own their data until they are released, even after the queue and the runtime are freed.
- **Backpressure.** A send never waits: it returns `WOULD_BLOCK`, and `SEND_READY` follows. A streaming call reads up to 128 messages or 1 MiB ahead of `trevrpc_call_receive`, and then holds its server back. So a binding that polls everything at once takes a call's messages only when somebody wants them.
- **Reloads.** Freeing the queue and the runtime ends everything and stops the threads, so an engine can reload its code in the middle of a call and start again with new ones. A host name lookup that the system holds up for more than a second keeps its thread until it returns, so keep the library itself loaded: unloading it then would crash the process.

What it shares with the runtimes of the other languages is in [`trevrpc-binding`](../trevrpc-binding): the streaming calls, methods, how channels connect, TLS sessions, and how servers listen and take calls.

## Servers

`trevrpc_server_start` takes the certificate, the methods and the limits of a server, and says with `SERVER_LISTENING` that it takes calls, or with `SERVER_STOPPED` why it does not. It takes calls over native QUIC and QMux over TLS, and, when asked to, over WebTransport and WebSocket for browsers.

- **A call arrives as an event,** `CALL_RECEIVED`, with its request message if the method has only one. Otherwise `READABLE` and `trevrpc_call_receive` give the requests, as they do a client's responses, until `REQUESTS_ENDED`.
- **`trevrpc_call_await` says when a handler waits for a request,** with `stream_idle_timeout_ms`, and when it gives up. The library reads ahead of the handler, so without this the timeout never counts for the requests.
- **`trevrpc_call_send` sends responses** of a method that streams them, with the same backpressure and options as requests.
- **`trevrpc_call_end` ends a call,** with the only response of a method that has one, or with a status. Nothing more is heard of the call then. A call that ends before, as its client cancelled it, its deadline passed, the server stops or the library ended it, as for a request or response that is too large or no response in time, says so with `CALL_ENDED`.
- **Calls go to the queue with the least to do.** A server is given one queue for each thread that handles calls, or handles them all on its own. A call goes to the one with the least events that wait to be polled, then with the least calls that wait for their end, and in turns where that is the same. So calls go past a thread whose handler computes for long, but for one that can end up behind it while the other threads have more calls open. The functions of a call take the queue that it arrived in.
- **Limits of concurrent calls** count calls and not their handlers: a handler that goes on after its call ended no longer counts.
- **Certificates** are PEM. A server has one, and others for the server names in `named_certificates`. `trevrpc_server_set_certificate` replaces all of them while the server runs. `trevrpc_development_certificate_new` makes one for local development.
- **Client certificates** are asked for with `verify_clients`, and have to be from one of the `client_authorities`. A server without any of these does not start. `trevrpc_call_client_certificate` gives those of the client of a call, an authorization or an HTTP request, and `trevrpc_certificate_is_for` says whether one is for a name, for languages that cannot read certificates. A channel shows its own, from `certificate` and `private_key`.
- **ACME challenges** of the kind TLS-ALPN-01 are answered over TCP with the certificates that `trevrpc_server_set_challenge` takes from an ACME client, which is up to the application. With `certificate_later`, a server starts without a certificate, so that the client can get the first one. `trevrpc_server_set_certificate` then lets clients connect.
- **Authorization** is up to the application with `authorize`, before the server looks up the method of a call, so that callers it refuses cannot tell which methods there are. A `CALL_AUTHORIZE` event has the path and the metadata, and `trevrpc_call_info` the rest. `trevrpc_call_accept` lets the call go on, and `trevrpc_call_end` refuses it, after which nothing more is heard of it. The call keeps its handle and its queue, so what the application found can wait there: after it was accepted, either `CALL_RECEIVED` follows, or `CALL_ENDED` if the server does not have the method or the call is over. One that nobody decides on ends with its deadline, its client, the server or the queue, and says so with `CALL_ENDED` too.
- **Metrics** come with `report_starts` and `report_ends`: a `CALL_STARTED` and a `CALL_FINISHED` event of every call, also of one that is refused or whose method the server does not have, in the queue that starts the server. Their `report` has the method, the sizes of the messages, the time that the call took and the transport. They are off by default, as they cost some time for each call. An application that is slower than the calls come does not have them pile up: while 16384 of them wait, the calls that start are left out, with both of their events, and counted in the `unreported` of the others. So every call that started also finishes, and nobody misses that some were left out. Of what a client can make long, the path of a method that the server does not have and the status message, they keep 256 bytes and 1 KiB.

A binding can run interceptors itself, before the handler.

### HTTP requests

With `http_requests`, a server also takes the HTTP requests that are no calls, such as those of a browser for a web page (see [HTTP Fallback](https://trev.zip/llc/TrevRPC/wiki/HTTP-Fallback)). They are handled as calls are, in the same queues and with the same functions:

- **A request arrives as an event,** `HTTP_REQUEST`, whose `http` has its method, authority, path and query, HTTP version and client address, and whose `headers` are its headers. The version also says whether the connection is over QUIC or TCP.
- **Its body** comes in parts, as the messages of a streaming call do: `READABLE` and `trevrpc_call_receive`, until `REQUESTS_ENDED`.
- **`trevrpc_http_respond` sends the head of the response,** a status and headers, once. Parts of the body follow with `trevrpc_call_send`, which returns `WOULD_BLOCK` when there is no room, and `SEND_READY` follows.
- **`trevrpc_call_end` ends the response,** with its last part if it has one. A code other than 0 says that it failed: the client gets status 500, or sees that the body was cut off after the head. So it does if there never was a head.
- **`CALL_ENDED` says that the request ended before that,** as its client gave it up or is gone, or the server stops. It is the last event of the request, and as for a call, it still follows a `trevrpc_call_end` that returned `ENDED`.
- **Requests that nobody answers** get status 503 when the server stops, or when the queue that has them is freed. `trevrpc_server_stop` ends requests at once, as it does calls, and does not let them finish.
- **Memory.** The library reads up to 128 parts or 64 KiB of a body ahead, and takes 64 parts or 256 KiB of a response before it says `WOULD_BLOCK`. `max_calls_per_connection` and `max_connections` limit how many requests there can be, and `max_calls` does not count them. A request that ended before its event was taken keeps nothing, and has no event.

The servers' functions make the shared library 16 MB instead of 10 MB on Linux. Games that only call servers build it without them, with `--no-default-features`.

## State that newer state replaces

Send it `DROPPABLE`, give each tick a group, and supersede the older ones before each send. A game that sends 1 KB 60 times a second over an uplink with room for half of it, with 25 ms of delay each way, sees its newest state come back this old after 15 seconds:

| Requests                      | Median | At the end     |
| ----------------------------- | ------ | -------------- |
| `RELIABLE`                    | 4.2 s  | 7.9 s, growing |
| `DROPPABLE`                   | 1.9 s  | 2.1 s          |
| `DROPPABLE`, with a supersede | 0.58 s | 0.58 s         |

The runtime drops `UNRELIABLE` messages that a slow link has no room for, all but the newest, and in the same test the newest came back about 1.1 s old. A supersede cannot take them back.

## Unity

**Nobody has run this in Unity yet.** The C# package in [`unity/`](unity) is compiled as Unity 2021.3 and later compile it, C# 9 against .NET Standard 2.1, and tested on the .NET runtime. It has also run on an Android emulator, compiled ahead of time by .NET, which is close to what Unity's IL2CPP does but not the same.

```csharp
// In an async method of a MonoBehaviour, on the main thread:
client = new Client();
Channel channel = await client.ConnectAsync("https://game.example.com");
call = channel.Bidi("/game.v1.Match/Sync", new CallOptions { Requests = Delivery.Droppable });
call.Message += bytes => Apply(bytes);

// In Update, from the first frame, since connecting needs it too:
client.Poll();
if (call != null)
{
    call.Supersede(tick);
    call.TrySend(state, new MessageOptions { Group = tick });
}

// In OnDestroy, and before the editor reloads scripts:
client.Dispose();
```

Handlers run inside `Poll`, on the thread that calls it. What it takes to set up:

- **Install it as a local package**, by copying `unity/` into the project's `Packages` folder. It has no `.meta` files, which Unity writes for a local package, but without which it ignores the files of one installed from a Git URL.
- **Build the native library** for each platform and add it to the project, with its platform and CPU in the import settings. The package has none. `cargo build --release -p trevrpc-ffi --no-default-features --target aarch64-linux-android` builds Android's, with the NDK's `aarch64-linux-android24-clang` as the linker and the C compiler.
- **Android:** set **Internet Access** to **Require** in the player settings, since Unity adds the permission by itself only for its own network APIs. Set the minimum API level to 24 or higher, and build for ARM64.
- **iOS** links the static library. Neither it nor Windows or macOS has been tried.

## Not there yet

In the Unity package, servers, client- and server-streaming calls, call priorities, compression and connection stats, which the C ABI has. A server's messages do not say when they arrived.

The static library exposes the symbols of the zstd it bundles, which can clash with an engine's own copy. The shared library exports only `trevrpc_*`.

## Tests

`cargo test -p trevrpc-ffi` compiles [`tests/client.c`](tests/client.c) and [`tests/server.c`](tests/server.c) against the header and both libraries. It runs the first against a server, and the second serves and calls itself. It also checks the header, and [`tests/reconnect.rs`](tests/reconnect.rs) takes the server away from a channel over QUIC and TCP. After changing the ABI, raise `TREVRPC_ABI_VERSION`, and write the C and C# declarations again with `TREVRPC_UPDATE_BINDINGS=1 cargo test -p trevrpc-ffi --test header`. The test fails until `VERSIONED` in [`tests/header.rs`](tests/header.rs) has the new version and digest, which it prints.

[`tests/csharp/client`](tests/csharp/client) does the same for the Unity package, and needs the .NET 11 SDK. The `trevrpc-rust-test` check runs it, and so does:

```sh
nix shell nixpkgs#dotnet-sdk_11 -c cargo test -p trevrpc-ffi --test unity -- --ignored
```

The [interop tests](../../../interop/README.md) run it through [`trevrpc-nim`](../../../trevrpc-nim), whose client and server call, and are called by, those of the other languages and browsers. `trevrpc-nim` also has tests of its own. Its client's runs against the server of the tests here, which the executable `test_ffi_client` gives to any program: `cargo run -p trevrpc-ffi --features test-server --bin test_ffi_client -- PROGRAM`. It fails a program that takes more than a minute or prints an error.
