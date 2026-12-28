# trevrpc-ffi

A prototype of the TrevRPC client behind a C ABI, for Unity (the C# package in [`unity/`](unity)), Unreal (through [`include/trevrpc.h`](include/trevrpc.h)) and Nim ([`trevrpc-nim`](../../../trevrpc-nim), a prototype too). It carries encoded messages, so a game brings its own protobuf library. It is not published, and its ABI may change.

## Model

- **One pointer.** `TrevrpcRuntime` owns the network threads. Channels and calls are numbers that are never reused, so using one that has ended returns `ENDED` instead of touching freed memory.
- **No callbacks into the application.** Functions return at once. What happens later arrives as events, which the application takes with `trevrpc_runtime_poll` on a thread of its choice, such as once per frame on the game thread. No network thread runs the application's code, except for one optional function: `trevrpc_runtime_set_wake` takes one that wakes an event loop when events arrive, for applications that wait for other things too.
- **One last event.** Every channel gets exactly one `CHANNEL_CLOSED` and every call exactly one `CALL_ENDED`, however it ended, and nothing after it.
- **Memory.** Functions copy what they are given before they return. An event owns its data until `trevrpc_event_release`, even after the runtime is freed.
- **Backpressure.** A send never waits: it returns `WOULD_BLOCK`, and `SEND_READY` follows. A bidirectional call stops reading while about 64 of its messages are not polled and released, so a binding that polls everything at once keeps the events of a call that nobody reads. While one of its sends waits for room it reads on, up to 4,096 messages or 16 MiB more, since the status that ended the call may come after them. So a game that keeps sending should keep polling.
- **Reloads.** `trevrpc_runtime_free` ends everything and stops the threads, so an engine can reload its code in the middle of a call and start again with a new runtime. A host name lookup that the system holds up for more than a second keeps its thread until it returns, so keep the library itself loaded: unloading it then would crash the process.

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
- **Build the native library** for each platform and add it to the project, with its platform and CPU in the import settings. The package has none. `cargo build --release -p trevrpc-ffi --target aarch64-linux-android` builds Android's, with the NDK's `aarch64-linux-android24-clang` as the linker and the C compiler.
- **Android:** set **Internet Access** to **Require** in the player settings, since Unity adds the permission by itself only for its own network APIs. Set the minimum API level to 24 or higher, and build for ARM64.
- **iOS** links the static library. Neither it nor Windows or macOS has been tried.

## Not there yet

Client- and server-streaming calls, call priorities, compression, connection stats and events for reconnects.

The static library exposes the symbols of the zstd it bundles, which can clash with an engine's own copy. The shared library exports only `trevrpc_*`.

## Tests

`cargo test -p trevrpc-ffi` compiles [`tests/client.c`](tests/client.c) against the header and both libraries and runs it against a server. After changing the ABI, write the C and C# declarations again with `TREVRPC_UPDATE_BINDINGS=1 cargo test -p trevrpc-ffi --test header`.

[`tests/csharp/client`](tests/csharp/client) does the same for the Unity package, and needs the .NET 11 SDK. The `trevrpc-rust-unity` check runs it, and so does:

```sh
nix shell nixpkgs#dotnet-sdk_11 -c cargo test -p trevrpc-ffi --test unity -- --ignored
```

[`tests/nim.rs`](tests/nim.rs) does the same for [`trevrpc-nim`](../../../trevrpc-nim), and needs Nim 2.2 and chronos. No check runs it yet.
