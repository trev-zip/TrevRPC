# trevrpc-swift

The runtime of the Swift client, [`trevrpc-swift`](../../../trevrpc-swift): the Rust client as a static library behind a C ABI, [`include/trevrpc_swift.h`](include/trevrpc_swift.h), which Swift imports as the module `TrevRPCNative`. It is not published as a crate; a release of `trevrpc-swift` carries it as an artifact bundle ([`trevrpc-swift/native`](../../../trevrpc-swift/native)).

## Building it

- `trevrpc-swift/build-native.sh` builds it with cargo for a checkout, on the machine it runs on.
- `nix build .#trevrpc-swift-native` builds it for Linux, and `.#trevrpc-swift-native.arm64-apple-darwin` for macOS, iOS, tvOS, visionOS and their simulators, on Linux too. `.#trevrpc-swift-native.x86_64-unknown-linux-musl` is the one for Swift's static Linux SDK. nixpkgs has no standard library for iOS, tvOS or visionOS, so that build compiles one with `-Zbuild-std`. A static library needs no linker, and its C code only the headers of the macOS SDK's libc.

After changing `src/ffi.rs`, write the header again with `TREVRPC_UPDATE_BINDINGS=1 cargo test -p trevrpc-swift --test header`, and if a struct or a function changed, raise `TRV_ABI_VERSION`, which a test of the Swift package compares.

## Model

- **What it shares with the runtimes of the Python and Kotlin clients is in [`trevrpc-binding`](../trevrpc-binding):** the streaming calls, method descriptors, TLS sessions and how a channel connects. This crate has what is Swift's own.
- **It is not the C ABI of [`trevrpc-ffi`](../trevrpc-ffi).** That one has a queue of events to poll, and numbers instead of objects. Swift concurrency needs continuations to resume, and its deinitializers free objects.
- **A wait is one callback, called exactly once.** What a Swift task waits for is a `Waiter`, which wakes the task as it is dropped. So however a call ends, cancelled or in a panic, no continuation is left behind or resumed twice. The callback only resumes a continuation, and no other Swift code runs on the network threads.
- **Messages cross in batches.** A call reads up to 128 messages or 1 MiB ahead, and Swift takes all of them at once and decodes them in place, on the task that receives them. A request is copied once.
- **One runtime for the process,** which starts with the first channel and never stops. Its threads block the signals of the process, which are for the application's own threads. That includes `SIGPIPE`, which a write to a closed TCP connection raises on Linux, and which ends a process that doesn't ignore it, as Swift's don't.
- **The system decides whom to trust,** through `rustls-platform-verifier`. Channels that trust the same share a TLS configuration, since rustls resumes a session only with the very verifier that verified it.
