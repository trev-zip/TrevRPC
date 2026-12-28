# trevrpc-pyo3

The runtime of the Python client, [`trevrpc-py`](../../../trevrpc-py): the Rust client as the extension module `trevrpc._native`, built with [PyO3](https://pyo3.rs). It is not published as a crate; the wheels of `trevrpc` contain it ([`trevrpc-py/wheels`](../../../trevrpc-py/wheels)).

## Building it for a checkout

```sh
cd trevrpc-rust
cargo build --release -p trevrpc-pyo3 --features test-server
cp target/release/lib_native.so ../trevrpc-py/src/trevrpc/_native.abi3.so
```

On macOS the library is `lib_native.dylib`, and on Windows `_native.dll`, which becomes `_native.pyd`. `test_server`, which the `test-server` feature adds, is the server that `trevrpc-py`'s tests call.

`nix build .#trevrpc-py-native` builds both, and its cross builds, such as `.#trevrpc-py-native.x86_64-w64-mingw32`, are what the wheels contain.

## Model

- **What it shares with the Swift client's runtime is in [`trevrpc-binding`](../trevrpc-binding):** the streaming calls, method descriptors, TLS sessions and how a channel connects. This crate has what is Python's own.
- **It binds the `trevrpc` crate, not the C ABI of [`trevrpc-ffi`](../trevrpc-ffi).** The C ABI has one queue of events for a game to poll, numbers instead of objects, and only unary and bidirectional calls. asyncio needs futures, which PyO3 can hold.
- **Network threads never take the GIL.** What they finish joins a queue, and only what finds it empty wakes the event loop, which then resolves everything queued. `pyo3-async-runtimes` would take the GIL and wake the loop for every future. The loop watches a socket for it; one that cannot, such as Windows's default loop, is called from a thread of its own.
- **Messages cross in batches.** A call reads up to 128 messages or 1 MiB ahead, and Python takes all of them at once.
- **Messages stay Python's.** protobuf-py encodes and decodes them on the event loop's thread, as do the validators. Each message is copied once on its way in or out.
- **One runtime for the process,** which starts with the first channel and never stops. A forked process starts its own.
- **Channels that trust the same share a TLS configuration.** rustls resumes a session only with the very verifier that verified it, which is what lets `Channel.session` move between channels and never to one that trusts others.
