# trevrpc-jni

The Rust client behind JNI: the native methods of `zip.trev.trevrpc.Native`, which `trevrpc-kotlin`'s `core` loads. It is not published by itself: `core`'s JAR on Maven Central carries it for each of Android's ABIs, built by [`default.nix`](default.nix).

- `lib.rs` has the native methods, and `java.rs` the calls into Kotlin.
- What it shares with the runtimes of the Python and Swift clients is in [`trevrpc-binding`](../trevrpc-binding): the streaming calls, the method descriptors and how calls end when their channel closes.
- `client.rs` has channels, which connect at their first call and follow the device to another network, and unary calls.
- `network.rs` attaches sockets to Android's networks, for backup paths.
- `stream.rs` has how Kotlin waits for a streaming call. A call wakes Kotlin once when it waits, so messages that arrive while Kotlin is busy cost no call into the JVM.
- `tls.rs` has the platform's certificate verification and the TLS sessions.
- `handles.rs` has the numbers by which Kotlin holds channels and calls, so that one that is gone finds nothing.

Kotlin's tests cover it; see [Development](../../../trevrpc-kotlin/README.md#development).
