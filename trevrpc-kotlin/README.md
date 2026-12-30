# trevrpc-kotlin

The Kotlin client for [TrevRPC](https://trev.zip/llc/TrevRPC), an RPC framework like gRPC built on QUIC instead of HTTP/2. It is client-only and targets Android: coroutines and `Flow` on top of the [Rust client](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-rust), which `core` carries as a native library. Calls go over native QUIC, with QMux over TLS where UDP is blocked. Servers are written in Go, Rust, Erlang, or Node.js.

> **Compatibility:** the TrevRPC runtimes and code generators share one version, and runtimes of the same version are
> compatible with each other: `trevrpc-rust` 1.14.1 works with `trevrpc-go` 1.14.1, `trevrpc-js` 1.14.1,
> `trevrpc-kotlin` 1.14.1, `trevrpc-erlang` 1.14.1, `trevrpc-py` 1.14.1, and `trevrpc-swift` 1.14.1. Compatibility
> across different versions isn't guaranteed yet; that's a milestone for 2.0. The QMux packages and the integrations
> have versions of their own.

## Packages

Published to Maven Central under the group `zip.trev.trevrpc`.

| Package                                                                                                                    | Install                                                               | Purpose                                                                                                       |
| -------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------- |
| [`zip.trev.trevrpc:core`](https://central.sonatype.com/artifact/zip.trev.trevrpc/core)                                     | `implementation("zip.trev.trevrpc:core:<version>")`                   | Client runtime: channels, calls, metadata, status                                                             |
| [`protoc-gen-trevrpc-kotlin`](https://central.sonatype.com/artifact/zip.trev.trevrpc/protoc-gen-trevrpc-kotlin)            | `zip.trev.trevrpc:protoc-gen-trevrpc-kotlin:<version>:jdk21`          | `protoc` plugin: one client class per service                                                                 |
| [`zip.trev.trevrpc:protovalidate`](https://central.sonatype.com/artifact/zip.trev.trevrpc/protovalidate)                   | `implementation("zip.trev.trevrpc:protovalidate:<version>")`          | [protovalidate](https://github.com/bufbuild/protovalidate) request validation, for protobuf-java messages     |
| [`zip.trev.trevrpc:protovalidate-javalite`](https://central.sonatype.com/artifact/zip.trev.trevrpc/protovalidate-javalite) | `implementation("zip.trev.trevrpc:protovalidate-javalite:<version>")` | [protovalidate](https://github.com/bufbuild/protovalidate) request validation, for protobuf-javalite messages |

The plugin is an executable JAR with its dependencies that runs with `java -jar` on JDK 21+; `protoc` needs a small wrapper script that calls it. The `trevrpc-kotlin` Nix package also provides the plugin: `nix shell git+https://trev.zip/llc/TrevRPC.git#trevrpc-kotlin`. [`trevrpc generate --kotlin`](https://trev.zip/llc/TrevRPC/src/branch/main/cli) needs neither, nor protoc: it downloads the JAR from Maven Central into its cache and runs it with `java -jar`, and runs protoc's Java generator itself. From a checkout, `./gradlew :protoc-gen-trevrpc-kotlin:installDist` builds it under `protoc-gen-trevrpc-kotlin/build/install/protoc-gen-trevrpc-kotlin/bin/`. With `--version`, the plugin prints the version of its JAR, as `protoc-gen-trevrpc-kotlin <version>`.

`core` compiles against the API that protobuf-javalite and protobuf-java share and depends on neither, since the two hold the same classes and clash on one classpath. The application adds the runtime its generated messages use: `com.google.protobuf:protobuf-javalite` on Android, or `com.google.protobuf:protobuf-java`, at the version TrevRPC is tested with in [`libs.versions.toml`](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-kotlin/gradle/libs.versions.toml) or newer.

`protovalidate` and `protovalidate-javalite` have versions of their own. `protovalidate` needs protobuf-java, since protovalidate-java reads messages through their descriptors, which protobuf-javalite messages lack; Android apps, which usually generate protobuf-javalite messages, use `protovalidate-javalite`, with rules compiled when the messages are generated. The two have the same API, built for each runtime; see [`protovalidate`](protovalidate) and [`protovalidate-javalite`](protovalidate-javalite).

`core`'s JAR has the Rust client for each of Android's ABIs (`lib/<abi>/libtrevrpc_jni.so`), the R8 rules it needs, and the licenses of what it contains. It needs `minSdk` 24, and the application declares the permissions `INTERNET` and, for `followNetwork`, `ACCESS_NETWORK_STATE`, and `CHANGE_NETWORK_STATE` too with `RpcChannelOptions.multipath`.

## Example

Generate Java messages for protobuf-javalite with `protoc` (drop `lite:` for protobuf-java) and the client with `protoc-gen-trevrpc-kotlin`:

```sh
protoc \
  --java_out=lite:build/generated \
  --plugin=protoc-gen-trevrpc-kotlin=path/to/protoc-gen-trevrpc-kotlin \
  --trevrpc-kotlin_out=build/generated \
  greeter.proto
```

The plugin reads proto2, proto3 and editions files up to edition 2024, and names the Java classes of each as protoc's Java generator does; see [Editions](https://trev.zip/llc/TrevRPC/wiki/Kotlin-Guide#editions).

Open a channel and call the generated client:

```kotlin
val channel = RpcChannel("https://rpc.example.com")
// Moves the connection when the device changes networks.
channel.followNetwork(context)
val client = GreeterClient(channel, CallOptions(timeout = 10.seconds))

val reply = client.sayHello(HelloRequest.newBuilder().setName("TrevRPC").build())

channel.close()
```

## Documentation

The [Kotlin guide](https://trev.zip/llc/TrevRPC/wiki/Kotlin-Guide) covers generating a client, channels, trust, changing networks, calls and streams, headers and metadata, ending a call early, call options, droppable and unreliable messages, and compression. The rest of the [wiki](https://trev.zip/llc/TrevRPC/wiki) covers the transports, the protocol, compression, and operations.

## Development

```shell
cd trevrpc-kotlin
./gradlew check                    # core and generator tests
./gradlew verifyStagedMavenRepository   # stage and verify the published artifacts
ktlint "**/src/**/*.kt" "**/*.gradle.kts"  # lint and format check
python3 -I -m unittest discover -s interop-android
```

`core`'s tests call a server of `trevrpc-rust` through the native library, and are skipped unless `TREVRPC_JNI_LIBRARY` and `TREVRPC_TEST_SERVER` name both. From the repository's root:

```shell
(cd trevrpc-rust && cargo build --release -p trevrpc-jni && cargo build --release -p trevrpc-pyo3 --features test-server)
export TREVRPC_JNI_LIBRARY=$PWD/trevrpc-rust/target/release/libtrevrpc_jni.so
export TREVRPC_TEST_SERVER=$PWD/trevrpc-rust/target/release/test_server
(cd trevrpc-kotlin && ./gradlew :core:test)
```

The native methods are in [`trevrpc-rust/crates/trevrpc-jni`](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-rust/crates/trevrpc-jni). The Nix package builds the libraries for Android from it, with the NDK. To build an app from the checkout, put them where `core`'s JAR takes them from:

```shell
cp -R --no-preserve=mode "$(nix build --no-link --print-out-paths .#trevrpc-kotlin-native.android)" trevrpc-kotlin/core/native
```

### Interop tests

`interop-android` is an Android app and instrumented test that generates its client from the shared [`interop/proto/interop.proto`](https://trev.zip/llc/TrevRPC/src/branch/main/interop/proto/interop.proto) and runs every scenario in [`interop/README.md`](https://trev.zip/llc/TrevRPC/src/branch/main/interop/README.md) from an emulator against a Go, Rust, Erlang, Node.js or Nim server on the host. It is not published. It needs KVM, so it is built only with `-PtrevrpcAndroidInterop=true` and exposed as `trevrpc-kotlin.interopAndroid` in the flake. The flake check builds only its APKs (`trevrpc-kotlin.interopAndroidApks`); the runner adds the emulator SDK and its system image:

```shell
nix shell .#trevrpc-kotlin.interopAndroid .#trevrpc-go-interop --command \
  trevrpc-interop-android \
  --server-command trevrpc-interop-go \
  --output out/interop --work-dir /var/tmp/interop
```

`--transport quic` (the default) runs the scenarios over native QUIC, and `--transport tcp` over QMux over TLS, as on a network that blocks UDP. The `android` workflow runs both for each server.

The scenarios run on the debug build. The app's `release` build is minified, and `:interop-android:verifyShrinking` checks in R8's output that `core`'s rules kept what the native library looks up by name.

The runner generates a certificate for `10.0.2.2` (the emulator's alias for the host), trusts it in the emulator's system store, turns the emulator's Wi-Fi off and waits until mobile data is its default network and reaches the host, so no network change interrupts the scenarios, and runs the server command with `server --cert <pem> --key <pem> --host 0.0.0.0 --dictionary <file>`. It prints `ok <name>` or `fail <name>: <reason>` per scenario and exits 0 only if every scenario passed and the server exited 0 once its stdin closed.

Several runs can share a host. Each run starts its own adb server on a free port, which does not scan for emulators and so knows only the emulator that registers with it, and the emulator picks a free console port itself.

The scenarios' class is `EchoScenarioTest`, which the runner names. `NetworkSwitchTest`, which is run by hand, reports what losing Wi-Fi and getting it back does to a stream. The test APK also holds `BenchTest`, the load benchmark's Android client: `trevrpc-kotlin.benchAndroid` wraps `interop-android/bench.py` as `trevrpc-bench-android`, the [bench client contract](https://trev.zip/llc/TrevRPC/src/branch/main/bench/README.md#client) on a phone or emulator that adb reaches, which `bench/run.py --remote` runs to check the access network profiles on real networks (see [Real networks](https://trev.zip/llc/TrevRPC/src/branch/main/bench/README.md#real-networks)). It installs the APKs unless the device has them, runs one cell with `am instrument -e class zip.trev.trevrpc.interop.BenchTest`, and prints the result line `BenchTest` reports as its `trevrpc-bench` status. It runs the `repeat` payload and, in `unary`, `server-stream`, `client-stream` and `bidi`, the `structured` one (log records as typed fields, which the Go server echoes), and reports `payload_bytes` for either; the `records` payload and compression stay out. `trevrpc-kotlin.benchAndroidEmulator` is the same client with the emulator SDK, whose `emulator` subcommand boots an emulator inside the network namespace of `bench/run.py --android-emulator`, reusing the interop runner's `Emulator`, so the client runs over the emulated link (see [Android emulator](https://trev.zip/llc/TrevRPC/src/branch/main/bench/README.md#android-emulator)). The measuring, in `src/main/kotlin/zip/trev/trevrpc/interop/bench`, is plain Kotlin, which the host tests in `src/test` cover with virtual time; the Nix package runs them with `:interop-android:testDebugUnitTest`.

See [Local Development](https://trev.zip/llc/TrevRPC/wiki/Local-Development) for the repository-wide checks.
