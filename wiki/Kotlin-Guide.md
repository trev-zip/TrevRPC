# Kotlin Guide

The Kotlin runtime is a **client-only** library for Android, coroutines and `Flow` on top of the [Rust](Rust-Guide.md) client. Calls go over native QUIC, with QMux over TLS where UDP is blocked, to a Go, Rust, Erlang or Node.js server.

The TrevRPC runtimes share one version, and runtimes of the same version are compatible with each other; see [Releases](Current-Limitations.md#releases).

## Packages

Published to Maven Central under the group `zip.trev.trevrpc`.

| Package                                                                                                                    | Install                                                               | Purpose                                                                                                                                              |
| -------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| [`zip.trev.trevrpc:core`](https://central.sonatype.com/artifact/zip.trev.trevrpc/core)                                     | `implementation("zip.trev.trevrpc:core:<version>")`                   | Client runtime: channels, calls, metadata, status                                                                                                    |
| [`protoc-gen-trevrpc-kotlin`](https://central.sonatype.com/artifact/zip.trev.trevrpc/protoc-gen-trevrpc-kotlin)            | `zip.trev.trevrpc:protoc-gen-trevrpc-kotlin:<version>:jdk21`          | `protoc` plugin: one client class per service                                                                                                        |
| [`zip.trev.trevrpc:protovalidate-javalite`](https://central.sonatype.com/artifact/zip.trev.trevrpc/protovalidate-javalite) | `implementation("zip.trev.trevrpc:protovalidate-javalite:<version>")` | [Request validation](#request-validation) for protobuf-javalite messages, with protovalidate-javalite; a version of its own; needs kotlin-stdlib 2.5 |
| [`zip.trev.trevrpc:protovalidate`](https://central.sonatype.com/artifact/zip.trev.trevrpc/protovalidate)                   | `implementation("zip.trev.trevrpc:protovalidate:<version>")`          | [Request validation](#request-validation) for protobuf-java messages, with protovalidate-java; a version of its own                                  |

The plugin is an executable JAR with its dependencies that runs with `java -jar` on JDK 21+; `protoc` needs a small wrapper script that calls it. The `trevrpc-kotlin` Nix package also provides the plugin: `nix shell git+https://trev.zip/llc/TrevRPC.git#trevrpc-kotlin`. [`trevrpc generate --kotlin`](https://trev.zip/llc/TrevRPC/src/branch/main/cli) needs neither: it downloads the JAR from Maven Central into its cache and runs it with `java -jar`. From a checkout, `./gradlew :protoc-gen-trevrpc-kotlin:installDist` builds it under `protoc-gen-trevrpc-kotlin/build/install/protoc-gen-trevrpc-kotlin/bin/`.

`core` compiles against the API that protobuf-javalite and protobuf-java share and depends on neither, since the two hold the same classes and clash on one classpath. The application adds the runtime its generated messages use: `com.google.protobuf:protobuf-javalite` on Android, or `com.google.protobuf:protobuf-java`, at the version TrevRPC is tested with in [`libs.versions.toml`](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-kotlin/gradle/libs.versions.toml) or newer.

`core`'s JAR carries the Rust client as a native library for each of Android's ABIs, `lib/<abi>/libtrevrpc_jni.so`, which the Android Gradle Plugin packages into the app; an [app bundle](https://developer.android.com/guide/app-bundle) delivers only the device's own. It also carries the R8 rules it needs, and the licenses of what the libraries contain (`META-INF/THIRD-PARTY-LICENSES`). It needs `minSdk` 24 (Android 7.0), and these permissions, which a JAR cannot declare, in the application's manifest:

```xml
<uses-permission android:name="android.permission.INTERNET" />
<!-- For followNetwork. -->
<uses-permission android:name="android.permission.ACCESS_NETWORK_STATE" />
```

`core` is built for Kotlin 2.3 (language and API version, against kotlin-stdlib 2.3.0), so applications can use Kotlin 2.3 or newer. So is `protovalidate`, but `protovalidate-javalite` depends on protovalidate-javalite's runtime, which is built with Kotlin 2.5 and depends on kotlin-stdlib 2.5, so an application that adds it needs a Kotlin compiler that reads Kotlin 2.5 metadata.

The repository also has an `interop-android` app and instrumented test that run the [interop scenarios](Local-Development.md#interop-tests) on an emulator, over QUIC and over QMux (`--transport quic|tcp`). It is not published.

## Generate a Client

Generate Java messages with `protoc` and the client with the plugin:

```shell
protoc \
  --java_out=lite:build/generated \
  --plugin=protoc-gen-trevrpc-kotlin=path/to/protoc-gen-trevrpc-kotlin \
  --trevrpc-kotlin_out=build/generated \
  greeter.proto
```

[`trevrpc generate --kotlin`](https://trev.zip/llc/TrevRPC/src/branch/main/cli) needs no protoc: it runs protoc's Java generator itself, from the libprotoc it links, and downloads the plugin. `--kotlin-opt lite` (`lite = true` in `trevrpc.toml`) generates the messages for protobuf-javalite. Its Java messages are for the protobuf-java of that libprotoc, such as 4.36.2 for protobuf 36.2, and `trevrpc validate` fails when the project depends on an older protobuf-java or protobuf-javalite, which refuses newer code; `--protoc` runs an older protoc's Java generator instead.

The plugin writes `greeter.trevrpc.kt`, under its Kotlin package's directory like the Java messages, with a `GreeterClient(transport, defaultCallOptions)` class that uses the protobuf Java message classes, `suspend` functions, and `Flow`. See [Getting Started](Getting-Started.md#plugin-options) for options.

`lite:` (`opt: lite` on Buf's `java` plugin) generates the messages for protobuf-javalite, the runtime Android apps use: its code is smaller, it is built to be shrunk with R8 (see protobuf's [lite guide](https://github.com/protocolbuffers/protobuf/blob/main/java/lite.md) for its keep rule), and it does not refer to files that the schema imports only for their options, such as `trevrpc/options.proto` or `buf/validate/validate.proto`. Without `lite:`, protoc generates them for protobuf-java, and the same client works with them unchanged: each codec checks fields' wire types against a table the plugin computes from the schema, not against the message's descriptor, which lite messages lack.

### Editions

The plugin reads proto2, proto3 and editions files up to edition 2024, and declares that to `protoc`, `buf` and `trevrpc generate`, which refuse a later edition (the plugin refuses it too, if it is run without them). The client is the same for every syntax; what an edition changes is which Java classes the generated code names and the wire types its codecs accept, and the plugin follows protoc's Java generator in both, with `--java_out` and `--java_out=lite:` alike:

- **Before edition 2024**, the file's `java_multiple_files` option decides whether its top-level messages and enums are classes of the Java package or nest in the file's outer class. The outer class is named after the file, `Greeter` for `greeter.proto`, with `OuterClass` after the name when a message, enum or service of the file, nested at any depth, has it already (and an error asking for `java_outer_classname` if that name is taken too).
- **Edition 2024** removes `java_multiple_files`. Top-level messages and enums are classes of the Java package, unless the type sets `features.(pb.java).nest_in_file_class = YES`, which nests it in the outer class; that needs `import option "google/protobuf/java_features.proto";`, and a file can't set it for all its types. The outer class is named after the file with `Proto` after it (`GreeterProto` for `greeter.proto`), with no fallback: a type of the file that has the name is an error, which `java_outer_classname` solves, as it does before.
- **Delimited fields.** A message field whose `features.message_encoding` is `DELIMITED`, set on the field or on the file, is encoded as a group, as proto2's groups are, and the codec accepts the group's wire type for it and not the length-delimited one. Entries of map fields are length-prefixed whatever the feature says. The other features, such as field presence, packed or expanded repeated fields and open or closed enums, change nothing the codec checks: it accepts both encodings of a repeated scalar field.

### Method descriptors

The generator emits a `Method` per method, here `GREETER_SAY_HELLO_METHOD`, with its path (`/package.Service/Method`), its codecs and its `(trevrpc.method)` options. Calling `Client` directly takes it, which is how an application sends and receives one message at a time:

```kotlin
val client = Client(channel)
val reply = client.unary(GREETER_SAY_HELLO_METHOD, request)
val call = client.openBidirectionalStreaming(GREETER_BIDI_HELLO_METHOD)
```

## Client

```kotlin
val channel = RpcChannel("https://rpc.example.com")
channel.followNetwork(context)
val client = GreeterClient(channel, CallOptions(timeout = 10.seconds))

fun req(name: String) = HelloRequest.newBuilder().setName(name).build()

// Unary
val reply = client.sayHello(req("TrevRPC"))

// Server streaming
client.lotsOfReplies(req("TrevRPC")).collect { println(it.message) }

// Client streaming
val summary = client.lotsOfGreetings(flowOf(req("Alice"), req("Bob")))

// Bidirectional streaming
client.bidiHello(flowOf(req("Alice"), req("Bob"))).collect { println(it.message) }

// Per-call options start from the client's defaults
val quick = client.sayHello(req("TrevRPC")) { copy(timeout = 2.seconds) }

channel.close()
```

### Channels

`RpcChannel(url, options)` takes `https://host[:port]` or `host:port`, with port 443 by default. It connects at the first call, or at `connect()`, and again by itself after a connection fails. A call never moves between connections: one that was running when its connection failed fails too. A call made without a connection waits for one within its own deadline, and fails if that attempt does. An application keeps one channel per server for as long as it needs it. `close()` ends its calls with `CANCELLED` and returns once the server was told.

`RpcChannelOptions` is a data class:

| Field                     | Default                   | Meaning                                                                                                                                                 |
| ------------------------- | ------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `transport`               | `AUTO`                    | `AUTO` for QUIC with the QMux over TLS fallback, or `QUIC` or `QMUX` alone                                                                              |
| `serverName`              | the URL's host            | The name to verify the server's certificate against                                                                                                     |
| `verifier`                | `ServerVerifier.PLATFORM` | Which servers to trust; see [Trust](#trust)                                                                                                             |
| `tcpAddress`              | the URL's                 | The `host:port` of the server's TCP listener, for QMux                                                                                                  |
| `connectTimeout`          | 10 s                      | How long an attempt to connect may take                                                                                                                 |
| `idleTimeout`             | 30 s                      | How long the server may stay silent before the client gives the connection up; keep-alives keep a connection to a server that is there open             |
| `tcpUserTimeout`          | 30 s                      | How long data over QMux may stay unacknowledged                                                                                                         |
| `fallbackDelay`           | 300 ms                    | How long QUIC may take before QMux races it; see [TCP Fallback](TCP-Fallback.md)                                                                        |
| `reprobeInterval`         | 5 min                     | How long reconnects keep using QMux after it won                                                                                                        |
| `congestionControl`       | `CUBIC`                   | `CUBIC` or `BBR3`, the congestion controller of QUIC connections; see [Congestion Control](Congestion-Control.md)                                       |
| `maxFrameSize`            | 4 MiB                     | The largest message sent or received                                                                                                                    |
| `compression`             | no dictionaries, level 1  | See [Compressed messages](#compressed-messages)                                                                                                         |
| `streamCompressionMemory` | 96 MiB                    | The memory that stream and field compression may hold; 0 turns both off                                                                                 |
| `fieldCompression`        | `true`                    | Whether calls may use field compression                                                                                                                 |
| `connectionMetadata`      | empty                     | See [Connection metadata](#connection-metadata)                                                                                                         |
| `earlyData`               | `false`                   | Whether calls of methods with the `early_data` option may go as 0-RTT; see [TLS Resumption and 0-RTT](Connection-Lifecycle.md#tls-resumption-and-0-rtt) |
| `sessions`                | the channel's own         | A `SessionCache` of TLS sessions to share with other channels                                                                                           |
| `multipath`               | `false`                   | Whether QUIC connections may keep a backup path over a second network; see [Changing networks](#changing-networks)                                      |
| `validator`               | none                      | See [Request validation](#request-validation)                                                                                                           |

`channel.transport` is `Transport.QUIC`, `Transport.QMUX`, or null without a connection, and `channel.connectionStats()` a snapshot of the [connection's stats](Connection-Lifecycle.md#connection-stats).

### Changing networks

`channel.followNetwork(context)` moves the channel's QUIC connection, with the calls on it, to the device's default network whenever that changes, such as from Wi-Fi to mobile data. A connection that does not hear from its server on the new network within 2 seconds is replaced. It needs the permission `ACCESS_NETWORK_STATE` and lasts until the channel is closed. An application that watches networks itself calls `channel.networkChanged()` instead. A TCP connection cannot move: the channel replaces it when Android ends it.

Android tells of a new default network only once it has noticed that the old one failed, which takes a while when Wi-Fi stays connected but no longer gets through. With `RpcChannelOptions(multipath = true)`, `followNetwork` also asks Android to keep mobile data up next to Wi-Fi, and the channel keeps a [backup path](Connection-Lifecycle.md#backup-paths) to the server over it. Its connection then moves to mobile data by itself when Wi-Fi stops working, with the calls on it, and back once Wi-Fi works again. This is off by default:

- It keeps the mobile radio in use, which takes battery, and the backup path takes a little data.
- It needs the permission `CHANGE_NETWORK_STATE` too, which is granted at installation, as `ACCESS_NETWORK_STATE` is.
- The server has to support it, as those on the Rust runtime do. With any other, the channel follows the default network alone.
- It does nothing for an application under a VPN that it may not bypass, as Android then refuses it mobile data next to the VPN. The channel works as without it.

On a Galaxy S25 with Android 17, a stream over Wi-Fi that stopped getting through while it stayed connected went on over LTE after 0.3 to 0.6 seconds, where it stalled for as long as Wi-Fi did without the option. When Wi-Fi was turned off, the pause was about 0.3 seconds instead of 0.8 to 1.

An application that watches networks itself names them with `channel.setBackupNetworks(network.networkHandle)`, and leaves out one that is lost.

### Trust

By default a channel trusts the servers that Android does for the application, with the certificates and pins of its [network security configuration](https://developer.android.com/privacy-and-security/security-config). `ServerVerifier.trusting(certificate)` trusts only the servers whose certificate the given ones issued, or are, such as a development server's, `ServerVerifier.of(trustManager)` those that an `X509TrustManager` does, and any other `ServerVerifier` decides itself. The certificate is checked against the server name before a verifier is asked.

### Calls

A generated client has one function per RPC: unary calls `suspend` and return the response, server-streaming calls return a `Flow` of responses, client-streaming calls take a `Flow` of requests, and bidirectional calls take a `Flow` of requests and return a `Flow` of responses. A response `Flow` makes its call when collected and cancels it when collection ends early. The last parameter changes the client's default `CallOptions` for one call: `client.sayHello(request) { copy(timeout = 2.seconds) }`.

To send and receive one message at a time, `Client` has `openServerStreaming`, `openClientStreaming`, and `openBidirectionalStreaming`, which take a [method descriptor](#method-descriptors) and return call objects with `send`, `closeSend`, `receive`, `headers()`, and `close`; those must be closed by the caller. Opening one does not wait for the server, so a call that cannot be made fails when it is read. `receive` returns null only after the server's OK status; a call that ends any other way throws, and every later `receive` throws the same error. Cancelling a `receive`, as `withTimeout` does, leaves the call alone and loses no message. Closing a call that has no final status yet ends it as `CANCELLED`.

Response headers (sent before the first message) and trailing metadata reach the `onResponseHeaders` and `onResponseMetadata` callbacks of `CallOptions`: the headers, empty when the server sent none, as soon as they are known, and the trailing metadata when the call succeeds, before its result is returned or its flow completes. For a call object they run when `receive` or `headers()` gets that far. A failed call carries its metadata on the `TrevRpcException`; a callback that throws fails the call.

```kotlin
var headers = Metadata.EMPTY
var trailers = Metadata.EMPTY
val reply =
    client.sayHello(req("TrevRPC")) {
        copy(onResponseHeaders = { headers = it }, onResponseMetadata = { trailers = it })
    }
println(headers["x-request-id"]?.decodeToString())   // response headers
println(trailers["x-cost"]?.decodeToString())        // trailing metadata
```

A failed call's `TrevRpcException.status` also carries the status's [details](Protocol-and-Wire-Format.md#status-message), still encoded as `StatusDetail` values: `status.findDetails("buf.validate.Violations", Violations.parser())` decodes those of one message type, named by its full protobuf name, such as the `buf.validate.Violations` of a request that broke its validation rules. `status.retryDelay` (also on the exception) is a `kotlin.time.Duration?`: how long the server told the client to wait before it retries, from the status's standard `google.rpc.RetryInfo` detail, such as that of a call a server's [rate limit](Operations-Limits-and-Security.md#rate-limiting) rejected with `RESOURCE_EXHAUSTED`, or `null` without one.

### Ending a call early

A server may end a call before it has read the whole request. A `send` that is waiting for the server then stops waiting, and it and later sends fail, even if nobody is calling `receive`:

| What ended the call                                     | `send` throws                                                                  |
| ------------------------------------------------------- | ------------------------------------------------------------------------------ |
| Non-OK `STATUS`, or a failure such as a lost connection | `TrevRpcException` with that status, the same as `receive`                     |
| OK `STATUS` before the upload finished                  | `TrevRpcException` with `Code.CANCELLED`; `receive` still returns the response |
| `closeSend()` or `close()` was called                   | `Code.CANCELLED`                                                               |

A request that is too large (`RESOURCE_EXHAUSTED`) or that the validator rejects is not sent, and the call goes on. `closeSend` does nothing once the call has ended, and `receive` reports the outcome. To stop at the first sign that the server is done, use `sendAll(flow)`: it sends every request, half-closes, and returns normally when the server ends the call early. The generated functions, which take a `Flow` of requests, use it.

The client reads every call ahead of the application, up to 128 messages or 1 MiB. When those are full it stops reading, and the stream's flow control holds the server back.

### Call options

`CallOptions` is a data class passed to the client constructor as the defaults; each call can change them with its `options` lambda.

| Field                       | Default | Meaning                                                                                                            |
| --------------------------- | ------- | ------------------------------------------------------------------------------------------------------------------ |
| `timeout`                   | none    | Call deadline, also sent to the server; it includes the time to connect                                            |
| `maxResponseBodySize`       | 4 MiB   | Maximum size of one response message                                                                               |
| `maxResponseMessages`       | `null`  | Maximum messages on a response stream (`null` for none)                                                            |
| `maxResponseStreamBodySize` | `null`  | Maximum cumulative stream body (`null` for none)                                                                   |
| `streamIdleTimeout`         | `null`  | Maximum idle time between messages (`null` for none)                                                               |
| `metadata`                  | empty   | Request `Metadata`, for example `Metadata.of("authorization" to "Bearer token".encodeToByteArray())`               |
| `onResponseHeaders`         | `null`  | Called with the response headers                                                                                   |
| `onResponseMetadata`        | `null`  | Called with the trailing metadata of a successful call                                                             |
| `priority`                  | `null`  | The call's [priority](#call-priority), over its method's schema default                                            |
| `priorityUpdates`           | `false` | Whether `setPriority` of a call object also tells the server                                                       |
| `messageTiming`             | `false` | Records when each response message of a call object arrives; see [Message arrival timing](#message-arrival-timing) |

Failed calls throw `TrevRpcException` carrying a `Status` with a `Code`. Calls are never retried.

#### Call priority

A call's [priority](Protocol-and-Wire-Format.md#priority), a `Priority(urgency, incremental)`, ranks it against the other calls on its connection, with the meaning of RFC 9218's urgency (0, most urgent, to 7; larger values count as 7) and incremental flag (`false` by default, as in RFC 9218). At one urgency, calls that are not incremental go one at a time ahead of the incremental ones, which share what is left in turns. A call without one ranks as urgency 3, incremental. A method's `trevrpc.method` default applies unless the client's defaults or the call's `options` lambda set one:

```kotlin
val reply = client.sayHello(request) { copy(priority = Priority(urgency = 0, incremental = true)) }
```

The client schedules its request stream by it, and sends it to the server, which schedules the response stream by it. `setPriority` of a call object changes it while the call runs, and with `priorityUpdates` the server is told too. A negative urgency makes `Priority` throw `IllegalArgumentException`.

### Droppable and unreliable messages

On methods whose schema sets `request_delivery` or `response_delivery` to `DELIVERY_DROPPABLE` or `DELIVERY_UNRELIABLE` (see [Delivery](Protocol-and-Wire-Format.md#delivery)), messages travel on streams of their own or as datagrams over QUIC, so they may arrive in any order and some may not arrive. Over QMux they stay on the call's stream. `send` of a call object takes `MessageOptions(group, layer, urgency)`, and `supersedeRequests` abandons the messages that were not fully sent yet, all of them or those that a filter selects:

```kotlin
val call = Client(channel).openBidirectionalStreaming(VIDEO_PUBLISH_METHOD)
call.supersedeRequests(SupersedeFilter.beforeGroup(group))
call.send(keyframe, MessageOptions(group = group, urgency = 1))
```

### Message arrival timing

A call object with `messageTiming = true` in its `CallOptions` records how its response messages arrive. `receiveTimed()` returns a `TimedMessage(message, timing)`, or null at the end like `receive()`. The `MessageTiming` has `firstByteAt` and `lastByteAt` (`System.nanoTime()` nanoseconds), `wireSize` and `laterBytes`, and is null on a call without the option. Flows, and the generated clients that return them, get no timing; unary and client-streaming calls ignore the option. See [Message Arrival Timing](Connection-Lifecycle.md#message-arrival-timing) for what the fields mean.

### Connection metadata

Metadata that every call carries, such as a bearer token, can be set once on the channel as [connection metadata](Protocol-and-Wire-Format.md#connection-metadata) with `RpcChannelOptions(connectionMetadata = ...)`, and replaced with `channel.setConnectionMetadata(...)` (empty metadata removes it). Each connection carries it until the server has stored it, and later calls refer to it. A call's own `metadata` wins for a key both have. Calls opened after `setConnectionMetadata` use the new set, and calls in flight keep theirs.

```kotlin
val channel = RpcChannel(url, RpcChannelOptions(connectionMetadata = Metadata.bearer(token)))
channel.setConnectionMetadata(Metadata.bearer(refreshed))
```

`Metadata.bearer(token)` builds the `authorization` metadata of a bearer token, matching what the servers' `BearerToken` and `bearer_token` parse; it works in `CallOptions(metadata = ...)` too. It throws `TrevRpcException` with `Code.INVALID_ARGUMENT` for a token that is not an RFC 6750 `b64token` (ASCII letters, digits and `-._~+/`, then any number of `=`), such as an empty one or one with whitespace, so that a client bug is not mistaken for an expired session, which a server reports as `UNAUTHENTICATED`.

### Compressed messages

`RpcChannelOptions(compression = Compression(...))` gives the channel zstd dictionaries trained on its messages; see [Compression](Compression.md#kotlin). Generated codecs pick each message's dictionary by its protobuf type. [Compression without a dictionary](Compression.md#compression-without-a-dictionary), [stream compression](Compression.md#stream-compression) and [field compression](Compression.md#field-compression) need no settings: they apply on methods marked `COMPRESSION_MESSAGE` or `COMPRESSION_STREAM`, leaving out message types with a field marked `debug_redact`.

### Request validation

`RpcChannelOptions(validator = ...)` checks every request message of the channel's calls before it is sent. Two modules implement it with [protovalidate](https://github.com/bufbuild/protovalidate), one for each protobuf runtime, since protobuf-javalite and protobuf-java clash on one classpath. They have the same API, `ProtovalidateValidator` and `violations()` in `zip.trev.trevrpc.protovalidate`, and versions of their own, and `core` itself depends on neither, nor on CEL:

- `zip.trev.trevrpc:protovalidate-javalite`, for the protobuf-javalite messages Android apps generate, with [protovalidate-javalite](https://trev.zip/llc/protovalidate-javalite). Lite messages carry no descriptors, so their rules are compiled when the messages are generated, by `protoc-gen-protovalidate-javalite`, which writes a class for each `.proto` file, such as `UsersValidationRules` for `users.proto`.
- `zip.trev.trevrpc:protovalidate`, for protobuf-java messages, with [protovalidate-java](https://github.com/bufbuild/protovalidate-java), which reads the rules from the messages' descriptors.

On protobuf-javalite, generate the rules beside the messages and the client, with `protoc-gen-protovalidate-javalite` from the protovalidate-javalite release the module depends on ([`libs.versions.toml`](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-kotlin/gradle/libs.versions.toml)), since its runtime only reads rules compiled by its own release. With protobuf-gradle-plugin:

```kotlin
implementation("zip.trev.trevrpc:protovalidate-javalite:<version>")

protobuf {
    plugins {
        create("protovalidate") {
            artifact = "zip.trev.llc:protovalidate-javalite-protoc-plugin:<protovalidate-javalite version>:jdk17@jar"
        }
    }
    generateProtoTasks {
        all().configureEach {
            builtins.named("java") { option("lite") }
            plugins { create("protovalidate") }
        }
    }
}
```

```kotlin
import zip.trev.llc.protovalidatejavalite.Validator
import zip.trev.trevrpc.protovalidate.ProtovalidateValidator
import zip.trev.trevrpc.protovalidate.violations

val validator = ProtovalidateValidator(Validator.fromEncoded(listOf(UsersValidationRules.encoded())))
val channel = RpcChannel("https://rpc.example.com", RpcChannelOptions(validator = validator))
val users = UsersClient(channel)
try {
    users.create(CreateUserRequest.newBuilder().setName("").build())
} catch (error: TrevRpcException) {
    for (violation in error.violations()) showError(violation.field, violation.message)
}
```

[`trevrpc generate`](https://trev.zip/llc/TrevRPC/src/branch/main/cli#options) runs `protoc-gen-protovalidate-javalite` itself with `validate = true` beside `lite = true` in `[kotlin]` (`--kotlin-opt lite,validate`), on the files of every Java message, and `allow_compilation_errors = true` passes it that option. It downloads the plugin's JAR at the release of `zip.trev.llc:protovalidate-javalite-runtime` that the project's Gradle lockfile, version catalog or build script names (a lockfile names it even when the project depends only on `zip.trev.trevrpc:protovalidate-javalite`), and generates neither the messages nor the rules of `buf/validate/validate.proto`.

On protobuf-java, `implementation("zip.trev.trevrpc:protovalidate:<version>")` and `ProtovalidateValidator()` need nothing generated beyond the messages. Either way, put `buf/validate/validate.proto` on the include path without generating it: both protovalidate runtimes ship its Java classes.

- A request that breaks its [`buf.validate`](https://buf.build/bufbuild/protovalidate) rules is not sent. It fails with `INVALID_ARGUMENT` and a `buf.validate.Violations` detail, as a server with [Go](Go-Guide.md#request-validation) or [Rust](Rust-Guide.md#request-validation) request validation reports it, so one handler serves both. The message names the first violation and counts the rest, and the detail lists at most `MAX_DETAIL_VIOLATIONS` (100). A rule that can't be evaluated for a message, such as a division by a field that is 0, fails it with `INTERNAL`.
- The request of a unary or server-streaming call fails the call before anything is sent. A message passed to `send()` of a client-streaming or bidirectional call throws without being sent, and the call goes on. `sendAll()` throws it and leaves the request side open, without sending the rest, so the generated methods for those calls, which send the whole flow for you, fail with it.
- The channel asks the validator once for each request class. Types without rules, directly or in a message they hold, are not checked and cost nothing, and neither are codecs that don't send protobuf messages. A type whose rules can't be used fails every call sending it with `INTERNAL`: on protobuf-java, rules that don't compile, which protovalidate-java type-checks, so a rule that names a field the message lacks is caught; on protobuf-javalite, a type whose rules weren't compiled, because its file was left out of `protoc-gen-protovalidate-javalite` or of the `Validator`, so no request goes out unchecked by mistake (protobuf's well-known types have no rules and are never checked). `protoc-gen-protovalidate-javalite` fails on rules that don't compile, unless given `allow_compilation_errors`.
- protovalidate-javalite reads messages from their encoding, so a request with rules is encoded once more to be checked. Its runtime depends on kotlin-stdlib 2.5, unlike TrevRPC's other Kotlin modules, which need only 2.3, so the application's Kotlin compiler must read Kotlin 2.5 metadata. On Android, it supports API 24 and later, and below API 26 needs [core library desugaring](https://developer.android.com/studio/write/java8-support#library-desugaring) for `java.time`. Its JAR carries the R8 rules it needs.
- On protobuf-java, `ProtovalidateValidator` compiles a type's rules by checking its empty message. When they can't be evaluated for it, as for a division by a field that is 0 by default, it logs a warning, once per type, on the `zip.trev.trevrpc.protovalidate` `java.util.logging` logger, where it is expected.
- Validation runs in the coroutine that sends the request, before encoding.
- To stop at a message's first violation, build protovalidate-javalite's `Validator` with `failFast = true`, or pass `ProtovalidateValidator` a protovalidate-java `Validator` built with a `Config` that sets `setFailFast(true)`, which can also enforce predefined rules (`setExtensionRegistry`).
- Any `RequestValidator` can be the validator. Its `validateFunc(messageClass)` returns the function that checks messages of that class, or `null` to skip them; that function throws to reject one. A `TrevRpcException` fails the request as it is, and any other exception fails it with `INVALID_ARGUMENT`. A transport of your own exposes one through `RpcTransport.messageValidator`.
- To check one message as a channel would, for a test, call `MessageValidator(validator).validate(message)`, which throws the `TrevRpcException` the call would fail with; on protobuf-java, `zip.trev.trevrpc.protovalidate.validate(message)` does the same with the default validator.
- `error.violations()` and `status.violations()` list the violations of a status's `buf.validate.Violations` details, whichever side rejected the request.
- Checking on the client saves a round trip, but servers should still check requests: other clients can skip it. The Go, Rust, [JavaScript](JavaScript-Guide.md#request-validation) and [Python](Python-Guide.md#request-validation) clients can check requests too.

## Testing

A generated client takes any `RpcTransport`, which `RpcChannel` is, so a test can answer its calls without a server. The interface carries encoded messages: `unary` returns an `UnaryResponse`, and `open` an `RpcStream`.

`core`'s JAR has libraries for Android only. On a JVM, such as for a local unit test that makes real calls, build one with `cargo build --release -p trevrpc-jni` in `trevrpc-rust/` and name it with the system property `zip.trev.trevrpc.library`.

## Development

See [Development](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-kotlin/README.md#development) in `trevrpc-kotlin/README.md` and [Local Development](Local-Development.md).
