# trevrpc-nim

A TrevRPC client and server for Nim, on [chronos](https://github.com/status-im/nim-chronos) and [`trevrpc-rust`](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-rust), through the C ABI of [`trevrpc-ffi`](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-rust/crates/trevrpc-ffi). It is early: any release may change its API. Protos are imported as they are, without generating files first, or [generated](#generated-files), with [`protobuf-nim`](https://trev.zip/llc/protobuf-nim) for their messages.

## Installing

```sh
nimble add https://trev.zip/llc/trevrpc-nim
```

`protoc` has to be there too, with the protos that come with it, which Alpine has in `protobuf-dev` and Debian in `libprotobuf-dev`.

The first time that a program with it is compiled, a release downloads its native library, a static one of 6 MB, checks its SHA-256, and keeps it in the user's cache directory, such as `~/.cache/trevrpc-nim`. Programs need no other file where they run. The library is there for:

| `-d:trevrpcTarget=`                       | Systems                                                           |
| ----------------------------------------- | ----------------------------------------------------------------- |
| `x86_64-linux-gnu`, `aarch64-linux-gnu`   | Linux with glibc 2.34 or later, such as Ubuntu 22.04 or Debian 12 |
| `x86_64-linux-musl`, `aarch64-linux-musl` | Linux with musl, such as Alpine, and static programs              |
| `aarch64-macos`                           | macOS on Apple silicon                                            |
| `x86_64-windows`                          | Windows, with the GCC (MinGW) that Nim uses there                 |

It is the one for the system that Nim compiles for, also when cross-compiling, for which musl is `-d:musl`. The define picks another one. The download takes `curl` or `wget`, or PowerShell on Windows. Where compiling has no network, unpack the archive that `src/trevrpc/archives.nim` names for the system, and name its directory, relative to the program's main file, with `-d:trevrpcFfi=`.

## Services

```proto
syntax = "proto3";

package greet.v1;

service Greeter {
  rpc Greet(GreetRequest) returns (GreetReply);
  rpc Chat(stream GreetRequest) returns (stream GreetReply);
}

message GreetRequest {
  string name = 1;
}

message GreetReply {
  string text = 1;
}
```

`importProto "greet.proto"` runs `protoc`, which must be on `PATH` or be named with `-d:protoc=`, while Nim compiles. It gives the messages and, for each service, its methods, such as `GreeterGreet`, and a client, `GreeterClient`. Where a message, an enum or a type of this library has that name, they are called `GreeterGreetMethod` and `GreeterClientService`. To name a type that a method has from another proto, import that proto too.

Messages are objects as [`protobuf-nim`](https://trev.zip/llc/protobuf-nim#messages) makes them. A `map` field is a `ProtoMap`, which is used as Nim's `Table` is, and made with `{"a": 1}.toProtoMap`. Its hash has a secret, so that no client can choose keys that make it slow.

The options of methods, [`trevrpc/options.proto`](src/trevrpc/protos/trevrpc/options.proto), are followed: compression, priority, delivery and early data. That file comes with the package, for every proto to import. As in every language, the `compression` option leaves out messages with a field marked `debug_redact`, but the dictionaries of a channel or server still apply to them. Options that a method cannot have are an error, here of the compiler.

### Generated files

The same modules can be files, to read, check in or review, or to compile without `protoc`. [`trevrpc generate`](https://trev.zip/llc/TrevRPC/src/branch/main/cli) writes them, which needs no `protoc` either:

```sh
trevrpc generate --nim src/gen proto
```

It runs two plugins of protoc: `protoc-gen-nim`, of `protobuf-nim`, writes the messages of `greet.proto` as `greet_pb.nim`, and `protoc-gen-trevrpc-nim` its services as `greet_trevrpc.nim`. Import both where `importProto` was:

```nim
import chronos, trevrpc
import ./gen/[greet_pb, greet_trevrpc]
```

Nimble builds each plugin with its package, so a project that depends on this one has them, and links to them in `~/.nimble/bin`. protoc runs them from there too, if that is on `PATH`. It needs to be given the files that the protos import as well, such as `trevrpc/options.proto`:

```sh
protoc --nim_out=src/gen --trevrpc-nim_out=src/gen -Iproto -Ipath/to/TrevRPC/proto greet.proto trevrpc/options.proto
```

The modules are for the versions of the two packages that the plugins are from: generate them again after an update. A program has either these or `importProto` for a proto, whose types aren't the same.

## Client

```nim
import chronos, trevrpc

importProto "greet.proto"

proc main() {.async.} =
  let client = newClient()
  let greeter = GreeterClient(channel: await client.connect("https://example.com"))

  let response = await greeter.greet(GreetRequest(name: "Nim"))
  echo response.message.text

  let chat = greeter.chat()
  doAssert await chat.send(GreetRequest(name: "you"))
  chat.finish()
  while (let reply = await chat.receive(); reply.isSome):
    echo reply.get.text

  await client.close()

waitFor main()
```

For a server that asks its clients for a certificate, give the channel one, with its key, in PEM: `ChannelOptions(certificate: readFile("client.pem"), privateKey: readFile("client-key.pem"))`. The same options have `rootCertificates`, for a server whose certificate is from an authority of your own.

The calls take `CallOptions` too, for metadata and a timeout. The response of a client-streaming method is what `receive` returns after `finish`.

A channel that lost its connection connects again by itself. `waitUntilConnected` waits for that. `nextState` waits until the state is another than the last one that the program saw, so that no change is missed between two waits. Both fail as `Cancelled` once the channel is closed:

```nim
proc watch(channel: RpcChannel) {.async: (raises: [CancelledError]).} =
  var state = channel.state
  try:
    while true:
      echo if state.connected: "online" else: "offline"
      state = await channel.nextState(state)
  except RpcError:
    echo "closed"
```

## Server

```nim
import chronos, trevrpc

importProto "greet.proto"

proc main() {.async.} =
  let server = newServer(
    ServerOptions(
      port: 443,
      certificate: readFile("cert.pem"),
      privateKey: readFile("key.pem"),
    )
  )
  server.handle(GreeterGreet) do(
    call: ServerCall, request: GreetRequest
  ) -> Future[GreetReply] {.async.}:
    if request.name.len == 0:
      raise newRpcError(InvalidArgument, "who are you?")
    return GreetReply(text: "Hello, " & request.name)
  server.handle(GreeterChat) do(call: MessageStream[GreetRequest, GreetReply]) {.async.}:
    while (let request = await call.receive(); request.isSome):
      discard await call.send(GreetReply(text: "Hello, " & request.get.name))

  await server.start()
  await server.join()

waitFor main()
```

A handler is an async proc. It returns the response of a unary or client-streaming method, and nothing for the others, which `send` theirs. An `RpcError` that it raises is how the call fails. Anything else that it raises fails the call as `INTERNAL`, and goes to `onError`, or to the standard error output without one. The `call` that `onError` gets is a `ServerCall`, or an `HttpRequest` (see [HTTP requests](#http-requests)). `newDevelopmentCertificate` makes a certificate for local development.

The `raw` of a streaming handler's call is its `ServerCall`, with the metadata and the rest.

`stop` cancels the calls that run and tells the clients. To do so when the process is told to end, as by systemd or a container runtime, wait for that too:

```nim
let told = waitSignal(SIGTERM) # Of std/posix.
await server.start()
let ended = server.join()
discard await race(told, ended)
await server.stop()
await ended # Raises why, if the server ended by itself.
```

`waitSignal` keeps the signal from the thread that calls it, and from those that this thread starts afterwards. So call it before the program starts threads of its own, which would take the signal otherwise, and end the process. The library's threads never do, nor do those of a server's handlers.

### Threads

The handlers of a server run on the event loop of the thread that starts it, so one that computes for long holds up all others. `newServer` also takes a number of threads and a proc that sets up the handlers, which `start` calls on each of them:

```nim
proc setUp(handlers: Handlers) {.raises: [CatchableError].} =
  let database = waitFor connectDatabase() # One for each thread.
  handlers.addInterceptor newRateLimit(
    RateLimitOptions(default: some(RatePolicy(requests: 100, window: 1.seconds)))
  )
  handlers.handle(GreeterGreet) do(
    call: ServerCall, request: GreetRequest
  ) -> Future[GreetReply] {.async.}:
    return GreetReply(text: await database.greeting(request.name))

let server = newServer(options, threads = 4, setUp = setUp)
await server.start()
```

- `Handlers` has what a server has for its calls: `handle`, `addAuthorizer`, `addInterceptor`, `handleHttp`, `onError` and `onAuthorizerError`. A `Server` is one too, so the same proc can set up one without threads: `setUp(server)`, but not in an async proc if it has a `waitFor`.
- **Threads share no garbage-collected memory.** What `setUp` makes, such as a counter or a connection to a database, belongs to its thread, and the handlers there can use it without locks. The compiler refuses a `setUp` that captures variables, or that uses a global one with such memory. Global variables without it, such as an `Atomic`, a `Lock` or a method, are for all threads.
- To tell `setUp` something, give `newServer` an argument, of which each thread gets a copy: `newServer(options, 4, settings, setUp)`, for a `setUp(handlers: Handlers, settings: Settings)`. It can have strings, seqs and tables in it. One with a `ref` or a closure doesn't compile.
- **A call stays on its thread,** with its authorizers, its interceptors and its handler. It goes to the thread that has the least to do: the least events that wait to be handled, and then the least calls that run. So calls go past a thread whose handler computes. One can still end up behind that handler, if the other threads have more calls open, and all do while every thread computes.
- **`start` raises what `setUp` does,** once the threads ended: the status of an `RpcError`, or `Internal` with the message of anything else. Every thread has to set up the same methods, in the same order, and as many authorizers and interceptors, or it fails as `FailedPrecondition`.
- **The thread that starts the server keeps the rest:** `stop`, `join`, `setCertificate`, `setAcmeChallenge`, `removeAcmeChallenge`, `onCallStarted` and `onCallFinished`. Its event loop has to run for those, but not for the calls. `stop` waits for the handlers of every thread, and ends the threads. A later `start` makes new ones, and sets them up again. `setUp` has nothing to close things with: what it opened on a thread stays open when that ends, unless the program closes it.
- `handlers.stopSoon()` stops the server from a handler, without waiting for it as `stop` does. `join` then returns, and the program calls `stop`. In a set-up proc, it has `start` raise `Cancelled`.

Without threads is the default, as those only pay off for handlers that compute, or for busy streams. With 64 calls at a time of 64 bytes each, on a machine with 7 cores for client and server:

| Handler                          | 1 thread                   | 2 threads   | 4 threads  |
| -------------------------------- | -------------------------- | ----------- | ---------- |
| Unary, which computes for 100 µs | 9,600 calls/s              | 2.0 times   | 3.9 times  |
| Unary, which returns its request | 102,000-111,000 calls/s    | 4-6% less   | 10% less   |
| Streams requests or responses    | 1.7-2.1 million messages/s | 12-41% more | 7-53% more |

One thread of its own is as fast as that of the server, and leaves the latter to the rest of the program.

On Windows, `SIGTERM` is chronos' own, and comes when the program's console closes. `waitSignal` fails at once in a program without one, such as a service.

### Certificates

`certificate` and `privateKey` of the `ServerOptions` are the certificate, with those that signed it, and its key, in PEM. `server.setCertificate(certificate, privateKey)` replaces them for the clients that connect from now on, such as when they are renewed. The connections that are open go on. If the certificate is invalid, it raises `InvalidArgument`, and the server keeps the one it has. While the server isn't running, only the next `start` finds that out.

A server for several names can have a certificate for each, by the name that clients ask for in the TLS handshake (SNI):

```nim
let server = newServer(
  ServerOptions(
    port: 443,
    certificate: readFile("example.com.pem"),
    privateKey: readFile("example.com-key.pem"),
    namedCertificates: @[
      NamedCertificate(
        name: "api.example.org",
        certificate: readFile("example.org.pem"),
        privateKey: readFile("example.org-key.pem"),
      )
    ],
  )
)
```

- **A `name`** is a DNS name, or one such as `*.example.org` for all names with one label in place of the `*` that have no certificate of their own. Whoever asks for another name, or for none, such as a client that connects to an IP address, gets `certificate`.
- **`server.setCertificate(certificate, privateKey, namedCertificates)`** replaces all of them at once, so give it those that stay, too. Without the last argument, only `certificate` is left. If one is invalid, the server keeps all that it has.

#### Client certificates

With `clientCertificates`, a server asks its clients for a certificate (mTLS), and accepts those that one of your authorities issued:

```nim
var options = ServerOptions(
  port: 443, certificate: readFile("cert.pem"), privateKey: readFile("key.pem")
)
options.clientCertificates =
  some(ClientCertificates(authorities: readFile("clients-ca.pem")))
let server = newServer(options)

server.addAuthorizer do(request: AuthorizationRequest) {.async.}:
  let certificates = request.clientCertificates
  if certificates.len == 0 or not certificates[0].isFor("billing.internal"):
    raise newRpcError(PermissionDenied, "only billing may call this")
```

- **A client without a certificate** is refused, unless `optional: true` lets it in. One with a certificate of another authority, or an expired one, always is. Its calls fail as `Unavailable`. Without an authority in `authorities`, or with an invalid one, `start` raises `InvalidArgument`, rather than to let in everyone.
- **`clientCertificates` of an `AuthorizationRequest`, a `ServerCall` or an `HttpRequest`** has what the client showed and the server verified, in DER: its own certificate first, then those that it sent along. Only the first says who the client is. It copies them for each call that asks, and raises `Cancelled` once the call is over.
- **`isFor`** says whether a certificate is for a DNS name or an IP address, by its subject alternative names, as Nim has no library that reads one. It verifies nothing itself.

See [Client certificates](https://trev.zip/llc/TrevRPC/wiki/Operations-Limits-and-Security#client-certificates) for what that covers, such as browsers, revoked certificates and proxies.

#### Certificates from ACME

A server answers the TLS-ALPN-01 challenges of an ACME certificate authority, such as Let's Encrypt, on its TCP port, with the certificates that an ACME client gives it. That can be any client that leaves answering these challenges to others. This one is [dehydrated](https://dehydrated.io), a shell script that runs on its own next to the server. It keeps its files in `/var/lib/myapp/acme`, with this `config`:

```sh
CHALLENGETYPE="tls-alpn-01"
HOOK="$BASEDIR/hook.sh"
```

It runs `hook.sh`, which has to be executable, when there is something to do for the server:

```sh
#!/bin/sh
case "$1" in
deploy_challenge | clean_challenge | deploy_cert | unchanged_cert)
  echo "$@"
  read -r _ # Until the server did it.
  ;;
esac
```

The server starts dehydrated, and reads that:

```nim
import std/[os, strutils]
import chronos, chronos/asyncproc, trevrpc

const
  Domain = "api.example.com"
  Directory = "/var/lib/myapp/acme"

proc updateCertificate(server: Server) {.async.} =
  ## Gets a certificate if there is none yet, or if it is about to expire.
  let dehydrated = await startProcess(
    "dehydrated",
    arguments =
      @["--cron", "--accept-terms", "--domain", Domain, "--config", Directory / "config"],
    options = {AsyncProcessOption.UsePath},
    stdinHandle = AsyncProcess.Pipe,
    stdoutHandle = AsyncProcess.Pipe,
  )
  try:
    while not dehydrated.stdoutStream.atEof:
      let words = splitWhitespace(await dehydrated.stdoutStream.readLine(sep = "\n"))
      case (if words.len > 0: words[0] else: "")
      of "deploy_challenge":
        let file = Directory / "alpn-certs" / words[1]
        server.setAcmeChallenge(
          words[1], readFile(file & ".crt.pem"), readFile(file & ".key.pem")
        )
      of "clean_challenge":
        server.removeAcmeChallenge(words[1])
      of "deploy_cert", "unchanged_cert":
        server.setCertificate(readFile(words[4]), readFile(words[2]))
      else:
        continue # What dehydrated says itself.
      await dehydrated.stdinStream.write("\n")
    if (let code = await dehydrated.waitForExit(); code != 0):
      raise newException(IOError, "dehydrated failed with status " & $code)
  finally:
    await dehydrated.closeWait()

proc main() {.async.} =
  # The certificate authority connects to the server, which may have no certificate yet.
  var options = ServerOptions(port: 443, certificateLater: true)
  let stored = Directory / "certs" / Domain
  if fileExists(stored / "fullchain.pem"):
    options.certificate = readFile(stored / "fullchain.pem")
    options.privateKey = readFile(stored / "privkey.pem")
  let server = newServer(options)
  await server.start()
  while true:
    try:
      await server.updateCertificate()
    except CatchableError as error:
      stderr.writeLine "no new certificate: ", error.msg
    await sleepAsync(12.hours)

waitFor main()
```

- **With `certificateLater`,** a server starts without a certificate. Clients can't connect until `setCertificate` was called.
- **dehydrated keeps the certificate, its key and the account's key** in its directory. The next start takes them from there, so that clients can connect at once, and also if the certificate authority can't be reached then. It renews the certificate in its last 32 days. Let's Encrypt issues only a few certificates a week for the same names, so try your setup with its staging environment first: `CA="letsencrypt-test"` in `config`.
- **Another ACME client** gives `server.setAcmeChallenge(serverName, certificate, privateKey)` the certificate of [RFC 8737](https://www.rfc-editor.org/rfc/rfc8737#section-3) for a name, in PEM, which only connections that offer the ALPN `acme-tls/1` and nothing else see. `server.removeAcmeChallenge(serverName)` takes it away, as `stop` does with all of them.
- **`setAcmeChallenge` raises** `FailedPrecondition` until `start` returned, with `noTcp`, and with a `developmentCertificate`, and `InvalidArgument` for a name, certificate or key that is invalid.

See [Certificates from ACME](https://trev.zip/llc/TrevRPC/wiki/Operations-Limits-and-Security#certificates-from-acme) for what the deployment needs, such as port 443.

### Authorizers

An authorizer is an async proc that decides on every call before the server looks up its method, so that callers it refuses cannot tell which methods there are:

```nim
type User = object
  name: string

server.addAuthorizer do(request: AuthorizationRequest) {.async.}:
  if request.path == GreeterGreet.path:
    return # For everybody.
  request.setValue(User(name: await authenticate(bearerToken(request.metadata))))
```

- It accepts a call by returning, and refuses it by raising, as a handler fails one: with the status of an `RpcError`, and as `Internal` with anything else, which goes to `onAuthorizerError`, or to the standard error output without one.
- Several run in the order in which they were added, and all of them must accept a call. None runs after the first that refuses it.
- An `AuthorizationRequest` has the `path` of the method, the `kind` that the client called it as, its `metadata`, `info` and [`clientCertificates`](#client-certificates). What one sets with `setValue`, later ones, the interceptors and the handler get with `value`.
- It can wait. It is cancelled when the call ends before, and `stop` waits for it.
- It must have no side effects, such as counting calls: a client sends a call again whose stream compression the server does not take, and that is authorized again. An interceptor sees it once.

`bearerAuthorizer("expected-token")` accepts the calls that carry this token, which it compares in constant time.

### Interceptors

An interceptor is an async proc that runs before the handler of every call, for what each call needs, such as a log line or a user's settings:

```nim
server.addInterceptor do(call: ServerCall) -> Future[CallFinish] {.async.}:
  let
    path = call.rpcMethod.path
    started = Moment.now()
  return proc(status: Status) =
    echo path, " ", status.code, " ", Moment.now() - started

server.addInterceptor do(call: ServerCall) {.async.}:
  call.setValue(await loadSettings(call.value(User)))
```

- They run in the order in which they were added. One that raises fails the call, as a handler does, and neither the later ones nor the handler run.
- `setValue` passes something on, of which a call has one of each type: here `call.value(Settings)` is a `some` in later interceptors and the handler. `call.value(User)` is what an authorizer set, if one did.
- The `CallFinish` that one may return is called once, when the call is over and its handler is done, the last interceptor's first. Its `status` is what the handler ended the call with, or why the call ended while the handler still ran: the client cancelled it (`Cancelled`) or is gone (`Unavailable`), its deadline passed (`DeadlineExceeded`), the server stops (`Unavailable`), or the server ended it by itself, with the status that the client gets, such as `Unavailable` for a handler that sends nothing for longer than `streamIdleTimeout`. What fails after the handler returned does not change it: if the server then finds that a response it still has to send is too large or one too many, the client gets `ResourceExhausted`, and `status` stays that of the handler. `info` and `stats` of the call are gone by then, so ask for them in the interceptor.
- They leave the messages of a call to its handler, and see no calls of methods that the server does not have, which fail as `Unimplemented` whoever asks. An [authorizer](#authorizers) does.

### Rate limiting

`newRateLimit` makes an interceptor that limits how often each client calls each method, as the servers in other languages have ([Rate Limiting](https://trev.zip/llc/TrevRPC/wiki/Operations-Limits-and-Security#rate-limiting)):

```nim
server.addInterceptor newRateLimit(
  RateLimitOptions(
    policies: @{GreeterGreet.path: RatePolicy(requests: 5, window: 1.minutes)},
    default: some(RatePolicy(requests: 100, window: 1.seconds)),
  )
)
```

- A client may make `requests` calls at once, and gets one back every `window / requests`. Without a `default`, other methods are unlimited. A path can also be a string, such as `"/greet.v1.Greeter/Greet"`.
- The calls beyond that fail as `ResourceExhausted`, with the time until the next one may come, which `status.retryDelay` reads.
- A client is its IPv4 address, or the first 64 bits of its IPv6 one (`ipv6Prefix`). Name the load balancers in front of the server in `trustedUdpProxies` and `trustedTcpProxies`, or all of their clients count as one. `key`, a proc that takes the `ServerCall`, names clients in another way, such as by the user that an authorizer or an earlier interceptor found: `call.value(User).get.name`. What it raises fails the call.
- It keeps 10,000 buckets (`maxBuckets`), one for each client and method, and replaces the least recently used one.
- The [threads](#threads) of a server count together, when their set-up proc makes the rate limit: a client gets as many calls as with one thread. Each has to make the same ones, in the same order. `key` runs on the thread of the call.
- Otherwise, a rate limit belongs to the thread that made it, as a server does. Servers of that thread can share one, and then count together. Those that different threads make count on their own.

### Metrics

`onCallStarted` and `onCallFinished` hear of every call, also of those that are refused or whose method the server does not have, which interceptors don't see:

```nim
server.onCallFinished = proc(report: CallReport) =
  echo report.path, " ", report.status.code, " ", report.elapsed
```

- A `CallReport` has the `path` and `kind` of the method, the `transport` and the `peer`, and the `requestSize`. Once the call finished, it also has its `status`, the `responseSize` and the time that it took, `elapsed`. Both reports of a call have the same `call` number.
- The `path` is whatever the client sent unless the method is `registered`, so don't make it a label then: clients could have you keep any number of them.
- Set them before `start`. They run on the event loop of the thread that starts the server, also with several [threads](#threads), so they should be quick. While 16384 reports wait for it, the calls that start are left out, both as they start and as they finish, and `unreported` counts them.

For [Prometheus](https://prometheus.io), the package [`metrics`](https://github.com/status-im/nim-metrics) counts them, and serves the counts over HTTP from a thread of its own. Add it with `nimble add metrics`, and compile the program with `-d:metrics`, without which it counts nothing, and `MetricsHttpServerRef.new` fails:

```nim
import chronos, metrics, metrics/chronos_httpserver, trevrpc

declareCounter rpc_server_calls, "The calls that ended.", ["method", "code"]
declareHistogram rpc_server_call_duration_seconds,
  "How long calls took.",
  ["method", "transport"],
  buckets = [0.001, 0.005, 0.025, 0.1, 0.5, 2.5, 10.0]

proc record(report: CallReport) {.gcsafe, raises: [].} =
  let path = if report.registered: report.path else: "unknown"
  rpc_server_calls.inc(labelValues = [path, $report.status.code])
  rpc_server_call_duration_seconds.observe(
    report.elapsed.nanoseconds.float / 1e9, labelValues = [path, $report.transport]
  )

server.onCallFinished = record
await server.start()

# Starts the thread that answers the requests.
let exporter = MetricsHttpServerRef.new("127.0.0.1", Port(9464)).tryGet()
await exporter.start() # http://127.0.0.1:9464/metrics
```

The OpenTelemetry Collector can read them from there too, with its `prometheus` receiver. There are no traces, as Nim has no OpenTelemetry SDK. To pass the trace context of a call on to the calls that its handler makes, copy `traceparent` and `tracestate` to their metadata, from `call.metadata`, or from `call.raw.metadata` in a streaming handler.

### HTTP requests

`handleHttp` answers the HTTP requests that are no calls, over HTTP/3, HTTP/2 and HTTP/1.1, so that a web page or a health check shares the ports of the server with its calls (see [HTTP Fallback](https://trev.zip/llc/TrevRPC/wiki/HTTP-Fallback)). Its handler is an async proc too, which returns a response:

```nim
server.handleHttp do(request: HttpRequest) -> Future[HttpResponse] {.async.}:
  case request.path
  of "/":
    return newHttpResponse(page, headers = @[("content-type", "text/html; charset=utf-8")])
  of "/healthz":
    return newHttpResponse("ok")
  else:
    return newHttpResponse("not found", 404)
```

Or it returns nothing, and sends the response in parts as it has them:

```nim
server.handleHttp do(request: HttpRequest) {.async.}:
  request.respond(200, @[("content-type", "application/octet-stream")])
  while (let part = await request.receive(); part.isSome):
    if not await request.send(part.get):
      break # The client is gone.
```

- A request has its `httpMethod`, `authority`, `path`, `query`, `version`, `headers`, `peer` and [`clientCertificates`](#client-certificates). `request.headers.header("range")` is the first value of a header, or an empty string.
- `receive` gives the parts of its body, and none after the last. They have no limit but the one that the handler sets.
- `send` waits while the client is slower than the handler. Without `respond` before it, the status is 200. It returns false once the client takes no more, which is right away for a request of `HEAD`, whose response has no body. One without a body, which those with status 204 and 304 are too, can end the request as soon as `respond` sent it, which cancels the handler, so do what is left before that.
- What the handler raises, an `RpcError` too, goes to `onError`. The client gets status 500, or sees that the response was cut off once that has begun. The handler is cancelled when its client is gone or the server stops, which then answers 503 if the response has not begun.
- Interceptors do not see these requests, and `maxCalls` does not count them, but `maxCallsPerConnection` does.
- Without `handleHttp`, a server has no HTTP besides what browsers call through with `webTransport`, and answers 404 there.

## Failures

An `RpcError` has the `status` that a call failed with. `status.findDetails(BadRequest)` gives its details that are messages of a type, which a server adds with `newDetail`. `status.retryDelay` says how long the server asks to wait before another try, which it does with `newRetryInfo`.

## Request validation

`importProtoWithRules` imports a proto as `importProto` does, with the [`buf.validate`](https://protovalidate.com) rules of its messages, which [protovalidate-nim](https://trev.zip/llc/protovalidate-nim) turns into code while Nim compiles. A server with `validateRequests` checks every request against them before the method's handler gets it:

```nim
import trevrpc, trevrpc/protovalidate

importProtoWithRules "../proto/accounts.proto"

let server = newServer(ServerOptions(validateRequests: true, certificate: certificate, privateKey: key))
```

- A request that breaks its rules fails as `InvalidArgument`, with a `buf.validate.Violations` as a detail that lists up to 100 violations. The message names the first and counts the others. A request in a stream fails the `receive` that would have returned it. A rule that fails itself, such as by dividing by zero, fails the call as `Internal`.
- `buf/validate/validate.proto` is there for protos to import. Rules that make no sense, such as an expression that names a field that isn't there, are errors of the compiler, unless `-d:protovalidateDeferErrors` leaves them to the requests.
- The rules of messages from other protos count too, without importing these with their rules.
- Messages without any rules are not looked at. But a method that was imported with `importProto` alone is refused by `handle`, since nobody knows its rules. Requests of handlers that take encoded messages aren't checked.
- `requestRules` makes rules out of a proc, for a method that is to have others: `var create = AccountsCreate; create.rules = requestRules(checkAccount)`. `requestRules` of `nil` says that there are none.
- `checkRequest(request)` raises what such a server would fail the call with, such as in the tests of a schema.

A channel with `validateRequests` in its `ChannelOptions` checks requests before it sends them, which saves a round trip. A call, or a `send`, whose request breaks a rule fails with the same status, and a stream then goes on without that request. So does every call of a method that was imported with `importProto` alone, as `Internal`. A server should check them all the same, since other clients may not.

With [generated files](#generated-files), `protoc-gen-nim-rules` of protovalidate-nim writes the rules, and `rules` is an option of `protoc-gen-trevrpc-nim`, whose services are then in `accounts_trevrpc_rules.nim`. `trevrpc generate` doesn't run the former, so this needs `protoc`:

```sh
validate="$(nimble path protovalidate_nim)/protovalidate_nim/protos"
protoc --nim_out=src/gen --trevrpc-nim_out=rules:src/gen -Iproto -I"$validate" accounts.proto buf/validate/validate.proto
protoc --nim-rules_out=src/gen -Iproto -I"$validate" accounts.proto google/protobuf/empty.proto
```

The second one has to be given every proto whose messages are in requests, also inside of others, and the well-known types among them, whose messages the first one must not write. In place of `-d:protovalidateDeferErrors`, it takes `--nim-rules_out=defer_errors:src/gen`, for which the option of the first one is `rules_deferred`.

## Bearer tokens

`bearerMetadata` makes the `authorization` metadata of a token, for the calls of a channel, or for one with `CallOptions`. It fails as `InvalidArgument` for a token that no server would accept:

```nim
let channel = await client.connect(
  "https://example.com", ChannelOptions(metadata: bearerMetadata(token))
)
channel.setMetadata(bearerMetadata(refreshed)) # For the calls from now on.
```

In a handler, `bearerToken(call.metadata)`, or `bearerToken(call.raw.metadata)` in a streaming one, gives the token, which the server then has to check, as it does in an [authorizer](#authorizers) with `bearerToken(request.metadata)`. Without a well-formed one the call fails as `Unauthenticated`.

## Early data

With `earlyData`, the calls of methods whose schema allows it go a round trip early when a channel connects again. A new channel can do that too, with the TLS session of an earlier one to the same server:

```nim
let session = await channel.session()
await channel.close()

let resumed = await client.connect(
  "https://example.com", ChannelOptions(earlyData: true, session: session)
)
```

## Backup paths

With `multipath`, a channel keeps further paths to the server open, from the local addresses that `setBackupAddresses` names, two at most, such as that of a second network interface. When the network in use fails, its calls go on over another path:

```nim
let channel = await client.connect(
  "https://example.com", ChannelOptions(multipath: true)
)
channel.setBackupAddresses(@["198.51.100.7"])
```

The addresses can change at any time, and the channel keeps them when it reconnects. The system's routing decides which interface their packets leave through, for which Linux needs a rule, and the server has to support it, as those on `trevrpc-rust` do by default: see [Backup Paths](https://trev.zip/llc/TrevRPC/wiki/Connection-Lifecycle#backup-paths). `ServerOptions.noMultipath` turns it off for a server.

## Without a proto

Methods can also be made by hand, and take and return encoded messages, as `seq[byte]`:

```nim
let
  Greet = newMethod("/greet.v1.Greeter/Greet", Unary)
  Chat = newMethod("/greet.v1.Greeter/Chat", BidirectionalStreaming)

let response = await channel.unary(Greet, request)
let call = channel.stream(Chat)

server.handle(Greet) do(call: ServerCall) -> Future[seq[byte]] {.async.}:
  return call.request
```

## Model

- **Clients and servers belong to their thread,** and so do the handlers of each of a server's [threads](#threads). The library's threads, two that all of the process share unless the environment variable `TREVRPC_WORKER_THREADS` says otherwise, only signal a thread's event loop, which then takes the events. They run no Nim code that touches garbage-collected memory. Methods belong to no thread: make them once, as global `let`s.
- **Backpressure.** The library reads a call up to 128 messages or 1 MiB ahead of `receive`, and an HTTP request 128 parts or 64 KiB, and `send` waits while the call has no room, for clients and servers alike.
- **Cancellation.** Cancelling the future of `unary` or `connect` cancels what it does. A cancelled `receive` loses no message, and a cancelled `send` sent none. The handler of a call that ends early, because its client cancelled it or is gone, its deadline passed, the server ended it, as for a request that is too large or no response in time, or the server stops, is cancelled. One that waits in `receive` or `send` may hear of it there first, by an `RpcError` or by false.
- **Failures** raise an `RpcError`, whose `status` has the code, message, trailing metadata and details.
- **Closing.** `close` ends the calls of a client at once. `stop` cancels the handlers of a server, and waits until they ended and its ports are free. As the process exits, it waits until servers heard that their channels closed: a few milliseconds, and a quarter of a second at most.

## Not there yet

Traces for OpenTelemetry. It has no ACME client of its own (see [Certificates from ACME](#certificates-from-acme)). Its tests run on Linux with glibc on x86-64, on macOS on Apple silicon, and as programs for Windows only under Wine, with Nim 2.2 and its default memory management, ORC. Nothing of it has run on Windows itself.

## Tests

The [interop tests](https://trev.zip/llc/TrevRPC/src/branch/main/interop/README.md) run the client and the server in [`interop/`](interop) against those of the other languages, and browsers against the server: `nix build .#checks.x86_64-linux.interop`. They also run the [load benchmarks](https://trev.zip/llc/TrevRPC/src/branch/main/bench/README.md), whose client `interop/test_bench.nim` tests while the `trevrpc-nim-interop` package builds.

`tests/client.nim` runs against the server of `trevrpc-ffi`'s tests, `tests/server.nim` serves and calls itself, and `tests/threads.nim` does with several threads. `tests/http.nim` answers HTTP requests, which it makes with `curl`, one that has HTTP/3. `tests/acme.nim` answers the challenges of an ACME certificate authority, as whom it connects with `openssl`. `tests/certificates.nim` tests the certificates of servers for several names, and those of clients. `tests/services.nim` serves and calls an imported proto, and once more with the files that the plugins of protoc write for it, `tests/schema.nim` tests the options of methods, `tests/bearer.nim` bearer tokens, `tests/authorizers.nim` what authorizes calls, `tests/validation.nim` the checks of requests, `tests/metrics.nim` what a server reports of them, and `tests/ratelimit.nim` rate limits, whose clock it moves by hand. The `trevrpc-nim` package runs them all, as debug and as release builds, and so does `nim test`, with the library that cargo built. The dev shell has Nim, nimble, `protoc` and nph, which formats the code.

```sh
cargo build --manifest-path trevrpc-rust/Cargo.toml -p trevrpc-ffi --features test-server
cd trevrpc-nim
nimble setup
nim test
```

`TREVRPC_FFI` names a directory with another build of the library, such as the output of `nix build .#trevrpc-ffi`.

Every pull request runs them on Linux. The `nim` workflow does on the other systems, weekly and on demand: on macOS, as the package `nix build .#checks.aarch64-darwin.package_trevrpc-nim` there, and for Windows under Wine, on Linux, as `nix build .#trevrpc-nim.windows`. So run the latter, and the former on a Mac, after changing what depends on the system. [`windows.nix`](windows.nix) has how the tests are compiled for Windows. Left out are the tests of signals, which Windows doesn't send to threads, and under Wine that of clients that are killed, whose connections Wine doesn't always close.

## Releases

Nimble installs a package from the tags of its repository, and takes every tag that ends in a version for one of them, which this repository has for each of its packages. So the release workflow pushes this directory to [llc/trevrpc-nim](https://trev.zip/llc/trevrpc-nim), as a history of its own, with the release's tag. There, `src/trevrpc/archives.nim` names the native library's archives, in Forgejo's package registry, by their URL and checksum. In this repository, and on the `main` of that one, it names none: a checkout uses what cargo built in it. [`native/release.nix`](native/release.nix) makes both, and compiles [a program](tests/installed) with them for each platform: `nix build .#trevrpc-nim-release`. The checks do so for the platform they run on.
