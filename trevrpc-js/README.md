# trevrpc-js

The JavaScript runtime for [TrevRPC](https://trev.zip/llc/TrevRPC), an RPC framework like gRPC built on QUIC instead of HTTP/2, for the messages and service descriptors that [protobuf-es](https://github.com/bufbuild/protobuf-es) generates:

- **a client for browsers**, over WebTransport, with a QMux over WebSocket fallback for where WebTransport is missing or UDP is blocked;
- **the same client for Node.js**, over native QUIC, with a QMux over TLS fallback;
- **a server for Node.js**, over native QUIC, WebTransport and every TCP fallback.

In Node.js the transports are [`trevrpc-rust`](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-rust)'s, as the addon [`@trevrpc/native`](native/README.md). Clients talk to TrevRPC servers written in any language.

> **Compatibility:** the TrevRPC runtimes and code generators share one version, and runtimes of the same version are
> compatible with each other: `trevrpc-rust` 1.14.1 works with `trevrpc-go` 1.14.1, `trevrpc-js` 1.14.1,
> `trevrpc-kotlin` 1.14.1, `trevrpc-erlang` 1.14.1, `trevrpc-py` 1.14.1, and `trevrpc-swift` 1.14.1. Compatibility
> across different versions isn't guaranteed yet; that's a milestone for 2.0. The QMux packages and the integrations
> have versions of their own.

## Packages

| Package                                                                                          | Install                                                      | Purpose                                                                                              |
| ------------------------------------------------------------------------------------------------ | ------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------- |
| [`trevrpc`](https://www.npmjs.com/package/trevrpc)                                               | `npm install trevrpc @bufbuild/protobuf`                     | Client for browsers and Node.js, `trevrpc/client`, and server for Node.js, `trevrpc/server`          |
| [`@trevrpc/protoc-gen-trevrpc-js`](https://www.npmjs.com/package/@trevrpc/protoc-gen-trevrpc-js) | `npm install --save-dev @trevrpc/protoc-gen-trevrpc-js`      | `protoc` plugin: protobuf-es's messages and services, with message codecs that the services carry    |
| [`@trevrpc/proto-import`](https://www.npmjs.com/package/@trevrpc/proto-import)                   | `npm install --save-dev @trevrpc/proto-import`               | Imports `.proto` files in TypeScript and Vite without generated files                                |
| [`@trevrpc/effect`](https://www.npmjs.com/package/@trevrpc/effect)                               | `npm install @trevrpc/effect effect`                         | [Effect](https://effect.website) clients and servers, whose calls are effects and streams            |
| [`@trevrpc/opentelemetry`](https://www.npmjs.com/package/@trevrpc/opentelemetry)                 | `npm install @trevrpc/opentelemetry @opentelemetry/api`      | [OpenTelemetry](https://opentelemetry.io) metrics and spans of servers, and trace context of clients |
| [`@trevrpc/protovalidate`](https://www.npmjs.com/package/@trevrpc/protovalidate)                 | `npm install @trevrpc/protovalidate @bufbuild/protovalidate` | Checks requests against protovalidate rules before sending                                           |

The `trevrpc/zstd` entry point provides `createCompression()` for [compressed messages](https://trev.zip/llc/TrevRPC/wiki/JavaScript-Guide#compressed-messages); it loads libzstd as WebAssembly (about 130 KB gzipped) from [`@trevrpc/zstd`](zstd/README.md), so applications without compression never load it. Methods that allow stream compression also get field compression, which encodes each message field by field against the call's earlier ones; it is written in plain JavaScript, so it needs no zstd and is on without compression settings. Pass `fieldCompression: false` to `connect()` or `createChannel()` to turn it off.

The `trevrpc-js` Nix package provides the plugin: `nix shell git+https://trev.zip/llc/TrevRPC.git#trevrpc-js`.

## Example

Generate the messages and the service descriptor for a service with `protoc-gen-trevrpc-js`, which writes the code of protobuf-es's `protoc-gen-es` with a codec for each message, and services that carry the codecs of their messages. Clients and servers encode and decode with them, faster than protobuf-es; services that `protoc-gen-es` generates alone work too.

```sh
npm install trevrpc @bufbuild/protobuf
npm install --save-dev @trevrpc/protoc-gen-trevrpc-js
protoc \
  --plugin=protoc-gen-trevrpc-js=node_modules/.bin/protoc-gen-trevrpc-js \
  --trevrpc-js_out=src/gen --trevrpc-js_opt=target=ts \
  greeter.proto
```

With Vite and TypeScript 7.1 or later, [`@trevrpc/proto-import`](proto-import/README.md) imports `greeter.proto` itself instead, without generated files.

Connect and call it:

```js
import { connect, createClient } from "trevrpc/client";

import { Greeter } from "./gen/greeter_pb.js";

const channel = await connect("https://example.com:4433/trevrpc");
const client = createClient(Greeter, channel, { timeoutMs: 5_000 });

const reply = await client.sayHello({ name: "TrevRPC" });
console.log(reply.message);

channel.close();
```

The same code runs in Node.js, over native QUIC. A server there takes the same service descriptor:

```js
import { createServer } from "trevrpc/server"; // a browser cannot import this

const server = createServer({ tls: { cert, key }, webTransport: true });
server.addService(Greeter, {
  sayHello: ({ name }) => ({ message: `hello, ${name}` }),
});
await server.listen({ port: 4433 });
```

## Documentation

The [JavaScript guide](https://trev.zip/llc/TrevRPC/wiki/JavaScript-Guide) covers generated messages and codecs, calls and streams, errors, interceptors, request validation, Effect, compression, channels, the WebSocket fallback, and clients and servers in Node.js. The rest of the [wiki](https://trev.zip/llc/TrevRPC/wiki) covers the transports, the protocol, compression, and operations.

## Development

```sh
npm ci
npm run check      # format check, lint, typecheck, tests
npm run build      # embed the libzstd module in zstd/ (from TREVRPC_ZSTD_WASM, which the development shell sets), generate the interop and test descriptors, and bundle the interop and benchmark pages into build/interop/
npm test           # the tests alone, which read what npm run build generates
npm run interop -- --browser chromium --url ... --cert-hash ...

# What runs only in Node.js, on the addon built from the checkout (see native/README.md):
npm run test:node
npm run interop:node -- server --cert cert.pem --key key.pem
```

`nix build .#trevrpc-js` runs the same checks and installs the library and `protoc-gen-trevrpc-js`. `nix build .#trevrpc-js-interop` wraps `trevrpc-interop-browser` with the Playwright browsers of nixpkgs. It is a package of its own because the pinned `playwright` version must equal nixpkgs' `playwright-driver` there, while `trevrpc-js` works with any version, as a flake that makes TrevRPC's nixpkgs follow its own needs; `nix run .#sync-playwright` updates the pin. The packages in `effect/`, `opentelemetry/`, `proto-import/` and `protovalidate/` link this package as `file:..`, so their locks copy its dependencies; after changing them in `package.json`, `nix run .#sync-js-adapter-locks` updates those copies (`sync-playwright` runs it too).

Tests (`node --test`) cover the wire format against `testdata/wire-golden-vectors.txt` (frame bytes, and the frame reader against the shared byte streams), framing, the WebSocket fallback against a QMux server session, the `trevrpc.method` option, and the client — deadlines, cancellation, stream termination and reconnection — against in-memory fake servers, including a fake Echo server that runs all interop scenarios.

The Effect and protovalidate adapters, [`@trevrpc/opentelemetry`](opentelemetry/README.md), the plugin and [`@trevrpc/proto-import`](proto-import/README.md) are packages of their own in `effect/`, `protovalidate/`, `opentelemetry/`, `protoc-gen-trevrpc-js/` and `proto-import/`, and so are the QMux implementation, [`@trevrpc/qmux`](qmux/README.md) in `qmux/`, and libzstd as WebAssembly, [`@trevrpc/zstd`](zstd/README.md) in `zstd/`, which the client depends on through npm workspaces.

`src/` is the browser's client, and `src/node/` what Node.js has instead: `channel.js` gives the channel the transports of the addon, `session.js` runs calls on them, `server.js` is the server, `trevrpc/server`, which shares the addon and the call internals with the client, `outbox.js` gathers the small messages that both stream, and `bridge.js` is the way to the addon and back, whose other half is the crate [`trevrpc-napi`](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-rust/crates/trevrpc-napi). `exports` in `package.json` picks between the two clients by the `browser` and `node` conditions. `test/node/` holds the tests of the latter, which the `trevrpc-js-interop-node` Nix package runs, so that `trevrpc-js` does not wait for the addon.

### Interop client

`trevrpc-interop-js` (`interop-node/`, the `trevrpc-js-interop-node` Nix package) is the interop server and client of Node.js, with the command line of the native runtimes. Its client runs the scenarios of the browsers' (`interop-browser/scenarios.js`). `trevrpc-interop-js bench` runs the load benchmark (see [`bench/README.md`](https://trev.zip/llc/TrevRPC/src/branch/main/bench/README.md#client)), with the workloads that browsers run too from `interop-browser/bench.js`.

`trevrpc-interop-browser` runs the cross-runtime interop scenarios from [`interop/README.md`](https://trev.zip/llc/TrevRPC/src/branch/main/interop/README.md) in a real browser over WebTransport, QMux over WebSocket, or the fallback between them. It is built from `interop/proto/interop.proto` with `protoc-gen-trevrpc-js`, so it also serves as a complete example of a client. `interop/run.py` runs it against every server; see [Interop Tests](https://trev.zip/llc/TrevRPC/wiki/Local-Development#interop-tests).

```sh
trevrpc-interop-browser --browser chromium|firefox|safari \
  --url https://127.0.0.1:4433/trevrpc \
  --cert-hash <hex sha256 of the server certificate DER> \
  [--transport webtransport|websocket|auto] [--ws-url wss://127.0.0.1:4433/trevrpc] \
  [--expect-transport webtransport|websocket] [--dictionary <file>]
```

It prints `ok <name>` or `fail <name>: <reason>` per scenario and exits 0 only if all scenarios passed. `--dictionary` makes the channel compress Echo messages with that zstd dictionary, the one the interop servers hold. `--scenarios <name,...>` runs only the scenarios it names, for a server that supports only some, and prints `skip <name>: <reason>` for the others. `trevrpc-interop-browser bench` runs the load benchmark in a browser instead (see [`bench/README.md`](https://trev.zip/llc/TrevRPC/src/branch/main/bench/README.md#browsers)). Chromium and Firefox are launched through Playwright from `PLAYWRIGHT_BROWSERS_PATH`, or from `TREVRPC_BROWSER_CHROMIUM` and `TREVRPC_BROWSER_FIREFOX` when those name an executable, and ignore certificate errors because WSS cannot pin a certificate hash. They run with the shared library `TREVRPC_BROWSER_PRELOAD` names preloaded: the Nix package sets it to libeatmydata on Linux, so that their throwaway profiles never wait on `fsync` (an empty value turns it off). Safari is driven through `safaridriver` (`TREVRPC_BROWSER_SAFARI` overrides its path), which needs `sudo safaridriver --enable` once; Safari cannot ignore certificate errors, so the server certificate must be trusted by the system, as `interop/run.py` does. The CLI serves the page from a loopback origin; the page fetches its input from there and posts each result back, so where the browser has no WebTransport at all every scenario fails with a clear reason. `--write-page <dir>` writes that page to a directory instead, and `--page-url <url> --cert <pem> --key <pem>` opens it from a TrevRPC server that serves the directory through its HTTP fallback; the page then reports to the CLI over HTTPS, at the origin in its `report` query parameter. `--page-protocol h2|h3` has the browser load that page over HTTP/2 or HTTP/3 and fails every scenario unless it did (`h3` in Chromium only).

See [Local Development](https://trev.zip/llc/TrevRPC/wiki/Local-Development) for the repository-wide checks.
