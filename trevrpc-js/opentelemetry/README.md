# @trevrpc/opentelemetry

[OpenTelemetry](https://opentelemetry.io) instrumentation for the TrevRPC servers and clients of [`trevrpc`](https://www.npmjs.com/package/trevrpc), following the semantic conventions for RPC with `rpc.system.name` `trevrpc`. It is a separate package so that `trevrpc` itself does not depend on OpenTelemetry.

> **Versioning:** this package has a version of its own. Each release depends on the `trevrpc` release it was built
> with, and every `trevrpc` release is followed by one of this package. The TrevRPC runtimes share one version, and
> runtimes of the same version are compatible with each other; compatibility across different versions isn't
> guaranteed yet, a milestone for 2.0.

```sh
npm install @trevrpc/opentelemetry trevrpc @bufbuild/protobuf @opentelemetry/api
```

```ts
import {
  createClientPropagation,
  createServerMetrics,
  createServerTracing,
} from "@trevrpc/opentelemetry";
import { connect } from "trevrpc/client";
import { createServer } from "trevrpc/server";

const server = createServer({
  tls,
  metrics: createServerMetrics(),
  // First, so that its span covers the interceptors after it.
  interceptors: [createServerTracing()],
});

// In browsers too, and in handlers that call other servers:
const channel = await connect(url, { interceptors: [createClientPropagation()] });
```

- `createServerMetrics()` records `rpc.server.call.duration` and the body size histograms `rpc.server.request.size` and `rpc.server.response.size` for every call the server handles, including those it refuses before a handler runs. `rpc.method` is `_OTHER` for methods the server does not have, so clients cannot add series. `network.transport` (`quic` or `tcp`) and `trevrpc.transport` (such as `qmux`) say which transport each call arrived over.
- `createServerTracing()` returns a server interceptor that traces each call a handler serves in a server span, which is the active one in the handler, with the same transport attributes. It continues a client's trace, and takes its baggage, only with `trustRemote: true`; otherwise the span starts a new trace that links to the client's span.
- `createClientPropagation()` returns an interceptor for a channel or client that sends the active trace context and baggage as request metadata.

Each uses the global providers and propagator unless `meterProvider`, `tracerProvider` or `propagator` gives one. The active span and trace context need a context manager, which the OpenTelemetry SDKs for Node.js and for browsers set up.

See [Metrics and OpenTelemetry](https://trev.zip/llc/TrevRPC/wiki/JavaScript-Guide#metrics-and-opentelemetry).

## Development

The package is developed against the trevrpc-js of this checkout, which it links as `file:..`, so install that first:

```sh
npm ci --prefix ..
npm ci
npm run check      # format check, lint, typecheck, tests
npm run test:node  # calls between a client and a server, with the addon in ../native
```

`nix build .#trevrpc-js-opentelemetry` checks the published files against the built trevrpc-js.
