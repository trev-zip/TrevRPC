# @trevrpc/server

The server of [TrevRPC](https://trev.zip/llc/TrevRPC), an RPC framework like gRPC built on QUIC instead of HTTP/2, for Node.js and the service descriptors that [protobuf-es](https://github.com/bufbuild/protobuf-es) generates. It serves native QUIC, HTTP/3, WebTransport and their TCP fallbacks (QMux over TLS, HTTP/2 and QMux over WebSocket) on one UDP and one TCP port, on [`trevrpc-rust`](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-rust) through the addon [`@trevrpc/native`](https://www.npmjs.com/package/@trevrpc/native). Clients in any TrevRPC language can call it. Browsers can't import it.

> **Compatibility:** this package shares its version with [`@trevrpc/client`](https://www.npmjs.com/package/@trevrpc/client),
> whose Node.js runtime it runs on and which it depends on at exactly its own version.

```sh
npm install @trevrpc/server @trevrpc/client @bufbuild/protobuf
npm install --save-dev @trevrpc/protoc-gen-trevrpc-js
```

The code that the plugin generates imports `@trevrpc/client`, at the version of this package.

```js
import { createServer } from "@trevrpc/server";

import { Greeter } from "./gen/greeter_pb.js";

const server = createServer({ tls: { cert, key }, webTransport: true });
server.addService(Greeter, {
  sayHello: ({ name }) => ({ message: `hello, ${name}` }),
});
await server.listen({ port: 4433 });
```

The [JavaScript guide](https://trev.zip/llc/TrevRPC/wiki/JavaScript-Guide#server) covers servers, handlers, interceptors and the browser transports. With [`@trevrpc/effect`](https://www.npmjs.com/package/@trevrpc/effect), handlers can be [Effect](https://effect.website) effects and streams.

## Development

The server's code is in [`trevrpc-js`](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-js), as `@trevrpc/client/internal/server`, which this package exports; its tests are there too. `nix build .#trevrpc-js-server` installs this package against the client built from the checkout and loads it.
