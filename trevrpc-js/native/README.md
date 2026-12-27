# @trevrpc/native

The addon that runs [`@trevrpc/client`](https://www.npmjs.com/package/@trevrpc/client) in Node.js: [TrevRPC](https://trev.zip/llc/TrevRPC)'s Rust client and server, [`trevrpc-rust`](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-rust), behind [Node-API](https://nodejs.org/api/n-api.html). It is an optional dependency of `@trevrpc/client`, which npm installs with it, and a dependency of [`@trevrpc/server`](https://www.npmjs.com/package/@trevrpc/server), and has no API of its own: use those, whose [guide](https://trev.zip/llc/TrevRPC/wiki/JavaScript-Guide) covers clients and servers in Node.js.

The addon itself is in a package for each platform, of which npm installs the one that fits:

| Platform             | Package                            | Needs                    |
| -------------------- | ---------------------------------- | ------------------------ |
| Linux x64, glibc     | `@trevrpc/native-linux-x64-gnu`    | glibc 2.34 or later      |
| Linux arm64, glibc   | `@trevrpc/native-linux-arm64-gnu`  | glibc 2.34 or later      |
| Linux x64, musl      | `@trevrpc/native-linux-x64-musl`   | musl 1.2, such as Alpine |
| Linux arm64, musl    | `@trevrpc/native-linux-arm64-musl` | musl 1.2, such as Alpine |
| macOS, Apple silicon | `@trevrpc/native-darwin-arm64`     | macOS 14 or later        |
| Windows x64          | `@trevrpc/native-win32-x64`        | Windows 10 or later      |

`TREVRPC_NATIVE` names another build of the addon to load instead, and `TREVRPC_WORKER_THREADS` how many threads carry the connections of the process, 2 by default.

## Development

The addon is the crate [`trevrpc-napi`](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-rust/crates/trevrpc-napi). A checkout loads the one next to this file:

```sh
cargo build --release --manifest-path ../../trevrpc-rust/Cargo.toml -p trevrpc-napi
cp ../../trevrpc-rust/target/release/libtrevrpc_napi.so trevrpc.node
```

On macOS the library is `libtrevrpc_napi.dylib`. `.#trevrpc-js-native` builds this package with it, and `.#trevrpc-js-native.platforms.<platform>` those of the platforms.
