# trevrpc

`trevrpc` generates [TrevRPC](https://trev.zip/llc/TrevRPC) services and protobuf messages for every TrevRPC language from `.proto` files, without protoc or buf. TrevRPC is an RPC framework like gRPC, built on QUIC instead of HTTP/2.

Install it from npm, as `@trevrpc/cli`, or from PyPI, as `trevrpc-cli`:

```sh
npm install --save-dev @trevrpc/cli # then npx trevrpc
uv tool install trevrpc-cli         # or pipx install trevrpc-cli
```

```sh
trevrpc init                           # writes a trevrpc.toml for the repository
trevrpc generate                       # generates what trevrpc.toml says
trevrpc generate --go gen proto        # or what the command line does
trevrpc watch                          # generates again whenever a proto changes
```

Both packages carry the same native executable, for Linux on x86-64 and ARM64, macOS 14 or later on Apple silicon, and Windows on x86-64. It links protobuf's own compiler, libprotoc, so it needs no protoc. Rust's generators are built in; those of the other languages are found in the project, or installed when they are missing.

The [documentation](https://trev.zip/llc/TrevRPC/src/branch/main/cli) covers `trevrpc.toml`, each language's options, dependencies on Buf Schema Registry modules and git repositories, and the other ways to install `trevrpc`.

> **Versioning:** the CLI has a version of its own, apart from the version that the TrevRPC runtimes share.
