# trevrpc-build

Generates the services of [TrevRPC](https://trev.zip/llc/TrevRPC), an RPC framework like gRPC built on QUIC instead of HTTP/2, and the [`prost`](https://crates.io/crates/prost) messages they carry, from a Cargo build script. It compiles the protos in-process, so a build needs neither `protoc` nor a plugin.

```toml
[dependencies]
prost = "0.14"
trevrpc = "1.14.1"

[build-dependencies]
trevrpc-build = "1.14.1"
```

Generate the code in `build.rs`:

```rust,no_run
fn main() -> std::io::Result<()> {
    trevrpc_build::compile_protos(&["proto/greeter.proto"], &["proto"])
}
```

and include it, one file with the messages and services of each protobuf package:

```rust,ignore
pub mod greeter {
    include!(concat!(env!("OUT_DIR"), "/example.greeter.rs"));
}
```

`Config` has options, such as request validation, and takes a `prost_build::Config` for those of the messages:

```rust,no_run
fn main() -> std::io::Result<()> {
    let mut prost = trevrpc_build::prost_build::Config::new();
    prost.bytes(["."]);

    trevrpc_build::Config::new()
        .validate(true)
        .prost_config(prost)
        .compile_protos(&["proto/greeter.proto"], &["proto"])
}
```

- Schemas can import `trevrpc/options.proto`, for the `(trevrpc.method)` option, without an include path. `validate(true)` also needs `buf/validate/validate.proto` on an include path and the [`trevrpc-protovalidate`](https://crates.io/crates/trevrpc-protovalidate) crate, a dependency of which runs `protoc` as it builds: have it on `PATH` or name it in `PROTOC`.
- Messages that use well-known types need the `prost-types` crate.
- Only proto2 and proto3 files are supported. For editions files and [`buffa`](https://github.com/anthropics/buffa) messages, generate the services with the `generate_services` function of [`protoc-gen-trevrpc-rust`](https://crates.io/crates/protoc-gen-trevrpc-rust), or use [`trevrpc generate --rust`](https://trev.zip/llc/TrevRPC/src/branch/main/cli).

This crate and the runtime share one version: generate with the version of `trevrpc` you depend on. The generated code and the runtime are in the [Rust guide](https://trev.zip/llc/TrevRPC/wiki/Rust-Guide).
