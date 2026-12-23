# trevrpc-build

Generates the services of [TrevRPC](https://trev.zip/llc/TrevRPC), an RPC framework like gRPC built on QUIC instead of HTTP/2, and the [`prost`](https://crates.io/crates/prost) or [`buffa`](https://github.com/anthropics/buffa) messages they carry, from a Cargo build script. It compiles the protos in-process, so a build needs neither `protoc` nor a plugin.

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

## `buffa` messages and editions files

The `buffa` feature generates `buffa` messages instead, for code that depends on `buffa`, on `buffa-types` for well-known types, and on `trevrpc` with its `buffa` feature:

```rust,ignore
fn main() -> std::io::Result<()> {
    trevrpc_build::Config::new()
        .buffa_config(trevrpc_build::buffa_codegen::CodeGenConfig::default())
        .compile_protos(&["proto/greeter.proto"], &["proto"])
}
```

- `views(true)` decodes messages as zero-copy views.
- `protoc(true)` compiles the protos with `protoc`, from `PROTOC` or `PATH`. Editions files need it, and `buffa` messages, as `prost` and the in-process compiler read only proto2 and proto3.

This crate and the runtime share one version: generate with the version of `trevrpc` you depend on. The generated code and the runtime are in the [Rust guide](https://trev.zip/llc/TrevRPC/wiki/Rust-Guide).
