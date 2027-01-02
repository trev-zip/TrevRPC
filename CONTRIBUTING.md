# contributing

## requirements

- [nix](https://nixos.org/)

## getting started

```sh
nix develop
```

with [direnv](https://direnv.net/):

```sh
direnv allow
```

| directory         | contents                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| ----------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `trevrpc-go/`     | Go runtime and its [packages](trevrpc-go#packages): `qmux/`, `ratelimit/`, `oteltrevrpc/`, `protovalidatetrevrpc/`, `cmd/protoc-gen-trevrpc-go/`; the interop executable (`cmd/trevrpc-interop/`) and examples                                                                                                                                                                                                                                                                                                                        |
| `trevrpc-rust/`   | Rust crate and its [packages](trevrpc-rust#packages) in `crates/`: `protoc-gen-trevrpc-rust`, `trevrpc-build`, `trevrpc-opentelemetry`, `trevrpc-protovalidate`; the interop executable (`crates/trevrpc-interop/`), examples and benchmarks; the runtimes of Erlang (a NIF, `crates/trevrpc-nif/`), of the Python, Kotlin and Swift clients (`crates/trevrpc-pyo3/`, `crates/trevrpc-jni/`, `crates/trevrpc-swift/`) and of Node.js (`crates/trevrpc-napi/`), and the `trevrpc-ffi` prototype, which share `crates/trevrpc-binding/` |
| `trevrpc-js/`     | browser and Node.js client, Node.js server (`src/node/`) and its [packages](trevrpc-js#packages): `native/` (the addon, built from `trevrpc-rust/crates/trevrpc-napi`), `qmux/`, `zstd/` (with its WebAssembly crate in `zstd/wasm/`), `effect/`, `opentelemetry/`, `proto-import/`, `protovalidate/`, `protoc-gen-trevrpc-js/`; the browser interop runner (`interop-browser/`)                                                                                                                                                      |
| `trevrpc-kotlin/` | Android client and its [packages](trevrpc-kotlin#packages): `core/`, `protovalidate/`, `protovalidate-javalite/`, `protoc-gen-trevrpc-kotlin/`; the Android interop app (`interop-android/`)                                                                                                                                                                                                                                                                                                                                          |
| `trevrpc-erlang/` | Erlang runtime with its Gleam binding (`src/trevrpc/`) and its [packages](trevrpc-erlang#packages): `opentelemetry/`, `autocert/`, `protovalidate/`, `protoc-gen-trevrpc-erlang/`, `protoc-gen-trevrpc-gleam/`, `protoc-gen-trevrpc-elixir/`; the interop executable (`interop/`)                                                                                                                                                                                                                                                     |
| `trevrpc-py/`     | Python client and its [packages](trevrpc-py#installing): `protoc-gen-trevrpc-py/`; the interop client (`interop/`)                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `trevrpc-swift/`  | Swift client for iOS, also built and tested on Linux, on `trevrpc-rust/crates/trevrpc-swift` as a static library, and its [products](trevrpc-swift#products), with the plugin `protoc-gen-trevrpc-swift`; the interop client (`interop/`)                                                                                                                                                                                                                                                                                             |
| `trevrpc-nim/`    | early Nim client and server on `trevrpc-rust/crates/trevrpc-ffi`, the Rust ones behind a C ABI, with the plugin `protoc-gen-trevrpc-nim` (see its [README](trevrpc-nim/README.md))                                                                                                                                                                                                                                                                                                                                                    |
| `cli/`            | `trevrpc`, the code generator: compiles protos without protoc and runs every language's generators, the Rust ones built in and TrevRPC's `protoc-gen-trevrpc-*` plugins as protoc runs them                                                                                                                                                                                                                                                                                                                                           |
| `interop/`        | cross-runtime test suite, which also runs the website's example programs                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `bench/`          | load benchmarks and the grpc-go and connect-go baselines                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `proto/`          | the options that protos import (`trevrpc/options.proto`; see its [README](proto/README.md))                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `testdata/`       | wire, QMux, and zstd golden vectors shared by the runtimes                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `web/`            | the website: a static SolidJS site that animates how TrevRPC works, with figures from the wiki's benchmarks, served by static-web-server and released as a container image (see its [README](web/README.md))                                                                                                                                                                                                                                                                                                                          |
| `wiki/`           | the pages of the [project wiki](https://trev.zip/llc/TrevRPC/wiki), which the `wiki` workflow publishes when they reach `main`                                                                                                                                                                                                                                                                                                                                                                                                        |

### run

with [go](https://go.dev/):

```sh
cd trevrpc-go
go run ./examples/greeter_server
go run ./examples/greeter_client TrevRPC
```

with [cargo](https://doc.rust-lang.org/cargo/):

```sh
cd trevrpc-rust
cargo run --features dev-certificate --example greeter_server
cargo run --example greeter_client -- TrevRPC
```

### format

```sh
nix fmt
```

### check

`nix flake check` builds every package as the check `package_<name>`, and runs the repository-wide checks in `flake.nix` and each runtime's checks in its `checks.nix`, which are named after its directory: `lint` in `trevrpc-go/checks.nix` is `trevrpc-go-lint`.

```sh
nix flake check
```

It leaves out the cross builds that a release publishes: the Hex, npm, Maven, PyPI, Swift and Nim packages with a library or executable for each platform, of which it only tests the one for its own. Build those too after changing how they are built, and before a release:

```sh
flake-release --build releases.swift        # what the release workflow's swift job publishes
flake-release --build releases.x86_64-linux # what all of its jobs publish
```

[`nix/releases.nix`](nix/releases.nix) lists what each job publishes. A new package goes there too.

In the checks, the libraries that the Erlang, Node.js, Kotlin, Python, Swift and Nim runtimes run on all come from one build of `trevrpc-rust` ([`trevrpc-rust/shared.nix`](trevrpc-rust/shared.nix)), which `checkPackages` in `flake.nix` puts in their place. A release takes them from `trevrpc-erlang-native`, `trevrpc-js-addon`, `trevrpc-kotlin-native`, `trevrpc-py-native`, `trevrpc-swift-native` and `trevrpc-nim-native` instead, which `nix flake check` doesn't build, not even for its own platform. The commands above do, so run them after changing one of their `default.nix` too. The packages, such as `.#trevrpc-erlang-interop`, also have the released libraries, which are optimized for longer, so benchmark those.

The Go, Rust and rebar3 packages only build; their tests run in `test` checks of their own, such as `trevrpc-go-test`, `trevrpc-rust-test` and `trevrpc-erlang-test`, so that the interop and bench checks, which need only the executables, start without waiting for them. To run one:

```sh
nix build .#checks.x86_64-linux.trevrpc-rust-test
```

with [go](https://go.dev/) and [golangci-lint](https://golangci-lint.run/), in `trevrpc-go/`:

```sh
go test ./...
golangci-lint run ./...
```

with [cargo](https://doc.rust-lang.org/cargo/), in `trevrpc-rust/`:

```sh
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
```

and in `cli/`, whose tests compare it with the dev shell's `protoc`:

```sh
cargo test
cargo clippy --all-targets -- -D warnings
```

with [npm](https://docs.npmjs.com/) and [oxlint](https://oxc.rs/), in `trevrpc-js/`, then in `trevrpc-js/effect/`, `trevrpc-js/opentelemetry/`, `trevrpc-js/proto-import/`, `trevrpc-js/protovalidate/` and
`trevrpc-js/protoc-gen-trevrpc-js/` (whose codecs the tests of `trevrpc-js/` check, which generate code with it):

```sh
npm ci
npm run check
```

with [gradle](https://gradle.org/) and [ktlint](https://pinterest.github.io/ktlint/), in `trevrpc-kotlin/`:

```sh
./gradlew check
ktlint "**/src/**/*.kt" "**/*.gradle.kts"
```

with [rebar3](https://rebar3.org/) and [erlfmt](https://github.com/WhatsApp/erlfmt), in `trevrpc-erlang/`:

```sh
rebar3 eunit
rebar3 xref
rebar3 dialyzer
elp lint --no-connect --severity warning --path src   # and --path test; the Nix check fails on any diagnostic it prints
erlfmt --check rebar.config src/*.erl src/*.app.src test/*.erl
```

the same in `trevrpc-erlang/protoc-gen-trevrpc-erlang/`, `trevrpc-erlang/protoc-gen-trevrpc-gleam/` and
`trevrpc-erlang/protoc-gen-trevrpc-elixir/`, whose tests also need `protoc`. The Gleam plugin's fixture,
`test/gleam/test.sh`, generates Gleam code from its protos and runs it, and needs `gleam` too
(`nix shell nixpkgs#gleam`); the `trevrpc-erlang-protoc-gen-gleam` check runs it. The Elixir plugin's fixture,
`test/elixir/test.sh`, generates Elixir code and runs an Elixir server and client through it with `mix test`, and
needs Elixir too (`nix shell nixpkgs#beam29Packages.elixir`); the `trevrpc-erlang-protoc-gen-elixir` check runs it.
`trevrpc-erlang/gleam-test.sh` generates the Gleam binding's test service and runs its tests, a Gleam server and
client on loopback; `nix build .#trevrpc-erlang.gleam` runs it, and `nix fmt` formats Gleam with `gleam format`. The Erlang interop
executable runs on bindings generated from `interop/proto`, kept in `trevrpc-erlang/interop/src/generated`;
after changing the plugin or those protos, regenerate them with `protoc` on the PATH:

```sh
trevrpc-erlang/interop/generate.sh
```

the Erlang runtime's Hex dependencies are declared in `trevrpc-erlang/gleam.toml` and locked in its `manifest.toml`,
which Renovate updates. Renovate then runs `nix run .#sync-erlang-deps -- NAME@VERSION` for the package it updated.
That first runs `gleam deps update` in every Gleam package whose `manifest.toml` locks NAME (the runtime, `protovalidate/`,
`opentelemetry/`, `protoc-gen-trevrpc-erlang/` and `interop/examples/gleam/`), unlocking the packages that depend on NAME as well where NAME alone
can't move, and fails when a manifest still locks a version older than VERSION. It then copies the locks into rebar3's
files: `rebar.config`, `rebar.lock`, the interop executable's `rebar.lock`, and `protoc-gen-trevrpc-erlang`'s from its
own `gleam.toml` and `manifest.toml`, whose `gpb` `protoc-gen-trevrpc-gleam` and `protoc-gen-trevrpc-elixir` follow.
Last, it builds the Erlang plugin from those files and regenerates the interop bindings with it, as a gpb update changes
them. Run it without arguments after changing those by hand. The `trevrpc-erlang-deps` check fails when rebar3's files
drift from the Gleam ones, or when the `manifest.toml` of `protovalidate/`, `opentelemetry/` or `interop/examples/gleam/` locks one of the runtime's
packages at another version than the runtime's.

with [ruff](https://docs.astral.sh/ruff/) and [pyrefly](https://pyrefly.org/), from the repository root, over the interop and bench
harnesses and the other Python scripts. `bench/` and `trevrpc-kotlin/interop-android/` import `interop/`'s harness, so they have
their own `pyrefly.toml`, which pyrefly uses only for the files it is given: a bare `pyrefly check` skips them, and the
`python-lint` check runs both:

```sh
ruff check
ruff format --check
pyrefly check --min-severity warn
pyrefly check --min-severity warn bench trevrpc-kotlin/interop-android
```

with [uv](https://docs.astral.sh/uv/) and [pyrefly](https://pyrefly.org/), in `trevrpc-py/`, where
pyrefly is strict over the runtime, its tests, the interop client and `protoc-gen-trevrpc-py`:

```sh
uv sync
uv run pytest
pyrefly check --min-severity warn --python-interpreter-path .venv/bin/python
```

the Python interop client runs on bindings generated from `interop/proto` with `protoc-gen-py` and
`protoc-gen-trevrpc-py`, kept in `trevrpc-py/interop/gen`; after changing the plugin or those protos, run `uv sync` in
`trevrpc-py/protoc-gen-trevrpc-py/` and regenerate them with `protoc` on the PATH:

```sh
trevrpc-py/interop/generate.sh
```

it also refreshes the plugin's `_options_pb.py`, and leaves the plugins' versions out of the headers so that a
release or a `protoc-gen-py` update doesn't make the bindings stale; the `trevrpc-py-generated` check compares both

the release publishes `trevrpc` as the wheels of `.#trevrpc-py-wheels`, one for each platform that `trevrpc-py-native`
is built for, and builds the distributions of `protoc-gen-trevrpc-py` from its Nix source, not from its build output. The
`trevrpc-py-wheels` check installs and loads the wheel for Linux on x86-64, and the `trevrpc-py-release` check builds the
plugin's distributions as the release does and checks what PyPI gets: `twine check --strict`, the version it shares with
the runtime, its entry point, and no tests. Run them after changing a package's files or metadata:

```sh
nix build .#checks.x86_64-linux.trevrpc-py-wheels .#checks.x86_64-linux.trevrpc-py-release
```

with [swift](https://www.swift.org/), in `trevrpc-swift/`, whose tests call a server in Rust (see its
[README](trevrpc-swift/README.md#developing)). Run `build-native.sh` first, and again after changing `trevrpc-rust/`:

```sh
./build-native.sh
(cd ../trevrpc-rust && cargo build --release -p trevrpc-pyo3 --features test-server)
export TREVRPC_TEST_SERVER=$PWD/../trevrpc-rust/target/release/test_server
SWT_SWIFT_ERROR_BACKTRACING_ENABLED=0 swift test
```

with [nim](https://nim-lang.org/), [nimble](https://github.com/nim-lang/nimble) and [nph](https://github.com/arnetheduck/nph), in `trevrpc-nim/`, whose tests use the library
that cargo builds (see its [README](trevrpc-nim/README.md#tests)):

```sh
cargo build --manifest-path ../trevrpc-rust/Cargo.toml -p trevrpc-ffi --features test-server
nimble setup
nim test
nph --check src tests interop config.nims trevrpc.nimble
for source in src/trevrpc.nim src/trevrpc/protovalidate.nim src/protoc_gen_trevrpc_nim.nim tests/acme.nim tests/authorizers.nim tests/bearer.nim tests/certificates.nim tests/client.nim tests/http.nim tests/metrics.nim tests/ratelimit.nim tests/server.nim tests/threads.nim; do
  nim check --hints:off --styleCheck:usages --styleCheck:error "$source"
done
```

the `nim` workflow runs these tests on macOS, and under Wine as programs for Windows, weekly and on demand. After changing what depends on the system, run them for Windows on Linux, and for macOS on a Mac:

```sh
nix build .#trevrpc-nim.windows
nix build .#checks.aarch64-darwin.package_trevrpc-nim
```

with the cross-runtime [interop](interop) suite:

```sh
nix run .#trevrpc-interop
```

The code generator in `cli/` links libprotoc through the `libprotoc` crate in `cli/libprotoc/`, whose build finds it with pkg-config (both are in the dev shell), and carries the well-known types of that same protobuf, so updating nixpkgs' protobuf updates both.

The CLI runs TrevRPC's Go, JavaScript, Kotlin, Python, Swift, Erlang, Gleam, Elixir and Nim plugins as protoc runs them
(only the Rust generators are built in), and tests each on the protos of `cli/tests/<language>`: a change to a plugin's
output needs its changed output written into `cli/tests/<language>/expected`, but for the modules gpb writes for the
Erlang family, which are kept as their first attribute alone. The `trevrpc-cli-test` check runs each plugin's test; to
do it locally, for the Python plugin for example:

```sh
plugin=$(nix build --no-link --print-out-paths .#trevrpc-py.protocGen)/bin/protoc-gen-trevrpc-py
(cd cli && TREVRPC_PY_PLUGIN=$plugin cargo test -p trevrpc-cli --test py_generator -- --ignored)
(cd cli && TREVRPC_PY_PLUGIN=$plugin TREVRPC_BLESS=1 cargo test -p trevrpc-cli --test py_generator -- --ignored)
```

The other plugins are `.#trevrpc-go`, `.#trevrpc-js.protocGen`, `.#trevrpc-kotlin`, `.#trevrpc-swift`,
`.#trevrpc-erlang.protocGen`, `.#trevrpc-erlang.protocGenGleam`, `.#trevrpc-erlang.protocGenElixir` and `.#trevrpc-nim.protocGen`, with
`TREVRPC_GO_PLUGIN`, `TREVRPC_JS_PLUGIN`, `TREVRPC_KOTLIN_PLUGIN`, `TREVRPC_SWIFT_PLUGIN`, `TREVRPC_ERLANG_PLUGIN`,
`TREVRPC_GLEAM_PLUGIN`, `TREVRPC_ELIXIR_PLUGIN` and `TREVRPC_NIM_PLUGIN`.

### build

```sh
nix build .#trevrpc-go
nix build .#trevrpc-rust
nix build .#trevrpc-js
nix build .#trevrpc-js-effect
nix build .#trevrpc-js-opentelemetry
nix build .#trevrpc-js-proto-import
nix build .#trevrpc-js-protovalidate
nix build .#trevrpc-js-interop
nix build .#trevrpc-kotlin
nix build .#trevrpc-erlang
nix build .#trevrpc-erlang-interop
nix build .#trevrpc-erlang.gleam
nix build .#trevrpc-py
nix build .#trevrpc-py-interop
nix build .#trevrpc-swift
nix build .#trevrpc-nim
nix build .#trevrpc-nim-interop
```

### release

with [bumper](https://trev.zip/llc/bumper):

```sh
bumper
```

releases are automatically created per runtime for [significant](https://www.conventionalcommits.org/en/v1.0.0/#summary) changes
