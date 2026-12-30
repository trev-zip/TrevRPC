# What each job of the release workflow publishes, from x86_64-linux: the flake's releases. The names of
# the packages in a group only identify them, and flake-release publishes what a package depends on
# before it. That it builds, `flake-release --build releases.x86_64-linux` checks before a release.
{ packages, images }:
{
  erlang = {
    inherit (packages)
      trevrpc-erlang
      trevrpc-erlang-autocert
      trevrpc-erlang-otel
      trevrpc-erlang-protoc-gen-elixir
      trevrpc-erlang-protoc-gen-erlang
      trevrpc-erlang-protoc-gen-gleam
      trevrpc-erlang-protovalidate
      ;
    trevrpc-erlang-platforms = {
      inherit (packages.trevrpc-erlang-platforms)
        linux_aarch64
        linux_musl_aarch64
        linux_musl_x86_64
        linux_x86_64
        macos_aarch64
        windows_x86_64
        ;
    };
  };
  go = {
    inherit (packages)
      trevrpc-go
      trevrpc-go-otel
      trevrpc-go-protovalidate
      trevrpc-go-qmux
      ;
  };
  js = {
    inherit (packages)
      trevrpc-js
      trevrpc-js-effect
      trevrpc-js-native
      trevrpc-js-opentelemetry
      trevrpc-js-proto-import
      trevrpc-js-protovalidate
      trevrpc-js-qmux
      trevrpc-js-zstd
      ;
    trevrpc-js-native-platforms = packages.trevrpc-js-native.platforms;
    trevrpc-js-protoc-gen = packages.trevrpc-js.protocGen;
  };
  # core first, which the POMs of the others require: flake-release goes by their names, as
  # it doesn't know the dependencies of Gradle builds.
  kotlin = {
    inherit (packages) trevrpc-kotlin;
    trevrpc-kotlin-protovalidate = packages.trevrpc-kotlin.protovalidate;
    trevrpc-kotlin-protovalidate-javalite = packages.trevrpc-kotlin.protovalidate-javalite;
  };
  nim = { inherit (packages) trevrpc-nim-release; };
  python = {
    inherit (packages) trevrpc-py-wheels;
    trevrpc-py-protoc-gen = packages.trevrpc-py.protocGen;
  };
  rust = {
    inherit (packages)
      trevrpc-cli-libprotoc
      trevrpc-rust
      trevrpc-rust-build
      trevrpc-rust-otel
      trevrpc-rust-protoc-gen
      trevrpc-rust-protovalidate
      ;
  };
  swift = { inherit (packages) trevrpc-swift-release; };
  cli = {
    inherit (packages) trevrpc-cli-npm trevrpc-cli-pypi;
    trevrpc-cli = {
      inherit (packages.trevrpc-cli)
        aarch64-unknown-linux-musl
        arm64-apple-darwin
        x86_64-unknown-linux-musl
        x86_64-w64-mingw32
        ;
    };
    trevrpc-cli-npm-platforms = {
      inherit (packages.trevrpc-cli-npm)
        darwin-arm64
        linux-arm64
        linux-x64
        win32-x64
        ;
    };
  };
  web.trevrpc-web = {
    inherit (images.trevrpc-web)
      aarch64-unknown-linux-musl
      x86_64-unknown-linux-musl
      ;
  };
}
