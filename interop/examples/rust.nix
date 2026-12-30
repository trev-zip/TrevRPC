# The Rust programs, as a crate in the workspace of the runtime, whose dependencies are vendored and
# built.
{
  trevrpc-rust,
  sources,
  protos,
}:
trevrpc-rust.overrideAttrs {
  name = "trevrpc-examples-rust";
  outputs = [ "out" ];

  buildPhase = ''
    runHook preBuild

    crate=crates/website-examples
    mkdir -p $crate/proto $crate/src/bin
    cp ${./rust/Cargo.toml} $crate/Cargo.toml
    cp ${./rust/build.rs} $crate/build.rs
    cp ${protos}/*.proto $crate/proto/
    for example in ${toString sources.names}; do
      for role in server client; do
        cp ${sources}/$example/$role.rs $crate/src/bin/$example-$role.rs
      done
    done
    substituteInPlace Cargo.toml \
      --replace-fail '  "crates/ring-rind",' $'  "crates/ring-rind",\n  "crates/website-examples",'
    cargo build --offline -p website-examples

    mkdir -p "$out/bin"
    for example in ${toString sources.names}; do
      for role in server client; do
        cp "$(find target -maxdepth 3 -path "*/debug/$example-$role")" "$out/bin/"
      done
    done

    runHook postBuild
  '';
  installPhase = "true";
  postInstall = "";
  doInstallCheck = false;
}
