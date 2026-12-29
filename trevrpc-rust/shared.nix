# trevrpc-rust as the checks have it: the package, with the libraries that the other languages'
# runtimes load as further outputs, which look like the packages that build each of them. Building the
# workspace builds them all, so one build serves every check, and a change to trevrpc-rust compiles it
# once instead of once for each runtime.
#
# What is released are the packages trevrpc-erlang-native, trevrpc-js-addon, trevrpc-kotlin-native,
# trevrpc-py-native, trevrpc-swift-native and trevrpc-nim-native, which build their library on its own
# for each platform, all but Python's with link-time optimization. The output of the latter is ffi, which
# is trevrpc-ffi's too.
{
  lib,
  stdenv,
  trevrpc-rust,
}:
let
  # The platform by Swift's triple.
  swiftTriple =
    let
      inherit (stdenv.hostPlatform) isDarwin parsed;
    in
    if isDarwin then "arm64-apple-macosx" else "${parsed.cpu.name}-unknown-linux-gnu";
in
trevrpc-rust.overrideAttrs (previous: {
  # Without the crate's own tests, which nothing here builds, so that a change to them only runs the
  # trevrpc-rust checks again.
  src = lib.cleanSourceWith {
    inherit (previous) src;
    filter = path: _: path != toString ./tests;
  };

  cargoBuildFlags = previous.cargoBuildFlags ++ [
    "--features=trevrpc-ffi/test-server,trevrpc-pyo3/test-server"
  ];

  outputs = [
    "out"
    "erlang"
    "ffi"
    "javascript"
    "kotlin"
    "python"
    "swift"
  ];
  # The headers stay with their libraries instead of moving to the package's own output.
  moveToDev = false;

  postInstall = ''
    # The library of a crate, whose name depends on the platform.
    library() {
      find target -maxdepth 3 -path '*/release/*' \( -name "lib$1.so" -o -name "lib$1.dylib" \) \
        | head -n1
    }
    install -Dm755 "$(library trevrpc_nif)" "$erlang/lib/trevrpc_nif.so"
    install -Dm755 -t "$ffi/lib" "$(library trevrpc_ffi)"
    install -Dm644 -t "$ffi/lib" \
      "$(find target -maxdepth 3 -path '*/release/libtrevrpc_ffi.a' | head -n1)"
    install -Dm755 -t "$ffi/libexec" \
      "$(find target -maxdepth 3 -path '*/release/test_ffi_client' | head -n1)"
    cp -R crates/trevrpc-ffi/include "$ffi/include"
    install -Dm755 "$(library trevrpc_napi)" "$javascript/lib/trevrpc.node"
    install -Dm755 -t "$kotlin/lib" "$(library trevrpc_jni)"
    install -Dm755 "$(library _native)" "$python/lib/_native.abi3.so"
    install -Dm755 -t "$python/libexec" \
      "$(find target -maxdepth 3 -path '*/release/test_server' | head -n1)"
    install -Dm644 -t "$swift/${swiftTriple}" \
      "$(find target -maxdepth 3 -path '*/release/libtrevrpc_swift.a' | head -n1)"
    cp -R crates/trevrpc-swift/include "$swift/include"
  '';

  # trevrpc-swift-native's, which trevrpc-swift/native reads.
  passthru = (previous.passthru or { }) // {
    triples = [ swiftTriple ];
  };
})
