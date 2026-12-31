# The Nim client and server, on trevrpc-rust (trevrpc-ffi), whose tests call each other and a server
# of trevrpc-ffi over loopback QUIC and QMux over TLS.
{
  lib,
  callPackage,
  curl,
  openssl,
  protobuf,
  trev,
  trevrpc-ffi,
}:
trev.libs.mkNimPackage (final: {
  pname = "trevrpc-nim";
  version = "1.14.1";

  src = lib.fileset.toSource {
    root = ../.;
    fileset = lib.fileset.unions [
      ../proto/trevrpc
      ./config.nims
      ./nimble.lock
      ./README.md
      ./src
      ./tests
      ./trevrpc.nimble
    ];
  };

  sourceRoot = "source/trevrpc-nim";

  nimCopySources = true;
  # The tests compile both kinds of builds.
  nimRelease = false;
  env.TREVRPC_FFI = trevrpc-ffi;

  # The tests import protos, make HTTP requests, and make certificates and look at those of servers.
  nativeCheckInputs = [
    curl
    openssl
    protobuf
  ];
  checkPhase = ''
    runHook preCheck
    nim test
    runHook postCheck
  '';
  __darwinAllowLocalNetworking = true;

  postInstall = ''
    mkdir -p "$out/bin"
    ln -s ${final.passthru.protocGen}/bin/* "$out/bin/"
  '';

  # The plugins of protoc, which this package provides as the other runtimes' packages provide theirs.
  passthru.protocGen = callPackage ./protoc-gen.nix { inherit (final) version; };

  # The tests as programs for Windows, which Wine runs.
  passthru.windows = callPackage ./windows.nix {
    trevrpc-nim = final.finalPackage;
    trevrpc-ffi = trevrpc-ffi.x86_64-w64-mingw32;
  };

  meta = {
    mainProgram = "protoc-gen-trevrpc-nim";
    description = "A client, server and code generator for TrevRPC, a protobuf RPC framework over QUIC";
    homepage = "https://trev.zip/llc/TrevRPC";
    license = lib.licenses.mit;
  };
})
