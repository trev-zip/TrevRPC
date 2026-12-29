# The Nim client and server, on trevrpc-rust (trevrpc-ffi), whose tests call each other and a server
# of trevrpc-ffi over loopback QUIC and QMux over TLS.
{
  lib,
  protobuf,
  trev,
  trevrpc-ffi,
}:
trev.libs.mkNimPackage {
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

  # The tests import protos.
  nativeCheckInputs = [ protobuf ];
  checkPhase = ''
    runHook preCheck
    nim test
    runHook postCheck
  '';
  __darwinAllowLocalNetworking = true;

  meta = {
    description = "A client and server for TrevRPC, a protobuf RPC framework over QUIC";
    homepage = "https://trev.zip/llc/TrevRPC";
    license = lib.licenses.mit;
  };
}
