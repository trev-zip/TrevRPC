# The Nim programs, in the package of the runtime, whose dependencies are locked.
{
  lib,
  protobuf,
  trev,
  sources,
  protos,
  trevrpc-ffi,
}:
trev.libs.mkNimPackage {
  pname = "trevrpc-examples-nim";
  version = "0.0.0";

  src = lib.fileset.toSource {
    root = ../..;
    fileset = lib.fileset.unions [
      ../../proto/trevrpc
      ../../trevrpc-nim/config.nims
      ../../trevrpc-nim/nimble.lock
      ../../trevrpc-nim/src
      ../../trevrpc-nim/trevrpc.nimble
    ];
  };
  sourceRoot = "source/trevrpc-nim";

  # protoc, for the protos that they import.
  nativeBuildInputs = [ protobuf ];
  env.TREVRPC_FFI = trevrpc-ffi;

  buildPhase = ''
    runHook preBuild
    mkdir examples
    cp ${protos}/*.proto examples/
    for example in ${toString sources.names}; do
      for role in server client; do
        cp ${sources}/$example/$role.nim examples/''${example}_$role.nim
        nim c --hints:off --nimcache:build/$example-$role -o:"$out/bin/$example-$role" \
          examples/''${example}_$role.nim
      done
    done
    runHook postBuild
  '';
  doCheck = false;
  dontInstall = true;
}
