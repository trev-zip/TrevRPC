# trevrpc-interop-nim, the interop executable of trevrpc-nim, a package of its own so that a change to
# it does not run the library's tests again.
{
  lib,
  protobuf,
  trev,
  trevrpc-ffi,
}:
trev.libs.mkNimPackage {
  pname = "trevrpc-nim-interop";
  version = "1.14.1";

  src = lib.fileset.toSource {
    root = ../../.;
    fileset = lib.fileset.unions [
      ../../interop/proto
      ../../proto/trevrpc
      ../config.nims
      ../nimble.lock
      ../src
      ../trevrpc.nimble
      (lib.fileset.fileFilter (file: file.hasExt "nim") ./.)
    ];
  };

  sourceRoot = "source/trevrpc-nim";

  # protoc, for the protos that it imports.
  nativeBuildInputs = [ protobuf ];
  env.TREVRPC_FFI = trevrpc-ffi;

  # Not a program of the Nimble package.
  buildPhase = ''
    runHook preBuild
    nim c -d:release --hints:off --nimcache:build/cache -o:build/trevrpc-interop-nim \
      interop/trevrpc_interop.nim
    runHook postBuild
  '';

  # Of the benchmark client and the live frames; interop/ and bench/ run the executable.
  checkPhase = ''
    runHook preCheck
    nim c -r -d:release --hints:off --nimcache:build/test-cache -o:build/test_bench \
      interop/test_bench.nim
    runHook postCheck
  '';

  installPhase = ''
    runHook preInstall
    install -Dm755 -t "$out/bin" build/trevrpc-interop-nim
    runHook postInstall
  '';

  doInstallCheck = true;
  installCheckPhase = ''
    runHook preInstallCheck
    status=0
    "$out/bin/trevrpc-interop-nim" 2>usage || status=$?
    test "$status" -eq 2
    grep -q 'usage: trevrpc-interop-nim server' usage
    runHook postInstallCheck
  '';

  meta = {
    mainProgram = "trevrpc-interop-nim";
    description = "Interop and benchmark client and server of trevrpc-nim";
    license = lib.licenses.mit;
    platforms = lib.platforms.unix;
  };
}
