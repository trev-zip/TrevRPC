# protoc-gen-trevrpc-nim, and the protoc-gen-nim of the protobuf-nim that nimble.lock has, which writes
# the messages. They need neither the native library nor its tests, so trevrpc-nim, which provides
# them, isn't built for them.
{
  lib,
  protobuf,
  trev,
  version,
}:
trev.libs.mkNimPackage {
  pname = "protoc-gen-trevrpc-nim";
  inherit version;

  src = lib.fileset.toSource {
    root = ./.;
    fileset = lib.fileset.unions [
      ./nimble.lock
      ./src
      ./tests/installed/greet.proto
      ./trevrpc.nimble
    ];
  };

  # nixpkgs' builder doesn't know the namedBin of trevrpc.nimble.
  buildPhase = ''
    runHook preBuild
    nim c --hints:off "''${nimFlags[@]}" -o:build/protoc-gen-trevrpc-nim \
      src/protoc_gen_trevrpc_nim.nim
    # Outside this package, whose config.nims it doesn't get.
    nim c --hints:off -d:release --nimcache:build/messages -o:build/protoc-gen-nim \
      "$nimbleDeps/protobuf_nim/src/protoc_gen_nim.nim"
    runHook postBuild
  '';
  doCheck = false;

  installPhase = ''
    runHook preInstall
    install -Dm755 -t "$out/bin" build/protoc-gen-trevrpc-nim build/protoc-gen-nim
    runHook postInstall
  '';

  doInstallCheck = true;
  nativeInstallCheckInputs = [ protobuf ];
  installCheckPhase = ''
    runHook preInstallCheck
    test "$("$out/bin/protoc-gen-trevrpc-nim" --version)" = "protoc-gen-trevrpc-nim ${version}"
    mkdir generated
    PATH="$out/bin:$PATH" protoc --nim_out=generated --trevrpc-nim_out=generated \
      -Itests/installed -Isrc/trevrpc/protos greet.proto trevrpc/options.proto
    for generated in greet_pb greet_trevrpc trevrpc/options_pb; do
      test -s "generated/$generated.nim"
    done
    runHook postInstallCheck
  '';

  meta = {
    mainProgram = "protoc-gen-trevrpc-nim";
    description = "protoc plugin generating Nim code for TrevRPC services";
    homepage = "https://trev.zip/llc/TrevRPC";
    license = lib.licenses.mit;
  };
}
