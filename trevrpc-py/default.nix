# The Python client, with its runtime from trevrpc-rust (trevrpc-py-native), which pytest checks
# against a test server over loopback QUIC and QMux over TLS.
{
  callPackage,
  lib,
  trev,
  protobuf,
  python314,
  trevrpc-py-native,
}:
let
  # protoc-gen-trevrpc-py, which this package provides like the other runtimes' packages provide
  # their plugins. It is a PyPI package of its own, which the release publishes from
  # `.#trevrpc-py.protocGen`, and this one from its wheels, `.#trevrpc-py-wheels`.
  protocGen = callPackage ./protoc-gen-trevrpc-py { };
in
trev.libs.mkUvPackage {
  src = lib.fileset.toSource {
    root = ./.;
    fileset = lib.fileset.unions [
      ./LICENSE
      ./README.md
      ./pyproject.toml
      ./uv.lock
      ./src
      ./tests
    ];
  };
  python = python314;
  groups = [ "dev" ];
  # trevrpc.protovalidate's dependency, for the interop client's bench, which checks requests on
  # the client with --client-validation on, as an application with the extra does.
  extras = [ "protovalidate" ];

  postPatch = ''
    install -m644 ${trevrpc-py-native}/lib/_native.abi3.so src/trevrpc/_native.abi3.so
  '';

  env.TREVRPC_TEST_SERVER = "${trevrpc-py-native}/libexec/test_server";

  postInstall = ''
    ln -s ${protocGen}/bin/protoc-gen-trevrpc-py "$out/bin/protoc-gen-trevrpc-py"
  '';

  # The plugin runs from the package and generates a client.
  doInstallCheck = true;
  nativeInstallCheckInputs = [ protobuf ];
  installCheckPhase = ''
    runHook preInstallCheck
    mkdir -p "$TMPDIR/proto" "$TMPDIR/generated"
    cat > "$TMPDIR/proto/echo.proto" <<'EOF'
    syntax = "proto3";
    package echo;
    message Message { string text = 1; }
    service Echo { rpc Say(Message) returns (Message); }
    EOF
    protoc --plugin=protoc-gen-trevrpc-py="$out/bin/protoc-gen-trevrpc-py" \
      --trevrpc-py_out="$TMPDIR/generated" --proto_path="$TMPDIR/proto" echo.proto
    test -s "$TMPDIR/generated/echo_trevrpc.py"
    runHook postInstallCheck
  '';

  passthru = { inherit protocGen; };

  meta = {
    mainProgram = "protoc-gen-trevrpc-py";
    description = "A client and code generator for TrevRPC, a protobuf RPC framework over QUIC";
    homepage = "https://trev.zip/llc/TrevRPC";
    license = lib.licenses.mit;
  };
}
