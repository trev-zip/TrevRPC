# The bindings that `trevrpc generate` makes of the protos as the website shows them, a directory for
# each language of trevrpc.toml. Rust's come from a build script, and Nim's from its compiler.
{
  lib,
  runCommand,
  python314,
  trev,
  protoc-gen-go,
  protos,
  trevrpc-cli,
  trevrpc-erlang,
  trevrpc-go,
  trevrpc-js,
  trevrpc-kotlin,
  trevrpc-py,
  trevrpc-swift,
}:
let
  # protoc-gen-py, of the protobuf-py that the plugin is locked at.
  pythonPlugins = trev.libs.mkUvEnv {
    src = ../../trevrpc-py/protoc-gen-trevrpc-py;
    python = python314;
    groups = [ "dev" ];
  };
  plugins = {
    go = lib.getExe protoc-gen-go;
    trevrpc-go = lib.getExe trevrpc-go;
    trevrpc-js = lib.getExe trevrpc-js.protocGen;
    py = "${pythonPlugins}/bin/protoc-gen-py";
    trevrpc-py = lib.getExe trevrpc-py.protocGen;
    trevrpc-kotlin = lib.getExe trevrpc-kotlin;
    swift = "${trevrpc-swift}/bin/protoc-gen-swift";
    trevrpc-swift = "${trevrpc-swift}/bin/protoc-gen-trevrpc-swift";
    trevrpc-erlang = lib.getExe trevrpc-erlang.protocGen;
    trevrpc-elixir = lib.getExe' trevrpc-erlang.protocGenElixir "protoc-gen-trevrpc-elixir";
    trevrpc-gleam = lib.getExe trevrpc-erlang.protocGenGleam;
  };
in
runCommand "trevrpc-example-bindings" { nativeBuildInputs = [ trevrpc-cli ]; } ''
  export HOME=$TMPDIR
  cp -R --no-preserve=mode ${protos} proto
  cp ${./trevrpc.toml} trevrpc.toml
  trevrpc generate ${
    lib.concatStringsSep " " (
      lib.mapAttrsToList (name: path: "--plugin-path ${lib.escapeShellArg "${name}=${path}"}") plugins
    )
  }
  mv gen "$out"
''
