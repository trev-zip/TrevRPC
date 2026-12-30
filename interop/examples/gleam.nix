# The Gleam programs, as a Gleam package on the runtime's.
{
  lib,
  beamMinimal29Packages,
  mkGleamPackage,
  runtimeShell,
  sources,
  bindings,
  trevrpc-erlang-native,
}:
let
  inherit (beamMinimal29Packages) erlang;
in
mkGleamPackage (final: {
  pname = "trevrpc-examples-gleam";
  version = "0.0.0";

  src = lib.fileset.toSource {
    root = ../..;
    fileset = lib.fileset.unions [
      ./gleam
      # trevrpc as Gleam builds it: its gleam.toml and sources.
      ../../trevrpc-erlang/gleam.toml
      ../../trevrpc-erlang/src
    ];
  };
  sourceRoot = "${final.src.name}/interop/examples/gleam";

  gleamLibrary = true;
  # The runtime needs Erlang/OTP 29.
  beamPackages = beamMinimal29Packages;
  doCheck = false;

  preBuild = ''
    chmod -R u+w ../../..
    install -Dm755 -t ../../../trevrpc-erlang/priv ${trevrpc-erlang-native}/lib/trevrpc_nif.so
    cp -R --no-preserve=mode ${bindings}/gleam src
    for example in ${toString sources.names}; do
      for role in server client; do
        cp ${sources}/$example/$role.gleam src/''${example}_$role.gleam
      done
    done
  '';

  installPhase = ''
    runHook preInstall
    mkdir -p "$out/bin" "$out/lib"
    cp -RL build/dev/erlang "$out/lib/examples"
    start='{ok, _} = application:ensure_all_started(trevrpc)'
    for example in ${toString sources.names}; do
      for role in server client; do
        {
          echo '#!${runtimeShell}'
          echo "exec ${lib.getExe' erlang "erl"} -noinput -pa $out/lib/examples/*/ebin -eval '$start," \
            "ok = public_key:cacerts_load(os:getenv(\"SSL_CERT_FILE\"))," \
            "''${example}_$role:main(), halt().'"
        } > "$out/bin/$example-$role"
      done
    done
    chmod +x "$out"/bin/*
    runHook postInstall
  '';
})
