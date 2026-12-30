# The Erlang and Elixir programs, compiled with warnings as errors.
{
  lib,
  stdenvNoCC,
  beamMinimal29Packages,
  erlangBuildEnv,
  runtimeShell,
  # The programs of both.
  sources,
  bindings,
  trevrpc-erlang,
}:
let
  inherit (beamMinimal29Packages) elixir erlang;
  closure = deps: lib.unique (lib.concatMap (dep: [ dep ] ++ closure (dep.beamDeps or [ ])) deps);
  libraries = lib.concatMapStringsSep ":" (dep: "${dep}/lib/erlang/lib") (closure [ trevrpc-erlang ]);

  names = toString sources.erlang.names;

  build =
    language: script:
    stdenvNoCC.mkDerivation {
      name = "trevrpc-examples-${language}";
      dontUnpack = true;
      nativeBuildInputs = [
        erlang
        elixir
      ];
      env = erlangBuildEnv // {
        ERL_LIBS = libraries;
        LANG = "C.UTF-8";
      };
      buildPhase = ''
        export HOME=$TMPDIR
        ebin=$out/lib/examples
        mkdir -p "$out/bin" "$ebin"
        # The modules of gpb export functions without specs.
        erlc +nowarn_missing_spec -o "$ebin" ${bindings}/${language}/*.erl
        ${script}
        chmod +x "$out"/bin/*
      '';
      dontInstall = true;
      dontFixup = true;
    };

  # A shell script $out/bin/$1 that runs the rest of its arguments.
  writeProgram = ''
    program() {
      local name=$1
      shift
      {
        echo '#!${runtimeShell}'
        echo 'export ERL_LIBS=${libraries} LANG=C.UTF-8'
        printf 'exec'
        printf ' %q' "$@"
        echo
      } > "$out/bin/$name"
    }
  '';
  # What the system's store of certificates is to the client.
  trust = ''public_key:cacerts_load(os:getenv("SSL_CERT_FILE"))'';
in
{
  erlang = build "erlang" ''
    for example in ${names}; do
      for role in server client; do
        cp ${sources.erlang}/$example/$role.erl ''${example}_$role.erl
      done
    done
    erlc -Wall -Werror -pa "$ebin" -o "$ebin" ./*_{server,client}.erl

    ${writeProgram}
    start='{ok, _} = application:ensure_all_started(trevrpc)'
    for example in ${names}; do
      # start_link/0 is for a supervisor, which this process stands in for.
      program $example-server ${lib.getExe' erlang "erl"} -noinput -pa "$ebin" \
        -eval "$start, {ok, _} = ''${example}_server:start_link(), receive after infinity -> ok end."
      program $example-client ${lib.getExe' erlang "erl"} -noinput -pa "$ebin" \
        -eval "$start, ok = ${
          lib.replaceStrings [ "\"" ] [ "\\\"" ] trust
        }, ''${example}_client:main(), halt()."
    done
  '';

  elixir = build "elixir" ''
    mkdir servers
    for example in ${names}; do
      cp ${sources.elixir}/$example/server.ex servers/$example.ex
      cp ${sources.elixir}/$example/client.exs "$ebin/$example.exs"
    done
    elixirc --warnings-as-errors -pa "$ebin" -o "$ebin" ${bindings}/elixir/*/v1/*.ex servers/*.ex

    ${writeProgram}
    start='{:ok, _} = Application.ensure_all_started(:trevrpc)'
    for example in ${names}; do
      program $example-server ${lib.getExe' elixir "elixir"} --erl -noinput -pa "$ebin" \
        -e "$start; {:ok, _} = ''${example^}Server.start_link(); Process.sleep(:infinity)"
      # Logger writes to the standard output.
      program $example-client ${lib.getExe' elixir "elixir"} -pa "$ebin" \
        -e "Logger.configure(level: :error); $start" \
        -e ':ok = :public_key.cacerts_load(System.fetch_env!("SSL_CERT_FILE"))' \
        -r "$ebin/$example.exs"
    done
  '';
}
