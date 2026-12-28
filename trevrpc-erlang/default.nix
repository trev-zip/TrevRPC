{
  lib,
  callPackage,
  beamMinimal29Packages,
  zstdGolden,
  trevrpcProto,
  runCommand,
  writeText,
  # The runtime, a NIF, which the application loads from its priv directory.
  trevrpc-erlang-native,
}:
let
  # gleam.toml as the release publishes it: with the Hex packages that have the runtime for each
  # platform, which this build has in its priv directory instead. They can't be in the repository's
  # own gleam.toml, as Hex only has them once the release published them, nor be path dependencies,
  # for which flake-release would require any later version too: a library only works with the
  # modules it was built with.
  publishedGleamToml = writeText "gleam.toml" (
    builtins.replaceStrings
      [ "\n[dependencies]\n" ]
      [
        (
          "\n[dependencies]\n# The runtime, of which trevrpc_nif loads the one for its platform.\n"
          + lib.concatMapStrings (target: ''
            trevrpc_native_${target.platform} = "== ${trevrpc-erlang-native.version}"
          '') (import ./native/targets.nix)
        )
      ]
      (builtins.readFile ./gleam.toml)
  );
  inherit (beamMinimal29Packages) buildRebar3;
  lock = callPackage ./deps.nix { } ./rebar.lock;
  # The test check's script, which rebar3 runs with every dependency in _checkouts.
  checks = callPackage ./rebar3-checks.nix { } {
    name = "trevrpc";
    root = ../.;
    directory = ./.;
    hexCheckouts = lock.checkouts;
    nif = trevrpc-erlang-native;
  };
  # protoc-gen-trevrpc-erlang, protoc-gen-trevrpc-gleam and protoc-gen-trevrpc-elixir, which this
  # package provides like the other runtimes' packages provide their plugins. Each is an escript of
  # its own, built and tested in its own derivation.
  protocGen = callPackage ./protoc-gen-trevrpc-erlang { inherit trevrpcProto; };
  protocGenGleam = callPackage ./protoc-gen-trevrpc-gleam { inherit trevrpcProto; };
  protocGenElixir = callPackage ./protoc-gen-trevrpc-elixir { inherit trevrpcProto; };
in
(buildRebar3 (final: {
  name = "trevrpc";
  version = "1.14.1";

  # The application plus the compression dictionary its tests read. rebar3 leaves the Gleam binding's
  # sources alone; gleam.nix builds and tests them. The release publishes this source with gleam
  # publish.
  src =
    runCommand "source"
      {
        repository = lib.fileset.toSource {
          root = ../.;
          fileset = lib.fileset.unions [
            zstdGolden
            (lib.fileset.difference ./. (
              lib.fileset.unions [
                ./checks.nix
                ./default.nix
                ./deps.nix
                ./elp-lint.nix
                ./otp-plt.nix
                ./gleam.nix
                ./rebar3-checks.nix
                ./erlang_deps.py
                ./test_erlang_deps.py
                (lib.fileset.maybeMissing ./_build)
                (lib.fileset.maybeMissing ./build)
                (lib.fileset.maybeMissing ./test/greet)
                # the runtime of local builds
                (lib.fileset.maybeMissing ./priv)
                # the interop executable, the protoc plugins and the OpenTelemetry, protovalidate and
                # autocert packages, packages of their own
                ./interop
                ./protoc-gen-trevrpc-erlang
                ./protoc-gen-trevrpc-gleam
                ./protoc-gen-trevrpc-elixir
                ./opentelemetry
                ./protovalidate
                ./autocert
                ./native
              ]
            ))
          ];
        };
      }
      ''
        cp -R "$repository" "$out"
        chmod -R u+w "$out"
        install -m644 ${publishedGleamToml} "$out/trevrpc-erlang/gleam.toml"
      '';
  sourceRoot = "${final.src.name}/trevrpc-erlang";

  # The direct dependencies; the rest come with them.
  beamDeps = lock.direct;

  # The trevrpc-erlang-test check runs the tests.
  doCheck = false;

  postInstall = ''
    install -Dm755 -t $out/lib/erlang/lib/trevrpc-${final.version}/priv \
      ${trevrpc-erlang-native}/lib/trevrpc_nif.so
    mkdir -p $out/bin
    ln -s ${protocGen}/bin/protoc-gen-trevrpc-erlang $out/bin/protoc-gen-trevrpc-erlang
    ln -s ${protocGenGleam}/bin/protoc-gen-trevrpc-gleam $out/bin/protoc-gen-trevrpc-gleam
    ln -s ${protocGenElixir}/bin/protoc-gen-trevrpc-elixir $out/bin/protoc-gen-trevrpc-elixir
  '';

  meta = {
    mainProgram = "protoc-gen-trevrpc-erlang";
    description = "Erlang runtime and Gleam binding for TrevRPC, with Erlang, Gleam and Elixir codegen";
    license = lib.licenses.mit;
    homepage = "https://trev.zip/llc/TrevRPC";
    downloadPage = "https://trev.zip/llc/TrevRPC/releases";
  };
})).overrideAttrs
  # buildRebar3 sets passthru itself. gleam is the same package built and tested by Gleam, as gleam
  # publish builds it for Hex.
  (
    previous: {
      passthru = previous.passthru // {
        inherit (checks) testScript;
        inherit
          protocGen
          protocGenGleam
          protocGenElixir
          ;
        gleam = callPackage ./gleam.nix {
          inherit (previous) version;
          inherit trevrpcProto trevrpc-erlang-native;
          protocGen = protocGenGleam;
        };
      };
    }
  )
