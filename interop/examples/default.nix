# trevrpc-interop-examples, which runs the website's example programs (web/sections/languages/examples)
# against each other: run_examples.py with each language's programs, built from the bindings that the
# protos on the page give, and with the runtimes of this repository.
{
  lib,
  callPackage,
  erlang,
  trevrpc-cli,
  trevrpc-erlang,
  trevrpc-erlang-native,
  trevrpc-ffi,
  trevrpc-go,
  trevrpc-js,
  trevrpc-js-native,
  trevrpc-kotlin,
  trevrpc-kotlin-native,
  trevrpc-py,
  trevrpc-rust,
  trevrpc-swift,
}:
let
  sources = callPackage ./sources.nix { };
  bindings = callPackage ./bindings.nix {
    inherit (sources) protos;
    inherit
      trevrpc-cli
      trevrpc-erlang
      trevrpc-go
      trevrpc-js
      trevrpc-kotlin
      trevrpc-py
      trevrpc-swift
      ;
  };
  beam = erlang.callPackage ./beam.nix { inherit sources bindings trevrpc-erlang; };

  languages = {
    inherit (beam) elixir erlang;
    gleam = erlang.callPackage ./gleam.nix {
      sources = sources.gleam;
      inherit bindings trevrpc-erlang-native;
    };
    go = callPackage ./go.nix {
      sources = sources.go;
      inherit bindings trevrpc-go;
    };
    kotlin = callPackage ./kotlin.nix {
      sources = sources.kotlin;
      inherit bindings trevrpc-kotlin trevrpc-kotlin-native;
    };
    nim = callPackage ./nim.nix {
      sources = sources.nim;
      inherit (sources) protos;
      inherit trevrpc-ffi;
    };
    python = callPackage ./python.nix {
      sources = sources.python;
      inherit bindings trevrpc-py;
    };
    rust = callPackage ./rust.nix {
      sources = sources.rust;
      inherit (sources) protos;
      inherit trevrpc-rust;
    };
    swift = callPackage ./swift.nix {
      sources = sources.swift;
      inherit bindings trevrpc-swift;
    };
    typescript = callPackage ./typescript.nix {
      sources = sources.typescript;
      inherit bindings trevrpc-js trevrpc-js-native;
    };
  };
in
(callPackage ../runner.nix {
  name = "trevrpc-interop-examples";
  script = "interop/run_examples.py";
  # The virtual machines of Erlang, Elixir and Gleam share the CPUs with other builds.
  env = erlang.erlangBuildEnv;
  defaults =
    let
      named = lib.mapAttrsToList (name: directory: "${name}=${directory}");
    in
    {
      server = named (
        lib.mapAttrs (_: programs: "${programs}/bin") (
          lib.filterAttrs (name: _: sources.${name}.serves) languages
        )
      );
      client = named (lib.mapAttrs (_: programs: "${programs}/bin") languages);
      watched-server = "${languages.go}/libexec";
    };
}).overrideAttrs
  {
    passthru = { inherit sources bindings languages; };
    # The runner reads /proc/net to see which ports a server has.
    meta.platforms = lib.platforms.linux;
  }
