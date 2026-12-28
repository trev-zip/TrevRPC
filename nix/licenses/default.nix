# The licenses of what a released binary links statically: its Rust crates, by cargo-about, and the
# `components` that are none, of which it adds those that every binary has. The releases carry the file.
{
  stdenvNoCC,
  lib,
  writeText,
  rustPlatform,
  cargo,
  cargo-about,
  python3,
  windows,
}:
{
  # What the binary is called in the file, such as "The trevrpc executables contain".
  subject,
  name,
  # The build of the binary, from mkRustPackage, and the package in its workspace if not the
  # workspace's own.
  package,
  manifestPath ? "Cargo.toml",
  # cargo-about's settings.
  about,
  # The SPDX expressions of the binary, TrevRPC's own MIT included. The build checks them. GCC's
  # runtime libraries aren't in it, as their exception leaves the binary's terms open.
  expressions,
  # Each with a name, its SPDX licenses and their file, which preBuild may write.
  components ? [ ],
  # Whether the binary has the runtime libraries that a linker adds, as a program has and a static
  # library doesn't.
  toolchains ? true,
  preBuild ? "",
}:
let
  expression = lib.concatStringsSep " AND " expressions;

  # The workspace's manifests and lockfile alone, which mkRustPackage builds the dependencies with, so
  # that a change to its code doesn't collect them again. Its own crates have empty targets and the
  # version 0.0.0 there, but the file leaves them out.
  inherit (package.cargoArtifacts) src sourceRoot;

  # Files that aren't in the store are those that the build unpacks.
  every =
    components
    ++ [
      {
        name = "The Rust standard library";
        licenses = [ "MIT" ];
        file = ./rust.txt;
      }
    ]
    ++ lib.optionals toolchains [
      {
        name = "The GCC runtime libraries, on Linux and Windows";
        licenses = [ ];
        file = ./gcc.txt;
      }
      {
        name = "The MinGW-w64 runtime, on Windows";
        licenses = [
          "ZPL-2.1"
          "BSD-2-Clause"
          "ISC"
          "MIT"
        ];
        file = "mingw-w64.txt";
      }
      {
        name = "winpthreads, on Windows";
        licenses = [
          "MIT"
          "BSD-3-Clause"
        ];
        file = "winpthreads.txt";
      }
    ];
in
stdenvNoCC.mkDerivation {
  inherit
    name
    src
    sourceRoot
    preBuild
    ;
  cargoDeps = rustPlatform.importCargoLock { inherit (src) lockFileContents; };
  nativeBuildInputs = [
    rustPlatform.cargoSetupHook
    cargo
    cargo-about
    python3
  ];

  buildPhase = ''
    runHook preBuild
    tar -xOf ${windows.mingw_w64.src} --wildcards '*/COPYING.MinGW-w64-runtime.txt' >mingw-w64.txt
    tar -xOf ${windows.mingw_w64.src} --wildcards '*/winpthreads/COPYING' >winpthreads.txt
    cargo about generate --offline --locked --fail --manifest-path ${manifestPath} \
      --config ${about} --format json >crates.json
    python3 -I ${./licenses.py} THIRD-PARTY-LICENSES ${lib.escapeShellArg subject} \
      ${lib.escapeShellArg expression} crates.json ${writeText "components.json" (builtins.toJSON every)}
    runHook postBuild
  '';

  installPhase = ''
    runHook preInstall
    install -m 644 THIRD-PARTY-LICENSES "$out"
    runHook postInstall
  '';

  passthru = { inherit expression; };
}
