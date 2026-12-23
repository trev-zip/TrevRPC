# The licenses of what trevrpc's released executables link statically, on every platform: the crates,
# by cargo-about, and the C and C++ libraries. The executables' archives and packages carry the file.
{
  lib,
  stdenvNoCC,
  writeText,
  rustPlatform,
  cargo,
  cargo-about,
  python3,
  abseil-cpp,
  musl,
  protobuf,
  windows,
  # trevrpc-cli's.
  src,
  sourceRoot,
}:
let
  # The SPDX expression of the executables, TrevRPC's own MIT included. The build checks it. GCC's
  # runtime libraries aren't in it, as their exception leaves the executables' terms open.
  expression = lib.concatStringsSep " AND " [
    "MIT"
    "Apache-2.0"
    "BSD-2-Clause"
    "BSD-3-Clause"
    "BSL-1.0"
    "CC0-1.0"
    "CDLA-Permissive-2.0"
    "ISC"
    "Unicode-3.0"
    "Unicode-DFS-2016"
    "ZPL-2.1"
    "Zlib"
  ];

  # Files that aren't in the store are those that the build unpacks.
  components = [
    {
      name = "Protocol Buffers";
      licenses = [ "BSD-3-Clause" ];
      file = "${protobuf.src}/LICENSE";
    }
    {
      name = "utf8_range, in Protocol Buffers";
      licenses = [ "MIT" ];
      file = "${protobuf.src}/third_party/utf8_range/LICENSE";
    }
    {
      name = "Abseil";
      licenses = [ "Apache-2.0" ];
      file = "${abseil-cpp.src}/LICENSE";
    }
    {
      name = "The Rust standard library";
      licenses = [ "MIT" ];
      file = ./rust.txt;
    }
    {
      name = "The GCC runtime libraries, on Linux and Windows";
      licenses = [ ];
      file = ./gcc.txt;
    }
    {
      name = "musl, on Linux";
      licenses = [ "MIT" ];
      file = "musl.txt";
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
  name = "trevrpc-cli-third-party-licenses";
  inherit src sourceRoot;
  cargoDeps = rustPlatform.importCargoLock { lockFile = ../Cargo.lock; };
  nativeBuildInputs = [
    rustPlatform.cargoSetupHook
    cargo
    cargo-about
    python3
  ];

  buildPhase = ''
    runHook preBuild
    tar -xOf ${musl.src} --wildcards '*/COPYRIGHT' >musl.txt
    tar -xOf ${windows.mingw_w64.src} --wildcards '*/COPYING.MinGW-w64-runtime.txt' >mingw-w64.txt
    tar -xOf ${windows.mingw_w64.src} --wildcards '*/winpthreads/COPYING' >winpthreads.txt
    cargo about generate --offline --locked --fail --config ${./about.toml} --format json >crates.json
    python3 -I ${./licenses.py} THIRD-PARTY-LICENSES ${lib.escapeShellArg expression} crates.json \
      ${writeText "components.json" (builtins.toJSON components)}
    runHook postBuild
  '';

  installPhase = ''
    runHook preInstall
    install -m 644 THIRD-PARTY-LICENSES "$out"
    runHook postInstall
  '';

  passthru = { inherit expression; };
}
