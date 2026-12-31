# The Rust client and server behind a C ABI, which trevrpc-nim runs on: the shared and the static
# library, and the header. It also has the executable that runs the test of a client against a
# server, $out/libexec/test_ffi_client.
{
  lib,
  stdenv,
  trev,
  windows,
  licenseFile,
  # Only the static library and the header, with link-time optimization: what trevrpc-nim downloads, as
  # the package trevrpc-nim-native (see trevrpc-nim/native).
  forNim ? false,
}:
let
  inherit (stdenv.hostPlatform) extensions isWindows;
in
trev.libs.mkRustPackage (final: {
  pname = if forNim then "trevrpc-nim-native" else "trevrpc-ffi";
  version = "0.0.0";

  src = lib.fileset.toSource {
    root = ../../..;
    fileset = lib.fileset.unions [
      licenseFile
      # The workspace, which cargo reads whole, without the Nix files and what only its tests read.
      (lib.fileset.difference ../.. (
        lib.fileset.unions [
          (lib.fileset.fileFilter (file: file.hasExt "nix") ../..)
          ../../tests
        ]
      ))
    ];
  };
  sourceRoot = "${final.src.name}/trevrpc-rust";
  cargoLock.lockFile = ../../Cargo.lock;
  cargoBuildFlags = [
    "--package=trevrpc-ffi"
  ]
  ++ lib.optionals (!forNim) [ "--features=test-server" ];
  # rustc optimizes no library at link time that it makes an rlib of too, which is seven times the size.
  postPatch = lib.optionalString forNim ''
    substituteInPlace crates/trevrpc-ffi/Cargo.toml --replace-fail \
      'crate-type = ["cdylib", "staticlib", "rlib"]' 'crate-type = ["staticlib"]'
  '';
  env = lib.optionalAttrs forNim {
    CARGO_PROFILE_RELEASE_LTO = "fat";
    CARGO_PROFILE_RELEASE_CODEGEN_UNITS = "1";
  };
  # The bundled libzstd, as crates.io users get.
  dontCargoUseSystemLibs = true;
  # The trevrpc-rust-test check runs the crate's tests, and trevrpc-nim's its own.
  doCheck = false;

  installPhase = ''
    runHook preInstall
    release=$(dirname "$(find target -path '*/release/libtrevrpc_ffi.a' | head -n1)")
    install -Dm644 -t "$out/lib" "$release/libtrevrpc_ffi.a"
  ''
  + lib.optionalString (!forNim) ''
    install -Dm755 -t "$out/lib" "$release/${
      # Windows has no prefix for libraries.
      lib.optionalString (!isWindows) "lib"
    }trevrpc_ffi${extensions.sharedLibrary}"
    install -Dm755 -t "$out/libexec" "$release/test_ffi_client${extensions.executable}"
  ''
  + ''
    cp -R crates/trevrpc-ffi/include "$out/include"
    runHook postInstall
  '';

  # What nixpkgs' GCC links every program for Windows with, as trevrpc-nim's release and its tests there
  # make them. The library itself needs no more than any GCC there has.
  passthru = lib.optionalAttrs stdenv.hostPlatform.isMinGW {
    threads = lib.getLib windows.mcfgthreads;
  };

  meta = {
    description = "TrevRPC's Rust client and server behind a C ABI";
    homepage = "https://trev.zip/llc/TrevRPC";
    license = lib.licenses.mit;
    platforms = lib.platforms.unix ++ lib.platforms.windows;
    sourceProvenance = [ lib.sourceTypes.fromSource ];
    maintainers = [ lib.maintainers.spotdemo4 ];
  };
})
