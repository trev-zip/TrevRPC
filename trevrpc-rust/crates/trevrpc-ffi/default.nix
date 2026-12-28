# The Rust client and server behind a C ABI, which trevrpc-nim runs on: the shared and the static
# library, and the header. It also has the executable that runs the test of a client against a
# server, $out/libexec/test_ffi_client.
{
  lib,
  stdenv,
  trev,
  licenseFile,
}:
trev.libs.mkRustPackage (final: {
  pname = "trevrpc-ffi";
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
    "--features=test-server"
  ];
  # The bundled libzstd, as crates.io users get.
  dontCargoUseSystemLibs = true;
  # The trevrpc-rust-test check runs the crate's tests, and trevrpc-nim's its own.
  doCheck = false;

  installPhase = ''
    runHook preInstall
    release=$(dirname "$(find target -path '*/release/libtrevrpc_ffi.a' | head -n1)")
    install -Dm644 -t "$out/lib" "$release/libtrevrpc_ffi.a"
    install -Dm755 -t "$out/lib" "$release/libtrevrpc_ffi${stdenv.hostPlatform.extensions.sharedLibrary}"
    install -Dm755 -t "$out/libexec" "$release/test_ffi_client"
    cp -R crates/trevrpc-ffi/include "$out/include"
    runHook postInstall
  '';

  meta = {
    description = "TrevRPC's Rust client and server behind a C ABI";
    homepage = "https://trev.zip/llc/TrevRPC";
    license = lib.licenses.mit;
    platforms = lib.platforms.unix;
    sourceProvenance = [ lib.sourceTypes.fromSource ];
    maintainers = [ lib.maintainers.spotdemo4 ];
  };
})
