# The runtime of trevrpc-erlang, on trevrpc-rust: $out/lib/trevrpc_nif.so, or trevrpc_nif.dll on
# Windows, which the VM loads from an application's priv directory. Its cross builds are the ones in
# the Hex packages (see trevrpc-erlang/native).
{
  lib,
  stdenv,
  trev,
  windows,
  writeTextDir,
  llvmPackages,
  licenseFile,
}:
let
  inherit (stdenv.hostPlatform) isMinGW isMusl isDarwin;

  # What rustc links as the shared libgcc_s on musl: LLVM's unwinder, statically, so that the library
  # needs nothing that Alpine may not have. The one of the static GCC is not position-independent.
  staticUnwinder = writeTextDir "libgcc_s.a" "INPUT(${lib.getLib llvmPackages.libunwind}/lib/libunwind.a)";
  # nixpkgs' static toolchain also tells GCC to link everything statically.
  linkShared = lib.optionalString isMusl ''
    export NIX_CFLAGS_LINK="''${NIX_CFLAGS_LINK//-static/}"
  '';
in
trev.libs.mkRustPackage (final: {
  pname = "trevrpc-erlang-native";
  version = "1.14.1";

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
  cargoBuildFlags = [ "--package=trevrpc-nif" ];
  # The bundled libzstd, as crates.io users get.
  dontCargoUseSystemLibs = true;

  buildInputs = lib.optionals isMinGW [ windows.mcfgthreads ];

  # A quarter smaller, as every user of the Hex packages downloads the library for every platform.
  env = {
    CARGO_PROFILE_RELEASE_LTO = "fat";
    CARGO_PROFILE_RELEASE_CODEGEN_UNITS = "1";
  };

  # The library must load where Nix isn't, with the system's libraries alone. musl's targets link
  # everything statically by default, which a library cannot be. The Windows library carries the GCC
  # runtime and mcfgthread, whose DLLs Windows doesn't have (see cli/default.nix).
  RUSTFLAGS =
    lib.optionals isMusl [
      "-Ctarget-feature=-crt-static"
      "-Lnative=${staticUnwinder}"
    ]
    ++ lib.optionals isMinGW [
      "-Ctarget-feature=+crt-static"
      (
        "-Clink-arg=-Wl,--start-group,-l:libmcfgthread.a,-l:libgcc_eh.a,-l:libgcc.a"
        + ",-lmingwex,-lmsvcrt,-lntdll,-lkernel32,--end-group"
      )
    ]
    # The VM has the functions that the library calls.
    ++ lib.optionals isDarwin [ "-Clink-arg=-Wl,-undefined,dynamic_lookup" ];

  preBuild = linkShared;
  cargoArtifactsArgs.preBuild = linkShared;

  # Every symbol but those the VM looks up, for which macOS's strip has a flag of its own.
  stripAllList = lib.optionals (!isDarwin) [ "lib" ];
  stripDebugFlags = lib.optionals isDarwin [ "-x" ];

  # trevrpc-erlang's tests cover it.
  doCheck = false;

  # The VM loads .so files on macOS too.
  installPhase = ''
    runHook preInstall
    library=$(find target -maxdepth 3 -path '*/release/*' \
      \( -name 'libtrevrpc_nif.so' -o -name 'libtrevrpc_nif.dylib' -o -name 'trevrpc_nif.dll' \) \
      | head -n1)
    install -Dm755 "$library" "$out/lib/trevrpc_nif.${if isMinGW then "dll" else "so"}"
    runHook postInstall
  '';

  meta = {
    description = "The runtime of TrevRPC for Erlang, on trevrpc-rust";
    homepage = "https://trev.zip/llc/TrevRPC";
    license = lib.licenses.mit;
    platforms = lib.platforms.all;
    sourceProvenance = [ lib.sourceTypes.fromSource ];
    maintainers = [ lib.maintainers.spotdemo4 ];
  };
})
