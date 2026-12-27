# trevrpc._native, the runtime of trevrpc-py: $out/lib/_native.abi3.so, or _native.pyd on Windows. Its
# cross builds are the ones in the wheels (see trevrpc-py/wheels). The native and the Windows one also
# have the server that trevrpc-py's tests call, $out/libexec/test_server.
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
  # The tests run on the native build, and under Wine on the Windows one.
  tested = lib.systems.equals stdenv.buildPlatform stdenv.hostPlatform || isMinGW;

  # What rustc links as the shared libgcc_s on musl: LLVM's unwinder, statically, so that the module
  # needs nothing that Alpine may not have. The one of the static GCC is not position-independent.
  staticUnwinder = writeTextDir "libgcc_s.a" "INPUT(${lib.getLib llvmPackages.libunwind}/lib/libunwind.a)";
  # nixpkgs' static toolchain also tells GCC to link everything statically.
  linkShared = lib.optionalString isMusl ''
    export NIX_CFLAGS_LINK="''${NIX_CFLAGS_LINK//-static/}"
  '';
in
trev.libs.mkRustPackage (final: {
  pname = "trevrpc-py-native";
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
  cargoBuildFlags = [
    "--package=trevrpc-pyo3"
    "--lib"
  ]
  ++ lib.optional tested "--example=test_server";
  # The bundled libzstd, as crates.io users get.
  dontCargoUseSystemLibs = true;

  buildInputs = lib.optionals isMinGW [ windows.mcfgthreads ];

  # The module must load where Nix isn't, with the system's libraries alone. musl's targets link
  # everything statically by default, which a library cannot be. The Windows module carries the GCC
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
    # Python provides its symbols when it loads the module.
    ++ lib.optionals isDarwin [ "-Clink-arg=-Wl,-undefined,dynamic_lookup" ];

  preBuild = linkShared;
  cargoArtifactsArgs.preBuild = linkShared;

  # trevrpc-py's tests cover it.
  doCheck = false;

  installPhase = ''
    runHook preInstall
    module=$(find target -path '*/release/*' -maxdepth 3 \
      \( -name 'lib_native.so' -o -name 'lib_native.dylib' -o -name '_native.dll' \) | head -n1)
    install -Dm755 "$module" "$out/lib/${if isMinGW then "_native.pyd" else "_native.abi3.so"}"
  ''
  + lib.optionalString tested ''
    server=$(find target -path '*/release/examples/test_server${stdenv.hostPlatform.extensions.executable}' | head -n1)
    install -Dm755 "$server" "$out/libexec/$(basename "$server")"
  ''
  + ''
    runHook postInstall
  '';

  meta = {
    description = "The runtime of TrevRPC's Python client, on trevrpc-rust";
    homepage = "https://trev.zip/llc/TrevRPC";
    license = lib.licenses.mit;
    platforms = lib.platforms.all;
    sourceProvenance = [ lib.sourceTypes.fromSource ];
    maintainers = [ lib.maintainers.spotdemo4 ];
  };
})
