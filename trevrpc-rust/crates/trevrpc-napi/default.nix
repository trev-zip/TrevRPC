# The addon of @trevrpc/native, on which trevrpc-js runs in Node.js: $out/lib/trevrpc.node. Its cross
# builds are the ones in the npm packages (see trevrpc-js/native).
{
  lib,
  stdenv,
  callPackage,
  runCommand,
  trev,
  windows,
  writeTextDir,
  llvmPackages,
  licenseFile,
}:
let
  inherit (stdenv.hostPlatform) isMinGW isMusl;

  # What rustc links as the shared libgcc_s on musl: LLVM's unwinder, statically, so that the addon
  # needs nothing that Alpine may not have. The one of the static GCC is not position-independent.
  staticUnwinder = writeTextDir "libgcc_s.a" "INPUT(${lib.getLib llvmPackages.libunwind}/lib/libunwind.a)";
  # napi's build script links a libnode.dll on MinGW even with its dyn-symbols feature, which looks
  # Node-API's functions up in the executable instead. This one has none.
  noLibnode = runCommand "no-libnode" { } ''
    mkdir "$out"
    touch "$out/libnode.dll"
    printf '!<arch>\n' >"$out/libnode.a"
  '';
  # nixpkgs' static toolchain also tells GCC to link everything statically.
  linkShared = lib.optionalString isMusl ''
    export NIX_CFLAGS_LINK="''${NIX_CFLAGS_LINK//-static/}"
  '';
in
trev.libs.mkRustPackage (final: {
  pname = "trevrpc-js-addon";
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
          ./about.toml
        ]
      ))
    ];
  };
  sourceRoot = "${final.src.name}/trevrpc-rust";
  cargoLock.lockFile = ../../Cargo.lock;
  cargoBuildFlags = [
    "--package=trevrpc-napi"
    "--lib"
  ];
  # The bundled libzstd, as crates.io users get.
  dontCargoUseSystemLibs = true;

  buildInputs = lib.optionals isMinGW [ windows.mcfgthreads ];

  LIBNODE_PATH = lib.optionalString isMinGW "${noLibnode}";

  # Every install downloads the addon, and most of what a call costs is in it.
  CARGO_PROFILE_RELEASE_LTO = "fat";
  CARGO_PROFILE_RELEASE_CODEGEN_UNITS = "1";
  CARGO_PROFILE_RELEASE_STRIP = "symbols";

  # The addon must load where Nix isn't, with the system's libraries alone. musl's targets link
  # everything statically by default, which a library cannot be. The Windows addon carries the GCC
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
    ];

  preBuild = linkShared;
  cargoArtifactsArgs.preBuild = linkShared;

  # trevrpc-js's tests cover it (see trevrpc-js/interop-node).
  doCheck = false;

  installPhase = ''
    runHook preInstall
    addon=$(find target -path '*/release/*' -maxdepth 3 \
      \( -name 'libtrevrpc_napi.so' -o -name 'libtrevrpc_napi.dylib' -o -name 'trevrpc_napi.dll' \) \
      | head -n1)
    install -Dm755 "$addon" "$out/lib/trevrpc.node"
    runHook postInstall
  '';

  passthru.licenses = callPackage ../../../nix/licenses { } {
    name = "trevrpc-js-addon-third-party-licenses";
    subject = "The addon, trevrpc.node, contains";
    inherit (final) src sourceRoot;
    lockFile = ../../Cargo.lock;
    manifestPath = "crates/trevrpc-napi/Cargo.toml";
    about = ./about.toml;
    expressions = [
      "MIT"
      "Apache-2.0"
      "BSD-2-Clause"
      "BSD-3-Clause"
      "CDLA-Permissive-2.0"
      "ISC"
      "Unicode-3.0"
      "ZPL-2.1"
      "Zlib"
    ];
  };

  meta = {
    description = "The addon that runs trevrpc-js in Node.js, on trevrpc-rust";
    homepage = "https://trev.zip/llc/TrevRPC";
    license = lib.licenses.mit;
    platforms = lib.platforms.all;
    sourceProvenance = [ lib.sourceTypes.fromSource ];
    maintainers = [ lib.maintainers.spotdemo4 ];
  };
})
