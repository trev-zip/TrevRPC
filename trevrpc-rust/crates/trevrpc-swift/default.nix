# The runtime of trevrpc-swift: $out/<triple>/libtrevrpc_swift.a, a static library behind the C ABI of
# $out/include, for each Swift triple of the host platform. A build for macOS has all of Apple's
# platforms, also when cross-compiled on Linux, as trevrpc-swift-native.arm64-apple-darwin.
{
  lib,
  stdenv,
  stdenvNoCC,
  trev,
  apple-sdk,
  pkgsBuildBuild,
  python3,
  runCommand,
  licenseFile,
}:
let
  inherit (stdenv.hostPlatform) isDarwin isMusl;
  pname = "trevrpc-swift-native";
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
  sourceRoot = "source/trevrpc-rust";

  # One small library: whole-program optimization leaves out what the client doesn't use, and an app
  # carries what is left.
  profile = {
    CARGO_PROFILE_RELEASE_LTO = "fat";
    CARGO_PROFILE_RELEASE_CODEGEN_UNITS = "1";
  };

  # Apple's platforms, by Swift's triple: Rust's target and clang's, with the oldest release that
  # Package.swift supports. Without watchOS, where BSD sockets don't work (Apple's TN3135).
  apple = {
    arm64-apple-macosx = {
      rust = "aarch64-apple-darwin";
      clang = "arm64-apple-macosx15.0";
    };
    x86_64-apple-macosx = {
      rust = "x86_64-apple-darwin";
      clang = "x86_64-apple-macosx15.0";
    };
    arm64-apple-ios = {
      rust = "aarch64-apple-ios";
      clang = "arm64-apple-ios18.0";
    };
    arm64-apple-ios-simulator = {
      rust = "aarch64-apple-ios-sim";
      clang = "arm64-apple-ios18.0-simulator";
    };
    x86_64-apple-ios-simulator = {
      rust = "x86_64-apple-ios";
      clang = "x86_64-apple-ios18.0-simulator";
    };
    arm64-apple-tvos = {
      rust = "aarch64-apple-tvos";
      clang = "arm64-apple-tvos18.0";
    };
    arm64-apple-tvos-simulator = {
      rust = "aarch64-apple-tvos-sim";
      clang = "arm64-apple-tvos18.0-simulator";
    };
    x86_64-apple-tvos-simulator = {
      rust = "x86_64-apple-tvos";
      clang = "x86_64-apple-tvos18.0-simulator";
    };
    arm64-apple-xros = {
      rust = "aarch64-apple-visionos";
      clang = "arm64-apple-xros2.0";
    };
    arm64-apple-xros-simulator = {
      rust = "aarch64-apple-visionos-sim";
      clang = "arm64-apple-xros2.0-simulator";
    };
  };

  # Linux has one of its own for Swift's static Linux SDK, which is musl.
  triples =
    if isDarwin then
      lib.attrNames apple
    else
      [
        "${stdenv.hostPlatform.parsed.cpu.name}-${
          if isMusl then "swift-linux-musl" else "unknown-linux-gnu"
        }"
      ];

  meta = {
    description = "The runtime of TrevRPC's Swift client, on trevrpc-rust";
    homepage = "https://trev.zip/llc/TrevRPC";
    license = lib.licenses.mit;
    platforms = lib.platforms.linux ++ lib.platforms.darwin;
    sourceProvenance = [ lib.sourceTypes.fromSource ];
    maintainers = [ lib.maintainers.spotdemo4 ];
  };

  inherit (pkgsBuildBuild) rustc cargo rustPlatform;
  inherit (pkgsBuildBuild.llvmPackages) clang-unwrapped bintools-unwrapped;

  # The crates of the workspace, and of the standard library, which nixpkgs builds for no iOS, tvOS or
  # visionOS: Rust's own release has them next to its source.
  vendor =
    runCommand "${pname}-vendor"
      {
        nativeBuildInputs = [ python3 ];
      }
      ''
        cp -R --no-preserve=mode ${rustPlatform.importCargoLock { lockFile = ../../Cargo.lock; }} "$out"
        python3 -I ${../../../nix/vendor-std.py} ${rustc.unwrapped.src} "$out"
      '';
in
if !isDarwin then
  trev.libs.mkRustPackage {
    inherit
      pname
      version
      src
      sourceRoot
      meta
      ;
    cargoLock.lockFile = ../../Cargo.lock;
    cargoBuildFlags = [
      "--package=trevrpc-swift"
      "--lib"
    ];
    # The bundled libzstd, as crates.io users get.
    dontCargoUseSystemLibs = true;
    env = profile;
    # trevrpc-swift's tests cover it, and trevrpc-rust's the header.
    doCheck = false;

    installPhase = ''
      runHook preInstall
      library=$(find target -path '*/release/libtrevrpc_swift.a' | head -n1)
      install -Dm644 "$library" "$out/${lib.head triples}/libtrevrpc_swift.a"
      cp -R crates/trevrpc-swift/include "$out/include"
      runHook postInstall
    '';
    stripDebugList = triples;
    passthru = { inherit triples; };
  }
else
  # Without a linker, as a static library needs none: rustc and clang build for all of Apple's
  # platforms wherever they run, and the C code takes no more than the SDK's libc headers, which are the
  # same on each.
  stdenvNoCC.mkDerivation {
    inherit
      pname
      version
      src
      sourceRoot
      meta
      ;
    nativeBuildInputs = [
      cargo
      rustc
      # Links the build scripts, which run here.
      pkgsBuildBuild.stdenv.cc
    ];
    # Rust's standard library links it on macOS, whose SDK in nixpkgs doesn't have it: for the build
    # scripts again.
    buildInputs = lib.optionals stdenvNoCC.buildPlatform.isDarwin [ pkgsBuildBuild.libiconv ];

    env = profile // {
      # Building the standard library is not stable yet.
      RUSTC_BOOTSTRAP = "1";
      __CARGO_TESTS_ONLY_SRC_ROOT = "${rustPlatform.rustLibSrc}";
      RUSTFLAGS = "--remap-path-prefix=${vendor}=/cargo-vendor";
      MACOSX_DEPLOYMENT_TARGET = "15.0";
      IPHONEOS_DEPLOYMENT_TARGET = "18.0";
      TVOS_DEPLOYMENT_TARGET = "18.0";
      XROS_DEPLOYMENT_TARGET = "2.0";
    };

    configurePhase = ''
      runHook preConfigure
      export CARGO_HOME=$(mktemp -d)
      cat >"$CARGO_HOME/config.toml" <<EOF
      [source.crates-io]
      replace-with = "vendored-sources"
      [source.vendored-sources]
      directory = "${vendor}"
      EOF
      # The cc crate takes no SDK for another platform whose path names macOS.
      ln -s ${apple-sdk.sdkroot} "$CARGO_HOME/sdk"
      export SDKROOT="$CARGO_HOME/sdk"
      runHook postConfigure
    '';

    buildPhase = ''
      runHook preBuild
    ''
    + lib.concatMapAttrsStringSep "\n" (
      _: target:
      let
        name = lib.replaceStrings [ "-" ] [ "_" ] target.rust;
      in
      ''
        export CC_${name}=${lib.getExe clang-unwrapped} AR_${name}=${bintools-unwrapped}/bin/llvm-ar
        export CFLAGS_${name}="-target ${target.clang} -isysroot $SDKROOT"
      ''
    ) apple
    # All at once: most of a target's build is its link-time optimization, which takes one core.
    + ''

      cargo build --offline --frozen -j "$NIX_BUILD_CORES" -Zbuild-std=std,panic_unwind --release \
        --package trevrpc-swift --lib ${
          lib.concatMapStringsSep " " (target: "--target ${target.rust}") (lib.attrValues apple)
        }
      runHook postBuild
    '';

    installPhase = ''
      runHook preInstall
    ''
    + lib.concatMapAttrsStringSep "\n" (triple: target: ''
      install -Dm644 target/${target.rust}/release/libtrevrpc_swift.a "$out/${triple}/libtrevrpc_swift.a"
    '') apple
    + ''
      cp -R crates/trevrpc-swift/include "$out/include"
      runHook postInstall
    '';

    # Nothing to strip or patch, and the store has no paths in it.
    dontFixup = true;
    disallowedReferences = [ vendor ];
    passthru = { inherit triples; };
  }
