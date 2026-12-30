# The native library of trevrpc-kotlin's core. The package has the one for this platform, which core's
# tests load, $out/lib/libtrevrpc_jni.so, or .dylib on macOS. Its `android` has those that core's JAR
# packages, $out/lib/<abi>/libtrevrpc_jni.so, and their licenses, $out/THIRD-PARTY-LICENSES.
{
  lib,
  stdenv,
  stdenvNoCC,
  trev,
  androidenv,
  callPackage,
  cargo,
  python3,
  runCommand,
  rustPlatform,
  rustc,
  licenseFile,
}:
let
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
  cargoLock.lockFile = ../../Cargo.lock;

  meta = {
    description = "The native library of TrevRPC's Kotlin client, on trevrpc-rust";
    homepage = "https://trev.zip/llc/TrevRPC";
    license = lib.licenses.mit;
    platforms = lib.platforms.unix;
    sourceProvenance = [ lib.sourceTypes.fromSource ];
    maintainers = [ lib.maintainers.spotdemo4 ];
  };

  # Android's ABIs, by Rust's target, and clang's where it has another name.
  abis = {
    arm64-v8a.rust = "aarch64-linux-android";
    armeabi-v7a = {
      rust = "armv7-linux-androideabi";
      clang = "armv7a-linux-androideabi";
    };
    x86.rust = "i686-linux-android";
    x86_64.rust = "x86_64-linux-android";
  };
  # Android 7.0, the oldest that the library runs on, and the first with the network callback that
  # core's followNetwork registers.
  minSdk = "24";

  ndk =
    (androidenv.composeAndroidPackages {
      platformVersions = [ ];
      buildToolsVersions = [ ];
      includeCmake = false;
      includeNDK = true;
    }).ndk-bundle;

  # The crates of the workspace, and of the standard library, which nixpkgs builds for no Android:
  # Rust's own release has them next to its source.
  vendor =
    runCommand "trevrpc-kotlin-native-vendor"
      {
        nativeBuildInputs = [ python3 ];
      }
      ''
        cp -R --no-preserve=mode ${rustPlatform.importCargoLock cargoLock} "$out"
        python3 -I ${../../../nix/vendor-std.py} ${rustc.unwrapped.src} "$out"
      '';

  # Of the build of the library, `package`.
  thirdParty =
    package:
    callPackage ../../../nix/licenses { } {
      name = "trevrpc-kotlin-third-party-licenses";
      subject = "The native libraries of zip.trev.trevrpc:core, lib/<abi>/libtrevrpc_jni.so, contain";
      inherit package;
      manifestPath = "crates/trevrpc-jni/Cargo.toml";
      about = ./about.toml;
      expressions = [
        "MIT"
        "Apache-2.0"
        "BSD-2-Clause"
        "BSD-3-Clause"
        "ISC"
        "Unicode-3.0"
        "ZPL-2.1"
        "Zlib"
      ];
    };

  android =
    package:
    stdenvNoCC.mkDerivation {
      pname = "trevrpc-kotlin-native-android";
      inherit version src sourceRoot;

      nativeBuildInputs = [
        cargo
        rustc
        # Links the build scripts, which run here.
        stdenv.cc
      ];

      env = {
        # Building the standard library is not stable yet.
        RUSTC_BOOTSTRAP = "1";
        __CARGO_TESTS_ONLY_SRC_ROOT = "${rustPlatform.rustLibSrc}";
        RUSTFLAGS = "--remap-path-prefix=${vendor}=/cargo-vendor";
        # An app carries the libraries, so whole-program optimization leaves out what it cannot use.
        CARGO_PROFILE_RELEASE_LTO = "fat";
        CARGO_PROFILE_RELEASE_CODEGEN_UNITS = "1";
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
        toolchain=$(echo ${ndk}/libexec/android-sdk/ndk/*/toolchains/llvm/prebuilt/*/bin)
        test -d "$toolchain"
        runHook postConfigure
      '';

      buildPhase = ''
        runHook preBuild
      ''
      + lib.concatMapStringsSep "\n" (
        abi:
        let
          name = lib.replaceStrings [ "-" ] [ "_" ] abi.rust;
          clang = "$toolchain/${abi.clang or abi.rust}${minSdk}-clang";
        in
        ''
          export CC_${name}=${clang} CXX_${name}=${clang}++ AR_${name}=$toolchain/llvm-ar
          export CARGO_TARGET_${lib.toUpper name}_LINKER=${clang}
          cargo build --offline --frozen -j "$NIX_BUILD_CORES" -Zbuild-std=std,panic_unwind --release \
            --package trevrpc-jni --lib --target ${abi.rust}
        ''
      ) (lib.attrValues abis)
      + ''
        runHook postBuild
      '';

      installPhase = ''
        runHook preInstall
      ''
      + lib.concatMapAttrsStringSep "\n" (name: abi: ''
        install -d "$out/lib/${name}"
        "$toolchain/llvm-strip" --strip-unneeded -o "$out/lib/${name}/libtrevrpc_jni.so" \
          target/${abi.rust}/release/libtrevrpc_jni.so
      '') abis
      + ''
        install -m644 ${thirdParty package} "$out/THIRD-PARTY-LICENSES"
        runHook postInstall
      '';

      # They are for another system: nothing here to patch.
      dontFixup = true;
      disallowedReferences = [
        vendor
        ndk
      ];

      # Android has the system's libraries alone, and may map memory in pages of 16 KiB on 64 bits.
      doInstallCheck = true;
      installCheckPhase = ''
        runHook preInstallCheck
        for library in "$out"/lib/*/*.so; do
          needed=$("$toolchain/llvm-readelf" --needed-libs "$library" | sed -n 's/^  //p')
          echo "$library needs:" $needed
          if grep -vxE 'lib(c|m|dl|log|android)\.so' <<<"$needed"; then
            echo "$library needs the libraries above, which Android does not have" >&2
            exit 1
          fi
          case $library in
          */arm64-v8a/* | */x86_64/*)
            if "$toolchain/llvm-readelf" --program-headers --wide "$library" | grep LOAD | grep -v 0x4000; then
              echo "$library is not aligned to pages of 16 KiB" >&2
              exit 1
            fi
            ;;
          esac
        done
        runHook postInstallCheck
      '';

      meta = meta // {
        description = "${meta.description}, for Android";
        # Where the release builds them, and the NDK runs.
        platforms = [ "x86_64-linux" ];
      };
    };
in
trev.libs.mkRustPackage (final: {
  pname = "trevrpc-kotlin-native";
  inherit
    version
    src
    sourceRoot
    cargoLock
    ;
  cargoBuildFlags = [
    "--package=trevrpc-jni"
    "--lib"
  ];
  # The bundled libzstd, as on Android.
  dontCargoUseSystemLibs = true;
  # trevrpc-kotlin's tests cover it.
  doCheck = false;

  installPhase = ''
    runHook preInstall
    library=$(find target -path '*/release/*' -maxdepth 3 -name 'libtrevrpc_jni${stdenv.hostPlatform.extensions.sharedLibrary}' | head -n1)
    install -Dm755 -t "$out/lib" "$library"
    runHook postInstall
  '';

  passthru.android = android final.finalPackage;
  inherit meta;
})
