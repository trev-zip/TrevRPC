{
  lib,
  stdenv,
  buildPackages,
  trev,
  pkg-config,
  protobuf,
  abseil-cpp,
  windows,
  git,
  clippy,
  licenseFile,
  trevrpcProto,
  interopProto,
}:
let
  # The tests of the code generator and the libprotoc crate, which the trevrpc-cli-test check runs.
  # They compare both with protoc.
  testCommands = ''
    cargo test --workspace --offline
  '';

  # Clippy's run, which the trevrpc-cli-lint check runs after rustfmt's. The dependency derivation
  # runs it as it is, so that the check finds its artifacts fresh, and ignores its failures, which
  # are the lint check's to report.
  lintCommands = ''
    cargo clippy --workspace --all-targets --offline -- -D warnings
  '';

  # Cross and static builds, such as trevrpc-cli.x86_64-unknown-linux-musl, are only built: the
  # tests and lints run on the native one.
  checked = lib.systems.equals stdenv.buildPlatform stdenv.hostPlatform;

  inherit (stdenv.hostPlatform) isMinGW;
  # The macOS executable that is released, cross-compiled for Macs without Nix.
  isDarwinCross = stdenv.hostPlatform.isDarwin && !checked;

  # The protobuf whose libprotoc compiles the protos (libprotoc/build.rs), and whose well-known
  # types the binary carries. Its static build fails upb's ArenaTest.FuzzRefArenaRace with a segfault; upb
  # is protobuf's C runtime, which libprotoc's compiler doesn't use. The macOS executable links it
  # and Abseil statically, as macOS doesn't have them.
  libprotoc =
    if stdenv.hostPlatform.isStatic then
      protobuf.overrideAttrs { GTEST_FILTER = "-ArenaTest.FuzzRefArenaRace"; }
    else if isDarwinCross then
      protobuf.override {
        enableShared = false;
        abseil-cpp = abseil-cpp.overrideAttrs (prev: {
          cmakeFlags = prev.cmakeFlags ++ [ (lib.cmakeBool "BUILD_SHARED_LIBS" false) ];
        });
      }
    else
      protobuf;
in
trev.libs.mkRustPackage (final: {
  pname = "trevrpc-cli";
  version = "0.1.0";

  src = lib.fileset.toSource {
    root = ../.;
    fileset = lib.fileset.unions [
      licenseFile
      # The protos the binary carries: trevrpc/options.proto, and buf/validate/validate.proto from
      # the interop protos, which the tests generate.
      trevrpcProto
      interopProto
      (import ./workspace.nix { inherit lib; })
    ];
  };
  sourceRoot = "${final.src.name}/cli";
  cargoLock.lockFile = ./Cargo.lock;

  nativeBuildInputs = [ pkg-config ];
  buildInputs = [ libprotoc ] ++ lib.optionals isMinGW [ windows.mcfgthreads ];

  # The Windows executable carries the C++ and GCC runtimes, whose DLLs Windows doesn't have, and
  # mcfgthread, which nixpkgs' GCC runtimes use for threads. rustc links libraries that don't say
  # they are static as DLLs, whatever crt-static says, so libprotoc's build script leaves the C++
  # one out and the linker gets the archives by name, as a group with the libraries they use.
  env = {
    # As trevrpc-rust's: what the tests and lints compile is used once.
    CARGO_INCREMENTAL = "0";
    CARGO_PROFILE_DEV_DEBUG = "none";
  }
  // lib.optionalAttrs isMinGW { CXXSTDLIB = ""; };
  RUSTFLAGS = lib.optionals isMinGW [
    "-Ctarget-feature=+crt-static"
    (
      "-Clink-arg=-Wl,--start-group,-l:libstdc++.a,-l:libmcfgthread.a,-l:libgcc_eh.a,-l:libgcc.a"
      + ",-lmingwex,-lmsvcrt,-lntdll,-lkernel32,--end-group"
    )
  ];

  # The released executables must run where Nix isn't. nixpkgs puts the DLLs that a Windows one needs,
  # other than Windows' own, beside it, which hides that it needs them until it is released without
  # them, and a macOS one names the libraries it needs by their paths, which are then in the store.
  postFixup =
    lib.optionalString isMinGW ''
      dlls=$(find "$out" -iname '*.dll')
      if [ -n "$dlls" ]; then
        echo "trevrpc.exe needs these DLLs, which Windows doesn't have:" "$dlls" >&2
        exit 1
      fi
    ''
    + lib.optionalString isDarwinCross ''
      libraries=$(${stdenv.cc.targetPrefix}otool -L "$out/bin/trevrpc" | tail -n +2)
      if [ -z "$libraries" ] || grep -F "$NIX_STORE" <<<"$libraries"; then
        echo "trevrpc needs these libraries, which macOS doesn't have" >&2
        exit 1
      fi
    '';

  # The released executables' archives carry their licenses, which the npm and PyPI packages take from
  # here (see registries/).
  postInstall = lib.optionalString (!checked) ''
    install -Dm644 ${licenseFile} "$out/share/licenses/trevrpc/LICENSE"
    install -Dm644 ${final.passthru.licenses} "$out/share/licenses/trevrpc/THIRD-PARTY-LICENSES"
  '';

  # The trevrpc-cli-test check runs testCommands.
  doCheck = false;
  # The dependency tests serve a buf Schema Registry on a loopback socket.
  __darwinAllowLocalNetworking = true;

  # The dependencies of the tests and of Clippy, which run in the checks.
  cargoArtifactsArgs = lib.optionalAttrs checked {
    doCheck = true;
    nativeCheckInputs = [
      protobuf
      git
      clippy
    ];
    checkPhase = ''
      runHook preCheck
      ${testCommands}
      (
        ${lintCommands}
      ) || true
      runHook postCheck
    '';
  };

  passthru = {
    licenses = buildPackages.callPackage ./licenses { trevrpc-cli = final.finalPackage; };
    # The tests run protoc, the binary under its plugin names, and git, which serves the git
    # dependencies' repositories. The trevrpc-cli-test check lists them itself, as a check built
    # from a package that doesn't run its tests doesn't get the package's nativeCheckInputs.
    testInputs = [
      protobuf
      git
    ];
    inherit lintCommands testCommands;
  };

  doInstallCheck = checked;
  installCheckPhase = ''
    runHook preInstallCheck
    "$out/bin/trevrpc" --version
    runHook postInstallCheck
  '';

  meta = {
    mainProgram = "trevrpc";
    description = "Generates TrevRPC and protobuf code for every TrevRPC language, without protoc or buf";
    # The binary links libprotoc and libprotobuf (BSD-3-Clause) and Abseil (Apache-2.0), statically
    # in static builds.
    license = with lib.licenses; [
      mit
      bsd3
      asl20
    ];
    platforms = lib.platforms.all;
    homepage = "https://trev.zip/llc/TrevRPC";
    downloadPage = "https://trev.zip/llc/TrevRPC/releases";
    sourceProvenance = [ lib.sourceTypes.fromSource ];
    maintainers = [ lib.maintainers.spotdemo4 ];
  };
})
