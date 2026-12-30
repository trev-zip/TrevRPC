# trevrpc-bench-baseline-node: the grpc-js and connect-node baselines of the load benchmarks, servers
# and a load client (see README.md), on the locked npm packages.
{
  lib,
  buildNpmPackage,
  importNpmLock,
  makeWrapper,
  nodejs_26,
  openssl,
  protobuf,
  interopProto,
}:
let
  # What trevrpc-js's own load client measures with, to which the links in this directory point. None
  # of it imports anything.
  shared = [
    ../../../trevrpc-js/interop-browser/echo-operations.js
    ../../../trevrpc-js/interop-browser/measure.js
    ../../../trevrpc-js/interop-browser/records.js
    ../../../trevrpc-js/interop-node/wire-meter.js
  ];
in
buildNpmPackage (final: {
  pname = "trevrpc-bench-baseline-node";
  version = "0.0.0";

  # The root oxlint config is what ours extends.
  src = lib.fileset.toSource {
    root = ../../..;
    fileset = lib.fileset.unions (
      [
        ../../../.oxlintrc.json
        (interopProto + "/interop.proto")
        (lib.fileset.difference ./. (lib.fileset.fileFilter (file: file.hasExt "nix") ./.))
      ]
      ++ shared
    );
  };
  sourceRoot = "${final.src.name}/bench/baseline/node";
  nodejs = nodejs_26;
  inherit (importNpmLock) npmConfigHook;
  npmDeps = importNpmLock { npmRoot = ./.; };

  nativeBuildInputs = [
    makeWrapper
    openssl
    protobuf
  ];
  __darwinAllowLocalNetworking = true;

  postPatch = ''
    patchShebangs build.sh
  '';

  doCheck = true;
  checkPhase = ''
    runHook preCheck
    npm test
    runHook postCheck
  '';

  # The scripts, with what the links point to in their place, and the dependencies they run on.
  installPhase = ''
    runHook preInstall
    npm prune --omit=dev --ignore-scripts --no-audit --no-fund
    root="$out/lib/trevrpc-bench-baseline-node"
    mkdir -p "$root"
    cp -L ./*.js package.json "$root/"
    cp -R gen node_modules "$root/"
    makeWrapper ${lib.getExe nodejs_26} "$out/bin/trevrpc-bench-baseline-node" \
      --add-flags "$root/cli.js"
    runHook postInstall
  '';

  # The executable as it is installed, whose own copies of the scripts the tests above don't run.
  doInstallCheck = true;
  installCheckPhase = ''
    runHook preInstallCheck
    TREVRPC_BENCH_BASELINE_NODE="$out/bin/trevrpc-bench-baseline-node" \
      node --test --test-timeout=120000 test/cli.test.js
    runHook postInstallCheck
  '';

  meta = {
    mainProgram = "trevrpc-bench-baseline-node";
    description = "grpc-js and connect-node baselines for TrevRPC's load benchmarks";
    license = lib.licenses.mit;
    homepage = "https://trev.zip/llc/TrevRPC";
  };
})
