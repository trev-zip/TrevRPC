{
  lib,
  callPackage,
  iproute2,
  util-linux,
  trevrpc-rust,
}:
# Only Linux has the network namespaces it runs in, and tc.
(callPackage ../interop/runner.nix {
  name = "trevrpc-bench-fairness";
  script = "bench/fairness.py";
  runtimeInputs = [
    iproute2
    util-linux
  ];
  defaults.binary = lib.getExe' trevrpc-rust "trevrpc-interop-rust";
}).overrideAttrs
  { meta.platforms = lib.platforms.linux; }
