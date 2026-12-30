{
  lib,
  callPackage,
  ethtool,
  iproute2,
  util-linux,
  trevrpc-rust,
}:
# Only Linux has the network namespaces it runs in, tc and ethtool.
(callPackage ../interop/runner.nix {
  name = "trevrpc-bench-fairness";
  script = "bench/fairness.py";
  runtimeInputs = [
    ethtool
    iproute2
    util-linux
  ];
  defaults.binary = lib.getExe' trevrpc-rust "trevrpc-interop-rust";
}).overrideAttrs
  { meta.platforms = lib.platforms.linux; }
