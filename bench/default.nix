{
  lib,
  stdenv,
  callPackage,
  ethtool,
  iproute2,
  util-linux,
  zstd,
  trevrpc-bench-baseline-go,
  trevrpc-bench-baseline-node,
  trevrpc-bench-baseline-python,
  trevrpc-bench-baseline-rust,
  trevrpc-bench-baseline-swift,
  trevrpc-go-interop,
  trevrpc-js-interop,
  trevrpc-js-interop-node,
  trevrpc-nim-interop,
  trevrpc-py-interop,
  trevrpc-rust,
  trevrpc-swift,
  # What the default matrix has: TrevRPC's servers and clients, and the baselines. The checks run them
  # apart.
  trevrpc ? true,
  baselines ? true,
}:
callPackage ../interop/runner.nix {
  name = "trevrpc-bench";
  script = "bench/run.py";
  # zstd trains the dictionary of the dictionary compression modes. --netem runs the benchmark
  # in network namespaces, which only Linux has: unshare creates them, and ip, tc and
  # ethtool set up the emulated link in them.
  # trevrpc-interop-browser drives the browsers' lanes.
  runtimeInputs = [
    trevrpc-js-interop
    zstd
  ]
  ++ lib.optionals stdenv.hostPlatform.isLinux [
    ethtool
    iproute2
    util-linux
  ];
  # The traces that profiles name with `trace NAME`; see traces.nix.
  env.TREVRPC_BENCH_TRACES = "${callPackage ./traces.nix { }}";
  # Every server and client (Python and Swift have a client only), plus the gRPC and Connect
  # baselines of those languages but Nim (see baseline/README.md), and on Linux Chromium, from the
  # browsers playwright-driver ships. The Erlang runtime and its baseline are named on the command line.
  defaults = {
    server = lib.optionals trevrpc [
      "go=${lib.getExe' trevrpc-go-interop "trevrpc-interop-go"}"
      "rust=${lib.getExe' trevrpc-rust "trevrpc-interop-rust"}"
      "node=${lib.getExe trevrpc-js-interop-node}"
      "nim=${lib.getExe trevrpc-nim-interop}"
    ];
    client = lib.optionals trevrpc [
      "go=${lib.getExe' trevrpc-go-interop "trevrpc-interop-go"}"
      "rust=${lib.getExe' trevrpc-rust "trevrpc-interop-rust"}"
      "python=${lib.getExe trevrpc-py-interop}"
      "swift=${lib.getExe' trevrpc-swift "trevrpc-interop-swift"}"
      "node=${lib.getExe trevrpc-js-interop-node}"
      "nim=${lib.getExe trevrpc-nim-interop}"
    ];
    baseline = lib.optionals baselines [
      "go=${lib.getExe trevrpc-bench-baseline-go}"
      "rust=${lib.getExe trevrpc-bench-baseline-rust}"
      "python=${lib.getExe trevrpc-bench-baseline-python}"
      "swift=${lib.getExe trevrpc-bench-baseline-swift}"
      "node=${lib.getExe trevrpc-bench-baseline-node}"
    ];
    browser = lib.optionals stdenv.hostPlatform.isLinux [ "chromium" ];
  };
}
