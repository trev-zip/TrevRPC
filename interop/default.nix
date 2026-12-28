{
  lib,
  stdenv,
  callPackage,
  trevrpc-erlang-interop,
  trevrpc-go-interop,
  trevrpc-js-interop,
  trevrpc-js-interop-node,
  trevrpc-nim-interop,
  trevrpc-py-interop,
  trevrpc-rust,
  trevrpc-swift,
}:
callPackage ./runner.nix {
  name = "trevrpc-interop";
  script = "interop/run.py";
  # trevrpc-interop-browser drives the browsers.
  runtimeInputs = [ trevrpc-js-interop ];
  # Every server and native client, and on Linux the browsers playwright-driver ships. Safari needs
  # its CA trusted through sudo, so it runs only when asked for. A skip fails the run, unless
  # harness.py has an exemption for it.
  defaults = {
    server = [
      "go=${lib.getExe' trevrpc-go-interop "trevrpc-interop-go"}"
      "rust=${lib.getExe' trevrpc-rust "trevrpc-interop-rust"}"
      "erlang=${lib.getExe trevrpc-erlang-interop}"
      "node=${lib.getExe trevrpc-js-interop-node}"
      "nim=${lib.getExe trevrpc-nim-interop}"
    ];
    client = [
      "go=${lib.getExe' trevrpc-go-interop "trevrpc-interop-go"}"
      "rust=${lib.getExe' trevrpc-rust "trevrpc-interop-rust"}"
      "erlang=${lib.getExe trevrpc-erlang-interop}"
      "node=${lib.getExe trevrpc-js-interop-node}"
      "python=${lib.getExe trevrpc-py-interop}"
      "nim=${lib.getExe trevrpc-nim-interop}"
      "swift=${lib.getExe' trevrpc-swift "trevrpc-interop-swift"}"
    ];
    browser = lib.optionals stdenv.hostPlatform.isLinux [
      "chromium"
      "firefox"
    ];
  };
}
