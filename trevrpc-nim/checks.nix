# The Nim library's checks, which the flake names trevrpc-nim-<name>. The package runs the tests.
{
  callPackage,
  nph,
  packages,
}:
{
  # In the package's build environment, whose config.nims has chronos on Nim's path. The configure
  # phase adds to that file, so nph checks the source as it is in $src.
  lint = {
    src = packages.trevrpc-nim;
    packages = [ nph ];
    script = ''
      nph --check "$src"
      for source in src/trevrpc.nim src/trevrpc/protovalidate.nim src/protoc_gen_trevrpc_nim.nim \
          tests/acme.nim tests/authorizers.nim tests/bearer.nim tests/certificates.nim tests/client.nim tests/http.nim tests/metrics.nim tests/ratelimit.nim tests/server.nim tests/threads.nim; do
        nim check --hints:off --styleCheck:usages --styleCheck:error "$source"
      done
    '';
  };

  # protoc makes modules that nim check needs, which it cannot run, so the package's build compiles it.
  interop-lint = {
    src = packages.trevrpc-nim-interop;
    packages = [ nph ];
    script = ''
      nph --check "$src"
    '';
  };

  # What the release publishes, with the library of this platform alone. The release cross-builds those
  # of the other ones.
  release = callPackage ./native/release.nix {
    inherit (packages) trevrpc-nim trevrpc-nim-native;
    licenseFile = ../LICENSE;
    cross = false;
  };

  # The options that protos import come with the package, as its releases have trevrpc-nim/ alone.
  generated = {
    root = ../.;
    files = [
      ../proto/trevrpc
      ./src/trevrpc/protos
    ];
    script = ''
      diff -ru proto/trevrpc trevrpc-nim/src/trevrpc/protos/trevrpc
    '';
  };
}
