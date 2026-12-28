# The Nim library's checks, which the flake names trevrpc-nim-<name>. The package runs the tests.
{
  nph,
  self,
  stdenv,
}:
{
  # In the package's build environment, whose config.nims has chronos on Nim's path. The configure
  # phase adds to that file, so nph checks the source as it is in $src.
  lint = {
    src = self.packages.${stdenv.hostPlatform.system}.trevrpc-nim;
    packages = [ nph ];
    script = ''
      nph --check "$src"
      for source in src/trevrpc.nim tests/client.nim tests/server.nim; do
        nim check --hints:off --styleCheck:usages --styleCheck:error "$source"
      done
    '';
  };

  # protoc makes modules that nim check needs, which it cannot run, so the package's build compiles it.
  interop-lint = {
    src = self.packages.${stdenv.hostPlatform.system}.trevrpc-nim-interop;
    packages = [ nph ];
    script = ''
      nph --check "$src"
    '';
  };
}
