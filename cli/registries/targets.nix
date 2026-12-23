# The platforms that the CLI's npm and PyPI packages have an executable for. `triple` names the
# trevrpc-cli build and `platform` the npm package, as Node's process.platform and process.arch name
# the platform. The Linux executables are static, so their wheels install on glibc and musl alike.
#
# darwinMinVersion is the oldest macOS that the macOS build runs on.
{ darwinMinVersion }:
[
  {
    triple = "x86_64-unknown-linux-musl";
    platform = "linux-x64";
    wheelTags = [
      "manylinux2014_x86_64"
      "musllinux_1_1_x86_64"
    ];
  }
  {
    triple = "aarch64-unknown-linux-musl";
    platform = "linux-arm64";
    wheelTags = [
      "manylinux2014_aarch64"
      "musllinux_1_1_aarch64"
    ];
  }
  {
    triple = "x86_64-w64-mingw32";
    platform = "win32-x64";
    wheelTags = [ "win_amd64" ];
  }
  {
    triple = "arm64-apple-darwin";
    platform = "darwin-arm64";
    wheelTags = [ "macosx_${builtins.replaceStrings [ "." ] [ "_" ] darwinMinVersion}_arm64" ];
  }
]
