# The platforms that trevrpc's library is released for. `platform` names the Hex package,
# trevrpc_native_<platform>, and `triple` the cross build of trevrpc-erlang-native, which is the build
# for the release's own platform without one. `os` and `architecture` are what os:type/0 and
# erlang:system_info(system_architecture) are there, from which trevrpc_nif:package/2 has the name.
[
  {
    platform = "linux_x86_64";
    title = "Linux with glibc on x86-64";
    os = "{unix, linux}";
    architecture = "x86_64-pc-linux-gnu";
  }
  {
    platform = "linux_aarch64";
    title = "Linux with glibc on ARM64";
    triple = "aarch64-unknown-linux-gnu";
    os = "{unix, linux}";
    architecture = "aarch64-unknown-linux-gnu";
  }
  {
    platform = "linux_musl_x86_64";
    title = "Linux with musl on x86-64";
    triple = "x86_64-unknown-linux-musl";
    os = "{unix, linux}";
    architecture = "x86_64-pc-linux-musl";
  }
  {
    platform = "linux_musl_aarch64";
    title = "Linux with musl on ARM64";
    triple = "aarch64-unknown-linux-musl";
    os = "{unix, linux}";
    architecture = "aarch64-unknown-linux-musl";
  }
  {
    platform = "macos_aarch64";
    title = "macOS on ARM64";
    triple = "arm64-apple-darwin";
    os = "{unix, darwin}";
    architecture = "aarch64-apple-darwin27.0.0";
  }
  {
    platform = "windows_x86_64";
    title = "Windows on x86-64";
    triple = "x86_64-w64-mingw32";
    os = "{win32, nt}";
    architecture = "x86_64-pc-windows";
  }
]
