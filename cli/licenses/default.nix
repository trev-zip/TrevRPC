# The licenses of what trevrpc's released executables link statically, on every platform (see
# nix/licenses). The executables' archives and packages carry the file.
{
  callPackage,
  abseil-cpp,
  musl,
  protobuf,
  # trevrpc-cli's.
  src,
  sourceRoot,
}:
callPackage ../../nix/licenses { } {
  name = "trevrpc-cli-third-party-licenses";
  subject = "The trevrpc executables contain";
  inherit src sourceRoot;
  lockFile = ../Cargo.lock;
  about = ./about.toml;
  expressions = [
    "MIT"
    "Apache-2.0"
    "BSD-2-Clause"
    "BSD-3-Clause"
    "BSL-1.0"
    "CC0-1.0"
    "CDLA-Permissive-2.0"
    "ISC"
    "Unicode-3.0"
    "Unicode-DFS-2016"
    "ZPL-2.1"
    "Zlib"
  ];
  components = [
    {
      name = "Protocol Buffers";
      licenses = [ "BSD-3-Clause" ];
      file = "${protobuf.src}/LICENSE";
    }
    {
      name = "utf8_range, in Protocol Buffers";
      licenses = [ "MIT" ];
      file = "${protobuf.src}/third_party/utf8_range/LICENSE";
    }
    {
      name = "Abseil";
      licenses = [ "Apache-2.0" ];
      file = "${abseil-cpp.src}/LICENSE";
    }
    {
      name = "musl, on Linux";
      licenses = [ "MIT" ];
      file = "musl.txt";
    }
  ];
  preBuild = ''
    tar -xOf ${musl.src} --wildcards '*/COPYRIGHT' >musl.txt
  '';
}
