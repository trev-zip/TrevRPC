# The trevrpc_protovalidate package as Gleam builds it, which is how gleam publish builds it for
# Hex: its Erlang module and Gleam binding, with trevrpc, its path dependency, from the source
# beside it, and the Gleam tests, which check the request types of test/proto, whose
# descriptor sets protoc writes. default.nix builds and tests the package with rebar3; this is its
# passthru.gleam.
{
  lib,
  beamMinimal29Packages,
  mkGleamPackage,
  protobuf,
  # trevrpc's runtime, which Gleam takes from its priv.
  trevrpc-erlang-native,
  version,
}:

mkGleamPackage (finalAttrs: {
  pname = "trevrpc-erlang-protovalidate-gleam";
  inherit version;

  src = lib.fileset.toSource {
    root = ../../.;
    fileset = lib.fileset.unions [
      # buf/validate/validate.proto, which the tests' protos import.
      ../../interop/proto/buf
      # trevrpc as Gleam builds it: its gleam.toml and sources.
      ../gleam.toml
      ../src
      (lib.fileset.difference ./. (
        lib.fileset.unions [
          ./default.nix
          ./gleam.nix
          ./_checkouts
          (lib.fileset.maybeMissing ./_build)
          (lib.fileset.maybeMissing ./build)
        ]
      ))
    ];
  };
  sourceRoot = "${finalAttrs.src.name}/trevrpc-erlang/protovalidate";

  gleamLibrary = true;
  # The runtime needs Erlang/OTP 29.
  beamPackages = beamMinimal29Packages;
  nativeCheckInputs = [ protobuf ];

  preBuild = ''
    chmod u+w ..
    install -Dm755 -t ../priv ${trevrpc-erlang-native}/lib/trevrpc_nif.so
  '';

  meta = {
    description = "protovalidate request validation for TrevRPC, built by Gleam";
    license = lib.licenses.mit;
    homepage = "https://trev.zip/llc/TrevRPC";
  };
})
