# TrevRPCNative.artifactbundle, the static library that Package.swift links, for the triples of the
# trevrpc-swift-native builds it is given.
{
  lib,
  runCommand,
  python3,
  llvmPackages,
}:
{
  version,
  natives,
  licenses ? null,
}:
let
  # With an empty library, for building the dependencies and resolving them.
  stub = natives == [ ];
  triples = lib.concatMap (native: native.triples) natives;
in
runCommand "trevrpc-swift-bundle${lib.optionalString stub "-stub"}"
  {
    nativeBuildInputs = [ python3 ] ++ lib.optional stub llvmPackages.bintools-unwrapped;
  }
  (
    ''
      bundle=$out/TrevRPCNative.artifactbundle
      mkdir -p "$bundle"
    ''
    + lib.concatMapStrings (native: ''
      cp -R --no-preserve=mode ${native}/. "$bundle/"
    '') natives
    + lib.optionalString stub ''
      mkdir "$bundle/include"
      echo 'module TrevRPCNative { export * }' >"$bundle/include/module.modulemap"
    ''
    + lib.optionalString (licenses != null) ''
      cp ${licenses} "$bundle/THIRD-PARTY-LICENSES"
    ''
    + ''
      python3 -I ${./info.py} ${version} ${toString triples} >"$bundle/info.json"
    ''
  )
