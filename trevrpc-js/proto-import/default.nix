{
  callPackage,
  trevrpc-js,
  trevrpc-cli,
  gitMinimal,
}:
callPackage ../adapter.nix { inherit trevrpc-js; } {
  pname = "trevrpc-js-proto-import";
  directory = ./.;
  siblings."@trevrpc/protoc-gen-trevrpc-js" = trevrpc-js.protocGen;
  # How @trevrpc/cli finds its executable, for the tests.
  files = [ ../../cli/registries/index.js ];
  # The tests compile protos with both compilers it takes: protoc, which every adapter's build has,
  # and trevrpc, which fetches the git dependency of a trevrpc.toml with git.
  tools = [
    trevrpc-cli
    gitMinimal
  ];
  exports = [ "protoImport" ];
  importCheck = ''
    assert.equal(adapter.protoImport({ roots: "proto" }).name, "trevrpc:proto-import");
  '';
  description = "Imports .proto files in TypeScript and Vite for TrevRPC browser clients";
}
