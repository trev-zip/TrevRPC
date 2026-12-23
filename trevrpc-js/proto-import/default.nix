{
  callPackage,
  trevrpc-js,
  trevrpc-cli,
}:
callPackage ../adapter.nix { inherit trevrpc-js; } {
  pname = "trevrpc-js-proto-import";
  directory = ./.;
  siblings."@trevrpc/protoc-gen-trevrpc-js" = trevrpc-js.protocGen;
  # The tests compile protos with both compilers it takes: protoc, which every adapter's build has,
  # and trevrpc.
  tools = [ trevrpc-cli ];
  exports = [ "protoImport" ];
  importCheck = ''
    assert.equal(adapter.protoImport({ roots: "proto" }).name, "trevrpc:proto-import");
  '';
  description = "Imports .proto files in TypeScript and Vite for TrevRPC browser clients";
}
