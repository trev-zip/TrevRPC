{
  callPackage,
  trevrpc-js,
}:
callPackage ../adapter.nix { inherit trevrpc-js; } {
  pname = "trevrpc-js-effect";
  directory = ./.;
  # The schema options that the test protos import.
  files = [ ../../proto/trevrpc/options.proto ];
  exports = [
    "createEffectClient"
    "createEffectDeliveryClient"
    "requestWithOptions"
    "supersedeRequests"
    "toTrevRpcError"
  ];
  # The server loads without the addon, which only its tests need: the trevrpc-js-effect-node check
  # runs those, so that this package does not wait for the addon.
  importCheck = ''
    const server = await import("@trevrpc/effect/server");
    assert.deepEqual(Object.keys(server).sort(), ["TrevRpcServer", "serverLayer", "service"]);
  '';
  description = "Effect adapter for TrevRPC clients and Node.js servers";
}
