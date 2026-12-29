{
  callPackage,
  trevrpc-js,
  trevrpc-js-server,
}:
callPackage ../adapter.nix { inherit trevrpc-js; } {
  pname = "trevrpc-js-effect";
  directory = ./.;
  siblings."@trevrpc/server" = trevrpc-js-server;
  siblingSources."@trevrpc/server" = "server";
  exports = [
    "createEffectClient"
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
