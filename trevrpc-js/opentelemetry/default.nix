{
  callPackage,
  trevrpc-js,
}:
callPackage ../adapter.nix { inherit trevrpc-js; } {
  pname = "trevrpc-js-opentelemetry";
  directory = ./.;
  exports = [
    "createClientPropagation"
    "createServerMetrics"
    "createServerTracing"
  ];
  # The tests of calls need the addon: the trevrpc-js-opentelemetry-node check runs those, so that this
  # package does not wait for it.
  importCheck = ''
    assert.equal(typeof adapter.createServerTracing(), "function");
  '';
  description = "OpenTelemetry metrics and tracing for TrevRPC clients and Node.js servers";
}
