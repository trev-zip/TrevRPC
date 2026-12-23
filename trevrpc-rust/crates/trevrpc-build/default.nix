# The crate's source, which the rust release job publishes; trevrpc-rust builds it.
{
  lib,
  crateSource,
  trevrpcProto,
}:
crateSource {
  pname = "trevrpc-rust-build";
  version = "1.14.1";
  directory = ./.;
  # The trevrpc-rust workspace, and trevrpc/options.proto, which the crate's own links to.
  fileset = lib.fileset.union ../.. trevrpcProto;
  description = "Generates TrevRPC services and their messages from a Cargo build script";
}
