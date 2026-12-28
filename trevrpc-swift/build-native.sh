#!/usr/bin/env bash
set -euo pipefail

# Builds TrevRPCNative.artifactbundle, the runtime that Package.swift links, from the checkout's
# trevrpc-rust with cargo, for this machine only. Run it again after changing trevrpc-rust. The
# bundle with every platform is the Nix package trevrpc-swift-native.

root=$(cd "$(dirname "$0")/.." && pwd)
cargo build --release --manifest-path "$root/trevrpc-rust/Cargo.toml" -p trevrpc-swift

case "$(uname -s)" in
  Darwin) triple="$(uname -m)-apple-macosx" ;;
  *) triple="$(uname -m)-unknown-linux-gnu" ;;
esac
target=${CARGO_TARGET_DIR:-$root/trevrpc-rust/target}
bundle=$root/trevrpc-swift/TrevRPCNative.artifactbundle
rm -rf "$bundle"
mkdir -p "$bundle/$triple"
cp -R "$root/trevrpc-rust/crates/trevrpc-swift/include" "$bundle/include"
cp "$target/release/libtrevrpc_swift.a" "$bundle/$triple/"
python3 -I "$root/trevrpc-swift/native/info.py" 0.0.0 "$triple" >"$bundle/info.json"
