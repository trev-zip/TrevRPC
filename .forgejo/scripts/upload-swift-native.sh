#!/usr/bin/env bash
set -euo pipefail

# Uploads the runtime of trevrpc-swift, the archive that the released Package.swift names by URL and
# checksum, to Forgejo's generic package registry, with PACKAGE_REGISTRY_TOKEN. The registry takes a
# file once: a rerun checks that the one it has is the same.

package=.#packages.x86_64-linux.trevrpc-swift-release
archive=$(nix build --no-link --print-out-paths "$package.archive")
url=$(nix eval --raw "$package.url")

status=$(curl -sS -o /dev/null -w '%{http_code}' --upload-file "$archive" \
  -H @<(printf 'Authorization: token %s\n' "$PACKAGE_REGISTRY_TOKEN") "$url")
case "$status" in
  201) echo "uploaded $url" ;;
  409) echo "$url is there already" ;;
  *)
    echo "uploading $url answered $status" >&2
    exit 1
    ;;
esac

# As SwiftPM downloads it, without a login.
curl -sSfL "$url" | cmp - "$archive"
