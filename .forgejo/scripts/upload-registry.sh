#!/usr/bin/env bash
set -euo pipefail

# Uploads the files that a released package names by URL and checksum to Forgejo's generic package
# registry, with PACKAGE_REGISTRY_TOKEN: those in the `uploads` of the flake's package, at their paths
# there. The registry takes a file once: a rerun checks that the one it has is the same.
#
# usage: upload-registry.sh <package>, such as trevrpc-swift-release

uploads=$(nix build --no-link --print-out-paths ".#packages.x86_64-linux.$1.uploads")
# Assigned first, so that set -e stops at a failed find.
files=$(cd "$uploads" && find -L . -type f | sort)
test -n "$files"

while read -r file; do
  url=https://trev.zip/api/packages/llc/generic/${file#./}
  status=$(curl -sS -o /dev/null -w '%{http_code}' --upload-file "$uploads/$file" \
    -H @<(printf 'Authorization: token %s\n' "$PACKAGE_REGISTRY_TOKEN") "$url")
  case "$status" in
    201) echo "uploaded $url" ;;
    409) echo "$url is there already" ;;
    *)
      echo "uploading $url answered $status" >&2
      exit 1
      ;;
  esac

  # As users download it, without a login.
  curl -sSfL "$url" | cmp - "$uploads/$file"
done <<<"$files"
