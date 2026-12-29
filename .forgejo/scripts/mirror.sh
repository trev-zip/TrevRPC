#!/usr/bin/env bash
set -euo pipefail

# Mirrors a package's directory to a repository of its own for the release
# tagged on HEAD.
#
# usage: mirror.sh <directory> <repository> <package> <file>
#
# trevrpc-swift goes to github.com, as SwiftPM only reads a Package.swift at the
# root of a repository, tagged with a bare version, and the Swift Package Index
# only lists GitHub repositories. trevrpc-nim has a repository because Nimble
# takes every tag that ends in a version for one of the package's, such as those
# of the other packages here.
#
# The directory goes to the mirror as its own history: git subtree split
# rebuilds the same commits from the same history every time, and the release's
# <directory>/vX.Y.Z tag becomes vX.Y.Z there, on a commit of its own after
# them, with the <file> of the flake's <package>'s source. That file names the
# prebuilt runtime by its URL and checksum (see the package's
# native/release.nix), where the repository's names a build of the checkout.
# That commit too is the same every time, and it is not on main. main only moves
# forward: it takes the split only when the mirror's main is an ancestor of it,
# so an older release, rerun or run behind a newer one, pushes just its tag.
# The push is atomic, so a tag on the mirror that points elsewhere fails it
# without moving main, and so does a newer release that moved main after the
# check; a rerun then pushes the tag alone. Rerunning the newest release pushes
# the same commits again, which changes nothing.
#
# It pushes with MIRROR_KEY, a deploy key with write access to the mirror only,
# to github.com, and with MIRROR_TOKEN, a token of an account that can write to
# the mirror, to an HTTPS URL.

directory=$1 mirror=$2 package=$3 file=$4
# github.com's published Ed25519 host key (`gh api meta`).
github_host_key='ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOMqqnkVzrm0SdG6UOoqKLsabgH5C9okWi0dh2l9GKJl'

tag=$(git tag --points-at HEAD --list "$directory/v*")
if [ -z "$tag" ]; then
  echo "no $directory tag on $(git rev-parse HEAD), nothing to mirror"
  exit 0
fi

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
case "$mirror" in
  git@github.com:*)
    if [ -z "${MIRROR_KEY:-}" ]; then
      echo "MIRROR_KEY is not set" >&2
      exit 1
    fi
    printf '%s\n' "$MIRROR_KEY" >"$work/key"
    chmod 600 "$work/key"
    printf 'github.com %s\n' "$github_host_key" >"$work/known_hosts"
    export GIT_SSH_COMMAND="ssh -i $work/key -o IdentitiesOnly=yes -o StrictHostKeyChecking=yes -o UserKnownHostsFile=$work/known_hosts"
    ;;
  https://*)
    if [ -z "${MIRROR_TOKEN:-}" ]; then
      echo "MIRROR_TOKEN is not set" >&2
      exit 1
    fi
    # The token goes to git in the environment, not on its command line, and
    # only for the mirror.
    export GIT_CONFIG_COUNT=1
    export GIT_CONFIG_KEY_0="http.$mirror.extraHeader"
    export GIT_CONFIG_VALUE_0="Authorization: token $MIRROR_TOKEN"
    ;;
esac

split=$(git subtree split --quiet --prefix="$directory" HEAD)
version=${tag#"$directory/"}

source=$(nix build --no-link --print-out-paths ".#packages.x86_64-linux.$package.src")
if ! git cat-file -e "$split:$file"; then
  echo "the split has no $file to replace" >&2
  exit 1
fi
released=$(git hash-object -w "$source/$file")
export GIT_INDEX_FILE="$work/index"
git read-tree "$split"
git update-index --cacheinfo "100644,$released,$file"
tree=$(git write-tree)
unset GIT_INDEX_FILE
# By whom and when the split's last commit was made.
who() { git show -s --format="$1" "$split"; }
GIT_AUTHOR_NAME=$(who %an) GIT_AUTHOR_EMAIL=$(who %ae) GIT_AUTHOR_DATE=$(who %aI)
GIT_COMMITTER_NAME=$(who %cn) GIT_COMMITTER_EMAIL=$(who %ce) GIT_COMMITTER_DATE=$(who %cI)
export GIT_AUTHOR_NAME GIT_AUTHOR_EMAIL GIT_AUTHOR_DATE
export GIT_COMMITTER_NAME GIT_COMMITTER_EMAIL GIT_COMMITTER_DATE
release=$(git commit-tree "$tree" -p "$split" -m "chore: release $version")

refs=("$release:refs/tags/$version")
# Assigned first, so that set -e stops at a failed ls-remote instead of reading
# it as an empty mirror.
mirror_main=$(git ls-remote "$mirror" refs/heads/main)
if [ -z "$mirror_main" ]; then
  refs+=("$split:refs/heads/main")
else
  git fetch --quiet "$mirror" main
  if git merge-base --is-ancestor FETCH_HEAD "$split"; then
    refs+=("$split:refs/heads/main")
  else
    echo "the mirror's main is not an ancestor of $tag, pushing only its tag"
  fi
fi
git push --atomic "$mirror" "${refs[@]}"
