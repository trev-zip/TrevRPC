## The archives of the native library, trevrpc-ffi's header and static library, for each platform.
##
## There are none in the repository: a release has this file with its own (see native/release.nix).

type Archive* = tuple[target, url, sha256: string]

const nativeArchives*: seq[Archive] = @[]
