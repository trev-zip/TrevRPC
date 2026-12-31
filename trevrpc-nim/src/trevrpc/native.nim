## Has the C compiler use the native library, trevrpc-ffi, which a release of this package downloads
## the first time that a program with it is compiled.

import std/[compilesettings, macros, os, strutils]
from system/nimscript import buildCPU, buildOS
import ./archives

{.used.}

const
  trevrpcFfi {.strdefine.} = ""
    ## A directory with another build of the library to use: `-d:trevrpcFfi=path`, relative to the
    ## project's main file, with `include/trevrpc.h` and `lib/libtrevrpc_ffi.a`.
  trevrpcTarget {.strdefine.} = ""
    ## The platform to take the library for, such as `x86_64-linux-musl`, if it is not the one that
    ## Nim compiles for.

# What follows is about the system that Nim runs on, buildOS, while `os`, defined(windows) and the like
# are about the one that it compiles for.

proc quote(argument: string): string =
  if buildOS == "windows":
    quoteShellWindows(argument)
  else:
    quoteShellPosix(argument)

proc cacheDirectory(): string =
  ## Where users' caches are.
  result =
    case buildOS
    of "windows":
      getEnv("LOCALAPPDATA")
    of "macosx":
      getEnv("HOME") & "/Library/Caches"
    else:
      getEnv("XDG_CACHE_HOME", getEnv("HOME") & "/.cache")
  result = result.replace('\\', '/') & "/trevrpc-nim"

proc canRun(): bool =
  ## Whether Nim runs programs now, which `nim check` and nimsuggest do not. They need no library.
  # Only a shell has echo on Windows, where Nim starts programs without one.
  const command = if buildOS == "windows": "cmd /c echo yes" else: "echo yes"
  gorgeEx(command).output.strip == "yes"

proc usesMusl(): bool =
  ## Whether the C library is musl. Nim has no name for it, but `-d:musl` is what programs define.
  if defined(musl):
    return true
  hostOS == buildOS and hostCPU == buildCPU and
    "musl" in gorgeEx("ldd --version 2>&1").output

proc currentTarget(): string =
  if trevrpcTarget.len > 0:
    return trevrpcTarget
  let cpu =
    case hostCPU
    of "amd64": "x86_64"
    of "arm64": "aarch64"
    else: hostCPU
  let system =
    case hostOS
    of "linux":
      if usesMusl(): "linux-musl" else: "linux-gnu"
    of "macosx":
      "macos"
    else:
      hostOS
  cpu & "-" & system

const
  posixDownload = """
set -eu
umask 022
mkdir -p "$(dirname "$directory")"
work=$(mktemp -d "$directory.XXXXXX")
trap 'rm -rf "$work"' EXIT
archive=$work/archive.tar.gz
if command -v curl >/dev/null; then
  curl -fsSL --retry 3 -o "$archive" "$url"
else
  wget -q -O "$archive" "$url"
fi
if command -v sha256sum >/dev/null; then
  actual=$(sha256sum "$archive")
else
  actual=$(shasum -a 256 "$archive")
fi
actual=${actual%% *}
if [ "$actual" != "$sha256" ]; then
  echo "its SHA-256 is $actual, not $sha256"
  exit 1
fi
mkdir "$work/native"
tar -xzf "$archive" -C "$work/native"
[ -d "$directory" ] || mv "$work/native" "$directory"
rm -rf "$directory/native"
"""
    ## Moves the directory into place whole, since other compilers may look for it. Where one of them
    ## was faster, it may end up in theirs, and is removed from there.
  windowsDownload = """
$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'
[Net.ServicePointManager]::SecurityProtocol = [Net.SecurityProtocolType]::Tls12
$work = $directory + '.' + [Guid]::NewGuid()
try {
  $native = New-Item -ItemType Directory -Force (Join-Path $work 'native')
  $archive = Join-Path $work 'archive.tar.gz'
  Invoke-WebRequest -UseBasicParsing -Uri $url -OutFile $archive
  $actual = (Get-FileHash -Algorithm SHA256 $archive).Hash
  if ($actual -ne $sha256) { throw ('its SHA-256 is ' + $actual + ', not ' + $sha256) }
  tar -xzf $archive -C $native
  if ($LASTEXITCODE -ne 0) { throw 'tar failed' }
  if (-not (Test-Path $directory)) { Move-Item $native $directory }
  Remove-Item -Recurse -Force -ErrorAction SilentlyContinue (Join-Path $directory 'native')
} catch {
  Write-Output $_.Exception.Message
  exit 1
} finally {
  Remove-Item -Recurse -Force -ErrorAction SilentlyContinue $work
}
"""

proc download(archive: Archive, directory: string) =
  ## Puts what is in an archive into a new directory.
  echo "trevrpc: downloading ", archive.url
  let values = {"directory": directory, "url": archive.url, "sha256": archive.sha256}
  var script: string
  when buildOS == "windows":
    # An argument in double quotes, of which the script has none itself.
    for (name, value) in values:
      script.add "$" & name & " = '" & value.replace("'", "''") & "'\n"
    script.add windowsDownload
    script = "powershell -NoProfile -NonInteractive -Command \"" & script & "\""
  else:
    for (name, value) in values:
      script.add name & "=" & quoteShellPosix(value) & "\n"
    script.add posixDownload
  let (output, code) = gorgeEx(script)
  if code != 0 or not dirExists(directory):
    error(
      "trevrpc's native library could not be downloaded from " & archive.url & ": " &
        output.strip & "\nTo use one that is there already, compile with " &
        "-d:trevrpcFfi=path/to/directory, where that archive was unpacked."
    )

type Native = tuple[includes, library: string]

proc nativeIn(directory: string): Native =
  (directory & "/include", directory & "/lib/libtrevrpc_ffi.a")

proc findNative(): Native =
  ## The directory of the library's header, and the library.
  if trevrpcFfi.len > 0:
    return
      nativeIn(trevrpcFfi.absolutePath(querySetting(projectPath)).replace('\\', '/'))
  if not canRun():
    return
  if nativeArchives.len == 0:
    # The repository, with what cargo built in it.
    const rust =
      currentSourcePath().replace('\\', '/').rsplit('/', 4)[0] & "/trevrpc-rust"
    result =
      (rust & "/crates/trevrpc-ffi/include", rust & "/target/debug/libtrevrpc_ffi.a")
    if not fileExists(result.library):
      error(
        "this is trevrpc's source, without its native library: use a release, or build the library, " &
          "with `cargo build -p trevrpc-ffi` in trevrpc-rust, or name a directory that has it with " &
          "-d:trevrpcFfi=path/to/directory"
      )
    return
  let target = currentTarget()
  var targets: seq[string]
  for archive in nativeArchives:
    if archive.target == target:
      let directory = cacheDirectory() & "/" & archive.sha256
      if not dirExists(directory):
        download(archive, directory)
      return nativeIn(directory)
    targets.add archive.target
  error(
    "trevrpc has no native library for " & target & ", only for " & targets.join(", ")
  )

const
  native = findNative()
  systemLibraries =
    # The compiler links whatever else the library needs by itself.
    when defined(linux):
      "-lm -lpthread -ldl"
    elif defined(windows):
      "-luserenv" # Not for the released library, whose optimization drops what uses it.
    else:
      ""

{.passc: "-I" & quote(native.includes).}
{.passl: quote(native.library) & " " & systemLibraries.}
