# What a release of trevrpc-swift publishes: the package's source, whose Package.swift names the bundle
# with every platform's library by its URL and checksum, and as `uploads`, that bundle's archive by its
# path in Forgejo's generic package registry. flake-release puts the source in the Forgejo Swift
# registry, .forgejo/scripts/upload-registry.sh uploads the archive, and .forgejo/scripts/mirror.sh
# tags the GitHub mirror.
{
  lib,
  stdenvNoCC,
  callPackage,
  linkFarm,
  runCommand,
  zip,
  unzip,
  trevrpc-swift,
  # Has the build for each platform, by triple.
  trevrpc-swift-native,
  # Whether the bundle has the library of every platform, as a release does, or only of the one it is
  # built on, which is what the checks test.
  cross ? true,
}:
let
  inherit (trevrpc-swift) version;
  name = "TrevRPCNative.artifactbundle.zip";
  # A package of Forgejo's generic registry, which takes a file once and lets everyone read it.
  path = "trevrpc-swift-native/${version}/${name}";
  url = "https://trev.zip/api/packages/llc/generic/${path}";

  licenses = callPackage ../../nix/licenses { } {
    name = "trevrpc-swift-third-party-licenses";
    subject = "The static libraries of TrevRPCNative.artifactbundle contain";
    package = trevrpc-swift-native;
    manifestPath = "crates/trevrpc-swift/Cargo.toml";
    about = ./about.toml;
    # The program that links them brings the C runtime.
    toolchains = false;
    expressions = [
      "MIT"
      "Apache-2.0"
      "BSD-2-Clause"
      "BSD-3-Clause"
      "ISC"
      "Unicode-3.0"
      "Zlib"
    ];
  };

  bundle = callPackage ./. { } {
    inherit version licenses;
    natives =
      if cross then
        [
          trevrpc-swift-native.x86_64-unknown-linux-gnu
          trevrpc-swift-native.aarch64-unknown-linux-gnu
          trevrpc-swift-native.x86_64-unknown-linux-musl
          trevrpc-swift-native.aarch64-unknown-linux-musl
          trevrpc-swift-native.arm64-apple-darwin
        ]
      else
        [ trevrpc-swift-native ];
  };

  # The same bytes from the same bundle, since the checksum is in the source.
  archive = runCommand name { nativeBuildInputs = [ zip ]; } ''
    cp -R --no-preserve=mode ${bundle}/* .
    find TrevRPCNative.artifactbundle -exec touch -d 1980-01-01T00:00:00Z {} +
    find TrevRPCNative.artifactbundle -type f | sort | TZ=UTC zip -9 -X -q "$out" -@
  '';
in
stdenvNoCC.mkDerivation {
  # The registry's name of the package.
  pname = "trevrpc-swift";
  inherit version;

  src = runCommand "source" { } ''
    cp -R --no-preserve=mode ${trevrpc-swift.src} "$out"
    checksum=$(sha256sum ${archive} | cut -d' ' -f1)
    substituteInPlace "$out/Package.swift" --replace-fail \
      'path: "TrevRPCNative.artifactbundle"' "url: \"${url}\", checksum: \"$checksum\""
  '';

  dontConfigure = true;
  dontBuild = true;
  # Empty, so that the release has no archive of it.
  installPhase = ''
    runHook preInstall
    mkdir -p "$out"
    runHook postInstall
  '';

  # Every library that the bundle names is in it, with the functions of the header.
  doInstallCheck = true;
  nativeInstallCheckInputs = [ unzip ];
  installCheckPhase = ''
    runHook preInstallCheck
    unzip -q ${archive} -d "$TMPDIR/bundle"
    cd "$TMPDIR/bundle/TrevRPCNative.artifactbundle"
    libraries=$(grep -oE '"[^"]+\.a"' info.json | tr -d '"')
    test "$(wc -l <<<"$libraries")" = ${if cross then "14" else "1"}
    for library in $libraries; do
      grep -q trv_channel_new "$library"
    done
    test -s include/trevrpc_swift.h && test -s THIRD-PARTY-LICENSES
    runHook postInstallCheck
  '';

  passthru = {
    inherit bundle;
    uploads = linkFarm "trevrpc-swift-uploads" { ${path} = archive; };
    # The trevrpc-swift-release check has the library of the platform it runs on.
    packageCheck = !cross;
  };

  meta = {
    description = "The release of TrevRPC's Swift client";
    # Without a source in the repository, only this says which tag it is released to.
    releaseNamespace = "trevrpc-swift";
    homepage = "https://trev.zip/llc/TrevRPC";
    license = lib.licenses.mit;
    platforms = [ "x86_64-linux" ];
    sourceProvenance = [ lib.sourceTypes.fromSource ];
    maintainers = [ lib.maintainers.spotdemo4 ];
  };
}
