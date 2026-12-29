# What a release of trevrpc-nim publishes: the package's source, whose archives.nim names the archive
# with each platform's build of the native library by its URL and checksum, and as `uploads`, those
# archives, by their path in Forgejo's generic package registry.
# .forgejo/scripts/upload-registry.sh uploads them, and .forgejo/scripts/mirror.sh puts the source in
# the repository that Nimble installs trevrpc from.
{
  lib,
  stdenvNoCC,
  callPackage,
  curl,
  linkFarm,
  nim,
  protobuf,
  runCommand,
  licenseFile,
  trevrpc-nim,
  # Has the build for each platform, by triple.
  trevrpc-nim-native,
  # Whether to have the library of every platform, as a release does, or only of the one it is built
  # on, which is what the checks test.
  cross ? true,
}:
let
  inherit (trevrpc-nim) version;

  # By what src/trevrpc/native.nim calls the platforms.
  here =
    let
      inherit (stdenvNoCC.hostPlatform) isDarwin parsed;
    in
    "${parsed.cpu.name}-${if isDarwin then "macos" else "linux-gnu"}";
  natives =
    if cross then
      {
        x86_64-linux-gnu = trevrpc-nim-native;
        aarch64-linux-gnu = trevrpc-nim-native.aarch64-unknown-linux-gnu;
        x86_64-linux-musl = trevrpc-nim-native.x86_64-unknown-linux-musl;
        aarch64-linux-musl = trevrpc-nim-native.aarch64-unknown-linux-musl;
        aarch64-macos = trevrpc-nim-native.arm64-apple-darwin;
        x86_64-windows = trevrpc-nim-native.x86_64-w64-mingw32;
      }
    else
      { ${here} = trevrpc-nim-native; };

  # A path of Forgejo's generic registry, which takes a file once and lets everyone read it.
  path = target: "trevrpc-nim-native/${version}/${target}.tar.gz";
  registry = "https://trev.zip/api/packages/llc/generic";

  licenses = callPackage ../../nix/licenses { } {
    name = "trevrpc-nim-third-party-licenses";
    subject = "The static library of trevrpc for Nim, lib/libtrevrpc_ffi.a, contains";
    package = trevrpc-nim-native;
    manifestPath = "crates/trevrpc-ffi/Cargo.toml";
    about = ./about.toml;
    # The program that links it brings the C runtime.
    toolchains = false;
    expressions = [
      "MIT"
      "Apache-2.0"
      "BSD-2-Clause"
      "BSD-3-Clause"
      "CDLA-Permissive-2.0"
      "ISC"
      "Unicode-3.0"
      "Zlib"
    ];
  };

  # The same bytes from the same library, since the checksum is in the source.
  archive =
    target: native:
    runCommand "trevrpc-nim-native-${target}.tar.gz" { } ''
      mkdir -p native/lib
      cp -R --no-preserve=mode ${native}/include native/
      cp --no-preserve=mode ${native}/lib/libtrevrpc_ffi.a native/lib/
      cp --no-preserve=mode ${licenseFile} native/LICENSE
      cp --no-preserve=mode ${licenses} native/THIRD-PARTY-LICENSES
      tar --sort=name --owner=0 --group=0 --numeric-owner --mtime=@315532800 --format=ustar \
        -C native -c . | gzip -9n >"$out"
    '';
  archives = lib.mapAttrs archive natives;

  # The package's source with the archives that `base` has.
  source =
    base:
    let
      entries = lib.concatStrings (
        lib.mapAttrsToList (target: archive: ''
          printf '  (\n    target: "%s",\n    url: "%s",\n    sha256: "%s",\n  ),\n' ${target} \
            "${base}/${path target}" "$(sha256sum ${archive} | cut -d' ' -f1)"
        '') archives
      );
    in
    runCommand "source" { } ''
      cp -R --no-preserve=mode ${package} "$out"
      {
        sed '/^const nativeArchives/,$d' ${package}/src/trevrpc/archives.nim
        echo 'const nativeArchives*: seq[Archive] = @['
        ${entries}
        echo ']'
      } >"$out/src/trevrpc/archives.nim"
    '';

  # What is in the package's own repository, that a user has of it.
  package = lib.fileset.toSource {
    root = ../.;
    fileset = lib.fileset.unions [
      ../LICENSE
      ../README.md
      ../src
      ../trevrpc.nimble
    ];
  };

  uploads = linkFarm "trevrpc-nim-uploads" (
    lib.mapAttrs' (target: lib.nameValuePair (path target)) archives
  );

  # The newest glibc symbols that a program may need: those of RHEL 9, Debian 12 and Ubuntu 22.04.
  glibc = "2.34";

  # Compiles a user's program for a platform, with that platform's C compiler.
  compile =
    target: native:
    let
      inherit (native.stdenv) cc hostPlatform;
      compiler = if cc.isClang then "clang" else "gcc";
      flags = [
        "--nimcache:cache-${target}"
        "--out:greet-${target}"
        "--cpu:${if hostPlatform.isAarch64 then "arm64" else "amd64"}"
        "--cc:${compiler}"
        "--${compiler}.exe:${cc}/bin/${cc.targetPrefix}cc"
        "--${compiler}.linkerexe:${cc}/bin/${cc.targetPrefix}cc"
        "--path:${source "file://${uploads}"}/src"
      ]
      ++ lib.optionals hostPlatform.isLinux [ "--os:linux" ]
      ++ lib.optionals hostPlatform.isMusl [ "--define:musl" ]
      ++ lib.optionals hostPlatform.isDarwin [ "--os:macosx" ]
      ++ lib.optionals hostPlatform.isMinGW [
        "--os:windows"
        # In place of what Nim links with on the system that it runs on.
        "--${compiler}.options.linker:-L${native.threads}/lib"
      ];
    in
    ''
      nim c --hints:off --define:release ${lib.escapeShellArgs flags} greet.nim
    ''
    + lib.optionalString (cross && hostPlatform.isLinux && hostPlatform.isGnu) ''
      newest=$(grep -aoE 'GLIBC_[0-9]+(\.[0-9]+)+' greet-${target} | sort -uV | tail -n1)
      if [ "$(printf 'GLIBC_${glibc}\n%s\n' "$newest" | sort -V | tail -n1)" != GLIBC_${glibc} ]; then
        echo "a program for ${target} needs $newest, newer than its users may have" >&2
        exit 1
      fi
    '';
in
stdenvNoCC.mkDerivation {
  pname = "trevrpc-nim";
  inherit version;

  src = source registry;

  dontConfigure = true;
  dontBuild = true;
  # Empty, so that the release has no archive of it.
  installPhase = ''
    runHook preInstall
    mkdir -p "$out"
    runHook postInstall
  '';

  # A program of a user compiles with what is released, for every platform, with the archives that it
  # downloads from the store instead of the registry. The one for this platform runs.
  doInstallCheck = true;
  nativeInstallCheckInputs = [
    curl
    nim
    protobuf
  ];
  __darwinAllowLocalNetworking = true;
  installCheckPhase = ''
    runHook preInstallCheck
    export XDG_CACHE_HOME="$TMPDIR/cache" HOME="$TMPDIR/home"
    cp -R --no-preserve=mode ${../tests/installed} "$TMPDIR/program"
    cd "$TMPDIR/program"
    cp ${trevrpc-nim.nimbleDeps}/paths.nims config.nims

    # What the registry answers is not what was released.
    cp -R --no-preserve=mode ${source "file://${uploads}"} "$TMPDIR/forged"
    sed -i -E 's/sha256: "[0-9a-f]+"/sha256: "${lib.fakeSha256}"/' \
      "$TMPDIR/forged/src/trevrpc/archives.nim"
    if nim c --hints:off --path:"$TMPDIR/forged/src" greet.nim >"$TMPDIR/refused" 2>&1; then
      echo "it linked an archive with another checksum" >&2
      exit 1
    fi
    grep -F 'its SHA-256 is' "$TMPDIR/refused"
    test -z "$(find "$TMPDIR" -name libtrevrpc_ffi.a)"
  ''
  + lib.concatStrings (lib.mapAttrsToList compile natives)
  + ''
    test "$(./greet-${here})" = "Hello, Nim"
    runHook postInstallCheck
  '';

  passthru = {
    inherit uploads;
    # The trevrpc-nim-release check has the library of the platform it runs on.
    packageCheck = !cross;
  };

  meta = {
    description = "The release of TrevRPC's Nim client and server";
    # Without a source in the repository, only this says which tag it is released to.
    releaseNamespace = "trevrpc-nim";
    homepage = "https://trev.zip/llc/TrevRPC";
    license = lib.licenses.mit;
    platforms = if cross then [ "x86_64-linux" ] else lib.platforms.unix;
    sourceProvenance = [ lib.sourceTypes.fromSource ];
    maintainers = [ lib.maintainers.spotdemo4 ];
  };
}
