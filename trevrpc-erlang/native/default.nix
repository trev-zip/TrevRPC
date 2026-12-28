# The Hex packages with trevrpc's library, one for each platform of targets.nix, as Hex has no
# packages with a file for each platform, and one with all of them would be over its 16 MiB. trevrpc
# depends on them all (see `requirements` and ../default.nix), and loads the library of the one for
# the platform it runs on (trevrpc_nif). flake-release publishes a package's source, so the generated
# packages are the sources here. Their outputs are empty, so that the release has no archives of them.
{
  lib,
  stdenvNoCC,
  callPackage,
  linkFarm,
  llvmPackages,
  patchelf,
  runCommand,
  writeText,
  licenseFile,
  # Has the build for each platform, by triple.
  trevrpc-erlang-native,
}:
let
  inherit (trevrpc-erlang-native) version;
  inherit (trevrpc-erlang-native.meta) homepage;

  targets = map (
    target:
    target
    // {
      name = "trevrpc_native_${target.platform}";
      native = if target ? triple then trevrpc-erlang-native.${target.triple} else trevrpc-erlang-native;
    }
  ) (import ./targets.nix);

  libraryName =
    target: "trevrpc_nif.${if target.native.stdenv.hostPlatform.isMinGW then "dll" else "so"}";

  # The newest glibc symbols a library may need: those of RHEL 9, Debian 12 and Ubuntu 22.04.
  glibc = "2.34";

  # The library of a platform as other systems load it: without the paths of Nix's libraries, and
  # needing only libraries that every such system has.
  library =
    target:
    let
      inherit (target.native.stdenv.hostPlatform) isLinux isMinGW;
    in
    runCommand "${target.name}-library"
      {
        nativeBuildInputs = [
          patchelf
          llvmPackages.llvm
        ];
      }
      (
        ''
          mkdir "$out"
          library=$out/${libraryName target}
          install -m644 ${target.native}/lib/${libraryName target} "$library"
        ''
        + (
          if isLinux then
            ''
              chmod u+w "$library"
              patchelf --remove-rpath "$library"
              chmod u-w "$library"
              newest=$(grep -aoE 'GLIBC_[0-9]+(\.[0-9]+)+' "$library" | sort -uV | tail -n1 || true)
              if [ -n "$newest" ] && [ "$(printf 'GLIBC_${glibc}\n%s\n' "$newest" | sort -V | tail -n1)" != GLIBC_${glibc} ]; then
                echo "the library needs $newest, newer than its users may have" >&2
                exit 1
              fi
              needed=$(patchelf --print-needed "$library")
              system='lib(c|m|dl|rt|pthread|gcc_s)\.so(\.[0-9]+)?|ld-linux.*'
            ''
          else if isMinGW then
            ''
              needed=$(llvm-objdump --private-headers "$library" | sed -n 's/^ *DLL Name: //p')
              system='(kernel32|ntdll|msvcrt|ws2_32|bcrypt|bcryptprimitives|advapi32|crypt32|userenv)\.dll|api-ms-win-.*\.dll'
            ''
          else
            ''
              needed=$(llvm-objdump --macho --dylibs-used "$library" | sed -n 's/^\t\(.*\) (compat.*/\1/p' \
                | grep -v '/libtrevrpc_nif\.dylib$')
              system='/usr/lib/.*|/System/Library/.*'
            ''
        )
        + ''
          echo "needs:" $needed
          test -n "$needed"
          if grep -vixE "$system" <<<"$needed"; then
            echo "the library needs the above, which its users may not have" >&2
            exit 1
          fi
        ''
      );

  # The licenses of the packages, TrevRPC's own included.
  thirdParty = callPackage ../../nix/licenses { } {
    name = "trevrpc-erlang-native-third-party-licenses";
    subject = "The native library of the trevrpc_native packages, priv/trevrpc_nif, contains";
    package = trevrpc-erlang-native;
    manifestPath = "crates/trevrpc-nif/Cargo.toml";
    about = ./about.toml;
    inherit expressions;
  };
  expressions = [
    "MIT"
    "Apache-2.0"
    "BSD-2-Clause"
    "BSD-3-Clause"
    "CDLA-Permissive-2.0"
    "ISC"
    "Unicode-3.0"
    "ZPL-2.1"
    "Zlib"
  ];

  # The rebar3 project of a platform, an application without modules, which rebar3, Mix and Gleam
  # build.
  source =
    target:
    let
      strings = lib.concatMapStringsSep ", " builtins.toJSON;
      # rebar3_hex leaves .so files out of a package, and says nothing, unless include_paths has them.
      application = writeText "${target.name}.app.src" ''
        {application, ${target.name}, [
            {description, "The native library of trevrpc for ${target.title}"},
            {vsn, "${version}"},
            {registered, []},
            {applications, [kernel, stdlib]},
            {env, []},
            {modules, []},
            {licenses, [${strings expressions}]},
            {links, [{"Source", "${homepage}"}]},
            {include_paths, ["priv/${libraryName target}", "THIRD-PARTY-LICENSES"]}
        ]}.
      '';
      config = writeText "rebar.config" ''
        {deps, []}.
      '';
      readme = writeText "README.md" ''
        # ${target.name}

        The native library of [`trevrpc`](https://hex.pm/packages/trevrpc) for ${target.title}, built from [TrevRPC](${homepage})'s `trevrpc-rust/crates/trevrpc-nif`.

        `trevrpc` depends on the package of each platform, at its own version, and loads the library of the one it runs on. There is no reason to depend on this package yourself.

        `THIRD-PARTY-LICENSES` has the licenses of what the library contains.
      '';
    in
    runCommand "${target.name}-${version}" { } ''
      install -Dm644 ${application} "$out/src/${target.name}.app.src"
      install -m644 ${config} "$out/rebar.config"
      install -m644 ${readme} "$out/README.md"
      install -m644 ${licenseFile} "$out/LICENSE"
      install -m644 ${thirdParty} "$out/THIRD-PARTY-LICENSES"
      install -Dm644 -t "$out/priv" ${library target}/*
    '';

  package =
    target:
    stdenvNoCC.mkDerivation {
      pname = "trevrpc-erlang-${builtins.replaceStrings [ "_" ] [ "-" ] target.name}";
      inherit version;
      src = source target;
      dontConfigure = true;
      dontBuild = true;
      installPhase = ''
        runHook preInstall
        mkdir -p "$out"
        runHook postInstall
      '';
      passthru.app = target.name;
      meta = {
        description = "The native library of trevrpc for ${target.title}";
        inherit homepage;
        inherit (trevrpc-erlang-native.meta) license maintainers sourceProvenance;
        # Without a source in the repository, only this says which tag they are released to: the
        # crate's. trevrpc's own would not do, as flake-release builds every package of a tag before it
        # publishes one, and trevrpc only builds once Hex has these.
        releaseNamespace = "trevrpc-rust/crates/trevrpc-nif";
        # Where the release builds the libraries of the other platforms.
        platforms = [ "x86_64-linux" ];
      };
    };
in
# Every package's source, by application, and each package by platform.
(linkFarm "trevrpc-erlang-platforms" (
  map (target: {
    inherit (target) name;
    path = source target;
  }) targets
)).overrideAttrs
  (previous: {
    passthru =
      (previous.passthru or { })
      // {
        inherit targets;
        # Cross builds, which only a release needs (see trevrpc-cross in the flake). The
        # trevrpc-erlang-platforms check builds the package of the platform it runs on.
        packageCheck = false;
      }
      // lib.listToAttrs (map (target: lib.nameValuePair target.platform (package target)) targets);
    meta = (previous.meta or { }) // {
      description = "The Hex packages with trevrpc's native library";
      platforms = [ "x86_64-linux" ];
    };
  })
