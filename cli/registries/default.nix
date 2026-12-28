# The CLI's npm and PyPI packages, which carry the executables of targets.nix: npm has a package for
# each platform and @trevrpc/cli, which depends on them and runs the one npm installed, and PyPI has
# a wheel for each platform. flake-release publishes a package's source, so the generated packages
# are the sources here, and the installed ones are only tested. Their outputs are empty, so that the
# release has no archives of them.
{
  lib,
  stdenvNoCC,
  runCommand,
  writeText,
  nodejs_26,
  procps,
  python3,
  trevrpc-cli,
  # Whether to package the executable of every platform, as a release does, or only trevrpc-cli's own,
  # as the one for this platform, which is what the checks test.
  cross ? true,
  # Has trevrpc-cli's build for each platform, by triple, with cross.
  crossBuilds ? { },
  licenseFile,
}:
let
  inherit (trevrpc-cli) version;
  inherit (trevrpc-cli.meta) description homepage;

  # The licenses of the packages with an executable, and of what it links.
  license = trevrpc-cli.licenses.expression;
  licenses = {
    LICENSE = licenseFile;
    THIRD-PARTY-LICENSES = trevrpc-cli.licenses;
  };

  targets =
    map
      (
        target:
        let
          build = if cross then crossBuilds.${target.triple} else trevrpc-cli;
        in
        target
        // {
          executable = lib.getExe build;
          inherit (build.meta) mainProgram;
          npmName = "@trevrpc/cli-${target.platform}";
        }
      )
      (
        lib.filter (target: cross || target.platform == "linux-x64") (
          import ./targets.nix {
            inherit (crossBuilds.arm64-apple-darwin.stdenv.hostPlatform) darwinMinVersion;
          }
        )
      );

  # A package that flake-release publishes from `src`, for the cli/v<version> release: without a
  # source in the repository, only releaseNamespace says which tag it goes to.
  mkRegistryPackage =
    args:
    stdenvNoCC.mkDerivation (
      {
        inherit version;
        dontConfigure = true;
        dontBuild = true;
        installPhase = ''
          runHook preInstall
          mkdir -p "$out"
          runHook postInstall
        '';
      }
      // args
      // {
        passthru = args.passthru // {
          packageCheck = !cross;
        };
        meta = {
          inherit homepage;
          inherit (trevrpc-cli.meta) license maintainers sourceProvenance;
          description = "${description}, for ${args.passthru.registry}";
          releaseNamespace = "cli";
          # Where the release builds the executables of the other platforms.
          platforms = [ "x86_64-linux" ];
        };
      }
    );

  # The directory of an npm package: its package.json and `files`, by name.
  npmSource =
    name: manifest: files:
    runCommand name { } (
      ''
        mkdir -p "$out/bin"
      ''
      + lib.concatStrings (
        lib.mapAttrsToList (path: file: ''
          install -m ${if lib.hasPrefix "bin/" path then "755" else "644"} ${file} "$out/${path}"
        '') (files // { "package.json" = writeText "package.json" (builtins.toJSON manifest); })
      )
    );

  npmManifest = {
    inherit version homepage;
    bugs.url = "${homepage}/issues";
    repository = {
      type = "git";
      url = "${homepage}.git";
      directory = "cli";
    };
    files = [
      "bin"
      "THIRD-PARTY-LICENSES"
    ];
    publishConfig.access = "public";
  };

  npmPlatforms = lib.listToAttrs (
    map (
      target:
      lib.nameValuePair target.platform (mkRegistryPackage {
        pname = "trevrpc-cli-npm-${target.platform}";
        src =
          npmSource "trevrpc-cli-npm-${target.platform}"
            (
              npmManifest
              // {
                inherit license;
                name = target.npmName;
                description = "The ${target.platform} executable of @trevrpc/cli";
                os = [ (lib.head (lib.splitString "-" target.platform)) ];
                cpu = [ (lib.last (lib.splitString "-" target.platform)) ];
                # Yarn's Plug'n'Play would run it from a zip file otherwise.
                preferUnplugged = true;
              }
            )
            (
              licenses
              // {
                "bin/${target.mainProgram}" = target.executable;
              }
            );
        passthru.registry = "npm on ${target.platform}";
      })
    ) targets
  );

  # Runs an installed trevrpc, which finds the well-known types and its generators in itself, on
  # protos in the current directory.
  testInstalled = trevrpc: ''
    test "$(${trevrpc} --version)" = "$(${lib.getExe trevrpc-cli} --version)"
    mkdir proto
    cp ${testProto} proto/test.proto
    ${trevrpc} generate --rust generated proto
    ${lib.getExe trevrpc-cli} generate --rust expected proto
    diff -r expected generated
    echo 'syntax = "proto4";' > invalid.proto
    status=0
    ${trevrpc} generate --rust invalid invalid.proto || status=$?
    test "$status" -eq 1
  '';
  testProto = writeText "test.proto" ''
    syntax = "proto3";
    package test;
    import "google/protobuf/empty.proto";
    message Request { string name = 1; }
    service Greeter { rpc Greet(Request) returns (google.protobuf.Empty); }
  '';
in
{
  npm = mkRegistryPackage {
    pname = "trevrpc-cli-npm";
    src =
      npmSource "trevrpc-cli-npm"
        (
          npmManifest
          // {
            inherit description;
            name = "@trevrpc/cli";
            license = "MIT";
            keywords = [
              "trevrpc"
              "protobuf"
              "codegen"
              "rpc"
              "quic"
            ];
            bin.trevrpc = "bin/trevrpc.js";
            main = "index.js";
            files = [
              "bin"
              "index.js"
            ];
            engines.node = ">=18";
            optionalDependencies = lib.listToAttrs (
              map (target: lib.nameValuePair target.npmName version) targets
            );
          }
        )
        {
          LICENSE = licenseFile;
          "README.md" = ./README.md;
          "bin/trevrpc.js" = ./trevrpc.js;
          "index.js" = ./index.js;
        };

    doInstallCheck = true;
    nativeInstallCheckInputs = [
      nodejs_26
      procps
    ];
    installCheckPhase = ''
      runHook preInstallCheck
      export HOME=$(mktemp -d)
      cd "$(mktemp -d)"
      npm pack --silent ${
        lib.concatMapStringsSep " " (package: package.src) (lib.attrValues npmPlatforms)
      } "$src"
      npm install --offline --no-audit --no-fund \
        ./trevrpc-cli-${version}.tgz ./trevrpc-cli-linux-x64-${version}.tgz
      # The sandbox has no /usr/bin/env.
      patchShebangs --build node_modules/@trevrpc/cli/bin
      ${testInstalled "node_modules/.bin/trevrpc"}

      # Tools such as @trevrpc/proto-import run the executable itself.
      test "$(node -p 'require("@trevrpc/cli").findExecutable()')" = \
        "$PWD/node_modules/@trevrpc/cli-linux-x64/bin/trevrpc"

      # Runs trevrpc watch until $1, a signal, is sent to the launcher or to trevrpc, as $2 says, and
      # checks that neither is left and that the launcher ended with status $3.
      stop() {
        # Emptied here, as the launcher's redirection may come after grep reads the last run's.
        : >watch.log
        node_modules/.bin/trevrpc watch --rust watched proto 2>watch.log &
        launcher=$!
        until grep -q "watching for changes" watch.log; do
          kill -0 "$launcher"
          sleep 0.1
        done
        trevrpc=$(pgrep -f "cli-linux-x64/bin/trevrpc watch")
        kill -s "$1" "''${!2}"
        status=0
        wait "$launcher" || status=$?
        if [ "$status" -ne "$3" ] || kill -0 "$trevrpc" 2>/dev/null; then
          echo "SIG$1 to the $2 ended the launcher with $status, or left trevrpc running" >&2
          exit 1
        fi
      }
      # npm and process managers may signal the launcher alone.
      stop TERM launcher 143
      stop INT launcher 130
      # The launcher ends as trevrpc does, also by a signal that doesn't end Node.
      stop KILL trevrpc 137
      stop USR1 trevrpc 138

      rm -r node_modules/@trevrpc/cli-linux-x64
      if node_modules/.bin/trevrpc --version 2>missing; then
        echo "trevrpc ran without its executable" >&2
        exit 1
      fi
      grep -F "@trevrpc/cli-linux-x64 isn't installed" missing
      runHook postInstallCheck
    '';

    passthru = npmPlatforms // {
      registry = "npm";
    };
  };

  pypi = mkRegistryPackage {
    pname = "trevrpc-cli-pypi";
    src = runCommand "trevrpc-cli-pypi" { nativeBuildInputs = [ python3 ]; } ''
      mkdir "$out"
      python3 -I ${../../nix/wheels.py} "$out" ${
        writeText "wheels.json" (
          builtins.toJSON {
            inherit
              version
              license
              licenses
              description
              ;
            name = "trevrpc-cli";
            keywords = "rpc,quic,protobuf,protoc,code generation";
            classifiers = [
              "Development Status :: 3 - Alpha"
              "Environment :: Console"
              "Intended Audience :: Developers"
              "Programming Language :: Rust"
              "Topic :: Software Development :: Code Generators"
            ];
            urls = {
              Homepage = homepage;
              Documentation = "${homepage}/src/branch/main/cli";
              Repository = homepage;
              Issues = "${homepage}/issues";
              Changelog = "${homepage}/releases";
            };
            readme = ./README.md;
            wheels = map (target: {
              tags = map (tag: "py3-none-${tag}") target.wheelTags;
              files."trevrpc_cli-${version}.data/scripts/${builtins.unsafeDiscardStringContext (baseNameOf target.executable)}" =
                target.executable;
            }) targets;
          }
        )
      }
    '';

    doInstallCheck = true;
    nativeInstallCheckInputs = [
      python3
      python3.pkgs.twine
    ];
    installCheckPhase = ''
      runHook preInstallCheck
      export HOME=$(mktemp -d)
      cd "$(mktemp -d)"
      twine check --strict "$src"/*.whl
      python3 -m venv venv
      venv/bin/pip install --no-index --find-links "$src" trevrpc-cli==${version}
      ${testInstalled "venv/bin/trevrpc"}
      runHook postInstallCheck
    '';

    passthru.registry = "PyPI";
  };
}
