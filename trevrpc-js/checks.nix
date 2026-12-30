# The npm packages' checks, which the flake names trevrpc-js-<name>. The packages run the tests.
{
  callPackage,
  lib,
  oxfmt,
  oxlint,
  pkgs,
  playwright-driver,
  runCommand,
  typescript,
  packages,
}:
let
  # A package's derivation as a consumer gets it whose nixpkgs has another Playwright, or null if it
  # doesn't evaluate. Its own files take what they need from callPackage, so that has to give them
  # the other one too.
  withOtherPlaywright =
    package:
    let
      others = {
        playwright-driver = playwright-driver // {
          version = "0.0.0";
        };
      };
      overridden = package.override (
        builtins.intersectAttrs (lib.functionArgs package.override) (
          others // { callPackage = lib.callPackageWith (pkgs // others); }
        )
      );
      derivation = builtins.tryEval overridden.drvPath;
    in
    if derivation.success then derivation.value else null;
in
{
  # oxlint's type-aware rules and tsc read the interop clients the build generates. The source has
  # no zstd workspace to build, and @trevrpc/zstd comes built.
  lint = {
    src = packages.trevrpc-js;
    packages = [
      oxfmt
      oxlint
    ];
    script = ''
      oxfmt --check
      npm run build:client
      oxlint --deny-warnings
      npm exec -- tsc -p tsconfig.json
    '';
  };

  # oxlint's type-aware rules and tsc read the test client the build generates. `npm run lint` gives
  # oxlint the adapter's own directories, so it doesn't follow the link to trevrpc-js.
  effect-lint = {
    src = packages.trevrpc-js-effect;
    packages = [
      oxfmt
      oxlint
    ];
    script = ''
      oxfmt --check
      npm run build
      npm run lint
      npm exec -- tsc -p tsconfig.json
    '';
  };

  # The tests of the Effect adapter's server, which need the addon, as trevrpc-js-interop-node runs
  # those of the server itself.
  effect-node = {
    src = packages.trevrpc-js-effect.overrideAttrs { __darwinAllowLocalNetworking = true; };
    script = ''
      npm run build
      NODE_PATH=${packages.trevrpc-js-native}/lib/node_modules npm run test:node
    '';
  };

  # As effect-lint.
  protovalidate-lint = {
    src = packages.trevrpc-js-protovalidate;
    packages = [
      oxfmt
      oxlint
    ];
    script = ''
      oxfmt --check
      npm run build
      npm run lint
      npm exec -- tsc -p tsconfig.json
    '';
  };

  # As effect-lint.
  opentelemetry-lint = {
    src = packages.trevrpc-js-opentelemetry;
    packages = [
      oxfmt
      oxlint
    ];
    script = ''
      oxfmt --check
      npm run build
      npm run lint
      npm exec -- tsc -p tsconfig.json
    '';
  };

  # As effect-node, for the calls of @trevrpc/opentelemetry's tests.
  opentelemetry-node = {
    src = packages.trevrpc-js-opentelemetry.overrideAttrs { __darwinAllowLocalNetworking = true; };
    script = ''
      npm run build
      NODE_PATH=${packages.trevrpc-js-native}/lib/node_modules npm run test:node
    '';
  };

  # As effect-lint, but it generates nothing to build.
  proto-import-lint = {
    src = packages.trevrpc-js-proto-import;
    packages = [
      oxfmt
      oxlint
    ];
    script = ''
      oxfmt --check
      npm run lint
      npm exec -- tsc -p tsconfig.json
    '';
  };

  # The package has no dependencies, so tsc comes from nixpkgs; its tsconfig maps @trevrpc/qmux to
  # its declarations for the type tests.
  qmux-lint = {
    src = packages.trevrpc-js-qmux;
    packages = [
      oxfmt
      oxlint
      typescript
    ];
    script = ''
      oxfmt --check
      oxlint --deny-warnings src test
      tsc -p tsconfig.json
    '';
  };

  # As qmux-lint; its tsconfig maps @trevrpc/zstd to its declarations.
  zstd-lint = {
    src = packages.trevrpc-js-zstd;
    packages = [
      oxfmt
      oxlint
      typescript
    ];
    script = ''
      oxfmt --check
      oxlint --deny-warnings src test
      tsc -p tsconfig.json
    '';
  };

  protoc-gen-lint = {
    src = packages.trevrpc-js.protocGen;
    packages = [
      oxfmt
      oxlint
    ];
    script = ''
      oxfmt --check
      npm run lint
    '';
  };

  # That no package a consumer uses depends on the Playwright of nixpkgs, which differs from the npm
  # one that the interop CLI pins whenever a consumer's nixpkgs is older or newer than ours (#1294).
  # Each is checked on its own, as the override doesn't reach the packages it is given. The interop
  # package, which has to reject the other version, shows that the override reaches a package.
  playwright-version = runCommand "trevrpc-js-playwright-version" { } (
    assert lib.assertMsg (
      withOtherPlaywright packages.trevrpc-js-interop == null
    ) "trevrpc-js-interop evaluates with another version of playwright-driver than it pins";
    assert lib.all
      (
        name:
        lib.assertMsg (
          withOtherPlaywright packages.${name} == packages.${name}.drvPath
        ) "${name} depends on playwright-driver, which another nixpkgs has another version of"
      )
      [
        "trevrpc-js"
        "trevrpc-js-effect"
        "trevrpc-js-opentelemetry"
        "trevrpc-js-proto-import"
        "trevrpc-js-protovalidate"
        "trevrpc-js-qmux"
        "trevrpc-js-zstd"
      ];
    "touch $out"
  );

  # The npm tarballs as the release job packs them, from the sources and not the builds.
  release = callPackage ./release-check.nix {
    inherit (packages)
      trevrpc-js
      trevrpc-js-effect
      trevrpc-js-native
      trevrpc-js-opentelemetry
      trevrpc-js-proto-import
      trevrpc-js-protovalidate
      trevrpc-js-qmux
      trevrpc-js-zstd
      ;
  };
}
