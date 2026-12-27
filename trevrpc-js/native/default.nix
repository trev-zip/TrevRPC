# @trevrpc/native, which loads the addon that runs trevrpc-js in Node.js, and a package for each
# platform with the addon. flake-release publishes a package's source, so the generated packages are
# the sources here: the checkout's package.json cannot name the platform packages, which no registry
# has before the release. The installed ones are only tested, except for @trevrpc/native itself,
# which is installed with the addon of the platform it is built on.
{
  lib,
  stdenvNoCC,
  runCommand,
  writeText,
  nodejs_26,
  patchelf,
  licenseFile,
  # Has the build for each platform, by triple.
  trevrpc-js-addon,
}:
let
  manifest = lib.importJSON ./package.json;
  inherit (manifest) version;

  # The platforms, as index.js names them.
  targets = [
    {
      # The release's own platform.
      addon = trevrpc-js-addon;
      platform = "linux-x64-gnu";
    }
    {
      addon = trevrpc-js-addon.aarch64-unknown-linux-gnu;
      platform = "linux-arm64-gnu";
    }
    {
      addon = trevrpc-js-addon.x86_64-unknown-linux-musl;
      platform = "linux-x64-musl";
    }
    {
      addon = trevrpc-js-addon.aarch64-unknown-linux-musl;
      platform = "linux-arm64-musl";
    }
    {
      addon = trevrpc-js-addon.x86_64-w64-mingw32;
      platform = "win32-x64";
    }
    {
      addon = trevrpc-js-addon.arm64-apple-darwin;
      platform = "darwin-arm64";
    }
  ];

  # The newest glibc symbols that the glibc addons may need, as README.md says.
  glibc = "2.34";

  inherit (trevrpc-js-addon) licenses;

  mkPackage =
    args:
    stdenvNoCC.mkDerivation (
      {
        inherit version;
        dontConfigure = true;
        dontBuild = true;
      }
      // args
      // {
        meta = {
          inherit (manifest) homepage;
          inherit (args.meta) description;
          license = lib.licenses.mit;
          # Without a source in the repository, only this says which tag they are released to.
          releaseNamespace = "trevrpc-js/native";
          platforms = args.meta.platforms or [ "x86_64-linux" ];
          sourceProvenance = [ lib.sourceTypes.fromSource ];
          maintainers = [ lib.maintainers.spotdemo4 ];
        };
      }
    );

  platformName = target: "${manifest.name}-${target.platform}";

  mkPlatform =
    target:
    let
      parts = lib.splitString "-" target.platform;
      libc = lib.elemAt (parts ++ [ null ]) 2;
      package = {
        inherit (manifest)
          homepage
          bugs
          repository
          publishConfig
          engines
          ;
        inherit version;
        name = platformName target;
        description = "The ${target.platform} addon of ${manifest.name}";
        license = licenses.expression;
        main = "trevrpc.node";
        files = [
          "trevrpc.node"
          "THIRD-PARTY-LICENSES"
        ];
        os = [ (lib.elemAt parts 0) ];
        cpu = [ (lib.elemAt parts 1) ];
      }
      // lib.optionalAttrs (libc != null) {
        libc = [ (if libc == "gnu" then "glibc" else libc) ];
      };
    in
    mkPackage {
      pname = "trevrpc-js-native-${target.platform}";
      # The addon as other systems load it: without the paths of Nix's libraries.
      src = runCommand "trevrpc-js-native-${target.platform}" { nativeBuildInputs = [ patchelf ]; } ''
        mkdir "$out"
        install -m 644 ${licenseFile} "$out/LICENSE"
        install -m 644 ${licenses} "$out/THIRD-PARTY-LICENSES"
        install -m 644 ${writeText "package.json" (builtins.toJSON package)} "$out/package.json"
        addon="$out/trevrpc.node"
        install -m 755 ${target.addon}/lib/trevrpc.node "$addon"
        ${lib.optionalString (libc != null) ''
          patchelf --remove-rpath "$addon"
          newest=$(grep -aoE 'GLIBC_[0-9]+(\.[0-9]+)+' "$addon" | sort -uV | tail -n1 || true)
          if [ -n "$newest" ] && [ "$(printf 'GLIBC_${glibc}\n%s\n' "$newest" | sort -V | tail -n1)" != GLIBC_${glibc} ]; then
            echo "$addon needs $newest, newer than GLIBC_${glibc}" >&2
            exit 1
          fi
          if patchelf --print-needed "$addon" | grep -vxE 'lib(c|m|dl|rt|pthread|gcc_s)\.so(\.[0-9]+)?|ld-linux.*'; then
            echo "$addon needs the libraries above, which its platform may not have" >&2
            exit 1
          fi
        ''}
      '';
      installPhase = ''
        runHook preInstall
        mkdir -p "$out"
        runHook postInstall
      '';
      meta.description = package.description;
    };

  platforms = lib.listToAttrs (
    map (target: lib.nameValuePair target.platform (mkPlatform target)) targets
  );

  published = manifest // {
    optionalDependencies = lib.listToAttrs (
      map (target: lib.nameValuePair (platformName target) version) targets
    );
  };
in
mkPackage {
  pname = "trevrpc-js-native";

  src = runCommand "trevrpc-js-native" { } ''
    mkdir "$out"
    install -m 644 ${./index.js} "$out/index.js"
    install -m 644 ${./README.md} "$out/README.md"
    install -m 644 ${licenseFile} "$out/LICENSE"
    install -m 644 ${writeText "package.json" (builtins.toJSON published)} "$out/package.json"
  '';

  installPhase = ''
    runHook preInstall
    library="$out/lib/node_modules/${manifest.name}"
    mkdir -p "$library"
    cp -R . "$library"
    install -m 755 ${trevrpc-js-addon}/lib/trevrpc.node "$library/trevrpc.node"
    runHook postInstall
  '';

  doInstallCheck = true;
  nativeInstallCheckInputs = [ nodejs_26 ];
  installCheckPhase = ''
    runHook preInstallCheck
    # index.js finds the packages above and no others.
    node -e '
      const { readFileSync } = require("node:fs");
      const [list] = readFileSync("index.js", "utf8").match(/const Platforms = (\[[^\]]*\])/).slice(1);
      const names = eval(list).map((platform) => `${manifest.name}-''${platform}`).sort();
      const { optionalDependencies } = JSON.parse(readFileSync("package.json"));
      require("node:assert").deepEqual(names, Object.keys(optionalDependencies).sort());
    '
    NODE_PATH="$out/lib/node_modules" node -e 'new (require("${manifest.name}").Bridge)(() => {})'
    runHook postInstallCheck
  '';

  passthru = {
    # The packages of the platforms, by their names, and the installed npm packages as a user on
    # this platform has them.
    inherit platforms;
  };

  meta = {
    inherit (manifest) description;
    platforms = lib.platforms.unix;
  };
}
