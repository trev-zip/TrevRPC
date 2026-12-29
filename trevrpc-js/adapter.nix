# Builds and checks one of the npm adapters next to trevrpc-js, like @trevrpc/effect: packages of
# their own that are developed and tested against the trevrpc-js in this checkout. What differs
# between the adapters is passed in.
{
  lib,
  buildNpmPackage,
  importNpmLock,
  nodejs_26,
  protobuf,
  trevrpc-js,
}:
{
  pname,
  # The adapter's directory, which holds its package.json and package-lock.json.
  directory,
  # Files outside trevrpc-js that its build or tests read.
  files ? [ ],
  # The other npm packages of this checkout that it links, by name, besides trevrpc-js.
  siblings ? { },
  # The directories, next to the adapter's, of the siblings that run on trevrpc-js itself. The tests
  # link them from this checkout and not built, as the built ones bring another copy of trevrpc-js.
  siblingSources ? { },
  # Programs that its build or tests run, besides protoc.
  tools ? [ ],
  # The names the adapter exports.
  exports,
  # JavaScript that checks the packed adapter further, with it imported as `adapter`.
  importCheck ? "",
  description,
}:
let
  adapterPackage = lib.importJSON (directory + "/package.json");
  packageLock = lib.importJSON (directory + "/package-lock.json");
  # The packages of this checkout that the adapter links, by name.
  linked = siblings // {
    "@trevrpc/client" = trevrpc-js;
  };
  # Whether `range`, a caret range such as ^1.14.0, accepts `version` as npm reads it: no lower,
  # and the same up to and including the leftmost nonzero component of the range, so ^1.14.0 takes
  # 1.x from 1.14.0 and ^0.3.1 takes 0.3.x from 0.3.1. Other forms of range are rejected.
  caretAccepts =
    range: version:
    let
      floor =
        if builtins.isString range then builtins.match "\\^([0-9]+)\\.([0-9]+)\\.([0-9]+)" range else null;
      parts = builtins.match "([0-9]+)\\.([0-9]+)\\.([0-9]+)" version;
      fixed = lib.lists.findFirstIndex (part: part != "0") 2 floor + 1;
    in
    floor != null
    && parts != null
    && lib.take fixed floor == lib.take fixed parts
    && builtins.compareVersions (lib.removePrefix "^" range) version <= 0;
  # The adapter's directory within the repository.
  path = lib.removePrefix "./" (lib.path.removePrefix ../. directory);
  # The adapter links the trevrpc-js in this checkout as `file:..`, and its siblings likewise. Its
  # lock records the links but none of the linked packages' own dependencies, so the links are left
  # out of the install and made by hand below, next to those dependencies.
  withoutLinked = attrs: removeAttrs attrs (lib.attrNames linked);
  installedPackage = adapterPackage // {
    devDependencies = withoutLinked adapterPackage.devDependencies;
    peerDependencies = withoutLinked adapterPackage.peerDependencies;
  };
  installedLock = packageLock // {
    packages =
      removeAttrs packageLock.packages (
        lib.concatMap (name: [
          "node_modules/${name}"
          packageLock.packages."node_modules/${name}".resolved
        ]) (lib.attrNames linked)
      )
      // {
        "" = installedPackage;
      };
  };
  moduleOf = name: "${linked.${name}}/lib/node_modules/${name}";
  trevrpcModule = moduleOf "@trevrpc/client";
in
buildNpmPackage (final: {
  inherit pname;
  inherit (adapterPackage) version;

  # The adapter and the trevrpc-js sources it links to, whose test server the tests reuse, plus the
  # root oxlint config that ours extends. The other adapters, @trevrpc/qmux, @trevrpc/zstd and the
  # Nix files are left out; trevrpc-js finds @trevrpc/qmux and @trevrpc/zstd in the node_modules of
  # its built package.
  src = lib.fileset.toSource {
    root = ../.;
    fileset = lib.fileset.unions (
      [
        ../.oxlintrc.json
        (lib.fileset.difference ./. (
          lib.fileset.unions [
            ./effect
            ./proto-import
            ./protovalidate
            ./qmux
            ./zstd
            (lib.fileset.fileFilter (file: file.hasExt "nix") ./.)
          ]
        ))
        (lib.fileset.difference directory (lib.fileset.fileFilter (file: file.hasExt "nix") directory))
      ]
      ++ files
    );
  };
  sourceRoot = "${final.src.name}/${path}";
  nodejs = nodejs_26;

  inherit (importNpmLock) npmConfigHook;
  npmDeps = importNpmLock {
    npmRoot = directory;
    package = installedPackage;
    packageLock = installedLock;
  };

  nativeBuildInputs = [ protobuf ] ++ tools;

  # Links trevrpc-js from this checkout, with the production dependencies of its built package; the
  # tests import it both through the link and, for its test server, by relative path. The adapter
  # has a version of its own, so what is checked is that its published peer dependency accepts the
  # trevrpc-js it is built and tested against, and likewise for its siblings. bumper raises the
  # range when a trevrpc-js release falls outside it, or when the adapter releases anyway, but
  # leaves a range that still accepts the new version, so the range can trail trevrpc-js. That is
  # checked here rather than in an assert, which would make the flake's package set refer to itself.
  preBuild = ''
    ${lib.concatStrings (
      lib.mapAttrsToList (
        name: package:
        let
          range = adapterPackage.peerDependencies.${name} or null;
        in
        lib.optionalString (!caretAccepts range package.version) (
          throw "${adapterPackage.name} must have a peer dependency on ${name} of the form ^X.Y.Z that accepts ${package.version}, not ${builtins.toJSON range}"
        )
      ) linked
    )}
    chmod -R u+w ..
    ln -s ${trevrpcModule}/node_modules ../node_modules
    mkdir -p node_modules/@trevrpc
    ln -s ../../.. node_modules/@trevrpc/client
    ${lib.concatMapStrings (name: ''
      ln -s ${
        if siblingSources ? ${name} then "../../../${siblingSources.${name}}" else moduleOf name
      } node_modules/${name}
    '') (lib.attrNames siblings)}
  '';

  # Generates what the runtime and type tests need, such as service descriptors, with
  # protoc-gen-es.
  npmBuildScript = "build";
  dontNpmBuild = !(adapterPackage.scripts ? build);

  # The packed adapter loads against the built trevrpc-js, its siblings and its other peers and
  # dependencies, which a consumer installs next to it; what the tarball holds is checked in release-check.nix.
  doCheck = true;
  checkPhase = ''
    runHook preCheck
    npm test

    export HOME="$TMPDIR/home"
    mkdir -p "$HOME"
    tarball="$(npm pack . --silent --pack-destination "$TMPDIR")"

    consumer="$TMPDIR/consumer/node_modules"
    mkdir -p "$consumer/${adapterPackage.name}"
    tar -xzf "$TMPDIR/$tarball" -C "$consumer/${adapterPackage.name}" --strip-components=1
    ${lib.concatMapStrings (name: ''
      ln -s ${moduleOf name} "$consumer/${name}"
    '') (lib.attrNames linked)}
    for module in ${
      lib.escapeShellArgs (
        lib.attrNames (installedPackage.peerDependencies // installedPackage.dependencies or { })
      )
    }; do
      mkdir -p "$(dirname "$consumer/$module")"
      ln -s "$PWD/node_modules/$module" "$consumer/$module"
    done
    (
      cd "$TMPDIR/consumer"
      node --input-type=module -e '
        import assert from "node:assert/strict";
        const adapter = await import("${adapterPackage.name}");
        assert.deepEqual(Object.keys(adapter).sort(), ${builtins.toJSON (lib.sort lib.lessThan exports)});
        ${importCheck}
      '
    )
    runHook postCheck
  '';

  # The installed package is the adapter alone; the links to the checkout are not part of it.
  preInstall = ''
    rm ${lib.concatMapStringsSep " " (name: "node_modules/${name}") (lib.attrNames linked)}
  '';

  meta = {
    inherit description;
    license = lib.licenses.mit;
    # Those of trevrpc-js, which the tests run against; it cannot be read here, as that would make
    # the flake's package set refer to itself.
    platforms = [
      "x86_64-linux"
      "aarch64-linux"
      "aarch64-darwin"
    ];
    homepage = "https://trev.zip/llc/TrevRPC";
    downloadPage = "https://trev.zip/llc/TrevRPC/releases";
    changelog = "https://trev.zip/llc/TrevRPC/releases/tag/${path}/v${final.version}";
    sourceProvenance = [ lib.sourceTypes.fromSource ];
    maintainers = [ lib.maintainers.spotdemo4 ];
  };
})
