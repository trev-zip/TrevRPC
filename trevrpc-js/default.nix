{
  lib,
  callPackage,
  buildNpmPackage,
  importNpmLock,
  nodejs_26,
  protobuf,
  wireGolden,
  zstdGolden,
  fieldsGolden,
  interopProto,
  trevrpcProto,
  trevrpc-js-qmux,
  trevrpc-js-zstd,
}:
let
  jsPackage = builtins.fromJSON (builtins.readFile ./package.json);
  packageLock = lib.importJSON ./package-lock.json;
  # trevrpc-js depends on @trevrpc/qmux and @trevrpc/zstd, which are the npm workspaces in qmux/ and
  # zstd/ and packages of their own. The lock records them as links to those directories, which the
  # source leaves out, so the build installs without them and links the built packages instead, as
  # adapter.nix does with trevrpc-js.
  workspaceModules = {
    "@trevrpc/qmux" = "${trevrpc-js-qmux}/lib/node_modules/@trevrpc/qmux";
    "@trevrpc/zstd" = "${trevrpc-js-zstd}/lib/node_modules/@trevrpc/zstd";
  };
  # @trevrpc/native in native/, on which it runs in Node.js, is a workspace too. It is optional, and
  # this package goes without it, so that a web app's build does not wait for its Rust: a program
  # for Node.js adds trevrpc-js-native next to this one.
  workspaceNames = [ "@trevrpc/native" ] ++ builtins.attrNames workspaceModules;
  withoutWorkspaces =
    package:
    removeAttrs package [
      "optionalDependencies"
      "workspaces"
    ]
    // {
      dependencies = removeAttrs package.dependencies (builtins.attrNames workspaceModules);
    };
  installedPackage = withoutWorkspaces jsPackage;
  installedLock = packageLock // {
    packages =
      removeAttrs packageLock.packages (
        [ "" ] ++ jsPackage.workspaces ++ map (name: "node_modules/${name}") workspaceNames
      )
      // {
        "" = withoutWorkspaces packageLock.packages."";
      };
  };
  # Shell commands that link the workspace packages into a node_modules directory.
  linkWorkspaces =
    directory:
    lib.concatStrings (
      lib.mapAttrsToList (name: module: ''
        mkdir -p "${directory}/${dirOf name}"
        ln -s ${module} "${directory}/${name}"
      '') workspaceModules
    );
  # protoc-gen-trevrpc-js, which this package provides like the Go, Rust and Kotlin packages provide
  # their plugins. It is an npm package of its own, and flake-release publishes one package.json per
  # flake attribute, so the release publishes it from `.#trevrpc-js.protocGen`.
  protocGen = callPackage ./protoc-gen-trevrpc-js { inherit interopProto trevrpcProto; };

  # The interop descriptors are generated from the shared interop protos, which import the TrevRPC
  # schema options, and the wire and compression tests read the shared golden vectors; all of them
  # live outside this directory, as does the root oxlint config that ours extends. The Effect adapter
  # in effect/, @trevrpc/opentelemetry in opentelemetry/, the protovalidate adapter in
  # protovalidate/ and @trevrpc/proto-import in proto-import/ are packages of their own, which adapter.nix builds, and so are @trevrpc/native in
  # native/, @trevrpc/qmux in qmux/ and @trevrpc/zstd in zstd/; of the protovalidate adapter only
  # src/ is kept, which the bench page bundles. The source of protoc-gen-trevrpc-js/ is kept: the
  # build runs it to generate the codecs it tests.
  sourceTree = lib.fileset.toSource {
    root = ../.;
    fileset = lib.fileset.unions [
      ../.oxlintrc.json
      wireGolden
      zstdGolden
      fieldsGolden
      interopProto
      trevrpcProto
      (lib.fileset.difference ./. (
        lib.fileset.unions [
          ./effect
          ./interop-node/default.nix
          ./native
          ./opentelemetry
          ./proto-import
          ./protovalidate
          ./qmux
          ./zstd
          ./protoc-gen-trevrpc-js/default.nix
          ./interop-browser/default.nix
          ./checks.nix
          ./release-check.nix
          ./adapter.nix
        ]
      ))
      # The load benchmark's page bundles the source of @trevrpc/protovalidate, for
      # --client-validation, and resolves what it imports from here: without the package's own
      # package.json, trevrpc is this package, and @bufbuild/protovalidate is a dev dependency.
      ./protovalidate/src
    ];
  };
in
buildNpmPackage (final: {
  pname = "trevrpc-js";
  inherit (jsPackage) version;

  # The interop output holds the browser interop CLI and the Playwright of the lock, which
  # interop-browser/default.nix wraps with the browsers of nixpkgs. Only that package needs the two
  # to match, so nothing here may depend on playwright-driver: a consumer whose nixpkgs has another
  # version could then not use the library or the plugin either (#1294).
  outputs = [
    "out"
    "interop"
  ];

  # The release job publishes this source and not the build: flake-release evaluates
  # `.#trevrpc-js.src`, copies it and runs `npm publish` in its sourceRoot, so the published
  # package holds no generated files. The libzstd module lives in @trevrpc/zstd, whose source embeds
  # it. The trevrpc-js-release check packs this source as the release does.
  src = sourceTree;
  sourceRoot = "${final.src.name}/trevrpc-js";
  nodejs = nodejs_26;

  inherit (importNpmLock) npmConfigHook;
  npmDeps = importNpmLock {
    npmRoot = ./.;
    package = installedPackage;
    packageLock = installedLock;
  };

  # The build, the bundles and the tests import @trevrpc/qmux and @trevrpc/zstd like any dependency.
  preBuild = ''
    ${linkWorkspaces "node_modules"}
  '';

  # Generates the protobuf-es descriptors of the interop and test protos with protoc, and bundles
  # the interop page into build/interop/. `npm run build` also embeds the libzstd module in the
  # zstd workspace first, which the source leaves out: the build links @trevrpc/zstd built.
  npmBuildScript = "build:client";
  PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD = "1";

  nativeBuildInputs = [ protobuf ];

  doCheck = true;
  checkPhase = ''
    runHook preCheck
    npm test
    runHook postCheck
  '';

  # The pruned install drops devDependencies; the interop output needs playwright at runtime, and
  # the library its peer dependency @bufbuild/protobuf, which the installed package carries so that
  # it loads on its own, as the Effect adapter's build and the checks below load it. The prune runs
  # with the manifest and lock without the workspaces, and without the links to @trevrpc/qmux and
  # @trevrpc/zstd, which it would see as extraneous; the installed package gets its manifest back
  # and links them next to the peer dependency.
  preInstall = ''
    rm node_modules/@trevrpc/qmux node_modules/@trevrpc/zstd
    cp package.json "$TMPDIR/package.json.orig"
    cp ${builtins.toFile "package.json" (builtins.toJSON installedPackage)} package.json
    cp ${builtins.toFile "package-lock.json" (builtins.toJSON installedLock)} package-lock.json
    interopRoot="$interop/lib/trevrpc-interop-browser"
    mkdir -p "$interopRoot/node_modules" "$TMPDIR/peer-node_modules/@bufbuild"
    cp -R node_modules/playwright node_modules/playwright-core "$interopRoot/node_modules/"
    cp -R node_modules/@bufbuild/protobuf "$TMPDIR/peer-node_modules/@bufbuild/"
  '';

  postInstall = ''
    library="$out/lib/node_modules/trevrpc"
    cp -R "$TMPDIR/peer-node_modules/@bufbuild" "$library/node_modules/"
    ${linkWorkspaces "$library/node_modules"}
    cp "$TMPDIR/package.json.orig" "$library/package.json"

    mkdir -p "$interopRoot/interop-browser" "$interopRoot/build/interop"
    cp interop-browser/cli.js interop-browser/arguments.js interop-browser/interop-cli.js \
      interop-browser/driver.js interop-browser/names.js interop-browser/safari.js \
      interop-browser/scenario-list.js \
      interop-browser/bench-arguments.js interop-browser/bench-cli.js interop-browser/bench-lanes.js \
      "$interopRoot/interop-browser/"
    cp build/interop/page.js build/interop/bench.js "$interopRoot/build/interop/"

    mkdir -p "$out/bin"
    ln -s ${protocGen}/bin/protoc-gen-trevrpc-js "$out/bin/protoc-gen-trevrpc-js"
  '';

  doInstallCheck = true;
  installCheckPhase = ''
    runHook preInstallCheck
    library="$out/lib/node_modules/trevrpc"

    test -x "$out/bin/protoc-gen-trevrpc-js"
    mkdir -p "$TMPDIR/generated"
    protoc --plugin=protoc-gen-trevrpc-js="$out/bin/protoc-gen-trevrpc-js" \
      --trevrpc-js_out="$TMPDIR/generated" --proto_path=../interop/proto --proto_path=../proto \
      interop.proto
    test -s "$TMPDIR/generated/interop_pb.js"

    # What the published tarball holds is checked in release-check.nix, against the tarball the
    # release packs from the source rather than one packed from this build.

    (
      cd "$out/lib"
      ${nodejs_26}/bin/node --input-type=module -e '
        import assert from "node:assert/strict";
        const runtime = await import("trevrpc/client");
        assert.deepEqual(Object.keys(runtime).sort(), [
          "Channel", "Code", "TrevRpcError", "bearerMetadata", "codeName", "connect", "createChannel",
          "createClient", "fetchServerCertificateHashes", "methodDelivery",
        ]);
        const server = await import("trevrpc/server");
        assert.deepEqual(Object.keys(server).sort(), [
          "Code", "Server", "TrevRpcError", "bearerAuthorizer", "bearerToken", "chainAuthorizers",
          "codeName", "createRateLimit", "createServer", "metadataAuthorizer", "setRuntimeLog",
        ]);
        const codec = await import("trevrpc/codec");
        assert.deepEqual(Object.keys(codec).sort(), [
          "EmptyBytes", "Int64Zero", "Reader", "RecursionLimit", "Writer", "boolKey", "defineCodec",
          "depthError", "emptyMessage", "foreignError", "hasOwn", "int64Key", "intKey",
          "messagePrototype", "readMessage", "requiredError", "setMapEntry", "uint64Key",
          "withCodecs", "writeMessage",
        ]);
        const zstd = await import("trevrpc/zstd");
        assert.deepEqual(Object.keys(zstd), ["createCompression"]);
        // Without dictionaries, a channel still queries compression without one (ID 0).
        assert.deepEqual((await zstd.createCompression()).query, [{}]);
      '
    )

    runHook postInstallCheck
  '';

  passthru = { inherit protocGen linkWorkspaces; };

  meta = {
    mainProgram = "protoc-gen-trevrpc-js";
    description = "Client, Node.js server and code generator for TrevRPC, on protobuf-es";
    license = lib.licenses.mit;
    platforms = [
      "x86_64-linux"
      "aarch64-linux"
      "aarch64-darwin"
    ];
    homepage = "https://trev.zip/llc/TrevRPC";
    downloadPage = "https://trev.zip/llc/TrevRPC/releases";
    changelog = "https://trev.zip/llc/TrevRPC/releases/tag/trevrpc-js/v${final.version}";
    sourceProvenance = [ lib.sourceTypes.fromSource ];
    maintainers = [ lib.maintainers.spotdemo4 ];
  };
})
