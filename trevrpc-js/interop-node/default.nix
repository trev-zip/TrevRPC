# trevrpc-interop-js, the interop executable of trevrpc-js in Node.js, and the tests of what runs only
# there. A package of its own so that trevrpc-js does not wait for the addon, which these need. It
# builds what trevrpc-js does.
{
  lib,
  buildNpmPackage,
  importNpmLock,
  makeWrapper,
  nodejs_26,
  openssl,
  protobuf,
  trevrpc-js,
  trevrpc-js-native,
}:
buildNpmPackage {
  pname = "trevrpc-js-interop-node";
  inherit (lib.importJSON ../package.json) version;

  inherit (trevrpc-js) src sourceRoot npmDeps;
  nodejs = nodejs_26;
  inherit (importNpmLock) npmConfigHook;
  npmBuildScript = "build:client";
  PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD = "1";

  nativeBuildInputs = [
    makeWrapper
    openssl
    protobuf
  ];
  __darwinAllowLocalNetworking = true;

  preBuild = ''
    ${trevrpc-js.linkWorkspaces "node_modules"}
    ln -s ${trevrpc-js-native}/lib/node_modules/@trevrpc/native node_modules/@trevrpc/native
  '';

  doCheck = true;
  checkPhase = ''
    runHook preCheck
    npm run test:node
    runHook postCheck
  '';

  # The whole package as it is built, without the development dependencies that it doesn't run on.
  installPhase = ''
    runHook preInstall
    root="$out/lib/trevrpc-interop-js"
    mkdir -p "$root/node_modules" "$root/interop-browser" "$root/build/interop"
    cp -R package.json src interop-node protovalidate "$root/"
    cp interop-browser/{arguments,bench,bench-arguments,bench-lanes,compression,echo-operations,lane,live,measure,names,records,scenario-list,scenarios}.js "$root/interop-browser/"
    cp -R build/interop/gen "$root/build/interop/"
    cp -R node_modules/@trevrpc "$root/node_modules/"
    cp -R node_modules/@bufbuild "$root/node_modules/"
    rm -r "$root"/node_modules/@bufbuild/proto{c-gen-es,plugin}
    makeWrapper ${lib.getExe nodejs_26} "$out/bin/trevrpc-interop-js" \
      --add-flags "$root/interop-node/cli.js"
    runHook postInstall
  '';

  doInstallCheck = true;
  installCheckPhase = ''
    runHook preInstallCheck
    status=0
    "$out/bin/trevrpc-interop-js" 2>usage || status=$?
    test "$status" -eq 2
    grep -q 'usage: trevrpc-interop-js server' usage
    # The bench command loads, with what it shares with the browser's.
    status=0
    "$out/bin/trevrpc-interop-js" bench 2>usage || status=$?
    test "$status" -eq 2
    grep -q 'usage: trevrpc-interop-js bench' usage
    runHook postInstallCheck
  '';

  meta = {
    mainProgram = "trevrpc-interop-js";
    description = "Interop client and server and load benchmark client of trevrpc-js in Node.js";
    license = lib.licenses.mit;
    platforms = [
      "x86_64-linux"
      "aarch64-linux"
      "aarch64-darwin"
    ];
  };
}
