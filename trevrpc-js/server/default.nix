# @trevrpc/server, the entry point of the server for Node.js. The server's code is in
# @trevrpc/client, whose Node.js runtime it shares, so this package holds none of its own: the build
# installs it against the client built from the checkout and loads it. flake-release publishes its
# source, this directory, as it is.
{
  lib,
  stdenvNoCC,
  nodejs_26,
  trevrpc-js,
}:
let
  manifest = lib.importJSON ./package.json;
in
stdenvNoCC.mkDerivation (final: {
  pname = "trevrpc-js-server";
  inherit (manifest) version;

  src = lib.fileset.toSource {
    root = ../..;
    fileset = lib.fileset.difference ./. ./default.nix;
  };
  sourceRoot = "${final.src.name}/trevrpc-js/server";

  dontConfigure = true;
  dontBuild = true;

  installPhase = ''
    runHook preInstall
    package="$out/lib/node_modules/@trevrpc/server"
    mkdir -p "$package/node_modules/@trevrpc"
    cp package.json index.js index.d.ts README.md LICENSE "$package/"
    ln -s ${trevrpc-js}/lib/node_modules/@trevrpc/client "$package/node_modules/@trevrpc/client"
    runHook postInstall
  '';

  doInstallCheck = true;
  nativeInstallCheckInputs = [ nodejs_26 ];
  installCheckPhase = ''
    runHook preInstallCheck
    (
      cd "$out/lib"
      node --input-type=module -e '
        import assert from "node:assert/strict";
        import { createRequire } from "node:module";
        const server = await import("@trevrpc/server");
        assert.deepEqual(Object.keys(server).sort(), [
          "Code", "Server", "TrevRpcError", "codeName", "createServer",
        ]);
        // The client and the addon at exactly this version: the server runs on their internals.
        const { version, dependencies } = createRequire(import.meta.url)(
          "./node_modules/@trevrpc/server/package.json",
        );
        assert.deepEqual(dependencies, { "@trevrpc/client": version, "@trevrpc/native": version });
        assert.equal(version, "${trevrpc-js.version}");
      '
    )
    runHook postInstallCheck
  '';

  meta = {
    description = "Server for TrevRPC in Node.js, on protobuf-es";
    license = lib.licenses.mit;
    platforms = lib.platforms.all;
    homepage = "https://trev.zip/llc/TrevRPC";
    downloadPage = "https://trev.zip/llc/TrevRPC/releases";
    changelog = "https://trev.zip/llc/TrevRPC/releases/tag/trevrpc-js/server/v${final.version}";
    sourceProvenance = [ lib.sourceTypes.fromSource ];
    maintainers = [ lib.maintainers.spotdemo4 ];
  };
})
