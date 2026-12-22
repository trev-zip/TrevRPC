# trevrpc-interop-browser, which runs the interop scenarios and the load benchmark in a browser: the
# CLI that trevrpc-js builds into its interop output, with the Playwright browsers of nixpkgs. npm's
# Playwright launches only the browser builds of its own version, so the two must match exactly, and
# this is a package of its own so that trevrpc-js can be used with any nixpkgs.
{
  lib,
  libeatmydata,
  makeWrapper,
  nodejs_26,
  playwright-driver,
  stdenv,
  stdenvNoCC,
  trevrpc-js,
}:
let
  jsPackage = lib.importJSON ../package.json;
  packageLock = lib.importJSON ../package-lock.json;
  playwrightManifestVersion = jsPackage.devDependencies.playwright;
  playwrightVersion = packageLock.packages."node_modules/playwright".version;
  playwrightCoreVersion = packageLock.packages."node_modules/playwright-core".version;
  expectedPlaywrightVersion = playwright-driver.version;

  cli = "${trevrpc-js.interop}/lib/trevrpc-interop-browser";
  # On Linux the CLI runs the browsers with libeatmydata preloaded, so their throwaway profiles never
  # wait on fsync (#625; see browserEnvironment in driver.js). --set-default lets an empty
  # TREVRPC_BROWSER_PRELOAD turn it off.
  browserWrapperFlags = lib.optionals stdenv.hostPlatform.isLinux [
    "--set-default"
    "TREVRPC_BROWSER_PRELOAD"
    "${libeatmydata}/lib/libeatmydata.so"
  ];
in
assert lib.assertMsg (playwrightManifestVersion == expectedPlaywrightVersion) ''
  trevrpc-js playwright manifest ${playwrightManifestVersion} must exactly match
  nixpkgs playwright-driver ${expectedPlaywrightVersion}
'';
assert lib.assertMsg (playwrightVersion == expectedPlaywrightVersion) ''
  trevrpc-js locked playwright ${playwrightVersion} must match
  nixpkgs playwright-driver ${expectedPlaywrightVersion}
'';
assert lib.assertMsg (playwrightCoreVersion == expectedPlaywrightVersion) ''
  trevrpc-js locked playwright-core ${playwrightCoreVersion} must match
  nixpkgs playwright-driver ${expectedPlaywrightVersion}
'';
stdenvNoCC.mkDerivation {
  pname = "trevrpc-js-interop";
  inherit (trevrpc-js) version;

  dontUnpack = true;
  nativeBuildInputs = [ makeWrapper ];

  installPhase = ''
    runHook preInstall
    makeWrapper ${nodejs_26}/bin/node "$out/bin/trevrpc-interop-browser" \
      --add-flags "${cli}/interop-browser/cli.js" \
      --set PLAYWRIGHT_BROWSERS_PATH "${playwright-driver.browsers}" \
      ${lib.escapeShellArgs browserWrapperFlags}
    runHook postInstall
  '';

  doInstallCheck = true;
  installCheckPhase = ''
    runHook preInstallCheck

    # The load benchmark's subcommand validates its arguments before launching a browser.
    status=0
    "$out/bin/trevrpc-interop-browser" bench 2> bench.out || status=$?
    test "$status" -eq 2
    grep -q 'usage: trevrpc-interop-browser bench' bench.out

    ${lib.optionalString stdenv.hostPlatform.isLinux ''
      # The CLI must launch each browser, with libeatmydata preloaded, and report a clean failure
      # when no server listens.
      grep -q 'TREVRPC_BROWSER_PRELOAD.*libeatmydata\.so' "$out/bin/trevrpc-interop-browser"
      export HOME="$TMPDIR/home"
      mkdir -p "$HOME"
      hash=0000000000000000000000000000000000000000000000000000000000000000
      scenarios=$(${nodejs_26}/bin/node --input-type=module -e '
        const { ScenarioNames } = await import(process.argv[1]);
        console.log(ScenarioNames.length);
      ' "${cli}/interop-browser/names.js")
      for browser in chromium firefox; do
        status=0
        "$out/bin/trevrpc-interop-browser" --browser "$browser" \
          --url https://127.0.0.1:49999/trevrpc --cert-hash "$hash" > "$browser.out" || status=$?
        test "$status" -eq 1
        test "$(grep -c '^fail ' "$browser.out")" -eq "$scenarios"
        ! grep -q '^ok ' "$browser.out"
      done
    ''}

    runHook postInstallCheck
  '';

  meta = {
    mainProgram = "trevrpc-interop-browser";
    description = "Browser interop and load benchmark executable for TrevRPC";
    license = lib.licenses.mit;
    # Those with Playwright browsers in nixpkgs.
    platforms = [
      "x86_64-linux"
      "aarch64-linux"
      "aarch64-darwin"
    ];
  };
}
