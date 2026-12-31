# The tests of trevrpc-nim, compiled for Windows and run by Wine, as there is no machine with Windows to
# run them on: nix build .#trevrpc-nim.windows. The nim workflow does, and no check, which would have
# every pull request build trevrpc-rust once more.
{
  lib,
  pkgsCross,
  trevrpc-nim,
  # The build for Windows.
  trevrpc-ffi,
  wineWow64Packages,
}:
let
  inherit (trevrpc-ffi.stdenv) cc;

  inherit (pkgsCross.mingw-msvcrt-x86_64) openssl curlMinimal;

  # Makes the HTTP requests of the tests.
  curl = curlMinimal.override {
    http3Support = true;
    scpSupport = false;
  };

  # A directory by the name that it has in Wine.
  windowsPath = path: "Z:${lib.replaceStrings [ "/" ] [ "\\" ] path}";
in
trevrpc-nim.overrideAttrs (previous: {
  pname = "trevrpc-nim-windows";

  env = previous.env // {
    TREVRPC_FFI = trevrpc-ffi;
    TREVRPC_WINE = lib.getExe wineWow64Packages.minimal;
    TREVRPC_WINDOWS_FLAGS = lib.escapeShellArgs [
      "--os:windows"
      "--cpu:amd64"
      "--cc:gcc"
      "--gcc.exe:${cc}/bin/${cc.targetPrefix}cc"
      "--gcc.linkerexe:${cc}/bin/${cc.targetPrefix}cc"
      # In place of what Nim links with on the system that it runs on.
      "--gcc.options.linker:-L${trevrpc-ffi.threads}/lib"
    ];
    WINEPATH = lib.concatMapStringsSep ";" windowsPath [
      "${lib.getBin curl}/bin"
      "${lib.getBin openssl}/bin"
      "${trevrpc-ffi.threads}/bin"
    ];
    # The tests must print no errors, among which Wine's notes on itself would be.
    WINEDEBUG = "-all";
    # Without what it would offer to download.
    WINEDLLOVERRIDES = "mscoree,mshtml=";
  };

  # Wine would draw on the terminal that Nix has the build write to.
  checkPhase = ''
    runHook preCheck
    export WINEPREFIX="$TMPDIR/wine"
    mkdir "$WINEPREFIX"
    "$TREVRPC_WINE" wineboot --init | cat
    nim test | cat
    runHook postCheck
  '';

  # Only the tests are of interest, which take their time.
  installPhase = ''
    runHook preInstall
    touch "$out"
    runHook postInstall
  '';
  postInstall = "";
  dontFixup = true;

  meta = previous.meta // {
    description = "The tests of trevrpc-nim on Windows";
    platforms = [ "x86_64-linux" ];
  };
})
