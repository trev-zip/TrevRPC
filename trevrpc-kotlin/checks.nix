# The Kotlin client's checks, which the flake names trevrpc-kotlin-<name>. The package runs the
# tests.
{
  ktlint,
  packages,
}:
{
  # ktlint needs none of the dependencies, so it reads the sources instead of the package.
  lint = {
    root = ./.;
    filter = file: file.hasExt "kt" || file.hasExt "kts";
    packages = [ ktlint ];
    script = ''
      ktlint --relative "**/src/**/*.kt" "**/*.gradle.kts"
    '';
  };

  # The Android interop app and test APKs, without the Rust client's libraries, which are cross-built.
  # The android workflow runs those that have them on an emulator. The check
  # leaves out the runner, whose emulator SDK has a system image that takes minutes to unpack after
  # every nixpkgs update.
  interop-android = packages.trevrpc-kotlin.interopAndroidApks;

  # The load benchmark's Android client: the same APKs, wrapped with adb.
  bench-android = packages.trevrpc-kotlin.benchAndroid;
}
