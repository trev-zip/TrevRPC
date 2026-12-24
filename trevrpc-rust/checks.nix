# The Rust workspace's checks, which the flake names trevrpc-rust-<name>.
{
  clippy,
  dotnetCorePackages,
  dotnet-sdk_11,
  rustfmt,
  stdenv,
  self,
}:
let
  package = self.packages.${stdenv.hostPlatform.system}.trevrpc-rust;

  # .NET Standard's reference assemblies, which the SDK otherwise downloads.
  netstandard = dotnetCorePackages.fetchNupkg {
    pname = "NETStandard.Library.Ref";
    version = "2.1.0";
    hash = "sha256-Ruovy9EKgXaFuFr3zgw5fRKUS9yBIJ4nLeHgXv0zx4o=";
  };
in
{
  # The workspace's tests, on the package's source and dependency artifacts. A check of its own, so
  # that what needs only the executables doesn't wait for them.
  test = {
    src = package;
    packages = package.testInputs;
    script = package.testCommands;
  };

  # trevrpc-ffi's Unity package, compiled as Unity compiles it and called from C#. Apart from the
  # other tests, so that they and the package don't need the .NET SDK.
  unity = {
    src = package;
    packages = [ dotnet-sdk_11 ];
    script = ''
      export NUGET_FALLBACK_PACKAGES=${netstandard}/share/nuget/packages
      cargo test -p trevrpc-ffi --all-features --offline --test unity -- --ignored
    '';
  };

  lint = {
    src = package;
    packages = [
      rustfmt
      clippy
    ];
    script = ''
      cargo fmt --all --check
      ${package.lintCommands}
    '';
  };
}
