# The baselines' checks, which the flake names trevrpc-bench-baseline-go-<name>.
{
  golangci-lint,
  packages,
}:
let
  package = packages.trevrpc-bench-baseline-go;
in
{
  lint = {
    src = package;
    packages = [ golangci-lint ];
    script = ''
      golangci-lint run ./...
    '';
  };

  # The baselines' tests, on the package's source and dependency cache (see
  # ../../../trevrpc-go/module.nix).
  test = {
    src = package;
    packages = package.testInputs;
    script = package.testScript;
  };
}
