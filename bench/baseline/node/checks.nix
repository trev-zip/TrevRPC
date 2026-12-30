# The Node.js baseline's checks, which the flake names trevrpc-bench-baseline-node-<name>. The package
# runs the tests.
{
  oxfmt,
  oxlint,
  packages,
}:
{
  # oxlint's type-aware rules read the messages that the build generates.
  lint = {
    src = packages.trevrpc-bench-baseline-node;
    packages = [
      oxfmt
      oxlint
    ];
    script = ''
      oxfmt --check
      npm run build
      npm run lint
    '';
  };
}
