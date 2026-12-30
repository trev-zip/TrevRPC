# The website's example programs against each other, which only the sandbox of Linux has a network, and
# so their port, of its own for.
{
  runCommand,
  trevrpc-interop-examples,
}:
runCommand "trevrpc-interop-examples-check"
  {
    nativeBuildInputs = [ trevrpc-interop-examples ];
  }
  ''
    trevrpc-interop-examples
    touch "$out"
  ''
