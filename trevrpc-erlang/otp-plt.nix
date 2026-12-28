# Dialyzer's PLT of the applications of Erlang/OTP that the Gleam packages call, a derivation of its
# own, as analyzing them takes most of a check that starts without one. The rebar3 projects have
# theirs in rebar3-checks.nix.
{
  beamMinimal29Packages,
  erlangBuildEnv,
  runCommand,
}:
runCommand "otp-dialyzer-plt"
  {
    nativeBuildInputs = [ beamMinimal29Packages.erlang ];
    env = erlangBuildEnv;
  }
  ''
    export HOME=$TMPDIR
    # Exit status 2 is warnings, which building the PLT has for OTP's own calls.
    dialyzer --build_plt --output_plt "$out" \
      --apps erts kernel stdlib crypto public_key ssl inets asn1 || [ $? -eq 2 ]
  ''
