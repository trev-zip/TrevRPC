# The trevrpc_opentelemetry Hex package: OpenTelemetry for the Erlang runtime and its Gleam binding,
# built and tested by Gleam, as gleam publish builds it, with trevrpc, its path dependency,
# from the source beside it. Its tests read spans and metrics back from the SDKs.
{
  lib,
  callPackage,
  beamMinimal29Packages,
  mkGleamPackage,
  # trevrpc's runtime, which Gleam takes from its priv.
  trevrpc-erlang-native,
}:
let
  elpLint = callPackage ../elp-lint.nix { };
  otpPlt = callPackage ../otp-plt.nix { };
in
mkGleamPackage (finalAttrs: {
  pname = "trevrpc-erlang-otel";
  version = "0.1.1";

  src = lib.fileset.toSource {
    root = ../../.;
    fileset = lib.fileset.unions [
      # trevrpc as Gleam builds it: its gleam.toml and sources.
      ../gleam.toml
      ../src
      (lib.fileset.difference ./. (
        lib.fileset.unions [
          ./default.nix
          (lib.fileset.maybeMissing ./build)
        ]
      ))
    ];
  };
  # sourceRoot, not gleamRoot, so that flake-release finds gleam.toml there.
  sourceRoot = "${finalAttrs.src.name}/trevrpc-erlang/opentelemetry";

  gleamLibrary = true;
  # The runtime needs Erlang/OTP 29.
  beamPackages = beamMinimal29Packages;

  preBuild = ''
    chmod u+w ..
    install -Dm755 -t ../priv ${trevrpc-erlang-native}/lib/trevrpc_nif.so
  '';

  # Gleam compiles the Erlang modules without checking their calls, so dialyzer checks them, not
  # the tests that share their ebin, against the code of the dependencies they call, which gleam
  # test built. Exit status 2 is warnings, which adding them to the PLT has for their own calls.
  postCheck = ''
    erlang=build/dev/erlang
    dialyzer --add_to_plt --plt ${otpPlt} --output_plt "$TMPDIR/plt" \
      -r $erlang/{opentelemetry_api,opentelemetry_api_experimental,telemetry,trevrpc}/ebin \
      || [ $? -eq 2 ]
    dialyzer --plt "$TMPDIR/plt" -Werror_handling -Wmissing_return -Wunmatched_returns \
      $erlang/trevrpc_opentelemetry/ebin/trevrpc_opentelemetry{,_gleam_ffi}.beam
    ${lib.getExe elpLint} src test
  '';

  meta = {
    description = "OpenTelemetry tracing, metrics and propagation for TrevRPC's Erlang runtime";
    license = lib.licenses.mit;
    homepage = "https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-erlang/opentelemetry";
    downloadPage = "https://trev.zip/llc/TrevRPC/releases";
  };
})
