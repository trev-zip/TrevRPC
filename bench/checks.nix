# Keep the packaged load benchmark working with a very short matrix; the timings the checks record are
# not meaningful. Every row starts a client process, and for a browser lane a browser, so the matrix is
# what these checks cost: it keeps every server, client, lane, compression mode and rule set, and
# leaves out the dimensions that only repeat them: the baselines' clients run against their home
# server only (--baseline-pairs home), since pairing each with every baseline server would multiply
# their cells, which `--table pairs` runs on the bench host. What a scenario does at each
# concurrency and with each kind of call is tested where the benchmark clients are.
#
# The flake names them bench-<name>. The rows run one after another, and use half of a CI machine, so
# TrevRPC's are two checks. The baselines are a check of their own, so that a change to TrevRPC's
# runtimes doesn't run them again. Of TrevRPC they only have trevrpc-js, whose interop package drives
# their browser lanes.
{
  lib,
  stdenv,
  jq,
  runCommand,
  packages,
}:
let
  inherit (packages) trevrpc-bench;
  trevrpc = trevrpc-bench.override { baselines = false; };
  baselines = trevrpc-bench.override { trevrpc = false; };

  # Every run measured what its client's and its server's processes used, which the runner reads
  # from /proc, so on Linux only.
  checkUsage = lib.optionalString stdenv.hostPlatform.isLinux ''
    unmeasured=$(jq -r 'select((.client_usage | type) != "object" or (.server_usage | type) != "object")
      | "\(.client) over \(.transport) to \(.server): \(.scenario)"' "$out"/*/results.jsonl)
    if [ -n "$unmeasured" ]; then
      echo "runs without client_usage or server_usage:" >&2
      echo "$unmeasured" >&2
      exit 1
    fi
    # The browser lanes' client_usage counts the browser's processes, by role, without the driver.
    unsplit=$(jq -r 'select(.client == "chromium")
      | select((.client_usage.processes | type) != "object"
        or (.client_usage.processes | has("renderer") and has("driver") | not))
      | "\(.transport) to \(.server): \(.scenario)"' "$out"/*/results.jsonl)
    if [ -n "$unsplit" ]; then
      echo "browser runs without a renderer and a driver in client_usage.processes:" >&2
      echo "$unsplit" >&2
      exit 1
    fi
    # Node.js drives those lanes, but as a native client or a server it is what is measured, whole.
    split=$(jq -r 'select(.client == "node" and (.client_usage | has("processes"))
        or .server == "node" and (.server_usage | has("processes")))
      | "\(.client) over \(.transport) to \(.server): \(.scenario)"' "$out"/*/results.jsonl)
    if [ -n "$split" ]; then
      echo "Node.js runs whose usage was split as a browser's:" >&2
      echo "$split" >&2
      exit 1
    fi
  '';

  runs = {
    # Every scenario over every lane, with several workers.
    plain = "--duration 0.2 --warmup 0 --concurrency 4 --messages 10 --pause 0.05";
    # The same for the baselines, with a warmup, which connect-node's first calls need on a busy
    # builder: without one, no call of its client and server ended in the window twice in a row.
    baselines = "--duration 0.2 --warmup 0.2 --concurrency 4 --messages 10";
    # The first-call scenarios, which the default matrix leaves out. The early-data relay holds
    # back the server's answer to each first-call-early connection, so that its calls go early on
    # a busy builder too, which loses the race to the handshake over loopback. Each worker's first
    # connection, which has no session to resume, falls in the warmup: its full handshake through
    # the relay takes a whole hold.
    first-call =
      "--duration 1 --warmup 1 --concurrency 2"
      + " --scenarios first-call,first-call-resumed,first-call-early --early-hold 0.25";
    # A congestion controller on both ends of the Rust runtime's connections, the only one with the
    # flag, over a channel and over the first-call scenarios' own connections.
    congestion-control =
      "--duration 1 --warmup 0 --concurrency 2"
      + " --scenarios unary,first-call --congestion-control bbr3";
    # Every compression mode, on a unary and a streaming scenario, with the baselines' warmup.
    compression =
      "--duration 0.2 --warmup 0.2 --concurrency 1 --messages 10"
      + " --scenarios unary,bidi --payload records"
      + " --compressions none,gzip,zstd,dictionary,stream,stream-dictionary";
    # The structured payload, on the four calls that carry it, uncompressed and stream-compressed,
    # with the baselines' warmup.
    structured =
      "--duration 0.2 --warmup 0.2 --concurrency 1 --messages 10"
      + " --scenarios unary,server-stream,client-stream,bidi --payload structured --compressions none,stream";
    # The rule sets; the plain run already has the validation scenarios without rules.
    validation =
      "--duration 0.2 --warmup 0 --concurrency 1 --messages 10"
      + " --scenarios validation-unary,validation-client-stream --validations standard,cel";
  };

  # The runs of a check with a build of trevrpc-bench.
  check =
    name:
    {
      bench,
      names,
      postCheck ? "",
    }:
    runCommand "trevrpc-bench-${name}-check"
      {
        nativeBuildInputs = [
          jq
          bench
        ];
        __darwinAllowLocalNetworking = true;
      }
      ''
        export HOME=$TMPDIR
        ${lib.concatMapStrings (run: ''
          trevrpc-bench --baseline-pairs home --out "$out/${run}" ${runs.${run}}
        '') names}
        ${checkUsage}
        ${postCheck}
      '';
in
lib.mapAttrs check {
  plain = {
    bench = trevrpc;
    names = [ "plain" ];
  };
  options = {
    bench = trevrpc;
    names = [
      "first-call"
      "congestion-control"
      "compression"
      "structured"
      "validation"
    ];
    postCheck = ''
      jq -es 'length > 0 and all(.client == "rust" and .congestion_control == "bbr3")' \
        "$out/congestion-control/results.jsonl"
    '';
  };
  # They have no validation scenarios.
  baselines = {
    bench = baselines;
    names = [
      "baselines"
      "first-call"
      "compression"
      "structured"
    ];
  };
}
