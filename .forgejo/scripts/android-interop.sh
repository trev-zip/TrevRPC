#!/usr/bin/env bash
set -euo pipefail

# Runs the Android client's interop suite against every server, over QUIC
# and then QMux over TLS (as on a network that blocks UDP), with each run's
# results under OUTPUT/<server>/<transport>.
#
# Every run happens even after one fails, and the script fails if any did.
# Each run's scratch directory, WORK_DIR, holds an AVD of a few GiB, so it is
# removed once the run ends. The runs share the job's timeout, so each has its
# own, and a hung run costs only itself: a run takes a few minutes. SIGINT lets
# the runner stop its server and emulator on the way out.
#
# --server-runtime names the server's runtime, which interop/harness.py
# exempts from scenarios it cannot run yet: Erlang's server leaves editions out
# of its scenarios, and Nim's validation, and the test skips them. Every other
# skip fails the run, as no --may-skip is given.

output=${OUTPUT:?OUTPUT must name the directory for the results}
work_dir=${WORK_DIR:?WORK_DIR must name a scratch directory for the AVD}

status=0
for named in go=trevrpc-interop-go rust=trevrpc-interop-rust erlang=trevrpc-interop-erlang \
  node=trevrpc-interop-js nim=trevrpc-interop-nim; do
  server=${named%%=*}
  for transport in quic tcp; do
    echo "android-to-$server over $transport"
    timeout --signal=INT --kill-after=2m 15m \
      trevrpc-interop-android \
      --server-command "${named#*=}" \
      --server-runtime "$server" \
      --transport "$transport" \
      --output "$output/$server/$transport" \
      --work-dir "$work_dir" || {
      code=$?
      if [ "$code" -eq 124 ] || [ "$code" -eq 137 ]; then
        echo "android-to-$server over $transport timed out after 15 minutes"
      fi
      status=1
    }
    rm -rf "$work_dir"
  done
done
exit "$status"
