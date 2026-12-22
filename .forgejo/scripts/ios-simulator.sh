#!/usr/bin/env bash
set -euo pipefail

# Manages the iOS simulator the interop client runs in.
#
#   ios-simulator.sh boot NAME    deletes every simulator named NAME, then
#                                 creates and boots a new one, printing its
#                                 UDID on stdout once it has booted
#   ios-simulator.sh settle NAME COMMAND...
#                                 waits until the booted simulator named NAME
#                                 launches COMMAND, which must succeed, quickly
#                                 again and again
#   ios-simulator.sh delete NAME  deletes every simulator named NAME
#
# A Mac persists between jobs, so the simulator has a name of its own, and
# boot first deletes whatever an earlier run left behind. simctl takes one
# device per name at a time, so delete loops until none is left.
#
# boot picks a new iPhone on the newest iOS runtime. A runtime that Xcode ships
# for one device, such as iOS-27-2-iPhone19-4, has the version of the plain
# runtime but offers that device alone, so only the plain runtimes are
# considered.
#
# A new simulator is booted once bootstatus says so, but then spends minutes
# starting the extensions, widgets and services of its first boot. On a CI VM
# that saturates every CPU (a load of 100 to 200 on 6 CPUs, nearly all of it
# system time, faulting in a shared cache that is barely resident), so every
# other process stalls for seconds and at times close to a minute: a client
# that took 0.2 s to start took 2 to 28 s, and its 10 s deadlines ran out (see
# #1285). settle waits for that to end. It launches COMMAND in batches of
# SETTLE_LAUNCHES, and returns once SETTLE_BATCHES batches in a row each took
# at most SETTLE_BATCH_SECONDS, or fails after SETTLE_TIMEOUT seconds, killing
# a launch still running then. A settled simulator launches the interop client
# in about 0.2 s, so a batch of 10 takes 2 to 3 s; one still starting up takes
# tens of seconds. A launch can fail while the simulator starts up, too, so a
# failed launch only starts the batches over after SETTLE_RETRY_SECONDS, and
# settle fails once SETTLE_FAILURES launches in a row have failed.
SETTLE_LAUNCHES=${SETTLE_LAUNCHES:-10}
SETTLE_BATCHES=${SETTLE_BATCHES:-3}
SETTLE_BATCH_SECONDS=${SETTLE_BATCH_SECONDS:-5}
SETTLE_TIMEOUT=${SETTLE_TIMEOUT:-1200}
SETTLE_FAILURES=${SETTLE_FAILURES:-5}
SETTLE_RETRY_SECONDS=${SETTLE_RETRY_SECONDS:-5}

usage() {
  echo "usage: $0 boot|delete NAME" >&2
  echo "       $0 settle NAME COMMAND..." >&2
  exit 2
}

delete() {
  while xcrun simctl shutdown "$1" 2>/dev/null; xcrun simctl delete "$1" 2>/dev/null; do :; done
}

boot() {
  delete "$1"
  local choice runtime device udid
  choice=$(xcrun simctl list -j runtimes ios available | jq -r '
    [.runtimes[] | select(.identifier | test("^com\\.apple\\.CoreSimulator\\.SimRuntime\\.iOS-[0-9]+-[0-9]+$"))]
    | max_by(.version | split(".") | map(tonumber)) // empty
    | [.identifier, (first(.supportedDeviceTypes[] | select(.productFamily == "iPhone")) // empty).identifier]
    | @tsv')
  read -r runtime device <<<"$choice" || true
  if [ -z "$runtime" ] || [ -z "$device" ]; then
    echo "no iOS simulator runtime with an iPhone is available" >&2
    xcrun simctl list runtimes >&2
    exit 1
  fi
  echo "$device on $runtime" >&2
  udid=$(xcrun simctl create "$1" "$device" "$runtime")
  xcrun simctl boot "$udid" >&2
  xcrun simctl bootstatus "$udid" -b >&2
  echo "$udid"
}

# Kills PID if it is still running at DEADLINE (in SECONDS). It polls rather
# than sleeping until the deadline, so it ends within a second of PID and
# leaves nothing behind that would need killing.
watchdog() {
  while kill -0 "$1" 2>/dev/null; do
    if [ "$SECONDS" -ge "$2" ]; then
      kill "$1" 2>/dev/null || true
      return
    fi
    sleep 1
  done
}

# Launches COMMAND once in the simulator NAME, writing its output to the file
# LOG and killing it at DEADLINE (in SECONDS), and returns its exit status.
launch() {
  local name=$1 log=$2 deadline=$3 pid status=0
  shift 3
  xcrun simctl spawn "$name" "$@" >"$log" 2>&1 &
  pid=$!
  watchdog "$pid" "$deadline" >/dev/null 2>&1 &
  wait "$pid" || status=$?
  return "$status"
}

# Written for the bash 3.2 that macOS ships, too: SECONDS rather than
# EPOCHREALTIME, which is why a batch is timed rather than each launch, and no
# timeout(1), which macOS lacks.
settle() {
  local name=$1
  shift
  local begin=$SECONDS deadline=$((SECONDS + SETTLE_TIMEOUT)) quiet=0 failures=0 start took launched status
  # Global, so that the EXIT trap still finds it.
  log=$(mktemp)
  trap 'rm -f "$log"' EXIT
  while [ "$quiet" -lt "$SETTLE_BATCHES" ]; do
    start=$SECONDS
    launched=0
    while [ "$launched" -lt "$SETTLE_LAUNCHES" ]; do
      if [ "$SECONDS" -ge "$deadline" ]; then
        echo "the simulator did not settle within ${SETTLE_TIMEOUT}s; the last launch of $* printed:" >&2
        cat "$log" >&2
        exit 1
      fi
      status=0
      launch "$name" "$log" "$deadline" "$@" || status=$?
      if [ "$status" -eq 0 ]; then
        failures=0
        launched=$((launched + 1))
      elif [ "$SECONDS" -lt "$deadline" ]; then
        failures=$((failures + 1))
        echo "$* failed in the simulator with status $status ($failures in a row):" >&2
        cat "$log" >&2
        if [ "$failures" -ge "$SETTLE_FAILURES" ]; then
          exit 1
        fi
        quiet=0
        sleep "$SETTLE_RETRY_SECONDS"
        start=$SECONDS
        launched=0
      fi
    done
    took=$((SECONDS - start))
    if [ "$took" -le "$SETTLE_BATCH_SECONDS" ]; then
      quiet=$((quiet + 1))
    else
      quiet=0
    fi
    echo "$SETTLE_LAUNCHES launches took ${took}s (load: $(sysctl -n vm.loadavg))" >&2
  done
  echo "the simulator settled after $((SECONDS - begin))s" >&2
}

[ $# -ge 2 ] || usage
case "$1" in
boot)
  [ $# -eq 2 ] || usage
  boot "$2"
  ;;
settle)
  [ $# -ge 3 ] || usage
  shift
  settle "$@"
  ;;
delete)
  [ $# -eq 2 ] || usage
  delete "$2"
  ;;
*) usage ;;
esac
