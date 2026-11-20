#!/usr/bin/env bash
# Reproduce a flake in the flake-prone group: run that group at GOMAXPROCS=1 with -count=25, N times,
# keeping each run's log. The test list is read from stress.sh, so both scripts run the same tests.
# Usage: scripts/flake-repro.sh [N]      (N defaults to 3; logs go to a fresh temp directory)
set -u
n="${1:-3}"
cd "$(dirname "$0")/.." || exit 2
FLAKY=$(sed -n "s/^FLAKY=//p" scripts/stress.sh | tr -d "'\"")
logs=$(mktemp -d "${TMPDIR:-/tmp}/actio-flake.XXXXXX") || exit 2
echo "FLAKY=$FLAKY"
echo "logs in $logs"
for i in $(seq 1 "$n"); do
  echo "=== flake group GOMAXPROCS=1 -count=25 run $i ==="
  timeout 900 env GOMAXPROCS=1 go test -race -count=25 -timeout 1800s -run "$FLAKY" . > "$logs/run-$i.log" 2>&1
  echo "rc=$?"
  grep -E "^(ok|FAIL|--- FAIL)" "$logs/run-$i.log" | head -4
  grep -E "watch_test.go:[0-9]+:" "$logs/run-$i.log" | head -3
done
