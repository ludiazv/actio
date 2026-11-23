#!/usr/bin/env bash
# Stress the flake-prone parts of the suite: the same tests, many times, under -race and at more than
# one GOMAXPROCS (lifecycle, flake-prone and attachment groups). A plain `go test -count=1` pass cannot
# see a test that leaks a goroutine into t.TempDir()'s cleanup, or a timing race that needs many runs.
# Usage: scripts/stress.sh            (from anywhere; uses the `go` on PATH, takes tens of minutes)
# Each group has a named -count and -timeout; a failing group keeps its failure lines in the output.
set -uo pipefail
cd "$(dirname "$0")/.."

LIFECYCLE='^TestAgent(Report[A-Za-z0-9_]*|StartPublishesAndAnnounces|StartAfterStop|StartFailureArmsNothing|BusyWhileWorking|StopIsIdempotent|StopPublishesInactive|RestartHonoursDelay|RestartFailsAtStartClosesDone|StartCancelledDuringAnnounceLeavesInactive|StopDuringStartNoCrash|NuntiumChangeTriggersScan|StopWritesAbandonLinesBeforeInactive|StartFailsAtFirstPublishReturns|SecondStartRootGoneReturns)$'
# The flake-prone group. TestEnvelopeFilesWrittenOnceAtTheFileLevel asserts an event count (one create, zero
# writes, one remove per envelope name), so a collector that falls behind, or an archive that races a
# confirmation, shows up as a short count only under -count>1. TestWatchRealOverflowWakesEverySubscriber
# floods more files than fsnotify's 4096-event read buffer so the kernel queue can really fill (about 2 s a run).
# TestAgentReport05CoalescesIntoOneWrite counts status.json's Create events, so a collector that falls behind
# shows up as a short count only under -count>1.
FLAKY='^(TestRecvStaleResponseAtStartDoesNotRunWork|TestWatchRealOverflowWakesEverySubscriber|TestRecvInboxLostStopForceSettles|TestAgentRequestRacesStopRaceFree|TestAgentReport05[A-Za-z0-9_]*|TestEnvelopeFilesWrittenOnceAtTheFileLevel)$'
# The attachment family: attachment work is file-system work with a callback in the middle of it, so a
# forum folder left behind, a callback that outruns an archive, or a stop that waits on a callback are
# things a single pass can miss.
ATTACH='^(TestRecvCode109[A-Za-z0-9_]*|TestRequestAttachments[A-Za-z0-9_]*|TestRequestAttachmentRefusalLeavesNothing|TestRequestCallback(ErrorStillConfirmed|NotCalledWhenCancelled)|TestRequestDeadlineSignal|TestRecvPublishAttachment[A-Za-z0-9_]*|TestRequestCallbackSkipsSymlinkOutOfForum|TestE2E[A-Za-z0-9_]*|TestRequestorCallback[A-Za-z0-9_]*|TestCommandWritesEnvelopeAndReportsSent|TestAPI[A-Za-z0-9_]*|TestRequestorStop[A-Za-z0-9_]*)$'

fail=0
# The exit code is captured as its own statement: a command substitution in the same statement would
# clobber $? and report a green run that never happened.
run() {
  desc=$1
  shift
  out=$(mktemp)
  "$@" >"$out" 2>&1
  code=$?
  if [ "$code" -ne 0 ]; then
    fail=$((fail + 1))
    echo "FAIL: $desc (exit $code)"
    grep -E '^--- FAIL|cleanup:|^ok|^FAIL' "$out" | head -8
  else
    echo "ok:   $desc  $(grep -E '^ok' "$out" | tail -1)"
  fi
  if grep -q 'build failed' "$out"; then
    fail=$((fail + 1))
    echo "FAIL: $desc built and did not run: not a pass"
  fi
  rm -f "$out"
}

for gp in 4 16 1; do
  run "lifecycle GOMAXPROCS=$gp -count=40" env GOMAXPROCS=$gp go test -race -count=40 -timeout 1800s -run "$LIFECYCLE" .
done
for gp in 4 1; do
  run "flake-prone GOMAXPROCS=$gp -count=25" env GOMAXPROCS=$gp go test -race -count=25 -timeout 1800s -run "$FLAKY" .
  run "attachments GOMAXPROCS=$gp -count=20" env GOMAXPROCS=$gp go test -race -count=20 -timeout 1800s -run "$ATTACH" .
done

echo "stress: $fail failing groups"
if [ "$fail" -eq 0 ]; then
  echo "stress ok"
else
  exit 1
fi
