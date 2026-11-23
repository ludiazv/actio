#!/usr/bin/env bash
# Starts a pi session as the Actio worker "worker-1", to test against the Claude Code oracle.
# It uses a throw-away pi agent dir, so your real ~/.pi/agent/actio.json is not touched; credentials
# and model settings are linked from your real pi agent dir.
#   ./examples/try-pi.sh                    interactive pi (use the actio tool or /actio)
#   ./examples/try-pi.sh -p "<text>"        one non-interactive prompt, then exit
# PI_ACTIO=<folder> picks the pi-actio checkout (default: ../pi-actio next to this one).
# Extra arguments go to pi (for example --model <pattern>).
set -euo pipefail
here="$(cd "$(dirname "$0")/.." && pwd)"
real="${PI_REAL_AGENT_DIR:-$HOME/.pi/agent}"
dir="$(mktemp -d)"
trap 'rm -rf "$dir"' EXIT
for f in auth.json models-store.json settings.json pi-llama-swap.json; do
  [ -e "$real/$f" ] && ln -s "$real/$f" "$dir/$f"
done
cp "$here/examples/actio-pi.json" "$dir/actio.json"
export PI_CODING_AGENT_DIR="$dir"
export ACTIO_DIR="${ACTIO_DIR:-$HOME/.actio}"
# --no-extensions: only the checkout's pi-actio, not an installed copy; --no-session: nothing is saved
pi --no-session --no-extensions -e "${PI_ACTIO:-$here/../pi-actio}/src/index.ts" "$@"
