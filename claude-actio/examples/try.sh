#!/usr/bin/env bash
# Manual trial of claude-actio with a real Claude Code session.
#   Terminal 1: ./examples/try.sh            (starts Claude Code with the channel)
#   Terminal 2: ./examples/try.sh prompt "what is 2+2?"   then   ./examples/try.sh retrieve <prompt_id>
set -euo pipefail
here="$(cd "$(dirname "$0")/.." && pwd)"
cli="$here/node_modules/actio-ts/dist/cli.js"
export ACTIO_DIR="${ACTIO_DIR:-$HOME/.actio}"
export CLAUDE_ACTIO_CONFIG="${CLAUDE_ACTIO_CONFIG:-$here/examples/actio.json}"

case "${1:-claude}" in
  claude)
    # Reads .mcp.json from the current folder; use absolute paths there, or run from the claude-actio folder.
    cd "$here"
    exec claude --dangerously-load-development-channels server:actio "${@:2}"
    ;;
  prompt)   # the orchestrator's side: send a prompt to the oracle
    exec node "$cli" call orchestrator oracle prompt "{\"msg_prompt\": \"$2\"}" ;;
  retrieve) # poll the answer
    exec node "$cli" call orchestrator oracle retrieve "{\"prompt_id\": \"$2\"}" ;;
  ls)       exec node "$cli" ls ;;
  *) echo "usage: try.sh [claude|ls|prompt <text>|retrieve <prompt_id>]" >&2; exit 2 ;;
esac
