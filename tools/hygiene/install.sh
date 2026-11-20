#!/usr/bin/env bash
# Installs the git hygiene hooks (pre-commit, commit-msg) of this folder into the repository.
#
# Usage: tools/hygiene/install.sh [--force]
#
# - Copies the two hooks into the repository's hooks folder (git rev-parse --git-path hooks)
#   and makes them executable. It changes no git config (no core.hooksPath).
# - Idempotent: an identical hook already installed is left as it is.
# - A different hook already there is not overwritten unless --force is given.
# - The hooks read their config (patterns, scope) from <repo top>/tools/hygiene/ at run time:
#   edit those files, no reinstall needed. If the config is missing they warn and let the commit pass.
# - patterns: one ERE per line, '#' lines and blank lines ignored. Applied to the added lines of
#   staged files under a prefix in scope, and to the commit message.
# - scope: path prefixes whose content is checked, one per line; './' means files at the repo root.
set -eu
force=0
case "${1:-}" in
  --force) force=1 ;;
  '') ;;
  *) echo "usage: $0 [--force]" >&2; exit 2 ;;
esac

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
cd "$here"
dest=$(git rev-parse --path-format=absolute --git-path hooks)
mkdir -p "$dest"

# Check both targets first, so a refusal never leaves a partial install.
for h in pre-commit commit-msg; do
  if [ -e "$dest/$h" ] && ! cmp -s "$here/$h" "$dest/$h" && [ "$force" = 0 ]; then
    echo "install: $dest/$h exists and differs; nothing installed (use --force)" >&2
    exit 1
  fi
done
for h in pre-commit commit-msg; do
  cp "$here/$h" "$dest/$h"
  chmod +x "$dest/$h"
  echo "install: $dest/$h"
done
