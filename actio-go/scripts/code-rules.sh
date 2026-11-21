#!/usr/bin/env bash
# The coding rules no linter checks (internals "Coding rules"), in two checks:
#
#   bash scripts/code-rules.sh          # from actio-go/; part of the standing check
#
#   1. Every write, copy and removal in the tree goes through fileIO: no os file functions outside
#      io.go, sync.go, watch.go, discovery.go and diarium.go. Tests and cmd/ are exempt (the tests
#      build fixtures with os directly; the CLI has its own file layer for --as).
#   2. The sync.(RW)?Mutex declarations in non-test code are exactly the eight the mutex table in
#      internals "Runtime model" names (the table below is the source of truth for the check). A
#      ninth declaration, or a table label with no declaration behind it, fails.
#
# Each pattern is self-tested against a fixture line, so a typo in a pattern is a FAIL here rather
# than a green gate forever. A failing check prints its hits; the script exits 1 at the end.

set -u
cd "$(dirname "$0")/.." || exit 1

fails=0
say() { printf '\n=== %s\n' "$*"; }
bad() { printf 'FAIL: %s\n' "$*"; fails=$((fails + 1)); }

selftest() { # the pattern must match the fixture
  if printf '%s\n' "$3" | grep -qE "$2"; then printf 'ok: self-test %s\n' "$1"
  else bad "self-test $1: the pattern does not match '$3'"; fi
}

say "1. tree writes go through fileIO (io.go)"
FILEFUNCS='os\.(Open|OpenFile|Create|ReadFile|WriteFile|Rename|Remove|RemoveAll|Mkdir|MkdirAll|ReadDir|Stat)\('
hits=$(grep -rlE "$FILEFUNCS" --include='*.go' --exclude='*_test.go' . |
  grep -v -e '/io\.go$' -e '/sync\.go$' -e '/watch\.go$' -e '/discovery\.go$' -e '/diarium\.go$' -e '^./cmd/')
[ -z "$hits" ] && printf 'ok: no os file function outside the five\n' || { printf '%s\n' "$hits"; bad "os file functions outside io.go, sync.go, watch.go, discovery.go, diarium.go"; }
printf '   control (the five carry os calls): %s\n' "$(grep -rlE "$FILEFUNCS" --include='*.go' io.go sync.go watch.go discovery.go diarium.go | wc -l)"
selftest "os.OpenFile is a hit" "$FILEFUNCS" '	f, err := os.OpenFile(path, os.O_WRONLY, 0o644)'
selftest "os.Stat is a hit" "$FILEFUNCS" '	st, err := os.Stat(path)'

say "2. the mutex declarations are the mutex table's eight"
# The table, by file and field (internals "Runtime model", the mutex table). `sync.go mu` twice on
# purpose: the provider's run state and one run's process handle are different structs with the
# same field name in the same file.
expected='agent.go dispatchMu
agent.go pubMu
receiver.go attsMu
requestor.go mu
status.go mu
sync.go mu
sync.go mu
watch.go mu'
actual=$(grep -rn 'sync\.\(RW\)\?Mutex' --include='*.go' --exclude='*_test.go' . |
  grep -v '^./cmd/' |
  sed -E 's|^\.?/?([^:]+):[0-9]+:.*\b([A-Za-z_][A-Za-z0-9_]*)[[:space:]]+sync\.(RW)?Mutex.*|\1 \2|' |
  sort)
# A line whose field extraction failed (a comment naming the type, a use) shows up malformed: it
# must be sorted out before the compare, and it is a hit to look at.
malformed=$(printf '%s\n' "$actual" | grep -vE '^[A-Za-z0-9_./-]+ [A-Za-z_][A-Za-z0-9_]*$' || true)
[ -z "$malformed" ] && printf 'ok: every declaration parsed into file and field\n' || { printf '%s\n' "$malformed"; bad "a mutex line that is not a declaration (look at it)"; }
actual=$(printf '%s\n' "$actual" | grep -E '^[A-Za-z0-9_./-]+ [A-Za-z_][A-Za-z0-9_]*$' | sort)
diffs=$(diff <(printf '%s\n' "$expected") <(printf '%s\n' "$actual"))
if [ -z "$diffs" ]; then printf 'ok: the eight declarations, exactly\n'; else printf '%s\n' "$diffs"; bad "the mutex declarations differ from the table"; fi
selftest "a struct field declaration parses" '(^|[[:space:]])[A-Za-z_][A-Za-z0-9_]*[[:space:]]+sync\.Mutex' '	pubMu       sync.Mutex // the publication of status, spec, announce, the state diarium'
selftest "a var declaration parses" '[[:space:]]var[[:space:]]+[A-Za-z_][A-Za-z0-9_]*[[:space:]]+sync\.(RW)?Mutex' '		var attsMu sync.Mutex'

printf '\n'
[ "$fails" -eq 0 ] && { printf 'code rules: clean\n'; exit 0; }
printf 'code rules: %s failing\n' "$fails"
exit 1
