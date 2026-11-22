#!/usr/bin/env bash
# The coding rules no linter checks (internals "Coding rules"), in three greps:
#
#   bash scripts/code-rules.sh          # from actio-py/; part of the standing check
#
#   1. Filesystem access goes through _files.py, _sync.py and _watch.py. The one exempt line is the
#      schema pack read in _validate.py, marked `# schema pack` (package data, not a file of the
#      tree). Comments are stripped before the match, so prose naming a call is not a call.
#   2. Nothing sleeps on the thread: no time.sleep in src, however the name got there.
#   3. Every create_task carries a marker: `# _spawn` for the one Spawn helper in _agent.py,
#      `# fan-out` for a short waiter the same function cancels and gathers.
#
# Each pattern is self-tested against a fixture line, so a typo in a pattern is a FAIL here rather
# than a green gate forever. A failing check prints its hits; the script exits 1 at the end, never
# early, because a half-run gate is the gate that lies.

set -u
cd "$(dirname "$0")/.." || exit 1

fails=0
say() { printf '\n=== %s\n' "$*"; }
bad() { printf 'FAIL: %s\n' "$*"; fails=$((fails + 1)); }

selftest() { # the pattern must match the fixture
  if printf '%s\n' "$3" | grep -qE "$2"; then printf 'ok: self-test %s\n' "$1"
  else bad "self-test $1: the pattern does not match '$3'"; fi
}
selftest_no() { # the pattern must not match the fixture
  if printf '%s\n' "$3" | grep -qE "$2"; then bad "self-test $1: the pattern matches '$3', and must not"
  else printf 'ok: self-test %s\n' "$1"; fi
}

# The source's matches, with the exempt marker dropped first and comments stripped before the final
# match, so a prose line that only names a call is not a call (the first grep keeps line numbers).
callhits() {
  grep -rn --include='*.py' -E "$1" src |
    grep -v '# schema pack' |
    sed 's/[[:space:]]#.*$//' |
    grep -E "$1"
}

say "1. filesystem access through _files.py, _sync.py and _watch.py"
# Outside the three modules, forbidden forms: the builtin `open(`, the pathlib read/write methods,
# any `os.<name>(` whose name is not in the non-filesystem allow-list, and any `shutil.<name>(`.
# The allow-list is complete by construction: a new os function fails until it is judged here. The
# os.path string helpers (join, basename, dirname, splitext, normpath, abspath, isabs), the
# fsdecode/fsencode/fspath family and getenv touch no disk.
OSNONFS='fspath|fsdecode|fsencode|getenv|environ|path\.join|path\.basename|path\.dirname|path\.splitext|path\.normpath|path\.abspath|path\.isabs'
FILECALLS='(^|[^.[:alnum:]_])open\(|os\.[a-z_]+\(|\.(read_text|read_bytes|write_text|write_bytes|iterdir|exists|is_dir|mkdir|unlink|touch|glob|rglob|samefile|chmod)\('
# The os allow-list filter: a call whose name is in OSNONFS stays out of the hits.
osfilter() {
  while IFS= read -r line; do
    name=$(printf '%s\n' "$line" | sed -E 's/.*os\.([a-z_.]+)\(.*/\1/')
    case "|$OSNONFS|" in
      *"|$name|"*) ;; # a non-filesystem call: allowed anywhere
      *) printf '%s\n' "$line" ;;
    esac
  done
}
hits=$(callhits "$FILECALLS" | grep -vE '^src/actio/(_files|_sync|_watch)\.py' | osfilter)
shuthits=$(callhits 'shutil\.[a-z_]+\(' | grep -vE '^src/actio/(_files|_sync|_watch)\.py')
hits=$(printf '%s\n%s' "$hits" "$shuthits")
[ -z "$hits" ] && printf 'ok: no file call outside the three modules\n' || { printf '%s\n' "$hits"; bad "a file call outside _files.py, _sync.py and _watch.py"; }
printf '   control (every hit in _files.py, prose and all): %s\n' "$(grep -rcE "$FILECALLS" src/actio/_files.py)"
selftest "the builtin open" "$FILECALLS" '    data = open(path, "rb").read()'
selftest_no "a method of ours named open" "$FILECALLS" '    watcher = await Watcher.open(spawn)'
selftest "an os.stat call" "$FILECALLS" '        st = os.stat(folder)'
selftest "a pathlib write" "$FILECALLS" '        Path(tmp).write_bytes(data)'
if printf '%s\n' '        # it is not a bare `open(` call' | sed 's/[[:space:]]#.*$//' | grep -qE "$FILECALLS"
then bad "self-test prose: the strip leaves the call in a comment"
else printf 'ok: self-test prose is dropped by the strip\n'; fi
selftest "shutil.rmtree is a hit" 'shutil\.[a-z_]+\(' '        shutil.rmtree(path)'
if printf '%s\n' '    p = os.path.join(root, "inbox")' | osfilter | grep -qE "$FILECALLS"
then bad "self-test os.path.join: the allow-list lets a string helper through"
else printf 'ok: self-test os.path.join is allow-listed\n'; fi
if printf '%s\n' '    s = os.fspath(item)' | osfilter | grep -qE "$FILECALLS"
then bad "self-test os.fspath: the allow-list lets a string conversion through"
else printf 'ok: self-test os.fspath is allow-listed\n'; fi
say "2. nothing sleeps on the thread"
SLEEPTIME='(^|[^.[:alnum:]_])time\.sleep\('
SLEEPIMPORT='^[[:space:]]*from[[:space:]]+time[[:space:]]+import[^#]*\bsleep\b'
hits=$(grep -rn --include='*.py' -E "$SLEEPTIME|$SLEEPIMPORT" src | sed 's/[[:space:]]#.*$//' | grep -E "$SLEEPTIME|$SLEEPIMPORT")
[ -z "$hits" ] && printf 'ok: no time.sleep in src\n' || { printf '%s\n' "$hits"; bad "time.sleep in src"; }
printf '   control (sleep at all, asyncio.sleep included): %s\n' "$(grep -rn --include='*.py' -c 'sleep(' src | grep -v ':0' | wc -l)"
selftest "the dotted call" "$SLEEPTIME" '    time.sleep(provider.delay_ms / 1000)'
selftest "the bare name after a from-import" "$SLEEPIMPORT" 'from time import sleep'
selftest_no "asyncio.sleep is not a violation" "$SLEEPTIME" '    await asyncio.sleep(0.05)'

say "3. create_task carries a marker"
SPAWNM='# _spawn'
FANOUT='# fan-out'
hits=$(grep -rn --include='*.py' 'create_task' src | grep 'create_task' | grep -v "$SPAWNM" | grep -v "$FANOUT")
[ -z "$hits" ] && printf 'ok: every create_task is marked\n' || { printf '%s\n' "$hits"; bad "a create_task without a # _spawn or # fan-out marker"; }
spawned=$(grep -rn --include='*.py' 'create_task' src | grep -c "$SPAWNM")
printf '   create_task marked _spawn: %s (the one helper in _agent.py)\n' "$spawned"
[ "$spawned" -le 1 ] || bad "more than one create_task marked _spawn: the helper is one"
hits=$(grep -rn --include='*.py' 'create_task' src | grep "$SPAWNM" | grep -v '^src/actio/_agent\.py')
[ -z "$hits" ] && printf 'ok: no _spawn marker outside _agent.py\n' || { printf '%s\n' "$hits"; bad "a create_task marked _spawn outside _agent.py"; }
selftest "the fan-out marker" "$FANOUT" '        tasks = [asyncio.create_task(sub.changed.wait())]  # fan-out'
selftest "the spawn marker" "$SPAWNM" '        return asyncio.get_running_loop().create_task(coro, name=name)  # _spawn'
selftest_no "a bare create_task is not marked" "$FANOUT|$SPAWNM" '        self._t = asyncio.create_task(self._tick())'

printf '\n'
[ "$fails" -eq 0 ] && { printf 'code rules: clean\n'; exit 0; }
printf 'code rules: %s failing\n' "$fails"
exit 1
