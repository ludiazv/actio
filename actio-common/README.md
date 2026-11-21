# actio-common

Shared test assets of the three Actio implementations (`actio-py`, `actio-ts`, `actio-go`):

- **Conformance vectors** (`vectors/`): one set of valid and invalid protocol files, used by every
  implementation's vectors runner.
- **Schema sync** (`tools/sync-schemas.mjs`): refreshes each implementation's copy of `../doc/schemas`.
- **Scenario matrix** (`run.mjs`, `scenarios/`, `adapters/`): runs every scenario between every pair of
  implementations, each against itself and the others, and records the commit of each one.

This folder is not a library and is not published.

## Requirements

Node 22 or later, and `npm ci` here. For the matrix also: `npm ci` in `../actio-ts`, `uv` for
`../actio-py`, and `go` for `../actio-go`.

## Use

```sh
export PATH="$HOME/.local/node-v24/bin:$PATH"   # a real Node >= 22; on this machine plain `node` is a Bun shim
cd actio-common
npm ci
node run.mjs                                     # every scenario on every cell
node run.mjs --impl ts                           # only ts as requestor and receiver
node run.mjs --requestor py --receiver go        # one pair
node run.mjs --scenario call-echo,request-normal # chosen scenarios
node run.mjs --scenario request-normal --keep    # keep the temp folders (root, logs) of each cell
```

Flags (all optional; `a,b` means a comma list of `py`, `ts`, `go`):

| Flag | Meaning |
| --- | --- |
| `--impl a,b` | Restrict both the requestor and the receiver to these implementations. |
| `--requestor a,b` | Restrict the requestor (the CLI side) of `pair` and `files` scenarios. |
| `--receiver a,b` | Restrict the receiver (the echo agent side); for `receiver` scenarios, the implementations under test. |
| `--scenario name,name` | Run only these scenarios (file names in `scenarios/` without `.yaml`). |
| `--keep` | Do not delete the temp folders; the output says where they are. |
| `--scenarios-dir path` | Read scenarios from another folder (to try a draft). |

By default every scenario runs on every cell its `kind` defines: `pair` and `files` on the 9 pairs
requestor x receiver, `receiver` once per implementation. The go and py toolchains come from the
environment: on this machine go needs `GOTOOLCHAIN=local GOPATH=$HOME/.local/gopath
GOMODCACHE=$HOME/.local/gopath/pkg/mod CGO_ENABLED=1 GOFLAGS=`. A missing toolchain (`uv`, `go`, real
Node with `actio-ts/node_modules/tsx`) is an error when you asked for that implementation and a SKIP
of its cells otherwise.

**Reading the output.** One line per cell, then a summary:

```
PASS call-echo py→go 0.6s
FAIL call-echo ts→py 10.2s
    step 3 diarium: timed out after 10s waiting for ...: no line matches ...
    --- rx (py) log tail ---
SKIP call-echo-sync-providers py→py 0.0s
    executable not on PATH: mutagen

9 PASS, 1 FAIL, 0 SKIP of 10 cells in 41s
run record: .../runs/2026-11-21T11-56-13-698Z.json
```

The cell is `requestor→receiver`; for `receiver` scenarios the requestor is `driver`. A FAIL shows the
step number and name, what did not hold, the output of the CLI call if it was a `cli` step, and the last
lines each agent printed. A SKIP is never a PASS: it says why. The exit code is 1 when any cell
FAILed, 2 for a usage or toolchain error, else 0. No process survives a run: every child is
terminated at the end of its cell, and a survivor fails the cell.

**The run record** `runs/<UTC timestamp>.json` (gitignored) holds: the start time, duration, Node
version and arguments; the summary; for each implementation its `commit` (the last commit that touched
its folder), `dirty` (uncommitted changes in it) and the cells it took part in; and the list of all
cells with `status`, `seconds`, and for a FAIL the `failedStep` and `message`, for a SKIP the `reason`.
Keep a record next to a report as evidence of which commits a green run covered; a `dirty: true`
implementation means the run is not reproducible from its commit.

Writing a scenario: see `internals.md` ("Scenario format" and "Adapter contract"), and start from
`scenarios/call-echo.yaml` (a `pair`) or `scenarios/request-normal.yaml` (a `receiver`).
