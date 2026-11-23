# actio-common internals

How this folder is organised and the rules to keep when changing it. `README.md` is the user guide.

## Layout

| Path | Responsibility |
| --- | --- |
| `run.mjs`, `lib/` | The scenario runner. |
| `adapters/<impl>.json` | How to build and start one implementation's echo agent and CLI. |
| `scenarios/<name>.yaml` | One scenario each, as data, with comments. |
| `vectors/<kind>/{valid,invalid}/` | The conformance vectors. The only copy in the repository. |
| `tools/check-vectors.mjs` | Checks every conformance vector against `../doc/schemas`. |
| `tools/sync-schemas.mjs` | Refreshes every implementation's schema copy from `../doc/schemas`. |

## Schemas: one source, checked copies

`../doc/schemas/` is the only source of the protocol schemas, and nothing here writes to it. Each
implementation keeps its own copy because it needs one at run time:

- `actio-go/internal/schema/` is embedded with `go:embed`, which refuses symbolic links, so it must be a
  real copy.
- `actio-py/src/actio/schemas/` is package data, read through `importlib.resources`. A symbolic link would
  work for the wheel (tested: `uv_build` packs the target's content), but the copy is kept so a checkout
  without symbolic-link support (Windows with `core.symlinks=false`) still builds and tests, as with the
  vectors (each runner reads `../actio-common/vectors` by path, not through a link).
- `actio-ts/src/generated/` is generated from the schemas by `npm run gen`.

`tools/sync-schemas.mjs` refreshes all three. Each implementation's own drift check fails when its
copy differs from `../doc/schemas`, so the copies stay identical.

## Adapter contract

One JSON file per implementation, `adapters/<impl>.json`, where `<impl>` is `py`, `ts` or `go`. It
says how to build that implementation and how to start its two test targets: the **echo agent** (a
long-running process with five capabilities `echo`, `sleep`, `fail`, `off`, `private` and the commands
`noop` and `report`) and the **CLI** (`ls`, `diarium`, `call`, `cmd`, `broadcast`, `validate`).

```json
{
  "impl": "go",
  "dir": "../actio-go",
  "build": [["go", "build", "-o", "{bin}/actio", "./cmd/actio"], ["go", "build", "-o", "{bin}/echo", "./examples/echo"]],
  "echo": { "cwd": "{dir}", "argv": ["{bin}/echo"] },
  "cli":  { "cwd": "{dir}", "argv": ["{bin}/actio"] },
  "env":  {}
}
```

| Field | Meaning |
| --- | --- |
| `impl` | The name; must equal the file name. |
| `dir` | The implementation's folder, relative to `actio-common/` (resolved to an absolute path). |
| `build` | A list of argv lists, run in order once per run with `cwd` = `dir`, each bounded to 5 minutes. A non-zero exit makes every cell of that implementation FAIL at step `build`. May be empty. |
| `echo`, `cli` | `argv` (list of strings) and `cwd`. For a CLI call the driver appends the step's `args` to `argv`. Optional `env` (object): extra variables for that role only. |
| `env` | Optional object: extra variables for every process of this implementation (build, echo, cli). |

**Placeholders** in every string of an adapter (`{name}`, filled by the driver):

| Placeholder | Value |
| --- | --- |
| `{dir}` | Absolute path of the implementation's folder. |
| `{bin}` | A temp folder of this run and this implementation (`<tmp>/actio-common-run-XXXX/bin/<impl>`), created before `build`. Removed at the end of the run unless `--keep`. |
| `{node}` | `process.execPath`: the Node that runs the driver. |
| `{root}` | The cell's actio root (`ACTIO_DIR`). Not available in `build`. |

**What the driver adds.** Children start from the driver's own environment with every `ACTIO_*`
variable removed (so a stray `ACTIO_DIR` of the user cannot leak in), then the adapter's `env`, then:

- echo agents: `ACTIO_DIR={root}`, `ACTIO_AGENT_ID=<agent name>`, `ACTIO_COMMANDERS=<commanders, comma list>`,
  `ACTIO_NAMESPACES=<list>` (only when the scenario gives namespaces), `ACTIO_SYNC=none`,
  `ACTIO_HEARTBEAT=1`, `ACTIO_CONFIRM_TIMEOUT=2`, `ACTIO_CANCEL_WAIT=2` (seconds in all three
  implementations), then the scenario's `env`, the agent's `env`, the `start` step's `env`, in that order
  (the last one wins);
- CLI calls: `ACTIO_DIR={root}`, `ACTIO_SYNC=none`, then the scenario's `env`, then the `cli` step's `env`.

An implementation joins the matrix by adding its adapter file and its name to `IMPLS` in
`lib/adapters.mjs`; its echo agent must read the environment above and stop gracefully (exit 0) on
SIGTERM and on a `stop` command.

**Toolchains** (checked at the start of a run, `toolchainProblem` in `lib/adapters.mjs`):

- `ts`: the driver runs under real Node >= 22 (not Bun: `process.versions.bun` must be undefined), and
  `actio-ts/node_modules/tsx` exists. Children use `{node} --import tsx`, so ts runs under the same
  Node as the driver. No build.
- `py`: `uv` on PATH.
- `go`: `go` on PATH. The go environment (`GOTOOLCHAIN`, `GOPATH`, ...) is inherited from the shell.

A missing toolchain is an error (exit 2) when the user asked for that implementation with `--impl`,
`--requestor` or `--receiver`, and a SKIP of its cells in a default run.

**Why py uses `uv run`.** The py children must run in actio-py's locked environment (`uv.lock`:
`jsonschema==4.26.0`, `watchdog==7.0.0`). Two ways were weighed: `sys.executable` with
`PYTHONPATH=src` (what the old interop suite did; it runs in whatever interpreter the driver has, which
has neither dependency), and `uv run --frozen --project {dir} python ...`. The adapter uses the second.
`--frozen` takes the versions from `uv.lock` without resolving or rewriting it; `uv run` never removes
packages from the environment, so a developer's `.venv` keeps its dev tools. `-X dev -W error` pass
through to Python unchanged (any warning raised by the agent or the CLI is an error and fails the
cell), and `uv` forwards SIGTERM, so a `signal` step reaches the agent and `waitExit` sees the agent's
own exit code. The one `build` command runs `import actio` once, so a broken environment fails once,
visibly, instead of in every cell. `uv run` costs about 0.1 s per process.

## Echo agent contract

The three echo examples (`actio-py/examples/echo_agent.py`, `actio-ts/examples/echo-agent.ts`,
`actio-go/examples/echo/main.go`) declare the same agent, field by field; a scenario may rely on
everything in this section (each entry was checked against all three sources and, for the answers, by
running them).

**The agent.** Id from `ACTIO_AGENT_ID` (default `echo`; the driver always sets it to the agent's
name); its folder is `<root>/<id>`, its announce file `<root>/nuntium/<id>.n.json`. `ACTIO_COMMANDERS` is a
comma list that becomes `accepts_commands_from` in `spec.json` (default none: every command is
dropped). `ACTIO_NAMESPACES` is a comma list that becomes `namespaces` (absent: the key is not in the
spec). The description is `conformance target agent (echo)`. `spec.json` has no `disabled` key until an
`enable` command sets it. The process runs until the `stop` command or SIGINT/SIGTERM and then exits 0. All three install their
signal handlers before the agent starts, so a signal sent at any moment, even during start or right after
`idle`, ends in a graceful stop and exit 0; no settle wait is needed. The announce text (`agent is active`
and the like) is free text, not fixed by the schema: assert on `status`, not on the announce wording.

**Capabilities** (all `parameters` schemas have `additionalProperties: false`, so any extra parameter, and
a missing required one, is answered with error 105):

| Name | Parameters | Result | Behaviour |
| --- | --- | --- | --- |
| `echo` | `{text: string}` (required) | `{text}` | Returns the text it got. |
| `sleep` | `{seconds: number}` (required) | `{slept: seconds}` | Waits `seconds` (the number as given), ends early when the request is cancelled. `max_parallel` is 1 in its spec: while one `sleep` runs, a second is answered with error 107 (`status.json` shows `capability_status[name=sleep].running` 1). A cancelled `sleep` is answered with a cancellation response (`response.cancellation` true, `result` null). |
| `fail` | `{}` | none | Always answers an error: `result` is `{code: 1000, msg: "fail: requested failure"}`. |
| `off` | `{}` | none | `disabled: true` in its spec: every call is answered with error 102 (`capability_disabled`). When the whole agent has been disabled with `enable {enabled: false}`, requests are answered with 100 (`agent_disabled`) instead; scenarios assert 100 only with a capability that is enabled (`echo`). |
| `private` | `{}` | none | `accepts_from: ["nobody"]` in its spec: every call is answered with error 103, except from a source literally named `nobody`, which is accepted. Use any other source id. |

An unknown capability name is answered with error 101. An error answer is `response.error: true` with
`response.result: {code, msg}`; assert the `code`, and the `msg` only for `fail`.

**Commands** (`type: cmd`, from a source listed in `ACTIO_COMMANDERS`; never answered; archived in the
diarium as `completed`, or `dropped` when the source is not listed or the name is unknown):

| Name | Parameters | Effect |
| --- | --- | --- |
| `stop` | `{force: bool}` | The command is archived, then the agent stops: status becomes `inactive` and the process exits 0. With `force: false` it first waits up to its stop grace (30 s by default) for running handlers, so a long `sleep` keeps it `busy`. With `force: true` it answers every accepted, unanswered request with 300 (`agent_stopping`) and archives it `completed` at once; the response file is gone almost immediately (fastest on go), so assert the 300 through the archived request: `diarium` with `event_data.res.response.result.code: 300` and `event_data.final_status: completed`. |
| `enable` | `{enabled: bool}` | Sets `disabled` in `spec.json` (`false` or `true`) and re-announces. |
| `restart` | `{force: bool, delay: seconds}` | Archives the command, goes `inactive`, and after `delay` seconds is `idle` again in the same process. |
| `ping` | `null` | Refreshes `spec.json` and `status.json` and re-announces. |
| `noop` | any | The custom command of the examples: does nothing, archived as `completed`. |
| `report` | `{"busy": bool, "work": {"name": str, "running": int, "queue": int}}`, both keys optional | The other custom command of the examples: the library reports it; `busy` and `capability_status` follow (D-26). A rejected value is a command failure the library logs; the command is still archived `completed`. |

## CLI contract

The six subcommands of the three CLIs (`actio-py` `python -m actio`, `actio-ts` `src/cli.ts`, `actio-go`
`cmd/actio`). Everything here was checked in the sources and by running a scenario on all three. The
root is `ACTIO_DIR` (the driver sets it). `--json` is global and may stand anywhere; `-n`, `--timeout` and
`--as` take the next argument as their value; every other argument is positional. Exit code: 0, or 1
for anything that went wrong (never 2).

| Subcommand | Arguments | stdout on success | Failure |
| --- | --- | --- | --- |
| `ls` | none | Per agent a line `<id>  <status>  <health>  <datetime>  <folder>` (two spaces between fields), then one line per capability, indented 4 spaces: `    <name>` plus ` [disabled]` and ` [accepts_from: a,b]` when they apply (capabilities in spec order). After the agents: `duplicate agent id: <id>` and `ignored: <path>: <reason>` lines. With no agent: `no agents under <root>`. | none |
| `diarium` | `<agent> [-n N]` | The last N (default 20) non-empty lines of `<root>/<agent>/diarium.jsonl`, each as written. With `--json` each line that parses is printed re-indented over several lines (two spaces). | no agent id, unreadable file (`cannot read "<file>": ...` on stderr), `-n` not a positive integer: exit 1 |
| `call` | `<src-id> <dst> <capability> <json-params> [--timeout s]` | Text: `finalStatus: <confirmed\|cancelled\|abandoned>`, then `response: none`, or `error: <code> <msg as JSON>`, or `result: <compact JSON>`, then `cancellation: true` when it is one. Exit 0 whenever a response arrived (an error answer, a cancellation answer included), 1 otherwise. | see below |
| `cmd` | `<src-id> <dst> <name> [json-params]` | `rid: <ULID>` (also with `--json`), exit 0 as soon as the file is written. It never waits and never learns whether the peer accepted it. | missing arguments, bad JSON: exit 1 |
| `broadcast` | `"<text>"` | `wrote <root>/nuntium/nuntium.json` (a file that validates as `announce`). | no text: exit 1 |
| `validate` | `<file> [--as <kind>]` | `OK <kind>`; for a diarium `OK diarium (<N> lines)`. | exit 1, reason on stderr |

Details that matter:

- **`call` source and timing.** `<src-id>` is the caller's id: its folder `<root>/<src-id>/` is created and
  holds its diarium (`outreq` lines: `confirmed`, `cancelled`, `abandoned`; `cmd` writes `outreq` `sent`).
  `--timeout` is in seconds above 0 (default 60). Protocol timestamps have one-second resolution, so a
  timeout of 1 s or less is rejected with 108 (`request_expired`) about 1 call in 20, whenever a second
  ticks between the request's `ts` and the receiver's clock: use at least 2 whenever the call must be
  accepted; a scenario that needs the timeout to expire uses a longer `sleep` (for example `--timeout 2`
  against `seconds: 20`). When the timeout passes before the answer, the CLI cancels the request: the
  text shows `finalStatus: cancelled` and `cancellation: true`. If `<dst>` has no folder, `call` and
  `cmd` exit 1 with an operating-system error on stderr and nothing on stdout (the wording differs).
- **`call --json`.** py and go print `{"finalStatus": ..., "response": {...}}` (`response` absent when
  none arrived). ts prints the whole outcome, which also has `attachments` (and sometimes
  `attachmentsError`). Assert only `finalStatus` and paths under `response` (`response.error`,
  `response.result.code`, `response.cancellation`), never the whole object. The `response` fields are those
  of `response.schema.json`'s body: `ts`, `nonce`, `signature`, `error`, `cancellation`, `result`,
  `attachments`, `work_time`.
- **`ls --json`** is the same in all three: `{root, counts: {agents, duplicates, ignored}, agents: [{id,
  folder, status, datetime, health, capabilities: [{name, disabled, accepts_from}]}], duplicates: [],
  ignored: []}` (`accepts_from` is `[]` for a capability open to everybody; `health` is `healthy` for a fresh
  agent). Select a capability with `agents.0.capabilities[name=off].disabled`.
- **`validate` kind.** From `--as` (`actio spec status announce request cancellation response confirmation
  diarium`) or from the file name: `spec.json`, `status.json`, `actio.json`, `diarium.jsonl` (line by
  line), `nuntium.json` and `*.n.json` (announce), `*.can.json`, `*.res.json`, `*.con.json`, and any other
  `*.json` is a `request`. Another name without `--as` fails with `no validator for "<name>": use --as
  ...`. The error wording of a file that does not conform differs between the three: assert only the
  exit code (1) for it.
- **Usage errors** (no arguments, `unknown subcommand "<x>"`, a missing argument, `... is not valid
  JSON`, `--timeout must be > 0 seconds`) print the message and then `usage: actio [--json] ls | ...` on
  stderr and exit 1. Assert `usage:` (and the message's first words), not the whole text.
- **Differences to remember.** `diarium` and `validate` exit 1 on invalid UTF-8 in py and go but not in ts;
  stderr on a successful `call` may carry diagnostic lines (py and ts print `<src>: <event>` lines):
  never assert stderr on success.

## Scenario format

A scenario is one YAML file, `scenarios/<name>.yaml`. Comments are part of the format: each step
carries a comment saying what it checks and why. The file name without `.yaml` must equal `name`. The
driver rejects unknown keys, unknown steps, unknown step fields and missing required fields before it
starts anything, naming the file and the step number.

```yaml
name: call-echo                  # equals the file name
about: One sentence.             # shown nowhere else; required
kind: pair                       # pair | files | receiver
requires: [mutagen]              # optional: executables that must be on PATH, else the cell is SKIP
env: {ACTIO_SYNC: "delay:20"}    # optional: environment of every agent and CLI of the scenario
agents:                          # optional: echo agents (see below)
  rx: {}
steps:                           # required: a list; each item has exactly one key, the step name
  - cli: {...}
```

### Kinds and cells

The matrix has two names per cell, `requestor` and `receiver`, each `py`, `ts` or `go`.

| `kind` | Cells | Meaning of the two names |
| --- | --- | --- |
| `pair` | requestors x receivers (9) | `$requestor` supplies the CLI, `$receiver` supplies the echo agent. |
| `files` | requestors x receivers (9) | Same as `pair`; by convention the receiver's agents *produce* files and the requestor's CLI *reads* them. |
| `receiver` | one per implementation (3) | The driver is the requestor (it writes the envelopes itself); `$receiver` is the implementation under test. `$requestor` is not available. The cell is shown as `driver→<impl>`. |

**Example of a `files` scenario.** The receiver's agent produces files; the requestor's CLI reads them.
Nothing here needs a second agent; `files` is a `pair` that is about what is written, not about the call.

```yaml
name: validate-published-files        # equals the file name
about: Each CLI validates the spec, status, announce and diarium that each echo agent wrote.
kind: files
agents:
  rx: {commanders: [cli]}
steps:
  # `idle` is written before the announce file: wait for the announce before reading it.
  - json: {file: nuntium/rx.n.json, valid: announce}
  # Make the agent write a diarium line (an exchange), so the diarium is not empty.
  - cli: {args: [call, cli, rx, echo, '{"text":"x"}', --timeout, 10], stdout: ["finalStatus: confirmed"]}
  - diarium: {agent: rx, match: {event: inreq, event_data.final_status: confirmed}}
  # The requestor's CLI validates what the receiver's implementation wrote.
  - cli: {args: [validate, "{root}/rx/spec.json"], stdout: ["OK spec"]}
  - cli: {args: [validate, "{root}/rx/status.json"], stdout: ["OK status"]}
  - cli: {args: [validate, "{root}/nuntium/rx.n.json"], stdout: ["OK announce"]}
  - cli: {args: [validate, "{root}/rx/diarium.jsonl"], stdout: ["OK diarium ("]}
  # A deliberately broken file is rejected: exit 1 (assert nothing about the message).
  - writeFile: {path: junk/spec.json, text: "{ not json "}
  - cli: {args: [validate, "{root}/junk/spec.json"], exit: 1}
  - remove: {path: junk/spec.json}
  - validateTree: {}
```

### Agents

```yaml
agents:
  rx:                              # the key is the agent id and its folder name: <root>/rx
    impl: $receiver                # $receiver (default) | $requestor | py | ts | go
    commanders: [cli]              # ACTIO_COMMANDERS: sources whose commands it accepts (default none)
    namespaces: [red]              # ACTIO_NAMESPACES (default none: the null namespace)
    env: {ACTIO_CONFIRM_TIMEOUT: "60"}   # more environment, over the defaults
    autostart: true                # default true
```

An autostarted agent is started before the first step, in declaration order, and the driver waits until
its `status.json` says `idle` (at most 20 s, then the cell fails at "setup"). The announce
file (`nuntium/<id>.n.json`) appears about 0.1 s after `idle`: a scenario that reads it before anything else
waits for it with a `json` step. With `autostart: false`
the agent exists but is started later by a `start` step. Agent names are letters, digits and `_`.
There is one echo process per agent at a time.

### Placeholders, variables, bounds

- **Placeholders** are `{name}` inside the string values of **steps** (not in `agents`, not in
  adapters). They are expanded just before the step runs, so a step can use what an earlier step
  defined. An unknown name fails the step and lists the defined ones. A value that is exactly one
  placeholder becomes the variable itself (an object stays an object, a number stays a number);
  inside a longer string, objects are written as JSON.
- **Built-in variables:** `{root}` (absolute path of the cell's actio root), `{now}` (the current time as
  `2026-11-21T10:00:00Z`), `{ts}` (the current Unix time in seconds).
- **Variables defined by steps:** `request` and `exchange` define `{<rid>}` (the ULID) and `{<rid>.req}`
  (the request as sent); `exchange` also `{<rid>.res}` (the response file as read); `save` and `diarium`
  (with `as`) and `cli` (with `capture`) define the names they are given.
- **Paths** in steps (`file`, `dir`, `path`) are relative to `{root}`: `rx/inbox`, `nuntium/rx.n.json`.
  An absolute path (for example `{root}/rx/spec.json` in `cli` args) is used as is.
- **Bounds.** A step that waits has `within:` in seconds (a positive number). Each step's default is
  in "Bounds of each step" below. The driver polls every 25 ms until the condition holds; at the bound the step
  fails with `timed out after Ns waiting for <what>: <the last mismatch>`. A step that ignores its own
  bound is cut 5 s after it. Every failure carries the step number and name (`step 4 diarium: ...`),
  and for a failed cell the last 500 characters of each agent's output.
- **YAML quoting.** Write steps in the block form (one field per line) or in the flow form
  `{a: 1, b: 2}`. A string that contains `{`, `:` or starts with a special character must be quoted:
  `"{r1}.res.json"`, `'{"text":"hi"}'`. In a flow map an unquoted `{r1}` would be parsed as a map.
  Numbers given as CLI arguments may be plain (`--timeout, 10`); the driver turns every argument
  into a string.

### Bounds of each step

`within` is in seconds. A step without a wait ignores it; the driver still cuts any step 5 s after its
own bound (35 s when it has none).

| Step | Default `within` | What it bounds |
| --- | --- | --- |
| `start` | 20 | the new process reaching `idle` |
| `waitExit` | 15 | the process exiting |
| `cli` | 30 | the whole CLI call (at the bound its process group is killed) |
| `exchange` | 10 | the response file appearing (the checks after it are immediate) |
| `files`, `json`, `save`, `diarium` | 10 | the condition becoming true |
| `sleep` | `seconds`, at most 5 | (it is itself the wait) |
| `signal`, `request`, `cancel`, `confirm`, `writeFile`, `remove`, `validateTree`, `mark`, `elapsed` | none | they do not wait |

A condition is checked every 25 ms and **passes on the first check that satisfies it**. So a wait can
never prove that something does *not* happen, or that a count stays what it is: `diarium` with
`count: 0`, `files` with `lacks` and `equals: []` all pass at once if the state is already right.
Put a `sleep` (with its reason) before such a check when absence, or a final count, is what the
scenario is about.

### Matching: `expect` maps and JSON paths

Several steps check a JSON value against a map `{path: wanted}`. All entries must hold.

- **Path:** keys joined by dots (`response.result.code`); a number indexes an array (`items.0.name`);
  `list[name=sleep].running` selects, in the array `list`, the first element whose `name` is `sleep`;
  `.` is the whole document. A path that does not exist is "missing".
- **Wanted value:** compared for deep equality (object key order does not matter; `null` equals only
  `null`, not "missing"). Or an operator object, whose keys all start with `$`:

| Operator | Holds when |
| --- | --- |
| `$not: x` | the value is not equal to `x` |
| `$contains: s` | a string contains `s`, or an array has the element `s` |
| `$matches: re` | a string matches the regular expression |
| `$gt`, `$gte`, `$lt`, `$lte: x` | the value compares so (numbers, or ISO datetimes as strings) |
| `$exists: true/false` | the path exists / is missing |
| `$in: [a, b]` | the value equals one of the listed values |

### The steps

Defaults of `within` are in seconds. Each example is a complete step.

**`start`**: start an echo agent declared in `agents` (needed for `autostart: false`, and to start it
again after it exited). Fields: `agent` (required), `env` (more environment for this start), `ready`
(default true: wait until `status.json` says `idle`), `within` (default 20). The wait fails at once if the
process exits before it is idle. Before spawning, the driver deletes the agent's `status.json`, so an
`idle` left behind by a process that was killed is never mistaken for the new process's own. `idle`
means the first status is written; the announce file follows about 0.1 s later.

```yaml
- start: {agent: red, env: {ACTIO_NAMESPACES: red}}
```

**`signal`**: send a signal to the agent's process. Fields: `agent` (required), `signal` (default
`SIGTERM`; a signal name that Node knows, such as `SIGINT` or `SIGKILL`; an unknown name is rejected
when the scenario is loaded). It does not wait for the exit; follow it with `waitExit`.

```yaml
- signal: {agent: echo, signal: SIGTERM}
```

**`waitExit`**: wait until the agent's process exited. Fields: `agent` (required), `code` (default 0;
a number or `any`), `within` (default 15). Fails when the exit code differs (a process killed by a
signal has no code and is reported by the signal's name). Together with `start` this restarts a process.

```yaml
- waitExit: {agent: echo, code: 0, within: 10}
```

**`cli`**: run one CLI call of an implementation and check what it printed. Fields: `args` (required, the
list after the program name: `[--json, call, cli, rx, echo, '{"text":"hi"}', --timeout, 10]`), `impl`
(default `$requestor`; or `$receiver`, `py`, `ts`, `go`), `env`, `exit` (default 0; a number, or
`nonzero`), `stdout` and `stderr` (lists of substrings that must appear), `json` (an `expect` map
applied to stdout parsed as one JSON document), `capture` (a map `{variable: regex}`: the regex's first
group, applied to stdout, becomes the variable), `within` (default 30; at the bound the process group is
killed). The first argument after any `--json` is the subcommand; the source id of `call` and `cmd` is the
first positional (`cli` below), and its folder `<root>/cli/` holds that caller's diarium.

```yaml
- cli:
    args: [cmd, cli, rx, ping]
    stdout: ["rid: "]
    capture: {pingRid: 'rid: (\S+)'}
```

Assert only what all three CLIs print. Known differences: with `--json`, `call` prints in go only
`finalStatus` and `response`; ts and py print more, so rely on those two only; `diarium` and
`validate` exit 1 on invalid UTF-8 in go and py but not in ts. `call` exits 0 whenever a response
arrived (an error response too) and 1 otherwise.

**`request`**: write a request or command envelope into an agent's inbox, by hand, as a requestor
would. Fields: `rid` (required: a variable name; the driver creates a ULID and defines `{<rid>}` and
`{<rid>.req}`), `to` (the destination agent id, required when `name` is given), `name` (the capability
or command; without it, the request already defined under `rid` is written, which is how a request is
written after its cancellation), `src` (default `driver`), `params` (default `{}` for a request, `null` for a command),
`type` (`req` default, or `cmd`), `timeout` (seconds, default 0), `tsOffset` (seconds added to the
request's `ts`, default 0; `-100` makes it old), `write` (default true; `false` only defines it),
`omit` (list of dotted paths removed from the envelope to make it invalid, e.g. `[request.nonce]`),
`encrypted` (a text: the whole `request` member becomes its base64, which the schema accepts and an
agent without keys must ignore). Unless `omit` is used, the driver validates the envelope against
`request.schema.json` before writing it (a failure there is a driver bug).

```yaml
- request: {rid: r1, to: echo, name: sleep, params: {seconds: 5}, timeout: 1}
- request: {rid: c1, to: echo, name: stop, params: {force: true}, type: cmd}
```

**`cancel`**: write `<rid>.can.json` for a request defined under `rid` (a variable name). Field: `rid`.
To cancel before the request is written, define it with `write: false`, `cancel`, then `request: {rid: r1}`.

```yaml
- cancel: {rid: r1}
```

**`confirm`**: write `<rid>.con.json`. Fields: `rid` (required), `ifPresent` (default true: write it
only when `<rid>.json` is still in the inbox, as the protocol advises, because the receiver deletes
every file of the exchange when it archives).

```yaml
- confirm: {rid: r1}
```

**`exchange`**: a whole normal exchange. It is `request` (same fields) plus: wait for `<rid>.res.json`
(`within`, default 10), validate it against `response.schema.json` (and `response.result` against
`error.schema.json` when `response.error` is true), check that its `rid`, `src`, `dst`, `type` and
`actio_version` equal the request's, check `expect` (an `expect` map on the response file), define
`{<rid>.res}`, then `confirm` unless `confirm: false`. `exchange` always writes the request first: with
a `rid` that already names a written request it writes that request again. To wait for the response of a
request written earlier, use `json` on `<inbox>/{<rid>}.res.json` with `valid: response` instead.

```yaml
- exchange:
    rid: r1
    to: echo
    name: echo
    params: {text: bb}
    expect: {response.error: false, response.result: {text: bb}}
```

**`writeFile`**: write a file under the root (atomically; creates folders). Fields: `path` (required),
exactly one of `text` (verbatim) or `json` (serialised), `valid` (a schema kind that `json` must satisfy
before it is written: `spec`, `status`, `announce`, ...), `mode` (octal string such as `"0755"`, applied
after the write; use it for a fake executable, for example a `mutagen` script handed to an agent with
`ACTIO_MUTAGEN_BIN`). Use it for malformed files and for the files of a requestor that is not an agent.

```yaml
- writeFile: {path: junk/spec.json, text: "{ not json "}
```

**`remove`**: delete a file under the root; no error when absent. Field: `path`.

```yaml
- remove: {path: "echo/inbox/{r1}.json"}
```

**`files`**: check the names in a folder (names starting with `.` are ignored). Fields: `dir`
(required), `equals` (the exact list of names; `[]` means empty), `has` and `lacks` (lists of names),
`within` (default 10). It waits until all hold, so `equals: []` waits for an archive to finish. To
assert that something does **not** change, `sleep` first. A folder that does not exist fails `has` and
`equals` (so a typo in `dir` cannot pass as "empty"); only a step with `lacks` alone accepts a missing
folder.

```yaml
- files: {dir: echo/inbox, equals: ["{r1}.json"]}
```

**`json`**: wait until a JSON file exists and satisfies an `expect` map. Fields: `file` (required),
`expect`, `valid` (a schema kind the whole file must satisfy), `within` (default 10). With neither
`expect` nor `valid` it waits for the file to exist and parse. To compare the whole file with a saved
value use the path `.`.

```yaml
- json: {file: "echo/status.json", expect: {"capability_status[name=sleep].running": 1}, within: 4}
```

**`save`**: read a value from a JSON file into a variable. Fields: `file`, `as` (both required), `path`
(default `.`, the whole document), `within` (default 10).

```yaml
- save: {file: nuntium/echo.n.json, path: datetime, as: annBefore}
# later: expect: {datetime: {$gt: "{annBefore}"}}
```

**`diarium`**: check the lines of an agent's `diarium.jsonl`. Fields: `agent` (required), then either
`match` (an `expect` map applied to each line, for example `{event: inreq, event_data.final_status:
confirmed}`) with `count` (a number: exactly that many lines match; `any`: no check; absent: at least
one), or `order` (a list of `match` maps; each must match a line after the line that matched the
previous one). `as` stores the number of matching lines in a variable. `within` default 10. The step
passes on the first poll that satisfies it: `count: 3` passes as soon as there are 3 matching lines (a
4th may come later) and `count: 0` passes at once if nothing matches yet. Put a `sleep` with its reason
before the step when absence or a final count matters. A diarium
line is `{id, datetime, event, event_data}`; `event_data` of `inreq` and `outreq` is `{final_status, req,
can, res, con}` (`final_status` of `inreq`: `confirmed`, `completed`, `cancelled`, `dropped`; of `outreq`:
`confirmed`, `cancelled`, `abandoned`, `sent`; `dropped` and `sent` are commands, never requests); of `status` it is the state; of `log` a text.

```yaml
- diarium: {agent: echo, match: {event: inreq, event_data.final_status: confirmed}, count: 1}
- diarium:
    agent: echo
    order:
      - {event: inreq, event_data.req.rid: "{r1}"}
      - {event: status, event_data: inactive}
```

**`validateTree`**: validate every protocol file under the root against `../doc/schemas`: `spec.json`,
`status.json`, `diarium.jsonl` (each line) of every agent folder, `nuntium/*.json`, and every file of
every `inbox/`. Names starting with `.` and the `forum` folder are skipped. It fails if the tree has no
protocol file at all, so it cannot pass on an empty root. No fields. Remove deliberately malformed files
before using it.

```yaml
- validateTree: {}
```

**`mark`** and **`elapsed`**: measure a duration between two steps. `mark: {as: t}` stores the time;
`elapsed: {since: t, atLeast: 0.9, atMost: 1.5}` (seconds; either bound may be omitted) checks the time
since the mark, now.

```yaml
- mark: {as: cancelled}
- cancel: {rid: r1}
- json: {file: "echo/inbox/{r1}.res.json", within: 3}
- elapsed: {since: cancelled, atMost: 1.5}
```

**`sleep`**: wait a fixed time. Fields: `seconds` (a number above 0, at most 5) and `reason` (required; both checked when the scenario is loaded; say
which protocol timer or ordering it waits out). Use it only to let something that must **not** happen
have its chance, or to cross a one-second resolution of a timestamp.

```yaml
- sleep: {seconds: 1.5, reason: an inactive agent must leave the request alone}
```

### What a cell does

1. Create `<tmp>/actio-common-XXXX/{root,scratch,logs}` under `os.tmpdir()`; the root is `ACTIO_DIR`.
2. Start the autostarted agents; wait for `idle`.
3. Run the steps in order; the first failure ends the cell (`FAIL`, the step and the message).
4. Kill every child process group of the cell: SIGTERM, then SIGKILL after 5 s, then check that no
   process of any group is left; a survivor fails the cell (step `teardown`).
5. Scan everything every child printed (agents and CLI calls, the teardown included) for interpreter
   and runtime noise: `Exception ignored`, `was never awaited`, `Task exception was never retrieved`,
   `RuntimeWarning`, `ResourceWarning`, `Traceback (most recent call last)`, `panic:`,
   `UnhandledPromiseRejection`. A hit fails the cell (step `noise`). Delete the folder unless `--keep`.

Every child runs in its own process group, so grandchildren (`uv`'s python, a shell) are signalled and
checked with it. When the driver exits or is interrupted (SIGINT, SIGTERM) it also kills what is left of
its children and removes its temp folders (`actio-common-*` and `actio-common-run-*` under the temp
directory), unless `--keep`.

### Driver structure

| File | Responsibility |
| --- | --- |
| `run.mjs` | Arguments, the list of cells, toolchain checks, the build, the loop, the summary and the exit code. |
| `lib/scenario.mjs` | Loads and checks `scenarios/*.yaml`. |
| `lib/cell.mjs` | One cell: folders, agents, running the steps, teardown. |
| `lib/steps.mjs` | The step vocabulary: the table of steps with their fields. A new step is one entry here, one section above, and one example scenario. |
| `lib/adapters.mjs` | Adapter loading, placeholders, toolchain checks, build, git record. |
| `lib/proc.mjs` | Spawning in process groups, logs, killing, the survivor check. |
| `lib/schemas.mjs` | Ajv over `../doc/schemas`; the validation of a whole tree. |
| `lib/util.mjs` | Timing, ULIDs, atomic writes, JSON paths, `expect` matching, placeholders, polling. |
| `lib/report.mjs` | Output lines and the run record. |

## Rules

- Every wait has a bound. A wait that runs out fails its step, by name.
- A scenario asserts only what every implementation prints or writes. A real difference between
  implementations is reported as a failure, never hidden by weakening the scenario.
- Names of scenarios and files describe what they test.
