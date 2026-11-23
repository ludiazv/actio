# actio-go

A Go implementation of the **Actio protocol v0.1, core conformance profile** (`../doc/actio_protocol.md`, schemas in
`../doc/schemas`). Agents exchange requests, responses, cancellations, confirmations and commands as JSON files in one
shared folder; the library has no network code, so a peer is a folder and a running agent is a process that reads and
writes files in one root. Every protocol file is validated against the protocol schemas before it is used or written.

It is a port of the TypeScript implementation in `../actio-ts` and keeps its API shape. Where the two behave
differently, the difference is listed in [Differences from `actio-ts`](#differences-from-actio-ts). How the code works
and why it is built this way is in [`internals.md`](internals.md).

It does not implement the protocol's security features (signatures, encryption, postures other than `trusted`), the
optional acceptance check 104, or queueing at `max_parallel` (see [Known limits](#known-limits)).

## Install

The module is `actio-go` and needs **Go 1.26** or newer.

```sh
go build ./...                      # the library, the CLI, the example
go build -o actio ./cmd/actio       # the CLI
go build -o echo ./examples/echo    # the echo agent
```

Dependencies: `github.com/fsnotify/fsnotify` and `github.com/santhosh-tekuri/jsonschema/v6`.

## Quick start: two agents in one root

`ACTIO_DIR` is the root every agent and every CLI call shares. The echo agent takes its id from `ACTIO_AGENT_ID`
(default `echo`) and the agents allowed to command it from `ACTIO_COMMANDERS` (comma list). Start two and drive them
with the CLI, which is itself a requestor.

```sh
export ACTIO_DIR=/tmp/actio-demo
export ACTIO_SYNC=none
ACTIO_AGENT_ID=alpha ACTIO_COMMANDERS=alpha ./echo &
ACTIO_AGENT_ID=beta  ACTIO_COMMANDERS=alpha ./echo &
```

```
$ actio ls
alpha  idle  healthy  2026-11-07T19:11:45Z  /tmp/actio-demo/alpha
    echo
    sleep
    fail
    off [disabled]
    private [accepts_from: nobody]
beta  idle  healthy  2026-11-07T19:11:45Z  /tmp/actio-demo/beta
    echo
    sleep
    fail
    off [disabled]
    private [accepts_from: nobody]
$ echo $?
0

$ actio call alpha beta echo '{"text":"hi"}'
finalStatus: confirmed
result: {"text":"hi"}
$ echo $?
0

$ actio call alpha beta ghost '{}'          # unknown capability
finalStatus: confirmed
error: 101 "unknown_capability: ghost"
$ echo $?
0

$ actio cmd alpha beta noop '{}'            # a command: delivered, never answered
rid: 01M6VPSQ1FR3MBEEZRXJTNWXGB
$ echo $?
0

$ actio broadcast "hello from actio-go"
wrote /tmp/actio-demo/nuntium/nuntium.json
$ echo $?
0

$ actio validate /tmp/actio-demo/beta/spec.json
OK spec
$ echo $?
0

$ actio validate /tmp/actio-demo/beta/diarium.jsonl
OK diarium (5 lines)
$ echo $?
0
```

The unknown-capability call exits **0**: the peer answered, and an answer, even an error answer, is an outcome and not
a CLI failure. Exit 1 from `call` means no response arrived at all. The CLI's other options: `--json` (before the
subcommand), `diarium <agent> -n N`, `call ... --timeout s` (default 60), `validate <file> --as <kind>`.

## The API

`go doc actio-go` prints the package overview and a two-agent example. The surface follows `actio-ts`.

Constructing and starting:

```go
cfg, err := actio.LoadConfig(actio.Config{Root: "/tmp/actio-demo"}) // defaults < ACTIO_* < overrides
a, err := actio.New(actio.Options{
    ID: "alpha", Description: "echoes text",
    AcceptsCommandsFrom: []string{"ops"}, // empty: nobody may command us
    Config: cfg,
})
err = a.Capability(actio.Capability{
    Name:        "echo",
    Description: "echoes the text it gets",
    Parameters:  json.RawMessage(`{"type":"object","properties":{"text":{"type":"string"}},"required":["text"]}`),
    Actio:       actio.CapabilityActio{Result: json.RawMessage(`{"type":"object"}`)}, // AcceptsFrom empty: every agent may call it
}, echoHandler)
err = a.OnCommand("noop", noopHandler)
a.OnEvent(func(e actio.Event) { ... })     // status, announce, enable, inreq, outreq, log, ignored
err = a.Start(ctx)
<-a.Done()
```

Serving is a `CapabilityHandler`: `func(ctx context.Context, params json.RawMessage, call *actio.CallContext)
(any, error)`, where `call.Src` is the caller. The `ctx` is the exchange's: it is cancelled when a cancellation arrives,
when the requestor's timer expires, and when the agent stops. Returning an `*actio.Error` answers with its code and
message; any other error answers with its message and no code; a panicking handler is caught and answered the same way,
never a crash.

Calling is `Request`, which builds and sends the envelope itself:

```go
out, err := a.Request(ctx, "beta", "echo", map[string]any{"text": "hi"},
    actio.RequestOptions{Timeout: 30 * time.Second}) // Timeout 0 waits until ctx is done
```

`err` is non-nil only when the protocol exchange could not run (an uncallable peer, a bad capability name, the agent not
started): a `*actio.CallError`, or a `*actio.ResultError` when the peer's result breaks its declared result schema after
the exchange was confirmed. A peer's error answer comes back inside `out` (`out.Response.Error`) and is never a Go
error. `out.FinalStatus` is `confirmed`, `cancelled` or `abandoned`. Cancelling `ctx` does not return at once: the
cancellation is written and the response waited for, up to `CancelWaitTimeout`, then the exchange ends `cancelled` or
`abandoned`. `Timeout` is written into the envelope in whole seconds, rounded up.

### Attachments

Attachments are files an exchange carries in `forum`, next to its envelopes. **Items go in, paths come out:** the
library writes what you hand it, and hands you absolute paths for what a peer wrote, because the forum's location is
private to the agent.

```go
// In: three kinds of item. Exactly one of Path, Data, Generate is set; a Path item's
// name defaults to its basename.
out, err := a.Request(ctx, "beta", "summarise", params, actio.RequestOptions{
    Timeout:     30 * time.Second,
    Attachments: []actio.Attachment{
        actio.FileAttachment("/tmp/notes.md"),
        actio.DataAttachment("table.csv", csv),
        actio.GeneratedAttachment("chart.png", func(ctx context.Context) ([]byte, error) {
            return renderChart(ctx) // called exactly once; only ctx bounds it
        }),
    },
    // Called with the response's attachments while they are still in forum, strictly before
    // the confirmation is written. The ctx is Done at the deadline or at Stop; it is not the
    // request's ctx. There is no cutoff: the library waits however long the callback takes.
    OnAttachments: actio.CopyAttachmentsTo("/tmp/my-copies"), // the ready helper, or your own callback
})
out.Attachments       // []string: the forum-relative names the response listed, in order, never nil
out.AttachmentsError  // "" unless the callback failed; a failure never stops the protocol
```

A handler reads the request's attachments through `CallContext`: `Attachments` are the forum-relative names and
`AttachmentPaths` the same names as absolute paths, in the same order. The library never copies them. Those paths are
guaranteed until the handler returns, **unless the request was cancelled**, after which the requestor may give up and
delete them. A handler publishes with `call.PublishAttachment(actio.DataAttachment("out/report.txt", b))`, which writes
`forum/<rid>.res/<name>` and returns that forum-relative name. It fails, and writes nothing, when the name breaks the
containment rule, the name was already published in this exchange (no silent overwrite), or the item's generator fails.
It is safe to call from goroutines the handler starts. Published names go into the response's `attachments` list, so the
requestor's callback sees them.

Layout: `forum/<rid>.req/` for the request's items and `forum/<rid>.res/` for the response's, `/`-separated in the
envelope on every OS. Each side deletes only what it published, folder included. A name must stay inside `forum`: no
empty, `.` or `..` segment, no backslash. A request whose listed attachment is not a regular file inside `forum`, or
whose path resolves outside it through a symlink, is refused with code `109 attachment_unavailable` and its handler never
runs. A response attachment that fails the same check is left out of `out.Attachments` and the callback and logged once.
A hard link, or a file swapped after the check, is not covered. Commands carry no attachments.

### Reporting activity

The library publishes `busy` and `idle` from the exchanges it carries. Only you know about the work it does not see — a
worker pool, a queue you poll, a job started outside any request — and you hand that over with two calls. They are safe
from any goroutine, and the library stays the only writer of `status.json`.

```go
// from your own loop, wherever the numbers come from
_ = a.Report(actio.WithBusy(running > 0),
    actio.WithMsg(fmt.Sprintf("%d/%d workers, queue %d", running, pool, queued)),
    actio.WithLoad(40))
_ = a.ReportWork("process", processRunning, processQueued)
```

- **`Report(opts ...ReportOption)`** — the state and the optional `Status` fields. Each option has three states: omit it
  to leave the previous value, `With*` sets it, `Clear*` removes it and the key leaves `status.json` (`WithBusy` has no
  clear: it is `false` until you report `true`). The constructors are `WithBusy`, `WithMsg`/`ClearMsg`,
  `WithLoad`/`ClearLoad`, `WithContention`/`ClearContention` and `WithTasks`/`ClearTasks`; the last option for a field
  wins.
- **`ReportWork(name, running, queue)`** — per registered capability: `running` adds to the handlers already in flight
  for it in `capability_status`, `queue` is published as reported.
- **What makes the agent `busy`** is an OR over four things: an inbound exchange running its handler, an outbound one
  in flight, `busy: true` from you, or any capability reporting `running > 0`. So a reported `false` never makes an
  agent idle while an exchange is in flight.
- **When it is written.** A busy/idle flip is written at once and puts a `status` line in the diarium, as every state
  change does. Any other change coalesces into **one** `status.json` write per `ReportDebounce` (default 1 s), with no
  diarium line — a queue counter cannot flood the log — and the heartbeat carries the values whatever the window is.
- **A rejected call changes nothing**: validation comes first, and the error matches
  `errors.Is(err, actio.ErrInvalidReport)` and names the field. A capability you never registered, a negative count, a
  `load` outside `0…100` or not finite, a task item the status schema refuses, more than 100 tasks, and a `msg` longer
  than 1 000 runes are all rejected.
- **`Disabled()`** — the flag the `enable` command sets: disabled for this run, cleared by the next start.
- **`EnableEvent`** — `OnEvent` also sees that flag change, including the `true` a `restart` or a `Start` produces, and
  sees it after the spec write, so a listener reading `spec.json` sees the new `disabled`. The event fires even when
  that write failed, so it and `Disabled()` always agree. Nothing reads what the listener returns: the event is there to
  watch, not to steer, and it writes no diarium line.
- **Reports belong to the run.** `Stop` clears them at its first step, so a `restart` starts from fresh state. The
  `inactive` status never shows a report — not even one made while the agent is stopping — and such a late report is
  kept for the next start, as are reports made before `Start`, which decide whether the first published state is `idle`
  or `busy`.

The rest: `Agmen()` and `Refresh()` for the discovery view, `Fail()` and `Stop()`, `Diarium()` and `ReadDiarium()`,
`HealthOf()`, `Scan()` and the eight callability rules, `CheckParams()`, `Call` and `SendCommand` and `Broadcast` for
the CLI-shaped exchanges, `Validate` and `KindOf` for the file contract, and the vocabulary constants (`Code*`, `Final*`,
`Event*`, `Kind*`, `Type*`, the file and folder names, the `Env*` names).

## Configuration

`Config` holds `Root`, `Sync`, `HeartbeatInterval`, `ConfirmTimeout`, `CancelWaitTimeout`, `AnnounceDelay`,
`NuntiumDebounce`, `StopGrace`, `ReportDebounce` and `Clock func() time.Time`. Resolution is defaults, then the
environment, then the overrides you pass; a zero field in the overrides means "not set". The environment values are in
**seconds** and must be positive.

| env | key | default |
|---|---|---|
| `ACTIO_DIR` | `Root` | `$HOME/.actio` |
| `ACTIO_SYNC` | `Sync` | `none` (`none`, `delay[:ms]`, `fsync+delay[:ms]`, `mutagen:<session>`) |
| `ACTIO_HEARTBEAT` | `HeartbeatInterval` | 30 s |
| `ACTIO_CONFIRM_TIMEOUT` | `ConfirmTimeout` | 120 s |
| `ACTIO_CANCEL_WAIT` | `CancelWaitTimeout` | 60 s |
| `ACTIO_REPORT_DEBOUNCE` | `ReportDebounce` | 1 s |
| `ACTIO_MUTAGEN_BIN` | (the mutagen binary) | `mutagen` |
| none | `AnnounceDelay` / `NuntiumDebounce` / `StopGrace` | 100 ms / 1 s / 30 s |

A bad environment value or sync string is an error from `Start`, not from `New`.

## Differences from `actio-ts`

Places where this implementation and the reference behave differently, checked against the current `actio-ts` code.
The differences we know of are listed here. Why Go does what it does is in `internals.md`.

**Behaviour**

- **A `stop` command always finishes.** It is bounded by `StopGrace` + 30 s, and `Stop` by its context. In `actio-ts`
  the command lane and the stop path wait for a handler that never returns, so such a handler leaves the agent unable to
  stop.
- **Commands can overlap.** Each custom command handler runs on its own goroutine. `actio-ts` runs commands one at a
  time, in rid order.
- **A stop does not wait for confirmations.** `actio-ts` gives answered exchanges up to one second to receive their
  confirmation before archiving. Here they are archived at once, so such an exchange can end `completed` instead of
  `confirmed` in the diarium.
- **Invalid UTF-8 is accepted.** `actio-ts` ignores a protocol file that is not valid UTF-8; here the JSON decoder
  replaces the bad bytes with U+FFFD and the file is used.
- **`WithMsg("")` and an empty `WithTasks` remove the key.** `status.json`'s `msg` and `tasks` cannot carry `""` or `[]`
  here (both have `omitempty`), so those calls clear the field; `actio-ts` writes the empty string and the empty array.
- **Attachment paths may not leave `forum` through a symlink.** Both implementations apply the same name rule; only
  this implementation also resolves symlinks (see Attachments above), for a request (code 109) and for the callback.
- **A response attachment that fails the name rule or the symlink check is also left out of `Outcome.Attachments`.**
  `actio-ts` filters only what it hands to the callback and copies the response's list into `outcome.attachments`
  unchanged.
- **Handler `params` arrive as raw bytes.** Numbers a peer wrote, such as a 20-digit integer, keep their exact digits;
  in `actio-ts` they are JavaScript numbers.
- **Capability schemas use RE2 patterns.** No lookahead or backreferences, and Ajv's other strict checks (`strictTypes`,
  `strictRequired`) are not ported. An own schema using one is a registration error; a peer's schema that does not
  compile skips the parameter checks and logs once.
- **A broken peer response is reported once per `(path, content hash)`**, not per `(path, mtime)`.
- **One sync provider per agent**, not one per process. `actio-ts` installs the provider of the last agent started for
  every agent in the process.
- **A zero timer in a `Config` override means "not set".** In `actio-ts` an explicit zero is a zero. The environment
  path agrees: it must be a positive number of seconds.

**API shape**

- **Attachment items are one struct.** `actio.Attachment` with `FileAttachment`, `DataAttachment` and
  `GeneratedAttachment` replaces the reference's `string | {path, name?} | {name, data}` union. The callback is
  `(ctx, rid, names, paths) error` instead of `(paths, info) => Promise<void>`, with the deadline carried by the `ctx`.
- **Go-only exports:** `Call`, `SendCommand`, `Broadcast`, `Validate` and `KindOf`. `actio-ts` has no library
  counterpart for them (its CLI uses internal helpers). `Validate(path, "")` settles a nameless file by its bytes.
- **TS-only exports:** `clampRestartDelay`, `RESTART_DELAY_MAX_SECONDS` and `ATTACHMENTS_DEADLINE_MARGIN_MS`. Here those
  values are internal.
- **Report options are `With*`/`Clear*` constructors.** `actio-ts` takes one object per call and uses
  `undefined`/`null` for unset and clear; here `actio.Report(actio.WithBusy(true), actio.ClearMsg())` is the same call
  through the type system.
- **A report rejection is an `error` wrapping `ErrInvalidReport`.** `actio-ts` throws `TypeError` for a wrong type and
  `RangeError` for a bad value; here both are one sentinel, matched with `errors.Is`, and the message names the field.

**CLI**

- **`validate` without `--as` decides by the file name**, as `actio-ts` does, and a bare `<stem>.json` is a request. The
  Go name table also requires a ULID stem for `.can.json`, `.res.json` and `.con.json`, and an agent-id stem for
  `.n.json`; another stem falls back to `request`, where `actio-ts` accepts any stem. `--as` overrides either.
- **`call --json` prints `finalStatus` and `response` only.** `actio-ts` prints the whole outcome, including
  `attachments` and `attachmentsError`.

## Known limits

- Linux is the tested platform. Local storage must deliver change notifications: there is no polling fallback (as in
  `actio-ts`), and fsnotify's other backends are not exercised.
- No security features: no signatures, encryption or issuer signatures; `security_support` is empty and the posture is
  `trusted`. A peer with another posture is not callable, and error codes 200 to 299 are never produced.
- The optional acceptance check 104 is not made; 105 to 108 are (as in `actio-ts`).
- No queueing: a request over `max_parallel` is rejected with 107. `capability_status.queue` is what the agent reports
  with `ReportWork`, never a queue this library keeps.
- No housekeeping beyond the protocol: no stale-file sweep and no diarium rotation.

## Testing

See "Testing rules" in [`internals.md`](internals.md).
