# actio-go

A Go implementation of the **Actio protocol v0.1 — core conformance profile** (`../doc/actio_protocol.md`,
schemas in `../doc/schemas`). It is a port in the exact sense: the TypeScript implementation in `../actio-ts`
is the reference, its decisions D-1…D-23 are kept by number, and where this code does something differently
the difference is in [Differences from `actio-ts`](#differences-from-actio-ts) and has a test.

Everything the protocol requires of an agent is here: the folder contract, the four envelope kinds, the
receiver's lanes, the requestor's wait, discovery and callability, the diarium, the heartbeat, the commands,
the sync providers, and the failure rules. The library has no network dependency: a "peer" is a folder, and a
running agent is a process that reads and writes files in one root.

```
actio-go/
  agent.go receiver.go requestor.go discovery.go watch.go   the runtime
  validate.go specbuilder.go status.go diarium.go sync.go    the contract and the publications
  config.go protocol.go types.go util.go io.go doc.go        configuration, vocabulary, primitives
  cmd/actio/            the CLI (the reference CLI's counterpart)
  examples/echo/        the echo agent: the conformance target
  internal/schema/      a byte-identical copy of ../doc/schemas, embedded (see D-20)
  e2e_a_test.go e2e_b_test.go   scenarios E1–E21, end to end
  interop_test.go       this implementation and actio-ts in one root (build tag `interop`)
  CONFORMANCE.md        every MUST row of the protocol, with its Go code and its test
```

## Install

The module path is `actio-go` (`go.mod:1`), and it needs **Go 1.26** or newer with the toolchain pinned:

```sh
go build ./...                      # the library, the CLI, the example
go build -o actio ./cmd/actio       # the CLI
go build -o echo ./examples/echo    # the echo agent
```

Direct dependencies, and nothing else is imported:

```
github.com/fsnotify/fsnotify            v1.10.1
github.com/santhosh-tekuri/jsonschema/v6 v6.0.3
```

Tests run with `GOTOOLCHAIN=local` (nothing may switch toolchains mid-build), `GOFLAGS` cleared and
`CGO_ENABLED=1` (the race detector needs it). The whole module is also green under the released **go1.26.10**:

```
$ GOTOOLCHAIN=go1.26.10 go test -race -count=1 ./...
ok  	actio-go	70.375s
ok  	actio-go/cmd/actio	5.165s
```

## Quick start: two agents in one root

`ACTIO_DIR` is the root every agent and every CLI call shares. Start two echo agents — the binary needs only
its id and the root — and drive them with the CLI, which is itself a requestor.

```sh
export ACTIO_DIR=/tmp/actio-demo
export ACTIO_SYNC=none
./echo &            # ACTIO_AGENT_ID=beta  (env, or --id if you run two copies)
ACTIO_AGENT_ID=alpha ./echo &
```

```
$ actio ls
alpha  idle  healthy  2026-11-07T19:11:45Z  /tmp/wp10-bb/alpha
    echo
    sleep
    fail
    off [disabled]
    private [accepts_from: nobody]
beta  idle  healthy  2026-11-07T19:11:45Z  /tmp/wp10-bb/beta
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
wrote /tmp/wp10-bb/nuntium/nuntium.json
$ echo $?
0

$ actio validate /tmp/wp10-bb/beta/spec.json
OK spec
$ echo $?
0

$ actio validate /tmp/wp10-bb/beta/diarium.jsonl
OK diarium (5 lines)
$ echo $?
0
```

The unknown-capability row exits **0**: the peer answered, and an answer — even an error answer — is an
outcome, not a CLI failure. Exit 1 from `call` means no response arrived at all. That is the reference
CLI's rule (`actio-ts/src/cli.ts:225`), not a Go invention.

## The API

`doc.go` carries the package overview and a two-agent example; `go doc actio-go` prints it. The surface is the
reference's surface — every export of `../actio-ts/src/index.ts` has a Go counterpart and a named test.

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
a.OnEvent(func(e actio.Event) { ... })     // log, ignored, status, watch, failure
err = a.Start(ctx)
<-a.Done()
```

Serving is a `CapabilityHandler`: `func(ctx context.Context, params json.RawMessage, call *actio.CallContext)
(any, error)`, where `call.Src` is the caller. The `ctx` is the exchange's: it is cancelled when a cancellation
arrives, when the requestor's timer expires, and when the agent stops. Returning an `*actio.Error` answers with
its code and message; any other error answers with its message and no code; a panicking handler is caught and
answered the same way, never a crash.

Calling is `Request`, which builds and sends the envelope itself:

```go
out, err := a.Request(ctx, "beta", "echo", map[string]any{"text": "hi"},
    actio.RequestOptions{Timeout: 30 * time.Second}) // Timeout 0 waits until ctx is done
```

`err` is non-nil only when the protocol exchange could not run (an uncallable peer, a bad capability name, the
agent not started): a `*actio.CallError`. A peer's error answer comes back inside `out` — `out.Response.Error`
— and is never a Go error. `out.FinalStatus` is `confirmed`, `cancelled` or `abandoned`. Cancelling `ctx` does
not return at once: the cancellation is written and the response waited for, up to `CancelWaitTimeout`, then
the exchange ends `cancelled` or `abandoned`.

### Attachments (D-25)

Attachments are files an exchange carries in `forum`, next to its envelopes. **Items go in, paths come out:**
the library writes what you hand it, and hands you absolute paths for what a peer wrote, because the forum's
location is private to the agent.

```go
// In: three kinds of item (D-25 I1). Exactly one of Path, Data, Generate is set; a Path item's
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
    // A1/A2: called with the response's attachments while they are still in forum, strictly before
    // the outreq line and the .con.json write. The ctx is Done at the deadline (A3) or at Stop
    // (A6); it is not the request's ctx. There is no cutoff: the library waits however long it takes.
    OnAttachments: actio.CopyAttachmentsTo("/tmp/my-copies"), // the ready helper, or your own callback
})
out.Attachments       // []string: the forum-relative names the response listed, in order, never nil
out.AttachmentsError  // "" unless the callback failed; a failure never stops the protocol (A4)
```

A handler reads the request's attachments through `CallContext`: `Attachments` are the forum-relative names
and `AttachmentPaths` the same names as absolute paths, in the same order. The library never copies them. The
window: those paths are guaranteed until the handler returns — **unless the request was cancelled**, after
which the requestor may give up and delete them (spec `B2`). A handler publishes with
`call.PublishAttachment(actio.DataAttachment("out/report.txt", b))`, which writes `forum/<rid>.res/<name>` and
returns that forum-relative name; it fails, and writes nothing, when the name breaks the containment rule, the
name was already published in this exchange (no silent overwrite), or the item's generator fails. It is safe
to call from goroutines the handler starts — the name is reserved for the exchange at the call, so two
concurrent publishes of one name cannot both write. Published
names go into the response's `attachments` list, so the requestor's callback sees them.

The layout is the protocol's recommended one and it is not negotiable at the wire level: `forum/<rid>.req/`
for the request's, `forum/<rid>.res/` for the response's, `/`-separated in the envelope on every OS. Each side
deletes only what it published, folder included. A request whose listed attachment is not a regular file inside
`forum` is refused at `A0` with code `109 attachment_unavailable` (a **required** check) and its handler never
runs. A hard link and a file swapped after the check are not covered. Commands carry no attachments: their list is always `[]`.

The rest: `Agmen()` and `Refresh()` for the discovery view, `Fail()` and `Stop()`, `Diarium()` and
`ReadDiarium()`, `HealthOf()`, `Scan()` and the eight callability rules, `CheckParams()`, `Call` and
`SendCommand` and `Broadcast` for the CLI-shaped exchanges, `Validate` for the file contract, and the
vocabulary in `protocol.go` (`Code*`, `Final*`, `Event*`, `Kind*`, `Type*`, the file and folder names, the
`Env*` names).

`Config` holds the reference's keys with Go types: `Root`, `Sync`, `HeartbeatInterval`, `ConfirmTimeout`,
`CancelWaitTimeout`, `AnnounceDelay`, `NuntiumDebounce`, `StopGrace`, `Clock func() time.Time`. The
environment names, their units (**seconds**) and their defaults are the reference's:

| env | key | default |
|---|---|---|
| `ACTIO_DIR` | `Root` | `$HOME/.actio` |
| `ACTIO_SYNC` | `Sync` | `none` (`none`, `delay[:ms]`, `fsync+delay[:ms]`, `mutagen:<session>`) |
| `ACTIO_HEARTBEAT` | `HeartbeatInterval` | 30 s |
| `ACTIO_CONFIRM_TIMEOUT` | `ConfirmTimeout` | 120 s |
| `ACTIO_CANCEL_WAIT` | `CancelWaitTimeout` | 60 s |
| `ACTIO_MUTAGEN_BIN` | (the mutagen binary) | `mutagen` |
| — | `AnnounceDelay` / `NuntiumDebounce` / `StopGrace` | 100 ms / 1 s / 30 s |

## Implementation choices

The protocol leaves real decisions open; the reference resolved them as D-1…D-23, and this port keeps those
numbers so the matrices line up (`CONFORMANCE.md`). The rows that are *choices of this implementation*, with
their tests:

- **D-20, no code generator.** `internal/schema/` is a committed byte-identical copy of `../doc/schemas`,
  embedded with `go:embed`; `protocol.go`'s structs are hand-written. Two tests hold the copy: an embed drift
  test that fails if the bytes differ, and a reflection drift test that every schema property has a field with
  that JSON name and vice versa, required properties have no `omitempty`, optional booleans and numbers are
  pointers, and every protocol enum equals its Go constant. Schemas stay authoritative at run time.
- **D-23, one watcher per agent.** One `fsnotify.Watcher`, one goroutine, however many folders are watched
  (`inbox`, `nuntium`, each destination inbox). An event only wakes whoever watches that folder
  (`subscribe(dir) → changed(), lost()`, capacity 1, `changed` sent without blocking); the watcher does no
  file I/O and cannot block a consumer; one mutex guards the folder table and those sends. `scanFolder` is a
  plain function the folder's owner calls after a wake-up. An overflow is a look again, never a loss.
- **D-18, the destination is watched before the request is written**, then the loop looks for its own
  `<rid>.res.json`; there are no per-destination watchers, and a self-call is not a special case.
- **D-9, one run is one object.** An `agentState` is built completely, published through one
  `atomic.Pointer`, and never rewritten; what outlives a run lives in a shared part. The lifecycle has one
  gate (a channel of capacity 1), so a wait for it is bounded by the caller's context; every wait in `Stop`
  and in a failed `Start`'s cleanup is bounded the same way. A heartbeat tick publishes under the publication
  mutex and writes nothing once the state is `inactive`, so it cannot overwrite C1.
- **D-15, an unreadable inbox file is reported with the parser's words**: `malformed JSON: …`, as the
  reference does, and the tests assert the prefix.
- **D-22, a lost inbox is fatal to the agent, not to the loop.** The receiver's loop survives an inbox loss
  until stop, so `performStop` always runs: handlers are cancelled, exchanges settle, and a code-300 answer
  still goes out. A request whose answer cannot be written stays unsettled with one `log` line naming its rid
  — `dropped` belongs to commands alone (protocol, *Final status*: "a request is never dropped").
- **D-25, attachments: items in, paths out.** One item type goes out (`Attachment{Path, Name, Data, Generate}`
  with `FileAttachment`, `DataAttachment`, `GeneratedAttachment`; exactly one source set, and a name is required
  except for a path, where it defaults to the basename). Items are processed in list order, each generator called
  exactly once, each item written atomically, and every request item **before** the request file — into
  `forum/<rid>.req/<name>`, which is what the envelope lists; a published response item goes to
  `forum/<rid>.res/<name>`. A refusal (a name that breaks containment or repeats inside one call, a path that
  names no file, a generator that fails, the caller's cancellation during that phase) is a local error before the
  envelope is written, and it removes every file the call wrote and its folder. Inbound, the handler gets the
  names **and** their absolute paths, and the requestor gets a callback that runs strictly before the `outreq`
  line and the confirmation, because writing the confirmation releases the response attachments to the receiver's
  archive. There is no cutoff on that callback (the user's decision), so it also gets a deadline signal —
  `response.ts + ConfirmTimeout − 15 s`, measured with the agent's clock, fired at once if that instant passed and
  fired again by `Stop`; a callback error is one `log` event plus a field in the outcome, never a broken exchange.
  `attachments.go` owns those rules, as `actio-ts` does in `src/attachments.ts`; `requestor.go` and `receiver.go`
  hold the call sites. `109 attachment_unavailable` is a required `A0` check, and cleanup deletes the folder the
  exchange created (`B5`/give-up for `.req/`, `A4` for `.res/`), never anything else.
- **Few mutexes, each in a named place.** The publication mutex, the `OnEvent` dispatch mutex,
  the outbound-exchange count mutex (`requestor.go`), the watcher's folder-table mutex (`watch.go`), and the
  published-attachment list of one exchange (`receiver.go`) — one mutex per exchange, created in the handler
  goroutine's own closure, guarding that list and nothing else, never held across a write, user code or file I/O.
  Three more are leaves guarding their own start/stop state: the heartbeat's (`status.go`) and the mutagen
  provider's two (`sync.go`). No agent-lifecycle mutex: the lifecycle is a channel, and `onEvent` queues callbacks
  instead of holding a mutex across them. `internals.md` lists them all with the lock order.

The decisions named above are the ones where this port chose something. **The other decision numbers — D-2, D-3,
D-4, D-5, D-6, D-8, D-12, D-13, D-14, D-16, D-17, D-21 — are *as in `actio-ts`***: the port copies the reference's
behaviour and nothing in this module re-decides it.

## Differences from `actio-ts`

Each row is a place where this code and the reference behave differently on purpose, and each has a test or a
record. The protocol's own behaviour is not in this list.

| Difference | Why | Where it is pinned |
|---|---|---|
| **A stop command's bound: `StopGrace + 30 s`** (D-9). | The reference's command lane has **no** bound: `drainCommands` (`actio-ts/src/receiver.ts:269-284`) and the stop path after the grace (`actio-ts/src/agent.ts:259-292`) await a handler forever. A handler that never returns leaves a TS agent unable to stop; ours returns `ctx.Err()` and reports. Hardening, not a behaviour change for any conforming handler. | `TestAgentCommandStopBound`, `TestAgentStopBoundedWithStuckTick`, `TestAgentAbortStartBoundedByCtx` |
| **A stop or a start cancels a pending restart** (D-10). | Both implementations clamp the delay at 60 s. Here a stop or a start during the delay also cancels the restart, so the agent stays down when it was asked to stop. | `TestAgentClampedRestartDelay`, `TestAgentRestartFractionalDelayIsHonoured`, `TestAgentStopDuringRestartDelayLeavesDown` |
| **A broken peer response is reported once per `(path, content hash)`, not `(path, mtime)`** (D-11). | A byte-identical rewrite is not new news. The key only limits repeated reports; nothing is skipped that was not already reported. | `TestRequestIgnoredRewriteReportedAgain`: one report through many looks, a second when the bytes change, still two when the same bytes are re-sent under a new mtime |
| **Capability schemas are RE2.** No lookahead, no backreferences; Ajv's other strict checks (`strictTypes`, `strictRequired`) are not ported (D-19). | Go's `regexp` cannot express those constructs. An own schema using one is a registration error; a peer's schema that fails to compile skips the parameter checks and logs once — the same path Ajv's unknown-keyword failure takes. | `TestCompileCapability`, `TestBadSchemaFailsAtCompile`, `TestNilCapabilitySchemasSkipChecks` |
| **Six exports D-25 added on top of the reference's surface, in Go shapes:** `Attachment`, `FileAttachment`, `DataAttachment`, `GeneratedAttachment`, `AttachmentsCallback`, `CopyAttachmentsTo`, plus the `Outcome`/`CallContext`/`RequestOptions` fields. | The reference (which has D-25 too) spells one item as a **union** — `string \| {path,name?} \| {name, data: bytes \| () => bytes}` — because a bare path must keep working in TypeScript. Go has tagged unions nowhere, so it is one struct with exactly one source set, checked at the call, and three constructors that say which. The callback is the same rule in Go's idiom: `(ctx, rid, names, paths) error` instead of `(paths, info) => Promise<void>`, with the deadline signal carried by the `ctx`. The reference also exports its containment helpers (`isSafeAttachmentName`, `resolveAttachment`); ours are internal, because nothing outside the module may resolve a forum path. | `TestRequestAttachmentRefusalLeavesNothing`, `TestRecvPublishAttachmentRules`, and the `D25` rows in `CONFORMANCE.md` |
| **Five exports the reference does not have:** `Call`, `SendCommand`, `Broadcast`, `Validate`, `KindOf`. | Go gives `cmd/actio` no way to reach package internals, and the reference's CLI reaches its own helpers. `KindOf` is the protocol's name→kind table in one place: two copies of that inference once disagreed, and both were wrong. | the CLI tests, and `TestKindOfRoundTripsTheNamesTheLibraryWrites` |
| **`validate` without `--as` decides by the name, as the reference does; our library export decides name-then-bytes.** | The CLI's rule is the reference's, including its last line — `if (base.endsWith(".json")) return "request"` (`actio-ts/src/cli.ts:312`) — so a valid request file named `copy.json` is `OK request` (exit 0) in both, and a valid **response** file under that name is refused by both (the reference refuses it too, because it guesses `request`). `Validate(path, "")`, which TS has no counterpart for, still settles a nameless file by its bytes. | `TestValidateResolvesNameThenBytes`, the seven-row `validate` table in `cmd/actio/main_test.go` |
| **A zero timer in an override means "not set" in Go and "zero" in the reference.** | Go's `Config` cannot distinguish an explicit zero from an unset field; that is accepted because no key needs an explicit zero — nothing in `actio-ts` passes one either. The environment path agrees on both sides (`ACTIO_*` must be a positive number of seconds). | `TestConfigZeroOverrideMeansNotSet`, `TestConfigSetButEmptyTimerIsNotAnOverride` |
| **Local storage must deliver change notifications.** As in the reference: no polling fallback, no re-arm. This is tested on Linux; fsnotify's other backends differ (kqueue opens every file in a watched folder). | D-23 as written. | `TestWatchRealOverflowWakesEverySubscriber`, `TestWatchOverflowWakesEverySubscriber`, the loss tests |

## Testing

```sh
gofmt -l . && go vet ./... && GOOS=windows go vet ./...
go test -race -count=1 ./...
GOMAXPROCS=1 go test -race -count=1 ./...                       # the scheduler, one processor
go test -tags interop -race -count=1 -run TestInterop .
for p in 4 16 1; do GOMAXPROCS=$p go test -race -count=40 -run '^TestAgent' .; done   # before a release
```

The last line runs the lifecycle tests many times at three processor counts. A flake counts as a failure, and a
run of each test once cannot see that class: one test once started an agent and never stopped it, so the agent's
writes raced `t.TempDir()`'s cleanup — 38 of 40 runs failed on one machine and 0 of 100 on another.

The e2e scenarios are E1–E21, the same scenario list as the reference's e2e suites (`e2e_a_test.go`, `e2e_b_test.go`). The
`interop` build tag runs **two implementations in one root** — a TypeScript echo agent under `tsx` and this
one as a binary — and 25 rows: calls both ways, both CLIs listing both agents, each CLI validating every kind
of file the other writes (`spec`, `status`, the announce, the broadcast, the diarium, a command envelope), and
each rejecting garbage. It is behind a tag because it needs `actio-ts` checked out beside this module.

The reference's independent black-box suite (`../actio-ts/test/blackbox/blackbox.mjs`) drives this module's
echo binary when its `startAgent` spawn line runs the built `examples/echo` instead of the TypeScript echo:
envelopes written by hand, every produced file validated by that suite's own Ajv. 19/19, in 64 of 64 runs.

Two rules hold every test honest. **A test whose control passes does not count:** for each rule a test is
meant to hold, someone must break the rule in a scratch copy and name the test that fails. **No test may
depend on the scheduler:** every loop in a test has a named bound, and a wait must observe the condition the
assertion checks, not an earlier side effect of the same operation.

## Known limits

- Linux is the tested platform. fsnotify's other backends are not exercised here.
- The protocol's optional check 104 is not implemented, as in the reference (D-7); 105–108 are.
- `GOMAXPROCS=1` and `-race` are part of the standing gate, so a scheduler-sensitive bug is a build failure
  rather than a mystery.
