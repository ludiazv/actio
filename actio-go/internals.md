# actio-go internals

actio-go is a Go implementation (module `actio-go`, package `actio`) of the Actio protocol v0.1, **core conformance
profile**: agents exchange requests, responses, cancellations, confirmations and commands as JSON files in one shared
folder, and every protocol file is validated against the protocol schemas before it is used or written. It has no
network code: a peer is a folder. It is a port of the TypeScript reference `actio-ts` and keeps its API shape and its
decision numbers (`D-<n>`). It does **not** implement the security features (signatures, encryption, issuer
signatures, postures other than `trusted`), the optional acceptance check 104, or queueing at `max_parallel`; see
Known gaps. Spec: `../doc/actio_protocol.md`; schemas: `../doc/schemas` (embedded copy in `internal/schema`). `README.md` is the
user documentation; this file is for maintainers and agents. The source code is the truth: when this file and the code
disagree, fix this file.

## Code map

| Path | Responsibility |
|---|---|
| `agent.go` | `Agent`: `New`, `Capability`, `OnCommand`, `OnEvent`, `Start`, `Stop`, `Done`, `Request`, `Command`, `Fail`, `Agmen`, `Refresh`, `Diarium`, `Log`. Lifecycle, lane C commands (`cmdStop`, `cmdEnable`, `cmdRestart`, `cmdPing`), status publication, event dispatch, discovery loop. Owns `agentState` (one run) and `agentShared` (survives restarts). |
| `report.go` | The agent's own activity (D-26): `Report` with its `ReportOption` constructors, `ReportWork`, `Disabled`, and `reportState` — the reported busy flag, the optional `status.json` fields, one running/queue pair per capability and the pending flag — with its validation, its task deep copy and its leaf mutex. |
| `receiver.go` | Lanes A and D (inbound): one loop goroutine owns all inbound exchange state; acceptance checks (`accept`), work goroutines, responses, archive, command lane. |
| `requestor.go` | Lane B (outbound): `request`, `command`, `beginOutbound`, `confirm`, `cancelAndWait`, `abandon`; also `Call` and `SendCommand` (agent-less "vehicle" used by the CLI). |
| `attachments.go` | Attachment rules in one place: the name rule (`attachmentNameOk`), item resolution (`attachmentNameOf`), item writer, handler paths, response-name filter (`attachmentsOutcome`), callback runner and deadline signal, `CopyAttachmentsTo`. The resolved-path half of containment is `fileIO.resolvedInside` in `io.go`. |
| `discovery.go` | `Scan` (read the root, pair `spec.json`/`status.json`, duplicates) and `callable` (callability rules 1 to 8). Pure functions, no agent needed. |
| `watch.go` | `watcher`: one fsnotify instance per agent, folder subscriptions, `scanFolder` marker diff. `marker_unix.go` / `marker_other.go`: `markerOf` per-file marker. |
| `status.go` | `buildStatus`, `publishSpec`, `publishStatus`, `publishAnnounce`, `Broadcast`, `HealthOf`, `heartbeat`. |
| `specbuilder.go` | `buildSpec`: options and registrations to `spec.json` (core profile security fields, optional fields only when given). |
| `diarium.go` | `diaria` (validated append of one line), the five event constructors, `ReadDiarium` (tolerant reader). |
| `io.go` | `fileIO`: the only writer: atomic write (temp file in the agent folder, then rename; a failed write removes the temp file), one-`Write` JSONL append, `copyFile`, `removePath`, sync-provider hooks; `resolvedInside` (symlink containment of an attachment path); `marshalJSON`. |
| `sync.go` | `syncProvider` (`none`, `delay[:ms]`, `fsync+delay[:ms]`, `mutagen:<session>`) and `newSyncProvider`. The stop flushes before it closes (C1/C2), and the CLI's writing paths (`Call`, `SendCommand`, `Broadcast`) flush and close the provider before they return; the read-only subcommands (`diarium`, `ls`, `validate`) write nothing and do not flush: the flush is bounded by `cliFlushBound`, ignores the caller's cancellation, and its error is returned (the outcome or rid already obtained goes with it), so a write does not wait for someone else's flush (D-21). |
| `validate.go` | Compiled protocol schemas (`compiledSchemas`), the `validate*` functions, `Validate`, `KindOf`, `envelopeKind`, `sameHeader`, capability schema compile (`compileCapability`, `checkParams`, `checkResult`, `CheckParams`). |
| `config.go` | `Config`, `LoadConfig` (defaults, then `ACTIO_*` env in seconds, then overrides), the clock. |
| `protocol.go` | Hand-written structs of every protocol file, constants (`Code*`, `Final*`, `Event*`, `Type*`, `Body*`, file and folder names). |
| `types.go` | Public non-protocol types: `Options`, handlers, `CallContext`, `Outcome`, `RequestOptions`, `Attachment`, events, errors, views. |
| `util.go` | `formatISO`/`parseISO`, `newULID`, `newNonce`, `fireSignal`. |
| `doc.go` | Package overview. |
| `cmd/actio` | CLI: `ls`, `diarium`, `call`, `cmd`, `broadcast`, `validate`. Uses only the public API (`Scan`, `HealthOf`, `Call`, `SendCommand`, `Broadcast`, `Validate`, `KindOf`). |
| `internal/schema` | `go:embed` of the eleven protocol schemas, byte-identical to `../doc/schemas`. |
| `examples/echo` | The conformance target agent (echo, sleep, fail, disabled and private capabilities). It installs the signal handler; the library never does. |
| `scripts/` | `stress.sh` (repeat the lifecycle, flake-prone and attachment test groups under `-race`) and `flake-repro.sh`; see Testing rules. |

Entry points by owner: agent lifecycle and exchanges from an agent in `agent.go`; agent-less exchanges (`Call`,
`SendCommand`) in `requestor.go`; `Scan` in `discovery.go`; `Broadcast`, `HealthOf` in `status.go`; `ReadDiarium` in
`diarium.go`; `Validate`, `KindOf`, `CheckParams` in `validate.go`; `LoadConfig` in `config.go`;
`CopyAttachmentsTo`, `FileAttachment`, `DataAttachment`, `GeneratedAttachment` in `attachments.go` and `types.go`.

## Runtime model

**State ownership**
- `Agent` holds `shared *agentShared` (registrations, the reported activity, the two agent mutexes, the lifecycle gate,
  `Done`) and an `atomic.Pointer[agentState]` for the current run. `agentState` is built completely by `Agent.startUp`,
  published by `a.run.Store`, and never rewritten. A goroutine that outlives its run reads a stale run, which is
  harmless. Always read the run once through `a.cur()`.
- The **receiver loop** goroutine owns every inbound exchange (`exchanges`, `archived`, `deferred`, `commands`, ...). No
  lock guards that state; other goroutines reach it only through channels (`completions`, `commandDone`,
  `timerFired`, `stopReq`, all buffered) or the copy-on-write `capView` (`atomic.Pointer`) of registrations.
- Each outbound exchange is owned by the goroutine of the `Request` call that runs it. The requestor's shared bits
  (outbound count, dedup sets, deadline signals, stopped flag) are under `requestor.mu`.
- Discovery state is one `atomic.Pointer[peerSet]` (callable views plus unfiltered specs, swapped together). The
  agent's own spec is `atomic.Pointer[Spec]`.
- What the agent reports about itself is `agentShared.reports`, a `reportState` (D-26): the reported busy flag, the
  optional `status.json` fields, one running/queue pair per capability that reported, and the pending flag, all under
  `reportState.mu`. It belongs to the agent, not to a run, so a report made before a start or after a stop is kept for
  the next one, and only a stop clears it.

**Goroutines per running agent** (all tracked; none outlives `Stop` except what a stuck user callback holds)
- receiver loop (`receiver.loop`); one goroutine per running capability handler and per running command handler
  (the standard commands run untracked and are never waited for).
- discovery loop (`Agent.discoveryLoop`): one debounced `rescan` per burst of nuntium wake-ups.
- heartbeat (`heartbeat.start`): ticks `Agent.tick`; the first tick comes one full interval after start.
- busy republisher and report coalescer (`Agent.busyLoop`, D-8, D-26): waits on `busyKick`, on `reportKick` and on the
  heartbeat's stop channel. A busy kick calls `syncBusy`; the first report kick of a window arms one
  `ReportDebounce` timer whose fire calls `publishReport`. The timer belongs to this goroutine and its callback only
  sends on a capacity-1 channel; the loop stops it when the heartbeat's stop channel closes. It is joined with the
  heartbeat (`hbDone` waits for both), so every stop path ends it with the heartbeat.
- watcher (`watcher.run`): the single fsnotify goroutine.
- per `Request`: the caller's goroutine, plus a callback goroutine while an attachments callback runs.

**Mutexes** (the complete list: nine declarations in non-test code, and a tenth needs a decision recorded here; the comment on each declaration says what it guards and which are leaves)

| Mutex | Guards | Notes |
|---|---|---|
| `agentShared.pubMu` | the publication of `status.json`, `spec.json`, the announce file and the state's diarium line; `current`, `published`, `announced`, `pubFailed` | The outermost lock. Held across file writes. Events are emitted after it is released. |
| `agentShared.reports.mu` | the reported activity (D-26): `busy`, `msg`, `load`, `contention`, `tasks`, the per-capability work map, the pending flag | Leaf. Taken alone by `Report` and `ReportWork`, and under `pubMu` by the status build and by `busy()`. Never held across a write, a send or a callback. A report therefore never waits on `pubMu`, which is held across disk I/O and the provider's hooks. |
| `requestor.mu` | outbound count, `stopped`, dedup sets, deadline-signal registry | Taken under `pubMu` by `Agent.busy`. Never held across I/O or a send that can block. |
| `agentShared.dispatchMu` | the `OnEvent` queue and listener list | Never nested with another lock; never held across a callback. |
| `watcher.mu` | the folder table and the wake/loss sends | Leaf. Sends are non-blocking (loss channel: once, capacity 1). |
| per-exchange `attsMu` (`receiver.startWork`) | names published by one handler | Leaf. One per exchange, created in the handler goroutine's closure, not reachable from the receiver loop. Held only to check and reserve a name before its write, to release it after a failed write, and to take the snapshot (`slices.Clone`) for the completion; never across the write or user code. |
| `heartbeat.mu`, `mutagenProvider.mu`, `mutagenRun.mu` | the heartbeat's start/stop flags; the provider's closed flag, timer and run slots; one run's process handle | Leaves. |

Order: `pubMu` then `requestor.mu` and then `reportState.mu` (and sync-provider leaves, because writes happen under
`pubMu`); `Report` and `ReportWork` take `reportState.mu` alone and never `pubMu`. There is no lifecycle mutex: the
lifecycle gate is `agentShared.life`, a channel of capacity 1.

**Event dispatch.** `Agent.onEvent` appends to a queue under `dispatchMu`; whichever goroutine finds nobody
delivering becomes the deliverer and drains the queue in order, one callback at a time, outside any lock. A callback
may call any API. Events: `StatusEvent`, `AnnounceEvent`, `EnableEvent`, `InreqEvent`, `OutreqEvent`, `LogEvent`,
`IgnoredEvent`. `EnableEvent` is live only: it has no diarium line. `Agent.Log` and `Agent.logf` write a diarium `log`
line and emit no event.

**Watcher.** One `fsnotify.Watcher` per agent (inbox, nuntium, and each destination inbox with an outstanding request).
`subscribe(dir)` returns a `folderWatch` with `changed()` (capacity 1, non-blocking send) and `lost()`. An event only
means "look at this folder again": the watcher does no file I/O and never interprets the op, except that a remove or
rename of a watched folder is a loss. An overflow wakes every subscriber. The consumer calls `scanFolder` (marker
`mtime-ns:size:inode`, dot files and non-regular files skipped) after a wake-up. There is no polling fallback and no
re-arm. The order everywhere is arm then look: `subscribe` first, then the owner's first `scanFolder`, so a file created
between the two is not missed.

**Clock seam.** `Config.Clock` (default `time.Now`) becomes `agentState.now`. Every protocol timestamp, `work_time`,
request expiry (108), health age and the attachments deadline signal read it. Timers and waits (`time.After`,
`AfterFunc`, the stop grace in `receiver.performStop`) use real time. Tests shrink timers through `Config`, not by
faking time.

## Lifecycle

**Start** (`Agent.Start` takes the gate bounded by ctx, then `startLocked`/`startUp`):
1. `LoadConfig` (a bad `ACTIO_*` value fails here, not in `New`); sync provider; `fileIO`; diarium; folders
   (`root`, `nuntium`, `forum`, agent folder, `inbox`).
2. Build and validate the spec (`rebuildSpec`); create the watcher; subscribe nuntium.
3. Build the receiver (register capabilities, wire the four standard commands, then custom commands) and the
   requestor; build the heartbeat.
4. `a.run.Store(st)`: from here the run is visible. Start the discovery loop, the receiver (subscribes the inbox, one
   initial `scanFolder`, then the loop), the heartbeat and the busy republisher (D-8), whose `busyKick` and
   `reportKick` channels (capacity 1 each, D-26) were made with the run.
5. Publish `spec.json`; a start that cleared a previous run's `disabled` flag emits `EnableEvent{true}` right after that
   write (D-26, D-10). Then `setState(idle)`: the status file, its `status` diarium line and its `StatusEvent` all carry
   the *published* state — `busy` when a running handler or a stored report says so — and the status carries the stored
   reports (D-8, D-26). Then the first `rescan`, and the announce after `AnnounceDelay`. Status always precedes the
   announce. The delay is bounded by ctx: a `Start` whose ctx ends inside it fails through `abortStart`, which
   republishes `inactive`.
Any failure runs `abortStart`: heartbeat and busy republisher stopped, `inactive` published if `idle` was, receiver and requestor stopped,
discovery stopped, watcher and provider closed, `running` cleared. Waits are bounded by ctx. `Start` returns an error
if the agent is already started. A restart still in its delay is cancelled by a start.

**Stop** (`Agent.Stop` and the `stop` command both run `stopInternal`, under the gate; a second stop waits for the first):
1. Stop the heartbeat and the busy republisher and wait for both (before C1, so neither a tick nor a late kick can
   overwrite `inactive`). The republisher's report timer ends with it, and the reports are cleared here (D-26, D-10): a
   report made from this point on is stored for the next start and never reaches C1's `inactive`.
2. `receiver.stop`: stop accepting, wait for running handlers up to `StopGrace` (skipped with `Force`), cancel
   handlers, answer every unanswered accepted request with code 300, archive every exchange.
3. `requestor.stop`: in-flight exchanges abandon (their `outreq` lines land); wait for them (`inflight`).
4. Stop discovery and wait for the agent's goroutines.
5. C1: `setState(inactive)`, announce after delay, sync flush. C2: close watcher and provider, drop the peer view,
   `running = false`, close `Done`.
Every wait is bounded by the caller's ctx and returns `ctx.Err()` when it runs out. A `stop` command uses a fresh
context bounded by `StopGrace + 30 s`. `Done` closes once per agent life.

**Restart** (`cmdRestart`): `stopInternal` without closing `Done` and with a fresh `restartAbort` channel; wait the delay
(clamped to 60 s) or `restartAbort`; re-take the gate, check the restart was not superseded, `startLocked`. Registrations
survive; the disabled flag from `enable` does not, and neither do the reports, because the restart's own stop is a stop
(D-26). A start that cleared a disabled flag says so with `EnableEvent{true}`. A stop or start during the delay cancels
the restart (a stop then closes `Done`); a failed restart start closes `Done`.

**Fail** (`Agent.Fail`): publish `error`, announce `agent X failed: ...`. The agent keeps running in `error` until
stopped; a second call does nothing. An own-inbox or own-nuntium loss calls it (`failWatch`).

**Enable** (`cmdEnable`): sets `agentState.enabled`, rebuilds and republishes the spec under `pubMu`, announces. A real
change of the flag emits `EnableEvent` after `pubMu` is released — after the spec write, and even when that write
failed, so the event and `Disabled` agree; a repeated value emits nothing. The event is observational: the spec write and
the announce do not depend on a listener (D-26).
**Ping** (`cmdPing`): rebuilds the spec (fresh datetime, enabled flag kept), republishes spec and status, announces.

**Published state.** `current` is `inactive`, `idle` or `error`; `busy` is derived at publication time
(`publishedStateLocked`): `idle` plus a running inbound handler, an outbound exchange in B2, a reported `busy`, or any
capability's reported `running > 0` (D-8, D-26). `status.json` is rewritten by `setState`, the heartbeat `tick`, `ping`,
`syncBusy` (D-8) and `publishReport` (D-26, the debounced report publish). The diarium `status` line is written on a
change of the lifecycle state — carrying the state the file says, which can be `busy` — and on a change of
`busy`/`idle` (D-8), not by `tick`, `ping` or `publishReport`.

## Exchanges

**Inbound: receiver loop (`receiver.go`).** `processName` handles one inbox file: only `*.json`; read; find the kind from
the body key (`envelopeKind`); a string body is base64 and is ignored; schema-validate; dispatch by kind. A file that
fails any step is ignored once per (path, marker): `IgnoredEvent` plus a `log` diarium line, never an answer.

Request, step by step:
- `dispatchRequest`: a command goes to lane D. A rid already archived or tracked is dropped. The exchange is tracked
  *before* A0 so a concurrent cancellation matches it; `drainDeferred` then replays envelopes that arrived before their
  request (cancellation first).
- `acceptAndRun`: skips work if a response is already present (leftover of a previous run); a pending `<rid>.can.json` is
  read and answered with a cancellation response, no work. Otherwise `accept` (A0) runs the checks in order and the
  first failure is the answer: 100 agent disabled, 101 unknown capability, 102 capability disabled, 103 requestor not in
  `accepts_from`, 105 parameters schema, 106 no shared namespace (against the requestor's **discovered** spec; skipped
  when unknown), 107 `max_parallel` reached, 108 expired (`ts + timeout < now`), 109 a listed attachment is not a
  regular file inside `forum`: the name rule, then `resolvedInside` (symlinks), then the regular-file check. `respondError`
  writes it.
- `startWork` (A1): handler on its own goroutine, context derived from the receiver's stop context, panic recovered and
  answered as an error. The handler's `PublishAttachment` writes `forum/<rid>.res/<name>` while it runs. The result comes
  back over `completions`.
- `onCompletion` (A2/A3): the loop writes the single response. A cancellation seen at any point turns it into a
  cancellation response (`cancellation=true`, `result=null`, no attachments) even if the handler succeeded. A handler error
  answers with its `*Error` code and message, or message only.
- `writeResponse`: builds, self-validates, writes atomically into the **own** inbox as `<rid>.res.json`, then arms the
  confirmation timer (`ConfirmTimeout`) or archives at once if the confirmation already arrived. A response is written
  once per exchange.
- Cancellation, response and confirmation envelopes are matched by rid (`applyCancellation`/`applyResponse`/
  `applyConfirmation`); a header or cancellation-name mismatch is ignored (`sameHeader`, `nameMatches`).
- `archive` (A4), in this order: the `inreq` diarium line with the raw envelopes as exchanged and the final status
  (`cancelled` if a cancellation was seen, else `confirmed` if a confirmation arrived, else `completed`); delete the four
  envelope files; delete the published response attachments and `forum/<rid>.res/`; drop the exchange; emit `InreqEvent`.
  An exchange whose answer could not be written gets no diarium line, only a `log` line, and its files are still removed.
  Once per rid per run.
- Startup: files present at start are processed like new arrivals; a bare `.res.json` from a previous run is re-tracked and
  its confirmation wait restarts (`retrackFromResponse`).

Commands (lane D, `dispatchCommand`): D0 `acceptCommand` (src in `accepts_commands_from`, name known; a disabled agent still
accepts); refusal archives as `dropped` (D4). The four standard commands are archived `completed` **before** their hook runs
(D3) and run fire-and-forget on a goroutine; custom commands run on a goroutine and are archived `completed` when they
return. Commands are never answered and never cancelled; a handler error is only logged.

**Outbound: requestor (`requestor.go`).** `request`:
1. Refuse if the requestor is stopped. `callablePeer`: rescan and apply the callability rules; an uncallable peer or
   unusable capability is a `*CallError` and nothing is written. (Agent-less `Call` has no spec and skips the rules.)
2. Subscribe to the destination inbox (**before** the write).
3. B1 `beginOutbound`: write request attachments to `forum/<rid>.req/` (`writeRequestAttachments`: list order, each generator
   once, each item atomic; a refusal removes everything written), then build the envelope (`timeout` in whole seconds
   rounded up, `attachments` never nil, `signature` null), self-validate, write `<rid>.json` atomically into the
   destination inbox.
4. Count the exchange (`out++`, `inflight`), arm the timeout timer when `Timeout > 0`.
5. B2 loop: `capture` first (read own `<rid>.res.json`, validate, `sameHeader`, validate body), then select on watcher
   wake-up, watcher loss, timeout, `ctx.Done`, `stopCh`. A wake-up only means "look again".
6. Timeout or ctx end: B4 `cancelAndWait` writes `<rid>.can.json` (deletes nothing) and keeps waiting for the response up
   to `CancelWaitTimeout`, then `abandon`. Stop abandons at once. Loss of the destination inbox abandons (agent stays up).
7. B3 `confirm`, in this order: attachments callback (if set, not for cancelled, only with a non-empty list; its own
   goroutine, no lock held); the D-13 guard (request file still present, else no confirmation); the `outreq` diarium line
   with the raw envelopes; `OutreqEvent`; write `<rid>.con.json`; B5 delete request attachments and `forum/<rid>.req/`.
   Then the result-schema check; a violation returns `*ResultError` after the exchange is already confirmed.
8. `abandon`: `outreq` line `abandoned`, event, delete request attachments.
`Outcome.FinalStatus` is `confirmed`, `cancelled` (a cancellation was written and a response arrived) or `abandoned`. A
peer's error answer is in `Outcome.Response.Error`, not a Go error. `command` writes the envelope (no attachments, no
timeout), then the `outreq` line `sent`.

**Attachment callback contract** (`runCallback`, `callbackCtx`, `deadlineSignal`): the callback's context ends at
`response.ts + ConfirmTimeout - 15 s` (agent clock; at once if already past) and at stop; after a stop signal the callback
gets `StopGrace` more, then the exchange abandons and the late return is ignored. A callback error is one `LogEvent` plus
`Outcome.AttachmentsError`; it never changes the exchange. A response attachment name that breaks the name rule,
resolves outside `forum`, or is a broken link is left out of the outcome and the callback and logged once.

## Key decisions

Numbers are the project's decision ids and match `actio-ts`; deviations from it are stated per entry.

- **D-2, match by rid and body key.** The kind of a file is its body key and the exchange is its `rid`; file names are
  never trusted. Only `*.json` files in an inbox are considered. `processName`, `envelopeKind`, `dispatch*`. Commands are
  never cancelled: a `.can.json` that carries a command's rid is parked as deferred and never applied, so no response
  or cancellation answer exists for a command.
- **D-3, duplicate agent ids.** The first folder in lexical order keeps the id; the rest are reported in
  `ScanResult.Duplicates` and logged. `Scan`, `Agent.rescan`.
- **D-4, pending envelopes at startup.** Files already in the inbox are processed as if they had just arrived: requests
  go through A0 (108 included), commands through D0, a bare response is re-tracked and its confirmation timer restarts. A
  request whose response already exists does not run again.
- **D-5, duplicate rids.** A rid is archived once per run (an in-memory set); a repeat is dropped. A command runs once per
  rid per run. Not persisted across runs. Deviation: the reference runs commands one at a time in rid order; here each
  custom command handler runs on its own goroutine, so a slow handler does not delay the commands behind it and two
  commands can overlap.
- **D-6, requestor timeout.** `Timeout > 0`: at expiry write the cancellation, wait up to `CancelWaitTimeout`, then
  abandon. `Timeout 0` waits until ctx is done. Cancelling ctx does not return at once; it takes the same cancellation
  path, because the protocol ends an exchange with a response or a timeout.
- **D-7, optional acceptance checks.** 105, 106, 107 and 108 are made; **104 is not**. 106 compares namespaces against
  the requestor's spec as discovered by the last scan, before callability filtering (an unknown requestor skips it). 107
  rejects: the library never queues work. `capability_status.queue` is what the capability reported with `ReportWork`
  (D-26), `0` when it never reported. The self spec and the peer spec used by 106 are two
  atomics and can be one scan apart; accepted, the next scan corrects it.
- **D-8, busy.** Published `busy` = `idle` and (a running inbound handler, an outbound exchange in B2, a reported
  `busy`, or any capability's reported `running > 0`) — the last two are D-26's, and the four conditions are ORed. It is
  published when work starts and ends: the four protocol edges (handler start and end in `receiver.startWork`, outbound
  start and end in `requestor.request`) call `agentState.kickBusy`, a non-blocking send on the capacity-1 `busyKick`,
  never under `requestor.mu`; a valid `Report` or `ReportWork` sends it too (D-26). The run's `busyLoop` goroutine wakes
  and calls `syncBusy`: under `pubMu` it returns unless `current` is `idle` (no transition out of `inactive` or `error`),
  writes `status.json` if the computed state differs from `published`, appends the `status` line and emits `StatusEvent`
  (after `pubMu`, as `setState` does) if the state differs from `announced`. `published` is what is in the file and every
  status write sets it; `announced` is what the diarium and the listeners last saw, so a `tick` that writes `busy` first
  does not lose the line. `setState` records, appends and emits the state the file carries, so a lifecycle state whose
  publication is `busy` — a handler already running, or a stored report (D-26) — writes one `busy` line and one `busy`
  event, not `idle`. Kicks coalesce: a
  fast busy, idle, busy blip may leave no diarium line or event, while `status.json` is always right. A failed write is
  logged; the next kick retries the line and the event, a heartbeat tick retries only the file. The goroutine is the reason the edges never take `pubMu`, which would put
  file I/O in the receiver loop and invert the lock order. Inbound counts only running handlers, not the confirmation
  wait. A busy publication never writes the announce file: announces belong to the active/inactive transitions,
  `enable`, `ping` and `Fail`. `capability_status.running` is the per-capability running-handler count at write time,
  plus what the capability reported (D-26).
- **D-9, one run is one object; ordered, bounded stop.** The run state is immutable once published; durable state lives
  in `agentShared`. One lifecycle gate (channel, capacity 1) serializes start and stops so every wait for it is bounded
  by ctx. Stop order is heartbeat and busy republisher, receiver, requestor, discovery, then C1 and C2. Deviation: the reference's command
  lane and stop-after-grace await a stuck handler forever; here a `stop` command is bounded by `StopGrace + 30 s` and
  `Stop` by its ctx. A failed `Start` aborts once and leaves nothing armed. A second deviation: the reference gives
  answered exchanges up to one second at stop to receive their confirmation before archiving; here the receiver archives
  at once with what it has seen, so a confirmation that lands in that second leaves the `inreq` line `completed` where
  the reference writes `confirmed`. Status goes before the announce at start as well as at stop, so a `Start` that ends
  inside the announce delay still leaves `inactive` on disk.
- **D-10, restart and enable.** `restart` = stop, wait the delay, start fresh in the same object, `Done` unchanged.
  The delay is clamped to 60 s, as in the reference. A stop or a start cancels a pending restart, as in the
  reference: `startLocked` closes `restartAbort`, so an operator `Start` inside the delay
  leaves one live run and `Done` open, and a stop closes `Done` because nobody is left to restart. `enable` sets
  `disabled` on the built spec held by the run; a restart clears it, `ping` keeps it.
- **D-11, header match.** A cancellation, response or confirmation whose header differs from the tracked request (all
  fields except `datetime`) is ignored and logged; the requestor applies the same check to the response it captures.
  Deviation: the requestor reports a broken peer response once per (path, content hash), not (path, mtime). The receiver
  dedups ignored files per (path, marker).
- **D-13, confirm only if the request still exists.** Before writing the confirmation the requestor checks that the
  request file is still in the destination inbox; if the receiver already archived it, no confirmation is written but the
  `outreq` line is. `requestor.confirm`.
- **D-14, no encryption.** A request, cancellation, response or confirmation whose body is a base64 string is ignored and
  logged by the receiver and never answered. On the requestor side a captured response whose body is a base64 string
  is received: the exchange is confirmed and the outcome has no response, no attachments and no callback (as in the
  reference).
- **D-15, malformed files.** Ignored, never answered, reported once as `ignored <path>: <reason>`. Reason: the JSON
  parser's words (`malformed JSON: ...`) when the bytes do not parse, else the first line of the schema failure. An
  ignored request file also drops the envelopes already deferred for its rid, so a confirmation for a request that was
  never accepted cannot wait for ever. Bytes are not checked for UTF-8: the JSON decoder replaces an invalid byte with
  U+FFFD and the file is accepted (the reference refuses it as not valid UTF-8).
- **D-17, debounced rescan.** Any wake-up on `nuntium` schedules one full `Scan` after `NuntiumDebounce`; a burst is one
  scan. The scan result replaces the whole peer view atomically.
- **D-18, subscribe before write.** A request subscribes to the destination inbox before writing its request file, then
  looks for its own `<rid>.res.json`. Deviation from the reference's per-destination watcher: there is one fsnotify
  instance per agent and subscriptions are lightweight, so concurrent requests share it and a self-call is not special.
- **D-19, capability schemas are data.** Compiled at runtime on a compiler separate from the protocol one; external `$ref`
  is refused; an unknown keyword is an error. Own capabilities compile at `Capability` (a failure is a registration
  error). A peer's schema that fails to compile skips the checks and logs once per (peer, capability). Deviations:
  patterns are RE2 (no lookahead or backreferences) and Ajv's other strict checks are not ported. A non-error,
  non-cancellation result that breaks the peer's `result` schema ends as `*ResultError` after the exchange is confirmed
  (the reference's D-12). Numbers keep their bytes: the handler gets `params` as the raw bytes the peer wrote, free
  content decodes to `json.Number`, and a count above 2^53 in a peer's status still validates.
- **D-20, no code generator.** `internal/schema` is a committed byte-identical copy of `../doc/schemas`, embedded;
  `protocol.go` structs are hand-written and pinned to the schemas by a reflection test (field per property, required
  properties without `omitempty`, optional booleans and numbers as pointers, enums equal to constants). Schemas stay
  authoritative at run time.
- **D-22, watch loss.** Loss of the own inbox or `nuntium` is fatal to the agent, not to the loop: `LogEvent`, a `log`
  diarium line, then `Fail`. The receiver loop keeps running so `Stop` still settles work and answers 300. Loss of a
  destination inbox only abandons the requestor's exchange there. A request whose answer cannot be written stays
  unsettled with one `log` line; the protocol has no `dropped` for a request.
- **D-23, one watcher per agent.** One fsnotify instance and goroutine serve every folder; events are wake-ups, the
  consumer rescans with `scanFolder` and a per-file marker. An overflow is a "look again" for everyone, never a failure.
  A remove or rename of a watched folder is a loss. Local storage must deliver change notifications; no polling. The
  order is arm then look, as in the reference: a subscription is armed before the owner's first scan, so a create in
  between is seen.
- **D-25, attachments: items in, paths out.** One `Attachment` struct (exactly one of `Path`, `Data`, `Generate`; name
  required except for a path) and constructors replace the reference's union type. Request items live in
  `forum/<rid>.req/`, response items in `forum/<rid>.res/`; each side deletes only what it published, folder included.
  Items are written in list order before the envelope that lists them; a refusal is a local error that removes what the
  call wrote. A handler gets names and absolute paths, and publishes with `CallContext.PublishAttachment` (name reserved
  before the write, so concurrent publishes of one name cannot both write; no overwrite). The requestor gets a callback that
  runs before the `outreq` line and the confirmation, because the confirmation lets the receiver delete the response
  attachments. 109 is a required A0 check. Containment helpers are unexported.
  Containment has two halves, applied at both entry points (the A0 check on a request's list, the filter on a response's
  list). The name rule (`attachmentNameOk`): `/`-separated, no empty, `.` or `..` segment, no backslash, no NUL; names
  are built with `path` and touch disk only through `filepath.FromSlash`. Then `resolvedInside`: the symlinks of `forum`
  and of the joined path are resolved, and the result must lie under the resolved `forum` by a path relation
  (`filepath.Rel`), never a string prefix, so a sibling folder named like `forum` plus a suffix does not pass. A link
  inside `forum` to a file inside `forum` passes, `forum` itself may be a link, a path that does not exist passes (the
  regular-file check answers it), and a broken link fails. A request fails with 109; a response name is left out and
  logged once, and the exchange still confirms. A hard link or a file swapped after the check is not covered.
  `PublishAttachment` reserves the name under the per-exchange lock before it writes and releases it if the write
  fails, so two concurrent publishes of a name cannot both write; the completion takes a `slices.Clone` of the list
  because a late failed publish compacts the shared backing array. `Outcome.Attachments` is never nil, and a command's
  `attachments` is `[]`, never null. Deadline signals have capacity 1 and every send is non-blocking (`fireSignal`):
  a signal registered after `stop` or after the deadline fires at once. A blocking send would hang `callbackCtx` while it
  holds `requestor.mu` whenever the signal is already full (a `ConfirmTimeout` below the margin).
- **D-26, agent activity reports.** What the agent knows about work the protocol cannot see, published by the library.
  *API:* `Report(opts ...ReportOption) error`, `ReportWork(name string, running, queue int) error` and
  `Disabled() bool`. The options come from the package's constructors only (`reportPatch` is unexported), one `With*`
  and one `Clear*` per field, and `WithBusy` has no clear. Each option has three states: omitted leaves the stored value,
  a `With*` sets it, a `Clear*` removes the key from `status.json`; within one call the last option for a field wins, and
  `Report()` with no option is a valid call that still counts as a change. The values are inputs to the status the
  library builds and nothing here writes a file, so the library stays the only writer of `status.json` (D-8).
  *Validation* comes before any application, holding no lock, so a rejected call changes nothing: every rejection is an
  `error` wrapping `ErrInvalidReport`, matched with `errors.Is`, whose message names the field. Rejected: a `nil` option;
  a `msg` that is not valid UTF-8 or longer than `maxReportMsg` = 1 000 runes; a `load` that is not finite or outside
  0–100 (Go's floats have NaN and ±Inf, so finiteness is checked, not just the bounds); more than `maxReportTasks` = 100
  tasks; a task that fails the marshal (a NaN `progress`), the status schema's own item rule (`validateStatusTask`, the
  compiled pointer `status.schema.json#/properties/tasks/items`, never a hand-written copy), or has a `name` or `title`
  that is not valid UTF-8 — refused here because the JSON writer would replace the bad bytes silently; a task's
  capability, or `ReportWork`'s name, that is not registered; a `running` or `queue` below 0. Registered means present in
  `agentShared.caps`, the map fixed before `Start`, so registering a capability concurrently with a report is not
  supported.
  *Go's form of a clear:* `msg` and `tasks` have `omitempty`, so the struct cannot carry `""` or `[]`: `WithMsg("")` and
  a `WithTasks` whose slice is nil or empty are stored as a clear and the key is absent (the reference writes `""` and
  `[]`). The stored tasks are a deep copy — a new slice and a new `Progress` pointer per item — so a caller mutating its
  slice changes nothing published.
  *Lock.* The reports live in `agentShared.reports`, a `reportState` with its own leaf `mu` (see "Runtime model"), so
  they outlive a run. `Report` and `ReportWork` take that lock alone and never `pubMu`: `pubMu` is held across disk
  writes and the provider's hooks, and a report must not wait on either. The status build and `busy()` take it under
  `pubMu`; the order is `pubMu`, then `reportState.mu`, and it is never held across a write, a send or a callback.
  *Busy* (D-8): a reported `busy` and any capability's reported `running > 0` are two more ORed conditions, so a reported
  `busy=false` never forces `idle` while an exchange is in flight. In `inactive` and `error` a report only stores: it
  causes no transition.
  *`capability_status`:* for each entry, `running` is the library's running handlers plus what the capability reported,
  and `queue` is what it reported, `0` when it never reported (D-7).
  *Publishing:* a valid call sets the pending flag under the report lock, then, holding nothing, sends `busyKick` and
  `reportKick` (capacity 1 each, non-blocking) on the current run. A change that flips `busy`/`idle` is a state change:
  `syncBusy` publishes it at once, with its diarium `status` line and its `StatusEvent` (D-8). Every other change waits:
  the first `reportKick` of a window arms one `ReportDebounce` timer in `busyLoop`, and on its fire `publishReport`
  writes `status.json` with the latest values and **no** diarium line, so a queue counter cannot flood the diarium. There
  is no equality check, so a repeated call still counts as a change. The status build spends the pending flag whenever
  the status carries the reports, so a heartbeat `tick`, a `ping` or a flip always carries the latest values and a timer
  that fires afterwards publishes nothing; `publishReport` runs the same tail as `syncBusy`, so a timer picked before a
  pending kick still writes the flip's line and event. It writes in `error` too (the state stays `error`, only the
  fields change) and does nothing in `inactive`. A failed write is logged `report: <reason>`; the values stay stored and
  the next publish carries them. The timer is `busyLoop`'s: it stops when that loop ends, so nothing is armed after
  `Stop` (D-9).
  *`inactive` never carries a report.* The status of a stop has the library's own counters only and no reported field —
  for every report, including one made during the grace wait — and it does not spend that report: the next start's first
  status carries it.
  *Lifecycle:* reports made before `Start` are kept and used by the first status, whose state, diarium line and
  `StatusEvent` are then `busy`; `Stop` clears them right after the heartbeat and `busyLoop` end, so a restart begins
  from fresh state (D-10) and a report made from that point on belongs to the next start; a failed start keeps them,
  because a failed start is not a stop.
  *Enabled state:* `Disabled` reads `agentState.enabled` under `pubMu` — the flag the `enable` command writes, nil (not
  disabled) before the first start, and the stopped run's value after `Stop` (D-10). A real change of the flag emits
  `EnableEvent` after `pubMu` is released — after the spec write, and even when that write failed, so the event and
  `Disabled` agree — and a repeated value emits nothing. A start that cleared a `disabled` flag emits
  `EnableEvent{true}` right after its spec write succeeds, whether it came from the restart command or from a caller's
  `Stop` then `Start`. The event is observational: `enable` keeps its duties (the spec, the announce) whatever a
  listener does, and the event has no diarium line.
  *Config:* `Config.ReportDebounce` (default 1 s) and `ACTIO_REPORT_DEBOUNCE` in seconds, like the protocol timers; a
  zero field means "not set", so an explicit zero in an override is not expressible.
  *Deviations from the reference:* a rejection is a Go error wrapping one sentinel rather than a `TypeError` or
  `RangeError`; `""` and an empty `tasks` clear the key instead of being written; the calls are safe from any goroutine
  (they take the leaf mutex), where the reference is single-threaded.

### Protocol interpretations

Places where the protocol text leaves room and this code chose a reading.

- **Team metadata is never written.** The protocol makes the team's `actio.json` read-only for agents. Its place is the
  root of the tree (the protocol's `.actio` folder is the scan root). Nothing in the module writes it, and `Scan` skips
  every non-directory entry, so the file is never taken for an agent. `Validate` and `KindOf` know it as kind `actio`.
- **Configuration.** The protocol says the root should be configurable. Resolution is defaults, then the six `ACTIO_*`
  names, then the caller's overrides; the default root is `<home>/.actio`. The library and the CLI share one loader.
- **Each envelope file is written once.** From its first appearance to its removal at the archive, an envelope is created
  by one atomic rename, never written in place, and removed once. The response is written once per exchange (a second
  `writeResponse` returns), and the diarium keeps the bytes the peer saw.
- **A receiver never cancels on its own.** A cancellation response is written only where a `.can.json` exists (before
  work at A0, or after cancelled work at A3). The stop path answers an unanswered accepted request with the 300 error.
- **`signature` is an explicit `null`** in the core profile. It is a required field, so its struct field has no
  `omitempty`; the reflection test pins that.
- **One sync provider per agent run.** The reference installs one per process, and the last agent started wins. Here the
  provider belongs to the run's `agentState`, so two agents in one process each get their own.

## Coding rules

- Every wait is bounded: a ctx, a named timer, or a stop channel. Never wait on a goroutine, `WaitGroup` or gate without
  `waitBounded`/`acquire` and a ctx. Timer callbacks only send on a buffered channel.
- Never hold a lock across a user callback, a handler, event delivery, or a write that can block on a peer. Emit events
  after releasing `pubMu`.
- Respect the lock order (`pubMu` before `requestor.mu`); leaf mutexes never take another lock. Do not add a lock on the
  receiver's inbound state: it belongs to the loop goroutine; add a channel instead. A new lock declaration goes in the
  mutex table with what it guards, and a leaf says so in its comment.
- Every send on a wake-up or deadline signal is `fireSignal`-shaped (capacity 1, non-blocking) and never made under a
  lock that the receiver of the signal can need.
- A run is immutable once stored in `a.run`. Put new per-run state in `agentState` before the store, durable state in
  `agentShared`; read `a.cur()` once per function.
- All writes, copies and removals in the tree go through `fileIO` (`io.go`): atomic rename from a temp file in the agent's
  own folder, one `Write` per JSONL line, sync hooks in the protocol's order. Reads of peers' files are plain reads.
- Validate what you write before writing it, and what you read before decoding it. Keep envelope bytes exactly as
  exchanged for the diarium; never re-marshal them.
- Write order follows the spec: attachments before the envelope that lists them; status before announce; `inreq` line before
  the envelope files are deleted; attachments callback before the `outreq` line and the confirmation; `outreq` line before
  the confirmation file; abandoned `outreq` lines before `inactive`.
- A watch event is a hint, never data: subscribe before you write, look first, wake with a non-blocking send (`fireSignal`
  shape), do no I/O in the watcher, add no polling fallback.
- Use `agentState.now` for every protocol timestamp and deadline and `formatISO` for every datetime written. Do not call
  `time.Now` in protocol logic.
- Match envelopes by rid and body key, compare headers with `sameHeader`, and treat a peer's content as data: invalid
  files are ignored and reported once, never answered; a peer's schema is compiled with the refusing loader.
- Every attachment name, ours or a peer's, passes `attachmentNameOk` where it enters; names are `/`-separated in
  envelopes and converted with `filepath.FromSlash` only for disk paths. Item names go through `attachmentNameOf`.
- A peer's error answer is an `Outcome`, never a Go error. `Request` returns an error only for local failures
  (`*CallError`, `*ResultError`, I/O).
- Protocol structs stay hand-written and in step with `internal/schema`; change a schema copy, the struct and the drift
  test together, and never edit `internal/schema` without `../doc/schemas`.
- No package-level mutable state (the one exception is the compiled protocol schema set, built once from embedded data).
  The library installs no signal handlers and creates no goroutine that `Stop` does not account for.

## Testing rules

Layout:

| Kind | Files | Purpose |
|---|---|---|
| Unit | `*_test.go` next to each source file (package `actio`) | One file per source file; internal seams allowed (`requestor.scanFn`/`callableFn`, `Config.Clock`). |
| Cross-cutting | `envelope_writes_test.go`, `mechanism_rules_test.go` | Rules that no one source file owns: each envelope name is created once and never written in place (the test's own fsnotify watcher on the inbox), numbers keep their bytes, a peer schema's external `$ref` is refused without a read, an answer that could not be written leaves the exchange unsettled. |
| Public-API | `attachments_api_test.go`, `report_api_test.go` (package `actio_test`) | The attachment flows and the report API (D-26) through exported identifiers only; if one needs an internal, the API is incomplete. |
| End to end | `e2e_a_test.go`, `e2e_b_test.go` | Multi-agent scenarios through the public API on real folders: files, diarium final statuses, events, answer codes. |
| Vectors | `vectors_test.go`, `../actio-common/vectors` (the shared copy) | Each valid/invalid vector per kind against its validator; valid ones round-trip through the structs. |
| Drift | `protocol_drift_test.go`, `scaffold_test.go` | Structs match schemas by reflection; the validator refuses a schema with an unknown `type` at compile (the control for a peer's bad schema). Embedded schemas compile through the vector and validate tests. |
| Pin | `pin_test.go` | The embedded schemas are byte-identical to `../doc/schemas`. |
| CLI | `cmd/actio/main_test.go` | Argument parsing, exit codes, output of each subcommand on a fixture root. |

Commands (environment: `GOTOOLCHAIN=local`, `CGO_ENABLED=1` for the race detector):

```sh
gofmt -l . && go vet ./... && GOOS=windows go vet ./...
bash scripts/code-rules.sh
go test -race -count=1 ./...
GOMAXPROCS=1 go test -race -count=1 ./...
for p in 4 16 1; do GOMAXPROCS=$p go test -race -count=40 -run '^TestAgent' .; done   # lifecycle flakes
scripts/stress.sh   # lifecycle (x40 at GOMAXPROCS 4, 16, 1), flake-prone (x25) and attachment (x20) groups at 4 and 1; tens of minutes
scripts/flake-repro.sh [N]   # the flake-prone group at GOMAXPROCS=1, x25, N times (default 3), one log per run in a temp dir
```

Conventions:
- Every test works in its own `t.TempDir()` root; nothing touches `$HOME` or a shared path. A file the protocol defines is
  seeded where the protocol puts it (the team's `actio.json` at the root, before the agents start), so a test cannot
  pass against a file in a place the protocol never defines.
- Shrink the protocol timers through `Config` (`testConfig`); never wait on a real default timer.
- Every wait is bounded and observes the condition the assertion checks (`waitFor` with a named bound); no bare sleeps as
  ordering. No test may depend on the scheduler.
- Every started agent is stopped (forced) in `t.Cleanup`, so no goroutine writes into a removed `TempDir`.
- Test folders come from `t.TempDir()` only, and `TestMain`'s temp-dir guard runs the package in a private
  temp dir (`TMPDIR`/`TMP`/`TEMP` point at it before the tests) and fails the package when a folder made by
  hand is left behind in it; no other process's folders are in view to misattribute.
- Run with `-race`, with `GOMAXPROCS=1`, and repeated at several processor counts for lifecycle tests. A flake is a failure.
  Tests that count filesystem events or run attachment work with a callback in the middle are in the `stress.sh` groups
  for that reason: a single pass cannot see a short count or a folder left behind. Add a flake-prone test to its group.
- Assert the observable protocol: files, diarium lines, events, answer codes, outcomes. Write fixtures by hand when the
  scenario is about what a peer wrote.
- A new rule needs a test that fails when the rule is broken; a test that passes without the rule proves nothing.
- Do not test implementation details the code may change: goroutine counts, internal channel capacities, the order of
  unrelated events, exact log wording beyond the documented prefixes, timings.
- `scripts/code-rules.sh` (part of the standing check) greps what no linter does: outside the five, any `os` call not in the
  script's allow-list of non-filesystem functions (tests and `cmd/` exempt), and the mutex declarations against the mutex
  table's nine.

## Known gaps

- Security features: no signatures, no encryption, no issuer signatures, `security_support: []`, posture `trusted`. A peer
  with any other posture is discarded by `callable`; a base64 body is ignored by the receiver (a base64 response is received without a body, D-14). Codes 200 to 299 are never produced.
- Acceptance check 104 (`version_not_supported`) is not made; the version is informative.
- No queueing: a request over `max_parallel` is rejected with 107. `capability_status.queue` is what the capability
  reported with `ReportWork` (D-26), never a queue this library keeps.
- No housekeeping beyond the protocol: no stale-file sweep, no diarium rotation.
- Local storage must deliver change notifications; there is no polling fallback. Linux is the tested platform.
- A zero timer in `Config` means "not set"; an explicit zero cannot be expressed.
- No strict UTF-8 check on protocol files (D-15).
- Attachment containment does not cover a hard link, or a file swapped between the check and its use (D-25).
