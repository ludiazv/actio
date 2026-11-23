# actio-ts internals

actio-ts is the TypeScript reference implementation of the Actio protocol v0.1 (`../doc/actio_protocol.md`,
schemas in `../doc/schemas/`) at the **core conformance profile**: agents that trust the shared `.actio` tree,
a single Node process per agent, file-based exchanges, and one runtime dependency (`ajv`). It does not
implement the security features (signing, encryption, issuer keys, codes 200-299), the optional code 104,
queueing at `max_parallel`, or any housekeeping beyond the protocol (see Known gaps). The code, its comments
and its tests are the source of truth; this file says how the code is organized and which rules to keep when
changing it. Users read `README.md`; `D-<n>` ids below are cited by comments in `src/` and by the sibling ports.

## Code map

| Module | Responsibility |
| --- | --- |
| `src/index.ts` | The only public entry (`package.json` `exports`). Re-exports `ActioAgent` (`agent.ts`), the error classes and public types (`types.ts`, the D-26 report types `ReportOptions`, `WorkReport` and `StatusTask` included), `loadConfig` (`config.ts`), `checkParams` (`validate.ts`), `scan` (`discovery.ts`), `health` (`status.ts`), `readDiarium` (`diarium.ts`), `copyAttachmentsTo` (`attachments.ts`), `ATTACHMENTS_DEADLINE_MARGIN_MS` (`requestor.ts`), `clampRestartDelay` / `RESTART_DELAY_MAX_SECONDS` (`agent.ts`), and the generated types. |
| `src/agent.ts` | `ActioAgent`: registrations, lifecycle (start, stop, restart, fail), built-in command effects (`enable`, `ping`), discovery view, busy/idle, activity reports (D-26), event fan-out, `request()` / `command()` front doors. Wires receiver and requestor through one `AgentContext`. |
| `src/receiver.ts` | `Receiver`: inbox dispatch, lane A (acceptance A0, A1-A4, per-rid tracker, archive) and lane D (commands). |
| `src/requestor.ts` | `Requestor`: lane B (B1-B5), destination-inbox watchers, cancellation, abandon, the response-attachments callback. |
| `src/status.ts` | Self-publication: `spec.json`, `status.json`, the announce file, the heartbeat timer, `health()`. |
| `src/discovery.ts` | `scan()` of the root and `callable()` (callability rules 1-8) producing the `AgentView`. |
| `src/watch.ts` | `watchDir()`: one event-driven folder watcher over `fs.watch`. |
| `src/io.ts` | Every file write (atomic JSON and bytes, JSONL append, copy, remove), strict-UTF-8 reads, the process-wide sync hooks. |
| `src/attachments.ts` | The one containment rule for attachment names, name/bytes resolution of an `AttachmentItem`, `copyAttachmentsTo()`. |
| `src/sync.ts` | Sync providers: `none`, `delay[:ms]`, `fsync+delay[:ms]`, `mutagen:<session>`. |
| `src/diarium.ts` | Validated append, typed event builders, `read()` (the read-only view of a diarium file). |
| `src/validate.ts` | Ajv validators over the embedded schemas; the rules schemas cannot express; capability-schema compilation. |
| `src/spec-builder.ts` | `AgentOptions` + registrations -> a valid `spec.json` object. |
| `src/config.ts` | Defaults, `ACTIO_*` env reading, the injectable `clock`. |
| `src/types.ts` | The package's own types: options, views, events, `AgentContext`, the three error classes. |
| `src/util.ts` | `toIso` / `fromIso`, `ulid`, `nonce`, abortable `sleep`. |
| `src/cli.ts` | The diagnostic CLI (`ls`, `diarium`, `call`, `cmd`, `broadcast`, `validate`); builds a one-shot `Requestor` for `call` / `cmd`. Not exported from `index.ts`. |
| `src/generated/` | `schemas.ts` (every protocol schema embedded verbatim, keyed by `$id`, with the SHA-256 of each source) and `types.ts` (interfaces). Both are written by `scripts/gen-schemas.ts` from `../doc/schemas/`, are committed, and are never hand-edited. |

The generator compiles every schema with Ajv `strict: true` before writing, so a schema strict mode rejects
breaks `npm run gen`, not an agent. `npm run gen:check` byte-compares `src/generated/` with a fresh generation
and runs inside `check`, `test`, `typecheck` and the publish gate: schema drift fails the build.

## Runtime model

- **One thread, one event loop.** No workers, no locks. Exchange state is mutated only between awaits, so
  "claim before the first await" is the concurrency primitive (`archived.add` in `receiver.ts` `archive()`,
  `reservedAttachments`, `setStatus` setting `current` first, `ex.stoppedOut` / `ex.committed`).
- **Watching.** `watch.ts` `watchDir()` arms a non-recursive, non-persistent `fs.watch` *first*, then runs an
  initial scan, so nothing written in between is lost. Every event, whatever its type or name, requests a
  scan; at most one scan runs and a burst costs at most one more. A scan stats the regular non-dot files and
  reports a name when its `mtimeMs:size:ino` marker is new or changed, in lexical order (temp files are dot
  files and never reported). There are no timers, no polling and no re-arming; storage must deliver local change
  notifications. A failed scan or watcher error closes the watcher and calls `onError` once.
- **Three watchers per agent at most:** `nuntium/` (owned by `agent.ts`), the own `inbox/` (the receiver's;
  its events are also fed to the requestor so self-calls see their response), and one per destination inbox
  with outstanding requests (the requestor's, reference-counted; D-18).
- **Timers**, all `setTimeout`: the heartbeat (next tick scheduled after the previous one finishes), the
  debounced nuntium scan (unref'd), the debounced report publish (unref'd, one per window, cleared at stop
  step 1, D-26), one `confirmTimeout` per answered inbound exchange (tracked, so `stop()` awaits it), per
  outbound exchange a request timeout and a `cancelWaitTimeout`, the attachments-callback deadline, and the
  mutagen debounce. Time written into files comes from `config.clock`; the tests inject a fake.
- **State ownership.** `ActioAgent` owns config, folders, the published spec, the status state, the Agmen
  `view`, the unfiltered `discovered` specs, `enabledState`, the reported activity fields and the per-capability
  reported work map (D-26), the registries, the sync provider, the nuntium watcher and the heartbeat. `Receiver`
  owns inbound exchanges, the archived-rid sets, deferred envelopes, the command queue and the inbox watcher.
  `Requestor` owns outbound exchanges, destination watchers and in-flight completions. Receiver and requestor
  are rebuilt on every `start()`; nothing leaks across a restart.
- **Events.** `AgentContext.emit` fans out `ActioEvent` (`status`, `announce`, `inreq`, `outreq`, `enable`,
  `log`, `ignored`) to `agent.on("event", ...)`. For `status`, `announce`, `inreq` and `outreq` the diarium line
  is appended first and the live event emitted after; the `enable` event (D-26) is live only, it has no diarium
  line. Receiver and requestor reach the agent only through `AgentContext` and `ReceiverHooks` /
  `RequestorHooks`.

## Lifecycle

**start** (`agent.ts` `start()` -> `startUp()`). A second `start()` while running throws. In order:
1. `loadConfig` (a bad env or `ACTIO_SYNC` throws here, D-21), then install the process-wide sync provider.
2. Create root, `nuntium/`, `forum/`, the agent folder, `inbox/`; reset capability counters and `enabledState`
   (D-26: the cleared `disabled` flag is remembered and, once the spec is on disk, announced as an `enable`
   event).
3. Build `spec.json` (`buildSpecNow`: a bad registration throws before anything is written), publish it.
4. `status.json` -> `idle`, or `busy` when the reports stored before the start say so (D-26: the reported
   values are part of this first status), plus its diarium `status` event; after `announceDelay`, the announce.
5. Build receiver and requestor; arm the nuntium watcher (D-17) and run the first `rescan()` immediately. A
   report made during the awaits above is published now (D-26): before this point a report only stored.
6. Start the heartbeat; **last**, `receiver.start()` arms the inbox watcher, whose initial scan delivers
   pending envelopes (D-4). Last on purpose: a pending `stop` / `restart` command then finds everything armed.

Any throw runs `abortStart()`: heartbeat, watcher, scan timer and receiver/requestor are dropped and the agent
is not running, so a failed `start()` leaves nothing armed.

**stop** (`stop()`, idempotent, D-9). Every step after step 2 is guarded: a failure is logged as
`stop: <step> failed: ...` and the next step still runs.
1. Heartbeat and pending scan off: the heartbeat timer is stopped, so no new tick starts, and with it the
   report debounce timer; step 1 clears the reports so a restart begins from fresh state (D-10). Separately,
   an `inactive` status carries none of the reported values, even one made during the grace wait (D-9, D-26).
   A tick already in flight is not awaited here: its write is on the status chain
   (step 5), so it lands before C1's by construction.
2. Grace wait: poll (10 ms steps, at most `stopGrace`) until no handler is `working`. `force: true` skips only
   this wait. The requestor is still open here: a handler may issue a request and get its answer.
3. `receiver.stop()`: close the inbox watcher; every accepted, unanswered request gets one error response with
   code 300; then wait at most `STOP_CONFIRM_WAIT_MS` (1 s) for the confirmation or cancellation of every
   answered exchange (read from the inbox, validated, header-checked, since the watcher is closed); archive them
   with the normal rule (a 300 confirmed in that window ends `confirmed`); await every archive in flight.
   Exchanges still in `accepting` stay in the inbox for the next start.
4. `requestor.stop()`: from here `request()` / `command()` throw `ActioCallError("the agent is stopping")`
   before writing a byte. Destination watchers close; outstanding requests are abandoned; a running
   attachments callback gets its deadline signal fired; in-flight completions get at most `stopGrace`; what is
   still unowned afterwards is abandoned; committed completions are awaited to the end (file I/O only). After
   `stop()` returns the agent writes nothing more.
5. C1: `status.json` -> `inactive` and its diarium event are written on the same serialized chain
   every status write runs on (the beat, the busy/idle changes, a D-22 error, the ping), so the
   `inactive` write is enqueued behind all of them and is the last status write on disk; then the
   delayed announce, then `sync.flush()`.
   C2: close the nuntium watcher, drop view and bookkeeping, `sync.close()`.

**restart** (D-10). The receiver archives the command, then `stop({ force })`, then waits `delay` seconds
(clamped 0..60), then `start()` in process. Registrations survive; `enabledState` does not, and neither do the
D-26 reports: the stop's step 1 clears them, so a restarted agent is not `busy` on its own old report. A
caller's `stop()` or `start()` during the delay, or a caller's `stop()` during the restart's own stop phase,
cancels the restart:
it never starts, and one `log` line says "restart cancelled by stop" or "by start" (the restart's own stop is an
internal `stopImpl`, not a caller's). A restart command that arrives while a caller's `stop()` is still running is
cancelled the same way (`stopWanted`).
**enable** rewrites `spec.json` with `disabled`, emits the `enable` event when that flag actually changed
(D-26), then announces; **ping** rewrites spec and status with a fresh
`datetime`, then announces. Both are archived first. **fail(message)** sets `error` and announces; it is
terminal (no recovery, no teardown) and a second call is a no-op. `syncBusy()` never overrides `inactive` or `error`.

## Exchanges

All files of an exchange live in the **receiver's** inbox: the request, the cancellation and the confirmation
are written there by the requestor; the response is written there by the receiver.

### Inbound lane (`receiver.ts`)

| Step | Function | What it does |
| --- | --- | --- |
| dispatch | `processFile()` | Reads the file, strict UTF-8, JSON, kind by body key (`envelopeKind`), a base64 body is ignored (D-14), schema validation, then `dispatchRequest` / `dispatchCancellation` / `dispatchResponse` / `dispatchConfirmation`. Only `*.json`. |
| track | `dispatchRequest()` | `cmd` goes to lane D. A duplicate rid is ignored (D-5). The exchange is tracked **before** A0 starts, parked cancellation/response/confirmation envelopes are applied (`drainDeferred`), then A0 runs asynchronously (`guarded`), so acceptance never blocks the dispatcher. |
| A0 | `acceptAndRun()`, `accept()` | A pending valid cancellation answers with a cancellation response and no work. Otherwise checks in order, first failure answered: 100 agent disabled, 101 unknown capability, 102 capability disabled, 103 requestor not allowed, 105 parameters (`null` checked as `{}`), 106 namespaces, 107 at `max_parallel`, 108 expired (`timeout !== 0 && ts + timeout < now`); then 109 (`firstUnavailableAttachment`: every listed name passes the containment rule and is a regular file in `forum`). |
| A1 | `run()` | Phase `working`, `AbortController`, `entry.running++`, the handler with `{ rid, src, signal, attachments, attachmentPaths, publishAttachment }`. |
| A2 | `respond()`, `writeResponse()` | One response, self-validated, written atomically to the own inbox; cancelled work answers with a cancellation response; a handler error becomes an error result (`ActioError` keeps its code, anything else carries `msg` only); a result that cannot be written is answered with an error result instead. Then `confirmTimeout` is armed. |
| A3 | `applyCancellation()` | Header and capability name must match; during `working` it aborts the signal; after the response it only changes the final status to `cancelled`. |
| A4 | `archive()` | Final status `cancelled` if a cancellation was seen, else `confirmed` if a confirmation arrived, else `completed`. Order: `inreq` diarium line, the four envelope files, the published response attachments, the `<rid>.res/` folder. |

Rules the code keeps: an envelope that arrives before its request (the watcher delivers in lexical order, so
`<rid>.can.json` precedes `<rid>.json`) is parked while the request file is still in the inbox, otherwise an
unmatched cancellation/confirmation is ignored and a bare response is re-tracked (D-4). An ignored request drops
its parked envelopes with one log line each. `archived` is marked before the first await so a late envelope
cannot append a second `inreq`.

**Lane D** (commands). `acceptCommand()` (D0) checks `accepts_commands_from` (read fresh) and that the name is a
built-in or custom command; `disabled` is not checked, so a disabled agent still answers `enable`, `ping`, `stop`.
Accepted commands are queued and drained one at a time in rid order. The built-ins archive first (D3), then call
the agent hook; custom handlers run, then archive. A rejected command is archived `dropped` (D4) with a log line.
Commands are never answered and never cancelled; a handler that never returns stalls lane D (lanes A and B continue).

### Outbound lane (`requestor.ts`)

| Step | Function | What it does |
| --- | --- | --- |
| B1 | `request()` -> `beginOutbound()` | Fresh ULID rid. Attachment items are written first to `forum/<rid>.req/<name>` (`writeRequestAttachments`, list order, each atomic); then the self-validated request (listing those names) is written to the destination inbox. A refused item removes everything the call wrote and rejects before the envelope exists. `command()` writes the envelope and the `outreq` `sent` line. |
| B2 | `acquireWatcher()`, `onResponseFile()` | Registers the exchange, acquires the destination watcher, arms the request timeout and the abort signal. A response is read, validated and header-checked (a mismatch is ignored and logged once per path+mtime, D-11); the exchange stays in B2. |
| B3 | `complete()` | See ordering below. Resolves with `finalStatus`, `response`, `attachments`, `attachmentsError`. |
| B4 | `giveUp()`, `writeCancellation()` | On timeout or `signal`: write the cancellation, wait `cancelWaitTimeout` for the cancellation response, else `abandon()` (D-6). |
| B5 | `deleteAttachments()` | Deletes the `<rid>.req/` files and folder after completion or abandon. A cancellation deletes nothing. |

`complete()` order: (1) if an abandon already claimed the exchange, do nothing, not even the callback;
(2) run the `onAttachments` callback (only when it is set, the response lists attachments and the request was not
cancelled; unsafe names are dropped and logged; a throw is logged and recorded in `attachmentsError`);
(3) re-check the claim, then set `ex.committed`: from this tick `complete()` owns the exchange and `stop()` never
takes it; (4) D-13 guard: if the request file is gone, record the final status without a confirmation;
otherwise append the `outreq` line, then write `<rid>.con.json`; (5) B5; (6) `finish()` resolves exactly once,
releases the watcher and updates busy. `stop()` abandons only exchanges that are neither `done` nor `committed`
(`stoppedOut`, set before the first await).

**Attachments, in short.** Names are `<rid>.req/<name>` and `<rid>.res/<name>` inside `forum`, unique by rid.
`attachments.ts` `attachmentNameError()` is the single containment rule (no empty, `.` or `..` segment, no `\`,
no NUL, no absolute path) used by requestor, receiver and callback. `publishAttachment()` (receiver) writes
atomically to `forum/<rid>.res/<name>`, reserves the name before its first await, refuses duplicates, and a failing
generator writes nothing. The archive deletes response attachments for every final status. `copyAttachmentsTo(dir)`
is a ready `onAttachments` callback copying to `<dir>/<rid>/<name>`.

## Key decisions

Ids are never renumbered; D-20, D-23 and D-24 have no entry in this project.

**D-1 Folder = agent id.** The agent folder is always `<root>/<id>/`; peers are addressed as `<root>/<dst>/inbox`.

**D-2 Match by content, not file name.** The recommended names are written. Dispatch classifies by body key and
matches the exchange by the `rid` inside the file; a file name only locates a known file. Only `*.json` in an
inbox is considered.

**D-3 Duplicate agent ids.** `scan()` walks folders in lexical order; the first folder with an id wins, the others
are reported (`duplicate agent id: folder ... was skipped`) and ignored, so every agent reading the same tree
resolves the tie the same way.

**D-4 Pending envelopes at start behave like fresh arrivals.** The inbox watcher's initial scan is the single
delivery path: requests go to A0 (including 108 for stale ones), commands to D0, a bare `.res.json` is re-tracked
as `responded` with the confirmation wait restarted from now.

**D-5 Each rid runs once per start.** Receiver-side sets (`archived`, `commandRids`) ignore a repeated request or
command rid. A command archived earlier left no file; a leftover envelope means a crash before the archive and
runs again after a restart.

**D-6 Requestor timeout.** `timeout > 0`: at expiry write the cancellation, wait up to `cancelWaitTimeout`, then
abandon (`outreq` `abandoned`). `timeout: 0` (the default) waits forever (or until `signal`). The CLI never sends 0
because it has no heartbeat. Once a cancellation was written the exchange ends `cancelled` whatever response
arrives, a result that raced the cancellation included, and the attachments callback does not run.

**D-7 Optional acceptance checks.** 105, 106, 107 and 108 are implemented; **104 is not** (the version is
informative). 106 uses the requestor's spec as *discovered* by the last scan, before the callability filter (a
peer with no shared namespace is never in the Agmen view); an unknown requestor skips 106. At `max_parallel` the
request is rejected with 107; there is no queue.

**D-8 Busy.** `busy` iff any inbound exchange is not yet archived, any outbound exchange is in B2, the agent
reported itself busy, or a capability reported running work — the four are ORed (D-26), so a reported
`busy: false` never forces `idle` while an exchange is in flight. `status.json`
is rewritten immediately on change; the heartbeat republishes the same state with a fresh `datetime` and live
`capability_status`; the diarium `status` event fires only on change; announces happen only at start, stop,
fail, `enable` and `ping`.

**D-9 Stop order and bounds.** Heartbeat/scan off, grace (work only), receiver (300 plus bounded confirmation
wait, then archive), requestor (abandon, refuse new calls and commands), C1, C2; details under Lifecycle. The
requestor stays open during the grace so a handler can finish a nested call. A stop during `start()` leaves
nothing armed. A request whose attachment items were still being written when the requestor stops ends `abandoned`
(its envelope is already in the peer's inbox and stays there, D-16). A command whose envelope write was already
running when the requestor stops keeps its envelope and its `outreq` `sent` line, because the peer may already be
processing it.

**D-10 Restart and enable.** Restart archives the command first, stops (honouring `force`), waits `delay`
seconds clamped to 0..60 (`RESTART_DELAY_MAX_SECONDS`, so a commander cannot hold the agent down), and starts
again in process, unless a caller's `stop()` or `start()` cancels it first: `pendingRestart` (an
`AbortController`) is set from the restart's stop phase until its own `start()`, `sleep` is abortable, and the
restart checks the signal and `stopWanted` (set by a caller's `stop()`, cleared by a caller's `start()`) before
starting, with no await between that check and the start's `running = true`. A failed stop phase leaves nothing
pending. A caller's `stop()` that lands during the restart's stop phase resolves before the agent is `inactive`, as
any second stop does (D-9). A caller's `start()` only cancels when the agent is stopped (during the
delay); while the restart's stop phase still runs it throws "already started" and the restart goes on. A newer
restart replaces an older pending one. `disabled` is agent state set only by `enable`, re-applied by every spec rebuild (`ping`
included) and cleared by a fresh `start()`; the options never carry it. `fail()` does not check a
run: during the delay it marks the stopped agent `error` (status and announce), and the restart
still starts the agent when the delay has passed — the fresh start's `idle` overwrite is the
recovery; the protocol is silent on it (kept as is; `actio-py`'s `fail()` on a stopped agent is a
no-op).

**D-11 Header consistency.** Every cancellation, response and confirmation must equal the tracked request's header
except `datetime` (`sameHeader`); a mismatch is ignored and logged. Applies on both sides.

**D-12 Result schema is checked by the caller.** A non-error, non-cancellation response whose `result` breaks the
peer's `result` schema makes `agent.request()` throw `ActioResultError` carrying the response; the exchange itself
is already confirmed on both sides. A peer's error response (`error: true`) is an answer, not an exception: the
exchange confirms and `request()` resolves with it. Cancellation responses are exempt (`result` is `null`).

**D-13 Confirmation guard.** Before writing a confirmation the requestor checks the request file still exists; if
the peer already archived, the `outreq` line records the final status and no confirmation is written.

**D-14 Encrypted bodies.** A base64 body received by a core agent is ignored and logged, never answered (a base64
cancellation is not answered either). On the requestor side a captured base64 response is treated as received:
the exchange is confirmed and `request()` resolves `confirmed` with `response: undefined`.

**D-15 Malformed input.** A file that fails reading, strict UTF-8 (RFC 8259 section 8.1), JSON or schema
validation is ignored: one `ignored` event and one diarium `log` line `ignored <name>: <first ajv error>` per
(path, mtime). It is never answered and never repaired.

**D-16 No housekeeping.** The package deletes only what the protocol's own steps delete (archives, B5, A4). Stale or orphaned
files, `forum` leftovers and the diarium's growth are left alone.

**D-17 Debounced rescans.** Any create/update in `nuntium/` schedules one full discovery scan after
`nuntiumDebounce`; the first scan at start runs immediately.

**D-18 One watcher per destination.** Destination-inbox watchers are reference-counted by outstanding rids and
released exactly once per exchange (in `finish()`); capturing a response does not release it because other rids
may share it. Self-calls use the receiver's own-inbox watcher instead.

**D-19 Capability schemas are data.** Compiled at runtime on a second Ajv instance (peer `$id`s never collide
with the protocol's). Own registrations compile eagerly in `capability()`; a non-strict schema throws there.
Peer schemas compile lazily, cached per (id, spec `datetime`, capability); one that does not compile is logged
once and its checks are skipped, because a broken peer schema is the peer's problem.

**D-21 Config at start, not construction.** Nothing from the environment is read in the constructor; `start()`
loads the config and parses `ACTIO_SYNC`, so a bad value is a configuration error before the agent touches the
tree. The stop flushes before it closes (C1), and the CLI's writing subcommands (`call`, `cmd`, `broadcast`)
flush and close the process-wide provider before they return, so a write does not wait for someone else's flush;
the read-only subcommands (`ls`, `diarium`, `validate`) write nothing and do not flush.

**D-22 Watch loss.** Losing the own inbox or `nuntium` is fatal: `log` `watch lost <dir>: <code>` then `fail()`,
because a half-listening agent is worse than a dead one. Losing a destination inbox abandons the outbound
exchanges there and the agent stays up.

**D-25 Attachments.** Items in, paths out. *Outbound items* (`string`, `{ path, name? }`, `{ name, data }` with
bytes or a sync/async generator) are written to `forum/<rid>.req/<name>` before the request, which lists those
names; the rid prefix makes names unique across the team. *Acceptance:* a listed attachment that is not a regular
file in `forum` is answered with required code 109 before any work (this also covers a request picked up after
its requestor gave up). *Handler:* `attachments`, `attachmentPaths`, `publishAttachment()`. *Requestor callback:*
`onAttachments(paths, { rid, names, signal })` runs strictly before the `outreq` line and the confirmation, with no
cutoff; `signal` fires at `response.ts + confirmTimeout - 15 s` (`ATTACHMENTS_DEADLINE_MARGIN_MS`, a constant, not
config) and at `stop()`. One owner per exchange (`committed` / `stoppedOut`): a callback that ignores its signal
cannot hold the stop past `stopGrace`; its late return is ignored. Cleanup: the requestor deletes `<rid>.req/` on
completion or give-up (never on cancellation); the receiver deletes `<rid>.res/` at archive.
*Why a callback:* the protocol gives the requestor no hold on response attachments after the confirmation (the
receiver deletes them at A4, the requestor's B5 comes after its B3), so the only safe moment to read them is
before the confirmation is written. The `signal` is a warning only: past `response.ts + confirmTimeout` the receiver
archives and deletes the files even unconfirmed. `copyAttachmentsTo` never deletes its copies. Commands carry an
empty attachment list.

**D-26 Agent activity reports.** What the agent knows about work the protocol cannot see, published by the
library. *API:* `report({ busy?, msg?, load?, contention?, tasks? })` and `reportWork(name, { running, queue })`
are synchronous and write nothing themselves — the library stays the only writer of `status.json`, and the
reported values are inputs to `statusFor`. Three states per option: absent or `undefined` leaves the stored
value, a value sets it, `null` clears it and the key then leaves the file (`busy` has no clear state: `false`
until reported `true`, and `null` there is a `TypeError`); `tasks` is stored as a `structuredClone`, like a
capability registration. *Validation* comes before any application, so a rejected call changes nothing:
`TypeError` for a wrong JS type (options or work not a plain object, an unknown key — a typo caught here rather
than ignored — `busy`/`contention` not boolean, `msg` not a string, `load` not a number, `tasks` not an array,
`name` not a string, a count missing or not a number), `RangeError` for the right type with the wrong value (a
capability neither call registers, a count that is not an integer ≥ 0, a `load` not finite or outside 0–100, a
`tasks` item `validateStatusTask` rejects — the status schema through a pointer, never a hand copy — a `tasks`
capability not registered, more than `REPORT_MAX_TASKS` = 100 tasks, a `msg` over `REPORT_MAX_MSG` = 1 000 code
points). `busy` ORs into D-8. `capability_status`: `running` is the handlers in A1 plus what the capability
reported, `queue` is what it reported (`0` when never reported). *Publishing*, only while live (`running &&
!stopping && receiver && requestor`): a busy flip goes through `setStatus` — an immediate write and its diarium
`status` line, exactly as D-8 does — and every other change waits for one publish `config.reportDebounce` after
the first unpublished one, through the status chain and with **no** diarium line, so a polling counter cannot
flood the diarium; there is no equality check, so a repeated value still counts as a change; `statusFor` clears
the pending flag, which covers the flip, a beat and the timer alike, so the heartbeat carries the values
whatever the window says and a timer that fires after a beat publishes nothing; the timer publishes in `error`
too (the state does not change) and skips when a state change already carried the values or the status belongs to
lane C now; a failed write is logged `report: <why>` and the values stay in memory for the next publish.
*Lifecycle:* before `start()` the calls only store, and the first status is `busy` when the stored reports say
so; `stop()` step 1 clears the timer and every report so a restart begins fresh (D-10), while an `inactive`
status carries no reported values even when one was made during the grace wait and does not spend those values;
calls made during or after `stop()` store for the next start; a failed start clears the timer but keeps the
reports, because a failed start is not a stop; nothing is armed when the stop returns (D-9).
*Enabled state:* `agent.disabled` reads `enabledState === true`, the state of the run, which only `enable`
writes and a fresh start clears (D-10). When that state actually changes, `applyEnable` emits
`{ event: "enable", enabled }` after the spec write and before the announce — `finally`, so the event and the
getter cannot disagree after a failed spec write — and `startUp` emits `enabled: true` when the start cleared a
`disabled` flag, whether the cause was a restart or a caller's `stop()` then `start()` (the event follows the
state, not the command that changed it). The event is observational: nothing waits for the listener and
nothing reads what it returns, `enable`'s spec write and announce are decided without it, and there is no
diarium line (a listener that throws behaves as it always has for every event: `emit` does not catch, so the
throw reaches the step that emitted it). *Config:* `reportDebounce` in ms (default 1 000), `ACTIO_REPORT_DEBOUNCE` in
seconds (D-21: seconds in the environment).

### Protocol interpretations

Choices the protocol text leaves open, or readings that are not obvious from the code.

- **Namespaces.** Absent, `null` and `[]` are the `null` namespace; a filled list does not include it unless `null`
  is listed explicitly; `"*"` is every namespace; the string `"null"` is an ordinary name. Two agents are
  compatible when they share one. The same rule gates discovery (callability rule 2) and code 106.
- **Callability.** Only `trusted` peers survive (rules 3 and 4; the core profile has no other path). A disabled peer
  stays in the view with no capabilities, and with commands when it accepts ours, so it can be enabled again
  (one that does not accept our commands is discarded by rule 6); work it already accepted continues. An empty `accepts_commands_from` means nobody. Our own folder is in the
  view, so an agent can call itself. Health (`degraded`, `zombie`) is a flag, never a filter.
- **Health.** Age below 60 s is `healthy`, below 100 s `online`, up to and including 600 s `degraded`, beyond that
  `zombie`. `inactive` and `error` have no health. A `datetime` in the future counts as fresh; an unparsable one
  has no health. The default heartbeat is 30 s, so a live peer stays within the first two classes (the protocol
  requires an update at least every 90 s).
- **Folders.** `tools`, `forum`, `nuntium` and dot-folders are never agent folders; non-directories are skipped.
  A folder without both `spec.json` and `status.json` is silently ignored; unparsable or non-conforming files are
  ignored and reported. A spec that repeats a capability name is non-conforming for a peer (ignored, reported
  with the name) and a throw for our own registrations. `actio.json` is never written, and the scan does not read it
  (only the CLI `validate` knows its schema).
- **Acceptance order.** The first failing check is answered; a pending cancellation wins over every check; 109
  is checked after the others, once nothing else refused the request.
- **Commands.** A disabled agent still processes commands. A command is never answered: a rejected one is archived
  `dropped` and nothing else (spec, status, announce) is touched. `stop`, `enable`, `restart` and `ping` cannot be
  shadowed by `onCommand`.

## Coding rules

- Schemas drive types: never hand-edit `src/generated/`; after a change in `../doc/schemas/` run `npm run gen`.
  Never re-implement a protocol schema by hand; rules a schema cannot express go in `validate.ts`.
- Validate every protocol file you write before writing it (spec, status, announce, diarium line, request,
  response, cancellation, confirmation). A failure there is a bug in this package, so it throws.
- All writes go through `io.ts` (temp file in the writer's own agent folder, then rename into place; sync hooks
  apply). Never write a protocol file with a bare `fs` call.
- Write order follows the spec: attachments before the envelope that lists them; spec before status; status
  before the delayed announce; the diarium line before the file it describes (announce, `outreq` before the
  confirmation, `inreq` before the archive removals); a built-in command is archived before its lifecycle hook runs.
- Match exchanges by `rid` and body key, never by file name; compare headers with `sameHeader`.
- Malformed or foreign input is ignored and logged once, never answered and never thrown at the event loop
  (D-15). Internal async steps run through `guarded()` / `reportInternal()`.
- Every wait has a bound: `stopGrace`, `STOP_CONFIRM_WAIT_MS`, `cancelWaitTimeout`, the callback deadline, the
  clamped restart delay. Do not add an unbounded await to `stop()`.
- Never await user code (handler, command handler, `onAttachments`) while holding exchange state that `stop()`
  needs. Claim an exchange (`archived`, `stoppedOut`, `committed`) before the first await, and decide the owner once.
- Every step of `stop()` after the grace wait is guarded; C1 is written whatever failed before.
- Read the environment only in `start()` / `loadConfig`; take timestamps from `config.clock` (`ctx.now()`), not
  `Date.now()` (real timers are for waits only).
- Peer-supplied schemas and specs are data: skip, log once, or ignore; never let them break the agent (D-19).
- Public surface only through `index.ts`; a new export goes there (`test/unit/index.test.ts` covers the entry).
- `scripts/code-rules.mjs` (part of `npm run check`) greps what no linter does: outside `io.ts`, any member call on an fs
  binding that is not in the script's read allow-list, and any named fs import of a write-family function.
- A choice the protocol leaves open, or a deliberate deviation, gets a `D-<n>` entry here and is cited in the
  code comment next to it. Keep numbers stable: the sibling ports reference them.

## Testing rules

| Layer | Location | Purpose |
| --- | --- | --- |
| Unit | `test/unit/*.test.ts` | One file per module (receiver, requestor, agent, io, watch, sync, status, discovery, validate, diarium, attachments, CLI, public exports). Fake clock, temp root, no real peers. |
| Vectors | `../actio-common/vectors/<schema>/{valid,invalid}/*.json` (the shared copy), runner `test/unit/vectors.test.ts` | Protocol samples run through `validate.ts`; one test per schema folder, and an unknown or missing folder fails the suite. Add a vector with every schema rule. |
| End to end | `test/e2e/*.e2e.test.ts` | Several agents in one process over a real temp root, through the public API; attachments through the public API only; a CLI smoke test. The echo example run as a child process is in `../actio-common` (the scenario matrix, below). |
| Cross-implementation | `../actio-common` | The scenario matrix. `node ../actio-common/run.mjs --impl ts` runs the receiver scenarios (the runner writes envelopes by hand and validates every file the agent produces) against this implementation, and the CLI and file scenarios ts with ts. It is part of `check:publish`; the full matrix with py and go is `npm run matrix` in `../actio-common`. |

```sh
npm ci
npm run check            # gen:check + tsc --noEmit + the code-rules lint + unit, vectors and e2e
npm test                 # gen:check + the node:test suite only
node ../actio-common/run.mjs --impl ts   # the cross-implementation scenarios, ts only
npm run check:publish    # check + those scenarios + build + scripts/pack-smoke.mjs
```

- Runner: `node --import tsx --test`; the suite needs real Node >= 22 (it spawns `process.execPath --import tsx`).
- Use `test/helpers/index.ts`: `makeRoot(t, { settleMs })` (the root is recorded at the call and
  removed in the file-level `after`, which then proves absence over a window longer than the
  file's longest declared write delay — a root that comes back was recreated by an agent whose
  write was in flight at the removal; only the paths the helper created are judged, so the shared
  temp dir's other tenants are nobody's business), `fakeClock()`, `fastConfig()`
  (shrunk timers), `recordInbox()`, `waitFor(predicate, timeoutMs)`. Never touch the real `~/.actio`.
- Waits are bounded polls (`waitFor`) with an explicit timeout, never bare sleeps tuned to a machine. Time-dependent
  protocol decisions (108, health, callback deadline) use the fake clock.
- Clean up in `t.after`: stop every agent a test starts and remove every temp resource.
- Assert observable behaviour: files in the tree, diarium lines, events, outcomes, error classes, response codes.
  Contract strings are fine (`ignored <path>: ...`, `watch lost <dir>: <code>`, the 109/300 messages' codes).
- Do not test implementation details: private fields, internal call order, exact timings, watcher event counts,
  temp-file names, `readdir` order, or log wording that is not a documented contract.
- Tests for behaviour a decision covers cite its `D-<n>` in the title or a comment.

## Packaging

- ESM, Node >= 22. `npm run build` is `rm -rf dist && tsc -p tsconfig.build.json` (declarations, no source maps);
  `exports` exposes only `.` -> `dist/index.js` / `dist/index.d.ts`. `files` is an allowlist (`dist`, `src`, the
  markdown docs, `LICENSE`); the test tree, scripts and examples are not published.
- The package must be self-contained: nothing in `dist/` or shipped `src/` reads outside the package, which is why
  `src/generated/` is committed (the generator reads `../doc/schemas/` and needs dev dependencies).
- The CLI (`src/cli.ts`) is not published as a `bin`; from a checkout run `npm run actio -- <subcommand>`.
  Exit codes: 0 ok, 1 usage/IO/validation failure; `call` exits 1 only when no response arrived.
- `npm run check:publish` (also `prepublishOnly`) is the gate; `scripts/pack-smoke.mjs` packs the tarball, checks
  the embedded schema digests against the sources, installs with `--omit=dev` and drives an agent from plain Node.
- Releases are tag-driven: pushing `actio-ts/v<version>` runs `.github/workflows/publish-actio-ts.yml`, which
  re-runs the gate and refuses a tag that differs from `package.json`.

## Known gaps

- Security: no signing, encryption, issuer keys or zero-trust postures; `security_support` is `[]` and posture
  `trusted`. Peers requiring another posture are not callable. Codes 200-299 are never produced; base64 bodies
  are ignored (D-14).
- Code 104 (`version_not_supported`) is not produced; the version is informative (D-7).
- No queueing at `max_parallel`: 107 immediately (D-7). The `queue` of `capability_status` is what the agent
  reports with `reportWork` (D-26), `0` until it does: the library holds no request itself.
- No housekeeping: no stale-file cleanup, no diarium rotation (D-16).
- No polling fallback: storage without local change notifications is unsupported.
- One sync provider per process: the last started agent's provider wins.
- `fail()` has no recovery path; a lost own-inbox or `nuntium` watch ends the agent in `error` (D-22).
- Hand-written envelopes only need to match the schemas; nothing decodes a `rid` as a ULID.
