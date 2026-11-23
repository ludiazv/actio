# actio-py internals

`actio-py` (import name `actio`) is a Python 3.13+ implementation of the Actio protocol v0.1, **core conformance profile**: agents publish `spec.json` / `status.json` / `diarium.jsonl` in a shared folder tree and exchange JSON envelopes through each other's `inbox/`. An agent is a library object (`ActioAgent`) running on the caller's asyncio loop; there is no daemon and no network. Runtime dependencies are exactly `jsonschema` and `watchdog`; adding one is a design decision, not a detail. It does not implement the security profile (signing, encryption, postures other than `trusted`, issuer rules, codes 200-299), acceptance code 104, queueing at `max_parallel`, or any transport other than the folder tree. See Known gaps. Sibling implementations: `actio-ts` (reference) and `actio-go`; the protocol is `doc/actio_protocol.md` plus `doc/schemas/`.

The source, its comments and its tests are the truth. This file says how the code works today, the key decisions (including where the protocol leaves a choice open or the code deliberately differs from `actio-ts`), and the coding and testing rules to keep when changing it. `README.md` is the user guide.

## Code map

All modules are private (`_*.py`) except the package `__init__`; `tests/test_api.py` pins the public surface (`__all__`).

| Module | Responsibility |
| --- | --- |
| `__init__.py` | Re-exports the public API; nothing else. |
| `__main__.py`, `_cli.py` | The `actio` command (`ls`, `diarium`, `call`, `cmd`, `broadcast`, `validate`, `--json`). Same output and exit codes as the TS CLI. `call`/`cmd` build a `Requestor` over a `_Vehicle` context (not an agent: no spec, status or announce). |
| `_agent.py` | `ActioAgent`: registrations, lifecycle (start/stop/restart/fail/enable/ping), discovery view, busy/idle, activity reports (D-26), event fan-out, task helper `_spawn`, the private `_Ctx` seam, `request()`/`command()` front doors, result check. |
| `_receiver.py` | Lanes A (inbound requests) and D (commands): inbox loop, acceptance, handler task, response, confirmation wait, archive, receiver-side stop. |
| `_requestor.py` | Lane B: one exchange task per request, items, destination watch, cancellation, confirmation, settlement, `on_attachments` callback. |
| `_files.py` | The only module that touches the filesystem: `io_hop`, atomic writes, JSONL append, tree scan, containment checks, removals. Owns `dumps`/`loads`. |
| `_watch.py` | `Watcher` (one watchdog observer per agent), `FolderWatch` subscriptions, audit task, `scan_folder` change markers. |
| `_discovery.py` | Tree scan (`scan`) and the callability rules that turn a scan into an `AgentView`. |
| `_status.py` | `StatusPublisher` (the only writer of own `spec.json`, `status.json`, announce file), `build_status`, `health`, `heartbeat`, `ACTIO_VERSION`. |
| `_diarium.py` | Event builders, validated `append`, `read_diarium`. |
| `_attachments.py` | Attachment items, the containment rule, `write_items`, `remove_names`, `copy_attachments_to`. Shared by both lanes. |
| `_validate.py` | Schema validators over the bundled schemas, the one rejection-reason function, envelope kind by body key, header consistency, capability schemas, the status task-item check (D-26), `check_params`. |
| `_spec_builder.py` | `build_spec`: the only place a `Spec` is born. Self-validates. |
| `_config.py` | `ActioConfig` (durations in seconds, injectable `clock`), `load_config` (defaults < environment < keywords). |
| `_sync.py` | Sync providers parsed from `ACTIO_SYNC`. |
| `_types.py` | Public non-protocol types, exceptions, handler contracts, and the internal seams `Spawn`, `AgentContext`, `SyncProvider`, `AgentFolders`. |
| `_protocol.py` | Hand-written `TypedDict`s mirroring the schemas (D-20). No `from __future__ import annotations`, deliberately (the drift test reads `__required_keys__`). |
| `_util.py` | Whole-second ISO timestamps (strict parse), ULID `rid`, 128-bit nonce. |
| `schemas/` | **Bundled data**: byte-identical copy of `doc/schemas/*.schema.json` (11 files, `common` included), read through `importlib.resources`. Never edit by hand; copy from `doc/schemas/`. |

Public entry points: `ActioAgent` (`_agent`), `load_config`/`ActioConfig` (`_config`), `scan` (`_discovery`), `health` (`_status`), `check_params` (`_validate`), `read_diarium` (`_diarium`), `Attachment`/`copy_attachments_to` (`_attachments`), exceptions and event/view types (`_types`), protocol shapes (`_protocol`), `actio` console script (`_cli.main`). Outside `src/`: `examples/echo_agent.py` is the black-box conformance target (same capabilities as the TS example); the cross-implementation scenarios that drive it against the other implementations live in `../actio-common`.

## Runtime model

- **One event loop.** An agent belongs to the loop it was started on and is not thread-safe. It installs no signal handler and starts no loop. While it is live, `report` and `report_work` refuse a call from any other thread with `RuntimeError` (and point at `loop.call_soon_threadsafe`); before `start()` and after `stop()` the same calls only store values, so synchronous setup code can report (D-26).
- **Threads, and only these:**
  - `actio-io` pool (4 workers, `_files.py::io_hop`): every disk operation takes one hop here. A scan of the whole tree is one hop (`scan_tree`). Idle workers park and are the documented leftover (the pool is lazily created module state).
  - The watchdog observer thread (one per agent). It does nothing but `call_soon_threadsafe` into the loop; `Observer.join` runs on `actio-io`.
  - asyncio's default executor: only a *sync* `on_attachments` callback (`to_thread`), so user work never occupies a protocol worker. The user's own `to_thread` work shares it.
  - Optional `mutagen` subprocess (`asyncio.create_subprocess_exec`).
- **Tasks.** Every long-lived task starts through `ActioAgent._spawn` (shape `Spawn`): strong reference kept, a crash becomes one `LogEvent`. Short-lived waiters inside the requestor are bare `create_task` marked `# fan-out`, cancelled and gathered in `finally`. The report debounce is one run-owned `actio.report` task per window (D-26): it is cancelled and awaited in stop step 1, so nothing of it survives `stop()`.
- **The `_Run`.** Everything that exists only while started (publisher, watcher, receiver, requestor, heartbeat, nuntium and scan tasks, D-22 fail tasks, sync provider, `stopped` event) hangs off a `_Run` created by each `start`. Tasks capture their run and no-op if `run is not agent._run` or `run.stopped` is set. A restart builds a fresh run, publisher and latch.
  Each run also holds the `loop` the reports must run on and the `report_task` of the current debounce window (D-26).
- **Ownership.**
  - `ActioAgent`: registrations (`_capabilities`, `_commands`; deep-copied), spec, `_state`, `_view` (callable peers) and `_discovered` (unfiltered specs), listeners, and the agent's own activity reports (`_reported`, `_work`, `_report_dirty`, D-26). The reports are not on the `_Run`: they survive a failed start, and both a caller's stop and the stop inside a restart clear them (D-10, D-26).
  - `_Ctx`: the `AgentContext` seam handed to receiver and requestor (clock, id, folders, sync, spec, state, emit, diarium append). The agent itself is not the context, so none of that is public.
  - `Receiver`: `_exchanges` by rid, `_entries` (compiled checks + `running` count per capability), `_archived`, `_command_rids`, `_deferred`, change `_markers`, the command queue.
  - `Requestor`: `_exchanges` of `_Outbound` by rid.
  - `StatusPublisher`: the single `asyncio.Lock` in the package and the `inactive` latch.
- **Hooks.** Receiver and requestor call back into the agent through `ReceiverHooks`/`RequestorHooks` (watch loss, peer spec, busy re-evaluation, the four standard commands).
- **The watcher** (`_watch.py`). `subscribe(folder)` returns a `FolderWatch` (`changed` event, `lost` slot); an event means only "look again". Subscribers: the receiver (own inbox), the agent (`nuntium/`), each outbound exchange (the destination inbox). The folder is unscheduled when its last subscriber leaves. An audit task every 5 s stats each watched folder: another inode or none is a loss, otherwise it wakes the subscribers. Consumers re-scan by `(mtime_ns, size, inode)` markers (`scan_folder`), skipping dot files.
- **Discovery.** `_rescan` runs `scan`, derives `_view` through the callability rules and stores `_discovered`; it runs at start, on `refresh()`, and (debounced) after any `nuntium/` change.

## Lifecycle

Steps are serialised: `_lifecycle` chains each start/stop/restart step behind the previous one, and a failed step does not fail the next.

**Start** (`_agent.py::_start_impl`):
1. Load config (the keyword `config` or `load_config()`; a bad `ACTIO_*` value raises here), create the sync provider, build the `_Run`.
2. Create root, `nuntium/`, `forum/`, own folder, `inbox/` (folder name is the id, D-1).
3. Build and publish `spec.json` (a bad registration fails before anything lands in the tree). If this start cleared a `disabled` flag, emit `EnableEvent(enabled=True)` once the spec write has succeeded (D-10, D-26).
4. Publish `status.json` with `busy` when the stored reports say so and `idle` otherwise (plus a `status` diarium line with the same state). The status carries the stored reports and one entry per registered capability, even before the receiver exists (D-8, D-26).
5. After `announce_delay`: `announce` diarium line, then `nuntium/<id>.n.json`.
6. Open the watcher; build receiver and requestor; if a report is still pending after the start's awaits, re-run the report change so it is published; subscribe `nuntium/`; first scan immediately (D-26).
7. Start the heartbeat (interval measured from the end of the previous tick; each tick republishes status with live `capability_status`).
8. `Receiver.start()` last: scans the inbox so pending envelopes are processed with everything armed (D-4).

Any failure runs `_abort_start`: stop signal, cancel the heartbeat, nuntium, scan **and report** tasks, close watcher, `inactive` if `idle` was published, close the provider. The reports are kept: a failed start is not a stop (D-26). `start()` is shielded; a cancelled caller aborts the start. A second `start()` while running raises `RuntimeError`.

**Stop** (`_stop_impl`, D-9), in order:
1. A pending restart is cancelled first (D-10). Then `run.stopped` is set, `requestor.signal_stop()` tells running attachment callbacks their window is over, the pending scan and the debounced report task are cancelled and awaited. The reports are then cleared: the next start begins from fresh state, a report made from that point on (during the grace or after `stop()`) is kept for that start, and C1's `inactive` carries none of it, even a late one (D-9, D-10, D-26).
2. Grace: unless `force`, poll (20 ms) until no inbound handler and no attachments callback runs, at most `stop_grace` (30 s).
3. `Receiver.stop`: one bound, `HANDLER_CANCEL_WAIT` (1 s), shared by two waits: cancelled handlers, then the confirmations of exchanges this stop answered (polled at 50 ms floor). Accepted-unanswered requests get a code-300 response; every answered exchange is archived; the watcher closes (join bounded at 5 s).
4. `Requestor.stop`: from its top, new `request()`/`command()` calls refuse with `ActioCallError("the agent is stopping")`; each outstanding exchange settles `abandoned` (its `outreq` line is on disk before step 6), then the exchange tasks are cancelled.
5. Heartbeat awaited; 6. nuntium loop and D-22 fail tasks cancelled.
7. `status.json` `inactive` first, then the announce, then `sync.flush()`, view cleared, provider closed, `wait_stopped()` released (unless a restart is in flight).

Each step's `Exception` is one `LogEvent` and the rest still run; only a caller's cancellation propagates.

**Restart** (D-10): the receiver archives the command, then a restart task runs the same stop step, sleeps `min(delay, 60)`, and starts again on the same object. The reports do not survive the stop inside the restart, so the fresh run begins from fresh state (D-26). A caller's `stop()` at any phase wins (`_stop_wanted`).

**Fail** (`fail(message)`): status `error`, then an announce. There is no recovery and the run is not torn down: the heartbeat keeps publishing `error`, and busy/idle transitions stop. Own-inbox or `nuntium/` loss calls it (D-22).

**Enable** (`enable` command, D-10): `disabled` is rewritten in the built spec, spec republished, re-announced. D-26 adds one `EnableEvent` when the flag really changed, emitted after the spec write (in a `finally`, so it and `disabled` still agree if that write fails), before the re-announce. A start that cleared a disabled flag emits `EnableEvent(True)` as described above; a repeated `enable` with the same value emits nothing. The event is observational: no listener can veto or delay the command, and it writes no diarium line. `ping`: fresh `datetime` in spec and status, `status` line, re-announce.

## Exchanges

Names are the protocol's steps. "Line" means a diarium event.

**Inbound (`_receiver.py`).** `_scan_once` finds changed files; `_process_file` reads (strict UTF-8, one JSON reader), classifies by **body key** (`envelope_kind`), rejects base64 bodies, validates against the schema, and routes. Anything wrong is `_ignore`d: one `IgnoredEvent` plus one `log` line per `(path, mtime)`, file left in place. A request not addressed to this agent is ignored. A cancellation or confirmation that arrives before its request is tracked is held in `_deferred` (when the request file is in the markers) and applied, cancellation first, before A0 runs.

| Step | Function | Rule kept |
| --- | --- | --- |
| A0 | `_serve` then `_accept` | A pending valid `<rid>.can.json` short-circuits to a cancellation response. Checks in order: 100, 101, 102, 103, 105 (`check_params`), 109 (attachments), 106, 107, 108. First failure is answered. |
| A1 | `_work` as its own task | `entry.running += 1`, busy hook, handler gets `params` and `_CapabilityContext`. A handler's exception becomes an error response (`ActioError` keeps its code, other exceptions have no code); an unserialisable result is a failure too. |
| A2 | `_respond` | Validate, write `<rid>.res.json` atomically, **once** (the guard also blocks writes after stop starts, except the code-300 one). Then arm the confirmation timer (`confirm_timeout`) or archive at once if the confirmation already arrived. `work_time` in whole seconds. |
| A3 | `_apply_later` | Sets `ctx.cancelled`, cancels the handler task; the answer is the cancellation response. After the response, the `can` is only recorded and the archive ends `cancelled`. |
| A4 | `_archive` | `archived` marked before the first await; the `inreq` line, **then** deletes `.json`, `.can.json`, `.res.json`, `.con.json`, **then** the response attachments by name. `final_status`: `cancelled` if a `can` exists, else `confirmed` if a `con` exists, else `completed`. |

Commands (lane D) are queued and drained one at a time in `rid` order. `_accept_command` checks `accepts_commands_from` (read fresh) and the name; `disabled` is not checked, so a disabled agent still takes `enable`, `ping` and `stop`. Standard commands (`stop`, `restart`, `enable`, `ping`): archive `completed` **before** the hook runs. Custom commands: handler first, then archive `completed` whatever it did (a failure is a log line). Rejected: archive `dropped`. Commands are never answered.

**Outbound (`_requestor.py`).** `request()` spawns one exchange task and awaits it through `shield`. `_exchange` registers it in the table, subscribes to the destination inbox **before** writing (D-18), runs B1-B5, unsubscribes at the end.

| Step | Function | Rule kept |
| --- | --- | --- |
| B1 | `_begin_outbound` | Items written to `forum/<rid>.req/` (`write_items`) **before** the request file; envelope validated, then written atomically. The caller's cancellation during the item phase refuses the call with nothing left behind. |
| B2 | `_loop` / `_capture` | Clear `changed`, look for own `<rid>.res.json` (header-checked, D-11), then wait on watch, cancel event, deadline. `timeout > 0` expiry, a `cancel` event or a gone caller trigger B4. |
| B4 | `_b4` | Write `<rid>.can.json` (`force: false`), arm `cancel_wait_timeout`, keep waiting for the response. After it, `abandoned`. |
| B3 | `_complete` | Attachments callback first, then the D-13 guard, then `_settle`. |
| B5 | `_settle_now` | In this order: `outreq` line, `OutreqEvent`, confirmation file (if due), request attachments removed by name. Settlement is its own shielded task, once per exchange. |

A command (`command()`) writes `<rid>.json` (`type: cmd`) and **then** appends the `outreq` line (`sent`, only `req`); it is not tracked.

Attachments (D-25): request items are written before the envelope; response attachments are published by the handler (`publish_attachment`) before the response, named `forum/<rid>.res/<name>`; the archive removes them by name. The requestor's callback receives paths for names that pass the containment rule and resolve inside `forum`.

## Key decisions

Numbering is the project's; source comments cite these ids. (D-14, encrypted bodies, is not cited in the source: the core profile reads and writes plaintext only; an encrypted body is ignored with the reason `base64 body (encryption is not supported)`.)

**D-1 Folder name is the id.** An agent's folder is `<root>/<id>`. Discovery reads the id from `spec.json`, but the requestor addresses `<root>/<dst>/inbox` by id, so a peer in a differently named folder is not reachable.

**D-2 File names.** Written names are the recommended ones. A new inbox file is classified by body key and matched by `rid`; only `*.json` is considered; `file_kind` (name inference) exists only for `actio validate`. Known exchanges look up their own files by the recommended name (the receiver's `.can/.res/.con`, the requestor's `.res`), with a header check.

**D-3 Duplicate ids.** Folders are scanned in lexical order; the first keeps the id, the rest land in `ScanResult.duplicates` and become a `LogEvent`.

**D-4 Pending envelopes at start** are processed as if they just arrived (one of the protocol's three admissible behaviours): requests through A0 (an expired one gets 108), commands through D0, and a bare `.res.json` is re-tracked with the confirmation timer restarted from now. The receiver starts last so a pending `stop`/`restart` finds everything armed.

**D-5 One exchange per rid per run.** `_archived` and `_command_rids` are in memory; a repeated rid is ignored and its file left where it is. A restart forgets them (fresh receiver).

**D-6 Requestor timeout.** `timeout > 0`: at expiry send B4, wait up to `cancel_wait_timeout`, then abandon. `timeout == 0`: wait for the answer or a `cancel` event. A cancelled caller task does not stop the exchange: it ends in the background (B4, then settle) with the same subscription.

**D-7 Optional acceptance checks.** 105, 106, 107, 108 are implemented; 104 is not implemented, so any well-formed `actio_version` (`<major>.<minor>`) passes the schema and is served; only a malformed one fails the schema and is ignored. 106 is judged against the *unfiltered* discovered spec, so a peer we would not call is still recognised; with no spec known it passes. 107 refuses rather than queues; `capability_status.queue` is the backlog the capability reported (D-26), and `0` when it never reported. The protocol imposes no order on the checks; the first failure found is answered, in the order of the A0 row above (109 sits before 106-108; `actio-ts` checks it last, so a request failing both gets different codes).

**D-8 Busy/idle, as amended by D-26.** Busy while any inbound handler runs, any outbound exchange is in the table, the agent reported `busy=True`, or any capability reported `running > 0` — the four conditions are ORed, so a reported `False` never forces `idle` during an exchange. Every state change, and every valid report, schedules a re-evaluation as its own task (`_sync_busy`); no transition out of `inactive`/`error`. A report made before `start()` can make the *first* status `busy`; the file, its diarium line and its `StatusEvent` all say `busy`, because `_state` is the published state.

**D-9 Stop order and bounds.** See Lifecycle. Deliberate choices: a `stop` during `start` leaves nothing armed; only in-flight inbound work and attachment callbacks hold the grace (outbound exchanges do not); every step is owed even if an earlier one fails; from the requestor's stop (step 4) on, new `request()` and `command()` calls are refused with `ActioCallError("the agent is stopping")` before anything is written or spawned (the alignment with `actio-ts`; the grace still lets a handler issue a request); an answered exchange waits for its caller's confirmation inside the receiver's 1 s bound so the caller can read the answer before the archive deletes it; a handler that outlives the bound is left running with one log line, the one thing that may stay armed after `stop()`.

**D-10 Restart and enable.** Restart is in-process on the same object with fresh state: registrations survive, `disabled` does not; `wait_stopped()` does not return; delay clamped to 60 s; a `stop` outranks it at any phase. `disabled` belongs to the built spec, never to the options, and survives every rebuild during a run (`ping`).

**D-11 Header consistency.** All files of an exchange carry the same header except `datetime` (`same_header`); a mismatch is ignored with a reason, reported once per `(path, mtime)` (receiver) or per exchange (requestor).

**D-12 Result check.** A non-error, non-cancellation response whose `result` breaks the peer's declared `result` schema raises `ActioResultError` from `request()`. An error response is the peer's answer. Peer schemas compile lazily, cached per (id, spec datetime, capability).

**D-13 Confirmation guard.** The requestor re-reads the request file before writing the confirmation; it is skipped if the receiver already archived it.

**D-15 Malformed input is reported.** Never raised, never silent: `IgnoredEvent`, `IgnoredFile`, `IgnoredLine` or a `log` line. A reason is one line of at most 200 characters built from path and schema keyword, never from the peer's value (path segments escaped). Wording by context: inbox `malformed JSON: <parser error>`; scan and diarium `not valid JSON`; `unreadable: <error>` for I/O. The JSON reader rejects `NaN`/`Infinity` and nesting over 1000; files must be strict UTF-8.

**D-16 Housekeeping.** Removing something already gone is not an error. Attachments are removed by name, never by listing, then the folders those names created, deepest first, with `remove_empty_dir` so a foreign tree is never deleted. The requestor does this at settlement whatever the final status. The one case that leaves files: a B1 whose envelope write was torn with the request possibly at the peer; the items stay for the peer.

**D-17 Nuntium.** Any change under `nuntium/` schedules one debounced (`nuntium_debounce`, 1 s) full scan, so peers that start later are found without `refresh()`.

**D-18 Destination watch.** The exchange subscribes before writing and releases the subscription only when it settles, whoever is awaiting it. Releasing it early would let the peer's answer arrive unseen and the exchange end `abandoned`. This matches `actio-go` (one folder subscription per exchange on the agent's one watcher, taken before the write). `actio-ts` differs: it keeps one reference-counted watcher per destination, arms it after writing the request, and relies on the watcher's initial scan to see an answer that landed in between; both release at settlement.

**D-19 Capability schemas.** One validator per capability on an empty registry: a repeated `$id` is harmless and no `$ref` resolves outside it. Own capabilities: a failing `check_schema` or an unknown keyword (the reference's strict mode) is a registration error, raised as a `ValueError` (a `jsonschema.SchemaError` is wrapped with the schema library's own text; the alignment with `actio-ts`). A peer schema that will not run here skips that check, logs once, and the peer decides. Patterns use Python `re`, not JS, so a JS-only pattern in an own capability fails registration. Only those two strict-mode checks are ported (the jsonschema `check_schema` failure and the unknown keyword), not Ajv's other strict options.

**D-20 No generator.** `schemas/` is a byte-identical copy of `doc/schemas/`; `_protocol.py` is hand-written; two tests fail if either drifts.

**D-21 Sync providers.** `none`, `delay[:ms]`, `fsync+delay[:ms]`, `mutagen:<session>`; the value is in milliseconds (1-10 000, default 50), unlike every other duration. The delay is awaited on the loop after the thread returns, never slept in a thread. Mutagen: debounced (200 ms) `mutagen sync flush`, binary from `ACTIO_MUTAGEN_BIN`; failures go to a `LogEvent`, never into protocol code. A bad value raises at `start()`. The stop flushes before it closes (the last writes must reach the shared tree), and the CLI's writing subcommands (`call`, `cmd`, `broadcast`) flush and close the provider before they return, so a write does not wait for someone else's flush; the read-only subcommands (`ls`, `diarium`, `validate`) write nothing and do not flush.

**D-22 Watch loss is fatal for own folders.** No retry, no re-arm. A lost own inbox (or a failed inbox scan) or `nuntium/` logs `watch lost <dir>: <error>` and calls `fail`. A lost destination watch abandons that exchange with a log line. A response that cannot be written during stop leaves the exchange unsettled with one log line naming its rid.

**D-23 Watcher.** One non-recursive observer per agent; events only wake subscribers; the audit tick covers events the observer never delivered and renamed folders (see Runtime model). `actio-ts` has no audit: each `fs.watch` event there triggers a scan and nothing polls.

**D-24 Announce order.** Every announcement (start, `enable`, `ping`, `fail`, stop) goes through `StatusPublisher.announce`: the `announce` line (`event_data: null`), then `nuntium/<id>.n.json`. The CLI `broadcast` writes no line.

**D-25 Attachments.** Items in, paths out. An item is a local path, `Attachment(name, bytes)` or `Attachment(name, callable returning bytes)` (sync or async, called once). Names are unique within an exchange and pass the containment rule (no `..`, `.` or empty segment, no backslash, no NUL; stricter than the schema, which forbids only a leading `/`); a violation, a path that is not a regular file, a failing generator or a caller cancellation refuses the call with `ValueError` before the envelope and removes what was written. At acceptance each listed request attachment must resolve (symlinks followed) to a regular file inside `forum`, else 109 and the handler is not called. The `on_attachments` callback runs between the response and the confirmation, with a `deadline` event set 15 s before the receiver's confirmation timeout (a warning) and at stop; a failure lands in `outcome.attachments_error` and the exchange confirms as usual. Duplicate names are refused; a response attachment stays valid until the confirmation. A callback still running past the grace is abandoned and its late return ignored. The layout `forum/<rid>.req/` and `forum/<rid>.res/` is the protocol's recommendation, taken as this tree's own (the protocol's lifecycle table says only "in `forum`"); with it every name is unique and each owner removes the folder it created.

**D-26, agent activity reports.** What an agent knows about work the protocol cannot see: its own busy flag, the optional `status.json` fields, and one running/queue pair per capability. The values are only inputs to the status the library builds; no report writes a file, so the library stays the only writer of `status.json`.

- *API.* `report(*, busy, msg, load, contention, tasks)`, `report_work(name, *, running, queue)` and the read-only `disabled` property. Every `report` keyword is keyword-only; `report_work`'s `name` is positional, its counts keyword-only. All three states exist: omit a keyword to leave the stored value, pass a value to set it, pass `None` to clear it (the key leaves `status.json`). `busy` has no clear — `None` is a `TypeError` — and is `False` until reported. `msg=''` and `tasks=[]` are values, written as `''` and `[]`, not clears. Both methods are plain functions, not coroutines: they store and then schedule. `report()` with no keyword is valid and still counts as a change.
- *Validate, then apply.* Every given field is checked in parameter order before any of them is applied; a rejection changes nothing. `TypeError` is a wrong type: a non-`bool` `busy`, a non-`str` `msg`, a `bool` or non-number `load`, a non-`bool` `contention`, `tasks` that is not a list or tuple, an item that is not a dict, `report_work`'s non-`str` name, and a `bool` or non-`int` count. `ValueError` is a bad value: a `msg` over `_REPORT_MAX_MSG` (1 000 code points) or not encodable as UTF-8, a non-finite `load` outside 0–100, over `_REPORT_MAX_TASKS` (100) tasks, a task the status schema item rule refuses, a non-finite task `progress`, a task `name`/`title`/`eta` not encodable as UTF-8, a task `capability` or a `report_work` name that is not registered, or a negative count. The task rule is `validate_status_task`'s `$ref` to `status.schema.json#/properties/tasks/items` on the shared registry, never a hand-written copy; its one-line reason comes from `reason()` and does not quote the value. Python's `bool`-is-an-`int`, JSON's `NaN`/`Inf` and lone surrogates are refused explicitly, because the schema cannot catch them here. The stored tasks are a deep copy of the caller's list, so later mutation of it changes nothing published.
- *Loop rule.* `_check_report_loop` runs while the agent is live, before anything is stored: another loop or no running loop raises `RuntimeError` naming `loop.call_soon_threadsafe`. Not live, there is no check — a synchronous caller may report before `start()` or after `stop()`, and the values are stored for the next start. No lock is added: everything runs on the agent's one loop, so that check is enough.
- *Busy and `capability_status`.* `_reported_busy()` is the reported busy or any reported `running > 0`; `_sync_busy` ORs it with the inbound and outbound counts and never leaves `inactive`/`error` (D-8). `_capability_status` iterates the registrations in registration order, so the first status lists every capability even when the receiver does not exist yet: `running` is the receiver's own count (0 before it exists) plus the reported running, and `queue` is the reported queue, 0 when never reported (D-7).
- *Publishing.* Every valid call sets `_report_dirty`; when not live it stores only, otherwise it schedules `_sync_busy` and arms one run-owned `actio.report` task. A busy/idle flip goes through `_sync_busy`/`_set_status` at once, with its diarium `status` line and `StatusEvent` (D-8). Every other change waits out `report_debounce`: `_debounced_report` sleeps, clears `run.report_task` so a change arriving during the write arms a fresh window, skips a stale run, a stopped run, `inactive` and a spent flag, and publishes through `_status_for` with **no** diarium line. There is no equality check: a repeated call is still a change. The status build spends the pending flag, so a heartbeat or `ping` carrying the values leaves a later debounced task nothing to publish; a failed write is one `report: <err>` `LogEvent`, the values stay stored and the next publish carries them. The publish also runs in `error` (the state stays `error`; no line), never out of it.
- *`inactive` carries no report.* A status built for `inactive` adds no reported field and no reported counts, and does not spend the pending flag. This holds for every report, including one made during the grace wait: C1 shows the library's own counters only, and the late report is kept for the next start's first status (D-9).
- *Lifecycle.* Reports made before `start()` are used by the first status, which may be `busy`; a report landing during the start's awaits is re-checked after the engines exist. Stop step 1 cancels and awaits the report task and clears the reports, so a caller's stop and the stop inside a restart both begin fresh (D-10); a failed start cancels the task but keeps the reports. A call made during the grace or after `stop()` belongs to the next start.
- *Enabled state.* `disabled` reads `_enabled_state`; `EnableEvent(enabled)` is emitted only when the flag really changed, after the spec is on disk, in a `finally` so the event and `disabled` agree even if that write failed, and before the re-announce. A start that cleared a disabled flag — a restart command or a caller's `stop()`/`start()` — emits `EnableEvent(True)` after its spec write; a repeated `enable` emits nothing. The event is observational and writes no diarium line.
- *Configuration.* `ActioConfig.report_debounce` defaults to 1.0 seconds and can be set by `ACTIO_REPORT_DEBOUNCE` (seconds) or a keyword; precedence is defaults < environment < keywords, and the same duration validation rejects a non-positive or non-finite value at `load_config()`.

### Protocol interpretations

Points where the protocol text leaves room and the code picks one reading.

- **`actio.json` and `nuntium.json`.** An agent never writes either. `actio.json` is team metadata: `scan` reads and validates it and reports a broken one as an ignored file. `nuntium.json` is the broadcast signal; the only writer is the CLI `broadcast`, a tool. The `nuntium/<id>.n.json` files are signals only: the agent reacts to the folder event and rescans the publications, never reading the signal's content (D-17).
- **Heartbeat.** The protocol asks for a status refresh at least every 90 s and on every change; the default interval is 30 s and a state change is written at once, not at the next tick. Health is derived from `datetime` on read and never written.
- **`timeout: 0`** means no timeout on both sides: the requestor arms no deadline and the receiver skips 108 (D-6, D-7).
- **Core-profile spec.** `security_support` is `[]`, `security_posture` is `trusted`, and there is no `security` key; a peer whose posture is not `trusted` is not callable.
- **Capability names** are unique per agent. The schema cannot see across the list, so `build_spec` refuses a duplicate in an own spec and `scan` ignores a peer's.
- **Cancellation response wait.** After the requestor writes its cancellation it waits for the response up to `cancel_wait_timeout`, which is how the protocol's "bounded by the requestor's timeout" is read; then the exchange is abandoned.
- **Cancellation.** A cancellation that arrives while work runs ends in the cancellation response whatever the handler then does; one that arrives after the response is only recorded and the exchange ends `cancelled` (the response is never rewritten).

## Coding rules

- All filesystem access goes through `_files.py` (`io_hop`). The only exceptions are the package-data read in `_validate.py` and the inode `stat` in `Watcher.subscribe`, which runs on the loop.
- Nothing sleeps: a pause is always an `await`. Never block the loop; user blocking work belongs to the user's own thread.
- Every wait has a bound (grace, handler cancel wait, watcher join, cancel wait, confirmation timeout, polling floors). A wait only the watcher can end is not a bound.
- Start long-lived tasks only with `Spawn`. A bare `create_task` is allowed only for a short waiter cancelled and gathered in `finally`, marked `# fan-out`.
- A caller's cancellation must not interrupt a protocol write sequence: run it as its own task and await it through `asyncio.shield` (exchange, settlement, publisher write, lifecycle step).
- The only `asyncio.Lock` is the publisher's. Never hold a lock, and never `await` protocol state transitions, across a user callback or handler; handlers run as their own tasks.
- Write order follows the protocol: items before the request; response once; `inreq` line before the archive deletions; `outreq` line before the confirmation; `inactive` status before its announce; and (D-24) the announce line before its file.
- Validate every document we write before writing it; a rejection is our bug and raises. Never raise for a peer's file: report it (D-15) and leave it in place.
- Write atomically: temp file `.<base>.<nonce>.tmp` in the agent's own folder, then `os.replace`. Use `dumps`/`loads` only (compact, UTF-8, no NaN).
- Classify inbox files by body key, never by name. Keep rejection reasons one line, built from path and schema, never from a peer's value.
- Remove by name and with `remove_empty_dir`; never list-and-delete in the forum or recurse into a folder we did not create.
- Late tasks must be harmless: capture the `_Run` and re-check it after each await that can outlive a stop.
- A step of the teardown never throws past the others: catch `Exception`, emit one `LogEvent`, continue.
- Durations are float seconds; protocol timestamps and deadlines use `config.clock`. The stop's own bounds use the loop's clock, so a frozen test clock cannot freeze them.
- The public surface is `__all__`; adding an export or changing a signature updates `tests/test_api.py` in the same change. `schemas/` changes only by copying from `doc/schemas/`.
- `mypy --strict` and `ruff` (100 columns) are part of the code; handlers and callbacks are typed through the aliases in `_types.py`.
- `scripts/code-rules.sh` (part of the standing check) greps what no linter does: the file-layer rule (outside `_files.py`, `_sync.py` and `_watch.py`: the builtin `open(`, the pathlib read/write methods, any `shutil` call, and any `os` call not in the script's allow-list of non-filesystem functions), the no-sleep rule, and the `create_task` markers.

## Testing rules

Layers (`tests/`, `unittest` only):

| Layer | Files | Purpose |
| --- | --- | --- |
| unit | `test_<module>.py` | One module with fakes (fake context and clock for the receiver; the publisher driven directly). May import private modules. |
| agent | `test_agent.py`, `test_report.py` | A live `ActioAgent` on a real watcher and temp tree: lifecycle, heartbeat, seams; the reported activity, its publishing and the enabled state (D-26). |
| e2e | `test_e2e.py` | Two live agents in one tree, public API only; asserts file order in the inbox, empty inbox after archive, valid diarium lines, attachments cleaned. |
| example, cli | `test_example.py`, `test_cli.py` | The echo agent as a child process; the CLI in-process. |
| vectors | `test_vectors.py`, `../actio-common/vectors/<kind>/{valid,invalid}` | The shared schema vectors for the ten kinds; every reason is one line, at most 200 characters, quotes no value. |
| drift | `test_protocol_drift.py`, `test_schemas_pin.py` | `_protocol.py` against the schemas (with negative controls); `schemas/` byte-identical to `../doc/schemas/`. |
| api | `test_api.py` | The public surface is pinned. |
```bash
uv sync
uv run ruff format --check src tests examples
uv run ruff check src tests examples
uv run mypy src            # config also lists tests
bash scripts/code-rules.sh # the coding rules no linter checks
uv run python -X dev -W error -m unittest discover -s tests
uv run python -X dev -W error -m unittest discover -s tests -p 'test_receiver.py'   # one file
```

- Interpreter noise is a failure: `Exception ignored`, `was never awaited`, `RuntimeWarning` or `ResourceWarning` in the output makes a green run red.
- Base class `helpers.ActioTestCase` fails a test that leaves a task or thread armed after the agent's stop (`no_leftovers`). Threads are compared by identity; the two pools' idle workers are excluded. The same cleanup fails a test for a root the test itself entered and left behind: `actio_tree` records every root the process enters and `asyncSetUp` marks the position, so a root that exists once its tree has exited was recreated by an agent whose writes ran after the removal, or never removed; the cleanup removes what it names, so one leak does not fail every later test. Only this process's roots are judged, so the shared temp dir's other tenants (the suite runs in parallel copies) are nobody's business.
- Roots are `helpers.actio_tree()` temp folders, entered with `enterContext` so the stop's last writes land before cleanup. Tests never touch `$HOME/.actio`.
- Every wait is bounded and named: `helpers.until(what, predicate, bound)` and `helpers.bounded(waiter, bound, what)`. A test that can hang must fail inside its bound, not at the runner's.
- Timeouts are generous: watchdog latency varies and the suite runs many copies in parallel. Inject a fake `clock` only where the test is about time; e2e uses the real one.
- Assert file appearance order with `InboxRecorder` (inotify, Linux only), never by polling; count publishes of `status.json` with `MovedToCounter` (inotify on `IN_MOVED_TO`), never by mtime — whole-second `datetime`s and coarse mtimes race. Assert disappearances on disk.
- Assert protocol outcomes: files, `final_status`, codes, reason strings that D-15 defines, kind words. Interop compares fields, never byte-for-byte trees (key order is not protocol).
- Do not test implementation details the code may change: task names, internal tables (`_exchanges`, `_markers`), number of thread hops, which pool ran a call, wording of non-protocol log messages, relative order of independent events.
- A new behaviour that touches a rule in this file gets a test at the lowest layer that can fail for it; ordering rules (line before file, items before envelope) get an agent or e2e test.
- Tests cite the protocol section or a D-id, never a process id.
- The chaos run (`scripts/chaos.py`, outside the unit suite) is the stress driver for the outbound
  lane: seeded random cancels, restarts mid-request and inbox removals, every wait bounded, the
  ledger and the no-leftover checks after every round. Two generators derive from the seed (the
  round actions and the handler's sleeps draw from their own), so a seed fixes the round sequence
  and the run logs each round's action for comparison. Run `uv run python scripts/chaos.py
  [--seed N] [--rounds N] [--duration S]` from `actio-py/`; exit 0 is a pass, 1 a failure with the
  round's report. It is not part of the standing checks: run it when the outbound lane changes.

## Known gaps

- Security profile: no signing, encryption, `issuer_sign`; `security_posture` other than `trusted` makes a peer not callable; `signature` is always `null`; codes 200-299 are never produced; zero-trust issuer rules are unreachable.
- Encrypted (base64) bodies are ignored with a reason; none are produced (D-14).
- Acceptance code 104 is not implemented; no queueing at `max_parallel` (107 refuses). `capability_status.queue` is the backlog the capability reported with `report_work` (D-26), and `0` when it never reported; it is not a queue this library keeps.
- The requestor's cancellation is always `force: false`.
- Transports other than the folder tree; no daemon, no signal handling (the example does that).
- Capability `pattern` keywords are evaluated by Python `re`, not JavaScript regex.
- The schema-pin and vector tests need sibling checkouts (`../doc`, `../actio-common`); the e2e suite needs Linux inotify.
