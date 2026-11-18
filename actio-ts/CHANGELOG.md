# Changelog

Format: keep-a-changelog style. The package implements **Actio protocol v0.1, core conformance profile**;
the protocol revision is fixed by the SHA-256 of the source schemas, listed per release (the full digests
are in the header of `src/generated/schemas.ts`).

## [Unreleased] — D-25 attachments round + upstream fixes

### Added

- **D-25 attachments** (the worker brief `orchestra/oracle/D25-attachments.md`):
  - `request()` `attachments` now takes **items**: a bare local path, `{ path, name? }`, or
    `{ name, data }` with `data` as bytes or a sync/async generator (I1). Items are written to
    `forum/<rid>.req/<name>` *before* the request envelope, which lists those paths (I3); a refused item
    (bad/duplicate name, missing file, failing generator) removes everything the call wrote and rejects
    locally, before the envelope exists (I4). The containment rule (no `..`/`.`/empty segments, no
    absolute, no `\`, no NUL) is one shared function (I2/C1).
  - The receiver answers a request whose listed attachments are not regular files in `forum` with the
    error code **109** `attachment_unavailable` before any work starts (H1); the handler context gains
    `attachmentPaths` (forum-resolved absolute paths, H2) and `publishAttachment(item)` (I5) writes to
    `forum/<rid>.res/<name>`, refusing containment-breaking and duplicate names; the archive deletes the
    `<rid>.res/` folder with its files, also for cancelled and errored exchanges (C3); completion and
    give-up delete the `<rid>.req/` folder with its files (B5/C2). Two concurrent publishes of the same
    name in one exchange: one wins, the other is refused (the name is reserved before the first await).
  - `request()` gains `onAttachments(paths, { rid, names, signal })`, awaited **strictly before** the
    confirmation (A2): no cutoff, but `signal` fires at `response.ts + confirmTimeout − 15 s`
    (`ATTACHMENTS_DEADLINE_MARGIN_MS`, a constant, A3) and a `stop()` fires it immediately (A6); a
    failing callback is isolated in `outcome.attachmentsError` (A4); `outcome.attachments` lists what the
    captured response listed (A7). `copyAttachmentsTo(dir)` is the ready callback (A8).
  - `restart` delay is clamped to 0…60 s (B1, `clampRestartDelay` / `RESTART_DELAY_MAX_SECONDS`).
  - New public exports: `AttachmentItem`, `AttachmentsCallback`, `AttachmentsInfo`,
    `copyAttachmentsTo`, `ATTACHMENTS_DEADLINE_MARGIN_MS`, `clampRestartDelay`,
    `RESTART_DELAY_MAX_SECONDS`.

### Changed

- **Breaking**: `attachments` on `request()` is now `AttachmentItem[]` (was a list of file paths);
  `CapabilityContext.publishAttachment` is now `(item: AttachmentItem) => Promise<string>` (was
  `(name, data)`); attachment names in envelopes are `<rid>.req/<name>` / `<rid>.res/<name>` (were bare
  basenames in `forum`); `CapabilityContext` gains `attachmentPaths`; `RequestOutcome` gains
  `attachments` and `attachmentsError`; `ActioError` now requires an integer `code ≥ 1000` at
  construction (the old string-message form is a type error).
- **Announce order (B2, workflow D2)**: the diarium `announce` line is appended **before** the announce
  file (was after).
- **`stop()` (A1/A2/A5, lane C)**: after the code-300 responses, the receiver waits at most one second
  for the confirmation (or cancellation) of every answered exchange before archiving — a 300 confirmed in
  the window ends `confirmed`, not `completed`; every stop step is guarded (a failing step is logged, the
  rest still run, `inactive` is written whatever happened); the requestor's `stop()` fires a running
  attachments callback's deadline signal and waits at most `stopGrace` for in-flight completions. One
  owner per exchange, decided once: a `complete()` whose callback returned commits (`ex.committed`) and
  owns the exchange to the end, so a callback that returns within the bound confirms as usual; the stop
  takes only what nobody owns (neither `done` nor `committed`) and abandons it at the bound — `outreq`
  `abandoned`, the C2 cleanup, NO confirmation, the call resolves `abandoned` keeping the captured
  response and attachments — then runs the committed-I/O wait, so a stopped agent writes nothing after
  `stop()` returns, and a callback that ignores its signal cannot make the stop wait past the bound (its
  late return is ignored) (A6, R4-1, rework 2: the R4-9 double-record race and the R4-10
  abandon-within-the-bound behaviour are closed; R4-11: the committed-I/O wait is now asserted by the
  row that holds the diarium gate past the bound; R4-12: a response captured while an abandon is in
  flight does not run the callback at all — the pre-callback `ex.done || ex.stoppedOut` check;
  R4-13/R4-14: from step 4 of the stop on, the requestor refuses new `request()` calls with
  `ActioCallError` ("the agent is stopping") — before a byte is written — and a request whose items
  are still being written when the stop starts ends `abandoned` with no tracked exchange and no
  watcher; a handler's request started during the grace (step 2) is confirmed as usual (the p6 shape
  is closed, so the old Y1 mutant is unreachable); R4-16: commands are refused the same way from
  step 4 on, and a command whose envelope write was already running keeps its envelope and its
  `outreq` sent line).
- **Strict UTF-8 (B4)**: protocol files are read with a fatal UTF-8 decoder (RFC 8259 §8.1); a `.json`
  inbox file with an invalid byte is ignored (one log line, stays in the inbox) instead of being
  decoded-and-repaired by `readFile(…, "utf8")`.
- **CLI entry point (A3)**: `src/cli.ts` resolves a symlinked `argv[1]` to its real path before the
  entry-point comparison — the CLI no longer exits 0 silently when started through a symlink.

### Fixed

- The attachments deadline timer no longer overflows `setTimeout`'s 32-bit delay limit (a far-future
  deadline is clamped to 2 147 483 647 ms; the stop path fires the signal in any case).

### Tests

- New: `test/unit/attachments.test.ts` (11), `test/unit/requestor-attachments.test.ts` (12),
  `test/unit/receiver-attachments.test.ts` (10), `test/e2e/attachments.e2e.test.ts` (5, incl. the full
  round trip, the D-17 109, the B4 malformed-UTF-8 inbox, the B1 clamp table, the A3 symlink). Existing
  suites updated to the D-25 layout (E16, E9, E12, the receiver B5/A4 rows).
- Known environment failure (not code): `unit:status` *a rejecting tick surfaces to the process* fails
  under this machine's bun node-compat (pending timers are dropped after an unhandled rejection); it
  passes on real Node.

## 0.1.0 — 2026-11-13

First publishable release.

- **Protocol**: v0.1 core profile — `security_support: []`, `security_posture: "trusted"`,
  `signature: null`. The cryptographic layer of the protocol is *unspecified upstream*
  (`doc/actio_protocol.md` §Security); envelopes are unsigned and unauthenticated.
- **Self-contained artifact**: the 11 protocol schemas are embedded verbatim in
  `src/generated/schemas.ts` (validator input at runtime), and `src/generated/` is now **committed** — a
  published package cannot regenerate it, since the generator reads `../doc/schemas/` and needs
  devDependencies. `npm run gen:check` gates drift in the monorepo.
- **Entry point**: compiled `dist/` (ESM + `.d.ts`, **no maps** — `build` starts with `rm -rf dist`, and the
  tarball carries code, types and source rather than three copies of each) via `npm run build`.
  `src/` ships as source for tools that load TypeScript.
- **Revision of record** — SHA-256 (first 12 hex) of each source schema in `doc/schemas/`:
  `actio` `42878a1f7f68` · `announce` `2691e326edf2` · `cancellation` `cd52565378d6` ·
  `common` `d63b38915805` · `confirmation` `a4c32d859e58` · `diarium` `6dec1d475331` ·
  `error` `640695f68cb6` · `request` `41b9fe26797c` · `response` `3dbb69404d03` ·
  `spec` `51106bc814c3` · `status` `cdc840b01e5b`
- **Release gate**: `npm run check:publish` = `gen:check` → typecheck → the full suite (330 tests) → the
  independent black-box run (19/19) → build → `scripts/pack-smoke.mjs`, which installs the packed tarball
  into a temp directory with `--omit=dev` and drives it from plain Node.
- **Release pipeline**: `.github/workflows/publish-actio-ts.yml` — pushing the tag `actio-ts/v<version>`
  (a per-package namespace: a repo-wide `v*` publishes nothing in this monorepo) re-runs that gate on Node
  22 and 24 and publishes with provenance — through npm **trusted publishing** (OIDC, no stored token)
  once the package has a publisher configured, and with a granular token only for the first release, since
  direct token publishing ends in January 2027. The job refuses if the tag does not match `package.json`.
- **Documentation split**: `README.md` addresses users of the package (install, the API, configuration,
  what the draft does not give you); `internals.md` addresses readers of the code — the module map, the
  lifecycle, the four lanes, the decisions D-1…D-22 with D-20 superseded (generated code is committed, not
  rebuilt), the implementation rules, the tests and the release pipeline.
