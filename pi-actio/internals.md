# pi-actio — how it works inside

For anyone reading or changing this extension's code: the module map, the lifecycle, what each Pi hook is
used for, the decisions behind the behaviour, and how to run the tests and the package. If you are **using**
the extension, read [`README.md`](README.md) instead. The protocol itself is not implemented here at all —
read [`actio-ts/internals.md`](https://github.com/ludiazv/actio/blob/master/actio-ts/internals.md) and
[the protocol](https://github.com/ludiazv/actio/blob/master/doc/actio_protocol.md).

Every statement below names the file it comes from. The code and its tests are the specification; this
document is the map to them.

## 1. The shape of the code

Ten source modules, about 1 590 lines, eight test files, a fake model provider, and an end-to-end smoke run.

```
src/index.ts      125  the extension entry: config, the tool, the command, the prompt service, the reported work, the lifecycle
src/config.ts     156  one JSON file: its schema, defaults, the computed agent id (D-1…D-5, D-22, D-24, D-27)
src/team.ts       198  the ActioAgent wrapper: lifecycle, the team view without this agent, calls with history, following the agent (D-27)
src/tool.ts        67  the single `actio` tool: list-team, info, call — three commands, nothing else
src/format.ts     132  rendering of tool results: Markdown for humans, JSON for `json: true`; the team-change notice (D-20, D-25, D-27)
src/activity.ts    96  the reported work: the only module that calls `report` and `reportWork` (D-23, actio-ts D-26)
src/prompt.ts     406  the prompt service: four capabilities, the queue, the compaction interplay, the clean-context cut (D-22)
src/compaction.ts  94  compaction summaries at the configured thinking level (D-24)
src/history.ts     67  in-memory records of what this session did and received, plus change listeners (D-19)
src/explorer.ts   248  the /actio overlay: the team, the outgoing calls, the received prompt requests
```

Imports from outside the package, in full:

| Specifier | Used by | Where it comes from at runtime |
| --- | --- | --- |
| `actio-ts` | `activity.ts`, `format.ts`, `prompt.ts`, `team.ts` | our one real dependency (`dependencies`) |
| `@earendil-works/pi-coding-agent` | `compaction.ts`, `config.ts`, `explorer.ts`, `index.ts`, `prompt.ts`, `tool.ts` | the host, aliased by Pi's loader |
| `@earendil-works/pi-tui` | `explorer.ts` | the host, aliased by Pi's loader |
| `@earendil-works/pi-ai` | `compaction.ts`, `tool.ts` | the host, aliased by Pi's loader |
| `typebox`, `typebox/value` | `config.ts`, `tool.ts` | the host, aliased by Pi's loader |

Two rules follow from that table. The host-provided packages are declared in `peerDependencies` with `"*"`
and never in `dependencies`: Pi *"suppresses automatic peer installation"*, and a physical copy of them
*"can bypass Pi's extension module mapping in compiled ESM and create duplicate classes, registries, and
initialization work"*, which Pi reports as an extension warning. And this package holds **no protocol
logic**: it never reads or writes the actio root, it only calls the `actio-ts` package entry.

`test/faux.ts` is a fake **model provider**: pi's own faux core behind `pi.registerProvider("faux", …)`, so
`npm run smoke` drives the extension inside real pi with no LLM call. The unit tests need no pi at all: each
builds the `ExtensionAPI` and `ExtensionContext` surface it uses as a recording stub (`makePi` and `makeCtx` in
`test/prompt.test.ts`, `test/activity.test.ts`, `test/compaction.test.ts`). Everything but the smoke run is
testable without a terminal.

## 2. Entry and lifecycle (`index.ts`)

The default export receives `ExtensionAPI` and does, in order:

1. `loadConfig()`; an invalid file applies D-2 and a `disabled` file returns — **nothing is registered**, not
   even the command (D-3).
2. Register the `actio` tool and the `/actio` command (registration is cheap; the agent is not started yet).
3. Build `Team`, `History`, `Activity` (D-23), and `PromptService` when `exposePrompt` is on — the service
   gets `config.cleanContext` — and register the four prompt capabilities **before** `start()`.
4. `team.onChange(…)`: notify the pi user of what the team did to this agent — a disable, an enable, a stop,
   a restart (D-27). Registered whatever `reportActivity` says, and the text comes from `teamChangeNotice`
   (§4, §5).
5. `session_start`: bind the latest `ctx`, then `await team.start()`; a failure is notified and the tool then
   answers "actio agent is not running" (D-7).
6. The activity hooks and `registerCompaction(pi, config)` (§6): `agent_start`, `agent_settled`,
   `session_before_compact`, `session_compact`, `session_compact_failed`.
7. `session_shutdown`: `team.stop()` → `agent.stop({ force: true })` — quitting must never wait out actio-ts's
   30 s grace period. In-flight inbound requests are answered `300`, outbound ones are abandoned (D-7).

The prompt service registers its own hooks in its constructor (`agent_end`, `agent_settled`, `context`,
`turn_end`), so its state and its handlers are built together.

`ctx` is re-bound on every `session_start` because Pi hands a fresh context per session; the handlers close
over a mutable cell, not over the first context.

### The Pi hooks, and what each is used for

| Hook | Registered by | Used for |
| --- | --- | --- |
| `session_start` | `index.ts` | re-bind `ctx`, `prompt.bind(ctx)`, `team.start()` (D-7) |
| `session_shutdown` | `index.ts` | `team.stop()` (D-7) |
| `agent_start` | `index.ts` | `activity.setRun(true)`: busy for a run whoever started it (D-23) |
| `agent_settled` | `index.ts`, `prompt.ts` | busy off (D-23); the running prompts become `done`, and the queue or the deferred compaction runs (D-14, D-16) |
| `agent_end` | `prompt.ts` | the run's last assistant text, kept as the answer (D-14) |
| `context` | `prompt.ts` | the clean-context filter, only while a cut is pending (D-22) |
| `turn_end` | `prompt.ts` | the clean-context boundary, once (D-22) |
| `session_before_compact` | `index.ts` (busy) and `compaction.ts` (the level, only when `compactThinking` is set) | D-23, D-24 |
| `session_compact`, `session_compact_failed` | `index.ts` | busy off: Pi closes every compaction that opened with one of the two (D-23) |

What the code relies on Pi 1.4/1.5 to do, hook by hook — each of these is load-bearing, and all of them are
pinned by a test or a smoke step:

- **`turn_end`** fires for every turn of a run that started, an aborted run included, and its result may carry
  `entries`. A `compaction` draft — `{ type: "compaction", summary, firstKeptEntryId }` — is written to the
  session exactly as Pi's own compaction is, so from then on Pi builds the context from that cut.
- **`context`** hands over the messages about to be sent and may answer with a shorter list. In that list a
  compaction entry is a `compactionSummary` message; only on the way to the provider does it become a **user**
  message carrying Pi's summary prefix (`core/messages.js`). The handler counts `role: "user"` messages and keeps
  from the n-th last one, n being the number of user entries after the mark (§6) — so the summary of an earlier
  cut is never counted, and it is dropped along with everything else before the cut.
- **`session_before_compact`** fires for the manual, threshold and overflow paths, and Pi keeps the **last**
  handler result that is not `undefined` — with a second compaction extension loaded, the extension order
  decides. It does **not** fire when Pi has nothing to prepare ("Nothing to compact (session too small)"), but
  `session_compact_failed` does; that is why busy is cleared on the two closing events and not on the opening
  one.
- Pi's own summary takes the **session's** thinking level, and sends `reasoning` to a model only when that
  model is registered with `reasoning: true`.

## 3. Configuration (`config.ts`)

One file: `join(getAgentDir(), "actio.json")` (D-1). The original requirements wrote
`${PI_CODING_AGENT_DIR}/angent/actio.json`; that is read as the agent dir itself, because
`PI_CODING_AGENT_DIR` *is* that directory.

- The shape is a TypeBox schema check, not a `Cast` swallow: an unknown key, a wrong type, or an id
  outside `^[a-zA-Z0-9_-]{1,32}$` throws an error that **names the path** (D-2). With
  `additionalProperties: false`, a typo in a key means a dead extension rather than a silent default — which
  is why the README spells all eleven keys out.
- The config is **stricter than the protocol in one place**: `namespaces` is `string[]` here, while the
  protocol's `spec.schema.json` allows `null` items (`"*"` means all namespaces). Writing
  `"namespaces": [null]` in `actio.json` is a D-2 file, even though it would be a legal spec.
- `acceptCommands` (D-27): the ids allowed to send this agent the protocol commands, with `acceptPrompt`'s id
  pattern and the same D-2 error. Its default `[]` means **nobody** — the opposite of `acceptPrompt`, whose `[]`
  means every agent on the team (actio-ts discovery rule 5.1 and `receiver.acceptCommand`, both of which read an
  empty list as nobody). `Team` hands the list to `ActioAgent` as `acceptsCommandsFrom`; the four built-in
  commands are actio-ts's, so a listed id gets all four and the extension cannot narrow that.
- A missing file, an empty file, or a partial file are all valid and mean defaults.
- `disabled: true` is the fully-off switch (D-3); it takes effect on `/reload`, like every config change,
  because the file is read as the extension loads.
- The default `agentId` (D-4): cwd basename, characters outside `[a-zA-Z0-9_-]` → `_`, cut to 27, plus `-`
  and 4 random hex characters, so it fits the protocol's 32-character limit. It is cached per process and cwd
  on `globalThis[Symbol.for("pi-actio.agentIds")]`, so `/reload`, `/new` and `/fork` keep it while two pi
  processes in one folder differ.
- `actioDir` (D-5): when present, a leading `~/` is expanded and the value becomes `config.root`; when
  absent, `root` is not passed at all, so actio-ts applies `$ACTIO_DIR` or `~/.actio`. Same for `namespaces`.
- `cleanContext` (D-22): a boolean, default **`false`**, and the meaning of an absent `clean_context` parameter
  (§6). It is also the `default` annotation published in the `prompt` schema, so a peer learns it from `info`.
- `compactThinking` (D-24): optional, one of Pi's seven thinking levels (`off`, `minimal`, `low`, `medium`,
  `high`, `xhigh`, `max`); any other value is a D-2 file. Absent, no `session_before_compact` handler is
  registered at all and compaction is exactly Pi's. Pi calls that union `ThinkingLevel`
  (`pi-agent-core/dist/types.d.ts:300`) but its extension API does not re-export it, so `config.ts` writes the
  seven members out and the schema matches them.

## 4. The team view (`team.ts`)

`Team` owns the `ActioAgent`. `acceptsCommandsFrom: config.acceptCommands`: the pi agent takes protocol
commands only from the ids in `acceptCommands`, and `[]` means nobody (D-6 as amended by D-27). `agmen()` is
filtered to drop our own id (D-8), so the model can never prompt its own session.

**`Team` follows the agent (D-27).** actio-ts has no event for an incoming command. What it fans out is
`{ event: "status", state }` on each change of state, and `{ event: "enable", enabled }` after a real change of
the `disabled` flag — the `enable` event is actio-ts D-26, and it is live only, with no diarium line. The
constructor subscribes to that stream (`team.ts:47`) and reads it (`followAgent`, `team.ts:106-124`):

- an `inactive` while `running()` is true and `Team.stop()` is not in flight → `running()` becomes false and the
  listener gets `stopped`;
- a state other than `inactive` while `running()` is false and no `Team.start()` is in flight → `running()`
  becomes true and the listener gets `restarted`: that is a team `restart` coming back, and a restart therefore
  arrives as `stopped` then `restarted`, because nothing tells them apart at the `inactive`;
- `{ event: "enable", enabled }` → `enabled` or `disabled`;
- `Team.start()` and `Team.stop()` notify nothing: a session shutdown is not a stop by the team (D-7). The
  `stopping` flag (`team.ts:113`) is what tells the two apart.

`onChange(listener)` keeps **one** listener — a second call replaces it — and a listener that throws is caught
(`team.ts:128-135`), because actio-ts's `emit` does not: a notification must never break the agent's own event
fan-out. `index.ts:55-58` wires it to `ctx.ui.notify` with the text of `teamChangeNotice` (`format.ts:9-19`),
always, whatever `reportActivity` says.

`Team.stop()` asks the agent to stop **whenever it has been started**, even when the team already stopped it
(`team.ts:88-91`): a team `restart` may be waiting out its delay, and the caller's `stop` cancels it (actio-ts
D-10), so a session that shuts down **during that delay** does not have its agent come back. A shutdown that
lands in the restart's *start* phase is not covered: actio-ts releases the pending restart just before it starts
again (`agent.ts:883`), so there is nothing left to cancel, and the new run's heartbeat survives the stop.

`list-team` calls `agent.refresh()` for a full scan (D-9); `info`, `call` and the Explorer read the current
view, which actio-ts keeps fresh on every nuntium event.

`startCall` runs only after D-10 passes, and each outcome of `agent.request` closes the history record
(D-19): `confirmed`; or `confirmed` with `{ code, error }` when `response.error === true`; or `cancelled` /
`abandoned`; or `failed` with the message. A `confirmed` record with `error` set is a peer's error answer and
is displayed as `error <code>`.

## 5. The tool (`tool.ts`, `format.ts`)

One tool, three commands. Before anything is written (D-10):

1. `target` matches `^([^/]+)/(.+)$`;
2. the agent is in the view;
3. the capability is in `view.capabilities`;
4. `checkParams(capability, params ?? null)` returns no error.

Each failure throws a tool error that names the next step (`use info <id>`). Then
`agent.request(id, name, params ?? null, { timeout: 0, signal })` — the signal is Pi's, so Escape cancels.

A peer's error answer is a **normal** tool result (D-11): it is the peer's answer. Only a local failure
throws. `format.ts` renders every result as Markdown, or as `JSON.stringify(value, null, 2)` of the same
shape when `json: true` (D-20). Everything the tool prints is a peer's answer rendered as text or JSON: nothing is invented here.

`info` also shows what a peer **reported about its own work** (D-25, actio-ts D-26) — the fields that peer wrote
with `report`/`reportWork`, read from `view.status`:

- **JSON:** `capability_status` always (the protocol's own key, an array of `{ name, running, queue }`), plus
  `contention` and `msg` when that peer set them.
- **Markdown:** one `Work:` line after the `Status:` line, its parts joined with ` · `: each capability with
  `running` or `queue` non-zero as `<name> <n> running, <m> queued`, then `msg: <text>`, then `contention` —
  and only when it is true. No line at all when there is nothing to show, so a quiet peer reads as it always
  did.

`list-team` shows none of it: the numbers belong to `info`, which is the call a caller already makes.

## 6. The prompt service (`prompt.ts`) and the compaction level (`compaction.ts`)

Four capabilities, each with `accepts_from` from `acceptPrompt`, omitted when empty (D-17 — absent and empty
both mean *every agent* in the protocol). Parameters and results are validated by the protocol; the shapes are
in the README's table and in `test/prompt.test.ts`. `PID` is `{ type: "string", pattern: "^[0-9a-f]{8}$" }`.

- **Ids** (D-12): `randomBytes(4)` → 8 lower-case hex, redrawn on a collision with a live id.
- **States** (D-13): `queued`, `running`, `done`. `retrieve` of `done` returns the answer and **forgets** the
  id; `cancel` forgets it in any state; an unknown id in either is `ActioError(1000, "unknown prompt_id …")`.
- **When a prompt is sent** (D-14): busy means `ctx === undefined || !ctx.isIdle() || running.size > 0 ||
  compacting` — an unbound `ctx` counts as busy, because before the first `session_start` there is no session to
  send into or cut. Pi reports idle for a moment after accepting a prompt, hence the `running.size` term. Not
  busy → send now. Busy and `asap` and not compacting → `deliverAs: "steer"`. Otherwise → `queued`, FIFO. On
  `agent_settled`, every `running` prompt becomes `done` with the last `agent_end` answer (empty string after an
  abort), and the next queued prompt goes if idle. A steered prompt shares its run's answer, including a run the
  local user started.
- **Cancel** (D-15): forget the id and `ctx.abort()`, which ends the whole run, so another prompt riding it
  ends with the partial answer. A cancel never clears a pending clean-context cut.
- **`compact`** (D-16): `ctx.compact({ onComplete, onError })` and answer `null` whatever happens. While busy it
  sets `compactPending` and answers immediately; on `agent_settled` it starts the pending compaction *instead
  of* `sendNext()`. `compacting` counts as busy, so an `asap` prompt arriving mid-compaction is queued rather
  than steered — steering into a run that will not reach the model would silently lose it. The completion
  callback **runs once**: Pi also calls `onError` when `onComplete` throws, so it returns at once if the flag is
  already cleared, then calls `sendNext()` only when `!busy()`. A `compact` arriving *while compacting* answers
  `null` and sets nothing: the compaction in flight covers it.

Handlers never notify. Only the `index.ts` history subscription does (D-18).

### `clean_context`, and the cut (D-22)

`prompt` takes `clean_context?: boolean`, published with `default: <cleanContext>` so that a peer reading `info`
learns what an absent one means; the protocol's parameter check ignores `default`. The flag used is the
parameter, else `cleanContext` from `actio.json` — except that `asap: true` with the parameter absent is
`false`, because the default applies only to a prompt that can honour it. The flag is stored on the entry, so a
prompt queued while busy is still clean when the settle sends it.

- **`asap: true` with `clean_context: true` is refused** with `ActioError(1001, "clean_context cannot be
  combined with asap")`, whatever the session's state: before an id is drawn, before anything queues, recorded
  in the history as `error 1001`. A steered prompt joins a run that is already going, so it cannot start clean,
  and a rule that does not depend on timing is one a caller can rely on.
- **The cut is a session boundary, not only a filter.** At the **send** — never while queued — `markCut()`
  records the entry last on `ctx.sessionManager.getBranch()`; the prompt's own user entry follows it. While that
  mark is pending, the `context` handler answers with the messages from the n-th last user message onwards, n
  being the number of user entries after the mark: the model sees this prompt and nothing before it, and a
  prompt steered in before the first model call lands after the cut and is kept.
- **The first `turn_end` that finds the prompt's entry writes it**: `{ entries: [{ type: "compaction", summary:
  CUT_SUMMARY, firstKeptEntryId }] }`, `firstKeptEntryId` being the first user entry after the mark, found by
  order and never by text. `CUT_SUMMARY` is `"The earlier conversation was cleared for a new prompt."`. That
  `turn_end`, and only it, clears the mark — so the boundary lands at the next `turn_end` of any run, whichever
  run it is and whatever its outcome: a clean prompt cancelled, aborted or errored before its first `turn_end`
  still cuts, and a later `clean_context: false` prompt never sees what came before it. If the entry is not on
  the branch yet, the handler answers nothing and the mark stays pending.
- **Only the prompt service cuts.** A run the local user starts is neither filtered nor cut. `/reload` loses a
  pending mark with the rest of the service's state (D-19). A cut is not a compaction for D-16: no summary call,
  no callback, and the level of D-24 does not apply to it.

What the boundary buys that a filter alone would not: the token estimate is the context after the cut, so a
threshold compaction never fires for messages the model was never sent; a later compaction summarizes only what
came after the last cut, never an unrelated task; and `clean_context: false` means something precise — since the
last cut.

### What the agent reports (`activity.ts`, D-23)

`Activity` is the **only** module that calls `report` or `reportWork` (actio-ts D-26), and actio-ts has no
equality check — every call counts as a change and republishes — so it reports only a flip or a change:

- `report({ busy })` when busy flips, where busy is *a Pi run* (`agent_start` to `agent_settled`, whoever
  started it), *a compaction* (`session_before_compact` to `session_compact`/`session_compact_failed`), *a
  running prompt*, or *the service's own deferred compaction*. Busy is reported whether or not `exposePrompt`
  is on: an agent without the prompt service is still busy while its user runs it. That last input exists
  because Pi's `session_before_compact` fires later than the deferral, and not at all for a compaction with
  nothing to prepare.
- `reportWork("prompt", { running, queue })` with the prompt service on, after each transition: a prompt
  accepted, one sent from the queue, the settle that ends the running ones, a cancel, and the start and the end
  of the deferred compaction. `running` counts **prompts only** — a deferred compaction holds busy, it does not
  claim a prompt that is not running.
- `report({ msg: "prompt <id> from <src>" })` naming the oldest running prompt, `null` when none runs. A run the
  local user typed sets no `msg`. The text names the sender, never the content: `msg` is public to the team.
- Every call goes through one `safely`: actio-ts D-26 throws on bad input, and a report must never break the
  work it describes — the capability that triggered it answers exactly as it would have. A `report` or
  `reportWork` the installed actio-ts does not have at all is the same error, dropped the same way (§11).

Before `start()` and after a failed start the calls still go to the agent, which keeps them for the next start
(actio-ts D-26); `stop()` clears them. Nothing here consults the protocol's *enabled* state.

### Compaction at the configured level (`compaction.ts`, D-24)

With `compactThinking` unset nothing is registered and compaction is exactly Pi's. With it set, one
`session_before_compact` handler runs Pi's own `compact()` — Pi's summary prompt, split-turn handling, file
lists and `firstKeptEntryId` — with only the level replaced, and answers `{ compaction: result }`. The session's
own thinking level is untouched, and the handler never calls `ctx.abort()`: that deadlocks the run the
compaction belongs to.

- It answers `undefined` — Pi's default summary, at the session level and with Pi's retries — for no model, for
  a **virtual (routed)** model (`ctx.model.api === "pi-virtual"`; Pi resolves the route inside its own
  summarization auth, where an extension cannot follow), for an auth lookup that is not `ok`, and for any
  failure of the summary itself. A compaction that fails at overflow breaks the turn, so a second, dearer
  summary is the better failure.
- An **abort is not a failure**: with `event.signal.aborted` the handler rethrows, and Pi reports the
  cancellation.
- The request model is the catalogue's with the registry's `baseUrl` over it, deleted headers (`null` from
  `getApiKeyAndHeaders`) are dropped, and the stream function is `ctx.modelRegistry.streamSimple`: Pi's global
  registry does not know a provider that an extension registered, so without it the summary cannot reach one.
  The call carries no retry policy — `ctx` exposes none — which is what makes the fallback above worth having.
- A model registered with `reasoning: false` ignores the level: Pi sends `reasoning` only to a reasoning model.
  The switch for those is model configuration (`samplingParams`, `samplingParamsByThinkingLevel`,
  `thinkingLevelMap`), not something this extension sets. The README says the same.
- Pi keeps the **last** non-`undefined` `session_before_compact` result, so with another compaction extension
  loaded the extension order decides. A limit, not handled.

## 7. History (`history.ts`) and notifications (D-18)

In memory, per runtime: outgoing calls (including in-flight ones) and received prompt-service requests.
Lost on `/reload` — which is what *live sessions* means. No cap, on purpose. `onChange` is how the Explorer
re-renders without a timer.

`PromptRecord.outcome` is one of `prompt` → `running` / `queued` / `error 1001`, `cancel` → `cancelled`,
`retrieve` → the status it returned, `compact` → `compact`, and `error 1000` for an unknown id in either of the
last two (D-18, D-22).

`reportActivity: true` notifies the pi user with `ctx.ui.notify(…, "info")`: `actio: <src> → <capability>
[<prompt_id>]` per received request, and `actio: <target> → <finalStatus or code>` once a call leaves
`in-flight`. A `retrieve` that polls a still-running prompt is recorded but silent. No protocol effect.

The four team-change notices (D-27, §4) are not part of that: they are always on, whatever `reportActivity`
says, their text is `teamChangeNotice` in `format.ts`, and nothing about them is recorded in the history.

## 8. The Explorer (`explorer.ts`)

A Pi overlay with three tabs (`Team`, `Calls`, `Prompts`) and keys `tab`, `↑↓`, `r`, `esc`; it needs an
interactive terminal and says so otherwise. Two invariants, each pinned by a test:

- **Geometry.** `MIN_HEIGHT = 12` rows *including* both rules, the two header rows and the footer. A short
  tab is padded inside the frame; a long one grows it. Content rows are padded and truncated to
  `width - 4`, so the frame survives an arbitrarily narrow terminal.
- **One colour.** Every glyph of the frame — `╭╮╰╯ ├┤ │ ─` — is drawn with the theme's `border` token, the
  one pi's own dialogs use. `borderAccent` is content, not frame. A test drives the renderer with a theme
  that records every `fg(token, …)` call and fails if a frame glyph arrives with anything but `border`.

## 9. Decisions

The code cites these numbers in comments. They are recorded here so that the package explains itself.

| Id | Decision |
| --- | --- |
| D-1 | The config file is `actio.json` in pi's agent dir; a missing file means all defaults |
| D-2 | An invalid config (bad JSON, schema violation, bad id) registers and starts nothing, and is notified once, naming the file and the first error |
| D-3 | `disabled: true` turns the extension fully off: no agent, no tool, no command, until `/reload` |
| D-4 | The default `agentId` is the cwd basename made safe, cut to 27, plus `-` and 4 hex characters, kept per process and cwd |
| D-5 | `actioDir` (with `~/` expanded) is the root; absent, actio-ts applies `$ACTIO_DIR` or `~/.actio` |
| D-6 | Identity: description `pi coding agent in <cwd>`, capabilities only from the prompt service. *Protocol commands:* as first written, none (`acceptsCommandsFrom: []`); **amended by D-27** — the list comes from `acceptCommands` |
| D-7 | The agent starts in `session_start` and stops in `session_shutdown` with `force`; a failed start is notified and the tool reports "not running" |
| D-8 | The team view excludes the agent itself, so the model can never prompt its own session |
| D-9 | `list-team` scans again; `info`, `call` and the Explorer use the view actio-ts keeps current |
| D-10 | A call is validated before anything is written: the target's form, the agent in the view, the capability, its parameters |
| D-11 | A peer's error answer is a normal tool result; only a local failure throws |
| D-12 | Prompt ids are 8 lower-case hex characters, redrawn on a collision with a live id |
| D-13 | States `queued`/`running`/`done`; `retrieve` of `done` and `cancel` forget the id; an unknown id is error 1000 |
| D-14 | A prompt is sent now when idle, steered when busy and `asap`, queued otherwise; it ends `done` on `agent_settled` with the run's last answer |
| D-15 | Cancelling a running prompt aborts the whole run |
| D-16 | `compact` answers `null` whatever happens; while busy it waits for the run to settle; mid-compaction `asap` prompts are queued, not steered |
| D-17 | `acceptPrompt` becomes each prompt capability's `accepts_from`, omitted when empty |
| D-18 | `reportActivity: true` notifies the pi user of each request received and each call that leaves in-flight; the handlers themselves never notify |
| D-19 | The Explorer's history is in memory, per runtime, uncapped |
| D-20 | `json: true` makes every tool result pretty-printed JSON, otherwise Markdown |
| D-21 | *Packaging, as first written:* `pi.extensions: ["./src/index.ts"]` and `"dependencies": { "actio-ts": "file:../actio-ts" }`. **Superseded for a published package** — a `file:` specifier in a published manifest installs fine and breaks everywhere else; see §11 |
| D-22 | `prompt` takes `clean_context`, whose absent value is `cleanContext` (default `false`): a clean prompt cuts the session at its own entry — the `context` filter while the cut is pending, the boundary at the next `turn_end` of any run — and `asap` with `clean_context: true` is error 1001, refused before an id is drawn |
| D-23 | The agent reports its work through one module: `busy` for a Pi run, a compaction, a running prompt or the service's deferred compaction; `prompt` running/queue counts; `msg` naming the oldest running prompt. Only a change is reported, and a report that throws changes nothing |
| D-24 | `compactThinking` makes every compaction summary of the session use that level, by running Pi's own `compact()` from `session_before_compact`; unset registers nothing. No model, a virtual model, failed auth or a failed summary falls back to Pi's default; an abort is rethrown |
| D-25 | `info` shows a peer's reported work: `capability_status`, and `contention`/`msg` when present, in JSON; one `Work:` line in Markdown, absent when there is nothing to show |
| D-26 | *Not used:* the number is **actio-ts D-26**, the agent activity API (`report`, `reportWork`), which this package cites by that name — `activity.ts`, `team.ts`, the CHANGELOG |
| D-27 | `acceptCommands` lists the ids that may send this agent the protocol commands; `[]` means **nobody**, unlike `acceptPrompt`'s every agent. `Team` follows the agent's `status` and `enable` events, so `running()` says what the team did, and one listener tells the pi user: `disabled`, `enabled`, `stopped`, `restarted` by the team — always shown, whatever `reportActivity` says |

## 10. Tests and development

`npm run check` is `tsc --noEmit` plus `node --import tsx --test "test/*.test.ts"`: **84 tests** — 20 prompt,
18 format, 15 config, 9 activity, 7 compaction, 4 Explorer, 8 team, 3 tool. `npm run check:publish` adds
`scripts/pack-smoke.mjs` (§11); that is what the release workflow runs. There is no `npm test` script.
`npm run smoke` (`test/smoke.ts`) runs the extension inside real pi on the faux model (`test/faux.ts`) beside a
real `ActioAgent` peer in a temporary actio root: **14 steps** — discovery, `prompt` and `retrieve`, an unknown
id, a peer's tool call round trip, the queue and a cancel, `compact`, the clean context (a clean prompt sees one
user message and the keep prompt after it sees two; 50 clean prompts and the context stays bounded), the
reported work as a peer reads it, the compaction level reaching the model, and a peer's `enable false` then
`enable true`: the `disabled` flag of `spec.json` follows, and pi is asked for the two notifications.

- **The runner matters.** `node` on PATH here is a Bun shim, and Bun does not hand Node's quoted
  `test/*.test.ts` glob to the test runner. Use the real Node, or `bun test test/` with the glob expanded.
  Nothing in this package is Bun-specific; `npm run smoke` and the extension work under both.
- Keep `PI_CODING_AGENT_DIR` and `ACTIO_DIR` pointed at temporary directories while testing, or the agent
  joins a real team.
- To try the extension without installing it: `pi -ne -e <path>/pi-actio/src/index.ts`. Nothing needs
  installing for that — but `node_modules/actio-ts` must exist, which the monorepo does with a symlink
  (`node_modules/actio-ts -> ../../actio-ts`, §11).
- `test/` is deliberately thin: *"Do not develop extensive testing with hard gates or convoluted test
  harness"*. The tests pin the contracts that are easy to break by accident — config errors, rendering, the
  prompt state machine, the cut, the reported counts, the Explorer frame — and the harness is a recording stub
  of `ExtensionAPI`/`ExtensionContext` in each test file. `test/faux.ts` is not a fake Pi: it is the fake model
  the smoke run talks to.
- The smoke's compaction step needs its **own** agent dir with a `settings.json` that leaves material to
  summarize (`keepRecentTokens` small, `reserveTokens` far away). Pi prepares nothing for a two-turn session —
  `compact` answers "Nothing to compact (session too small)" — and `session_before_compact` does not fire when
  there is nothing to prepare, so with the default settings that step would test nothing.

## 11. Packaging and publishing

- **The entry is TypeScript, and that is correct.** Pi loads extensions through jiti
  (`dist/core/extensions/loader.js`: *"Extension loader - loads TypeScript extension modules using jiti"*), so
  there is **no build step** and `src/` must be in the tarball. Published Pi packages do the same —
  `pi-mcp-adapter@7.0.1` ships `"types": "./index.ts"`.
- **`pi.extensions`** is already declared, so Pi finds the extension without the conventional `extensions/`
  directory.
- **`keywords: ["pi-package", …]`** is what makes the package eligible for the
  [Pi package gallery](https://pi.dev/packages). Every published Pi package carries it.
- **`CHANGELOG.md`** at the package root is what Pi shows under *"Extension Updates"* after an update,
  matched against `version`. Pi's parser is `utils/changelog.js`:
  `/##\s+\[?(\d+)\.(\d+)\.(\d+)\]?/` — so `## [0.1.0]` and `## 0.1.0 — 2026-11-14` both work (anything after
  the version number is ignored), and a heading without a full `x.y.z` closes no entry. `pi.changelogPath`
  points elsewhere; `""` disables it. Optional `pi.image` / `pi.video` add gallery previews.
- **A `files` allowlist is mandatory here.** Without `files`, npm falls back to `.gitignore`, and this
  directory's ignore list (`orchestra/`, `node_modules/`, `spec.md`) does **not** cover the two compaction
  notes sitting here: `compaction-extension.md` and `compaction-proposal.md` would ship to npm as package
  content. Allowlist: `src`, `README.md`, `internals.md`, `CHANGELOG.md`, `LICENSE`. The same fallback is what
  keeps the requirements document out of the tarball, which is why §9 transcribes the decisions instead of
  pointing at a file the reader will not have.
- **`publishConfig.access: "public"`** belongs in the manifest, not in a CI flag: provenance refuses a package
  the registry has never seen otherwise (*"Can't generate provenance for new or private package, you must
  set `access` to public"* — learned the hard way with `actio-ts@0.1.0`).
- **The `actio-ts` dependency is an exact registry pin**, `"0.1.1"` — no caret, because a wire-format library
  must not move underneath a project while it is 0.x. The rule is that `pi-actio` is tested against the
  **published** `actio-ts`: the artifact users get must be the one under test. While the development link below
  is in place that is not what the end-to-end step exercises, which is why it is spelled out.
- **A pin change does not rewrite the lockfile on its own.** With only the manifest edited, `npm install` kept
  the old entry — `"node_modules/actio-ts": { "resolved": "../actio-ts", "link": true }` — so the tree still
  pointed at the sibling directory and CI would have linked it too. Deleting `node_modules` and
  `package-lock.json` first is what produced `resolved: "https://registry.npmjs.org/actio-ts/-/…tgz"`. Check
  for `"link": true` after any such change.
- **The development link, and what it cost the gate — gone since 0.1.1.** While `actio-ts` 0.1.1 was
  unreleased, `node_modules/actio-ts -> ../../actio-ts` stood in for it:

  ```bash
  cd actio-ts && npm run build                                   # dist/ is gitignored
  cd ../pi-actio && rm -rf node_modules/actio-ts && ln -s ../../actio-ts node_modules/actio-ts
  ```

  It was how the unreleased `actio-ts` was exercised: the reported work (D-23) calls `report` and
  `reportWork`, which the last published `actio-ts` (0.1.0) does not have. With 0.1.1 on the registry the
  link is gone, `package-lock.json` resolves `0.1.1` from the registry, and the gate runs against the tree a
  user gets. It is still worth knowing what an install that resolved 0.1.0 does, because nothing in the code
  guards against it — no capability sniffing, no fallback: the extension **installs and runs, and reports
  nothing**. `Activity.safely` (§6) catches the `TypeError` of a missing `report`/`reportWork` and drops it
  like any other report error, so the tool, the Explorer and the prompt service all keep working while
  `status.json` never says `busy` and never carries the counts. The failure is silent, and that silence is
  why the pin is exact and why the release order below is not optional.
  - **Never `npm install` with the link in place, and never commit a link entry.** `package.json` keeps the
    exact registry pin and `package-lock.json` must resolve it from the registry; the link is physical only.
    After any pin or lockfile change, grep for `"link": true`.
  - **What the gate proved with the link in place, and why it did not count.** Its consumer install takes
    `actio-ts` from the registry and only checks that `import('actio-ts')` resolves, and its end-to-end step
    runs `npm run smoke` **in this directory**, against the link. So while the link was in place the gate said
    nothing about the actio-ts D-26 calls in the artifact a user gets. That is the reason for the order below,
    not a reason to skip the gate.
  - **Release order:** publish `actio-ts` 0.1.1, which the pin already names → rebuild the lockfile from the
    registry (delete `node_modules` and `package-lock.json` first, as above) → remove the link → `npm run
    check:publish`, which then runs the smoke against the installed tree → publish `pi-actio 0.2.0`.
- To develop against the monorepo copy anyway, re-create the link by hand:
  `rm -rf node_modules/actio-ts && ln -s ../../actio-ts node_modules/actio-ts` — and put it back before a
  release, or the gate tests something no user can install.
- **From a checkout**, the dependency must exist before the extension runs: `cd actio-ts && npm ci` (its generated code is committed, so no `gen` step), then `cd ../pi-actio && npm install`. The generated code is committed precisely so that this step needs nothing but an install.
- **git installs cannot reach this directory.** Pi clones the *repository root*; there is no subdirectory
  package source. npm is therefore the only channel for `pi-actio` in this monorepo.
- **Tags and workflow.** Package-scoped tags, never a repo-wide `v*`: `pi-actio/v<version>`, publishing from a
  workflow named `publish-pi-actio.yml` — the filename is a permanent commitment, because a trusted publisher
  configuration is immutable. `actio-ts` has its own configuration pointing at `publish-actio-ts.yml`; npm
  allows at most 10 publishers per package. A trusted publisher can only be configured for a package that
  already exists, so the first release of each package goes through the token branch of the workflow. See
  [`actio-ts/internals.md`](https://github.com/ludiazv/actio/blob/master/actio-ts/internals.md) §14 for the full release procedure and the npm
  policies that shape it.
- **`pi install` mechanics worth knowing when testing:** personal installs go to
  `~/.pi/agent/settings.json` (`--local` writes `.pi/settings.json`, loaded only after project trust); Pi
  identifies a local package by its resolved absolute path, so `pi uninstall <path>` needs the path, not the
  name; Pi installs npm sources with `--legacy-peer-deps` (npm), `--omit=peer` (bun) or
  `--config.auto-install-peers=false` (pnpm), which is why the peers stay unbundled; a local path install does
  **not** install dependencies at all.

- **The gate, and why `smoke` is not in it.** `check:publish` = typecheck + the 72 tests + `pack-smoke`, and
  `pack-smoke` is the part that can only be done after a pack: no local specifier in the manifest;
  `publishConfig.access`; the `pi-package` keyword; **the `pi.extensions` entry present in the tarball**; the
  ten `src/` modules, `README.md`, `internals.md`, `CHANGELOG.md`, `LICENSE` present; `test/`, `scripts/`,
  `orchestra/`, `tsconfig`, `dist`, `spec.md` and the two compaction notes absent; **every import in the
  published `src/*.ts` declared** in `dependencies` or `peerDependencies`; an install with `--legacy-peer-deps`
  (Pi's own flag) that gets `pi-actio`, `actio-ts` and `ajv` and **no** `@earendil-works/*` or `typebox` — a
  bundled host package is what Pi warns about; and `import('actio-ts')` from plain Node in that consumer.
  `npm run smoke` spawns the `pi` binary, which a GitHub runner does not have, so `pack-smoke` runs it **when a
  `pi` binary is on PATH** and prints `skip` when not — one command stays honest on both a laptop and CI.
- **A tag must contain the workflow it triggers.** GitHub Actions reads the workflow from the ref that
  triggered the run: `actio-ts/v0.1.0` first pointed at a commit whose workflow file GitHub rejected, and the
  push produced no run at all. Before pushing a release tag: `git ls-tree --name-only <tag> .github/workflows/`.

**Status: `0.1.0` and `0.1.1` of `pi-actio` are on the registry; `0.2.0` is the release this document
describes, ready to tag.** In place: `private: false`, the exact `actio-ts` pin (`"0.1.1"`) resolved from the
registry by the lockfile, `keywords`, the `files` allowlist,
`publishConfig.access`, `repository`/`bugs`/`homepage`, `LICENSE` (the same BSD-3-Clause as `actio-ts`),
`CHANGELOG.md`, the README's npm install line, `scripts/pack-smoke.mjs` and `publish-pi-actio.yml`. What the
release needs is the order above: `actio-ts` 0.1.1 published, the lockfile rebuilt from the registry, the
link removed, `check:publish` green against the installed
tree — then `git tag -a pi-actio/v0.2.0 <commit>` and push, the tag containing the workflow
(`git ls-tree --name-only <tag> .github/workflows/`). Whether `pi-actio`'s trusted publisher against
`publish-pi-actio.yml` is configured is worth checking before that push: it can only be configured for a
package that already exists, and publishing with a token does not configure one. If it is missing, the
`NPM_TOKEN` secret must hold a live *Read and write (publish and stage)* bypass-2FA granular token scoped to
*All Packages* (the `actio-ts` token covers this package too).

## 12. Links

The URLs in this package name a branch. Four places in `actio-ts` and the ones here must change together, or
use `/blob/HEAD/…` and `/tree/HEAD/…` instead; the repository's default branch is `master`. The logo is one
file at the repository root (`actio-logo.svg`) and every README refers to it by URL, not by a copy.
