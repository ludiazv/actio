# actio-py

A Python implementation of the **Actio protocol v0.1**, core conformance profile: agents that
announce capabilities in a shared folder tree and exchange JSON envelopes through each other's
inboxes. There is no network layer and no daemon: an agent is a library object you run inside your
own asyncio program, and the file system is the transport.

The protocol itself is `actio_protocol.md` beside its schemas (`../doc/` in this repository).
`actio-ts` is the TypeScript reference implementation and `actio-go` the Go one; the three
interoperate through the same tree.

Out of scope, as the protocol defines them: the security profile (signing, encryption,
`security_posture` beyond `trusted`, the zero-trust issuer rules) and any transport other than the
folder tree. Two optional behaviours are not implemented either: code 104 is never answered (any
well-formed `actio_version`, `<major>.<minor>`, is accepted), and a request at `max_parallel` is
refused with 107 rather than queued.

---

## Install

Python 3.13 or newer. The only runtime dependencies are `jsonschema` and `watchdog`.

```bash
uv sync
uv run python -c "import actio; print(actio.__name__)"
```

The distribution is `actio-py`; the import name is `actio`. Installing the package also installs the
`actio` command (`actio ls`, `actio call`, ...); `python -m actio` runs the same command.

---

## Two agents in one tree

An agent needs a folder it owns and a root it shares with its peers. It writes four things there:
`spec.json` (what it can do), `status.json` (that it is alive), `inbox/` (where peers leave
requests) and `diarium.jsonl` (its protocol log), plus a file in `nuntium/` it uses to tell its
peers that something changed.

```python
import asyncio
from actio import ActioAgent

ECHO = {
    "name": "echo",
    "description": "echoes the text it gets",
    "parameters": {
        "type": "object",
        "properties": {"text": {"type": "string"}},
        "required": ["text"],
        "additionalProperties": False,
    },
    "actio": {
        "result": {
            "type": "object",
            "properties": {"text": {"type": "string"}},
            "required": ["text"],
        }
    },
}


async def echo(params, ctx):
    return {"text": params["text"]}


async def main() -> None:
    beta = ActioAgent(id="beta", description="the echo agent", accepts_commands_from=["alpha"])
    beta.capability(ECHO, echo)  # or @beta.capability(ECHO) on the function
    await beta.start()  # ACTIO_DIR names the shared tree
    try:
        await beta.wait_stopped()  # until a `stop` command or beta.stop()
    finally:
        await beta.stop()


asyncio.run(main())
```

Its peer calls it by id:

```python
outcome = await alpha.request("beta", "echo", {"text": "hello"}, timeout=10)
print(outcome.response["result"])  # {'text': 'hello'}
print(outcome.final_status)  # 'confirmed'
```

`examples/echo_agent.py` is a complete runnable agent (five capabilities and the `noop` and `report`
commands, with SIGINT/SIGTERM handling). Configure it with `ACTIO_DIR`, `ACTIO_AGENT_ID`,
`ACTIO_COMMANDERS` (comma-separated ids allowed to send it commands) and `ACTIO_NAMESPACES`, and
drive it from the command line:

```bash
uv run actio ls
uv run actio call alpha beta echo '{"text":"hello"}' --timeout 5
uv run actio cmd alpha beta stop
uv run actio diarium beta -n 20
uv run actio validate inbox/01H....json --as request
uv run actio broadcast "restarting at noon"
```

`call` and `cmd` take the id of the sending agent (`alpha`) as their first argument. Add `--json`
before the subcommand for machine-readable output. A usage error exits 1.

---

## Configuration

`load_config()` builds an `ActioConfig`: defaults, then the environment, then keyword overrides.
An agent started without a `config` calls it at `start()`, so a bad value raises there. Pass
`config=load_config(root=...)` or build an `ActioConfig` directly to set values in code.

| Environment variable | Meaning | Default |
| --- | --- | --- |
| `ACTIO_DIR` | the shared tree | `$HOME/.actio` |
| `ACTIO_SYNC` | sync provider: `none`, `delay[:<ms>]`, `fsync+delay[:<ms>]`, `mutagen:<session>` | `none` |
| `ACTIO_HEARTBEAT` | seconds between status refreshes | 30 |
| `ACTIO_CONFIRM_TIMEOUT` | seconds a receiver waits for a confirmation | 120 |
| `ACTIO_CANCEL_WAIT` | seconds a requestor waits for the answer to its cancellation | 60 |
| `ACTIO_REPORT_DEBOUNCE` | seconds over which activity reports are coalesced | 1 |
| `ACTIO_MUTAGEN_BIN` | the `mutagen` binary for the `mutagen:` provider | `mutagen` |

Durations are floats in **seconds**; the `<ms>` of the sync provider is the one value in
milliseconds (an integer from 1 to 10 000, default 50). The `ActioConfig` fields that have no
environment variable are `announce_delay` (0.1), `nuntium_debounce` (1) and `stop_grace` (30, how
long `stop()` waits for running handlers). `report_debounce` (1) is the window in which activity
reports from `report()` and `report_work()` are coalesced; its environment row is above.

---

## The API

`src/actio/__init__.py` is the authority: `__all__` lists every export, and the protocol shapes
(`RequestFile`, `ResponseBody`, `DiariumEntry`, `Header`, ...) are exported as `TypedDict`s so a
file you read or write can be typed without generating anything.

The agent object (its constructor takes keyword arguments: `id`, `description`,
`accepts_commands_from`, and optionally `namespaces`, `depends`, `wants`, `info`, `config`):

| Method | What it does |
| --- | --- |
| `capability(spec, handler)` | register a capability; usable as a decorator. The handler must be `async def` |
| `on_command(name, handler)` | register a command handler for your own commands (`stop`, `restart`, `enable` and `ping` are built in) |
| `on_event(handler)` | observe `StatusEvent`, `AnnounceEvent`, `EnableEvent`, `InreqEvent`, `OutreqEvent`, `LogEvent`, `IgnoredEvent`; the callback runs on the loop and must return quickly |
| `start()` / `stop(force=...)` | the lifecycle; `stop` waits up to `stop_grace` for running handlers unless `force` |
| `wait_stopped()` | return once the agent has stopped for good: `stop()`, a `stop` command, or a restart that fails to start (a successful restart does not end it; `fail` does not either) |
| `async with ActioAgent(...) as agent:` | start and stop, including on an exception |
| `agmen()` / `refresh()` | the callable peers, and a forced discovery scan |
| `request(dst, name, params, timeout=..., attachments=..., on_attachments=..., cancel=...)` | a request, and its `RequestOutcome`; `timeout` is in seconds and `0` waits for the answer |
| `command(dst, name, params)` | send a command, returning its `rid`; commands are never answered |
| `diarium()` / `log(message)` | read this agent's own protocol log, or append a `log` event to it |
| `fail(message)` | report an unrecoverable error: `status.json` becomes `error` and the agent re-announces. The agent is not stopped: it stays in `error`, still running, until `stop()` |
| `report(*, busy=..., msg=..., load=..., contention=..., tasks=...)` | hand the library the work it cannot see; see *Reporting activity* |
| `report_work(name, *, running, queue)` | report a registered capability's background work |
| `disabled` | read-only: whether the `enable` command disabled this run |

Module functions: `load_config()`, `scan()`, `health()`, `check_params()`, `read_diarium()`.
Exceptions: `ActioError` (a handler's refusal; `code` must be 1000 or more, a smaller one raises
`ValueError` at the raise site), `ActioCallError` (the callability rules refused the call before
anything was written), `ActioResultError` (the peer's answer broke its own declared `result`
schema; the exchange itself is already confirmed).

A handler receives `(params, ctx)`. Raise `ActioError(code, message, details)` to answer with an
error; any other exception becomes an error response without a code. The result must be
JSON-serialisable, otherwise the caller gets an error response.

Inside a handler, a peer's cancellation reaches the work as a **task cancellation**: `ctx.cancelled`
(an `asyncio.Event`) is set and the handler's task is cancelled, so the handler gets
`CancelledError` at its next `await` and need not poll anything. The event is there for work a task
cancellation cannot reach, such as a thread or a subprocess, which checks it at a safe point of its
own. Whatever the handler then does, the answer the peer gets is the cancellation response. To
cancel a call you made, pass `cancel=asyncio.Event()` to `request` and set it; cancelling the
awaiting task also ends the exchange cleanly in the background.

### Attachments

Attachments ride an exchange as files in the shared `forum`. A request item is a local path
(published under its basename), an `Attachment` with a `name` plus bytes, or a `name` plus a sync or
async function that returns bytes (also `Attachment(path=..., name=...)` to rename a file). Names
must be unique within the exchange and stay inside `forum` (no `..`, `.` or empty segment, no
backslash); a bad name, a path that is not a file or a failing generator makes `request` raise
`ValueError` before anything is sent.

In a handler, `ctx.attachment_paths` holds the absolute paths of the request attachments, in order,
and `ctx.publish_attachment(item)` publishes a response attachment. A request that lists an
attachment which is not a regular file inside `forum` (missing, escaping, a link that leads out) is
answered `109 attachment_unavailable` and the handler is never called.

A response that lists attachments hands their absolute paths, in response order, to the caller's
`on_attachments(paths, info)` callback. `info` is an `AttachmentsInfo`: the `rid`, the
forum-relative `names`, and a `deadline` event set 15 s before the receiver's confirmation timeout
(a warning, not a cutoff) and when the agent stops. The callback runs between the response and the
confirmation, so read or copy what you need there: the files go away once the exchange is
archived. A sync callback runs in asyncio's default thread executor. One that raises is logged and
lands in `outcome.attachments_error`, and the exchange confirms as usual. `outcome.attachments`
lists the names the response carried. `copy_attachments_to(dir)` is a ready-made callback that
copies each file to `<dir>/<rid>/<name>` and keeps the copies.

### Reporting activity

The library publishes `busy` and `idle` from the exchanges it carries. Only you know about the work
it does not see — a worker pool, a queue you poll, a job started outside any request — and you hand
that over with two synchronous calls. The library stays the only writer of `status.json`.

```python
agent.report(
    busy=running > 0,
    msg=f"{running}/{pool} workers, queue {queued}",
    load=40,
)
agent.report_work("process", running=process_running, queue=process_queued)

agent.on_event(
    lambda e: control.set_paused(e.enabled is False) if isinstance(e, EnableEvent) else None
)
```

- **`report(*, busy=..., msg=..., load=..., contention=..., tasks=...)`** — the state and the
  optional `Status` fields. Each keyword has three states: omit it to leave the stored value,
  pass a value to set it, pass `None` to clear it and remove the key from `status.json`. `busy`
  has no clear: it stays `False` until you report `True` (passing `None` is a `TypeError`).
  `msg=""` and `tasks=[]` are values, written as `""` and `[]`, not clears. The task list is
  deep-copied, so later changes to yours change nothing published.
- **`report_work(name, *, running, queue)`** — per registered capability: `running` adds to the
  handlers already in flight for it in `capability_status`, `queue` is published as reported.
- **What makes the agent `busy`** is an OR over four things: an inbound exchange running its
  handler, an outbound one in flight, `busy=True` from you, or any capability reporting
  `running > 0`. A reported `False` never makes an agent idle while an exchange is in flight.
  A report made before `start()` can make the *first* published state `busy`, with a matching
  diarium line and `StatusEvent`. The first status lists every registered capability.
- **When it is written.** A busy/idle flip is written at once and puts a `status` line in the
  diarium, as every state change does. Any other change is coalesced into **one** `status.json`
  write per `report_debounce` (default 1 s), with no diarium line — a queue counter cannot flood
  the log — and the heartbeat carries the latest values whatever the window is. In `error` the
  fields are published but the state is not changed.
- **A rejected call changes nothing**: every field is validated before any is applied. A wrong
  type raises `TypeError`, a bad value `ValueError`. An unregistered capability, a negative or
  non-integer count, a `load` outside `0…100` or not finite, a `tasks` item the status schema
  refuses, more than 100 tasks and a `msg` longer than 1 000 characters are all rejected.
- **Call it on the agent's event loop.** While the agent is live, `report` and `report_work` from
  another thread raise `RuntimeError`; from a thread, use `loop.call_soon_threadsafe`. Before
  `start()` and after `stop()` the calls only store values for the next start.
- **`disabled`** — read-only: the flag the `enable` command sets for this run, cleared by every
  start.
- **`EnableEvent`** — `on_event` also sees that flag change: `EnableEvent(enabled=False)` after
  `enable {"enabled": false}`, and `EnableEvent(enabled=True)` when a restart or a start clears a
  disabled flag. It is emitted only on a real change, after the new `spec.json` is on disk (so a
  listener reading the file sees the new `disabled`), and even if that write fails. Nothing reads
  what the listener returns: the event is there to watch, not to steer, and it writes no diarium
  line.
- **Reports live until the next `stop()`.** `stop()` clears them at its first step, so a restart
  begins from fresh state. The `inactive` status never shows a report — not even one made during
  the grace wait — and such a late report is kept for the next start, as are reports made before
  `start()`.

---

## Differences from `actio-ts`

These are the places where reading `actio-ts` will not predict this implementation. The differences
we know of are listed here.

- **Python-only API.** `wait_stopped()`, `async with` on the agent, and the decorator form of
  `capability` and `on_command`. `actio-ts` has only `start()` and `stop()` and plain calls.
- **Report options are keywords.** `report(busy=…, msg=…)` omits an unchanged field and uses
  `None` to clear one; `actio-ts` passes one object with omitted keys and `null` for a clear.
  Python raises `TypeError` for a wrong type and `ValueError` for a bad value where `actio-ts`
  throws `TypeError` and `RangeError`.
- **Reports are loop-bound.** While the agent is live, `report` and `report_work` from another
  thread raise `RuntimeError` and tell the caller to use `loop.call_soon_threadsafe`; `actio-ts`
  is single-threaded and accepts any call site.
- **asyncio, not Node.** Handlers must be `async def`. A cancellation reaches a handler as
  `ctx.cancelled` plus a task cancellation (`actio-ts`: `ctx.signal`, an `AbortSignal`). The same
  goes for `request(cancel=...)` (`signal` there) and `info.deadline` in the attachments callback
  (`info.signal` there). Events are observed with `on_event(handler)`.
- **Durations are seconds, the clock too.** Every `ActioConfig` duration is a float in seconds and
  `clock` returns seconds; `actio-ts` stores milliseconds. The environment variables are seconds in
  both.
- **The acceptance checks run in a different order.** The first failing check is answered, and the
  protocol does not fix the order. Here the attachment check (109) runs before 106, 107 and 108;
  `actio-ts` runs it last. A request that fails both gets a different code.
- **Capability schema patterns use Python's `re`,** not JavaScript's. A pattern with JS-only syntax
  (named groups as `(?<n>...)`, `\p{L}`) is rejected when you register the capability.
- **The wording of rejection reasons is different.** In diarium `log` lines and `IgnoredEvent`
  reasons, a rejection is one line of at most 200 characters built from the path and the schema
  keyword, never from a value (`(root) missing 'rid', 'src'`). `actio-ts` uses the schema library's
  own message (`(root) must have required property 'rid'`).
- **The sync provider belongs to the agent.** `actio-ts` installs one process-wide provider, so with
  several agents in one process the last started wins; here each agent has its own.
- **A 5 s audit of the watched folders.** Besides watchdog events, each agent re-checks every
  folder it watches (its inbox, `nuntium/`, the inboxes of peers it is waiting on) every 5 s, so a
  folder that was replaced or deleted is noticed even if no event arrived (a lost own folder puts
  the agent in `error`, as in `actio-ts`). `actio-ts`'s folder watcher has no timers or polling.
- **Symlinks in attachments are resolved.** A listed attachment that resolves, through a symlink,
  to somewhere outside `forum` is refused here: a request that lists one is answered `109`, and a
  response attachment like that is not handed to your `on_attachments` callback (it is logged, as an
event and a diarium `log` line).
  `actio-ts` checks only the name, and for a request that the target is a regular file, so a link
  that leads out of `forum` is accepted there.
- **`diarium()` is stricter about a damaged file.** A last line with no trailing newline is returned
  as an ignored line (`truncated last line`); `actio-ts` skips it without a report. A diarium file
  that is not valid UTF-8 makes `diarium()` raise `UnicodeDecodeError`; `actio-ts` decodes it with
  U+FFFD replacement characters.
- **Fewer exports.** `actio-ts` exports `clampRestartDelay`, `RESTART_DELAY_MAX_SECONDS` and
  `ATTACHMENTS_DEADLINE_MARGIN_MS`; here these are internal (the restart delay ceiling is 60 s, the
  attachments deadline margin 15 s, in both).
- **The CLI is an installed command.** `actio` is a console script of the package and
  `python -m actio` works; `actio-ts` is not published with a `bin` and runs from a checkout as
  `npm run actio`. Subcommands, flags, output and exit codes are the same, except that `diarium` and
`validate` stop with exit 1 on a file that is not valid UTF-8, where `actio-ts` decodes it leniently.

---

## Known limits

- One event loop: an agent belongs to the loop it was started on and is not thread-safe. It
  installs no signal handler and starts no loop; see `examples/echo_agent.py` for graceful
  SIGINT/SIGTERM.
- A handler that ignores its cancellation is left running when the agent stops (after `stop_grace`
  and a 1 s bound), with one log line; it is the one thing that can outlive `stop()`.
- No queueing: a request at `max_parallel` is answered 107. `capability_status.queue` is what
  the capability reported with `report_work`, and 0 when it never reported; it is not a queue
  this library keeps. A cancellation you send is never `force`.
- The security profile and encrypted envelopes are not implemented; an encrypted body is ignored
  with a reason.
- Capability `pattern` keywords follow Python `re` (see above).
- The tree must live on storage that reports local changes; a missed event is caught by the audit
  within 5 s.

---

## Development

`internals.md` describes how the code is organised, the key decisions, and the coding and testing
rules, including how to run the checks; the cross-implementation scenarios live in `../actio-common`.
