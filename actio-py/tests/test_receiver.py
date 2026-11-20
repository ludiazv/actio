"""`_receiver.py`: lane A (inbound requests, A0 through A4) and lane D (commands), one receiver.

A fake context (fake clock, in-memory events, a real diarium in a temporary tree) feeds a real
`Receiver` on a real `Watcher`. Timeouts are generous on purpose: watchdog timing varies under
load, and the suite is also run eight times at once, where a flake is a failure.

The late-cancellation expectations follow the protocol's *Envelope lifecycle* paths table and
*Sync and Race Conditions* (a `can` after the response archives the exchange as `cancelled`, the
`can` recorded, no second response); `../actio-ts/src/receiver.ts` agrees; the protocol is the authority.
"""

from __future__ import annotations

import asyncio
import json
import os
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any, cast

from actio._attachments import Attachment
from actio._config import load_config
from actio._diarium import append, read_diarium
from actio._protocol import CancellationBody, DiariumEntry, ExchangeRecord, Spec, StatusState
from actio._receiver import HANDLER_CANCEL_WAIT, Receiver
from actio._requestor import Requestor
from actio._sync import create_sync_provider
from actio._types import (
    ActioEvent,
    AgentFolders,
    CapabilityHandler,
    IgnoredEvent,
    InreqEvent,
    LogEvent,
)
from actio._watch import Watcher
from helpers import ActioTestCase, actio_tree

TS_ISO = "2026-10-24T10:00:00Z"
TS_INT = 1_792_836_000
NONCE = "52ffe97b3a5e6e2f00a69edb27551465"
SETTLE = 4.0  # watchdog wake + handler + the (shrunken) confirmation timeout


class Clock:
    """The fake clock a test ticks; the receiver sees it through `ctx.now()`."""

    def __init__(self, start: float = TS_INT) -> None:
        self._now = start

    def value(self) -> float:
        return self._now

    def tick(self, seconds: float) -> None:
        self._now += seconds


def rid(n: int) -> str:
    """A deterministic valid ULID (Crockford base32, 26 chars, first digit 0-7)."""
    return "01JB7Q3W8K2M4N6P8R0S2T4V" + f"{n % 256:02X}"


def header(
    r: str,
    src: str = "planner",
    dst: str = "summarizer",
    type_: str = "req",
    version: str = "0.1",
) -> dict[str, Any]:
    return {
        "rid": r,
        "src": src,
        "dst": dst,
        "datetime": TS_ISO,
        "type": type_,
        "actio_version": version,
    }


def request_file(
    r: str,
    name: str = "summarize",
    parameters: dict[str, Any] | None = None,
    timeout: int = 300,
    ts: int = TS_INT,
    attachments: list[str] | None = None,
    **kw: Any,
) -> dict[str, Any]:
    return {
        **header(r, **kw),
        "request": {
            "ts": ts,
            "nonce": NONCE,
            "signature": None,
            "name": name,
            "parameters": parameters if parameters is not None else {"text": "a text to summarize"},
            "timeout": timeout,
            "attachments": attachments or [],
        },
    }


def cmd_file(
    r: str,
    name: str = "ping",
    parameters: dict[str, Any] | None = None,
    **kw: Any,
) -> dict[str, Any]:
    return {
        **header(r, type_="cmd", **kw),
        "request": {
            "ts": TS_INT,
            "nonce": NONCE,
            "signature": None,
            "name": name,
            "parameters": parameters,
            "timeout": 0,
            "attachments": [],
        },
    }


def cancellation_file(
    r: str, name: str = "summarize", force: bool = False, **kw: Any
) -> dict[str, Any]:
    return {
        **header(r, **kw),
        "cancellation": {
            "ts": TS_INT,
            "nonce": NONCE,
            "signature": None,
            "name": name,
            "force": force,
        },
    }


def confirmation_file(r: str, **kw: Any) -> dict[str, Any]:
    return {**header(r, **kw), "confirmation": {"ts": TS_INT, "nonce": NONCE, "signature": None}}


def response_file(
    r: str,
    result: Any = "short",
    error: bool = False,
    cancellation: bool = False,
    **kw: Any,
) -> dict[str, Any]:
    return {
        **header(r, **kw),
        "response": {
            "ts": TS_INT,
            "nonce": NONCE,
            "signature": None,
            "error": error,
            "cancellation": cancellation,
            "result": None if cancellation else result,
            "attachments": [],
            "work_time": 1,
        },
    }


def summarize_cap(**actio: Any) -> dict[str, Any]:
    return {
        "name": "summarize",
        "description": "Summarizes a text",
        "parameters": {
            "type": "object",
            "properties": {"text": {"type": "string"}},
            "required": ["text"],
        },
        "actio": {"result": {"type": "string"}, **actio},
    }


def make_spec(
    *,
    capabilities: list[dict[str, Any]] | None = None,
    accepts_commands_from: list[str] | None = None,
    disabled: bool = False,
    namespaces: list[str] | None = None,
) -> Spec:
    spec: dict[str, Any] = {
        "id": "summarizer",
        "actio_version": "0.1",
        "datetime": TS_ISO,
        "description": "Summarizes texts",
        "accepts_commands_from": (
            accepts_commands_from if accepts_commands_from is not None else ["planner"]
        ),
        "capabilities": [summarize_cap()] if capabilities is None else capabilities,
        "security_support": [],
        "security_posture": "trusted",
    }
    if disabled:
        spec["disabled"] = True
    if namespaces is not None:
        spec["namespaces"] = namespaces
    return cast(Spec, spec)


class FakeHooks:
    """The `ReceiverHooks` side of the seam: records, never acts (the agent's work is the test's)."""

    def __init__(self, peers: dict[str, Spec] | None = None) -> None:
        self.peers = peers or {}
        self.watch_errors: list[tuple[str, BaseException]] = []
        self.state_changes = 0
        self.commands: list[tuple[Any, ...]] = []
        self.before_command: Callable[[str], Awaitable[None]] | None = None

    def on_watch_error(self, folder: str, error: BaseException) -> None:
        self.watch_errors.append((folder, error))

    def peer_spec(self, src: str) -> Spec | None:
        return self.peers.get(src)

    def on_state_change(self) -> None:
        self.state_changes += 1

    async def _before(self, name: str) -> None:
        if self.before_command is not None:
            await self.before_command(name)

    async def on_command_stop(self, force: bool) -> None:
        await self._before("stop")
        self.commands.append(("stop", force))

    async def on_command_restart(self, force: bool, delay_seconds: float) -> None:
        await self._before("restart")
        self.commands.append(("restart", force, delay_seconds))

    async def on_command_enable(self, enabled: bool) -> None:
        await self._before("enable")
        self.commands.append(("enable", enabled))

    async def on_command_ping(self) -> None:
        await self._before("ping")
        self.commands.append(("ping",))


class FakeContext:
    """A private context object of the kind `ActioAgent` would hand its receiver (not a Protocol)."""

    def __init__(
        self,
        root: Path,
        clock: Clock,
        spec: Spec,
        handlers: dict[str, CapabilityHandler],
        *,
        agent: str = "summarizer",
        confirm_timeout: float = 0.3,
    ) -> None:
        agent_dir_path = root / agent
        self.config = load_config(
            env={}, root=str(root), confirm_timeout=confirm_timeout, clock=clock.value
        )
        self.id = agent
        self.folders = AgentFolders(
            root=str(root),
            agent=str(agent_dir_path),
            inbox=str(agent_dir_path / "inbox"),
            forum=str(agent_dir_path / "forum"),
            nuntium=str(agent_dir_path / "nuntium"),
        )
        self.sync = create_sync_provider("none", spawn=spawn)
        self._clock = clock
        self._spec = spec
        self._handlers = handlers
        self.events: list[ActioEvent] = []

    def now(self) -> float:
        return self._clock.value()

    def spec(self) -> Spec:
        return self._spec

    def state(self) -> StatusState:
        return "idle"

    def emit(self, event: ActioEvent) -> None:
        self.events.append(event)

    async def append_diarium(self, entry: DiariumEntry) -> None:
        await append(self.folders.agent, entry, self.sync)

    def capability_handler(self, name: str) -> CapabilityHandler | None:
        return self._handlers.get(name)


def spawn(coro: Any, name: str) -> asyncio.Task[Any]:
    return asyncio.get_running_loop().create_task(coro, name=name)


# Every task a test starts through the receiver's `Spawn` and the watcher's: joined by `settle_tasks`
# before `stop` runs, so a coroutine that a cancel never reached is never reported as abandoned.
SAFE_SPAWNS: set[asyncio.Task[Any]] = set()


def safe_spawn(coro: Any, name: str) -> asyncio.Task[Any]:
    task = asyncio.get_running_loop().create_task(coro, name=name)
    SAFE_SPAWNS.add(task)
    task.add_done_callback(SAFE_SPAWNS.discard)
    return task


async def wait_for(what: str, predicate: Callable[[], bool], timeout: float = SETTLE) -> None:
    """Poll until `predicate` is true; the failure names what was waited for."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not predicate():
        if loop.time() > deadline:
            raise AssertionError(f"timed out waiting for: {what}")
        await asyncio.sleep(0.02)


async def wait_until(
    what: str, check: Callable[[], Awaitable[bool]], timeout: float = SETTLE
) -> None:
    """The async twin of `wait_for`, for checks that read the diarium."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not await check():
        if loop.time() > deadline:
            raise AssertionError(f"timed out waiting for: {what}")
        await asyncio.sleep(0.02)


def inbox(root: Path, agent: str = "summarizer") -> Path:
    return root / agent / "inbox"


async def wait_inbox_empty(root: Path, agent: str = "summarizer") -> None:
    """The archive writes its `inreq` line and deletes after it (*Envelope lifecycle*, D-11), so a test
    that asserts an emptied inbox waits for the deletions: on a slow disk the line lands first."""
    await wait_for(
        "the inbox emptied by the archive", lambda: not list(inbox(root, agent).iterdir())
    )


def agent_dir(root: Path, agent: str = "summarizer") -> Path:
    return root / agent


def _record_rid(data: dict[str, Any]) -> str | None:
    """The rid of an archived record: any of its four envelopes carries it (the retrack's `req` is null)."""
    for key in ("req", "can", "res", "con"):
        env = data.get(key)
        if isinstance(env, dict) and env.get("rid"):
            return str(env["rid"])
    return None


async def inreq_for(root: Path, r: str) -> ExchangeRecord | None:
    """The archived `inreq` record of `r` (the diarium is the receiver's own write)."""
    read = await read_diarium(str(agent_dir(root)))
    for line in read.lines:
        if line["event"] != "inreq":
            continue
        data = line["event_data"]
        if isinstance(data, dict) and _record_rid(data) == r:
            return cast(ExchangeRecord, data)
    return None


async def outreq_for(root: Path, r: str) -> ExchangeRecord | None:
    """The `outreq` record of `r` in the `caller`'s diarium (the requestor's own write)."""
    read = await read_diarium(str(root / "caller"))
    for line in read.lines:
        if line["event"] != "outreq":
            continue
        data = line["event_data"]
        if isinstance(data, dict) and _record_rid(data) == r:
            return cast(ExchangeRecord, data)
    return None


async def ignored_lines(root: Path) -> list[str]:
    read = await read_diarium(str(agent_dir(root)))
    return [
        line["event_data"]
        for line in read.lines
        if line["event"] == "log" and isinstance(line["event_data"], str)
    ]


def archived_check(root: Path, r: str) -> Callable[[], Awaitable[bool]]:
    async def check() -> bool:
        return (await inreq_for(root, r)) is not None

    return check


def ignore_line_check(root: Path, needle: str) -> Callable[[], Awaitable[bool]]:
    async def check() -> bool:
        return any(needle in line for line in (await ignored_lines(root)))

    return check


def ignore_count_check(root: Path, needle: str, count: int) -> Callable[[], Awaitable[bool]]:
    async def check() -> bool:
        lines = [line for line in (await ignored_lines(root)) if needle in line]
        return len(lines) == count

    return check


def write_files_sync(root: Path, **by_name: dict[str, dict[str, Any]]) -> None:
    """Write several envelopes with no loop tick between them: one watchdog wake, one scan."""
    for name, value in by_name.items():
        (inbox(root) / name).write_text(json.dumps(value), encoding="utf-8")


def running(root: Path, r: str) -> bool:
    """The request file is still there and no response has landed yet."""
    return (inbox(root) / f"{r}.json").exists() and not (inbox(root) / f"{r}.res.json").exists()


def res_body(record: ExchangeRecord) -> dict[str, Any]:
    """The response body of an archived record, narrowed (the schema allows a base64 string)."""
    res = record["res"]
    assert res is not None
    body = res["response"]
    assert isinstance(body, dict)
    return cast(dict[str, Any], body)


async def quick_handler(parameters: Any, ctx: Any) -> str:
    return "short"


async def slow_handler(parameters: Any, ctx: Any) -> str:
    await asyncio.sleep(0.4)
    return "short"


async def settle_tasks(receiver: Receiver) -> None:
    """Join every task a test started (the receiver's own and the watcher's) before `stop` runs:
    a handler can outlive its exchange, and `-W error` fails on a coroutine a cancel never reached."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + 10.0
    while True:
        live = [
            t
            for t in SAFE_SPAWNS | receiver._tasks
            if not t.done() and t.get_name() not in ("actio.receiver", "actio.audit")
        ]
        if not live or loop.time() > deadline:
            return
        await asyncio.sleep(0.02)


class ReceiverTest(ActioTestCase):
    """Boots a receiver for `summarizer` on a fresh tree; every test stops it before it ends."""

    async def settle(self, receiver: Receiver) -> None:
        """The one wait helper of the receiver's own tasks (a handler can outlive its exchange)."""
        await settle_tasks(receiver)

    def cleanup_spawns(self) -> None:
        """The watcher's own tasks join too: `-W error` fails on a coroutine a cancel never reached."""
        self.addAsyncCleanup(self._drain_spawns)

    async def _drain_spawns(self) -> None:
        await asyncio.gather(*list(SAFE_SPAWNS), return_exceptions=True)

    async def boot(
        self,
        root: Path,
        *,
        spec: Spec | None = None,
        handlers: dict[str, CapabilityHandler] | None = None,
        peers: dict[str, Spec] | None = None,
        confirm_timeout: float = 0.3,
        handler_cancel_wait: float = HANDLER_CANCEL_WAIT,
    ) -> tuple[FakeContext, FakeHooks, Receiver]:
        for sub in ("inbox", "forum", "nuntium"):
            (agent_dir(root) / sub).mkdir(parents=True, exist_ok=True)
        clock = Clock()
        ctx = FakeContext(
            root,
            clock,
            spec if spec is not None else make_spec(),
            handlers if handlers is not None else {"summarize": quick_handler},
            confirm_timeout=confirm_timeout,
        )
        hooks = FakeHooks(peers)
        watcher = await Watcher.open(safe_spawn)
        self.cleanup_spawns()
        self.addAsyncCleanup(watcher.close)
        receiver = Receiver(ctx, hooks, watcher, safe_spawn, handler_cancel_wait)
        self.addAsyncCleanup(receiver.stop)
        self.addAsyncCleanup(self.settle, receiver)
        await receiver.start()
        return ctx, hooks, receiver

    async def files(self, root: Path, **by_name: dict[str, dict[str, Any]]) -> None:
        write_files_sync(root, **by_name)

    def res_path(self, root: Path, r: str) -> Path:
        return inbox(root) / f"{r}.res.json"

    async def read_res(self, root: Path, r: str) -> dict[str, Any]:
        return cast(dict[str, Any], json.loads(self.res_path(root, r).read_text(encoding="utf-8")))


class LaneATest(ReceiverTest):
    async def test_a_valid_request_is_served_and_archived(self) -> None:
        seen: list[tuple[Any, Any]] = []

        async def handler(parameters: Any, ctx: Any) -> str:
            seen.append((parameters, ctx))
            return "short"

        with actio_tree() as root:
            ctx, _, _ = await self.boot(root, handlers={"summarize": handler})
            r = rid(1)
            await self.files(root, **{f"{r}.json": request_file(r)})
            await wait_for("the response file", lambda: self.res_path(root, r).exists())
            res = await self.read_res(root, r)
            self.assertEqual(res["response"]["result"], "short")
            self.assertFalse(res["response"]["error"])
            self.assertFalse(res["response"]["cancellation"])
            self.assertIsInstance(res["response"]["work_time"], int)
            for key in ("rid", "src", "dst", "type", "actio_version"):
                self.assertEqual(res[key], request_file(r)[key])
            params, hctx = seen[0]
            self.assertEqual(params, {"text": "a text to summarize"})
            self.assertEqual(hctx.rid, r)
            self.assertEqual(hctx.src, "planner")
            self.assertFalse(hctx.cancelled.is_set())
            await wait_until("the archive", archived_check(root, r))
            record = await inreq_for(root, r)
            assert record is not None
            self.assertEqual(record["final_status"], "completed")
            self.assertIsNone(record["can"])
            self.assertIsNone(record["con"])
            self.assertEqual(res_body(record)["result"], "short")
            await wait_inbox_empty(root)
            self.assertEqual(list(inbox(root).iterdir()), [])
            # The `InreqEvent` is emitted when the archive is complete, deletions included.
            await wait_for(
                "the inreq event",
                lambda: any(isinstance(e, InreqEvent) and e.rid == r for e in ctx.events),
            )
            inreqs = [e for e in ctx.events if isinstance(e, InreqEvent)]
            self.assertEqual([(e.rid, e.final_status) for e in inreqs], [(r, "completed")])

    async def test_a_rid_archived_in_this_run_is_not_served_again(self) -> None:
        """One request per `rid` per run: once the receiver has archived a `rid`, the same request file
        arriving again is passed over — no second handler call, no second response file, no second
        `inreq` line. The duplicate is left where it is: nothing deletes it, and nothing serves it."""
        calls: list[int] = []

        async def handler(parameters: Any, ctx: Any) -> str:
            calls.append(1)
            return "short"

        with actio_tree() as root:
            ctx, _, _ = await self.boot(root, handlers={"summarize": handler})
            r = rid(41)
            await self.files(root, **{f"{r}.json": request_file(r)})
            await wait_for("the first response file", lambda: self.res_path(root, r).exists())
            await wait_until("the first archive", archived_check(root, r))
            await wait_inbox_empty(root)
            await self.files(root, **{f"{r}.json": request_file(r)})
            # The wait's end is "nothing happens", so it is a floor on the clock, not a watch event: the
            # write itself wakes the watcher, and 1.5 s is many passes over the inbox.
            await asyncio.sleep(1.5)
            self.assertEqual(calls, [1], "the archived rid was served a second time")
            self.assertFalse(
                self.res_path(root, r).exists(), "the duplicate wrote a response of its own"
            )
            inreqs = [e for e in ctx.events if isinstance(e, InreqEvent) and e.rid == r]
            self.assertEqual(len(inreqs), 1, "the duplicate recorded a second inreq line")

    async def test_the_handler_publishes_an_attachment_that_the_archive_deletes(self) -> None:
        async def handler(parameters: Any, ctx: Any) -> str:
            await ctx.publish_attachment(Attachment(name="notes/out.txt", data=b"the summary"))
            return "short"

        with actio_tree() as root:
            await self.boot(root, handlers={"summarize": handler})
            r = rid(2)
            await self.files(root, **{f"{r}.json": request_file(r)})
            # `publish_attachment` writes to `forum/<rid>.res/<name>`; the response carries that forum-relative name.
            forum_file = agent_dir(root) / "forum" / f"{r}.res" / "notes" / "out.txt"
            await wait_for("the attachment in the forum", lambda: forum_file.exists())
            self.assertEqual(forum_file.read_bytes(), b"the summary")
            await wait_until("the archive", archived_check(root, r))
            record = await inreq_for(root, r)
            assert record is not None
            self.assertEqual(res_body(record)["attachments"], [f"{r}.res/notes/out.txt"])
            # The archive removes the forum names, then the folders that held them, deepest first: the
            # `<rid>.res/` folder is the last artefact in that order, so wait for it, not the file it
            # covers.
            res_folder = agent_dir(root) / "forum" / f"{r}.res"
            await wait_for("the attachment folder deleted", lambda: not res_folder.exists())
            self.assertFalse(forum_file.exists())
            # the archive (`A4`) removes the whole `<rid>.res/` folder, not just the file.
            self.assertFalse(res_folder.exists())

    async def test_the_published_items_signal_sync_before_the_response_that_lists_them(
        self,
    ) -> None:
        # spec rule 3 (Attachments): the writer signals `sync` after the attachments and before
        # the envelope that lists them — for the handler's publish and the response. A recording provider
        # stands in for the agent's: each `notify()` snapshots the forum and the inbox, in the
        # writer's thread. The diarium's own writes signal too, so the row reads first
        # appearances, not a total.
        signals: list[tuple[list[str], list[str]]] = []

        async def handler(parameters: Any, ctx: Any) -> str:
            await ctx.publish_attachment(Attachment(name="out.txt", data=b"the summary"))
            await ctx.publish_attachment(Attachment(name="deep/er.txt", data=b"nested"))
            return "short"

        with actio_tree() as root:
            ctx, _, _ = await self.boot(root, handlers={"summarize": handler})
            forum = agent_dir(root) / "forum"

            class Recorder:
                fsync = False
                delay_ms = 0

                def notify(self) -> None:
                    items = (
                        sorted(
                            p.relative_to(forum).as_posix() for p in forum.rglob("*") if p.is_file()
                        )
                        if forum.is_dir()
                        else []
                    )
                    signals.append((items, sorted(os.listdir(inbox(root)))))

                async def flush(self) -> None:
                    return None

                def close(self) -> None:
                    return None

            ctx.sync = Recorder()
            r = rid(7)
            await self.files(root, **{f"{r}.json": request_file(r)})
            await wait_for("the response file", lambda: self.res_path(root, r).exists())
            res = await self.read_res(root, r)
            self.assertEqual(
                res["response"]["attachments"], [f"{r}.res/out.txt", f"{r}.res/deep/er.txt"]
            )
            res_name = f"{r}.res.json"
            res_idxs = [i for i, s in enumerate(signals) if res_name in s[1]]
            self.assertTrue(res_idxs, "no signal saw the response file")
            res_idx = res_idxs[0]
            for name in (f"{r}.res/out.txt", f"{r}.res/deep/er.txt"):
                item_idxs = [i for i, s in enumerate(signals) if name in s[0]]
                self.assertTrue(item_idxs, f"no signal saw the item's file: {name}")
                item_idx = item_idxs[0]
                self.assertLess(
                    item_idx, res_idx, f"the item's signal is not before the response's: {name}"
                )
                self.assertNotIn(
                    res_name,
                    signals[item_idx][1],
                    f"the response is already at the peer when {name} is signalled",
                )
            items, peer = signals[res_idx]
            self.assertIn(res_name, peer)
            for name in (f"{r}.res/out.txt", f"{r}.res/deep/er.txt"):
                self.assertIn(name, items, f"the response's signal is before its own item: {name}")
            await wait_inbox_empty(root)

    async def test_publish_attachment_fails_writing_nothing(self) -> None:
        # `../x` fails and writes nothing; a duplicate name fails the second time, leaving the
        # first file unchanged; a failing generator writes nothing; a local-file item publishes its
        # bytes.
        outcomes: list[str] = []
        local_src_box: list[Path] = []

        def bad_generator() -> bytes:
            raise RuntimeError("the generator fails")

        async def handler(parameters: Any, ctx: Any) -> str:
            try:
                await ctx.publish_attachment(Attachment(name="../x", data=b"x"))
                outcomes.append("escape:ok")
            except ValueError:
                outcomes.append("escape:refused")
            await ctx.publish_attachment(Attachment(name="out.txt", data=b"one"))
            outcomes.append("data:ok")
            try:
                await ctx.publish_attachment(Attachment(name="out.txt", data=b"two"))
                outcomes.append("dup:ok")
            except ValueError:
                outcomes.append("dup:refused")
            try:
                await ctx.publish_attachment(Attachment(name="gen.bin", data=bad_generator))
                outcomes.append("gen:ok")
            except ValueError:
                outcomes.append("gen:refused")
            await ctx.publish_attachment(local_src_box[0])
            outcomes.append("local:ok")
            return "short"

        with actio_tree() as root:
            await self.boot(root, handlers={"summarize": handler})
            local_src = agent_dir(root) / "local-src.txt"
            local_src.write_bytes(b"the local bytes")
            local_src_box.append(local_src)
            r = rid(30)
            await self.files(root, **{f"{r}.json": request_file(r)})
            await wait_for("the response", lambda: self.res_path(root, r).exists())
            self.assertEqual(
                outcomes, ["escape:refused", "data:ok", "dup:refused", "gen:refused", "local:ok"]
            )
            res = await self.read_res(root, r)
            self.assertFalse(res["response"]["error"])
            self.assertEqual(
                res["response"]["attachments"],
                [f"{r}.res/out.txt", f"{r}.res/local-src.txt"],
            )
            res_dir = agent_dir(root) / "forum" / f"{r}.res"
            self.assertEqual((res_dir / "out.txt").read_bytes(), b"one")  # the first write stands
            self.assertEqual((res_dir / "local-src.txt").read_bytes(), b"the local bytes")
            self.assertFalse((res_dir / "x").exists())  # the escape wrote nothing
            self.assertFalse((res_dir / "gen.bin").exists())  # the failing generator wrote nothing

    async def test_work_time_uses_the_clock_the_receiver_reads(self) -> None:
        with actio_tree() as root:
            for sub in ("inbox", "forum", "nuntium"):
                (agent_dir(root) / sub).mkdir(parents=True)
            clock = Clock()

            async def handler(parameters: Any, ctx: Any) -> str:
                await asyncio.sleep(0.05)
                clock.tick(5)
                return "short"

            ctx = FakeContext(root, clock, make_spec(), {"summarize": handler}, confirm_timeout=0.3)
            hooks = FakeHooks()
            watcher = await Watcher.open(safe_spawn)
            self.cleanup_spawns()
            self.addAsyncCleanup(watcher.close)
            receiver = Receiver(ctx, hooks, watcher, safe_spawn)
            self.addAsyncCleanup(receiver.stop)
            self.addAsyncCleanup(self.settle, receiver)
            await receiver.start()
            r = rid(3)
            write_files_sync(root, **{f"{r}.json": request_file(r)})
            await wait_for("the response file", lambda: self.res_path(root, r).exists())
            res = await self.read_res(root, r)
            self.assertEqual(res["response"]["work_time"], 5)

    async def test_the_inreq_line_is_on_disk_before_the_envelope_deletions(self) -> None:
        """*Archive* (`A4`) and the reason D-11 gives for its order: the `inreq` line is on disk
        before the exchange's envelope files disappear, so whoever watches the inbox and sees the
        exchange gone reads a diarium that already holds the line. The order is visible without racing:
        the diarium's last append predates the inbox directory's last change. `actio-go` shipped the
        reverse order, and only a black-box run caught it. Control: move the deletions before the
        append — the two mtimes swap and this row fails."""
        with actio_tree() as root:
            await self.boot(root)
            r = rid(44)
            await self.files(root, **{f"{r}.json": request_file(r)})
            await wait_for("the response file", lambda: self.res_path(root, r).exists())
            await self.files(root, **{f"{r}.con.json": confirmation_file(r)})
            await wait_until("the archive", archived_check(root, r))
            await wait_inbox_empty(root)  # the deletions are done
            append = (agent_dir(root) / "diarium.jsonl").stat().st_mtime_ns
            removed = inbox(root).stat().st_mtime_ns
            self.assertLess(
                append,
                removed,
                "the `inreq` append precedes the envelope deletions (*Archive*, `A4`)",
            )


class AcceptanceTest(ReceiverTest):
    async def _expect_code(self, root: Path, file: dict[str, Any], code: int, what: str) -> None:
        r = file["rid"]
        await self.files(root, **{f"{r}.json": file})
        await wait_for(f"the {code} response for {what}", lambda: self.res_path(root, r).exists())
        res = await self.read_res(root, r)
        self.assertTrue(res["response"]["error"])
        self.assertFalse(res["response"]["cancellation"])
        self.assertEqual(res["response"]["result"]["code"], code)

    async def test_agent_disabled_is_100(self) -> None:
        with actio_tree() as root:
            await self.boot(root, spec=make_spec(disabled=True))
            await self._expect_code(root, request_file(rid(1)), 100, "disabled agent")

    async def test_unknown_capability_is_101(self) -> None:
        with actio_tree() as root:
            await self.boot(root)
            await self._expect_code(
                root, request_file(rid(2), name="translate"), 101, "unknown capability"
            )

    async def test_capability_disabled_is_102(self) -> None:
        with actio_tree() as root:
            await self.boot(root, spec=make_spec(capabilities=[summarize_cap(disabled=True)]))
            await self._expect_code(root, request_file(rid(3)), 102, "disabled capability")

    async def test_requestor_not_allowed_is_103(self) -> None:
        with actio_tree() as root:
            await self.boot(
                root, spec=make_spec(capabilities=[summarize_cap(accepts_from=["other"])])
            )
            await self._expect_code(root, request_file(rid(4)), 103, "forbidden requestor")

    async def test_invalid_parameters_is_105(self) -> None:
        with actio_tree() as root:
            await self.boot(root)
            await self._expect_code(
                root, request_file(rid(5), parameters={}), 105, "missing required parameter"
            )

    async def _expect_109(
        self, root: Path, file: dict[str, Any], calls: list[int], what: str
    ) -> None:
        # The response is a 109 whose `msg` names the first unavailable attachment, and the
        # handler is never called.
        r = file["rid"]
        await self.files(root, **{f"{r}.json": file})
        await wait_for(f"the 109 response for {what}", lambda: self.res_path(root, r).exists())
        res = await self.read_res(root, r)
        self.assertTrue(res["response"]["error"])
        self.assertFalse(res["response"]["cancellation"])
        self.assertEqual(res["response"]["result"]["code"], 109)
        self.assertTrue(
            res["response"]["result"]["msg"].startswith("attachment_unavailable:"),
            f"the msg does not name the attachment: {res['response']['result']['msg']!r}",
        )
        self.assertEqual(calls, [], f"the handler ran on an unavailable attachment: {what}")

    async def test_a_missing_listed_attachment_is_109(self) -> None:
        # The envelope lists a file that is not in `forum`; the handler is never called.
        calls: list[int] = []

        async def handler(parameters: Any, ctx: Any) -> str:
            calls.append(1)
            return "short"

        with actio_tree() as root:
            await self.boot(root, handlers={"summarize": handler})
            await self._expect_109(
                root, request_file(rid(6), attachments=["req/missing.bin"]), calls, "missing file"
            )

    async def test_an_escaping_or_invalid_attachment_is_109(self) -> None:
        # An escaping name (a file at the escaped target exists), a double slash, a backslash,
        # and a directory in `forum` are all 109; the handler is never called and nothing outside
        # `forum` is read or deleted.
        calls: list[int] = []

        async def handler(parameters: Any, ctx: Any) -> str:
            calls.append(1)
            return "short"

        with actio_tree() as root:
            await self.boot(root, handlers={"summarize": handler})
            forum = agent_dir(root) / "forum"
            outside = forum.parent / "outside.txt"
            outside.write_text("do not read", encoding="utf-8")
            (forum / "adir").mkdir()
            for i, name in enumerate(
                ["../outside.txt", "a/../../outside.txt", "a//b.txt", "a\\b.txt", "adir"]
            ):
                await self._expect_109(
                    root, request_file(rid(20 + i), attachments=[name]), calls, name
                )
            self.assertTrue(outside.exists(), "the escaped file was read or deleted")
            self.assertEqual(calls, [], "the handler ran on an unavailable attachment")

    async def test_a_link_to_a_file_outside_the_forum_is_109(self) -> None:
        # Leg (a): the containment rule is name-based and does not resolve, so a name that stays inside `forum` by
        # string can still be a link to a file outside it. The resolved check rejects it: 109, and the
        # handler is never called.
        calls: list[int] = []

        async def handler(parameters: Any, ctx: Any) -> str:
            calls.append(1)
            return "short"

        with actio_tree() as root:
            await self.boot(root, handlers={"summarize": handler})
            forum = agent_dir(root) / "forum"
            outside = forum.parent / "outside-file.txt"
            outside.write_text("TOP-SECRET", encoding="utf-8")
            (forum / "link.txt").symlink_to(outside)
            await self._expect_109(
                root,
                request_file(rid(40), attachments=["link.txt"]),
                calls,
                "a link to a file outside",
            )
            self.assertTrue(outside.exists(), "the outside file was read or deleted")
            self.assertEqual(calls, [], "the handler ran on an attachment that leads out of forum")

    async def test_a_linked_req_folder_that_leads_out_is_109(self) -> None:
        # Leg (b): `<rid>.req` itself is a link to an outside folder that holds a real file. The
        # name is contained by the containment rule, but the resolved path leaves `forum`: 109, and the handler is never
        # called.
        calls: list[int] = []

        async def handler(parameters: Any, ctx: Any) -> str:
            calls.append(1)
            return "short"

        with actio_tree() as root:
            await self.boot(root, handlers={"summarize": handler})
            forum = agent_dir(root) / "forum"
            outside_dir = forum.parent / "outside-dir"
            outside_dir.mkdir()
            (outside_dir / "x.txt").write_text("TOP-SECRET", encoding="utf-8")
            r = rid(41)
            (forum / f"{r}.req").symlink_to(outside_dir)
            await self._expect_109(
                root,
                request_file(r, attachments=[f"{r}.req/x.txt"]),
                calls,
                "a linked <rid>.req folder",
            )
            self.assertTrue(
                (outside_dir / "x.txt").exists(), "the outside file was read or deleted"
            )
            self.assertEqual(calls, [], "the handler ran on an attachment that leads out of forum")

    async def test_no_shared_namespace_is_106(self) -> None:
        with actio_tree() as root:
            peer = make_spec(namespaces=["b"])
            await self.boot(root, spec=make_spec(namespaces=["a"]), peers={"planner": peer})
            await self._expect_code(root, request_file(rid(7)), 106, "namespace mismatch")

    async def test_a_star_namespace_is_shared(self) -> None:
        with actio_tree() as root:
            peer = make_spec(namespaces=["*"])
            await self.boot(root, spec=make_spec(namespaces=["a"]), peers={"planner": peer})
            r = rid(8)
            await self.files(root, **{f"{r}.json": request_file(r)})
            await wait_for("the response", lambda: self.res_path(root, r).exists())
            res = await self.read_res(root, r)
            self.assertFalse(res["response"]["error"])

    async def test_capacity_exceeded_is_107(self) -> None:
        gate = asyncio.Event()

        async def gated(parameters: Any, ctx: Any) -> str:
            await gate.wait()
            return "released"

        with actio_tree() as root:
            _, hooks, _ = await self.boot(
                root,
                spec=make_spec(capabilities=[summarize_cap(max_parallel=1)]),
                handlers={"summarize": gated},
            )
            first, second = rid(9), rid(10)
            await self.files(root, **{f"{first}.json": request_file(first)})
            await wait_for("the first to start working", lambda: hooks.state_changes >= 1)
            await self.files(root, **{f"{second}.json": request_file(second)})
            await wait_for("the 107 response", lambda: self.res_path(root, second).exists())
            res = await self.read_res(root, second)
            self.assertEqual(res["response"]["result"]["code"], 107)
            gate.set()
            await wait_for("the first to finish", lambda: self.res_path(root, first).exists())
            res_first = await self.read_res(root, first)
            self.assertEqual(res_first["response"]["result"], "released")

    async def test_an_expired_request_is_108(self) -> None:
        with actio_tree() as root:
            ctx, _, _ = await self.boot(root)
            ctx._clock.tick(100)
            await self._expect_code(root, request_file(rid(11), timeout=1), 108, "expired request")

    async def test_a_foreign_version_fails_the_schema_not_code_104(self) -> None:
        with actio_tree() as root:
            ctx, _, _ = await self.boot(root)
            r = rid(12)
            # "9" is not "<major>.<minor>": the schema rejects it; there is no acceptance code 104.
            await self.files(root, **{f"{r}.json": request_file(r, version="9")})
            await wait_until("the ignore line", ignore_line_check(root, f"{r}.json"))
            self.assertFalse(self.res_path(root, r).exists())
            self.assertTrue((inbox(root) / f"{r}.json").exists())
            self.assertTrue(any(isinstance(e, IgnoredEvent) for e in ctx.events))

    async def test_a_dst_that_is_not_us_is_ignored(self) -> None:
        with actio_tree() as root:
            ctx, _, _ = await self.boot(root)
            r = rid(13)
            await self.files(root, **{f"{r}.json": request_file(r, dst="other")})
            await wait_until("the ignore line", ignore_line_check(root, f"{r}.json"))
            self.assertFalse(self.res_path(root, r).exists())
            self.assertTrue(any(isinstance(e, IgnoredEvent) for e in ctx.events))


class CancellationTest(ReceiverTest):
    async def test_a_cancellation_during_work_wins(self) -> None:
        """A cancellation that arrives while the handler is working: the handler's task is
        cancelled, so the work is interrupted at its `await` with `ctx.cancelled` set (*Envelope
        lifecycle*, "Cancelled during work": the work is stopped and cleaned,
        `../doc/actio_protocol.md:499`; the reference aborts it at `../actio-ts/src/receiver.ts:441`),
        and the answer is the cancellation response."""
        seen: list[bool] = []
        entered = asyncio.Event()

        async def handler(parameters: Any, ctx: Any) -> str:
            entered.set()  # the witness that the work started: the request file is not one
            try:
                await asyncio.sleep(3.0)  # work with no safe point of its own
            except asyncio.CancelledError:
                seen.append(ctx.cancelled.is_set())
                raise
            return "should not get here"

        with actio_tree() as root:
            await self.boot(root, handlers={"summarize": handler})
            r = rid(14)
            await self.files(root, **{f"{r}.json": request_file(r)})
            await wait_for("the work to start", entered.is_set)
            await self.files(root, **{f"{r}.can.json": cancellation_file(r)})
            await wait_for("the cancellation response", lambda: self.res_path(root, r).exists())
            res = await self.read_res(root, r)
            self.assertTrue(res["response"]["cancellation"])
            self.assertIsNone(res["response"]["result"])
            self.assertEqual(
                seen,
                [True],
                "the task was cancelled, and the flag was set when the handler noticed",
            )
            await wait_until("the archive", archived_check(root, r))
            record = await inreq_for(root, r)
            assert record is not None
            self.assertEqual(record["final_status"], "cancelled")
            can = record["can"]
            assert can is not None
            can_body = can["cancellation"]
            assert isinstance(can_body, dict)
            self.assertEqual(can_body["name"], "summarize")

    async def test_a_late_cancellation_archives_cancelled_with_the_can(self) -> None:
        """Protocol, *Envelope lifecycle*, "Cancelled after the response": the late `can` is
        recorded, the exchange ends `cancelled`, and no second response is written."""
        with actio_tree() as root:
            await self.boot(root)
            r = rid(15)
            await self.files(root, **{f"{r}.json": request_file(r)})
            await wait_for("the response file", lambda: self.res_path(root, r).exists())
            await self.files(root, **{f"{r}.can.json": cancellation_file(r)})
            await self.files(root, **{f"{r}.con.json": confirmation_file(r)})
            await wait_until("the archive", archived_check(root, r))
            record = await inreq_for(root, r)
            assert record is not None
            self.assertEqual(record["final_status"], "cancelled")
            can = record["can"]
            assert can is not None
            self.assertEqual(cast(CancellationBody, can["cancellation"])["name"], "summarize")
            self.assertEqual(res_body(record)["result"], "short")  # the first response stands
            self.assertIsNotNone(record["con"])

    async def test_a_confirmation_before_the_response_archives_on_the_response(self) -> None:
        with actio_tree() as root:
            await self.boot(root, handlers={"summarize": slow_handler})
            r = rid(16)
            write_files_sync(
                root,
                **{
                    f"{r}.con.json": confirmation_file(r),
                    f"{r}.json": request_file(r),
                },
            )
            await wait_until("the archive", archived_check(root, r))
            record = await inreq_for(root, r)
            assert record is not None
            self.assertEqual(record["final_status"], "confirmed")
            self.assertEqual(res_body(record)["result"], "short")
            self.assertIsNotNone(record["con"])
            await wait_inbox_empty(root)
            self.assertEqual(list(inbox(root).iterdir()), [])

    async def test_a_header_mismatch_on_the_cancellation_is_ignored(self) -> None:
        with actio_tree() as root:
            ctx, _, _ = await self.boot(root, handlers={"summarize": slow_handler})
            r = rid(17)
            await self.files(root, **{f"{r}.json": request_file(r)})
            await wait_for("the work to start", lambda: running(root, r))
            await self.files(root, **{f"{r}.can.json": cancellation_file(r, src="other")})
            await wait_for("the normal response", lambda: self.res_path(root, r).exists())
            res = await self.read_res(root, r)
            self.assertFalse(res["response"]["cancellation"])
            self.assertTrue((inbox(root) / f"{r}.can.json").exists())
            self.assertTrue(
                any(
                    isinstance(e, IgnoredEvent) and "header mismatch" in e.reason
                    for e in ctx.events
                )
            )

    async def test_a_name_mismatch_on_the_cancellation_is_ignored(self) -> None:
        with actio_tree() as root:
            ctx, _, _ = await self.boot(root, handlers={"summarize": slow_handler})
            r = rid(18)
            await self.files(root, **{f"{r}.json": request_file(r)})
            await wait_for("the work to start", lambda: running(root, r))
            await self.files(root, **{f"{r}.can.json": cancellation_file(r, name="translate")})
            await wait_for("the normal response", lambda: self.res_path(root, r).exists())
            res = await self.read_res(root, r)
            self.assertFalse(res["response"]["cancellation"])
            self.assertTrue(
                any(isinstance(e, IgnoredEvent) and "name mismatch" in e.reason for e in ctx.events)
            )

    async def test_a_stray_cancellation_without_a_request_is_ignored(self) -> None:
        with actio_tree() as root:
            ctx, _, _ = await self.boot(root)
            r = rid(19)
            await self.files(root, **{f"{r}.can.json": cancellation_file(r)})
            await wait_until("the ignore line", ignore_line_check(root, f"{r}.can.json"))
            self.assertTrue((inbox(root) / f"{r}.can.json").exists())
            self.assertTrue(any(isinstance(e, IgnoredEvent) for e in ctx.events))


class IgnoreTest(ReceiverTest):
    async def test_a_malformed_file_is_ignored_and_stays(self) -> None:
        with actio_tree() as root:
            ctx, _, _ = await self.boot(root)
            (inbox(root) / "broken.json").write_text("not json", encoding="utf-8")
            await wait_until("the ignore line", ignore_line_check(root, "broken.json"))
            self.assertEqual(await _count(root, "broken.json"), 1)
            self.assertTrue((inbox(root) / "broken.json").exists())
            self.assertTrue(any(isinstance(e, IgnoredEvent) for e in ctx.events))

    async def test_a_non_object_file_is_ignored(self) -> None:
        with actio_tree() as root:
            ctx, _, _ = await self.boot(root)
            (inbox(root) / "array.json").write_text("[1, 2, 3]", encoding="utf-8")
            await wait_until("the ignore line", ignore_line_check(root, "array.json"))
            self.assertTrue(any(isinstance(e, IgnoredEvent) for e in ctx.events))

    async def test_a_base64_body_is_ignored(self) -> None:
        with actio_tree() as root:
            ctx, _, _ = await self.boot(root)
            r = rid(20)
            file = request_file(r)
            file["request"] = "aGVsbG8gd29ybGQ="
            await self.files(root, **{f"{r}.json": file})
            await wait_until("the ignore line", ignore_line_check(root, f"{r}.json"))
            self.assertFalse(self.res_path(root, r).exists())
            self.assertTrue(any(isinstance(e, IgnoredEvent) for e in ctx.events))

    async def test_a_schema_invalid_request_is_ignored_with_the_schema_reason(self) -> None:
        with actio_tree() as root:
            ctx, _, _ = await self.boot(root)
            r = rid(21)
            file = request_file(r)
            del file["request"]["name"]
            await self.files(root, **{f"{r}.json": file})
            await wait_until("the ignore line", ignore_line_check(root, f"{r}.json"))
            self.assertTrue(any(isinstance(e, IgnoredEvent) for e in ctx.events))

    async def test_one_line_per_path_and_mtime(self) -> None:
        with actio_tree() as root:
            await self.boot(root)
            path = inbox(root) / "broken.json"
            path.write_text("not json", encoding="utf-8")
            mtime = os.stat(path).st_mtime_ns
            await wait_until("the ignore line", ignore_count_check(root, "broken.json", 1))
            # The same (path, mtime) is logged once: rewrite the same bytes, restore the mtime,
            # and force a rescan with a fresh file of its own.
            path.write_text("not json", encoding="utf-8")
            os.utime(path, ns=(mtime, mtime))
            (inbox(root) / "marker.json").write_text("{}", encoding="utf-8")
            await wait_until("the rescan", ignore_line_check(root, "marker.json"))
            self.assertEqual(await _count(root, "broken.json"), 1)
            # A new mtime of the same path is a new (path, mtime): it may be logged again.
            path.write_text("still not json", encoding="utf-8")
            await wait_until(
                "the second ignore line for the new mtime",
                ignore_count_check(root, "broken.json", 2),
            )


async def _count(root: Path, needle: str) -> int:
    return len([line for line in (await ignored_lines(root)) if needle in line])


class RecoveryTest(ReceiverTest):
    async def test_a_bare_response_from_a_previous_run_is_retracked(self) -> None:
        with actio_tree() as root:
            for sub in ("inbox", "forum", "nuntium"):
                (agent_dir(root) / sub).mkdir(parents=True)
            r = rid(22)
            (inbox(root) / f"{r}.res.json").write_text(
                json.dumps(response_file(r, result="old")), encoding="utf-8"
            )
            await self.boot(root)
            await self.files(root, **{f"{r}.con.json": confirmation_file(r)})
            await wait_until("the archive", archived_check(root, r))
            record = await inreq_for(root, r)
            assert record is not None
            self.assertEqual(record["final_status"], "confirmed")
            self.assertEqual(res_body(record)["result"], "old")
            self.assertIsNone(record["can"])
            await wait_inbox_empty(root)
            self.assertEqual(list(inbox(root).iterdir()), [])

    async def test_a_request_with_a_stored_response_keeps_the_stored_one(self) -> None:
        """Both files at startup: the stored response completes the state; the slow handler's
        A2 never overwrites it (the reference has the same ordering)."""

        async def slow(parameters: Any, ctx: Any) -> str:
            await asyncio.sleep(0.6)
            return "new"

        with actio_tree() as root:
            for sub in ("inbox", "forum", "nuntium"):
                (agent_dir(root) / sub).mkdir(parents=True)
            r = rid(23)
            write_files_sync(
                root,
                **{
                    f"{r}.json": request_file(r),
                    f"{r}.res.json": response_file(r, result="old"),
                },
            )
            await self.boot(root, handlers={"summarize": slow})
            await self.files(root, **{f"{r}.con.json": confirmation_file(r)})
            await wait_until("the archive", archived_check(root, r))
            record = await inreq_for(root, r)
            assert record is not None
            self.assertEqual(res_body(record)["result"], "old")
            self.assertEqual(record["final_status"], "confirmed")
            await wait_inbox_empty(root)
            self.assertEqual(list(inbox(root).iterdir()), [])

    async def test_a_duplicate_rid_is_served_once(self) -> None:
        with actio_tree() as root:
            await self.boot(root)
            r = rid(24)
            await self.files(root, **{f"{r}.json": request_file(r)})
            await wait_until("the archive", archived_check(root, r))
            await wait_inbox_empty(root)  # the retry arrives once the first archive has finished
            # The requestor retries with the same rid: it is ignored and never re-served; the
            # reference keeps the file (a next run would re-serve it, D-4), so it stays in the inbox.
            await self.files(root, **{f"{r}.json": request_file(r)})
            await asyncio.sleep(0.5)
            self.assertEqual(await _inreq_count(root, r), 1)
            self.assertFalse(self.res_path(root, r).exists())
            self.assertEqual(list(inbox(root).iterdir()), [inbox(root) / f"{r}.json"])

    async def test_a_late_cancellation_on_a_retracked_exchange_archives_cancelled(self) -> None:
        """*Envelope lifecycle*, "Cancelled after the response", via a retracked exchange: the
        late `can` is recorded and the exchange ends `cancelled`."""
        with actio_tree() as root:
            for sub in ("inbox", "forum", "nuntium"):
                (agent_dir(root) / sub).mkdir(parents=True)
            r = rid(25)
            (inbox(root) / f"{r}.res.json").write_text(
                json.dumps(response_file(r, result="old")), encoding="utf-8"
            )
            await self.boot(root)
            await self.files(root, **{f"{r}.can.json": cancellation_file(r)})
            await self.files(root, **{f"{r}.con.json": confirmation_file(r)})
            await wait_until("the archive", archived_check(root, r))
            record = await inreq_for(root, r)
            assert record is not None
            self.assertEqual(record["final_status"], "cancelled")
            self.assertIsNotNone(record["can"])
            self.assertEqual(res_body(record)["result"], "old")  # the stored response stands
            self.assertIsNotNone(record["con"])
            await wait_inbox_empty(root)
            self.assertEqual(list(inbox(root).iterdir()), [])

    async def test_a_stored_late_cancellation_is_recovered_as_cancelled(self) -> None:
        """Protocol, *Envelope lifecycle*, "Cancelled after the response", and *Sync and Race
        Conditions* ("if the cancellation arrives after the response, the receiver archives the
        request as cancelled"): a startup that finds `<rid>.res.json` (an ordinary response) **and**
        `<rid>.can.json` already in the inbox archives `cancelled` with the `can` recorded, the
        stored response standing, and no second response."""
        with actio_tree() as root:
            for sub in ("inbox", "forum", "nuntium"):
                (agent_dir(root) / sub).mkdir(parents=True)
            r = rid(32)
            write_files_sync(
                root,
                **{
                    f"{r}.res.json": response_file(r, result="old"),
                    f"{r}.can.json": cancellation_file(r),
                },
            )
            await self.boot(root)
            await self.files(root, **{f"{r}.con.json": confirmation_file(r)})
            await wait_until("the archive", archived_check(root, r))
            record = await inreq_for(root, r)
            assert record is not None
            self.assertEqual(record["final_status"], "cancelled")
            self.assertIsNotNone(record["can"])
            self.assertFalse(res_body(record)["cancellation"])  # the stored response is ordinary
            self.assertEqual(res_body(record)["result"], "old")  # and it stands
            self.assertIsNotNone(record["con"])
            await wait_inbox_empty(root)
            self.assertEqual(list(inbox(root).iterdir()), [])


async def _inreq_count(root: Path, r: str) -> int:
    """How many times `r` was archived: a re-served rid would add a second `inreq`."""
    read = await read_diarium(str(agent_dir(root)))
    return len(
        [
            line
            for line in read.lines
            if line["event"] == "inreq"
            and isinstance(line["event_data"], dict)
            and _record_rid(line["event_data"]) == r
        ]
    )


class CommandTest(ReceiverTest):
    async def test_stop_is_archived_before_the_hook_runs(self) -> None:
        archived_at_hook: list[bool] = []

        with actio_tree() as root:
            ctx, hooks, _ = await self.boot(root)
            r = rid(26)

            async def before(name: str) -> None:
                assert name == "stop"
                archived_at_hook.append((await inreq_for(root, r)) is not None)

            hooks.before_command = before
            await self.files(root, **{f"{r}.json": cmd_file(r, "stop", {"force": True})})
            await wait_for("the command hook", lambda: bool(hooks.commands))
            self.assertEqual(hooks.commands, [("stop", True)])
            self.assertTrue(archived_at_hook[0])
            await wait_until("the archive", archived_check(root, r))
            record = await inreq_for(root, r)
            assert record is not None
            self.assertEqual(record["final_status"], "completed")
            self.assertIsNone(record["can"])
            self.assertIsNone(record["res"])
            self.assertIsNone(record["con"])
            await wait_inbox_empty(root)
            self.assertEqual(list(inbox(root).iterdir()), [])
            # The `InreqEvent` is emitted when the archive is complete, deletions included.
            await wait_for(
                "the inreq event",
                lambda: any(isinstance(e, InreqEvent) and e.rid == r for e in ctx.events),
            )
            inreqs = [e for e in ctx.events if isinstance(e, InreqEvent)]
            self.assertEqual([(e.rid, e.final_status) for e in inreqs], [(r, "completed")])

    async def test_restart_reports_the_delay_in_seconds(self) -> None:
        with actio_tree() as root:
            _, hooks, _ = await self.boot(root)
            r = rid(27)
            await self.files(
                root, **{f"{r}.json": cmd_file(r, "restart", {"force": False, "delay": 2})}
            )
            await wait_for("the command hook", lambda: bool(hooks.commands))
            self.assertEqual(hooks.commands, [("restart", False, 2.0)])

    async def test_a_command_rid_runs_once_per_run(self) -> None:
        """One command per `rid` per run: the same command file arriving twice runs the command once."""
        with actio_tree() as root:
            _, hooks, _ = await self.boot(root)
            r = rid(43)
            await self.files(root, **{f"{r}.json": cmd_file(r, "ping")})
            await wait_for("the first ping", lambda: bool(hooks.commands))
            await self.files(root, **{f"{r}.json": cmd_file(r, "ping")})
            # A floor, not a watch event: the second write wakes the watcher at once, and the assertion is
            # that a second pass over the inbox changes nothing.
            await asyncio.sleep(1.5)
            self.assertEqual(hooks.commands, [("ping",)], "the command ran twice for one rid")

    async def test_enable_and_ping(self) -> None:
        with actio_tree() as root:
            _, hooks, _ = await self.boot(root)
            await self.files(
                root,
                **{
                    f"{rid(28)}.json": cmd_file(rid(28), "enable", {"enabled": True}),
                    f"{rid(29)}.json": cmd_file(rid(29), "ping"),
                },
            )
            await wait_for("both commands", lambda: len(hooks.commands) == 2)
            self.assertEqual(hooks.commands, [("enable", True), ("ping",)])

    async def test_commands_run_in_rid_order_within_a_batch(self) -> None:
        with actio_tree() as root:
            _, hooks, _ = await self.boot(root)
            low, high = rid(30), rid(31)
            # Write the larger rid first: one scan must still run the smaller one first.
            write_files_sync(
                root,
                **{
                    f"{high}.json": cmd_file(high, "ping"),
                    f"{low}.json": cmd_file(low, "stop", {"force": False}),
                },
            )
            await wait_for("both commands", lambda: len(hooks.commands) == 2)
            self.assertEqual(hooks.commands, [("stop", False), ("ping",)])

    async def test_a_command_from_a_foreign_src_is_dropped(self) -> None:
        with actio_tree() as root:
            ctx, hooks, _ = await self.boot(root)
            r = rid(0)
            await self.files(root, **{f"{r}.json": cmd_file(r, "stop", {}, src="other")})
            await wait_until("the archive", archived_check(root, r))
            record = await inreq_for(root, r)
            assert record is not None
            self.assertEqual(record["final_status"], "dropped")
            self.assertEqual(hooks.commands, [])
            await wait_for(
                "the dropped-command log",
                lambda: any(
                    isinstance(e, LogEvent) and "dropped command" in e.message for e in ctx.events
                ),
            )
            self.assertTrue(
                any(isinstance(e, LogEvent) and "dropped command" in e.message for e in ctx.events)
            )
            await wait_inbox_empty(root)
            self.assertEqual(list(inbox(root).iterdir()), [])

    async def test_an_unknown_command_is_dropped(self) -> None:
        with actio_tree() as root:
            _, hooks, _ = await self.boot(root)
            r = rid(31)
            await self.files(root, **{f"{r}.json": cmd_file(r, "reboot")})
            await wait_until("the archive", archived_check(root, r))
            record = await inreq_for(root, r)
            assert record is not None
            self.assertEqual(record["final_status"], "dropped")
            self.assertEqual(hooks.commands, [])

    async def test_a_disabled_agent_still_answers_commands(self) -> None:
        with actio_tree() as root:
            _, hooks, _ = await self.boot(root, spec=make_spec(disabled=True))
            r = rid(0)
            await self.files(root, **{f"{r}.json": cmd_file(r, "enable", {"enabled": True})})
            await wait_for("the command hook", lambda: bool(hooks.commands))
            self.assertEqual(hooks.commands, [("enable", True)])

    async def test_a_duplicate_command_rid_runs_once(self) -> None:
        with actio_tree() as root:
            _, hooks, _ = await self.boot(root)
            r = rid(0)
            await self.files(root, **{f"{r}.json": cmd_file(r, "ping")})
            await wait_until("the archive", archived_check(root, r))
            await self.files(root, **{f"{r}.json": cmd_file(r, "ping")})
            await asyncio.sleep(0.5)
            self.assertEqual(hooks.commands, [("ping",)])


class StopTest(ReceiverTest):
    async def test_stop_settles_a_working_exchange_with_code_300(self) -> None:
        finished = asyncio.Event()
        gate = asyncio.Event()

        async def gated(parameters: Any, ctx: Any) -> str:
            await gate.wait()
            finished.set()
            return "released"

        with actio_tree() as root:
            ctx, hooks, receiver = await self.boot(
                root, handlers={"summarize": gated}, confirm_timeout=5.0
            )
            r = rid(0)
            await self.files(root, **{f"{r}.json": request_file(r)})
            await wait_for("the work to start", lambda: hooks.state_changes >= 1)
            await receiver.stop()
            self.assertFalse(finished.is_set())
            # The inbox is clean: `stop` archived the exchange, so the code-300 answer is in the
            # diarium record, not in a file.
            await wait_until("the archive", archived_check(root, r))
            record = await inreq_for(root, r)
            assert record is not None
            self.assertEqual(record["final_status"], "completed")
            self.assertEqual(res_body(record)["result"]["code"], 300)
            await wait_inbox_empty(root)
            self.assertEqual(list(inbox(root).iterdir()), [])
            self.assertEqual([e for e in ctx.events if isinstance(e, LogEvent)], [])

    async def test_a_handler_that_will_not_stop_is_left_after_the_bound(self) -> None:
        """D-9's last phase is a bound, not an open wait: a handler that swallows the cancellation `stop()`
        sends it is left to end on its own, named by exactly one `log` line of its rid."""
        started, leave = asyncio.Event(), asyncio.Event()

        async def stubborn(parameters: Any, ctx: Any) -> str:
            started.set()
            while True:
                try:
                    await asyncio.sleep(0.05)
                except asyncio.CancelledError:
                    if leave.is_set():
                        raise
                    continue

        with actio_tree() as root:
            ctx, _, receiver = await self.boot(
                root,
                handlers={"summarize": stubborn},
                confirm_timeout=5.0,
                handler_cancel_wait=0.2,  # D-9's bound, shrunk through the constructor: not a 1 s sleep
            )
            r = rid(0)
            await self.files(root, **{f"{r}.json": request_file(r)})
            await wait_for("the handler to start", started.is_set)
            work = [t for t in asyncio.all_tasks() if t.get_name().startswith("actio.work.")]
            loop = asyncio.get_running_loop()
            try:
                t0 = loop.time()
                await asyncio.wait_for(receiver.stop(), 3.0)
                took = loop.time() - t0
                self.assertGreaterEqual(
                    took, 0.2, f"stop() took {took:.2f}s: the bound was not spent"
                )
                self.assertLess(took, 1.0, f"stop() took {took:.2f}s: the bound is not a bound")
                # Answered once with the code 300 — and archived, as an answered exchange is at stop, so the
                # answer is in the `inreq` record — and the receiver says who is left running.
                record = await inreq_for(root, r)
                assert record is not None
                self.assertEqual(record["final_status"], "completed")
                self.assertEqual(res_body(record)["result"]["code"], 300)
                named = [e.message for e in ctx.events if isinstance(e, LogEvent)]
                self.assertEqual(len(named), 1, f"the bound reported: {named}")
                self.assertIn(r, named[0])
                # The line names the bound that was actually spent: the one this receiver was built with,
                # not the module's default. A log line that quotes a number nobody waited is a lie about
                # how long the stop took.
            finally:
                # The row ends its own rogue handler — `leave` only opens its `raise` branch, which a
                # cancellation then takes. A hung suite reports nothing.
                leave.set()
                for task in work:
                    task.cancel()
                await asyncio.gather(*work, return_exceptions=True)

    async def test_stop_archives_a_responded_exchange(self) -> None:
        with actio_tree() as root:
            _, _, receiver = await self.boot(root, confirm_timeout=5.0)
            r = rid(0)
            await self.files(root, **{f"{r}.json": request_file(r)})
            await wait_for("the response file", lambda: self.res_path(root, r).exists())
            await receiver.stop()
            record = await inreq_for(root, r)
            assert record is not None
            self.assertEqual(record["final_status"], "completed")
            await wait_inbox_empty(root)
            self.assertEqual(list(inbox(root).iterdir()), [])

    async def test_stop_is_idempotent(self) -> None:
        with actio_tree() as root:
            _, _, receiver = await self.boot(root)
            await receiver.stop()
            await receiver.stop()  # the second stop is a no-op, not an error

    async def test_a_command_file_written_after_stop_is_left_for_the_next_run(self) -> None:
        with actio_tree() as root:
            _, _, receiver = await self.boot(root)
            r = rid(0)
            await receiver.stop()
            (inbox(root) / f"{r}.json").write_text(
                json.dumps(cmd_file(r, "ping")), encoding="utf-8"
            )
            self.assertTrue((inbox(root) / f"{r}.json").exists())


class WatchLossTest(ReceiverTest):
    async def test_a_lost_inbox_is_reported_once_and_does_not_crash(self) -> None:
        with actio_tree() as root:
            _, hooks, receiver = await self.boot(root)
            inbox(root).rmdir()
            await wait_for(
                "the watch-loss report",
                lambda: any(folder == str(inbox(root)) for folder, _ in hooks.watch_errors),
            )
            self.assertEqual(len(hooks.watch_errors), 1)
            self.assertIsInstance(hooks.watch_errors[0][1], OSError)
            # The receiver is still alive (the loop waits on nothing) until `stop`.
            await receiver.stop()


class TwoSidedTest(ReceiverTest):
    """The same exchange seen from both sides: for one late `can`, the receiver's `inreq` and
    the requestor's `outreq` must agree (protocol, *Sync and Race Conditions*)."""

    async def test_a_late_can_is_cancelled_in_both_diariums(self) -> None:
        # Protocol, *Sync and Race Conditions*: the requestor writes its `can` just after the work
        # is done, before the response is observed; the receiver does not answer twice and both
        # diariums record the exchange as `cancelled`.
        with actio_tree() as root:
            for agent in ("caller", "summarizer"):
                for sub in ("inbox", "forum", "nuntium"):
                    (root / agent / sub).mkdir(parents=True)

            async def slowish(parameters: Any, ctx: Any) -> str:
                await asyncio.sleep(0.15)
                return "done"

            rctx = FakeContext(root, Clock(), make_spec(), {"summarize": slowish})
            qctx = FakeContext(root, Clock(), make_spec(), {}, agent="caller")
            rwatch = await Watcher.open(safe_spawn)
            qwatch = await Watcher.open(safe_spawn)
            self.cleanup_spawns()
            self.addAsyncCleanup(rwatch.close)
            self.addAsyncCleanup(qwatch.close)
            hooks = FakeHooks()
            receiver = Receiver(rctx, hooks, rwatch, safe_spawn)
            self.addAsyncCleanup(receiver.stop)
            self.addAsyncCleanup(self.settle, receiver)
            await receiver.start()
            requestor = Requestor(qctx, hooks, qwatch, spawn)
            self.addAsyncCleanup(requestor.stop)
            cancel = asyncio.Event()
            t = asyncio.create_task(
                requestor.request(
                    "summarizer", "summarize", {"text": "hi"}, timeout=0, cancel=cancel
                )
            )
            inbox_dir = root / "summarizer" / "inbox"
            await wait_for(
                "the request file",
                lambda: any(
                    p.name.endswith(".json") and not p.name.endswith(".res.json")
                    for p in inbox_dir.iterdir()
                ),
            )
            await asyncio.sleep(0.05)  # the work is running; the response is not written yet
            cancel.set()
            outcome = await asyncio.wait_for(t, SETTLE)
            self.assertEqual(outcome.final_status, "cancelled")
            # The inbox is archived away; take the rid from the diarium.
            r = self._rid_from_outreq(root)
            await wait_until("the archive", archived_check(root, r))
            record = await inreq_for(root, r)
            assert record is not None
            self.assertEqual(record["final_status"], "cancelled")
            can = record["can"]
            assert can is not None
            self.assertTrue(res_body(record)["cancellation"])  # the receiver answered the can
            self.assertIsNotNone(record["con"])
            out = await outreq_for(root, r)
            assert out is not None
            self.assertEqual(out["final_status"], "cancelled")
            self.assertIsNotNone(out["can"])
            # The two diariums agree on one exchange.
            self.assertEqual(record["final_status"], out["final_status"])

    @staticmethod
    def _rid_from_outreq(root: Path) -> str:
        """The one `outreq` rid of the caller (the exchange is already settled when this runs)."""
        lines = (root / "caller" / "diarium.jsonl").read_text(encoding="utf-8").splitlines()
        for line in lines:
            data = cast(DiariumEntry, json.loads(line))
            if data["event"] == "outreq":
                rid = _record_rid(cast("dict[str, Any]", data["event_data"]))
                if rid is not None:
                    return rid
        raise AssertionError("no outreq line yet")
