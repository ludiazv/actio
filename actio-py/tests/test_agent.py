"""`_agent.py`: the lifecycle — `start`, `stop`, `restart`, the heartbeat, and the public seams.

The agent runs on a real `Watcher`, a real diarium and a real inbox in a temporary tree; the clock is
fake and injected through `ActioConfig`, so a test decides when a "fresh datetime" is. Timeouts are
generous on purpose: watchdog timing varies under load, and the suite runs eight times at once at each
milestone, where a flake is a failure.

Named by the rules they pin: *Workflow* steps 1-5 and C1, D-9 (`stop`), D-10 (`restart`), D-17
(`nuntium`), D-18 (the self-call), D-19 (registration), D-22 (a lost own inbox).
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import shutil
import sys
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from pathlib import Path
from typing import Any, cast
from unittest import mock

import referencing
from jsonschema import Draft202012Validator

from actio import ActioAgent, Capability, CapabilityHandler, CommandHandler, LogEvent
from actio._attachments import Attachment, AttachmentsInfo
from actio._config import ActioConfig
from actio._protocol import DiariumEntry
from actio._receiver import HANDLER_CANCEL_WAIT
from actio._types import AgentView, RequestOutcome
from actio._util import format_iso
from actio._watch import AUDIT_SECONDS
from helpers import ActioTestCase, actio_tree

SETTLE = 6.0  # watchdog wake + debounce + a handler: a failure, not a timing expectation
WATCH_SETTLE = 20.0  # a file-event wait under parallel load: the bound, not the expectation
AGENT = "alpha"
PEER = "beta"
NONCE = "52ffe97b3a5e6e2f00a69edb27551465"
TS_ISO = "2026-10-24T10:00:00Z"
TS = 1_792_836_000.0  # the vector's clock, in seconds


class Clock:
    """The fake clock a test ticks; the agent sees it through the injected `config.clock`."""

    def __init__(self, start: float = TS) -> None:
        self._now = start

    def value(self) -> float:
        return self._now

    def tick(self, seconds: float) -> None:
        self._now += seconds


def config_for(root: Path, clock: Clock, **overrides: Any) -> ActioConfig:
    """A test config: fast timers, `sync="none"`, the injected clock."""
    base: dict[str, Any] = {
        "root": str(root),
        "sync": "none",
        "heartbeat_interval": 0.1,
        "confirm_timeout": 1.0,
        "cancel_wait_timeout": 0.5,
        "announce_delay": 0.01,
        "nuntium_debounce": 0.2,
        "stop_grace": 1.0,
        "clock": clock.value,
    }
    base.update(overrides)
    return ActioConfig(**base)


def cap(name: str = "summarize", **actio_over: Any) -> Capability:
    """A minimal valid capability: object parameters, an object result, no optional `actio` fields."""
    actio: dict[str, Any] = {"result": {"type": "object"}}
    actio.update(actio_over)
    return cast(
        Capability,
        {
            "name": name,
            "description": f"the {name} capability",
            "parameters": {"type": "object"},
            "actio": actio,
        },
    )


def rid(n: int) -> str:
    """A deterministic valid ULID (Crockford base32, 26 chars, first digit 0-7)."""
    return "01JB7Q3W8K2M4N6P8R0S2T4V" + f"{n % 256:02X}"


def cmd_file(
    r: str, name: str, parameters: dict[str, Any] | None, *, src: str = PEER, dst: str = AGENT
) -> dict[str, Any]:
    """A lane D command envelope: the header the receiver validates, and the command body."""
    return {
        "rid": r,
        "src": src,
        "dst": dst,
        "datetime": TS_ISO,
        "type": "cmd",
        "actio_version": "0.1",
        "request": {
            "ts": int(TS),
            "nonce": NONCE,
            "signature": None,
            "name": name,
            "parameters": parameters,
            "timeout": 0,
            "attachments": [],
        },
    }


def request_file(
    r: str, name: str = "summarize", *, src: str = PEER, dst: str = AGENT, timeout: int = 300
) -> dict[str, Any]:
    """A lane A request envelope, as a peer would write it. `timeout` 0 is the schema's "no timeout"."""
    return {
        "rid": r,
        "src": src,
        "dst": dst,
        "datetime": TS_ISO,
        "type": "req",
        "actio_version": "0.1",
        "request": {
            "ts": int(TS),
            "nonce": NONCE,
            "signature": None,
            "name": name,
            "parameters": {"text": "a text to summarize"},
            "timeout": timeout,
            "attachments": [],
        },
    }


def confirmation_file(r: str, *, src: str = PEER, dst: str = AGENT) -> dict[str, Any]:
    """A lane B confirmation, as the caller's library writes one: the request's header, and a body."""
    return {
        "rid": r,
        "src": src,
        "dst": dst,
        "datetime": TS_ISO,
        "type": "req",
        "actio_version": "0.1",
        "confirmation": {"ts": int(TS), "nonce": NONCE, "signature": None},
    }


def peer_tree(
    root: Path,
    peer: str = PEER,
    *,
    disabled: bool = False,
    accepts: list[str] | None = None,
    namespaces: list[str | None] | None = None,
    posture: str = "trusted",
    status: str = "idle",
    status_datetime: str | None = None,
) -> None:
    """A peer folder with a valid spec and a status (default `idle`, at `TS_ISO`): enough for
    discovery to rate it. The peer never answers: the tests that use it are about the view and
    the local refusal, not the exchange. `status` and `status_datetime` let a row age the peer
    (a zombie) or stop it (an `inactive`/`error` peer)."""
    folder = root / peer
    (folder / "inbox").mkdir(parents=True, exist_ok=True)
    spec: dict[str, Any] = {
        "id": peer,
        "actio_version": "0.1",
        "datetime": TS_ISO,
        "description": "a peer in the tree",
        "accepts_commands_from": accepts if accepts is not None else [],
        "capabilities": [cap("echo")],
        "security_support": [],
        "security_posture": posture,
    }
    if disabled:
        spec["disabled"] = True
    if namespaces is not None:
        spec["namespaces"] = namespaces
    write_file(folder / "spec.json", spec)
    write_file(
        folder / "status.json",
        {
            "id": peer,
            "status": status,
            "datetime": status_datetime if status_datetime is not None else TS_ISO,
            "capability_status": [],
        },
    )


def write_file(path: Path, doc: dict[str, Any]) -> None:
    path.write_text(json.dumps(doc), encoding="utf-8")


def result_of(outcome: RequestOutcome) -> Any:
    """What a caller's answer carried: the capability result, or the error result the peer sent."""
    response = cast(dict[str, Any], outcome.response or {})
    return response.get("result")


def answers(root: Path, folder: str) -> list[str]:
    """The response files sitting in a folder's inbox: answers written and not yet archived."""
    return sorted(p.name for p in inbox_dir(root, folder).glob("*.res.json"))


def doc(path: Path) -> dict[str, Any]:
    return cast(dict[str, Any], json.loads(path.read_text(encoding="utf-8")))


# The schemas, read straight from the committed copy: the verdict a test asserts on must not come
# from the module under test. `actio._validate` loads the same bytes for its own registry.
_SCHEMA_DIR = Path(__file__).resolve().parents[1] / "src" / "actio" / "schemas"


def _schema_registry() -> referencing.Registry:
    reg: referencing.Registry = referencing.Registry()
    for name in ("common", "spec", "status"):
        schema = doc(_SCHEMA_DIR / f"{name}.schema.json")
        reg = reg.with_resource(schema["$id"], referencing.Resource.from_contents(schema))
    return reg


_VALIDATORS: dict[str, Draft202012Validator] = {}


def schema_reason(kind: str, checked: dict[str, Any]) -> str | None:
    """The pinned schema's verdict on `checked`: None when it conforms, the reasons when not."""
    if kind not in _VALIDATORS:
        _VALIDATORS[kind] = Draft202012Validator(
            doc(_SCHEMA_DIR / f"{kind}.schema.json"), registry=_schema_registry()
        )
    errors = sorted(_VALIDATORS[kind].iter_errors(checked), key=lambda e: list(e.absolute_path))
    if not errors:
        return None
    return "; ".join(f"{'/'.join(map(str, e.absolute_path))}: {e.message}" for e in errors)


def status_path(root: Path, agent: str = AGENT) -> Path:
    return root / agent / "status.json"


def spec_path(root: Path, agent: str = AGENT) -> Path:
    return root / agent / "spec.json"


def inbox_dir(root: Path, agent: str = AGENT) -> Path:
    return root / agent / "inbox"


def announce_path(root: Path, agent: str = AGENT) -> Path:
    return root / "nuntium" / f"{agent}.n.json"


def announce_files(root: Path, agent: str = AGENT) -> list[Path]:
    return sorted((root / "nuntium").glob(f"{agent}.*.json"))


def _record_rid(line: DiariumEntry) -> str | None:
    """The rid of the exchange a diarium line records (`req.rid`), or None for a line that records none."""
    data = line["event_data"]
    req = data.get("req") if isinstance(data, dict) else None
    return req.get("rid") if isinstance(req, dict) else None


def lines(root: Path, agent: str = AGENT) -> list[DiariumEntry]:
    """The diarium's lines in file order: the order the rules assert on is the file's order."""
    path = root / agent / "diarium.jsonl"
    if not path.exists():
        return []
    raw = path.read_text(encoding="utf-8")
    return cast(
        list[DiariumEntry],
        [json.loads(part) for part in raw.splitlines() if part.strip()],
    )


async def wait_for(what: str, predicate: Callable[[], bool], timeout: float = SETTLE) -> None:
    """Poll until `predicate` is true; the failure names what was waited for. A test that asserts a
    file is gone or a line has landed waits for it: reading the disk before the fact is the flake."""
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


async def quick_handler(parameters: Any, ctx: Any) -> dict[str, str]:
    return {"text": "short"}


async def echo_handler(parameters: Any, ctx: Any) -> dict[str, Any]:
    return {"echoed": (parameters or {}).get("text", "")}


class AgentTest(ActioTestCase):
    """Builds an agent for `alpha` in a fresh tree; every test ends with it stopped.

    The base class fails the test if a task or a thread of ours is still armed, so a lifecycle test
    that leaks a heartbeat or a watcher thread cannot pass.
    """

    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        self._agents: list[ActioAgent] = []  # every agent this test built, in build order

    def track(self, agent: ActioAgent) -> ActioAgent:
        """Register an agent so `tree()` below stops it before its folders go away."""
        self._agents.append(agent)
        self.addAsyncCleanup(agent.stop)
        return agent

    @contextlib.asynccontextmanager
    async def tree(self) -> AsyncIterator[Path]:
        """`actio_tree()`, with the agents this test built stopped **before** its folders go away.

        A test that ends with an agent running deletes its tree under that agent's feet: a delayed
        write (the `announce_delay` re-announce, D-24; D-8's status write) can land mid-removal, and
        `TemporaryDirectory.cleanup()` then raises for a reason that has nothing to do with what the
        test asked. The folders outlive every task of the agents that own them — which is what D-9's
        stop order is for. `stop()` on an already stopped agent returns at once, so a test that stopped
        its agent on purpose is unaffected.
        """
        started = len(self._agents)
        with actio_tree() as root:
            try:
                yield root
            finally:
                for agent in self._agents[started:]:
                    await agent.stop()

    def build(
        self,
        root: Path,
        *,
        caps: dict[str, CapabilityHandler] | None = None,
        accepts: list[str] | None = None,
        clock: Clock | None = None,
        **cfg_over: Any,
    ) -> tuple[ActioAgent, Clock]:
        the_clock = clock if clock is not None else Clock()
        agent = ActioAgent(
            id=AGENT,
            description="the test agent",
            # self plus the peer: a capability-less agent must accept commands from itself to stay
            # in its own view (a peer with nothing usable and no commands is discarded from it)
            accepts_commands_from=accepts if accepts is not None else [AGENT, PEER],
            config=config_for(root, the_clock, **cfg_over),
        )
        for name, handler in (caps or {}).items():
            agent.capability(cap(name), handler)
        self.track(agent)
        return agent, the_clock

    async def boot(self, root: Path, **kw: Any) -> tuple[ActioAgent, Clock]:
        agent, the_clock = self.build(root, **kw)
        await agent.start()
        return agent, the_clock

    @contextlib.contextmanager
    def restart_sleep_recorder(self, asked: list[float]) -> Iterator[None]:
        """Replace `asyncio.sleep` with a recorder that answers only `actio._agent._restart`: it notes the
        seconds the restart asked to sleep and sleeps 10 ms instead. D-10's clamp is a number the agent
        chooses, and the two rows that use this read the choice instead of waiting out sixty seconds to
        infer it. Every other sleep in the process is handed to the real one."""
        real = asyncio.sleep

        async def recording(seconds: float, *args: Any) -> Any:
            # `sys._getframe(1).f_code.co_name` is the frame awaiting the sleep, which is `_restart`'s.
            if sys._getframe(1).f_code.co_name == "_restart":
                asked.append(seconds)
                seconds = 0.01
            return await real(seconds, *args)

        with mock.patch.object(asyncio, "sleep", recording):
            yield


class SpineTest(AgentTest):
    async def test_the_spine_of_one_run(self) -> None:
        """*Workflow* steps 1-5 and C1, once: `start` writes a valid spec, an `idle` status and the
        announce (status first, with a delay); on exit `inactive` and the announce after it. Every
        announcement writes its diarium line, so the run's diarium is `idle`, `announce`, `inactive`,
        `announce`. Asserted on the files and the diarium, not internal state."""
        async with self.tree() as root:
            agent, _ = self.build(root)
            async with agent:
                spec = doc(spec_path(root))
                self.assertIsNone(schema_reason("spec", spec))
                self.assertEqual(spec["id"], AGENT)
                status = doc(status_path(root))
                self.assertIsNone(schema_reason("status", status))
                self.assertEqual(status["status"], "idle")
                # Step 3: status is written first, then the announce. The announce is one file per
                # agent, rewritten on every announce, so the rule is asserted on the content and
                # the order of the mtimes.
                self.assertEqual(doc(announce_path(root))["nuntium"], f"agent {AGENT} is active")
                self.assertLessEqual(
                    status_path(root).stat().st_mtime_ns,
                    announce_path(root).stat().st_mtime_ns,
                )
                # Step 4: the first discovery ran; our own folder is in the view (D-18 hangs on it).
                self.assertIn(AGENT, agent.agmen())
                # The `idle` status line and the start's `announce` line, in that order.
                self.assertEqual([line["event_data"] for line in lines(root)], ["idle", None])
            # `__aexit__` ran C1: `inactive` first, then the announce (it rewrites the same file).
            self.assertEqual(doc(status_path(root))["status"], "inactive")
            self.assertEqual(doc(announce_path(root))["nuntium"], f"agent {AGENT} is inactive")
            self.assertLessEqual(
                status_path(root).stat().st_mtime_ns,
                announce_path(root).stat().st_mtime_ns,
            )
            # C1's order: the `inactive` status line, then the `announce` line, then the file.
            self.assertEqual(
                [line["event_data"] for line in lines(root)], ["idle", None, "inactive", None]
            )


class StopTest(AgentTest):
    async def test_c1_writes_the_inactive_before_the_announce_that_follows_it(self) -> None:
        """D-9's last phase: C1 is the *status*, then the announce that follows it — an observer that reads
        `nuntium` must never see an "is inactive" announcement beside a status still claiming `idle`. The
        writes are recorded, not inferred from the files, because both orders leave the same two files on
        disk. The seam belongs to the row: it takes the real write from the file layer."""
        import actio._files as files_mod
        import actio._status as status_mod

        real_write = files_mod.write_json_atomic
        during: list[tuple[str, str]] = []

        async def recording(path: str, obj: Any, tmp_dir: str, provider: Any) -> None:
            during.append((os.path.basename(path), str((obj or {}).get("status", ""))))
            await real_write(path, obj, tmp_dir, provider)

        async with self.tree() as root:
            agent, _ = await self.boot(root, heartbeat_interval=1000)
            await asyncio.sleep(0.1)  # the start's own announce is written before the stop begins
            with mock.patch.object(status_mod, "write_json_atomic", recording):
                await agent.stop()
            statuses = [i for i, (name, _) in enumerate(during) if name == "status.json"]
            announces = [i for i, (name, _) in enumerate(during) if name == f"{AGENT}.n.json"]
            self.assertEqual(
                [name for name, _ in during],
                ["status.json", f"{AGENT}.n.json"],
                f"what C1 wrote, in order: {during}",
            )
            self.assertLess(statuses[-1], announces[-1], f"C1's order: {during}")
            self.assertEqual(doc(status_path(root))["status"], "inactive")

    async def test_an_idle_stop_does_not_wait_out_the_grace(self) -> None:
        """D-9's phase (2) is a wait for in-flight *work*, not a sleep: with nothing inbound running, a
        graceful stop must return at once. The grace is set to five seconds so that a phase which always
        waits is visible as a five-second stop, and the row measures the call against a margin — not
        against the grace the config happens to carry."""
        async with self.tree() as root:
            agent, _ = await self.boot(root, stop_grace=5.0)
            loop = asyncio.get_running_loop()
            t0 = loop.time()
            await agent.stop()
            took = loop.time() - t0
            self.assertLess(
                took,
                1.0,
                f"an idle agent's stop took {took:.2f}s: D-9's grace ran with no work running",
            )
            self.assertEqual(doc(status_path(root))["status"], "inactive")

    async def test_a_stop_waits_for_the_tick_it_stopped(self) -> None:
        """D-9 ends the stop with *nothing of ours armed*, so the heartbeat is not only cancelled: a tick
        already in flight is awaited (step 5) before C1. A status write is slowed so a tick is mid-flight
        when `stop()` is called, and the assertion is made at the moment `stop()` returns — not at the
        teardown, where a leftover task would have finished on its own and hidden the missing await."""
        async with self.tree() as root:
            agent, _ = await self.boot(root, heartbeat_interval=0.05)
            run = agent._run
            assert run is not None
            publisher: Any = run.publisher
            publish = publisher.publish_status

            async def slow(status: Any) -> None:
                if status["status"] != "inactive":
                    await asyncio.sleep(0.3)  # the tick's write is the slow one; C1's is not
                await publish(status)

            publisher.publish_status = slow
            await asyncio.sleep(0.1)  # a tick is in flight
            await agent.stop()
            armed = {
                t.get_name()
                for t in asyncio.all_tasks()
                if not t.done() and t.get_name().startswith("actio.")
            }
            self.assertEqual(armed, set(), f"still armed when stop() returned: {armed}")
            self.assertEqual(doc(status_path(root))["status"], "inactive")

    async def test_three_in_flight_requests_are_abandoned_before_inactive(self) -> None:
        """D-9: what is in B2 is abandoned, and every owed `outreq` line is on disk before C1's
        `inactive` write — the outbound side is stopped (step 4) before the status (C1). The test's
        caller tasks are not the agent's: the stop tears the agent down, and the callers go away
        with it, as a torn-down handler would (the exchange ends correctly in the background)."""
        async with self.tree() as root:
            peer_tree(root)  # the peer never answers
            agent, _ = await self.boot(root)
            tasks = [asyncio.create_task(agent.request(PEER, "echo", {"n": i})) for i in range(3)]
            await wait_for(
                "the three request files in the peer's inbox",
                lambda: len(list(inbox_dir(root, PEER).iterdir())) == 3,
            )
            await agent.stop()
            for task in tasks:
                task.cancel()
            with contextlib.suppress(BaseException):
                await asyncio.gather(*tasks, return_exceptions=True)
            await wait_for(
                "the background exchange tasks to end",
                lambda: (
                    not any(
                        not t.done() and t.get_name().startswith("actio.out.")
                        for t in asyncio.all_tasks()
                    )
                ),
            )
            di = lines(root)
            outreq = [line for line in di if line["event"] == "outreq"]
            self.assertEqual(len(outreq), 3)
            for line in outreq:
                self.assertEqual(
                    cast(dict[str, Any], line["event_data"])["final_status"], "abandoned"
                )
            # The order on disk: every `abandoned` line before the `inactive` status line.
            inactive_idx = max(
                i
                for i, line in enumerate(di)
                if line["event"] == "status" and line["event_data"] == "inactive"
            )
            for line in outreq:
                self.assertLess(di.index(line), inactive_idx)

    async def test_a_tick_after_stop_leaves_status_untouched(self) -> None:
        """D-9 and the publisher's latch: the heartbeat is stopped with the run, and nothing may
        outwrite the `inactive`. The clock is ticked past a fresh datetime, so an armed tick would
        be visible in the file."""
        async with self.tree() as root:
            agent, clock = await self.boot(root, heartbeat_interval=0.05)
            await agent.stop()
            before = status_path(root).read_bytes()
            clock.tick(10)
            await asyncio.sleep(0.3)  # six intervals, if a tick were armed
            self.assertEqual(status_path(root).read_bytes(), before)

    async def test_a_slow_tick_racing_stop_ends_with_inactive(self) -> None:
        """D-9: a slow tick must not land after `inactive`. The stop awaits the heartbeat (step 5)
        before C1, and the publisher's latch keeps a late write out; this test gives the in-flight
        tick every chance to land (it finishes after `stop()` returns) and then reads the file."""
        async with self.tree() as root:
            agent, _ = await self.boot(root, heartbeat_interval=0.05)
            run = agent._run
            assert run is not None
            publisher: Any = run.publisher
            publish = publisher.publish_status

            async def slow(status: Any) -> None:
                if status["status"] != "inactive":
                    await asyncio.sleep(0.3)  # the tick's write is the slow one; C1's is not
                await publish(status)

            publisher.publish_status = slow
            await asyncio.sleep(0.1)  # a tick is in flight
            await agent.stop()
            await wait_for(
                "the in-flight tick to finish",
                lambda: (
                    not any(
                        not t.done() and t.get_name() == "actio.heartbeat"
                        for t in asyncio.all_tasks()
                    )
                ),
            )
            self.assertEqual(doc(status_path(root))["status"], "inactive")


class LifecycleTest(AgentTest):
    async def test_a_stop_during_start_waits_for_it_and_ends_inactive(self) -> None:
        """D-9: a stop during start waits for it — the lifecycle steps run one at a time — and ends
        with the agent inactive and nothing armed."""
        async with self.tree() as root:
            agent, _ = self.build(root, announce_delay=1.0)  # a catchable start
            start = asyncio.create_task(agent.start())
            await wait_for(
                "start to publish the idle status",
                lambda: status_path(root).exists() and doc(status_path(root))["status"] == "idle",
            )
            await agent.stop()  # returns only after start finished and the teardown is done
            await start
            self.assertFalse(agent._running())
            self.assertEqual(doc(status_path(root))["status"], "inactive")

    async def test_a_cancelled_start_leaves_nothing_armed_and_publishes_inactive(self) -> None:
        """D-9: a caller who cancels `start` aborts it and leaves nothing armed, publishing
        `inactive` if `idle` was."""
        async with self.tree() as root:
            agent, _ = self.build(root, announce_delay=1.0)  # a catchable start
            start = asyncio.create_task(agent.start())
            await wait_for("start to publish the idle status", lambda: status_path(root).exists())
            start.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await start
            self.assertFalse(agent._running())
            self.assertEqual(doc(status_path(root))["status"], "inactive")
            # The announce never landed: the abort came before it.
            self.assertEqual(len(announce_files(root)), 0)

    async def test_a_second_stop_waits_for_the_first(self) -> None:
        """D-9: a second `stop` only waits for the first; the teardown runs once, in order. An
        in-flight request makes the first teardown spend its grace, so "the second waited" is
        observable: without the wait, the status would still be `busy` when both calls return."""
        async with self.tree() as root:
            peer_tree(root)  # the request's source, discovered and callable
            release = asyncio.Event()

            async def slow_handler(params: Any, ctx: Any) -> dict[str, str]:
                await release.wait()
                return {"text": "done"}

            agent, _ = await self.boot(root, caps={"summarize": slow_handler})
            write_file(inbox_dir(root) / f"{rid(1)}.json", request_file(rid(1)))
            await wait_for(
                "the accepted request to make us busy",
                lambda: doc(status_path(root))["status"] == "busy",
            )
            order: list[str] = []

            async def stopping(tag: str) -> None:
                await agent.stop()
                order.append(tag)

            first = asyncio.create_task(stopping("first"))
            await asyncio.sleep(0.1)  # the first stop is in its grace wait
            second = asyncio.create_task(stopping("second"))
            await asyncio.gather(first, second)
            release.set()
            self.assertEqual(order, ["first", "second"])
            self.assertEqual(doc(status_path(root))["status"], "inactive")

    async def test_wait_stopped_returns_when_stopped_for_good(self) -> None:
        async with self.tree() as root:
            agent, _ = await self.boot(root)
            stopped = asyncio.create_task(agent.wait_stopped())
            await asyncio.sleep(0.1)
            self.assertFalse(stopped.done())
            await agent.stop()
            await asyncio.wait_for(stopped, SETTLE)

    async def test_the_agent_writes_and_reads_its_own_diarium(self) -> None:
        """`log` appends a `log` entry to this agent's diarium and `diarium()` reads that file back: the
        entry carries this agent's id and the message as its body, and the read returns the lines in the
        file's order. Both methods are public API, so the row calls the methods, not the file layer."""
        async with self.tree() as root:
            agent, _ = await self.boot(root)
            try:
                await agent.log("the first message")
                await agent.log("the second message")
                read = await agent.diarium()
            finally:
                await agent.stop()
            mine = [e for e in read.lines if e["event"] == "log"]
            self.assertEqual(
                [(e["id"], e["event_data"]) for e in mine],
                [(AGENT, "the first message"), (AGENT, "the second message")],
                "log appends this agent's id and its message, and diarium() returns them in file order",
            )
            self.assertEqual(read.ignored, [], "the lines a running agent writes are all valid")
            self.assertEqual(
                [e["event_data"] for e in mine],
                [e["event_data"] for e in lines(root) if e["event"] == "log"],
                "diarium() reads the same file the diarium helper reads, in the same order",
            )

    async def test_log_and_diarium_refuse_an_agent_that_never_started(self) -> None:
        """`log` and `diarium()` before `start()` raise `RuntimeError`, because there is no run to write
        with and no folder to read: the message says which case it is, for both methods."""
        async with self.tree() as root:
            agent, _ = self.build(root)
            for name, call in (("log", lambda: agent.log("x")), ("diarium", agent.diarium)):
                with self.assertRaises(RuntimeError) as got:
                    await call()
                self.assertEqual(
                    str(got.exception),
                    "the agent has never started",
                    f"{name} before start says the agent never started",
                )
                self.assertFalse(
                    (root / AGENT / "diarium.jsonl").exists(),
                    f"{name} before start wrote nothing into a folder that was never made",
                )

    async def test_fail_sets_error_and_announces(self) -> None:
        """*Agent's status*: `fail` is status `error` plus an announce; there is no recovery, and a
        second `fail` does not announce again. Every announcement writes its diarium line, so `fail`
        appends one `announce` line and the no-op second `fail` appends none."""
        async with self.tree() as root:
            agent, _ = await self.boot(root)
            # The start's announce wrote one line; the `fail`'s will be the second.
            self.assertEqual(
                [line["event_data"] for line in lines(root) if line["event"] == "announce"],
                [None],
            )
            await agent.fail("the disk is on fire")
            self.assertEqual(doc(status_path(root))["status"], "error")
            self.assertEqual(
                doc(announce_path(root))["nuntium"],
                f"agent {AGENT} failed: the disk is on fire",
            )
            self.assertEqual(
                [line["event_data"] for line in lines(root) if line["event"] == "status"],
                ["idle", "error"],
            )
            # The `fail` appended one `announce` line: the start's and the fail's.
            self.assertEqual(
                [line["event_data"] for line in lines(root) if line["event"] == "announce"],
                [None, None],
            )
            mtime = announce_path(root).stat().st_mtime_ns
            await agent.fail("again")  # a no-op: already in error
            self.assertEqual(announce_path(root).stat().st_mtime_ns, mtime)
            self.assertEqual(doc(status_path(root))["status"], "error")
            # The no-op appended no `announce` line.
            self.assertEqual(
                [line["event_data"] for line in lines(root) if line["event"] == "announce"],
                [None, None],
            )

    async def test_a_lost_own_inbox_is_a_log_event_and_an_error_status(self) -> None:
        """D-22: a lost own inbox is fatal: log it and enter `error`, with the announce. The log is
        the observability event (the diarium keeps the `status` line), as the reference does. The `fail`
        the loss arms writes its `announce` diarium line — exactly one, on top of the start's."""
        async with self.tree() as root:
            agent, _ = await self.boot(root)
            events: list[Any] = []
            agent.on_event(lambda e: events.append(e))
            inbox_dir(root).rmdir()
            await wait_for(
                "the error status",
                lambda: status_path(root).exists() and doc(status_path(root))["status"] == "error",
            )
            await wait_for(
                "the log event",
                lambda: any(isinstance(e, LogEvent) and "watch lost" in e.message for e in events),
            )
            self.assertIn("failed", doc(announce_path(root))["nuntium"])
            # The `fail` the loss armed wrote one `announce` line: the start's and the fail's.
            self.assertEqual(
                sum(1 for line in lines(root) if line["event"] == "announce"),
                2,
            )

    async def test_a_stop_supersedes_a_fail_armed_by_a_lost_watch(self) -> None:
        """D-22 arms a `fail` task and D-9's step 6 owns it: a `stop()` cancels what the run armed instead
        of leaving it armed behind the stop, and the run ends at C1's `inactive`. The sync provider holds
        each write, so the `fail` is still in flight when `stop()` runs. The base class's leftover check is
        the other half: an untracked `actio.fail` is still armed at teardown."""
        async with self.tree() as root:
            agent, _ = await self.boot(root, heartbeat_interval=1000, sync="delay:400")
            events: list[Any] = []
            agent.on_event(lambda e: events.append(e))
            inbox_dir(root).rmdir()  # D-22: the own inbox is gone
            await wait_for(
                "the watch-lost log event",
                lambda: any(isinstance(e, LogEvent) and "watch lost" in e.message for e in events),
                timeout=WATCH_SETTLE,
            )
            run = agent._run
            assert run is not None
            armed = list(run.fail_tasks)
            self.assertEqual(len(armed), 1)  # the arm is the run's, not a loose end
            await agent.stop()
            self.assertTrue(all(task.done() for task in armed))
            self.assertEqual(run.fail_tasks, [])
            self.assertEqual(doc(status_path(root))["status"], "inactive")  # C1 supersedes


class RestartTest(AgentTest):
    async def test_a_restart_keeps_the_object_and_registrations_and_drops_disabled(self) -> None:
        """D-10: the agent object stays the same, `wait_stopped()` does not return, registrations
        survive, and a `disabled` set by `enable` does not: the fresh start rebuilds the spec."""
        async with self.tree() as root:
            agent, _ = await self.boot(root, caps={"summarize": quick_handler})
            write_file(
                inbox_dir(root) / f"{rid(1)}.json", cmd_file(rid(1), "enable", {"enabled": False})
            )
            await wait_for(
                "the disabled spec",
                lambda: spec_path(root).exists() and doc(spec_path(root)).get("disabled") is True,
            )
            write_file(
                inbox_dir(root) / f"{rid(2)}.json",
                cmd_file(rid(2), "restart", {"force": False, "delay": 0.2}),
            )
            await wait_for(
                "the restarted agent (a fresh view that serves us, without `disabled`)",
                lambda: AGENT in agent.agmen() and "disabled" not in doc(spec_path(root)),
            )
            # The registration survived the restart.
            self.assertEqual(
                [c["name"] for c in doc(spec_path(root))["capabilities"]], ["summarize"]
            )
            # And the new run serves: a self-call through the fresh engines.
            outcome = await agent.request(AGENT, "summarize", {"text": "hi"}, timeout=5)
            self.assertEqual(outcome.final_status, "confirmed")
            # `wait_stopped()` does not return during (or after) a restart.
            stopped = asyncio.create_task(agent.wait_stopped())
            await asyncio.sleep(0.1)
            self.assertFalse(stopped.done())
            await agent.stop()
            await asyncio.wait_for(stopped, SETTLE)

    async def test_the_restart_delay_is_capped_at_the_maximum(self) -> None:
        """D-10: "*the delay is capped (`RESTART_DELAY_MAX`, 60 s)*". A command may not park an agent out of
        the tree for an hour: the longest sleep a `restart` may ask for is the cap. The recorder reads what
        the restart *asked to sleep*, and the restart completing is the other half of the rule."""
        asked: list[float] = []
        with self.restart_sleep_recorder(asked):
            async with self.tree() as root:
                await self.boot(root)
                write_file(
                    inbox_dir(root) / f"{rid(1)}.json",
                    cmd_file(rid(1), "restart", {"force": False, "delay": 3600.0}),
                )
                await wait_for(
                    "the fresh run's second `idle` line (the restart went through)",
                    lambda: (
                        sum(
                            1
                            for line in lines(root)
                            if line["event"] == "status" and line["event_data"] == "idle"
                        )
                        >= 2
                    ),
                    timeout=WATCH_SETTLE,
                )
        self.assertEqual(asked, [60.0], f"the restart asked to sleep {asked}s")

    async def test_a_restart_command_with_a_negative_delay_is_ignored(self) -> None:
        """*Envelope lifecycle* D1: a `restart` command's `delay` is a `duration`, and a `duration`
        is "`minimum: 0`". A negative delay is therefore an invalid envelope: the receiver ignores it — one
        `log` line naming the file, the file itself left in the inbox — and the agent is never stopped. That
        is why the clamp's floor is not reachable over the wire, and why the next row goes through the
        agent's own seam."""
        async with self.tree() as root:
            await self.boot(root)
            name = f"{rid(1)}.json"
            write_file(
                inbox_dir(root) / name, cmd_file(rid(1), "restart", {"force": False, "delay": -5.0})
            )
            await wait_for(
                "the `ignored` line for the invalid command",
                lambda: any(
                    line["event"] == "log" and str(line["event_data"]).startswith("ignored ")
                    for line in lines(root)
                ),
                timeout=WATCH_SETTLE,
            )
            # Ignored, not deleted and not archived: the inbox still holds the file, and nothing was exchanged.
            self.assertEqual([p.name for p in inbox_dir(root).iterdir()], [name])
            self.assertFalse(any(line["event"] == "inreq" for line in lines(root)))
            self.assertEqual(doc(status_path(root))["status"], "idle")

    async def test_a_negative_restart_delay_clamps_to_no_wait(self) -> None:
        """D-10: "*a negative delay clamps to 0*". The wire cannot bring one (the row above: the schema's
        `duration` is `minimum: 0`), so the floor is the agent's own protection for whoever else asks it to
        restart — reached here through the agent's restart seam, with the same recorder as the cap row."""
        asked: list[float] = []
        with self.restart_sleep_recorder(asked):
            async with self.tree() as root:
                agent, _ = await self.boot(root)
                agent._schedule_restart(False, -5.0)
                await wait_for(
                    "the restart's second `idle` line",
                    lambda: (
                        sum(
                            1
                            for line in lines(root)
                            if line["event"] == "status" and line["event_data"] == "idle"
                        )
                        >= 2
                    ),
                    timeout=WATCH_SETTLE,
                )
        self.assertEqual(asked, [0.0], f"the restart asked to sleep {asked}s")

    async def test_a_restart_whose_start_fails_ends_wait_stopped(self) -> None:
        """D-10: a restart whose `start` fails ends `wait_stopped()` too, because nobody is left to
        bring the agent back."""
        async with self.tree() as root:
            agent, _ = await self.boot(root)
            write_file(
                inbox_dir(root) / f"{rid(1)}.json",
                cmd_file(rid(1), "restart", {"force": False, "delay": 0.5}),
            )
            await wait_for(
                "the restart's stop",
                lambda: (
                    status_path(root).exists() and doc(status_path(root))["status"] == "inactive"
                ),
            )
            # The next start must fail: the agent folder is a file, so `make_dirs` raises.
            shutil.rmtree(root / AGENT)
            (root / AGENT).write_text("not a folder", encoding="utf-8")
            stopped = asyncio.create_task(agent.wait_stopped())
            await asyncio.wait_for(stopped, SETTLE)
            self.assertFalse(agent._running())

    async def test_a_stop_during_a_restart_delay_cancels_the_restart(self) -> None:
        """D-10: *"a `stop` during the delay cancels the restart and ends `wait_stopped()`"*. The window
        opens inside the restart's own teardown — its `inactive` is on disk before the sleep — and closes
        when the fresh `start` begins, and the run is stopped throughout. A `stop` that looked only at the
        run would find nothing to do and let the agent come back behind the caller's back. The delay is
        long on purpose, so that load cannot close the window on its own; the base class's leftover check
        is half the test, since a restart still sleeping is still armed."""
        async with self.tree() as root:
            agent, _ = await self.boot(root)
            write_file(
                inbox_dir(root) / f"{rid(1)}.json",
                cmd_file(rid(1), "restart", {"force": False, "delay": 10.0}),
            )
            await wait_for(
                "the restart's stop: `inactive` on disk, the delay running",
                lambda: (
                    status_path(root).exists() and doc(status_path(root))["status"] == "inactive"
                ),
            )
            stopped = asyncio.create_task(agent.wait_stopped())
            await agent.stop()
            await asyncio.wait_for(stopped, SETTLE)
            self.assertFalse(agent._running())
            self.assertEqual(doc(status_path(root))["status"], "inactive")


class CommandTest(AgentTest):
    """Lane D: the four standard commands, and what they may and may not change (*Commands*, D0-D4).

    A command is a file in the inbox, as a peer would write it; the assertions are on the files, the
    diarium and the announce, never on the in-memory state. The heartbeat is set far out in the
    command tests, so a rewritten `status.json` is the command's write, not a tick's.
    """

    @staticmethod
    def _announce_count(root: Path) -> int:
        return sum(1 for line in lines(root) if line["event"] == "announce")

    @staticmethod
    def _inreq_final(root: Path) -> list[str]:
        return [
            cast(dict[str, Any], line["event_data"])["final_status"]
            for line in lines(root)
            if line["event"] == "inreq"
        ]

    async def test_enable_sets_disabled_and_reannounces(self) -> None:
        """D2 and *Agent Spec* ("`disabled` … Changed with the `enable` command"): setting it false
        then true follows in `spec.json`, and each change re-announces — the file, the diarium line,
        the announce."""
        async with self.tree() as root:
            agent, _ = await self.boot(root, heartbeat_interval=1000)
            # The start's announce wrote one line; each `enable` below adds one more.
            self.assertEqual(self._announce_count(root), 1)
            write_file(
                inbox_dir(root) / f"{rid(1)}.json", cmd_file(rid(1), "enable", {"enabled": False})
            )
            await wait_for(
                "the disabled spec and its re-announce",
                lambda: (
                    spec_path(root).exists()
                    and doc(spec_path(root)).get("disabled") is True
                    and doc(announce_path(root))["nuntium"] == f"agent {AGENT} is disabled"
                ),
                timeout=WATCH_SETTLE,
            )
            self.assertEqual(self._announce_count(root), 2)
            write_file(
                inbox_dir(root) / f"{rid(2)}.json", cmd_file(rid(2), "enable", {"enabled": True})
            )
            await wait_for(
                "the re-enabled spec and its re-announce",
                lambda: (
                    doc(spec_path(root)).get("disabled") is False
                    and doc(announce_path(root))["nuntium"] == f"agent {AGENT} is enabled"
                ),
                timeout=WATCH_SETTLE,
            )
            self.assertEqual(self._announce_count(root), 3)

    async def test_the_announce_line_is_on_disk_before_the_announce_file(self) -> None:
        """D-24: *"append `status`/`announce` events to `diarium.jsonl`, then write the announce file
        `nuntium/<agent_id>.n.json`"* — the line, then the file, in the one place every announcement goes
        through. The delay now sits before both writes, so the order is pinned the way the unit pins it:
        the `.n.json` write is slowed, and while it is in flight the diarium already carries the line. On
        a real agent, with `enable` and an `announce_delay` large enough that the boot is settled."""
        import actio._files as files_mod
        import actio._status as status_mod

        real_write = files_mod.write_json_atomic

        async def slow_write(path: str, obj: Any, tmp_dir: str, provider: Any) -> None:
            if path.endswith(".n.json"):
                await asyncio.sleep(0.3)  # the announce file's write is the slow one
            await real_write(path, obj, tmp_dir, provider)

        async with self.tree() as root:
            agent, _ = await self.boot(root, heartbeat_interval=1000, announce_delay=0.5)
            self.assertEqual(doc(announce_path(root))["nuntium"], f"agent {AGENT} is active")
            # The start's announce wrote one line; the `enable`'s will be the second.
            self.assertEqual(self._announce_count(root), 1)
            with mock.patch.object(status_mod, "write_json_atomic", slow_write):
                write_file(
                    inbox_dir(root) / f"{rid(1)}.json",
                    cmd_file(rid(1), "enable", {"enabled": False}),
                )
                # The line lands (the append is before the write); the slowed file write is in flight.
                await wait_for(
                    "the `enable`'s `announce` diarium line",
                    lambda: self._announce_count(root) == 2,
                    timeout=WATCH_SETTLE,
                )
                # While the slowed `.n.json` write is in flight, the file still carries the start's text.
                self.assertEqual(doc(announce_path(root))["nuntium"], f"agent {AGENT} is active")
                self.assertTrue(doc(spec_path(root)).get("disabled") is True)
                await wait_for(
                    "the announce file itself",
                    lambda: doc(announce_path(root))["nuntium"] == f"agent {AGENT} is disabled",
                    timeout=WATCH_SETTLE,
                )

    async def test_a_command_while_disabled_is_processed(self) -> None:
        """D0: "commands are processed even if the agent is disabled, so that it can be enabled
        again or shut down." With `disabled: true` in the spec, an `enable` back must land and
        clear it; *Callability rules* keeps the command path open for the same reason."""
        async with self.tree() as root:
            agent, _ = await self.boot(root, heartbeat_interval=1000)
            write_file(
                inbox_dir(root) / f"{rid(1)}.json", cmd_file(rid(1), "enable", {"enabled": False})
            )
            await wait_for(
                "the disabled spec",
                lambda: spec_path(root).exists() and doc(spec_path(root)).get("disabled") is True,
                timeout=WATCH_SETTLE,
            )
            write_file(
                inbox_dir(root) / f"{rid(2)}.json", cmd_file(rid(2), "enable", {"enabled": True})
            )
            await wait_for(
                "the disabled flag cleared by the command that a disabled agent still processes",
                lambda: doc(spec_path(root)).get("disabled") is False,
                timeout=WATCH_SETTLE,
            )

    async def test_ping_republishes_spec_and_status(self) -> None:
        """D2: "`ping` re-publishes both". Both files are rewritten and the announce is written
        again; the heartbeat is 1000 s out, so the fresh datetime can only be `ping`'s write from
        the ticked clock, not a tick's."""
        async with self.tree() as root:
            agent, clock = await self.boot(root, heartbeat_interval=1000)
            spec_before = doc(spec_path(root))["datetime"]
            status_before = doc(status_path(root))["datetime"]
            clock.tick(7)
            fresh = format_iso(clock.value())
            self.assertNotEqual(fresh, spec_before)
            self.assertNotEqual(fresh, status_before)
            write_file(inbox_dir(root) / f"{rid(1)}.json", cmd_file(rid(1), "ping", None))
            await wait_for(
                "ping to re-publish the spec with the fresh datetime",
                lambda: doc(spec_path(root))["datetime"] == fresh,
                timeout=WATCH_SETTLE,
            )
            await wait_for(
                "ping to re-publish the status with the fresh datetime",
                lambda: doc(status_path(root))["datetime"] == fresh,
                timeout=WATCH_SETTLE,
            )
            await wait_for(
                "ping to re-announce",
                lambda: doc(announce_path(root))["nuntium"] == f"agent {AGENT} is alive",
                timeout=WATCH_SETTLE,
            )

    async def test_a_command_writes_no_response(self) -> None:
        """D1: "no response file is ever written for `type=\"cmd\"`." After a command, no
        `<rid>.res.json` and no `<rid>.con.json` exist, the envelope is archived (D3), and the
        diarium carries one `inreq` line with `final_status` `completed`."""
        async with self.tree() as root:
            agent, _ = await self.boot(root, heartbeat_interval=1000)
            r = rid(1)
            write_file(inbox_dir(root) / f"{r}.json", cmd_file(r, "ping", None))
            await wait_for(
                "the command's completed inreq line",
                lambda: "completed" in self._inreq_final(root),
                timeout=WATCH_SETTLE,
            )
            inbox = inbox_dir(root)
            self.assertFalse((inbox / f"{r}.res.json").exists())
            self.assertFalse((inbox / f"{r}.con.json").exists())
            await wait_for(
                "the archived envelope to be gone from the inbox",
                lambda: not (inbox / f"{r}.json").exists(),
                timeout=WATCH_SETTLE,
            )

    async def test_a_command_from_an_unlisted_src_is_dropped(self) -> None:
        """D4: a command from a `src` not in `accepts_commands_from` is dropped without touching what
        peers see — `status.json`, `spec.json` and the announce file are **not** touched, and the
        diarium carries the `inreq` line with `final_status` `dropped`."""
        async with self.tree() as root:
            agent, _ = await self.boot(root, heartbeat_interval=1000)
            status_before = status_path(root).read_bytes()
            spec_before = spec_path(root).read_bytes()
            announce_before = announce_path(root).read_bytes()
            r = rid(9)
            # `gamma` is not in `accepts_commands_from` (only `alpha` and `beta` are).
            write_file(inbox_dir(root) / f"{r}.json", cmd_file(r, "ping", None, src="gamma"))
            await wait_for(
                "the dropped inreq line",
                lambda: "dropped" in self._inreq_final(root),
                timeout=WATCH_SETTLE,
            )
            self.assertEqual(status_path(root).read_bytes(), status_before)
            self.assertEqual(spec_path(root).read_bytes(), spec_before)
            self.assertEqual(announce_path(root).read_bytes(), announce_before)

    async def test_on_command_in_both_forms(self) -> None:
        """`on_command(name, handler)` in both frozen forms: the direct call and the decorator. The
        commands are never advertised, so the registration is asserted on the agent's own table."""
        async with self.tree() as root:
            agent, _ = self.build(root)

            async def direct_handler(params: Any, ctx: Any) -> None:
                return None

            agent.on_command("direct_cmd", direct_handler)

            @agent.on_command("decorated_cmd")
            async def decorated_handler(params: Any, ctx: Any) -> None:
                return None

            self.assertIn("direct_cmd", agent._commands)
            self.assertIn("decorated_cmd", agent._commands)
            self.assertIs(agent._commands["decorated_cmd"], decorated_handler)

    async def test_on_command_refuses_a_standard_name(self) -> None:
        """D0: the agent knows "either a protocol-standard command (`stop`, `enable`, `restart`,
        `ping`) or a custom command it implements internally"; the standard four are built-in, so
        `on_command` refuses to shadow them."""
        async with self.tree() as root:
            agent, _ = self.build(root)

            async def handler(params: Any, ctx: Any) -> None:
                return None

            for name in ("stop", "enable", "restart", "ping"):
                with self.assertRaises(ValueError):
                    agent.on_command(name, handler)

    async def test_on_command_refuses_a_duplicate(self) -> None:
        async with self.tree() as root:
            agent, _ = self.build(root)

            async def handler(params: Any, ctx: Any) -> None:
                return None

            agent.on_command("my_cmd", handler)
            with self.assertRaises(ValueError):
                agent.on_command("my_cmd", handler)

    async def test_on_command_needs_an_async_handler(self) -> None:
        async with self.tree() as root:
            agent, _ = self.build(root)

            def sync_handler(params: Any, ctx: Any) -> None:
                return None

            with self.assertRaises(TypeError):
                agent.on_command("sync_cmd", cast(CommandHandler, sync_handler))

    async def test_a_custom_command_runs_and_archives_completed(self) -> None:
        """D0 and D2: a name the agent "implements internally" is a command it knows. `on_command` says
        which names those are, and the handler runs before the envelope archives `completed` — the order
        the standard commands deliberately do not use, because for them the archive has to precede the
        lifecycle hook (D3, D-10).

        The registration is after `start()`, which is how an application writes it: the receiver holds the
        agent's own table, not a copy taken at start.
        """
        seen: list[tuple[str, str, Any]] = []
        async with self.tree() as root:
            agent, _ = await self.boot(root, heartbeat_interval=1000)

            async def noop(params: Any, ctx: Any) -> None:
                seen.append((ctx.rid, ctx.src, params))

            agent.on_command("noop", noop)
            r = rid(31)
            write_file(inbox_dir(root) / f"{r}.json", cmd_file(r, "noop", {"a": 1}))
            await wait_for(
                "the custom command's handler and its archive",
                lambda: bool(seen) and "completed" in self._inreq_final(root),
                timeout=WATCH_SETTLE,
            )
            self.assertEqual(
                seen, [(r, PEER, {"a": 1})], "the handler got the envelope it was sent"
            )
            self.assertEqual(self._inreq_final(root), ["completed"])
            # D3 does two things and does not fix their order: the record lands first and the deletions
            # follow, so the envelope's disappearance is waited for, not assumed. Slow the deletions and an
            # assertion written against the line would see the file still there.
            await wait_for(
                "the envelope's deletion, which D3 does after the record",
                lambda: not (inbox_dir(root) / f"{r}.json").exists(),
                timeout=WATCH_SETTLE,
            )

    async def test_a_custom_command_registered_before_start_runs_too(self) -> None:
        """The other half of "the receiver holds the agent's table": a name registered on a stopped agent
        is still a name the started agent answers. The pair of rows is the point — a table handed over as
        a snapshot, or as a default that `or` replaced with an empty dict, answers one of the two and not
        the other."""
        seen: list[str] = []
        async with self.tree() as root:
            agent, _ = self.build(root, heartbeat_interval=1000)

            async def early(params: Any, ctx: Any) -> None:
                seen.append(ctx.rid)

            agent.on_command("early", early)
            await agent.start()
            r = rid(32)
            write_file(inbox_dir(root) / f"{r}.json", cmd_file(r, "early", None))
            await wait_for(
                "the command of a name registered before start",
                lambda: bool(seen),
                timeout=WATCH_SETTLE,
            )
            self.assertEqual(self._inreq_final(root), ["completed"])
        self.assertEqual(seen, [r])

    async def test_a_custom_command_is_executed_before_it_is_archived(self) -> None:
        """D1 then D3: the command is *executed*, and only then is the envelope deleted and registered as
        `inreq` `completed`. What the handler can see while it runs is the proof of the order: its own
        envelope still in the inbox, and no record of the exchange in the diarium yet.

        The four standard commands deliberately run the other way round — for them the archive has to
        complete before the lifecycle hook (`stop` and `restart`: D3's "the archive is always completed
        before shutting down", and D-10's delay) — and a custom command has no shutdown to precede.
        """
        during: list[tuple[bool, bool]] = []
        async with self.tree() as root:
            agent, _ = await self.boot(root, heartbeat_interval=1000)

            async def during_handler(params: Any, ctx: Any) -> None:
                during.append(
                    (
                        (inbox_dir(root) / f"{ctx.rid}.json").exists(),
                        any(
                            (cast(dict[str, Any], line["event_data"]).get("req") or {}).get("rid")
                            == ctx.rid
                            for line in lines(root)
                            if line["event"] == "inreq"
                        ),
                    )
                )

            agent.on_command("during", during_handler)
            r = rid(35)
            write_file(inbox_dir(root) / f"{r}.json", cmd_file(r, "during", None))
            await wait_for(
                "the handler of the command that watches its own archive",
                lambda: bool(during),
                timeout=WATCH_SETTLE,
            )
            self.assertEqual(during, [(True, False)], "D1 before D3: executed, then archived")
            await wait_for(
                "the archive itself",
                lambda: (
                    self._inreq_final(root) == ["completed"]
                    and not (inbox_dir(root) / f"{r}.json").exists()
                ),
                timeout=WATCH_SETTLE,
            )

    async def test_a_custom_command_that_raises_archives_and_logs_once(self) -> None:
        """A handler's failure is an internal one, not a protocol state: D0 accepted the envelope, so D4 is
        ruled out and there is nothing to answer — commands generate no response. It archives `completed`
        and the operator gets one `log` line naming the command and who sent it."""
        async with self.tree() as root:
            agent, _ = await self.boot(root, heartbeat_interval=1000)

            async def broken(params: Any, ctx: Any) -> None:
                raise RuntimeError("handler said no")

            agent.on_command("broken", broken)
            r = rid(33)
            write_file(inbox_dir(root) / f"{r}.json", cmd_file(r, "broken", None))
            await wait_for(
                "the archive of the command whose handler raised",
                lambda: "completed" in self._inreq_final(root),
                timeout=WATCH_SETTLE,
            )
            logged = [
                str(line["event_data"])
                for line in lines(root)
                if line["event"] == "log" and "broken" in str(line["event_data"])
            ]
            self.assertEqual(len(logged), 1, f"the failed handler's report: {logged}")
            self.assertIn(PEER, logged[0])
            self.assertEqual(self._inreq_final(root), ["completed"])
            # Never answered: the sender's inbox holds no response for that rid.
            self.assertEqual(
                [p.name for p in inbox_dir(root, PEER).glob(f"{r}.*")],
                [],
                "commands generate no response",
            )

    async def test_an_unknown_command_is_dropped_and_the_reason_names_it(self) -> None:
        """D0's other branch: a name that is neither protocol-standard nor one the agent registered is
        dropped (D4) and never answered. The reason says which name, so the operator can tell a typo from
        an agent that was never taught it."""
        async with self.tree() as root:
            agent, _ = await self.boot(root, heartbeat_interval=1000)

            async def unused(params: Any, ctx: Any) -> None:
                return None

            agent.on_command("noop", unused)  # a table that is not empty, so the name matters
            r = rid(34)
            write_file(inbox_dir(root) / f"{r}.json", cmd_file(r, "nope", None))
            await wait_for(
                "the dropped inreq line for an unknown name",
                lambda: "dropped" in self._inreq_final(root),
                timeout=WATCH_SETTLE,
            )
            self.assertEqual(self._inreq_final(root), ["dropped"])
            self.assertEqual(
                [p.name for p in inbox_dir(root, PEER).glob(f"{r}.*")],
                [],
                "a dropped command is never answered",
            )


class RegistrationTest(AgentTest):
    """Lane C: the capability registrations and their schemas (D-19), and how they reach
    `spec.json`. The own side is strict (a bad schema is a registration error); the peer side is
    lenient (a schema that will not run here skips the check and logs once)."""

    async def test_a_good_capability_lands_in_the_spec_with_its_schema(self) -> None:
        """A valid capability reaches `spec.json` whole, its `actio.result` schema and all: the
        schema a peer validates against is the one the agent published."""
        async with self.tree() as root:
            agent, _ = await self.boot(root, caps={"summarize": quick_handler})
            caps = {c["name"]: c for c in doc(spec_path(root))["capabilities"]}
            self.assertIn("summarize", caps)
            self.assertEqual(caps["summarize"]["actio"]["result"], {"type": "object"})
            self.assertEqual(caps["summarize"]["parameters"], {"type": "object"})

    async def test_a_bad_own_schema_raises_and_leaves_the_registration_unchanged(self) -> None:
        """D-19 (own side): "a failing `check_schema` or an **unknown keyword** is a registration
        error." The `capability` call raises, and the rejected capability is not registered."""
        async with self.tree() as root:
            agent, _ = self.build(root)
            broken = cap("broken")
            broken["actio"]["result"] = {"type": "object", "bogusKeyword": True}  # unknown keyword
            with self.assertRaises(ValueError):
                agent.capability(broken, quick_handler)
            self.assertNotIn("broken", agent._capabilities)

    async def test_a_peers_bad_capability_is_skipped_and_logged_once(self) -> None:
        """D-19 (peer side): "a failing `check_schema`, or an error from the validator itself as
        opposed to a validation result, skips the checks and logs once." The skip is not fatal, and
        the log line is one, not one per call."""
        async with self.tree() as root:
            agent, _ = await self.boot(root)
            events: list[Any] = []
            agent.on_event(lambda e: events.append(e))
            broken = cap("echo")
            broken["actio"]["result"] = {"type": "object", "bogusKeyword": True}
            view = AgentView(
                id=PEER,
                folder=str(root / PEER),
                # only `spec["datetime"]` is read by `_peer_schema`; the rest satisfies the shape
                spec={
                    "id": PEER,
                    "actio_version": "0.1",
                    "datetime": TS_ISO,
                    "description": "a peer under test",
                    "accepts_commands_from": [],
                    "capabilities": [],
                    "security_support": [],
                    "security_posture": "trusted",
                },
                status={"id": PEER, "status": "idle", "datetime": TS_ISO, "capability_status": []},
                health="healthy",
                commands=False,
                capabilities={"echo": broken},
            )
            self.assertIsNone(agent._peer_schema(PEER, "echo", view))
            self.assertEqual(
                len(
                    [e for e in events if isinstance(e, LogEvent) and "checks skipped" in e.message]
                ),
                1,
            )
            # The same key again: the cache holds the null, and nothing is logged a second time.
            self.assertIsNone(agent._peer_schema(PEER, "echo", view))
            self.assertEqual(
                len(
                    [e for e in events if isinstance(e, LogEvent) and "checks skipped" in e.message]
                ),
                1,
            )

    async def test_registration_before_start_and_while_running_reach_the_spec(self) -> None:
        """A capability registered before `start` is in the spec the start publishes; one registered
        while running reaches `spec.json` on the next rebuild, which a `ping` is."""
        async with self.tree() as root:
            the_clock = Clock()
            agent = ActioAgent(
                id=AGENT,
                description="the registration test",
                accepts_commands_from=[AGENT, PEER],
                config=config_for(root, the_clock, heartbeat_interval=1000),
            )
            agent.capability(cap("early"), quick_handler)  # before start
            self.track(agent)
            await agent.start()
            names = [c["name"] for c in doc(spec_path(root))["capabilities"]]
            self.assertIn("early", names)
            agent.capability(cap("late"), quick_handler)  # while running
            write_file(inbox_dir(root) / f"{rid(1)}.json", cmd_file(rid(1), "ping", None))
            await wait_for(
                "the late registration to reach the spec on the ping's rebuild",
                lambda: "late" in [c["name"] for c in doc(spec_path(root))["capabilities"]],
            )
            self.assertIn("early", [c["name"] for c in doc(spec_path(root))["capabilities"]])

    async def test_a_duplicate_capability_name_raises(self) -> None:
        """The code's rule for a duplicate name is a registration-time `ValueError`, not a silent
        single entry: the second `capability` call with a taken name raises, and the first stands."""
        async with self.tree() as root:
            agent, _ = self.build(root)
            agent.capability(cap("same"), quick_handler)
            with self.assertRaises(ValueError):
                agent.capability(cap("same"), quick_handler)
            self.assertEqual(list(agent._capabilities), ["same"])


class PeerViewTest(AgentTest):
    """The peer view: what the callability rules leave usable (*Callability rules* 1-8), read through
    `agmen()` and `refresh()`. The view is asserted on, never the raw scan."""

    async def test_agmen_returns_the_current_view(self) -> None:
        """`agmen()` returns the current view, read-only, keyed by agent id; our own folder is in it
        (a self-call hangs on it, D-18)."""
        async with self.tree() as root:
            agent, _ = await self.boot(root)
            view = agent.agmen()
            self.assertIn(AGENT, view)
            self.assertEqual(view[AGENT].id, AGENT)

    async def test_refresh_returns_the_new_view(self) -> None:
        """`refresh()` runs a full scan now and returns the new view — the same mapping `agmen()`
        then returns (a frozen interface: "`refresh()` … it returns the new view")."""
        async with self.tree() as root:
            agent, _ = await self.boot(root)
            self.assertNotIn(PEER, agent.agmen())
            peer_tree(root)  # beta appears after the start
            new_view = await agent.refresh()
            self.assertIn(PEER, new_view)
            self.assertIn(PEER, agent.agmen())  # the refresh updated the view agmen() reads

    async def test_a_peer_with_a_usable_capability_is_in_the_view(self) -> None:
        """Rule 5.2 and 6: a peer whose capability is usable by us (no `accepts_from`) is in the
        view, with that capability."""
        async with self.tree() as root:
            agent, _ = await self.boot(root)
            peer_tree(root)  # beta offers `echo` to everyone
            await agent.refresh()
            self.assertIn(PEER, agent.agmen())
            self.assertIn("echo", agent.agmen()[PEER].capabilities)

    async def test_a_disabled_peer_is_in_the_view_without_its_capabilities(self) -> None:
        """Rule 1: "If agent B's spec has `disabled=true`, agent A will not consider agent B's
        capabilities. Commands can still be sent, so that the agent can be enabled again." A disabled
        peer that accepts our commands stays in the view, with no capabilities."""
        async with self.tree() as root:
            agent, _ = await self.boot(root)
            peer_tree(
                root, disabled=True, accepts=[AGENT]
            )  # beta is disabled, but we may command it
            await agent.refresh()
            self.assertIn(PEER, agent.agmen())
            self.assertEqual(agent.agmen()[PEER].capabilities, {})
            self.assertTrue(agent.agmen()[PEER].commands)

    async def test_a_peer_with_nothing_usable_is_discarded(self) -> None:
        """Rule 6: "If the previous filters show that no commands and no capabilities are usable by
        agent A, agent A will discard agent B." A peer that accepts no commands from us and offers no
        capability we may use is not in the view."""
        async with self.tree() as root:
            agent, _ = await self.boot(root)
            folder = root / "gamma"
            (folder / "inbox").mkdir(parents=True)
            # gamma's only capability is restricted to `beta`, and it accepts no commands from us.
            write_file(
                folder / "spec.json",
                {
                    "id": "gamma",
                    "actio_version": "0.1",
                    "datetime": TS_ISO,
                    "description": "a peer alpha cannot use",
                    "accepts_commands_from": [],
                    "capabilities": [
                        {
                            "name": "echo",
                            "description": "only for beta",
                            "parameters": {"type": "object"},
                            "actio": {"result": {"type": "object"}, "accepts_from": [PEER]},
                        }
                    ],
                    "security_support": [],
                    "security_posture": "trusted",
                },
            )
            write_file(
                folder / "status.json",
                {"id": "gamma", "status": "idle", "datetime": TS_ISO, "capability_status": []},
            )
            await agent.refresh()
            self.assertNotIn("gamma", agent.agmen())

    async def test_a_foreign_posture_peer_is_discarded(self) -> None:
        """Rule 3: "If agent A does not support the security features required by agent B's security
        posture, agent A will not consider agent B's specification." The core profile supports no
        feature, so a peer that requires any posture but `trusted` is not in the view."""
        async with self.tree() as root:
            agent, _ = await self.boot(root)
            peer_tree(root, peer="delta", posture="untrusted")
            await agent.refresh()
            self.assertNotIn("delta", agent.agmen())

    async def test_a_peer_we_share_no_namespace_with_is_not_considered(self) -> None:
        """Rule 2: "If agents A and B do not share at least one namespace (an agent in the `"*"`
        namespace shares a namespace with every agent), agent A will not consider agent B's
        specification." Our spec carries no `namespaces`, so it is in the `null` namespace: a peer
        in `["ns1"]` is not in the view, while the same peer in `[null]` or `["*"]` is.
        (*Callability rules*, `doc/actio_protocol.md:332`.)"""
        async with self.tree() as root:
            agent, _ = await self.boot(root)
            peer_tree(root, namespaces=["ns1"])
            await agent.refresh()
            self.assertNotIn(PEER, agent.agmen())
            peer_tree(root, namespaces=[None])
            await agent.refresh()
            self.assertIn(PEER, agent.agmen())
            peer_tree(root, namespaces=["*"])
            await agent.refresh()
            self.assertIn(PEER, agent.agmen())

    async def test_a_peer_that_will_not_respond_is_filtered_from_the_view(self) -> None:
        """Rule 7: "Agent A checks agent B's status and filters out agents with status 'inactive'
        or 'error', as they will not respond." A peer whose `status.json` is `inactive` — and one
        that is `error` — is out of the view, its capability otherwise usable.
        (*Callability rules*, `doc/actio_protocol.md:339`.)"""
        async with self.tree() as root:
            agent, _ = await self.boot(root)
            peer_tree(root, status="inactive")
            await agent.refresh()
            self.assertNotIn(PEER, agent.agmen())
            peer_tree(root, status="error")
            await agent.refresh()
            self.assertNotIn(PEER, agent.agmen())

    async def test_a_zombie_peer_is_flagged_not_filtered(self) -> None:
        """Rule 8: agents whose health is "degraded" (more than 100 s since the last status update)
        or "zombie" (more than 600 s) are flagged, not filtered out: "The protocol does not impose
        any restriction on them." A peer whose `status.json` is 700 s old is in the view, with
        `health` `zombie` — the assertion is presence, not absence.
        (*Callability rules*, `doc/actio_protocol.md:340`.)"""
        async with self.tree() as root:
            agent, _ = await self.boot(root)
            stale = TS - 700.0  # 700 s before the suite's fixed clock: past the 600 s zombie bound
            peer_tree(
                root,
                status_datetime=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(stale)),
            )
            await agent.refresh()
            self.assertIn(PEER, agent.agmen())
            self.assertEqual(agent.agmen()[PEER].health, "zombie")


class ScanTest(AgentTest):
    """D-17: the scan that keeps the view current without any `refresh()` call."""

    async def test_the_view_gains_a_later_peer_without_refresh(self) -> None:
        """D-17: "alpha runs, beta starts afterwards, and with no `refresh()` anywhere `alpha.agmen()`
        gains beta within the debounce plus a named margin." The assertion is that the view gains beta
        with **no call** at all; a mutant that drops the scan's scheduling fails it. The margin is a
        bound on the wait, not a sleep: the fact asserted is the gain, and it must come for free."""
        async with self.tree() as root:
            agent, _ = await self.boot(root, nuntium_debounce=0.2)
            self.assertNotIn(PEER, agent.agmen())
            # beta starts afterwards: its folder and its announce land in the tree.
            peer_tree(root)
            write_file(
                root / "nuntium" / f"{PEER}.n.json",
                {
                    "id": PEER,
                    "datetime": TS_ISO,
                    "ts": int(TS),
                    "nuntium": f"agent {PEER} is active",
                },
            )
            DEBOUNCE = 0.2  # the configured nuntium debounce
            MARGIN = 2.0  # the named margin: a bound, so load cannot flip the verdict
            await wait_for(
                "the view to gain beta without any refresh() call",
                lambda: PEER in agent.agmen(),
                timeout=DEBOUNCE + MARGIN,
            )
            self.assertIn(PEER, agent.agmen())


class SelfCallTest(AgentTest):
    """D-18: the self-call, served through the same files as any other."""

    async def test_a_self_call_is_served_through_the_own_inbox(self) -> None:
        """D-18: "A self-call is no special case: it covers its own destination inbox just like any
        other destination." An agent MAY call itself (*Callability rules*: "the protocol does not
        inhibit it"); the request lands in its own inbox, the outcome is `confirmed` with the archive
        intact, and the diarium carries both an `inreq` and an `outreq` line."""
        async with self.tree() as root:
            agent, _ = await self.boot(root, caps={"summarize": quick_handler}, confirm_timeout=0.2)
            outcome = await agent.request(AGENT, "summarize", {"text": "hi"}, timeout=5)
            self.assertEqual(outcome.final_status, "confirmed")
            self.assertTrue(any(line["event"] == "outreq" for line in lines(root)))
            # The receiver archives `confirm_timeout` after the response: both sides then carry a line.
            await wait_for(
                "the self-call's `inreq` line to land after the confirm timeout",
                lambda: any(line["event"] == "inreq" for line in lines(root)),
                timeout=WATCH_SETTLE,
            )
            self.assertTrue(any(line["event"] == "inreq" for line in lines(root)))
            # The exchange is archived: its files are gone from the (own) inbox.
            await wait_for(
                "the self-call's archive to empty the inbox",
                lambda: not list(inbox_dir(root).iterdir()),
                timeout=WATCH_SETTLE,
            )
            self.assertIsNone(agent._restart_task)  # the delay is 10 s: it is not merely sleeping


class TwoAgentTest(AgentTest):
    """Two live agents in one tree, talking through the folders.

    Every request test before this one talked to a **fake peer**: it wrote files under `beta/` by
    hand and no agent ran there. Here both `alpha` and `beta` are live `ActioAgent`s in the same
    `actio_tree()` root, serving each other's inboxes. `ActioAgent` takes its folder from
    `config.root` and its own id, so the second agent differs from `build` only in id and defaults;
    both keep `addAsyncCleanup(agent.stop)`, so the base class' leftover check covers both.
    """

    CALL_BOUND = 10.0  # the row's bound on a caller's wait: real latency here is milliseconds

    def build_peer(
        self,
        root: Path,
        *,
        caps: dict[str, CapabilityHandler] | None = None,
        accepts: list[str] | None = None,
        clock: Clock | None = None,
        **cfg_over: Any,
    ) -> tuple[ActioAgent, Clock]:
        """The second live agent, `beta`, in the same tree. Only `alpha` may command it by default:
        a `gamma` envelope is the D4 foreign one."""
        the_clock = clock if clock is not None else Clock()
        agent = ActioAgent(
            id=PEER,
            description="the second live agent",
            accepts_commands_from=accepts if accepts is not None else [AGENT],
            config=config_for(root, the_clock, **cfg_over),
        )
        for name, handler in (caps or {}).items():
            agent.capability(cap(name), handler)
        self.track(agent)
        return agent, the_clock

    async def _see(self, alpha: ActioAgent, name: str | None = None) -> None:
        """Wait until `alpha`'s view carries `beta` (and, if named, that capability) — no `refresh`."""

        def there() -> bool:
            view = alpha.agmen()
            if PEER not in view:
                return False
            return name is None or name in view[PEER].capabilities

        await wait_for(
            f"alpha's view to gain beta{'' if name is None else f' and {name}'}",
            there,
            timeout=WATCH_SETTLE,
        )

    async def test_a_round_trip_between_two_live_agents(self) -> None:
        """*Envelope lifecycle* / D-11: `alpha` (no capabilities) requests `echo` from a live `beta`;
        the outcome is `confirmed` and carries the handler's result, `alpha`'s diarium has an `outreq`
        line with `final_status: "confirmed"`, `beta`'s an `inreq` line with the same, and `beta`'s
        inbox is empty again with the forum holding nothing. The `inreq` line is the archive's: it is
        written when the exchange is archived, so the test waits for it."""
        async with self.tree() as root:
            alpha, _ = await self.boot(root, confirm_timeout=0.2)
            beta, _ = self.build_peer(root, caps={"echo": echo_handler}, confirm_timeout=0.2)
            await beta.start()
            await self._see(alpha, "echo")
            outcome = await alpha.request(PEER, "echo", {"text": "hello"}, timeout=10)
            self.assertEqual(outcome.final_status, "confirmed")
            assert outcome.response is not None  # a confirmed outcome carries the response body
            self.assertEqual(outcome.response["result"], {"echoed": "hello"})
            # `alpha`'s side: the `outreq` line, `confirmed`.
            self.assertTrue(
                any(
                    line["event"] == "outreq"
                    and cast(dict[str, Any], line["event_data"])["final_status"] == "confirmed"
                    for line in lines(root, AGENT)
                )
            )
            # `beta`'s side: the `inreq` line, `confirmed` (the archive lands it; the timeout is short).
            await wait_for(
                "beta's confirmed inreq line",
                lambda: any(
                    line["event"] == "inreq"
                    and cast(dict[str, Any], line["event_data"])["final_status"] == "confirmed"
                    for line in lines(root, PEER)
                ),
                timeout=WATCH_SETTLE,
            )
            # The exchange is archived: `beta`'s inbox is empty again, and the forum holds nothing.
            await wait_for(
                "beta's inbox to empty",
                lambda: not list(inbox_dir(root, PEER).iterdir()),
                timeout=WATCH_SETTLE,
            )
            self.assertEqual(list((root / "forum").iterdir()), [])

    async def test_d8_busy_and_idle_across_the_wire(self) -> None:
        """D-8 across the wire: while `beta`'s handler is parked, `beta/status.json` reads `busy`;
        after it returns, `idle`. Pinned on the file, not on internals: a state change re-evaluates
        busy and publishes it, so the file flips on the handler's start and end, not on a tick."""
        async with self.tree() as root:
            release = asyncio.Event()

            async def parking_handler(params: Any, ctx: Any) -> dict[str, Any]:
                await release.wait()
                return {"text": "done"}

            alpha, _ = await self.boot(root)
            beta, _ = self.build_peer(root, caps={"park": parking_handler})
            await beta.start()
            await self._see(alpha, "park")
            task = asyncio.create_task(alpha.request(PEER, "park", {"n": 1}, timeout=30))
            # The handler is parked: `beta`'s status is `busy`.
            await wait_for(
                "beta's status to read busy while its handler is parked",
                lambda: (
                    status_path(root, PEER).exists()
                    and doc(status_path(root, PEER))["status"] == "busy"
                ),
                timeout=WATCH_SETTLE,
            )
            release.set()
            outcome = await task
            self.assertEqual(outcome.final_status, "confirmed")
            # After the handler returns, `beta`'s status is `idle` again.
            await wait_for(
                "beta's status to read idle after its handler returns",
                lambda: doc(status_path(root, PEER))["status"] == "idle",
                timeout=WATCH_SETTLE,
            )

    async def test_d17_the_view_gains_a_later_live_peer(self) -> None:
        """D-17 between two agents: `alpha` starts first; `beta` starts and announces; `alpha.agmen()`
        gains `beta` and its capability **without any `refresh()` call** — `alpha`'s own `nuntium`
        watch did it. The control is the debounced scan (a body that returns at once) must fail this
        too. The margin is a bound on the wait under parallel load, not a sleep: the fact asserted is
        the gain, and it must come for free."""
        async with self.tree() as root:
            alpha, _ = await self.boot(root, nuntium_debounce=0.2)
            self.assertNotIn(PEER, alpha.agmen())
            beta, _ = self.build_peer(root, caps={"echo": echo_handler})
            # `beta` starts and announces; `alpha`'s `nuntium` watch triggers the debounced scan.
            start_beta = asyncio.create_task(beta.start())
            DEBOUNCE = 0.2  # the configured `nuntium_debounce`
            MARGIN = 5.0  # the named margin: a bound, so load cannot flip the verdict
            await wait_for(
                "alpha's view to gain beta and its echo capability, with no refresh() call",
                lambda: PEER in alpha.agmen() and "echo" in alpha.agmen()[PEER].capabilities,
                timeout=DEBOUNCE + MARGIN,
            )
            await start_beta
            self.assertIn(PEER, alpha.agmen())
            self.assertIn("echo", alpha.agmen()[PEER].capabilities)

    async def test_a_cancellation_across_the_wire(self) -> None:
        """A cancellation across the wire: `alpha` requests a capability whose handler is one long
        `await` with no safe point of its own; `alpha`'s task is cancelled; `beta` sets `ctx.cancelled`
        and cancels the handler's task, so the handler is interrupted at its `await`, records that the
        flag was set, and re-raises (*Envelope lifecycle*, "Cancelled during work": the work is
        stopped and cleaned, `../doc/actio_protocol.md:499`, and the reference aborts it the same way at
        `../actio-ts/src/receiver.ts:441`); `beta` answers the cancellation per *Envelope
        lifecycle*; both diariums end `cancelled`; nothing is armed on either side afterwards. Control:
        do not cancel the handler task — the handler sleeps on, `alpha`'s exchange ends `abandoned`, and
        this row fails on the recorded flag."""
        async with self.tree() as root:
            seen: dict[str, Any] = {}

            async def cancel_handler(params: Any, ctx: Any) -> dict[str, Any]:
                try:
                    await asyncio.sleep(30)  # work that is nothing but an `await`
                except asyncio.CancelledError:
                    seen["flag"] = ctx.cancelled.is_set()
                    raise
                seen["finished"] = True
                return {"text": "not cancelled"}

            alpha, _ = await self.boot(root, confirm_timeout=0.2, cancel_wait_timeout=10.0)
            beta, _ = self.build_peer(
                root, caps={"cancel_echo": cancel_handler}, confirm_timeout=0.2
            )
            await beta.start()
            await self._see(alpha, "cancel_echo")
            task = asyncio.create_task(
                alpha.request(PEER, "cancel_echo", {"text": "x"}, timeout=30)
            )
            # The request is in `beta`'s inbox and the handler is parked.
            await wait_for(
                "the request in beta's inbox",
                lambda: any(p.name.endswith(".json") for p in inbox_dir(root, PEER).iterdir()),
                timeout=WATCH_SETTLE,
            )
            # Cancel `alpha`'s task: its exchange task writes the `.can.json` (semantics 1).
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
            # The handler was interrupted at its `await`, with the flag set.
            await wait_for(
                "the handler to record the cancellation",
                lambda: seen.get("flag") is True,
                timeout=WATCH_SETTLE,
            )
            self.assertNotIn("finished", seen, "the handler never ran to its end")
            # `beta` answered the cancellation; its `inreq` line ends `cancelled`.
            await wait_for(
                "beta's inreq line to end cancelled",
                lambda: any(
                    line["event"] == "inreq"
                    and cast(dict[str, Any], line["event_data"])["final_status"] == "cancelled"
                    for line in lines(root, PEER)
                ),
                timeout=WATCH_SETTLE,
            )
            # `alpha`'s `outreq` line ends `cancelled`.
            await wait_for(
                "alpha's outreq line to end cancelled",
                lambda: any(
                    line["event"] == "outreq"
                    and cast(dict[str, Any], line["event_data"])["final_status"] == "cancelled"
                    for line in lines(root, AGENT)
                ),
                timeout=WATCH_SETTLE,
            )
            # Nothing is armed on either side afterwards: the exchange task ended, the inbox is empty.
            await wait_for(
                "the exchange task to end and beta's inbox to empty",
                lambda: (
                    not any(
                        not t.done() and t.get_name().startswith("actio.out.")
                        for t in asyncio.all_tasks()
                    )
                    and not list(inbox_dir(root, PEER).iterdir())
                ),
                timeout=WATCH_SETTLE,
            )

    async def test_a_handler_that_only_awaits_ends_the_exchange_cancelled(self) -> None:
        """*Envelope lifecycle*, 'Cancelled during work' (`../doc/actio_protocol.md:499`: the work is
        stopped and cleaned), with a handler that never looks at the flag: the work is one long
        `await`, and a caller that asks to cancel still ends the exchange `cancelled` — `beta` sets
        `ctx.cancelled` and cancels the handler's task, so the handler is interrupted at its `await`
        and `alpha` gets the cancellation response. Measured without the task cancellation: the
        handler sleeps on, `alpha` ends `abandoned` with no response, and the handler records
        nothing."""
        async with self.tree() as root:
            seen: dict[str, Any] = {}

            async def sleepy(params: Any, ctx: Any) -> dict[str, Any]:
                try:
                    await asyncio.sleep(30)
                except asyncio.CancelledError:
                    seen["flag"] = ctx.cancelled.is_set()
                    raise
                return {"text": "slept"}

            alpha, _ = await self.boot(root, confirm_timeout=0.2, cancel_wait_timeout=10.0)
            beta, _ = self.build_peer(root, caps={"sleepy": sleepy}, confirm_timeout=0.2)
            await beta.start()
            await self._see(alpha, "sleepy")
            cancel = asyncio.Event()
            call = asyncio.ensure_future(
                alpha.request(PEER, "sleepy", {"text": "x"}, timeout=30, cancel=cancel)
            )
            # The request is in `beta`'s inbox, so the handler is inside its `await`.
            await wait_for(
                "the request in beta's inbox",
                lambda: any(p.name.endswith(".json") for p in inbox_dir(root, PEER).iterdir()),
                timeout=WATCH_SETTLE,
            )
            cancel.set()
            out = await asyncio.wait_for(call, self.CALL_BOUND)
            self.assertEqual(out.final_status, "cancelled")
            response = out.response
            assert response is not None
            self.assertIs(response["cancellation"], True, "the A.3 cancellation response")
            self.assertIsNone(response["result"])
            self.assertEqual(
                seen.get("flag"),
                True,
                "the handler's task was cancelled at its `await`, with `ctx.cancelled` set",
            )

    async def test_a_result_that_cannot_be_written_answers_an_error(self) -> None:
        """A handler whose result cannot be written — a `set`, which the one JSON writer refuses
        rather than coerces — is the handler's failure, not a silence: `beta` answers `error: true`
        with a result of `{"msg": …}` and no `code` (the error result's schema,
        `../doc/actio_protocol.md:533`), `alpha` confirms, and the exchange ends `confirmed`. Measured
        without the check: no response is written at all, `beta` logs `<rid> left unsettled`, and
        `alpha` ends `abandoned`."""
        async with self.tree() as root:

            async def setty(params: Any, ctx: Any) -> dict[str, Any]:
                return {"a set": {1, 2}}

            alpha, _ = await self.boot(root, confirm_timeout=0.2)
            beta, _ = self.build_peer(root, caps={"setty": setty}, confirm_timeout=0.2)
            await beta.start()
            await self._see(alpha, "setty")
            out = await asyncio.wait_for(
                alpha.request(PEER, "setty", {"text": "x"}, timeout=30), self.CALL_BOUND
            )
            self.assertEqual(out.final_status, "confirmed", "answered, and confirmed by its caller")
            response = out.response
            assert response is not None
            self.assertIs(response["error"], True)
            self.assertIs(response["cancellation"], False)
            result = response["result"]
            assert isinstance(result, dict)
            self.assertIn("msg", result)
            self.assertNotIn(
                "code", result, "a handler failure that is not an `ActioError`: no code"
            )

    async def test_a_command_across_the_wire(self) -> None:
        """A command across the wire: `alpha` sends `enable` to `beta` through the requestor's command
        path (not a hand-written file); `beta`'s spec gains `disabled` and then clears it, and `beta`'
        diarium carries the `inreq` lines with `final_status: "completed"` (D3). A disabled peer that
        accepts our commands stays in the view (*Callability rules*), so the second command reaches it."""
        async with self.tree() as root:
            alpha, _ = await self.boot(root, heartbeat_interval=1000)
            beta, _ = self.build_peer(root, heartbeat_interval=1000)
            await beta.start()
            await self._see(alpha)  # a peer that accepts our commands is in the view
            # First disable `beta`: its spec gains `disabled: true`.
            await alpha.command(PEER, "enable", {"enabled": False})
            await wait_for(
                "beta's spec to gain disabled",
                lambda: (
                    spec_path(root, PEER).exists()
                    and doc(spec_path(root, PEER)).get("disabled") is True
                ),
                timeout=WATCH_SETTLE,
            )
            # Then enable it: its spec clears `disabled`.
            await alpha.command(PEER, "enable", {"enabled": True})
            await wait_for(
                "beta's spec to clear disabled",
                lambda: doc(spec_path(root, PEER)).get("disabled") is not True,
                timeout=WATCH_SETTLE,
            )
            # `beta`'s diarium carries the `completed` `inreq` lines (D3), one per command.
            self.assertEqual(
                [
                    cast(dict[str, Any], line["event_data"])["final_status"]
                    for line in lines(root, PEER)
                    if line["event"] == "inreq"
                ],
                ["completed", "completed"],
            )

    async def test_a_foreign_command_is_dropped(self) -> None:
        """D4 across the wire: a command from a `src` not in `beta`'s `accepts_commands_from` is dropped
        without touching what peers see — `beta`'s `status.json`, `spec.json` and the announce file are
        byte-for-byte what they were, and the diarium carries the `inreq` line with `final_status:
        "dropped". The envelope is written by hand, as a foreign peer would write it."""
        async with self.tree() as root:
            alpha, _ = await self.boot(root, heartbeat_interval=1000)
            # `beta` accepts commands from `alpha` only: `gamma`'s command is the D4 foreign one.
            beta, _ = self.build_peer(root, accepts=[AGENT], heartbeat_interval=1000)
            await beta.start()
            await wait_for(
                "beta's spec, status and announce to be settled",
                lambda: (
                    spec_path(root, PEER).exists()
                    and status_path(root, PEER).exists()
                    and announce_path(root, PEER).exists()
                ),
                timeout=WATCH_SETTLE,
            )
            status_before = status_path(root, PEER).read_bytes()
            spec_before = spec_path(root, PEER).read_bytes()
            announce_before = announce_path(root, PEER).read_bytes()
            # A hand-written command envelope from `gamma` (not in `beta`'s `accepts_commands_from`).
            r = rid(7)
            write_file(
                inbox_dir(root, PEER) / f"{r}.json",
                cmd_file(r, "enable", {"enabled": False}, src="gamma", dst=PEER),
            )
            await wait_for(
                "the dropped inreq line",
                lambda: any(
                    line["event"] == "inreq"
                    and cast(dict[str, Any], line["event_data"])["final_status"] == "dropped"
                    for line in lines(root, PEER)
                ),
                timeout=WATCH_SETTLE,
            )
            self.assertEqual(status_path(root, PEER).read_bytes(), status_before)
            self.assertEqual(spec_path(root, PEER).read_bytes(), spec_before)
            self.assertEqual(announce_path(root, PEER).read_bytes(), announce_before)

    # --- the forum's ownership: a response attachment's window ------------------------------------------

    async def test_a_response_attachment_precedes_the_response_and_leaves_with_the_archive(
        self,
    ) -> None:
        """The ownership table gives response attachments to the receiver: written at `A2` in `forum`,
        deleted at the archive (`A4`), and the archive is what the confirmation starts. So a caller that
        reads one after `request()` returns is racing `A4` and winning — 20 of 20 readable measures a race,
        not a guarantee. Both ends are pinned here across the wire through the public API: the file is in
        the shared forum while `beta`'s handler is still parked and no `.res.json` exists yet, so the
        responder's own writes put it there first; the archived `inreq` lists it; and it is gone once
        `beta` archives. A caller that needs bytes puts them in `result` — the protocol opens no window.
        """
        released = asyncio.Event()

        async def publishing(params: Any, ctx: Any) -> dict[str, Any]:
            await ctx.publish_attachment(
                Attachment(name="notes/out.txt", data=b"the answer's own file")
            )
            await released.wait()  # hold the exchange open: no response file yet
            return {"text": "done"}

        async with self.tree() as root:
            alpha, _ = await self.boot(root)
            beta, _ = self.build_peer(root, caps={"notes": publishing})
            await beta.start()
            await self._see(alpha, "notes")
            call = asyncio.create_task(alpha.request(PEER, "notes", {}, timeout=0))

            def request_rid() -> str | None:
                # The exchange's own rid, from the wire: the request file is `<rid>.json` in the
                # peer's inbox, and it lands at B1 — before the handler runs, let alone before
                # any attachment. A glob over `*.res/` would name some rid's file, not this
                # exchange's.
                for path in inbox_dir(root, PEER).iterdir():
                    if path.name.endswith(".json") and path.name.count(".") == 1:
                        return path.name[: -len(".json")]
                return None

            await wait_for(
                "the request file in the peer's inbox",
                lambda: request_rid() is not None,
                timeout=WATCH_SETTLE,
            )
            rid = cast(str, request_rid())
            forum_file = root / "forum" / f"{rid}.res" / "notes" / "out.txt"
            await wait_for(
                "the response attachment in the shared forum",
                lambda: forum_file.exists(),
                timeout=WATCH_SETTLE,
            )
            self.assertEqual(forum_file.read_bytes(), b"the answer's own file")
            # The handler is parked: the file is in the forum before any response exists to list it.
            self.assertEqual(list(inbox_dir(root, PEER).glob("*.res.json")), [])
            released.set()
            outcome = await call
            self.assertEqual(outcome.final_status, "confirmed")
            # `confirmed` is `alpha`'s confirmation landing: `beta`'s archive, and its `inreq` line, follow
            # it. Wait for the line before reading it — 3.13 caught this read racing its own subject.
            await wait_for(
                "beta's inreq line for the exchange",
                lambda: any(line["event"] == "inreq" for line in lines(root, PEER)),
                timeout=WATCH_SETTLE,
            )
            archived = [
                cast(dict[str, Any], line["event_data"])
                for line in lines(root, PEER)
                if line["event"] == "inreq"
            ]
            self.assertEqual([line["final_status"] for line in archived], ["confirmed"])
            # the archived record names the exchange's own rid
            self.assertEqual(cast("dict[str, Any]", archived[0]["req"])["rid"], rid)
            res = cast(dict[str, Any], archived[0]["res"])
            self.assertEqual(
                cast(dict[str, Any], res["response"])["attachments"],
                [forum_file.relative_to(root / "forum").as_posix()],
            )
            await wait_for(
                "beta's archive to take the attachment",
                lambda: not forum_file.exists(),
                timeout=WATCH_SETTLE,
            )
            self.assertFalse(forum_file.exists())

    async def test_the_request_facade_carries_the_d25_items_and_the_callback(self) -> None:
        """*Public API*: `agent.request` takes D-25 items and an `on_attachments` callback, and passes
        both through to the lane. The item is an `Attachment`, not a bare path: against the pre-D-25
        signature (`Sequence[str]`) this call site does not type-check. The callback gets the captured
        response's attachment path, in order, before the confirmation - so a facade that drops the
        callback fails this row on the first assertion after the call, and one that drops the item type
        fails it at the type-check.

        Waits for: the request file in `beta`'s inbox — the handler parks after publishing, so the file
        stays there until the row has read it — then the call's confirmation.
        """
        got: list[list[str]] = []
        released = asyncio.Event()

        async def cb(paths: list[str], info: AttachmentsInfo) -> None:
            got.append(list(paths))

        async def publishing(params: Any, ctx: Any) -> dict[str, Any]:
            await ctx.publish_attachment(Attachment(name="out.txt", data=b"the answer's own file"))
            await (
                released.wait()
            )  # park: the request file stays in the inbox until the row reads it
            return {"text": "done"}

        async with self.tree() as root:
            alpha, _ = await self.boot(root, confirm_timeout=0.2)
            beta, _ = self.build_peer(root, caps={"notes": publishing}, confirm_timeout=0.2)
            await beta.start()
            await self._see(alpha, "notes")
            call = asyncio.create_task(
                alpha.request(
                    PEER,
                    "notes",
                    {},
                    attachments=[Attachment(name="in.txt", data=b"the request's own file")],
                    on_attachments=cb,
                    timeout=0,
                )
            )

            def request_rid() -> str | None:
                for path in inbox_dir(root, PEER).iterdir():
                    if path.name.endswith(".json") and path.name.count(".") == 1:
                        return path.name[: -len(".json")]
                return None

            await wait_for(
                "the request file in the peer's inbox",
                lambda: request_rid() is not None,
                timeout=WATCH_SETTLE,
            )
            rid = cast(str, request_rid())
            req = json.loads((inbox_dir(root, PEER) / f"{rid}.json").read_text(encoding="utf-8"))
            self.assertEqual(
                req["request"]["attachments"], [f"{rid}.req/in.txt"]
            )  # the item, on the wire
            released.set()
            outcome = await asyncio.wait_for(call, self.CALL_BOUND)
            self.assertEqual(outcome.final_status, "confirmed")
            self.assertEqual(
                got, [[str(root / "forum" / f"{rid}.res" / "out.txt")]]
            )  # in order, before the confirmation
            self.assertEqual(
                outcome.attachments, [f"{rid}.res/out.txt"]
            )  # What the response listed

    # --- semantics 6: the protocol's I/O has a thread pool of its own --------------------------------

    async def test_a_storm_of_blocking_handlers_does_not_delay_a_quiet_request(self) -> None:
        """semantics 6 tells the user to put blocking work in `asyncio.to_thread`, and that work shares
        asyncio's default pool. The protocol's own calls take a hop on a pool of their own, so they cannot
        queue behind a user's jobs: with the default pool full of handlers each asleep 1.5 s, a quiet
        `echo` round trip still answers in under 0.5 s. Sharing the pool, the same call waits seconds —
        which is what a peer reads as `degraded`, and then `zombie`."""
        workers = min(
            32, (os.cpu_count() or 1) + 4
        )  # asyncio's own default pool size, by its own formula
        ground = 1.5

        async def grinding(params: Any, ctx: Any) -> dict[str, Any]:
            await asyncio.to_thread(time.sleep, ground)  # the blocking work semantics 6 points at
            return {"text": "ground"}

        async with self.tree() as root:
            alpha, _ = await self.boot(root)
            beta, _ = self.build_peer(root, caps={"echo": echo_handler, "grind": grinding})
            await beta.start()
            await self._see(alpha, "grind")
            storm = [
                asyncio.create_task(alpha.request(PEER, "grind", {}, timeout=0))
                for _ in range(
                    workers + 4
                )  # more jobs than the pool has workers: the queue is certain
            ]
            await asyncio.sleep(0.2)  # the handlers are in their threads by now
            started = time.perf_counter()
            outcome = await asyncio.wait_for(alpha.request(PEER, "echo", {"n": 1}, timeout=0), 10.0)
            took = time.perf_counter() - started
            self.assertEqual(outcome.final_status, "confirmed")
            self.assertLess(
                took,
                0.5,
                f"a quiet request waited {took:.2f}s behind the storm: the protocol's calls are sharing "
                "a thread pool with user work",
            )
            for task in storm:
                task.cancel()
            await asyncio.gather(*storm, return_exceptions=True)

    # --- D-22's teardown: an answer that cannot be written ---------------------------------------

    async def test_a_stop_after_losing_its_own_inbox_still_ends_inactive(self) -> None:
        """D-22 and D-9: `beta`'s inbox is removed while a request is parked in its handler. The code-300
        answer cannot be written, so the exchange stays unsettled with one `log` line naming its rid, and the
        teardown goes on to the end: `stop()` returns, `inactive` is on disk, and the unwritable answer raised
        out of step 3 before, so C1, the requestor, the heartbeat and the watcher's close never ran."""
        grace = 0.1
        parked, release = asyncio.Event(), asyncio.Event()

        async def parking(params: Any, ctx: Any) -> dict[str, Any]:
            parked.set()
            await release.wait()
            return {"text": "too late"}

        async with self.tree() as root:
            messages: list[str] = []
            beta, _ = self.build_peer(root, caps={"park": parking}, stop_grace=grace)
            beta.on_event(lambda e: messages.append(e.message) if isinstance(e, LogEvent) else None)
            await beta.start()
            alpha, _ = await self.boot(root, stop_grace=grace)
            await self._see(alpha, "park")
            call = asyncio.create_task(alpha.request(PEER, "park", {}, timeout=0))
            await wait_for("beta's handler to start", parked.is_set, timeout=WATCH_SETTLE)
            (envelope,) = [p.name for p in inbox_dir(root, PEER).glob("*.json")]
            r = envelope[: -len(".json")]
            shutil.rmtree(inbox_dir(root, PEER))
            # D-22: losing its own inbox puts `beta` in `error`, once, and the receiver stays until `stop`.
            await wait_for(
                "beta to enter error after losing its inbox",
                lambda: (
                    status_path(root, PEER).exists()
                    and doc(status_path(root, PEER))["status"] == "error"
                ),
                timeout=WATCH_SETTLE,
            )
            try:
                await asyncio.wait_for(asyncio.shield(beta.stop()), 10.0)
                self.assertEqual(doc(status_path(root, PEER))["status"], "inactive")
                lost = [m for m in messages if "cannot be written" in m]
                self.assertEqual(len(lost), 1, f"the unwritable answer reported: {lost}")
                self.assertIn(r, lost[0])
                # The exchange is unsettled, so no `inreq` line was owed, and the inbox folder is gone:
                # the tree holds neither envelope nor response of it.
                self.assertFalse(inbox_dir(root, PEER).exists())
            finally:
                # `alpha` waits on a response that will not come: the row ends its own caller.
                release.set()
                call.cancel()
                await asyncio.gather(call, return_exceptions=True)

    # --- D-18: the exchange is one task, whoever cancels the caller --------------------------------

    async def test_a_giving_up_caller_wakes_its_exchange_and_the_peer_stops_at_once(
        self,
    ) -> None:
        """A caller that gives up with `timeout=0` (no `cancel` event, nothing arriving in the peer's
        inbox for its exchange) still ends the exchange at once: the give-up wakes the exchange's own
        watch, `B4` is written immediately, and `beta`'s handler is interrupted within a second — not
        at the watcher's 5 s audit tick (*Issue a request*, `../doc/actio_protocol.md:859`: "timeout /
        give up → `B4`"). Measured without the wake: `.can.json` lands at 5.04-5.05 s in 3/3 runs, and
        `beta`'s handler keeps running five seconds after its caller left."""
        async with self.tree() as root:
            stopped = asyncio.Event()
            when: dict[str, float] = {}

            async def sleepy(params: Any, ctx: Any) -> dict[str, Any]:
                try:
                    await asyncio.sleep(30)
                except asyncio.CancelledError:
                    when["stopped"] = asyncio.get_running_loop().time()
                    stopped.set()
                    raise
                return {"text": "slept"}

            alpha, _ = await self.boot(root, confirm_timeout=0.2, cancel_wait_timeout=10.0)
            beta, _ = self.build_peer(root, caps={"sleepy": sleepy}, confirm_timeout=0.2)
            await beta.start()
            await self._see(alpha, "sleepy")
            call = asyncio.ensure_future(alpha.request(PEER, "sleepy", {"text": "x"}, timeout=0))
            # The request is in `beta`'s inbox and its handler is inside its `await`.
            await wait_for(
                "the request in beta's inbox",
                lambda: any(p.name.endswith(".json") for p in inbox_dir(root, PEER).iterdir()),
                timeout=WATCH_SETTLE,
            )
            gone_up = asyncio.get_running_loop().time()
            call.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await call
            # The peer's work stops: the only thing that can stop it is the cancellation file.
            await wait_for(
                "beta's handler to be interrupted",
                stopped.is_set,
                timeout=AUDIT_SECONDS + 2.0,
            )
            self.assertLess(
                when["stopped"] - gone_up,
                1.0,
                "the give-up woke the exchange: the cancellation is written at once, not at the audit",
            )
            await wait_for(
                "beta's inreq line to end cancelled",
                lambda: any(
                    line["event"] == "inreq"
                    and cast(dict[str, Any], line["event_data"])["final_status"] == "cancelled"
                    for line in lines(root, PEER)
                ),
                timeout=WATCH_SETTLE,
            )

    async def test_a_caller_cancelled_inside_the_request_s_write_still_ends_the_exchange(
        self,
    ) -> None:
        """D-18 and semantics 1: B1 through B5 run as one exchange task, so a caller's cancellation cannot
        land inside the request's write, nor cut the wait for the answer short. Cancelled before the write,
        in the middle of it, just after it, and after the answer: every request `beta` served leaves exactly
        one `outreq` line in `alpha`'s diarium, `beta`'s inbox is empty again, and `alpha`'s forum holds
        nothing — the attachment included. The offsets and the attachment are the probe's shape; the slow
        write is the test's seam, not a hook in the library."""
        for offset in (0.0, 0.0002, 0.005, None):
            with self.subTest(offset=offset):
                await self._cancelled_caller_round(offset)

    async def _cancelled_caller_round(self, offset: float | None) -> None:
        """One round of the row above: the caller of one exchange is cancelled `offset` into the request's
        write, or after the answer for `None`."""
        import actio._files as files_mod
        import actio._requestor as requestor_mod

        real_write = files_mod.write_json_atomic

        def served(line: DiariumEntry, r: str) -> bool:
            data = cast("dict[str, Any]", line["event_data"])
            req = data.get("req")
            return isinstance(req, dict) and req.get("rid") == r

        async with self.tree() as root:
            alpha, _ = await self.boot(root)
            beta, _ = self.build_peer(root, caps={"echo": echo_handler})
            await beta.start()
            await self._see(alpha, "echo")
            attach = root / "attach.txt"
            attach.write_bytes(b"an attachment of a request whose caller goes away")
            started: list[str] = []

            async def slow_request_write(path: str, obj: Any, tmp_dir: str, provider: Any) -> None:
                name = Path(path).name
                if Path(path).parent == inbox_dir(root, PEER) and name.count(".") == 1:
                    started.append(name[: -len(".json")])
                    await asyncio.sleep(0.02)  # the request's write is slow: cancel inside it
                await real_write(path, obj, tmp_dir, provider)

            with mock.patch.object(requestor_mod, "write_json_atomic", slow_request_write):
                call = asyncio.create_task(
                    alpha.request(PEER, "echo", {"n": 1}, timeout=0, attachments=[str(attach)])
                )
                await wait_for(
                    "alpha's request to reach beta's inbox",
                    lambda: bool(started),
                    timeout=WATCH_SETTLE,
                )
                r = started[0]
                if offset is None:
                    # The caller goes away after the answer: only the line is outstanding.
                    await wait_for(
                        "beta's inreq line for the request",
                        lambda: self._served(lines(root, PEER), "inreq", r),
                        timeout=WATCH_SETTLE,
                    )
                else:
                    await asyncio.sleep(offset)
                call.cancel()
                await asyncio.gather(call, return_exceptions=True)
            # The request reached `beta` whatever the offset, and `beta` served it: the caller's
            # cancellation cannot interrupt B1, which is what the offsets are there to show.
            await wait_for(
                "beta's inreq line for the request",
                lambda: self._served(lines(root, PEER), "inreq", r),
                timeout=WATCH_SETTLE,
            )
            await wait_for(
                "alpha's outreq line for the request",
                lambda: self._served(lines(root), "outreq", r),
                timeout=WATCH_SETTLE,
            )
            await asyncio.sleep(0.3)  # a settlement that ran twice would have added its line by now
            self.assertEqual(self._count(lines(root), "outreq", r), 1)
            # Nothing is left behind: `beta`'s inbox is empty again, `alpha`'s forum holds nothing.
            await wait_for(
                "beta's inbox empty again",
                lambda: not list(inbox_dir(root, PEER).glob(f"{r}*")),
                timeout=WATCH_SETTLE,
            )
            self.assertEqual(list((root / "forum").iterdir()), [])

    @staticmethod
    def _served(entries: list[DiariumEntry], event: str, r: str) -> bool:
        return any(line["event"] == event and _record_rid(line) == r for line in entries)

    @staticmethod
    def _count(entries: list[DiariumEntry], event: str, r: str) -> int:
        return sum(1 for line in entries if line["event"] == event and _record_rid(line) == r)

    async def test_a_stop_while_the_request_is_still_written_owes_no_line(self) -> None:
        """D-9 (4) and D-18: the agent stops while a request's write is still in flight. The exchange
        reached no peer, so no `outreq` line is owed and none is written; `alpha` still publishes
        `inactive`, its forum keeps nothing, and the request never reaches `beta`."""
        import actio._files as files_mod
        import actio._requestor as requestor_mod

        real_write = files_mod.write_json_atomic
        started, release = [], asyncio.Event()

        async with self.tree() as root:
            alpha, _ = await self.boot(root)
            beta, _ = self.build_peer(root, caps={"echo": echo_handler})
            await beta.start()
            await self._see(alpha, "echo")
            attach = root / "attach.txt"
            attach.write_bytes(b"an attachment whose request never arrives")

            async def held_write(path: str, obj: Any, tmp_dir: str, provider: Any) -> None:
                name = Path(path).name
                if Path(path).parent == inbox_dir(root, PEER) and name.count(".") == 1:
                    started.append(name[: -len(".json")])
                    await release.wait()  # the write is still in flight when `stop()` comes
                await real_write(path, obj, tmp_dir, provider)

            with mock.patch.object(requestor_mod, "write_json_atomic", held_write):
                call = asyncio.create_task(
                    alpha.request(PEER, "echo", {"n": 1}, timeout=0, attachments=[str(attach)])
                )
                await wait_for(
                    "the request's write to start", lambda: bool(started), timeout=WATCH_SETTLE
                )
                try:
                    await asyncio.wait_for(asyncio.shield(alpha.stop()), 10.0)
                finally:
                    release.set()
                    await asyncio.gather(call, return_exceptions=True)
            self.assertEqual(doc(status_path(root))["status"], "inactive")
            # Nothing was owed for a request that never reached its peer, and nothing was written.
            self.assertEqual(
                [line["event"] for line in lines(root) if line["event"] == "outreq"], []
            )
            self.assertEqual(self._count(lines(root, PEER), "inreq", started[0]), 0)
            self.assertEqual(list((root / "forum").iterdir()), [])

    # --- D-9's bound on the receiver's last phase ---------------------------------------------------
    #
    # A handler that swallows the cancellation `stop()` sends must not hold `stop()` forever: the code-300
    # answer was already on disk, but the receiver waited on the handler task, so `inactive`, the watcher's
    # close and every later lifecycle step never came. `HANDLER_CANCEL_WAIT` bounds that wait. The handler
    # task left running is the one documented exception to "nothing of ours is armed after `stop`", so each
    # row ends it by hand and the base class' leftover check keeps its meaning. The shape is the probe that
    # found it.

    def _stubborn(self, beta: ActioAgent, started: asyncio.Event, leave: asyncio.Event) -> None:
        """A capability that ignores the cancellation `stop()` sends — until its own test says otherwise."""

        @beta.capability(cap("stubborn"))
        async def stubborn(params: Any, ctx: Any) -> dict[str, Any]:
            started.set()
            while True:
                try:
                    await asyncio.sleep(0.05)
                except asyncio.CancelledError:
                    if leave.is_set():
                        raise  # the test ends its own rogue handler, after the bound was asserted
                    continue  # the bad handler: the cancellation is swallowed

    async def _stop_past_a_handler_that_will_not_stop(
        self, force: bool, bound: float = HANDLER_CANCEL_WAIT
    ) -> None:
        """`beta` stops while its handler ignores the cancellation: C1 lands, the handler is named, and the
        exchange is archived like any answered one.

        `bound` is the handler wait the row measures `stop()` against. The rows that pass the module's own
        constant check that the wait is spent and bounded; the row that passes a literal one checks the
        constant itself, because a bound read from the code would let a 30-second constant agree with
        itself and pass.

        `confirm_timeout` sits *inside* `HANDLER_CANCEL_WAIT` on purpose: the code 300 is answered at once, so
        its confirmation timer fires during the wait and the exchange archives itself and leaves the receiver's
        table while its `serve` task is still pending — the case a cancellation driven by that table misses.
        """
        grace = 0.2
        async with self.tree() as root:
            started, leave = asyncio.Event(), asyncio.Event()
            messages: list[str] = []
            beta, _ = self.build_peer(root, stop_grace=grace, confirm_timeout=0.5)
            self._stubborn(beta, started, leave)
            beta.on_event(lambda e: messages.append(e.message) if isinstance(e, LogEvent) else None)
            await beta.start()
            alpha, _ = await self.boot(root, stop_grace=grace, confirm_timeout=0.5)
            await self._see(alpha, "stubborn")

            call = asyncio.create_task(alpha.request(PEER, "stubborn", {}, timeout=30))
            await wait_for("beta's handler to start", started.is_set, timeout=WATCH_SETTLE)
            # Captured before the stop, and the stop is bounded by the same number the row asserts: whatever
            # happens below, this row ends the handler it started — a row that hangs the suite when a bound
            # breaks reports nothing.
            work = [t for t in asyncio.all_tasks() if t.get_name().startswith("actio.work.")]
            loop = asyncio.get_running_loop()
            allowed = grace + bound + 0.8
            t0 = loop.time()
            try:
                # `shield`: if the bound does not hold, the failure is this row's, and the teardown below
                # ends the handler so the stuck stop can still finish.
                try:
                    await asyncio.wait_for(asyncio.shield(beta.stop(force=force)), allowed)
                except TimeoutError as err:
                    raise AssertionError(
                        f"beta.stop() returned nothing within {allowed}s: D-9's bound on the handler wait "
                        "did not hold"
                    ) from err
                took = loop.time() - t0
                # C1 came, and it came inside the bound it is owed: the grace, then the handler wait.
                self.assertLess(took, allowed, f"stop() took {took:.2f}s: the bound did not hold")
                self.assertGreaterEqual(
                    took, bound, f"stop() took {took:.2f}s: the bound was not spent"
                )
                self.assertEqual(doc(status_path(root, PEER))["status"], "inactive")

                # One handler left armed, and exactly one line saying so — naming its rid.
                self.assertEqual(
                    len(work),
                    1,
                    f"handler tasks left armed after stop: {[t.get_name() for t in work]}",
                )
                named = [m for m in messages if "outlived" in m]
                self.assertEqual(len(named), 1, f"the bound reported: {named}")
                self.assertIn(work[0].get_name().removeprefix("actio.work."), named[0])

                # Answered, so archived: the code 300 is the one response, and the files are gone.
                await wait_for(
                    "beta's inreq line",
                    lambda: any(line["event"] == "inreq" for line in lines(root, PEER)),
                    timeout=WATCH_SETTLE,
                )
                records = [
                    cast(dict[str, Any], line["event_data"])
                    for line in lines(root, PEER)
                    if line["event"] == "inreq"
                ]
                self.assertEqual([r["final_status"] for r in records], ["completed"])
                res = cast(dict[str, Any], records[0]["res"])
                self.assertEqual(cast(dict[str, Any], res["response"])["result"]["code"], 300)
                self.assertEqual(list(inbox_dir(root, PEER).glob("*.json")), [])
            finally:
                # End what this row started: the rogue handler (with `leave`, since it swallows a
                # cancellation), and `alpha`'s call — `beta` archived its own copy of the code 300 as part
                # of stopping, so whether `alpha` can still read the answer is a race the row does not
                # depend on (the same order is in the reference: its `stop()` writes the 300, then archives).
                leave.set()
                for task in work:
                    task.cancel()
                call.cancel()
                await asyncio.gather(call, *work, return_exceptions=True)

    async def test_a_graceful_stop_reaches_inactive_past_a_handler_that_will_not_stop(self) -> None:
        await self._stop_past_a_handler_that_will_not_stop(force=False)

    async def test_a_forced_stop_reaches_inactive_past_a_handler_that_will_not_stop(self) -> None:
        await self._stop_past_a_handler_that_will_not_stop(force=True)

    async def test_the_handler_bound_is_D9_s_own_second_not_the_constant_in_the_code(self) -> None:
        """D-9's phase (3) allows *at most* `HANDLER_CANCEL_WAIT` for a cancelled handler, and the plan fixes
        that bound at one second: `stop()` is a call its caller makes while it waits for the agent to be
        down, and a lane may not lengthen that wait by editing its own constant. The two rows above measure
        `stop()` against the constant the code reads, which would let a 30-second constant agree with
        itself; this one pins the constant, then measures against the literal ceiling."""
        self.assertLessEqual(
            HANDLER_CANCEL_WAIT,
            1.0,
            f"the handler wait of a stopping agent is {HANDLER_CANCEL_WAIT}s: D-9's bound is one second",
        )
        await self._stop_past_a_handler_that_will_not_stop(force=False, bound=1.0)

    async def test_an_inbound_caller_is_answered_300_while_the_handler_waits_on_its_own_call(
        self,
    ) -> None:
        """D-9's order, phase (3) before phase (4), told apart by a handler that is itself awaiting a call when
        the grace runs out. Stopped in the protocol's order, `beta` answers `alpha`'s call with code 300, waits
        for `alpha` to confirm it, and only then abandons its own handler's call to `gamma`. Stopped the other
        way round, the abandoned call hands the handler a result, the handler returns it, and the record of the
        call is an ordinary answer from an agent that was already stopping — the answer a stopping agent owes is
        the 300."""
        grace = 0.2
        async with self.tree() as root:
            peer_tree(root, "gamma")  # published and never served: `beta`'s own call stays open
            started = asyncio.Event()

            async def relay(params: Any, ctx: Any) -> dict[str, Any]:
                started.set()
                outcome = await beta.request("gamma", "echo", {"n": 1}, timeout=0)
                return {"outcome": outcome.final_status}

            alpha, _ = await self.boot(root, stop_grace=grace, confirm_timeout=0.2)
            beta, _ = self.build_peer(
                root, caps={"relay": relay}, stop_grace=grace, confirm_timeout=0.2
            )
            await beta.start()
            await self._see(alpha, "relay")
            call = asyncio.create_task(alpha.request(PEER, "relay", {"n": 1}, timeout=30))
            await wait_for(
                "beta's handler to begin its own call", started.is_set, timeout=WATCH_SETTLE
            )
            # `beta`'s request to `gamma` is on disk and unanswered: the grace runs out with both sides of
            # `beta` open — one inbound being served, one outbound waiting.
            await wait_for(
                "gamma's copy of beta's request",
                lambda: any(p.name.endswith(".json") for p in inbox_dir(root, "gamma").iterdir()),
                timeout=WATCH_SETTLE,
            )
            # `beta` stops with both of its sides open: one inbound call being served, one outbound call
            # unanswered.
            await (
                beta.stop()
            )  # the grace runs out: phase (2) ends, (3) and (4) follow in D-9's order
            # The caller reads the answer it is owed. The response file sits in `beta`'s own inbox, and the
            # archive that takes it away waits for `alpha`'s confirmation: the 300's exchange "ends as any
            # other answered request (confirmation, archive as `confirmed` or `completed`)", and the archive
            # is what deletes the answer.
            outcome = await self._answered(call, self.CALL_BOUND)
            self.assertEqual(
                outcome.final_status,
                "confirmed",
                f"alpha's outcome for the call beta answered with the 300: {outcome}",
            )
            self.assertEqual(
                cast(dict[str, Any], result_of(outcome)).get("code"),
                300,
                f"the answer of an agent that stopped while serving: {result_of(outcome)}",
            )
            # `beta`'s own record of the same exchange: the 300 it owed, and the archive the confirmation ended
            # (`confirmed`, not `completed`). If phase (4) ran first, the abandoned call hands `relay` a result,
            # the handler returns it, and the record is an ordinary answer (code 0), not the 300.
            inbound = [
                cast(dict[str, Any], line["event_data"])
                for line in lines(root, PEER)
                if line["event"] == "inreq"
            ]

            def response_code(rec: dict[str, Any]) -> Any:
                res = cast(dict[str, Any], rec.get("res") or {})
                response = cast(dict[str, Any], res.get("response") or {})
                return cast(dict[str, Any], response.get("result") or {}).get("code")

            self.assertEqual(
                [rec["final_status"] for rec in inbound],
                ["confirmed"],
                f"beta's archive waited for the confirmation of the 300: {inbound}",
            )
            self.assertEqual(
                [response_code(rec) for rec in inbound],
                [300],
                f"beta's record of the call it was serving when it stopped: {inbound}",
            )
            # And `beta`'s own exchange closed the other way: abandoned at phase (4), with its line.
            out = [
                cast(dict[str, Any], line["event_data"])
                for line in lines(root, PEER)
                if line["event"] == "outreq"
            ]
            self.assertEqual([o["final_status"] for o in out], ["abandoned"])
            self.assertEqual(
                (
                    cast(dict[str, Any], out[0]["req"])["src"],
                    cast(dict[str, Any], out[0]["req"])["dst"],
                ),
                (PEER, "gamma"),
                f"the abandoned exchange is not beta's own call: {out[0]}",
            )
            # Which of the two lines came first is the only outside sign of the phase order: answered and
            # abandoned each look the same on their own, so a stop that gave up `beta`'s own call before it
            # answered `alpha` would leave these two lines the other way round.
            self.assertEqual(
                [
                    line["event"]
                    for line in lines(root, PEER)
                    if line["event"] in ("inreq", "outreq")
                ],
                ["inreq", "outreq"],
                "D-9's phase (3) before phase (4): the answered call is on disk before the abandoned one's line",
            )

    async def test_a_handler_that_ends_late_within_the_bound_answers_once(self) -> None:
        """What the bound leans on: the wait is a bound, not a fixed sleep, and a handler that answers after
        `stop()` wrote the code 300 writes nothing. `beta`'s `<rid>.res.json` holds one content, the 300."""
        grace = 0.2
        async with self.tree() as root:
            started = asyncio.Event()

            async def late(params: Any, ctx: Any) -> dict[str, Any]:
                started.set()
                try:
                    await asyncio.sleep(10)
                except asyncio.CancelledError:
                    await asyncio.sleep(0.3)  # swallowed once, then answered late, inside the bound
                return {"late": True}

            beta, _ = self.build_peer(root, caps={"late": late}, stop_grace=grace)
            await beta.start()
            alpha, _ = await self.boot(root, stop_grace=grace)
            await self._see(alpha, "late")
            call = asyncio.create_task(alpha.request(PEER, "late", {}, timeout=30))
            await wait_for("beta's handler to start", started.is_set, timeout=WATCH_SETTLE)

            seen: list[Any] = []

            async def watch_responses() -> None:
                """Every distinct `result` that ever sat in `beta`'s response file."""
                while True:
                    for path in inbox_dir(root, PEER).glob("*.res.json"):
                        try:
                            body = cast(dict[str, Any], doc(path)["response"])
                        except (OSError, ValueError, KeyError):
                            continue  # mid-write: the temp name is not in the glob, a torn read is not a content
                        if not seen or seen[-1] != body.get("result"):
                            seen.append(body.get("result"))
                    await asyncio.sleep(0.02)

            watcher = asyncio.create_task(watch_responses())
            loop = asyncio.get_running_loop()
            t0 = loop.time()
            await asyncio.wait_for(beta.stop(), HANDLER_CANCEL_WAIT)
            took = loop.time() - t0
            await asyncio.sleep(
                1.2
            )  # past the late answer: had it landed as a second response, it is seen
            watcher.cancel()  # the watcher is the test's own loop: it ends when the test does
            await asyncio.wait_for(asyncio.gather(watcher, call, return_exceptions=True), 10.0)

            self.assertLess(
                took,
                HANDLER_CANCEL_WAIT,
                f"stop() took {took:.2f}s: the bound was slept, not spent",
            )
            self.assertEqual(
                [cast(dict[str, Any], r)["code"] for r in seen if r is not None],
                [300],
                f"beta's response file held: {seen}",
            )
            self.assertEqual(doc(status_path(root, PEER))["status"], "inactive")

    async def _answered(self, call: asyncio.Task[RequestOutcome], bound: float) -> RequestOutcome:
        """A caller's outcome, and never a row that waits longer than `bound` for it. The clock these agents
        are built with is a `Clock` the row ticks, so a protocol `timeout` is inert in here: an answer that
        never arrives would be a run that reports nothing, not a row that fails (probed: with the confirmation
        wait removed, the caller of the code-300 sat in `request()` for over 150 s and printed no count)."""
        _, pending = await asyncio.wait({call}, timeout=bound)
        for stuck in pending:
            stuck.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
        if pending:
            raise AssertionError(f"the caller was given no outcome within {bound}s")
        return call.result()

    async def _stop_and_time(self, agent: ActioAgent, allowed: float) -> float:
        """`agent.stop()` measured. The guard is not the bound the row asserts: it is the same bound plus
        slack, so a stop that never returns says so in this row instead of leaving the run with no report —
        a stop left in flight and then awaited again by the teardown is not a state the library promises
        (probed: with the confirmation wait removed, 5 of 6 runs hung here rather than failing)."""
        loop = asyncio.get_running_loop()
        t0 = loop.time()
        task = asyncio.create_task(agent.stop())
        _, pending = await asyncio.wait({task}, timeout=allowed + 5.0)
        for stuck in pending:
            stuck.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
        if pending:
            raise AssertionError(
                f"stop() returned nothing within {allowed + 5.0}s: D-9's bound did not hold"
            )
        task.result()  # a stop that raised is this row's failure too
        return loop.time() - t0

    async def test_an_answer_held_by_the_stop_is_read_and_confirmed_by_its_caller(self) -> None:
        """The other half of phase (3)'s bound. `beta` answers a request whose caller is slow — it reads and
        confirms only after the stop has begun — so the archive that would take the answer away meets a
        caller that has not read it yet. The answer stays in the inbox, the caller confirms it from there, and
        the exchange lands `confirmed`, as any other answered request does, not `completed`."""
        grace = 0.2
        async with self.tree() as root:
            peer_tree(root, "gamma")  # published, and not booted: the caller here is the row itself

            async def quick(params: dict[str, Any], ctx: Any) -> dict[str, Any]:
                return {"answered": True}

            beta, _ = self.build_peer(root, caps={"quick": quick}, stop_grace=grace)
            await beta.start()
            write_file(
                inbox_dir(root, PEER) / f"{rid(32)}.json",
                request_file(rid(32), "quick", src="gamma", dst=PEER, timeout=0),
            )
            answer_path = inbox_dir(root, PEER) / f"{rid(32)}.res.json"
            await wait_for("beta's answer on disk", answer_path.exists, timeout=WATCH_SETTLE)
            # Nothing will confirm this exchange on its own: its confirmation timer is the config's 120 s, and
            # its caller is the row, which is about to be slow on purpose.
            self.assertEqual(
                cast(dict[str, Any], doc(answer_path)["response"])["result"],
                {"answered": True},
                "the answer `beta` wrote",
            )
            stop = asyncio.create_task(beta.stop())
            try:
                await asyncio.sleep(grace + 0.05)  # past the grace, inside the bound of phase (3)
                self.assertTrue(
                    answer_path.exists(),
                    "the stop archived the answer before its caller had read it: phase (3) does not wait for "
                    "the confirmation it is owed",
                )
                write_file(
                    inbox_dir(root, PEER) / f"{rid(32)}.con.json",
                    confirmation_file(rid(32), src="gamma", dst=PEER),
                )
            finally:
                # The row ends the stop it started, whatever its assertions decided: an agent left with one
                # stop in flight, and the teardown awaiting a second, is a state the library does not promise.
                _, pending = await asyncio.wait({stop}, timeout=HANDLER_CANCEL_WAIT + 5.0)
                for stuck in pending:
                    stuck.cancel()
                await asyncio.gather(*pending, return_exceptions=True)
                if pending:
                    raise AssertionError(
                        f"beta.stop() returned nothing within {HANDLER_CANCEL_WAIT + 5.0}s: "
                        "D-9's bound of phase (3) did not hold"
                    )
                stop.result()
            self.assertEqual(
                [
                    cast(dict[str, Any], line["event_data"])["final_status"]
                    for line in lines(root, PEER)
                    if line["event"] == "inreq"
                ],
                ["confirmed"],
                "the confirmation arrived inside the bound, so the archive ended `confirmed`",
            )
            self.assertEqual(
                answers(root, PEER),
                [],
                "the archive of a confirmed exchange takes the answer, the request and the confirmation",
            )

    async def test_an_answer_with_no_caller_to_confirm_costs_the_bound_and_no_more(self) -> None:
        """The bound's other edge: `beta` answers a request whose caller is never coming — `gamma` is published
        and not booted — so the confirmation wait is spent once, the archive ends `completed`, and `stop()`
        returns inside the grace plus the bound plus a named margin. No caller costs one bound, never two."""
        grace = 0.2
        MARGIN = 0.8  # the named margin: a bound, so load cannot flip the verdict
        async with self.tree() as root:
            peer_tree(root, "gamma")  # published, and never booted: nobody will confirm

            async def quick(params: dict[str, Any], ctx: Any) -> dict[str, Any]:
                return {"answered": True}

            beta, _ = self.build_peer(root, caps={"quick": quick}, stop_grace=grace)
            await beta.start()
            write_file(
                inbox_dir(root, PEER) / f"{rid(31)}.json",
                request_file(rid(31), "quick", src="gamma", dst=PEER, timeout=0),
            )
            await wait_for(
                "beta's answer, with no caller to read it",
                lambda: bool(answers(root, PEER)),
                timeout=WATCH_SETTLE,
            )
            took = await self._stop_and_time(beta, grace + HANDLER_CANCEL_WAIT + MARGIN)
            self.assertGreaterEqual(
                took,
                HANDLER_CANCEL_WAIT,
                f"stop() took {took:.2f}s: the confirmation wait of phase (3) was not spent",
            )
            self.assertLess(
                took,
                grace + HANDLER_CANCEL_WAIT + MARGIN,
                f"stop() took {took:.2f}s: one answer with no caller is the grace plus one bound",
            )
            self.assertEqual(
                [
                    cast(dict[str, Any], line["event_data"])["final_status"]
                    for line in lines(root, PEER)
                    if line["event"] == "inreq"
                ],
                ["completed"],
                "an answer nobody confirmed archives as `completed`, with its line",
            )

    async def test_a_confirmation_written_under_an_unusual_name_is_admitted_during_the_stop(
        self,
    ) -> None:
        """D-9's confirmation wait admits what the inbox owes by the **body key** — the receiver's own
        classification, the one the normal path uses — and by the `rid` in that body: file names are
        "recommended but not enforced by the protocol" (`../doc/actio_protocol.md:448`), and the name rule
        is the CLI's files', never the inbox's. So a confirmation that arrives as `<rid>.late.json`, a name
        no rule recommends, is admitted exactly like `<rid>.con.json`: the exchange ends `confirmed`, and
        the confirmation is recorded in the archive."""
        grace = 0.2
        async with self.tree() as root:
            parked = asyncio.Event()

            async def park(params: dict[str, Any], ctx: Any) -> dict[str, Any]:
                parked.set()
                while True:  # a handler that will not answer: `stop()` cancels it, and it ends
                    await asyncio.sleep(0.05)

            beta, _ = self.build_peer(root, caps={"park": park}, stop_grace=grace)
            await beta.start()
            alpha, _ = await self.boot(root, stop_grace=grace)
            await self._see(alpha, "park")
            call = asyncio.create_task(alpha.request(PEER, "park", {}, timeout=0))
            await wait_for("beta's handler to begin", parked.is_set, timeout=WATCH_SETTLE)
            request_path = next(
                p
                for p in inbox_dir(root, PEER).iterdir()
                if p.suffix == ".json" and p.name.count(".") == 1
            )
            r = request_path.name[: -len(".json")]
            header = doc(request_path)
            await alpha.stop()  # the caller is gone: the confirmation that follows is the row's own
            call.cancel()
            await asyncio.gather(call, return_exceptions=True)
            stop = asyncio.create_task(beta.stop())
            try:
                res_path = inbox_dir(root, PEER) / f"{r}.res.json"
                await wait_for("beta's code-300 answer", res_path.exists, timeout=WATCH_SETTLE)
                con = {
                    k: header[k] for k in ("rid", "src", "dst", "datetime", "type", "actio_version")
                }
                con["confirmation"] = {"ts": int(TS), "nonce": NONCE, "signature": None}
                # Atomic, as the probe writes it: the scan must never see a half file.
                tmp = res_path.parent / f".con.{r}.tmp"
                tmp.write_text(json.dumps(con), encoding="utf-8")
                os.replace(tmp, res_path.parent / f"{r}.late.json")
            finally:
                # The row ends the stop it started, whatever its assertions decided: an agent left with
                # one stop in flight, and the teardown awaiting a second, is a state the library does not
                # promise.
                _, pending = await asyncio.wait({stop}, timeout=HANDLER_CANCEL_WAIT + 5.0)
                for stuck in pending:
                    stuck.cancel()
                await asyncio.gather(*pending, return_exceptions=True)
                if pending:
                    raise AssertionError(
                        f"beta.stop() returned nothing within {HANDLER_CANCEL_WAIT + 5.0}s: "
                        "D-9's bound of the confirmation wait did not hold"
                    )
                stop.result()
            records = [
                cast(dict[str, Any], line["event_data"])
                for line in lines(root, PEER)
                if line["event"] == "inreq"
            ]
            self.assertEqual(
                [rec["final_status"] for rec in records],
                ["confirmed"],
                f"the confirmation was admitted by its body under a name no rule recommends: {records}",
            )
            self.assertTrue(
                all(rec["con"] is not None for rec in records),
                f"the confirmation was recorded in the archive: {records}",
            )

    async def test_the_stop_spends_one_bound_for_a_stuck_handler_and_an_unconfirmed_answer(
        self,
    ) -> None:
        """D-9's last phase keeps a **single** bound even when both of its waits want it: the handler that
        swallows the cancellation spends the bound in the handler wait, and the answer nobody confirms
        wants the bound in the confirmation wait. The bound is computed once, from the running loop's clock
        — never the config's — so `stop()` returns inside the grace plus one `HANDLER_CANCEL_WAIT` plus
        `MARGIN`, the margin named below. A fresh second for the confirmations would spend the grace plus
        two, and this row fails it. The bound the row measures against is the agent's own constant,
        `HANDLER_CANCEL_WAIT` — not a literal second."""
        grace = 0.2
        MARGIN = 0.8  # the named margin: a bound, so load cannot flip the verdict
        async with self.tree() as root:
            peer_tree(root, "gamma")  # published, and never booted: nobody will confirm
            started, leave = asyncio.Event(), asyncio.Event()

            async def quick(params: dict[str, Any], ctx: Any) -> dict[str, Any]:
                return {"answered": True}

            # `confirm_timeout` well past the stop: the unconfirmed answer must still be owed when the
            # confirmation wait begins, not already archived by its own timer during the handler wait.
            beta, _ = self.build_peer(
                root, caps={"quick": quick}, stop_grace=grace, confirm_timeout=5.0
            )
            self._stubborn(beta, started, leave)
            await beta.start()
            alpha, _ = await self.boot(root, stop_grace=grace)
            await self._see(alpha, "stubborn")

            call = asyncio.create_task(alpha.request(PEER, "stubborn", {}, timeout=30))
            await wait_for("beta's handler to start", started.is_set, timeout=WATCH_SETTLE)
            write_file(
                inbox_dir(root, PEER) / f"{rid(30)}.json",
                request_file(rid(30), "quick", src="gamma", dst=PEER, timeout=0),
            )
            await wait_for(
                "beta's answer of the request nobody will confirm",
                lambda: bool(answers(root, PEER)),
                timeout=WATCH_SETTLE,
            )
            await alpha.stop()  # the caller is gone: no confirmation is coming for the 300 either
            call.cancel()
            await asyncio.gather(call, return_exceptions=True)
            # Captured before the stop, and the stop is bounded by the same number the row asserts: whatever
            # happens below, this row ends the handler it started — a row that hangs the suite when a bound
            # breaks reports nothing.
            work = [t for t in asyncio.all_tasks() if t.get_name().startswith("actio.work.")]
            try:
                took = await self._stop_and_time(beta, grace + HANDLER_CANCEL_WAIT + MARGIN)
                self.assertGreaterEqual(
                    took,
                    HANDLER_CANCEL_WAIT,
                    f"stop() took {took:.2f}s: the handler wait of the phase was not spent",
                )
                self.assertLess(
                    took,
                    grace + HANDLER_CANCEL_WAIT + MARGIN,
                    f"stop() took {took:.2f}s: the phase spent more than its one bound",
                )
                records = [
                    cast(dict[str, Any], line["event_data"])
                    for line in lines(root, PEER)
                    if line["event"] == "inreq"
                ]
                self.assertEqual(
                    sorted(rec["final_status"] for rec in records),
                    ["completed", "completed"],
                    f"neither answer is confirmed: both archive `completed`: {records}",
                )
                codes = [
                    cast(
                        dict[str, Any],
                        cast(dict[str, Any], rec["res"]["response"])["result"],
                    ).get("code")
                    for rec in records
                ]
                self.assertEqual(len(codes), 2, f"two answered exchanges: {records}")
                self.assertEqual(
                    codes.count(300),
                    1,
                    f"the code 300 is the one answer the stop owes: {records}",
                )
                self.assertEqual(doc(status_path(root, PEER))["status"], "inactive")
            finally:
                # End what this row started: the rogue handler (with `leave`, since it swallows a
                # cancellation).
                leave.set()
                for task in work:
                    task.cancel()
                await asyncio.gather(*work, return_exceptions=True)

    # --- D-9's grace: the outbound side, and the attachments callback's place in it -----------------------------------------

    async def test_an_idle_stop_with_one_exchange_in_b2_spends_no_grace(self) -> None:
        """The grace is a wait for work the agent owes — an inbound handler, or an attachments
        callback. The agent's own outbound exchange in B2 is not such work: it is served until the
        stop's last phase, which abandons it. So an idle graceful stop with one exchange in B2
        returns well under `stop_grace`, and the exchange settles `abandoned`.

        Waits for: the request file in the peer's inbox (the exchange is in B2), then the stop's
        return, measured. The grace is 10.0 so a phase that spends it is visible; the bound the row
        measures against is named below.
        """
        GRACE = 10.0
        BOUND = 3.0  # well under the grace: a bound, not an expectation
        async with self.tree() as root:
            peer_tree(root, PEER)  # published, and never booted: the answer never comes
            alpha, _ = await self.boot(root, stop_grace=GRACE)
            await self._see(alpha, "echo")
            call = asyncio.create_task(alpha.request(PEER, "echo", {}, timeout=0))
            await wait_for(
                "the request file in the peer's inbox",
                lambda: bool(inbox_dir(root, PEER).glob("*.json")),
                timeout=WATCH_SETTLE,
            )
            took = await self._stop_and_time(alpha, BOUND)
            self.assertLess(
                took,
                BOUND,
                f"stop() took {took:.2f}s: an idle stop spent the grace for a B2 exchange",
            )
            outcome = await asyncio.wait_for(call, SETTLE)
            self.assertEqual(outcome.final_status, "abandoned")

    async def test_a_stop_during_a_running_callback_with_no_inbound_work_spends_one_grace(
        self,
    ) -> None:
        """The grace is the wait the stop's callback signal belongs to: the callback running when the stop begins is signalled
        at the top of the stop and holds the grace — under the same single `stop_grace` as an inbound
        handler. With no inbound work, the stop returns within `stop_grace` + 1 s + the named margin,
        and never near 2 × `stop_grace`: the stop's last phase settles, and waits for nothing.

        Exchange A's callback runs and ignores its deadline, holding the grace, released by the row
        only after the stop has returned. Exchange B's handler is parked; the stop begins; the row
        releases B inside the grace, so B's response lands in it, and B's callback — dispatched after
        the stop began — sees its deadline set at its first line. B is confirmed; A's late return is
        ignored, and A is abandoned.

        Waits for: A's callback to be running (its own first line says so), the stop's return
        (measured against the named bound), and B's callback to have run.
        """
        GRACE = 3.0
        MARGIN = 1.0  # the named margin: a bound, so load cannot flip the verdict
        BOUND = GRACE + 1.0 + MARGIN  # the stop's total, against the single grace
        a_started = asyncio.Event()
        release_a, release_b = asyncio.Event(), asyncio.Event()
        b_first: list[bool] = []

        async def publishing(params: Any, ctx: Any) -> dict[str, Any]:
            await ctx.publish_attachment(Attachment(name="out.txt", data=b"the answer's own file"))
            return {"text": "done"}

        async def parked(params: Any, ctx: Any) -> dict[str, Any]:
            await release_b.wait()
            await ctx.publish_attachment(Attachment(name="out.txt", data=b"the late answer's file"))
            return {"text": "done"}

        async def cb_a(paths: list[str], info: AttachmentsInfo) -> None:
            a_started.set()  # the first line of the callback: it is running now
            await release_a.wait()  # ignores its deadline: it holds the grace

        async def cb_b(paths: list[str], info: AttachmentsInfo) -> None:
            b_first.append(info.deadline.is_set())  # the first line of the callback

        async with self.tree() as root:
            beta, _ = self.build_peer(
                root,
                caps={"notes": publishing, "late": parked},
                stop_grace=GRACE,
                confirm_timeout=30.0,
            )
            await beta.start()
            alpha, _ = await self.boot(root, stop_grace=GRACE, confirm_timeout=30.0)
            await self._see(alpha, "notes")
            await self._see(alpha, "late")
            t_a = asyncio.create_task(
                alpha.request(PEER, "notes", {}, on_attachments=cb_a, timeout=0)
            )
            t_b = asyncio.create_task(
                alpha.request(PEER, "late", {}, on_attachments=cb_b, timeout=0)
            )
            await wait_for("A's callback to be running", a_started.is_set, timeout=WATCH_SETTLE)
            loop = asyncio.get_running_loop()
            t0 = loop.time()
            stop = asyncio.create_task(alpha.stop())
            await asyncio.sleep(0.5)  # the stop is in its grace now: A holds it
            release_b.set()  # B's response lands in the grace
            _, pending = await asyncio.wait({stop}, timeout=BOUND + 5.0)
            for stuck in pending:
                stuck.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            if pending:
                raise AssertionError(
                    f"alpha.stop() returned nothing within {BOUND + 5.0}s: the stop's total bound did not hold"
                )
            took = loop.time() - t0
            stop.result()
            release_a.set()  # the stop is over: the parked callback is the row's to release
            self.assertLess(
                took,
                BOUND,
                f"stop() took {took:.2f}s: the stop spent more than its one grace "
                f"(bound {BOUND:.1f}s = stop_grace + 1 s + margin)",
            )
            self.assertLess(
                took,
                2 * GRACE,
                f"stop() took {took:.2f}s: a second grace ran (2 × stop_grace = {2 * GRACE:.1f}s)",
            )
            await wait_for("B's callback to have run", lambda: bool(b_first), timeout=WATCH_SETTLE)
            self.assertEqual(b_first, [True])  # B's deadline was set on its first line
            outcome_a = await asyncio.wait_for(t_a, SETTLE)
            outcome_b = await asyncio.wait_for(t_b, SETTLE)
            self.assertEqual(outcome_a.final_status, "abandoned")  # the late return is ignored
            self.assertEqual(outcome_b.final_status, "confirmed")
