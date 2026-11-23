"""D-26: what an agent reports about itself, and what it learns about being enabled.

The shared 13 scenarios, then the Python-only cases: types, values, the loop rule, deep copies and
the first status's registered capabilities. Every assertion is on an observable: `status.json`, the
diarium's `status` lines, the event stream, an exception, or the inotify record of a rename.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import time
from collections.abc import AsyncIterator, Callable
from pathlib import Path
from typing import Any, cast

from actio import (
    ActioAgent,
    ActioConfig,
    ActioEvent,
    Capability,
    CapabilityHandler,
    EnableEvent,
    StatusEvent,
    StatusTask,
)
from helpers import ActioTestCase, MovedToCounter, actio_tree, bounded, until

AGENT = "alpha"
PEER = "beta"
NONCE = "52ffe97b3a5e6e2f00a69edb27551465"
TS_ISO = "2026-10-24T10:00:00Z"
TS = 1_792_836_000.0

DEBOUNCE = 0.2  # the configured report debounce of most rows
QUIET = 3 * DEBOUNCE  # a negative window of three debounce periods
BOUND = 10.0  # the bound on a wait for a file or a flip, not an expectation of its latency
WATCH_BOUND = 15.0  # a file-event wait under parallel load
LONG_DEBOUNCE = 60.0  # a window that cannot close inside a test: nothing may be left armed


class Clock:
    """The fake clock a test ticks; the agent sees it through the injected `config.clock`."""

    def __init__(self, start: float = TS) -> None:
        self._now = start

    def value(self) -> float:
        return self._now

    def tick(self, seconds: float) -> None:
        self._now += seconds


def config_for(root: Path, clock: Clock | Callable[[], float], **overrides: Any) -> ActioConfig:
    """A test config: fast protocol timers, a short report debounce, no heartbeat by default."""
    base: dict[str, Any] = {
        "root": str(root),
        "sync": "none",
        "heartbeat_interval": 1000.0,
        "confirm_timeout": 1.0,
        "cancel_wait_timeout": 0.5,
        "announce_delay": 0.01,
        "nuntium_debounce": 0.2,
        "stop_grace": 1.0,
        "report_debounce": DEBOUNCE,
        "clock": clock.value if isinstance(clock, Clock) else clock,
    }
    base.update(overrides)
    return ActioConfig(**base)


def cap(name: str = "echo", **actio_over: Any) -> Capability:
    """A minimal valid capability with an object result."""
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
    r: str, name: str, parameters: dict[str, Any] | None, *, dst: str = PEER
) -> dict[str, Any]:
    """A lane D command envelope, as a peer writes one."""
    return {
        "rid": r,
        "src": AGENT,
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


def write_file(path: Path, value: dict[str, Any]) -> None:
    path.write_text(json.dumps(value), encoding="utf-8")


def doc(path: Path) -> dict[str, Any]:
    return cast(dict[str, Any], json.loads(path.read_text(encoding="utf-8")))


def lines(root: Path, agent: str = AGENT) -> list[dict[str, Any]]:
    path = root / agent / "diarium.jsonl"
    if not path.exists():
        return []
    return [
        json.loads(part) for part in path.read_text(encoding="utf-8").splitlines() if part.strip()
    ]


def status_path(root: Path, agent: str = AGENT) -> Path:
    return root / agent / "status.json"


def spec_path(root: Path, agent: str = AGENT) -> Path:
    return root / agent / "spec.json"


def announce_path(root: Path, agent: str = AGENT) -> Path:
    return root / "nuntium" / f"{agent}.n.json"


async def wait_for(what: str, predicate: Callable[[], bool], timeout: float = BOUND) -> None:
    """Poll until `predicate` is true, naming the bound on failure."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not predicate():
        if loop.time() > deadline:
            raise AssertionError(f"timed out after {timeout}s waiting for: {what}")
        await asyncio.sleep(0.01)


async def quick_handler(params: Any, ctx: Any) -> dict[str, str]:
    return {"text": "short"}


def status_lines(root: Path, agent: str = AGENT) -> list[str]:
    return [str(line["event_data"]) for line in lines(root, agent) if line["event"] == "status"]


def announce_count(root: Path, agent: str = AGENT) -> int:
    return sum(1 for line in lines(root, agent) if line["event"] == "announce")


def live_states(events: list[ActioEvent]) -> list[str]:
    return [event.state for event in events if isinstance(event, StatusEvent)]


def enable_values(events: list[ActioEvent]) -> list[bool]:
    return [event.enabled for event in events if isinstance(event, EnableEvent)]


def counts(status: dict[str, Any], name: str) -> dict[str, int]:
    for entry in status["capability_status"]:
        if entry["name"] == name:
            return {"running": entry["running"], "queue": entry["queue"]}
    return {}


class ReportTest(ActioTestCase):
    """Live agents on a real watcher and tree; every test ends with nothing armed."""

    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        self._agents: list[ActioAgent] = []

    def track(self, agent: ActioAgent) -> ActioAgent:
        self._agents.append(agent)
        self.addAsyncCleanup(agent.stop)
        return agent

    @contextlib.asynccontextmanager
    async def tree(self) -> AsyncIterator[Path]:
        with actio_tree() as root:
            try:
                yield root
            finally:
                for agent in self._agents:
                    await agent.stop()

    def build(
        self,
        root: Path,
        *,
        caps: dict[str, CapabilityHandler] | None = None,
        clock: Clock | Callable[[], float] | None = None,
        **cfg_over: Any,
    ) -> tuple[ActioAgent, Clock | Callable[[], float]]:
        the_clock = clock if clock is not None else Clock()
        agent = ActioAgent(
            id=AGENT,
            description="the reporting agent",
            accepts_commands_from=[AGENT, PEER],
            config=config_for(root, the_clock, **cfg_over),
        )
        for name, handler in (caps or {}).items():
            agent.capability(cap(name), handler)
        self.track(agent)
        return agent, the_clock

    def build_peer(
        self,
        root: Path,
        *,
        caps: dict[str, CapabilityHandler] | None = None,
        clock: Clock | Callable[[], float] | None = None,
        **cfg_over: Any,
    ) -> tuple[ActioAgent, Clock | Callable[[], float]]:
        the_clock = clock if clock is not None else Clock()
        agent = ActioAgent(
            id=PEER,
            description="the serving agent",
            accepts_commands_from=[AGENT],
            config=config_for(root, the_clock, **cfg_over),
        )
        for name, handler in (caps or {}).items():
            agent.capability(cap(name), handler)
        self.track(agent)
        return agent, the_clock

    async def boot(self, root: Path, **kw: Any) -> tuple[ActioAgent, Clock | Callable[[], float]]:
        agent, the_clock = self.build(root, **kw)
        await bounded(agent.start(), BOUND, "start")
        return agent, the_clock

    async def _see(self, viewer: ActioAgent, name: str | None = None) -> None:
        def there() -> bool:
            view = viewer.agmen()
            if PEER not in view:
                return False
            return name is None or name in view[PEER].capabilities

        await wait_for(
            f"the view to gain {PEER}{'' if name is None else '/' + name}", there, WATCH_BOUND
        )

    async def serving(
        self, root: Path, **cfg_over: Any
    ) -> tuple[ActioAgent, ActioAgent, asyncio.Task[Any], Callable[[], None], list[ActioEvent]]:
        """A peer with a parked `hold` handler and the caller that holds an exchange open on it."""
        release = asyncio.Event()
        events: list[ActioEvent] = []

        async def parking(params: Any, ctx: Any) -> dict[str, str]:
            await release.wait()
            return {"text": "done"}

        beta, _ = self.build_peer(root, caps={"hold": parking}, **cfg_over)
        beta.on_event(events.append)
        await bounded(beta.start(), BOUND, "beta start")
        alpha, _ = await self.boot(root, **cfg_over)
        await self._see(alpha, "hold")
        call = asyncio.create_task(alpha.request(PEER, "hold", {"n": 1}, timeout=30))

        async def finish_call() -> None:
            release.set()  # a failed assertion must not park the handler past the test
            if not call.done():
                await bounded(call, BOUND, "the parked call")

        self.addAsyncCleanup(finish_call)  # runs before the agents' stops
        await wait_for(
            "the parked handler to make beta busy",
            lambda: (
                status_path(root, PEER).exists()
                and doc(status_path(root, PEER))["status"] == "busy"
            ),
            WATCH_BOUND,
        )
        return beta, alpha, call, release.set, events

    async def commanded(
        self, root: Path, *, caps: dict[str, CapabilityHandler] | None = None, **cfg_over: Any
    ) -> tuple[ActioAgent, ActioAgent, list[ActioEvent]]:
        """A commandable peer plus its commander; the peer's event stream is recorded from start."""
        beta, _ = self.build_peer(root, caps=caps, **cfg_over)
        events: list[ActioEvent] = []
        beta.on_event(events.append)
        await bounded(beta.start(), BOUND, "beta start")
        alpha, _ = await self.boot(root, **cfg_over)
        await self._see(alpha, next(iter(caps)) if caps else None)
        return beta, alpha, events

    async def wait_serves(self, root: Path, alpha: ActioAgent, before: int) -> None:
        """A restart is done only when the fresh run serves a call, not when its status first lands."""

        def fresh() -> bool:
            path = status_path(root, PEER)
            if not path.exists() or PEER not in alpha.agmen():
                return False
            states = status_lines(root, PEER)
            return (
                len(states) >= before + 2
                and states[-2:] == ["inactive", "idle"]
                and doc(path)["status"] not in ("inactive", "error")
                and "echo" in alpha.agmen()[PEER].capabilities
            )

        await wait_for("a fresh serving status after the restart", fresh, WATCH_BOUND)
        outcome = await bounded(
            alpha.request(PEER, "echo", {"text": "up"}, timeout=5),
            BOUND,
            "the restarted peer's call",
        )
        self.assertEqual(outcome.final_status, "confirmed")

    # --- the shared scenarios ----------------------------------------------------

    async def test_01_report_busy_flips_the_state_with_one_line_per_flip(self) -> None:
        async with self.tree() as root:
            agent, _ = self.build(root)
            events: list[ActioEvent] = []
            agent.on_event(events.append)
            await bounded(agent.start(), BOUND, "start")
            agent.report(busy=True)
            await wait_for(
                "the busy file and its line",
                lambda: (
                    doc(status_path(root))["status"] == "busy"
                    and status_lines(root) == ["idle", "busy"]
                ),
            )
            agent.report(busy=False)
            await wait_for(
                "the idle file and its line",
                lambda: (
                    doc(status_path(root))["status"] == "idle"
                    and status_lines(root) == ["idle", "busy", "idle"]
                ),
            )
            self.assertEqual(live_states(events), ["idle", "busy", "idle"])
            await asyncio.sleep(QUIET)
            self.assertEqual(status_lines(root), ["idle", "busy", "idle"])

    async def test_02_a_reported_busy_false_never_forces_idle_during_an_exchange(self) -> None:
        async with self.tree() as root:
            beta, _, call, release, events = await self.serving(root)
            self.assertEqual(doc(status_path(root, PEER))["status"], "busy")
            beta.report(busy=False)
            await asyncio.sleep(2 * DEBOUNCE)  # two windows with the exchange still in flight
            self.assertEqual(doc(status_path(root, PEER))["status"], "busy")
            self.assertEqual(status_lines(root, PEER), ["idle", "busy"])
            release()
            outcome = await bounded(call, BOUND, "the parked call")
            self.assertEqual(outcome.final_status, "confirmed")
            await wait_for(
                "idle after the release", lambda: doc(status_path(root, PEER))["status"] == "idle"
            )
            self.assertEqual(status_lines(root, PEER), ["idle", "busy", "idle"])
            self.assertEqual(live_states(events)[-1], "idle")

    async def test_03_reported_work_adds_to_running_and_fills_the_queue(self) -> None:
        async with self.tree() as root:
            beta, _, call, release, _ = await self.serving(root)
            beta.report_work("hold", running=2, queue=3)

            async def counted() -> None:
                await wait_for(
                    "the reported work in the file",
                    lambda: (
                        counts(doc(status_path(root, PEER)), "hold") == {"running": 3, "queue": 3}
                    ),
                )

            await bounded(counted(), BOUND, "the reported count")
            self.assertEqual(doc(status_path(root, PEER))["status"], "busy")
            release()
            outcome = await bounded(call, BOUND, "the parked call")
            self.assertEqual(outcome.final_status, "confirmed")
            await asyncio.sleep(2 * DEBOUNCE)
            self.assertEqual(
                doc(status_path(root, PEER))["status"], "busy"
            )  # reported running holds it
            self.assertEqual(
                counts(doc(status_path(root, PEER)), "hold"), {"running": 3, "queue": 3}
            )
            beta.report_work("hold", running=0, queue=0)
            await wait_for(
                "idle once the work is done",
                lambda: doc(status_path(root, PEER))["status"] == "idle",
            )
            self.assertEqual(
                counts(doc(status_path(root, PEER)), "hold"), {"running": 0, "queue": 0}
            )
            self.assertEqual(status_lines(root, PEER), ["idle", "busy", "idle"])

    async def test_04_a_counts_only_change_publishes_without_a_status_line(self) -> None:
        async with self.tree() as root:
            agent, _ = self.build(root, caps={"echo": quick_handler})
            events: list[ActioEvent] = []
            agent.on_event(events.append)
            await bounded(agent.start(), BOUND, "start")
            agent.report_work("echo", running=0, queue=5)
            await wait_for(
                "the queue in the file",
                lambda: counts(doc(status_path(root)), "echo") == {"running": 0, "queue": 5},
            )
            self.assertEqual(doc(status_path(root))["status"], "idle")
            self.assertEqual(status_lines(root), ["idle"])
            self.assertEqual(live_states(events), ["idle"])

    async def test_05_many_reports_in_one_window_cost_one_publish_with_the_last_value(self) -> None:
        async with self.tree() as root:
            agent, _ = self.build(root, caps={"echo": quick_handler}, report_debounce=0.5)
            await bounded(agent.start(), BOUND, "start")
            await wait_for("the start's announce", lambda: announce_path(root).exists())
            counter = MovedToCounter(root / AGENT, "status.json")
            counter.start()
            self.addAsyncCleanup(counter.stop)
            for queue in (1, 2, 3, 4, 5):
                agent.report_work("echo", running=0, queue=queue)
            await asyncio.sleep(3 * 0.5)  # three of the configured windows
            self.assertEqual(counter.count(), 1)
            self.assertEqual(counts(doc(status_path(root)), "echo"), {"running": 0, "queue": 5})

    async def test_05_a_change_during_a_publish_arms_a_new_window(self) -> None:
        """D-26: a report landing during a publish gets the next window, not the next heartbeat."""
        REPUBLISH_BOUND = DEBOUNCE + 0.3 + 2.0  # the window, the write's delay, and a margin
        async with self.tree() as root:
            agent, _ = self.build(
                root, caps={"echo": quick_handler}, sync="delay:300", report_debounce=DEBOUNCE
            )
            await bounded(agent.start(), BOUND, "start")  # the delay provider adds 0.3 s per write
            agent.report(msg="a")
            await wait_for(
                "the first reported msg in the file",
                lambda: doc(status_path(root)).get("msg") == "a",
            )
            # The file is on disk, but the provider's post-write pause keeps the publish in flight.
            agent.report(msg="b")
            await wait_for(
                "the second msg to reach the file",
                lambda: doc(status_path(root)).get("msg") == "b",
                REPUBLISH_BOUND,
            )

    async def test_06_the_heartbeat_carries_the_reported_fields(self) -> None:
        async with self.tree() as root:
            agent, _ = self.build(
                root, caps={"echo": quick_handler}, report_debounce=60.0, heartbeat_interval=0.2
            )
            await bounded(agent.start(), BOUND, "start")
            agent.report(msg="beat", load=40, contention=True)
            agent.report_work("echo", running=0, queue=7)

            async def carried() -> None:
                await wait_for(
                    "the beat to carry the report",
                    lambda: (
                        doc(status_path(root)).get("msg") == "beat"
                        and counts(doc(status_path(root)), "echo") == {"running": 0, "queue": 7}
                    ),
                )

            await bounded(carried(), BOUND, "the heartbeat publish")
            status = doc(status_path(root))
            self.assertEqual(status["load"], 40)
            self.assertIs(status["contention"], True)
            self.assertEqual(status["status"], "idle")
            self.assertEqual(status_lines(root), ["idle"])

    async def test_07_a_wrong_type_is_refused_and_changes_nothing(self) -> None:
        async with self.tree() as root:
            agent, _ = self.build(root, caps={"echo": quick_handler})
            await bounded(agent.start(), BOUND, "start")
            call = cast(Any, agent)  # the calls below are deliberately ill-typed
            cases: tuple[tuple[str, Callable[[], None]], ...] = (
                ("busy=None", lambda: call.report(busy=None)),
                ("busy=1", lambda: call.report(busy=1)),
                ("msg=5", lambda: call.report(msg=5)),
                ("load=True", lambda: call.report(load=True)),
                ("contention=1", lambda: call.report(contention=1)),
                ('tasks="x"', lambda: call.report(tasks="x")),
                ("a task that is not a dict", lambda: call.report(tasks=[42])),
                ("running=True", lambda: call.report_work("echo", running=True, queue=0)),
                ("running=1.5", lambda: call.report_work("echo", running=1.5, queue=0)),
                ("name=3", lambda: call.report_work(3, running=1, queue=0)),
            )
            for label, rejected in cases:
                with self.subTest(label=label), self.assertRaises(TypeError):
                    rejected()
            await asyncio.sleep(QUIET)
            status = doc(status_path(root))
            self.assertEqual(status["status"], "idle")
            self.assertEqual(counts(status, "echo"), {"running": 0, "queue": 0})
            for key in ("msg", "load", "contention", "tasks"):
                self.assertNotIn(key, status)
            self.assertEqual(status_lines(root), ["idle"])
            agent.report(msg="a later valid call")
            await wait_for(
                "the valid report",
                lambda: doc(status_path(root)).get("msg") == "a later valid call",
            )

    async def test_07_a_bad_value_is_refused_and_changes_nothing(self) -> None:
        async with self.tree() as root:
            agent, _ = self.build(root, caps={"echo": quick_handler})
            await bounded(agent.start(), BOUND, "start")
            call = cast(Any, agent)
            cases: tuple[tuple[str, Callable[[], None]], ...] = (
                ("an unknown capability", lambda: call.report_work("ghost", running=1, queue=1)),
                ("a negative running", lambda: call.report_work("echo", running=-1, queue=0)),
                ("a negative queue", lambda: call.report_work("echo", running=0, queue=-1)),
                ("load above the maximum", lambda: call.report(load=101)),
                ("load below the minimum", lambda: call.report(load=-0.5)),
                ("load NaN", lambda: call.report(load=float("nan"))),
                ("load infinity", lambda: call.report(load=float("inf"))),
                ("a task without capability", lambda: call.report(tasks=[{"status": "running"}])),
                (
                    "a task naming an unknown capability",
                    lambda: call.report(tasks=[{"capability": "ghost", "status": "running"}]),
                ),
                (
                    "a task with a bad status",
                    lambda: call.report(tasks=[{"capability": "echo", "status": "bogus"}]),
                ),
                (
                    "a task with NaN progress",
                    lambda: call.report(
                        tasks=[
                            {"capability": "echo", "status": "running", "progress": float("nan")}
                        ]
                    ),
                ),
                (
                    "a bad eta",
                    lambda: call.report(
                        tasks=[{"capability": "echo", "status": "running", "eta": "1:00"}]
                    ),
                ),
                (
                    "too many tasks",
                    lambda: call.report(
                        tasks=[{"capability": "echo", "status": "running"} for _ in range(101)]
                    ),
                ),
                ("a long msg", lambda: call.report(msg="x" * 1001)),
                ("a lone surrogate in msg", lambda: call.report(msg="\ud800")),
                (
                    "a lone surrogate in a title",
                    lambda: call.report(
                        tasks=[{"capability": "echo", "status": "running", "title": "\udfff"}]
                    ),
                ),
            )
            for label, rejected in cases:
                with self.subTest(label=label), self.assertRaises(ValueError):
                    rejected()
            await asyncio.sleep(QUIET)
            status = doc(status_path(root))
            self.assertEqual(status["status"], "idle")
            self.assertEqual(counts(status, "echo"), {"running": 0, "queue": 0})
            for key in ("msg", "load", "contention", "tasks"):
                self.assertNotIn(key, status)
            self.assertEqual(status_lines(root), ["idle"])
            agent.report(load=20)
            await wait_for("the valid report", lambda: doc(status_path(root)).get("load") == 20)

    async def test_07_a_mixed_call_applies_neither_field(self) -> None:
        async with self.tree() as root:
            agent, _ = self.build(root, caps={"echo": quick_handler})
            await bounded(agent.start(), BOUND, "start")
            agent.report(msg="old")
            await wait_for("the first msg", lambda: doc(status_path(root)).get("msg") == "old")
            with self.assertRaises(ValueError):
                cast(Any, agent).report(
                    msg="new", tasks=[{"capability": "echo", "status": "bogus"}]
                )
            await asyncio.sleep(QUIET)
            self.assertEqual(doc(status_path(root)).get("msg"), "old")
            agent.report(load=20)
            await wait_for("the valid call", lambda: doc(status_path(root)).get("load") == 20)
            self.assertEqual(doc(status_path(root)).get("msg"), "old")

    async def test_08_a_cleared_field_leaves_the_file_and_empty_values_stay(self) -> None:
        async with self.tree() as root:
            agent, _ = self.build(root, caps={"echo": quick_handler})
            await bounded(agent.start(), BOUND, "start")
            tasks: list[StatusTask] = [{"capability": "echo", "status": "running"}]
            agent.report(msg="working", load=55, contention=True, tasks=tasks)

            async def set_all() -> None:
                await wait_for(
                    "all reported fields",
                    lambda: (
                        doc(status_path(root)).get("msg") == "working"
                        and doc(status_path(root)).get("load") == 55
                        and doc(status_path(root)).get("contention") is True
                        and doc(status_path(root)).get("tasks") == tasks
                    ),
                )

            await bounded(set_all(), BOUND, "the reported fields")
            agent.report(msg=None, load=None, contention=None, tasks=None)

            async def cleared() -> None:
                await wait_for(
                    "the cleared fields to leave status.json",
                    lambda: all(
                        key not in doc(status_path(root))
                        for key in ("msg", "load", "contention", "tasks")
                    ),
                )

            await bounded(cleared(), BOUND, "the cleared fields")
            agent.report(msg="", tasks=[])

            async def empty_values() -> None:
                await wait_for(
                    "the empty values",
                    lambda: (
                        "msg" in doc(status_path(root))
                        and doc(status_path(root))["msg"] == ""
                        and doc(status_path(root)).get("tasks") == []
                    ),
                )

            await bounded(empty_values(), BOUND, "the empty values")

    async def test_09_a_a_report_before_start_feeds_the_first_status(self) -> None:
        async with self.tree() as root:
            agent, _ = self.build(root, caps={"echo": quick_handler})
            events: list[ActioEvent] = []
            agent.on_event(events.append)
            agent.report(busy=True, msg="backlog")
            agent.report_work("echo", running=1, queue=2)
            self.assertFalse(status_path(root).exists())
            await bounded(agent.start(), BOUND, "start")
            first = doc(status_path(root))
            self.assertEqual(first["status"], "busy")
            self.assertEqual(first["msg"], "backlog")
            self.assertEqual(counts(first, "echo"), {"running": 1, "queue": 2})
            self.assertEqual(status_lines(root), ["busy"])
            self.assertEqual(live_states(events), ["busy"])

    async def test_09_b_stop_and_restart_clear_the_reports(self) -> None:
        async with self.tree() as root:
            beta, _ = self.build_peer(root, caps={"echo": quick_handler}, clock=time.time)
            await bounded(beta.start(), BOUND, "beta start")
            alpha, _ = self.build(root, clock=time.time)
            await bounded(alpha.start(), BOUND, "alpha start")
            await self._see(alpha, "echo")

            beta.report(busy=True, msg="saturated")
            beta.report_work("echo", running=3, queue=6)
            await wait_for(
                "the busy file", lambda: doc(status_path(root, PEER))["status"] == "busy"
            )
            await bounded(beta.stop(), BOUND, "stop")
            stopped = doc(status_path(root, PEER))
            self.assertEqual(stopped["status"], "inactive")
            self.assertNotIn("msg", stopped)
            self.assertEqual(counts(stopped, "echo"), {"running": 0, "queue": 0})

            await bounded(beta.start(), BOUND, "start again")
            fresh = doc(status_path(root, PEER))
            self.assertEqual(fresh["status"], "idle")
            self.assertNotIn("msg", fresh)
            self.assertEqual(counts(fresh, "echo"), {"running": 0, "queue": 0})

            beta.report(busy=True, msg="before the restart")
            beta.report_work("echo", running=2, queue=4)
            await wait_for(
                "the busy file again", lambda: doc(status_path(root, PEER))["status"] == "busy"
            )
            before = len(status_lines(root, PEER))
            await bounded(
                alpha.command(PEER, "restart", {"force": True, "delay": 0}),
                BOUND,
                "the restart command",
            )
            await self.wait_serves(root, alpha, before)
            after = doc(status_path(root, PEER))
            self.assertEqual(after["status"], "idle")
            self.assertNotIn("msg", after)
            self.assertEqual(counts(after, "echo"), {"running": 0, "queue": 0})

    async def test_09_c_a_report_in_the_grace_stays_out_of_inactive_and_feeds_the_next_start(
        self,
    ) -> None:
        async with self.tree() as root:
            beta, _, call, release, _ = await self.serving(root, stop_grace=5.0)
            await wait_for(
                "the handler in A1",
                lambda: counts(doc(status_path(root, PEER)), "hold") == {"running": 1, "queue": 0},
            )
            stopping = asyncio.create_task(beta.stop())
            await until(
                "the stop began",
                lambda: beta._run is not None and beta._run.stopped.is_set(),
                BOUND,
            )
            beta.report(busy=True, msg="late", load=40, contention=True)
            beta.report_work("hold", running=2, queue=5)
            release()
            outcome = await bounded(call, BOUND, "the parked call")
            self.assertEqual(outcome.final_status, "confirmed")
            await bounded(stopping, BOUND, "the stop")

            stopped = doc(status_path(root, PEER))
            self.assertEqual(stopped["status"], "inactive")
            for key in ("msg", "load", "contention", "tasks"):
                self.assertNotIn(key, stopped)
            self.assertEqual(counts(stopped, "hold"), {"running": 0, "queue": 0})
            self.assertEqual(status_lines(root, PEER)[-1], "inactive")

            await bounded(beta.start(), BOUND, "start again")
            fresh = doc(status_path(root, PEER))
            self.assertEqual(fresh["status"], "busy")
            self.assertEqual(fresh["msg"], "late")
            self.assertEqual(counts(fresh, "hold"), {"running": 2, "queue": 5})

    async def test_10_enable_false_sets_disabled_and_emits_after_the_spec_write(self) -> None:
        async with self.tree() as root:
            beta, alpha, events = await self.commanded(root, caps={"echo": quick_handler})
            alpha_events: list[ActioEvent] = []
            alpha.on_event(alpha_events.append)
            spec_at_emit: list[dict[str, Any]] = []

            def record(event: ActioEvent) -> None:
                if isinstance(event, EnableEvent):
                    spec_at_emit.append(doc(spec_path(root, PEER)))

            beta.on_event(record)
            self.assertFalse(beta.disabled)
            self.assertEqual(enable_values(events), [])
            await bounded(
                alpha.command(PEER, "enable", {"enabled": False}), BOUND, "the enable command"
            )
            await wait_for("the first enable event", lambda: len(enable_values(events)) == 1)
            self.assertEqual(enable_values(events), [False])
            self.assertTrue(beta.disabled)
            self.assertEqual(spec_at_emit[0].get("disabled"), True)

            before_repeat = announce_count(root, PEER)
            await bounded(
                alpha.command(PEER, "enable", {"enabled": False}), BOUND, "the repeated command"
            )
            await wait_for(
                "the repeated command's re-announce",
                lambda: announce_count(root, PEER) > before_repeat,
            )
            self.assertEqual(enable_values(events), [False])

            await bounded(
                alpha.command(PEER, "enable", {"enabled": True}), BOUND, "the re-enable command"
            )
            await wait_for("the second enable event", lambda: len(enable_values(events)) == 2)
            self.assertEqual(enable_values(events), [False, True])
            self.assertFalse(beta.disabled)
            self.assertEqual(spec_at_emit[1].get("disabled"), False)

            before_fresh = announce_count(root, AGENT)
            await bounded(
                alpha.command(AGENT, "enable", {"enabled": True}), BOUND, "enable on a fresh agent"
            )
            await wait_for(
                "the fresh agent's re-announce", lambda: announce_count(root, AGENT) > before_fresh
            )
            self.assertEqual(enable_values(alpha_events), [])

    async def test_11_a_restart_while_disabled_emits_enable_true(self) -> None:
        async with self.tree() as root:
            beta, alpha, events = await self.commanded(
                root, caps={"echo": quick_handler}, clock=time.time
            )
            await bounded(
                alpha.command(PEER, "enable", {"enabled": False}), BOUND, "the disable command"
            )
            await wait_for("the disable event", lambda: enable_values(events) == [False])
            self.assertTrue(beta.disabled)
            before = len(status_lines(root, PEER))
            await bounded(
                alpha.command(PEER, "restart", {"force": True, "delay": 0}),
                BOUND,
                "the restart command",
            )
            await wait_for(
                "Enable(True) after the restart", lambda: len(enable_values(events)) == 2
            )
            self.assertEqual(enable_values(events), [False, True])
            self.assertFalse(beta.disabled)
            await self.wait_serves(root, alpha, before)
            self.assertEqual(enable_values(events), [False, True])

    async def test_11_a_callers_stop_then_start_emits_enable_true_only_when_disabled(self) -> None:
        async with self.tree() as root:
            beta, alpha, events = await self.commanded(root, caps={"echo": quick_handler})
            await bounded(
                alpha.command(PEER, "enable", {"enabled": False}), BOUND, "the disable command"
            )
            await wait_for("the disable event", lambda: enable_values(events) == [False])
            await bounded(beta.stop(), BOUND, "stop")
            await bounded(beta.start(), BOUND, "start")
            await wait_for("Enable(True) after the start", lambda: len(enable_values(events)) == 2)
            self.assertEqual(enable_values(events), [False, True])
            self.assertFalse(beta.disabled)

            before = len(enable_values(events))
            await bounded(beta.stop(), BOUND, "a second stop")
            await bounded(beta.start(), BOUND, "a second start")
            await asyncio.sleep(QUIET)
            self.assertEqual(len(enable_values(events)), before)

    async def test_12_in_error_a_report_keeps_the_state_and_publishes_the_fields(self) -> None:
        async with self.tree() as root:
            agent, _ = self.build(root, caps={"echo": quick_handler})
            events: list[ActioEvent] = []
            agent.on_event(events.append)
            await bounded(agent.start(), BOUND, "start")
            await bounded(agent.fail("x"), BOUND, "fail")
            await wait_for("the error file", lambda: doc(status_path(root))["status"] == "error")
            before_lines = status_lines(root)
            before_states = live_states(events)
            agent.report(busy=True, msg="still working")
            await wait_for(
                "the report in the error file",
                lambda: doc(status_path(root)).get("msg") == "still working",
            )
            self.assertEqual(doc(status_path(root))["status"], "error")
            self.assertEqual(status_lines(root), before_lines)
            self.assertEqual(live_states(events), before_states)
            await asyncio.sleep(QUIET)
            self.assertEqual(doc(status_path(root)).get("msg"), "still working")

    async def test_13_no_report_publish_writes_after_stop_and_the_values_survive(self) -> None:
        async with self.tree() as root:
            agent, _ = self.build(root, caps={"echo": quick_handler})
            await bounded(agent.start(), BOUND, "start")
            await wait_for("the start's announce", lambda: announce_path(root).exists())
            counter = MovedToCounter(root / AGENT, "status.json")
            counter.start()
            self.addAsyncCleanup(counter.stop)
            agent.report(msg="right before the stop")
            agent.report_work("echo", running=0, queue=9)
            await bounded(agent.stop(), BOUND, "stop")
            baseline = counter.count()
            self.assertEqual(doc(status_path(root))["status"], "inactive")
            await asyncio.sleep(QUIET)
            self.assertEqual(counter.count(), baseline)

            agent.report(msg="after the stop", busy=True)
            agent.report_work("echo", running=1, queue=1)
            await asyncio.sleep(QUIET)
            self.assertEqual(counter.count(), baseline)
            stopped = doc(status_path(root))
            self.assertNotIn("msg", stopped)
            self.assertEqual(counts(stopped, "echo"), {"running": 0, "queue": 0})

            await bounded(agent.start(), BOUND, "start again")
            again = doc(status_path(root))
            self.assertEqual(again["status"], "busy")
            self.assertEqual(again["msg"], "after the stop")
            self.assertEqual(counts(again, "echo"), {"running": 1, "queue": 1})

    async def test_13_stop_leaves_no_report_task_armed(self) -> None:
        """A window that cannot close inside the test: `ActioTestCase` sees any `actio.report` left."""
        async with self.tree() as root:
            agent, _ = self.build(root, caps={"echo": quick_handler}, report_debounce=LONG_DEBOUNCE)
            await bounded(agent.start(), BOUND, "start")
            agent.report(msg="before the stop")
            await bounded(agent.stop(), BOUND, "stop")
            self.assertEqual(doc(status_path(root))["status"], "inactive")

    # --- the Python-only cases ---------------------------------------------------

    async def test_report_from_another_thread_is_refused(self) -> None:
        async with self.tree() as root:
            agent, _ = self.build(root)
            await bounded(agent.start(), BOUND, "start")
            with self.assertRaises(RuntimeError):
                await asyncio.to_thread(cast(Any, agent).report, msg="t")
            agent.report(load=5)  # a valid publish from the loop must not carry the refused value
            await wait_for("the valid publish", lambda: doc(status_path(root)).get("load") == 5)
            self.assertNotIn("msg", doc(status_path(root)))
            await asyncio.sleep(QUIET)
            self.assertNotIn("msg", doc(status_path(root)))
            await bounded(agent.stop(), BOUND, "stop")
            await asyncio.to_thread(cast(Any, agent).report, msg="from setup")
            await bounded(agent.start(), BOUND, "start again")
            self.assertEqual(doc(status_path(root)).get("msg"), "from setup")

    async def test_tasks_are_a_deep_copy(self) -> None:
        async with self.tree() as root:
            agent, _ = self.build(root, caps={"echo": quick_handler})
            await bounded(agent.start(), BOUND, "start")
            task: StatusTask = {"capability": "echo", "status": "running", "name": "first"}
            tasks = [task]
            agent.report(tasks=tasks)
            await wait_for("the first task", lambda: doc(status_path(root)).get("tasks") == [task])
            tasks[0]["name"] = "mutated"
            tasks.append({"capability": "echo", "status": "running"})
            agent.report(msg="publish again")
            await wait_for(
                "the second publish", lambda: doc(status_path(root)).get("msg") == "publish again"
            )
            self.assertEqual(
                doc(status_path(root))["tasks"],
                [{"capability": "echo", "status": "running", "name": "first"}],
            )

    async def test_first_status_lists_the_registered_capabilities(self) -> None:
        async with self.tree() as root:
            agent, _ = self.build(root, caps={"echo": quick_handler, "other": quick_handler})
            await bounded(agent.start(), BOUND, "start")
            self.assertEqual(
                doc(status_path(root))["capability_status"],
                [
                    {"name": "echo", "running": 0, "queue": 0},
                    {"name": "other", "running": 0, "queue": 0},
                ],
            )


if __name__ == "__main__":
    import unittest

    unittest.main()
