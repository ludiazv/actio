"""`ActioAgent`: the lifecycle, lane C (its own capability registrations), the commands, and the public
API (*Workflow*, *Agent's status*, *Callability rules*, D-8, D-9, D-10).

The signature below is the frozen one: keyword-only, and `namespaces=None` means the field is **absent**
from `spec.json`, not `null` inside it (*Callability rules*). Nothing of the environment is read until `start()`,
so a bad `ACTIO_SYNC` surfaces there (D-21).

An agent belongs to one event loop and is not thread-safe. It installs no signal handler and starts no
event loop: the example does both.
"""

from __future__ import annotations

import asyncio
import contextlib
import copy
import enum
import inspect
import math
import os
import time
from collections.abc import Awaitable, Callable, Coroutine, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Final, cast, overload

from ._attachments import AttachmentItem, AttachmentsCallback
from ._config import ActioConfig, load_config
from ._diarium import append, log_event, read_diarium, status_event
from ._discovery import agent_view as _peer_view
from ._discovery import scan as _tree_scan
from ._files import make_dirs as _make_dirs
from ._protocol import (
    AgentId,
    Capability,
    CapabilityStatusEntry,
    DiariumEntry,
    ResponseBody,
    Rid,
    Spec,
    Status,
    StatusState,
    StatusTask,
)
from ._receiver import STANDARD_COMMANDS, Receiver
from ._requestor import Requestor
from ._spec_builder import build_spec
from ._status import StatusPublisher, build_status, heartbeat
from ._sync import create_sync_provider
from ._types import (
    ActioCallError,
    ActioEvent,
    ActioResultError,
    AgentContext,
    AgentFolders,
    AgentView,
    AnnounceEvent,
    CapabilityHandler,
    CommandHandler,
    DiariumRead,
    EnableEvent,
    IgnoredEvent,
    LogEvent,
    RequestOutcome,
    StatusEvent,
    SyncProvider,
)
from ._validate import CapabilityValidator, compile_capability, validate_status_task
from ._watch import AUDIT_SECONDS, FolderWatch, Watcher

# The four mandatory commands live with the receiver, which is the only party that can judge a name (D0).

# D-10: the restart `delay` is clamped here; an unbounded delay lets a peer keep the agent down.
RESTART_DELAY_MAX = 60.0

# The grace wait polls the in-flight work at this step (D-9), in wall time, as the grace is.
GRACE_STEP = 0.02

# D-26: an agent reports work in progress, not history.
_REPORT_MAX_TASKS = 100
_REPORT_MAX_MSG = 1000


class _Unset(enum.Enum):
    UNSET = enum.auto()


_UNSET: Final = _Unset.UNSET


@dataclass
class _Reported:
    """D-26: the agent's own contribution to `status.json`, kept across runs until a stop clears it."""

    busy: bool = False
    msg: str | None = None
    load: float | None = None
    contention: bool | None = None
    tasks: list[StatusTask] | None = None


@dataclass(frozen=True, slots=True)
class _CapEntry:
    """One registration: the deep-copied capability (owned, not the caller's object) and its handler."""

    cap: Capability
    handler: CapabilityHandler


@dataclass
class _Run:
    """The state of one run, replaced at each `start` and never set to `None` (D-9): a stale task
    reads a stale run, whose `stopped` is set, and no-ops. A restart builds a fresh one, with a
    fresh publisher and a fresh latch."""

    stopped: asyncio.Event  # the heartbeat's and the nuntium loop's stop signal
    config: ActioConfig
    loop: asyncio.AbstractEventLoop  # the one loop `report` and `report_work` must run on (D-26)
    sync: SyncProvider
    publisher: StatusPublisher
    watcher: Watcher | None = None
    nuntium: FolderWatch | None = None
    receiver: Receiver | None = None
    requestor: Requestor | None = None
    heartbeat: asyncio.Task[Any] | None = None
    nuntium_task: asyncio.Task[Any] | None = None
    scan_task: asyncio.Task[Any] | None = None
    report_task: asyncio.Task[Any] | None = None  # the debounced report publish (D-26)
    fail_tasks: list[asyncio.Task[Any]] = field(default_factory=list)  # the D-22 `fail`s


class _Ctx:
    """The `AgentContext` the agent hands its receiver and requestor: the seam, built by `start`,
    never a public attribute. It binds to its run, so a stale engine writes to a closed provider,
    never to the next run's."""

    # The attributes are plain (not properties): the `AgentContext` protocol names them as
    # settable members, and a read-only property does not satisfy it under a consumer's mypy.
    def __init__(self, agent: ActioAgent, run: _Run) -> None:
        self._agent, self._run = agent, run
        self.config: ActioConfig = run.config
        self.id: AgentId = agent._id
        self.folders: AgentFolders = cast(AgentFolders, agent._folders)
        self.sync: SyncProvider = run.sync

    def now(self) -> float:
        return self._run.config.clock()

    def spec(self) -> Spec:
        return self._agent._spec

    def state(self) -> StatusState:
        return self._agent._state

    def emit(self, event: ActioEvent) -> None:
        self._agent._emit(event)

    def capability_handler(self, name: str) -> CapabilityHandler | None:
        entry = self._agent._capabilities.get(name)
        return entry.handler if entry is not None else None

    async def append_diarium(self, entry: DiariumEntry) -> None:
        await append(cast(AgentFolders, self._agent._folders).agent, entry, self._run.sync)


class _ReceiverHooks:
    """The agent's side of `ReceiverHooks`: D-22, the peer's spec, D-8, and the four commands."""

    def __init__(self, agent: ActioAgent) -> None:
        self._agent = agent

    def on_watch_error(self, folder: str, error: BaseException) -> None:
        # D-22: a lost own inbox is fatal: log it and enter `error`.
        self._agent._arm_fail(folder, error)

    def peer_spec(self, src: AgentId) -> Spec | None:
        # D-7: code 106 must see the DISCOVERED spec, unfiltered by the callability rules.
        return self._agent._discovered.get(src)

    def on_state_change(self) -> None:
        self._agent._schedule_busy()

    async def on_command_stop(self, force: bool) -> None:
        await self._agent.stop(force=force)

    async def on_command_restart(self, force: bool, delay_seconds: float) -> None:
        self._agent._schedule_restart(force, delay_seconds)

    async def on_command_enable(self, enabled: bool) -> None:
        await self._agent._apply_enable(enabled)

    async def on_command_ping(self) -> None:
        await self._agent._apply_ping()


class _RequestorHooks:
    def __init__(self, agent: ActioAgent) -> None:
        self._agent = agent

    def on_watch_error(self, folder: str, error: BaseException) -> None:
        # D-22 names only the own inbox and `nuntium` for `fail()`: a destination watch error has
        # already been answered by the requestor (its exchanges there are abandoned).
        self._agent._emit(LogEvent(message=f"watch lost {folder}: {error}"))

    def on_state_change(self) -> None:
        self._agent._schedule_busy()  # outbound B2 also makes us busy (D-8)


class ActioAgent:
    """One agent in the shared tree: it serves its inbox and talks to the others.

    It subclasses nothing. Its engines (the receiver, the requestor, the status publisher) are handed
    `_ctx`, a private object that satisfies `AgentContext` structurally; making the agent itself the
    context would put `emit`, `sync`, `folders` and the rest on the public surface, and would make the
    class abstract to a consumer's `mypy`.
    """

    _ctx: AgentContext  # built by `start()`: the seam, never a public attribute

    def __init__(
        self,
        *,
        id: AgentId,
        description: str,
        accepts_commands_from: Sequence[AgentId],
        namespaces: Sequence[str | None] | None = None,
        depends: Sequence[AgentId] | None = None,
        wants: Sequence[AgentId] | None = None,
        info: dict[str, Any] | None = None,
        config: ActioConfig | None = None,
    ) -> None:
        self._id = id
        self._description = description
        self._accepts_commands_from = list(accepts_commands_from)
        # The caller's arrays are cloned: a later mutation of them cannot change what we publish.
        self._namespaces = None if namespaces is None else list(namespaces)
        self._depends = None if depends is None else list(depends)
        self._wants = None if wants is None else list(wants)
        self._info = None if info is None else copy.deepcopy(info)
        self._config_option = config  # D-21: the environment is read at `start()`, not here
        self._capabilities: dict[str, _CapEntry] = {}  # registration order
        self._commands: dict[str, CommandHandler] = {}
        self._listeners: list[Callable[[ActioEvent], None]] = []
        self._peer_schemas: dict[str, CapabilityValidator | None] = {}
        self._spec: Spec = cast(Spec, {})  # built by `start`; `enable` rewrites `disabled` in it
        self._state: StatusState = "inactive"
        self._view: dict[AgentId, AgentView] = {}
        self._discovered: dict[AgentId, Spec] = {}
        self._enabled_state: bool | None = None  # D-10: state of the run, not of the options
        # D-26: the reports belong to the agent, not to a run: they survive a failed start and are
        # kept across restarts until a stop clears them.
        self._reported = _Reported()
        self._work: dict[str, tuple[int, int]] = {}  # running, queue per capability
        self._report_dirty = False
        self._folders: AgentFolders | None = None
        self._run: _Run | None = None  # replaced at each start, never set back to None
        self._lifecycle_task: asyncio.Task[Any] | None = None
        self._restart_task: asyncio.Task[Any] | None = None
        self._stopping_restart = False  # the restart's own stop must not cancel the restart
        self._stop_wanted = False  # a caller's `stop`, recorded before the step queues (D-9, D-10)
        self._stopped_for_good = asyncio.Event()
        self._tasks: set[asyncio.Task[Any]] = set()  # the strong references of `_spawn`

    # --- lane C: the registrations ---------------------------------------------

    @overload
    def capability(self, capability: Capability, handler: CapabilityHandler) -> None: ...
    @overload
    def capability(
        self, capability: Capability, handler: None = None
    ) -> Callable[[CapabilityHandler], CapabilityHandler]: ...
    def capability(
        self, capability: Capability, handler: CapabilityHandler | None = None
    ) -> Callable[[CapabilityHandler], CapabilityHandler] | None:
        """Register a capability: a call, or the decorator form. `ValueError` for a bad capability or a
        name already taken; `TypeError` for a handler that is not `async def`. The input is deep-copied,
        so the caller cannot alias what we publish."""

        def register(cap: Capability, h: CapabilityHandler | None) -> CapabilityHandler | None:
            if cap["name"] in self._capabilities:
                raise ValueError(f'agent: capability "{cap["name"]}" is already registered')
            if h is not None and not inspect.iscoroutinefunction(h):
                raise TypeError(f'agent: capability "{cap["name"]}" needs an async def handler')
            owned = copy.deepcopy(cap)  # own the registration, not the caller's object
            compile_capability(owned)  # D-19: a schema strict mode rejects is a registration bug
            self._capabilities[cap["name"]] = _CapEntry(owned, cast(CapabilityHandler, h))
            return h

        if handler is None:

            def decorator(h: CapabilityHandler) -> CapabilityHandler:
                register(capability, h)
                return h

            return decorator
        register(capability, handler)
        return None

    @overload
    def on_command(self, name: str, handler: CommandHandler) -> None: ...
    @overload
    def on_command(
        self, name: str, handler: None = None
    ) -> Callable[[CommandHandler], CommandHandler]: ...
    def on_command(
        self, name: str, handler: CommandHandler | None = None
    ) -> Callable[[CommandHandler], CommandHandler] | None:
        """Register a custom command, in the same two forms."""

        def register(n: str, h: CommandHandler | None) -> CommandHandler | None:
            if n in STANDARD_COMMANDS:
                raise ValueError(f'agent: "{n}" is a built-in command')
            if n in self._commands:
                raise ValueError(f'agent: command "{n}" is already registered')
            if h is not None and not inspect.iscoroutinefunction(h):
                raise TypeError(f'agent: command "{n}" needs an async def handler')
            self._commands[n] = cast(CommandHandler, h)
            return h

        if handler is None:

            def decorator(h: CommandHandler) -> CommandHandler:
                register(name, h)
                return h

            return decorator
        register(name, handler)
        return None

    def on_event(self, handler: Callable[[ActioEvent], None]) -> None:
        """Subscribe to the observability stream. Callbacks run synchronously on the loop and must
        return quickly; one that raises produces a single `LogEvent`."""
        self._listeners.append(handler)

    def _check_report_loop(self) -> None:
        """D-26: a live agent's reports are loop-bound; before start and after stop they only store."""
        run = self._run
        if run is None or run.stopped.is_set():
            return
        try:
            loop: asyncio.AbstractEventLoop | None = asyncio.get_running_loop()
        except RuntimeError:
            loop = None
        if loop is not run.loop:
            raise RuntimeError(
                "agent: report must be called on the agent's event loop; "
                "from a thread, use loop.call_soon_threadsafe"
            )

    def report(
        self,
        *,
        busy: bool | _Unset = _UNSET,
        msg: str | None | _Unset = _UNSET,
        load: float | None | _Unset = _UNSET,
        contention: bool | None | _Unset = _UNSET,
        tasks: Sequence[StatusTask] | None | _Unset = _UNSET,
    ) -> None:
        """D-26: report the agent's own activity for the next `status.json`.

        Omit a keyword to leave its stored value alone, pass a value to set it, or pass `None` to
        clear it (the key then leaves the file); `busy` has no clear. A flip of `busy` publishes at
        once with its diarium `status` line (D-8); any other change is coalesced into one publish
        within `report_debounce`, with no line. A rejected call changes nothing. Call on the agent's
        event loop; from a thread, use `loop.call_soon_threadsafe`. Values are kept before `start()`
        and after `stop()` for the next start.
        """
        self._check_report_loop()
        if not isinstance(busy, _Unset) and not isinstance(busy, bool):
            raise TypeError(f"agent: report busy must be a bool, got {type(busy).__name__}")
        if not isinstance(msg, _Unset) and msg is not None:
            if not isinstance(msg, str):
                raise TypeError(f"agent: report msg must be a str, got {type(msg).__name__}")
            if len(msg) > _REPORT_MAX_MSG:
                raise ValueError(
                    f"agent: report msg is {len(msg)} characters, the cap is {_REPORT_MAX_MSG}"
                )
            try:
                msg.encode("utf-8")
            except UnicodeEncodeError:
                raise ValueError("agent: report msg is not encodable as UTF-8") from None
        if not isinstance(load, _Unset) and load is not None:
            if isinstance(load, bool) or not isinstance(load, (int, float)):
                raise TypeError(f"agent: report load must be a number, got {type(load).__name__}")
            if not math.isfinite(load) or not 0 <= load <= 100:
                raise ValueError(
                    f"agent: report load must be a finite number within 0-100, got {load}"
                )
        if not isinstance(contention, _Unset) and contention is not None:
            if not isinstance(contention, bool):
                raise TypeError(
                    f"agent: report contention must be a bool, got {type(contention).__name__}"
                )
        if not isinstance(tasks, _Unset) and tasks is not None:
            if not isinstance(tasks, (list, tuple)):
                raise TypeError(
                    f"agent: report tasks must be a list or tuple, got {type(tasks).__name__}"
                )
            if len(tasks) > _REPORT_MAX_TASKS:
                raise ValueError(
                    f"agent: report tasks has {len(tasks)} items, the cap is {_REPORT_MAX_TASKS}"
                )
            for task in tasks:
                if not isinstance(task, dict):
                    raise TypeError(
                        f"agent: report tasks items must be dicts, got {type(task).__name__}"
                    )
                why = validate_status_task(task)
                if why is not None:
                    raise ValueError(f"agent: report tasks: {why}")
                progress = task.get("progress")
                if isinstance(progress, float) and not math.isfinite(progress):
                    raise ValueError("agent: report tasks progress must be finite")
                for key in ("name", "title", "eta"):
                    text = task.get(key)
                    if isinstance(text, str):
                        try:
                            text.encode("utf-8")
                        except UnicodeEncodeError:
                            raise ValueError(
                                f"agent: report tasks {key} is not encodable as UTF-8"
                            ) from None
                if task["capability"] not in self._capabilities:
                    raise ValueError(
                        f'agent: report tasks capability "{task["capability"]}" is not registered'
                    )
        # Every field validated: apply them together, owning a deep copy of the caller's tasks.
        if not isinstance(busy, _Unset):
            self._reported.busy = busy
        if not isinstance(msg, _Unset):
            self._reported.msg = msg
        if not isinstance(load, _Unset):
            self._reported.load = load
        if not isinstance(contention, _Unset):
            self._reported.contention = contention
        if not isinstance(tasks, _Unset):
            self._reported.tasks = None if tasks is None else copy.deepcopy(list(tasks))
        self._report_changed()

    def report_work(self, name: str, *, running: int, queue: int) -> None:
        """D-26: report the background work a registered capability accepted.

        `running` adds to the library's own in-flight count and a value above zero makes the agent
        `busy` (D-8); `queue` is the backlog the library never queues itself (D-7). The publish
        follows `report`'s rules: a flip at once with its line, anything else coalesced with no line.
        A rejected call changes nothing. Call on the agent's event loop; from a thread, use
        `loop.call_soon_threadsafe`. Values are kept before `start()` and after `stop()`.
        """
        self._check_report_loop()
        if not isinstance(name, str):
            raise TypeError(f"agent: report_work name must be a str, got {type(name).__name__}")
        for field_name, value in (("running", running), ("queue", queue)):
            if isinstance(value, bool) or not isinstance(value, int):
                raise TypeError(
                    f"agent: report_work {field_name} must be an int, got {type(value).__name__}"
                )
            if value < 0:
                raise ValueError(f"agent: report_work {field_name} must be >= 0, got {value}")
        if name not in self._capabilities:
            raise ValueError(f'agent: report_work capability "{name}" is not registered')
        self._work[name] = (running, queue)
        self._report_changed()

    @property
    def disabled(self) -> bool:
        """D-26, D-10: read-only, set by `enable`, and cleared by every start of this agent."""
        return self._enabled_state is True

    # --- the lifecycle (D-9) ------------------------------------------------------

    async def start(self) -> None:
        """Folders, spec, status, diarium, inbox, announce, watchers, the first scan (steps 1-5)."""
        if self._running():
            raise RuntimeError(f'agent "{self._id}": start() while already started')
        task = self._lifecycle(self._start_impl(), "actio.start")
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            # The caller went: abort the start so nothing stays armed, then re-raise.
            task.cancel()
            with contextlib.suppress(BaseException):
                await task
            raise

    async def stop(self, *, force: bool = False) -> None:
        """D-9's order; after it nothing of ours is armed: no task, timer, watcher or thread."""
        # The intent goes in before the step is queued. The lifecycle chain can put this step behind a
        # restart's own teardown, and a restart in flight must not outrank a caller who asked to stop.
        self._stop_wanted = True
        await asyncio.shield(self._lifecycle(self._stop_impl(force), "actio.stop"))

    async def wait_stopped(self) -> None:
        """Returns when the agent has stopped for good. A `restart` does not end it (D-10)."""
        await self._stopped_for_good.wait()

    async def __aenter__(self) -> ActioAgent:
        await self.start()
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.stop()

    def _running(self) -> bool:
        run = self._run
        return run is not None and not run.stopped.is_set()

    def _lifecycle(self, coro: Coroutine[Any, Any, Any], name: str) -> asyncio.Task[Any]:
        """A lifecycle step (D-9), one at a time: this step waits for the one before it, then does
        its work; a step that failed does not fail the next, which only waited for its completion."""
        prev = self._lifecycle_task

        async def chained() -> None:
            if prev is not None:
                with contextlib.suppress(BaseException):
                    await asyncio.shield(prev)
            await coro

        self._lifecycle_task = self._spawn(chained(), name)
        return self._lifecycle_task

    async def _start_impl(self) -> None:
        # Steps 1-5 in the protocol's order: folders, spec, status, diarium, inbox, announce,
        # then the watchers and the first scan. A failure drops what it armed (D-9).
        config = self._config_option if self._config_option is not None else load_config()
        self._stop_wanted = False  # a fresh run: the previous run's stop request is spent
        folders = AgentFolders(
            root=config.root,
            agent=os.path.join(config.root, self._id),  # D-1: the folder name is the id
            inbox=os.path.join(config.root, self._id, "inbox"),
            forum=os.path.join(config.root, "forum"),
            nuntium=os.path.join(config.root, "nuntium"),
        )
        self._folders = folders
        # One provider per run (`actio-ts` installs one per process); a failed flush reaches our log.
        sync = create_sync_provider(config.sync, spawn=self._spawn, on_error=self._on_sync_error)
        run = _Run(
            stopped=asyncio.Event(),
            config=config,
            loop=asyncio.get_running_loop(),
            sync=sync,
            publisher=StatusPublisher(folders, sync, self._spawn),
        )
        # The run is current from the moment it exists: the first discovery of this start must be
        # able to store its view, and a start that fails below leaves this stopped run in place,
        # so a stale task of it reads `stopped` and no-ops (D-9).
        self._run = run
        try:
            for folder in (
                config.root,
                folders.nuntium,
                folders.forum,
                folders.agent,
                folders.inbox,
            ):
                await _make_dirs(folder)
            was_disabled = self._enabled_state is True  # D-26: read before this start clears it
            self._enabled_state = None  # D-10: a `disabled` set by `enable` does not survive
            self._build_spec_now()  # a bad registration fails here, before anything lands in the tree
            await run.publisher.publish_spec(self._spec)
            if was_disabled:
                self._emit(EnableEvent(enabled=True))  # D-26, D-10: the start re-enabled us
            # D-8 as amended by D-26: a report before the start decides the first state, and the
            # first status carries the reports and every registered capability.
            await self._set_status(run, "busy" if self._reported_busy() else "idle")
            await self._reannounce_after_delay(
                run, f"agent {self._id} is active"
            )  # then the announce
            watcher = await Watcher.open(self._spawn, audit_seconds=AUDIT_SECONDS)
            run.watcher = watcher
            ctx = _Ctx(self, run)
            run.receiver = Receiver(
                ctx, _ReceiverHooks(self), watcher, self._spawn, custom_commands=self._commands
            )
            run.requestor = Requestor(ctx, _RequestorHooks(self), watcher, self._spawn)
            if self._report_dirty:
                self._report_changed()  # D-26: a report made during the start's awaits publishes now
            # Nuntium (D-17): every event schedules one debounced full scan; the first discovery of
            # the workflow (step 4) runs now, not after the debounce.
            run.nuntium = watcher.subscribe(folders.nuntium)
            run.nuntium_task = self._spawn(self._nuntium_loop(run), "actio.nuntium")
            await self._rescan(run)
            run.heartbeat = self._spawn(
                heartbeat(config.heartbeat_interval, lambda: self._beat(run), run.stopped),
                "actio.heartbeat",
            )
            # LAST step, on purpose: the inbox watcher's initial scan delivers the pending
            # envelopes (D-4); a pending `stop`/`restart` command now runs with everything armed.
            await run.receiver.start()
        except BaseException:
            await self._abort_start(run)
            raise

    async def _abort_start(self, run: _Run) -> None:
        """Drops what a failed `start()` armed: no heartbeat, no nuntium loop, no watchers; `inactive`
        is published if `idle` was, so a half-started agent never looks alive (D-9)."""
        run.stopped.set()
        for task in (run.heartbeat, run.nuntium_task, run.scan_task, run.report_task):
            if task is not None:
                task.cancel()
        for task in (run.heartbeat, run.nuntium_task, run.scan_task, run.report_task):
            if task is not None:
                with contextlib.suppress(BaseException):
                    await asyncio.shield(task)
        await self._drop_fails(run)
        if run.receiver is not None:
            with contextlib.suppress(BaseException):
                await run.receiver.stop()  # also closes the shared watcher
        elif run.watcher is not None:
            with contextlib.suppress(BaseException):
                await run.watcher.close()
        if self._state in ("idle", "busy"):
            with contextlib.suppress(Exception):
                await self._set_status(run, "inactive")
        with contextlib.suppress(Exception):
            await run.sync.flush()
        run.sync.close()
        self._view.clear()
        self._discovered.clear()

    async def _stop_impl(self, force: bool) -> None:
        # D-9, in order; after it nothing of ours is armed.
        run = self._run
        restart = self._restart_task
        if restart is not None and not self._stopping_restart:
            # D-10: a `stop` during the delay cancels the restart and ends `wait_stopped()`. This comes
            # before the "already stopped" return below, which is about the *run*: during the delay the
            # restart's own `stop()` has run, so its run is stopped and returning first would leave the
            # restart sleeping and the agent coming back to life behind the caller's back.
            restart.cancel()
            if (
                self._lifecycle_task is not None
                and self._lifecycle_task is not asyncio.current_task()
            ):
                self._lifecycle_task.cancel()  # the restart's in-flight start goes with it
            with contextlib.suppress(BaseException):
                await asyncio.shield(restart)  # its handler ends `wait_stopped()` on the way out
            self._restart_task = None
        if run is None or run.stopped.is_set():
            return  # not running, or a second stop: it only waited for the first
        # (1) The heartbeat and any pending discovery scan. The attachments callback's stop signal fires here, at the top of the
        # stop: every running attachments callback is told its window is over, and the requestor is
        # marked stopping, so a callback dispatched later in the grace finds its deadline set.
        run.stopped.set()
        if run.requestor is not None:
            run.requestor.signal_stop()
        if run.scan_task is not None:
            run.scan_task.cancel()
            with contextlib.suppress(BaseException):
                await asyncio.shield(run.scan_task)
            run.scan_task = None
        if run.report_task is not None:
            run.report_task.cancel()
            with contextlib.suppress(BaseException):
                await asyncio.shield(run.report_task)
            run.report_task = None
        # D-26, D-10: the next start begins from fresh state, and a report from here on is kept for
        # it; C1's `inactive` carries none of it (D-9, D-26).
        self._clear_reports()
        # (2) The grace wait (D-9: only in-flight WORK): an inbound handler, or a D-25 attachments
        # callback — both under the one `stop_grace` deadline. The requestor is not stopped yet: a
        # handler may still issue a request and receive its response inside the grace, and the callback
        # that response dispatches runs under the same deadline. The agent's own outbound exchanges in
        # B2 do not hold the grace: they are served until phase (4), which abandons what is left.
        # `force` skips the wait, it does not reorder the steps.
        if not force:
            loop = asyncio.get_running_loop()
            deadline = loop.time() + run.config.stop_grace
            while (
                self._inbound_running(run) > 0
                or (run.requestor is not None and run.requestor.callback_running())
            ) and loop.time() < deadline:
                await asyncio.sleep(GRACE_STEP)
        # (3) The receiver: the accepted and unanswered get code 300, the answered are archived.
        if run.receiver is not None:
            await self._stop_step("receiver", run.receiver.stop(force=force))
        # (4) Last, the outbound side: what is in B2 is abandoned, and every owed `outreq` line is on
        # disk before C1 (D-9). The signal fired in (1) and the grace spent itself in (2); this
        # settles, and waits for nothing.
        if run.requestor is not None:
            await self._stop_step("requestor", run.requestor.stop())
        # (5) The heartbeat: a slow tick must not land after `inactive`, and none may follow.
        if run.heartbeat is not None:
            with contextlib.suppress(BaseException):
                await asyncio.shield(run.heartbeat)
            run.heartbeat = None
        # (6) The nuntium loop and any D-22 `fail` it armed; the watcher was closed by the receiver's stop.
        await self._drop_fails(run)
        if run.nuntium_task is not None:
            run.nuntium_task.cancel()
            with contextlib.suppress(BaseException):
                await asyncio.shield(run.nuntium_task)
            run.nuntium_task = None
        # C1: the status first, then the announce, delayed. The publisher's latch keeps every late
        # status write from outwriting the `inactive` (D-9).
        await self._set_status(run, "inactive")
        await self._reannounce_after_delay(run, f"agent {self._id} is inactive")
        with contextlib.suppress(Exception):
            await run.sync.flush()  # the last writes must reach the shared tree
        # C2: deinit. The in-memory view goes with the run; the provider is closed.
        self._view.clear()
        self._discovered.clear()
        run.sync.close()  # a provider that cannot close is the provider's problem, after C1
        if self._restart_task is None:
            self._stopped_for_good.set()  # a restart is in flight: it decides

    async def _stop_step(self, what: str, step: Awaitable[Any]) -> None:
        """D-9's steps are an order, and every one of them is owed: a step that fails is one `log` line and
        the steps after it still run, so `inactive` is written and the watcher is closed whatever broke
        before. Only `Exception` is caught: a caller's cancellation of `stop()` still propagates."""
        try:
            await step
        except Exception as err:
            self._emit(LogEvent(message=f"stop: {what} failed: {err}"))

    # --- discovery (step 4, D-17) ---------------------------------------------------

    def agmen(self) -> Mapping[AgentId, AgentView]:
        """What the callability rules leave usable, read-only, keyed by agent id."""
        return self._view

    async def refresh(self) -> Mapping[AgentId, AgentView]:
        """A full discovery scan now, and the new view: the same mapping `agmen()` then returns."""
        run = self._run
        if run is None or run.stopped.is_set():
            return self._view  # not running: the current view, no scan
        await self._rescan(run)
        return self._view

    def _schedule_scan(self, run: _Run) -> None:
        """One debounced full scan per burst of nuntium events (D-17)."""
        if run.scan_task is not None and not run.scan_task.done():
            return  # the pending scan covers the burst
        run.scan_task = self._spawn(self._debounced_scan(run), "actio.scan")

    async def _debounced_scan(self, run: _Run) -> None:
        await asyncio.sleep(run.config.nuntium_debounce)
        if run is not self._run or run.stopped.is_set():
            return  # a stale scan: the agent moved on
        await self._rescan(run)

    async def _nuntium_loop(self, run: _Run) -> None:
        """Any change of `nuntium` schedules one debounced full scan, until `stop` (D-17)."""
        sub = run.nuntium
        assert sub is not None
        nuntium = os.path.join(run.config.root, "nuntium")
        while not run.stopped.is_set():
            sub.changed.clear()
            if sub.lost is not None:
                # D-22: a lost `nuntium` watch is fatal: log it and enter `error`.
                error, sub.lost = sub.lost, None
                self._arm_fail(nuntium, error)
            else:
                self._schedule_scan(run)
            await sub.changed.wait()
        if run.watcher is not None:
            run.watcher.unsubscribe(sub)

    async def _rescan(self, run: _Run) -> None:
        """Discovery (step 4): `scan` directly, so `duplicates` and `ignored` become events (D-3)."""
        try:
            found = await _tree_scan(run.config.root)
        except Exception as err:
            self._emit(LogEvent(message=f"discovery scan failed: {err}"))
            return
        view: dict[AgentId, AgentView] = {}
        specs: dict[AgentId, Spec] = {}
        now = self._now()
        for peer in found.agents:
            specs[peer.spec["id"]] = peer.spec  # unfiltered: D-7's code 106 must see it
            agent_view = _peer_view(self._spec, peer, now)  # our own folder is in: self-calls
            if agent_view is not None:
                view[agent_view.id] = agent_view
        if run is not self._run:
            return  # the agent moved on: a stale scan replaces nothing
        self._view = view
        self._discovered = specs
        for folder in found.duplicates:
            self._emit(LogEvent(message=f'duplicate agent id: folder "{folder}" was skipped (D-3)'))
        for entry in found.ignored:
            self._emit(IgnoredEvent(path=entry.path, reason=entry.reason))

    # --- status and announce (*Agent's status*) --------------------------------------

    def _now(self) -> float:
        run = self._run
        return run.config.clock() if run is not None else time.time()

    def _build_spec_now(self) -> None:
        """`spec.json` from the options and the registered capabilities, with a fresh `datetime`."""
        self._spec = build_spec(
            id=self._id,
            description=self._description,
            accepts_commands_from=self._accepts_commands_from,
            capabilities=[entry.cap for entry in self._capabilities.values()],
            now=self._now(),
            namespaces=self._namespaces,
            depends=self._depends,
            wants=self._wants,
            info=self._info,
        )
        # D-10: the enabled state is agent state, not option state, so EVERY rebuild during a run
        # (the `ping` command above all) keeps it. `build_spec` never writes `disabled`.
        if self._enabled_state is not None:
            self._spec["disabled"] = self._enabled_state

    def _reported_busy(self) -> bool:
        """D-26: the reported busy, or any capability's reported running work (D-8 as amended)."""
        if self._reported.busy:
            return True
        return any(running > 0 for running, _ in self._work.values())

    def _report_changed(self) -> None:
        """D-26: every valid call is a change; a flip publishes at once, the rest are coalesced."""
        self._report_dirty = True
        if not self._running():
            return  # store only: the first status of the next start carries it
        run = self._run
        assert run is not None  # checked by `_running`
        self._schedule_busy()  # D-8: a flip goes through the state change
        self._arm_report_publish(run)

    def _arm_report_publish(self, run: _Run) -> None:
        """D-26: one publish per debounce window, as a run-owned `actio.report` task (D-9)."""
        if run.report_task is not None and not run.report_task.done():
            return
        run.report_task = self._spawn(self._debounced_report(run), "actio.report")

    async def _debounced_report(self, run: _Run) -> None:
        """D-26: publish the latest reported fields with no diarium line; a failure keeps the values."""
        await asyncio.sleep(run.config.report_debounce)
        # D-26: the window is over; a change landing during the publish below must arm a new one.
        run.report_task = None
        if (
            run is not self._run
            or run.stopped.is_set()
            or self._state == "inactive"
            or not self._report_dirty
        ):
            return  # a stale run, a stopped agent, a C1 status, or a beat that already carried it
        try:
            await run.publisher.publish_status(self._status_for(run, self._state))
        except Exception as err:
            self._emit(LogEvent(message=f"report: {err}"))

    def _clear_reports(self) -> None:
        """D-26, D-10: a stop begins fresh; a call made after it is kept for the next start."""
        self._reported = _Reported()
        self._work.clear()
        self._report_dirty = False

    def _reported_fields(self) -> dict[str, Any]:
        """D-26: the reported fields that are set; a cleared one is absent from the file."""
        extra: dict[str, Any] = {}
        reported = self._reported
        if reported.msg is not None:
            extra["msg"] = reported.msg
        if reported.load is not None:
            extra["load"] = reported.load
        if reported.contention is not None:
            extra["contention"] = reported.contention
        if reported.tasks is not None:
            extra["tasks"] = reported.tasks
        return extra

    def _capability_status(self, run: _Run, carries: bool) -> list[CapabilityStatusEntry]:
        """D-26: one entry per registration, in registration order, from the start's first status."""
        out: list[CapabilityStatusEntry] = []
        for name in self._capabilities:
            entry = run.receiver._entries.get(name) if run.receiver is not None else None
            running = entry.running if entry is not None else 0
            queue = 0
            if carries:
                work = self._work.get(name)
                if work is not None:
                    running += work[0]  # D-8 as amended: the handlers plus the reported work
                    queue = work[1]  # D-7: the library never queues
            out.append({"name": name, "running": running, "queue": queue})
        return out

    def _status_for(self, run: _Run, state: StatusState) -> Status:
        """D-26: the library's counters plus the reports, except `inactive` (D-9), which carries none."""
        carries = state != "inactive"
        doc: dict[str, Any] = dict(
            build_status(self._id, state, self._now(), self._capability_status(run, carries))
        )
        if carries:
            doc.update(self._reported_fields())
            self._report_dirty = False  # this status spent the pending report
        return cast(Status, doc)

    def _inbound_running(self, run: _Run) -> int:
        receiver = run.receiver
        if receiver is None:
            return 0
        return sum(entry.running for entry in receiver._entries.values())

    async def _set_status(self, run: _Run, state: StatusState) -> None:
        """Publishes `status.json` and appends its diarium event; a no-op when the state did not
        change. A failed publish keeps the state as chosen: the next attempt publishes it again."""
        if state == self._state:
            return
        self._state = state  # before the first await: concurrent hooks must not publish it twice
        try:
            await run.publisher.publish_status(self._status_for(run, state))
            await append(
                cast(AgentFolders, self._folders).agent,
                status_event(self._id, self._now(), state),
                run.sync,
            )
        except Exception as err:
            self._emit(LogEvent(message=f'status "{state}": {err}'))
            return
        self._emit(StatusEvent(state=state))

    async def _beat(self, run: _Run) -> None:
        """The heartbeat tick (rule 3): the same state, a fresh `datetime`, live `capability_status`."""
        try:
            await run.publisher.publish_status(self._status_for(run, self._state))
        except Exception as err:
            self._emit(LogEvent(message=f"heartbeat: {err}"))

    async def _reannounce_after_delay(self, run: _Run, text: str) -> None:
        """The announce file after the status write, `announce_delay` later (rule 2), and its event."""
        await asyncio.sleep(run.config.announce_delay)
        try:
            await run.publisher.announce(self._id, text, self._now())
        except Exception as err:
            self._emit(LogEvent(message=f"announce: {err}"))
            return
        self._emit(AnnounceEvent(text=text))

    # --- lane B: the public call API ---------------------------------------------------

    async def request(
        self,
        dst: AgentId,
        name: str,
        params: Any = None,
        *,
        timeout: float = 0,
        attachments: Sequence[AttachmentItem] = (),
        on_attachments: AttachmentsCallback | None = None,
        cancel: asyncio.Event | None = None,
    ) -> RequestOutcome:
        """Lane B. Raises `ActioCallError` when the callability rules refuse it locally, before writing.

        `timeout == 0` means wait until the answer or the cancel; the caller's own task being cancelled
        still ends the exchange correctly in the background. `attachments` takes D-25 items, and
        `on_attachments` gets the captured response's attachment paths, on the lane's rules.
        """
        view = self._view.get(dst)
        if view is None:
            raise ActioCallError(dst, name, "peer is not callable (discovery/callability rules)")
        if name not in view.capabilities:
            raise ActioCallError(dst, name, "capability is not usable (disabled or accepts_from)")
        run = self._run
        if run is None or run.requestor is None:
            raise ActioCallError(dst, name, "the agent is not started")
        outcome = await run.requestor.request(
            dst,
            name,
            params,
            timeout=timeout,
            attachments=attachments,
            on_attachments=on_attachments,
            cancel=cancel,
        )
        self._check_result(dst, name, view, outcome.response)
        return outcome

    async def command(self, dst: AgentId, name: str, params: Any = None) -> Rid:
        """A command to a peer that accepts commands from us (rules 5.1 and 11)."""
        view = self._view.get(dst)
        if view is None:
            raise ActioCallError(dst, name, "peer is not callable (discovery/callability rules)")
        if not view.commands:
            raise ActioCallError(dst, name, "peer does not accept our commands")
        run = self._run
        if run is None or run.requestor is None:
            raise ActioCallError(dst, name, "the agent is not started")
        return await run.requestor.command(dst, name, params)

    def _check_result(
        self, dst: AgentId, name: str, view: AgentView, response: ResponseBody | None
    ) -> None:
        """D-12: a non-error response whose `result` breaks the peer's `result` schema ends as an
        `ActioResultError` here; an error result is the peer's answer, not our bug."""
        if response is None or response.get("error") is not False:
            return
        if response.get("cancellation") is True:
            return  # a cancellation response carries `result: null` by protocol
        compiled = self._peer_schema(dst, name, view)
        if compiled is None:
            return  # D-19: the checks are skipped when the schema does not compile
        if compiled.result(response.get("result")) is not None:
            raise ActioResultError(
                f"agent: {dst}/{name} returned a result that does not conform to its schema",
                response,
            )

    def _peer_schema(self, dst: AgentId, name: str, view: AgentView) -> CapabilityValidator | None:
        """D-19 (peer side): lazy, cached per (id, spec datetime, capability); None = uncompilable."""
        capability = view.capabilities.get(name)
        if capability is None:
            return None
        key = f"{dst}:{view.spec['datetime']}:{name}"
        if key not in self._peer_schemas:
            try:
                self._peer_schemas[key] = compile_capability(capability)
            except Exception as err:
                self._peer_schemas[key] = None  # the cache keeps the null; the checks are skipped
                self._emit(LogEvent(message=f"peer capability {dst}/{name}: {err}; checks skipped"))
        return self._peer_schemas[key]

    # --- the built-in commands (lane D, D2/D3) ------------------------------------------

    def _schedule_restart(self, force: bool, delay_seconds: float) -> None:
        # The command ran in the receiver's drain, outside what the teardown cancels; the restart
        # owns the rest of the lifecycle in its own task (D-9, D-10).
        self._restart_task = self._spawn(self._restart(force, delay_seconds), "actio.restart")

    async def _restart(self, force: bool, delay_seconds: float) -> None:
        """D-10: the receiver has archived the command already; stop, wait the `delay`, start fresh.
        A `stop` during the delay cancels the restart and ends `wait_stopped()`; a `start` that fails
        does the same, because nobody is left to bring the agent back."""
        self._stopped_for_good.clear()
        try:
            self._stopping_restart = True
            # The restart's own teardown: the same lifecycle step as `stop()`, but not a caller's stop,
            # which is what `_stop_wanted` is for; going through `stop()` would record one here.
            await asyncio.shield(self._lifecycle(self._stop_impl(force), "actio.stop"))
            self._stopping_restart = False
            if self._stop_wanted:
                # D-9: nothing of ours is armed when a caller's `stop()` returns, so a restart does not
                # sleep or start behind that caller's back, whichever phase of it the call landed in.
                self._stopped_for_good.set()
                return
            await asyncio.sleep(min(max(0.0, delay_seconds), RESTART_DELAY_MAX))
            if self._stop_wanted:
                self._stopped_for_good.set()
                return
            await self.start()
        except BaseException:
            self._stopped_for_good.set()
            raise
        finally:
            self._stopping_restart = False
            if self._restart_task is asyncio.current_task():
                self._restart_task = None

    async def _apply_enable(self, enabled: bool) -> None:
        """`enable` (D2): `disabled` belongs to the built spec object, never to the options."""
        run = self._run
        if run is None or run.stopped.is_set():
            return
        changed = (self._enabled_state is True) != (not enabled)  # D-26: a real change only
        self._enabled_state = not enabled  # D-10: state of the run, not of the options
        self._build_spec_now()
        try:
            await run.publisher.publish_spec(self._spec)
        finally:
            # D-26: the event is observational, and the spec is on disk when a listener sees it; the
            # `finally` keeps it consistent with `disabled` even when that write fails.
            if changed:
                self._emit(EnableEvent(enabled=enabled))
        # The diarium `announce` line is the publisher's to write, with the file it belongs to (D-24).
        await self._reannounce_after_delay(
            run, f"agent {self._id} is {'enabled' if enabled else 'disabled'}"
        )

    async def _apply_ping(self) -> None:
        """`ping` (D2): fresh `datetime` in spec and status, then re-announce."""
        run = self._run
        if run is None or run.stopped.is_set():
            return
        self._build_spec_now()
        await run.publisher.publish_spec(self._spec)
        await run.publisher.publish_status(self._status_for(run, self._state))
        # The `status` diarium line is the agent's; the `announce` line is the publisher's, with the
        # file it belongs to (D-24).
        await append(
            cast(AgentFolders, self._folders).agent,
            status_event(self._id, self._now(), self._state),
            run.sync,
        )
        await self._reannounce_after_delay(run, f"agent {self._id} is alive")

    # --- the rest of the public API -------------------------------------------------------

    async def fail(self, message: str) -> None:
        """Status `error` plus an announce; there is no recovery on its own."""
        run = self._run
        if run is None or run.stopped.is_set() or self._state == "error":
            return  # already failed (or not running): no second announce, no recovery
        await self._set_status(run, "error")
        await self._reannounce_after_delay(run, f"agent {self._id} failed: {message}")

    async def diarium(self) -> DiariumRead:
        """This agent's own diarium: the valid lines and the ignored ones with a reason."""
        if self._folders is None:
            raise RuntimeError("the agent has never started")
        return await read_diarium(self._folders.agent)

    async def log(self, message: str) -> None:
        """A diarium `log` event."""
        run = self._run
        if run is None:
            raise RuntimeError("the agent has never started")
        await append(
            cast(AgentFolders, self._folders).agent,
            log_event(self._id, self._now(), message),
            run.sync,
        )

    def _spawn(self, coro: Coroutine[Any, Any, Any], name: str) -> asyncio.Task[Any]:
        """The one task helper, of the shape `Spawn` in `_types.py`: it keeps the strong reference and
        reports a crash as a `LogEvent`. Everything long-lived comes from here."""
        task = asyncio.get_running_loop().create_task(coro, name=name)  # _spawn
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        task.add_done_callback(self._report_crash)
        return task

    def _report_crash(self, task: asyncio.Task[Any]) -> None:
        # Reading `exception()` here also marks it retrieved: a fire-and-forget crash is one log line.
        if not task.cancelled() and (err := task.exception()) is not None:
            self._emit(LogEvent(message=f"{task.get_name()}: {err}"))

    # --- the observability stream ----------------------------------------------------------

    def _emit(self, event: ActioEvent) -> None:
        """The fan-out; a listener's error is the listener's problem, reported once and never again:
        a callback that always raises must not send a `RecursionError` into protocol code."""
        for listener in list(self._listeners):
            try:
                listener(event)
            except Exception as err:
                try:
                    listener(LogEvent(message=f"event listener failed: {err}"))
                except Exception:
                    pass  # a failure while delivering the report is dropped, not reported again

    def _on_sync_error(self, err: Exception) -> None:
        self._emit(LogEvent(message=f"sync: {err}"))

    def _arm_fail(self, folder: str, error: BaseException) -> None:
        """D-22: a lost watch is fatal. Both arms come through here, so the task is one the run
        owns: `stop()` cancels it (D-9's step 6) instead of leaving it armed behind the stop."""
        run = self._run
        if run is None:
            return  # no run to fail: the agent never started or is already torn down
        run.fail_tasks.append(self._spawn(self._fail_watch(folder, error), "actio.fail"))

    async def _drop_fails(self, run: _Run) -> None:
        for task in run.fail_tasks:
            task.cancel()
            with contextlib.suppress(BaseException):
                await asyncio.shield(task)
        run.fail_tasks.clear()

    async def _fail_watch(self, folder: str, error: BaseException) -> None:
        self._emit(LogEvent(message=f"watch lost {folder}: {error}"))
        await self.fail(f"watch lost {folder}")

    def _schedule_busy(self) -> None:
        """D-8: a state change re-evaluates busy; the check runs as its own task."""
        run = self._run
        if run is None or run.stopped.is_set() or run.requestor is None:
            return
        self._spawn(self._sync_busy(run), "actio.busy")

    async def _sync_busy(self, run: _Run) -> None:
        """D-8 as amended by D-26: busy iff an exchange is in flight or the reports say so."""
        if run is not self._run or run.stopped.is_set():
            return
        if self._state not in ("idle", "busy"):
            return  # inactive/error: no automatic transition
        requestor = run.requestor
        assert requestor is not None  # checked by the caller, `_schedule_busy`
        busy = (
            self._inbound_running(run) > 0 or len(requestor._exchanges) > 0 or self._reported_busy()
        )
        target: StatusState = "busy" if busy else "idle"
        if target != self._state:
            await self._set_status(run, target)
