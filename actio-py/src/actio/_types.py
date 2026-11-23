"""The public non-protocol types, the exceptions, and the handler contracts (*Public API*).

These are the types a caller passes or receives, other than the protocol shapes in `_protocol.py`.
Everything here is public API: change it deliberately, together with `tests/test_api.py`.
"""

from __future__ import annotations

import asyncio
import dataclasses
from collections.abc import Awaitable, Callable, Coroutine, Mapping
from typing import TYPE_CHECKING, Any, Literal, Protocol, runtime_checkable

from ._config import ActioConfig
from ._protocol import (
    AgentId,
    Capability,
    CapabilityName,
    DiariumEntry,
    InreqFinalStatus,
    OutreqFinalStatus,
    ResponseBody,
    Rid,
    Spec,
    Status,
    StatusState,
)

if TYPE_CHECKING:
    from ._attachments import AttachmentItem

# Health as derived from a peer's status age (*Status* rules 5-8); None for inactive and error.
Health = Literal["healthy", "online", "degraded", "zombie"] | None

# The two handler signatures. Handlers take decoded JSON and return JSON-serializable data.
CapabilityHandler = Callable[[Any, "CapabilityContext"], Awaitable[Any]]
CommandHandler = Callable[[Any, "CommandContext"], Awaitable[None]]

# The one task helper, and the only way a long-lived task starts. It keeps a strong reference to the
# task and reports an unexpected exception as a `LogEvent`. `ActioAgent._spawn` has exactly this shape,
# which is why the watcher and the status publisher take a `Spawn` instead of importing the agent: it
# also lets a test pass a small local one (*Workflow*, D-9, D-23).
type Spawn = Callable[[Coroutine[Any, Any, Any], str], asyncio.Task[Any]]


@runtime_checkable
class CapabilityContext(Protocol):
    """One per request: who asked, how to notice a cancellation, the attachment names and their
    absolute paths in `forum` (same order as `attachments`), and the publish."""

    rid: Rid
    src: AgentId
    cancelled: asyncio.Event  # set when the request is cancelled (TS: ctx.signal)
    attachments: list[str]
    attachment_paths: list[str]

    async def publish_attachment(self, item: AttachmentItem) -> str: ...


@runtime_checkable
class CommandContext(Protocol):
    """Commands are never cancelled and never answered (*Request and command files* rule 5)."""

    rid: Rid
    src: AgentId


@dataclasses.dataclass(frozen=True, slots=True)
class RequestOutcome:
    """How an outgoing exchange ended. `response` is None when no response file ever arrived.

    `attachments` lists the forum-relative names the captured response carried, in order, and `[]`
    when there is none; `attachments_error` holds the callback's message, or none. Both
    default, so a construction that does not deal in attachments keeps working.
    """

    final_status: Literal["confirmed", "cancelled", "abandoned"]
    response: ResponseBody | None
    attachments: list[str] = dataclasses.field(default_factory=list)
    attachments_error: str | None = None


class ActioError(Exception):
    """A handler refuses a request or fails: `code >= 1000` (*Acceptance errors*).

    A code below 1000 raises `ValueError`: the protocol's own refusal codes are 100-109 (109 is
    `attachment_unavailable`) and belong to the receiver, so a handler that names one is a bug, and
    failing at the raise keeps a handler from posing as an acceptance error. `actio-ts` refuses a
    code below 1000 as well.
    """

    def __init__(self, code: int, message: str, details: Any = None) -> None:
        if code < 1000:
            raise ValueError(
                f"ActioError code must be >= 1000 (the protocol's own codes are 100-109): {code}"
            )
        super().__init__(message)
        self.code = code
        self.details = details


class ActioCallError(Exception):
    """Refused locally by the callability rules; nothing is written (rule 11)."""

    def __init__(self, dst: AgentId, name: str, reason: str) -> None:
        super().__init__(f"cannot call {dst}/{name}: {reason}")
        self.dst = dst
        self.name = name
        self.reason = reason


class ActioResultError(Exception):
    """The exchange ended, but the response `result` failed the capability's `result` schema (D-12)."""

    def __init__(self, message: str, response: ResponseBody) -> None:
        super().__init__(message)
        self.response = response


@dataclasses.dataclass(frozen=True, slots=True)
class StatusEvent:
    state: StatusState


@dataclasses.dataclass(frozen=True, slots=True)
class AnnounceEvent:
    text: str


@dataclasses.dataclass(frozen=True, slots=True)
class EnableEvent:
    """D-26, D-10: an observational notice that `enable` changed the disabled state. Emitted after the
    spec is on disk; the agent cannot veto or delay the command."""

    enabled: bool


@dataclasses.dataclass(frozen=True, slots=True)
class InreqEvent:
    rid: Rid
    final_status: InreqFinalStatus


@dataclasses.dataclass(frozen=True, slots=True)
class OutreqEvent:
    rid: Rid
    final_status: OutreqFinalStatus


@dataclasses.dataclass(frozen=True, slots=True)
class LogEvent:
    message: str


@dataclasses.dataclass(frozen=True, slots=True)
class IgnoredEvent:
    path: str
    reason: str


ActioEvent = (
    StatusEvent | AnnounceEvent | EnableEvent | InreqEvent | OutreqEvent | LogEvent | IgnoredEvent
)


@dataclasses.dataclass(frozen=True, slots=True)
class AgentView:
    """A peer as the callability rules leave it usable (*Callability rules*)."""

    id: AgentId
    folder: str
    spec: Spec
    status: Status
    health: Health
    commands: bool
    capabilities: Mapping[CapabilityName, Capability]


@dataclasses.dataclass(frozen=True, slots=True)
class DiscoveredAgent:
    """One agent folder as discovery read it; `status` is None when `status.json` is absent."""

    folder: str
    spec: Spec
    status: Status | None


@dataclasses.dataclass(frozen=True, slots=True)
class IgnoredFile:
    path: str
    reason: str


@dataclasses.dataclass(frozen=True, slots=True)
class ScanResult:
    agents: list[DiscoveredAgent]
    duplicates: list[str]
    ignored: list[IgnoredFile]


@dataclasses.dataclass(frozen=True, slots=True)
class IgnoredLine:
    line: int
    reason: str


@dataclasses.dataclass(frozen=True, slots=True)
class DiariumRead:
    lines: list[DiariumEntry]
    ignored: list[IgnoredLine]


@runtime_checkable
class SyncProvider(Protocol):
    """How the file layer makes a write durable on this storage (D-21)."""

    fsync: bool
    delay_ms: int

    def notify(self) -> None: ...

    async def flush(self) -> None: ...

    def close(self) -> None: ...


@dataclasses.dataclass(frozen=True, slots=True)
class AgentFolders:
    """The five folders of one agent inside the `.actio` root, all absolute (*Folder Layout*)."""

    root: str
    agent: str
    inbox: str
    forum: str
    nuntium: str


@runtime_checkable
class AgentContext(Protocol):
    """The internal seam the agent hands its receiver, requestor and publisher. Not public API.

    A private object built by `ActioAgent` satisfies it *structurally*: `ActioAgent` does not subclass
    it, because a class that subclasses a Protocol is abstract to `mypy` for every consumer and would
    make the seam's members part of the public API.
    """

    config: ActioConfig
    id: AgentId
    folders: AgentFolders
    sync: SyncProvider

    def now(self) -> float: ...

    def spec(self) -> Spec: ...

    def state(self) -> StatusState: ...

    def emit(self, event: ActioEvent) -> None: ...

    async def append_diarium(self, entry: DiariumEntry) -> None: ...


__all__ = [
    "ActioCallError",
    "ActioError",
    "ActioEvent",
    "ActioResultError",
    "AgentView",
    "AnnounceEvent",
    "CapabilityContext",
    "CapabilityHandler",
    "CommandContext",
    "CommandHandler",
    "DiariumRead",
    "DiscoveredAgent",
    "Health",
    "IgnoredEvent",
    "IgnoredFile",
    "IgnoredLine",
    "InreqEvent",
    "LogEvent",
    "OutreqEvent",
    "RequestOutcome",
    "ScanResult",
    "StatusEvent",
    "SyncProvider",
]
