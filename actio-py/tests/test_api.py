"""The public surface was frozen at M0: this test pins the names, the shapes and the signatures.

A work package that changes one of these names, one keyword-only marker or one dataclass field has to
stop and ask, and this test says so first.
"""

from __future__ import annotations

import asyncio
import dataclasses
import inspect
import os
import shutil
import tempfile
import typing
import unittest
from collections.abc import Callable
from pathlib import Path
from typing import Any, cast

import actio
from actio._types import AgentContext, AgentFolders

# The table of *Public API*, plus the protocol types the package exports.
REQUIRED = (
    # the agent and its API
    "ActioAgent",
    # functions
    "check_params",
    "load_config",
    "scan",
    "health",
    "read_diarium",
    # exceptions
    "ActioError",
    "ActioCallError",
    "ActioResultError",
    # results and views
    "AgentView",
    "ScanResult",
    "DiscoveredAgent",
    "IgnoredFile",
    "IgnoredLine",
    "DiariumRead",
    "RequestOutcome",
    "ActioConfig",
    "Health",
    "CapabilityContext",
    "CommandContext",
    "ActioEvent",
    "StatusEvent",
    "AnnounceEvent",
    "InreqEvent",
    "OutreqEvent",
    "LogEvent",
    "IgnoredEvent",
    # the protocol shapes of _protocol.py
    "ActioMeta",
    "Announce",
    "CancellationBody",
    "CancellationFile",
    "Capability",
    "CapabilityActio",
    "CapabilityStatusEntry",
    "ConfirmationBody",
    "ConfirmationFile",
    "DiariumEntry",
    "ErrorResult",
    "ExchangeRecord",
    "Header",
    "RequestFile",
    "RequestBody",
    "ResponseFile",
    "ResponseBody",
    "SecurityAttribute",
    "Spec",
    "Status",
    "StatusTask",
)

# The method names that table gives, on the class.
AGENT_METHODS = (
    "capability",
    "on_command",
    "on_event",
    "start",
    "stop",
    "wait_stopped",
    "agmen",
    "refresh",
    "request",
    "command",
    "fail",
    "diarium",
    "log",
)


def parameters_of(func: Any) -> list[str]:
    return [name for name in inspect.signature(func).parameters if name != "self"]


def keyword_only(func: Any) -> set[str]:
    return {
        name for name, p in inspect.signature(func).parameters.items() if p.kind is p.KEYWORD_ONLY
    }


def positional(func: Any) -> list[str]:
    return [
        name
        for name, p in inspect.signature(func).parameters.items()
        if p.kind is p.POSITIONAL_OR_KEYWORD and name != "self"
    ]


class SurfaceTest(unittest.TestCase):
    def test_all_is_unique_and_complete(self) -> None:
        """No duplicates. The order is by role, so the tuple reads like the table, not like a dictionary."""
        self.assertEqual(len(actio.__all__), len(set(actio.__all__)))

    def test_everything_advertised_exists(self) -> None:
        for name in actio.__all__:
            self.assertTrue(hasattr(actio, name), name)

    def test_nothing_public_is_unadvertised(self) -> None:
        """A name that reaches `actio.` without being in `__all__` is a public accident."""
        extra = {name for name in dir(actio) if not name.startswith("_")} - set(actio.__all__)
        self.assertEqual(extra, set())

    def test_the_frozen_names_are_present(self) -> None:
        for name in REQUIRED:
            if not hasattr(actio, name):
                self.fail(f"*Public API* names {name!r}, and it is not in the package")
        for name in AGENT_METHODS:
            if not callable(getattr(actio.ActioAgent, name, None)):
                self.fail(f"*Public API* names agent.{name}(), and it is not on ActioAgent")


class AgentSurfaceTest(unittest.TestCase):
    def test_the_constructor_is_keyword_only_and_frozen(self) -> None:
        self.assertEqual(
            parameters_of(actio.ActioAgent.__init__),
            [
                "id",
                "description",
                "accepts_commands_from",
                "namespaces",
                "depends",
                "wants",
                "info",
                "config",
            ],
        )
        self.assertEqual(
            keyword_only(actio.ActioAgent.__init__),
            {
                "id",
                "description",
                "accepts_commands_from",
                "namespaces",
                "depends",
                "wants",
                "info",
                "config",
            },
        )

    def test_the_method_names_of_the_table(self) -> None:
        for name in AGENT_METHODS:
            self.assertTrue(callable(getattr(actio.ActioAgent, name)), name)
        for name in (
            "start",
            "stop",
            "wait_stopped",
            "request",
            "command",
            "refresh",
            "fail",
            "diarium",
            "log",
            "__aenter__",
            "__aexit__",
        ):
            self.assertTrue(inspect.iscoroutinefunction(getattr(actio.ActioAgent, name)), name)

    def test_request_and_command_signatures(self) -> None:
        self.assertEqual(positional(actio.ActioAgent.request), ["dst", "name", "params"])
        self.assertEqual(
            keyword_only(actio.ActioAgent.request),
            {"timeout", "attachments", "on_attachments", "cancel"},
        )
        self.assertEqual(parameters_of(actio.ActioAgent.command), ["dst", "name", "params"])
        self.assertEqual(keyword_only(actio.ActioAgent.stop), {"force"})
        self.assertEqual(parameters_of(actio.ActioAgent.capability), ["capability", "handler"])
        self.assertEqual(parameters_of(actio.ActioAgent.on_command), ["name", "handler"])
        self.assertEqual(parameters_of(actio.ActioAgent.on_event), ["handler"])
        self.assertEqual(parameters_of(actio.ActioAgent.fail), ["message"])

    def test_the_agent_subclasses_nothing_and_exports_no_seam(self) -> None:
        """The seam the engines use is a private object, not a base class.

        A class that inherits a Protocol is abstract to a consumer's `mypy` — it inherits the Protocol's
        members as abstract — and would put `emit`, `sync`, `folders`, `config`, `id`, `now`, `spec`,
        `state` and `append_diarium` on the public surface, none of which the table names.
        """
        self.assertEqual(actio.ActioAgent.__bases__, (object,))
        seam = set(AgentContext.__annotations__) | {
            name for name in vars(AgentContext) if not name.startswith("_")
        }
        self.assertTrue(seam, "the seam has to have members for this to mean anything")
        for name in sorted(seam):
            self.assertFalse(hasattr(actio.ActioAgent, name), f"agent.{name} is not public API")

    def test_a_consumer_can_build_an_agent_and_use_both_registration_forms(self) -> None:
        """A consumer's own call sites, type-checked by `mypy` from here.

        `tests` is in mypy's files, so if a frozen signature could not be satisfied from outside — the
        way an abstract base class defeats it — this fails the type check rather than a review. Registering
        is a dict write: no folders, no config, no `start()`. The stub-era version of this test asked for
        `NotImplementedError`, which pinned the *stub* rather than the API and failed by construction the
        moment the module was implemented.
        """
        agent = actio.ActioAgent(id="echo", description="d", accepts_commands_from=["*"])
        cap: actio.Capability = {
            "name": "echo",
            "description": "Echo the text back",
            "parameters": {"type": "object", "properties": {"text": {"type": "string"}}},
            "actio": {"result": {"type": "object"}},
        }

        async def echo(params: Any, ctx: actio.CapabilityContext) -> Any:
            return params

        agent.capability(cap, echo)  # the call form

        upper: actio.Capability = {
            "name": "upper",
            "description": "Upper the text",
            "parameters": {"type": "object", "properties": {"text": {"type": "string"}}},
            "actio": {"result": {"type": "object"}},
        }

        @agent.capability(upper)  # the decorator form, as *Public API* shows it
        async def decorated(params: Any, ctx: actio.CapabilityContext) -> Any:
            return params

        async def plain(params: Any, ctx: actio.CapabilityContext) -> Any:
            return params

        # A decorator that wrapped the handler would replace what the caller wrote: `@` above and the
        # explicit application below must both leave the caller's own coroutine in hand.
        self.assertTrue(inspect.iscoroutinefunction(decorated))
        self.assertIs(agent.capability({**upper, "name": "lower"})(plain), plain)


class FunctionSurfaceTest(unittest.TestCase):
    def test_the_functions_of_the_table(self) -> None:
        self.assertTrue(inspect.iscoroutinefunction(actio.scan))
        self.assertTrue(inspect.iscoroutinefunction(actio.read_diarium))
        self.assertEqual(positional(actio.health), ["status", "now"])
        self.assertEqual(positional(actio.check_params), ["cap", "params"])

    def test_choosing_a_sync_provider_is_not_public(self) -> None:
        """A caller picks a provider with `ActioConfig.sync`, a string, as `actio-ts` does. Creating one is
        internal, so neither the factory nor its Protocol reaches `actio.`."""
        for name in ("create_sync_provider", "SyncProvider"):
            self.assertFalse(hasattr(actio, name), name)
            self.assertNotIn(name, actio.__all__)

    def test_load_config_takes_the_env_and_every_field(self) -> None:
        names = set(inspect.signature(actio.load_config).parameters)
        self.assertEqual(
            names,
            {
                "env",
                "root",
                "sync",
                "heartbeat_interval",
                "confirm_timeout",
                "cancel_wait_timeout",
                "announce_delay",
                "nuntium_debounce",
                "stop_grace",
                "clock",
            },
        )
        self.assertEqual(keyword_only(actio.load_config), names)


class ShapeTest(unittest.TestCase):
    def test_health_is_the_four_states_or_none(self) -> None:
        self.assertEqual(
            set(typing.get_args(typing.get_args(actio.Health)[0])),
            {"healthy", "online", "degraded", "zombie"},
        )
        self.assertIn(type(None), typing.get_args(actio.Health))

    def test_request_outcome(self) -> None:
        fields = [f.name for f in dataclasses.fields(actio.RequestOutcome)]
        self.assertEqual(fields, ["final_status", "response", "attachments", "attachments_error"])
        self.assertEqual(
            set(typing.get_args(typing.get_type_hints(actio.RequestOutcome)["final_status"])),
            {"confirmed", "cancelled", "abandoned"},
        )

    def test_the_dataclasses_of_the_table(self) -> None:
        expected = {
            actio.AgentView: [
                "id",
                "folder",
                "spec",
                "status",
                "health",
                "commands",
                "capabilities",
            ],
            actio.ScanResult: ["agents", "duplicates", "ignored"],
            actio.DiscoveredAgent: ["folder", "spec", "status"],
            actio.IgnoredFile: ["path", "reason"],
            actio.DiariumRead: ["lines", "ignored"],
            actio.IgnoredLine: ["line", "reason"],
            AgentFolders: ["root", "agent", "inbox", "forum", "nuntium"],
        }
        for cls, fields in expected.items():
            self.assertEqual([f.name for f in dataclasses.fields(cls)], fields, cls.__name__)
            self.assertTrue(dataclasses.is_dataclass(cls), cls.__name__)

    def test_events_are_frozen_dataclasses_with_slots(self) -> None:
        expected = {
            actio.StatusEvent: ["state"],
            actio.AnnounceEvent: ["text"],
            actio.InreqEvent: ["rid", "final_status"],
            actio.OutreqEvent: ["rid", "final_status"],
            actio.LogEvent: ["message"],
            actio.IgnoredEvent: ["path", "reason"],
        }
        for cls, fields in expected.items():
            self.assertEqual([f.name for f in dataclasses.fields(cls)], fields, cls.__name__)
            self.assertIn("__slots__", cls.__dict__, cls.__name__)
            factory: Any = cls  # the dict is heterogeneous; mypy cannot call each class itself
            made = factory(*[None] * len(fields))
            with self.assertRaises(dataclasses.FrozenInstanceError):
                setattr(made, fields[0], "changed")
        self.assertEqual(
            set(typing.get_args(actio.ActioEvent)),
            set(expected),
        )

    def test_the_contexts_are_protocols_with_the_named_members(self) -> None:
        """The members a handler may rely on; a Protocol states them as annotations or methods."""
        for cls, members in (
            (
                actio.CapabilityContext,
                [
                    "rid",
                    "src",
                    "cancelled",
                    "attachments",
                    "attachment_paths",
                    "publish_attachment",
                ],
            ),
            (actio.CommandContext, ["rid", "src"]),
        ):
            hints = typing.get_type_hints(cls)
            for name in members:
                if name not in hints and not callable(getattr(cls, name, None)):
                    self.fail(f"{cls.__name__} does not state {name}")

    def test_a_handler_context_satisfies_the_protocol(self) -> None:
        class Ctx:
            def __init__(self) -> None:
                self.rid = "01HZY000000000000000000000"
                self.src = "peer"
                self.cancelled = asyncio.Event()
                self.attachments: list[str] = []
                self.attachment_paths: list[str] = []

            async def publish_attachment(self, item: object) -> str:
                return "a-name"

        self.assertIsInstance(Ctx(), actio.CapabilityContext)


class ExceptionTest(unittest.TestCase):
    def test_actio_error_enforces_the_protocol_codes(self) -> None:
        for code in (0, 3, 999):
            with self.assertRaises(ValueError):
                actio.ActioError(code, "no")
        error = actio.ActioError(1000, "refused", {"why": "policy"})
        self.assertEqual(error.code, 1000)
        self.assertEqual(error.details, {"why": "policy"})
        self.assertEqual(str(error), "refused")

    def test_call_error_carries_its_three_parts(self) -> None:
        error = actio.ActioCallError("beta", "echo", "no shared namespace")
        self.assertEqual(
            (error.dst, error.name, error.reason), ("beta", "echo", "no shared namespace")
        )
        self.assertEqual(str(error), "cannot call beta/echo: no shared namespace")

    def test_result_error_carries_the_response(self) -> None:
        response = {"result": {"nope": 1}}
        error = actio.ActioResultError("the result failed the schema", response)  # type: ignore[arg-type]
        self.assertIs(error.response, response)


class OutsideConsumerTest(unittest.IsolatedAsyncioTestCase):
    """*Public API* from the outside: a user who imports only `actio` drives real exchanges
    between two live agents. A row that needs a name besides `actio.*` here is an incomplete API:
    stop and say so, never reach past the surface."""

    BOUND = 15.0  # every wait in this class, named

    @staticmethod
    def _agent(
        root: Path, agent_id: str, *, accepts: list[str], config: actio.ActioConfig
    ) -> actio.ActioAgent:
        return actio.ActioAgent(
            id=agent_id,
            description=agent_id,
            accepts_commands_from=accepts,
            config=config,
        )

    async def _until(self, what: str, pred: Callable[[], bool]) -> None:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.BOUND
        while not pred():
            if loop.time() > deadline:
                self.fail(f"the row gave up waiting for: {what}")
            await asyncio.sleep(0.05)

    async def test_an_outside_consumer_sends_and_reads_three_attachment_items(self) -> None:
        """D-25 (T1) through the public surface: the three item kinds — a bare path, a data item,
        an async callable — land at `forum/<rid>.req/<name>`, the request's envelope lists them,
        the handler reads them back through its context's paths, the source file survives the
        copy, and the forum's files and folder are gone once the outcome resolves."""
        root = Path(tempfile.mkdtemp(prefix="actio-api-"))
        self.addCleanup(shutil.rmtree, root, True)
        config = actio.load_config(root=str(root), sync="none")
        readatt: dict[str, Any] = {
            "name": "readatt",
            "description": "reads its attachments",
            "parameters": {"type": "object", "properties": {}},
            "actio": {
                "result": {
                    "type": "object",
                    "properties": {"contents": {"type": "array", "items": {"type": "string"}}},
                    "required": ["contents"],
                }
            },
        }

        async def readatt_handler(params: Any, ctx: actio.CapabilityContext) -> dict[str, Any]:
            await asyncio.sleep(0.3)  # keep the B1-to-B5 window open for the row
            return {"contents": [Path(p).read_bytes().hex() for p in ctx.attachment_paths]}

        beta = self._agent(root, "beta", accepts=["alpha"], config=config)
        beta.capability(cast("actio.Capability", readatt), readatt_handler)
        alpha = self._agent(root, "alpha", accepts=[], config=config)
        self.addAsyncCleanup(beta.stop)
        self.addAsyncCleanup(alpha.stop)
        await asyncio.wait_for(beta.start(), self.BOUND)
        await asyncio.wait_for(alpha.start(), self.BOUND)
        await self._until("alpha's view to gain beta", lambda: "beta" in alpha.agmen())

        a, b, c = b"one", b"two", b"three"
        src = root / "alpha" / "f1.bin"
        src.parent.mkdir(parents=True, exist_ok=True)
        src.write_bytes(a)

        async def gen() -> bytes:
            return c

        items: list[actio.Attachment | str] = [
            str(src),
            actio.Attachment(name="f2.bin", data=b),
            actio.Attachment(name="f3.bin", data=gen),
        ]
        call = asyncio.create_task(
            alpha.request(
                "beta",
                "readatt",
                {},
                attachments=items,
            )
        )
        inbox = root / "beta" / "inbox"
        await self._until(
            "the request file in beta's inbox",
            lambda: any(n.endswith(".json") and n.count(".") == 1 for n in os.listdir(inbox)),
        )
        rid = next(
            n[: -len(".json")]
            for n in os.listdir(inbox)
            if n.endswith(".json") and n.count(".") == 1
        )
        req_dir = root / "forum" / f"{rid}.req"
        await self._until(
            "the three items in the forum under the rid folder",
            lambda: all((req_dir / n).exists() for n in ("f1.bin", "f2.bin", "f3.bin")),
        )
        out = await asyncio.wait_for(call, self.BOUND)
        self.assertEqual(out.final_status, "confirmed")
        result = cast("dict[str, Any]", cast("dict[str, Any]", out.response)["result"])
        self.assertEqual(result["contents"], [a.hex(), b.hex(), c.hex()])
        # the wire, read through the public diarium reader: the envelope lists the forum names
        sent = await actio.read_diarium(str(root / "alpha"))
        reqs = [
            cast("dict[str, Any]", e["event_data"])["req"]["request"]
            for e in sent.lines
            if e["event"] == "outreq"
        ]
        self.assertEqual(
            reqs[0]["attachments"],
            [f"{rid}.req/f1.bin", f"{rid}.req/f2.bin", f"{rid}.req/f3.bin"],
        )
        self.assertFalse(
            req_dir.exists(), "the <rid>.req folder is removed once the outcome resolves"
        )
        self.assertTrue(src.exists(), "the source file survives the copy")

    async def test_the_callback_fires_once_with_the_response_paths_before_the_confirmation(
        self,
    ) -> None:
        """D-25 (T7) through the public surface: `on_attachments` fires exactly once, with
        the captured response's attachment paths (A7's list, as forum paths), and strictly
        before the confirmation is written (A2) — the con file is not in the destination's
        inbox when the callback runs, and the confirmation is in the diarium record once
        the outcome resolves."""
        root = Path(tempfile.mkdtemp(prefix="actio-api-"))
        self.addCleanup(shutil.rmtree, root, True)
        config = actio.load_config(root=str(root), sync="none")
        pub2: dict[str, Any] = {
            "name": "pub2",
            "description": "publishes two answer files",
            "parameters": {"type": "object", "properties": {}},
            "actio": {
                "result": {
                    "type": "object",
                    "properties": {"ok": {"type": "boolean"}},
                    "required": ["ok"],
                }
            },
        }

        released = asyncio.Event()

        async def pub2_handler(params: Any, ctx: actio.CapabilityContext) -> dict[str, Any]:
            await ctx.publish_attachment(actio.Attachment(name="out/a.txt", data=b"A"))
            await ctx.publish_attachment(actio.Attachment(name="out/b.txt", data=b"B"))
            await released.wait()  # park: the request file stays until the row reads it
            return {"ok": True}

        beta = self._agent(root, "beta", accepts=["alpha"], config=config)
        beta.capability(cast("actio.Capability", pub2), pub2_handler)
        alpha = self._agent(root, "alpha", accepts=[], config=config)
        self.addAsyncCleanup(beta.stop)
        self.addAsyncCleanup(alpha.stop)
        await asyncio.wait_for(beta.start(), self.BOUND)
        await asyncio.wait_for(alpha.start(), self.BOUND)
        await self._until("alpha's view to gain beta", lambda: "beta" in alpha.agmen())

        rid_box: list[str] = []
        calls: list[tuple[list[str], bool]] = []

        async def cb(paths: list[str], info: actio.AttachmentsInfo) -> None:
            con = root / "beta" / "inbox" / f"{rid_box[0]}.con.json"
            calls.append((list(paths), con.exists()))

        call = asyncio.create_task(alpha.request("beta", "pub2", {}, on_attachments=cb))
        inbox = root / "beta" / "inbox"
        await self._until(
            "the request file in beta's inbox",
            lambda: any(n.endswith(".json") and n.count(".") == 1 for n in os.listdir(inbox)),
        )
        rid = next(
            n[: -len(".json")]
            for n in os.listdir(inbox)
            if n.endswith(".json") and n.count(".") == 1
        )
        rid_box.append(rid)
        released.set()  # the request file is read; the response may go
        out = await asyncio.wait_for(call, self.BOUND)
        self.assertEqual(out.final_status, "confirmed")
        self.assertEqual(out.attachments, [f"{rid}.res/out/a.txt", f"{rid}.res/out/b.txt"])
        self.assertEqual(len(calls), 1, "the callback fires once, not per attachment")
        paths, con_at_cb = calls[0]
        self.assertEqual(
            paths,
            [str(root / "forum" / n) for n in out.attachments],
            "the callback gets the response's attachment paths, in order",
        )
        self.assertFalse(con_at_cb, "the confirmation is not written when the callback runs")
        sent = await actio.read_diarium(str(root / "alpha"))
        finals = [
            e
            for e in sent.lines
            if e["event"] == "outreq"
            and cast("dict[str, Any]", e["event_data"])["req"]["rid"] == rid
        ]
        self.assertEqual(len(finals), 1, "the exchange's outreq line is down")
        record = cast("dict[str, Any]", finals[0]["event_data"])
        self.assertEqual(record["final_status"], "confirmed")
        self.assertIsNotNone(record["con"], "the confirmation is written, after the callback")

    async def test_copy_attachments_to_keeps_the_files_beyond_the_cleanup(self) -> None:
        """D-25 (T16) through the public surface: `copy_attachments_to`'s ready callback
        (A8) copies each attachment to the user's directory; the cleanup takes the
        forum's files and the `<rid>.res/` folder, and the copies survive."""
        root = Path(tempfile.mkdtemp(prefix="actio-api-"))
        self.addCleanup(shutil.rmtree, root, True)
        config = actio.load_config(root=str(root), sync="none")
        pub2: dict[str, Any] = {
            "name": "pub2",
            "description": "publishes two answer files",
            "parameters": {"type": "object", "properties": {}},
            "actio": {
                "result": {
                    "type": "object",
                    "properties": {"ok": {"type": "boolean"}},
                    "required": ["ok"],
                }
            },
        }

        released = asyncio.Event()

        async def pub2_handler(params: Any, ctx: actio.CapabilityContext) -> dict[str, Any]:
            await ctx.publish_attachment(actio.Attachment(name="out/a.txt", data=b"A"))
            await ctx.publish_attachment(actio.Attachment(name="out/b.txt", data=b"B"))
            await released.wait()  # park: the request file stays until the row reads it
            return {"ok": True}

        beta = self._agent(root, "beta", accepts=["alpha"], config=config)
        beta.capability(cast("actio.Capability", pub2), pub2_handler)
        alpha = self._agent(root, "alpha", accepts=[], config=config)
        self.addAsyncCleanup(beta.stop)
        self.addAsyncCleanup(alpha.stop)
        await asyncio.wait_for(beta.start(), self.BOUND)
        await asyncio.wait_for(alpha.start(), self.BOUND)
        await self._until("alpha's view to gain beta", lambda: "beta" in alpha.agmen())

        keep = root / "keep"
        call = asyncio.create_task(
            alpha.request("beta", "pub2", {}, on_attachments=actio.copy_attachments_to(keep))
        )
        inbox = root / "beta" / "inbox"
        await self._until(
            "the request file in beta's inbox",
            lambda: any(n.endswith(".json") and n.count(".") == 1 for n in os.listdir(inbox)),
        )
        rid = next(
            n[: -len(".json")]
            for n in os.listdir(inbox)
            if n.endswith(".json") and n.count(".") == 1
        )
        released.set()  # the request file is read; the response may go
        out = await asyncio.wait_for(call, self.BOUND)
        self.assertEqual(out.final_status, "confirmed")
        await self._until(
            "the forum's published folder to leave",
            lambda: not (root / "forum" / f"{rid}.res").exists(),
        )
        for name, data in (("out/a.txt", b"A"), ("out/b.txt", b"B")):
            copy = keep / rid / f"{rid}.res" / name
            self.assertTrue(copy.exists(), f"the copy {name!r} survives the cleanup")
            self.assertEqual(copy.read_bytes(), data, f"the copy {name!r} is the file's bytes")


if __name__ == "__main__":
    unittest.main()
