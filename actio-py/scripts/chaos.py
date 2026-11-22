"""The chaos run: a stress driver for the outbound lane under adversarial timing.

Two live agents in one temp tree (alpha calls beta's `work`, an attachment both ways, as D-25
allows). Every round starts one request and, at a seeded random moment, applies one of:

- `cancel`: the caller's task is cancelled (the exchange ends in the background, D-18);
- `restart`: beta is restarted mid-request through the real `restart` command (D-10);
- `inbox`: beta's inbox folder is removed mid-request (D-22: alpha abandons its exchanges there
  and stays up; beta loses its own inbox and fails, and is stopped and started again).

After every round the run checks that every exchange still ended in a valid final status and that
nothing leaked: the caller's outcome is an outcome (or the caller's own cancellation, or — inbox
only — the B1 refusal when the write lost the race with the removal), alpha's diarium has one
settled `outreq` line per exchange that reached the peer, each with a valid final status, beta's
inbox is empty again (every envelope archived), and no `<rid>.req/` or `<rid>.res/` folder of the
settled exchanges is left in the forum. After the final stop both agents are `inactive`, nothing of
ours is still armed (task or thread), both inboxes and the forum are empty.

Run from `actio-py/` (outside the unit suite; see internals "Testing rules"):

    uv run python scripts/chaos.py [--seed N] [--rounds N] [--duration S]

The seed is fixed by default, so a failing run reproduces. Every wait is bounded; a round that
cannot settle inside its bound fails the run. Exit 0 when every round passed, 1 otherwise.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import random
import shutil
import sys
import tempfile
import threading
import time
from collections import Counter
from pathlib import Path
from typing import Any

from actio import ActioAgent, RequestOutcome, load_config
from actio._attachments import Attachment

OBJ = {"type": "object"}
VALID_OUT = ("confirmed", "cancelled", "abandoned")  # a settled request's final statuses
VALID_IN = ("confirmed", "cancelled", "completed")  # the receiver's archive statuses

# Bounds: a failure, never a timing expectation. The inbox round waits out the watcher's audit.
SETTLE_BOUND = 25.0
RESTART_BOUND = 15.0
STOP_BOUND = 30.0


def cap(name: str, **extra: Any) -> dict[str, Any]:
    return {
        "name": name,
        "description": name,
        "parameters": {"type": "object"},
        "actio": {"result": {"type": "object"}, **extra},
    }


def config(root: str, **kw: Any) -> Any:
    base = dict(
        root=root,
        env={},
        sync="none",
        heartbeat_interval=0.2,
        confirm_timeout=2.0,
        cancel_wait_timeout=0.5,
        announce_delay=0.01,
        nuntium_debounce=0.05,
        stop_grace=0.5,
    )
    base.update(kw)
    return load_config(**base)


def ours() -> tuple[set[asyncio.Task[Any]], set[threading.Thread]]:
    """The tasks and threads of ours still armed: everything but the caller and the runtime pools."""
    me = asyncio.current_task()
    return (
        {t for t in asyncio.all_tasks() if t is not me},
        # asyncio's and the file layer's pooled workers are the runtime's, not leftovers
        {t for t in threading.enumerate() if not t.name.startswith(("asyncio_", "actio-io_"))},
    )


def diarium(root: Path, agent: str) -> list[dict[str, Any]]:
    p = root / agent / "diarium.jsonl"
    if not p.exists():
        return []
    return [json.loads(line) for line in p.read_text(encoding="utf-8").splitlines() if line]


def status_on_disk(root: Path, agent: str) -> str | None:
    p = root / agent / "status.json"
    return json.loads(p.read_text(encoding="utf-8"))["status"] if p.exists() else None


class Chaos:
    """alpha (the caller) and beta (the server), one round at a time, with the ledger checks."""

    def __init__(self, root: Path, rounds: random.Random, handler: random.Random) -> None:
        self.root = root
        # Two generators derived from the seed, so the draws do not depend on each other's timing:
        # the handler's sleeps take a draw only when the handler runs, and the round actions take
        # theirs in order. A seed fixes the round sequence regardless of how fast the exchanges go.
        self.rounds = rounds
        self.handler = handler
        self.src = root / "att-src.txt"
        self.src.write_text("request bytes", encoding="utf-8")
        self.tally: Counter[str] = Counter()
        self.settled = 0  # settled `outreq` lines so far
        self.planned: list[str] = []  # the round actions, in draw order
        self.alpha = ActioAgent(
            id="alpha",
            description="caller",
            accepts_commands_from=["alpha", "beta"],
            config=config(str(root)),
        )
        self.beta = ActioAgent(
            id="beta",
            description="server",
            accepts_commands_from=["alpha", "beta"],
            config=config(str(root)),
        )

    async def start(self) -> None:
        @self.beta.capability(cap("work"))
        async def work(params: Any, ctx: Any) -> Any:
            await ctx.publish_attachment(Attachment(name="out.txt", data=b"result bytes"))
            await asyncio.sleep(self.handler.uniform(0.1, 0.4))  # a work window the actions can land in
            return {"ok": True}
            return {"ok": True}

        await self.beta.start()
        await self.alpha.start()
        try:
            async with asyncio.timeout(STOP_BOUND):
                while "beta" not in await self.alpha.refresh():
                    await asyncio.sleep(0.02)
        except TimeoutError as err:
            raise AssertionError("alpha never saw beta") from err

    async def stop(self) -> None:
        await asyncio.wait_for(asyncio.gather(self.alpha.stop(), self.beta.stop()), STOP_BOUND)

    # -- the diarium ledger ---------------------------------------------------------

    def outreq_lines(self) -> list[dict[str, Any]]:
        return [line for line in diarium(self.root, "alpha") if line["event"] == "outreq"]

    def settled_lines(self) -> list[dict[str, Any]]:
        """The settled `outreq` lines (a restart command adds a `sent` line of its own)."""
        return [line for line in self.outreq_lines() if line["event_data"]["final_status"] in VALID_OUT]

    # -- one round ------------------------------------------------------------------

    async def round(self, index: int) -> str:
        """One request, one action, the settle, the ledger checks. Returns the action's name."""
        action = self.rounds.choice(("cancel", "restart", "inbox"))
        self.planned.append(action)
        before = self.settled
        beta_inbox = self.root / "beta" / "inbox"
        task = asyncio.create_task(
            self.alpha.request("beta", "work", {}, timeout=3.0, attachments=[str(self.src)])
        )
        await asyncio.sleep(
            self.rounds.uniform(0.05, 0.35) if action == "inbox" else self.rounds.uniform(0.0, 0.35)
        )
        reached_peer = beta_inbox.exists() and any(beta_inbox.iterdir())
        if action == "cancel":
            task.cancel()
        elif action == "restart":
            await asyncio.wait_for(
                self.alpha.command("beta", "restart", {"force": False, "delay": 0}), RESTART_BOUND
            )
        else:
            shutil.rmtree(beta_inbox)  # D-22, both sides, at once
        # The caller resolves however the action ended: an outcome, the caller's own cancellation,
        # or (inbox only) the B1 refusal when the write lost the race with the removal.
        try:
            outcome: Any = await asyncio.wait_for(asyncio.shield(task), SETTLE_BOUND)
        except asyncio.CancelledError:
            if action != "cancel":
                raise
            outcome = "cancelled"
        except OSError:
            if action != "inbox" or reached_peer:
                raise
            outcome = "refused"
        if isinstance(outcome, RequestOutcome):
            if outcome.final_status not in VALID_OUT:
                raise AssertionError(f"round {index}: invalid final status {outcome.final_status!r}")
            self.tally[f"caller saw {outcome.final_status}"] += 1
        else:
            self.tally[f"caller saw {outcome}"] += 1
        await self.settle(action, index)
        self.check_ledger(index, before, reached_peer)
        return action

    async def settle(self, action: str, index: int) -> None:
        """Wait, bounded, for the round to be over: alpha's line is down, and — unless the inbox is
        the thing that was removed — beta's inbox is empty (every envelope archived)."""
        beta_inbox = self.root / "beta" / "inbox"
        target = self.settled + 1

        def settled_now() -> bool:
            if len(self.settled_lines()) < target:
                return False
            return not (action != "inbox" and beta_inbox.exists() and any(beta_inbox.iterdir()))

        try:
            async with asyncio.timeout(SETTLE_BOUND):
                while not settled_now():
                    await asyncio.sleep(0.05)
        except TimeoutError as err:
            raise AssertionError(f"round {index} ({action}) did not settle in its bound") from err
        self.settled = len(self.settled_lines())
        if action == "inbox":
            # beta lost its own inbox and failed (D-22); rebuild the folder and bring it back. The
            # folder may already be there again (beta's own restart of the round, or a write that
            # raced the removal): the recovery ensures it, it does not own it.
            beta_inbox.mkdir(parents=True, exist_ok=True)
            await asyncio.wait_for(self.beta.stop(), STOP_BOUND)
            await asyncio.wait_for(self.beta.start(), RESTART_BOUND)
            try:
                async with asyncio.timeout(RESTART_BOUND):
                    while "beta" not in await self.alpha.refresh():
                        await asyncio.sleep(0.05)
            except TimeoutError as err:
                raise AssertionError(f"round {index}: alpha never saw the restarted beta") from err
        try:
            async with asyncio.timeout(RESTART_BOUND):
                while status_on_disk(self.root, "beta") != "idle":
                    await asyncio.sleep(0.05)
        except TimeoutError as err:
            raise AssertionError(f"round {index}: beta is not idle after the settle") from err

    def check_ledger(self, index: int, before: int, reached_peer: bool) -> None:
        """Every exchange that reached the peer owes one settled `outreq` line with a valid status;
        no forum folder of the settled exchanges is left behind."""
        lines = self.settled_lines()
        if reached_peer and len(lines) != before + 1:
            raise AssertionError(
                f"round {index}: {len(lines) - before} settled lines for the round's exchange, want 1"
            )
        for line in lines:
            status = line["event_data"]["final_status"]
            if status not in VALID_OUT:
                raise AssertionError(f"round {index}: invalid outreq final status {status!r}")
            rid = str(line["event_data"]["req"]["rid"])
            for kind in ("req", "res"):
                if (self.root / "forum" / f"{rid}.{kind}").exists():
                    raise AssertionError(f"round {index}: forum/{rid}.{kind} is still there")


async def run(args: argparse.Namespace) -> int:
    started = time.monotonic()
    rng = random.Random(args.seed)
    rounds = random.Random(args.seed)
    handler = random.Random(args.seed ^ 0x5EED)
    root = Path(tempfile.mkdtemp(prefix="actio-chaos-"))
    tasks0, threads0 = ours()
    chaos = Chaos(root, rounds, handler)
    actions: list[str] = []  # the round actions, in draw order: two runs of one seed match
    try:
        await asyncio.wait_for(chaos.start(), STOP_BOUND)
        for index in range(1, args.rounds + 1):
            if time.monotonic() - started > args.duration:
                break
            actions.append(await chaos.round(index))
            print(f"round {index}: {actions[-1]}")  # the draw order: two runs of one seed match
        # The final stop: both agents inactive, and nothing of ours still armed.
        await chaos.stop()
        await asyncio.sleep(0.05)
        for agent in ("alpha", "beta"):
            if status_on_disk(root, agent) != "inactive":
                raise AssertionError(f"{agent} is not inactive after the final stop")
            if any((root / agent / "inbox").iterdir()):
                raise AssertionError(f"{agent}'s inbox is not empty after the final stop")
        if any((root / "forum").iterdir()):
            raise AssertionError("the forum is not empty after the final stop")
        for line in chaos.settled_lines():
            if line["event_data"]["final_status"] not in VALID_OUT:
                raise AssertionError("an invalid final status survived to the end")
        for line in (line for line in diarium(root, "beta") if line["event"] == "inreq"):
            if line["event_data"]["final_status"] not in VALID_IN:
                raise AssertionError("an invalid archive status survived to the end")
        tasks1, threads1 = ours()
        left = sorted(t.get_name() for t in tasks1 - tasks0) + sorted(
            t.name for t in threads1 - threads0
        )
        if left:
            raise AssertionError(f"still armed after the final stop: {left}")
    finally:
        with contextlib.suppress(BaseException):
            await asyncio.wait_for(chaos.stop(), STOP_BOUND)
        shutil.rmtree(root, ignore_errors=True)
    kinds = Counter(actions)
    print(f"rounds: {len(actions)} (duration {time.monotonic() - started:.1f}s of {args.duration:.0f}s)")
    print("actions: " + "; ".join(f"{k}: {v}" for k, v in sorted(kinds.items())))
    print("caller saw: " + "; ".join(f"{k}: {v}" for k, v in sorted(chaos.tally.items())))
    print("PASS")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--seed", type=int, default=20261121, help="the rng seed (fixed by default)")
    parser.add_argument("--rounds", type=int, default=40, help="the round cap")
    parser.add_argument("--duration", type=float, default=120.0, help="the wall-clock cap in seconds")
    args = parser.parse_args()
    try:
        return asyncio.run(run(args))
    except (AssertionError, TimeoutError, OSError) as err:
        print(f"FAIL: {err}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
