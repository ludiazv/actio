// Team against a real peer ActioAgent in a temporary actio root: what a command from the team does
// to this agent (D-27). Everything asserted is observable — the listener's calls, `running()`,
// `spec.json`, `status.json`, the peer's error — never a private field.
import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after, test } from "node:test";
import { ActioAgent, ActioCallError } from "actio-ts";
import type { Config } from "../src/config.js";
import { History } from "../src/history.js";
import { Team, type TeamChange } from "../src/team.js";

/** One actio root for the file; every pair uses its own agent ids and closes when its test ends. */
const ROOT = mkdtempSync(join(tmpdir(), "pi-actio-team-"));

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

/** The bound of every wait here; a bound that fires fails the test, it is never retried. */
const WAIT_MS = 5_000;

/** Polls `done` every 100 ms up to `bound`; false when the bound fires. */
async function waitUntil(done: () => boolean | Promise<boolean>, bound = WAIT_MS): Promise<boolean> {
  const until = Date.now() + bound;
  for (;;) {
    if (await done()) return true;
    if (Date.now() >= until) return false;
    await sleep(100);
  }
}

/** The agent's own `spec.json`, as a peer reads it. */
function specOf(id: string): { accepts_commands_from: string[]; disabled?: boolean } {
  return JSON.parse(readFileSync(join(ROOT, id, "spec.json"), "utf8"));
}

/** The agent's own `status.json`. */
function statusOf(id: string): { status: string } {
  return JSON.parse(readFileSync(join(ROOT, id, "status.json"), "utf8"));
}

/** A `Config` for a `Team` in this file's root (D-5: `actioDir` is the root). */
function teamConfig(id: string, acceptCommands: string[]): Config {
  return {
    agentId: id,
    actioDir: ROOT,
    exposePrompt: false,
    acceptPrompt: [],
    acceptCommands,
    disabled: false,
    json: false,
    reportActivity: false,
    cleanContext: true,
  };
}

/** Everything still running, for the file's `after`, which stops it even after a failed test. */
const open: { stop(): Promise<void> }[] = [];

after(async () => {
  for (const agent of open) {
    try {
      await agent.stop();
    } catch {
      // Teardown never decides the verdict.
    }
  }
  rmSync(ROOT, { recursive: true, force: true });
});

/**
 * A started `Team` and a started peer that may command it, both in this file's root, with the
 * listener's calls recorded. `nobody: true` leaves `acceptCommands` at its default `[]` (D-27);
 * `extra` adds ids to the list.
 */
async function makePair(prefix: string, options: { extra?: string[]; nobody?: boolean } = {}) {
  const teamId = `${prefix}-pi`;
  const peerId = `${prefix}-peer`;
  const acceptCommands = options.nobody ? [] : [peerId, ...(options.extra ?? [])];
  const changes: TeamChange[] = [];
  const team = new Team(teamConfig(teamId, acceptCommands), ROOT, new History());
  team.onChange((change) => changes.push(change));
  open.push({ stop: () => team.stop() });
  await team.start();
  const peer = new ActioAgent({
    id: peerId,
    description: "the team peer",
    acceptsCommandsFrom: [],
    config: { root: ROOT },
  });
  open.push({ stop: () => peer.stop({ force: true }) });
  await peer.start();
  if (!options.nobody) {
    // A peer can only command an agent it sees: with its id listed, discovery rule 6 keeps the pi
    // agent in the view although it publishes no capabilities.
    assert.ok(
      await waitUntil(async () => (await peer.refresh()).has(teamId)),
      `the peer never saw ${teamId} in its view`,
    );
  }
  return { team, peer, changes, teamId, peerId, close: () => stopAll(team, peer) };
}

/** The lines of the agent's own `diarium.jsonl`; 0 before the file exists. */
function diariumLines(id: string): number {
  try {
    return readFileSync(join(ROOT, id, "diarium.jsonl"), "utf8").split("\n").filter((l) => l !== "").length;
  } catch {
    return 0;
  }
}

/**
 * Waits for a restarted agent to finish starting before the test closes it. actio-ts arms the inbox
 * watcher as the last step of a start, so a `ping` it takes means the start is over and `stop()`
 * can tear down everything the start armed — a `stop()` that lands inside a restart's start phase
 * leaves the heartbeat of the new run running. A `ping` republishes but never changes state, so it
 * adds nothing to the listener.
 */
async function settleStart(teamId: string, peer: ActioAgent): Promise<boolean> {
  const started = diariumLines(teamId);
  // The start's own announce line (its step 6) lands `announceDelay` after the status.
  if (!(await waitUntil(() => diariumLines(teamId) > started))) return false;
  const announced = diariumLines(teamId);
  // Only an armed inbox watcher can take the command.
  await peer.command(teamId, "ping");
  return waitUntil(() => diariumLines(teamId) > announced);
}

async function stopAll(team: Team, peer: ActioAgent): Promise<void> {
  try {
    await team.stop();
  } catch {
    // Teardown never decides the verdict.
  }
  try {
    await peer.stop({ force: true });
  } catch {
    // idem
  }
}

test("the published spec lists the configured acceptCommands (D-27)", async () => {
  const h = await makePair("list", { extra: ["other-agent"] });
  try {
    assert.deepEqual(specOf(h.teamId).accepts_commands_from, [h.peerId, "other-agent"]);
    const view = (await h.peer.refresh()).get(h.teamId);
    assert.deepEqual(view?.spec.accepts_commands_from, [h.peerId, "other-agent"]);
  } finally {
    await h.close();
  }
});

test("a team enable false then true: the listener gets disabled then enabled, once each, and spec.json follows (D-27)", async () => {
  const h = await makePair("enable");
  try {
    await h.peer.command(h.teamId, "enable", { enabled: false });
    assert.ok(await waitUntil(() => h.changes.includes("disabled")), "no `disabled` reached the listener");
    assert.equal(specOf(h.teamId).disabled, true, "spec.json did not take the disabled flag");
    await h.peer.command(h.teamId, "enable", { enabled: true });
    assert.ok(await waitUntil(() => h.changes.includes("enabled")), "no `enabled` reached the listener");
    assert.equal(specOf(h.teamId).disabled, false, "spec.json kept the disabled flag");
    assert.deepEqual(h.changes, ["disabled", "enabled"]);
  } finally {
    await h.close();
  }
});

test("a team stop: running() becomes false and the listener gets stopped once (D-27)", async () => {
  const h = await makePair("stop");
  try {
    assert.equal(h.team.running(), true, "running() was false before the command");
    await h.peer.command(h.teamId, "stop", { force: true });
    assert.ok(await waitUntil(() => !h.team.running()), "running() stayed true after a team stop");
    assert.deepEqual(h.changes, ["stopped"]);
  } finally {
    await h.close();
  }
});

test("a team restart with a short delay: stopped then restarted, and running() is true after (D-27)", async () => {
  const h = await makePair("restart");
  try {
    await h.peer.command(h.teamId, "restart", { delay: 0.2 });
    assert.ok(await waitUntil(() => h.changes.includes("stopped")), "the restart's stop never reached the listener");
    assert.equal(h.team.running(), false, "running() stayed true through the restart's stop");
    assert.ok(await waitUntil(() => h.changes.includes("restarted")), "the restart never came back");
    assert.equal(h.team.running(), true, "running() stayed false after the restart");
    assert.ok(await settleStart(h.teamId, h.peer), "the restarted agent never answered a ping");
    assert.deepEqual(h.changes, ["stopped", "restarted"]);
  } finally {
    await h.close();
  }
});

test("a team stop inside a restart's delay keeps the agent down: nothing follows the stop (D-27, actio-ts D-10)", async () => {
  const h = await makePair("late");
  try {
    await h.peer.command(h.teamId, "restart", { delay: 1.5 });
    assert.ok(await waitUntil(() => h.changes.includes("stopped")), "the restart's stop never reached the listener");
    // The session shuts down while the restart waits out its delay: the caller's stop wins (actio-ts D-10).
    await h.team.stop();
    await waitUntil(() => h.changes.length > 1, 2_000); // bounded: nothing may arrive
    assert.deepEqual(h.changes, ["stopped"]);
    assert.equal(h.team.running(), false, "running() came true behind the team's stop");
    assert.equal(statusOf(h.teamId).status, "inactive", "the agent started again behind the team's stop");
  } finally {
    await h.close();
  }
});

test("Team.start() and Team.stop() alone notify nothing: a session shutdown is not a stop by the team (D-27, D-7)", async () => {
  const changes: TeamChange[] = [];
  const team = new Team(teamConfig("own-pi", []), ROOT, new History());
  open.push({ stop: () => team.stop() });
  team.onChange((change) => changes.push(change));
  await team.start();
  await team.start(); // the same start again: still nothing to report
  assert.equal(team.running(), true, "running() was false after start()");
  await team.stop();
  await team.stop(); // idempotent
  assert.equal(team.running(), false, "running() stayed true after stop()");
  assert.deepEqual(changes, []);
});

test("a listener that throws does not stop the next change from reaching running() (D-27)", async () => {
  const h = await makePair("throw");
  try {
    let calls = 0;
    h.team.onChange(() => {
      calls += 1;
      throw new Error("the listener refuses");
    });
    await h.peer.command(h.teamId, "restart", { delay: 0.2 });
    // The listener throws on the way down and on the way back; `running()` must still follow both.
    assert.ok(
      await waitUntil(() => h.team.running() && calls >= 2),
      `a throwing listener lost the change (calls: ${calls}, running: ${h.team.running()})`,
    );
    assert.ok(await settleStart(h.teamId, h.peer), "the restarted agent never answered a ping");
  } finally {
    await h.close();
  }
});

test("with the default [], the peer's command is refused: nobody may command the agent (D-27)", async () => {
  const h = await makePair("nobody", { nobody: true });
  try {
    // With no capability published and no id listed, the pi agent is not even in the peer's view
    // (discovery rule 6), so only the class of the error is pinned.
    await assert.rejects(
      () => h.peer.command(h.teamId, "enable", { enabled: false }),
      (err: unknown) => err instanceof ActioCallError,
    );
    assert.deepEqual(h.changes, []);
  } finally {
    await h.close();
  }
});
