// Tests of what an agent reports about itself (D-26): `report`, `reportWork`, the two new busy
// conditions of D-8 as amended, the coalesced report publish and its debounce window, the reported
// `status.json` fields, the call-site rejections, the lifecycle of the reports, and the enabled state
// with its event. Only observable behaviour is asserted: `status.json` content and mtime, the diarium
// `status` lines, the event stream, and the thrown error classes.
import assert from "node:assert/strict";
import fs from "node:fs";
import fsp from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { test, type TestContext } from "node:test";
import { ActioAgent } from "../../src/agent.js";
import { sleep } from "../../src/util.js";
import { fastConfig, waitFor } from "../helpers/index.js";
import type { ActioConfig, ActioEvent, AgentOptions, CapabilityHandler } from "../../src/types.js";
import type { ReportOptions, StatusTask, WorkReport } from "../../src/index.js";
import type { Capability, DiariumLine, Spec, Status } from "../../src/generated/types.js";

/** Each test gets a timeout: a stuck exchange fails the test instead of hanging the suite. */
const opts = { timeout: 20_000 };

const ECHO: Capability = {
  name: "echo",
  description: "echoes the text it gets",
  parameters: {
    type: "object",
    properties: { text: { type: "string" } },
    required: ["text"],
    additionalProperties: false,
  },
  actio: { result: { type: "object", properties: { text: { type: "string" } }, required: ["text"] } },
};

/** A capability whose handler the test holds, so an inbound exchange stays in flight on demand. */
const HOLD: Capability = {
  name: "hold",
  description: "waits until the test lets it go",
  parameters: { type: "object", properties: {}, additionalProperties: false },
  actio: { result: true },
};

const echoHandler: CapabilityHandler = async (params) => ({ text: `echo: ${(params as { text: string }).text}` });

/** A handler plus the key that lets every call it holds finish. */
function held(): { handler: CapabilityHandler; release(): void } {
  let release!: () => void;
  const waiting = new Promise<void>((resolve) => {
    release = resolve;
  });
  return {
    handler: async () => {
      await waiting;
      return { ok: true };
    },
    release: () => release(),
  };
}

interface Harness {
  root: string;
  agents: ActioAgent[];
}

async function harness(t: TestContext): Promise<Harness> {
  const root = await fsp.mkdtemp(path.join(os.tmpdir(), ".actio-test-"));
  const h: Harness = { root, agents: [] };
  t.after(async () => {
    for (const a of h.agents) await a.stop(); // a NOP when it never started or already stopped
    await fsp.rm(root, { recursive: true, force: true });
  });
  return h;
}

function agent(
  h: Harness,
  id: string,
  over: Partial<AgentOptions> = {},
  timers: Partial<ActioConfig> = {},
): { agent: ActioAgent; events: ActioEvent[] } {
  const events: ActioEvent[] = [];
  const a = new ActioAgent({
    id,
    description: `${id} test agent`,
    acceptsCommandsFrom: [],
    ...over,
    config: { ...fastConfig(h.root, Date.now), ...timers },
  });
  a.on("event", (e) => events.push(e));
  h.agents.push(a);
  return { agent: a, events };
}

/** Started `beta` (commandable by `alpha`) plus its commander, discovered. Beta starts first so
 * alpha's own initial scan finds it: the long nuntium debounce would hide it otherwise (D-17). */
async function commanded(
  h: Harness,
  timers: Partial<ActioConfig>,
  before?: (beta: ActioAgent) => void,
): Promise<{ beta: ActioAgent; alpha: ActioAgent; eb: ActioEvent[] }> {
  const b = agent(h, "beta", { acceptsCommandsFrom: ["alpha"] }, timers);
  before?.(b.agent);
  await b.agent.start();
  const a = agent(h, "alpha", {}, timers);
  await a.agent.start();
  await waitFor(() => a.agent.agmen().has("beta"), 6_000);
  return { beta: b.agent, alpha: a.agent, eb: b.events };
}

/** A peer serving `hold` and the commander that calls it: the returned exchange is in flight until
 * `release()`, and `counts(h.root, "beta", "hold") === 1` proves the handler is in A1. */
async function serving(
  h: Harness,
  timers: Partial<ActioConfig>,
): Promise<{ beta: ActioAgent; alpha: ActioAgent; call: Promise<unknown>; release(): void }> {
  const gate = held();
  const b = agent(h, "beta", {}, timers);
  b.agent.capability(HOLD, gate.handler);
  await b.agent.start();
  const a = agent(h, "alpha", {}, timers);
  await a.agent.start();
  await waitFor(() => a.agent.agmen().has("beta"), 6_000);
  return { beta: b.agent, alpha: a.agent, call: a.agent.request("beta", "hold", {}, { timeout: 0 }), release: gate.release };
}

/** A round trip that only succeeds once `beta`'s receiver is armed — the LAST thing `startUp()` arms —
 * so a test that follows a `restart` command cannot leave its `stop()` inside a start in flight. */
async function servesAgain(alpha: ActioAgent, name: string): Promise<void> {
  const out = await alpha.request("beta", name, { text: "up" }, { timeout: 5 });
  assert.equal(out.finalStatus, "confirmed", "the restarted agent serves again: its start completed");
}

const statusFile = (root: string, id: string): string => path.join(root, id, "status.json");
const announceFile = (root: string, id: string): string => path.join(root, "nuntium", `${id}.n.json`);

function readJsonSync<T>(file: string): T {
  return JSON.parse(fs.readFileSync(file, "utf8")) as T;
}

async function json<T>(file: string): Promise<T> {
  return JSON.parse(await fsp.readFile(file, "utf8")) as T;
}

const statusOf = (root: string, id: string): Promise<Status> => json(statusFile(root, id));
const specOf = (root: string, id: string): Promise<Spec> => json(path.join(root, id, "spec.json"));
const mtimeOf = (file: string): Promise<number> => fsp.stat(file).then((s) => s.mtimeMs);

async function diaryOf(root: string, id: string): Promise<DiariumLine[]> {
  const raw = await fsp.readFile(path.join(root, id, "diarium.jsonl"), "utf8");
  return raw
    .split("\n")
    .filter((l) => l !== "")
    .map((l) => JSON.parse(l) as DiariumLine);
}

/** The `status` events of a diarium, in order. */
const statusEvents = (lines: DiariumLine[]): string[] =>
  lines.filter((l) => l.event === "status").map((l) => String(l.event_data));

/** The `enable` events of a live stream, in order (D-26). */
type EnableEvent = Extract<ActioEvent, { event: "enable" }>;
const enableEvents = (events: ActioEvent[]): EnableEvent[] => events.filter((e): e is EnableEvent => e.event === "enable");

/** The live `status` states of an event stream, in order. */
const liveStates = (events: ActioEvent[]): string[] =>
  events.filter((e) => e.event === "status").map((e) => (e.event === "status" ? e.state : ""));

const countsOf = (status: Status, name: string): { running: number; queue: number } | undefined => {
  const entry = status.capability_status.find((c) => c.name === name);
  return entry === undefined ? undefined : { running: entry.running, queue: entry.queue };
};

const busyTimers: Partial<ActioConfig> = { heartbeatInterval: 60_000, reportDebounce: 100, nuntiumDebounce: 10_000 };

// --- the shared scenarios of D-26 -------------------------------------------------------------

test("D-26: 1 report({busy}) drives busy and idle with no exchange in flight, each with its line", opts, async (t) => {
  const h = await harness(t);
  const { agent: a, events } = agent(h, "solo", {}, busyTimers);
  await a.start();
  assert.deepEqual(statusEvents(await diaryOf(h.root, "solo")), ["idle"], "start published idle");
  a.report({ busy: true });
  await waitFor(async () => (await statusOf(h.root, "solo")).status === "busy", 6_000);
  assert.deepEqual(statusEvents(await diaryOf(h.root, "solo")), ["idle", "busy"], "a flip is a state change (D-8)");
  a.report({ busy: false });
  await waitFor(async () => (await statusOf(h.root, "solo")).status === "idle", 6_000);
  assert.deepEqual(statusEvents(await diaryOf(h.root, "solo")), ["idle", "busy", "idle"]);
  assert.deepEqual(liveStates(events), ["idle", "busy", "idle"], "the live stream mirrors the file");
  await sleep(300); // three debounce windows: a settled state gains no line
  assert.deepEqual(statusEvents(await diaryOf(h.root, "solo")), ["idle", "busy", "idle"]);
  assert.equal((await statusOf(h.root, "solo")).status, "idle");
});

test("D-26: 2 a reported busy:false never forces idle while an exchange is in flight (the OR)", opts, async (t) => {
  const h = await harness(t);
  const { beta: b, call, release } = await serving(h, busyTimers);
  await waitFor(async () => countsOf(await statusOf(h.root, "beta"), "hold")?.running === 1, 6_000);
  assert.equal((await statusOf(h.root, "beta")).status, "busy", "the exchange makes it busy (D-8)");
  b.report({ busy: false }); // the four conditions are ORed: this cannot force idle
  await sleep(250); // two debounce windows with the exchange still running
  assert.equal((await statusOf(h.root, "beta")).status, "busy", "a reported false cannot outrank an exchange");
  assert.deepEqual(statusEvents(await diaryOf(h.root, "beta")), ["idle", "busy"], "and it changed no state");
  release();
  await call;
  await waitFor(async () => (await statusOf(h.root, "beta")).status === "idle", 6_000);
  assert.deepEqual(statusEvents(await diaryOf(h.root, "beta")), ["idle", "busy", "idle"]);
});

test("D-26: 3 reportWork adds to capability_status.running and fills queue", opts, async (t) => {
  const h = await harness(t);
  const { beta: b, call, release } = await serving(h, busyTimers);
  await waitFor(async () => countsOf(await statusOf(h.root, "beta"), "hold")?.running === 1, 6_000);
  b.reportWork("hold", { running: 2, queue: 3 }); // two accepted jobs, plus the handler in A1
  await waitFor(async () => countsOf(await statusOf(h.root, "beta"), "hold")?.running === 3, 6_000);
  assert.deepEqual(countsOf(await statusOf(h.root, "beta"), "hold"), { running: 3, queue: 3 }, "1 + 2, and the queue");
  assert.equal((await statusOf(h.root, "beta")).status, "busy");
  release();
  await call;
  // The handler is gone, but what the agent reported is not: the reported running work holds the
  // state (D-8 as amended), and the library republishes only on a change of state or on a beat.
  await sleep(250); // two debounce windows: nothing may drop the agent out of busy
  assert.equal((await statusOf(h.root, "beta")).status, "busy", "reported running work holds the state");
  b.reportWork("hold", { running: 0, queue: 0 }); // the agent says its work is done
  await waitFor(async () => (await statusOf(h.root, "beta")).status === "idle", 6_000);
  assert.deepEqual(countsOf(await statusOf(h.root, "beta"), "hold"), { running: 0, queue: 0 });
  assert.deepEqual(statusEvents(await diaryOf(h.root, "beta")), ["idle", "busy", "idle"], "one line per flip");
});

test("D-26: 4 a counts-only change is published within the debounce and gains no diarium line", opts, async (t) => {
  const h = await harness(t);
  const { agent: a, events } = agent(h, "solo", {}, busyTimers);
  a.capability(ECHO, echoHandler);
  await a.start();
  const file = statusFile(h.root, "solo");
  const before = await mtimeOf(file);
  a.reportWork("echo", { running: 0, queue: 4 });
  await waitFor(async () => (await mtimeOf(file)) > before, 6_000); // the heartbeat cannot do it: 60 s away
  const status = await statusOf(h.root, "solo");
  assert.deepEqual(countsOf(status, "echo"), { running: 0, queue: 4 }, "the queue reached the file");
  assert.equal(status.status, "idle", "a backlog alone does not make the agent busy");
  assert.deepEqual(statusEvents(await diaryOf(h.root, "solo")), ["idle"], "the coalesced publish wrote no line");
  assert.equal(events.filter((e) => e.event === "status").length, 1, "and emitted no status event");
});

test("D-26: 5 five reports in one tick cost one publish, carrying the last values", opts, async (t) => {
  const h = await harness(t);
  const timers: Partial<ActioConfig> = { heartbeatInterval: 60_000, reportDebounce: 300, nuntiumDebounce: 10_000 };
  const { agent: a } = agent(h, "solo", {}, timers);
  a.capability(ECHO, echoHandler);
  await a.start();
  const file = statusFile(h.root, "solo");
  const opened = await mtimeOf(file);
  for (const queue of [1, 2, 3, 4, 5]) a.reportWork("echo", { running: 0, queue });
  await sleep(150); // half the window: a publish that ignored the debounce would have landed, the coalesced one cannot
  assert.equal(await mtimeOf(file), opened, "nothing is written before the window closes");
  await waitFor(async () => countsOf(await statusOf(h.root, "solo"), "echo")?.queue === 5, 6_000);
  assert.deepEqual(countsOf(await statusOf(h.root, "solo"), "echo"), { running: 0, queue: 5 }, "the last values");
  const published = await mtimeOf(file);
  await sleep(700); // two whole windows with nothing left to publish
  assert.equal(await mtimeOf(file), published, "one publish for five changes");
});

test("D-26: 6 the heartbeat carries the reported values, whatever the debounce window says", opts, async (t) => {
  const h = await harness(t);
  const timers: Partial<ActioConfig> = { heartbeatInterval: 150, reportDebounce: 60_000, nuntiumDebounce: 10_000 };
  const { agent: a } = agent(h, "solo", {}, timers);
  a.capability(ECHO, echoHandler);
  await a.start();
  a.report({ msg: "3 workers, queue 12", load: 40, contention: true });
  a.reportWork("echo", { running: 0, queue: 7 }); // counts only: no flip, so no immediate publish
  await waitFor(async () => {
    const s = await statusOf(h.root, "solo");
    return s.msg === "3 workers, queue 12" && countsOf(s, "echo")?.queue === 7;
  }, 6_000);
  const status = await statusOf(h.root, "solo");
  assert.equal(status.load, 40, "the beat carried load");
  assert.equal(status.contention, true, "and contention");
  assert.equal(status.status, "idle", "and kept the state");
  assert.deepEqual(statusEvents(await diaryOf(h.root, "solo")), ["idle"], "a beat never adds a line");
});

test("D-26: 7 every rejected report throws its class, and stores and writes nothing", opts, async (t) => {
  const h = await harness(t);
  const { agent: a } = agent(h, "solo", {}, busyTimers);
  a.capability(ECHO, echoHandler);
  await a.start();
  const longMsg = "é".repeat(1_001); // code points, not UTF-16 units
  const manyTasks = Array.from({ length: 101 }, (_, i) => ({ capability: "echo", status: "running" as const, name: `t${i}` }));
  const cases: [string, () => void, ErrorConstructor][] = [
    ["an unregistered capability", () => a.reportWork("ghost", { running: 1, queue: 1 }), RangeError],
    ["a negative running", () => a.reportWork("echo", { running: -1, queue: 0 }), RangeError],
    ["a negative queue", () => a.reportWork("echo", { running: 0, queue: -1 }), RangeError],
    ["a non-integer running", () => a.reportWork("echo", { running: 1.5, queue: 0 }), RangeError],
    ["a NaN count", () => a.reportWork("echo", { running: Number.NaN, queue: 0 }), RangeError],
    ["a missing count", () => a.reportWork("echo", { queue: 0 } as never), TypeError],
    ["a count that is not a number", () => a.reportWork("echo", { running: "2", queue: 0 } as never), TypeError],
    ["a name that is not a string", () => a.reportWork(7 as never, { running: 1, queue: 1 }), TypeError],
    ["work that is not an object", () => a.reportWork("echo", 5 as never), TypeError],
    ["an unknown key in work", () => a.reportWork("echo", { running: 1, queue: 1, backlog: 2 } as never), TypeError],
    ["load above the schema maximum", () => a.report({ load: 101 }), RangeError],
    ["load that is not finite", () => a.report({ load: Number.POSITIVE_INFINITY }), RangeError],
    ["a task without its required status", () => a.report({ tasks: [{ capability: "echo" } as never] }), RangeError],
    ["a task naming an unregistered capability", () => a.report({ tasks: [{ capability: "ghost", status: "running" }] }), RangeError],
    ["a task whose status is not in the enum", () => a.report({ tasks: [{ capability: "echo", status: "almost" as never }] }), RangeError],
    ["a task with a key the schema forbids", () => a.report({ tasks: [{ capability: "echo", status: "running", note: "x" } as never] }), RangeError],
    ["an eta the schema's hh:mm:ss pattern rejects", () => a.report({ tasks: [{ capability: "echo", status: "running", eta: "2 min" }] }), RangeError],
    ["a progress above the schema maximum", () => a.report({ tasks: [{ capability: "echo", status: "running", progress: 101 }] }), RangeError],
    ["more tasks than the cap", () => a.report({ tasks: manyTasks }), RangeError],
    ["a msg longer than the cap", () => a.report({ msg: longMsg }), RangeError],
    ["busy that is not a boolean", () => a.report({ busy: null as never }), TypeError],
    ["a msg that is a number", () => a.report({ msg: 5 as never }), TypeError],
    ["a contention that is a string", () => a.report({ contention: "yes" as never }), TypeError],
    ["tasks that is not an array", () => a.report({ tasks: { capability: "echo", status: "running" } as never }), TypeError],
    ["an unknown option key", () => a.report({ bogus: true } as never), TypeError],
    ["options that are not an object", () => a.report("nope" as never), TypeError],
  ];
  for (const [label, call, errorClass] of cases) assert.throws(call, errorClass, label);
  const file = statusFile(h.root, "solo");
  const written = await mtimeOf(file);
  await sleep(250); // two debounce windows: a rejected call stores nothing, so it publishes nothing
  assert.equal(await mtimeOf(file), written, "a rejected call wrote nothing");
  const status = await statusOf(h.root, "solo");
  assert.equal(status.status, "idle", "and changed no state");
  assert.deepEqual(countsOf(status, "echo"), { running: 0, queue: 0 }, "no count survived");
  for (const key of ["msg", "load", "contention", "tasks"] as const) {
    assert.equal(key in status, false, `${key} stayed out of the file`);
  }
  assert.deepEqual(statusEvents(await diaryOf(h.root, "solo")), ["idle"], "and no line was written");
});

test("D-26: 7 a call that mixes a valid msg with an invalid task applies neither (all or nothing)", opts, async (t) => {
  const h = await harness(t);
  const { agent: a } = agent(h, "solo", {}, busyTimers);
  a.capability(ECHO, echoHandler);
  await a.start();
  const file = statusFile(h.root, "solo");
  const before = await mtimeOf(file);
  assert.throws(
    () => a.report({ msg: "half applied", tasks: [{ capability: "echo", status: "almost" as never }] }),
    RangeError,
    "the task item is rejected by the status schema",
  );
  assert.equal(await mtimeOf(file), before, "the valid msg was not published either");
  a.report({ load: 20 }); // a later valid publish proves the rejected msg was never stored
  await waitFor(async () => (await statusOf(h.root, "solo")).load === 20, 6_000);
  const status = await statusOf(h.root, "solo");
  assert.equal("msg" in status, false, "the rejected msg never reached the status");
  assert.equal(status.load, 20, "the valid call did land");
});

test("D-26: 8 a cleared field leaves status.json: msg and contention set, then null", opts, async (t) => {
  const h = await harness(t);
  const { agent: a } = agent(h, "solo", {}, busyTimers);
  a.capability(ECHO, echoHandler);
  await a.start();
  a.report({ msg: "working", contention: true, load: 55 });
  await waitFor(async () => (await statusOf(h.root, "solo")).msg === "working", 6_000);
  assert.equal((await statusOf(h.root, "solo")).contention, true);
  assert.equal((await statusOf(h.root, "solo")).load, 55);
  a.report({ msg: null, contention: null });
  await waitFor(async () => {
    const s = await statusOf(h.root, "solo");
    return !("msg" in s) && !("contention" in s);
  }, 6_000);
  await sleep(250); // two windows: the keys stay out, and the unset option kept its value
  const status = await statusOf(h.root, "solo");
  assert.equal("msg" in status, false, "msg is absent, not an empty string");
  assert.equal("contention" in status, false, "contention is absent, not false");
  assert.equal(status.load, 55, "an option left unset keeps its value");
});

test("D-26: 9 reports made before start feed the first status and its first diarium line", opts, async (t) => {
  const h = await harness(t);
  const { agent: a, events } = agent(h, "solo", {}, busyTimers);
  a.capability(ECHO, echoHandler);
  a.report({ busy: true, msg: "backlog from before start" });
  a.reportWork("echo", { running: 1, queue: 2 });
  const file = statusFile(h.root, "solo");
  assert.equal(fs.existsSync(file), false, "before start nothing is written (D-26)");
  await a.start();
  const first = await statusOf(h.root, "solo");
  assert.equal(first.status, "busy", "the reported work decides the first state (the protocol allows it)");
  assert.equal(first.msg, "backlog from before start");
  assert.deepEqual(countsOf(first, "echo"), { running: 1, queue: 2 });
  assert.deepEqual(statusEvents(await diaryOf(h.root, "solo")), ["busy"], "one line, and it is busy");
  assert.deepEqual(liveStates(events), ["busy"], "one status event for the first status");
});

test("D-26: 9 stop clears the reports: C1 is inactive with no msg and queue 0, a fresh start is idle", opts, async (t) => {
  const h = await harness(t);
  const { agent: a } = agent(h, "solo", {}, busyTimers);
  a.capability(ECHO, echoHandler);
  await a.start();
  a.report({ busy: true, msg: "saturated" });
  a.reportWork("echo", { running: 3, queue: 6 });
  await waitFor(async () => (await statusOf(h.root, "solo")).status === "busy", 6_000);
  await a.stop();
  const stopped = await statusOf(h.root, "solo");
  assert.equal(stopped.status, "inactive", "C1");
  assert.equal("msg" in stopped, false, "C1 carries no stale msg");
  assert.deepEqual(countsOf(stopped, "echo"), { running: 0, queue: 0 }, "and no stale queue");
  await a.start(); // a fresh start begins from fresh state (D-10): the reports are gone
  const fresh = await statusOf(h.root, "solo");
  assert.equal(fresh.status, "idle", "no reported busy survived the stop");
  assert.equal("msg" in fresh, false);
  assert.deepEqual(countsOf(fresh, "echo"), { running: 0, queue: 0 });
  assert.deepEqual(statusEvents(await diaryOf(h.root, "solo")), ["idle", "busy", "inactive", "idle"]);
});

test("D-26: 9 a report made during the stop's grace wait stays out of inactive and feeds the next start", opts, async (t) => {
  const h = await harness(t);
  const timers = { ...busyTimers, stopGrace: 5_000 };
  const { beta, call, release } = await serving(h, timers);
  await waitFor(async () => countsOf(await statusOf(h.root, "beta"), "hold")?.running === 1, 6_000);
  const stopping = beta.stop(); // step 1 clears the reports, then the grace wait begins; do not await it yet
  beta.report({
    busy: true,
    msg: "late",
    load: 40,
    contention: true,
    tasks: [{ capability: "hold", status: "running" }],
  });
  beta.reportWork("hold", { running: 2, queue: 5 });
  release();
  await call;
  await stopping;

  const stopped = await statusOf(h.root, "beta");
  assert.equal(stopped.status, "inactive", "C1 is the last status");
  assert.equal("msg" in stopped, false, "inactive carries no report made during the stop");
  assert.equal("load" in stopped, false);
  assert.equal("contention" in stopped, false);
  assert.equal("tasks" in stopped, false);
  assert.deepEqual(countsOf(stopped, "hold"), { running: 0, queue: 0 }, "only the library's own counters survive");
  assert.equal(statusEvents(await diaryOf(h.root, "beta")).at(-1), "inactive", "C1 wrote its status line");

  await beta.start(); // the late report was kept for the next start (D-26)
  const fresh = await statusOf(h.root, "beta");
  assert.equal(fresh.status, "busy", "the stored busy report decides the first status");
  assert.equal(fresh.msg, "late");
  assert.deepEqual(countsOf(fresh, "hold"), { running: 2, queue: 5 });
});

test("D-26: 9 a restart command clears the reports too (D-10: fresh state)", opts, async (t) => {
  const h = await harness(t);
  const { beta: b, alpha: a } = await commanded(h, busyTimers, (beta) => beta.capability(ECHO, echoHandler));
  assert.equal((await statusOf(h.root, "beta")).status, "idle");
  b.report({ busy: true, msg: "before the restart" });
  b.reportWork("echo", { running: 2, queue: 4 });
  await waitFor(async () => (await statusOf(h.root, "beta")).status === "busy", 6_000);
  await a.command("beta", "restart", { force: true, delay: 0 });
  await waitFor(async () => statusEvents(await diaryOf(h.root, "beta")).join(">") === "idle>busy>inactive>idle", 8_000);
  await servesAgain(a, "echo"); // the restarted agent is up: its start finished (its watcher is last)
  await waitFor(async () => statusEvents(await diaryOf(h.root, "beta")).join(">") === "idle>busy>inactive>idle>busy>idle", 8_000);
  const after = await statusOf(h.root, "beta");
  assert.equal(after.status, "idle", "the restarted agent is not busy on its own old report");
  assert.equal("msg" in after, false, "the reported msg is gone");
  assert.deepEqual(countsOf(after, "echo"), { running: 0, queue: 0 }, "and so is the reported queue");
  assert.deepEqual(
    statusEvents(await diaryOf(h.root, "beta")),
    ["idle", "busy", "inactive", "idle", "busy", "idle"], // the last two are the settle round trip
  );
});

test("D-26: 10 enable false sets disabled, emits one event, and the spec is on disk when it fires", opts, async (t) => {
  const h = await harness(t);
  const b = agent(h, "beta", { acceptsCommandsFrom: ["alpha"] }, busyTimers);
  b.agent.capability(ECHO, echoHandler);
  // A listener that reads spec.json synchronously as the event arrives: D-26 puts the event after the
  // command's spec write, so the file must already carry the new `disabled`.
  const specAtEmit: Spec[] = [];
  b.agent.on("event", (e) => {
    if (e.event === "enable") specAtEmit.push(readJsonSync<Spec>(path.join(h.root, "beta", "spec.json")));
  });
  await b.agent.start();
  const a = agent(h, "alpha", {}, busyTimers);
  await a.agent.start();
  await waitFor(() => a.agent.agmen().has("beta"), 6_000);
  assert.equal(b.agent.disabled, false, "a fresh agent is enabled (D-10)");
  assert.deepEqual(enableEvents(b.events), [], "and its start emitted no enable event");
  await a.agent.command("beta", "enable", { enabled: false });
  await waitFor(() => enableEvents(b.events).length === 1, 6_000);
  assert.deepEqual(enableEvents(b.events)[0], { event: "enable", enabled: false });
  assert.equal(b.agent.disabled, true, "the getter follows the command");
  assert.equal(specAtEmit.length, 1, "the listener saw it");
  assert.equal(specAtEmit[0].disabled, true, "spec.json was on disk with disabled: true at emit time");
  assert.equal((await specOf(h.root, "beta")).disabled, true, "and stays there");
  const announced = await mtimeOf(announceFile(h.root, "beta"));
  await a.agent.command("beta", "enable", { enabled: false }); // the same value again
  await waitFor(async () => (await mtimeOf(announceFile(h.root, "beta"))) > announced, 8_000);
  assert.equal(enableEvents(b.events).length, 1, "a repeated enable emits nothing (D-26)");
  await a.agent.command("beta", "enable", { enabled: true });
  await waitFor(() => enableEvents(b.events).length === 2, 6_000);
  assert.deepEqual(enableEvents(b.events)[1], { event: "enable", enabled: true });
  assert.equal(b.agent.disabled, false);
  assert.equal(specAtEmit.length, 2, "the listener saw both changes");
  assert.equal(specAtEmit[1].disabled, false, "and the spec on disk at the second emit carried false");
  assert.deepEqual(statusEvents(await diaryOf(h.root, "beta")), ["idle"], "the enable event has no diarium line");
});

test("D-26: 10 enable true on a fresh agent emits nothing (the state does not change)", opts, async (t) => {
  const h = await harness(t);
  const { beta: b, alpha: a, eb } = await commanded(h, busyTimers);
  await a.command("beta", "enable", { enabled: true });
  await waitFor(async () => (await specOf(h.root, "beta")).disabled === false, 6_000);
  assert.deepEqual(enableEvents(eb), [], "no change, no event");
  assert.equal(b.disabled, false);
});

test("D-26: 11 a restart, and a caller's stop then start, emit Enable(true) once when they clear it", opts, async (t) => {
  const h = await harness(t);
  const { beta: b, alpha: a, eb } = await commanded(h, busyTimers, (beta) => beta.capability(ECHO, echoHandler));
  await a.command("beta", "enable", { enabled: false });
  await waitFor(() => b.disabled === true, 6_000);
  assert.deepEqual(enableEvents(eb), [{ event: "enable", enabled: false }]);
  // The restart command (D-10) clears the flag, so it emits the change.
  await a.command("beta", "restart", { force: true, delay: 0 });
  await waitFor(() => enableEvents(eb).length === 2, 8_000);
  assert.deepEqual(enableEvents(eb)[1], { event: "enable", enabled: true });
  assert.equal(b.disabled, false, "the restarted agent is enabled again");
  await waitFor(async () => statusEvents(await diaryOf(h.root, "beta")).join(">") === "idle>inactive>idle", 8_000);
  assert.equal(enableEvents(eb).length, 2, "exactly one Enable(true) for the restart");
  assert.equal((await specOf(h.root, "beta")).disabled, undefined, "D-10: the restarted spec has no disabled");
  await servesAgain(a, "echo"); // the restarted agent is up: its start finished (its watcher is last)
  // A caller's stop() then start(): the same rule, whatever brought the start.
  await a.command("beta", "enable", { enabled: false });
  await waitFor(() => b.disabled === true, 6_000);
  assert.equal(enableEvents(eb).length, 3);
  const announced = await mtimeOf(announceFile(h.root, "beta"));
  await a.command("beta", "enable", { enabled: false }); // still disabled: no event
  await waitFor(async () => (await mtimeOf(announceFile(h.root, "beta"))) > announced, 8_000);
  assert.equal(enableEvents(eb).length, 3, "a repeated enable emits nothing");
  await b.stop();
  await b.start();
  await waitFor(() => enableEvents(eb).length === 4, 8_000);
  assert.deepEqual(enableEvents(eb)[3], { event: "enable", enabled: true });
  assert.equal(b.disabled, false, "a fresh start clears the flag and says so");
  await sleep(250); // two debounce windows: nothing else follows
  assert.equal(enableEvents(eb).length, 4, "one Enable(true) for the fresh start");
  assert.deepEqual(
    statusEvents(await diaryOf(h.root, "beta")),
    ["idle", "inactive", "idle", "busy", "idle", "inactive", "idle"], // the round trip's two lines, and the enable events gained none
    "the enable events cost no diarium status line",
  );
});

test("D-26: 12 in error a report stores its values, but never transitions or writes a line", opts, async (t) => {
  const h = await harness(t);
  const { agent: a, events } = agent(h, "solo", {}, busyTimers);
  a.capability(ECHO, echoHandler);
  await a.start();
  await a.fail("the disk is gone");
  await waitFor(async () => (await statusOf(h.root, "solo")).status === "error", 6_000);
  const before = statusEvents(await diaryOf(h.root, "solo"));
  a.report({ busy: true, msg: "still working" });
  await waitFor(async () => (await statusOf(h.root, "solo")).msg === "still working", 6_000);
  const status = await statusOf(h.root, "solo");
  assert.equal(status.status, "error", "no transition out of error (D-8)");
  assert.deepEqual(statusEvents(await diaryOf(h.root, "solo")), before, "and no diarium status line");
  assert.equal(liveStates(events).filter((s) => s === "busy").length, 0, "no busy event");
  await sleep(250); // two windows: the state stays error, the values stay published
  const late = await statusOf(h.root, "solo");
  assert.equal(late.status, "error");
  assert.equal(late.msg, "still working", "the coalesced publish kept the values");
});

test("D-26: 13 nothing is armed after stop: a report there stores, it never writes (D-9)", opts, async (t) => {
  const h = await harness(t);
  const timers: Partial<ActioConfig> = { heartbeatInterval: 60_000, reportDebounce: 200, nuntiumDebounce: 10_000, stopGrace: 50 };
  const { agent: a } = agent(h, "solo", {}, timers);
  a.capability(ECHO, echoHandler);
  await a.start();
  a.report({ msg: "right before the stop" });
  a.reportWork("echo", { running: 0, queue: 9 }); // a debounce window open when the stop runs
  await a.stop();
  const file = statusFile(h.root, "solo");
  const stopped = await mtimeOf(file);
  assert.equal((await statusOf(h.root, "solo")).status, "inactive", "C1 is the last write");
  a.report({ msg: "after the stop", busy: true });
  a.reportWork("echo", { running: 1, queue: 1 });
  await sleep(600); // three debounce windows: no timer survived lane C
  assert.equal(await mtimeOf(file), stopped, "a report after the stop writes nothing");
  const stoppedStatus = await statusOf(h.root, "solo");
  assert.equal(stoppedStatus.status, "inactive");
  assert.equal("msg" in stoppedStatus, false, "C1 carried none of the reports");
  assert.deepEqual(countsOf(stoppedStatus, "echo"), { running: 0, queue: 0 });
  await a.start(); // the calls made after the stop were kept for this start (D-26)
  const again = await statusOf(h.root, "solo");
  assert.equal(again.status, "busy", "the stored report made the next start busy");
  assert.equal(again.msg, "after the stop");
  assert.deepEqual(countsOf(again, "echo"), { running: 1, queue: 1 });
});

// --- the public surface (D-26) -------------------------------------------------------------------

test("D-26: a report typed through the public entry point reaches the file unchanged", opts, async (t) => {
  const h = await harness(t);
  const { agent: a } = agent(h, "solo", {}, busyTimers);
  a.capability(ECHO, echoHandler);
  const tasks: StatusTask[] = [
    { capability: "echo", status: "running", name: "batch-7", progress: 25, eta: "00:02:00" },
    { capability: "echo", status: "waiting", name: "batch-8" },
  ];
  const reported: ReportOptions = { busy: true, msg: "2 batches, queue 12", load: 60, contention: true, tasks };
  const accepted: WorkReport = { running: 2, queue: 12 };
  await a.start();
  a.report(reported);
  a.reportWork("echo", accepted);
  await waitFor(async () => (await statusOf(h.root, "solo")).status === "busy", 6_000); // the flip publishes at once
  const status = await statusOf(h.root, "solo");
  assert.equal(status.msg, "2 batches, queue 12");
  assert.equal(status.load, 60);
  assert.equal(status.contention, true);
  assert.deepEqual(status.tasks, tasks, "the tasks reached the file unchanged");
  assert.deepEqual(countsOf(status, "echo"), { running: 2, queue: 12 }, "the counts add up");
  assert.deepEqual(statusEvents(await diaryOf(h.root, "solo")), ["idle", "busy"], "one line, for the flip");
  tasks[0]!.name = "mutated by the caller";
  a.report({ load: 61 }); // one more publish of the stored fields
  await waitFor(async () => (await statusOf(h.root, "solo")).load === 61, 6_000);
  assert.equal(
    (await statusOf(h.root, "solo")).tasks?.[0]?.name,
    "batch-7",
    "a caller mutating its own array cannot change what is published",
  );
});
