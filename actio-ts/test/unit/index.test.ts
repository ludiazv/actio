// Tests of the public API barrel: the entry re-exports the public API, so a consumer of the
// `actio-ts` package (which may not deep-import `src/…`) reaches every public API through it.
import assert from "node:assert/strict";
import { test } from "node:test";
import { ActioAgent, checkParams, health, loadConfig, readDiarium, scan } from "../../src/index.js";
import type {
  ActioEvent,
  Capability,
  DiariumEntry,
  DiscoveredAgent,
  Exchange,
  ReportOptions,
  Spec,
  Status,
  StatusTask,
  WorkReport,
} from "../../src/index.js";

test("the entry exports checkParams as a function and the agent class", () => {
  assert.equal(typeof checkParams, "function");
  assert.equal(typeof ActioAgent, "function");
});

test("the entry exports scan, health and readDiarium as functions", () => {
  assert.equal(typeof scan, "function");
  assert.equal(typeof health, "function");
  assert.equal(typeof readDiarium, "function");
});

test("the protocol types are nameable through the entry (type-only import)", () => {
  const line: DiariumEntry = { id: "alpha", datetime: "2023-11-14T22:13:20Z", event: "log", event_data: "hi" };
  const inreq: DiariumEntry = { id: "alpha", datetime: "2023-11-14T22:13:20Z", event: "inreq", event_data: { final_status: "timeout", req: null, can: null, res: null, con: null } };
  const spec: Spec | null = null;
  const status: Status | null = null;
  const discovered: DiscoveredAgent | null = null;
  assert.equal(line.event, "log");
  assert.equal((inreq.event_data as Exchange).final_status, "timeout"); // one cast reaches the exchange: no `as unknown as`
  assert.equal(spec, null);
  assert.equal(status, null);
  assert.equal(discovered, null);
});

const cap: Capability = {
  name: "entry-cap",
  description: "",
  parameters: {
    type: "object",
    properties: { text: { type: "string" } },
    required: ["text"],
    additionalProperties: false,
  },
  actio: { result: true },
};

test("checkParams reached through the entry: a string for invalid params, undefined for valid", () => {
  const bad = checkParams(cap, {});
  assert.equal(typeof bad, "string", "an invalid-params case returns the error text");
  assert.equal(checkParams(cap, { text: "hello" }), undefined, "a valid case returns undefined");
});

test("the report API and the enabled state are reachable on an agent built through the entry (D-26)", () => {
  const config = loadConfig({ root: "unused-in-this-test-no-folder-is-created" }); // never started: nothing is read or written
  const a = new ActioAgent({ id: "entry", description: "an agent built through the entry", acceptsCommandsFrom: [], config });
  assert.equal(typeof a.report, "function", "report is a method");
  assert.equal(typeof a.reportWork, "function", "reportWork is a method");
  assert.equal(a.disabled, false, "a fresh agent is enabled (D-10)");
});

test("the report types and the enable event are nameable through the entry (D-26, type-only)", () => {
  const task: StatusTask = { capability: "entry-cap", status: "running", progress: 25, eta: "00:02:00" };
  const work: WorkReport = { running: 1, queue: 2 };
  const reported: ReportOptions = { busy: true, msg: "one job", load: 60, contention: true, tasks: [task] };
  const cleared: ReportOptions = { busy: false, msg: null, load: null, contention: null, tasks: null };
  const enable: ActioEvent = { event: "enable", enabled: true };
  const disable: ActioEvent = { event: "enable", enabled: false };
  assert.equal(reported.tasks?.[0]?.status, "running", "a task list is accepted by the option");
  assert.deepEqual(work, { running: 1, queue: 2 });
  assert.equal(cleared.msg, null, "null is the clear state of an option");
  assert.deepEqual(
    [enable, disable].map((e) => (e.event === "enable" ? e.enabled : null)),
    [true, false],
    "the enable variant carries the new state",
  );
});
