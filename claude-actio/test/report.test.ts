// What the prompt service reports about its outstanding prompts (actio-ts D-26), against a fake
// agent that records every call: no actio root and no real agent here, the peer's view of the real
// server is test/e2e.test.ts.
import assert from "node:assert/strict";
import { test } from "node:test";
import type { ActioAgent, Capability, CapabilityContext } from "actio-ts";
import { PromptService, type ChannelEvent } from "../src/service.js";

type Handler = (params: unknown, ctx: CapabilityContext) => Promise<unknown>;

/** One recorded `report` call, as the service passed it. */
interface Report {
  msg?: string | null;
  tasks?: { capability: string; name?: string; title?: string; status: string }[] | null;
}

interface Fake {
  agent: ActioAgent;
  handlers: Map<string, Handler>;
  reports: Report[];
  work: { name: string; running: number; queue: number }[];
  events: ChannelEvent[];
}

/** A stand-in agent: `noReport` plays an actio-ts without D-26, `refusing` one that rejects a report. */
function fake(options: { noReport?: boolean; refusing?: boolean } = {}): Fake {
  const handlers = new Map<string, Handler>();
  const reports: Report[] = [];
  const work: Fake["work"] = [];
  const events: ChannelEvent[] = [];
  const member: Record<string, unknown> = {
    capability: (cap: Capability, handler: Handler) => void handlers.set(cap.name, handler),
    report: (opts: Report) => {
      if (options.refusing === true) throw new RangeError("agent: report msg is 1200 code points, the cap is 1000");
      reports.push(structuredClone(opts));
    },
    reportWork: (name: string, w: { running: number; queue: number }) => {
      if (options.refusing === true) throw new RangeError("agent: reportWork queue must be an integer >= 0");
      work.push({ name, ...structuredClone(w) });
    },
  };
  if (options.noReport === true) delete member.report; // an actio-ts older than D-26
  return { agent: member as unknown as ActioAgent, handlers, reports, work, events };
}

/** The service under test, registered on the fake agent with the report keys of the test. */
function wired(f: Fake, config: { reportStatus?: boolean; reportText?: boolean } = {}): PromptService {
  const service = new PromptService(async (e) => void f.events.push(e), {
    reportStatus: config.reportStatus ?? true,
    reportText: config.reportText ?? false,
  });
  service.register(f.agent, ["orch"]);
  return service;
}

const ctx = { src: "orch" } as unknown as CapabilityContext;
const prompt = async (f: Fake, text: string): Promise<string> =>
  ((await f.handlers.get("prompt")!({ msg_prompt: text }, ctx)) as { prompt_id: string }).prompt_id;
const cancel = (f: Fake, id: string): Promise<unknown> => f.handlers.get("cancel")!({ prompt_id: id }, ctx);
const lastReport = (f: Fake): Report | undefined => f.reports.at(-1);
const lastWork = (f: Fake): Fake["work"][number] | undefined => f.work.at(-1);

/** Runs `body` with `console.error` captured, and restores it; returns the lines it wrote. */
async function capturedError(body: () => Promise<void>): Promise<string[]> {
  const lines: string[] = [];
  const original = console.error;
  console.error = (...args: unknown[]) => void lines.push(args.join(" "));
  try {
    await body();
  } finally {
    console.error = original;
  }
  return lines;
}

test("an accepted prompt is one running work item, and the answer clears it", async () => {
  const f = fake();
  const service = wired(f);
  const id = await prompt(f, "what is 2+2?");
  assert.deepEqual(lastWork(f), { name: "prompt", running: 1, queue: 0 });
  assert.deepEqual(lastReport(f), { msg: "answering orch", tasks: [{ capability: "prompt", name: id, title: id, status: "running" }] });
  assert.equal(service.reply(id, "4"), true);
  assert.deepEqual(lastWork(f), { name: "prompt", running: 0, queue: 0 });
  assert.deepEqual(lastReport(f), { msg: null, tasks: null });
});

test("cancelling the only prompt clears the work and the tasks", async () => {
  const f = fake();
  wired(f);
  const id = await prompt(f, "slow work");
  assert.equal(lastWork(f)?.running, 1);
  assert.equal(await cancel(f, id), null);
  assert.deepEqual(lastWork(f), { name: "prompt", running: 0, queue: 0 });
  assert.deepEqual(lastReport(f), { msg: null, tasks: null });
});

test("two outstanding prompts are one running and one queued; answering one leaves one running", async () => {
  const f = fake();
  const service = wired(f);
  const a = await prompt(f, "first question");
  const b = await prompt(f, "second question");
  assert.deepEqual(lastWork(f), { name: "prompt", running: 1, queue: 1 });
  assert.deepEqual(lastReport(f), {
    msg: "answering orch",
    tasks: [
      { capability: "prompt", name: a, title: a, status: "running" },
      { capability: "prompt", name: b, title: b, status: "pending" },
    ],
  });
  assert.equal(service.reply(a, "1"), true);
  assert.deepEqual(lastWork(f), { name: "prompt", running: 1, queue: 0 });
  assert.deepEqual(lastReport(f), { msg: "answering orch", tasks: [{ capability: "prompt", name: b, title: b, status: "running" }] });
});

test("an answered prompt is not counted again before its retrieve", async () => {
  const f = fake();
  const service = wired(f);
  const id = await prompt(f, "one question");
  assert.equal(service.reply(id, "answered"), true);
  assert.deepEqual(lastWork(f), { name: "prompt", running: 0, queue: 0 });
  assert.deepEqual(lastReport(f), { msg: null, tasks: null });
  await f.handlers.get("retrieve")!({ prompt_id: id }, ctx); // reading the answer forgets the entry
  assert.deepEqual(lastWork(f), { name: "prompt", running: 0, queue: 0 });
  assert.deepEqual(lastReport(f), { msg: null, tasks: null });
});

test("a prompt whose channel event fails is not left in the report", async () => {
  const f = fake();
  const service = new PromptService(async () => {
    throw new Error("the session is gone");
  }, { reportStatus: true, reportText: false });
  service.register(f.agent, ["orch"]);
  await assert.rejects(() => f.handlers.get("prompt")!({ msg_prompt: "undeliverable" }, ctx), /session is gone/);
  assert.deepEqual(f.reports, [{ msg: null, tasks: null }]);
  assert.deepEqual(f.work, [{ name: "prompt", running: 0, queue: 0 }]);
});

test("no prompt text reaches the report while reportText is false", async () => {
  const f = fake();
  wired(f, { reportText: false });
  const id = await prompt(f, "read /home/ldiaz/private/notes.md and answer");
  const report = lastReport(f)!;
  assert.equal(report.msg, "answering orch");
  assert.deepEqual(report.tasks, [{ capability: "prompt", name: id, title: id, status: "running" }]);
  assert.ok(!JSON.stringify(f.reports).includes("notes.md"), JSON.stringify(f.reports));
});

test("the prompt text is shown when reportText is true", async () => {
  const f = fake();
  wired(f, { reportText: true });
  const id = await prompt(f, "what is the plan for today?");
  assert.deepEqual(lastReport(f), {
    msg: "answering orch: what is the plan for today?",
    tasks: [{ capability: "prompt", name: id, title: "what is the plan for today?", status: "running" }],
  });
});

test("a refused report loses no prompt, no answer and no cancel", async () => {
  const f = fake({ refusing: true });
  const service = wired(f);
  const lines = await capturedError(async () => {
    const id = await prompt(f, "the secret path /home/ldiaz/notes.md");
    assert.match(id, /^[0-9a-f]{8}$/);
    assert.equal(f.events.length, 1);
    assert.equal(service.reply(id, "4"), true);
    const other = await prompt(f, "another question");
    assert.equal(await cancel(f, other), null);
  });
  assert.ok(lines.length > 0, "a refused report was not logged");
  for (const line of lines) {
    assert.match(line, /^claude-actio: report failed: /);
    assert.ok(!line.includes("secret"), `the log carried the prompt text: ${line}`);
  }
});

test("an actio-ts without report gets no reportWork call either, and the service works", async () => {
  const f = fake({ noReport: true });
  const service = wired(f);
  const lines = await capturedError(async () => {
    const id = await prompt(f, "what is 2+2?");
    assert.match(id, /^[0-9a-f]{8}$/);
    assert.deepEqual(f.events, [{ content: "what is 2+2?", meta: { prompt_id: id, from: "orch" } }]);
    assert.deepEqual((await f.handlers.get("retrieve")!({ prompt_id: id }, ctx)) as object, { status: "running" });
    assert.equal(service.reply(id, "4"), true);
    assert.deepEqual((await f.handlers.get("retrieve")!({ prompt_id: id }, ctx)) as object, { status: "done", response: "4" });
    const other = await prompt(f, "slow one");
    assert.equal(await cancel(f, other), null);
  });
  assert.deepEqual(f.reports, []);
  assert.deepEqual(f.work, []);
  assert.deepEqual(lines, [], "an actio-ts without D-26 was not silent"); // the guard, not the catch
});

test("reportStatus false reports nothing and still answers", async () => {
  const f = fake();
  const service = wired(f, { reportStatus: false, reportText: true });
  const id = await prompt(f, "what is 2+2?");
  assert.match(id, /^[0-9a-f]{8}$/);
  assert.equal(service.reply(id, "4"), true);
  const other = await prompt(f, "slow one");
  assert.equal(await cancel(f, other), null);
  assert.deepEqual(f.reports, []);
  assert.deepEqual(f.work, []);
});

// A surrogate pair across each cut: the astral characters sit at code points 59 and 79, so a cut by
// UTF-16 units would drop one or split the other.
const LONG = `${"a".repeat(59)}\u{1F600}${"b".repeat(19)}\u{1F600}${"c".repeat(30)}`;
const LONE_SURROGATE = /[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(?:[^\uD800-\uDBFF]|^)[\uDC00-\uDFFF]/;

test("the msg and the title are cut at code points, never inside a surrogate pair", async () => {
  const f = fake();
  wired(f, { reportText: true });
  const id = await prompt(f, LONG);
  const report = lastReport(f)!;
  const msg = report.msg!;
  const title = report.tasks![0]!.title!;
  assert.equal(msg, `answering orch: ${"a".repeat(59)}\u{1F600}${"b".repeat(19)}\u{1F600}`);
  assert.equal(title, `${"a".repeat(59)}\u{1F600}`);
  assert.equal([...msg.slice("answering orch: ".length)].length, 80);
  assert.equal([...title].length, 60);
  assert.equal(LONE_SURROGATE.test(msg), false, msg);
  assert.equal(LONE_SURROGATE.test(title), false, title);
  assert.ok(!JSON.stringify(f.reports).includes("ccc"), JSON.stringify(f.reports));
});
