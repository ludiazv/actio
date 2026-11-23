// Activity and the prompt service against a stub agent that records the reports (D-23); no real
// pi, no timers. Everything asserted is a recorded call or a capability answer, never a field.
import assert from "node:assert/strict";
import { test } from "node:test";
import type { ExtensionContext } from "@earendil-works/pi-coding-agent";
import { ActioError, type ActioAgent, type Capability, type CapabilityContext, type CapabilityHandler } from "actio-ts";
import { Activity } from "../src/activity.js";
import { History } from "../src/history.js";
import { PromptService, type PiSurface } from "../src/prompt.js";

/** A stub agent: it records `report` and `reportWork`, and can refuse both (D-23). */
function makeAgent(throwing = false) {
  const reports: unknown[] = [];
  const work: { name: string; running: number; queue: number }[] = [];
  const registered = new Map<string, CapabilityHandler>();
  const agent = {
    capability(cap: Capability, handler: CapabilityHandler) {
      registered.set(cap.name, handler);
    },
    report(options: unknown) {
      if (throwing) throw new TypeError("stub agent: report refused");
      reports.push(options);
    },
    reportWork(name: string, counts: { running: number; queue: number }) {
      if (throwing) throw new RangeError("stub agent: reportWork refused");
      work.push({ name, ...counts });
    },
  } as unknown as ActioAgent;
  return { agent, reports, work, registered };
}

/** The compaction callbacks the service passes to `ctx.compact` (D-16). */
type CompactOptions = { onComplete?: () => void; onError?: (error: Error) => void };

/** A stub ctx: an `isIdle` flag, and `abort`/`compact` spies. */
function makeCtx() {
  const state = { idle: true, aborted: 0, compacts: 0, autoError: true, compact: undefined as CompactOptions | undefined };
  const ctx = {
    isIdle: () => state.idle,
    abort: () => {
      state.aborted += 1;
    },
    compact: (options?: CompactOptions) => {
      state.compacts += 1;
      state.compact = options;
      if (state.autoError) options?.onError?.(new Error("Nothing to compact"));
    },
    // The cut reads the branch; these tests are about the reports, so the session stays empty.
    sessionManager: { getBranch: () => [] as never },
  };
  return { state, ctx: ctx as unknown as ExtensionContext };
}

/** A stub PiSurface; `agent_end` and `agent_settled` are emitted by hand. */
function makePi() {
  const sent: { text: string; deliverAs?: string }[] = [];
  type Handler = (e: never, ctx: ExtensionContext) => void;
  const handlers: { agent_end?: Handler; agent_settled?: Handler } = {};
  const surface = {
    sendUserMessage(text: string, options?: { deliverAs?: "steer" | "followUp" }) {
      sent.push({ text, deliverAs: options?.deliverAs });
    },
    on(event: "agent_end" | "agent_settled", handler: Handler) {
      handlers[event] = handler;
      return () => {};
    },
  } as unknown as PiSurface;
  const anyCtx = {} as unknown as ExtensionContext;
  return {
    sent,
    surface,
    end(messages: unknown[]) {
      handlers.agent_end?.({ type: "agent_end", messages } as never, anyCtx);
    },
    settled(aborted: boolean, ctx: ExtensionContext) {
      handlers.agent_settled?.({ type: "agent_settled", aborted } as never, ctx);
    },
  };
}

const assistant = (text: string) => ({ role: "assistant", content: [{ type: "text", text }] });
const capCtx = (src: string) =>
  ({ rid: "rid-1", src, signal: new AbortController().signal, attachments: [] }) as unknown as CapabilityContext;

/** A PromptService on an Activity on a stub agent; `call` invokes a capability handler. */
function makeService(options: { exposePrompt?: boolean; throwing?: boolean } = {}) {
  const pi = makePi();
  const { state, ctx } = makeCtx();
  const history = new History();
  const agent = makeAgent(options.throwing ?? false);
  const activity = new Activity(agent.agent, options.exposePrompt ?? true);
  const service = new PromptService(pi.surface, history, activity);
  service.bind(ctx);
  service.register(agent.agent, []);
  const call = (name: string, params: unknown) => agent.registered.get(name)!(params, capCtx("peer-1"));
  // The reported values, in order, as the peer's `status.json` would show them.
  const counts = () => agent.work.map((w) => [w.name, w.running, w.queue]);
  const busy = () => agent.reports.filter((r) => r !== null && "busy" in (r as object)).map((r) => (r as { busy: boolean }).busy);
  const msgs = () => agent.reports.filter((r) => r !== null && "msg" in (r as object)).map((r) => (r as { msg: string | null }).msg);
  return { pi, state, ctx, history, call, counts, busy, msgs };
}

// -- item 6: busy -----------------------------------------------------------------------------

test("busy flips on a pi run and back to idle, and only a flip reports (D-23)", () => {
  const agent = makeAgent();
  const activity = new Activity(agent.agent, false);
  activity.setRun(true);
  activity.setRun(true); // the same value again: actio-ts D-26 has no equality check of its own
  activity.setRun(false);
  activity.setRun(false);
  assert.deepEqual(agent.reports, [{ busy: true }, { busy: false }]);
});

test("busy holds through a compaction and clears when it fails (D-23)", () => {
  const agent = makeAgent();
  const activity = new Activity(agent.agent, false);
  activity.setRun(true);
  activity.setCompaction(true);
  activity.setRun(false); // the run ended, the compaction has not: still busy, no report
  assert.deepEqual(agent.reports, [{ busy: true }]);
  activity.setCompaction(false); // `session_compact_failed` closes a compaction too
  assert.deepEqual(agent.reports, [{ busy: true }, { busy: false }]);
});

test("a running prompt makes the agent busy with no pi run, and it clears when the prompt ends (D-23, D-14)", () => {
  const agent = makeAgent();
  const activity = new Activity(agent.agent, true);
  activity.setPromptWork({ running: 1, queue: 0, compacting: false, msg: "prompt aaaaaaaa from peer-1" });
  activity.setPromptWork({ running: 0, queue: 0, compacting: false, msg: null });
  assert.deepEqual(agent.reports, [
    { busy: true },
    { msg: "prompt aaaaaaaa from peer-1" },
    { busy: false },
    { msg: null },
  ]);
  assert.deepEqual(agent.work, [
    { name: "prompt", running: 1, queue: 0 },
    { name: "prompt", running: 0, queue: 0 },
  ]);
});

test("with exposePrompt off busy is still reported and reportWork is never called (D-23)", () => {
  const agent = makeAgent();
  const activity = new Activity(agent.agent, false);
  activity.setRun(true);
  activity.setPromptWork({ running: 2, queue: 3, compacting: false, msg: "prompt aaaaaaaa from peer-1" });
  assert.deepEqual(agent.reports, [{ busy: true }]);
  assert.deepEqual(agent.work, []);
});

test("Activity alone: the compacting flag holds busy and reports no prompt running (D-23, D-16)", () => {
  const agent = makeAgent();
  const activity = new Activity(agent.agent, true);
  activity.setPromptWork({ running: 0, queue: 1, compacting: true, msg: null });
  assert.deepEqual(agent.reports, [{ busy: true }]);
  // The count names prompts only: a peer must not see one running.
  assert.deepEqual(agent.work, [{ name: "prompt", running: 0, queue: 1 }]);
  activity.setPromptWork({ running: 0, queue: 1, compacting: false, msg: null });
  assert.deepEqual(agent.reports, [{ busy: true }, { busy: false }]);
  assert.deepEqual(agent.work.length, 1); // the counts did not change, so nothing was reported
});

// -- item 7: the work counts and msg ----------------------------------------------------------

test("work counts follow each transition of the queue and the run (D-23)", async () => {
  const h = makeService();
  const first = (await h.call("prompt", { msg_prompt: "one" })) as { prompt_id: string };
  const second = (await h.call("prompt", { msg_prompt: "two" })) as { prompt_id: string };
  // Accepted: one sent, one queued.
  assert.deepEqual(h.counts(), [
    ["prompt", 1, 0],
    ["prompt", 1, 1],
  ]);
  assert.deepEqual(h.busy(), [true]);
  assert.deepEqual(h.msgs(), [`prompt ${first.prompt_id} from peer-1`]);
  // The settle ends the first and sends the second.
  h.pi.end([assistant("a")]);
  h.pi.settled(false, h.ctx);
  assert.deepEqual(h.counts(), [
    ["prompt", 1, 0],
    ["prompt", 1, 1],
    ["prompt", 0, 1],
    ["prompt", 1, 0],
  ]);
  assert.deepEqual(h.msgs(), [
    `prompt ${first.prompt_id} from peer-1`,
    null,
    `prompt ${second.prompt_id} from peer-1`,
  ]);
  // The settle ends the second: nothing runs, and `msg` is cleared (D-23).
  h.pi.end([assistant("b")]);
  h.pi.settled(false, h.ctx);
  assert.deepEqual(h.counts().at(-1), ["prompt", 0, 0]);
  assert.deepEqual(h.msgs().at(-1), null);
  assert.deepEqual(h.busy(), [true, false, true, false]);
});

test("a cancel changes the reported work (D-23, D-15)", async () => {
  const h = makeService();
  h.state.idle = false;
  const { prompt_id } = (await h.call("prompt", { msg_prompt: "queued" })) as { prompt_id: string };
  assert.deepEqual(h.counts(), [["prompt", 0, 1]]);
  assert.equal(await h.call("cancel", { prompt_id }), null);
  assert.deepEqual(h.counts().at(-1), ["prompt", 0, 0]);
});

test("the prompt service: a deferred compaction holds busy and reports no prompt running (D-23, D-16)", async () => {
  const h = makeService();
  h.state.autoError = false;
  await h.call("prompt", { msg_prompt: "first" });
  assert.equal(await h.call("compact", {}), null); // deferred: the run is in flight (D-16)
  h.pi.settled(false, h.ctx); // the settle ends the prompt and starts the compaction
  assert.deepEqual(h.counts(), [
    ["prompt", 1, 0],
    ["prompt", 0, 0], // the compaction in flight adds no running prompt
  ]);
  assert.deepEqual(h.busy(), [true, false, true]);
  h.state.compact!.onComplete?.();
  assert.deepEqual(h.busy(), [true, false, true, false]);
  assert.deepEqual(h.counts().at(-1), ["prompt", 0, 0]);
});

// -- item 8: a report never breaks a prompt ---------------------------------------------------

test("an agent whose report and reportWork throw changes no capability answer (D-23)", async () => {
  const h = makeService({ throwing: true });
  const { prompt_id } = (await h.call("prompt", { msg_prompt: "hello" })) as { prompt_id: string };
  assert.match(prompt_id, /^[0-9a-f]{8}$/);
  assert.deepEqual(h.pi.sent, [{ text: "hello", deliverAs: undefined }]);
  assert.deepEqual(await h.call("retrieve", { prompt_id }), { status: "running" });
  h.pi.end([{ role: "user", content: "hello" }, assistant("echo: hello")]);
  h.pi.settled(false, h.ctx);
  assert.deepEqual(await h.call("retrieve", { prompt_id }), { status: "done", response: "echo: hello" });
  assert.equal(await h.call("compact", {}), null); // its callback reports too, and throws
  await assert.rejects(h.call("cancel", { prompt_id: "deadbeef" }), (e: unknown) => e instanceof ActioError && e.code === 1000);
});
