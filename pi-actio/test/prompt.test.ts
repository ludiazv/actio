// PromptService against a stub PiSurface and a stub ctx (D-12…D-17); no real pi, no timers.
import assert from "node:assert/strict";
import { test } from "node:test";
import type { ExtensionContext } from "@earendil-works/pi-coding-agent";
import { ActioError, type ActioAgent, type Capability, type CapabilityContext, type CapabilityHandler } from "actio-ts";
import { History } from "../src/history.js";
import { PromptService, type PiSurface } from "../src/prompt.js";

/** The compaction callbacks the service passes to `ctx.compact` (D-16). */
type CompactOptions = { onComplete?: () => void; onError?: (error: Error) => void };

/** A session entry as the service sees it: an id, a type, and a role for a message entry. */
interface BranchEntry {
  id: string;
  type: string;
  message?: { role: string };
}
const entry = (id: string, role: string): BranchEntry => ({ id, type: "message", message: { role } });
const other = (id: string): BranchEntry => ({ id, type: "compaction" });

/** A stub ctx: an `isIdle` flag, `abort`/`compact` spies, and the session branch. */
function makeCtx() {
  const state = {
    idle: true,
    aborted: 0,
    compacts: 0,
    autoError: true,
    compact: undefined as CompactOptions | undefined,
    branch: [] as BranchEntry[],
  };
  const ctx = {
    isIdle: () => state.idle,
    abort: () => {
      state.aborted += 1;
    },
    // Simulates a small session: the compaction fails, so `onError` fires (by default).
    compact: (options?: CompactOptions) => {
      state.compacts += 1;
      state.compact = options;
      if (state.autoError) options?.onError?.(new Error("Nothing to compact"));
    },
    sessionManager: { getBranch: () => state.branch as never },
  };
  return { state, ctx: ctx as unknown as ExtensionContext };
}

/** A stub PiSurface; `agent_end`, `agent_settled`, `context` and `turn_end` are emitted by hand. */
function makePi() {
  const sent: { text: string; deliverAs?: string }[] = [];
  type Handler = (e: never, ctx: ExtensionContext) => unknown;
  const handlers: Record<string, Handler> = {};
  const surface = {
    sendUserMessage(text: string, options?: { deliverAs?: "steer" | "followUp" }) {
      sent.push({ text, deliverAs: options?.deliverAs });
    },
    on(event: string, handler: Handler) {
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
    /** The `context` event: pi hands over the messages, and the handler may replace them. */
    context(messages: unknown[]) {
      return handlers["context"]?.({ type: "context", messages } as never, anyCtx);
    },
    turnEnd() {
      return handlers["turn_end"]?.({ type: "turn_end" } as never, anyCtx);
    },
  };
}

const assistant = (text: string) => ({ role: "assistant", content: [{ type: "text", text }] });
const capCtx = (src: string) =>
  ({ rid: "rid-1", src, signal: new AbortController().signal, attachments: [] }) as unknown as CapabilityContext;

/** A PromptService registered on a stub agent; `call` invokes a capability handler. */
function makeService(options: { cleanContext?: boolean } = {}) {
  const pi = makePi();
  const { state, ctx } = makeCtx();
  const history = new History();
  // An absent option takes the constructor's own default.
  const service = new PromptService(pi.surface, history, undefined, options.cleanContext);
  service.bind(ctx);
  const registered = new Map<string, { cap: Capability; handler: CapabilityHandler }>();
  const agent = {
    capability(cap: Capability, handler: CapabilityHandler) {
      registered.set(cap.name, { cap, handler });
    },
  } as unknown as ActioAgent;
  service.register(agent, []);
  const call = (name: string, params: unknown) => registered.get(name)!.handler(params, capCtx("peer-1"));
  const cap = (name: string) => registered.get(name)!.cap;
  return { pi, state, ctx, history, call, cap };
}

test("idle prompt runs, settles done, retrieve returns the answer and forgets", async () => {
  const h = makeService();
  const { prompt_id } = (await h.call("prompt", { msg_prompt: "hello" })) as { prompt_id: string };
  assert.match(prompt_id, /^[0-9a-f]{8}$/);
  assert.deepEqual(h.pi.sent, [{ text: "hello", deliverAs: undefined }]);
  assert.deepEqual(await h.call("retrieve", { prompt_id }), { status: "running" });
  h.pi.end([{ role: "user", content: "hello" }, assistant("echo: hello")]);
  h.pi.settled(false, h.ctx);
  assert.deepEqual(await h.call("retrieve", { prompt_id }), { status: "done", response: "echo: hello" });
  await assert.rejects(h.call("retrieve", { prompt_id }), (e: unknown) => e instanceof ActioError && e.code === 1000);
  assert.deepEqual(
    h.history.prompts.map((r) => [r.capability, r.promptId, r.outcome]),
    [
      ["prompt", prompt_id, "running"],
      ["retrieve", prompt_id, "running"],
      ["retrieve", prompt_id, "done"],
      ["retrieve", prompt_id, "error 1000"],
    ],
  );
});

test("busy prompt is queued and sent on settle", async () => {
  const h = makeService();
  h.state.idle = false;
  const { prompt_id } = (await h.call("prompt", { msg_prompt: "later" })) as { prompt_id: string };
  assert.deepEqual(h.pi.sent, []);
  assert.deepEqual(await h.call("retrieve", { prompt_id }), { status: "queued" });
  h.state.idle = true;
  h.pi.settled(false, h.ctx);
  assert.deepEqual(h.pi.sent, [{ text: "later", deliverAs: undefined }]);
  assert.deepEqual(await h.call("retrieve", { prompt_id }), { status: "running" });
});

test("asap while busy steers", async () => {
  const h = makeService();
  h.state.idle = false;
  const { prompt_id } = (await h.call("prompt", { msg_prompt: "now", asap: true })) as { prompt_id: string };
  assert.deepEqual(h.pi.sent, [{ text: "now", deliverAs: "steer" }]);
  assert.deepEqual(await h.call("retrieve", { prompt_id }), { status: "running" });
});

test("two back-to-back prompts while idle: the second is queued", async () => {
  const h = makeService();
  await h.call("prompt", { msg_prompt: "one" });
  const { prompt_id } = (await h.call("prompt", { msg_prompt: "two" })) as { prompt_id: string };
  assert.deepEqual(h.pi.sent, [{ text: "one", deliverAs: undefined }]);
  assert.deepEqual(await h.call("retrieve", { prompt_id }), { status: "queued" });
  h.pi.settled(false, h.ctx); // closes the first, then sends the second
  assert.deepEqual(h.pi.sent, [
    { text: "one", deliverAs: undefined },
    { text: "two", deliverAs: undefined },
  ]);
});

test("cancel a queued prompt forgets it", async () => {
  const h = makeService();
  h.state.idle = false;
  const { prompt_id } = (await h.call("prompt", { msg_prompt: "nope" })) as { prompt_id: string };
  assert.equal(await h.call("cancel", { prompt_id }), null);
  await assert.rejects(h.call("retrieve", { prompt_id }), /unknown prompt_id/);
  h.state.idle = true;
  h.pi.settled(false, h.ctx);
  assert.deepEqual(h.pi.sent, []);
  assert.deepEqual(h.history.prompts[1], {
    at: h.history.prompts[1].at,
    src: "peer-1",
    capability: "cancel",
    promptId: prompt_id,
    outcome: "cancelled",
  });
});

test("cancel a running prompt aborts the run", async () => {
  const h = makeService();
  const { prompt_id } = (await h.call("prompt", { msg_prompt: "stop" })) as { prompt_id: string };
  assert.equal(await h.call("cancel", { prompt_id }), null);
  assert.equal(h.state.aborted, 1);
  await assert.rejects(h.call("cancel", { prompt_id }), /unknown prompt_id/);
});

test("unknown prompt_id is ActioError 1000 (cancel and retrieve)", async () => {
  const h = makeService();
  await assert.rejects(h.call("cancel", { prompt_id: "deadbeef" }), (e: unknown) => {
    return e instanceof ActioError && e.code === 1000 && e.message === "unknown prompt_id deadbeef";
  });
  await assert.rejects(h.call("retrieve", { prompt_id: "deadbeef" }), (e: unknown) => {
    return e instanceof ActioError && e.code === 1000 && e.message === "unknown prompt_id deadbeef";
  });
});

test("compact returns null even when onError fires", async () => {
  const h = makeService();
  assert.equal(await h.call("compact", {}), null);
  assert.equal(h.state.compacts, 1);
  assert.equal(h.history.prompts.at(-1)?.outcome, "compact");
});

test("compact defers while busy; the queue runs on onComplete; asap queues during compaction", async () => {
  const h = makeService();
  h.state.autoError = false;
  await h.call("prompt", { msg_prompt: "first" });
  assert.equal(await h.call("compact", {}), null);
  h.pi.settled(false, h.ctx);
  assert.equal(h.state.compacts, 1);
  const plain = (await h.call("prompt", { msg_prompt: "after" })) as { prompt_id: string };
  const hurry = (await h.call("prompt", { msg_prompt: "hurry", asap: true })) as { prompt_id: string };
  assert.deepEqual(await h.call("retrieve", { prompt_id: plain.prompt_id }), { status: "queued" });
  assert.deepEqual(await h.call("retrieve", { prompt_id: hurry.prompt_id }), { status: "queued" });
  h.state.compact!.onComplete?.();
  h.state.compact!.onError?.(new Error("late")); // pi fires onError after a throwing onComplete; once is once
  assert.deepEqual(h.pi.sent.map((s) => s.text), ["first", "after"]);
});

// -- clean context (D-22) -----------------------------------------------------------------------
// The flag is observed through what the cut does: the `context` filter and the `turn_end` draft.
const CUT_SUMMARY = "The earlier conversation was cleared for a new prompt.";
const umsg = (text: string) => ({ role: "user", content: text });
const amsg = (text: string) => ({ role: "assistant", content: text });
const summaryMsg = () => ({ role: "compactionSummary", content: "an older summary" });
const draft = (firstKeptEntryId: string) => ({
  entries: [{ type: "compaction", summary: CUT_SUMMARY, firstKeptEntryId }],
});

test("clean_context absent with cleanContext true cuts: the filter, then the draft (D-22)", async () => {
  const h = makeService({ cleanContext: true });
  // An empty branch has no mark: the prompt's entry is the first user entry of the run (D-22).
  await h.call("prompt", { msg_prompt: "fresh" });
  h.state.branch.push(entry("e1", "user"));
  const messages = [summaryMsg(), umsg("one"), amsg("a"), umsg("fresh")];
  assert.deepEqual(h.pi.context(messages), { messages: [umsg("fresh")] });
  assert.deepEqual(h.pi.turnEnd(), draft("e1"));
});

test("clean_context false continues the context: no filter, no draft (D-22)", async () => {
  const h = makeService({ cleanContext: true });
  h.state.branch = [entry("e1", "user")];
  await h.call("prompt", { msg_prompt: "keep", clean_context: false });
  h.state.branch.push(entry("e2", "user"));
  assert.equal(h.pi.context([umsg("one"), umsg("keep")]), undefined);
  assert.equal(h.pi.turnEnd(), undefined);
});

test("clean_context absent with cleanContext false, or by default, continues the context (D-22)", async () => {
  for (const options of [{ cleanContext: false }, {}]) {
    const h = makeService(options);
    h.state.branch = [entry("e1", "user")];
    await h.call("prompt", { msg_prompt: "keep" });
    h.state.branch.push(entry("e2", "user"));
    assert.equal(h.pi.context([umsg("one"), umsg("keep")]), undefined);
    assert.equal(h.pi.turnEnd(), undefined);
  }
});

test("a clean prompt queued first is clean when the settle sends it (D-22, D-14)", async () => {
  const h = makeService({ cleanContext: true });
  h.state.idle = false;
  h.state.branch = [entry("e1", "user")];
  await h.call("prompt", { msg_prompt: "fresh" }); // queued: nothing is marked while queued (D-22)
  assert.equal(h.pi.context([umsg("one")]), undefined);
  assert.equal(h.pi.turnEnd(), undefined);
  h.state.idle = true;
  h.pi.settled(false, h.ctx); // the settle sends it, and the send marks the cut
  h.state.branch.push(entry("e2", "user"));
  assert.deepEqual(h.pi.context([umsg("one"), umsg("fresh")]), { messages: [umsg("fresh")] });
  assert.deepEqual(h.pi.turnEnd(), draft("e2"));
});

test("asap with clean_context true is refused 1001, idle and busy: no id, nothing queued (D-22)", async () => {
  for (const idle of [true, false]) {
    const h = makeService({ cleanContext: true });
    h.state.idle = idle;
    await assert.rejects(
      h.call("prompt", { msg_prompt: "x", asap: true, clean_context: true }),
      (e: unknown) =>
        e instanceof ActioError && e.code === 1001 && e.message === "clean_context cannot be combined with asap",
    );
    // `error 1001` recorded, with no prompt_id: none was drawn.
    assert.deepEqual(h.history.prompts, [
      { at: h.history.prompts[0].at, src: "peer-1", capability: "prompt", outcome: "error 1001" },
    ]);
    h.state.idle = true;
    h.pi.settled(false, h.ctx);
    assert.deepEqual(h.pi.sent, []); // and nothing was queued
  }
});

test("asap with clean_context absent is accepted, and is not clean (D-22)", async () => {
  const h = makeService({ cleanContext: true });
  h.state.idle = false;
  h.state.branch = [entry("e1", "user")];
  await h.call("prompt", { msg_prompt: "steer", asap: true });
  assert.deepEqual(h.pi.sent, [{ text: "steer", deliverAs: "steer" }]);
  h.state.branch.push(entry("e2", "user"));
  assert.equal(h.pi.context([umsg("one"), umsg("steer")]), undefined);
  assert.equal(h.pi.turnEnd(), undefined);
});

test("the prompt schema publishes clean_context with the config default (D-22)", () => {
  const published = (cleanContext?: boolean) =>
    (makeService({ cleanContext }).cap("prompt").parameters as { properties: Record<string, unknown> })
      .properties.clean_context;
  assert.deepEqual(published(true), { type: "boolean", default: true });
  assert.deepEqual(published(false), { type: "boolean", default: false });
  assert.deepEqual(published(), { type: "boolean", default: false }); // the constructor's default
});

test("the filter acts only while a cut is pending, and the draft is written once (D-22)", async () => {
  const h = makeService({ cleanContext: true });
  h.state.branch = [entry("e1", "user")];
  assert.equal(h.pi.context([umsg("one")]), undefined); // no cut pending: the messages stand
  assert.equal(h.pi.turnEnd(), undefined);
  await h.call("prompt", { msg_prompt: "fresh" });
  h.state.branch.push(entry("e2", "user"));
  const messages = [summaryMsg(), umsg("one"), amsg("a"), umsg("fresh")];
  assert.deepEqual(h.pi.context(messages), { messages: [umsg("fresh")] });
  assert.deepEqual(h.pi.context(messages), { messages: [umsg("fresh")] }); // the run's next model call
  assert.deepEqual(h.pi.turnEnd(), draft("e2"));
  assert.equal(h.pi.context(messages), undefined); // the cut is written: pi projects it from now on
  assert.equal(h.pi.turnEnd(), undefined);
});

test("an asap prompt steered in before the first model call stays after the cut (D-22)", async () => {
  const h = makeService({ cleanContext: true });
  h.state.branch = [entry("e1", "user")];
  await h.call("prompt", { msg_prompt: "fresh" }); // clean, sent at once
  h.state.branch.push(entry("e2", "user")); // the clean prompt's entry
  h.state.idle = false;
  await h.call("prompt", { msg_prompt: "hurry", asap: true }); // steers into the same run
  h.state.branch.push(entry("e3", "user"));
  const messages = [umsg("one"), amsg("a"), umsg("fresh"), umsg("hurry")];
  assert.deepEqual(h.pi.context(messages), { messages: [umsg("fresh"), umsg("hurry")] });
  assert.deepEqual(h.pi.turnEnd(), draft("e2")); // the cut keeps the clean prompt's entry, not the steered one
});

test("a clean prompt cancelled before turn_end leaves the cut pending (D-22)", async () => {
  const h = makeService({ cleanContext: true });
  h.state.branch = [entry("e1", "user")];
  const { prompt_id } = (await h.call("prompt", { msg_prompt: "fresh" })) as { prompt_id: string };
  assert.equal(await h.call("cancel", { prompt_id }), null); // cancelled: no turn_end in between
  assert.equal(h.pi.turnEnd(), undefined); // its entry never reached the branch: still pending
  h.state.branch.push(entry("e2", "user")); // the next run's user entry writes it
  assert.deepEqual(h.pi.turnEnd(), draft("e2"));
});

test("a run the pi user starts writes no cut and is not filtered (D-22)", async () => {
  const h = makeService({ cleanContext: true });
  h.state.branch = [entry("e1", "user")];
  h.pi.settled(false, h.ctx); // a settle with no prompt service prompt behind it
  h.state.branch.push(entry("e2", "user"));
  assert.equal(h.pi.context([umsg("one"), umsg("typed by the user")]), undefined);
  assert.equal(h.pi.turnEnd(), undefined);
});
