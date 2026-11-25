// registerCompaction against a stub pi, a stub ctx and injected deps (D-24); no real pi, no
// timers. The assertions are the arguments of the injected `compact` and the handler's result.
import assert from "node:assert/strict";
import { test } from "node:test";
import type { CompactionResult, ExtensionAPI, ExtensionContext } from "@earendil-works/pi-coding-agent";
import type { Config } from "../src/config.js";
import { registerCompaction, type CompactionAuth, type CompactionDeps } from "../src/compaction.js";

/** A config with no `compactThinking`: compaction stays pi's (D-24). */
const plain: Config = {
  agentId: "pi1",
  exposePrompt: false,
  acceptPrompt: [],
  acceptCommands: [],
  disabled: false,
  json: false,
  reportActivity: false,
  cleanContext: true,
};

type Handler = (event: never, ctx: ExtensionContext) => Promise<unknown> | unknown;

/** A stub pi that records what was registered. */
function makePi() {
  const handlers: Record<string, Handler> = {};
  const pi = {
    on(event: string, handler: Handler) {
      handlers[event] = handler;
      return () => {};
    },
  } as unknown as ExtensionAPI;
  const before = () => handlers["session_before_compact"];
  return { pi, before };
}

/** A stub ctx: a model, the registry's stream path, and an `abort` that must never be called. */
function makeCtx(model: unknown) {
  const streams: unknown[][] = [];
  const aborts: number[] = [];
  const ctx = {
    model,
    modelRegistry: {
      streamSimple: (m: unknown, c: unknown, o: unknown) => {
        streams.push([m, c, o]);
        return {};
      },
    },
    abort: () => {
      aborts.push(1);
    },
  } as unknown as ExtensionContext;
  return { ctx, streams, aborts };
}

const summary: CompactionResult = { summary: "the summary", firstKeptEntryId: "e2", tokensBefore: 1200 };

/** The injected deps: the summary call recorded argument by argument, and the auth answer. */
function makeDeps(options: { auth?: CompactionAuth; fail?: Error } = {}) {
  const calls: unknown[][] = [];
  const deps: CompactionDeps = {
    compact: async (...args: unknown[]) => {
      calls.push(args);
      if (options.fail !== undefined) throw options.fail;
      return summary;
    },
    auth: async () =>
      options.auth ?? {
        ok: true,
        apiKey: "key-1",
        headers: { "x-keep": "1", "x-drop": null },
        baseUrl: "https://registry.example",
        env: { FAUX_KEY: "v" },
      },
  };
  return { deps, calls };
}

const event = (signal: AbortSignal) =>
  ({ type: "session_before_compact", preparation: { reason: "manual" }, customInstructions: "more", signal }) as never;

const physical = { id: "faux", api: "faux-api", reasoning: true };

test("compactThinking unset registers no session_before_compact handler (D-24)", () => {
  const { pi, before } = makePi();
  registerCompaction(pi, plain);
  assert.equal(before(), undefined);
});

test("set, the handler runs pi's summary at the configured level and returns its result (D-24)", async () => {
  const { pi, before } = makePi();
  const { deps, calls } = makeDeps();
  registerCompaction(pi, { ...plain, compactThinking: "low" }, deps);
  const { ctx } = makeCtx(physical);
  const signal = new AbortController().signal;
  const out = await before()!(event(signal), ctx);
  assert.deepEqual(out, { compaction: summary });
  assert.equal(calls.length, 1);
  const args = calls[0];
  // The request model carries the registry's baseUrl, as pi's own does.
  assert.deepEqual(args[1], { ...physical, baseUrl: "https://registry.example" });
  assert.equal(args[2], "key-1");
  assert.deepEqual(args[3], { "x-keep": "1" }); // a deleted header (null) is not sent
  assert.equal(args[4], "more"); // the event's customInstructions
  assert.equal(args[5], signal);
  assert.equal(args[6], "low"); // the configured level, not the session's
  assert.equal(typeof args[7], "function"); // the stream function (D-24)
  assert.deepEqual(args[8], { FAUX_KEY: "v" }); // the registry's env
  assert.equal(args.length, 9); // no retry policy, no callbacks, no sessionId
});

test("the stream function is the session's own registry path (D-24)", async () => {
  const { pi, before } = makePi();
  const { deps, calls } = makeDeps();
  registerCompaction(pi, { ...plain, compactThinking: "minimal" }, deps);
  const { ctx, streams } = makeCtx(physical);
  await before()!(event(new AbortController().signal), ctx);
  const streamFn = calls[0][7] as (m: unknown, c: unknown, o: unknown) => unknown;
  streamFn("model", "context", "options");
  assert.deepEqual(streams, [["model", "context", "options"]]);
});

test("a failed summary falls back to pi's default one (D-24)", async () => {
  const { pi, before } = makePi();
  const { deps } = makeDeps({ fail: new Error("provider refused") });
  registerCompaction(pi, { ...plain, compactThinking: "high" }, deps);
  const { ctx, aborts } = makeCtx(physical);
  const out = await before()!(event(new AbortController().signal), ctx);
  assert.equal(out, undefined);
  assert.deepEqual(aborts, []); // the handler never aborts the run it belongs to
});

test("an aborted summary is rethrown, not replaced (D-24)", async () => {
  const { pi, before } = makePi();
  const controller = new AbortController();
  controller.abort();
  const { deps } = makeDeps({ fail: new Error("cancelled") });
  registerCompaction(pi, { ...plain, compactThinking: "high" }, deps);
  const { ctx } = makeCtx(physical);
  await assert.rejects(async () => await before()!(event(controller.signal), ctx), /cancelled/);
});

test("no model, or a virtual one, falls back to pi's default (D-24)", async () => {
  for (const model of [undefined, { id: "router", api: "pi-virtual" }]) {
    const { pi, before } = makePi();
    const { deps, calls } = makeDeps();
    registerCompaction(pi, { ...plain, compactThinking: "low" }, deps);
    const { ctx } = makeCtx(model);
    const out = await before()!(event(new AbortController().signal), ctx);
    assert.equal(out, undefined);
    assert.equal(calls.length, 0);
  }
});

test("auth that is not ok falls back to pi's default, which reports the error (D-24)", async () => {
  const { pi, before } = makePi();
  const { deps, calls } = makeDeps({ auth: { ok: false, error: "no credentials for faux-api" } });
  registerCompaction(pi, { ...plain, compactThinking: "low" }, deps);
  const { ctx } = makeCtx(physical);
  const out = await before()!(event(new AbortController().signal), ctx);
  assert.equal(out, undefined);
  assert.equal(calls.length, 0);
});
