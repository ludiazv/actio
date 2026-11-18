// D-25 e2e: the full attachment lifecycle on real files — the <rid>.req/ and <rid>.res/ layout,
// the response-attachments callback with the ready `copyAttachmentsTo` helper, the H1 109 after
// the requestor gave up (D-17), the B4 strict-UTF-8 inbox rule, the B1 restart-delay clamp, and
// the A3 CLI-through-a-symlink entry point.
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import fsp from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { test, type TestContext } from "node:test";
import { fileURLToPath } from "node:url";
import { ActioAgent, clampRestartDelay, copyAttachmentsTo, RESTART_DELAY_MAX_SECONDS } from "../../src/index.js";
import * as io from "../../src/io.js";
import { validateDiarium } from "../../src/validate.js";
import { nonce, toIso, ulid } from "../../src/util.js";
import { fastConfig, waitFor } from "../helpers/index.js";
import { sleep } from "../../src/util.js";
import type { ActioConfig, ActioEvent, AgentOptions, CapabilityContext, CapabilityHandler } from "../../src/types.js";
import type { Capability, DiariumLine } from "../../src/generated/types.js";

/** A stuck exchange fails the test instead of hanging the suite. */
const opts = { timeout: 30_000 };

const projectRoot = path.resolve(fileURLToPath(import.meta.url), "../../..");

const OK_RESULT = { type: "object", properties: { ok: { type: "boolean" } }, required: ["ok"] } as const;

const ECHO: Capability = {
  name: "echo",
  description: "echoes the text it gets",
  parameters: { type: "object", properties: { text: { type: "string" } }, required: ["text"], additionalProperties: false },
  actio: { result: { type: "object", properties: { text: { type: "string" } }, required: ["text"] } },
};

/** Publishes one response attachment, then answers. */
const GIVE: Capability = {
  name: "give",
  description: "publishes a response attachment",
  parameters: { type: "object", properties: {}, additionalProperties: false },
  actio: { result: { type: "object", properties: { published: { type: "string" } }, required: ["published"] } },
};

/** Blocks until its AbortSignal fires, then reports. */
const WAIT: Capability = {
  name: "wait",
  description: "blocks until cancelled",
  parameters: { type: "object", properties: {}, additionalProperties: false },
  actio: { result: { type: "object", properties: { ok: { type: "boolean" } }, required: ["ok"] } },
};

/** Returns the content of its first request attachment. */
const ECHO_ATT: Capability = {
  name: "echo-att",
  description: "returns the content of its first attachment",
  parameters: { type: "object", properties: {}, additionalProperties: false },
  actio: { result: { type: "object", properties: { content: { type: "string" } }, required: ["content"] } },
};

/** Issues an outbound request and reports its result (the p8 grace shape). */
const TRIGGER: Capability = {
  name: "trigger",
  description: "issues an outbound request and reports its result",
  parameters: { type: "object", properties: {}, additionalProperties: false },
  actio: { result: { type: "object", properties: { echoed: { type: "string" }, status: { type: "string" } }, required: ["echoed", "status"] } },
};

/** Publishes one response attachment, then blocks until cancelled. */
const PUB_WAIT: Capability = {
  name: "publish-wait",
  description: "publishes, then blocks until cancelled",
  parameters: { type: "object", properties: {}, additionalProperties: false },
  actio: { result: { type: "object", properties: { ok: { type: "boolean" } }, required: ["ok"] } },
};

const echoHandler: CapabilityHandler = async (params) => ({ text: `echo: ${(params as { text: string }).text}` });

const enc = new TextEncoder();

interface Harness {
  root: string;
  agents: ActioAgent[];
}

function makeAgent(
  h: Harness,
  id: string,
  over: Partial<AgentOptions> = {},
  timers: Partial<ActioConfig> = {},
): { agent: ActioAgent; events: ActioEvent[] } {
  const events: ActioEvent[] = [];
  const a = new ActioAgent({
    id,
    description: `${id} d25 e2e agent`,
    acceptsCommandsFrom: [],
    ...over,
    config: { ...fastConfig(h.root, Date.now), ...timers },
  });
  a.on("event", (e) => events.push(e));
  h.agents.push(a);
  return { agent: a, events };
}

async function harness(t: TestContext): Promise<Harness> {
  const root = await fsp.mkdtemp(path.join(os.tmpdir(), ".actio-d25-"));
  const h: Harness = { root, agents: [] };
  t.after(async () => {
    for (const a of h.agents) await a.stop();
    await fsp.rm(root, { recursive: true, force: true });
  });
  return h;
}

const forumNames = (root: string): Promise<string[]> => io.listDir(path.join(root, "forum"));
const inboxNames = (root: string, id: string): Promise<string[]> => io.listDir(path.join(root, id, "inbox"));

const diaries = async (root: string, id: string): Promise<DiariumLine[]> => {
  const file = path.join(root, id, "diarium.jsonl");
  if (!(await io.exists(file))) return [];
  return (await fsp.readFile(file, "utf8")).split("\n").filter(Boolean).map((l) => JSON.parse(l) as DiariumLine);
};

// --- the full round trip: request items + a published response item + the copy callback ------------

test("the full D-25 round trip: <rid>.req/ in, <rid>.res/ out, copyAttachmentsTo keeps its copies", opts, async (t) => {
  const h = await harness(t);
  const copies = path.join(h.root, "alpha-copies");
  const { agent: b } = makeAgent(h, "beta");
  b.capability(ECHO, echoHandler);
  b.capability(GIVE, async (_p, ctx) => {
    const name = await ctx.publishAttachment({ name: "out/report.bin", data: new TextEncoder().encode("the report") });
    return { published: name };
  });
  const a = makeAgent(h, "alpha");
  a.agent.capability(ECHO, echoHandler);
  await b.start();
  await a.agent.start();
  await waitFor(() => a.agent.agmen().has("beta"), 6_000);

  const srcDir = path.join(h.root, "src");
  await fsp.mkdir(srcDir, { recursive: true });
  const att = path.join(srcDir, "input.txt");
  await fsp.writeFile(att, "request payload");

  const out = await a.agent.request("beta", "give", {}, {
    attachments: [att],
    onAttachments: copyAttachmentsTo(copies),
  });
  assert.equal(out.finalStatus, "confirmed");
  assert.equal(out.response?.error, false);
  const { published } = out.response!.result as { published: string };
  assert.match(published, /\.res\/out\/report\.bin$/);
  assert.deepEqual(out.attachments, [published], "A7: the outcome lists them");

  // the ready callback kept its copies, under <dir>/<rid>/<forum-relative name> (the name itself
  // carries the <rid>.res/ prefix: the rid appears twice, spec-literal)
  const rid = published.slice(0, published.indexOf(".res"));
  assert.equal(
    await fsp.readFile(path.join(copies, rid, `${rid}.res`, "out", "report.bin"), "utf8"),
    "the report",
  );
  // the forum ends empty on both counts (B5 and C3) — the receiver's archive runs when it sees
  // the confirmation, so wait for it
  await waitFor(() => forumNames(h.root).then((n) => n.length === 0), 8_000);
  assert.deepEqual(await forumNames(h.root), []);
  assert.deepEqual(await inboxNames(h.root, "beta"), []);
  // both diaria validate, both confirmed
  const aLines = await diaries(h.root, "alpha");
  const bLines = await diaries(h.root, "beta");
  for (const l of [...aLines, ...bLines]) assert.ok(validateDiarium(l).ok);
  assert.equal(aLines.filter((l) => l.event === "outreq").length, 1);
  assert.equal(bLines.filter((l) => l.event === "inreq").length, 1);
});

// --- H1 + D-17: the requestor's files are gone by the time the receiver starts (crash, no can) -----

test("a receiver that starts after the requestor's files are gone answers 109 (H1, D-17)", opts, async (t) => {
  const h = await harness(t);
  // beta is NOT started: its inbox will hold a pending request when it starts (D-4). Simulate a
  // requestor that wrote the envelope and its <rid>.req/ items and then died (or gave up) WITHOUT
  // a cancellation: the items are gone, the envelope is not. No requestor is involved, so the
  // envelope is written directly (the E3-108 idiom).
  const rid = ulid();
  const forum = path.join(h.root, "forum");
  await fsp.mkdir(path.join(forum, `${rid}.req`), { recursive: true });
  await fsp.writeFile(path.join(forum, `${rid}.req`, "input.txt"), "request payload");
  const req = {
    rid,
    src: "alpha",
    dst: "beta",
    datetime: toIso(Date.now()),
    type: "req",
    actio_version: "0.1",
    request: {
      ts: Math.floor(Date.now() / 1000),
      nonce: nonce(),
      signature: null,
      name: "echo",
      parameters: { text: "x" },
      timeout: 0,
      attachments: [`${rid}.req/input.txt`],
    },
  };
  await fsp.mkdir(path.join(h.root, "beta", "inbox"), { recursive: true });
  await fsp.writeFile(path.join(h.root, "beta", "inbox", `${rid}.json`), JSON.stringify(req));
  // the requestor's files are gone by the time beta starts
  await fsp.rm(path.join(forum, `${rid}.req`), { recursive: true, force: true });

  // beta starts: its initial scan (D-4) picks up the pending request; H1 sees that the
  // attachments are gone → 109. The short confirmTimeout lets the exchange archive on its own.
  const { agent: b } = makeAgent(h, "beta", {}, { confirmTimeout: 500 });
  b.capability(ECHO, echoHandler);
  await b.start();
  await waitFor(() => diaries(h.root, "beta").then((l) => l.some((x) => x.event === "inreq")), 8_000);
  const bLines = await diaries(h.root, "beta");
  const inreq = bLines.find((l) => l.event === "inreq")!;
  const ex = inreq.event_data as { res: { response: { error: boolean; result: { code: number; msg: string } } } | null };
  assert.equal(ex.res?.response.error, true);
  assert.equal(ex.res?.response.result.code, 109);
  assert.match(ex.res!.response.result.msg, /attachment_unavailable/);
  // the 109 response is the single response; the exchange archives unconfirmed (no requestor left)
  await waitFor(() => inboxNames(h.root, "beta").then((n) => n.length === 0), 8_000);
  assert.deepEqual(await forumNames(h.root), []);
});

// --- B4: a malformed (non-UTF-8) inbox file is ignored, not a crash ----------------------------------

test("B4: a .json inbox file with invalid UTF-8 is ignored once, stays in the inbox, no crash", opts, async (t) => {
  const h = await harness(t);
  const { agent: b } = makeAgent(h, "beta");
  b.capability(ECHO, echoHandler);
  const { agent: a } = makeAgent(h, "alpha");
  a.capability(ECHO, echoHandler);
  await b.start();
  await a.start();
  await waitFor(() => a.agmen().has("beta"), 6_000);

  const bad = path.join(h.root, "beta", "inbox", "notjson.bin.json");
  // 0xff is not a valid UTF-8 start byte
  await fsp.writeFile(bad, new Uint8Array([0xff, 0xfe, 0x01, 0x02]));
  // the agent keeps working: a normal request goes through
  const out = await a.request("beta", "echo", { text: "still alive" }, { timeout: 5 });
  assert.equal(out.finalStatus, "confirmed");
  // the malformed file is still there (an ignored file is not deleted by the library)
  assert.ok(await io.exists(bad));
  // one ignore log line for it (D-11: one line per file)
  const bLines = await diaries(h.root, "beta");
  const ignores = bLines.filter((l) => l.event === "log" && String(l.event_data).includes("notjson.bin.json"));
  assert.equal(ignores.length, 1, `the malformed file is ignored exactly once, got: ${bLines.filter((l) => l.event === "log").map((l) => String(l.event_data)).join(" | ")}`);
});

// --- B1: the restart delay is clamped -----------------------------------------------------------------

test("B1: the restart delay is clamped to 0..60 seconds", () => {
  assert.equal(clampRestartDelay(-5), 0);
  assert.equal(clampRestartDelay(0), 0);
  assert.equal(clampRestartDelay(1.5), 1.5);
  assert.equal(clampRestartDelay(60), 60);
  assert.equal(clampRestartDelay(9_999), RESTART_DELAY_MAX_SECONDS, "a commander cannot keep the agent down");
  assert.equal(clampRestartDelay(Number.NaN), 0);
  assert.equal(clampRestartDelay(Number.POSITIVE_INFINITY), RESTART_DELAY_MAX_SECONDS);
});

// --- A3: the CLI entry point works through a symlink ----------------------------------------------------

test("A3: the CLI entry point runs through a symlink (no silent exit 0)", opts, async (t) => {
  const root = await fsp.mkdtemp(path.join(os.tmpdir(), ".actio-d25-cli-"));
  t.after(() => fsp.rm(root, { recursive: true, force: true }));
  const cli = path.join(projectRoot, "src", "cli.ts");
  const link = path.join(root, "actio-cli.mjs");
  await fsp.symlink(cli, link);
  // no arguments → the usage line on stderr and exit 1. The pre-fix behavior was a silent exit 0.
  const r = spawnSync(process.execPath, ["--import", "tsx", link], {
    cwd: projectRoot,
    encoding: "utf8",
    env: { ...process.env, ACTIO_DIR: root, ACTIO_SYNC: "none" },
    timeout: 20_000,
  });
  assert.equal(r.status, 1, `usage must print, stderr was: ${r.stderr}`);
  assert.match(r.stderr, /usage: actio/);
});

// --- T2: a cancelled exchange keeps its request attachments until the end (C2-cancel) -----------------

test("T2: a cancelled exchange keeps the request attachments for the handler, and deletes them at the end", opts, async (t) => {
  const h = await harness(t);
  const { agent: b } = makeAgent(h, "beta");
  let sawAfterCancel: boolean | undefined;
  b.capability(WAIT, async (_p, ctx: CapabilityContext) => {
    await new Promise<void>((r) => {
      if (ctx.signal.aborted) return r();
      ctx.signal.addEventListener("abort", () => r(), { once: true });
    });
    const [p] = ctx.attachmentPaths;
    sawAfterCancel = await fsp.stat(p!).then(() => true, () => false);
    return { ok: true };
  });
  const { agent: a } = makeAgent(h, "alpha");
  a.capability(ECHO, echoHandler);
  await b.start();
  await a.start();
  await waitFor(() => a.agmen().has("beta"), 6_000);
  const src = path.join(h.root, "src.txt");
  await fsp.writeFile(src, "payload");
  const controller = new AbortController();
  const p = a.request("beta", "wait", {}, { attachments: [src], signal: controller.signal, timeout: 60 });
  await sleep(500); // the handler is parked on its signal
  controller.abort();
  const out = await p;
  assert.equal(out.finalStatus, "cancelled");
  assert.equal(sawAfterCancel, true, "the attachments were still there when the handler woke from the cancel");
  // after the exchange ends: the files and the <rid>.req/ folder are gone (B4 deletes nothing; the end does)
  await waitFor(() => fsp.readdir(path.join(h.root, "forum")).then((n) => n.length === 0), 8_000);
});

// --- T5: two concurrent requestors attaching the same name --------------------------------------------

test("T5: two concurrent requestors attaching data.bin each get their own content back", opts, async (t) => {
  const h = await harness(t);
  const { agent: b } = makeAgent(h, "beta");
  b.capability(ECHO_ATT, async (_p, ctx: CapabilityContext) => ({ content: await fsp.readFile(ctx.attachmentPaths[0]!, "utf8") }));
  const { agent: a1 } = makeAgent(h, "alpha1");
  const { agent: a2 } = makeAgent(h, "alpha2");
  a1.capability(ECHO, echoHandler);
  a2.capability(ECHO, echoHandler);
  await b.start();
  await a1.start();
  await a2.start();
  await waitFor(() => a1.agmen().has("beta") && a2.agmen().has("beta"), 6_000);
  const [o1, o2] = await Promise.all([
    a1.request("beta", "echo-att", {}, { attachments: [{ name: "data.bin", data: enc.encode("content-one") }] }),
    a2.request("beta", "echo-att", {}, { attachments: [{ name: "data.bin", data: enc.encode("content-two") }] }),
  ]);
  assert.equal(o1.finalStatus, "confirmed");
  assert.equal(o2.finalStatus, "confirmed");
  assert.equal((o1.response?.result as { content: string }).content, "content-one", "no cross-talk: the rid prefix isolates the names");
  assert.equal((o2.response?.result as { content: string }).content, "content-two");
  await waitFor(() => fsp.readdir(path.join(h.root, "forum")).then((n) => n.length === 0), 8_000);
});

// --- T8: the same exchange as T7 without a callback -----------------------------------------------------

test("T8: without a callback the outcome lists the attachments, and nothing is created outside the root", opts, async (t) => {
  const h = await harness(t);
  const { agent: b } = makeAgent(h, "beta");
  b.capability(GIVE, async (_p, ctx) => {
    const name = await ctx.publishAttachment({ name: "out/report.txt", data: enc.encode("the report") });
    return { published: name };
  });
  const { agent: a } = makeAgent(h, "alpha");
  a.capability(ECHO, echoHandler);
  await b.start();
  await a.start();
  await waitFor(() => a.agmen().has("beta"), 6_000);
  const out = await a.request("beta", "give", {}, {}); // no onAttachments
  assert.equal(out.finalStatus, "confirmed");
  assert.equal(out.attachmentsError, undefined);
  assert.equal(out.attachments.length, 1);
  assert.match(out.attachments[0]!, /\.res\/out\/report\.txt$/);
  // nothing is created outside the Actio root: the forum ends empty, the inboxes end empty
  await waitFor(() => fsp.readdir(path.join(h.root, "forum")).then((n) => n.length === 0), 8_000);
  assert.deepEqual(await fsp.readdir(path.join(h.root, "beta", "inbox")).catch(() => []), []);
});

// --- T12: a cancelled exchange deletes the published response attachments too (C3-cancel) --------------

test("T12: a cancelled exchange deletes the published response attachments; the cancellation response lists []", opts, async (t) => {
  const h = await harness(t);
  const { agent: b } = makeAgent(h, "beta");
  b.capability(PUB_WAIT, async (_p, ctx: CapabilityContext) => {
    await ctx.publishAttachment({ name: "early.bin", data: enc.encode("early") });
    await new Promise<void>((r) => {
      if (ctx.signal.aborted) return r();
      ctx.signal.addEventListener("abort", () => r(), { once: true });
    });
    return { ok: true };
  });
  const { agent: a } = makeAgent(h, "alpha");
  a.capability(ECHO, echoHandler);
  await b.start();
  await a.start();
  await waitFor(() => a.agmen().has("beta"), 6_000);
  const controller = new AbortController();
  const p = a.request("beta", "publish-wait", {}, { signal: controller.signal, timeout: 60 });
  const forum = path.join(h.root, "forum");
  await waitFor(() => fsp.readdir(forum).then((n) => n.some((x) => x.endsWith(".res"))), 6_000); // published
  controller.abort();
  const out = await p;
  assert.equal(out.finalStatus, "cancelled");
  assert.equal(out.response?.cancellation, true);
  assert.deepEqual(out.response?.attachments, [], "the cancellation response lists []");
  await waitFor(() => fsp.readdir(forum).then((n) => n.length === 0), 10_000); // the <rid>.res/ folder is gone (C3)
});
// --- T15b: a callback that ignores the signal — the stop's bound is the stop's bound (R4-1) -------------

test("T15b: a callback that ignores the signal — stop() returns at the bound, the exchange ends abandoned, the late return writes nothing", { timeout: 15_000 }, async (t) => {
  const h = await harness(t);
  const { agent: b } = makeAgent(h, "beta");
  b.capability(WAIT, async (_p, ctx: CapabilityContext) => {
    // accepts, never responds: the test writes the response file itself
    await new Promise<void>((r) => {
      if (ctx.signal.aborted) return r();
      ctx.signal.addEventListener("abort", () => r(), { once: true });
    });
    return { ok: true };
  });
  const { agent: a } = makeAgent(h, "alpha");
  a.capability(ECHO, echoHandler);
  await b.start();
  await a.start();
  await waitFor(() => a.agmen().has("beta"), 6_000);

  let release!: () => void;
  const hold = new Promise<void>((r) => { release = r; });
  let callbackStarted = false;
  const p = a.request("beta", "wait", {}, {
    onAttachments: async () => {
      callbackStarted = true;
      await hold; // ignores info.signal entirely
    },
  });
  const inbox = path.join(h.root, "beta", "inbox");
  await waitFor(() => fsp.readdir(inbox).then((n) => n.some((x) => x.endsWith(".json"))), 6_000);
  const names = await fsp.readdir(inbox);
  const reqName = names.find((x) => x.endsWith(".json"))!;
  const rid = reqName.slice(0, -5);
  const req = JSON.parse(await fsp.readFile(path.join(inbox, reqName), "utf8")) as {
    src: string;
    dst: string;
    type: string;
    actio_version: string;
  };
  // the response file (as the peer would write it): lists one response attachment
  const forum = path.join(h.root, "forum");
  await fsp.mkdir(path.join(forum, `${rid}.res`), { recursive: true });
  await fsp.writeFile(path.join(forum, `${rid}.res`, "out.bin"), "b");
  await fsp.writeFile(path.join(inbox, `${rid}.res.json`), JSON.stringify({
    // the response repeats the request header unswapped (D-11 compares it field by field)
    rid,
    src: req.src,
    dst: req.dst,
    datetime: toIso(Date.now()),
    type: req.type,
    actio_version: req.actio_version,
    response: {
      ts: Math.floor(Date.now() / 1000),
      nonce: nonce(),
      signature: null,
      error: false,
      cancellation: false,
      result: { ok: true },
      attachments: [`${rid}.res/out.bin`],
    },
  }));
  await waitFor(() => callbackStarted, 6_000, 50); // the response is captured (the callback is running)

  // alpha stops: the callback ignores the signal; the stop must return at the bound (stopGrace 1 s)
  const t0 = Date.now();
  await a.stop();
  const elapsed = Date.now() - t0;
  assert.ok(elapsed < 4_000, `stop() returned at the bound (took ${elapsed} ms; bound is 2x1 s + 2 s)`);

  const out = await p;
  assert.equal(out.finalStatus, "abandoned", "the exchange ends as an outstanding request at stop");
  assert.deepEqual(out.attachments, [`${rid}.res/out.bin`], "keeps the response's attachments");
  assert.equal(out.attachmentsError, undefined);
  assert.equal(out.response?.error, false);
  assert.equal(await io.exists(path.join(inbox, `${rid}.con.json`)), false, "no confirmation was written");
  const aLines = (await diaries(h.root, "alpha")).filter((l) => l.event === "outreq");
  assert.equal(aLines.length, 1, "exactly one outreq line for the rid");
  assert.equal((aLines[0]!.event_data as { final_status: string }).final_status, "abandoned");

  // release the callback: its late return must write nothing
  release();
  await sleep(500);
  assert.equal(await io.exists(path.join(inbox, `${rid}.con.json`)), false, "the late return wrote no confirmation");
  assert.equal((await diaries(h.root, "alpha")).filter((l) => l.event === "outreq").length, 1, "the late return wrote no diarium line");
});

// --- T15: a callback that returns when its signal fires confirms within the bound ---------------------

test("T15: a callback that returns when its signal fires confirms — one outreq, the receiver confirms too", { timeout: 10_000 }, async (t) => {
  const h = await harness(t);
  const { agent: b } = makeAgent(h, "beta");
  b.capability(
    WAIT,
    async (_p, ctx: CapabilityContext) => {
      await new Promise<void>((r) => {
        if (ctx.signal.aborted) return r();
        ctx.signal.addEventListener("abort", () => r(), { once: true });
      });
      return { ok: true };
    },
  );
  const { agent: a } = makeAgent(h, "alpha");
  a.capability(ECHO, echoHandler);
  await b.start();
  await a.start();
  await waitFor(() => a.agmen().has("beta"), 6_000);

  let callbackStarted = false;
  const p = a.request("beta", "wait", {}, {
    onAttachments: async (_paths, info) => {
      callbackStarted = true;
      // cooperative: returns as soon as the stop fires its deadline signal
      await new Promise<void>((r) => {
        if (info.signal.aborted) return r();
        info.signal.addEventListener("abort", () => r(), { once: true });
      });
    },
  });
  const inbox = path.join(h.root, "beta", "inbox");
  await waitFor(() => fsp.readdir(inbox).then((n) => n.some((x) => x.endsWith(".json"))), 6_000);
  const names = await fsp.readdir(inbox);
  const reqName = names.find((x) => x.endsWith(".json"))!;
  const rid = reqName.slice(0, -5);
  const req = JSON.parse(await fsp.readFile(path.join(inbox, reqName), "utf8")) as {
    src: string;
    dst: string;
    type: string;
    actio_version: string;
  };
  const forum = path.join(h.root, "forum");
  await fsp.mkdir(path.join(forum, `${rid}.res`), { recursive: true });
  await fsp.writeFile(path.join(forum, `${rid}.res`, "out.bin"), "b");
  // the response ts is 60 s in the future so the deadline (ts + 1 s − 15 s) is still ahead at
  // capture: the callback WAITS for the stop's signal instead of an already-fired one.
  await fsp.writeFile(path.join(inbox, `${rid}.res.json`), JSON.stringify({
    rid,
    src: req.src,
    dst: req.dst,
    datetime: toIso(Date.now()),
    type: req.type,
    actio_version: req.actio_version,
    response: {
      ts: Math.floor(Date.now() / 1000) + 60,
      nonce: nonce(),
      signature: null,
      error: false,
      cancellation: false,
      result: { ok: true },
      attachments: [`${rid}.res/out.bin`],
    },
  }));
  await waitFor(() => callbackStarted, 6_000, 50); // the callback is running (waiting for the signal)

  const t0 = Date.now();
  await a.stop();
  const elapsed = Date.now() - t0;
  assert.ok(elapsed < 3_000, `stop() returned within stopGrace + 2 s (took ${elapsed} ms)`);

  const out = await p;
  // R4-10 fix: the callback returned within the bound, so the exchange goes on as normal and
  // CONFIRMS — one owner, decided once, at the post-callback check.
  assert.equal(out.finalStatus, "confirmed", "a callback that returns within the bound confirms");
  assert.deepEqual(out.attachments, [`${rid}.res/out.bin`]);
  // NOTE: the con file is transient — the receiver reads it and archives (removing it), so its
  // presence at assert time is a race; both diarios below are the durable record.
  const aLines = (await diaries(h.root, "alpha")).filter((l) => l.event === "outreq");
  assert.equal(aLines.length, 1, "exactly one outreq line for the rid");
  assert.equal((aLines[0]!.event_data as { final_status: string }).final_status, "confirmed");
  await waitFor(async () => (await diaries(h.root, "beta")).filter((l) => l.event === "inreq").length === 1, 6_000);
  const bLines = (await diaries(h.root, "beta")).filter((l) => l.event === "inreq");
  assert.equal((bLines[0]!.event_data as { final_status: string }).final_status, "confirmed", "the receiver's inreq is confirmed");
});

// --- T15d: the stop race (R4-9) — the callback schedules stop() with setImmediate and returns ---------

test("T15d: the stop race — stop() starts a tick after the callback returns; one record, both diarios agree (20 runs)", { timeout: 10_000 }, async (t) => {
  for (let i = 0; i < 20; i++) {
    const h = await harness(t);
    const { agent: b } = makeAgent(h, "beta");
    b.capability(
      WAIT,
      async (_p, ctx: CapabilityContext) => {
        await new Promise<void>((r) => {
          if (ctx.signal.aborted) return r();
          ctx.signal.addEventListener("abort", () => r(), { once: true });
        });
        return { ok: true };
      },
    );
    const { agent: a } = makeAgent(h, "alpha");
    a.capability(ECHO, echoHandler);
    await b.start();
    await a.start();
    await waitFor(() => a.agmen().has("beta"), 3_000);

    let stopP: Promise<void> | undefined;
    const p = a.request("beta", "wait", {}, {
      onAttachments: async () => {
        // the p5 race: the stop starts on the next check-phase turn, after the callback returned
        setImmediate(() => {
          stopP = a.stop();
        });
      },
    });
    const inbox = path.join(h.root, "beta", "inbox");
    await waitFor(() => fsp.readdir(inbox).then((n) => n.some((x) => x.endsWith(".json"))), 3_000);
    const names = await fsp.readdir(inbox);
    const reqName = names.find((x) => x.endsWith(".json"))!;
    const rid = reqName.slice(0, -5);
    const req = JSON.parse(await fsp.readFile(path.join(inbox, reqName), "utf8")) as {
      src: string;
      dst: string;
      type: string;
      actio_version: string;
    };
    const forum = path.join(h.root, "forum");
    await fsp.mkdir(path.join(forum, `${rid}.res`), { recursive: true });
    await fsp.writeFile(path.join(forum, `${rid}.res`, "out.bin"), "b");
    await fsp.writeFile(path.join(inbox, `${rid}.res.json`), JSON.stringify({
      rid,
      src: req.src,
      dst: req.dst,
      datetime: toIso(Date.now()),
      type: req.type,
      actio_version: req.actio_version,
      response: {
        ts: Math.floor(Date.now() / 1000),
        nonce: nonce(),
        signature: null,
        error: false,
        cancellation: false,
        result: { ok: true },
        attachments: [`${rid}.res/out.bin`],
      },
    }));

    const out = await p; // resolves when the committed completion finishes
    assert.ok(stopP, `run ${i}: the stop was scheduled`);
    await stopP; // the stop finished, including the committed-I/O wait

    // the exchange is recorded exactly once, and both diarios agree on the status
    const aLines = (await diaries(h.root, "alpha")).filter((l) => l.event === "outreq");
    assert.equal(aLines.length, 1, `run ${i}: exactly one outreq line (got ${aLines.length})`);
    const aStatus = (aLines[0]!.event_data as { final_status: string }).final_status;
    assert.equal(aStatus, out.finalStatus, `run ${i}: the outreq status (${aStatus}) equals the outcome (${out.finalStatus})`);
    await waitFor(async () => (await diaries(h.root, "beta")).filter((l) => l.event === "inreq").length === 1, 3_000);
    const bLines = (await diaries(h.root, "beta")).filter((l) => l.event === "inreq");
    const bStatus = (bLines[0]!.event_data as { final_status: string }).final_status;
    assert.equal(bStatus, aStatus, `run ${i}: the receiver's inreq (${bStatus}) agrees with the outreq (${aStatus})`);

    await b.stop();
    await fsp.rm(h.root, { recursive: true, force: true });
  }
});

// --- R4-13: a request made during the stop's bound is refused (the p6 shape) -------------------------

test("R4-13: a request made during the stop's bound is refused — the p6 shape is closed (Y1 is unreachable)", { timeout: 10_000 }, async (t) => {
  const h = await harness(t);
  const { agent: b } = makeAgent(h, "beta");
  b.capability(ECHO, echoHandler);
  b.capability(
    WAIT,
    async (_p, ctx: CapabilityContext) => {
      await new Promise<void>((r) => {
        if (ctx.signal.aborted) return r();
        ctx.signal.addEventListener("abort", () => r(), { once: true });
      });
      return { ok: true };
    },
  );
  const { agent: a } = makeAgent(h, "alpha");
  a.capability(ECHO, echoHandler);
  await b.start();
  await a.start();
  await waitFor(() => a.agmen().has("beta"), 6_000);

  // exchange 1: a callback that ignores its signal holds the stop's bound (stopGrace 1 s)
  let cbStarted = false;
  const p = a.request("beta", "wait", {}, {
    onAttachments: async () => {
      cbStarted = true;
      await new Promise<void>(() => {}); // ignores the signal
    },
  });
  const inbox = path.join(h.root, "beta", "inbox");
  await waitFor(() => fsp.readdir(inbox).then((n) => n.some((x) => x.endsWith(".json") && !x.includes(".res."))), 6_000);
  const names = await fsp.readdir(inbox);
  const reqName = names.find((x) => x.endsWith(".json") && !x.includes(".res."))!;
  const rid = reqName.slice(0, -5);
  const req = JSON.parse(await fsp.readFile(path.join(inbox, reqName), "utf8")) as {
    src: string;
    dst: string;
    type: string;
    actio_version: string;
  };
  const forum = path.join(h.root, "forum");
  await fsp.mkdir(path.join(forum, `${rid}.res`), { recursive: true });
  await fsp.writeFile(path.join(forum, `${rid}.res`, "out.bin"), "b");
  await fsp.writeFile(path.join(inbox, `${rid}.res.json`), JSON.stringify({
    rid,
    src: req.src,
    dst: req.dst,
    datetime: toIso(Date.now()),
    type: req.type,
    actio_version: req.actio_version,
    response: {
      ts: Math.floor(Date.now() / 1000),
      nonce: nonce(),
      signature: null,
      error: false,
      cancellation: false,
      result: { ok: true },
      attachments: [`${rid}.res/out.bin`],
    },
  }));
  await waitFor(() => cbStarted, 6_000, 50); // the callback is running (the bound will run)

  const stopP = a.stop();
  // 300 ms into the stop: the requestor's bound is running
  await sleep(300);
  // the p6 shape: a request made during the stop (the bound is inside step 4, where the requestor
  // is stopped) is refused by the REQUESTOR with "the agent is stopping" — beta serves echo, so
  // without the refusal the request would go out
  await assert.rejects(a.request("beta", "echo", { text: "x" }), /the agent is stopping/, "a request during the stop's bound is refused by the requestor");
  await stopP; // returns at the bound
  const out = await p;
  assert.equal(out.finalStatus, "abandoned", "exchange 1 ends as an outstanding request at stop");
  // nothing was written for the refused request: every outreq line is for exchange 1's rid
  const aLines = (await diaries(h.root, "alpha")).filter((l) => l.event === "outreq");
  assert.ok(aLines.length >= 1, "exchange 1 has outreq lines");
  for (const l of aLines) {
    assert.equal((l.event_data as { req: { rid: string } }).req.rid, rid, "no outreq line for the refused request");
  }
});

// --- R4-14: a request made while the agent is stopping is refused (the p7 shape) ---------------------

test("R4-14: a request made while the agent is stopping is refused — no outreq line after inactive (the p7 shape)", { timeout: 10_000 }, async (t) => {
  const h = await harness(t);
  const { agent: b } = makeAgent(h, "beta");
  b.capability(ECHO, echoHandler);
  b.capability(
    WAIT,
    async (_p, ctx: CapabilityContext) => {
      await new Promise<void>((r) => {
        if (ctx.signal.aborted) return r();
        ctx.signal.addEventListener("abort", () => r(), { once: true });
      });
      return { ok: true };
    },
  );
  const { agent: a } = makeAgent(h, "alpha");
  a.capability(ECHO, echoHandler);
  await b.start();
  await a.start();
  await waitFor(() => a.agmen().has("beta"), 6_000);

  // a callback that ignores its signal holds the requestor's bound, so the agent is `stopping`
  // (and its requestor stopped) for the whole window below
  let cbStarted = false;
  const p = a.request("beta", "wait", {}, {
    onAttachments: async () => {
      cbStarted = true;
      await new Promise<void>(() => {}); // ignores the signal
    },
  });
  const inbox = path.join(h.root, "beta", "inbox");
  await waitFor(() => fsp.readdir(inbox).then((n) => n.some((x) => x.endsWith(".json") && !x.includes(".res."))), 6_000);
  const names = await fsp.readdir(inbox);
  const reqName = names.find((x) => x.endsWith(".json") && !x.includes(".res."))!;
  const rid = reqName.slice(0, -5);
  const req = JSON.parse(await fsp.readFile(path.join(inbox, reqName), "utf8")) as {
    src: string;
    dst: string;
    type: string;
    actio_version: string;
  };
  const forum = path.join(h.root, "forum");
  await fsp.mkdir(path.join(forum, `${rid}.res`), { recursive: true });
  await fsp.writeFile(path.join(forum, `${rid}.res`, "out.bin"), "b");
  await fsp.writeFile(path.join(inbox, `${rid}.res.json`), JSON.stringify({
    rid,
    src: req.src,
    dst: req.dst,
    datetime: toIso(Date.now()),
    type: req.type,
    actio_version: req.actio_version,
    response: {
      ts: Math.floor(Date.now() / 1000),
      nonce: nonce(),
      signature: null,
      error: false,
      cancellation: false,
      result: { ok: true },
      attachments: [`${rid}.res/out.bin`],
    },
  }));
  await waitFor(() => cbStarted, 6_000, 50);

  const stopP = a.stop();
  // 300 ms into the stop: the requestor is stopped and the bound is running; the agent is `stopping`
  await sleep(300);
  // R4-14: a request made from step 4 on is refused by the requestor with "the agent is stopping"
  // — beta serves echo, so without the refusal the request would go out
  await assert.rejects(a.request("beta", "echo", { text: "x" }), /the agent is stopping/, "a request while stopping is refused by the requestor");
  await stopP; // returns at the bound
  const out = await p;
  assert.equal(out.finalStatus, "abandoned", "the held exchange ends as an outstanding request at stop");
  // the refused request wrote nothing: no outreq line after `status: inactive`
  const lines = await diaries(h.root, "alpha");
  const inactiveIdx = lines.findIndex((l) => l.event === "status" && (l.event_data as unknown as string) === "inactive");
  assert.ok(inactiveIdx >= 0, "the agent published inactive");
  assert.equal(
    lines.slice(inactiveIdx + 1).filter((l) => l.event === "outreq").length,
    0,
    "no outreq line after inactive (the p7 defect is closed)",
  );
  // and every outreq line in the diarium belongs to the held exchange
  for (const l of lines.filter((l) => l.event === "outreq")) {
    assert.equal((l.event_data as { req: { rid: string } }).req.rid, rid, "no outreq line for the refused request");
  }
});

// --- R4-14 (the p8 shape): a handler's request started during the grace is confirmed ------------------

test("R4-14 (p8): a handler's request started during the grace is confirmed — the client gets the result", { timeout: 15_000 }, async (t) => {
  const h = await harness(t);
  const { agent: b } = makeAgent(h, "beta");
  b.capability(ECHO, echoHandler);
  const { agent: a } = makeAgent(h, "alpha");
  let handlerStarted = false;
  let releaseHandler: (() => void) | undefined;
  const handlerGate = new Promise<void>((r) => {
    releaseHandler = r;
  });
  a.capability(TRIGGER, async () => {
    handlerStarted = true;
    // hold until the stop is underway, so the request is issued DURING the grace (step 2): the
    // requestor is not stopped yet (R4-14's refusal starts at step 4), so the request goes out
    // and confirms
    await handlerGate;
    const out = await a.request("beta", "echo", { text: "grace" });
    const res = out.response?.result as { text?: string } | undefined;
    if (out.finalStatus !== "confirmed" || res?.text === undefined) {
      throw new Error(`the handler's request did not confirm: ${out.finalStatus}`);
    }
    return { echoed: res.text, status: out.finalStatus };
  });
  const { agent: g } = makeAgent(h, "gamma");
  g.capability(ECHO, echoHandler);
  await b.start();
  await a.start();
  await g.start();
  await waitFor(() => a.agmen().has("beta"), 6_000);
  await waitFor(() => g.agmen().has("alpha"), 6_000);

  const gP = g.request("alpha", "trigger", {});
  // the handler is running (held on the gate) inside alpha's receiver — the grace (step 2) now
  // has in-flight work to wait for, and alpha's requestor is still open
  await waitFor(() => handlerStarted, 6_000, 25);
  const stopP = a.stop();
  // 100 ms in: step 1 is done and the grace is running (the handler keeps workingCount > 0),
  // so the request issued now starts DURING the grace
  await sleep(100);
  releaseHandler!();
  const gOut = await gP;
  assert.equal(gOut.finalStatus, "confirmed", "the client's call confirmed (the handler finished inside the grace)");
  const res = gOut.response?.result as { echoed?: string; status?: string } | undefined;
  assert.equal(res?.echoed, "echo: grace", "the client got the handler's result (the request went out during the grace)");
  assert.equal(res?.status, "confirmed");
  await stopP;
  // the handler's request is recorded as confirmed in alpha's diarium
  const aLines = (await diaries(h.root, "alpha")).filter((l) => l.event === "outreq");
  assert.ok(
    aLines.some((l) => (l.event_data as { final_status: string }).final_status === "confirmed"),
    "the handler's outreq is confirmed",
  );
});

// --- R4-16 (the p9 shape): a command issued after the stop is refused ---------------------------------

test("R4-16 (p9): a command issued while the agent is in C1 is refused — no outreq line after inactive", { timeout: 10_000 }, async (t) => {
  const h = await harness(t);
  let marked = false;
  const { agent: b } = makeAgent(h, "beta", { acceptsCommandsFrom: ["alpha"] });
  b.capability(ECHO, echoHandler);
  b.onCommand("mark", async () => {
    marked = true;
  });
  // announceDelay 500 widens the C1→C2 window (the `inactive` line is in, the deinit is not),
  // so the refused command is made while the requestor is stopped and the agent is not yet deinited
  const { agent: a } = makeAgent(h, "alpha", {}, { announceDelay: 500 });
  a.capability(ECHO, echoHandler);
  await b.start();
  await a.start();
  await waitFor(() => a.agmen().has("beta"), 6_000);

  const stopP = a.stop();
  await waitFor(
    async () =>
      (await diaries(h.root, "alpha")).some(
        (l) => l.event === "status" && (l.event_data as unknown as string) === "inactive",
      ),
    6_000,
    25,
  );
  // R4-16: a new command is refused by the requestor with "the agent is stopping"
  await assert.rejects(a.command("beta", "mark"), /the agent is stopping/, "a command in C1 is refused by the requestor");
  await stopP;
  // nothing was sent: no outreq line after `status: inactive`, the peer's inbox is empty, the
  // command handler never ran
  const lines = await diaries(h.root, "alpha");
  const inactiveIdx = lines.findIndex((l) => l.event === "status" && (l.event_data as unknown as string) === "inactive");
  assert.ok(inactiveIdx >= 0, "the agent published inactive");
  assert.equal(
    lines.slice(inactiveIdx + 1).filter((l) => l.event === "outreq").length,
    0,
    "no outreq line after inactive (the p9 defect is closed)",
  );
  assert.deepEqual(await fsp.readdir(path.join(h.root, "beta", "inbox")), [], "no command envelope reached the peer");
  assert.equal(marked, false, "the command handler never ran");
});

// --- R4-16 (D-9 step 2): a command sent during the grace still goes out -------------------------------

test("R4-16: a command sent during the grace (step 2) goes out — outreq sent, the peer processes it", { timeout: 15_000 }, async (t) => {
  const h = await harness(t);
  let marked = 0;
  const { agent: b } = makeAgent(h, "beta", { acceptsCommandsFrom: ["alpha"] });
  b.capability(ECHO, echoHandler);
  b.onCommand("mark", async () => {
    marked += 1;
  });
  const { agent: a } = makeAgent(h, "alpha");
  let handlerStarted = false;
  let releaseHandler: (() => void) | undefined;
  const handlerGate = new Promise<void>((r) => {
    releaseHandler = r;
  });
  a.capability(TRIGGER, async () => {
    handlerStarted = true;
    // hold until the stop is underway, so the command is sent DURING the grace (step 2): the
    // requestor is not stopped yet (the R4-16 refusal starts at step 4), so the command goes out
    await handlerGate;
    const rid = await a.command("beta", "mark", { x: 1 });
    return { echoed: rid, status: "sent" };
  });
  const { agent: g } = makeAgent(h, "gamma");
  g.capability(ECHO, echoHandler);
  await b.start();
  await a.start();
  await g.start();
  await waitFor(() => a.agmen().has("beta"), 6_000);
  await waitFor(() => g.agmen().has("alpha"), 6_000);

  const gP = g.request("alpha", "trigger", {});
  await waitFor(() => handlerStarted, 6_000, 25);
  const stopP = a.stop();
  // 100 ms in: step 1 is done and the grace is running (the handler keeps workingCount > 0),
  // so the command sent now goes out during the grace
  await sleep(100);
  releaseHandler!();
  const gOut = await gP;
  assert.equal(gOut.finalStatus, "confirmed", "the client's call confirmed (the handler finished inside the grace)");
  const res = gOut.response?.result as { echoed?: string } | undefined;
  const rid = res?.echoed;
  assert.ok(rid, "the handler got a rid for its command");
  await stopP;
  // the command went out: alpha's diarium records `outreq` sent for the rid, and the peer ran it
  const aLines = (await diaries(h.root, "alpha")).filter((l) => l.event === "outreq");
  assert.ok(
    aLines.some(
      (l) =>
        (l.event_data as { req: { rid: string } }).req.rid === rid &&
        (l.event_data as { final_status: string }).final_status === "sent",
    ),
    "the in-grace command has its outreq sent line",
  );
  assert.equal(marked, 1, "the peer processed the command");
});
