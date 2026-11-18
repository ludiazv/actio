// D-25 outside consumer: T1, T7 and T16 run with **only the public API** of the package
// (everything from `../../src/index.js`; node builtins for the file system). If this test
// needs anything internal, the API is incomplete.
import assert from "node:assert/strict";
import fs from "node:fs";
import fsp from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { test, type TestContext } from "node:test";
import { ActioAgent, copyAttachmentsTo } from "../../src/index.js";
import type {
  ActioConfig,
  AgentOptions,
  Capability,
  CapabilityContext,
  CapabilityHandler,
  RequestOutcome,
} from "../../src/index.js";

/** A stuck exchange fails the test instead of hanging the suite. */
const opts = { timeout: 30_000 };

/** The fast config, inlined: an outside consumer writes its own config object. */
const fast = (root: string): ActioConfig => ({
  root,
  sync: "none",
  heartbeatInterval: 200,
  confirmTimeout: 1_000,
  cancelWaitTimeout: 1_000,
  announceDelay: 10,
  nuntiumDebounce: 50,
  stopGrace: 1_000,
  clock: Date.now,
});

interface Harness {
  root: string;
  agents: ActioAgent[];
}

async function harness(t: TestContext): Promise<Harness> {
  const root = await fsp.mkdtemp(path.join(os.tmpdir(), ".actio-d25-api-"));
  const h: Harness = { root, agents: [] };
  t.after(async () => {
    for (const a of h.agents) await a.stop();
    await fsp.rm(root, { recursive: true, force: true });
  });
  return h;
}

function makeAgent(h: Harness, id: string, over: Partial<AgentOptions> = {}): ActioAgent {
  const a = new ActioAgent({
    id,
    description: `${id} d25 api agent`,
    acceptsCommandsFrom: [],
    ...over,
    config: fast(h.root),
  });
  h.agents.push(a);
  return a;
}

async function waitFor(cond: () => boolean | Promise<boolean>, ms: number, what: string): Promise<void> {
  const deadline = Date.now() + ms;
  for (;;) {
    if (await cond()) return;
    if (Date.now() >= deadline) throw new Error(`timed out waiting for ${what}`);
    await new Promise((r) => setTimeout(r, 20));
  }
}

const enc = new TextEncoder();
const b64 = (u: Uint8Array): string => Buffer.from(u).toString("base64");

// --- T1: three item kinds in one exchange; the handler reads them through its paths (G1, I1, I3, H2, C2)

const T1_CAP: Capability = {
  name: "read-req",
  description: "reads the request attachments through the handler paths",
  parameters: { type: "object", properties: {}, additionalProperties: false },
  actio: {
    result: {
      type: "object",
      properties: {
        one: { type: "string" },
        two: { type: "string" },
        three: { type: "string" },
        saw: { type: "array", items: { type: "string" } },
      },
      required: ["one", "two", "three", "saw"],
    },
  },
};

test("T1: a bare path, a data item and an async generator item reach the handler's paths, and are gone after", opts, async (t) => {
  const h = await harness(t);
  const b = makeAgent(h, "beta");
  b.capability(T1_CAP, async (_p, ctx: CapabilityContext) => {
    await new Promise((r) => setTimeout(r, 300)); // the files must survive the work
    const [p1, p2, p3] = ctx.attachmentPaths;
    const [f1, f2, f3] = await Promise.all([fsp.readFile(p1), fsp.readFile(p2), fsp.readFile(p3)]);
    return { one: b64(f1), two: b64(f2), three: b64(f3), saw: ctx.attachments };
  });
  const a = makeAgent(h, "alpha");
  a.capability({ name: "echo", description: "e", parameters: { type: "object" }, actio: { result: { type: "object" } } }, (async () => ({})) as CapabilityHandler);
  await b.start();
  await a.start();
  await waitFor(() => a.agmen().has("beta"), 6_000, "beta to be discovered");

  // the three items, with distinct contents
  const srcDir = path.join(h.root, "src");
  await fsp.mkdir(srcDir, { recursive: true });
  const fileItem = path.join(srcDir, "plain.txt");
  await fsp.writeFile(fileItem, "from a file");
  const dataBytes = enc.encode("from bytes");
  let genCalls = 0;
  const genBytes = enc.encode("from an async generator");
  const gen = async (): Promise<Uint8Array> => {
    genCalls += 1;
    return genBytes;
  };
  const items = [fileItem, { name: "two.bin", data: dataBytes }, { name: "three.log", data: gen }];

  const out: RequestOutcome = await a.request("beta", "read-req", {}, { attachments: items });
  assert.equal(out.finalStatus, "confirmed");
  const r = out.response!.result as { one: string; two: string; three: string; saw: string[] };
  assert.equal(r.one, b64(enc.encode("from a file")), "the bare path item's bytes");
  assert.equal(r.two, b64(dataBytes), "the data item's bytes");
  assert.equal(r.three, b64(genBytes), "the async generator item's bytes");
  assert.equal(genCalls, 1, "the generator ran exactly once");
  // the envelope (as the handler saw it) lists <rid>.req/<name> for each item, in order
  const rid = r.saw[0].slice(0, r.saw[0].indexOf(".req"));
  assert.deepEqual(r.saw, [`${rid}.req/plain.txt`, `${rid}.req/two.bin`, `${rid}.req/three.log`]);
  // after the call resolves: neither the files nor the <rid>.req/ folder exist (C2)
  assert.equal(await fsp.stat(path.join(h.root, "forum", `${rid}.req`)).then(() => true, () => false), false, "the <rid>.req/ folder is gone");
  assert.deepEqual(await fsp.readdir(path.join(h.root, "forum")).catch(() => []), [], "the forum is empty");
});

// --- T7: the callback runs with the files present and the confirmation NOT written yet (G2, A1, A2, I5, C3)

const T7_CAP: Capability = {
  name: "give",
  description: "publishes a response attachment",
  parameters: { type: "object", properties: {}, additionalProperties: false },
  actio: { result: { type: "object", properties: { ok: { type: "boolean" } }, required: ["ok"] } },
};

test("T7: the callback sees the published file while no confirmation exists; the bytes survive the call", opts, async (t) => {
  const h = await harness(t);
  const b = makeAgent(h, "beta");
  b.capability(T7_CAP, async (_p, ctx: CapabilityContext) => {
    await ctx.publishAttachment({ name: "out/report.txt", data: enc.encode("the report body") });
    return { ok: true };
  });
  const a = makeAgent(h, "alpha");
  a.capability({ name: "echo", description: "e", parameters: { type: "object" }, actio: { result: { type: "object" } } }, (async () => ({})) as CapabilityHandler);
  await b.start();
  await a.start();
  await waitFor(() => a.agmen().has("beta"), 6_000, "beta to be discovered");

  let saved: Uint8Array | undefined;
  let conExistedAtCallback = true;
  let fileExistedAtCallback = false;
  const out = await a.request("beta", "give", {}, {
    onAttachments: async (paths, info) => {
      fileExistedAtCallback = await fsp.stat(paths[0]).then(() => true, () => false);
      conExistedAtCallback = await fsp
        .stat(path.join(h.root, "beta", "inbox", `${info.rid}.con.json`))
        .then(() => true, () => false);
      saved = await fsp.readFile(paths[0]);
    },
  });
  assert.equal(fileExistedAtCallback, true, "the file exists when the callback runs");
  assert.equal(conExistedAtCallback, false, "the confirmation is NOT written yet (A2: the callback is strictly before it)");
  assert.equal(out.finalStatus, "confirmed");
  assert.equal(Buffer.from(saved!).toString("utf8"), "the report body", "the saved bytes are exact");
  assert.deepEqual(out.attachments, [`${out.attachments[0].slice(0, out.attachments[0].indexOf(".res"))}.res/out/report.txt`], "A7: the outcome lists the published name");
  assert.match(out.attachments[0], /\.res\/out\/report\.txt$/, "the name carries the <rid>.res/ prefix");
  // within 10 s the <rid>.res/ folder is gone (C3)
  const rid = out.attachments[0].slice(0, out.attachments[0].indexOf(".res"));
  await waitFor(
    () => fsp.stat(path.join(h.root, "forum", `${rid}.res`)).then(() => false, () => true),
    10_000,
    "the <rid>.res/ folder to be gone",
  );
});

// --- T16: copyAttachmentsTo — exact copies that outlive the forum, and one error naming the failures (A8)

const T16_CAP: Capability = {
  name: "give-two",
  description: "publishes two response attachments",
  parameters: { type: "object", properties: {}, additionalProperties: false },
  actio: { result: { type: "object", properties: { ok: { type: "boolean" } }, required: ["ok"] } },
};

test("T16: the helper copies with exact bytes, the copies outlive the forum, and a missing file is named in one error", opts, async (t) => {
  const h = await harness(t);
  const b = makeAgent(h, "beta");
  b.capability(T16_CAP, async (_p, ctx: CapabilityContext) => {
    await ctx.publishAttachment({ name: "a.bin", data: enc.encode("alpha-bytes") });
    await ctx.publishAttachment({ name: "b.bin", data: enc.encode("beta-bytes") });
    return { ok: true };
  });
  const a = makeAgent(h, "alpha");
  a.capability({ name: "echo", description: "e", parameters: { type: "object" }, actio: { result: { type: "object" } } }, (async () => ({})) as CapabilityHandler);
  await b.start();
  await a.start();
  await waitFor(() => a.agmen().has("beta"), 6_000, "beta to be discovered");

  // (a) the happy case: a SYNCHRONOUS callback (the agreed type is `void | Promise<void>`) copies
  //     two files with exact bytes, kept after the forum is empty
  const copies = path.join(h.root, "copies");
  const out = await a.request("beta", "give-two", {}, {
    onAttachments: (paths, info) => {
      for (const p of paths) {
        const rel = p.slice(p.indexOf(`${info.rid}.res/`));
        const dest = path.join(copies, info.rid, rel);
        fs.mkdirSync(path.dirname(dest), { recursive: true });
        fs.copyFileSync(p, dest);
      }
    },
  });
  assert.equal(out.finalStatus, "confirmed");
  assert.equal(out.attachmentsError, undefined);
  const rid = out.attachments[0].slice(0, out.attachments[0].indexOf(".res"));
  const [nameA, nameB] = out.attachments;
  assert.equal(await fsp.readFile(path.join(copies, rid, nameA), "utf8"), "alpha-bytes", "the copy of the first attachment");
  assert.equal(await fsp.readFile(path.join(copies, rid, nameB), "utf8"), "beta-bytes", "the copy of the second attachment");
  await waitFor(
    () => fsp.stat(path.join(h.root, "forum", `${rid}.res`)).then(() => false, () => true),
    10_000,
    "the <rid>.res/ folder to be gone",
  );
  assert.equal(await fsp.readFile(path.join(copies, rid, nameA), "utf8"), "alpha-bytes", "the copy outlives the forum");
  assert.equal(await fsp.readFile(path.join(copies, rid, nameB), "utf8"), "beta-bytes", "the copy outlives the forum");

  // (b) a listed file that is missing: the error names it, the other file is still copied.
  // The consumer deletes `a.bin` inside its own window (before the helper copies): the state the
  // helper must survive is a listed file that is gone.
  const copies2 = path.join(h.root, "copies2");
  const out2 = await a.request("beta", "give-two", {}, {
    onAttachments: async (paths, info) => {
      await fsp.rm(paths[0], { force: true }); // the first listed file, gone inside the window
      await copyAttachmentsTo(copies2)(paths, info);
    },
  });
  assert.equal(out2.finalStatus, "confirmed", "the exchange is unaffected");
  const rid2 = out2.attachments[0].slice(0, out2.attachments[0].indexOf(".res"));
  const [nameA2, nameB2] = out2.attachments;
  assert.ok(out2.attachmentsError, "the attachments error is set");
  assert.match(out2.attachmentsError!, new RegExp(nameA2), "the error names the missing file");
  assert.equal(await fsp.readFile(path.join(copies2, rid2, nameB2), "utf8"), "beta-bytes", "the other file is still copied");
  assert.equal(await fsp.stat(path.join(copies2, rid2, nameA2)).then(() => true, () => false), false, "no copy of the missing file");
});