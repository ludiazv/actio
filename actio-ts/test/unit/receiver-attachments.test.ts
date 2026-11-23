// D-25 (receiver side): the availability check (109) before any work; the resolved
// `attachmentPaths`; the `publishAttachment` contract; the `<rid>.res/` cleanup.
import assert from "node:assert/strict";
import fsp from "node:fs/promises";
import path from "node:path";
import { test, type TestContext } from "node:test";
import { Receiver } from "../../src/receiver.js";
import * as diarium from "../../src/diarium.js";
import * as io from "../../src/io.js";
import type { ActioEvent, AgentContext, CapabilityEntry, CapabilityHandler, CommandHandler } from "../../src/types.js";
import type { Capability, DiariumLine, RequestBody, RequestFile, ResponseBody, ResponseFile, Spec } from "../../src/generated/types.js";
import { compileCapability } from "../../src/validate.js";
import { nonce, toIso, ulid } from "../../src/util.js";
import { fakeClock, makeRoot, waitFor } from "../helpers/index.js";

const T0 = 1_700_000_000_000;
const ISO0 = toIso(T0);

function makeSpec(over: Partial<Spec> = {}): Spec {
  return {
    id: "alpha",
    actio_version: "0.1",
    datetime: ISO0,
    description: "test receiver",
    namespaces: ["ns1"],
    accepts_commands_from: [],
    capabilities: [],
    security_support: [],
    security_posture: "trusted",
    ...over,
  };
}

function makeEntry(
  name: string,
  handler: CapabilityHandler,
): CapabilityEntry {
  const capability: Capability = {
    name,
    description: `${name} test capability`,
    parameters: { type: "object", properties: {}, additionalProperties: false },
    actio: { result: { type: "object", properties: { ok: { type: "boolean" } }, required: ["ok"] } },
  };
  return { capability, compiled: compileCapability(capability), handler, running: 0 };
}

function makeRequest(
  rid: string,
  over: { name?: string; attachments?: string[] } = {},
): RequestFile {
  return {
    rid,
    src: "beta",
    dst: "alpha",
    datetime: ISO0,
    type: "req",
    actio_version: "0.1",
    request: {
      ts: 1_700_000_000,
      nonce: nonce(),
      signature: null,
      name: over.name ?? "echo",
      parameters: null as unknown as RequestBody["parameters"],
      timeout: 0,
      attachments: over.attachments ?? [],
    },
  };
}

function makeConfirmation(req: RequestFile): { rid: string; src: string; dst: string; datetime: string; type: "req"; actio_version: string; confirmation: { ts: number; nonce: string; signature: null } } {
  return {
    rid: req.rid,
    src: req.src,
    dst: req.dst,
    datetime: ISO0,
    type: "req",
    actio_version: req.actio_version,
    confirmation: { ts: 1_700_000_010, nonce: nonce(), signature: null },
  };
}

const writeJson = (dir: string, name: string, obj: unknown): Promise<void> =>
  io.writeJsonAtomic(path.join(dir, name), obj, dir);

type ResFile = ResponseFile & { response: ResponseBody };
const readRes = (inbox: string, rid: string): Promise<ResFile | undefined> =>
  io.readJson(path.join(inbox, `${rid}.res.json`)) as Promise<ResFile | undefined>;

interface Env {
  root: string;
  agent: string;
  inbox: string;
  forum: string;
  receiver: Receiver;
}

async function makeEnv(t: TestContext, entries: CapabilityEntry[]): Promise<Env> {
  let receiver: Receiver | undefined;
  t.after(async () => {
    await receiver?.stop();
  });
  const root = await makeRoot(t);
  const agent = path.join(root, "alpha");
  const inbox = path.join(agent, "inbox");
  const forum = path.join(root, "forum");
  for (const dir of [inbox, forum]) await fsp.mkdir(dir, { recursive: true });
  const clock = fakeClock(T0);
  const events: ActioEvent[] = [];
  const diariumLines: DiariumLine[] = [];
  const ctx: AgentContext = {
    config: {
      root,
      sync: "none",
      heartbeatInterval: 200,
      confirmTimeout: 60_000,
      cancelWaitTimeout: 1_000,
      announceDelay: 10,
      nuntiumDebounce: 50,
      stopGrace: 1_000,
      reportDebounce: 1_000,
      clock,
    },
    id: "alpha",
    folders: { root, agent, inbox, forum, nuntium: path.join(root, "nuntium") },
    sync: { fsync: false, delayMs: 0, notify(): void {}, flush: () => Promise.resolve(), close: () => Promise.resolve() },
    now: () => clock(),
    spec: () => makeSpec(),
    state: () => "idle",
    emit: (event) => events.push(event),
    appendDiarium: async (line) => {
      diariumLines.push(line);
      await diarium.append(agent, line);
    },
  };
  receiver = new Receiver(
    ctx,
    {
      onWatchError: () => {},
      peerSpec: () => undefined,
      onStateChange: () => {},
      onCommandStop: async () => {},
      onCommandRestart: async () => {},
      onCommandEnable: async () => {},
      onCommandPing: async () => {},
    },
    new Map(entries.map((e) => [e.capability.name, e])),
    new Map<string, CommandHandler>(),
  );
  await receiver.start(() => {});
  return { root, agent, inbox, forum, receiver };
}

// --- The availability check (109) before any work ---------------------------------------------

test("D-25: a listed attachment that is missing is answered 109, no work starts", async (t) => {
  let ran = 0;
  const env = await makeEnv(t, [makeEntry("echo", async () => { ran += 1; return { ok: true }; })]);
  const rid = ulid();
  await writeJson(env.inbox, `${rid}.json`, makeRequest(rid, { attachments: ["in/a.bin"] }));
  await waitFor(() => readRes(env.inbox, rid).then((r) => r !== undefined), 3_000);
  const res = await readRes(env.inbox, rid);
  assert.ok(res);
  assert.equal(res.response.cancellation, false);
  assert.equal(res.response.error, true);
  assert.equal((res.response.result as { code: number }).code, 109);
  assert.match(String((res.response.result as { msg: string }).msg), /attachment_unavailable: in\/a\.bin/);
  assert.equal(ran, 0, "the handler never ran");
});

test("D-25: a listed attachment that is a DIRECTORY is answered 109", async (t) => {
  let ran = 0;
  const env = await makeEnv(t, [makeEntry("echo", async () => { ran += 1; return { ok: true }; })]);
  await fsp.mkdir(path.join(env.forum, "adir"), { recursive: true });
  const rid = ulid();
  await writeJson(env.inbox, `${rid}.json`, makeRequest(rid, { attachments: ["adir"] }));
  await waitFor(() => readRes(env.inbox, rid).then((r) => r !== undefined), 3_000);
  const res = await readRes(env.inbox, rid);
  assert.ok(res);
  assert.equal((res.response.result as { code: number }).code, 109);
  assert.equal(ran, 0);
});

test("D-25: a listed attachment with a bad name is answered 109", async (t) => {
  const env = await makeEnv(t, [makeEntry("echo", async () => ({ ok: true }))]);
  const rid = ulid();
  await writeJson(env.inbox, `${rid}.json`, makeRequest(rid, { attachments: ["../escape.bin"] }));
  await waitFor(() => readRes(env.inbox, rid).then((r) => r !== undefined), 3_000);
  const res = await readRes(env.inbox, rid);
  assert.ok(res);
  assert.equal((res.response.result as { code: number }).code, 109);
  assert.match(String((res.response.result as { msg: string }).msg), /attachment_unavailable: \.\.\/escape\.bin/);
});

test("D-25: every escape shape gets 109; the handler is not called; nothing outside the forum is read or deleted", async (t) => {
  const escapes = ["../outside.txt", "a/../../x", "a//b", "a\\b"];
  let calls = 0;
  const env = await makeEnv(t, [makeEntry("echo", async () => { calls += 1; return { ok: true }; })]);
  // a file exists at the escaped target of the first shape (outside the forum): it must not be read or deleted
  const outside = path.join(env.root, "outside.txt");
  await fsp.writeFile(outside, "outside");
  // a file exists at the escaped target of the second shape (also outside, via a/../../x)
  const outside2 = path.join(env.root, "x");
  await fsp.writeFile(outside2, "outside2");
  for (const name of escapes) {
    const rid = ulid();
    const req = makeRequest(rid, { attachments: [name] });
    await writeJson(env.inbox, `${rid}.json`, req);
    await waitFor(() => readRes(env.inbox, rid).then((r) => r !== undefined), 3_000);
    const res = (await readRes(env.inbox, rid))!;
    assert.equal(res.response.error, true, name);
    assert.equal((res.response.result as { code: number }).code, 109, name);
    assert.match(String((res.response.result as { msg: string }).msg), new RegExp(`attachment_unavailable: ${name.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}`), name);
    // the exchange still confirms: confirmation → archive, inbox empty
    await writeJson(env.inbox, `${rid}.con.json`, makeConfirmation(req));
    await waitFor(() => io.listDir(env.inbox).then((n) => n.length === 0), 3_000);
  }
  assert.equal(calls, 0, "the handler was never called");
  assert.equal(await fsp.readFile(outside, "utf8"), "outside", "the escaped target was neither read nor deleted");
  assert.equal(await fsp.readFile(outside2, "utf8"), "outside2");
});

test("D-25: a listed attachment that is a directory in the forum gets 109 (a directory is not a file)", async (t) => {
  let calls = 0;
  const env = await makeEnv(t, [makeEntry("echo", async () => { calls += 1; return { ok: true }; })]);
  await io.makeDir(path.join(env.forum, "adir"));
  const rid = ulid();
  await writeJson(env.inbox, `${rid}.json`, makeRequest(rid, { attachments: ["adir"] }));
  await waitFor(() => readRes(env.inbox, rid).then((r) => r !== undefined), 3_000);
  const res = (await readRes(env.inbox, rid))!;
  assert.equal((res.response.result as { code: number }).code, 109);
  assert.match(String((res.response.result as { msg: string }).msg), /attachment_unavailable: adir/);
  assert.equal(calls, 0);
});

test("D-25: a request whose attachments ARE available proceeds to the work", async (t) => {
  const env = await makeEnv(t, [makeEntry("echo", async (_p, ctx) => ({ ok: true, saw: ctx.attachments }))]);
  await io.makeDir(path.join(env.forum, "in"));
  await fsp.writeFile(path.join(env.forum, "in", "a.bin"), "present");
  const rid = ulid();
  await writeJson(env.inbox, `${rid}.json`, makeRequest(rid, { attachments: ["in/a.bin"] }));
  await waitFor(() => readRes(env.inbox, rid).then((r) => r !== undefined), 3_000);
  const res = await readRes(env.inbox, rid);
  assert.ok(res);
  assert.equal(res.response.error, false);
  assert.deepEqual((res.response.result as { saw: string[] }).saw, ["in/a.bin"]);
});

// --- The resolved attachmentPaths --------------------------------------------------------------

test("D-25: attachmentPaths are forum-resolved absolute paths, in list order", async (t) => {
  const seen: string[] = [];
  const env = await makeEnv(t, [
    makeEntry("echo", async (_p, ctx) => {
      seen.push(...ctx.attachmentPaths);
      return { ok: true };
    }),
  ]);
  await io.makeDir(path.join(env.forum, "a"));
  await io.makeDir(path.join(env.forum, "b"));
  await fsp.writeFile(path.join(env.forum, "a", "x.bin"), "x");
  await fsp.writeFile(path.join(env.forum, "b", "y.bin"), "y");
  const rid = ulid();
  await writeJson(env.inbox, `${rid}.json`, makeRequest(rid, { attachments: ["a/x.bin", "b/y.bin"] }));
  await waitFor(() => readRes(env.inbox, rid).then((r) => r !== undefined), 3_000);
  assert.deepEqual(seen, [path.join(env.forum, "a", "x.bin"), path.join(env.forum, "b", "y.bin")]);
});

// --- The publishAttachment contract -------------------------------------------------------------

test("D-25: publishAttachment writes to <rid>.res/<name> and returns the forum-relative name", async (t) => {
  const published: string[] = [];
  const env = await makeEnv(t, [
    makeEntry("echo", async (_p, ctx) => {
      published.push(await ctx.publishAttachment({ name: "art/out.bin", data: new TextEncoder().encode("body") }));
      return { ok: true };
    }),
  ]);
  const rid = ulid();
  await writeJson(env.inbox, `${rid}.json`, makeRequest(rid));
  await waitFor(() => readRes(env.inbox, rid).then((r) => r !== undefined), 3_000);
  const res = await readRes(env.inbox, rid);
  assert.ok(res);
  assert.equal(res.response.error, false);
  assert.deepEqual(published, [`${rid}.res/art/out.bin`]);
  assert.deepEqual(res.response.attachments, [`${rid}.res/art/out.bin`], "listed in the response");
  assert.equal(await fsp.readFile(path.join(env.forum, `${rid}.res`, "art", "out.bin"), "utf8"), "body");
});

test("D-25: a name that breaks the containment rule fails, writing nothing", async (t) => {
  const env = await makeEnv(t, [
    makeEntry("echo", async (_p, ctx) => ctx.publishAttachment({ name: "../evil.bin", data: new TextEncoder().encode("x") })),
  ]);
  const rid = ulid();
  await writeJson(env.inbox, `${rid}.json`, makeRequest(rid));
  await waitFor(() => readRes(env.inbox, rid).then((r) => r !== undefined), 3_000);
  const res = await readRes(env.inbox, rid);
  assert.ok(res);
  // the publish threw: the handler failed → an error result with a msg, and no response attachment
  assert.equal(res.response.error, true);
  assert.deepEqual(res.response.attachments, []);
  assert.deepEqual(await io.listDir(env.forum), [], "nothing was written to the forum");
});

test("D-25: a local-file item publishes its bytes (as on the request side)", async (t) => {
  let published: string | undefined;
  const env = await makeEnv(t, [
    makeEntry("echo", async (_p, ctx) => {
      published = await ctx.publishAttachment({ path: src, name: "copy.bin" });
      return { ok: true };
    }),
  ]);
  const src = path.join(env.root, "local-source.bin");
  await fsp.writeFile(src, "local bytes");
  const rid = ulid();
  await writeJson(env.inbox, `${rid}.json`, makeRequest(rid));
  await waitFor(() => readRes(env.inbox, rid).then((r) => r !== undefined), 3_000);
  const res = (await readRes(env.inbox, rid))!;
  assert.equal(res.response.error, false);
  assert.equal(published, `${rid}.res/copy.bin`);
  assert.equal(await fsp.readFile(path.join(env.forum, `${rid}.res`, "copy.bin"), "utf8"), "local bytes");
});

test("D-25: a duplicate name in the same exchange fails, writing nothing the second time", async (t) => {
  const env = await makeEnv(t, [
    makeEntry("echo", async (_p, ctx) => {
      await ctx.publishAttachment({ name: "same.bin", data: new TextEncoder().encode("one") });
      return ctx.publishAttachment({ name: "same.bin", data: new TextEncoder().encode("two") });
    }),
  ]);
  const rid = ulid();
  await writeJson(env.inbox, `${rid}.json`, makeRequest(rid));
  await waitFor(() => readRes(env.inbox, rid).then((r) => r !== undefined), 3_000);
  const res = await readRes(env.inbox, rid);
  assert.ok(res);
  assert.equal(res.response.error, true, "no silent overwrite: the second publish fails");
  assert.match(String((res.response.result as { msg: string }).msg), /already published/);
  // the first file stays listed and the exchange answers with the error result
  assert.deepEqual(res.response.attachments, [`${rid}.res/same.bin`]);
});

test("D-25: two concurrent publishes of the same name — one wins, the other is refused (no silent overwrite)", async (t) => {
  const env = await makeEnv(t, [
    makeEntry("echo", async (_p, ctx) => {
      const slow = (bytes: Uint8Array): (() => Promise<Uint8Array>) => async () => {
        await new Promise((r) => setTimeout(r, 50)); // both publishes are in flight at the same time
        return bytes;
      };
      const settled = await Promise.allSettled([
        ctx.publishAttachment({ name: "race.bin", data: slow(new TextEncoder().encode("first")) }),
        ctx.publishAttachment({ name: "race.bin", data: slow(new TextEncoder().encode("second")) }),
      ]);
      const ok = settled.filter((x) => x.status === "fulfilled");
      const err = settled.filter((x) => x.status === "rejected");
      assert.equal(ok.length, 1, "exactly one publish succeeds");
      assert.equal(err.length, 1, "the other is refused");
      assert.match(String((err[0] as PromiseRejectedResult).reason), /already published/);
      return { ok: true };
    }),
  ]);
  const rid = ulid();
  await writeJson(env.inbox, `${rid}.json`, makeRequest(rid));
  await waitFor(() => readRes(env.inbox, rid).then((r) => r !== undefined), 3_000);
  const res = await readRes(env.inbox, rid);
  assert.ok(res);
  assert.equal(res.response.error, false, "the exchange succeeds with the winner's file");
  assert.deepEqual(res.response.attachments, [`${rid}.res/race.bin`], "one entry, no duplicate");
  assert.equal(await fsp.readFile(path.join(env.forum, `${rid}.res`, "race.bin"), "utf8"), "first", "no silent overwrite");
});

test("D-25: a failing generator writes nothing and the exchange answers an error", async (t) => {
  const env = await makeEnv(t, [
    makeEntry("echo", async (_p, ctx) =>
      ctx.publishAttachment({
        name: "gen.bin",
        data: async () => {
          throw new Error("gen exploded");
        },
      }),
    ),
  ]);
  const rid = ulid();
  await writeJson(env.inbox, `${rid}.json`, makeRequest(rid));
  await waitFor(() => readRes(env.inbox, rid).then((r) => r !== undefined), 3_000);
  const res = await readRes(env.inbox, rid);
  assert.ok(res);
  assert.equal(res.response.error, true);
  assert.match(String((res.response.result as { msg: string }).msg), /gen exploded/);
  assert.deepEqual(res.response.attachments, []);
  assert.deepEqual(await io.listDir(env.forum), []);
});

// --- The <rid>.res/ folder is removed with its files at the archive ------------------------------

test("D-25: the <rid>.res/ folder is removed at the archive, files first", async (t) => {
  const env = await makeEnv(t, [
    makeEntry("echo", async (_p, ctx) => {
      await ctx.publishAttachment({ name: "f1.bin", data: new TextEncoder().encode("1") });
      await ctx.publishAttachment({ name: "sub/f2.bin", data: new TextEncoder().encode("2") });
      return { ok: true };
    }),
  ]);
  const rid = ulid();
  const req = makeRequest(rid);
  await writeJson(env.inbox, `${rid}.json`, req);
  await waitFor(() => readRes(env.inbox, rid).then((r) => r !== undefined), 3_000);
  await writeJson(env.inbox, `${rid}.con.json`, makeConfirmation(req));
  await waitFor(() => io.listDir(env.inbox).then((n) => n.length === 0), 3_000);
  await assert.rejects(fsp.access(path.join(env.forum, `${rid}.res`)), "the folder is gone");
  assert.deepEqual(await io.listDir(env.forum), [], "no leftovers in the forum");
});

// silence unused imports that future tests in this file will use
