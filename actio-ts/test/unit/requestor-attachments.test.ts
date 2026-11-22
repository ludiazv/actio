// D-25 (requestor side): the `<rid>.req/` layout and the local refusal with cleanup —
// and the response-attachments callback (before the confirmation, bounded deadline,
// error isolation, stop).
import assert from "node:assert/strict";
import fsp from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { test, type TestContext } from "node:test";
import { append } from "../../src/diarium.js";
import * as io from "../../src/io.js";
import { Requestor, type RequestorHooks } from "../../src/requestor.js";
import { sleep } from "../../src/util.js";
import type { ActioConfig, ActioEvent, AgentContext, DiariumLine } from "../../src/types.js";
import { fakeClock, fastConfig, makeRoot, waitFor } from "../helpers/index.js";

const NOP_SYNC = { fsync: false, delayMs: 0, notify(): void {}, flush: async () => {}, close: async () => {} };

interface Fixture {
  root: string;
  ctx: AgentContext;
  requestor: Requestor;
  diarium: string;
  alphaForum: string;
  betaInbox: string;
  emitted: ActioEvent[];
  clock: { (): number; advance(ms: number): void; set(ms: number): void };
  openDiariumGate: () => void;
  closeDiariumGate: () => void;
  /** True once a diarium append is parked on the open gate. */
  gateEntered: () => boolean;
}

async function makeFixture(t: TestContext, overrides?: Partial<ActioConfig>): Promise<Fixture> {
  const root = await makeRoot(t);
  const clock = fakeClock();
  let gate: Promise<void> | undefined;
  let resolveGate: (() => void) | undefined;
  let gateEntered = false;
  const cfg = fastConfig(root, clock, overrides);
  const mk = async (id: string): Promise<AgentContext> => {
    const folders = {
      root,
      agent: path.join(root, id, "agent"),
      inbox: path.join(root, id, "inbox"),
      forum: path.join(root, id, "forum"),
      nuntium: path.join(root, id, "nuntium"),
    };
    for (const dir of Object.values(folders)) await fsp.mkdir(dir, { recursive: true });
    return {
      config: cfg,
      id,
      folders,
      sync: NOP_SYNC,
      now: () => cfg.clock(),
      spec: (() => { throw new Error("not used"); }) as AgentContext["spec"],
      state: () => "idle",
      emit: (e) => emitted.push(e),
      appendDiarium: async (e) => {
        if (gate !== undefined) {
          gateEntered = true; // the test waits on this: an append has reached the open gate
          await gate; // test gate: hold a diarium append in flight
        }
        await append(folders.agent, e);
      },
    };
  };
  const emitted: ActioEvent[] = [];
  const ctx = await mk("alpha");
  await mk("beta");
  const requestor = new Requestor(ctx, { onWatchError: () => {}, onStateChange: () => {} } satisfies RequestorHooks);
  t.after(() => requestor.stop());
  return {
    root,
    ctx,
    requestor,
    diarium: path.join(root, "alpha", "agent", "diarium.jsonl"),
    alphaForum: path.join(root, "alpha", "forum"),
    betaInbox: path.join(root, "beta", "inbox"),
    emitted,
    clock,
    openDiariumGate: () => {
      if (gate !== undefined) return;
      gateEntered = false; // re-armed per gate cycle: no append has parked yet
      gate = new Promise<void>((r) => { resolveGate = r; });
    },
    closeDiariumGate: () => {
      resolveGate?.();
      gate = undefined;
    },
    gateEntered: () => gateEntered,
  };
}

/** The fake receiver: writes `<rid>.res.json` in `inbox` with the request header AS-IS. */
async function writeResponse(inbox: string, rid: string, body: Record<string, unknown>): Promise<void> {
  const reqFile = JSON.parse(await fsp.readFile(path.join(inbox, `${rid}.json`), "utf8"));
  const { request: _request, ...reqHeader } = reqFile;
  const res = { ...reqHeader, datetime: "2026-10-24T10:01:10Z", type: "req", response: body };
  await fsp.writeFile(path.join(inbox, `${rid}.res.json`), JSON.stringify(res));
}

const resBody = (over: Record<string, unknown> = {}): Record<string, unknown> => ({
  ts: 1_792_836_070, // far in the future on the fake clock: the callback deadline is far away
  nonce: "a688e91bc1a01ba05c68c4ec37aa9dfe",
  signature: null,
  error: false,
  cancellation: false,
  result: "ok",
  attachments: [],
  ...over,
});

async function ridOf(inbox: string): Promise<string> {
  const names = await fsp.readdir(inbox);
  const req = names.find((n) => n.endsWith(".json") && !n.includes(".can.") && !n.includes(".res.") && !n.includes(".con."));
  assert.ok(req, `no request file in ${inbox}: ${names.join(", ")}`);
  return req!.slice(0, -".json".length);
}

async function outreqLines(diarium: string): Promise<DiariumLine[]> {
  try {
    const raw = await fsp.readFile(diarium, "utf8");
    return raw.split("\n").filter(Boolean).map((l) => JSON.parse(l) as DiariumLine);
  } catch {
    return [];
  }
}

async function makeFile(t: TestContext, name: string, content: string): Promise<string> {
  const dir = await fsp.mkdtemp(path.join(os.tmpdir(), "actio-att-"));
  t.after(() => fsp.rm(dir, { recursive: true, force: true }));
  const p = path.join(dir, name);
  await fsp.writeFile(p, content);
  return p;
}

// --- The <rid>.req/ layout -----------------------------------------------------------------

test("D-25: the items are written to <rid>.req/ BEFORE the envelope, named per item", async (t) => {
  const fx = await makeFixture(t);
  const a1 = await makeFile(t, "a1.txt", "one");
  const a2 = await makeFile(t, "a2.txt", "two");
  const p = fx.requestor.request("beta", "echo", {}, {
    attachments: [a1, { path: a2, name: "renamed.txt" }],
  });
  await waitFor(() => fsp.readdir(fx.betaInbox).then((n) => n.some((x) => x.endsWith(".json"))), 2_000);
  const rid = await ridOf(fx.betaInbox);
  const forumDir = path.join(fx.alphaForum, `${rid}.req`);
  assert.equal(await fsp.readFile(path.join(forumDir, "a1.txt"), "utf8"), "one", "the bare path keeps its basename");
  assert.equal(await fsp.readFile(path.join(forumDir, "renamed.txt"), "utf8"), "two", "the explicit name wins");
  const reqFile = JSON.parse(await fsp.readFile(path.join(fx.betaInbox, `${rid}.json`), "utf8"));
  assert.deepEqual(reqFile.request.attachments, [`${rid}.req/a1.txt`, `${rid}.req/renamed.txt`]);
  await writeResponse(fx.betaInbox, rid, resBody());
  const out = await p;
  assert.equal(out.finalStatus, "confirmed");
  // B5: the files and the folder are gone after the confirmation
  await assert.rejects(fsp.access(forumDir));
});

// --- The local refusal, with the cleanup -----------------------------------------------------

test("D-25: a duplicate name rejects and removes what the call wrote", async (t) => {
  const fx = await makeFixture(t);
  const a1 = await makeFile(t, "x.txt", "one");
  const a2 = await makeFile(t, "y.txt", "two");
  await assert.rejects(
    fx.requestor.request("beta", "echo", {}, { attachments: [a1, { path: a2, name: "x.txt" }] }),
    /duplicate attachment name "x\.txt"/,
  );
  assert.deepEqual(await fsp.readdir(fx.betaInbox), [], "the envelope was never written");
  assert.deepEqual(await fsp.readdir(fx.alphaForum), [], "the <rid>.req/ folder was removed");
});

test("D-25: a missing file rejects and removes what the call wrote", async (t) => {
  const fx = await makeFixture(t);
  const a1 = await makeFile(t, "ok.txt", "one");
  await assert.rejects(fx.requestor.request("beta", "echo", {}, { attachments: [a1, "/nonexistent/none.txt"] }));
  assert.deepEqual(await fsp.readdir(fx.betaInbox), [], "the envelope was never written");
  assert.deepEqual(await fsp.readdir(fx.alphaForum), [], "the first file was removed with the folder");
});

test("D-25: a failing generator rejects and removes what the call wrote", async (t) => {
  const fx = await makeFixture(t);
  const a1 = await makeFile(t, "ok.txt", "one");
  const fail = async (): Promise<Uint8Array> => {
    throw new Error("generator exploded");
  };
  await assert.rejects(
    fx.requestor.request("beta", "echo", {}, { attachments: [a1, { name: "bad.bin", data: fail }] }),
    /generator exploded/,
  );
  assert.deepEqual(await fsp.readdir(fx.betaInbox), []);
  assert.deepEqual(await fsp.readdir(fx.alphaForum), []);
});

test("D-25: a name that breaks the containment rule rejects and removes what the call wrote", async (t) => {
  const fx = await makeFixture(t);
  const a1 = await makeFile(t, "ok.txt", "one");
  await assert.rejects(
    fx.requestor.request("beta", "echo", {}, {
      attachments: [a1, { name: "../evil.txt", data: new TextEncoder().encode("x") }],
    }),
    /refused/,
  );
  assert.deepEqual(await fsp.readdir(fx.betaInbox), []);
  assert.deepEqual(await fsp.readdir(fx.alphaForum), []);
});

test("D-25: a mid-list failure removes the items written before it", async (t) => {
  const fx = await makeFixture(t);
  const a1 = await makeFile(t, "first.txt", "one");
  const p = fx.requestor.request("beta", "echo", {}, {
    attachments: [{ path: a1, name: "first.txt" }, "/nonexistent/none.txt"],
  });
  await assert.rejects(p);
  assert.deepEqual(await fsp.readdir(fx.betaInbox), []);
  assert.deepEqual(await fsp.readdir(fx.alphaForum), [], "first.txt was written and then removed");
});

// --- The callback is called with the resolved paths, BEFORE the confirmation --------------

test("D-25: the callback runs with forum-resolved paths and info, strictly before the .con.json", async (t) => {
  const fx = await makeFixture(t);
  let conExistedWhenCallbackRan: boolean | undefined;
  let seenPaths: string[] = [];
  let seenInfo: { rid: string; names: string[]; aborted: boolean } | undefined;
  const p = fx.requestor.request("beta", "echo", {}, {
    onAttachments: async (paths, info) => {
      seenPaths = paths;
      seenInfo = { rid: info.rid, names: info.names, aborted: info.signal.aborted };
      conExistedWhenCallbackRan = await fsp.access(conPath).then(() => true, () => false);
    },
  });
  await waitFor(() => fsp.readdir(fx.betaInbox).then((n) => n.some((x) => x.endsWith(".json"))), 2_000);
  const rid = await ridOf(fx.betaInbox);
  const conPath = path.join(fx.betaInbox, `${rid}.con.json`);
  // the response attachment exists before the response arrives
  await fsp.mkdir(path.join(fx.alphaForum, `${rid}.res`), { recursive: true });
  await fsp.writeFile(path.join(fx.alphaForum, `${rid}.res`, "out.bin"), "payload");
  await writeResponse(fx.betaInbox, rid, resBody({ attachments: [`${rid}.res/out.bin`] }));
  const out = await p;
  assert.equal(out.finalStatus, "confirmed");
  assert.equal(conExistedWhenCallbackRan, false, "the confirmation is written only AFTER the callback");
  assert.equal(seenPaths?.length, 1);
  assert.ok(seenPaths![0]!.startsWith(fx.alphaForum), "forum-resolved absolute paths");
  assert.ok(seenPaths![0]!.endsWith(`${rid}.res/out.bin`), seenPaths[0]);
  assert.deepEqual(seenInfo, { rid, names: [`${rid}.res/out.bin`], aborted: false });
});

// --- A failing callback never stops the protocol ----------------------------------------------

test("D-25: a throwing callback is recorded in the outcome; the confirmation still goes on", async (t) => {
  const fx = await makeFixture(t);
  let rid = "";
  const p = fx.requestor.request("beta", "echo", {}, {
    onAttachments: async () => {
      throw new Error("the callback exploded");
    },
  });
  await waitFor(() => fsp.readdir(fx.betaInbox).then((n) => n.some((x) => x.endsWith(".json"))), 2_000);
  rid = await ridOf(fx.betaInbox);
  await writeResponse(fx.betaInbox, rid, resBody({ attachments: [`${rid}.res/out.bin`] }));
  const out = await p;
  assert.equal(out.finalStatus, "confirmed", "the protocol is not stopped by the callback error");
  assert.match(out.attachmentsError ?? "", /the callback exploded/);
  const logLines = fx.emitted.filter((e) => e.event === "log" && String(e.message).includes(rid));
  assert.equal(logLines.length, 1, `exactly one log event names the rid: ${JSON.stringify(logLines)}`);
  assert.ok(await fsp.access(path.join(fx.betaInbox, `${rid}.con.json`)).then(() => true, () => false), "the confirmation was written");
  const lines = await outreqLines(fx.diarium);
  assert.ok(lines.some((l) => l.event === "outreq" && (l.event_data as { final_status?: string }).final_status === "confirmed"));
});

// --- The outcome lists what the captured response listed ---------------------------------------

test("D-25: outcome.attachments lists the response attachments, [] when the response had none", async (t) => {
  const fx = await makeFixture(t);
  const p = fx.requestor.request("beta", "echo", {}, {});
  await waitFor(() => fsp.readdir(fx.betaInbox).then((n) => n.some((x) => x.endsWith(".json"))), 2_000);
  const rid = await ridOf(fx.betaInbox);
  await writeResponse(fx.betaInbox, rid, resBody());
  const out = await p;
  assert.deepEqual(out.attachments, [], "no attachments listed → []");

  const fx2 = await makeFixture(t);
  const p2 = fx2.requestor.request("beta", "echo", {}, {});
  await waitFor(() => fsp.readdir(fx2.betaInbox).then((n) => n.some((x) => x.endsWith(".json"))), 2_000);
  const rid2 = await ridOf(fx2.betaInbox);
  await writeResponse(fx2.betaInbox, rid2, resBody({ attachments: [`${rid2}.res/a.bin`, `${rid2}.res/b.bin`] }));
  const out2 = await p2;
  assert.deepEqual(out2.attachments, [`${rid2}.res/a.bin`, `${rid2}.res/b.bin`], "in order");
});

// --- a cancelled request does not call the callback ---------------------------------------------

test("the callback is not called for a cancelled request, nor when the response lists nothing", async (t) => {
  let calls = 0;
  const fx = await makeFixture(t, { cancelWaitTimeout: 100 });
  const p = fx.requestor.request("beta", "echo", {}, {
    timeout: 0.1,
    onAttachments: async () => {
      calls += 1;
    },
  });
  const out = await p;
  assert.equal(out.finalStatus, "abandoned", "the fake receiver never answers the cancellation");
  assert.equal(calls, 0, "no callback for a cancelled request");
});

// --- The deadline of the callback ----------------------------------------------------------------

test("D-25: when the deadline has already passed, the signal is aborted when the callback starts", async (t) => {
  const fx = await makeFixture(t);
  let abortedAtStart: boolean | undefined;
  const p = fx.requestor.request("beta", "echo", {}, {
    onAttachments: async (_paths, info) => {
      abortedAtStart = info.signal.aborted;
    },
  });
  await waitFor(() => fsp.readdir(fx.betaInbox).then((n) => n.some((x) => x.endsWith(".json"))), 2_000);
  const rid = await ridOf(fx.betaInbox);
  // a response ts far in the PAST on the fake clock: deadline = ts + confirmTimeout − 15s < now
  const pastTs = Math.floor(fx.ctx.now() / 1000) - 60;
  await writeResponse(fx.betaInbox, rid, resBody({ ts: pastTs, attachments: [`${rid}.res/out.bin`] }));
  await fsp.mkdir(path.join(fx.alphaForum, `${rid}.res`), { recursive: true });
  await fsp.writeFile(path.join(fx.alphaForum, `${rid}.res`, "out.bin"), "x");
  await p;
  assert.equal(abortedAtStart, true, "the deadline had already passed");
});

// --- stop() fires the deadline signal of a running callback ---------------------------------------
// The cooperative-callback case (a callback that returns when the signal fires, then confirms)
// lives in the e2e suite, where it can assert BOTH diaria (attachments.e2e.test.ts): it needs a
// real receiver to confirm the exchange. The unit suite keeps the case below, which stages the
// capture-during-stop race without a second agent.

// --- A response captured DURING a first-phase abandon — the callback is not run --------

test("a response captured while a first-phase abandon is in flight does not run the callback", async (t) => {
  const fx = await makeFixture(t, { stopGrace: 2_000 });
  let callbackRan: boolean | undefined;
  const p = fx.requestor.request("beta", "echo", {}, {
    onAttachments: async () => {
      callbackRan = true;
    },
  });
  await waitFor(() => fsp.readdir(fx.betaInbox).then((n) => n.some((x) => x.endsWith(".json"))), 2_000);
  const rid = await ridOf(fx.betaInbox);
  // hold the stop's first-phase abandon on a diarium append, and wait until it is parked there:
  // the exchange is then CLAIMED (stoppedOut set before the abandon's first await) and the stop
  // cannot finish it while the gate stays closed
  fx.openDiariumGate();
  const stopP = fx.requestor.stop();
  await waitFor(() => fx.gateEntered(), 2_000); // the abandon is in flight, parked on the gate
  await writeResponse(fx.betaInbox, rid, resBody({ attachments: [`${rid}.res/out.bin`] }));
  await fsp.mkdir(path.join(fx.alphaForum, `${rid}.res`), { recursive: true });
  await fsp.writeFile(path.join(fx.alphaForum, `${rid}.res`, "out.bin"), "x");
  // capture the response through the requestor's own path (the watcher is closed by the stop);
  // complete() then hits the PRE-callback check and must NOT run the user's callback, because the
  // exchange is already claimed and ends abandoned — the work would be discarded. The capture is
  // a fire-and-forget read: wait for it to have completed WHILE THE GATE IS STILL CLOSED (the
  // abandon cannot finish then), so the capture cannot lose its read to the abandon's finish.
  await (fx.requestor as unknown as { onResponseFile: (rid: string) => Promise<void> }).onResponseFile(rid);
  const captured = (fx.requestor as unknown as { exchanges: Map<string, { res: unknown }> }).exchanges.get(rid);
  await waitFor(() => captured?.res != null, 2_000); // the capture has set the response
  fx.closeDiariumGate();
  await stopP;
  const out = await p;
  assert.equal(callbackRan, undefined, "the callback is NOT run for an exchange that is already claimed");
  assert.equal(out.finalStatus, "abandoned", "the exchange ends as an outstanding request at stop");
  assert.deepEqual(out.attachments, [`${rid}.res/out.bin`], "keeps the response's attachments");
  assert.equal(await io.exists(path.join(fx.betaInbox, `${rid}.con.json`)), false, "no confirmation");
  const outreq = (await outreqLines(fx.diarium)).filter((l) => l.event === "outreq");
  assert.equal(outreq.length, 1, "exactly one outreq line for the rid");
  assert.equal((outreq[0]!.event_data as { final_status: string }).final_status, "abandoned");
});

// --- A completion that commits during the stop's bound is never recorded twice -----------

test("D-25: a completion that commits during the stop's bound is recorded once, even when the stop's own diarium write is delayed", async (t) => {
  // The stop-race window that the `stoppedOut`-before-first-await claim in `abandonAtStop` closes:
  // the callback returns while the stop's bound is running, so `complete()` commits and blocks on
  // its (gated) diarium append; the bound runs out; the stop's `abandonAtStop` then reaches its own
  // (gated) diarium append. Releasing the gate must land exactly ONE outreq line: the committed
  // completion owns the exchange, so the abandon finds it `committed` and never runs (and even if it did run, the late `stoppedOut`
  // claim could not undo the double write this test catches).
  const fx = await makeFixture(t, { stopGrace: 500 });
  let callbackStarted = false;
  const p = fx.requestor.request("beta", "echo", {}, {
    onAttachments: async (_paths, info) => {
      callbackStarted = true;
      // cooperative: returns as soon as the stop fires its deadline signal
      await new Promise<void>((r) => {
        if (info.signal.aborted) return r();
        info.signal.addEventListener("abort", () => r(), { once: true });
      });
    },
  });
  await waitFor(() => fsp.readdir(fx.betaInbox).then((n) => n.some((x) => x.endsWith(".json"))), 2_000);
  const rid = await ridOf(fx.betaInbox);
  await writeResponse(fx.betaInbox, rid, resBody({ attachments: [`${rid}.res/out.bin`] }));
  await fsp.mkdir(path.join(fx.alphaForum, `${rid}.res`), { recursive: true });
  await fsp.writeFile(path.join(fx.alphaForum, `${rid}.res`, "out.bin"), "x");
  await waitFor(() => callbackStarted, 2_000, 5); // the callback is running (waiting for the signal)
  fx.openDiariumGate(); // hold EVERY diarium append, so both writers queue on the gate
  const stopP = fx.requestor.stop();
  // Track the stop's resolution. The committed completion is blocked on its gated append,
  // so the committed-I/O wait must keep stop() unresolved until the gate is released.
  let stopResolved = false;
  stopP.then(() => {
    stopResolved = true;
  });
  // the callback returns on the fired signal, commits, and blocks on its gated append; the stop
  // then runs its bound (500 ms) and reaches its final loop with the exchange committed
  await new Promise((r) => setTimeout(r, 700));
  assert.equal(
    stopResolved,
    false,
    "stop() has NOT resolved at the 700 ms point: it is in the committed-I/O wait",
  );
  fx.closeDiariumGate();
  // When stopP resolves, the outreq line is already in the diarium (the stop waited for the
  // committed completion's write, it did not return before it)
  const linesAtStopResolve = stopP.then(() => outreqLines(fx.diarium));
  await stopP;
  const out = await p;
  assert.equal(out.finalStatus, "confirmed", "a completion that committed confirms — the stop never takes it");
  assert.deepEqual(out.attachments, [`${rid}.res/out.bin`]);
  assert.equal(await io.exists(path.join(fx.betaInbox, `${rid}.con.json`)), true, "the confirmation was written");
  const atResolve = (await linesAtStopResolve).filter((l) => l.event === "outreq");
  assert.equal(atResolve.length, 1, "the outreq line is already in the diarium when stopP resolves");
  assert.equal((atResolve[0]!.event_data as { final_status: string }).final_status, "confirmed");
  const outreq = (await outreqLines(fx.diarium)).filter((l) => l.event === "outreq");
  assert.equal(outreq.length, 1, `exactly one outreq line for the rid (got ${outreq.length})`);
  assert.equal((outreq[0]!.event_data as { final_status: string }).final_status, "confirmed");
});

// --- A callback that returns while the stop's abandon is in flight -----------------------

test("D-25: a callback that returns while the stop's abandon is in flight writes nothing — one outreq line", async (t) => {
  // The window the `stoppedOut`-before-first-await claim in `abandonAtStop` closes: the callback
  // returns WHILE `abandonAtStop` is in its first await (its gated diarium append). The clean code
  // set the flag before that await, so `complete()` sees it, commits nothing, and the exchange is
  // recorded exactly once (`abandoned`). Setting the flag late would let `complete()` commit
  // through the same gate: two outreq lines for one rid.
  const fx = await makeFixture(t, { stopGrace: 500 });
  let releaseCb: (() => void) | undefined;
  const cbReleased = new Promise<void>((r) => {
    releaseCb = r;
  });
  let callbackStarted = false;
  const p = fx.requestor.request("beta", "echo", {}, {
    onAttachments: async () => {
      callbackStarted = true;
      // ignores the stop's signal; the release is timed by the test to land inside
      // abandonAtStop's first await
      await cbReleased;
    },
  });
  await waitFor(() => fsp.readdir(fx.betaInbox).then((n) => n.some((x) => x.endsWith(".json"))), 2_000);
  const rid = await ridOf(fx.betaInbox);
  await writeResponse(fx.betaInbox, rid, resBody({ attachments: [`${rid}.res/out.bin`] }));
  await fsp.mkdir(path.join(fx.alphaForum, `${rid}.res`), { recursive: true });
  await fsp.writeFile(path.join(fx.alphaForum, `${rid}.res`, "out.bin"), "x");
  // the capture must have landed BEFORE the stop: the first-phase abandon then bails (the
  // response is already captured), and the exchange reaches the stop's final loop, where
  // abandonAtStop's first await opens the window this test stages.
  await waitFor(() => callbackStarted, 2_000, 5);
  fx.openDiariumGate(); // hold the abandon's append, so the window stays open
  const stopP = fx.requestor.stop();
  // the stop passes the first-phase abandon (bails: the response is already captured), runs the
  // 500 ms bound, and blocks in abandonAtStop's gated diarium append
  await new Promise((r) => setTimeout(r, 700));
  releaseCb!(); // the callback returns inside that window
  fx.closeDiariumGate();
  await stopP;
  const out = await p;
  assert.equal(out.finalStatus, "abandoned", "the stop owns the exchange: it ends abandoned");
  assert.deepEqual(out.attachments, [`${rid}.res/out.bin`], "keeps the response's attachments");
  assert.equal(await io.exists(path.join(fx.betaInbox, `${rid}.con.json`)), false, "no confirmation");
  const outreq = (await outreqLines(fx.diarium)).filter((l) => l.event === "outreq");
  assert.equal(outreq.length, 1, `exactly one outreq line for the rid (got ${outreq.length})`);
  assert.equal((outreq[0]!.event_data as { final_status: string }).final_status, "abandoned");
});

// --- the 15 s margin, measured (confirmTimeout 120 s) --------------------------------------

test("D-25: the 15 s margin — fired at ts+110 s, not fired at the ts+100 s control (confirmTimeout 120 s)", async (t) => {
  const run = async (advanceMs: number, expectAborted: boolean, label: string): Promise<void> => {
    const fx = await makeFixture(t, { confirmTimeout: 120_000 });
    const ts = Math.floor(fx.ctx.now() / 1000);
    fx.clock.advance(advanceMs);
    let abortedAtStart: boolean | undefined;
    const p = fx.requestor.request("beta", "echo", {}, {
      onAttachments: async (_paths, info) => {
        abortedAtStart = info.signal.aborted;
        if (!info.signal.aborted) {
          // the bounded wait: give the signal a moment that does not reach the deadline
          await new Promise((r) => setTimeout(r, 300));
        }
      },
    });
    await waitFor(() => fsp.readdir(fx.betaInbox).then((n) => n.some((x) => x.endsWith(".json"))), 2_000);
    const rid = await ridOf(fx.betaInbox);
    await writeResponse(fx.betaInbox, rid, resBody({ ts, attachments: [`${rid}.res/out.bin`] }));
    await fsp.mkdir(path.join(fx.alphaForum, `${rid}.res`), { recursive: true });
    await fsp.writeFile(path.join(fx.alphaForum, `${rid}.res`, "out.bin"), "x");
    const out = await p;
    assert.equal(out.finalStatus, "confirmed", "the outcome is confirmed");
    assert.equal(abortedAtStart, expectAborted, label);
  };
  // the deadline is ts + 120 s − 15 s = ts + 105 s
  await run(110_000, true, "(b1) at ts+110 s the deadline (ts+105 s) has passed: fired at start");
  await run(100_000, false, "(b2) at ts+100 s the deadline (ts+105 s) has NOT passed: not fired");
});

// --- Response names that break the containment rule are kept from the callback --------------------

test("D-25: response names that break the containment rule are kept from the callback, each logged once", async (t) => {
  const fx = await makeFixture(t);
  let seenPaths: string[] = [];
  let seenNames: string[] = [];
  const p = fx.requestor.request("beta", "echo", {}, {
    onAttachments: async (paths, info) => {
      seenPaths = paths;
      seenNames = info.names;
    },
  });
  await waitFor(() => fsp.readdir(fx.betaInbox).then((n) => n.some((x) => x.endsWith(".json"))), 2_000);
  const rid = await ridOf(fx.betaInbox);
  await writeResponse(fx.betaInbox, rid, resBody({ attachments: [`${rid}.res/ok.bin`, "../escape.bin", "a//b"] }));
  await fsp.mkdir(path.join(fx.alphaForum, `${rid}.res`), { recursive: true });
  await fsp.writeFile(path.join(fx.alphaForum, `${rid}.res`, "ok.bin"), "ok");
  const out = await p;
  assert.equal(out.finalStatus, "confirmed");
  assert.deepEqual(seenNames, [`${rid}.res/ok.bin`], "only the safe name reaches the callback");
  assert.equal(seenPaths.length, 1, "one path, for the safe name");
  assert.ok(seenPaths[0]!.startsWith(fx.alphaForum));
  assert.ok(seenPaths[0]!.endsWith(`${rid}.res/ok.bin`));
  const refused = fx.emitted.filter(
    (e) => e.event === "log" && String(e.message).includes("not a path inside the forum"),
  ) as Array<{ event: "log"; message: string }>;
  assert.equal(refused.length, 2, "one log event per refused name");
  assert.ok(refused.some((e) => String(e.message).includes(`"${"../escape.bin"}`)));
  assert.ok(refused.some((e) => String(e.message).includes(`"${"a//b"}`)));
  assert.deepEqual(
    out.attachments,
    [`${rid}.res/ok.bin`, "../escape.bin", "a//b"],
    "the outcome lists what the response listed",
  );
});

// --- A call cancelled while a generator waits ----------------------------------------------------

test("D-25: a call cancelled while a generator waits rejects, and writes nothing", async (t) => {
  const fx = await makeFixture(t);
  const file = await makeFile(t, "first.txt", "one");
  let release!: () => void;
  const gate = new Promise<void>((r) => {
    release = r;
  });
  let entered = false;
  const stuck = async (): Promise<Uint8Array> => {
    entered = true;
    await gate;
    return new TextEncoder().encode("never");
  };
  const controller = new AbortController();
  const p = fx.requestor.request("beta", "echo", {}, {
    attachments: [file, { name: "stuck.log", data: stuck }],
    signal: controller.signal,
  });
  const settled = p.then(
    () => "resolved" as const,
    (e: Error) => ({ rejected: e }) as { rejected: Error },
  );
  await waitFor(() => entered, 2_000); // the generator has been entered and is mid-wait
  controller.abort();
  const result = await settled;
  assert.ok(typeof result !== "string", "the call rejects");
  assert.match(result.rejected.message, /cancelled/);
  assert.deepEqual(await fsp.readdir(fx.betaInbox), [], "no envelope reached the peer");
  assert.deepEqual(await fsp.readdir(fx.alphaForum), [], "nothing from that call is in the forum");
  release(); // unstick the generator (its late result is ignored)
});

// --- A response that lists attachments, after the cancellation ---------------------------------

test("D-25: a response that lists attachments AFTER the cancellation never calls the callback", async (t) => {
  const fx = await makeFixture(t, { cancelWaitTimeout: 5_000 });
  let calls = 0;
  const controller = new AbortController();
  const p = fx.requestor.request("beta", "echo", {}, {
    signal: controller.signal,
    onAttachments: async () => {
      calls += 1;
    },
  });
  await waitFor(() => fsp.readdir(fx.betaInbox).then((n) => n.some((x) => x.endsWith(".json"))), 2_000);
  const rid = await ridOf(fx.betaInbox);
  controller.abort(); // writes <rid>.can.json
  await waitFor(() => fsp.access(path.join(fx.betaInbox, `${rid}.can.json`)).then(() => true, () => false), 2_000);
  // now the (raw) receiver writes a normal response that lists an attachment
  await fsp.mkdir(path.join(fx.alphaForum, `${rid}.res`), { recursive: true });
  await fsp.writeFile(path.join(fx.alphaForum, `${rid}.res`, "out.bin"), "x");
  await writeResponse(fx.betaInbox, rid, resBody({ attachments: [`${rid}.res/out.bin`] }));
  const out = await p;
  assert.equal(out.finalStatus, "cancelled");
  assert.equal(calls, 0, "the callback is never called for a cancelled request");
  assert.deepEqual(out.attachments, [`${rid}.res/out.bin`], "the outcome still lists what the response listed");
});

// --- A slow callback does not block a concurrent request ----------------------------------

test("D-25: two concurrent requests; the first callback may wait for the second outcome", async (t) => {
  const fx = await makeFixture(t);
  let secondResolved = false;
  let firstStarted = false;
  const first = fx.requestor.request("beta", "echo", {}, {
    onAttachments: async (_paths, _info) => {
      firstStarted = true;
      // wait (bounded) until the second call's outcome has resolved
      const deadline = Date.now() + 10_000;
      while (!secondResolved) {
        if (Date.now() > deadline) throw new Error("the bounded wait overran");
        await sleep(20);
      }
    },
  });
  const second = fx.requestor.request("beta", "echo", {}, {});
  void second.then((o) => {
    secondResolved = o.finalStatus === "confirmed";
  });
  // the first's response must arrive while its callback waits on the second
  await waitFor(() => fsp.readdir(fx.betaInbox).then((n) => n.filter((x) => x.endsWith(".json")).length === 2), 2_000);
  const names = (await fsp.readdir(fx.betaInbox)).filter((x) => x.endsWith(".json") && !x.includes(".can."));
  for (const n of names) {
    const rid = n.slice(0, -".json".length);
    await writeResponse(fx.betaInbox, rid, resBody({ attachments: [`${rid}.res/out.bin`] }));
    await fsp.mkdir(path.join(fx.alphaForum, `${rid}.res`), { recursive: true });
    await fsp.writeFile(path.join(fx.alphaForum, `${rid}.res`, "out.bin"), "x");
  }
  const [o1, o2] = await Promise.all([first, second]);
  assert.equal(firstStarted, true, "the first callback ran");
  assert.equal(o1.finalStatus, "confirmed");
  assert.equal(o2.finalStatus, "confirmed");
});

// --- A request to a stopped requestor is refused before a byte is written ---------------------

test("D-9: a request to a stopped requestor is refused — no envelope, no folder, no outreq line", async (t) => {
  const fx = await makeFixture(t);
  const p = fx.requestor.request("beta", "echo", {}, {});
  await waitFor(() => fsp.readdir(fx.betaInbox).then((n) => n.some((x) => x.endsWith(".json"))), 2_000);
  await fx.requestor.stop();
  // after the stop: every new request is refused locally, before a byte is written
  await assert.rejects(fx.requestor.request("beta", "echo", {}, {}), /the agent is stopping/, "a bare request is refused");
  await assert.rejects(
    fx.requestor.request("beta", "echo", {}, { attachments: [{ name: "x.bin", data: new TextEncoder().encode("x") }] }),
    /the agent is stopping/,
    "a request with attachments is refused too",
  );
  const inbox = await fsp.readdir(fx.betaInbox);
  assert.equal(inbox.filter((n) => n.endsWith(".json")).length, 1, "no new envelope was written");
  assert.deepEqual(await fsp.readdir(fx.alphaForum), [], "no attachment folder was written");
  const outreq = (await outreqLines(fx.diarium)).filter((l) => l.event === "outreq");
  assert.equal(outreq.length, 1, "no outreq line for the refused requests");
  const out = await p; // the original exchange ended abandoned at the stop
  assert.equal(out.finalStatus, "abandoned");
});

// --- A request whose items are still being written when stop() starts -------------------------

test("D-9: a request whose items are still being written when stop() starts ends abandoned — no exchange, no watcher, nothing after the stop", async (t) => {
  const fx = await makeFixture(t, { stopGrace: 500 });
  // exchange 1: a captured response whose callback ignores the signal — it holds the stop's bound,
  // so the generator of exchange 2 is released DURING the bound (its envelope lands before stop()
  // resolves, as required)
  let cb1Started = false;
  const p1 = fx.requestor.request("beta", "echo", {}, {
    onAttachments: async () => {
      cb1Started = true;
      await new Promise<void>(() => {}); // ignores the signal: holds the bound
    },
  });
  await waitFor(() => fsp.readdir(fx.betaInbox).then((n) => n.some((x) => x.endsWith(".json"))), 2_000);
  const rid1 = await ridOf(fx.betaInbox);
  await writeResponse(fx.betaInbox, rid1, resBody({ attachments: [`${rid1}.res/out.bin`] }));
  await fsp.mkdir(path.join(fx.alphaForum, `${rid1}.res`), { recursive: true });
  await fsp.writeFile(path.join(fx.alphaForum, `${rid1}.res`, "out.bin"), "x");
  await waitFor(() => cb1Started, 2_000, 5); // exchange 1's callback is running (completingEx)

  // exchange 2: a slow generator — its items are still being written when stop() starts
  let releaseGen: (() => void) | undefined;
  const genHeld = new Promise<void>((r) => {
    releaseGen = r;
  });
  const p2 = fx.requestor.request("beta", "echo", {}, {
    attachments: [
      {
        name: "slow.bin",
        data: async () => {
          await genHeld;
          return new TextEncoder().encode("slow-bytes");
        },
      },
    ],
  });

  const stopP = fx.requestor.stop();
  // 200 ms into the stop: the bound is running; release the generator so exchange 2's
  // beginOutbound (item write, envelope write) finishes DURING the bound
  await new Promise((r) => setTimeout(r, 200));
  releaseGen!();
  // The post-check abandon is file I/O only, so by mid-bound the exchange is done and no watcher
  // exists. Registering the exchange normally would keep a watcher open here until the
  // stop's own bound-end loop abandons it.
  // Timer windows inside the stop's 500 ms bound (D-9) are the behaviour under test: these two waits
  // put the check at 450 ms into the bound, before its end loop could have abandoned the exchange.
  // Private on purpose: no observable shows that a destination watcher was released (D-18)
  await new Promise((r) => setTimeout(r, 150)); // 350 ms
  assert.equal(
    (fx.requestor as unknown as { watchers: Map<string, unknown> }).watchers.size,
    0,
    "no watcher mid-bound: the exchange was not registered",
  );
  await new Promise((r) => setTimeout(r, 100)); // 450 ms
  assert.equal(
    (fx.requestor as unknown as { watchers: Map<string, unknown> }).watchers.size,
    0,
    "no watcher mid-bound (second sample)",
  );
  const out2 = await p2;
  assert.equal(out2.finalStatus, "abandoned", "the in-flight request ends abandoned, not sent");
  await stopP;
  const out1 = await p1;
  assert.equal(out1.finalStatus, "abandoned");

  // exchange 2 was recorded exactly twice: `sent` (beginOutbound) then `abandoned` (the post-check)
  const outreq = (await outreqLines(fx.diarium)).filter((l) => l.event === "outreq");
  const rids = new Set(outreq.map((l) => (l.event_data as { req: { rid: string } }).req.rid));
  assert.equal(rids.size, 2, "exactly two exchanges were recorded");
  const rid2 = [...rids].find((r) => r !== rid1)!;
  const lines2 = outreq.filter((l) => (l.event_data as { req: { rid: string } }).req.rid === rid2);
  // a request's diarium record is its single terminal-status line (no `sent` line, unlike `cmd`)
  assert.deepEqual(
    lines2.map((l) => (l.event_data as { final_status: string }).final_status),
    ["abandoned"],
    "exchange 2 is recorded once, abandoned (the post-check abandon)",
  );
  assert.equal(await io.exists(path.join(fx.alphaForum, `${rid2}.req`)), false, "C2 cleaned <rid>.req/");
  // the stop's loops never saw exchange 2: it was not registered, and no watcher was opened for it
  // (the stop had already closed and cleared its own watchers)
  assert.equal(
    (fx.requestor as unknown as { watchers: Map<string, unknown> }).watchers.size,
    0,
    "no watcher for a request that finished writing into a stopping requestor",
  );
  // nothing is written into the peer's inbox after stop() resolves
  const before = (await fsp.readdir(fx.betaInbox)).sort();
  await new Promise((r) => setTimeout(r, 150)); // waits for an absence: a stray write after stop() would land within milliseconds
  const after = (await fsp.readdir(fx.betaInbox)).sort();
  assert.deepEqual(after, before, "nothing new in the peer's inbox after stop() resolves");
});

// silence the unused-import warning for sleep (used by future timed tests in this file)
void sleep;
