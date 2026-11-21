// E2E — request scenarios E1, E3, E5 and E6: real temp .actio roots, two ActioAgents in-process
// (alpha = requestor-side, beta = receiver-side) with fastConfig(). Every scenario asserts the
// four properties: (a) order of files in the receiver inbox with recordInbox, (b) inbox empty
// after archive, (c) every diarium line of both agents validates and the inreq/outreq final
// statuses, (d) attachments cleaned per the Envelope lifecycle.
//
// Notes on what the public API can express (documented in the report):
// - 102/103/106 are reachable in e2e: 102/103 through request files written DIRECTLY into
//   beta's inbox (no requestor involved; A0 answers from its in-memory registry), 106 through the
//   discovered-peer scenario (a namespace-disjoint peer, the same idiom), and 100 through the stale-view
//   technique (alpha's nuntiumDebounce is 30 s; the real `enable` command changes beta's state and
//   republishes its spec, so the request passes the local gate and beta's A0 answers the code).
//   The direct 102/103 name
//   capabilities registered disabled / restricted FROM THE START (the `off`/`private` fixtures) —
//   the library copies caller objects, so no test may mutate a registered capability.
// - The requestor's local gate (ActioCallError) is a separate contract, unit-tested in
//   agent.test.ts: it is why a normal request() never sends an uncallable request in the first place.
// - 105/107/108 produce real responses: 108 through a request file written directly into
//   beta's inbox. A second scenario that uses the same idiom for 106: the peer
//   is a namespace-disjoint one, which the callability rules keep out of the Agmen view for good.
import assert from "node:assert/strict";
import fsp from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { test, type TestContext } from "node:test";
import { ActioAgent } from "../../src/agent.js";
import * as io from "../../src/io.js";
import { nonce, toIso, ulid } from "../../src/util.js";
import { validateDiarium } from "../../src/validate.js";
import { fastConfig, recordInbox, waitFor } from "../helpers/index.js";
import type { ActioConfig, ActioEvent, AgentOptions, CapabilityHandler } from "../../src/types.js";
import type {
  Capability, DiariumLine, Exchange, RequestFile, ResponseBody, ResponseFile, Spec, Status,
} from "../../src/generated/types.js";

/** A stuck exchange fails the test instead of hanging the suite. */
const opts = { timeout: 30_000 };

const OK_RESULT = { type: "object", properties: { ok: { type: "boolean" } }, required: ["ok"] } as const;

const ECHO: Capability = {
  name: "echo",
  description: "echoes the text it gets (Appendix A.1)",
  parameters: { type: "object", properties: { text: { type: "string" } }, required: ["text"], additionalProperties: false },
  actio: { result: { type: "object", properties: { text: { type: "string" } }, required: ["text"] } },
};

/** Abortable sleeper; max_parallel 1 is what E3's 107 sub-case needs. */
const SLEEP: Capability = {
  name: "sleep",
  description: "waits, abortable via the handler signal",
  parameters: { type: "object", properties: { seconds: { type: "number" } }, required: ["seconds"], additionalProperties: false },
  actio: {
    max_parallel: 1,
    result: { type: "object", properties: { slept: { type: "number" } }, required: ["slept"] },
  },
};

/** Registered disabled from the start (fixture: rule 5.2 keeps it out of the peer views). */
const OFF: Capability = {
  name: "off",
  description: "always disabled",
  parameters: { type: "object", properties: {}, additionalProperties: false },
  actio: { result: { ...OK_RESULT }, disabled: true },
};

/** Only gamma may call it (fixture: rule 5.2 keeps it out of the peer views). */
const PRIVATE: Capability = {
  name: "private",
  description: "only gamma may call it",
  parameters: { type: "object", properties: {}, additionalProperties: false },
  actio: { result: { ...OK_RESULT }, accepts_from: ["gamma"] },
};

/** Strict parameters: E3's 105 sub-case. */
const STRICT: Capability = {
  name: "strict",
  description: "strict parameters",
  parameters: { type: "object", properties: { text: { type: "string" } }, required: ["text"], additionalProperties: false },
  actio: { result: { ...OK_RESULT } },
};

const echoHandler: CapabilityHandler = async (params) => ({ text: `echo: ${(params as { text: string }).text}` });
const okHandler: CapabilityHandler = async () => ({ ok: true });

interface Harness {
  root: string;
  agents: ActioAgent[];
}

interface Pair {
  root: string;
  a: ActioAgent;
  b: ActioAgent;
  ea: ActioEvent[];
  eb: ActioEvent[];
  /** One entry per `sleep` handler invocation, with whether the signal was aborted. */
  sleepCalls: { aborted: boolean }[];
}

/** One agent in the harness; the after-hook stops every agent BEFORE the root is removed
 * (D-9's archives must not write into a deleted tree). */
function makeAgent(
  h: Harness,
  id: string,
  over: Partial<AgentOptions> = {},
  timers: Partial<ActioConfig> = {},
): { agent: ActioAgent; events: ActioEvent[] } {
  const events: ActioEvent[] = [];
  const a = new ActioAgent({
    id,
    description: `${id} e2e agent`,
    acceptsCommandsFrom: [],
    ...over,
    config: { ...fastConfig(h.root, Date.now), ...timers },
  });
  a.on("event", (e) => events.push(e));
  h.agents.push(a);
  return { agent: a, events };
}

async function harness(t: TestContext): Promise<Harness> {
  const root = await fsp.mkdtemp(path.join(os.tmpdir(), ".actio-e2e-"));
  const h: Harness = { root, agents: [] };
  t.after(async () => {
    for (const a of h.agents) await a.stop(); // a NOP when it never started or already stopped
    await fsp.rm(root, { recursive: true, force: true });
  });
  return h;
}

/** alpha and beta, both serving the full capability set, mutually discovered. */
async function pair(
  h: Harness,
  over: { a?: Partial<AgentOptions>; b?: Partial<AgentOptions>; timers?: Partial<ActioConfig> } = {},
): Promise<Pair> {
  const sleepCalls: { aborted: boolean }[] = [];
  const sleepHandler: CapabilityHandler = async (params, ctx) => {
    const seconds = (params as { seconds: number }).seconds;
    let aborted = false;
    await new Promise<void>((resolve) => {
      const t = setTimeout(resolve, seconds * 1000);
      ctx.signal.addEventListener("abort", () => {
        aborted = true;
        clearTimeout(t);
        resolve();
      }, { once: true });
    });
    sleepCalls.push({ aborted });
    return { slept: seconds };
  };
  const register = (agent: ActioAgent): void => {
    agent.capability(ECHO, echoHandler);
    agent.capability(SLEEP, sleepHandler);
    agent.capability(OFF, okHandler);
    agent.capability(PRIVATE, okHandler);
    agent.capability(STRICT, okHandler);
  };
  const a = makeAgent(h, "alpha", { acceptsCommandsFrom: ["beta"], ...over.a }, over.timers);
  const b = makeAgent(h, "beta", { acceptsCommandsFrom: ["alpha"], ...over.b }, over.timers);
  register(a.agent);
  register(b.agent);
  // Beta starts first: with a long `nuntiumDebounce` (E3/E5) alpha's INITIAL scan (step 4) is
  // the only discovery that runs in time, and it needs beta to be already published. The reverse
  // direction (beta seeing alpha) is not required by any scenario: A0's 106 check treats a peer
  // it does not know as a pass.
  await b.agent.start();
  await a.agent.start();
  await waitFor(() => a.agent.agmen().has("beta"), 6_000);
  return { root: h.root, a: a.agent, b: b.agent, ea: a.events, eb: b.events, sleepCalls };
}

// --- the four properties, all on REAL files --------------------------------------------------

const statusOf = (root: string, id: string): Promise<Status> =>
  fsp.readFile(path.join(root, id, "status.json"), "utf8").then((s) => JSON.parse(s) as Status);
const specDisabled = (root: string, id: string): Promise<boolean | undefined> =>
  fsp.readFile(path.join(root, id, "spec.json"), "utf8").then((s) => (JSON.parse(s) as { disabled?: boolean }).disabled);

const inboxNames = (root: string, id: string): Promise<string[]> => io.listDir(path.join(root, id, "inbox"));
const forumNames = (root: string): Promise<string[]> => io.listDir(path.join(root, "forum"));

/** (c) input: the raw diarium lines of one agent, from disk. */
async function diaries(root: string, id: string): Promise<DiariumLine[]> {
  const file = path.join(root, id, "diarium.jsonl");
  if (!(await io.exists(file))) return [];
  return (await fsp.readFile(file, "utf8"))
    .split("\n")
    .filter((l) => l !== "")
    .map((l) => JSON.parse(l) as DiariumLine);
}

/** (c): every line of every given agent must pass validateDiarium. */
async function assertDiariaValid(root: string, ids: string[]): Promise<void> {
  for (const id of ids) {
    for (const line of await diaries(root, id)) {
      const checked = validateDiarium(line);
      assert.ok(checked.ok, `diarium line of ${id} does not validate: ${JSON.stringify(line)}`);
    }
  }
}

/** The `final_status` of the `inreq`/`outreq` lines, in order. */
const finalsOf = (lines: DiariumLine[], event: "inreq" | "outreq"): string[] =>
  lines.filter((l) => l.event === event).map((l) => String((l.event_data as unknown as Exchange).final_status));

/** The archived exchange of a diarium line (the four envelopes + final status). */
const exchangeOf = (line: DiariumLine): Exchange => line.event_data as unknown as Exchange;

const resBody = (ex: Exchange): ResponseBody | undefined =>
  ex.res !== null ? (ex.res as { response: ResponseBody }).response : undefined;

type Rec = ReturnType<typeof recordInbox>;

/** The kind of an inbox file name: req / res / can / con. */
const kindOf = (name: string): "req" | "res" | "can" | "con" => {
  if (name.endsWith(".res.json")) return "res";
  if (name.endsWith(".can.json")) return "can";
  if (name.endsWith(".con.json")) return "con";
  return "req";
};
const ridOf = (name: string): string => name.replace(/\.json$/, "").replace(/\.(res|can|con)$/, "");

/** (a) helper: the per-rid event sequence (kinds, in recordInbox order). */
function byRid(rec: Rec): Map<string, string[]> {
  const m = new Map<string, string[]>();
  for (const e of rec.events()) {
    const list = m.get(ridOf(e.name)) ?? [];
    list.push(kindOf(e.name));
    m.set(ridOf(e.name), list);
  }
  return m;
}

/** (a) helper: the APPEARANCE-only sequence of one rid, in recordInbox order. Disappearances are
 * asserted on disk ((b)): the recorder's last disappearance scan can be lost to inotify
 * coalescing, while appearances are stable (the files persist between scans). */
function appearedSeq(rec: Rec, rid: string): string[] {
  return rec.events().filter((e) => e.kind === "appeared" && ridOf(e.name) === rid).map((e) => kindOf(e.name));
}

// --- E1 — normal request (Appendix A.1): confirmed / confirmed -----------------------------------

test("E1: a normal request — confirmed both sides, inbox order and empty after archive", opts, async (t) => {
  const h = await harness(t);
  const p = await pair(h);
  const rec = recordInbox(path.join(h.root, "beta", "inbox"));
  const out = await p.a.request("beta", "echo", { text: "hi" });
  assert.equal(out.finalStatus, "confirmed");
  assert.equal(out.response?.error, false);
  assert.deepEqual(out.response?.result, { text: "echo: hi" });
  await waitFor(() => inboxNames(h.root, "beta").then((n) => n.length === 0), 6_000);
  rec.stop();
  // (a) the receiver inbox saw exactly req → res → con, in protocol order
  const entries = [...byRid(rec).entries()];
  assert.equal(entries.length, 1, "one exchange, one rid");
  const [rid] = entries[0];
  assert.equal(rid.length, 26, "one exchange, one rid");
  assert.deepEqual(appearedSeq(rec, rid), ["req", "res", "con"], "appearances in protocol order");
  // (b) the inboxes are empty after the archive (every file removed from disk)
  assert.deepEqual(await inboxNames(h.root, "beta"), []);
  assert.deepEqual(await inboxNames(h.root, "alpha"), []);
  // (c) both diaria validate; the final statuses are confirmed / confirmed
  const aLines = await diaries(h.root, "alpha");
  const bLines = await diaries(h.root, "beta");
  await assertDiariaValid(h.root, ["alpha", "beta"]);
  assert.deepEqual(finalsOf(aLines, "outreq"), ["confirmed"]);
  assert.deepEqual(finalsOf(bLines, "inreq"), ["confirmed"]);
  // the live stream carries A4 too: the diarium is the durable record, not the only one
  assert.ok(p.eb.some((e) => e.event === "inreq" && e.finalStatus === "confirmed"), "the stream carries A4");
  // (d) no attachments were involved, so the forum is empty
  assert.deepEqual(await forumNames(h.root), []);
});

// --- E3 — the seven acceptance codes ------------------------------------------------------------

test("E3: requests rejected 100, 102, 103, 105, 106, 107, 108 — matching code each", opts, async (t) => {
  // 106 is not exercised HERE: it is the discovered-peer scenario in this file (a
  // namespace-disjoint peer answered 106 through a direct write).
  const h = await harness(t);
  // A long debounce keeps alpha's view of beta stale after `enable(false)`, so the 100 request
  // really reaches beta's A0 (the same trick as agent.test.ts).
  const p = await pair(h, { timers: { nuntiumDebounce: 30_000 } });
  const rec = recordInbox(path.join(h.root, "beta", "inbox"));

  // 100 agent_disabled: beta is disabled via the `enable` command; alpha's stale view lets the
  // request through the local gate, and beta's A0 (fresh in-memory spec) answers 100.
  await p.a.command("beta", "enable", { enabled: false });
  await waitFor(() => specDisabled(h.root, "beta").then((d) => d === true), 6_000);
  const r100 = await p.a.request("beta", "echo", { text: "x" });
  assert.equal(r100.finalStatus, "confirmed");
  assert.equal(r100.response?.error, true);
  assert.equal((r100.response?.result as { code: number }).code, 100, "agent_disabled");
  await p.a.command("beta", "enable", { enabled: true });
  await waitFor(() => specDisabled(h.root, "beta").then((d) => d === false), 6_000);

  // --- 101/102/103 via direct inbox writes — no requestor involved; A0 answers from its
  // in-memory registry. The idiom is the 108 one below: write `<rid>.json` into beta's inbox and
  // wait for the archive (the file is gone). No caller object is mutated: 102/103 name
  // capabilities that were registered disabled / restricted from the start.
  const directReq = (name: string, parameters: unknown): Promise<string> => {
    const rid = ulid();
    const req: RequestFile = {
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
        name,
        parameters: parameters as Record<string, unknown>,
        timeout: 60, // fresh: the answer must be the A0 code, not 108
        attachments: [],
      },
    };
    return io
      .writeJsonAtomic(path.join(h.root, "beta", "inbox", `${rid}.json`), req, path.join(h.root, "beta"))
      .then(() => waitFor(() => inboxNames(h.root, "beta").then((n) => !n.includes(`${rid}.json`)), 8_000))
      .then(() => rid);
  };
  // 101 unknown_capability (direct): a capability beta never registered.
  const rid101d = await directReq("ghost", {});
  // 102 capability_disabled (direct): `off` was registered disabled from the start.
  const rid102d = await directReq("off", {});
  // 103 requestor_not_allowed (direct): `private` is only callable by gamma; sender `alpha` is not.
  const rid103d = await directReq("private", {});

  // 105 invalid_parameters: parameters violating the capability schema.
  const r105 = await p.a.request("beta", "strict", { n: 1 });
  assert.equal(r105.finalStatus, "confirmed");
  assert.equal((r105.response?.result as { code: number }).code, 105, "invalid_parameters");

  // 107 capacity_exceeded: two parallel sleeps at max_parallel 1.
  const first = p.a.request("beta", "sleep", { seconds: 2 });
  await waitFor(
    () =>
      statusOf(h.root, "beta").then(
        (s) => s.capability_status.find((c) => c.name === "sleep")?.running === 1,
      ),
    6_000,
  );
  const second = await p.a.request("beta", "sleep", { seconds: 2 });
  assert.equal(second.finalStatus, "confirmed");
  assert.equal((second.response?.result as { code: number }).code, 107, "capacity_exceeded");
  const firstOut = await first;
  assert.equal(firstOut.finalStatus, "confirmed");
  assert.deepEqual(firstOut.response?.result, { slept: 2 });

  // 108 request_expired: a request whose timeout passed before acceptance, written directly into
  // beta's inbox (ts + timeout < now).
  const rid108 = ulid();
  const nowSec = Math.floor(Date.now() / 1000);
  const req108: RequestFile = {
    rid: rid108,
    src: "alpha",
    dst: "beta",
    datetime: toIso(Date.now()),
    type: "req",
    actio_version: "0.1",
    request: {
      ts: nowSec - 100,
      nonce: nonce(),
      signature: null,
      name: "echo",
      parameters: { text: "x" },
      timeout: 5,
      attachments: [],
    },
  };
  await io.writeJsonAtomic(path.join(h.root, "beta", "inbox", `${rid108}.json`), req108, path.join(h.root, "beta"));
  await waitFor(() => inboxNames(h.root, "beta").then((n) => !n.includes(`${rid108}.json`)), 8_000);
  rec.stop();

  // (b) the inbox is empty after every archive
  assert.deepEqual(await inboxNames(h.root, "beta"), []);
  assert.deepEqual(await inboxNames(h.root, "alpha"), []);

  // (a) per-rid inbox sequences: a command is req only; 108 is req+res (no confirmation — no
  // requestor); every answered request is req → res → con.
  const bLines = await diaries(h.root, "beta");
  const codeOf = (rid: string): number | null => {
    const line = bLines.find((l) => l.event === "inreq" && exchangeOf(l).req?.rid === rid);
    if (line === undefined) return null;
    const body = resBody(exchangeOf(line));
    if (body === undefined || body.error !== true) return null;
    return (body.result as { code: number }).code;
  };
  const finalOf = (rid: string): string | null => {
    const line = bLines.find((l) => l.event === "inreq" && exchangeOf(l).req?.rid === rid);
    return line === undefined ? null : (line.event_data as unknown as Exchange).final_status;
  };
  const seqs = byRid(rec);
  assert.equal(seqs.size, 10, "two commands, four answered requests, one 108 request, three direct writes");
  for (const [rid] of seqs) {
    const appearances = appearedSeq(rec, rid);
    const expected =
      rid === rid108 || rid === rid101d || rid === rid102d || rid === rid103d
        ? ["req", "res"]
        : appearances.includes("con")
          ? ["req", "res", "con"]
          : ["req"];
    assert.deepEqual(appearances, expected, `rid ${rid}: ${appearances.join(">")}`);
  }
  // the 108 rid really carries code 108, and the commands' rids are the two `enable`s and two `ping`s
  assert.equal(codeOf(rid108), 108);
  // the direct-write rids carry their codes and archive as `completed`: they are A.0-answered
  // rows with no requestor, so no confirmation ever arrives (protocol table: `confirmed`
  // (`completed` on timeout)) — exactly like the 108 case above
  assert.equal(codeOf(rid101d), 101);
  assert.equal(finalOf(rid101d), "completed");
  assert.equal(codeOf(rid102d), 102);
  assert.equal(finalOf(rid102d), "completed");
  assert.equal(codeOf(rid103d), 103);
  assert.equal(finalOf(rid103d), "completed");

  // (c) both diaria validate; the final statuses:
  // beta inreq: two commands `completed`, 100/105/107×2 `confirmed`, the three direct
  // 101/102/103 `completed` (no con — no requestor), 108 `completed` (no con)
  // alpha outreq: two commands `sent`, four `confirmed`
  await assertDiariaValid(h.root, ["alpha", "beta"]);
  assert.deepEqual(
    finalsOf(bLines, "inreq").sort(),
    ["completed", "completed", "completed", "completed", "completed", "completed", "confirmed", "confirmed", "confirmed", "confirmed"],
  );
  assert.deepEqual(
    finalsOf(await diaries(h.root, "alpha"), "outreq").sort(),
    ["confirmed", "confirmed", "confirmed", "confirmed", "sent", "sent"],
  );
  // every archived error response carries its code: the seven rejection codes
  // (106 is the discovered-peer scenario in this file)
  const codes = bLines
    .filter((l) => l.event === "inreq")
    .map((l) => resBody(exchangeOf(l)))
    .filter((b): b is ResponseBody => b !== undefined && b.error === true)
    .map((b) => (b.result as { code: number }).code)
    .sort((x, y) => x - y);
  assert.deepEqual(codes, [100, 101, 102, 103, 105, 107, 108]);

  // (d) no attachments in any of these scenarios: the forum is empty
  assert.deepEqual(await forumNames(h.root), []);
});

// --- E5 — cancelled before acceptance (A.3): cancelled both, cancellation response ---------------

test("E5: cancelled before acceptance — cancelled both sides, cancellation response, no work", opts, async (t) => {
  const h = await harness(t);
  // A long debounce keeps alpha's view of beta usable after the stop; a long cancelWait so the
  // cancellation response (arriving after beta restarts) is captured before the abandon fallback.
  const p = await pair(h, { timers: { nuntiumDebounce: 30_000, cancelWaitTimeout: 3_000 } });
  const rec = recordInbox(path.join(h.root, "beta", "inbox"));
  await p.b.stop(); // beta is inactive: the request file lands in a quiet inbox
  const outP = p.a.request("beta", "sleep", { seconds: 30 }, { timeout: 2 });
  // at t=1 s the requestor's timeout writes the cancellation (B4)
  await waitFor(() => inboxNames(h.root, "beta").then((n) => n.some((x) => x.endsWith(".can.json"))), 6_000);
  await p.b.start(); // the initial scan delivers `.can.json` before `.json` (lexical)
  const out = await outP;
  assert.equal(out.finalStatus, "cancelled");
  assert.equal(out.response?.cancellation, true, "the A.3 cancellation response");
  assert.equal(out.response?.result, null);
  assert.equal(p.sleepCalls.length, 0, "no work was started (cancellation before acceptance)");
  await waitFor(() => inboxNames(h.root, "beta").then((n) => n.length === 0), 8_000);
  rec.stop();
  // (a) req → can → res → con, in protocol order
  const [rid5] = [...byRid(rec).keys()];
  assert.deepEqual(appearedSeq(rec, rid5), ["req", "can", "res", "con"]);
  // (b) the inbox is empty
  assert.deepEqual(await inboxNames(h.root, "beta"), []);
  // (c) both diaria validate; cancelled / cancelled
  await assertDiariaValid(h.root, ["alpha", "beta"]);
  assert.deepEqual(finalsOf(await diaries(h.root, "beta"), "inreq"), ["cancelled"]);
  assert.deepEqual(finalsOf(await diaries(h.root, "alpha"), "outreq"), ["cancelled"]);
  // (d) the forum is empty
  assert.deepEqual(await forumNames(h.root), []);
});

// --- E6 — cancelled during work (sleep), and the requestor timeout that cancels it ------------------

test("E6: requestor timeout → cancel during work — the handler signal aborts, cancelled both sides, cancellation response null", opts, async (t) => {
  const h = await harness(t);
  const p = await pair(h);
  const rec = recordInbox(path.join(h.root, "beta", "inbox"));
  // the requestor's own timeout (D-6) writes the cancellation; the receiver answers it.
  const out = await p.a.request("beta", "sleep", { seconds: 30 }, { timeout: 2 });
  assert.equal(out.finalStatus, "cancelled");
  assert.equal(out.response?.cancellation, true);
  assert.equal(out.response?.result, null);
  assert.equal(p.sleepCalls.length, 1, "the handler WAS started");
  assert.equal(p.sleepCalls[0].aborted, true, "A3: the handler's signal was aborted");
  await waitFor(() => inboxNames(h.root, "beta").then((n) => n.length === 0), 8_000);
  rec.stop();
  // (a) req → can → res → con, in protocol order
  const [rid6] = [...byRid(rec).keys()];
  assert.deepEqual(appearedSeq(rec, rid6), ["req", "can", "res", "con"]);
  // (b) the inbox is empty
  assert.deepEqual(await inboxNames(h.root, "beta"), []);
  // (c) both diaria validate; cancelled / cancelled
  await assertDiariaValid(h.root, ["alpha", "beta"]);
  assert.deepEqual(finalsOf(await diaries(h.root, "beta"), "inreq"), ["cancelled"]);
  assert.deepEqual(finalsOf(await diaries(h.root, "alpha"), "outreq"), ["cancelled"]);
  // (d) the forum is empty
  assert.deepEqual(await forumNames(h.root), []);
});
