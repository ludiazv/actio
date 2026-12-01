// End-to-end smoke run, run with `npm run smoke`.
// One line per step, exit 0 when all steps pass, 1 otherwise. No LLM call: the faux model.
// Every directory is temporary, so nothing of the user's pi or actio root is touched.
import { spawn } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { ActioAgent, type AgentId, type AgentView, type RequestOutcome } from "actio-ts";

const PKG = fileURLToPath(new URL("..", import.meta.url));
const ROOT = mkdtempSync(join(tmpdir(), "smoke-root-"));
const AGENT_DIR = mkdtempSync(join(tmpdir(), "smoke-agent-"));
const CWD = mkdtempSync(join(tmpdir(), "smoke-cwd-"));

// 1. A temp agent dir whose actio.json exposes the prompt service (D-1, D-17: acceptPrompt empty
//    means `accepts_from` is omitted, so every agent may call it), and lets the in-process peer
//    command the agent (D-27).
writeFileSync(
  join(AGENT_DIR, "actio.json"),
  JSON.stringify({ agentId: "pi1", exposePrompt: true, acceptCommands: ["tester"] }),
);

// 3. pi itself, loaded with the faux provider and this extension. stdin stays open.
const child = spawn(
  "pi",
  ["--mode", "rpc", "--no-session", "-ne", "-e", join(PKG, "test/faux.ts"), "-e", join(PKG, "src/index.ts"),
    "--provider", "faux", "--model", "echo"],
  { cwd: CWD, env: { ...process.env, PI_CODING_AGENT_DIR: AGENT_DIR, ACTIO_DIR: ROOT }, stdio: ["pipe", "pipe", "pipe"] },
);
// What pi1 writes to stdout. RPC mode forwards `ctx.ui.notify` there as `extension_ui_request`
// lines (`@earendil-works/pi-coding-agent/dist/modes/rpc/rpc-mode.js:87`), so the notifications the
// extension sends are visible to the smoke (D-27).
let pi1Out = "";
child.stdout.setEncoding("utf8");
child.stdout.on("data", (chunk: string) => {
  pi1Out += chunk;
});
child.stderr.resume();

// 3b. A second session for the compaction level (D-24): `compactThinking: "low"` on a faux model
// with `reasoning: true` (pi sends a level only to one of those), and `cleanContext: false` so its
// session stays whole and there is something to compact. The settings keep the threshold far away
// and leave a tiny recent window, so a manual `compact` has material to summarize. FAUX_LOG
// records the model and the thinking level of every provider call.
const AGENT_DIR2 = mkdtempSync(join(tmpdir(), "smoke-agent2-"));
writeFileSync(
  join(AGENT_DIR2, "actio.json"),
  JSON.stringify({ agentId: "pi2", exposePrompt: true, compactThinking: "low", cleanContext: false }),
);
writeFileSync(
  join(AGENT_DIR2, "settings.json"),
  JSON.stringify({ compaction: { enabled: true, reserveTokens: 90000, keepRecentTokens: 1 } }),
);
const LOG = join(ROOT, "faux.log");
const child2 = spawn(
  "pi",
  ["--mode", "rpc", "--no-session", "-ne", "-e", join(PKG, "test/faux.ts"), "-e", join(PKG, "src/index.ts"),
    "--provider", "faux", "--model", "thinker"],
  { cwd: CWD, env: { ...process.env, PI_CODING_AGENT_DIR: AGENT_DIR2, ACTIO_DIR: ROOT, FAUX_LOG: LOG }, stdio: ["pipe", "pipe", "pipe"] },
);
child2.stdout.resume();
child2.stderr.resume();

// 2. The in-process peer with one capability, `echo`.
let echoRan = 0;
const tester = new ActioAgent({ id: "tester", description: "smoke peer", acceptsCommandsFrom: [], config: { root: ROOT } });
tester.capability(
  { name: "echo", description: "Echo the text back", parameters: { type: "object", properties: { text: { type: "string" } }, required: ["text"], additionalProperties: false }, actio: { result: { type: "object" } } },
  async (params) => { echoRan++; return { echoed: (params as { text: string }).text }; },
);
await tester.start();

let failed = 0;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const step = (name: string, ok: boolean, detail = "") => {
  // One line per step: a peer's answer can be a multi-line Markdown block.
  console.log(`${ok ? "ok  " : "FAIL"}  ${name}${detail === "" ? "" : `  ·  ${detail.replace(/\s+/g, " ")}`}`);
  if (!ok) failed++;
};
const body = (o: RequestOutcome) => o.response?.result as Record<string, unknown> | undefined;

/** The `ctx.ui.notify` messages pi1 has sent over its RPC stdout so far. */
function pi1Notices(): string[] {
  return pi1Out.split("\n").flatMap((line) => {
    try {
      const o = JSON.parse(line) as { type?: string; method?: string; message?: string };
      return o.type === "extension_ui_request" && o.method === "notify" ? [o.message ?? ""] : [];
    } catch {
      return [];
    }
  });
}

// Wait for a prompt_id to reach `done`, then read its answer (D-13, D-14).
async function answerOf(agent: string, id: string): Promise<string> {
  for (let i = 0; i < 100; i++) {
    const r = body(await tester.request(agent, "retrieve", { prompt_id: id }));
    if (r?.status === "done") return String(r.response ?? "");
    await sleep(200);
  }
  return "<timeout>";
}
async function ask(agent: string, msg: string, extra: Record<string, unknown> = {}): Promise<{ id: string; answer: string }> {
  const id = String(body(await tester.request(agent, "prompt", { msg_prompt: msg, ...extra }))?.prompt_id ?? "");
  return { id, answer: await answerOf(agent, id) };
}
const askPi1 = (msg: string, extra: Record<string, unknown> = {}) => ask("pi1", msg, extra);
/** What the agent reported about one capability (D-23), as a peer reads it. */
const workOf = (view: AgentView | undefined, name: string) =>
  view?.status.capability_status.find((c) => c.name === name) ?? { name, running: -1, queue: -1 };

try {
  // pi1 must show up in the team view with the four prompt capabilities.
  let pi1: AgentView | undefined;
  for (let i = 0; i < 60 && pi1 === undefined; i++) {
    const view: Map<AgentId, AgentView> = await tester.refresh();
    pi1 = view.get("pi1");
    if (pi1 === undefined) await sleep(250);
  }
  const caps = (pi1?.spec.capabilities ?? []).map((c) => c.name).sort().join(" ");
  step("setup: pi1 is in the team view, exposePrompt published its capabilities",
    pi1 !== undefined && caps === "cancel compact prompt retrieve", `capabilities: ${caps || "none"}`);

  // The smoke steps.
  const first = await askPi1("hello");
  step("prompt + retrieve: the answer is the faux echo of the prompt", first.answer === "echo: hello", `answer: ${first.answer}`);

  const again = await tester.request("pi1", "retrieve", { prompt_id: first.id });
  step("retrieve of a forgotten id is error 1000 (D-13)",
    again.finalStatus === "confirmed" && again.response?.error === true && body(again)?.code === 1000,
    `code: ${String(body(again)?.code)}`);

  // The faux model answers with a tool call, so pi runs the `actio` tool, which calls tester/echo.
  const viaTool = await askPi1('toolcall actio {"command":"call","target":"tester/echo","params":{"text":"hi"}}');
  step("a prompt whose reply is an actio tool call runs tester's echo handler",
    echoRan > 0 && viaTool.answer.includes("tester/echo") && viaTool.answer.includes("hi"),
    `echo calls: ${echoRan} · answer: ${viaTool.answer.slice(0, 60)}`);

  // A slow reply keeps the run busy, so the next prompt is queued and can be cancelled (D-14, D-15).
  const slow = await tester.request("pi1", "prompt", { msg_prompt: "slow one" });
  const slowId = String(body(slow)?.prompt_id ?? "");
  const queued = await tester.request("pi1", "prompt", { msg_prompt: "queued one" });
  const queuedId = String(body(queued)?.prompt_id ?? "");
  const state = body(await tester.request("pi1", "retrieve", { prompt_id: queuedId }))?.status;
  step("while a run is in flight the next prompt is queued", state === "queued", `status: ${String(state)}`);
  const cancel = await tester.request("pi1", "cancel", { prompt_id: queuedId });
  const gone = await tester.request("pi1", "retrieve", { prompt_id: queuedId });
  step("cancel of a queued prompt forgets it (D-15)",
    cancel.finalStatus === "confirmed" && cancel.response?.error !== true && body(gone)?.code === 1000,
    `retrieve after cancel: ${JSON.stringify(body(gone))}`);
  const slowAnswer = await answerOf("pi1", slowId);
  const cancelledIsGone = (await tester.request("pi1", "retrieve", { prompt_id: queuedId })).response?.error === true;
  step("the running prompt still finished, and the cancelled sibling stayed forgotten",
    slowAnswer.startsWith("echo:") && cancelledIsGone, `answer: ${slowAnswer.slice(0, 40)}`);

  // compact always answers null (D-16).
  const compact = await tester.request("pi1", "compact", {});
  step("compact answers null, whatever the session does (D-16)",
    compact.finalStatus === "confirmed" && compact.response?.error !== true,
    `finalStatus: ${compact.finalStatus} · result: ${JSON.stringify(body(compact))}`);

  // D-22: `clean_context: false` continues the context; a clean prompt sees only itself, and the
  // keep prompt after it sees only the clean one: the cut is in the session, not a filter.
  await askPi1("keep one", { clean_context: false });
  await askPi1("keep two", { clean_context: false });
  const keepCount = await askPi1("count users", { clean_context: false });
  const cleanCount = await askPi1("count users", { clean_context: true });
  const afterCut = await askPi1("count users", { clean_context: false });
  const keepN = Number(/^users: (\d+)$/.exec(keepCount.answer)?.[1] ?? 0);
  step("a clean prompt sees one user message, the keep prompt after it sees two (D-22)",
    keepN >= 3 && cleanCount.answer === "users: 1" && afterCut.answer === "users: 2",
    `keep: ${keepCount.answer} · clean: ${cleanCount.answer} · after the cut: ${afterCut.answer}`);

  // D-22: 50 clean prompts in a row. Each sees one user message, and the keep prompt after
  // them sees two: the context never grew, so no compaction of another task ever ran. `clean_context`
  // is explicit: an absent one means `cleanContext`, and the default is not this check's subject.
  let everyClean = true;
  for (let i = 0; i < 50; i++) {
    if ((await askPi1("count users", { clean_context: true })).answer !== "users: 1") everyClean = false;
  }
  const bounded = await askPi1("count users", { clean_context: false });
  step("50 clean prompts keep the context bounded and run no compaction (D-22)",
    everyClean && bounded.answer === "users: 2",
    `50 clean · keep after them: ${bounded.answer}`);

  // D-23: the reported work is visible to a peer in the status it already reads. actio-ts D-26
  // coalesces a reported change into one publish per second, hence the waits.
  const workId = String(body(await tester.request("pi1", "prompt", { msg_prompt: "slow work" }))?.prompt_id ?? "");
  await sleep(200);
  const waitId = String(body(await tester.request("pi1", "prompt", { msg_prompt: "queued work" }))?.prompt_id ?? "");
  await sleep(1000); // the coalesced publish lands a second after the first change (actio-ts D-26)
  const seen = (await tester.refresh()).get("pi1");
  const during = workOf(seen, "prompt");
  const busySeen = seen?.status.status === "busy" && during.running === 1 && during.queue === 1;
  const workAnswer = await answerOf("pi1", workId);
  const waitAnswer = await answerOf("pi1", waitId);
  await sleep(1400);
  const settled = (await tester.refresh()).get("pi1");
  const after = workOf(settled, "prompt");
  step("a peer reads the reported work: busy with prompt 1 running and 1 queued, then idle 0/0 (D-23)",
    busySeen && settled?.status.status === "idle" && after.running === 0 && after.queue === 0 &&
      workAnswer.startsWith("echo:") && waitAnswer.startsWith("echo:"),
    `during: ${seen?.status.status} ${JSON.stringify(during)} · after: ${settled?.status.status} ${JSON.stringify(after)}`);

  // D-24: the second session's compaction summary reaches the model at the configured level.
  let pi2: AgentView | undefined;
  for (let i = 0; i < 60 && pi2 === undefined; i++) {
    pi2 = (await tester.refresh()).get("pi2");
    if (pi2 === undefined) await sleep(250);
  }
  await ask("pi2", "prime the session");
  await ask("pi2", "and a second one");
  const compact2 = await tester.request("pi2", "compact", {});
  let levelLine = "";
  // The log appears with the first provider call of that process.
  const logLines = (): string[] => {
    try {
      return readFileSync(LOG, "utf8").split("\n");
    } catch {
      return [];
    }
  };
  for (let i = 0; i < 30 && levelLine === ""; i++) {
    const lines = logLines().filter((l) => l.includes('"model":"thinker"'));
    levelLine = lines.find((l) => l.includes('"reasoning":"low"')) ?? "";
    if (levelLine === "") await sleep(200);
  }
  step("compactThinking sends the compaction summary at that level (D-24)",
    pi2 !== undefined && compact2.finalStatus === "confirmed" && levelLine !== "", levelLine.slice(0, 60));

  // D-27: `acceptCommands` lets the peer command pi1. `enable` rewrites pi1's own `spec.json`, and
  // the pi user is notified of both changes. pi1 is left enabled whatever the step finds.
  const specDisabled = () => {
    try {
      return (JSON.parse(readFileSync(join(ROOT, "pi1", "spec.json"), "utf8")) as { disabled?: boolean }).disabled;
    } catch {
      return undefined;
    }
  };
  let off = false;
  let on = false;
  try {
    await tester.refresh();
    await tester.command("pi1", "enable", { enabled: false });
    for (let i = 0; i < 50 && !off; i++) {
      off = specDisabled() === true;
      if (!off) await sleep(100);
    }
  } finally {
    await tester.refresh();
    await tester.command("pi1", "enable", { enabled: true });
    for (let i = 0; i < 50 && !on; i++) {
      on = specDisabled() !== true;
      if (!on) await sleep(100);
    }
  }
  const notices: string[] = [];
  for (let i = 0; i < 30; i++) {
    notices.length = 0;
    notices.push(...pi1Notices());
    if (notices.includes("actio: disabled by the team") && notices.includes("actio: enabled by the team")) break;
    await sleep(100);
  }
  step("acceptCommands lets the team command pi1: enable false then true rewrites spec.json and notifies the pi user (D-27)",
    off && on && notices.includes("actio: disabled by the team") && notices.includes("actio: enabled by the team"),
    `spec disabled: ${off ? "yes" : "no"} then ${on ? "no" : "yes"} · notices: ${notices.filter((n) => n.startsWith("actio:")).join(" | ") || "none"}`);
} catch (err) {
  step("smoke run aborted", false, err instanceof Error ? err.message : String(err));
} finally {
  await tester.stop({ force: true });
  child.stdin.end();
  child2.stdin.end();
  if (!child.killed) await new Promise<void>((r) => { child.once("close", () => r()); setTimeout(r, 8000); });
  if (!child2.killed) await new Promise<void>((r) => { child2.once("close", () => r()); setTimeout(r, 8000); });
  // Keep the folders only when something failed, so a green run leaves nothing in /tmp.
  if (failed === 0) {
    for (const dir of [ROOT, AGENT_DIR, AGENT_DIR2, CWD]) rmSync(dir, { recursive: true, force: true });
    step("teardown: temp folders removed", true);
  } else {
    step(`teardown: temp folders kept for inspection: ${ROOT} · ${AGENT_DIR} · ${AGENT_DIR2} · ${CWD}`, true);
  }
}
console.log(failed === 0 ? "SMOKE OK" : `SMOKE FAILED (${failed})`);
process.exit(failed === 0 ? 0 : 1);
