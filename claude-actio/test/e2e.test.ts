// End to end: the server is spawned as Claude Code would spawn it; a stand-in MCP client plays
// Claude Code (receives the channel event, calls actio_reply); the actio CLI plays the orchestrator.
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after, before, test } from "node:test";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StdioClientTransport } from "@modelcontextprotocol/sdk/client/stdio.js";
import { ActioAgent, type AgentView } from "actio-ts";
import { z } from "zod";

const root = join(import.meta.dirname, "..");
const tsx = join(root, "node_modules/.bin/tsx");
const cli = join(root, "node_modules", "actio-ts", "dist", "cli.js");
let dir: string;
let client: Client;
let peer: ActioAgent;
let serverErr = ""; // everything the server wrote to stderr, kept for the command test
const events: { content: string; meta: Record<string, string> }[] = [];

const ChannelNotification = z.object({
  method: z.literal("notifications/claude/channel"),
  params: z.object({ content: z.string(), meta: z.record(z.string(), z.string()) }),
});

type Reply = { error: boolean; result: any };

/** Runs `actio --json call <src> oracle <cap> <json>` (the CLI exits 0 even for an error answer). */
function callAs(src: string, cap: string, params: object): Promise<Reply> {
  return new Promise((resolve, reject) => {
    execFile(tsx, [cli, "--json", "call", src, "oracle", cap, JSON.stringify(params), "--timeout", "20"], { env: { ...process.env, ACTIO_DIR: dir } }, (err, stdout, stderr) => {
      try {
        const res = JSON.parse(stdout).response;
        resolve({ error: res?.error === true, result: res?.result });
      } catch {
        reject(new Error(`no answer (${err?.message ?? ""}): ${stdout}${stderr}`));
      }
    });
  });
}
const call = (cap: string, params: object): Promise<Reply> => callAs("orch", cap, params);

before(async () => {
  dir = mkdtempSync(join(tmpdir(), "claude-actio-"));
  const file = join(dir, "claude-actio.json");
  // `echo` is on the accept list so the oracle stays in its view: a peer with nothing usable there
  // discards the agent (discovery rule 6), and the report tests read the oracle through that view.
  // `orch` may command the oracle: the command test disables and re-enables it.
  writeFileSync(file, JSON.stringify({ actioDir: dir, acceptPrompt: ["orch", "echo"], acceptCommands: ["orch"] }));
  process.env.ACTIO_DIR = dir; // read by the peer's start()
  peer = new ActioAgent({ id: "echo", description: "echo peer", acceptsCommandsFrom: [] });
  peer.capability(
    {
      name: "echo",
      description: "echoes the text",
      parameters: { type: "object", properties: { text: { type: "string" } }, required: ["text"], additionalProperties: false },
      actio: { result: { type: "object", properties: { text: { type: "string" } }, required: ["text"] } },
    },
    async (params) => ({ text: (params as { text: string }).text }),
  );
  await peer.start();
  client = new Client({ name: "fake-claude-code", version: "0" }, { capabilities: {} });
  client.fallbackNotificationHandler = async (n) => {
    const p = ChannelNotification.safeParse(n);
    if (p.success) events.push(p.data.params);
  };
  const transport = new StdioClientTransport({
    command: tsx,
    args: [join(root, "src/server.ts")],
    env: { ...(process.env as Record<string, string>), CLAUDE_ACTIO_CONFIG: file },
    stderr: "pipe", // the server's stderr carries the enabled line; the test reads it, nothing forwards it
  });
  transport.stderr?.on("data", (chunk: Buffer) => {
    serverErr += chunk.toString();
  });
  await client.connect(transport);
});

after(async () => {
  await client.close();
  await peer.stop();
  rmSync(dir, { recursive: true, force: true });
});

test("declares the channel capability, instructions and the reply tool", async () => {
  assert.deepEqual(client.getServerCapabilities()?.experimental?.["claude/channel"], {});
  assert.match(client.getInstructions() ?? "", /actio_reply/);
  const tools = await client.listTools();
  assert.deepEqual(tools.tools.map((t) => t.name), ["actio_reply", "actio_list_team", "actio_info", "actio_call"]);
});

test("prompt → channel event → actio_reply → retrieve", async () => {
  const sent = await call("prompt", { msg_prompt: "what is 2+2?" });
  assert.equal(sent.error, false);
  const { prompt_id } = sent.result;
  assert.match(prompt_id, /^[0-9a-f]{8}$/);
  assert.equal(events.length, 1);
  assert.equal(events[0]!.content, "what is 2+2?");
  assert.deepEqual(events[0]!.meta, { prompt_id, from: "orch" });

  assert.deepEqual((await call("retrieve", { prompt_id })).result, { status: "running" });
  const r = await client.callTool({ name: "actio_reply", arguments: { prompt_id, text: "4" } });
  assert.notEqual(r.isError, true);
  assert.deepEqual((await call("retrieve", { prompt_id })).result, { status: "done", response: "4" });
  const again = await call("retrieve", { prompt_id }); // done is read once, then forgotten
  assert.equal(again.error, true);
  assert.equal(again.result.code, 1000);
});

test("cancel forgets the prompt, notifies the session and rejects a late reply", async () => {
  const { prompt_id } = (await call("prompt", { msg_prompt: "slow work" })).result;
  const seen = events.length;
  assert.equal((await call("cancel", { prompt_id })).error, false);
  assert.equal(events.length, seen + 1);
  assert.equal(events.at(-1)!.meta.cancelled, "true");
  const r = await client.callTool({ name: "actio_reply", arguments: { prompt_id, text: "late" } });
  assert.equal(r.isError, true);
  assert.equal((await call("retrieve", { prompt_id })).result.code, 1000);
});

test("accepts_from refuses a caller that is not on the list", async () => {
  const seen = events.length;
  const res = await callAs("stranger", "prompt", { msg_prompt: "hi" });
  assert.equal(res.error, true);
  assert.equal(res.result.code, 103);
  assert.equal(events.length, seen); // nothing reached the session
});

/** Calls an MCP tool of the server as Claude Code would; returns [isError, text]. */
async function tool(name: string, args: Record<string, unknown>): Promise<[boolean, string]> {
  const r = (await client.callTool({ name, arguments: args })) as { isError?: boolean; content: { text: string }[] };
  return [r.isError === true, r.content[0]!.text];
}

test("the session lists the team (without itself) and reads a capability", async () => {
  const [err, out] = await tool("actio_list_team", {});
  assert.equal(err, false);
  assert.deepEqual(JSON.parse(out), [{ id: "echo", description: "echo peer", capabilities: ["echo"] }]);
  const [, detail] = await tool("actio_info", { id: "echo", capability: "echo" });
  assert.equal(JSON.parse(detail).capabilities[0].parameters.required[0], "text");
  assert.equal((await tool("actio_info", { id: "oracle" }))[0], true); // never itself
});

test("the session calls a peer; bad targets and params are refused locally", async () => {
  const [err, out] = await tool("actio_call", { target: "echo/echo", params: { text: "hi" } });
  assert.equal(err, false);
  const res = JSON.parse(out);
  assert.equal(res.finalStatus, "confirmed");
  assert.deepEqual(res.result, { text: "hi" });
  assert.match((await tool("actio_call", { target: "echo/echo", params: { nope: 1 } }))[1], /invalid params/);
  assert.match((await tool("actio_call", { target: "ghost/echo", params: {} }))[1], /not in the team view/);
  assert.match((await tool("actio_call", { target: "echo", params: {} }))[1], /invalid target/);
});

// What the team sees while the oracle works (actio-ts D-26): the peer's own view of the real server.

/** The oracle as this peer sees it, from a fresh scan of the tree. */
async function oracleView(): Promise<AgentView> {
  const view = (await peer.refresh()).get("oracle");
  assert.ok(view !== undefined, "the oracle is not in the peer's view");
  return view;
}

/** The `prompt` counters the peer reads in the oracle's status. */
function promptCount(view: AgentView): { name: string; running: number; queue: number } | undefined {
  return view.status.capability_status.find((c) => c.name === "prompt");
}

/** Polls `check` every 50 ms until it holds; false once `ms` has passed. */
async function until(check: () => Promise<boolean>, ms = 5_000): Promise<boolean> {
  const deadline = Date.now() + ms;
  for (;;) {
    if (await check()) return true;
    if (Date.now() >= deadline) return false;
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
}

/** What a peer reads of the report: the state, the `prompt` counters, and the reported fields. A
 * field never reported is absent, as it is from `status.json`. */
function report(view: AgentView): Record<string, unknown> {
  const c = promptCount(view);
  const got: Record<string, unknown> = { status: view.status.status, running: c?.running ?? -1, queue: c?.queue ?? -1 };
  if (view.status.msg !== undefined) got.msg = view.status.msg;
  if (view.status.tasks !== undefined) got.tasks = view.status.tasks;
  return got;
}

const IDLE: Record<string, unknown> = { status: "idle", running: 0, queue: 0 };

/** Polls until the peer's view of the report is `want`; false once the bound passes. A reported
 * change that does not flip idle/busy lands within the debounce window (actio-ts D-26). */
async function untilView(want: Record<string, unknown>, ms = 5_000): Promise<boolean> {
  return until(async () => {
    try {
      assert.deepEqual(report(await oracleView()), want);
      return true;
    } catch {
      return false;
    }
  }, ms);
}

/** The `prompt` counters a peer reads, as a poll. */
function counts(running: number, queue: number): () => Promise<boolean> {
  return async () => {
    const c = promptCount(await oracleView());
    return c?.running === running && c?.queue === queue;
  };
}

/** The oracle's diarium `status` lines in order: the file, because the CLI would spawn a process per read. */
function statusLines(): string[] {
  const file = join(dir, "oracle", "diarium.jsonl");
  if (!existsSync(file)) return [];
  return readFileSync(file, "utf8")
    .split("\n")
    .filter((line) => line !== "")
    .map((line) => JSON.parse(line) as { event: string; event_data: unknown })
    .filter((e) => e.event === "status")
    .map((e) => String(e.event_data));
}

test("an accepted prompt makes the oracle busy to its peers, and the answer returns it to idle", async () => {
  assert.ok(await untilView(IDLE), "the oracle was not idle before the prompt");
  const before = statusLines().length;
  const { prompt_id } = (await call("prompt", { msg_prompt: "what is the plan?" })).result;
  const busy: Record<string, unknown> = {
    status: "busy",
    running: 1,
    queue: 0,
    msg: "answering orch",
    tasks: [{ capability: "prompt", name: prompt_id, title: prompt_id, status: "running" }],
  };
  assert.ok(await untilView(busy), "the peer never saw the prompt as running work");
  assert.deepEqual(report(await oracleView()), busy);
  assert.notEqual((await call("retrieve", { prompt_id })).result.status, "done"); // the answer is not in yet

  assert.notEqual((await client.callTool({ name: "actio_reply", arguments: { prompt_id, text: "4" } })).isError, true);
  assert.ok(await untilView(IDLE), "the oracle never went idle");
  assert.deepEqual(report(await oracleView()), IDLE);
  assert.deepEqual(statusLines().slice(before), ["busy", "idle"], "each flip of the state wrote one status line");
});

test("cancelling the only prompt returns the oracle to idle", async () => {
  const { prompt_id } = (await call("prompt", { msg_prompt: "slow work" })).result;
  assert.ok(await until(counts(1, 0)), "the prompt never showed as running work");
  assert.equal((await call("cancel", { prompt_id })).error, false);
  assert.ok(await untilView(IDLE), "the oracle stayed busy after the cancel");
});

test("a retrieve after the answer changes nothing in the peers' view", async () => {
  const { prompt_id } = (await call("prompt", { msg_prompt: "quick one" })).result;
  assert.notEqual((await client.callTool({ name: "actio_reply", arguments: { prompt_id, text: "done" } })).isError, true);
  assert.ok(await untilView(IDLE), "the answer never returned the oracle to idle");
  assert.deepEqual((await call("retrieve", { prompt_id })).result, { status: "done", response: "done" });
  assert.equal(await untilView({ status: "busy", running: 1, queue: 0 }, 1_500), false, "a late retrieve changed what the peers see");
  assert.deepEqual(report(await oracleView()), IDLE);
});

test("a second prompt reaches the peers' counts within the debounce and writes no diarium line", async () => {
  assert.ok(await untilView(IDLE), "the oracle was not idle before the prompts");
  const lines = statusLines().length;
  const a = (await call("prompt", { msg_prompt: "first question" })).result.prompt_id as string;
  assert.ok(await until(async () => statusLines().slice(lines).join(",") === "busy"), "the busy flip wrote no single status line");
  assert.equal((await oracleView()).status.status, "busy");
  const b = (await call("prompt", { msg_prompt: "second question" })).result.prompt_id as string;
  assert.ok(await until(counts(1, 1)), "the second prompt never reached the peer's counts");
  assert.deepEqual(statusLines().slice(lines), ["busy"], "a counts-only change wrote a status line");
  for (const id of [a, b]) {
    assert.notEqual((await client.callTool({ name: "actio_reply", arguments: { prompt_id: id, text: "ok" } })).isError, true);
  }
  assert.ok(await untilView(IDLE), "the oracle never went idle");
});

// The command lane: an agent listed in `acceptCommands` can disable and re-enable the oracle, and the
// server says on stderr which way the team set it.

const DISABLED = "claude-actio: disabled by the team";
const ENABLED = "claude-actio: enabled by the team";

/** How many times the server wrote exactly this line to its stderr. */
function errLines(line: string): number {
  return serverErr.split("\n").filter((l) => l === line).length;
}

/** The oracle's published spec.json, as the tree holds it. A disabled agent still answers commands,
 * so the flag is read from the file rather than from a peer's view. */
function oracleSpec(): { accepts_commands_from: string[]; disabled?: boolean } {
  return JSON.parse(readFileSync(join(dir, "oracle", "spec.json"), "utf8")) as { accepts_commands_from: string[]; disabled?: boolean };
}

/** Runs `actio cmd orch oracle <name> <json>`: a command is delivered, never answered. */
function commandAs(src: string, name: string, params: unknown): Promise<void> {
  return new Promise((resolve, reject) => {
    execFile(tsx, [cli, "--json", "cmd", src, "oracle", name, JSON.stringify(params)], { env: { ...process.env, ACTIO_DIR: dir } }, (err, stdout, stderr) => {
      if (err !== null) reject(new Error(`cmd ${name} failed (${err.message}): ${stdout}${stderr}`));
      else resolve();
    });
  });
}

test("an agent in acceptCommands disables and re-enables the oracle, and the server says so", async () => {
  assert.deepEqual(oracleSpec().accepts_commands_from, ["orch"]); // the configured list, published
  try {
    await commandAs("orch", "enable", { enabled: false });
    assert.ok(
      await until(async () => errLines(DISABLED) === 1 && oracleSpec().disabled === true),
      `the oracle was never disabled; the server wrote ${JSON.stringify(serverErr)}`,
    );
    assert.equal(errLines(DISABLED), 1);
    assert.equal(errLines(ENABLED), 0);
    await commandAs("orch", "enable", { enabled: true });
    assert.ok(
      await until(async () => errLines(ENABLED) === 1 && oracleSpec().disabled !== true),
      `the oracle was never re-enabled; the server wrote ${JSON.stringify(serverErr)}`,
    );
    assert.equal(errLines(ENABLED), 1);
    assert.equal(errLines(DISABLED), 1);
  } finally {
    // The other tests call the oracle, so it must be enabled whatever happened above. A second
    // `enable true` is no change, and the event follows a real change only.
    await commandAs("orch", "enable", { enabled: true }).catch(() => undefined);
  }
});
