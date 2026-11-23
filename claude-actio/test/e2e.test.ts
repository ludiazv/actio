// End to end: the server is spawned as Claude Code would spawn it; a stand-in MCP client plays
// Claude Code (receives the channel event, calls actio_reply); the actio CLI plays the orchestrator.
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after, before, test } from "node:test";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StdioClientTransport } from "@modelcontextprotocol/sdk/client/stdio.js";
import { ActioAgent } from "actio-ts";
import { z } from "zod";

const root = join(import.meta.dirname, "..");
const tsx = join(root, "node_modules/.bin/tsx");
const cli = join(root, "node_modules", "actio-ts", "dist", "cli.js");
let dir: string;
let client: Client;
let peer: ActioAgent;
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
  writeFileSync(file, JSON.stringify({ actioDir: dir, acceptPrompt: ["orch"] }));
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
  await client.connect(
    new StdioClientTransport({
      command: tsx,
      args: [join(root, "src/server.ts")],
      env: { ...(process.env as Record<string, string>), CLAUDE_ACTIO_CONFIG: file },
    }),
  );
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
