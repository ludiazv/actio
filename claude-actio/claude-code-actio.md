# Joining a Claude Code session to an Actio team

Research report, 2026-11-04. Written for a reader with no context.

Context: Actio is a file-based agent coordination protocol (its spec is `doc/actio_protocol.md` in the Actio repository). Agents share a root folder and call each other's capabilities. `actio-ts/` implements it. `pi-actio/` makes a pi session a team member and offers a "prompt service" with four capabilities: `prompt {msg_prompt, asap?}` returns `{prompt_id}` at once, `retrieve {prompt_id}` returns `{status: queued|running|done, response}`, `cancel`, and `compact`. A team of pi sessions (an orchestrator and workers) is being built on this. The "oracle" is a role that lives in an established Claude Code session, and today the user relays files to it by hand.

Question: what is the simplest way for an already-running Claude Code session to receive prompts from team members and return answers?

Evidence labels used below: **[verified]** I ran it here. **[docs]** the official documentation states it (code.claude.com, fetched 2026-11-04, Claude Code on this machine is 2.1.318). **[inferred]** my reasoning, not tested.

## 1. Recommendation

Write one small MCP server (TypeScript, about 80 lines, on `actio-ts` through its package entry) that is both a Claude Code **channel** and an Actio agent. When a team member calls `prompt`, the server pushes the text into the Claude Code session as a channel event tagged with a `prompt_id`. The server also exposes one MCP tool, `actio_reply(prompt_id, text)`. Claude is told (through the channel `instructions`) to call it once with its final answer, and that call marks the prompt `done`, which `retrieve` then returns. Package it as a plugin (3 files) and start or resume the session with `--dangerously-load-development-channels plugin:...` (or `server:...`). It offers `prompt`, `retrieve` and `cancel` with the same schemas as pi-actio, so the orchestrator needs no change. Two limits must be accepted. A channel **cannot attach to a session that is already running**: the session has to be restarted or resumed once with the flag. And the answer depends on the model calling the reply tool (section 2.3).

## 2. Facts

### 2.1 Channels [docs]

- A channel is an MCP server that Claude Code spawns as a stdio subprocess, which pushes events into the running session so Claude can react to them. Pages: `/docs/en/channels` and `/docs/en/channels-reference`.
- The server declares `capabilities.experimental['claude/channel'] = {}`. It pushes an event with the MCP notification method `notifications/claude/channel` and params `{content: string, meta?: Record<string,string>}`. Each `meta` key becomes an attribute of the tag Claude sees:
  `<channel source="actio" prompt_id="f658eaa7" from="orch">…content…</channel>`.
  Meta keys must be letters, digits and underscores only; others are silently dropped. `source` is set by Claude Code from the server name.
- Two-way: declare `tools: {}` and register an ordinary MCP tool. Nothing about it is channel-specific. The `instructions` string in the Server constructor is delivered to Claude as context and should say when to call the tool and which tag attribute to pass back. A permission-relay capability, `claude/channel/permission`, also exists (see 2.4).
- Opt-in: the server must be named at startup with `--channels` (accepts only plugins on Anthropic's allowlist), or with `--dangerously-load-development-channels plugin:<name>@<marketplace>` or `server:<name>` (for a bare `.mcp.json` server). Being in `.mcp.json` is not enough. The development flag shows a confirmation dialog at start, only works in an interactive session (ignored with `-p` or in the Agent SDK), and bypasses only the allowlist, not the org policy. A custom channel is not on the allowlist, so the development flag is what we need. Neither flag appears in `claude --help` (documented; I confirmed `--help` on 2.1.318 does not list them).
- **Attaching to a running session: not possible.** The docs describe the flag only "at startup" ("Exit Claude Code and restart with the channel flag"). Nothing documents enabling a channel in a live session. **[inferred]** The nearest thing is exit and `claude --resume <session-id> --dangerously-load-development-channels ...`, which keeps the conversation context (resume exists in `--help`; combining it with the channel flag I did not test).
- Availability [docs]: research preview, rolling out gradually, flag syntax and protocol "may change". Requires claude.ai login or a Console API key. Not available on Bedrock, Vertex or Foundry. Pro/Max users without an organization have no further checks. Team and Enterprise: blocked until an Owner enables `channelsEnabled` (managed setting or Organization settings > Claude Code > Channels). If it is off the server still connects and its tools work, but channel messages silently do not arrive. A startup warning says so.
- Delivery is fire-and-forget [docs]: `await mcp.notification()` resolves when the bytes are written to stdio, not when Claude processed them, and nothing is returned if the session did not load the server as a channel. Hence the need for a reply tool.
- v2 MCP runtime note [docs]: a channel server that negotiates protocol revision 2026-07-28 is not registered as a channel. Stdio servers are asked for that revision by default; set `MCP_PROTOCOL_NEGOTIATION=legacy` in the server's env if events do not arrive. I could not test this (Claude Code was not run).

### 2.2 Plugin packaging [docs]

Smallest layout. A plugin needs only `.claude-plugin/plugin.json` with `name`; without it the plugin name is the directory name. The MCP file `.mcp.json` at the plugin root is auto-loaded:

```
cc-actio/
  .claude-plugin/plugin.json     {"name":"actio-oracle"}   (the name must not start with "claude-")
  .mcp.json                      {"mcpServers":{"actio":{"command":"npx","args":["tsx","${CLAUDE_PLUGIN_ROOT}/server.ts"],
                                   "env":{"ACTIO_DIR":"...","ACTIO_AGENT_ID":"oracle","ACTIO_ACCEPT_PROMPT":"orchestrator"}}}}
  server.ts                      (+ package.json with @modelcontextprotocol/sdk, actio-ts as a file: dependency)
```

- `plugin.json` can also declare `"channels":[{"server":"actio", ...}]`, which only adds a config prompt (`userConfig`) for the plugin; it is optional and not needed for the opt-in.
- Plugin MCP tools are named `mcp__plugin_<plugin>_<server>__<tool>` in permission rules and hook matchers; the bare `mcp__<server>__…` form never matches a plugin server [docs].
- Local testing without a marketplace: the `--plugin-dir` flag loads a plugin from disk for one session; the docs for the channel-in-plugin form say `plugin:<name>@<marketplace>`, so for a local plugin it is simplest to skip the plugin and use the bare form. **Simplest of all: no plugin.** Put the server in a `.mcp.json` (project) or `~/.claude.json` entry and start with `--dangerously-load-development-channels server:actio`. [docs] Packaging as a plugin gains only `/plugin install` convenience; it does not remove the development flag. `${CLAUDE_PLUGIN_ROOT}` is only for plugins.
- Dependencies: the server needs `node_modules` (MCP SDK, zod, actio-ts, ajv). A plugin's install dir is replaced on update; keep `node_modules` in `${CLAUDE_PLUGIN_DATA}` or just use the bare `.mcp.json` pointing at a repo checkout where `npm install` was run.
- Runtime: the docs examples use Bun, but Node works [docs]. `actio-ts` has `exports` pointing at a `.ts` file, so run it with `tsx` (Node 24 will not strip types under `node_modules`). **[verified]** `node --import tsx server.ts` works.

### 2.3 Mapping "Claude finished" to `retrieve`

Options:

1. **Reply tool (recommended, and the only thing the docs bless).** Claude calls `actio_reply(prompt_id, text)`. Deterministic mapping by `prompt_id`; Claude can answer several batched prompts in one turn; the text is exactly what Claude chose to send (not tool chatter). Failure mode: the model never calls it (forgets, is interrupted, gets an error, hits a permission denial). Then the prompt stays `running` forever from the caller's view. Mitigations: (a) precise `instructions`; (b) a fallback (below); (c) the orchestrator times out, which it should do anyway; (d) `retrieve` reports `running` honestly. The docs themselves suggest this pattern for delivery confirmation: "expose a reply tool that Claude can call to report status back".
2. **Stop hook fallback.** The `Stop` hook fires when Claude finishes responding and receives `session_id`, `transcript_path` and `last_assistant_message` (the final assistant text of the turn; the docs recommend it over reading the transcript, which is written asynchronously) [docs]. Hook handlers can be `command` or `http`. It can POST to a local port of the same MCP server, which then completes every still-`running` prompt with `last_assistant_message`. This reproduces pi-actio's `agent_settled` semantics (D-14: the run's final assistant text). Weaknesses [inferred]: it fires for the user's own turns too; when several channel events were batched into one turn it cannot attribute the text to one prompt (use it only if exactly one prompt is pending, otherwise leave it); it needs hook config in the user's settings or in the plugin's `hooks/hooks.json`; and I did not verify that a Stop fires on a channel-triggered turn (it should, being the normal turn end). Recommendation: start with the reply tool alone; add the Stop hook only if forgetting turns out to be common in practice.
3. A `StopFailure` hook exists for turns ended by API errors (rate limit and so on); it could mark prompts failed. [docs]

### 2.4 Busy, queue, and permission behavior

- Events queue and are processed in order. If several arrive while Claude is busy they are "delivered together on the next turn and Claude handles them as a group". [docs] So there is no distinguishable `queued` state at the server: after the push, a prompt is `running` (a more honest name would be "delivered"). If the orchestrator needs exact `queued` vs `running`, the server can serialize: hold prompts in its own FIFO and push the next only after the previous `actio_reply` (or a timeout). That is about 15 more lines and restores pi-actio's one-at-a-time semantics. [inferred] `asap` has no equivalent (no steer); ignore it.
- Mid-turn arrival: the docs do not say whether a mid-turn event interrupts or waits; they say it is queued for the next turn. [docs]; the details are untested.
- Permission prompts: when Claude hits a tool needing approval, the terminal dialog opens and "the session pauses until you respond". [docs] An unattended oracle therefore stalls on the first unapproved tool, **including the `actio_reply` call itself the first time** (the docs' own walkthrough shows a permission dialog for the `reply` tool). Safe options, from most to least safe:
  1. Allow-list only the reply tool in settings (rule form for a plugin server: `mcp__plugin_<plugin>_actio__actio_reply`; for a bare `.mcp.json` server `mcp__actio__actio_reply`) plus the few read-only tools the oracle needs. Everything else still asks.
  2. Declare `claude/channel/permission` and relay prompts to a human on another channel, so a person can approve remotely. The docs warn to do this only if the channel authenticates the sender, because anyone who can reply can approve tool use. Not recommended here, since Actio senders are not authenticated (section 5).
  3. `--dangerously-skip-permissions`: the docs say it bypasses most prompts, only for trusted environments. Not recommended for a session that takes text from other agents.
  4. In `-p` mode multiple-choice and plan approval tools are disabled so the session never stalls, but the development channel flag is ignored in `-p`, so not usable for us. [docs]

### 2.5 Alternatives, briefly

| Option | Verdict for an established session |
|---|---|
| Hooks + file polling (e.g. `UserPromptSubmit` or `PostToolUse` hook reads an inbox file and injects `additionalContext`; the Stop hook writes the answer) | Needs no flag and no restart, and works in a live session, but Claude only sees the inbox when something else triggers a turn; an idle session never wakes up. A hook cannot start a turn by itself. So it only suits a session that a human is already driving. [inferred, hook behavior from docs] |
| `claude -p --resume <id>` (headless or Agent SDK) | Simple, reliable output (final text is the return value), and you can script a loop. But it is a second process on the same session file: it does not feed the live interactive window, and concurrent writers to one session are unsafe. The user said the session is "established", meaning someone sits in it. Good if the oracle can be a headless worker; bad if the user must watch and steer it. [inferred] |
| Remote Control | Lets the *user* drive the local session from claude.ai or the mobile app; it is a human interface, not an inbound hook for another program. Not a fit. [docs: "You drive your local session from claude.ai or the mobile app"] |
| Session-scoped scheduled tasks / `/loop` that polls an inbox | Polling inside the session; works while idle but costs a turn per poll, and is clumsy. [inferred] |

## 3. Design

Components:

1. `server.ts`: one process, spawned by Claude Code over stdio. MCP `Server` with the channel capability and one tool, plus an `ActioAgent` (`id` from `ACTIO_AGENT_ID`, default `oracle`) with capabilities `prompt`, `retrieve`, `cancel`, registered before `agent.start()`.
2. Registration: `.mcp.json` entry (or plugin), plus a settings allow rule for the reply tool.
3. (Optional) a Stop hook `http` handler to `127.0.0.1:<port>` of the server as the fallback in 2.3.

Data flow:

```
orchestrator --Actio call prompt--> server.ts (ActioAgent handler)
   server: id = random 8 hex; entries[id] = running
   server --notifications/claude/channel {content, meta:{prompt_id, from}}--> Claude Code --> session (<channel ...> tag)
   Claude works, then calls tool actio_reply(prompt_id, text)
   server: entries[id] = done(text)
orchestrator --Actio call retrieve {prompt_id}--> {status:"done", response:text}  (entry then forgotten, as in pi-actio)
```

Capabilities offered (same schemas and error 1000 for an unknown id as pi-actio's `prompt.ts`, so no orchestrator change):

- `prompt {msg_prompt, asap?}` returns `{prompt_id}` at once. `asap` is accepted and ignored.
- `retrieve {prompt_id}` returns `{status: running}` or `{status: done, response}`; `queued` only if the optional serialization is added. `done` forgets the entry.
- `cancel {prompt_id}` forgets the entry and pushes a channel notice "prompt X was cancelled; do not answer it". It cannot abort a turn in progress (no API). `actio_reply` for a forgotten id returns an error to the model.
- `compact`: **not offered** (inferred: a channel cannot run `/compact`; the model cannot invoke slash commands). Check that the orchestrator tolerates a missing `compact`. This is the one gap against pi-actio's contract.

`accepts_from`: set on every capability from an env var (`ACTIO_ACCEPT_PROMPT`), as pi-actio does through its `acceptPrompt` config.

Size: the verified probe is **79 lines** including imports and the `retrieve`/`cancel` handlers. Add about 15 lines for serialization, about 20 for a Stop-hook HTTP listener, and about 10 for the plugin files. Expect 80 to 130 lines in all.

### Code (verified against a fake Claude Code, see section 5)

The file below is `server.ts` as I ran it. Only its import path to `actio-ts` is probe-specific (in real use `import … from "actio-ts"` with a `file:` dependency).

```ts
import { randomBytes } from "node:crypto";
import { Server } from "@modelcontextprotocol/sdk/server/index.js";
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import { ListToolsRequestSchema, CallToolRequestSchema } from "@modelcontextprotocol/sdk/types.js";
import { ActioAgent, ActioError } from "actio-ts";

const id = process.env.ACTIO_AGENT_ID ?? "oracle";
const accept = (process.env.ACTIO_ACCEPT_PROMPT ?? "").split(",").filter(Boolean);
const accepts = accept.length ? { accepts_from: accept } : {};

type Entry = { status: "running" | "done"; answer?: string };
const entries = new Map<string, Entry>();
const PID = { type: "string", pattern: "^[0-9a-f]{8}$" };
const byId = { type: "object", properties: { prompt_id: PID }, required: ["prompt_id"], additionalProperties: false };

const mcp = new Server(
  { name: "actio", version: "0.0.1" },
  {
    capabilities: { experimental: { "claude/channel": {} }, tools: {} },
    instructions:
      'Team members send prompts as <channel source="actio" prompt_id="..." from="...">. Do what the prompt asks, ' +
      "then call the actio_reply tool exactly once with that prompt_id and your complete answer as text. " +
      "The answer is the only thing the sender sees; your normal chat text is not delivered to them.",
  },
);
mcp.setRequestHandler(ListToolsRequestSchema, async () => ({ tools: [{
  name: "actio_reply", description: "Deliver the final answer to an Actio prompt",
  inputSchema: { type: "object", properties: { prompt_id: { type: "string" }, text: { type: "string" } }, required: ["prompt_id", "text"] },
}]}));
mcp.setRequestHandler(CallToolRequestSchema, async (req) => {
  const { prompt_id, text } = req.params.arguments as { prompt_id: string; text: string };
  const e = entries.get(prompt_id);
  if (!e) return { isError: true, content: [{ type: "text", text: `unknown or cancelled prompt_id ${prompt_id}` }] };
  e.status = "done"; e.answer = text;
  return { content: [{ type: "text", text: "delivered" }] };
});

const agent = new ActioAgent({ id, description: "Claude Code session (oracle)", acceptsCommandsFrom: [] });
agent.capability({ name: "prompt", description: "Send a prompt to this Claude Code session; poll with retrieve.",
  parameters: { type: "object", properties: { msg_prompt: { type: "string", minLength: 1 }, asap: { type: "boolean" } }, required: ["msg_prompt"], additionalProperties: false },
  actio: { result: { type: "object", properties: { prompt_id: PID }, required: ["prompt_id"], additionalProperties: false }, ...accepts },
}, async (params, ctx) => {
  const pid = randomBytes(4).toString("hex");
  entries.set(pid, { status: "running" });
  await mcp.notification({ method: "notifications/claude/channel",
    params: { content: (params as { msg_prompt: string }).msg_prompt, meta: { prompt_id: pid, from: ctx.src } } });
  return { prompt_id: pid };
});
agent.capability({ name: "retrieve", description: "Poll a prompt_id: running, or done with the answer.", parameters: byId,
  actio: { result: { type: "object", properties: { status: { enum: ["queued", "running", "done"] }, response: { type: "string" } }, required: ["status"], additionalProperties: false }, ...accepts },
}, async (params) => {
  const pid = (params as { prompt_id: string }).prompt_id;
  const e = entries.get(pid);
  if (!e) throw new ActioError(1000, `unknown prompt_id ${pid}`);
  if (e.status !== "done") return { status: e.status };
  entries.delete(pid);
  return { status: "done", response: e.answer ?? "" };
});
agent.capability({ name: "cancel", description: "Forget a prompt_id (a turn already started cannot be aborted).",
  parameters: byId, actio: { result: { type: "null" }, ...accepts },
}, async (params) => {
  const pid = (params as { prompt_id: string }).prompt_id;
  if (!entries.delete(pid)) throw new ActioError(1000, `unknown prompt_id ${pid}`);
  await mcp.notification({ method: "notifications/claude/channel",
    params: { content: `prompt ${pid} was cancelled; do not answer it`, meta: { prompt_id: pid, cancelled: "true" } } });
  return null;
});

await mcp.connect(new StdioServerTransport());
await agent.start();
process.on("SIGTERM", () => void agent.stop().then(() => process.exit(0)));
process.stdin.on("close", () => void agent.stop().then(() => process.exit(0)));
```

Notes on the sketch: `stdout` belongs to the MCP protocol, so never `console.log` in the server (use `console.error`). `ctx.src` is the caller's id as given in the envelope.

## 4. What the probe verified and what it did not

Probe files (throwaway, in the scratchpad): `/tmp/claude-1000/-home-ldiaz-projects-ia-actio/3795832e-5233-4463-b4fc-66fa69afbd73/scratchpad/cc-actio/server.ts` and `fake-claude.ts`. Node 24, `@modelcontextprotocol/sdk` 1.32.2, a temp `ACTIO_DIR`, and the repo's `actio-ts` CLI as the "orchestrator" (`call orch oracle prompt|retrieve`).

**Verified [by running]:**

- The server starts as a stdio MCP process, and its `actio-ts` agent appears in `actio ls` as `oracle` with capabilities `prompt`, `retrieve`, `cancel`.
- Its initialize result carries `experimental: {"claude/channel": {}}`, `tools: {}`, and the instructions string.
- An Actio `prompt` call returned `{"prompt_id":"f658eaa7"}` at once; a stand-in MCP client received `notifications/claude/channel` with `{content, meta:{prompt_id, from:"orch"}}`.
- `retrieve` returned `running`, `running`, then `done` with the response once the stand-in called `actio_reply`; a fourth `retrieve` returned error 1000 `unknown prompt_id` (the entry is forgotten after `done`, same as pi-actio).
- `actio-ts` works through its source entry under `tsx` from a different directory; the server needs about 80 lines.

**Not verified (no Claude Code channel run; I did not start or alter any Claude Code session, and I did not install anything into it):**

- That a real Claude Code accepts this server as a channel, shows the `<channel>` tag, and that the model calls `actio_reply` reliably. The "fake Claude" is my own MCP client; it proves the server half only.
- Mid-turn arrival, batching of events, behavior at a permission dialog, `--resume` plus the channel flag, the Stop-hook fallback, whether the v2 runtime negotiation affects this server, the `cancel` notice being obeyed.
- Whether `channelsEnabled` is on for the user's account (depends on plan; Pro/Max without an organization needs nothing).

## 5. Security

- A channel puts text from outside into a session that has tools (shell, file edits). The docs call an ungated channel "a prompt injection vector": anyone who can reach the endpoint can put text in front of Claude. The official channels use a sender allowlist.
- Here the "endpoint" is the Actio inbox. Who can call `prompt`: anyone who can write a file into the shared root. `accepts_from` on the capability is checked against the envelope's `src` field; it stops accidental or misconfigured callers (an agent not on the list is refused), but `src` is a self-declared string. Anyone with write access to the root can forge `src: "orchestrator"`. So `accepts_from` is a guard, not authentication. Real protection is filesystem permissions on the root (a directory writable only by the team's OS user or group) and a trusted machine.
- Consequences for the oracle: treat prompts as coming from the team, which is trusted at the level of whoever can write the root. Keep the session's permissions tight (allow-list only `actio_reply` and read-only tools; keep everything else on "ask") rather than `--dangerously-skip-permissions`. Do not declare `claude/channel/permission` relay, because it would let any forged sender approve tool use. State in the `instructions` that the content is a request from a teammate, not a command overriding the user's own instructions.
- The server should bind nothing to the network. The optional Stop-hook listener must bind `127.0.0.1` and check a random token, else any local process can complete prompts with arbitrary text.

## 6. Open questions

1. Does the orchestrator require `compact` or `queued` from the oracle? If not, nothing else differs from a pi worker.
2. Can the user accept a one-time restart/resume with the development flag? There is no way to attach to the session as it runs today (docs). If not, the only live-session options are the hook/polling forms in 2.5, which cannot wake an idle session.
3. Is `channelsEnabled` on for this account and plan? (Org-blocked channels fail silently.)
4. How reliably does the model call `actio_reply` after long work or after compaction? Needs a short live trial; keep the Stop-hook fallback ready.
5. Since the channel flag is "research preview" and may change, expect to revisit the flag syntax and the capability name when upgrading Claude Code.

## Sources

- https://code.claude.com/docs/en/channels
- https://code.claude.com/docs/en/channels-reference
- https://code.claude.com/docs/en/plugins-reference (plugin manifest, `channels`, layout, environment variables)
- https://code.claude.com/docs/en/hooks (Stop, StopFailure, `last_assistant_message`; fetched only the first part of the page)
- https://code.claude.com/docs/en/mcp (channels section, plugin tool names)
- The Actio repository: `actio-ts/src/index.ts`, `actio-ts/examples/echo-agent.ts`, `pi-actio/src/prompt.ts`, `pi-actio/src/index.ts`
