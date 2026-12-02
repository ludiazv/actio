# claude-actio

Makes an established Claude Code session an Actio agent (the "oracle"). One stdio process is both a
Claude Code **channel** and an `actio-ts` agent. Design and evidence: [claude-code-actio.md](claude-code-actio.md).

Offers `prompt {msg_prompt, asap?}`, `retrieve {prompt_id}`, `cancel {prompt_id}` with pi-actio's schemas.
Outbound, the session gets three tools: `actio_list_team`, `actio_info <id> [capability]` (schemas) and
`actio_call <id>/<capability> {params}` (validated locally, waits `callTimeout` s, default 120). The
session never sees itself in the team. Calling another agent's prompt service returns a `prompt_id`; poll it
with `actio_call <id>/retrieve`.

`asap` is ignored, `queued` is never reported, and there is no `compact` (a channel cannot run `/compact`).

```
orchestrator --prompt--> server --notifications/claude/channel--> session  (<channel source="actio" prompt_id=… from=…>)
session --actio_reply(prompt_id, text)--> server <--retrieve-- orchestrator
```

## Use

1. **Install the package** (Node ≥ 22): `npm install -g claude-actio`, or nothing at all — `npx -y claude-actio`
   fetches it on demand.
2. **Put the server in the `.mcp.json`** of the project where you run Claude Code, with absolute paths:

   ```json
   {
     "mcpServers": {
       "actio": { "command": "npx", "args": ["-y", "claude-actio"] }
     }
   }
   ```

   From a checkout of this repository, use `./node_modules/.bin/tsx` and `src/server.ts` instead (that is
   what the committed [.mcp.json](.mcp.json) does); the published package runs the compiled `dist/server.js`
   through its `bin` entry.
3. Allow the tools so an unattended session does not stall: `mcp__actio__actio_reply`, `mcp__actio__actio_list_team`,
   `mcp__actio__actio_info`. Leave `actio_call` on "ask": it is the one that acts on other agents.
4. Start or resume the session with the channel flag (research preview; cannot attach to a running session):
   `claude --resume <session-id> --dangerously-load-development-channels server:actio`
   Team/Enterprise accounts need `channelsEnabled` on. If events do not arrive, set
   `MCP_PROTOCOL_NEGOTIATION=legacy` in the server's env.

**The library.** What the team sees (below) needs an actio-ts with the agent activity API (actio-ts
D-26): `report` and `reportWork` on `ActioAgent`, which `actio-ts` 0.1.1 carries — `dependencies` pins
`^0.1.1` and the lockfile resolves it from the registry. Against 0.1.0 the plugin still works and reports
nothing. To develop against the monorepo copy instead of the registry, build the sibling and link it:
`npm run build` in `../actio-ts`, then

```
rm -rf node_modules/actio-ts && ln -s ../../actio-ts node_modules/actio-ts
```

The link is for unreleased code only. **Never `npm install` with the link in place** — it replaces the
link with the registry tarball.

## Configuration (`actio.json`)

One JSON file, like pi-actio's: `~/.claude/actio.json` (`$CLAUDE_CONFIG_DIR/actio.json`), or the path in
`$CLAUDE_ACTIO_CONFIG`. **Every key is optional**; a missing file, or `{}`, means the defaults. An unknown key
or a wrong value stops the server with one error on stderr naming the file and the problem (Claude Code
shows the server as failed in `/mcp`). Fix it and restart the session.

```json
{
  "agentId": "oracle",
  "namespaces": ["planning"],
  "actioDir": "~/.actio",
  "acceptPrompt": ["orchestrator"],
  "acceptCommands": ["orchestrator"],
  "callTimeout": 120,
  "reportStatus": true,
  "reportText": false
}
```

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `agentId` | `^[a-zA-Z0-9_-]{1,32}$` | `oracle` | the id this agent joins the team with |
| `namespaces` | `string[]` | unset (actio-ts's default) | its namespaces; `"*"` means all |
| `actioDir` | `string` | unset → `$ACTIO_DIR` or `~/.actio` | the actio root; a leading `~` is expanded |
| `acceptPrompt` | `string[]` of agent ids | `[]` | who may call `prompt`/`retrieve`/`cancel`; `[]` means every agent on the team — the opposite of `acceptCommands` |
| `acceptCommands` | `string[]` of agent ids | `[]` | who may send the built-in commands; `[]` means **nobody**, and a listed agent gets all four of them (see *Commands*) |
| `callTimeout` | number > 0 | `120` | seconds an `actio_call` waits for the answer |
| `reportStatus` | boolean | `true` | whether the prompt service reports its outstanding prompts to the team (actio-ts D-26); `false` reports nothing |
| `reportText` | boolean | `false` | whether that report may carry the prompt text. With `true`, the first 80 code points of the oldest outstanding prompt reach `msg` and the first 60 of each reach its task title — both in `status.json`, which every peer on the team reads |

**Commands.** A listed agent gets all four built-in commands: actio-ts cannot narrow a sender to one of
them, and neither can this plugin.

- `enable {enabled}` sets the `disabled` flag in the oracle's `spec.json`. A disabled oracle cannot be
  called (it still answers commands, so it can be enabled again), and the stderr line of *What the team
  sees* is written.
- `ping` refreshes the timestamps of its `spec.json` and `status.json` and re-announces it.
- `restart` restarts the agent inside this process: the capabilities and the reports survive, and a
  fresh start clears `disabled`.
- `stop` takes the oracle off the team. The Claude session and this MCP server keep running until the
  session is restarted — the team simply stops seeing the agent.

## What the team sees (actio-ts D-26)

`prompt` answers with a `prompt_id` at once and the work comes afterwards, so the plugin reports what
it still owes: the prompts accepted and not yet answered or cancelled. It reports at each of those
changes — an accept, an answer, a cancel, a delivery that failed.

- While a prompt is outstanding, `prompt` reports `running: 1` and `queue` the rest, which makes the
  oracle `busy`; `msg` names the sender of the oldest outstanding prompt, and `tasks` has one item per
  outstanding prompt — `capability: "prompt"`, its `prompt_id`, a title, `running` for the oldest and
  `pending` for the rest — oldest first, 100 at most.
- While none is outstanding, `prompt` reports `0/0` and `msg` and `tasks` are gone from `status.json`;
  the oracle is then `idle` unless an exchange of its own is in flight.
- A change of the counts alone is published within `reportDebounce` (1 s by default,
  `ACTIO_REPORT_DEBOUNCE` in seconds). The `idle`↔`busy` flip is published at once and writes a
  `status` line to the diarium; a counts-only change writes none.
- **The counts are a heuristic.** The session takes one turn at a time, so `running` is at most 1 and
  everything else is `queue`. The plugin cannot tell which prompt the session is on, and a prompt that
  arrives mid-turn may be absorbed into the turn already running.
- **Privacy.** `status.json` is read by every peer. With `reportText: false` (the default) `msg` is
  `answering <sender>` and every task title is the `prompt_id`: no prompt text is published. With
  `reportText: true` the text joins them — the first 80 code points of the oldest outstanding prompt
  in `msg`, the first 60 of each in its task title — cut at code points, never half a surrogate pair.
- A report never loses a prompt. With `reportStatus: false`, or with an actio-ts that has no `report`
  or no `reportWork`, nothing is reported and nothing is logged. A report the library refuses is
  logged to stderr as `claude-actio: report failed: <message>` — never with the prompt text — and the
  prompt, the answer and the cancel go on as before.
- When the team disables or enables the agent, the server writes one line to stderr:
  `claude-actio: disabled by the team`, or `claude-actio: enabled by the team`. Only an agent listed in
  `acceptCommands` can send `enable`, and with the default `[]` this line can never appear.

## Security

`accepts_from` (the `acceptPrompt` key) and `accepts_commands_from` (the `acceptCommands` key) check a
self-declared `src`: they are guards, not authentication. Protect the Actio root with filesystem
permissions, keep the session's other tools on "ask", and list in `acceptCommands` only agents you
trust to stop or disable the oracle — one entry there buys `enable`, `ping`, `restart` and `stop`
together.

## Test

`npm run check` (type check plus the suite, under real Node — the `node` on `PATH` in this environment
is often a Bun shim) or `bun test`: 27 tests, both runners. They spawn the server, a stand-in MCP
client plays Claude Code, the `actio` CLI plays the orchestrator, and a peer agent reads the oracle's
`status.json` the way the team does. `test/report.test.ts` puts the prompt service on a fake agent
that records every report call — including an agent with no `report` at all, and one that refuses
them. None of it proves that a real Claude Code accepts the channel — that needs a live trial.

## Try it against a pi agent

[examples/try-pi.sh](examples/try-pi.sh) starts pi as `worker-1` with
[examples/actio-pi.json](examples/actio-pi.json) (prompt service on, accepts `orchestrator` and `oracle`);
[examples/actio.json](examples/actio.json) lets the oracle accept `orchestrator` and `worker-1`. With
`./examples/try.sh` running in another terminal: in pi, ask it to "list the team with the actio tool, then call
oracle/prompt with a question" (pi → Claude Code); in Claude Code, ask it to call `worker-1/prompt` with
`actio_call`, then poll `worker-1/retrieve` (Claude Code → pi).
