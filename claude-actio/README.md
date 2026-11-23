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

1. `npm install` here (Node ≥ 22).
2. Put the server in the `.mcp.json` of the project where you run Claude Code (see [.mcp.json](.mcp.json); use
   absolute paths for `command`/`args` there).
3. Allow the tools so an unattended session does not stall: `mcp__actio__actio_reply`, `mcp__actio__actio_list_team`,
   `mcp__actio__actio_info`. Leave `actio_call` on "ask": it is the one that acts on other agents.
4. Start or resume the session with the channel flag (research preview; cannot attach to a running session):
   `claude --resume <session-id> --dangerously-load-development-channels server:actio`
   Team/Enterprise accounts need `channelsEnabled` on. If events do not arrive, set
   `MCP_PROTOCOL_NEGOTIATION=legacy` in the server's env.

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
  "callTimeout": 120
}
```

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `agentId` | `^[a-zA-Z0-9_-]{1,32}$` | `oracle` | the id this agent joins the team with |
| `namespaces` | `string[]` | unset (actio-ts's default) | its namespaces; `"*"` means all |
| `actioDir` | `string` | unset → `$ACTIO_DIR` or `~/.actio` | the actio root; a leading `~` is expanded |
| `acceptPrompt` | `string[]` of agent ids | `[]` | who may call `prompt`/`retrieve`/`cancel`; `[]` means every agent on the team |
| `callTimeout` | number > 0 | `120` | seconds an `actio_call` waits for the answer |

## Security

`accepts_from` checks a self-declared `src`; it is a guard, not authentication. Protect the Actio root with
filesystem permissions, and keep the session's other tools on "ask".

## Test

`bun test` (or `npm test`): spawns the server, a stand-in MCP client plays Claude Code, the `actio` CLI plays
the orchestrator. It does not prove that a real Claude Code accepts the channel — that needs a live trial.

## Try it against a pi agent

[examples/try-pi.sh](examples/try-pi.sh) starts pi as `worker-1` with
[examples/actio-pi.json](examples/actio-pi.json) (prompt service on, accepts `orchestrator` and `oracle`);
[examples/actio.json](examples/actio.json) lets the oracle accept `orchestrator` and `worker-1`. With
`./examples/try.sh` running in another terminal: in pi, ask it to "list the team with the actio tool, then call
oracle/prompt with a question" (pi → Claude Code); in Claude Code, ask it to call `worker-1/prompt` with
`actio_call`, then poll `worker-1/retrieve` (Claude Code → pi).
