# Changelog

Newest first. This package speaks **Actio protocol v0.1, core conformance profile**, and holds no protocol
logic itself: everything protocol-shaped comes from [`actio-ts`](https://www.npmjs.com/package/actio-ts).

## 0.1.0 — 2026-12-02

First publishable release: install it with `npm install claude-actio`, or point Claude Code at it with
`npx -y claude-actio` (see the README).

- **One stdio process is both a Claude Code channel and an Actio agent.** A team member calls `prompt`; the
  server pushes the text into the established session as a channel event tagged with a `prompt_id`, and the
  session answers through the `actio_reply` tool, which `retrieve` then returns. `cancel` drops a prompt that
  has not been answered.
- **The prompt service** is `prompt {msg_prompt, asap?}`, `retrieve {prompt_id}` and `cancel {prompt_id}`, with
  the same schemas as `pi-actio`, so an orchestrator needs no change. `asap` is ignored, `queued` is never
  reported, and there is no `compact` (a channel cannot run `/compact`).
- **Outbound**, the session gets `actio_list_team`, `actio_info <id> [capability]` and
  `actio_call <id>/<capability> {params}` (validated locally, waits `callTimeout` seconds, default 120).
  Calling another agent's prompt service returns a `prompt_id`; poll it with `actio_call <id>/retrieve`.
  The session never sees itself in the team.
- **Configuration**: one JSON file, `$CLAUDE_ACTIO_CONFIG`, else `actio.json` in `$CLAUDE_CONFIG_DIR` or
  `~/.claude`. Every key optional: `agentId`, `namespaces`, `actioDir`, `acceptPrompt`, `acceptCommands`,
  `callTimeout`, `reportStatus`, `reportText`. An unknown key or a wrong value stops the server with one error
  on stderr naming the file and the problem.
- **Commands** (`enable`, `ping`, `restart`, `stop`) from the agents listed in `acceptCommands`; the default
  `[]` means nobody. `acceptPrompt`'s `[]` means the opposite — every agent on the team.
- **What the team sees** (actio-ts D-26): the outstanding prompts are reported, so the oracle is `busy` while
  one is unanswered and `idle` when none is; `msg` names the sender and `tasks` lists the prompts. With
  `reportText: false` (the default) no prompt text reaches `status.json`.
- **Requires `actio-ts` 0.1.1** — the release with the agent activity API (`report`, `reportWork`).
  `dependencies` pins the range `^0.1.1`.
- **Runnable artifact**: `dist/` compiled from `src/` by `npm run build`, `bin` entry `claude-actio`, and an
  explicit `files` allowlist, so the tarball carries the server, its source, the README, this changelog and
  the license — and not the tests, the design notes, the examples or any local file.
- **Known limits**: a channel cannot attach to a session that is already running (it has to be started or
  resumed once with `--dangerously-load-development-channels server:actio`, a research-preview flag), and the
  answer depends on the model calling `actio_reply` with its final text.
