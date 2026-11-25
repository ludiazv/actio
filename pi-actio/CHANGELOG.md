# Changelog

Pi reads this file after it updates a package and shows the entries newer than the version it last saw under
"Extension Updates", matching a `## <version>` heading against `version` in `package.json`. Newest first.

The extension speaks **Actio protocol v0.1, core conformance profile**, and holds no protocol logic itself:
everything protocol-shaped comes from [`actio-ts`](https://www.npmjs.com/package/actio-ts), whose changelog
carries the SHA-256 digests that fix a protocol revision.

## 0.2.0 — unreleased

- **Behaviour change, read this first.** With the default `cleanContext: true`, a prompt from a peer **no longer
  sees the earlier conversation**: the run starts from the system prompt and that prompt alone, and the session
  is cut at that point. A peer that wants the context must send `clean_context: false`. Set `"cleanContext":
  false` in `actio.json` to keep the old behaviour for every prompt.
- **`prompt` gains `clean_context`.** `true` starts clean, `false` continues the context since the last cut,
  absent means `cleanContext`. The cut is a session boundary, not a filter: what came before is replaced by the
  one-line summary `The earlier conversation was cleared for a new prompt.`, so the context stays bounded, pi's
  threshold compaction never fires for messages the model never saw, and a later compaction summarizes only the
  task in hand. `asap: true` with `clean_context: true` is refused with `ActioError 1001`.
- **Two more configuration keys**: `cleanContext` (boolean, default `true`) and `compactThinking`
  (optional — `off`, `minimal`, `low`, `medium`, `high`, `xhigh`, `max`), the thinking level of every compaction
  summary of the session, with the session's own level untouched. `compactThinking` changes nothing for a model
  registered with `reasoning: false`.
- **`acceptCommands`, one more configuration key — eleven in all**: the agent ids that may send this agent the
  protocol commands `enable`, `ping`, `restart` and `stop`. The default `[]` means **nobody**, which is the old
  behaviour: the pi agent took no commands. Note that `acceptPrompt`'s `[]` means the opposite, every agent. A
  listed id gets all four commands, which come from `actio-ts`. The pi user is notified of each one — `actio:
  disabled by the team`, `actio: enabled by the team`, `actio: stopped by the team`, `actio: restarted by the
  team` — whatever `reportActivity` says, and a `restart` shows as *stopped* and then *restarted*. After a team
  `stop` the `actio` tool answers `the actio agent is not running` until a new session, or `/reload`.
- **The agent reports its work.** `busy` while pi is in a run — whoever started it, the local user included —
  and while a compaction runs; the `prompt` running and queued counts; and a `msg` naming the oldest running
  prompt (`prompt <id> from <peer>`). Nothing about the content of a run the local user typed is reported.
- **`info` shows a peer's reported work**: `capability_status`, plus `contention` and `msg` when set, in JSON;
  one `Work:` line in Markdown, absent when there is nothing to show.
- **Requires an `actio-ts` with the agent activity API (actio-ts D-26)** — `report` and `reportWork`. With the
  published `actio-ts` 0.1.0 this version still installs and still works, but it reports **nothing**: the
  missing calls are dropped like any other report error, so `status.json` never shows `busy` and never carries
  the prompt counts, and nothing announces that. The silence is why the order matters — this version is
  publishable only once `actio-ts` is released with the activity API and the pin in `package.json` moves.


## 0.1.1 - 2026-11-16

- Fix parsing using parameters as strings.


## 0.1.0 — 2026-11-14

First publishable release: install it with `pi install npm:pi-actio@0.1.0`.

- **What it adds**: the `actio` tool (`list-team`, `info`, `call`), the `/actio` Explorer (Team / Calls /
  Prompts), and — when `exposePrompt` is on — the prompt service: `prompt`, `retrieve`, `cancel`, `compact`.
  One configuration file, `actio.json`, in pi's agent directory; eight optional keys.
- **Artifact**: TypeScript source, no build step — pi loads the entry named in `pi.extensions` through jiti.
  `dependencies` carries exactly one thing, `actio-ts` pinned to **0.1.0**; the pi packages
  (`pi-coding-agent`, `pi-tui`, `pi-ai`) and `typebox` are `peerDependencies: "*"`, because pi provides them
  and a physical copy would bypass its extension module mapping.
- **Protocol status**: v0.1 is a **draft**. Its security layer is *unspecified* — envelopes are unsigned and
  unauthenticated, and write access to the shared actio root **is** peer authority. Do not point two teams'
  folders at each other.
- **Known limits**: history lives in memory per session (nothing survives `/reload`), no protocol commands
  (`cmd`), no attachments, no retries, no per-call timeout, and the prompt service answers with a run's final
  text only.
- **Release gate**: `npm run check:publish` = typecheck + the 35 tests + `scripts/pack-smoke.mjs`, which
  installs the packed tarball the way pi installs an npm package (`--legacy-peer-deps`), checks that the
  `pi.extensions` entry is inside the tarball, that every import in the published source is declared, and that
  no host package was bundled — and, where a `pi` binary exists, runs the extension end to end inside real pi.
- **Release pipeline**: `.github/workflows/publish-pi-actio.yml` — pushing the tag `pi-actio/v<version>` (a
  per-package namespace: a repo-wide `v*` publishes nothing in this monorepo) runs that gate on Node 22 and
  24, then publishes with provenance.
