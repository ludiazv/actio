// Rendering of tool results: Markdown for humans, JSON for `json: true` (D-20).
import type { AgentView, Capability, RequestOutcome } from "actio-ts";
import type { TeamChange } from "./team.js";

/**
 * What the pi user is told when the team commands this agent (D-27). One line per change, always
 * shown, whatever `reportActivity` says: a change the user did not ask for is the one worth seeing.
 */
export function teamChangeNotice(change: TeamChange): { message: string; type: "info" | "warning" } {
  switch (change) {
    case "disabled":
      return { message: "actio: disabled by the team", type: "warning" };
    case "enabled":
      return { message: "actio: enabled by the team", type: "info" };
    case "stopped":
      return { message: "actio: stopped by the team", type: "warning" };
    case "restarted":
      return { message: "actio: restarted by the team", type: "info" };
  }
}


/** The capability names of a view, sorted. */
function capabilityNames(view: AgentView): string[] {
  return [...view.capabilities.keys()].sort();
}

/** The quoted, comma-joined capability names (no capabilities: empty string). */
function quoted(names: string[]): string {
  return names.map((n) => `"${n}"`).join(", ");
}

/** The spec namespaces as words; `null` is the void namespace; absent: "(none)". */
function namespacesText(namespaces: (string | null)[] | null | undefined): string {
  if (namespaces === undefined || namespaces === null) return "(none)";
  return namespaces.map((n) => (n === null ? "void" : n)).join(", ");
}

/** `list-team` output (D-8: the view never contains this agent). */
export function formatTeam(input: AgentView[], json: boolean): string {
  // The same comparator as `Team.view()` (D-8), so `list-team` and the Explorer cannot disagree about
  // the order, and a caller that passes an unsorted list still gets a sorted one.
  const views = [...input].sort((a, b) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0));
  if (json) {
    return JSON.stringify(
      views.map((v) => ({ id: v.id, description: v.spec.description, capabilities: capabilityNames(v) })),
      null,
      2,
    );
  }
  if (views.length === 0) return "No visible agents.";
  return views
    .map((v) => `- **${v.id}** — ${v.spec.description} — capabilities: ${quoted(capabilityNames(v))}`)
    .join("\n");
}

/** One `## <capability>` section: description, `max_parallel` when set, Parameters and Result. */
function capabilitySection(cap: Capability): string {
  const parts: string[] = [`## ${cap.name}`, cap.description];
  if (cap.actio.max_parallel !== undefined) parts.push(`max_parallel: ${cap.actio.max_parallel}`);
  parts.push(`Parameters\n\`\`\`json\n${JSON.stringify(cap.parameters, null, 2)}\n\`\`\``);
  parts.push(`Result\n\`\`\`json\n${JSON.stringify(cap.actio.result, null, 2)}\n\`\`\``);
  return parts.join("\n");
}

/** `info <id> [<capability>]` output; throws on an unknown capability. */
export function formatInfo(view: AgentView, capability: string | undefined, json: boolean): string {
  const names = capabilityNames(view);
  if (capability !== undefined && !view.capabilities.has(capability)) {
    throw new Error(`unknown capability "${capability}" for agent "${view.id}"; available: ${quoted(names)}`);
  }
  const caps = (capability === undefined ? names : [capability]).map((n) => view.capabilities.get(n)!);
  if (json) {
    // D-25: the peer's reported work, under the protocol's own keys.
    const reported: Record<string, unknown> = { capability_status: view.status.capability_status };
    if (view.status.contention !== undefined) reported.contention = view.status.contention;
    if (view.status.msg !== undefined) reported.msg = view.status.msg;
    return JSON.stringify(
      {
        id: view.id,
        description: view.spec.description,
        status: view.status.status,
        health: view.health,
        ...reported,
        namespaces: view.spec.namespaces,
        capabilities: caps,
      },
      null,
      2,
    );
  }
  const head = `# ${view.id}\n${view.spec.description}\nStatus: ${view.status.status} · Health: ${view.health} · Namespaces: ${namespacesText(view.spec.namespaces)}`;
  // D-25: a `Work:` line only when the peer has something to show.
  const work = workItems(view);
  const withWork = work.length === 0 ? head : `${head}\nWork: ${work.join(" · ")}`;
  return `${withWork}\n\n${caps.map(capabilitySection).join("\n\n")}`;
}

/**
 * The peer's reported work for the `Work:` line (D-25): each capability with `running` or
 * `queue` non-zero, then `msg` and `contention` when present. Empty means nothing to show.
 */
function workItems(view: AgentView): string[] {
  const items = view.status.capability_status
    .filter((c) => c.running !== 0 || c.queue !== 0)
    .map((c) => `${c.name} ${c.running} running, ${c.queue} queued`);
  if (view.status.msg !== undefined && view.status.msg !== "") items.push(`msg: ${view.status.msg}`);
  if (view.status.contention === true) items.push("contention");
  return items;
}

/** The `result` of a peer error answer (code, msg, details). */
function errorResult(response: { result: { [k: string]: unknown } }): { code?: number; msg?: string; details?: string } {
  return response.result as { code?: number; msg?: string; details?: string };
}

/** `call <id>/<capability>` output; a peer error answer is a normal result (D-11). */
export function formatCall(target: string, outcome: RequestOutcome, json: boolean): string {
  if (json) {
    return JSON.stringify({ target, finalStatus: outcome.finalStatus, response: outcome.response }, null, 2);
  }
  if (outcome.finalStatus === "cancelled") return `**${target}** → cancelled`;
  if (outcome.finalStatus === "abandoned") return `**${target}** → abandoned (no response)`;
  // confirmed
  const response = outcome.response;
  if (response === undefined) return `**${target}** → confirmed (encrypted response, not readable)`;
  if (response.error) {
    const err = errorResult(response);
    const head = `**${target}** → ${err.code !== undefined ? `error ${err.code}: ` : "error: "}${err.msg}`;
    return err.details !== undefined ? `${head}\n\ndetails:\n${err.details}` : head;
  }
  return `**${target}** → confirmed\n\n\`\`\`json\n${JSON.stringify(response.result, null, 2)}\n\`\`\``;
}