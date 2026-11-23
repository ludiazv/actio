// The outbound side: the session lists the team, reads a capability's schema and calls it.
// Plain functions over the ActioAgent; results are JSON text for the model.
import { checkParams, type ActioAgent, type AgentView } from "actio-ts";

/** The view without this agent, sorted by id. */
function others(views: Map<string, AgentView>, self: string): AgentView[] {
  return [...views.values()].filter((v) => v.id !== self).sort((a, b) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0));
}

/** `actio_list_team`: a fresh scan, then id, description and capability names of each peer. */
export async function listTeam(agent: ActioAgent, self: string): Promise<string> {
  const views = others(await agent.refresh(), self);
  return JSON.stringify(
    views.map((v) => ({ id: v.id, description: v.spec.description, capabilities: [...v.capabilities.keys()].sort() })),
    null,
    2,
  );
}

/** `actio_info`: status, health and the capabilities (with parameter and result schemas) of one peer. */
export function info(agent: ActioAgent, self: string, id: string, capability?: string): string {
  const view = others(agent.agmen(), self).find((v) => v.id === id);
  if (view === undefined) throw new Error(`no visible agent "${id}" (use actio_list_team)`);
  if (capability !== undefined && !view.capabilities.has(capability)) {
    throw new Error(`unknown capability "${capability}" for "${id}"; available: ${[...view.capabilities.keys()].join(", ")}`);
  }
  const caps = [...view.capabilities.values()].filter((c) => capability === undefined || c.name === capability);
  return JSON.stringify(
    {
      id: view.id,
      description: view.spec.description,
      status: view.status.status,
      health: view.health,
      capabilities: caps.map((c) => ({ name: c.name, description: c.description, parameters: c.parameters, result: c.actio.result })),
    },
    null,
    2,
  );
}

/** `actio_call`: validates `target` (`<id>/<capability>`) and params, then waits for the answer. */
export async function call(
  agent: ActioAgent,
  self: string,
  target: string,
  params: unknown,
  timeoutSeconds: number,
  signal?: AbortSignal,
): Promise<string> {
  const m = /^([^/]+)\/(.+)$/.exec(target);
  if (m === null) throw new Error(`invalid target "${target}": expected <id>/<capability> (use actio_list_team)`);
  const [, id, name] = m as unknown as [string, string, string];
  const view = others(agent.agmen(), self).find((v) => v.id === id);
  if (view === undefined) throw new Error(`agent "${id}" is not in the team view (use actio_list_team)`);
  const cap = view.capabilities.get(name);
  if (cap === undefined) throw new Error(`capability "${name}" not found on "${id}" (use actio_info)`);
  const invalid = checkParams(cap, params ?? null);
  if (invalid !== undefined) throw new Error(`invalid params for ${target}: ${invalid} (use actio_info)`);
  const outcome = await agent.request(id, name, params ?? null, { timeout: timeoutSeconds, signal });
  return JSON.stringify({ target, finalStatus: outcome.finalStatus, error: outcome.response?.error === true, result: outcome.response?.result }, null, 2);
}
