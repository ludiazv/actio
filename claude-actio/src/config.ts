// One JSON file, like pi-actio's actio.json: every key optional, no extra keys. A missing file
// means all defaults; an invalid file is an error naming the file and the first problem.
import { readFileSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";

export interface Config {
  agentId: string;
  namespaces?: string[];
  actioDir?: string;
  acceptPrompt: string[];
  /** Who may send the built-in commands (`enable`, `ping`, `restart`, `stop`). Unlike
   * `acceptPrompt`, an empty list means **nobody**. */
  acceptCommands: string[];
  /** Seconds an `actio_call` waits for the answer. */
  callTimeout: number;
  /** Whether the prompt service reports its outstanding prompts to the team (actio-ts D-26). */
  reportStatus: boolean;
  /** Whether the report may carry the prompt text: `msg` and the task titles (actio-ts D-26). */
  reportText: boolean;
}

const ID = /^[a-zA-Z0-9_-]{1,32}$/;
const KEYS = ["agentId", "namespaces", "actioDir", "acceptPrompt", "acceptCommands", "callTimeout", "reportStatus", "reportText"];

/** `$CLAUDE_ACTIO_CONFIG`, else `actio.json` in Claude Code's config dir (`$CLAUDE_CONFIG_DIR` or `~/.claude`). */
export function configPath(env: NodeJS.ProcessEnv = process.env): string {
  return env.CLAUDE_ACTIO_CONFIG ?? join(env.CLAUDE_CONFIG_DIR ?? join(homedir(), ".claude"), "actio.json");
}

/** Expands a leading `~` or `~/` to the home directory. */
export function expandHome(dir: string): string {
  if (dir === "~") return homedir();
  if (dir.startsWith("~/")) return join(homedir(), dir.slice(2));
  return dir;
}

/** Reads and validates the file; throws `Error("<path>: <first error>")`. */
export function loadConfig(file: string = configPath()): Config {
  let raw: string;
  try {
    raw = readFileSync(file, "utf8");
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code === "ENOENT") {
      return { agentId: "oracle", acceptPrompt: [], acceptCommands: [], callTimeout: 120, reportStatus: true, reportText: false };
    }
    throw err;
  }
  let data: unknown;
  try {
    data = JSON.parse(raw);
  } catch (err) {
    throw new Error(`${file}: ${(err as Error).message}`);
  }
  const fail = (msg: string): never => {
    throw new Error(`${file}: ${msg}`);
  };
  if (typeof data !== "object" || data === null || Array.isArray(data)) return fail("must be a JSON object");
  const d = data as Record<string, unknown>;
  for (const key of Object.keys(d)) if (!KEYS.includes(key)) fail(`unknown key "${key}"`);
  const strings = (key: string, pattern?: RegExp): string[] | undefined => {
    const v = d[key];
    if (v === undefined) return undefined;
    if (!Array.isArray(v) || v.some((x) => typeof x !== "string" || (pattern !== undefined && !pattern.test(x)))) {
      return fail(`"${key}" must be an array of ${pattern === undefined ? "strings" : "agent ids ([a-zA-Z0-9_-], 1 to 32 characters)"}`);
    }
    return v as string[];
  };
  if (d.agentId !== undefined && (typeof d.agentId !== "string" || !ID.test(d.agentId))) fail('"agentId" must match [a-zA-Z0-9_-], 1 to 32 characters');
  if (d.actioDir !== undefined && typeof d.actioDir !== "string") fail('"actioDir" must be a string');
  if (d.callTimeout !== undefined && (typeof d.callTimeout !== "number" || !(d.callTimeout > 0))) fail('"callTimeout" must be a number of seconds above 0');
  for (const key of ["reportStatus", "reportText"] as const) {
    if (d[key] !== undefined && typeof d[key] !== "boolean") fail(`"${key}" must be a boolean`);
  }
  return {
    agentId: (d.agentId as string | undefined) ?? "oracle",
    namespaces: strings("namespaces"),
    actioDir: d.actioDir as string | undefined,
    acceptPrompt: strings("acceptPrompt", ID) ?? [],
    acceptCommands: strings("acceptCommands", ID) ?? [],
    callTimeout: (d.callTimeout as number | undefined) ?? 120,
    reportStatus: (d.reportStatus as boolean | undefined) ?? true,
    reportText: (d.reportText as boolean | undefined) ?? false,
  };
}
