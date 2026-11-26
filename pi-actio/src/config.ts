// One JSON file: its schema, defaults, and the computed agent id (D-1…D-5).
// A missing file means all defaults; an invalid file means "register nothing" (D-2).
import { randomBytes } from "node:crypto";
import { readFileSync } from "node:fs";
import { homedir } from "node:os";
import { basename, join } from "node:path";
import { getAgentDir } from "@earendil-works/pi-coding-agent";
import { Type } from "typebox";
import { Value } from "typebox/value";

export interface Config {
  agentId: string;
  namespaces?: string[];
  actioDir?: string;
  exposePrompt: boolean;
  acceptPrompt: string[];
  /**
   * D-27: the agent ids allowed to send this agent the protocol commands (`enable`, `ping`,
   * `stop`, `restart`). `[]` means **nobody** — the opposite of `acceptPrompt`, whose `[]` means
   * every agent on the team (actio-ts discovery rule 5.1 and `receiver.acceptCommand`). A listed
   * agent gets all four built-in commands; the extension cannot narrow that.
   */
  acceptCommands: string[];
  disabled: boolean;
  json: boolean;
  reportActivity: boolean;
  /** D-22: what an absent `clean_context` means for a `prompt`. */
  cleanContext: boolean;
  /** D-24: the thinking level of every compaction summary; absent leaves compaction exactly pi's. */
  compactThinking?: CompactThinking;
}

/**
 * pi's thinking levels, `off` included (D-24). pi calls this union `ThinkingLevel` in
 * `pi-agent-core/dist/types.d.ts:300`, the type `compact()` takes, but the extension API does not
 * re-export it, so the seven members are written out here and matched by the schema below.
 */
export type CompactThinking = "off" | "minimal" | "low" | "medium" | "high" | "xhigh" | "max";

/** The TypeBox schema of the file; every key optional, no extras (D-1…D-5). */
const Schema = Type.Object(
  {
    agentId: Type.Optional(Type.String({ pattern: "^[a-zA-Z0-9_-]{1,32}$" })),
    namespaces: Type.Optional(Type.Array(Type.String())),
    actioDir: Type.Optional(Type.String()),
    exposePrompt: Type.Optional(Type.Boolean()),
    acceptPrompt: Type.Optional(Type.Array(Type.String({ pattern: "^[a-zA-Z0-9_-]{1,32}$" }))),
    // D-27: the same id pattern as `acceptPrompt`, but `[]` means nobody here.
    acceptCommands: Type.Optional(Type.Array(Type.String({ pattern: "^[a-zA-Z0-9_-]{1,32}$" }))),
    disabled: Type.Optional(Type.Boolean()),
    json: Type.Optional(Type.Boolean()),
    reportActivity: Type.Optional(Type.Boolean()),
    // D-22: the default of the `prompt` parameter `clean_context`.
    cleanContext: Type.Optional(Type.Boolean()),
    // D-24: pi's seven thinking levels; any other value is an invalid file (D-2). Absent means pi's own.
    compactThinking: Type.Optional(
      Type.Union([
        Type.Literal("off"),
        Type.Literal("minimal"),
        Type.Literal("low"),
        Type.Literal("medium"),
        Type.Literal("high"),
        Type.Literal("xhigh"),
        Type.Literal("max"),
      ]),
    ),
  },
  { additionalProperties: false },
);

/** Absolute path of the configuration file (D-1); the agent dir is pi's own `getAgentDir()`. */
export function configPath(): string {
  return join(getAgentDir(), "actio.json");
}

/** Expands a leading `~` or `~/` to the home directory (D-5). */
export function expandHome(dir: string): string {
  if (dir === "~") return homedir();
  if (dir.startsWith("~/")) return join(homedir(), dir.slice(2));
  return dir;
}

/** `<cwd basename>-<4 hex>`, protocol-safe, kept per process and cwd (D-4). */
export function defaultAgentId(cwd: string): string {
  const key = Symbol.for("pi-actio.agentIds");
  const g = globalThis as Record<symbol, Map<string, string> | undefined>;
  const store: Map<string, string> = g[key] ?? new Map();
  g[key] = store;
  const kept = store.get(cwd);
  if (kept !== undefined) return kept;
  const base = basename(cwd).replace(/[^a-zA-Z0-9_-]/g, "_").slice(0, 27) || "pi";
  const id = `${base}-${randomBytes(2).toString("hex")}`;
  store.set(cwd, id);
  return id;
}

/** Reads and validates the file; throws `Error("<path>: <first error>")` (D-2). */
export function loadConfig(file?: string, cwd?: string): Config {
  const path = file ?? configPath();
  const dir = cwd ?? process.cwd();
  let raw: string;
  try {
    raw = readFileSync(path, "utf8");
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code === "ENOENT") {
      // D-1: a missing file means all defaults.
      return {
        agentId: defaultAgentId(dir),
        exposePrompt: false,
        acceptPrompt: [],
        // D-27: the default is nobody.
        acceptCommands: [],
        disabled: false,
        json: false,
        reportActivity: false,
        cleanContext: false,
      };
    }
    throw err;
  }
  let data: unknown;
  try {
    data = JSON.parse(raw);
  } catch (err) {
    throw new Error(`${path}: ${(err as Error).message}`);
  }
  if (!Value.Check(Schema, data)) {
    const first = Value.Errors(Schema, data)[0];
    throw new Error(`${path}: ${first.instancePath} ${first.message}`);
  }
  const d = data as {
    agentId?: string;
    namespaces?: string[];
    actioDir?: string;
    exposePrompt?: boolean;
    acceptPrompt?: string[];
    acceptCommands?: string[];
    disabled?: boolean;
    json?: boolean;
    reportActivity?: boolean;
    cleanContext?: boolean;
    compactThinking?: CompactThinking;
  };
  return {
    agentId: d.agentId ?? defaultAgentId(dir),
    namespaces: d.namespaces,
    actioDir: d.actioDir,
    exposePrompt: d.exposePrompt ?? false,
    acceptPrompt: d.acceptPrompt ?? [],
    acceptCommands: d.acceptCommands ?? [],
    disabled: d.disabled ?? false,
    json: d.json ?? false,
    reportActivity: d.reportActivity ?? false,
    cleanContext: d.cleanContext ?? false,
    compactThinking: d.compactThinking,
  };
}
