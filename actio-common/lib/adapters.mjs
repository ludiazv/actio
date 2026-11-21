// Adapters: how to build and start each implementation's echo agent and CLI (adapters/<impl>.json),
// the toolchain checks, and the git record of each implementation.
import { execFile } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { promisify } from "node:util";
import { Child } from "./proc.mjs";
import { withTimeout } from "./util.mjs";

const run = promisify(execFile);
export const COMMON = path.resolve(import.meta.dirname, "..");
export const IMPLS = ["py", "ts", "go"];

export function loadAdapters() {
  const out = {};
  for (const impl of IMPLS) {
    const a = JSON.parse(fs.readFileSync(path.join(COMMON, "adapters", `${impl}.json`), "utf8"));
    if (a.impl !== impl) throw new Error(`adapters/${impl}.json says impl "${a.impl}"`);
    a.dir = path.resolve(COMMON, a.dir);
    out[impl] = a;
  }
  return out;
}

/** Why `impl` cannot run on this machine, or null when its toolchain is there. */
export async function toolchainProblem(impl, adapter) {
  const has = async (cmd, args) => run(cmd, args, { timeout: 15000 }).then(() => true, () => false);
  if (impl === "ts") {
    if (process.versions.bun !== undefined) return "ts needs real Node >= 22, but the driver runs under Bun; start it with a real node";
    const major = Number(process.versions.node.split(".")[0]);
    if (!(major >= 22)) return `ts needs Node >= 22, found ${process.versions.node}`;
    if (!fs.existsSync(path.join(adapter.dir, "node_modules", "tsx"))) return `ts needs ${adapter.dir}/node_modules/tsx: run "npm ci" in actio-ts`;
  } else if (impl === "py") {
    if (!(await has("uv", ["--version"]))) return "py needs uv on PATH";
  } else if (impl === "go") {
    if (!(await has("go", ["version"]))) return "go needs go on PATH";
  }
  return null;
}

/** Placeholders of an adapter string: {dir} {bin} {node} {root}. */
export function fill(value, ctx) {
  const table = { dir: ctx.dir, bin: ctx.bin, node: process.execPath, root: ctx.root };
  return String(value).replace(/\{(dir|bin|node|root)\}/g, (_, k) => {
    if (table[k] === undefined) throw new Error(`adapter placeholder {${k}} is not available here`);
    return table[k];
  });
}

/** The environment children start from: ours without any ACTIO_* variable, plus the adapter's. */
export function baseEnv(adapter, role, ctx) {
  const env = {};
  for (const [k, v] of Object.entries(process.env)) if (!k.startsWith("ACTIO_")) env[k] = v;
  for (const [k, v] of Object.entries({ ...adapter.env, ...adapter[role]?.env })) env[k] = fill(v, ctx);
  return env;
}

/** {argv, cwd} of role "echo" or "cli" for one adapter, placeholders filled. */
export function command(adapter, role, ctx) {
  const spec = adapter[role];
  return { argv: spec.argv.map((a) => fill(a, ctx)), cwd: fill(spec.cwd, ctx) };
}

/** Builds one adapter into `bin`; returns an error text, or null. Each build command is bounded. */
export async function build(adapter, bin) {
  fs.mkdirSync(bin, { recursive: true });
  const ctx = { dir: adapter.dir, bin, root: undefined };
  for (const argv of adapter.build ?? []) {
    const cmd = argv.map((a) => fill(a, ctx));
    const child = new Child(`build ${adapter.impl}`, cmd, { cwd: adapter.dir, env: baseEnv(adapter, "build", ctx) });
    const bound = setTimeout(() => child.killGroup("SIGKILL"), 300000);
    const exit = await child.exited;
    await withTimeout(child.closed, 2000);
    clearTimeout(bound);
    child.killGroup("SIGKILL");
    if (exit.code !== 0) return `build failed (${cmd.join(" ")}): exit ${exit.code ?? exit.signal}\n${child.tail(1500)}`;
  }
  return null;
}

/** The record of one implementation: last commit that touched its folder, and whether it is dirty. */
export async function gitRecord(dir) {
  const git = (...args) => run("git", ["-C", dir, ...args], { timeout: 15000 }).then((r) => r.stdout.trim());
  try {
    const repo = await git("rev-parse", "--show-toplevel");
    const commit = await git("log", "-1", "--format=%H", "--", ".");
    const dirty = (await run("git", ["-C", repo, "status", "--porcelain", "--", dir], { timeout: 30000 })).stdout.trim() !== "";
    return { commit: commit || null, dirty };
  } catch (e) {
    return { commit: null, dirty: null, error: e.message.split("\n")[0] };
  }
}
