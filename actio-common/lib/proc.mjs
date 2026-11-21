// Child processes: spawn in their own process group, keep a log, kill them all at the end of a cell.
import { spawn } from "node:child_process";
import fs from "node:fs";
import { sleep } from "./util.mjs";

const registry = new Set(); // every child ever spawned and not yet verified dead

export class Child {
  constructor(label, argv, opts) {
    this.label = label;
    this.argv = argv;
    this.exit = null; // {code, signal} once it exited
    this.out = "";
    this.err = "";
    this.logFile = opts.logFile ?? null;
    this.proc = spawn(argv[0], argv.slice(1), {
      cwd: opts.cwd, env: opts.env, stdio: ["ignore", "pipe", "pipe"],
      detached: true, // its own process group: the whole tree can be signalled and checked
    });
    this.pid = this.proc.pid;
    registry.add(this);
    const sink = (which) => (d) => {
      const s = String(d);
      this[which] += s;
      if (this[which].length > 200000) this[which] = this[which].slice(-100000);
      if (this.logFile) fs.appendFileSync(this.logFile, s);
    };
    this.proc.stdout.on("data", sink("out"));
    this.proc.stderr.on("data", sink("err"));
    this.exited = new Promise((resolve) => {
      this.proc.once("error", (e) => { this.err += `spawn error: ${e.message}\n`; this.exit = { code: null, signal: "SPAWN_ERROR" }; resolve(this.exit); });
      this.proc.once("exit", (code, signal) => { this.exit ??= { code, signal }; resolve(this.exit); });
    });
    // "close" comes when the output pipes are drained: after it, `out` and `err` are complete.
    this.closed = new Promise((resolve) => this.proc.once("close", resolve));
  }
  /** The last `n` characters of everything the child printed. */
  tail(n = 500) { return (this.out + this.err).trim().slice(-n); }
  /** Signal the child process itself (not its group). */
  signal(sig) { try { this.proc.kill(sig); } catch { /* already gone */ } }
  /** True while any process of the child's group lives. */
  groupAlive() {
    try { process.kill(-this.pid, 0); return true; } catch (e) { return e.code === "EPERM"; }
  }
  killGroup(sig) { try { process.kill(-this.pid, sig); } catch { /* gone */ } }
}

export const spawnChild = (label, argv, opts) => new Child(label, argv, opts);

/**
 * End of a cell: SIGTERM to every group, SIGKILL after `graceMs`, then verify no process of any
 * group is left. Returns the labels of the children that could not be killed (empty = clean).
 */
export async function killAll(children, graceMs = 5000) {
  const mine = [...children];
  for (const c of mine) c.killGroup("SIGTERM");
  await waitDead(mine, graceMs);
  for (const c of mine) if (c.groupAlive()) c.killGroup("SIGKILL");
  await waitDead(mine, 3000);
  const left = mine.filter((c) => c.groupAlive());
  for (const c of mine) if (!c.groupAlive()) registry.delete(c);
  return left.map((c) => `${c.label} (pid group ${c.pid})`);
}
async function waitDead(list, ms) {
  const end = Date.now() + ms;
  while (Date.now() < end && list.some((c) => c.groupAlive())) await sleep(50);
}

// Temp folders of the run (the build folder, each cell's folder): removed by the exit guard if the
// driver is interrupted, unless --keep.
const temps = new Set();
export const trackTemp = (dir) => { temps.add(dir); };
export const untrackTemp = (dir) => { temps.delete(dir); };
export const guard = { keep: false };

/** Last resort when the driver itself dies or is interrupted: SIGKILL what is registered, remove the temp folders. */
export function installExitGuards() {
  const cleanup = () => {
    for (const c of registry) c.killGroup("SIGKILL");
    if (!guard.keep) for (const d of temps) { try { fs.rmSync(d, { recursive: true, force: true }); } catch { /* best effort */ } }
  };
  process.on("exit", cleanup);
  for (const sig of ["SIGINT", "SIGTERM"]) process.on(sig, () => { cleanup(); process.exit(130); });
}
