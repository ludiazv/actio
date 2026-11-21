#!/usr/bin/env node
// The cross-implementation scenario runner. See internals.md for the adapter contract and the
// scenario format; README.md for how to run it.
import fs from "node:fs";
import fsp from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { IMPLS, build, gitRecord, loadAdapters, toolchainProblem } from "./lib/adapters.mjs";
import { runCell } from "./lib/cell.mjs";
import { guard, installExitGuards, trackTemp, untrackTemp } from "./lib/proc.mjs";
import { printCell, summary, writeRecord } from "./lib/report.mjs";
import { loadScenarios } from "./lib/scenario.mjs";

const onPath = (bin) => (process.env.PATH ?? "").split(path.delimiter).some((d) => d && fs.existsSync(path.join(d, bin)));
const USAGE = "usage: node run.mjs [--impl py,ts,go] [--requestor X] [--receiver Y] [--scenario name[,name]] [--scenarios-dir path] [--keep]";

function parseArgs(argv) {
  const o = { impl: null, requestor: null, receiver: null, scenario: null, "scenarios-dir": null, keep: false };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === "--keep") o.keep = true;
    else if (["--impl", "--requestor", "--receiver", "--scenario", "--scenarios-dir"].includes(a)) {
      if (argv[i + 1] === undefined) throw new Error(`${a} needs a value`);
      o[a.slice(2)] = argv[++i];
    } else throw new Error(`unknown argument "${a}"`);
  }
  const list = (s, what) => (s === null ? null : s.split(",").map((x) => {
    if (!IMPLS.includes(x)) throw new Error(`${what}: unknown implementation "${x}" (py, ts, go)`);
    return x;
  }));
  return { ...o, impl: list(o.impl, "--impl"), requestor: list(o.requestor, "--requestor"), receiver: list(o.receiver, "--receiver"), scenario: o.scenario?.split(",") ?? null, scenariosDir: o["scenarios-dir"] };
}

async function main() {
  installExitGuards();
  const started = new Date();
  const t0 = Date.now();
  let opts;
  try { opts = parseArgs(process.argv.slice(2)); } catch (e) { console.error(`${e.message}\n${USAGE}`); return 2; }
  let adapters, scenarios;
  try {
    adapters = loadAdapters();
    scenarios = loadScenarios(opts.scenariosDir ? path.resolve(opts.scenariosDir) : undefined);
  } catch (e) { console.error(`cannot load adapters or scenarios: ${e.message}`); return 2; }
  if (opts.scenario) {
    for (const n of opts.scenario) if (!scenarios.some((s) => s.name === n)) { console.error(`no scenario "${n}" (have: ${scenarios.map((s) => s.name).join(", ")})`); return 2; }
    scenarios = scenarios.filter((s) => opts.scenario.includes(s.name));
  }

  // The cells: requestors x receivers (pair, files) or one per receiver (receiver).
  const asked = opts.impl !== null || opts.requestor !== null || opts.receiver !== null;
  const requestors = opts.requestor ?? opts.impl ?? IMPLS;
  const receivers = opts.receiver ?? opts.impl ?? IMPLS;
  const plan = [];
  for (const s of scenarios) {
    if (s.kind === "receiver") for (const rx of receivers) plan.push({ scenario: s, requestor: "driver", receiver: rx });
    else for (const rq of requestors) for (const rx of receivers) plan.push({ scenario: s, requestor: rq, receiver: rx });
  }
  const used = IMPLS.filter((i) => plan.some((p) => p.requestor === i || p.receiver === i));

  // Toolchains. Asked for and missing: an error. Not asked for (the default matrix): its cells are SKIP.
  const missing = {};
  for (const impl of used) { const p = await toolchainProblem(impl, adapters[impl]); if (p) missing[impl] = p; }
  if (asked && Object.keys(missing).length) {
    for (const [i, p] of Object.entries(missing)) console.error(`toolchain: ${p}`);
    return 2;
  }
  for (const p of Object.values(missing)) console.log(`WARNING toolchain missing, its cells are SKIP: ${p}`);

  // Build each adapter once into a temp bin folder.
  guard.keep = opts.keep;
  const runDir = await fsp.mkdtemp(path.join(os.tmpdir(), "actio-common-run-"));
  trackTemp(runDir);
  const bins = {};
  const buildFailed = {};
  const records = {};
  for (const impl of used) {
    records[impl] = { dir: adapters[impl].dir, ...(await gitRecord(adapters[impl].dir)) };
    if (missing[impl]) continue;
    bins[impl] = path.join(runDir, "bin", impl);
    const err = await build(adapters[impl], bins[impl]);
    if (err) buildFailed[impl] = err;
  }

  const cells = [];
  for (const p of plan) {
    const base = { scenario: p.scenario.name, requestor: p.requestor, receiver: p.receiver };
    const unavailable = [...new Set([p.requestor, p.receiver])].filter((i) => i !== "driver" && (missing[i] || buildFailed[i]));
    let cell;
    const absent = (p.scenario.requires ?? []).filter((b) => !onPath(b));
    if (absent.length) {
      cell = { ...base, status: "SKIP", seconds: 0, message: `executable not on PATH: ${absent.join(", ")}` };
    } else if (unavailable.length) {
      const why = unavailable.map((i) => missing[i] ?? buildFailed[i]).join("; ");
      cell = { ...base, status: buildFailed[unavailable[0]] ? "FAIL" : "SKIP", seconds: 0, failedStep: "build", message: why };
    } else {
      cell = { ...base, ...(await runCell(p.scenario, { requestor: p.requestor, receiver: p.receiver, adapters, bins, keep: opts.keep })) };
    }
    cells.push(cell);
    printCell(cell);
  }

  if (!opts.keep) { await fsp.rm(runDir, { recursive: true, force: true }); untrackTemp(runDir); }
  else console.log(`kept: ${runDir}`);
  const sum = summary(cells);
  console.log(`\n${sum.pass} PASS, ${sum.fail} FAIL, ${sum.skip} SKIP of ${sum.total} cells in ${((Date.now() - t0) / 1000).toFixed(0)}s`);
  const file = writeRecord({ startedAt: started, args: process.argv.slice(2), records, cells, secondsTotal: (Date.now() - t0) / 1000 });
  console.log(`run record: ${file}`);
  return sum.fail > 0 ? 1 : 0;
}
process.exitCode = await main();
