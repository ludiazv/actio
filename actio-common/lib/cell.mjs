// One cell: one scenario run for one (requestor, receiver) pair, in its own temp root.
import fs from "node:fs";
import fsp from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { killAll, trackTemp, untrackTemp } from "./proc.mjs";
import { STEPS, startAgent } from "./steps.mjs";
import { StepError, expand } from "./util.mjs";

// Text that no healthy process prints, checked in the output of every child after the cell (the
// teardown included): interpreter and runtime noise that the old py suite also rejected.
const NOISE = ["Exception ignored", "was never awaited", "Task exception was never retrieved", "RuntimeWarning", "ResourceWarning", "Traceback (most recent call last)", "panic:", "UnhandledPromiseRejection"];
const STEP_GUARD_SECONDS = 5; // a step that ignores its own bound is cut this long after it

/**
 * Runs the scenario; returns {status: "PASS"|"FAIL", seconds, failedStep, message, root}.
 * `requestor` is "driver" for receiver scenarios.
 */
export async function runCell(scenario, { requestor, receiver, adapters, bins, keep }) {
  const t0 = Date.now();
  const dir = await fsp.mkdtemp(path.join(os.tmpdir(), "actio-common-"));
  trackTemp(dir);
  const cx = {
    requestor, receiver, adapters, bins,
    root: path.join(dir, "root"), scratch: path.join(dir, "scratch"), logs: path.join(dir, "logs"),
    scenarioEnv: scenario.env ?? {}, agents: {}, children: [], vars: {}, marks: {}, sent: {}, cliRuns: 0,
  };
  for (const d of [cx.root, cx.scratch, cx.logs]) fs.mkdirSync(d, { recursive: true });
  cx.vars.root = cx.root;
  for (const [name, decl] of Object.entries(scenario.agents)) {
    const token = decl?.impl ?? "$receiver";
    const impl = token === "$requestor" ? requestor : token === "$receiver" ? receiver : token;
    cx.agents[name] = { name, impl, commanders: decl?.commanders ?? [], namespaces: decl?.namespaces ?? [], env: decl?.env ?? {}, autostart: decl?.autostart ?? true, child: null };
  }
  let failedStep = null, message = null;
  const fail = (step, e) => { failedStep = step; message = e instanceof Error ? e.message : String(e); };
  try {
    for (const ag of Object.values(cx.agents)) {
      if (!ag.autostart) continue;
      if (ag.impl === "driver") throw new StepError(`agent "${ag.name}" uses $requestor, but the requestor is the driver`);
      try { await startAgent(cx, ag.name, {}); } catch (e) { fail(`setup: start agent ${ag.name}`, e); break; }
    }
    if (!failedStep) {
      for (const [i, raw] of scenario.steps.entries()) {
        const name = Object.keys(raw)[0];
        const label = `step ${i + 1} ${name}`;
        let args;
        try { args = expand(raw[name] ?? {}, cx.vars); } catch (e) { fail(label, e); break; }
        const bound = ((args.within ?? 30) + STEP_GUARD_SECONDS) * 1000;
        let timer;
        try {
          await Promise.race([
            STEPS[name].run(args, cx),
            new Promise((_, rej) => { timer = setTimeout(() => rej(new StepError(`did not finish within ${bound / 1000}s`)), bound); }),
          ]);
        } catch (e) { fail(label, e); break; } finally { clearTimeout(timer); }
      }
    }
  } catch (e) { fail("setup", e); }
  if (failedStep) {
    const tails = Object.values(cx.agents).filter((a) => a.child).map((a) => `--- ${a.name} (${a.impl}) log tail ---\n${a.child.tail(500)}`);
    if (tails.length) message += `\n${tails.join("\n")}`;
  }
  const survivors = await killAll(cx.children);
  if (survivors.length) { if (!failedStep) fail("teardown", `processes survived SIGKILL: ${survivors.join(", ")}`); else message += `\nsurvivors: ${survivors.join(", ")}`; }
  if (!failedStep) {
    for (const c of cx.children) {
      const hit = NOISE.find((n) => (c.out + c.err).includes(n));
      if (hit) { fail("noise", `${c.label} printed ${JSON.stringify(hit)}: ${c.tail(600)}`); break; }
    }
  }
  if (!keep) { await fsp.rm(dir, { recursive: true, force: true }); untrackTemp(dir); }
  return { status: failedStep ? "FAIL" : "PASS", seconds: (Date.now() - t0) / 1000, failedStep, message, root: keep ? dir : null };
}
