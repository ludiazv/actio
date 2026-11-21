// The step vocabulary. Each step is {fields, required, run(args, cx)}; `args` already has its
// placeholders expanded. Every step that waits has a bound in seconds (`within`, with a default
// documented in internals.md); a wait that runs out throws a StepError naming what it waited for.
import os from "node:os";
import fsp from "node:fs/promises";
import path from "node:path";
import { baseEnv, command } from "./adapters.mjs";
import { spawnChild } from "./proc.mjs";
import { validateTree, violation } from "./schemas.mjs";
import { StepError, exists, getPath, iso, mismatches, nonce, nowSeconds, poll, readJson, same, sleep, ulid, withTimeout, writeAtomic } from "./util.mjs";

const DEFAULT_TIMERS = { ACTIO_SYNC: "none", ACTIO_HEARTBEAT: "1", ACTIO_CONFIRM_TIMEOUT: "2", ACTIO_CANCEL_WAIT: "2" };
export const MAX_SLEEP = 5;

// ---------- helpers ----------
const at = (cx, p) => path.resolve(cx.root, String(p));
const inboxOf = (cx, id) => path.join(cx.root, id, "inbox");
const strEnv = (o) => Object.fromEntries(Object.entries(o ?? {}).map(([k, v]) => [k, String(v)]));

function implOf(cx, token) {
  if (token === "$requestor" || token === "$receiver") {
    const impl = token === "$requestor" ? cx.requestor : cx.receiver;
    if (impl === "driver") throw new StepError(`${token} is the driver itself in a "receiver" scenario: it has no CLI or agent`);
    return impl;
  }
  if (!cx.adapters[token]) throw new StepError(`unknown impl "${token}" (use $requestor, $receiver, py, ts or go)`);
  return token;
}
const ctxFor = (cx, impl) => ({ dir: cx.adapters[impl].dir, bin: cx.bins[impl], root: cx.root });

/** Reads a diarium; a last line cut by a concurrent append is ignored. */
async function readDiarium(cx, agent) {
  const raw = await fsp.readFile(path.join(cx.root, agent, "diarium.jsonl"), "utf8");
  const lines = raw.split("\n").filter((l) => l.trim() !== "");
  const out = [];
  lines.forEach((l, i) => {
    try { out.push(JSON.parse(l)); } catch { if (i !== lines.length - 1) throw new StepError(`${agent} diarium line ${i + 1} is not JSON`); }
  });
  return out;
}

function agentOf(cx, name) {
  const a = cx.agents[name];
  if (!a) throw new StepError(`unknown agent "${name}" (declared: ${Object.keys(cx.agents).join(", ") || "none"})`);
  return a;
}

// ---------- processes ----------
export async function startAgent(cx, name, { env = {}, ready = true, within = 20 } = {}) {
  const a = agentOf(cx, name);
  if (a.child && !a.child.exit) throw new StepError(`agent "${name}" is already running`);
  const adapter = cx.adapters[a.impl];
  const ctx = ctxFor(cx, a.impl);
  const { argv, cwd } = command(adapter, "echo", ctx);
  const e = {
    ...baseEnv(adapter, "echo", ctx), ...DEFAULT_TIMERS,
    ACTIO_DIR: cx.root, ACTIO_AGENT_ID: name, ACTIO_COMMANDERS: (a.commanders ?? []).join(","),
    ...(a.namespaces?.length ? { ACTIO_NAMESPACES: a.namespaces.join(",") } : {}),
    ...strEnv(cx.scenarioEnv), ...strEnv(a.env), ...strEnv(env),
  };
  // A killed process leaves its last status.json (idle) behind: remove it so "idle" below is the new process's own.
  await fsp.rm(path.join(cx.root, name, "status.json"), { force: true });
  a.runs = (a.runs ?? 0) + 1;
  a.child = spawnChild(`${a.impl} agent ${name}`, argv, { cwd, env: e, logFile: path.join(cx.logs, `${name}.${a.runs}.log`) });
  cx.children.push(a.child);
  if (!ready) return;
  const status = path.join(cx.root, name, "status.json");
  await poll(async () => {
    if (a.child.exit) throw new StepError(`agent "${name}" (${a.impl}) exited with ${a.child.exit.code ?? a.child.exit.signal} before it was idle: ${a.child.tail()}`);
    const s = await readJson(status);
    return s.status === "idle" ? [] : [`status is "${s.status}"`];
  }, within, `agent "${name}" (${a.impl}) to be idle`);
}

const start = {
  fields: ["agent", "env", "ready", "within"], required: ["agent"],
  run: (a, cx) => startAgent(cx, a.agent, { env: a.env, ready: a.ready ?? true, within: a.within ?? 20 }),
};

const signal = {
  fields: ["agent", "signal"], required: ["agent"],
  check: (a) => (a.signal === undefined || a.signal in os.constants.signals ? null : `unknown signal "${a.signal}" (use a name such as SIGTERM, SIGINT, SIGKILL)`),
  async run(a, cx) {
    const ag = agentOf(cx, a.agent);
    if (!ag.child || ag.child.exit) throw new StepError(`agent "${a.agent}" is not running`);
    ag.child.signal(a.signal ?? "SIGTERM");
  },
};

const waitExit = {
  fields: ["agent", "code", "within"], required: ["agent"],
  async run(a, cx) {
    const ag = agentOf(cx, a.agent);
    if (!ag.child) throw new StepError(`agent "${a.agent}" was never started`);
    const within = a.within ?? 15;
    const exit = await withTimeout(ag.child.exited, within * 1000);
    if (!exit) throw new StepError(`timed out after ${within}s waiting for agent "${a.agent}" to exit: ${ag.child.tail()}`);
    const want = a.code ?? 0;
    if (want !== "any" && exit.code !== want) throw new StepError(`agent "${a.agent}" exited with ${exit.code ?? exit.signal}, expected ${want}: ${ag.child.tail()}`);
  },
};

// ---------- the CLI ----------
const cli = {
  fields: ["impl", "args", "env", "exit", "stdout", "stderr", "json", "capture", "within"], required: ["args"],
  async run(a, cx) {
    const impl = implOf(cx, a.impl ?? "$requestor");
    const adapter = cx.adapters[impl];
    const ctx = ctxFor(cx, impl);
    const { argv, cwd } = command(adapter, "cli", ctx);
    const env = { ...baseEnv(adapter, "cli", ctx), ACTIO_DIR: cx.root, ACTIO_SYNC: "none", ...strEnv(cx.scenarioEnv), ...strEnv(a.env) };
    cx.cliRuns += 1;
    const child = spawnChild(`${impl} cli`, [...argv, ...a.args.map(String)], { cwd, env, logFile: path.join(cx.logs, `cli.${cx.cliRuns}.log`) });
    cx.children.push(child);
    const within = a.within ?? 30;
    const exit = await withTimeout(child.exited, within * 1000);
    if (!exit) { child.killGroup("SIGKILL"); throw new StepError(`timed out after ${within}s waiting for the ${impl} CLI "${a.args.join(" ")}": ${child.tail()}`); }
    await withTimeout(child.closed, 2000);
    const shown = `${impl} CLI "${a.args.join(" ")}"`;
    const problems = [];
    const want = a.exit ?? 0;
    if (want === "nonzero" ? exit.code === 0 : exit.code !== want) problems.push(`exit ${exit.code ?? exit.signal}, expected ${want}`);
    for (const s of a.stdout ?? []) if (!child.out.includes(String(s))) problems.push(`stdout lacks ${JSON.stringify(s)}`);
    for (const s of a.stderr ?? []) if (!child.err.includes(String(s))) problems.push(`stderr lacks ${JSON.stringify(s)}`);
    if (a.json) {
      let doc;
      try { doc = JSON.parse(child.out); } catch { problems.push("stdout is not JSON"); }
      if (doc !== undefined) problems.push(...mismatches(doc, a.json).map((m) => `stdout JSON ${m}`));
    }
    for (const [name, re] of Object.entries(a.capture ?? {})) {
      const m = child.out.match(new RegExp(re));
      if (!m || m[1] === undefined) problems.push(`capture ${name}: /${re}/ has no group-1 match in stdout`);
      else cx.vars[name] = m[1];
    }
    if (problems.length) throw new StepError(`${shown}: ${problems.join("; ")}\n--- stdout ---\n${child.out.trim().slice(-600)}\n--- stderr ---\n${child.err.trim().slice(-600)}`);
  },
};

// ---------- writing envelopes ----------
const header = (rid, src, dst, type) => ({ rid, src, dst, datetime: iso(), type, actio_version: "0.1" });
const strip = ({ rid, src, dst, type, actio_version }) => ({ rid, src, dst, datetime: iso(), type, actio_version });

function remember(cx, a) {
  const rid = ulid();
  const req = {
    ...header(rid, a.src ?? "driver", a.to, a.type ?? "req"),
    request: { ts: nowSeconds() + (a.tsOffset ?? 0), nonce: nonce(), signature: null, name: a.name, parameters: a.params !== undefined ? a.params : (a.type === "cmd" ? null : {}), timeout: a.timeout ?? 0, attachments: [] },
  };
  for (const p of a.omit ?? []) {
    const parts = p.split(".");
    let o = req;
    for (const k of parts.slice(0, -1)) o = o?.[k];
    if (o) delete o[parts.at(-1)];
  }
  if (a.encrypted !== undefined) req.request = Buffer.from(String(a.encrypted)).toString("base64");
  cx.vars[a.rid] = rid;
  cx.vars[`${a.rid}.req`] = req;
  cx.sent[a.rid] = { to: a.to };
  return req;
}
const recorded = (cx, name) => {
  const req = cx.vars[`${name}.req`];
  if (!req) throw new StepError(`no request named "${name}": define it first with a "request" step that has a name`);
  return req;
};
async function putEnvelope(cx, req, suffix, obj, validateAs) {
  if (validateAs) { const v = violation(validateAs, obj); if (v) throw new StepError(`the driver's own ${validateAs} for ${req.rid} is invalid (a driver bug): ${v}`); }
  await writeAtomic(path.join(inboxOf(cx, req.dst), `${req.rid}${suffix}.json`), obj, cx.scratch);
}

const REQUEST_FIELDS = ["rid", "to", "src", "name", "params", "type", "timeout", "tsOffset", "omit", "encrypted", "write"];

async function doRequest(cx, a) {
  let req;
  if (a.name === undefined) { // no name: write the request already recorded under this rid
    req = recorded(cx, a.rid);
  } else {
    if (a.to === undefined) throw new StepError(`request "${a.rid}" needs "to" (the receiver's agent id)`);
    req = remember(cx, a);
  }
  if (a.write === false) return req;
  await putEnvelope(cx, req, "", req, a.omit ? null : "request");
  return req;
}

const request = { fields: REQUEST_FIELDS, required: ["rid"], run: (a, cx) => doRequest(cx, a).then(() => undefined) };

const cancel = {
  fields: ["rid"], required: ["rid"],
  async run(a, cx) {
    const req = recorded(cx, a.rid);
    const can = { ...strip(req), cancellation: { ts: nowSeconds(), nonce: nonce(), signature: null, name: req.request.name, force: false } };
    await putEnvelope(cx, req, ".can", can, "cancellation");
  },
};

async function doConfirm(cx, a) {
  const req = recorded(cx, a.rid);
  if ((a.ifPresent ?? true) && !(await exists(path.join(inboxOf(cx, req.dst), `${req.rid}.json`)))) return false;
  const con = { ...strip(req), confirmation: { ts: nowSeconds(), nonce: nonce(), signature: null } };
  await putEnvelope(cx, req, ".con", con, "confirmation");
  return true;
}
const confirm = { fields: ["rid", "ifPresent"], required: ["rid"], run: (a, cx) => doConfirm(cx, a).then(() => undefined) };

const exchange = {
  fields: [...REQUEST_FIELDS, "expect", "confirm", "within"], required: ["rid"],
  async run(a, cx) {
    const req = await doRequest(cx, a);
    const resFile = path.join(inboxOf(cx, req.dst), `${req.rid}.res.json`);
    let res;
    await poll(async () => { res = await readJson(resFile); return []; }, a.within ?? 10, `the response ${req.rid}.res.json of "${a.rid}" from ${req.dst}`);
    const bad = violation("response", res);
    if (bad) throw new StepError(`response of "${a.rid}" violates response.schema.json: ${bad}`);
    if (res.response.error === true) {
      const e = violation("error", res.response.result);
      if (e) throw new StepError(`error result of "${a.rid}" violates error.schema.json: ${e}`);
    }
    for (const k of ["rid", "src", "dst", "type", "actio_version"]) if (res[k] !== req[k]) throw new StepError(`response header ${k} is ${JSON.stringify(res[k])}, the request's is ${JSON.stringify(req[k])}`);
    cx.vars[`${a.rid}.res`] = res;
    const problems = mismatches(res, a.expect);
    if (problems.length) throw new StepError(`response of "${a.rid}": ${problems.join("; ")}`);
    if (a.confirm ?? true) await doConfirm(cx, { rid: a.rid });
  },
};

const writeFile = {
  fields: ["path", "text", "json", "valid", "mode"], required: ["path"],
  async run(a, cx) {
    if ((a.text === undefined) === (a.json === undefined)) throw new StepError(`writeFile needs exactly one of "text" or "json"`);
    if (a.valid) { const v = violation(a.valid, a.json); if (v) throw new StepError(`the file to write violates ${a.valid}.schema.json: ${v}`); }
    await writeAtomic(at(cx, a.path), a.text ?? a.json, cx.scratch);
    if (a.mode !== undefined) await fsp.chmod(at(cx, a.path), parseInt(String(a.mode), 8));
  },
};

const remove = { fields: ["path"], required: ["path"], run: (a, cx) => fsp.rm(at(cx, a.path), { force: true }) };

// ---------- asserting ----------
const files = {
  fields: ["dir", "has", "lacks", "equals", "within"], required: ["dir"],
  async run(a, cx) {
    const dir = at(cx, a.dir);
    await poll(async () => {
      let names;
      try { names = (await fsp.readdir(dir)).filter((n) => !n.startsWith(".")).sort(); }
      catch {
        // A folder that does not exist satisfies `lacks` alone (nothing is in it), never `has` or `equals`:
        // a typo in `dir` must fail, not pass as "empty".
        if (a.has || a.equals) return [`folder ${a.dir} does not exist`];
        names = [];
      }
      const out = [];
      for (const n of a.has ?? []) if (!names.includes(n)) out.push(`"${n}" is missing`);
      for (const n of a.lacks ?? []) if (names.includes(n)) out.push(`"${n}" is present`);
      if (a.equals && !same(names, [...a.equals].sort())) out.push(`contents are ${JSON.stringify(names)}, expected ${JSON.stringify([...a.equals].sort())}`);
      return out;
    }, a.within ?? 10, `folder ${a.dir}`);
  },
};

const json = {
  fields: ["file", "expect", "valid", "within"], required: ["file"],
  async run(a, cx) {
    await poll(async () => {
      const doc = await readJson(at(cx, a.file));
      const out = mismatches(doc, a.expect);
      if (a.valid) { const v = violation(a.valid, doc); if (v) out.push(`violates ${a.valid}.schema.json: ${v}`); }
      return out;
    }, a.within ?? 10, `${a.file}`);
  },
};

const save = {
  fields: ["file", "path", "as", "within"], required: ["file", "as"],
  async run(a, cx) {
    await poll(async () => {
      const v = getPath(await readJson(at(cx, a.file)), a.path ?? ".");
      if (v === undefined) return [`"${a.path}" is missing`];
      cx.vars[a.as] = v;
      return [];
    }, a.within ?? 10, `${a.file} to be readable`);
  },
};

const matches = (line, m) => mismatches(line, m).length === 0;

const diarium = {
  fields: ["agent", "match", "count", "order", "as", "within"], required: ["agent"],
  async run(a, cx) {
    if (a.order && (a.match || a.count !== undefined)) throw new StepError(`diarium: "order" cannot be combined with "match"/"count"`);
    await poll(async () => {
      const lines = await readDiarium(cx, a.agent);
      if (a.order) {
        let from = 0;
        for (const [i, m] of a.order.entries()) {
          const idx = lines.findIndex((l, j) => j >= from && matches(l, m));
          if (idx < 0) return [`order item ${i + 1} ${JSON.stringify(m)} not found after line ${from}`];
          from = idx + 1;
        }
        return [];
      }
      const n = lines.filter((l) => matches(l, a.match ?? {})).length;
      if (a.as) cx.vars[a.as] = n;
      const want = a.count ?? "atLeastOne";
      if (want === "any") return [];
      if (want === "atLeastOne") return n >= 1 ? [] : [`no line matches ${JSON.stringify(a.match)} (${lines.length} lines)`];
      return n === want ? [] : [`${n} lines match ${JSON.stringify(a.match)}, expected ${want}`];
    }, a.within ?? 10, `${a.agent} diarium`);
  },
};

const validateTreeStep = {
  fields: [], required: [],
  async run(a, cx) {
    const { checked, problems } = await validateTree(cx.root);
    if (checked === 0) throw new StepError("validateTree found no protocol file to check");
    if (problems.length) throw new StepError(`${problems.length} file(s) violate the schemas:\n${problems.slice(0, 8).join("\n")}`);
  },
};

const mark = { fields: ["as"], required: ["as"], run: async (a, cx) => { cx.marks[a.as] = Date.now(); } };

const elapsed = {
  fields: ["since", "atLeast", "atMost"], required: ["since"],
  async run(a, cx) {
    if (!(a.since in cx.marks)) throw new StepError(`no mark named "${a.since}"`);
    const s = (Date.now() - cx.marks[a.since]) / 1000;
    if (a.atLeast !== undefined && s < a.atLeast) throw new StepError(`${s.toFixed(2)}s since "${a.since}", expected at least ${a.atLeast}s`);
    if (a.atMost !== undefined && s > a.atMost) throw new StepError(`${s.toFixed(2)}s since "${a.since}", expected at most ${a.atMost}s`);
  },
};

const sleepCheck = (a) => {
  if (typeof a.seconds !== "number" || !(a.seconds > 0) || a.seconds > MAX_SLEEP) return `seconds must be a number in (0, ${MAX_SLEEP}]`;
  if (typeof a.reason !== "string" || a.reason.trim() === "") return "a sleep needs a reason";
  return null;
};
const sleepStep = {
  fields: ["seconds", "reason"], required: ["seconds", "reason"],
  check: sleepCheck,
  async run(a) {
    const bad = sleepCheck(a);
    if (bad) throw new StepError(`sleep: ${bad}`);
    await sleep(a.seconds * 1000);
  },
};

export const STEPS = {
  start, signal, waitExit, cli, request, cancel, confirm, exchange, writeFile, remove,
  files, json, save, diarium, validateTree: validateTreeStep, mark, elapsed, sleep: sleepStep,
};
