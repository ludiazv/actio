// Small helpers shared by the driver modules: time, files, ids, JSON paths, matching, placeholders.
import { randomBytes } from "node:crypto";
import fsp from "node:fs/promises";
import path from "node:path";

export const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
/** Resolves with `promise`'s value, or with null after `ms`; the timer is always cleared (no timer outlives the call). */
export async function withTimeout(promise, ms) {
  let timer;
  try {
    return await Promise.race([promise, new Promise((r) => { timer = setTimeout(() => r(null), ms); })]);
  } finally { clearTimeout(timer); }
}
export const exists = (f) => fsp.access(f).then(() => true, () => false);
export const readJson = async (f) => JSON.parse(await fsp.readFile(f, "utf8"));

/** A failure of one scenario step. `message` is what the report shows after the step's name. */
export class StepError extends Error {}

// ---------- ids and times (hand-made, as the black box did: no implementation code is used) ----------
const B32 = "0123456789ABCDEFGHJKMNPQRSTVWXYZ";
let lastMs = 0;
export function ulid() {
  let ms = Math.max(Date.now(), lastMs);
  lastMs = ms;
  let t = "";
  for (let i = 9; i >= 0; i--) { t = B32[ms % 32] + t; ms = Math.floor(ms / 32); }
  const rb = randomBytes(16);
  let r = "";
  for (let i = 0; i < 16; i++) r += B32[rb[i] % 32];
  return t + r;
}
export const nonce = () => randomBytes(16).toString("hex");
export const iso = (ms = Date.now()) => new Date(ms).toISOString().replace(/\.\d{3}Z$/, "Z");
export const nowSeconds = () => Math.floor(Date.now() / 1000);

/** Write a file atomically: a temp file in `scratch` (same file system), then a rename. */
export async function writeAtomic(file, content, scratch) {
  await fsp.mkdir(path.dirname(file), { recursive: true });
  await fsp.mkdir(scratch, { recursive: true });
  const tmp = path.join(scratch, `.${path.basename(file)}.${nonce()}.tmp`);
  await fsp.writeFile(tmp, typeof content === "string" ? content : JSON.stringify(content));
  await fsp.rename(tmp, file);
}

// ---------- JSON paths ----------
// "a.b.0.c" walks keys and array indexes. "list[name=sleep].running" first selects, in the array
// `list`, the element whose `name` equals "sleep". "." alone is the whole document.
export function getPath(doc, p) {
  if (p === "." || p === "") return doc;
  const tokens = [...p.matchAll(/([^.\[\]]+)|\[([^=\]]+)=([^\]]*)\]/g)];
  let cur = doc;
  for (const [, key, selK, selV] of tokens) {
    if (cur === undefined || cur === null) return undefined;
    if (key !== undefined) cur = cur[key];
    else cur = Array.isArray(cur) ? cur.find((e) => e && String(e[selK]) === selV) : undefined;
  }
  return cur;
}

export const same = (a, b) => JSON.stringify(canon(a)) === JSON.stringify(canon(b));
function canon(v) {
  if (Array.isArray(v)) return v.map(canon);
  if (v && typeof v === "object") return Object.fromEntries(Object.keys(v).sort().map((k) => [k, canon(v[k])]));
  return v;
}
const show = (v) => (v === undefined ? "<missing>" : JSON.stringify(v));

/**
 * Compares `doc` with an `expect` map {path: wanted}. A wanted value is compared deeply, or is an
 * operator object: {$not, $contains, $matches, $gt, $gte, $lt, $lte, $exists, $in}.
 * Returns the list of mismatches (empty = all hold).
 */
export function mismatches(doc, expect) {
  const out = [];
  for (const [p, want] of Object.entries(expect ?? {})) {
    const got = getPath(doc, p);
    const ops = want && typeof want === "object" && !Array.isArray(want) && Object.keys(want).length > 0 && Object.keys(want).every((k) => k.startsWith("$"));
    if (!ops) { if (!same(got, want)) out.push(`${p}: expected ${show(want)}, got ${show(got)}`); continue; }
    for (const [op, arg] of Object.entries(want)) {
      let ok;
      switch (op) {
        case "$not": ok = !same(got, arg); break;
        case "$contains": ok = typeof got === "string" ? got.includes(String(arg)) : Array.isArray(got) && got.some((e) => same(e, arg)); break;
        case "$matches": ok = typeof got === "string" && new RegExp(String(arg)).test(got); break;
        case "$gt": ok = got !== undefined && got > arg; break;
        case "$gte": ok = got !== undefined && got >= arg; break;
        case "$lt": ok = got !== undefined && got < arg; break;
        case "$lte": ok = got !== undefined && got <= arg; break;
        case "$exists": ok = (got !== undefined) === Boolean(arg); break;
        case "$in": ok = Array.isArray(arg) && arg.some((e) => same(e, got)); break;
        default: throw new StepError(`unknown operator ${op} in expect for "${p}"`);
      }
      if (!ok) out.push(`${p}: expected ${op} ${show(arg)}, got ${show(got)}`);
    }
  }
  return out;
}

// ---------- placeholders ----------
const PLACEHOLDER = /\{([A-Za-z_][A-Za-z0-9_.]*)\}/g;
/**
 * Expands {name} in every string of `value` from `vars`. A string that is exactly one placeholder
 * becomes the variable's own value (any type); inside a longer string objects are written as JSON.
 * An unknown name is an error: it is always a typo or a step that has not run yet.
 */
export function expand(value, vars) {
  if (typeof value === "string") {
    const whole = value.match(/^\{([A-Za-z_][A-Za-z0-9_.]*)\}$/);
    if (whole) return lookup(whole[1], vars);
    return value.replace(PLACEHOLDER, (_, n) => {
      const v = lookup(n, vars);
      return typeof v === "string" ? v : JSON.stringify(v);
    });
  }
  if (Array.isArray(value)) return value.map((v) => expand(v, vars));
  if (value && typeof value === "object") return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, expand(v, vars)]));
  return value;
}
function lookup(name, vars) {
  if (name === "now") return iso();
  if (name === "ts") return nowSeconds();
  if (!(name in vars)) throw new StepError(`unknown placeholder {${name}} (defined: ${Object.keys(vars).join(", ")})`);
  return vars[name];
}

/**
 * Polls `check` (returns a list of problems; empty = done; may throw) every 25 ms until it holds or
 * `seconds` run out. On timeout throws a StepError that says the bound and the last problem.
 */
export async function poll(check, seconds, what) {
  const end = Date.now() + seconds * 1000;
  let last = "no check ran";
  for (;;) {
    try {
      const problems = await check();
      if (!problems || problems.length === 0) return;
      last = problems.join("; ");
    } catch (e) {
      if (e instanceof StepError) throw e; // a fatal condition (bad scenario, a dead child): no retry
      last = e instanceof Error ? e.message : String(e);
    }
    if (Date.now() >= end) throw new StepError(`timed out after ${seconds}s waiting for ${what}: ${last}`);
    await sleep(25);
  }
}
