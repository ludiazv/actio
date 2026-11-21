// Loading and checking scenario files (scenarios/*.yaml).
import fs from "node:fs";
import path from "node:path";
import YAML from "yaml";
import { COMMON, IMPLS } from "./adapters.mjs";
import { STEPS } from "./steps.mjs";

export const KINDS = ["pair", "files", "receiver"];
const TOP = ["name", "about", "kind", "requires", "env", "agents", "steps"];
const AGENT = ["impl", "commanders", "namespaces", "env", "autostart"];
const VAR = /^[A-Za-z_][A-Za-z0-9_]*$/;

export function loadScenarios(dir = path.join(COMMON, "scenarios")) {
  const out = [];
  for (const f of fs.readdirSync(dir).filter((n) => n.endsWith(".yaml")).sort()) {
    const file = path.join(dir, f);
    let doc;
    try { doc = YAML.parse(fs.readFileSync(file, "utf8")); } catch (e) { throw new Error(`${f}: ${e.message}`); }
    out.push(check(doc, f));
  }
  return out;
}

function check(doc, f) {
  const bad = (m) => { throw new Error(`${f}: ${m}`); };
  if (!doc || typeof doc !== "object") bad("not a mapping");
  for (const k of Object.keys(doc)) if (!TOP.includes(k)) bad(`unknown top-level key "${k}" (allowed: ${TOP.join(", ")})`);
  if (doc.name !== path.basename(f, ".yaml")) bad(`name "${doc.name}" must equal the file name`);
  if (typeof doc.about !== "string") bad(`"about" is required`);
  if (!KINDS.includes(doc.kind)) bad(`kind must be one of ${KINDS.join(", ")}`);
  if (doc.requires !== undefined && !(Array.isArray(doc.requires) && doc.requires.every((x) => typeof x === "string"))) bad(`"requires" must be a list of executable names`);
  doc.agents ??= {};
  for (const [n, ag] of Object.entries(doc.agents)) {
    if (!VAR.test(n)) bad(`agent name "${n}" must be letters, digits, underscore`);
    for (const k of Object.keys(ag ?? {})) if (!AGENT.includes(k)) bad(`agent "${n}": unknown key "${k}" (allowed: ${AGENT.join(", ")})`);
    const impl = ag?.impl ?? "$receiver";
    if (!["$requestor", "$receiver", ...IMPLS].includes(impl)) bad(`agent "${n}": bad impl "${impl}"`);
  }
  if (!Array.isArray(doc.steps) || doc.steps.length === 0) bad(`"steps" must be a non-empty list`);
  doc.steps.forEach((s, i) => {
    const where = `step ${i + 1}`;
    const keys = s && typeof s === "object" ? Object.keys(s) : [];
    if (keys.length !== 1) bad(`${where}: a step is a mapping with exactly one key (the step name)`);
    const def = STEPS[keys[0]];
    if (!def) bad(`${where}: unknown step "${keys[0]}" (known: ${Object.keys(STEPS).join(", ")})`);
    const args = s[keys[0]] ?? {};
    if (typeof args !== "object" || Array.isArray(args)) bad(`${where} ${keys[0]}: the value must be a mapping of fields`);
    for (const k of Object.keys(args)) if (!def.fields.includes(k)) bad(`${where} ${keys[0]}: unknown field "${k}" (allowed: ${def.fields.join(", ") || "none"})`);
    for (const k of def.required) if (args[k] === undefined) bad(`${where} ${keys[0]}: missing field "${k}"`);
    for (const k of ["rid", "as"]) if (args[k] !== undefined && !VAR.test(String(args[k]))) bad(`${where} ${keys[0]}: "${k}" must be a plain variable name`);
    const why = def.check?.(args);
    if (why) bad(`${where} ${keys[0]}: ${why}`);
    if (args.within !== undefined && !(typeof args.within === "number" && args.within > 0)) bad(`${where} ${keys[0]}: "within" must be a positive number of seconds`);
  });
  return doc;
}
