// Ajv over ../doc/schemas, and the classification of protocol files by name (as the CLIs do).
import fs from "node:fs";
import fsp from "node:fs/promises";
import path from "node:path";
import Ajv2020 from "ajv/dist/2020.js";
import { COMMON } from "./adapters.mjs";

const SCHEMAS = path.resolve(COMMON, "..", "doc", "schemas");
let ajv = null;
function instance() {
  if (ajv) return ajv;
  ajv = new Ajv2020({ strict: true, allErrors: true });
  for (const f of fs.readdirSync(SCHEMAS)) ajv.addSchema(JSON.parse(fs.readFileSync(path.join(SCHEMAS, f), "utf8")));
  return ajv;
}

export const KINDS = ["actio", "spec", "status", "announce", "request", "cancellation", "response", "confirmation", "diarium", "error"];

/** Returns null when `obj` conforms to `<kind>.schema.json`, else the Ajv error text. */
export function violation(kind, obj) {
  if (!KINDS.includes(kind)) throw new Error(`unknown schema kind "${kind}" (known: ${KINDS.join(", ")})`);
  const v = instance().getSchema(`${kind}.schema.json`);
  return v(obj) ? null : instance().errorsText(v.errors);
}

/** The kind of a protocol file from its name, or null when it is not one (temp files, folders). */
export function kindOfFile(name) {
  if (name.startsWith(".")) return null;
  if (name === "spec.json") return "spec";
  if (name === "status.json") return "status";
  if (name === "actio.json") return "actio";
  if (name === "diarium.jsonl") return "diarium";
  if (name === "nuntium.json" || name.endsWith(".n.json")) return "announce";
  if (name.endsWith(".can.json")) return "cancellation";
  if (name.endsWith(".res.json")) return "response";
  if (name.endsWith(".con.json")) return "confirmation";
  if (name.endsWith(".json")) return "request";
  return null;
}

/**
 * Validates every protocol file of a root: root/actio.json, root/nuntium/*, root/<agent>/{spec,status}.json,
 * root/<agent>/diarium.jsonl (line by line), root/<agent>/inbox/*.json. Dot names, `forum` and
 * unknown names are skipped. Returns {checked, problems}.
 */
export async function validateTree(root) {
  const problems = [];
  let checked = 0;
  const one = async (file, kind, rel) => {
    let text;
    try { text = await fsp.readFile(file, "utf8"); } catch { return; } // vanished: archived meanwhile
    if (kind === "diarium") {
      const lines = text.split("\n");
      for (let i = 0; i < lines.length; i++) {
        if (lines[i].trim() === "") continue;
        let obj;
        try { obj = JSON.parse(lines[i]); } catch { if (i === lines.length - 1 || lines.slice(i + 1).every((l) => l.trim() === "")) continue; problems.push(`${rel} line ${i + 1}: not JSON`); continue; }
        checked++;
        const v = violation("diarium", obj);
        if (v) problems.push(`${rel} line ${i + 1}: ${v}`);
      }
      return;
    }
    let obj;
    try { obj = JSON.parse(text); } catch (e) { problems.push(`${rel}: not JSON (${e.message})`); return; }
    checked++;
    const v = violation(kind, obj);
    if (v) problems.push(`${rel}: violates ${kind}.schema.json: ${v}`);
  };
  const list = async (dir) => (await fsp.readdir(dir, { withFileTypes: true }).catch(() => []));
  for (const e of await list(root)) {
    if (e.name.startsWith(".") || e.name === "forum") continue;
    if (e.isFile()) { const k = kindOfFile(e.name); if (k) await one(path.join(root, e.name), k, e.name); continue; }
    if (!e.isDirectory()) continue;
    for (const f of await list(path.join(root, e.name))) {
      const rel = `${e.name}/${f.name}`;
      if (f.isFile()) {
        const k = e.name === "nuntium" ? (kindOfFile(f.name) === "request" ? null : kindOfFile(f.name)) : ["spec", "status", "diarium"].includes(kindOfFile(f.name)) ? kindOfFile(f.name) : null;
        if (k) await one(path.join(root, rel), k, rel);
      } else if (f.isDirectory() && f.name === "inbox") {
        for (const m of await list(path.join(root, rel))) {
          const k = m.isFile() ? kindOfFile(m.name) : null;
          if (k) await one(path.join(root, rel, m.name), k, `${rel}/${m.name}`);
        }
      }
    }
  }
  return { checked, problems };
}
