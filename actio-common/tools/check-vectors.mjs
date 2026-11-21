// Checks every conformance vector under vectors/<kind>/{valid,invalid} against ../doc/schemas.
// Valid vectors must conform to <kind>.schema.json; invalid ones must be rejected by it (or by JSON.parse).
import fs from "node:fs";
import path from "node:path";
import { KINDS, violation } from "../lib/schemas.mjs";

const root = path.resolve(import.meta.dirname, "..", "vectors");
const failures = [];
let files = 0;

for (const entry of fs.readdirSync(root, { withFileTypes: true })) {
  if (entry.isDirectory() && !KINDS.includes(entry.name)) failures.push(`FAIL folder: vectors/${entry.name} is not a known kind`);
}

for (const kind of KINDS) {
  for (const sub of ["valid", "invalid"]) {
    const dir = path.join(root, kind, sub);
    if (!fs.existsSync(dir)) {
      failures.push(`FAIL folder: vectors/${kind}/${sub} is missing`);
      continue;
    }
    for (const name of fs.readdirSync(dir).filter((n) => n.endsWith(".json")).sort()) {
      files++;
      let obj;
      let text = null; // null when the file conforms; otherwise why it was rejected
      try {
        obj = JSON.parse(fs.readFileSync(path.join(dir, name), "utf8"));
      } catch (e) {
        text = `not JSON (${e.message})`;
      }
      if (text === null) text = violation(kind, obj);
      if (sub === "valid" && text !== null) failures.push(`FAIL valid ${kind}/${name}: ${text}`);
      if (sub === "invalid" && text === null) failures.push(`FAIL invalid ${kind}/${name}: accepted`);
    }
  }
}

for (const line of failures) console.log(line);
console.log(`vectors: ${files} files, ${failures.length} failures`);
process.exit(failures.length > 0 ? 1 : 0);
