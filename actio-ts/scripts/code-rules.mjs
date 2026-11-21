// The coding rules no linter checks (internals "Coding rules"), in one scan, part of
// `npm run check`:
//
//   node scripts/code-rules.mjs
//
// Every protocol file goes through io.ts's atomic writers; a bare fs write outside io.ts (and the
// generated types, which are data) is the forbidden form. Reads are plain on purpose (a peer's file
// is read, never written, outside io.ts).
//
// The pattern is self-tested against fixture lines, so a typo in a pattern is a FAIL here rather
// than a green gate forever. A failing check prints its hits; the script exits 1 at the end.

import fs from "node:fs";
import path from "node:path";
import url from "node:url";

const here = path.dirname(url.fileURLToPath(import.meta.url));
const src = path.join(here, "..", "src");

// Two forbidden forms: the module-prefixed write call, and the bare write-family name (io.ts
// imports them bare; outside it that is a rogue write). The bare form excludes a dotted call, so
// `Watcher.open(` stays out, and names shared with our methods (open, rm, mkdir) are prefixed-only.
const GENERATED = `${path.sep}generated${path.sep}`;

// Two forbidden forms: the module-prefixed write call, and the bare write-family name (io.ts
// imports them bare; outside it that is a rogue write). The bare form excludes a dotted call, so
// `Watcher.open(` stays out; the names that share our own helpers' names (copyFile) and the
// idiomatic dotted ones (open, rm, mkdir) are module-prefixed only.
const strip = (line) => line.replace(/\/\/.*$/, ""); // prose is not a call
const WRITE_CALLS = /\b(?:fs|fsp|fsPromise|promises)\s*\.\s*(writeFile|appendFile|rename|rm|rmdir|mkdir|open|write|copyFile|truncate|chmod)\s*\(|(^|[^.\w])(rename|appendFile|writeFile|truncate|chmod)\s*\(/;

const files = [];
for (const entry of fs.readdirSync(src, { recursive: true, withFileTypes: true })) {
  if (!entry.isFile() || !entry.name.endsWith(".ts")) continue;
  const full = path.join(entry.parentPath ?? entry.path, entry.name);
  if (full.replaceAll(path.sep, "/").includes("/io.ts") || full.includes(GENERATED)) continue;
  files.push(full);
}

let fails = 0;
const say = (line) => console.log(line);
const bad = (line) => {
  console.log(`FAIL: ${line}`);
  fails += 1;
};

say("=== every protocol write through io.ts");
const hits = [];
for (const file of files) {
  for (const [i, line] of fs.readFileSync(file, "utf8").split("\n").entries()) {
    const code = line.replace(/\/\/.*$/, ""); // prose is not a call
    if (WRITE_CALLS.test(code)) hits.push(`${file}:${i + 1}: ${line.trim()}`);
  }
}
if (hits.length === 0) say("ok: no bare fs write outside io.ts");
else for (const h of hits) bad(h);
say(`   control (io.ts carries the write calls): ${WRITE_CALLS.test(strip(fs.readFileSync(path.join(src, "io.ts"), "utf8"))) ? "yes" : "NO — the pattern is broken"}`);

// The self-tests: the pattern must match its fixture, and must not match its counter-example.
const selftest = (what, fixture, want) => {
  const got = WRITE_CALLS.test(strip(fixture));
  if (got === want) say(`ok: self-test ${what}`);
  else bad(`self-test ${what}: ${got ? "matched" : "did not match"} '${fixture}'`);
};
selftest("fsp.writeFile is a hit", "  await fsp.writeFile(target, data);", true);
selftest("a bare rename is a hit", "  await rename(tmp, target);", true);
selftest("fs.rename is a hit", "  fs.rename(tmp, target);", true);
selftest("fs.promises.rm is a hit", "  await fs.promises.rm(dir, { recursive: true });", true);
selftest("a read is not a hit", "  const raw = await fsp.readFile(target, 'utf8');", false);
selftest("a method of ours is not a hit", "  await io.writeJsonAtomic(target, doc, tmpDir);", false);
selftest("prose naming the call is not a hit", "  // never a bare fsp.writeFile( here", false);

console.log("");
if (fails === 0) {
  console.log("code rules: clean");
  process.exit(0);
}
console.log(`code rules: ${fails} failing`);
process.exit(1);
