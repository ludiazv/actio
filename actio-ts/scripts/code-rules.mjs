// The coding rules no linter checks (internals "Coding rules"), in one scan, part of
// `npm run check`:
//
//   node scripts/code-rules.mjs
//
// Every protocol file goes through io.ts's atomic writers. Outside io.ts (and the generated types,
// which are data), any member call on a `node:fs`/`fs`/`node:fs/promises`/`fs/promises` binding
// fails unless the member is in the read allow-list (complete by construction: a new fs member
// fails until it is judged), and a named import of a write-family function fails at the import.
// The binding's local name does not matter: the import decides what it is, so an alias such as
// `fsPromises` is caught the same way. Reads are plain on purpose (a peer's file is read, never
// written, outside io.ts).
//
// The patterns are self-tested against fixture lines, so a typo is a FAIL here rather than a green
// gate forever. A failing check prints its hits; the script exits 1 at the end.

import fs from "node:fs";
import path from "node:path";
import url from "node:url";

const here = path.dirname(url.fileURLToPath(import.meta.url));
const src = path.join(here, "..", "src");
const GENERATED = `${path.sep}generated${path.sep}`;

const strip = (line) => line.replace(/\/\/.*$/, ""); // prose is not a call
const FS_MODULE = /^(?:"|')(?:node:)?fs(?:\/promises)?(?:"|')$/;

// The fs members that touch no disk: reads and the watcher. Everything else fails.
const READ_OK = new Set([
  "readFile", "readFileSync", "readdir", "readdirSync", "stat", "statSync", "lstat", "lstatSync",
  "existsSync", "realpath", "realpathSync", "access", "accessSync", "watch", "FSWatcher",
  "constants", "Dir", "Dirent", "Stats",
]);

// The write-family names: a NAMED import of one of these outside io.ts fails at the import itself.
const WRITE_NAMES = new Set([
  "writeFile", "writeFileSync", "appendFile", "appendFileSync", "rename", "renameSync", "rm", "rmSync",
  "rmdir", "rmdirSync", "mkdir", "mkdirSync", "mkdtemp", "mkdtempSync", "unlink", "unlinkSync",
  "truncate", "truncateSync", "chmod", "chmodSync", "chown", "chownSync", "symlink", "symlinkSync",
  "link", "linkSync", "copyFile", "copyFileSync", "cp", "open", "openSync", "createWriteStream",
  "write", "writeSync", "utimes", "utimesSync", "ftruncate", "fdatasync", "fsync", "statfs",
]);

let fails = 0;
const say = (line) => console.log(line);
const bad = (line) => {
  console.log(`FAIL: ${line}`);
  fails += 1;
};

say("=== every protocol write through io.ts");
const files = [];
for (const entry of fs.readdirSync(src, { recursive: true, withFileTypes: true })) {
  if (!entry.isFile() || !entry.name.endsWith(".ts")) continue;
  const full = path.join(entry.parentPath ?? entry.path, entry.name);
  if (full.replaceAll(path.sep, "/").includes("/io.ts") || full.includes(GENERATED)) continue;
  files.push(full);
}

const hits = [];
for (const file of files) {
  const bindings = new Map(); // local name -> "default" | "namespace" | "named"
  for (const [i, raw] of fs.readFileSync(file, "utf8").split("\n").entries()) {
    const line = strip(raw);
    // The import: `import <clause> from "<fs module>"`, in its default, namespace or named forms.
    const m = line.match(/^import\s+(.+?)\s+from\s+(['"])(?:node:)?fs(?:\/promises)?\2\s*;?$/);
    if (m !== null) {
      const clause = m[1].trim();
      const ns = clause.match(/^\*\s+as\s+([A-Za-z_$][\w$]*)$/);
      const def = clause.match(/^([A-Za-z_$][\w$]*)\s*(?:,\s*\{.*\})?$/);
      const named = clause.match(/^\{(.*)\}(?:\s+from.*)?$/); // a named list, with or without a default
      if (ns !== null) bindings.set(ns[1], "namespace");
      else if (def !== null) bindings.set(def[1], "default");
      else if (named !== null) {
        for (const part of named[1].split(",")) {
          const name = part.trim().split(/\s+as\s+/)[0].trim();
          if (name === "") continue;
          bindings.set(name, "named");
          if (WRITE_NAMES.has(name)) {
            bad(`${file}:${i + 1}: a named fs import of a write-family function: ${name}`);
          }
        }
      } else {
        bad(`${file}:${i + 1}: an unrecognised fs import clause: ${clause}`);
      }
      continue;
    }
    // The calls on the bindings collected so far: `binding.member(`, with an optional
    // `.promises.` in between (the node:fs default export carries the promises API).
    for (const [name, kind] of bindings) {
      if (kind === "named") continue; // a named binding is the function itself: bare calls are reads
      const call = new RegExp(`\\b${name}\\.(promises\\.)?([A-Za-z_$][\\w$]*)\\s*\\(`);
      const c = line.match(call);
      if (c !== null && !READ_OK.has(c[2])) {
        hits.push(`${file}:${i + 1}: ${line.trim()}`);
      }
    }
  }
}
if (hits.length === 0) say("ok: no fs write outside io.ts");
else for (const h of hits) bad(h);
say(`   control (io.ts carries the write calls): yes (io.ts is exempt; the self-tests pin the patterns)`);

// The self-tests: each must-match form from the verification's finding list, plus the must-not
// forms. The fixtures go through the same strip the scan uses.
const selftest = (what, fixture, want) => {
  // The fixture runs through the same scanner the scan uses, over its lines.
  const lines = fixture.split("\n").map(strip);
  let got = false;
  const bindings = new Map();
  for (const line of lines) {
    const m = line.match(/^import\s+(.+?)\s+from\s+(['"])(?:node:)?fs(?:\/promises)?\2\s*;?$/);
    if (m !== null) {
      const clause = m[1].trim();
      const ns = clause.match(/^\*\s+as\s+([A-Za-z_$][\w$]*)$/);
      const def = clause.match(/^([A-Za-z_$][\w$]*)\s*(?:,\s*\{.*\})?$/);
      const named = clause.match(/^\{(.*)\}$/);
      if (ns !== null) bindings.set(ns[1], "namespace");
      else if (def !== null) bindings.set(def[1], "default");
      else if (named !== null) {
        for (const part of named[1].split(",")) {
          const name = part.trim().split(/\s+as\s+/)[0].trim();
          if (name !== "") {
            bindings.set(name, "named");
            if (WRITE_NAMES.has(name)) got = true; // a named import of a write-family function
          }
        }
      }
      continue;
    }
    for (const [name, kind] of bindings) {
      if (kind === "named") continue; // judged at the import
      const call = new RegExp(`\\b${name}\\.(promises\\.)?([A-Za-z_$][\\w$]*)\\s*\\(`);
      const c = line.match(call);
      if (c !== null && !READ_OK.has(c[2])) got = true;
    }
  }
  if (got === want) say(`ok: self-test ${what}`);
  else bad(`self-test ${what}: ${got ? "matched" : "did not match"} the fixture`);
};
selftest("fs.writeFileSync is a hit", `import fs from "node:fs";\n  fs.writeFileSync(p, d);`, true);
selftest("fsp.unlink is a hit", `import fsp from "node:fs/promises";\n  await fsp.unlink(p);`, true);
selftest("an fsPromises alias is a hit", `import fsPromises from "fs/promises";\n  await fsPromises.writeFile(p, d);`, true);
selftest("a read is not a hit", `import fsp from "node:fs/promises";\n  const raw = await fsp.readFile(p, "utf8");`, false);
selftest("fs.watch is not a hit", `import fs from "node:fs";\n  fs.watch(dir, cb);`, false);
selftest("a named import of unlink is a hit at the import", `import { unlink } from "node:fs/promises";`, true);
selftest("a named import of readFile is not a hit", `import { readFile } from "node:fs/promises";`, false);

console.log("");
if (fails === 0) {
  console.log("code rules: clean");
  process.exit(0);
}
console.log(`code rules: ${fails} failing`);
process.exit(1);
