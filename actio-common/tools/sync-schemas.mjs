// Keeps the schema copies of actio-py and actio-go identical to the only source, ../doc/schemas, which is
// never written. The copies exist because go:embed refuses symbolic links (Go needs real files) and the py
// package reads its schemas as package data. actio-ts regenerates its copy with `npm run gen`.
// Each implementation's own drift check fails when its copy differs, so that check proves the copies identical.
import fs from "node:fs";
import path from "node:path";
import { spawnSync } from "node:child_process";

const check = process.argv.includes("--check");
const repo = path.resolve(import.meta.dirname, "..", "..");
const src = path.join(repo, "doc", "schemas");
const targets = [path.join(repo, "actio-py", "src", "actio", "schemas"), path.join(repo, "actio-go", "internal", "schema")];
const isSchema = (f) => f.endsWith(".schema.json");
const sources = fs.readdirSync(src).filter(isSchema).sort();
let changes = 0;

for (const dir of targets) {
  const rel = (f) => path.relative(repo, path.join(dir, f));
  for (const f of sources) {
    const to = path.join(dir, f);
    const from = fs.readFileSync(path.join(src, f));
    if (fs.existsSync(to) && from.equals(fs.readFileSync(to))) continue;
    changes++;
    if (check) console.log(`would update ${rel(f)}`);
    else {
      fs.copyFileSync(path.join(src, f), to);
      console.log(`updated ${rel(f)}`);
    }
  }
  for (const f of fs.readdirSync(dir).filter(isSchema).sort()) {
    if (sources.includes(f)) continue;
    changes++;
    console.log(`stale ${rel(f)}`);
  }
}
if (changes === 0) console.log("schemas: in sync");

const actio = path.join(repo, "actio-ts");
// The same command as actio-ts's `npm run gen` / `gen:check`, run with the Node that runs this tool
// (a plain `npm` on PATH may not be Node's).
const genArgs = ["--import", "tsx", "scripts/gen-schemas.ts", ...(check ? ["--check"] : [])];
const gen = spawnSync(process.execPath, genArgs, { cwd: actio, stdio: "inherit", timeout: 120000 });
if (gen.error || gen.status !== 0) {
  console.error(`actio-ts schema generation${check ? " check" : ""} failed: ${gen.error ? gen.error.message : `exit ${gen.status}`}`);
  process.exit(1);
}
process.exit(check && changes > 0 ? 1 : 0);
