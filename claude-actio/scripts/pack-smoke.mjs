// pack-smoke.mjs — prove the published artifact is what Claude Code can install and run.
//
// It packs the package, inspects the tarball, installs it into a throwaway directory the way a user does
// (`npm install <tarball>`), and then drives the *installed* server over stdio as an MCP client: initialize,
// `tools/list`, and the agent registration it writes into the actio root. Four things only a pack can show:
// that the tarball carries the runnable `dist/` and not the tests or any local file; that the `bin` entry is
// there and executable; that every import in the published source is declared; and that the server really
// starts, speaks JSON-RPC on stdout and joins the team with the `actio-ts` the registry serves.
//
// Usage: node scripts/pack-smoke.mjs
import { execFileSync, spawn } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

const pkgDir = path.resolve(import.meta.dirname, "..");
const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "claude-actio-pack-smoke-"));

let failures = 0;
let packed; // the tarball `npm pack` writes into the package dir; removed at the end
const check = (ok, what) => {
  console.log(`${ok ? "ok  " : "FAIL"}  ${what}`);
  if (!ok) failures++;
};
// Nested npm calls inherit the parent's npm_* environment: inside `npm publish` (whose prepublishOnly hook
// runs this script) that includes npm_config_dry_run=true, so `npm pack` prints a tarball name but writes no
// file, and `npm install` installs nothing. Children get a clean environment.
const childEnv = Object.fromEntries(Object.entries(process.env).filter(([k]) => !k.startsWith("npm_")));
const npm = (args, cwd) => execFileSync("npm", args, { cwd, env: childEnv, encoding: "utf8" });

try {
  // 1. Pack, and read the file list npm itself computed.
  const packedJson = JSON.parse(npm(["pack", "--json"], pkgDir));
  const tgz = packedJson[0].filename;
  packed = tgz;
  const files = packedJson[0].files.map((f) => f.path).sort();
  check(/\.tgz$/.test(tgz), `packed ${tgz}`);

  // 2. The allowlist: the server and its source, the docs and the license — and nothing else.
  for (const wanted of ["dist/server.js", "dist/config.js", "dist/service.js", "dist/team.js", "src/server.ts", "README.md", "CHANGELOG.md", "LICENSE", "package.json"]) {
    check(files.includes(wanted), `package/${wanted} published`);
  }
  for (const unwanted of ["test/e2e.test.ts", "test/report.test.ts", "env.sh", ".mcp.json", "examples/try.sh", "claude-code-actio.md", "tsconfig.json", "tsconfig.build.json", "package-lock.json", "orchestra/history"]) {
    check(!files.some((f) => f === unwanted || f.startsWith(`${unwanted}/`)), `package/${unwanted} NOT published`);
  }
  check(files.every((f) => !f.startsWith("dist/test")), "package/dist carries no test output");

  // 3. Install it the way a user does, into an empty directory.
  const app = path.join(tmp, "app");
  fs.mkdirSync(app, { recursive: true });
  npm(["install", path.join(pkgDir, tgz), "--no-audit", "--no-fund", "--loglevel=error"], app);
  const installed = path.join(app, "node_modules", "claude-actio");
  check(fs.existsSync(path.join(installed, "dist", "server.js")), "installed: dist/server.js is there");
  check(fs.readFileSync(path.join(installed, "dist", "server.js"), "utf8").startsWith("#!/usr/bin/env node"), "installed: the entry keeps its shebang");
  const bin = path.join(app, "node_modules", ".bin", "claude-actio");
  check(fs.existsSync(bin), "installed: the claude-actio bin is linked");
  check(!fs.existsSync(path.join(installed, "test")), "installed: no tests");

  // 4. `actio-ts` came from the registry, not from this monorepo: a real directory, at a version the range
  //    admits, and not the sibling checkout.
  const actioTs = path.join(app, "node_modules", "actio-ts");
  const actioPkg = JSON.parse(fs.readFileSync(path.join(actioTs, "package.json"), "utf8"));
  check(!fs.lstatSync(actioTs).isSymbolicLink(), "installed: actio-ts is a real directory (not a link)");
  check(fs.realpathSync(actioTs) !== fs.realpathSync(path.resolve(pkgDir, "..", "actio-ts")), "installed: actio-ts is not the sibling checkout");
  check(/^0\.1\.\d+$/.test(actioPkg.version) && Number(actioPkg.version.split(".")[2]) >= 1, `installed: actio-ts ${actioPkg.version} satisfies ^0.1.1`);
  // The D-26 surface this plugin calls: `report` and `reportWork` on ActioAgent. A missing one would mean an
  // install that runs and reports nothing, which the package must not be able to produce.
  const probe = path.join(app, "probe.mjs"); // inside the consumer tree, so "actio-ts" resolves there
  fs.writeFileSync(probe, 'import { ActioAgent } from "actio-ts";\nconst p = ActioAgent.prototype;\nconsole.log(JSON.stringify({ report: typeof p.report, reportWork: typeof p.reportWork }));\n');
  const api = JSON.parse(execFileSync(process.execPath, [probe], { cwd: app, env: childEnv, encoding: "utf8" }));
  check(api.report === "function" && api.reportWork === "function", `installed: actio-ts carries the activity API (report ${api.report}, reportWork ${api.reportWork})`);

  // 5. Drive the installed server as Claude Code would: a stdio MCP client, a private actio root and a
  //    private config file, so nothing of the user's is read or written.
  const root = path.join(tmp, "actio");
  const cfg = path.join(tmp, "actio.json");
  // Only claude-actio's own keys: an unknown one is a config error and the server stops on purpose.
  fs.writeFileSync(cfg, JSON.stringify({ agentId: "pack-smoke" }));
  const env = { ...childEnv, ACTIO_DIR: root, CLAUDE_ACTIO_CONFIG: cfg };
  const proc = spawn(bin, [], { cwd: app, env, stdio: ["pipe", "pipe", "pipe"] });

  const stdout = [];
  let buffered = "";
  proc.stdout.setEncoding("utf8");
  proc.stdout.on("data", (chunk) => {
    buffered += chunk;
    let nl;
    while ((nl = buffered.indexOf("\n")) !== -1) {
      const line = buffered.slice(0, nl).trim();
      buffered = buffered.slice(nl + 1);
      if (line !== "") stdout.push(line);
    }
  });
  let stderr = "";
  proc.stderr.setEncoding("utf8");
  proc.stderr.on("data", (c) => (stderr += c));

  const send = (msg) => proc.stdin.write(`${JSON.stringify(msg)}\n`);
  const waitFor = async (id, ms = 20_000) => {
    const deadline = Date.now() + ms;
    for (;;) {
      for (const line of stdout) {
        let parsed;
        try {
          parsed = JSON.parse(line);
        } catch {
          return { bad: line };
        }
        if (parsed.id === id) return parsed;
      }
      if (Date.now() > deadline) return undefined;
      if (proc.exitCode !== null) return { exited: proc.exitCode, stderr };
      await new Promise((r) => setTimeout(r, 25));
    }
  };

  send({ jsonrpc: "2.0", id: 1, method: "initialize", params: { protocolVersion: "2024-11-05", capabilities: {}, clientInfo: { name: "pack-smoke", version: "0.0.0" } } });
  const init = await waitFor(1);
  const why = init === undefined ? "no answer" : init.bad !== undefined ? `non-JSON on stdout: ${init.bad.slice(0, 200)}` : init.exited !== undefined ? `exit ${init.exited}: ${String(init.stderr).trim().slice(0, 300)}` : JSON.stringify(init).slice(0, 200);
  check(init !== undefined && init.result?.serverInfo?.name === "actio", `initialize answered by ${init?.result?.serverInfo?.name ?? why}`);
  send({ jsonrpc: "2.0", method: "notifications/initialized" });
  send({ jsonrpc: "2.0", id: 2, method: "tools/list", params: {} });
  const list = await waitFor(2);
  const names = (list?.result?.tools ?? []).map((t) => t.name).sort();
  const wanted = ["actio_call", "actio_info", "actio_list_team", "actio_reply"];
  check(JSON.stringify(names) === JSON.stringify(wanted), `tools/list carries ${names.join(", ") || "nothing"}`);
  check(list?.result?.tools?.every((t) => typeof t.description === "string" && t.inputSchema !== undefined), "every tool carries a description and an input schema");

  // 6. The agent joined the team: its folder, its spec with the prompt capabilities, its status.
  const agentDir = path.join(root, "pack-smoke");
  const spec = JSON.parse(fs.readFileSync(path.join(agentDir, "spec.json"), "utf8"));
  const caps = (spec.capabilities ?? []).map((c) => c.name).sort();
  check(JSON.stringify(caps) === JSON.stringify(["cancel", "prompt", "retrieve"]), `spec.json publishes ${caps.join(", ") || "nothing"}`);
  const status = JSON.parse(fs.readFileSync(path.join(agentDir, "status.json"), "utf8"));
  check(["idle", "busy"].includes(status.status), `status.json says ${status.status}`);
  // The announce lands `announceDelay` after the status write (rule 2), so it is the one to poll for.
  const announce = path.join(root, "nuntium", "pack-smoke.n.json");
  for (let i = 0; i < 100 && !fs.existsSync(announce); i++) await new Promise((r) => setTimeout(r, 50));
  check(fs.existsSync(announce), "the agent announced itself in nuntium");

  // 7. stdout was JSON-RPC only, and closing stdin ends the process cleanly.
  check(stdout.every((l) => { try { JSON.parse(l); return true; } catch { return false; } }), "every stdout line is JSON-RPC");
  const exited = new Promise((r) => proc.on("exit", (code) => r(code)));
  proc.stdin.end();
  const code = await Promise.race([exited, new Promise((r) => setTimeout(() => r("timeout"), 20_000))]);
  check(code === 0, `closing stdin exits the server (code ${code})`);
  if (code === "timeout") proc.kill("SIGKILL");

  // 8. The same, closing stdin *during* startup: a client that gives up early must not leave a process
  //    behind. This is the artifact's own check, because the ordering bug it pins lived in the entry file.
  const early = spawn(bin, [], { cwd: app, env, stdio: ["pipe", "pipe", "pipe"] });
  early.stderr.resume();
  early.stdin.end();
  const earlyCode = await Promise.race([
    new Promise((r) => early.on("exit", (c) => r(c))),
    new Promise((r) => setTimeout(() => r("timeout"), 15_000)),
  ]);
  check(earlyCode === 0, `closing stdin during startup exits the server (code ${earlyCode})`);
  if (earlyCode === "timeout") early.kill("SIGKILL");
} catch (err) {
  check(false, `pack-smoke threw: ${err instanceof Error ? err.message : String(err)}`);
} finally {
  if (packed) fs.rmSync(path.join(pkgDir, packed), { force: true });
  fs.rmSync(tmp, { recursive: true, force: true });
}

if (failures > 0) {
  console.log(`pack-smoke: ${failures} check(s) failed`);
  process.exit(1);
}
console.log("pack-smoke: the tarball is what Claude Code can install and run");
