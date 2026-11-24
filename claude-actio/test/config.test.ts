import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { configPath, loadConfig } from "../src/config.js";

const dir = mkdtempSync(join(tmpdir(), "claude-actio-cfg-"));
const write = (name: string, text: string): string => {
  const f = join(dir, name);
  writeFileSync(f, text);
  return f;
};

test("a missing file, and {}, mean the defaults", () => {
  const defaults = { agentId: "oracle", namespaces: undefined, actioDir: undefined, acceptPrompt: [], acceptCommands: [], callTimeout: 120, reportStatus: true, reportText: false };
  assert.deepEqual(loadConfig(join(dir, "none.json")), { agentId: "oracle", acceptPrompt: [], acceptCommands: [], callTimeout: 120, reportStatus: true, reportText: false });
  assert.deepEqual(loadConfig(write("empty.json", "{}")), defaults);
});

test("every key is read", () => {
  const f = write("all.json", JSON.stringify({ agentId: "oracle-1", namespaces: ["planning"], actioDir: "~/.actio", acceptPrompt: ["orch"], acceptCommands: ["orch", "worker-1"], callTimeout: 30, reportStatus: false, reportText: true }));
  assert.deepEqual(loadConfig(f), { agentId: "oracle-1", namespaces: ["planning"], actioDir: "~/.actio", acceptPrompt: ["orch"], acceptCommands: ["orch", "worker-1"], callTimeout: 30, reportStatus: false, reportText: true });
});

test("an invalid file throws an error that names the file and the first problem", () => {
  const bad: [string, RegExp][] = [
    ["{nope", /bad\.json: /],
    ["[]", /must be a JSON object/],
    ['{"agentid":"x"}', /unknown key "agentid"/],
    ['{"agentId":"has space"}', /"agentId" must match/],
    ['{"acceptPrompt":["ok","no/slash"]}', /"acceptPrompt" must be an array of agent ids/],
    ['{"acceptCommands":"a"}', /"acceptCommands" must be an array of agent ids/],
    ['{"acceptCommands":["ok","no/slash"]}', /"acceptCommands" must be an array of agent ids/],
    ['{"namespaces":"a"}', /"namespaces" must be an array of strings/],
    ['{"callTimeout":0}', /"callTimeout" must be a number/],
    ['{"reportStatus":"yes"}', /"reportStatus" must be a boolean/],
    ['{"reportText":1}', /"reportText" must be a boolean/],
    ['{"reportStatus":true,"reportText":"no"}', /"reportText" must be a boolean/],
  ];
  for (const [text, re] of bad) assert.throws(() => loadConfig(write("bad.json", text)), re, text);
});

test("the path: CLAUDE_ACTIO_CONFIG, else the Claude config dir", () => {
  assert.equal(configPath({ CLAUDE_ACTIO_CONFIG: "/x/a.json" }), "/x/a.json");
  assert.equal(configPath({ CLAUDE_CONFIG_DIR: "/c" }), "/c/actio.json");
  assert.match(configPath({}), /\/\.claude\/actio\.json$/);
});

test("cleanup", () => rmSync(dir, { recursive: true, force: true }));
