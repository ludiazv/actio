// Output lines, summary, and the run record (runs/<UTC timestamp>.json).
import fs from "node:fs";
import path from "node:path";
import { COMMON } from "./adapters.mjs";

export const cellLine = (c) => `${c.status} ${c.scenario} ${c.requestor}→${c.receiver} ${c.seconds.toFixed(1)}s`;

export function printCell(c) {
  console.log(cellLine(c));
  if (c.status === "FAIL" || c.status === "SKIP") {
    const text = c.status === "FAIL" ? `${c.failedStep}: ${c.message}` : c.message;
    for (const l of String(text).split("\n")) console.log(`    ${l}`);
    if (c.root) console.log(`    kept: ${c.root}`);
  } else if (c.root) console.log(`    kept: ${c.root}`);
}

export function summary(cells) {
  const n = (s) => cells.filter((c) => c.status === s).length;
  return { total: cells.length, pass: n("PASS"), fail: n("FAIL"), skip: n("SKIP") };
}

export function writeRecord({ startedAt, args, records, cells, secondsTotal }) {
  const stamp = startedAt.toISOString().replace(/[:.]/g, "-");
  const impls = {};
  for (const [impl, rec] of Object.entries(records)) {
    impls[impl] = { ...rec, cells: cells.filter((c) => c.requestor === impl || c.receiver === impl).map(shape) };
  }
  const doc = {
    startedAt: startedAt.toISOString(), seconds: Number(secondsTotal.toFixed(1)),
    node: process.version, args, summary: summary(cells), impls,
    cells: cells.map(shape),
  };
  const dir = path.join(COMMON, "runs");
  fs.mkdirSync(dir, { recursive: true });
  const file = path.join(dir, `${stamp}.json`);
  fs.writeFileSync(file, JSON.stringify(doc, null, 2) + "\n");
  return file;
}
const shape = (c) => ({
  scenario: c.scenario, requestor: c.requestor, receiver: c.receiver, status: c.status, seconds: Number(c.seconds.toFixed(1)),
  ...(c.status === "FAIL" ? { failedStep: c.failedStep, message: c.message } : {}),
  ...(c.status === "SKIP" ? { reason: c.message } : {}),
});
