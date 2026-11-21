// Tests of the shared test helpers that the suite relies on to fail loudly.
import assert from "node:assert/strict";
import { test } from "node:test";
import { makeRoot, recordInbox, waitFor } from "../helpers/index.js";

test("waitFor throws on timeout", async () => {
  await assert.rejects(waitFor(() => false, 80, 10), /waitFor: timeout/);
});

test("recordInbox records appear/disappear in order", async (t) => {
  const fsp = await import("node:fs/promises");
  const root = await makeRoot(t);
  const dir = `${root}/inbox`;
  await fsp.mkdir(dir, { recursive: true });
  const recorder = recordInbox(dir);
  t.after(() => recorder.stop());
  await fsp.writeFile(`${dir}/a.json`, JSON.stringify({ a: 1 }));
  await waitFor(() => recorder.events().length >= 1, 2_000);
  await fsp.rm(`${dir}/a.json`);
  await waitFor(() => recorder.events().length >= 2, 2_000);
  const events = recorder.events();
  assert.deepEqual(
    events.map((e) => [e.name, e.kind]),
    [
      ["a.json", "appeared"],
      ["a.json", "disappeared"],
    ],
  );
});
