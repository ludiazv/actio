// Shared test helpers: temp .actio roots, fake clock, fast config, inbox recorder, waitFor.
import fs from "node:fs";
import fsp from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { after, type TestContext } from "node:test";
import { sleep } from "../../src/util.js";
import type { ActioConfig } from "../../src/types.js";

/** Creates a temp `.actio` root and records it; the removal happens at the file's end.
 *
 * A root removed while one of the test's agents still had a write in flight comes back: the
 * write's rename lands after the removal and recreates the folder, and the temp dir fills one
 * folder per run while nothing else in the suite notices. So the file-level `after` removes every
 * root the file created (after every test's hooks) and then proves their absence over a window
 * longer than the file's longest declared write delay (`settleMs`, default 250 ms): a write that
 * was in flight at the removal lands within it, and a root that still exists then fails the file.
 * Only the paths this helper created are judged: the other processes' folders in the shared temp
 * dir (the suites run in parallel) are nobody's business. */
const roots: { path: string; test: string; settleMs: number }[] = [];

after(
  async () => {
    for (const root of roots) await fsp.rm(root.path, { recursive: true, force: true });
    // The window always elapses: absence now is not absence in 80 ms, when a write that was in
    // flight at the removal lands. It is longer than the file's longest declared write delay, so
    // a slow write cannot land after the proof.
    const settleMs = Math.max(250, ...roots.map((r) => r.settleMs)) + 100;
    const end = Date.now() + settleMs;
    let present: string[] = [];
    for (;;) {
      present = [];
      for (const root of roots) {
        try {
          await fsp.stat(root.path);
          present.push(`${root.path} (test: ${root.test})`);
        } catch {
          // ENOENT: gone, as a cleaned-up root must be
        }
      }
      if (Date.now() > end) break;
      await sleep(25);
    }
    if (present.length > 0) {
      throw new Error(`a test left its root in the temp dir: ${present.join(", ")}`);
    }
  },
  { timeout: 30_000 },
);

export async function makeRoot(t: TestContext, over: { settleMs?: number } = {}): Promise<string> {
  const root = await fsp.mkdtemp(path.join(os.tmpdir(), ".actio-test-"));
  roots.push({ path: root, test: t.name ?? "unnamed", settleMs: over.settleMs ?? 0 });
  return root;
}

/** Fake clock for tests: callable (`clock()`), moved only by advance/set (never the wall clock). */
export function fakeClock(startMs = 1_700_000_000_000): { (): number; advance(ms: number): void; set(ms: number): void } {
  let current = startMs;
  const clock = () => current;
  return Object.assign(clock, {
    advance: (ms: number) => {
      current += ms;
    },
    set: (ms: number) => {
      current = ms;
    },
  });
}

/** Config with shrunk timers for tests; `overrides` win over the fast defaults. */
export function fastConfig(root: string, clock: () => number, overrides?: Partial<ActioConfig>): ActioConfig {
  return {
    root,
    sync: "none",
    heartbeatInterval: 200,
    confirmTimeout: 1_000,
    cancelWaitTimeout: 1_000,
    announceDelay: 10,
    nuntiumDebounce: 50,
    stopGrace: 1_000,
    reportDebounce: 50, // D-26: a report publish per 50 ms; tests raise it when they measure the window
    clock,
    ...overrides,
  };
}

export interface InboxEvent {
  name: string;
  kind: "appeared" | "disappeared";
}

/**
 * Records the order in which files appear in and disappear from `dir` (snapshots). Armed with an
 * initial readdir (present files count as appeared); deliberately self-contained (own fs.watch +
 * readdir diff), independent of src/watch.ts, so e2e assertions measure the inbox independently.
 */
export function recordInbox(dir: string): { events(): InboxEvent[]; stop(): void } {
  const events: InboxEvent[] = [];
  let known = new Set<string>();
  let closed = false;
  let scanning = false;
  let dirty = false;

  const scan = async (): Promise<void> => {
    if (scanning) {
      dirty = true;
      return;
    }
    scanning = true;
    try {
      const names = new Set((await fsp.readdir(dir)).filter((n) => !n.startsWith(".")));
      for (const name of names) {
        if (!known.has(name)) {
          known.add(name);
          events.push({ name, kind: "appeared" });
        }
      }
      for (const name of [...known]) {
        if (!names.has(name)) {
          known.delete(name);
          events.push({ name, kind: "disappeared" });
        }
      }
    } catch {
      // folder gone: stop recording (the protocol test asserts what happened before)
      known = new Set();
    } finally {
      scanning = false;
      if (dirty && !closed) {
        dirty = false;
        void scan();
      }
    }
  };

  const watcher = fs.watch(dir, { persistent: false }, () => {
    if (!closed) void scan();
  });
  watcher.on("error", () => {
    closed = true;
  });
  void scan();

  return {
    events: () => [...events],
    stop: () => {
      closed = true;
      watcher.close();
    },
  };
}

/** Polls `predicate` until it returns true; throws `waitFor: timeout` after `timeoutMs`. */
export async function waitFor(predicate: () => boolean | Promise<boolean>, timeoutMs: number, stepMs = 20): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    if (await predicate()) return;
    if (Date.now() > deadline) throw new Error(`waitFor: timeout after ${timeoutMs} ms`);
    await new Promise((resolve) => setTimeout(resolve, stepMs));
  }
}
