// D-25 (I1/I2/A8): the shared attachment helpers — the containment rule, item → name/bytes,
// and the `copyAttachmentsTo` callback.
import assert from "node:assert/strict";
import fsp from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { test } from "node:test";
import {
  attachmentDataOf,
  attachmentNameError,
  attachmentNameOf,
  copyAttachmentsTo,
  isSafeAttachmentName,
  resolveAttachment,
} from "../../src/attachments.js";

// --- C1: the containment rule ---------------------------------------------------------------

test("the containment rule: the accepted names", () => {
  for (const name of ["a.txt", "art/payload.bin", "deep/nested/dir/file.bin", "a-b_c.d"]) {
    assert.equal(attachmentNameError(name), undefined, name);
    assert.equal(isSafeAttachmentName(name), true, name);
  }
});

test("the containment rule: the refused names", () => {
  const refused: Array<[string, string]> = [
    ["", "empty"],
    ["..", "dot-dot"],
    [".", "dot"],
    ["../x", "up one"],
    ["a/../../x", "up two"],
    ["/x", "absolute"],
    ["a//b", "empty middle segment"],
    ["a/", "trailing slash"],
    ["/", "lone slash"],
    ["a/./b", "dot segment"],
    ["a\\b", "backslash"],
    ["a\\b\\c", "backslashes"],
    ["a\0b", "NUL"],
  ];
  for (const [name, label] of refused) {
    assert.ok(attachmentNameError(name) !== undefined, `${label}: ${JSON.stringify(name)}`);
    assert.equal(isSafeAttachmentName(name), false, label);
  }
});

test("resolveAttachment joins inside the forum with the OS separator", () => {
  assert.equal(resolveAttachment("/f", "a.txt"), path.join("/f", "a.txt"));
  assert.equal(resolveAttachment("/f", "art/payload.bin"), path.join("/f", "art", "payload.bin"));
});

// --- I1: item → name and item → bytes ---------------------------------------------------------

test("attachmentNameOf: a local file defaults to its basename", () => {
  assert.equal(attachmentNameOf("/some/dir/report.txt"), "report.txt");
  assert.equal(attachmentNameOf({ path: "/some/dir/report.txt" }), "report.txt");
});

test("attachmentNameOf: an explicit name wins over the basename", () => {
  assert.equal(attachmentNameOf({ path: "/some/dir/report.txt", name: "custom.bin" }), "custom.bin");
  assert.equal(attachmentNameOf({ name: "gen.bin", data: new Uint8Array() }), "gen.bin");
});

test("attachmentDataOf: bytes and the two generator forms", async () => {
  const bytes = new TextEncoder().encode("payload");
  assert.deepEqual(await attachmentDataOf({ name: "a", data: bytes }), bytes);
  assert.deepEqual(await attachmentDataOf({ name: "b", data: () => bytes }), bytes);
  const asyncGen = async (): Promise<Uint8Array> => bytes;
  assert.deepEqual(await attachmentDataOf({ name: "c", data: asyncGen }), bytes);
});

test("attachmentDataOf: a local file is read", async () => {
  const dir = await fsp.mkdtemp(path.join(os.tmpdir(), "actio-att-"));
  const p = path.join(dir, "f.txt");
  await fsp.writeFile(p, "file content");
  assert.ok(Buffer.from(await attachmentDataOf(p)).equals(Buffer.from("file content")));
  assert.ok(Buffer.from(await attachmentDataOf({ path: p })).equals(Buffer.from("file content")));
  await fsp.rm(dir, { recursive: true, force: true });
});

test("attachmentDataOf: a missing file, a throwing generator, and a non-bytes result all throw", async () => {
  await assert.rejects(attachmentDataOf("/nonexistent/none.txt"));
  await assert.rejects(attachmentDataOf({ path: "/nonexistent/none.txt", name: "x" }));
  await assert.rejects(attachmentDataOf({ name: "t", data: () => { throw new Error("gen failed"); } }));
  const asyncFail = async (): Promise<Uint8Array> => {
    throw new Error("async gen failed");
  };
  await assert.rejects(attachmentDataOf({ name: "t", data: asyncFail }));
  await assert.rejects(attachmentDataOf({ name: "s", data: "not bytes" as unknown as Uint8Array }), /did not return bytes/);
});

// --- A8: copyAttachmentsTo ---------------------------------------------------------------------

test("copyAttachmentsTo: copies to <dir>/<rid>/<name>, creating nested folders", async () => {
  const dir = await fsp.mkdtemp(path.join(os.tmpdir(), "actio-cp-"));
  const srcA = path.join(dir, "a.bin");
  const srcB = path.join(dir, "b.bin");
  await fsp.writeFile(srcA, "A");
  await fsp.writeFile(srcB, "B");
  const callback = copyAttachmentsTo(path.join(dir, "copies"));
  await callback([srcA, srcB], { rid: "RID1", names: ["a.bin", "sub/b.bin"], signal: new AbortController().signal });
  assert.equal(await fsp.readFile(path.join(dir, "copies", "RID1", "a.bin"), "utf8"), "A");
  assert.equal(await fsp.readFile(path.join(dir, "copies", "RID1", "sub", "b.bin"), "utf8"), "B");
  await fsp.rm(dir, { recursive: true, force: true });
});

test("copyAttachmentsTo: tries every file, then throws one error naming the failures", async () => {
  const dir = await fsp.mkdtemp(path.join(os.tmpdir(), "actio-cp-"));
  const ok = path.join(dir, "ok.bin");
  await fsp.writeFile(ok, "ok");
  const callback = copyAttachmentsTo(path.join(dir, "copies"));
  const paths = [ok, path.join(dir, "missing-1.bin"), path.join(dir, "missing-2.bin"), ok];
  await assert.rejects(
    Promise.resolve(callback(paths, { rid: "RID2", names: ["ok.bin", "m1.bin", "m2.bin", "dup-ok.bin"], signal: new AbortController().signal })),
    /could not copy 2 attachment\(s\): m1\.bin, m2\.bin/,
  );
  // the copies that could be made are in place (the helper never deletes them)
  assert.equal(await fsp.readFile(path.join(dir, "copies", "RID2", "ok.bin"), "utf8"), "ok");
  assert.equal(await fsp.readFile(path.join(dir, "copies", "RID2", "dup-ok.bin"), "utf8"), "ok");
  await fsp.rm(dir, { recursive: true, force: true });
});

test("copyAttachmentsTo: an empty list copies nothing and resolves", async () => {
  const dir = await fsp.mkdtemp(path.join(os.tmpdir(), "actio-cp-"));
  const callback = copyAttachmentsTo(path.join(dir, "copies"));
  await callback([], { rid: "RID3", names: [], signal: new AbortController().signal });
  await fsp.rm(dir, { recursive: true, force: true });
});
