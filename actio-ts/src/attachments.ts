// D-25 attachment helpers, shared by the requestor (I2/I4, A1) and the receiver (H1, I5):
// the containment rule (C1), name resolution, item → bytes (I1), and the copy helper (A8).
import fsp from "node:fs/promises";
import path from "node:path";
import { copyFile, makeDir } from "./io.js";
import type { AttachmentItem, AttachmentsCallback } from "./types.js";

/** C1: the one containment rule (used by I2, H1 and A1). Split on `/`; refuse an empty, `.` or
 * `..` segment, and a name that contains `\` (a separator on Windows) or a NUL. Returns a reason
 * when the name is refused, `undefined` when it passes. */
export function attachmentNameError(name: string): string | undefined {
  if (name === "") return "the name is empty";
  if (name.includes("\0")) return "the name contains a NUL character";
  if (name.includes("\\")) return "the name contains a backslash";
  for (const segment of name.split("/")) {
    if (segment === "") return "the name has an empty segment";
    if (segment === "." || segment === "..") return `the name has a "${segment}" segment`;
  }
  return undefined;
}

/** C1: true when the name may be used as a path inside `forum`. */
export function isSafeAttachmentName(name: string): boolean {
  return attachmentNameError(name) === undefined;
}

/** C1: resolve an accepted name inside `forum` (the name's `/` become the OS separator). */
export function resolveAttachment(forum: string, name: string): string {
  return path.join(forum, ...name.split("/"));
}

/** I1: the name of one item; a local file defaults to its basename. */
export function attachmentNameOf(item: AttachmentItem): string {
  if (typeof item === "string") return path.basename(item);
  if ("data" in item) return item.name;
  return item.name ?? path.basename(item.path);
}

/** I1: the bytes of one item — a local file is read, a generator is called exactly once and must
 * return bytes. Throws (without writing anything) when a path names no file, a generator throws or
 * rejects, or it returns something that is not bytes. When `signal` is given, an abort rejects the
 * read: a call cancelled while a generator waits is refused like any other I4 failure. */
export async function attachmentDataOf(item: AttachmentItem, signal?: AbortSignal): Promise<Uint8Array> {
  if (signal?.aborted) {
    throw new Error("the request was cancelled while its attachments were being written");
  }
  const dataPromise = (async (): Promise<Uint8Array> => {
    if (typeof item === "string") return fsp.readFile(item);
    if ("data" in item) {
      const data = typeof item.data === "function" ? await item.data() : item.data;
      if (!(data instanceof Uint8Array)) {
        throw new Error(`attachment "${item.name}": the generator did not return bytes`);
      }
      return data;
    }
    return fsp.readFile(item.path);
  })();
  if (signal === undefined) return dataPromise;
  return new Promise<Uint8Array>((resolve, reject) => {
    const onAbort = (): void => {
      reject(new Error("the request was cancelled while its attachments were being written"));
    };
    signal.addEventListener("abort", onAbort, { once: true });
    dataPromise.then(
      (v) => {
        signal.removeEventListener("abort", onAbort);
        resolve(v);
      },
      (e) => {
        signal.removeEventListener("abort", onAbort);
        reject(e);
      },
    );
  });
}

/** A8: a ready callback that copies each attachment, atomically, to `<dir>/<rid>/<name>`, creating
 * the folders. It tries every file, then throws one error naming the files it could not copy. The
 * library never deletes the copies. */
export function copyAttachmentsTo(dir: string): AttachmentsCallback {
  return async (paths, info) => {
    const failed: string[] = [];
    for (let i = 0; i < paths.length; i++) {
      const name = info.names[i]!;
      const target = path.join(dir, info.rid, ...name.split("/"));
      try {
        await makeDir(path.dirname(target));
        await copyFile(paths[i]!, target, path.dirname(target)); // temp + rename, same folder
      } catch {
        failed.push(name);
      }
    }
    if (failed.length > 0) {
      throw new Error(`copyAttachmentsTo: could not copy ${failed.length} attachment(s): ${failed.join(", ")}`);
    }
  };
}