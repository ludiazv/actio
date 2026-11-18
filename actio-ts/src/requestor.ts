// Requestor: lane B — write request/command, watch the destination inbox (D-18),
// cancellation (B4), confirmation (B3 with the D-13 guard), attachment items (D-25: B1 to
// `forum/<rid>.req/`, the response-attachments callback before the confirmation, B5 cleanup),
// abandon (D-6).
import path from "node:path";
import { stat } from "node:fs/promises";
import { logEvent, outreqEvent } from "./diarium.js";
import { exists, readJson, remove, writeBytesAtomic, writeJsonAtomic } from "./io.js";
import { attachmentDataOf, attachmentNameError, attachmentNameOf, isSafeAttachmentName, resolveAttachment } from "./attachments.js";
import { nonce, sleep, toIso, ulid } from "./util.js";
import { watchDir } from "./watch.js";
import { sameHeader, validateCancellation, validateConfirmation, validateRequest, validateResponse } from "./validate.js";
import { ActioCallError } from "./types.js";
import type {
  CancellationFile,
  ConfirmationFile,
  Exchange,
  RequestBody,
  RequestFile,
  ResponseBody,
  ResponseFile,
} from "./generated/types.js";
import type {
  AgentContext,
  AgentId,
  AttachmentItem,
  AttachmentsCallback,
  OutreqFinalStatus,
  RequestOptions,
  RequestOutcome,
} from "./types.js";

/** A3: the deadline of the attachments callback fires at `response.ts + confirmTimeout − this
 * margin` — a named constant, not a config key. Past `response.ts + confirmTimeout` the receiver
 * archives and deletes the files even unconfirmed, so the margin is only a warning. */
export const ATTACHMENTS_DEADLINE_MARGIN_MS = 15_000;

/** The maximum delay setTimeout accepts (32-bit signed ms ≈ 24.8 days); a deadline beyond it is
 * clamped — the stop path fires the signal in any case. */
const MAX_TIMER_DELAY_MS = 2_147_483_647;

/** Requestor callbacks into the ActioAgent. */
export interface RequestorHooks {
  /** Watch error on a destination inbox (D-22): every outbound exchange there is abandoned. */
  onWatchError(dir: string, err: Error): void;
  /** A busy/idle-relevant exchange state changed (D-8). */
  onStateChange(): void;
}

/** Internal state of one outbound exchange in B2. */
interface Outbound {
  rid: string;
  dst: AgentId;
  name: string;
  req: RequestFile;
  can: CancellationFile | null;
  res: ResponseFile | null;
  responseBody: ResponseBody | undefined;
  /** The request attachments this exchange owns, as forum-relative `<rid>.req/<name>` (C2). */
  attachments: string[];
  /** The forum-relative names the captured response listed, in order (A7). */
  responseAttachments: string[];
  cancelled: boolean;
  done: boolean;
  resolve: (outcome: RequestOutcome) => void;
  timeoutTimer?: ReturnType<typeof setTimeout>;
  cancelWaitTimer?: ReturnType<typeof setTimeout>;
  signal: AbortSignal | undefined;
  abortHandler: (() => void) | undefined;
  /** A1: the per-request attachments callback. */
  onAttachments: AttachmentsCallback | undefined;
  /** A4: the callback's error message, when it had one. */
  attachmentsError: string | undefined;
  /** A3/A6: the deadline of the running attachments callback (fired by `stop()`, A6). */
  deadlineController: AbortController | undefined;
  deadlineTimer: ReturnType<typeof setTimeout> | undefined;
  /** R4-1: the stop abandoned this exchange while its completion was in flight; the late return
   * of the callback is ignored (no diarium line, no confirmation). Set by the stop paths BEFORE
   * their first await, so a callback that returns while the abandon is in flight sees it. */
  stoppedOut: boolean;
  /** Rework-2: `complete()` passed its post-callback check and owns the exchange to the end
   * (the D-13 guard, the `outreq` line, the confirmation, the C2 cleanup, and `finish()` with its
   * own final status). Set synchronously, in the same tick as the check; the stop never takes an
   * exchange that is `committed`. */
  committed: boolean;
  /** Rework-2: the in-flight `complete()` promise (kept so `stop()` can await committed
   * completions). */
  completing: Promise<void> | undefined;
}

/** One watcher per destination inbox (D-18), reference-counted by outstanding rids. */
interface DstWatcher {
  dir: string;
  refs: number;
  handle: { close(): void };
}

/** The requestor side of one agent: issues requests and commands to other agents. */
export class Requestor {
  private readonly exchanges = new Map<string, Outbound>();
  private readonly watchers = new Map<AgentId, DstWatcher>();
  /** The exchanges whose `complete()` is in flight (the attachments callback runs inside it, A5);
   * they are no longer in `exchanges`, so `stop()` reaches them through this set (A6). */
  private readonly completingEx = new Set<Outbound>();
  /** R4-1: set before the stop's firing loop; a callback started after this point gets a signal
   * that is already fired. Fresh per run (the requestor is rebuilt at every `start()`). */
  private stopped = false;
  /** D-11 ignore dedup: one log per (path, mtime). */
  private readonly ignoredSeen = new Set<string>();

  constructor(private readonly ctx: AgentContext, private readonly hooks: RequestorHooks) {}

  /** Feeds one file event of the OWN inbox (self-calls share the receiver's watcher). */
  notifyFile(folder: string, name: string): void {
    if (folder !== this.ctx.folders.inbox) return;
    if (!name.endsWith(".res.json")) return;
    this.onResponseFile(name.slice(0, -".res.json".length));
  }

  /** Lane B for `type="req"`: write, wait (B2), cancel on timeout/signal (B4), confirm (B3). */
  async request(dst: AgentId, name: string, params: unknown, options: RequestOptions): Promise<RequestOutcome> {
    // R4-14: the requestor is the refusal point (NOT the agent — D-9 step 2 keeps this open
    // during the grace so a handler may still issue a request). `stopped` is set at step 4
    // (`requestor.stop()`), so this refuses from step 4 on — before a byte is written.
    if (this.stopped) {
      throw new ActioCallError(dst, name, "the agent is stopping");
    }
    const { rid, req } = await this.beginOutbound(dst, name, params, "req", options.timeout ?? 0, options.attachments ?? [], options.signal);
    const ex: Outbound = {
      rid,
      dst,
      name,
      req,
      can: null,
      res: null,
      responseBody: undefined,
      attachments: (req.request as RequestBody).attachments,
      responseAttachments: [],
      cancelled: false,
      done: false,
      resolve: () => undefined,
      signal: options.signal,
      abortHandler: undefined,
      onAttachments: options.onAttachments,
      attachmentsError: undefined,
      deadlineController: undefined,
      deadlineTimer: undefined,
      stoppedOut: false,
      committed: false,
      completing: undefined,
    };
    const promise = new Promise<RequestOutcome>((resolve) => {
      ex.resolve = resolve;
    });
    // R4-14: the stop may have started while the items were being written (e.g. a slow generator):
    // the envelope now exists, but the agent is stopping — end the exchange through the abandon
    // path (`outreq` abandoned, the C2 cleanup, the call resolves `abandoned`) WITHOUT registering
    // it in `exchanges` or a watcher, so the stop's loops never see it.
    if (this.stopped) {
      void this.abandon(ex);
      return promise;
    }
    this.exchanges.set(rid, ex);
    if (this.exchanges.size === 1) this.hooks.onStateChange();
    this.acquireWatcher(dst);
    if ((options.timeout ?? 0) > 0) {
      ex.timeoutTimer = setTimeout(() => this.giveUp(rid), (options.timeout ?? 0) * 1000);
    }
    if (options.signal) {
      if (options.signal.aborted) {
        this.giveUp(rid);
      } else {
        const handler = () => this.giveUp(rid);
        ex.abortHandler = handler;
        options.signal.addEventListener("abort", handler, { once: true });
      }
    }
    return promise;
  }

  /** Lane B for `type="cmd"`: write the command; `outreq` "sent" right after (B1).
   * R4-16: the same refusal as `request()` — from step 4 (`requestor.stop()`) on, no new commands.
   * A command whose envelope write was already running when the stop began is left alone: it keeps
   * its envelope and its `outreq` sent line, because the peer may already be processing it. */
  async command(dst: AgentId, name: string, params: unknown): Promise<string> {
    // R4-16: refuse before a byte is written, once the stop has stopped the requestor (step 4).
    if (this.stopped) {
      throw new ActioCallError(dst, name, "the agent is stopping");
    }
    const { rid, req } = await this.beginOutbound(dst, name, params, "cmd", 0, []);
    // The diarium is the durable record — append it first, then the live signal (same order at all four outreq points).
    await this.ctx.appendDiarium(outreqEvent(this.ctx.id, this.ctx.now(), "sent", this.exchangeData("sent", req, null, null, null)));
    this.ctx.emit({ event: "outreq", rid, finalStatus: "sent" });
    return rid;
  }

  /** Explicit cancellation of an ongoing outbound request (writes `<rid>.can.json`, B4). */
  async cancel(rid: string): Promise<void> {
    const ex = this.exchanges.get(rid);
    if (!ex || ex.done || ex.cancelled || ex.res !== null) return;
    await this.writeCancellation(ex);
  }

  /** Abandons every outbound exchange in B2 (agent stop, D-9). A6: the deadline signal of every
   * running attachments callback is fired first, and the in-flight completions get `stopGrace`.
   * One owner per exchange, decided once (rework 2): a `complete()` whose callback returned sets
   * `ex.committed` and owns the exchange to the end — the stop takes only what nobody owns
   * (neither `done` nor `committed`) and abandons it the way an outstanding request ends at stop
   * (`outreq` `abandoned`, the C2 cleanup, no confirmation, the call resolves `abandoned` keeping
   * the captured response and attachments). A callback that overruns the bound is abandoned with
   * the exchange, and its late return is ignored. `stop()` then runs the **committed-I/O wait**:
   * a committed completion has no user code left, only file I/O, so it is awaited to the end —
   * after `stop()` returns, the stopped agent writes nothing more. */
  async stop(): Promise<void> {
    this.stopped = true; // before the firing loop: a callback started now gets a fired signal
    for (const w of this.watchers.values()) w.handle.close();
    this.watchers.clear();
    for (const ex of [...this.exchanges.values(), ...this.completingEx.values()]) {
      ex.deadlineController?.abort(); // A6: a stop during a callback fires its deadline signal
      if (ex.deadlineTimer !== undefined) clearTimeout(ex.deadlineTimer);
    }
    await Promise.all([...this.exchanges.values()].map((ex) => this.abandon(ex)));
    // A6: wait at most `stopGrace` for the in-flight completions (a callback that overruns the
    // bound is not waited for any longer).
    const deadline = Date.now() + this.ctx.config.stopGrace;
    while (this.completingEx.size > 0 && Date.now() < deadline) await sleep(20);
    // The bound ran out: take only what nobody owns — neither done (it ended on its own) nor
    // committed (complete() owns it to the end).
    for (const ex of [...this.exchanges.values(), ...this.completingEx.values()]) {
      if (!ex.done && !ex.committed) await this.abandonAtStop(ex);
    }
    // The committed-I/O wait: await every committed completion that has not finished yet. Its
    // bound is the file I/O itself (no user code runs in between).
    const committed = [...this.exchanges.values(), ...this.completingEx.values()].filter(
      (ex) => ex.committed && !ex.done,
    );
    for (const ex of committed) {
      await (ex.completing ?? Promise.resolve());
    }
  }

  /** Number of outbound exchanges waiting for a response in B2 (for busy, D-8). */
  outboundCount(): number {
    return this.exchanges.size;
  }

  /** B1: build the envelope, self-validate it (I-2), write the attachment items into
   * `forum/<rid>.req/` FIRST (spec rule 3), then write `<dst inbox>/<rid>.json`. A missing dst
   * folder rejects (fail safe, no crash). An item refusal (I4) removes everything this call wrote
   * — the files and the `<rid>.req/` folder — and rejects, before the envelope is written. */
  private async beginOutbound(
    dst: AgentId,
    name: string,
    params: unknown,
    type: "req" | "cmd",
    timeoutSec: number,
    items: AttachmentItem[],
    signal?: AbortSignal,
  ): Promise<{ rid: string; req: RequestFile }> {
    const now = this.ctx.now();
    const rid = ulid(this.ctx.config.clock);
    const attachments: string[] = [];
    if (type === "req" && items.length > 0) {
      attachments.push(...(await this.writeRequestAttachments(rid, items, signal)));
    }
    const req: RequestFile = {
      rid,
      src: this.ctx.id,
      dst,
      datetime: toIso(now),
      type,
      actio_version: "0.1",
      request: {
        ts: Math.floor(now / 1000),
        nonce: nonce(),
        signature: null,
        name,
        // the schema allows object|null here; the generated type is object-only (cast at the boundary)
        parameters: (params ?? null) as { [k: string]: unknown },
        timeout: timeoutSec,
        attachments,
      },
    };
    const checked = validateRequest(req);
    if (!checked.ok) {
      throw new Error(`requestor: built an invalid request for ${dst}/${name}: ${checked.errors.join("; ")}`);
    }
    await writeJsonAtomic(path.join(this.dstInbox(dst), `${rid}.json`), req, this.ctx.folders.agent);
    return { rid, req };
  }

  /** I4: write every item to `forum/<rid>.req/<name>`, in list order, each atomically. On a
   * refusal (a bad or duplicate name, a missing file, a failing generator, the caller's
   * cancellation) remove every file this call wrote and the `<rid>.req/` folder, then rethrow: the
   * call is refused locally and nothing is left behind. */
  private async writeRequestAttachments(rid: string, items: AttachmentItem[], signal: AbortSignal | undefined): Promise<string[]> {
    const dir = path.join(this.ctx.folders.forum, `${rid}.req`);
    const written: string[] = [];
    const seen = new Set<string>();
    try {
      for (const item of items) {
        if (signal?.aborted) {
          throw new Error("the request was cancelled while its attachments were being written");
        }
        const name = attachmentNameOf(item);
        const why = attachmentNameError(name);
        if (why !== undefined) {
          throw new Error(`attachment name "${name}" is refused: ${why}`);
        }
        if (seen.has(name)) {
          throw new Error(`duplicate attachment name "${name}" in one call`);
        }
        seen.add(name);
        const data = await attachmentDataOf(item, signal); // a generator throws/rejects, or the signal aborts: refused here
        await writeBytesAtomic(resolveAttachment(this.ctx.folders.forum, `${rid}.req/${name}`), data, this.ctx.folders.agent);
        written.push(`${rid}.req/${name}`);
      }
      return written;
    } catch (err) {
      for (const name of written) await remove(resolveAttachment(this.ctx.folders.forum, name)).catch(() => {});
      await remove(dir).catch(() => {});
      throw err;
    }
  }

  /** B2: a `<rid>.res.json` event (dst inbox watcher, or own inbox via `notifyFile`). */
  private onResponseFile(rid: string): void {
    const ex = this.exchanges.get(rid);
    if (!ex || ex.done || ex.res !== null) return;
    void (async () => {
      const full = path.join(this.dstInbox(ex.dst), `${rid}.res.json`);
      const file = await readJson(full);
      if (typeof file !== "object" || file === null) return;
      const checked = validateResponse(file as ResponseFile);
      if (!checked.ok) return; // a broken peer file: stay in B2 until the give-up paths
      if (!sameHeader(checked.value, ex.req)) {
        // D-11: the header differs from the tracked request (except datetime): ignore + log once per (path, mtime)
        await this.ignore(full, "header mismatch (D-11)");
        return; // the exchange stays in B2 — its timers keep running
      }
      if (ex.done || ex.res !== null) return;
      ex.res = checked.value;
      // an encrypted (base64) body cannot be presented as a ResponseBody; the envelope file stays in the inbox
      if (typeof checked.value.response !== "string") {
        ex.responseBody = checked.value.response;
        ex.responseAttachments = checked.value.response.attachments; // A7: what the response listed
      }
      this.clearTimers(ex);
      // capture does NOT release the dst watcher (D-18): it serves the other outstanding rids to the same dst.
      // The release happens exactly once, in finish().
      ex.completing = this.complete(ex, ex.cancelled ? "cancelled" : "confirmed");
    })();
  }

  /** B3 (+D-13) and B5: the attachments callback FIRST (A2, strictly before the confirmation),
   * then the diarium (with the confirmation about to be written), then the confirmation file
   * (skipped if the receiver already archived), then the request-attachment cleanup. One owner per
   * exchange, decided once: after the callback returns, `complete()` checks `ex.done ||
   * ex.stoppedOut` (NOT `this.stopped`) and, if neither is set, commits — from that tick on it owns
   * the exchange to the end, and the stop never takes it. The same check runs BEFORE the callback
   * (R4-12): an exchange that an abandon has already claimed (the stop's first phase, a give-up,
   * a D-22 watch error) ends `abandoned`, so its callback — user code whose work would be
   * discarded — is not run at all. */
  private async complete(ex: Outbound, finalStatus: "confirmed" | "cancelled"): Promise<void> {
    this.completingEx.add(ex);
    try {
      if (ex.done || ex.stoppedOut) return; // R4-12: the exchange was already taken (an abandon
      // claimed it): no user code runs for an exchange that ends abandoned
      await this.runAttachmentsCallback(ex); // A1/A2: no-op when there is no callback, no
      // attachment, or the request was cancelled
      if (ex.done || ex.stoppedOut) return; // the stop took this exchange: write nothing, resolve
      // nothing; the late return is ignored
      ex.committed = true; // one owner, decided once: from this tick on, complete() owns the exchange
      const inbox = this.dstInbox(ex.dst);
      const hasRequestFile = await exists(path.join(inbox, `${ex.rid}.json`)); // D-13 guard
      if (hasRequestFile) {
        const now = this.ctx.now();
        const con: ConfirmationFile = {
          rid: ex.rid,
          src: ex.req.src,
          dst: ex.req.dst,
          datetime: toIso(now),
          type: "req",
          actio_version: ex.req.actio_version,
          confirmation: { ts: Math.floor(now / 1000), nonce: nonce(), signature: null },
        };
        const checked = validateConfirmation(con);
        if (!checked.ok) {
          throw new Error(`requestor: built an invalid confirmation for ${ex.rid}: ${checked.errors.join("; ")}`);
        }
        await this.ctx.appendDiarium(
          outreqEvent(this.ctx.id, this.ctx.now(), finalStatus, this.exchangeData(finalStatus, ex.req, ex.can, ex.res, con)),
        );
        this.ctx.emit({ event: "outreq", rid: ex.rid, finalStatus });
        await writeJsonAtomic(path.join(inbox, `${ex.rid}.con.json`), con, this.ctx.folders.agent);
      } else {
        // the receiver archived: record the final status without the confirmation envelope
        await this.ctx.appendDiarium(
          outreqEvent(this.ctx.id, this.ctx.now(), finalStatus, this.exchangeData(finalStatus, ex.req, ex.can, ex.res, null)),
        );
        this.ctx.emit({ event: "outreq", rid: ex.rid, finalStatus });
      }
      await this.deleteAttachments(ex); // B5
    } catch (err) {
      this.ctx.emit({ event: "log", message: `requestor: completion of ${ex.rid} failed: ${err instanceof Error ? err.message : String(err)}` });
    } finally {
      this.completingEx.delete(ex);
      if (!ex.stoppedOut) this.finish(ex, finalStatus); // the stop's abandon owns the resolve only
      // when it took the exchange (stoppedOut); finish() is idempotent on ex.done
    }
  }

  /** A1/A2/A3/A4: the attachments callback, strictly before the outreq line and the confirmation.
   * Called only when the callback is set, the response lists at least one attachment, and the
   * request was not cancelled. There is no cutoff: the library awaits it however long it takes.
   * Names that break the containment rule are left out (each logged once); a failing callback is
   * logged, recorded in the outcome, and the confirmation goes on as usual. */
  private async runAttachmentsCallback(ex: Outbound): Promise<void> {
    const callback = ex.onAttachments;
    const listed = ex.responseBody?.attachments ?? [];
    if (callback === undefined || listed.length === 0 || ex.cancelled) return;
    const names: string[] = [];
    for (const name of listed) {
      if (isSafeAttachmentName(name)) {
        names.push(name);
      } else {
        this.ctx.emit({
          event: "log",
          message: `requestor: rid ${ex.rid}: response attachment "${name}" is not a path inside the forum; it is not handed to the callback`,
        });
      }
    }
    if (names.length === 0) return;
    const controller = new AbortController();
    if (this.stopped) controller.abort(); // R4-1: a callback started after stop() gets a fired signal
    ex.deadlineController = controller;
    // A3: the deadline fires at `response.ts + confirmTimeout − the margin`, on the agent's clock;
    // when that moment has already passed, it fires at once.
    const deadlineMs = (ex.responseBody!.ts ?? 0) * 1000 + this.ctx.config.confirmTimeout - ATTACHMENTS_DEADLINE_MARGIN_MS;
    if (this.ctx.now() >= deadlineMs) {
      controller.abort();
    } else {
      ex.deadlineTimer = setTimeout(
        () => controller.abort(),
        Math.min(MAX_TIMER_DELAY_MS, Math.max(0, deadlineMs - this.ctx.now())),
      );
    }
    const paths = names.map((n) => resolveAttachment(this.ctx.folders.forum, n));
    try {
      await callback(paths, { rid: ex.rid, names, signal: controller.signal });
    } catch (err) {
      // A4: a callback that throws or rejects never stops the protocol.
      const message = err instanceof Error ? err.message : String(err);
      ex.attachmentsError = message;
      this.ctx.emit({ event: "log", message: `requestor: attachments callback of ${ex.rid} failed: ${message}` });
    } finally {
      if (ex.deadlineTimer !== undefined) clearTimeout(ex.deadlineTimer);
      ex.deadlineTimer = undefined;
      ex.deadlineController = undefined;
    }
  }

  /** R4-1: the stop's bound ran out with this exchange still completing. It ends as an
   * outstanding request ends at stop: `outreq` abandoned, the C2 cleanup of `<rid>.req/`, NO
   * confirmation, the call resolves `abandoned` (keeping the captured response and attachments,
   * A7). `attachmentsError` stays unset: the late return is ignored, not a failure. */
  private async abandonAtStop(ex: Outbound): Promise<void> {
    if (ex.done) return;
    ex.stoppedOut = true;
    try {
      await this.ctx.appendDiarium(
        outreqEvent(this.ctx.id, this.ctx.now(), "abandoned", this.exchangeData("abandoned", ex.req, ex.can, ex.res, null)),
      );
      this.ctx.emit({ event: "outreq", rid: ex.rid, finalStatus: "abandoned" });
      await this.deleteAttachments(ex); // C2
    } catch (err) {
      this.ctx.emit({ event: "log", message: `requestor: abandon at stop of ${ex.rid} failed: ${err instanceof Error ? err.message : String(err)}` });
    } finally {
      this.finish(ex, "abandoned");
    }
  }

  /** D-6/D-22: give up — `outreq` "abandoned", delete the request attachments, resolve. The stop
   * paths set `ex.stoppedOut` BEFORE the first await (the same claim as `abandonAtStop`): a
   * response captured while the abandon is in flight then sees the flag in `complete()`, commits
   * nothing, and the exchange ends once, `abandoned`. */
  private async abandon(ex: Outbound): Promise<void> {
    if (ex.done || ex.res !== null) return;
    ex.stoppedOut = true; // claimed before the first await: a concurrent complete() cannot commit
    try {
      await this.ctx.appendDiarium(
        outreqEvent(this.ctx.id, this.ctx.now(), "abandoned", this.exchangeData("abandoned", ex.req, ex.can, null, null)),
      );
      this.ctx.emit({ event: "outreq", rid: ex.rid, finalStatus: "abandoned" });
      await this.deleteAttachments(ex);
    } catch (err) {
      this.ctx.emit({ event: "log", message: `requestor: abandon of ${ex.rid} failed: ${err instanceof Error ? err.message : String(err)}` });
    } finally {
      this.finish(ex, "abandoned");
    }
  }

  /** D-11: `ignored <path>: <reason>` once per (path, mtime) — the receiver's `ignore()` pattern. */
  private async ignore(full: string, reason: string): Promise<void> {
    let key: string;
    try {
      key = `${full}:${(await stat(full)).mtimeMs}`;
    } catch {
      return; // vanished: nothing to ignore
    }
    if (this.ignoredSeen.has(key)) return;
    this.ignoredSeen.add(key);
    const message = `ignored ${full}: ${reason}`;
    this.ctx.emit({ event: "log", message });
    await this.ctx.appendDiarium(logEvent(this.ctx.id, this.ctx.now(), message));
  }

  /** B4: write `<rid>.can.json` (fresh datetime), then wait for the cancellation response up to
   * `cancelWaitTimeout` before abandoning (D-6). */
  private async writeCancellation(ex: Outbound): Promise<void> {
    const now = this.ctx.now();
    const can: CancellationFile = {
      rid: ex.rid,
      src: ex.req.src,
      dst: ex.req.dst,
      datetime: toIso(now),
      type: "req",
      actio_version: ex.req.actio_version,
      cancellation: { ts: Math.floor(now / 1000), nonce: nonce(), signature: null, name: ex.name, force: false },
    };
    const checked = validateCancellation(can);
    if (!checked.ok) {
      throw new Error(`requestor: built an invalid cancellation for ${ex.rid}: ${checked.errors.join("; ")}`);
    }
    ex.cancelled = true;
    ex.can = can;
    ex.cancelWaitTimer = setTimeout(() => void this.abandon(ex), this.ctx.config.cancelWaitTimeout);
    await writeJsonAtomic(path.join(this.dstInbox(ex.dst), `${ex.rid}.can.json`), can, this.ctx.folders.agent);
  }

  /** Timeout/signal give-up (D-6): B4, then the bounded wait for the cancellation response. */
  private giveUp(rid: string): void {
    const ex = this.exchanges.get(rid);
    if (!ex || ex.done || ex.cancelled || ex.res !== null) return;
    void this.writeCancellation(ex);
  }

  /** Resolves the exchange exactly once and updates the busy-relevant state (D-8). */
  private finish(ex: Outbound, finalStatus: "confirmed" | "cancelled" | "abandoned"): void {
    if (ex.done) return;
    ex.done = true;
    this.clearTimers(ex);
    this.releaseWatcher(ex.dst);
    this.exchanges.delete(ex.rid);
    if (this.exchanges.size === 0) this.hooks.onStateChange();
    ex.resolve({
      finalStatus,
      response: ex.responseBody,
      attachments: ex.responseAttachments, // A7: what the captured response listed ([] when none)
      attachmentsError: ex.attachmentsError,
    });
  }

  /** C2: delete the request items and then the `<rid>.req/` folder; a file or folder that is
   * already gone is not an error. A cancellation (B4) deletes nothing — only `B5` and the give-up
   * path (`abandon`) call this. */
  private async deleteAttachments(ex: Outbound): Promise<void> {
    for (const name of ex.attachments) {
      await remove(resolveAttachment(this.ctx.folders.forum, name));
    }
    if (ex.attachments.length > 0) {
      await remove(path.join(this.ctx.folders.forum, `${ex.rid}.req`));
    }
    ex.attachments = [];
  }

  private clearTimers(ex: Outbound): void {
    if (ex.timeoutTimer !== undefined) clearTimeout(ex.timeoutTimer);
    if (ex.cancelWaitTimer !== undefined) clearTimeout(ex.cancelWaitTimer);
    ex.timeoutTimer = undefined;
    ex.cancelWaitTimer = undefined;
    if (ex.signal && ex.abortHandler) ex.signal.removeEventListener("abort", ex.abortHandler);
    ex.abortHandler = undefined;
  }

  private exchangeData(
    finalStatus: OutreqFinalStatus,
    req: RequestFile,
    can: CancellationFile | null,
    res: ResponseFile | null,
    con: ConfirmationFile | null,
  ): Exchange {
    return { final_status: finalStatus, req, can, res, con };
  }

  private dstInbox(dst: AgentId): string {
    return path.join(this.ctx.folders.root, dst, "inbox");
  }

  /** D-18: one watcher per destination inbox, refcounted by outstanding rids; removed at 0.
   * Self-calls are not watched here: the receiver's own-inbox watcher feeds `notifyFile`. */
  private acquireWatcher(dst: AgentId): void {
    if (dst === this.ctx.id) return;
    const dir = this.dstInbox(dst);
    let w = this.watchers.get(dst);
    if (w === undefined) {
      w = {
        dir,
        refs: 0,
        handle: watchDir(
          dir,
          (name) => {
            if (name.endsWith(".res.json")) this.onResponseFile(name.slice(0, -".res.json".length));
          },
          (err) => this.onWatchError(dst, dir, err),
        ),
      };
      this.watchers.set(dst, w);
    }
    w.refs++;
  }

  private releaseWatcher(dst: AgentId): void {
    const w = this.watchers.get(dst);
    if (w === undefined) return;
    w.refs--;
    if (w.refs <= 0) {
      w.handle.close();
      this.watchers.delete(dst);
    }
  }

  /** D-22: a dst-inbox watch error abandons every outbound exchange to that destination. */
  private onWatchError(dst: AgentId, dir: string, err: Error): void {
    const w = this.watchers.get(dst);
    if (w !== undefined) {
      this.watchers.delete(dst);
      w.handle.close();
    }
    this.hooks.onWatchError(dir, err);
    for (const ex of [...this.exchanges.values()]) {
      if (ex.dst === dst) void this.abandon(ex);
    }
  }
}