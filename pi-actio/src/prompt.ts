// The prompt service: four capabilities offered to the team (D-12…D-17), the queue, and the
// run state. Registered on the actio agent before it starts.
import { randomBytes } from "node:crypto";
import type {
  AgentEndEvent,
  ContextEvent,
  ContextEventResult,
  ExtensionAPI,
  ExtensionContext,
  SessionEntry,
  TurnEndEventResult,
} from "@earendil-works/pi-coding-agent";
import { ActioError, type ActioAgent, type Capability, type CapabilityContext } from "actio-ts";
import type { Activity } from "./activity.js";
import type { History } from "./history.js";

/** The part of the extension API the queue needs; `on` is used for `agent_end`/`agent_settled`. */
export interface PiSurface {
  sendUserMessage: ExtensionAPI["sendUserMessage"];
  on: ExtensionAPI["on"];
}

/** One live prompt: its state, its text while queued/running, its answer when done. */
interface PromptEntry {
  status: "queued" | "running" | "done";
  msg?: string;
  /** The peer that sent it, so the reported `msg` can name it (D-23). */
  src: string;
  /** D-22: the effective `clean_context` flag, kept so a queued prompt is clean when it is sent. */
  clean: boolean;
  answer?: string;
}

/** The `prompt_id` schema (D-12): 8 lower-case hex characters. */
const PID = { type: "string", pattern: "^[0-9a-f]{8}$" };

/** D-22 (A6): what a clean prompt leaves as the summary of everything it cut away. */
const CUT_SUMMARY = "The earlier conversation was cleared for a new prompt.";

export class PromptService {
  private pi: PiSurface;
  private history: History;
  private ctx: ExtensionContext | undefined;
  private entries = new Map<string, PromptEntry>();
  private queue: string[] = [];
  private running = new Set<string>();
  private lastAnswer = "";
  // D-16: a compaction is in flight, or was requested while busy and is deferred.
  private compacting = false;
  private compactPending = false;
  /** D-23: the reported work, when the prompt service is on. */
  private activity: Activity | undefined;
  /** D-22: what an absent `clean_context` means, from `actio.json`. */
  private cleanContext: boolean;
  /** D-22: the pending cut — the entry that was last on the branch when a clean prompt was sent.
   * Set at the send, cleared only by the `turn_end` that writes the boundary. */
  private cut: { mark: string | null } | undefined;

  constructor(pi: PiSurface, history: History, activity?: Activity, cleanContext = true) {
    this.pi = pi;
    this.history = history;
    this.activity = activity;
    this.cleanContext = cleanContext;
    // `agent_end` can fire more than once per settle (retries), so keep the last answer.
    pi.on("agent_end", (event) => {
      this.lastAnswer = PromptService.answerOf(event.messages);
    });
    pi.on("agent_settled", (_event, ctx) => {
      // D-14: every running prompt becomes done with the last agent_end answer
      // (an empty string after an abort).
      for (const id of [...this.running]) {
        const entry = this.entries.get(id);
        if (entry !== undefined) {
          entry.status = "done";
          entry.answer = this.lastAnswer;
        }
      }
      this.running.clear();
      // D-23: the settle ended the running prompts.
      this.publishWork();
      // Then, if idle: a deferred compaction starts before the queue (D-16).
      if (ctx.isIdle()) {
        if (this.compactPending) {
          this.compactPending = false;
          this.startCompaction();
        } else {
          this.sendNext();
        }
      }
      // D-23: a deferred compaction started, or a queued prompt was sent.
      this.publishWork();
    });
    // D-22: the two halves of the cut. `context` filters the run while a cut is pending; the first
    // `turn_end` writes it, and only that `turn_end` clears the pending state.
    pi.on("context", (event) => this.onContext(event));
    pi.on("turn_end", () => this.onTurnEnd());
  }

  /** Registers the four capabilities; `acceptFrom` becomes each `actio.accepts_from` (D-17). */
  register(agent: ActioAgent, acceptFrom: string[]): void {
    const accepts = acceptFrom.length > 0 ? { accepts_from: acceptFrom } : {};
    const prompt: Capability = {
      name: "prompt",
      description: "Send a prompt to this pi agent; returns a prompt_id to poll with retrieve.",
      parameters: {
        type: "object",
        properties: {
          msg_prompt: { type: "string", minLength: 1 },
          asap: { type: "boolean" },
          // D-22: the `default` annotation publishes what an absent `clean_context` means, so a
          // caller reading `info` knows it. The protocol's parameter check ignores `default`.
          clean_context: { type: "boolean", default: this.cleanContext },
        },
        required: ["msg_prompt"],
        additionalProperties: false,
      },
      actio: {
        result: {
          type: "object",
          properties: { prompt_id: PID },
          required: ["prompt_id"],
          additionalProperties: false,
        },
        ...accepts,
      },
    };
    const cancel: Capability = {
      name: "cancel",
      description: "Cancel a queued or running prompt by prompt_id.",
      parameters: {
        type: "object",
        properties: { prompt_id: PID },
        required: ["prompt_id"],
        additionalProperties: false,
      },
      actio: { result: { type: "null" }, ...accepts },
    };
    const retrieve: Capability = {
      name: "retrieve",
      description: "Poll a prompt_id: queued, running, or done (with the answer).",
      parameters: {
        type: "object",
        properties: { prompt_id: PID },
        required: ["prompt_id"],
        additionalProperties: false,
      },
      actio: {
        result: {
          type: "object",
          properties: {
            status: { enum: ["queued", "running", "done"] },
            response: { type: "string" },
          },
          required: ["status"],
          additionalProperties: false,
        },
        ...accepts,
      },
    };
    const compact: Capability = {
      name: "compact",
      description: "Compact this agent's session context.",
      parameters: { type: "object", additionalProperties: false },
      actio: { result: { type: "null" }, ...accepts },
    };
    agent.capability(prompt, (params, ctx) => this.onPrompt(params, ctx));
    agent.capability(cancel, (params, ctx) => this.onCancel(params, ctx));
    agent.capability(retrieve, (params, ctx) => this.onRetrieve(params, ctx));
    agent.capability(compact, (_params, ctx) => this.onCompact(ctx));
  }

  /** Keeps the latest context: `isIdle`, `abort`, `compact` (D-14…D-16). */
  bind(ctx: ExtensionContext): void {
    this.ctx = ctx;
  }

  // -- capability handlers ----------------------------------------------------

  /** D-12 id, D-14 dispatch; returns `{ prompt_id }`. */
  private async onPrompt(params: unknown, ctx: CapabilityContext): Promise<unknown> {
    const p = params as { msg_prompt: string; asap?: boolean; clean_context?: boolean };
    // D-22 (A5): a steered prompt joins a run that is already going, so it cannot start clean. The
    // pair is refused whatever the session's state, before an id is drawn and before anything queues.
    if (p.asap === true && p.clean_context === true) {
      this.history.addPrompt({ src: ctx.src, capability: "prompt", outcome: "error 1001" });
      throw new ActioError(1001, "clean_context cannot be combined with asap");
    }
    // D-22: the parameter wins; an absent one is the config default, which an `asap` prompt does
    // not get: the default applies only to a prompt that can honour it.
    const clean = p.clean_context ?? (p.asap !== true && this.cleanContext);
    const id = this.newId();
    // D-14/D-16: nothing is sent while busy without `deliverAs`, and an `asap` prompt steers
    // only when no compaction is in flight.
    const busy = this.busy();
    let outcome: string;
    if (!busy) {
      this.send(id, p.msg_prompt, ctx.src, clean);
      outcome = "running";
    } else if (p.asap === true && !this.compacting) {
      this.send(id, p.msg_prompt, ctx.src, clean, { deliverAs: "steer" });
      outcome = "running";
    } else {
      this.entries.set(id, { status: "queued", msg: p.msg_prompt, src: ctx.src, clean });
      this.queue.push(id);
      outcome = "queued";
    }
    this.history.addPrompt({ src: ctx.src, capability: "prompt", promptId: id, outcome });
    // D-23: a prompt accepted, sent or queued, is a change of the reported work.
    this.publishWork();
    return { prompt_id: id };
  }

  /** D-13/D-15: forgets the id in any state; a running cancel aborts the run. */
  private async onCancel(params: unknown, ctx: CapabilityContext): Promise<unknown> {
    const id = (params as { prompt_id: string }).prompt_id;
    if (this.entries.get(id) === undefined) {
      this.history.addPrompt({ src: ctx.src, capability: "cancel", promptId: id, outcome: "error 1000" });
      throw new ActioError(1000, `unknown prompt_id ${id}`);
    }
    this.entries.delete(id);
    this.queue = this.queue.filter((queued) => queued !== id);
    if (this.running.delete(id)) this.ctx?.abort();
    this.history.addPrompt({ src: ctx.src, capability: "cancel", promptId: id, outcome: "cancelled" });
    // D-23: a cancel changes the reported work.
    this.publishWork();
    return null;
  }

  /** D-13: `done` returns the answer and forgets; `queued`/`running` report the state. */
  private async onRetrieve(params: unknown, ctx: CapabilityContext): Promise<unknown> {
    const id = (params as { prompt_id: string }).prompt_id;
    const entry = this.entries.get(id);
    if (entry === undefined) {
      this.history.addPrompt({ src: ctx.src, capability: "retrieve", promptId: id, outcome: "error 1000" });
      throw new ActioError(1000, `unknown prompt_id ${id}`);
    }
    if (entry.status === "done") {
      this.entries.delete(id);
      this.history.addPrompt({ src: ctx.src, capability: "retrieve", promptId: id, outcome: "done" });
      return { status: "done", response: entry.answer ?? "" };
    }
    // A poll: recorded, and the index.ts history subscriber decides it is not notified.
    this.history.addPrompt({ src: ctx.src, capability: "retrieve", promptId: id, outcome: entry.status });
    return { status: entry.status };
  }

  /** D-16: always success; a small session fails with "Nothing to compact". */
  private async onCompact(ctx: CapabilityContext): Promise<unknown> {
    // pi's compact() aborts the run in progress and never settles: while busy the
    // compaction is deferred to the next settle; its callbacks resume the queue.
    // During a compaction the one in flight already covers the request. Deferring it
    // would run a second compaction after some unrelated later settle, maybe the user's turn.
    if (this.compacting) {
      /* the compaction in flight covers it */
    } else if (this.busy()) this.compactPending = true;
    else this.startCompaction();
    this.history.addPrompt({ src: ctx.src, capability: "compact", outcome: "compact" });
    return null;
  }

  // -- run state ---------------------------------------------------------------

  /** D-12: 8 lower-case hex characters, redrawn on a collision with a live id. */
  private newId(): string {
    for (;;) {
      const id = randomBytes(4).toString("hex");
      if (!this.entries.has(id)) return id;
    }
  }

  /** Sends a prompt (plain, or steered) and marks it running. */
  private send(id: string, msg: string, src: string, clean: boolean, options?: { deliverAs: "steer" }): void {
    this.entries.set(id, { status: "running", msg, src, clean });
    this.running.add(id);
    // D-22: a clean prompt marks its cut before the message is appended, at the send and never
    // while it is queued (R3). A steered prompt cannot be clean, so it never marks one.
    if (clean) this.markCut();
    this.pi.sendUserMessage(msg, options);
  }

  /** Sends the head of the FIFO queue (called from `agent_settled` when idle). */
  private sendNext(): void {
    const id = this.queue.shift();
    if (id === undefined) return;
    const entry = this.entries.get(id);
    if (entry === undefined || entry.msg === undefined) return;
    this.send(id, entry.msg, entry.src, entry.clean);
  }

  /** D-14/D-16: busy = !isIdle, a prompt running, or a compaction in flight. */
  private busy(): boolean {
    return this.ctx === undefined || !this.ctx.isIdle() || this.running.size > 0 || this.compacting;
  }

  /** D-16: starts the compaction; one callback clears the flag and, if not busy, runs the queue. */
  private startCompaction(): void {
    if (this.ctx === undefined) return;
    this.compacting = true;
    // D-23: the deferral is a change of the reported work: busy, with no prompt running.
    this.publishWork();
    const after = (): void => {
      // pi runs `onError` even when `onComplete` throws, so the callback must fire once. And it
      // checks busy(), not isIdle(): a plain send while a prompt is running breaks D-14.
      if (!this.compacting) return;
      this.compacting = false;
      // D-23: the compaction ended.
      this.publishWork();
      if (!this.busy()) this.sendNext();
      // D-23: and the queue may have moved with it.
      this.publishWork();
    };
    this.ctx.compact({ onComplete: after, onError: after });
  }

  /**
   * D-23: the prompt service's work, published after each transition of the queue and the run.
   * `running` counts prompts only; the deferred compaction (D-16) is its own flag, which makes the
   * agent busy without claiming a prompt that is not running.
   */
  private publishWork(): void {
    if (this.activity === undefined) return;
    this.activity.setPromptWork({
      running: this.running.size,
      queue: this.queue.length,
      compacting: this.compacting,
      msg: this.workMsg(),
    });
  }

  /** D-23: `prompt <id> from <src>` names the oldest running prompt; `null` when none runs. */
  private workMsg(): string | null {
    for (const id of this.running) {
      const entry = this.entries.get(id);
      if (entry !== undefined) return `prompt ${id} from ${entry.src}`;
    }
    return null;
  }

  // -- clean context (D-22) ---------------------------------------------------

  /** D-22 (R4): the mark is the entry last on the branch now; the prompt's own entry follows it. */
  private markCut(): void {
    const branch = this.ctx?.sessionManager.getBranch() ?? [];
    this.cut = { mark: branch.length === 0 ? null : branch[branch.length - 1].id };
  }

  /**
   * D-22: while a cut is pending, the run sees nothing from before this prompt (R4). The count of
   * user entries after the mark locates the prompt's message among the messages pi hands over —
   * an `asap` prompt steered in before the first model call adds one and stays after the cut.
   */
  private onContext(event: ContextEvent): ContextEventResult | undefined {
    if (this.cut === undefined) return undefined;
    const n = this.entriesAfterMark().filter(isUserEntry).length;
    if (n === 0) return undefined;
    let seen = 0;
    for (let i = event.messages.length - 1; i >= 0; i--) {
      if (event.messages[i].role !== "user") continue;
      seen += 1;
      if (seen === n) return { messages: event.messages.slice(i) };
    }
    return undefined;
  }

  /**
   * D-22: the first `turn_end` after a clean send writes the cut, whatever its outcome and
   * whichever run it belongs to (R3, M5). If the prompt's entry is not on the branch yet, the
   * handler returns nothing and the cut stays pending.
   */
  private onTurnEnd(): TurnEndEventResult | undefined {
    if (this.cut === undefined) return undefined;
    const firstKeptEntryId = this.entriesAfterMark().find(isUserEntry)?.id;
    if (firstKeptEntryId === undefined) return undefined;
    this.cut = undefined;
    return { entries: [{ type: "compaction", summary: CUT_SUMMARY, firstKeptEntryId }] };
  }

  /**
   * The session entries after the mark, by order and never by text (M3). An empty branch has no
   * mark; an entry pi has since rewritten leaves nothing after it, which changes nothing.
   */
  private entriesAfterMark(): SessionEntry[] {
    if (this.cut === undefined) return [];
    const branch = this.ctx?.sessionManager.getBranch() ?? [];
    if (this.cut.mark === null) return branch;
    const at = branch.findIndex((entry) => entry.id === this.cut?.mark);
    return at === -1 ? [] : branch.slice(at + 1);
  }

  /** The last assistant text of an `agent_end` ("" when there is none). */
  private static answerOf(messages: AgentEndEvent["messages"]): string {
    for (let i = messages.length - 1; i >= 0; i--) {
      const message = messages[i];
      if (message.role !== "assistant") continue;
      return message.content
        .filter((part) => part.type === "text")
        .map((part) => part.text)
        .join("");
    }
    return "";
  }
}

/** A session entry that carries a user message: the cut is found by type and order (M3, R4). */
function isUserEntry(entry: SessionEntry): boolean {
  return entry.type === "message" && entry.message.role === "user";
}