// The prompt service of the oracle: `prompt`, `retrieve`, `cancel` (same schemas as pi-actio's
// prompt service) over a map of live prompts. A prompt is pushed into the Claude Code session
// through `notify` (a channel event); the session answers by calling the `actio_reply` tool,
// which lands in `reply`.
//
// It also reports its outstanding prompts through actio-ts D-26 (`report`, `reportWork`), so the team
// sees the oracle `busy` while a turn runs: `prompt` answers at once and the work comes later. The
// split into `running: 1, queue: n-1` is a heuristic — the plugin cannot tell which prompt the session
// is on, and a prompt that arrives mid-turn may be absorbed into the current turn.
import { randomBytes } from "node:crypto";
import { ActioError, type ActioAgent, type Capability, type CapabilityContext, type StatusTask } from "actio-ts";

/** The channel event pushed into the session: the prompt text and its tag attributes. */
export interface ChannelEvent {
  content: string;
  meta: Record<string, string>;
}

/** The two report keys of config.ts, passed in by the server. */
export interface ReportConfig {
  reportStatus: boolean;
  reportText: boolean;
}

interface Entry {
  status: "running" | "done";
  answer?: string;
  /** What the report needs of an outstanding prompt: the sender and its text (actio-ts D-26). */
  from: string;
  text: string;
}

/** `prompt_id` schema: 8 lower-case hex characters (as pi-actio). */
const PID = { type: "string", pattern: "^[0-9a-f]{8}$" };
const BY_ID = { type: "object", properties: { prompt_id: PID }, required: ["prompt_id"], additionalProperties: false };

/** The caps of actio-ts D-26: a `msg` of 1 000 code points, 100 tasks. We stay under them by truncating. */
const MSG_POINTS = 80;
const TITLE_POINTS = 60;
const MAX_TASKS = 100;

/** The first `n` code points, never half a surrogate pair: actio-ts D-26 counts code points, not UTF-16 units. */
function clip(text: string, n: number): string {
  return Array.from(text).slice(0, n).join("");
}

export class PromptService {
  private entries = new Map<string, Entry>();
  private agent?: ActioAgent;

  constructor(
    private notify: (event: ChannelEvent) => Promise<void>,
    private options: ReportConfig,
  ) {}

  /** Registers the three capabilities; `acceptFrom` becomes each `actio.accepts_from`. */
  register(agent: ActioAgent, acceptFrom: string[]): void {
    this.agent = agent; // the reporter: actio-ts D-26 needs the agent the capabilities live on
    const accepts = acceptFrom.length > 0 ? { accepts_from: acceptFrom } : {};
    const prompt: Capability = {
      name: "prompt",
      description: "Send a prompt to this Claude Code session; returns a prompt_id to poll with retrieve.",
      parameters: {
        type: "object",
        properties: { msg_prompt: { type: "string", minLength: 1 }, asap: { type: "boolean" } },
        required: ["msg_prompt"],
        additionalProperties: false,
      },
      actio: {
        result: { type: "object", properties: { prompt_id: PID }, required: ["prompt_id"], additionalProperties: false },
        ...accepts,
      },
    };
    const retrieve: Capability = {
      name: "retrieve",
      description: "Poll a prompt_id: running, or done (with the answer).",
      parameters: BY_ID,
      actio: {
        result: {
          type: "object",
          properties: { status: { enum: ["queued", "running", "done"] }, response: { type: "string" } },
          required: ["status"],
          additionalProperties: false,
        },
        ...accepts,
      },
    };
    const cancel: Capability = {
      name: "cancel",
      description: "Forget a prompt_id; a turn already started cannot be aborted.",
      parameters: BY_ID,
      actio: { result: { type: "null" }, ...accepts },
    };
    agent.capability(prompt, (params, ctx) => this.onPrompt(params, ctx));
    agent.capability(retrieve, (params) => this.onRetrieve(params));
    agent.capability(cancel, (params) => this.onCancel(params));
  }

  /** `actio_reply`: marks the prompt done. Returns false for an unknown or cancelled id. */
  reply(promptId: string, text: string): boolean {
    const entry = this.entries.get(promptId);
    if (entry === undefined) return false;
    entry.status = "done";
    entry.answer = text;
    this.refresh(); // a done entry waits for its retrieve: it is no longer work
    return true;
  }

  private async onPrompt(params: unknown, ctx: CapabilityContext): Promise<unknown> {
    const { msg_prompt } = params as { msg_prompt: string };
    const id = this.newId();
    this.entries.set(id, { status: "running", from: ctx.src, text: msg_prompt });
    try {
      await this.notify({ content: msg_prompt, meta: { prompt_id: id, from: ctx.src } });
    } catch (e) {
      this.entries.delete(id);
      this.refresh();
      throw e;
    }
    this.refresh();
    return { prompt_id: id };
  }

  private async onRetrieve(params: unknown): Promise<unknown> {
    const id = (params as { prompt_id: string }).prompt_id;
    const entry = this.entries.get(id);
    if (entry === undefined) throw new ActioError(1000, `unknown prompt_id ${id}`);
    if (entry.status !== "done") return { status: entry.status };
    this.entries.delete(id); // done is read once, then forgotten (as pi-actio)
    return { status: "done", response: entry.answer ?? "" };
  }

  private async onCancel(params: unknown): Promise<unknown> {
    const id = (params as { prompt_id: string }).prompt_id;
    if (!this.entries.delete(id)) throw new ActioError(1000, `unknown prompt_id ${id}`);
    this.refresh();
    await this.notify({ content: `prompt ${id} was cancelled; do not answer it`, meta: { prompt_id: id, cancelled: "true" } });
    return null;
  }

  /** The one owner of the report (actio-ts D-26): the outstanding prompts, as work counts and as
   * tasks. Called after every change to the map. Silent when `reportStatus` is false or the library
   * predates D-26; a rejected report is logged without the prompt text and loses nothing. */
  private refresh(): void {
    const agent = this.agent;
    if (!this.options.reportStatus || agent === undefined) return;
    if (typeof agent.report !== "function" || typeof agent.reportWork !== "function") return;
    try {
      const outstanding = [...this.entries].filter(([, entry]) => entry.status === "running");
      const n = outstanding.length;
      if (n === 0) {
        agent.report({ msg: null, tasks: null });
        agent.reportWork("prompt", { running: 0, queue: 0 });
        return;
      }
      const [id, oldest] = outstanding[0]!;
      const msg = this.options.reportText ? `answering ${oldest.from}: ${clip(oldest.text, MSG_POINTS)}` : `answering ${oldest.from}`;
      const tasks: StatusTask[] = outstanding.slice(0, MAX_TASKS).map(([name, entry], i) => ({
        capability: "prompt",
        name,
        title: this.options.reportText ? clip(entry.text, TITLE_POINTS) : name,
        status: i === 0 ? "running" : "pending", // the session takes one turn at a time
      }));
      agent.report({ msg, tasks });
      agent.reportWork("prompt", { running: Math.min(n, 1), queue: Math.max(n - 1, 0) });
    } catch (e) {
      console.error(`claude-actio: report failed: ${e instanceof Error ? e.message : String(e)}`);
    }
  }

  private newId(): string {
    for (;;) {
      const id = randomBytes(4).toString("hex");
      if (!this.entries.has(id)) return id;
    }
  }
}
