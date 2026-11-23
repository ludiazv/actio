// The prompt service of the oracle: `prompt`, `retrieve`, `cancel` (same schemas as pi-actio's
// prompt service) over a map of live prompts. A prompt is pushed into the Claude Code session
// through `notify` (a channel event); the session answers by calling the `actio_reply` tool,
// which lands in `reply`.
import { randomBytes } from "node:crypto";
import { ActioError, type ActioAgent, type Capability, type CapabilityContext } from "actio-ts";

/** The channel event pushed into the session: the prompt text and its tag attributes. */
export interface ChannelEvent {
  content: string;
  meta: Record<string, string>;
}

interface Entry {
  status: "running" | "done";
  answer?: string;
}

/** `prompt_id` schema: 8 lower-case hex characters (as pi-actio). */
const PID = { type: "string", pattern: "^[0-9a-f]{8}$" };
const BY_ID = { type: "object", properties: { prompt_id: PID }, required: ["prompt_id"], additionalProperties: false };

export class PromptService {
  private entries = new Map<string, Entry>();

  constructor(private notify: (event: ChannelEvent) => Promise<void>) {}

  /** Registers the three capabilities; `acceptFrom` becomes each `actio.accepts_from`. */
  register(agent: ActioAgent, acceptFrom: string[]): void {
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
    return true;
  }

  private async onPrompt(params: unknown, ctx: CapabilityContext): Promise<unknown> {
    const { msg_prompt } = params as { msg_prompt: string };
    const id = this.newId();
    this.entries.set(id, { status: "running" });
    try {
      await this.notify({ content: msg_prompt, meta: { prompt_id: id, from: ctx.src } });
    } catch (e) {
      this.entries.delete(id);
      throw e;
    }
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
    await this.notify({ content: `prompt ${id} was cancelled; do not answer it`, meta: { prompt_id: id, cancelled: "true" } });
    return null;
  }

  private newId(): string {
    for (;;) {
      const id = randomBytes(4).toString("hex");
      if (!this.entries.has(id)) return id;
    }
  }
}
