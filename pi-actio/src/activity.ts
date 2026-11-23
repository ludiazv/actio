// Reported work (D-23): the only module that calls the agent's `report` and `reportWork`
// (actio-ts D-26). It owns the busy, work-count and msg state, and a report never breaks the
// work it describes.
import type { ActioAgent } from "actio-ts";

/** What the prompt service reports about its own work, after each transition of D-23. */
export interface PromptWork {
  /** Prompts running, the deferred compaction included (D-16): it holds the queue back. */
  running: number;
  /** Prompts waiting in the FIFO queue. */
  queue: number;
  /** `prompt <id> from <src>` for the oldest running prompt; `null` when none runs. */
  msg: string | null;
}

/**
 * The agent's reported activity (D-23). Built with the agent and whether the prompt service is
 * on: busy is reported either way, the work counts and `msg` only with the prompt service,
 * because without it there is no `prompt` capability to count.
 *
 * actio-ts D-26 has no equality check — every call counts as a change and republishes — so this
 * class reports only a flip of `busy` or a change of the counts or of `msg`.
 */
export class Activity {
  private agent: ActioAgent;
  private exposePrompt: boolean;
  // The three inputs of busy (D-23): a pi run, a compaction, and prompt-service work.
  private run = false;
  private compaction = false;
  private promptRunning = 0;
  // What was reported last, so only a change is reported.
  private busy = false;
  private work: { running: number; queue: number } | null = null;
  private msg: string | null = null;

  constructor(agent: ActioAgent, exposePrompt: boolean) {
    this.agent = agent;
    this.exposePrompt = exposePrompt;
  }

  /** A pi run is in flight: `agent_start` to `agent_settled`, whoever started it (D-23). */
  setRun(running: boolean): void {
    this.run = running;
    this.publishBusy();
  }

  /** A compaction is in flight: `session_before_compact` to `session_compact`/`_failed` (D-23). */
  setCompaction(compacting: boolean): void {
    this.compaction = compacting;
    this.publishBusy();
  }

  /** The prompt service's counts and message, after each transition of D-23. */
  setPromptWork(work: PromptWork): void {
    this.promptRunning = work.running;
    this.publishBusy();
    if (!this.exposePrompt) return;
    if (this.work === null || this.work.running !== work.running || this.work.queue !== work.queue) {
      this.work = { running: work.running, queue: work.queue };
      this.safely(() => this.agent.reportWork("prompt", { running: work.running, queue: work.queue }));
    }
    if (this.msg !== work.msg) {
      this.msg = work.msg;
      // `null` clears the message: no prompt-service prompt runs (D-23). A run the user typed
      // never sets one, because it comes from the prompt service alone.
      this.safely(() => this.agent.report({ msg: work.msg }));
    }
  }

  /** busy = a run, a compaction, or prompt-service work; reported only when it flips (D-23). */
  private publishBusy(): void {
    const busy = this.run || this.compaction || this.promptRunning > 0;
    if (busy === this.busy) return;
    this.busy = busy;
    this.safely(() => this.agent.report({ busy }));
  }

  /** D-23: a report never breaks the work it describes; actio-ts D-26 throws on bad input. */
  private safely(report: () => void): void {
    try {
      report();
    } catch {
      // Dropped on purpose: the answer of the capability that caused it is unchanged.
    }
  }
}
