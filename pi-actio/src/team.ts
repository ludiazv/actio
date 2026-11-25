// The ActioAgent wrapper: lifecycle, the team view without this agent, and calls with history
// (D-6…D-11). Protocol behavior comes only from the actio-ts package entry.
import { ActioAgent, checkParams, type ActioEvent, type AgentOptions, type AgentView, type RequestOutcome } from "actio-ts";
import { expandHome, type Config } from "./config.js";
import type { CallRecord, History } from "./history.js";

/**
 * What the team did to this agent, as the pi user sees it (D-27). A team `restart` arrives as
 * `stopped` then `restarted`: actio-ts gives a `restart` as a stop and a start, and nothing tells
 * them apart at the `inactive`.
 */
export type TeamChange = "disabled" | "enabled" | "stopped" | "restarted";

export class Team {
  /** Capabilities are registered on it before `start()`. */
  readonly agent: ActioAgent;
  readonly id: string;
  /** `config.actioDir` with `~/` expanded, else undefined (D-5). */
  readonly root: string | undefined;

  private history: History;
  private agentRunning = false;
  /** Set while a `start()` is in flight, so a `stop()` awaits it instead of racing it. */
  private startPromise: Promise<void> | undefined;
  /** True once this `Team` has started its agent: from then on `stop()` has something to stop (D-7). */
  private agentStarted = false;
  /** Set while a `stop()` is in flight: its `inactive` is a session shutdown, not a stop by the team (D-7). */
  private stopping = false;
  /** The one listener of the team's changes (D-27); a second `onChange()` replaces it. */
  private changeListener: ((change: TeamChange) => void) | undefined;

  constructor(config: Config, cwd: string, history: History) {
    this.history = history;
    this.id = config.agentId;
    this.root = config.actioDir === undefined ? undefined : expandHome(config.actioDir);
    // D-5, D-6 as amended by D-27: namespaces only when present; protocol commands only from
    // `acceptCommands` (`[]` means nobody); identity from the cwd.
    const options: AgentOptions = {
      id: this.id,
      description: `pi coding agent in ${cwd}`,
      acceptsCommandsFrom: config.acceptCommands,
    };
    if (config.namespaces !== undefined) options.namespaces = config.namespaces;
    if (this.root !== undefined) options.config = { root: this.root };
    this.agent = new ActioAgent(options);
    // D-27: follow the agent, so `running()` and the listener say what the team did to it.
    this.agent.on("event", (event) => this.followAgent(event));
  }

  /** The one listener of the team's changes (D-27); a second call replaces the first. */
  onChange(listener: (change: TeamChange) => void): void {
    this.changeListener = listener;
  }

  start(): Promise<void> {
    if (this.agentRunning) return Promise.resolve();
    // A `start()` called twice returns the same promise; the field clears when it settles.
    this.startPromise ??= this.agent
      .start()
      .then(() => {
        this.agentRunning = true;
        this.agentStarted = true;
      })
      .finally(() => {
        this.startPromise = undefined;
      });
    return this.startPromise;
  }

  /**
   * `stop({ force: true })`: quitting never waits out the grace period (D-7). Asked of the agent
   * whenever it has been started, even when the team already stopped it: a team `restart` may be
   * waiting out its delay, and the caller's `stop` cancels it (actio-ts D-10), so a session that
   * shuts down during that delay does not have its agent come back. A shutdown that lands in the
   * restart's start phase is not covered: actio-ts has released the pending restart by then, and
   * the new run arms its heartbeat behind this stop. Not a change of the team's doing: nothing is
   * notified (D-27).
   */
  async stop(): Promise<void> {
    const start = this.startPromise;
    this.startPromise = undefined;
    if (start !== undefined) {
      try {
        await start;
      } catch {
        // Only its rejection is swallowed: the start caller reports it (D-7), not `stop()`.
      }
    }
    this.agentRunning = false;
    if (!this.agentStarted) return;
    this.stopping = true;
    try {
      await this.agent.stop({ force: true });
    } finally {
      this.stopping = false;
    }
  }

  running(): boolean {
    return this.agentRunning;
  }

  /**
   * D-27: what the agent's own protocol events say the team did to it. actio-ts has no event for an
   * incoming command, only `{ event: "enable", enabled }` after a real change of the flag and
   * `{ event: "status", state }` on each change of state (actio-ts D-26).
   */
  private followAgent(event: ActioEvent): void {
    if (event.event === "enable") {
      this.notifyChange(event.enabled ? "enabled" : "disabled");
      return;
    }
    if (event.event !== "status") return;
    // Our own `stop()`: a session shutdown is not a stop by the team (D-7).
    if (this.stopping) return;
    if (event.state === "inactive") {
      if (!this.agentRunning) return; // already followed: a second `inactive` changes nothing
      this.agentRunning = false;
      this.notifyChange("stopped");
      return;
    }
    // Any other state with no `start()` of ours in flight: the team's `restart` came back.
    if (this.agentRunning || this.startPromise !== undefined) return;
    this.agentRunning = true;
    this.notifyChange("restarted");
  }

  /** Hands a change to the listener; one that throws is ignored, so it never breaks the agent's
   * event fan-out (actio-ts `emit` does not catch). */
  private notifyChange(change: TeamChange): void {
    const listener = this.changeListener;
    if (listener === undefined) return;
    try {
      listener(change);
    } catch {
      // The listener is observational only: it cannot change what the agent did.
    }
  }

  /** The current view, without this agent, sorted by id (D-8). */
  view(): AgentView[] {
    return Team.minusSelf(this.agent.agmen(), this.id);
  }

  /** A full scan, then the same view (D-9). */
  async refresh(): Promise<AgentView[]> {
    const views = await this.agent.refresh();
    return Team.minusSelf(views, this.id);
  }

  /** Validated call (`<id>/<capability>`), recorded in the history (D-10, D-11). */
  async call(target: string, params: unknown, signal?: AbortSignal): Promise<RequestOutcome> {
    const match = /^([^/]+)\/(.+)$/.exec(target);
    if (match === null) {
      throw new Error(`invalid target "${target}": expected <id>/<capability> (use list-team)`);
    }
    const id = match[1];
    const name = match[2];
    const view = this.view().find((v) => v.id === id);
    if (view === undefined) {
      throw new Error(`agent "${id}" is not in the team view (use list-team)`);
    }
    const capability = view.capabilities.get(name);
    if (capability === undefined) {
      throw new Error(`capability "${name}" not found on "${id}" (use \`info ${id}\`)`);
    }
    const invalid = checkParams(capability, params ?? null);
    if (invalid !== undefined) {
      throw new Error(`invalid params for ${id}/${name}: ${invalid} (use \`info ${id}\`)`);
    }
    // D-10 passed: the call is real, so its record opens now (D-19).
    const record = this.history.startCall(`${id}/${name}`);
    try {
      const outcome = await this.agent.request(id, name, params ?? null, { timeout: 0, signal });
      // A peer's error answer is a confirmed record whose `error` is set (D-19): the payload is
      // the protocol's error result in `response.result` (`code` optional, `msg` required);
      // the guard covers a malformed peer.
      if (outcome.finalStatus === "confirmed" && outcome.response?.error === true) {
        const result = outcome.response.result;
        this.history.endCall(record, "confirmed", {
          code: typeof result?.code === "number" ? result.code : undefined,
          error: typeof result?.msg === "string" ? result.msg : "",
        });
      } else {
        this.history.endCall(record, outcome.finalStatus);
      }
      return outcome;
    } catch (err) {
      this.history.endCall(record, "failed", { error: err instanceof Error ? err.message : String(err) });
      throw err;
    }
  }

  /** The Agmen view minus this agent, sorted by id (D-8). */
  private static minusSelf(views: Map<string, AgentView>, self: string): AgentView[] {
    const out: AgentView[] = [];
    for (const view of views.values()) if (view.id !== self) out.push(view);
    out.sort((a, b) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0));
    return out;
  }
}