// Public API and internal types of actio-ts. Protocol shapes come from the generated types.
import type { CompiledCapability } from "./validate.js";
import type {
  AgentId,
  Capability,
  DiariumLine,
  ResponseBody,
  Rid,
  Spec,
  Status,
} from "./generated/types.js";

export * from "./generated/types.js";

/** Health derived from a peer's status age (*Agent's status* rules 4–8); undefined for inactive/error. */
export type Health = "healthy" | "online" | "degraded" | "zombie" | undefined;

/** The four mandatory status states, read off the generated status schema (*Agent's status* rule 1). */
export type StatusState = Status["status"];

/** Final status of an incoming exchange (receiver side, diarium `inreq`). */
export type InreqFinalStatus = "cancelled" | "completed" | "confirmed" | "dropped";

/** Final status of an outgoing exchange (requestor side, diarium `outreq`). */
export type OutreqFinalStatus = "confirmed" | "cancelled" | "abandoned" | "sent";

/** A peer agent as seen after the callability rules (*Callability rules* 1–8). */
export interface AgentView {
  id: AgentId;
  /** Absolute path of the peer's agent folder. */
  folder: string;
  spec: Spec;
  status: Status;
  health: Health;
  /** True if the peer's `accepts_commands_from` lists us (rule 5.1). */
  commands: boolean;
  /** Capabilities usable by us after the disabled/`accepts_from` filter (rule 5.2). */
  capabilities: Map<string, Capability>;
}

/** Observability event: every protocol event, including ignored files. The `enable` variant is
 * observational only (D-26): it follows the `enable` command's spec write, and an agent cannot veto
 * or delay the command with it. */
export type ActioEvent =
  | { event: "status"; state: StatusState }
  | { event: "enable"; enabled: boolean }
  | { event: "announce"; text: string }
  | { event: "inreq"; rid: Rid; finalStatus: InreqFinalStatus }
  | { event: "outreq"; rid: Rid; finalStatus: OutreqFinalStatus }
  | { event: "log"; message: string }
  | { event: "ignored"; path: string; reason: string };

/** Capability error thrown by a handler; `code >= 1000` per *Acceptance errors* (codes 1–999 are
 * the protocol's, so a lower code would pose as an acceptance error: refused at construction). */
export class ActioError extends Error {
  readonly code: number;
  readonly details?: unknown;
  constructor(code: number, message: string, details?: unknown) {
    super(message);
    if (!Number.isInteger(code) || code < 1000) {
      throw new Error(`ActioError: code must be an integer >= 1000 (the protocol owns 1-999), got ${String(code)}`);
    }
    this.name = "ActioError";
    this.code = code;
    this.details = details;
  }
}

/** Local rejection of `request()`/`command()` by the callability rules; nothing is written. */
export class ActioCallError extends Error {
  readonly dst: AgentId;
  readonly callName: string;
  readonly reason: string;
  constructor(dst: AgentId, callName: string, reason: string) {
    super(`cannot call ${dst}/${callName}: ${reason}`);
    this.name = "ActioCallError";
    this.dst = dst;
    this.callName = callName;
    this.reason = reason;
  }
}

/** The exchange ended, but the response `result` failed the capability `result` schema (D-12). */
export class ActioResultError extends Error {
  readonly response: ResponseBody;
  constructor(message: string, response: ResponseBody) {
    super(message);
    this.name = "ActioResultError";
    this.response = response;
  }
}

/** Storage synchronization provider. */
export interface SyncProvider {
  /** io.ts: fsync the written file before the rename and its parent folder after it. */
  fsync: boolean;
  /** io.ts: await this delay after each write, before returning (0 = none). */
  delayMs: number;
  notify(): void;
  flush(): Promise<void>;
  close(): Promise<void>;
}

/** All timers of one agent, in milliseconds; tests inject a fake `clock`. */
export interface ActioConfig {
  root: string;
  /** Raw `ACTIO_SYNC` value; parsed into a SyncProvider at `start()` (D-21). */
  sync: string;
  heartbeatInterval: number;
  confirmTimeout: number;
  cancelWaitTimeout: number;
  announceDelay: number;
  nuntiumDebounce: number;
  stopGrace: number;
  /** D-26: the coalescing window of report publishes: a reported change that does not flip
   * idle/busy is written to `status.json` at most once per window (ms). */
  reportDebounce: number;
  clock: () => number;
}

/** One item of the reported `tasks` list: the generated `status.json` task item, schema and all
 * (D-26). The library validates every item against `status.schema.json`. */
export type StatusTask = NonNullable<Status["tasks"]>[number];

/** What the agent reports about itself (D-26). Each field has three states: absent or `undefined`
 * leaves the stored value as is, a value sets the field, and `null` clears it, which removes the
 * key from `status.json`. `busy` has no clear state: it is `false` until reported `true` (D-8 as
 * amended by D-26). */
export interface ReportOptions {
  /** `true` makes the agent `busy` with no exchange in flight; `false` never forces `idle` while
   * one is (the conditions are ORed). There is no clear state for it: it is `false` until reported
   * `true` (D-8 as amended by D-26). */
  busy?: boolean;
  /** The human-readable status message (at most `1000` code points). */
  msg?: string | null;
  /** Estimated load in %, 0–100. */
  load?: number | null;
  /** Signals consumers to wait before submitting requests. */
  contention?: boolean | null;
  /** The work in progress, validated item by item; every item's `capability` must be registered. */
  tasks?: StatusTask[] | null;
}

/** What a capability reports about the work it accepted (D-26): `running` adds to the in-flight
 * handlers of `capability_status.running`, `queue` is `capability_status.queue`. Integers >= 0. */
export interface WorkReport {
  running: number;
  queue: number;
}

/** Options of `new ActioAgent(...)`. */
export interface AgentOptions {
  id: AgentId;
  description: string;
  /** Absent = not set in spec.json; null = explicit null; [] = empty; ["*"] = all namespaces.
   * Items may be strings or the JSON literal null (the void namespace). */
  namespaces?: (string | null)[] | null;
  depends?: string[];
  wants?: string[];
  acceptsCommandsFrom: string[];
  info?: Record<string, unknown>;
  config?: Partial<ActioConfig>;
}

/** One attachment item (D-25): a local file (a path, with an optional `name` that defaults to
 * the file's basename), data (a `name` plus bytes), or generated data (a `name` plus a function
 * that returns the bytes, synchronously or asynchronously). */
export type AttachmentItem =
  | string
  | { path: string; name?: string }
  | { name: string; data: Uint8Array | (() => Uint8Array | Promise<Uint8Array>) };

/** What the attachments callback learns about the exchange; `signal` is the deadline. */
export interface AttachmentsInfo {
  rid: string;
  /** The forum-relative names of the response attachments, in response order. */
  names: string[];
  /** Fires at `response.ts + confirmTimeout − the margin`; only a warning (the archive may delete
   * the files past `response.ts + confirmTimeout`, confirmed or not). */
  signal: AbortSignal;
}

/** The per-request callback that reads or copies the response attachments. May be sync or
 * async; the library awaits it either way. */
export type AttachmentsCallback = (paths: string[], info: AttachmentsInfo) => void | Promise<void>;

/** Options of `agent.request(...)`. */
export interface RequestOptions {
  /** Requestor timeout in seconds; 0 = wait forever unless `signal` aborts (D-6). */
  timeout?: number;
  /** The request attachments (D-25): each item is written to `forum/<rid>.req/<name>`
   * before the request file, and the envelope lists `<rid>.req/<name>`. A bare path keeps working.
   * Names must pass the containment rule and be unique within the call; a refusal is a local error
   * and nothing is written. */
  attachments?: AttachmentItem[];
  /** Called with the response attachments while they are still in `forum`, strictly before the
   * confirmation (A1/A2). */
  onAttachments?: AttachmentsCallback;
  signal?: AbortSignal;
}

/** Result of `agent.request(...)`; `response` is present whenever one was received and confirmed.
 * `attachments` lists the forum-relative names the captured response carried (in order, `[]` when
 * there is none); `attachmentsError` holds the attachments callback's error message, when one had
 * one. */
export interface RequestOutcome {
  finalStatus: "confirmed" | "cancelled" | "abandoned";
  response?: ResponseBody;
  attachments: string[];
  attachmentsError?: string;
}

/** Context passed to a capability handler. */
export interface CapabilityContext {
  rid: Rid;
  src: AgentId;
  signal: AbortSignal;
  /** Request attachments, as paths relative to `forum` (the names passed the 109 check). */
  attachments: string[];
  /** The absolute paths of the request attachments in `forum`, in the same order (D-25).
   * Guaranteed until the handler returns, unless the request was cancelled. */
  attachmentPaths: string[];
  /** Publishes one response attachment item (D-25) to `forum/<rid>.res/<name>` and returns
   * its forum-relative name. Fails, writing nothing, on a bad name, a duplicate name of this
   * exchange, or a failing generator. */
  publishAttachment(item: AttachmentItem): Promise<string>;
}

/** Context passed to a command handler; commands cannot be cancelled and are never answered. */
export interface CommandContext {
  rid: Rid;
  src: AgentId;
}

export type CapabilityHandler = (params: unknown, ctx: CapabilityContext) => Promise<unknown>;
export type CommandHandler = (params: unknown, ctx: CommandContext) => Promise<void>;

/** A registered capability plus its live state (receiver bookkeeping for `capability_status`).
 * `compiled` holds the D-19 validators the agent compiled at `capability()` registration. */
export interface CapabilityEntry {
  capability: Capability;
  compiled: CompiledCapability;
  handler: CapabilityHandler;
  running: number;
}

/** The folders of one agent inside the `.actio` root (all absolute). */
export interface AgentFolders {
  root: string;
  agent: string;
  inbox: string;
  forum: string;
  nuntium: string;
}

/** Internal wiring shared by the protocol modules; created by ActioAgent (no DI container). */
export interface AgentContext {
  config: ActioConfig;
  id: AgentId;
  folders: AgentFolders;
  sync: SyncProvider;
  now(): number;
  /** The currently published spec. */
  spec(): Spec;
  /** The current status state. */
  state(): StatusState;
  /** Observability event stream (`agent.on("event", ...)`). */
  emit(event: ActioEvent): void;
  /** Appends a validated diarium line (throws on invalid events: a bug, not a peer, produced it). */
  appendDiarium(event: DiariumLine): Promise<void>;
}
