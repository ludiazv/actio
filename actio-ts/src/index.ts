// The public API of actio-ts; `package.json` `exports` exposes only this file.
export { ActioAgent } from "./agent.js";
export { ActioCallError, ActioError, ActioResultError } from "./types.js";
export { loadConfig } from "./config.js";
export { checkParams } from "./validate.js";
export { scan } from "./discovery.js";
export { health } from "./status.js";
export { read as readDiarium } from "./diarium.js";
export { copyAttachmentsTo } from "./attachments.js";
export { ATTACHMENTS_DEADLINE_MARGIN_MS } from "./requestor.js";
export { clampRestartDelay, RESTART_DELAY_MAX_SECONDS } from "./agent.js";
export type * from "./generated/types.js";
export type { DiscoveredAgent, ScanResult } from "./discovery.js";
export type { DiariumEntry, DiariumRead } from "./diarium.js";
export type {
  ActioConfig,
  ActioEvent,
  AgentOptions,
  AgentView,
  AttachmentItem,
  AttachmentsCallback,
  AttachmentsInfo,
  CapabilityContext,
  CapabilityHandler,
  CommandContext,
  CommandHandler,
  Health,
  InreqFinalStatus,
  OutreqFinalStatus,
  RequestOptions,
  RequestOutcome,
  ReportOptions,
  StatusState,
  StatusTask,
  WorkReport,
} from "./types.js";
