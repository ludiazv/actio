// Compaction summaries at the configured thinking level (D-24): pi's own summary — its prompt,
// split-turn handling, file lists and `firstKeptEntryId` — with only the level changed.
//
// Two limits come from what an extension can reach, and both are stated in the README:
// - the call carries no retry policy: `ctx` exposes none, so a failed summary falls back to pi's
//   default one, which runs at the session level with pi's own retries;
// - a model registered with `reasoning: false` ignores the level: pi sends `reasoning` only for a
//   reasoning model. The switch for the others is a model-configuration setting
//   (`samplingParams`, `thinkingLevelMap`), not something this extension sets.
import { compact } from "@earendil-works/pi-coding-agent";
import type { ExtensionAPI, ExtensionContext } from "@earendil-works/pi-coding-agent";
import type { Api, Model } from "@earendil-works/pi-ai";
import type { Config } from "./config.js";

/**
 * The api id of a virtual (routed) model entry (D-24). pi keeps this constant to itself — the
 * extension API does not export it — and resolves the route inside its own summary call, which an
 * extension cannot reach, so a virtual model falls back to pi's default summary.
 */
const VIRTUAL_MODEL_API = "pi-virtual";

/** What `ctx.modelRegistry.getApiKeyAndHeaders` answers (D-24). */
export type CompactionAuth =
  | {
      ok: true;
      apiKey?: string;
      /** `null` is a deleted header; pi's summary takes strings only. */
      headers?: Record<string, string | null>;
      baseUrl?: string;
      env?: Record<string, string>;
    }
  | { ok: false; error: string };

/**
 * The pi calls the handler makes, injected so a unit test needs no pi (D-24). The stream function
 * is not injected: it comes from the event's `ctx`, as pi's own does.
 */
export interface CompactionDeps {
  compact: typeof compact;
  auth: (model: Model<Api>, ctx: ExtensionContext) => Promise<CompactionAuth>;
}

const piDeps: CompactionDeps = {
  compact,
  auth: (model, ctx) => ctx.modelRegistry.getApiKeyAndHeaders(model),
};

/**
 * Registers the `session_before_compact` handler only when `compactThinking` is set: unset,
 * compaction is exactly pi's (D-24). It never calls `ctx.abort()`: that deadlocks the run the
 * compaction belongs to.
 */
export function registerCompaction(pi: ExtensionAPI, config: Config, deps: CompactionDeps = piDeps): void {
  const level = config.compactThinking;
  if (level === undefined) return;
  pi.on("session_before_compact", async (event, ctx) => {
    const model = ctx.model;
    if (model === undefined || model.api === VIRTUAL_MODEL_API) return undefined; // pi's default (D-24)
    const auth = await deps.auth(model, ctx);
    if (!auth.ok) return undefined; // pi's default summary reports the auth error its own way (D-24)
    // pi's own request model: the registry's baseUrl wins over the catalogue's.
    const requestModel = auth.baseUrl ? { ...model, baseUrl: auth.baseUrl } : model;
    try {
      const result = await deps.compact(
        event.preparation,
        requestModel,
        auth.apiKey,
        withoutDeletedHeaders(auth.headers),
        event.customInstructions,
        event.signal,
        level,
        // The session's own stream path: pi's global registry does not know a provider that an
        // extension registered.
        (m, context, options) => ctx.modelRegistry.streamSimple(m, context, options),
        auth.env,
      );
      return { compaction: result };
    } catch (err) {
      // An abort is not a failure: pi reports the cancellation, so the handler rethrows it (D-24).
      if (event.signal.aborted) throw err;
      return undefined; // pi's default summary, at the session level and with pi's retries
    }
  });
}

/** The registry answers `null` for a deleted header; pi's summary takes strings (D-24). */
function withoutDeletedHeaders(headers: Record<string, string | null> | undefined): Record<string, string> | undefined {
  if (headers === undefined) return undefined;
  const kept: Record<string, string> = {};
  for (const [name, value] of Object.entries(headers)) {
    if (value !== null) kept[name] = value;
  }
  return kept;
}
