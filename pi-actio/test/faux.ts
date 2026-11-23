// Test-only extension: registers the faux provider, so smoke runs and manual checks of this
// extension make no LLM call. Loaded with `-e test/faux.ts` before `-e src/index.ts`.
// Usage (temp dirs only): PI_CODING_AGENT_DIR=$(mktemp -d) ACTIO_DIR=$(mktemp -d) \
//   pi --mode rpc --no-session -ne -e test/faux.ts -e src/index.ts --provider faux --model echo
import { createFauxCore, fauxAssistantMessage, fauxToolCall } from "@earendil-works/pi-ai";
import type { ExtensionAPI, ProviderConfig } from "@earendil-works/pi-coding-agent";
import { appendFileSync } from "node:fs";

const SLOW_MS = 2500;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

// When FAUX_LOG names a file, every provider call appends the model and the thinking level it was
// asked for — how a smoke step sees what a compaction summary was sent with.
const LOG = process.env.FAUX_LOG;

interface Block {
  type: string;
  text?: string;
}
interface Message {
  role: string;
  content: string | Block[];
}

function blocks(m: Message): Block[] {
  return typeof m.content === "string" ? [{ type: "text", text: m.content }] : m.content;
}

function textOf(m: Message): string {
  return blocks(m)
    .filter((b) => b.type === "text")
    .map((b) => b.text ?? "")
    .join("");
}

function lastUserText(messages: Message[]): string {
  for (let i = messages.length - 1; i >= 0; i--) {
    if (messages[i].role === "user") return textOf(messages[i]);
  }
  return "";
}

function newestToolResult(messages: Message[]): string | undefined {
  const m = messages[messages.length - 1];
  return m && m.role === "toolResult" ? textOf(m) : undefined;
}

// pi turns a compaction entry into a user message with this prefix (messages.js). A prompt that
// asks how many user messages it was given does not want the summary of an earlier cut counted.
const SUMMARY_PREFIX = "The conversation history before this point was compacted into the following summary:";

function userMessages(messages: Message[]): number {
  return messages.filter((m) => m.role === "user" && !textOf(m).startsWith(SUMMARY_PREFIX)).length;
}

// A response is: the text of a fresh tool result (so a caller can see that a tool ran), otherwise a
// tool call for `toolcall <tool> <json>`, otherwise `users: <n>` for the prompt `count users`,
// otherwise `echo: <prompt>`. "slow" replies are delayed.
// The tool-result branch must come first: the prompt text stays the last user message, so checking the
// `toolcall` shape first would make the model call the same tool again for every remaining response.
async function respond(context: unknown) {
  const messages = (context as { messages: Message[] }).messages ?? [];
  const prompt = lastUserText(messages);
  const toolResult = newestToolResult(messages);
  if (toolResult !== undefined) return fauxAssistantMessage(`tool: ${toolResult}`);
  const toolCall = /^toolcall\s+(\S+)\s+(\{[\s\S]*\})$/.exec(prompt);
  if (toolCall) return fauxAssistantMessage(fauxToolCall(toolCall[1], JSON.parse(toolCall[2])));
  if (prompt === "count users") return fauxAssistantMessage(`users: ${userMessages(messages)}`);
  if (prompt.includes("slow")) await sleep(SLOW_MS);
  return fauxAssistantMessage(`echo: ${prompt}`);
}

export default function (pi: ExtensionAPI): void {
  const faux = createFauxCore({
    provider: "faux",
    api: "faux-api",
    models: [{ id: "echo" }, { id: "thinker" }],
    tokensPerSecond: 100000,
  });
  faux.setResponses(Array.from({ length: 200 }, () => respond));
  pi.registerProvider("faux", {
    baseUrl: "http://faux",
    apiKey: "x",
    api: faux.api as ProviderConfig["api"],
    streamSimple: ((model: { id: string }, context: unknown, options?: { reasoning?: string }) => {
      if (LOG !== undefined) appendFileSync(LOG, `${JSON.stringify({ model: model.id, reasoning: options?.reasoning ?? null })}\n`);
      return (faux.streamSimple as (m: unknown, c: unknown, o: unknown) => unknown)(model, context, options);
    }) as ProviderConfig["streamSimple"],
    models: [
      {
        id: "echo",
        name: "echo",
        reasoning: false,
        input: ["text"],
        cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
        contextWindow: 100000,
        maxTokens: 1000,
      },
      {
        // A reasoning model: pi only sends a thinking level to one of these.
        id: "thinker",
        name: "thinker",
        reasoning: true,
        input: ["text"],
        cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
        contextWindow: 100000,
        maxTokens: 1000,
      },
    ],
  });
}
