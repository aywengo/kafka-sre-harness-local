import { FRIENDLY_STYLE } from "./style.mjs";

const LOOPBACK = new Set(["127.0.0.1", "localhost", "::1"]);

export function isLocalModelUrl(raw) {
  let url;
  try {
    url = new URL(raw);
  } catch {
    return false;
  }
  if (url.protocol !== "http:" && url.protocol !== "https:") return false;
  return LOOPBACK.has(url.hostname) || url.hostname.endsWith(".localhost");
}

// Two wire formats. "openai" is /chat/completions, which oMLX, Ollama, llama.cpp
// and most gateways speak. "anthropic" is the Messages API, which Anthropic and
// gateways in front of it speak: a model that answers there needs no translation
// layer. Both are one question and one answer, with no tools.
export const APIS = ["openai", "anthropic"];
export const ANTHROPIC_VERSION = "2023-06-01";

// Where a request goes and how it is signed. An Anthropic base URL may or may
// not end in /v1; the path is the same either way.
export function modelRequest(api, root, apiKey, kind) {
  const base = root.replace(/\/$/, "");
  if (api === "anthropic") {
    const v1 = /\/v1$/.test(base) ? base : `${base}/v1`;
    const headers = { "anthropic-version": ANTHROPIC_VERSION };
    if (apiKey) headers["x-api-key"] = apiKey;
    return { url: `${v1}/${kind === "chat" ? "messages" : "models"}`, headers };
  }
  const headers = {};
  if (apiKey) headers.authorization = `Bearer ${apiKey}`;
  return { url: `${base}/${kind === "chat" ? "chat/completions" : "models"}`, headers };
}

export function stripThinking(text) {
  return text.replace(/<think>[\s\S]*?<\/think>/gi, "").trim();
}

// The harness's own guardrail text: the model is a note-taker, not an
// operator, and has no tools. Override with LOCAL_LLM_SYSTEM_PROMPT or
// options.systemPrompt for a different tone or house style, but a
// replacement is sent verbatim -- it is still just the system message on a
// tool-less chat completion, so it cannot grant the model a new capability.
export const DEFAULT_SYSTEM_PROMPT = "You are a Kafka SRE note taker. Restate only the observations you are given. If a check was not run, say it was not run. Do not invent kubectl flags, Kafka configs, offsets, or remediation commands." + " " + FRIENDLY_STYLE;

export async function summarize(packet, options = {}) {
  const baseUrl = options.baseUrl ?? process.env.LOCAL_LLM_BASE_URL ?? "";
  const model = options.model ?? process.env.LOCAL_LLM_MODEL ?? "local";
  if (!baseUrl) return { used: false, text: "", reason: "LOCAL_LLM_BASE_URL is unset." };
  const allowRemote = options.allowRemote ?? process.env.LOCAL_LLM_ALLOW_REMOTE === "1";
  if (!isLocalModelUrl(baseUrl) && !allowRemote) {
    return { used: false, text: "", reason: "Refusing a model endpoint that is not on this machine." };
  }

  const fetchImpl = options.fetchImpl ?? globalThis.fetch;
  const apiKey = options.apiKey ?? process.env.LOCAL_LLM_API_KEY ?? "";
  const timeoutMs = options.timeoutMs ?? 30_000;
  const systemPrompt = options.systemPrompt ?? process.env.LOCAL_LLM_SYSTEM_PROMPT ?? DEFAULT_SYSTEM_PROMPT;
  const root = baseUrl.replace(/\/$/, "");
  const api = options.api ?? process.env.LOCAL_LLM_API ?? "openai";
  if (!APIS.includes(api)) return { used: false, text: "", reason: `Unknown model API "${api}". Use one of: ${APIS.join(", ")}.` };
  const request = modelRequest(api, root, apiKey, "chat");
  const maxTokens = options.maxTokens ?? 600;
  const payload = api === "anthropic"
    ? { model, temperature: 0, max_tokens: maxTokens, system: systemPrompt, messages: [{ role: "user", content: packet }] }
    : { model, temperature: 0, max_tokens: maxTokens, messages: [{ role: "system", content: systemPrompt }, { role: "user", content: packet }] };
  let response;
  try {
    response = await fetchImpl(request.url, {
      method: "POST",
      headers: { "content-type": "application/json", ...request.headers },
      body: JSON.stringify(payload),
      redirect: "error",
      signal: AbortSignal.timeout(timeoutMs),
    });
  } catch (error) {
    const timedOut = error?.name === "TimeoutError" || error?.name === "AbortError";
    return { used: false, text: "", reason: timedOut ? "Local model timed out." : "Local model was not reached." };
  }
  if (!response.ok) {
    return { used: false, text: "", reason: `Local model returned HTTP ${response.status}.` };
  }
  const body = await response.json();
  // The Messages API answers with a list of blocks; only the text ones are the answer.
  const raw = api === "anthropic"
    ? (Array.isArray(body?.content) ? body.content.filter((block) => block?.type === "text").map((block) => block.text ?? "").join("") : "")
    : body?.choices?.[0]?.message?.content ?? "";
  const text = stripThinking(raw);
  if (!text) return { used: false, text: "", reason: "Local model returned an empty answer." };
  return { used: true, text, reason: `${model} via ${root}` };
}
