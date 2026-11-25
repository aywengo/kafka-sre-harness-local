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

export function stripThinking(text) {
  return text.replace(/<think>[\s\S]*?<\/think>/gi, "").trim();
}

// The harness's own guardrail text: the model is a note-taker, not an
// operator, and has no tools. Override with LOCAL_LLM_SYSTEM_PROMPT or
// options.systemPrompt for a different tone or house style, but a
// replacement is sent verbatim -- it is still just the system message on a
// tool-less chat completion, so it cannot grant the model a new capability.
export const DEFAULT_SYSTEM_PROMPT = "You are a Kafka SRE note taker. Restate only the observations you are given. If a check was not run, say it was not run. Do not invent kubectl flags, Kafka configs, offsets, or remediation commands.";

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
  const headers = { "content-type": "application/json" };
  if (apiKey) headers.authorization = `Bearer ${apiKey}`;
  let response;
  try {
    response = await fetchImpl(`${root}/chat/completions`, {
      method: "POST",
      headers,
      body: JSON.stringify({
        model,
        temperature: 0,
        max_tokens: options.maxTokens ?? 600,
        messages: [
          { role: "system", content: systemPrompt },
          { role: "user", content: packet },
        ],
      }),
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
  const text = stripThinking(body?.choices?.[0]?.message?.content ?? "");
  if (!text) return { used: false, text: "", reason: "Local model returned an empty answer." };
  return { used: true, text, reason: `${model} via ${root}` };
}
