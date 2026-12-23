import { guardProviderText } from "./provider-argument-guard.mjs";
import { FRIENDLY_STYLE } from "./style.mjs";
import { canRetry, findingNames, mergeNames, namesStill, repairFeedback, requireMaxRetries, strictestVerdict, verificationRecord } from "./verifier-repair.mjs";

const LOOPBACK = new Set(["127.0.0.1", "localhost", "::1"]);

export function isLocalModelUrl(raw) {
  let url;
  try {
    url = new URL(raw);
  } catch {
    return false;
  }
  if (url.protocol !== "http:" && url.protocol !== "https:") return false;
  // Node reports the IPv6 loopback hostname as "[::1]".
  const host = url.hostname.startsWith("[") && url.hostname.endsWith("]") ? url.hostname.slice(1, -1) : url.hostname;
  return LOOPBACK.has(host) || host.endsWith(".localhost");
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
//
// EVIDENCE_CONTRACT sorts every statement into four kinds. Its abstention
// sentence holds an em dash on purpose: it is the one place one is allowed.
export const EVIDENCE_CONTRACT = "Sort every statement under one of four labels, each as a plain line that starts with the label and a colon: Observed, Cited, Hypothesis, Not checked. Use no headings. Observed is only what the Observations list holds. Cited is only what the Cited list holds, and it keeps the record's version, its conditions, and its source. Anything else is a Hypothesis, and you say it is unverified until a read-only collector runs. When the packet lists a precondition that was not observed, repeat its sentence exactly, Insufficient live evidence — run <check> first, with the check named, and do not guess the missing value. That sentence is the one place an em dash is allowed.";

const NOTE_TAKER = "You are a Kafka SRE note taker. Restate only the observations you are given. If a check was not run, say it was not run. Do not invent kubectl flags, Kafka configs, offsets, or remediation commands.";

export const DEFAULT_SYSTEM_PROMPT = NOTE_TAKER + " " + FRIENDLY_STYLE;

// The triage summarizer's prompt. It answers, so it carries the contract.
// triage passes it as defaultSystemPrompt, which an operator's override beats.
export const TRIAGE_SYSTEM_PROMPT = NOTE_TAKER + " " + FRIENDLY_STYLE + " " + EVIDENCE_CONTRACT;

// A provider error is a connection failure, a timeout, or one of these HTTP
// statuses. A successful answer, an empty answer, any other HTTP status, a
// refusal, and a thrown programming error are not provider errors.
const PROVIDER_STATUS = new Set([429, 500, 502, 503, 504]);

// System and undici codes for a dropped or refused connection. A programming
// error has none of these, so it must not be read as "the model was not reached".
const NETWORK_CODES = new Set([
  "EAI_AGAIN",
  "EADDRNOTAVAIL",
  "ECONNABORTED",
  "ECONNREFUSED",
  "ECONNRESET",
  "EHOSTDOWN",
  "EHOSTUNREACH",
  "ENETDOWN",
  "ENETUNREACH",
  "ENOTFOUND",
  "EPIPE",
  "ETIMEDOUT",
  "UND_ERR_BODY_TIMEOUT",
  "UND_ERR_CLOSED",
  "UND_ERR_CONNECT_TIMEOUT",
  "UND_ERR_HEADERS_TIMEOUT",
  "UND_ERR_SOCKET",
]);

function isNetworkError(error) {
  if (!error || typeof error !== "object") return false;
  if (typeof error.code === "string" && NETWORK_CODES.has(error.code)) return true;
  if (Array.isArray(error.errors) && error.errors.some((item) => isNetworkError(item))) return true;
  return false;
}

function isTimeoutError(error) {
  return error?.name === "TimeoutError" || error?.name === "AbortError";
}

// TimeoutError and AbortError are timeouts. A connection failure is the error
// fetch throws, whose cause (or a cause further down) is a network error.
// The thrown error itself being a TypeError or a ReferenceError is not enough.
function transportKind(error) {
  let current = error;
  for (let depth = 0; current && depth < 5; depth += 1) {
    if (isTimeoutError(current)) return "timeout";
    if (depth > 0 && isNetworkError(current)) return "connection";
    current = current.cause;
  }
  return null;
}

function transportResult(error) {
  const kind = transportKind(error);
  if (!kind) return null;
  return {
    used: false,
    text: "",
    reason: kind === "timeout" ? "Local model timed out." : "Local model was not reached.",
    providerError: true,
  };
}

// The question's own settings, copied onto whichever model runs. The model's
// URL, key, API and timeout stay on that model.
function endpointCall(endpoint, shared) {
  const options = { ...endpoint };
  if (shared.fetchImpl) options.fetchImpl = shared.fetchImpl;
  if (Object.prototype.hasOwnProperty.call(shared, "systemPrompt")) options.systemPrompt = shared.systemPrompt;
  if (shared.defaultSystemPrompt !== undefined) options.defaultSystemPrompt = shared.defaultSystemPrompt;
  if (shared.maxTokens !== undefined) options.maxTokens = shared.maxTokens;
  if (shared.configurableBudget === true) options.configurableBudget = true;
  if (options.timeoutMs === undefined && shared.timeoutMs !== undefined) options.timeoutMs = shared.timeoutMs;
  return options;
}

function publicResult(result) {
  const { providerError, ...rest } = result;
  return rest;
}

// A response with text() is the raw provider body. Tool argument JSON in it is
// refused before JSON.parse or response.json() can drop a duplicate key or
// coerce a number. Mocks that only implement json() stay on that path.
export async function readLocalProviderResponse(response) {
  if (response && typeof response.text === "function") {
    const text = await response.text();
    const guarded = guardProviderText(text);
    if (!guarded.forward) {
      return { refused: true, reason: guarded.reason || "Provider tool arguments were refused before parsing." };
    }
    return { refused: false, body: guarded.value };
  }
  return { refused: false, body: await response.json() };
}

// One call to one model. `providerError` is for hybrid routing and is removed
// before the result leaves summarize().
async function completeOne(packet, options) {
  const baseUrl = options.baseUrl ?? process.env.LOCAL_LLM_BASE_URL ?? "";
  const model = options.model ?? process.env.LOCAL_LLM_MODEL ?? "local";
  // A caller that names no endpoint gets the environment's model, and with it
  // the environment's LOCAL_LLM_PREVIEW, the same as environmentProfile().
  const preview = options.preview === true || (options.baseUrl === undefined && process.env.LOCAL_LLM_PREVIEW === "1");
  if (!baseUrl) return { used: false, text: "", reason: "LOCAL_LLM_BASE_URL is unset.", providerError: false };
  const allowRemote = options.allowRemote ?? process.env.LOCAL_LLM_ALLOW_REMOTE === "1";
  if (!isLocalModelUrl(baseUrl) && !allowRemote) {
    return { used: false, text: "", reason: "Refusing a model endpoint that is not on this machine.", providerError: false };
  }

  const fetchImpl = options.fetchImpl ?? globalThis.fetch;
  const apiKey = options.apiKey ?? process.env.LOCAL_LLM_API_KEY ?? "";
  const timeoutMs = options.timeoutMs ?? 30_000;
  const systemPrompt = options.systemPrompt ?? process.env.LOCAL_LLM_SYSTEM_PROMPT ?? options.defaultSystemPrompt ?? DEFAULT_SYSTEM_PROMPT;
  const root = baseUrl.replace(/\/$/, "");
  const api = options.api ?? process.env.LOCAL_LLM_API ?? "openai";
  if (!APIS.includes(api)) return { used: false, text: "", reason: `Unknown model API "${api}". Use one of: ${APIS.join(", ")}.`, providerError: false };
  const request = modelRequest(api, root, apiKey, "chat");
  const maxTokens = options.maxTokens ?? 600;
  // The Messages API gets no temperature unless the caller set one. An explicit
  // 0 is sent. OpenAI-compatible calls, including local oMLX and vLLM, stay at 0.
  const payload = api === "anthropic"
    ? {
      model,
      ...(options.temperature !== undefined ? { temperature: options.temperature } : {}),
      max_tokens: maxTokens,
      system: systemPrompt,
      messages: [{ role: "user", content: packet }],
    }
    : {
      model,
      temperature: options.temperature ?? 0,
      max_tokens: maxTokens,
      ...(options.chatTemplateKwargs ? { chat_template_kwargs: options.chatTemplateKwargs } : {}),
      messages: [{ role: "system", content: systemPrompt }, { role: "user", content: packet }],
    };
  // Request setup stays outside the transport catch. An invalid timeout throws
  // here (TypeError or RangeError) and must not be reported as a provider error.
  const signal = AbortSignal.timeout(timeoutMs);
  const encoded = JSON.stringify(payload);
  let response;
  try {
    response = await fetchImpl(request.url, {
      method: "POST",
      headers: { "content-type": "application/json", ...request.headers },
      body: encoded,
      redirect: "error",
      signal,
    });
  } catch (error) {
    const failure = transportResult(error);
    if (!failure) throw error;
    return failure;
  }
  if (!response.ok) {
    return { used: false, text: "", reason: `Local model returned HTTP ${response.status}.`, providerError: PROVIDER_STATUS.has(response.status) };
  }
  let body;
  try {
    const read = await readLocalProviderResponse(response);
    if (read.refused) {
      return { used: false, text: "", reason: "Provider tool arguments were refused before parsing.", providerError: false };
    }
    body = read.body;
  } catch (error) {
    // Invalid JSON is a programming error. A timeout or a dropped connection
    // while reading the body is a provider error, same as the request itself.
    if (error instanceof SyntaxError || error?.name === "SyntaxError") throw error;
    const failure = transportResult(error);
    if (!failure) throw error;
    return failure;
  }
  // The Messages API answers with a list of blocks; only the text ones are the answer.
  const raw = api === "anthropic"
    ? (Array.isArray(body?.content) ? body.content.filter((block) => block?.type === "text").map((block) => block.text ?? "").join("") : "")
    : body?.choices?.[0]?.message?.content ?? "";
  const text = stripThinking(raw);
  // Anthropic names a token-cap stop max_tokens. OpenAI-compatible APIs name it length.
  const lengthStop = api === "anthropic" ? body?.stop_reason === "max_tokens" : body?.choices?.[0]?.finish_reason === "length";
  if (!text) {
    // Thinking that fills the budget comes back with nothing left after the
    // tags are removed. Name the stop the API reported. A brief-type task can
    // raise its budget in llm.json. A fixed caller, such as a report summary
    // or Curate, cannot, so it is told to turn thinking off.
    if (lengthStop) {
      const stop = api === "anthropic" ? "stop_reason" + "=" + "max_tokens" : "finish_reason" + "=" + "length";
      const advice = options.configurableBudget === true
        ? "Raise maxTokens or taskMaxTokens for this model in config/llm.json, or turn thinking off with chatTemplateKwargs or in the model server."
        : "Turn thinking off for this model, with chatTemplateKwargs in config/llm.json or in the model server.";
      return {
        used: false,
        text: "",
        reason: `The model used all ${maxTokens} tokens before it answered (${stop}). ${advice}`,
        providerError: false,
      };
    }
    return { used: false, text: "", reason: "Local model returned an empty answer.", providerError: false };
  }
  // endpoint is the URL this call used, so a hybrid fallback is labelled from
  // the model that answered. lengthStop is only set when the provider cut the
  // reply; the text itself stays intact for every other caller.
  return {
    used: true,
    text,
    reason: `${model} via ${root}`,
    model,
    endpoint: root,
    ...(lengthStop ? { lengthStop: true } : {}),
    // Set by the model that answered, so a hybrid fallback to a preview local
    // model is a preview answer and an answer from the other model is not.
    ...(preview ? { preview: true } : {}),
    providerError: false,
  };
}

// One question, one answer. mode "single" (and a missing mode) calls the
// selected model and does not fall back. mode "hybrid" tries the remote model
// first, then the local model after a provider error. private: true is a
// kubectl log, a pod log, or other sensitive tool output: hybrid sends that
// only to the local model. The packets in triage, the journal, memory curate,
// and the dashboard (state brief, note, tidy, digest) are reduced facts and
// records, so those callers leave private unset.
export async function summarize(packet, options = {}) {
  if (options.mode !== "hybrid") return publicResult(await completeOne(packet, options));
  if (options.private === true) {
    if (!options.local) return { used: false, text: "", reason: "Hybrid mode has no local model for a private call." };
    return publicResult(await completeOne(packet, endpointCall(options.local, options)));
  }
  if (!options.remote || !options.local) return { used: false, text: "", reason: "Hybrid mode needs a local model and a remote model." };
  const remoteResult = await completeOne(packet, endpointCall(options.remote, options));
  if (!remoteResult.providerError) return publicResult(remoteResult);
  return publicResult(await completeOne(packet, endpointCall(options.local, options)));
}

// The strictest check in one review. An unknown verdict outranks a block, the
// same way strictestVerdict does. The first check of that rank is the one kept.
function decisiveCheck(checks) {
  const rank = { pass: 0, repair: 1, escalate: 2, block: 3 };
  let best = null;
  let bestRank = -1;
  for (const check of checks) {
    const verdict = check?.verdict;
    const next = Object.hasOwn(rank, verdict) ? rank[verdict] : 4;
    if (!best || next > bestRank) {
      best = check;
      bestRank = next;
    }
  }
  return best;
}

// What the repair loop has to keep for the audit record: whether any attempt
// made an HTTP call, the service identity parsed from a reply, and the check
// the final verdict came from. An empty review does not wipe an earlier one.
function absorbContact(state, checks) {
  if (!Array.isArray(checks)) return;
  for (const check of checks) {
    if (check?.sent === true) state.sent = true;
    if (check?.service) state.service = check.service;
  }
  const found = decisiveCheck(checks);
  if (!found) return;
  state.check = found;
  if (found.service) state.service = found.service;
}

function packContact(state) {
  const check = state.check;
  if (!check && state.sent !== true && !state.service) return null;
  return {
    sent: state.sent === true,
    service: state.service ?? null,
    tool: check?.tool ?? null,
    verdict: check?.verdict ?? null,
    claimStatus: check?.claimStatus ?? null,
    codes: Array.isArray(check?.codes) ? check.codes : [],
    rules: Array.isArray(check?.rules) ? check.rules : [],
    failureMode: check?.failureMode ?? null,
  };
}

// summarize() followed by a bounded repair loop. repair.review is the
// deterministic verifier pass, injected by the caller: (text) => ({ text, checks }),
// already rendered so a failing block is stripped and a verifier that cannot be
// trusted is a fail-closed check. This module never talks to the verifier.
// Each review's sent flag and parsed service are kept across repair attempts.
//
// At most maxRetries (0, 1 or 2) more model calls are made, and only when every
// failing check is a plain repair a model could fix. A hard block, an escalate,
// a secret, or a fail-closed check (timeout, unreachable, malformed) stops the
// loop at once. Whatever remains failing is shown only as the reviewed text,
// where the block is already replaced by its banner.
export async function summarizeWithRepair(packet, options = {}, repair = {}) {
  const maxRetries = requireMaxRetries({ maxRetries: repair.maxRetries });
  const review = repair.review;
  const record = (retries, initialVerdict, finalVerdict, outcome) =>
    verificationRecord({ maxRetries, retries, initialVerdict, finalVerdict, outcome, timeoutMs: repair.timeoutMs });

  let answer = await summarize(packet, options);
  if (!answer.used) return { ...answer, verification: record(0, "none", "none", "nothing-to-check") };

  let current = await review(answer.text);
  const contact = { sent: false, service: null, check: null };
  absorbContact(contact, current.checks);
  const initialVerdict = strictestVerdict(current.checks);
  let retries = 0;
  let names = [];
  let outcome = "fail-closed";
  for (let attempt = 0; attempt <= maxRetries; attempt += 1) {
    const failing = current.checks.some((check) => check.verdict !== "pass");
    if (!failing) {
      // A retry whose reply has nothing to check was not verified again, so it
      // is withdrawn, never repaired.
      if (attempt > 0) outcome = current.checks.length === 0 ? "withdrawn" : "repaired";
      else outcome = current.checks.length === 0 ? "nothing-to-check" : "verified";
      break;
    }
    if (retries >= maxRetries || !canRetry(current.checks)) break;
    const feedback = repairFeedback(current.checks, { attempt: retries + 1, maxRetries });
    if (!feedback) break;
    retries += 1;
    names = mergeNames(names, findingNames(current.checks));
    const next = await summarize(`${packet}\n\n${feedback.text}`, options);
    // A model that did not answer leaves the last reviewed text, which is
    // already quarantined, and the last verdict the verifier gave.
    if (!next.used) break;
    const reviewed = await review(next.text);
    // A reply with nothing to check that still names the failing item is not
    // verified advice. It is treated like a retry the model did not answer.
    if (reviewed.checks.length === 0 && namesStill(next.text, names)) break;
    answer = next;
    current = reviewed;
    absorbContact(contact, current.checks);
  }
  return {
    ...answer,
    text: current.text,
    checks: current.checks,
    verification: record(retries, initialVerdict, strictestVerdict(current.checks), outcome),
    verifierContact: packContact(contact),
  };
}
