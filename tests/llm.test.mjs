import assert from "node:assert/strict";
import test from "node:test";
import { ANTHROPIC_VERSION, DEFAULT_SYSTEM_PROMPT, isLocalModelUrl, modelRequest, stripThinking, summarize } from "../src/llm.mjs";

test("only loopback model URLs are local", () => {
  assert.equal(isLocalModelUrl("http://127.0.0.1:11434/v1"), true);
  assert.equal(isLocalModelUrl("http://localhost:8765/v1"), true);
  assert.equal(isLocalModelUrl("https://api.deepseek.com/v1"), false);
  assert.equal(isLocalModelUrl("http://10.0.0.5:11434/v1"), false);
});

test("a remote model is refused before any request", async () => {
  const previous = process.env.LOCAL_LLM_ALLOW_REMOTE;
  delete process.env.LOCAL_LLM_ALLOW_REMOTE;
  let called = false;
  const result = await summarize("facts", {
    baseUrl: "https://api.openai.com/v1",
    fetchImpl: async () => {
      called = true;
      return { ok: true };
    },
  });
  if (previous === undefined) delete process.env.LOCAL_LLM_ALLOW_REMOTE;
  else process.env.LOCAL_LLM_ALLOW_REMOTE = previous;
  assert.equal(called, false);
  assert.equal(result.used, false);
  assert.match(result.reason, /not on this machine/);
});

test("thinking blocks are removed from a local answer", async () => {
  let init;
  const result = await summarize("Kafka demo Ready=False", {
    baseUrl: "http://127.0.0.1:11434/v1",
    model: "qwen3.8:27b",
    fetchImpl: async (_url, options) => {
      init = options;
      return {
        ok: true,
        json: async () => ({ choices: [{ message: { content: "<think>secret plan</think>\nReady is false." } }] }),
      };
    },
  });
  assert.equal(result.used, true);
  assert.equal(result.text, "Ready is false.");
  assert.equal(init.redirect, "error");
  assert.equal(stripThinking("<think>x</think>y"), "y");
});

test("a local model that cannot be reached does not throw", async () => {
  const result = await summarize("facts", {
    baseUrl: "http://127.0.0.1:11434/v1",
    fetchImpl: async () => {
      throw new Error("connect ECONNREFUSED");
    },
  });
  assert.equal(result.used, false);
  assert.match(result.reason, /not reached/);
});

test("timeoutMs is forwarded to AbortSignal.timeout, defaulting to 30s", async () => {
  const seen = [];
  const original = AbortSignal.timeout;
  AbortSignal.timeout = (ms) => {
    seen.push(ms);
    return original.call(AbortSignal, ms);
  };
  try {
    await summarize("facts", {
      baseUrl: "http://127.0.0.1:11434/v1",
      fetchImpl: async () => ({ ok: true, json: async () => ({ choices: [{ message: { content: "ok" } }] }) }),
    });
    await summarize("facts", {
      baseUrl: "http://127.0.0.1:11434/v1",
      timeoutMs: 10 * 60_000,
      fetchImpl: async () => ({ ok: true, json: async () => ({ choices: [{ message: { content: "ok" } }] }) }),
    });
  } finally {
    AbortSignal.timeout = original;
  }
  assert.deepEqual(seen, [30_000, 600_000]);
});

test("the system prompt defaults to the harness's own guardrail text", async () => {
  let body;
  await summarize("facts", {
    baseUrl: "http://127.0.0.1:11434/v1",
    fetchImpl: async (_url, options) => {
      body = JSON.parse(options.body);
      return { ok: true, json: async () => ({ choices: [{ message: { content: "ok" } }] }) };
    },
  });
  assert.equal(body.messages[0].role, "system");
  assert.equal(body.messages[0].content, DEFAULT_SYSTEM_PROMPT);
});

test("LOCAL_LLM_SYSTEM_PROMPT overrides the default, and options.systemPrompt overrides both", async () => {
  const previous = process.env.LOCAL_LLM_SYSTEM_PROMPT;
  process.env.LOCAL_LLM_SYSTEM_PROMPT = "Reply tersely.";
  try {
    let body;
    await summarize("facts", {
      baseUrl: "http://127.0.0.1:11434/v1",
      fetchImpl: async (_url, options) => {
        body = JSON.parse(options.body);
        return { ok: true, json: async () => ({ choices: [{ message: { content: "ok" } }] }) };
      },
    });
    assert.equal(body.messages[0].content, "Reply tersely.");

    let bodyWithExplicitOverride;
    await summarize("facts", {
      baseUrl: "http://127.0.0.1:11434/v1",
      systemPrompt: "Explicit wins.",
      fetchImpl: async (_url, options) => {
        bodyWithExplicitOverride = JSON.parse(options.body);
        return { ok: true, json: async () => ({ choices: [{ message: { content: "ok" } }] }) };
      },
    });
    assert.equal(bodyWithExplicitOverride.messages[0].content, "Explicit wins.");
  } finally {
    if (previous === undefined) delete process.env.LOCAL_LLM_SYSTEM_PROMPT;
    else process.env.LOCAL_LLM_SYSTEM_PROMPT = previous;
  }
});

test("the length of the answer is the task's to set, and a report summary keeps its 600", async () => {
  const bodies = [];
  const fetchImpl = async (url, init) => {
    bodies.push(JSON.parse(init.body));
    return { ok: true, status: 200, async json() { return { choices: [{ message: { content: "ok" } }] }; } };
  };
  const base = { baseUrl: "http://127.0.0.1:1/v1", fetchImpl };
  await summarize("facts", base);
  await summarize("facts", { ...base, maxTokens: 1200 });
  assert.deepEqual(bodies.map((body) => body.max_tokens), [600, 1200]);
});

test("the Messages API is spoken as itself: its path, its key header, its body and its answer", async () => {
  const seen = [];
  const answer = { content: [{ type: "thinking", thinking: "plan" }, { type: "text", text: "Ready is " }, { type: "text", text: "false." }] };
  const fetchImpl = async (url, init) => { seen.push({ url, init, body: JSON.parse(init.body) }); return { ok: true, json: async () => answer }; };
  const options = { api: "anthropic", baseUrl: "https://api.anthropic.com", model: "claude-sonnet-5-5", apiKey: "sk-ant-x", allowRemote: true, systemPrompt: "Be brief.", maxTokens: 300, fetchImpl };

  const result = await summarize("Kafka demo Ready=False", options);
  assert.equal(result.used, true);
  assert.equal(result.text, "Ready is false.", "only the text blocks, joined");
  const [call] = seen;
  assert.equal(call.url, "https://api.anthropic.com/v1/messages");
  assert.equal(call.init.headers["x-api-key"], "sk-ant-x");
  assert.equal(call.init.headers["anthropic-version"], ANTHROPIC_VERSION);
  assert.equal("authorization" in call.init.headers, false, "no bearer header on this API");
  assert.deepEqual(call.body, { model: "claude-sonnet-5-5", temperature: 0, max_tokens: 300, system: "Be brief.", messages: [{ role: "user", content: "Kafka demo Ready=False" }] });
  assert.equal("tools" in call.body, false, "one question, no tools");

  // A base URL that already ends in /v1 gives the same path, and no key sends no key header.
  await summarize("x", { ...options, baseUrl: "https://gw.example.com/v1/", apiKey: "" });
  assert.equal(seen[1].url, "https://gw.example.com/v1/messages");
  assert.equal("x-api-key" in seen[1].init.headers, false);

  // A reply with no text, an HTTP error and an unknown API all say so rather than throw.
  assert.match((await summarize("x", { ...options, fetchImpl: async () => ({ ok: true, json: async () => ({ content: [] }) }) })).reason, /empty answer/);
  assert.match((await summarize("x", { ...options, fetchImpl: async () => ({ ok: false, status: 401 }) })).reason, /HTTP 401/);
  const unknown = await summarize("x", { ...options, api: "gemini" });
  assert.equal(unknown.used, false);
  assert.match(unknown.reason, /Unknown model API "gemini"/);
});

test("a hosted Messages API endpoint is still refused unless that model says it may leave this machine", async () => {
  let called = false;
  const refused = await summarize("facts", { api: "anthropic", baseUrl: "https://api.anthropic.com", apiKey: "sk-ant-x", allowRemote: false, fetchImpl: async () => { called = true; return { ok: true }; } });
  assert.equal(called, false);
  assert.match(refused.reason, /not on this machine/);
});

test("the OpenAI wire format is unchanged, and the paths of both APIs are as documented", () => {
  assert.deepEqual(modelRequest("openai", "http://127.0.0.1:8000/v1/", "k", "chat"), { url: "http://127.0.0.1:8000/v1/chat/completions", headers: { authorization: "Bearer k" } });
  assert.deepEqual(modelRequest("openai", "http://127.0.0.1:8000/v1", "", "models"), { url: "http://127.0.0.1:8000/v1/models", headers: {} });
  assert.equal(modelRequest("anthropic", "https://api.anthropic.com", "k", "models").url, "https://api.anthropic.com/v1/models");
  assert.equal(modelRequest("anthropic", "https://gw.example.com/v1", "k", "chat").url, "https://gw.example.com/v1/messages");
});
