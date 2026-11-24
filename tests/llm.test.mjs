import assert from "node:assert/strict";
import test from "node:test";
import { DEFAULT_SYSTEM_PROMPT, isLocalModelUrl, stripThinking, summarize } from "../src/llm.mjs";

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
