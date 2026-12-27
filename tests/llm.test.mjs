import assert from "node:assert/strict";
import test from "node:test";
import { ANTHROPIC_VERSION, DEFAULT_SYSTEM_PROMPT, isLocalModelUrl, modelRequest, stripThinking, summarize } from "../src/llm.mjs";

test("only loopback model URLs are local", () => {
  assert.equal(isLocalModelUrl("http://127.0.0.1:11434/v1"), true);
  assert.equal(isLocalModelUrl("http://localhost:8765/v1"), true);
  assert.equal(isLocalModelUrl("http://[::1]:8000/v1"), true);
  assert.equal(isLocalModelUrl("http://omlx.localhost:8000/v1"), true);
  assert.equal(isLocalModelUrl("https://api.deepseek.com/v1"), false);
  assert.equal(isLocalModelUrl("http://10.0.0.5:11434/v1"), false);
  assert.equal(isLocalModelUrl("http://localhost.example.com/v1"), false);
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

function connectionFailure(code = "ECONNREFUSED") {
  const cause = new Error(`connect ${code}`);
  cause.code = code;
  return new TypeError("fetch failed", { cause });
}

function namedFailure(name) {
  const error = new Error(name);
  error.name = name;
  return error;
}

test("a local model that cannot be reached does not throw", async () => {
  const result = await summarize("facts", {
    baseUrl: "http://127.0.0.1:11434/v1",
    fetchImpl: async () => {
      throw connectionFailure();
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
  assert.deepEqual(Object.keys(bodies[0]).sort(), ["max_tokens", "messages", "model", "temperature"]);
  await summarize("facts", { ...base, chatTemplateKwargs: { enable_thinking: false } });
  assert.deepEqual(bodies[2].chat_template_kwargs, { enable_thinking: false });
  assert.equal(bodies[2].max_tokens, 600);
  assert.equal(bodies[2].model, "local");
  assert.equal(bodies[2].temperature, 0);
  assert.ok(Array.isArray(bodies[2].messages));
});

test("an empty answer that used the whole budget names that limit, for both API shapes", async () => {
  const fixedReason = (n, stop) => `The model used all ${n} tokens before it answered (${stop}). Turn thinking off for this model, with chatTemplateKwargs in config/llm.json or in the model server.`;
  const budgetReason = (n, stop) => `The model used all ${n} tokens before it answered (${stop}). Raise maxTokens or taskMaxTokens for this model in config/llm.json, or turn thinking off with chatTemplateKwargs or in the model server.`;
  const openai = (body, extra = {}) => summarize("facts", {
    baseUrl: "http://127.0.0.1:1/v1",
    ...extra,
    fetchImpl: async (_url, init) => {
      const sent = JSON.parse(init.body).max_tokens;
      return { ok: true, json: async () => (typeof body === "function" ? body(sent) : body) };
    },
  });

  const hit = await openai({ choices: [{ message: { content: "<think>only reasoning</think>" }, finish_reason: "length" }] }, { maxTokens: 1500 });
  assert.equal(hit.used, false);
  assert.equal(hit.reason, fixedReason(1500, "finish_reason=length"));
  assert.equal(hit.reason.includes("Raise maxTokens"), false);
  assert.equal("providerError" in hit, false);

  const budget = await openai({ choices: [{ message: { content: null }, finish_reason: "length" }] }, { maxTokens: 1500, configurableBudget: true });
  assert.equal(budget.reason, budgetReason(1500, "finish_reason=length"));

  const bare = await openai({ choices: [{ message: { content: null }, finish_reason: "length" }] });
  assert.equal(bare.reason, fixedReason(600, "finish_reason=length"), "with no maxTokens, N is the 600 sent on a report summary");
  assert.equal(bare.reason.includes("Raise maxTokens"), false);

  const emptyStop = await openai({ choices: [{ message: { content: "" }, finish_reason: "stop" }] }, { maxTokens: 1500 });
  assert.equal(emptyStop.reason, "Local model returned an empty answer.");
  const thinkStop = await openai({ choices: [{ message: { content: "<think>x</think>" }, finish_reason: "stop" }] }, { maxTokens: 1500 });
  assert.equal(thinkStop.reason, "Local model returned an empty answer.");
  const missingReason = await openai({ choices: [{ message: { content: "" } }] }, { maxTokens: 1500 });
  assert.equal(missingReason.reason, "Local model returned an empty answer.");

  const kept = await openai({ choices: [{ message: { content: "<think>x</think>kept" }, finish_reason: "length" }] }, { maxTokens: 1500 });
  assert.equal(kept.used, true);
  assert.equal(kept.text, "kept");

  const anthropicHit = await summarize("facts", {
    api: "anthropic",
    baseUrl: "http://127.0.0.1:1/v1",
    maxTokens: 1800,
    fetchImpl: async () => ({ ok: true, json: async () => ({ stop_reason: "max_tokens", content: [{ type: "thinking", thinking: "plan" }, { type: "text", text: "<think>more</think>" }] }) }),
  });
  assert.equal(anthropicHit.used, false);
  assert.equal(anthropicHit.reason, fixedReason(1800, "stop_reason=max_tokens"));
  assert.equal(anthropicHit.reason.includes("Raise maxTokens"), false);

  const anthropicBudget = await summarize("facts", {
    api: "anthropic",
    baseUrl: "http://127.0.0.1:1/v1",
    maxTokens: 1800,
    configurableBudget: true,
    fetchImpl: async () => ({ ok: true, json: async () => ({ stop_reason: "max_tokens", content: [{ type: "text", text: "" }] }) }),
  });
  assert.equal(anthropicBudget.reason, budgetReason(1800, "stop_reason=max_tokens"));

  const anthropicEmpty = await summarize("facts", {
    api: "anthropic",
    baseUrl: "http://127.0.0.1:1/v1",
    maxTokens: 1800,
    fetchImpl: async () => ({ ok: true, json: async () => ({ stop_reason: "end_turn", content: [] }) }),
  });
  assert.equal(anthropicEmpty.reason, "Local model returned an empty answer.");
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
  assert.deepEqual(call.body, { model: "claude-sonnet-5-5", max_tokens: 300, system: "Be brief.", messages: [{ role: "user", content: "Kafka demo Ready=False" }] });
  assert.equal("temperature" in call.body, false);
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

test("the Messages API omits temperature unless the caller set it, and an OpenAI call stays at 0", async () => {
  const sent = [];
  const anthropicFetch = async (_url, init) => {
    sent.push(JSON.parse(init.body));
    return { ok: true, json: async () => ({ content: [{ type: "text", text: "ok" }] }) };
  };
  const anthropic = { api: "anthropic", baseUrl: "http://127.0.0.1:1/v1", fetchImpl: anthropicFetch };

  await summarize("facts", anthropic);
  assert.equal("temperature" in sent[0], false);

  await summarize("facts", { ...anthropic, temperature: 0 });
  assert.equal("temperature" in sent[1], true);
  assert.equal(sent[1].temperature, 0);

  await summarize("facts", { ...anthropic, temperature: 0.2 });
  assert.equal(sent[2].temperature, 0.2);

  await summarize("facts", {
    baseUrl: "http://127.0.0.1:1/v1",
    fetchImpl: async (_url, init) => {
      sent.push(JSON.parse(init.body));
      return { ok: true, json: async () => ({ choices: [{ message: { content: "ok" } }] }) };
    },
  });
  assert.equal(sent[3].temperature, 0);
});

test("a hosted Messages API endpoint is still refused unless that model says it may leave this machine", async () => {
  let called = false;
  const refused = await summarize("facts", { api: "anthropic", baseUrl: "https://api.anthropic.com", apiKey: "sk-ant-x", allowRemote: false, fetchImpl: async () => { called = true; return { ok: true }; } });
  assert.equal(called, false);
  assert.match(refused.reason, /not on this machine/);
});

const LOCAL = { baseUrl: "http://127.0.0.1:8000/v1", model: "local-id", apiKey: "local-key" };
const REMOTE = { baseUrl: "https://llm.example.com/v1", model: "hosted", apiKey: "remote-key", allowRemote: true };

function hybridCall(fetchImpl) {
  return { mode: "hybrid", local: LOCAL, remote: REMOTE, fetchImpl };
}

function answer(text) {
  return { ok: true, status: 200, async json() { return { choices: [{ message: { content: text } }] }; } };
}

test("single calls the selected model once and does not fall back", async () => {
  let calls = 0;
  const result = await summarize("facts", {
    mode: "single",
    private: true,
    ...REMOTE,
    local: LOCAL,
    fetchImpl: async () => {
      calls += 1;
      return { ok: false, status: 503 };
    },
  });
  assert.equal(calls, 1);
  assert.equal(result.used, false);
  assert.match(result.reason, /HTTP 503/);
  assert.equal("providerError" in result, false);

  calls = 0;
  const missed = await summarize("facts", {
    ...REMOTE,
    local: LOCAL,
    fetchImpl: async () => {
      calls += 1;
      throw connectionFailure();
    },
  });
  assert.equal(calls, 1, "a missing mode is single, so a connection failure stays on that model");
  assert.match(missed.reason, /not reached/);
});

test("hybrid sends an ordinary summary to the remote model, and a private call only to the local model", async () => {
  const seen = [];
  const ordinary = await summarize("ordinary facts", hybridCall(async (url, init) => {
    seen.push({ url: String(url), body: JSON.parse(init.body), authorization: init.headers.authorization });
    return answer("from remote");
  }));
  assert.equal(ordinary.used, true);
  assert.equal(ordinary.text, "from remote");
  assert.equal(ordinary.model, "hosted");
  assert.equal(seen.length, 1);
  assert.equal(seen[0].url, "https://llm.example.com/v1/chat/completions");
  assert.equal(seen[0].authorization, "Bearer remote-key");
  assert.equal(seen[0].body.model, "hosted");
  assert.equal(seen[0].body.messages.at(-1).content, "ordinary facts");

  const priv = [];
  const onlyLocal = await summarize("kubectl logs for the broker", {
    ...hybridCall(async (url, init) => {
      priv.push({ url: String(url), authorization: init.headers.authorization, packet: JSON.parse(init.body).messages.at(-1).content });
      return { ok: false, status: 500 };
    }),
    private: true,
  });
  assert.equal(onlyLocal.used, false);
  assert.match(onlyLocal.reason, /HTTP 500/);
  assert.deepEqual(priv.map((call) => call.url), ["http://127.0.0.1:8000/v1/chat/completions"]);
  assert.equal(priv[0].authorization, "Bearer local-key");
  assert.equal(priv[0].packet, "kubectl logs for the broker");
});

test("hybrid falls back to the local model only after a provider error", async () => {
  for (const status of [429, 500, 502, 503, 504]) {
    const seen = [];
    const result = await summarize("facts", hybridCall(async (url) => {
      seen.push(String(url));
      if (seen.length === 1) return { ok: false, status };
      return answer("from local");
    }));
    assert.equal(result.text, "from local", `HTTP ${status} falls back`);
    assert.equal(result.model, "local-id");
    assert.deepEqual(seen, ["https://llm.example.com/v1/chat/completions", "http://127.0.0.1:8000/v1/chat/completions"]);
  }

  for (const failure of [connectionFailure(), namedFailure("TimeoutError"), namedFailure("AbortError")]) {
    const seen = [];
    const result = await summarize("facts", hybridCall(async (url) => {
      seen.push(String(url));
      if (seen.length === 1) throw failure;
      return answer("from local");
    }));
    assert.equal(result.text, "from local", failure.cause?.code ?? failure.name);
    assert.equal(seen.length, 2);
  }

  for (const status of [400, 401, 403, 404]) {
    let calls = 0;
    const result = await summarize("facts", hybridCall(async () => {
      calls += 1;
      return { ok: false, status };
    }));
    assert.equal(calls, 1, `HTTP ${status} does not fall back`);
    assert.match(result.reason, new RegExp(`HTTP ${status}`));
  }

  let emptyCalls = 0;
  const empty = await summarize("facts", hybridCall(async () => {
    emptyCalls += 1;
    return answer("   ");
  }));
  assert.equal(emptyCalls, 1);
  assert.match(empty.reason, /empty answer/);

  let thrown = 0;
  await assert.rejects(() => summarize("facts", hybridCall(async () => {
    thrown += 1;
    return { ok: true, status: 200, json: async () => { throw new SyntaxError("not json"); } };
  })), SyntaxError);
  assert.equal(thrown, 1, "a programming error does not fall back");

  let refused = 0;
  const blocked = await summarize("facts", {
    mode: "hybrid",
    remote: { ...REMOTE, allowRemote: false },
    local: LOCAL,
    fetchImpl: async () => { refused += 1; return answer("nope"); },
  });
  assert.equal(refused, 0, "a refusal is not a provider error");
  assert.match(blocked.reason, /not on this machine/);
});

test("a fetchImpl ReferenceError does not fall back, and a connection or timeout still does", async () => {
  let calls = 0;
  await assert.rejects(() => summarize("facts", hybridCall(async () => {
    calls += 1;
    throw new ReferenceError("fetchImpl is not defined");
  })), ReferenceError);
  assert.equal(calls, 1, "a ReferenceError stays on the remote call");

  for (const [timeoutMs, name] of [["slow", "TypeError"], [-1, "RangeError"]]) {
    calls = 0;
    await assert.rejects(() => summarize("facts", {
      ...hybridCall(async () => { calls += 1; return answer("unused"); }),
      timeoutMs,
    }), { name });
    assert.equal(calls, 0, `timeoutMs ${timeoutMs} fails before either model is called`);
  }

  for (const failure of [connectionFailure(), namedFailure("TimeoutError"), namedFailure("AbortError")]) {
    const seen = [];
    const result = await summarize("facts", hybridCall(async (url) => {
      seen.push(String(url));
      if (seen.length === 1) throw failure;
      return answer("from local");
    }));
    assert.equal(result.text, "from local", failure.cause?.code ?? failure.name);
    assert.equal(result.model, "local-id");
    assert.deepEqual(seen, ["https://llm.example.com/v1/chat/completions", "http://127.0.0.1:8000/v1/chat/completions"]);
  }
});

test("a body read that times out or drops the connection falls back, and invalid JSON does not", async () => {
  for (const failure of [namedFailure("TimeoutError"), namedFailure("AbortError"), connectionFailure("ECONNRESET")]) {
    const seen = [];
    const result = await summarize("facts", hybridCall(async (url) => {
      seen.push(String(url));
      if (seen.length === 1) return { ok: true, status: 200, async json() { throw failure; } };
      return answer("from local");
    }));
    assert.equal(result.text, "from local", failure.cause?.code ?? failure.name);
    assert.equal(result.model, "local-id");
    assert.deepEqual(seen, ["https://llm.example.com/v1/chat/completions", "http://127.0.0.1:8000/v1/chat/completions"]);
  }

  let calls = 0;
  await assert.rejects(() => summarize("facts", hybridCall(async () => {
    calls += 1;
    return { ok: true, status: 200, json: async () => { throw new SyntaxError("Unexpected token i in JSON at position 0"); } };
  })), SyntaxError);
  assert.equal(calls, 1, "invalid JSON rejects without calling the local model");

  calls = 0;
  await assert.rejects(() => summarize("facts", hybridCall(async () => {
    calls += 1;
    return { ok: true, status: 200, json: async () => { throw new TypeError("body is not a stream"); } };
  })), TypeError);
  assert.equal(calls, 1, "a programming error while reading the body does not fall back");
});

test("the OpenAI wire format is unchanged, and the paths of both APIs are as documented", () => {
  assert.deepEqual(modelRequest("openai", "http://127.0.0.1:8000/v1/", "k", "chat"), { url: "http://127.0.0.1:8000/v1/chat/completions", headers: { authorization: "Bearer k" } });
  assert.deepEqual(modelRequest("openai", "http://127.0.0.1:8000/v1", "", "models"), { url: "http://127.0.0.1:8000/v1/models", headers: {} });
  assert.equal(modelRequest("anthropic", "https://api.anthropic.com", "k", "models").url, "https://api.anthropic.com/v1/models");
  assert.equal(modelRequest("anthropic", "https://gw.example.com/v1", "k", "chat").url, "https://gw.example.com/v1/messages");
});

test("summarize refuses duplicate-key provider tool arguments before parsing and does not fall back in hybrid mode", async () => {
  const innerDup = JSON.stringify({
    choices: [{
      message: {
        content: "should not be used",
        tool_calls: [{ id: "c1", type: "function", function: { name: "lookup_kb", arguments: '{"query":"lag","\\u0071uery":"disk"}' } }],
      },
    }],
  });
  const outerDup = '{"choices":[{"message":{"tool_calls":[{"id":"c1","type":"function","function":{"name":"lookup_kb","arguments":"{\\"query\\":\\"lag\\"}"}}]}}],"choices":[{"message":{"content":"safe"}}]}';
  for (const [label, rawBody] of [["inner duplicate argument key", innerDup], ["outer duplicate tool_calls body", outerDup]]) {
    let calls = 0;
    const result = await summarize("facts", hybridCall(async () => {
      calls += 1;
      return {
        ok: true,
        status: 200,
        text: async () => rawBody,
        json: async () => { throw new Error("json() should not run before raw guard"); },
      };
    }));
    assert.equal(calls, 1, `${label} must not fall back to local model`);
    assert.equal(result.used, false, label);
    assert.equal(result.text, "", label);
    assert.equal(result.reason, "Provider tool arguments were refused before parsing.", label);
  }

  // A valid text() response without refused tool calls still succeeds via the raw path.
  const ok = await summarize("facts", {
    baseUrl: "http://127.0.0.1:11434/v1",
    fetchImpl: async () => ({
      ok: true,
      status: 200,
      text: async () => JSON.stringify({ choices: [{ message: { content: "All brokers ready." } }] }),
      json: async () => { throw new Error("json() should not run when text() exists"); },
    }),
  });
  assert.equal(ok.used, true);
  assert.equal(ok.text, "All brokers ready.");
});
