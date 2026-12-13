import assert from "node:assert/strict";
import { mkdtemp, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { isLocalModelUrl, summarize } from "../src/llm.mjs";
import {
  ENV_PROFILE,
  environmentProfile,
  listProfiles,
  loadLlmConfig,
  loadModelEnv,
  modelRequestOptions,
  normalizeLlmConfig,
  probeEnv,
  readSelection,
  resolveLlm,
  summarizeOptions,
  briefTokenBudget,
  writeSelection,
} from "../src/models.mjs";

const MODELS = [
  { name: "omlx", label: "oMLX", baseUrl: "http://127.0.0.1:8000/v1/", model: "big", apiKeyEnv: "OMLX_API_KEY", timeoutSeconds: 600 },
  { name: "ollama", baseUrl: "http://127.0.0.1:11434/v1", model: "small" },
];
const ENV = { LOCAL_LLM_BASE_URL: "http://127.0.0.1:9000/v1", LOCAL_LLM_MODEL: "from-env", LOCAL_LLM_API_KEY: "env-key", OMLX_API_KEY: "omlx-key" };

async function dir() {
  return mkdtemp(path.join(tmpdir(), "kafka-sre-llm-"));
}

test("a config names its models, fills in what is left out, and keeps no secret", () => {
  const config = normalizeLlmConfig({ default: "omlx", models: MODELS });
  assert.equal(config.default, "omlx");
  assert.deepEqual([config.mode, config.local, config.remote], ["single", "", ""], "a missing mode is single and does not require local or remote");
  assert.deepEqual(config.models[0], { name: "omlx", label: "oMLX", baseUrl: "http://127.0.0.1:8000/v1", api: "openai", model: "big", apiKeyEnv: "OMLX_API_KEY", systemPrompt: undefined, timeoutMs: 600_000, allowRemote: false, maxTokens: undefined, taskMaxTokens: undefined });
  assert.deepEqual([config.models[1].label, config.models[1].apiKeyEnv, config.models[1].timeoutMs], ["ollama", "", undefined], "the label is the name; no key variable means none");
  assert.equal(normalizeLlmConfig({ models: [{ name: "a", baseUrl: "http://x" }] }).models[0].model, "local");
  assert.equal(normalizeLlmConfig({ enabled: false, models: MODELS }), null);
});

test("a config that is wrong says what to fix", () => {
  const good = { name: "a", baseUrl: "http://127.0.0.1:1/v1" };
  const cases = [
    [[], /object/],
    [{}, /needs "models"/],
    [{ models: [] }, /at least one model/],
    [{ models: ["x"] }, /must be an object/],
    [{ models: [{ ...good, name: "" }] }, /needs a "name"/],
    [{ models: [{ ...good, name: "a b" }] }, /needs a "name"/],
    [{ models: [{ ...good, name: "env" }] }, /LOCAL_LLM_\* variables/],
    [{ models: [good, good] }, /two models named "a"/],
    [{ models: [{ name: "a" }] }, /needs "baseUrl"/],
    [{ models: [{ name: "a", baseUrl: "nope" }] }, /needs "baseUrl"/],
    [{ models: [{ name: "a", baseUrl: "ftp://x/y" }] }, /http or https/],
    [{ models: [{ name: "a", baseUrl: "http://u:p@127.0.0.1/v1" }] }, /user name or password/],
    [{ models: [{ ...good, apiKey: "sk-secret" }] }, /do not put an API key in the file/],
    [{ models: [{ ...good, apiKeyEnv: "not a name" }] }, /apiKeyEnv/],
    [{ models: [{ ...good, timeoutSeconds: 0 }] }, /timeoutSeconds/],
    [{ models: [{ ...good, timeoutSeconds: 4000 }] }, /timeoutSeconds/],
    [{ models: [{ ...good, maxTokens: 99 }] }, /maxTokens/],
    [{ models: [{ ...good, maxTokens: 8001 }] }, /maxTokens/],
    [{ models: [{ ...good, maxTokens: 1500.5 }] }, /maxTokens/],
    [{ models: [{ ...good, maxTokens: "1500" }] }, /maxTokens/],
    [{ models: [{ ...good, taskMaxTokens: [] }] }, /taskMaxTokens/],
    [{ models: [{ ...good, taskMaxTokens: { notes: 1500 } }] }, /taskMaxTokens/],
    [{ models: [{ ...good, taskMaxTokens: { note: 50 } }] }, /taskMaxTokens\.note/],
    [{ models: [{ ...good, systemPrompt: 5 }] }, /systemPrompt/],
    [{ default: "ghost", models: [good] }, /"default" names "ghost"/],
  ];
  for (const [value, message] of cases) assert.throws(() => normalizeLlmConfig(value), message, JSON.stringify(value).slice(0, 80));
  assert.doesNotThrow(() => normalizeLlmConfig({ default: ENV_PROFILE, models: [good] }), "the default may be the environment's model");
});

test("maxTokens and taskMaxTokens are optional whole-number budgets", () => {
  const good = { name: "a", baseUrl: "http://127.0.0.1:1/v1" };
  const config = normalizeLlmConfig({ models: [{ ...good, maxTokens: 1500, taskMaxTokens: { brief: 1600, digest: 1400, note: 700, tidy: 1800 } }] });
  assert.equal(config.models[0].maxTokens, 1500);
  assert.deepEqual(config.models[0].taskMaxTokens, { brief: 1600, digest: 1400, note: 700, tidy: 1800 });
  assert.equal(normalizeLlmConfig({ models: [{ ...good, maxTokens: 100 }] }).models[0].maxTokens, 100);
  assert.equal(normalizeLlmConfig({ models: [{ ...good, maxTokens: 8000 }] }).models[0].maxTokens, 8000);
  assert.equal(normalizeLlmConfig({ models: [{ ...good, taskMaxTokens: { note: 100 } }] }).models[0].taskMaxTokens.note, 100);
  assert.equal(normalizeLlmConfig({ models: [{ ...good, taskMaxTokens: { tidy: 8000 } }] }).models[0].taskMaxTokens.tidy, 8000);
  assert.equal(normalizeLlmConfig({ models: [{ ...good, taskMaxTokens: {} }] }).models[0].taskMaxTokens, undefined);
  assert.equal(normalizeLlmConfig({ models: [{ ...good, maxTokens: null, taskMaxTokens: null }] }).models[0].maxTokens, undefined);
  const profile = listProfiles(config, {})[0];
  assert.equal(profile.maxTokens, 1500);
  assert.deepEqual(profile.taskMaxTokens, config.models[0].taskMaxTokens);
  const options = summarizeOptions(profile);
  assert.equal(options.maxTokens, undefined, "a report summary does not inherit the brief budget");
  assert.deepEqual(options.briefTokens, { maxTokens: 1500, taskMaxTokens: profile.taskMaxTokens });
});

test("briefTokenBudget accepts only the four brief tasks and ignores a prototype key", () => {
  assert.throws(() => briefTokenBudget({}, "curate"), /brief, digest, note, and tidy/);
  assert.throws(() => briefTokenBudget({}, "toString"), /brief, digest, note, and tidy/);
  const inherited = Object.create({ brief: 4000 });
  assert.equal(briefTokenBudget({ taskMaxTokens: inherited }, "brief"), 1500);
  assert.equal(briefTokenBudget({ taskMaxTokens: inherited, maxTokens: 2000 }, "brief"), 2000);
  const own = Object.create({ brief: 4000 });
  own.note = 700;
  assert.equal(briefTokenBudget({ taskMaxTokens: own }, "note"), 700);
  assert.equal(briefTokenBudget({ taskMaxTokens: own }, "brief"), 1500);
  const stored = normalizeLlmConfig({ models: [{ name: "a", baseUrl: "http://127.0.0.1:1/v1", taskMaxTokens: inherited }] });
  assert.equal(stored.models[0].taskMaxTokens, undefined);
});

test("no file means no config; a broken one says so", async () => {
  const d = await dir();
  assert.equal(await loadLlmConfig(path.join(d, "none.json")), null);
  await writeFile(path.join(d, "bad.json"), "{nope", "utf8");
  await assert.rejects(() => loadLlmConfig(path.join(d, "bad.json")), /not valid JSON/);
  await writeFile(path.join(d, "ok.json"), JSON.stringify({ models: MODELS }), "utf8");
  assert.equal((await loadLlmConfig(path.join(d, "ok.json"))).models.length, 2);
});

test("the LOCAL_LLM_* variables are a model of their own, listed last", () => {
  assert.equal(environmentProfile({}), null, "no URL, no model");
  const fromEnv = environmentProfile(ENV);
  assert.deepEqual([fromEnv.name, fromEnv.baseUrl, fromEnv.model, fromEnv.apiKey], [ENV_PROFILE, "http://127.0.0.1:9000/v1", "from-env", "env-key"]);
  const profiles = listProfiles(normalizeLlmConfig({ models: MODELS }), ENV);
  assert.deepEqual(profiles.map((p) => p.name), ["omlx", "ollama", "env"]);
  assert.deepEqual(listProfiles(null, ENV).map((p) => p.name), ["env"], "with no file, just the environment's model, as always");
  assert.deepEqual(listProfiles(null, {}), []);
});

test("a model's key comes from the variable it names, and never from another model's", () => {
  const profiles = listProfiles(normalizeLlmConfig({ models: MODELS }), ENV);
  const [omlx, ollama, fromEnv] = profiles;
  assert.equal(omlx.apiKey, "omlx-key", "read from OMLX_API_KEY");
  assert.equal(ollama.apiKey, "", "names no variable, so has no key, not LOCAL_LLM_API_KEY");
  assert.equal(fromEnv.apiKey, "env-key");
  assert.equal(listProfiles(normalizeLlmConfig({ models: MODELS }), { OMLX_API_KEY: undefined })[0].apiKey, "", "a variable that is not set is an empty key");
  assert.equal(JSON.stringify(summarizeOptions(ollama)).includes("env-key"), false);
});

test("which model is used: chosen, then the file's default, then the environment, then the first", async () => {
  const d = await dir();
  const configFile = path.join(d, "llm.json");
  const stateFile = path.join(d, "llm-state.json");
  const resolve = (env, name) => resolveLlm({ configFile, stateFile, env, name });

  // Nothing at all.
  let r = await resolve({});
  assert.deepEqual([r.profile, r.how], [null, "none configured"]);
  // No file, only the environment: exactly what it has always done.
  r = await resolve(ENV);
  assert.deepEqual([r.profile.name, r.how], ["env", "the LOCAL_LLM_* variables"]);

  // A file with no default: the environment is still the fallback.
  await writeFile(configFile, JSON.stringify({ models: MODELS }), "utf8");
  r = await resolve(ENV);
  assert.equal(r.profile.name, "env");
  // ...and with no environment, the first in the file.
  r = await resolve({});
  assert.deepEqual([r.profile.name, r.how], ["omlx", "the first model in llm.json"]);

  // A default in the file beats the environment.
  await writeFile(configFile, JSON.stringify({ default: "ollama", models: MODELS }), "utf8");
  r = await resolve(ENV);
  assert.deepEqual([r.profile.name, r.how], ["ollama", "the default in llm.json"]);

  // A choice beats the default.
  await writeSelection(stateFile, "omlx");
  r = await resolve(ENV);
  assert.deepEqual([r.profile.name, r.how], ["omlx", "chosen"]);
  // ...and the environment's model can be chosen like any other.
  await writeSelection(stateFile, "env");
  assert.equal((await resolve(ENV)).profile.name, "env");

  // A choice made now (a --llm flag) beats the saved one, and an unknown name says what there is.
  r = await resolve(ENV, "ollama");
  assert.deepEqual([r.profile.name, r.how], ["ollama", "chosen for this command"]);
  await assert.rejects(() => resolve(ENV, "ghost"), /Unknown model "ghost"\. Choose one of: omlx, ollama, env/);

  // A saved choice that is no longer configured falls back, and says so.
  await writeSelection(stateFile, "removed");
  r = await resolve(ENV);
  assert.equal(r.profile.name, "ollama");
  assert.match(r.how, /the default in llm\.json \("removed" is no longer configured\)/);
});

test("the saved choice survives a round trip and a garbage file is no choice", async () => {
  const d = await dir();
  const file = path.join(d, "sub", "llm.json");
  assert.equal(await readSelection(file), "");
  await writeSelection(file, "omlx");
  assert.equal(await readSelection(file), "omlx");
  await writeFile(file, "not json", "utf8");
  assert.equal(await readSelection(file), "");
  await writeFile(file, JSON.stringify({ selected: 5 }), "utf8");
  assert.equal(await readSelection(file), "");
});

test("a request carries only the chosen model's key, URL and prompt", async () => {
  const profiles = listProfiles(normalizeLlmConfig({ models: [...MODELS, { name: "custom", baseUrl: "http://127.0.0.1:7/v1", systemPrompt: "Be brief.", timeoutSeconds: 5 }] }), ENV);
  const seen = [];
  const fetchImpl = async (url, init) => {
    seen.push({ url: String(url), headers: init.headers, body: JSON.parse(init.body) });
    return { ok: true, status: 200, async json() { return { choices: [{ message: { content: "restated" } }] }; } };
  };
  const use = (name) => summarize("packet", { ...summarizeOptions(profiles.find((p) => p.name === name)), fetchImpl });

  // LOCAL_LLM_API_KEY really is set in this process, which is what summarize falls back to when it
  // is not given a key: a model with no key of its own must not pick it up.
  const saved = { key: process.env.LOCAL_LLM_API_KEY, prompt: process.env.LOCAL_LLM_SYSTEM_PROMPT };
  process.env.LOCAL_LLM_API_KEY = "process-env-key";
  process.env.LOCAL_LLM_SYSTEM_PROMPT = "process-env-prompt";
  try {
    assert.equal((await use("omlx")).used, true);
    assert.deepEqual([seen[0].url, seen[0].headers.authorization, seen[0].body.model], ["http://127.0.0.1:8000/v1/chat/completions", "Bearer omlx-key", "big"]);
    await use("ollama");
    assert.equal("authorization" in seen[1].headers, false, "no key of its own, so none is sent, even with LOCAL_LLM_API_KEY set");
    assert.equal(seen[1].url, "http://127.0.0.1:11434/v1/chat/completions");
    await use("custom");
    assert.equal(seen[2].body.messages[0].content, "Be brief.", "its own prompt wins over LOCAL_LLM_SYSTEM_PROMPT");
    assert.equal("authorization" in seen[2].headers, false);
    await use("env");
    assert.deepEqual([seen[3].url, seen[3].headers.authorization], ["http://127.0.0.1:9000/v1/chat/completions", "Bearer env-key"], "the environment's model uses the environment's key");
  } finally {
    for (const [name, value] of [["LOCAL_LLM_API_KEY", saved.key], ["LOCAL_LLM_SYSTEM_PROMPT", saved.prompt]]) {
      if (value === undefined) delete process.env[name];
      else process.env[name] = value;
    }
  }
});

test("a model that is not on this machine is refused unless it says it may be", async () => {
  const remote = (extra) => listProfiles(normalizeLlmConfig({ models: [{ name: "far", baseUrl: "https://llm.example.com/v1", ...extra }] }), {})[0];
  let called = 0;
  const fetchImpl = async () => { called += 1; return { ok: true, status: 200, async json() { return { choices: [{ message: { content: "ok" } }] }; } }; };
  const refused = await summarize("p", { ...summarizeOptions(remote({})), fetchImpl });
  assert.deepEqual([refused.used, called], [false, 0]);
  assert.match(refused.reason, /not on this machine/);
  const allowed = await summarize("p", { ...summarizeOptions(remote({ allowRemote: true })), fetchImpl });
  assert.deepEqual([allowed.used, called], [true, 1]);
});

test("the status probe reads the chosen model, and nothing when there is none", () => {
  const [omlx] = listProfiles(normalizeLlmConfig({ models: MODELS }), ENV);
  assert.deepEqual(probeEnv(omlx), { LOCAL_LLM_BASE_URL: "http://127.0.0.1:8000/v1", LOCAL_LLM_API: "openai", LOCAL_LLM_MODEL: "big", LOCAL_LLM_API_KEY: "omlx-key", LOCAL_LLM_ALLOW_REMOTE: "" });
  assert.deepEqual(probeEnv(null), {});
  assert.equal(summarizeOptions(null) && Object.keys(summarizeOptions(null)).length, 0);
});

test("loadModelEnv reads only the model's variables from a .env, and never the rest", async () => {
  const d = await dir();
  const file = path.join(d, ".env");
  await writeFile(file, [
    "# a comment",
    "SLACK_WEBHOOK_URL=https://hooks.example/secret",
    "JIRA_API_TOKEN=jira-secret",
    "export LOCAL_LLM_BASE_URL=http://127.0.0.1:8000/v1",
    'LOCAL_LLM_MODEL="my model"   ',
    "LOCAL_LLM_API_KEY='k#1' # trailing comment",
    "LOCAL_LLM_TIMEOUT=5 # a note",
    "OMLX_API_KEY=omlx-secret",
    "OTHER_KEY=not-the-models",
    "local_llm_lowercase=ignored",
    "this is not an assignment",
    "",
  ].join("\n"), "utf8");
  const configFile = path.join(d, "llm.json");
  await writeFile(configFile, JSON.stringify({ models: [{ name: "a", baseUrl: "http://127.0.0.1:1/v1", apiKeyEnv: "OMLX_API_KEY" }] }), "utf8");

  const env = {};
  const loaded = await loadModelEnv(file, { env, configFile });
  assert.deepEqual(env, {
    LOCAL_LLM_BASE_URL: "http://127.0.0.1:8000/v1",
    LOCAL_LLM_MODEL: "my model",
    LOCAL_LLM_API_KEY: "k#1",
    LOCAL_LLM_TIMEOUT: "5",
    OMLX_API_KEY: "omlx-secret",
  }, "the model's, with quotes and comments handled, and a key variable the config names");
  assert.deepEqual(loaded.sort(), Object.keys(env).sort(), "it reports names, never values");
  for (const never of ["SLACK_WEBHOOK_URL", "JIRA_API_TOKEN", "OTHER_KEY", "local_llm_lowercase"]) assert.equal(never in env, false, `${never} stays unread`);

  // Without a config, a key variable that only the config names is not loaded either.
  const bare = {};
  await loadModelEnv(file, { env: bare });
  assert.equal("OMLX_API_KEY" in bare, false);
  assert.equal(bare.LOCAL_LLM_MODEL, "my model");

  // What is already in the environment wins, unless it is empty.
  const set = { LOCAL_LLM_MODEL: "from-env", LOCAL_LLM_BASE_URL: "" };
  await loadModelEnv(file, { env: set });
  assert.deepEqual([set.LOCAL_LLM_MODEL, set.LOCAL_LLM_BASE_URL], ["from-env", "http://127.0.0.1:8000/v1"]);

  // No file is no error, and a config that is wrong only means no extra names.
  assert.deepEqual(await loadModelEnv(path.join(d, "none.env"), { env: {} }), []);
  await writeFile(configFile, "{nope", "utf8");
  const tolerant = {};
  await loadModelEnv(file, { env: tolerant, configFile });
  assert.equal(tolerant.LOCAL_LLM_MODEL, "my model");
});

test("a model says which API it speaks; openai is the default and anything else is refused", () => {
  const claude = { name: "claude", api: "anthropic", baseUrl: "https://api.anthropic.com", model: "claude-sonnet-5-5", apiKeyEnv: "ANTHROPIC_API_KEY", allowRemote: true };
  const config = normalizeLlmConfig({ models: [claude, MODELS[0]] });
  assert.deepEqual(config.models.map((m) => m.api), ["anthropic", "openai"]);
  assert.throws(() => normalizeLlmConfig({ models: [{ ...claude, api: "gemini" }] }), /"api" must be one of: openai, anthropic/);

  const [profile] = listProfiles(config, { ANTHROPIC_API_KEY: "sk-ant-x" });
  assert.equal(profile.api, "anthropic");
  assert.equal(summarizeOptions(profile).api, "anthropic");
  assert.equal(probeEnv(profile).LOCAL_LLM_API, "anthropic");
  assert.equal(summarizeOptions(profile).apiKey, "sk-ant-x");

  // The LOCAL_LLM_* model can say it too, and an unknown value is the default, not a surprise.
  assert.equal(environmentProfile({ LOCAL_LLM_BASE_URL: "https://gw.example.com", LOCAL_LLM_API: "anthropic" }).api, "anthropic");
  assert.equal(environmentProfile({ LOCAL_LLM_BASE_URL: "https://gw.example.com", LOCAL_LLM_API: "nonsense" }).api, "openai");
  assert.equal(environmentProfile({ LOCAL_LLM_BASE_URL: "https://gw.example.com" }).api, "openai");
});

test("a key named by an anthropic model is read from .env for a cron run, like any other", async () => {
  const d = await dir();
  const configFile = path.join(d, "llm.json");
  await writeFile(configFile, JSON.stringify({ models: [{ name: "claude", api: "anthropic", baseUrl: "https://api.anthropic.com", model: "m", apiKeyEnv: "ANTHROPIC_API_KEY", allowRemote: true }] }), "utf8");
  const envFile = path.join(d, ".env");
  await writeFile(envFile, "ANTHROPIC_API_KEY=sk-ant-x\nLOCAL_LLM_API=anthropic\nSLACK_WEBHOOK_URL=https://hooks.example.com/x\n", "utf8");
  const env = {};
  await loadModelEnv(envFile, { env, configFile });
  assert.deepEqual(env, { ANTHROPIC_API_KEY: "sk-ant-x", LOCAL_LLM_API: "anthropic" }, "the key and the API, and nothing else");
});

test("the shipped config/llm.example.json is valid, carries no key, and shows both APIs", async () => {
  const file = new URL("../config/llm.example.json", import.meta.url);
  const config = normalizeLlmConfig(JSON.parse(await (await import("node:fs/promises")).readFile(file, "utf8")));
  assert.equal(config.default, "omlx");
  assert.equal(config.mode, "single", "the shipped example has no mode, so it stays single");
  assert.equal(config.models[0].maxTokens, 1500);
  assert.deepEqual(config.models[0].taskMaxTokens, { brief: 1500, digest: 1500, note: 1500, tidy: 1500 });
  assert.equal(config.models[1].maxTokens, undefined, "a model may leave the budget unset");
  assert.deepEqual(config.models.map((m) => [m.name, m.api]), [["omlx", "openai"], ["ollama", "openai"], ["claude", "anthropic"], ["gateway", "anthropic"]]);
  for (const hosted of config.models.filter((m) => m.api === "anthropic")) assert.equal(hosted.allowRemote, true, `${hosted.name} says it leaves the machine`);
  assert.equal(config.models.filter((m) => m.allowRemote).length, 2, "only the hosted ones may leave");
  assert.equal(JSON.stringify(config).includes("sk-"), false);
});

const HOSTED = { name: "claude", api: "anthropic", baseUrl: "https://api.anthropic.com", model: "claude-sonnet-5-5", apiKeyEnv: "ANTHROPIC_API_KEY", allowRemote: true };
const HYBRID_MODELS = [
  { name: "omlx", baseUrl: "http://127.0.0.1:8000/v1", model: "local-id", apiKeyEnv: "OMLX_API_KEY" },
  { name: "ollama", baseUrl: "http://127.0.0.1:11434/v1", model: "small" },
  HOSTED,
];

test("single does not require local or remote, and hybrid rejects a pair that is not local plus allowRemote", () => {
  const loopback = { name: "omlx", baseUrl: "http://127.0.0.1:8000/v1" };
  assert.equal(normalizeLlmConfig({ mode: "single", models: [loopback] }).mode, "single");
  assert.deepEqual(
    [normalizeLlmConfig({ mode: "single", local: "missing", remote: "also", models: [loopback] }).local, normalizeLlmConfig({ models: [HOSTED] }).mode],
    ["", "single"],
    "names on a single file are ignored, and a missing mode is single",
  );
  assert.throws(() => normalizeLlmConfig({ mode: "both", models: [loopback] }), /"mode" must be "single" or "hybrid"/);
  assert.throws(() => normalizeLlmConfig({ mode: "hybrid", models: HYBRID_MODELS }), /needs "local"/);
  assert.throws(() => normalizeLlmConfig({ mode: "hybrid", local: "omlx", models: HYBRID_MODELS }), /needs "remote"/);
  assert.throws(() => normalizeLlmConfig({ mode: "hybrid", local: "gone", remote: "claude", models: HYBRID_MODELS }), /"local" names "gone"/);
  assert.throws(() => normalizeLlmConfig({ mode: "hybrid", local: "omlx", remote: "gone", models: HYBRID_MODELS }), /"remote" names "gone"/);
  assert.throws(() => normalizeLlmConfig({ mode: "hybrid", local: "claude", remote: "claude", models: HYBRID_MODELS }), /not a loopback model/);
  assert.throws(() => normalizeLlmConfig({ mode: "hybrid", local: "ollama", remote: "omlx", models: HYBRID_MODELS }), /must set "allowRemote": true/);
  const oddLocal = { name: "box", baseUrl: "http://omlx.localhost:8000/v1", model: "m" };
  const v6 = { name: "v6", baseUrl: "http://[::1]:11434/v1", model: "m" };
  assert.equal(normalizeLlmConfig({ mode: "hybrid", local: "box", remote: "claude", models: [oddLocal, HOSTED] }).local, "box");
  assert.equal(normalizeLlmConfig({ mode: "hybrid", local: "v6", remote: "claude", models: [v6, HOSTED] }).remote, "claude");
  const hybrid = normalizeLlmConfig({ mode: "hybrid", local: "omlx", remote: "claude", default: "ollama", models: HYBRID_MODELS });
  assert.deepEqual([hybrid.mode, hybrid.local, hybrid.remote, hybrid.default], ["hybrid", "omlx", "claude", "ollama"]);
  assert.equal(isLocalModelUrl(hybrid.models.find((model) => model.name === "omlx").baseUrl), true);
  assert.equal(hybrid.models.find((model) => model.name === "claude").allowRemote, true);
});

test("single calls only the selected model, and hybrid keeps a private call on the local model", async () => {
  const env = { OMLX_API_KEY: "omlx-key", ANTHROPIC_API_KEY: "remote-key" };
  const singleConfig = normalizeLlmConfig({ mode: "single", default: "omlx", models: HYBRID_MODELS });
  const profiles = listProfiles(singleConfig, env);
  const single = modelRequestOptions({ profile: profiles.find((profile) => profile.name === "omlx"), profiles, config: singleConfig });
  assert.equal(single.mode, undefined);
  assert.equal("local" in single, false);
  assert.equal(single.baseUrl, "http://127.0.0.1:8000/v1");
  let calls = 0;
  const refused = await summarize("facts", {
    ...single,
    private: true,
    local: { baseUrl: "http://127.0.0.1:9/v1", model: "other" },
    fetchImpl: async () => { calls += 1; return { ok: false, status: 503 }; },
  });
  assert.equal(calls, 1, "single does not fall back, and private does not add a second model");
  assert.match(refused.reason, /HTTP 503/);

  const hybridConfig = normalizeLlmConfig({ mode: "hybrid", local: "omlx", remote: "claude", models: HYBRID_MODELS });
  const hybridProfiles = listProfiles(hybridConfig, env);
  const hybrid = modelRequestOptions({ profile: hybridProfiles[0], profiles: hybridProfiles, config: hybridConfig });
  assert.equal(hybrid.mode, "hybrid");
  assert.equal(hybrid.local.apiKey, "omlx-key");
  assert.equal(hybrid.remote.apiKey, "remote-key");
  assert.equal(hybrid.remote.allowRemote, true);

  const ordinarySeen = [];
  const ordinary = await summarize("ordinary facts", {
    ...hybrid,
    fetchImpl: async (url, init) => {
      ordinarySeen.push({ url: String(url), apiKey: init.headers["x-api-key"], body: JSON.parse(init.body) });
      return { ok: true, status: 200, async json() { return { content: [{ type: "text", text: "from remote" }] }; } };
    },
  });
  assert.equal(ordinary.text, "from remote");
  assert.equal(ordinary.model, "claude-sonnet-5-5");
  assert.deepEqual(ordinarySeen.map((call) => call.url), ["https://api.anthropic.com/v1/messages"]);
  assert.equal(ordinarySeen[0].apiKey, "remote-key");
  assert.equal(ordinarySeen[0].body.messages[0].content, "ordinary facts");

  const fell = [];
  const fellBack = await summarize("ordinary facts", {
    ...hybrid,
    fetchImpl: async (url, init) => {
      fell.push({ url: String(url), authorization: init.headers.authorization });
      if (fell.length === 1) return { ok: false, status: 503 };
      return { ok: true, status: 200, async json() { return { choices: [{ message: { content: "from local" } }] }; } };
    },
  });
  assert.equal(fellBack.text, "from local");
  assert.equal(fellBack.model, "local-id");
  assert.deepEqual(fell.map((call) => call.url), ["https://api.anthropic.com/v1/messages", "http://127.0.0.1:8000/v1/chat/completions"]);
  assert.equal(fell[1].authorization, "Bearer omlx-key");

  const priv = [];
  const privateCall = await summarize("kubectl logs for the broker", {
    ...hybrid,
    private: true,
    fetchImpl: async (url, init) => {
      priv.push({ url: String(url), authorization: init.headers.authorization });
      return { ok: false, status: 503 };
    },
  });
  assert.match(privateCall.reason, /HTTP 503/);
  assert.deepEqual(priv.map((call) => call.url), ["http://127.0.0.1:8000/v1/chat/completions"], "a private call never reaches the remote model, even when the local model fails");
  assert.deepEqual(priv.map((call) => call.authorization), ["Bearer omlx-key"]);
});

test("the mode examples are valid, carry no key, and name single and hybrid", async () => {
  const read = async (name) => {
    const text = await readFile(new URL(`../config/${name}`, import.meta.url), "utf8");
    assert.equal(/"apiKey"\s*:/.test(text), false, `${name} has no key field`);
    assert.equal(text.includes("sk-"), false, `${name} has no key value`);
    return normalizeLlmConfig(JSON.parse(text));
  };
  const local = await read("llm.single-local.example.json");
  assert.equal(local.mode, "single");
  assert.equal(local.default, "omlx");
  assert.deepEqual(local.models.map((model) => model.name), ["omlx", "ollama"]);
  assert.equal(local.models.every((model) => isLocalModelUrl(model.baseUrl) && model.allowRemote === false), true);

  const remote = await read("llm.single-remote.example.json");
  assert.equal(remote.mode, "single");
  assert.equal(remote.default, "claude");
  assert.equal(remote.models.length, 1);
  assert.equal(remote.models[0].allowRemote, true);
  assert.equal(isLocalModelUrl(remote.models[0].baseUrl), false);

  const hybrid = await read("llm.hybrid.example.json");
  assert.deepEqual([hybrid.mode, hybrid.local, hybrid.remote], ["hybrid", "omlx", "claude"]);
  assert.equal(hybrid.models.find((model) => model.name === "omlx").baseUrl, "http://127.0.0.1:8000/v1");
  assert.equal(hybrid.models.find((model) => model.name === "claude").allowRemote, true);
  assert.equal(isLocalModelUrl(hybrid.models.find((model) => model.name === "claude").baseUrl), false);
});

const THINKING_OFF = { name: "reasoner", baseUrl: "http://127.0.0.1:8000/v1", model: "thinks-first", chatTemplateKwargs: { enable_thinking: false } };

test("a model's chatTemplateKwargs are kept, offered to the request, and absent when not set", () => {
  const config = normalizeLlmConfig({ models: [THINKING_OFF, { name: "plain", baseUrl: "http://127.0.0.1:8000/v1", model: "x" }] });
  assert.deepEqual(config.models[0].chatTemplateKwargs, { enable_thinking: false });
  assert.equal(config.models[1].chatTemplateKwargs, undefined);
  assert.equal(normalizeLlmConfig({ models: [{ ...THINKING_OFF, chatTemplateKwargs: {} }] }).models[0].chatTemplateKwargs, undefined);

  const [reasoner, plain] = listProfiles(config, {});
  assert.deepEqual(summarizeOptions(reasoner).chatTemplateKwargs, { enable_thinking: false });
  assert.equal("chatTemplateKwargs" in summarizeOptions(plain), false);
});

test("chatTemplateKwargs that are not a few plain values, or not for the openai API, are refused", () => {
  const bad = (chatTemplateKwargs, api, pattern) => assert.throws(
    () => normalizeLlmConfig({ models: [{ ...THINKING_OFF, chatTemplateKwargs, ...(api ? { api } : {}) }] }),
    pattern,
  );
  bad([true], undefined, /must be an object/);
  bad("enable_thinking", undefined, /must be an object/);
  bad({ "enable thinking": false }, undefined, /setting name/);
  bad({ enable_thinking: { deep: 1 } }, undefined, /must be true or false/);
  bad({ enable_thinking: null }, undefined, /must be true or false/);
  bad({ enable_thinking: "x".repeat(201) }, undefined, /must be true or false/);
  bad(Object.fromEntries(Array.from({ length: 9 }, (_, i) => [`k${i}`, true])), undefined, /more than 8/);
  bad({ enable_thinking: false }, "anthropic", /only sent on the "openai" API/);
});

test("the request carries chat_template_kwargs when the model sets them, and not otherwise", async () => {
  const bodies = [];
  const fetchImpl = async (url, init) => {
    bodies.push(JSON.parse(init.body));
    return { ok: true, status: 200, async json() { return { choices: [{ message: { content: "ok" } }] }; } };
  };
  const config = normalizeLlmConfig({ models: [THINKING_OFF, { name: "plain", baseUrl: "http://127.0.0.1:8000/v1", model: "x" }] });
  const [reasoner, plain] = listProfiles(config, {});
  await summarize("facts", { ...summarizeOptions(reasoner), fetchImpl });
  await summarize("facts", { ...summarizeOptions(plain), fetchImpl });
  assert.deepEqual(bodies[0].chat_template_kwargs, { enable_thinking: false });
  assert.equal(bodies[0].model, "thinks-first");
  assert.equal("chat_template_kwargs" in bodies[1], false);
});

const PREVIEW_LOCAL = { name: "near", baseUrl: "http://127.0.0.1:1/v1", model: "local-id", preview: true };
const PLAIN_REMOTE = { name: "far", baseUrl: "https://llm.example.com/v1", model: "hosted-id", allowRemote: true };

test("a model's preview flag is kept only when it is true, and anything but true or false is refused", () => {
  const config = normalizeLlmConfig({ models: [PREVIEW_LOCAL, { ...PLAIN_REMOTE, preview: false }, { name: "plain", baseUrl: "http://127.0.0.1:2/v1" }] });
  assert.equal(config.models[0].preview, true);
  assert.equal("preview" in config.models[1], false, "false leaves no key");
  assert.equal("preview" in config.models[2], false, "left out leaves no key");
  for (const value of ["true", 1, 0, null, "yes", {}, []]) {
    assert.throws(
      () => normalizeLlmConfig({ models: [{ ...PREVIEW_LOCAL, preview: value }] }),
      /llm config model "near": "preview" must be true or false\./,
      JSON.stringify(value),
    );
  }

  const [near, far, plain] = listProfiles(config, {});
  assert.equal(near.preview, true);
  assert.equal("preview" in far, false);
  assert.equal("preview" in plain, false);
  assert.equal(summarizeOptions(near).preview, true);
  assert.equal("preview" in summarizeOptions(far), false);
  assert.equal("preview" in summarizeOptions(plain), false);
  // The status probe reads the same five variables for a preview model as for any other.
  assert.deepEqual(Object.keys(probeEnv(near)), ["LOCAL_LLM_BASE_URL", "LOCAL_LLM_API", "LOCAL_LLM_MODEL", "LOCAL_LLM_API_KEY", "LOCAL_LLM_ALLOW_REMOTE"]);
});

test("LOCAL_LLM_PREVIEW=1 marks the environment's model, and no other value does", async () => {
  const base = { LOCAL_LLM_BASE_URL: "http://127.0.0.1:9000/v1", LOCAL_LLM_MODEL: "from-env" };
  assert.equal(environmentProfile({ ...base, LOCAL_LLM_PREVIEW: "1" }).preview, true);
  for (const value of [undefined, "", "0", "true", "yes"]) {
    assert.equal("preview" in environmentProfile({ ...base, LOCAL_LLM_PREVIEW: value }), false, String(value));
  }
  const resolved = await resolveLlm({ env: { ...base, LOCAL_LLM_PREVIEW: "1" } });
  assert.equal(resolved.profile.name, ENV_PROFILE);
  assert.equal(modelRequestOptions(resolved).preview, true);
  assert.equal("preview" in modelRequestOptions(await resolveLlm({ env: base })), false);
});

test("an answer says preview only when the model that answered is one", async () => {
  const ok = (text) => ({ ok: true, status: 200, async json() { return { choices: [{ message: { content: text } }] }; } });
  const single = normalizeLlmConfig({ models: [PREVIEW_LOCAL, { name: "plain", baseUrl: "http://127.0.0.1:2/v1" }] });
  const [near, plain] = listProfiles(single, {});
  const fromPreview = await summarize("facts", { ...summarizeOptions(near), fetchImpl: async () => ok("restated") });
  assert.deepEqual([fromPreview.used, fromPreview.preview], [true, true]);
  const fromPlain = await summarize("facts", { ...summarizeOptions(plain), fetchImpl: async () => ok("restated") });
  assert.equal(fromPlain.used, true);
  assert.equal("preview" in fromPlain, false);
  const failed = await summarize("facts", { ...summarizeOptions(near), fetchImpl: async () => ({ ok: false, status: 503 }) });
  assert.equal(failed.used, false);
  assert.equal("preview" in failed, false, "an answer that did not come is not a preview answer");

  // hybrid: the remote model is not a preview and the local model is.
  const config = normalizeLlmConfig({ mode: "hybrid", local: "near", remote: "far", models: [PREVIEW_LOCAL, PLAIN_REMOTE] });
  const profiles = listProfiles(config, {});
  const hybrid = modelRequestOptions({ profile: profiles[0], profiles, config });
  assert.equal(hybrid.local.preview, true);
  assert.equal("preview" in hybrid.remote, false);
  const seen = [];
  const fellBack = await summarize("facts", {
    ...hybrid,
    fetchImpl: async (url) => {
      seen.push(String(url));
      return seen.length === 1 ? { ok: false, status: 503 } : ok("from local");
    },
  });
  assert.deepEqual(seen, ["https://llm.example.com/v1/chat/completions", "http://127.0.0.1:1/v1/chat/completions"]);
  assert.deepEqual([fellBack.text, fellBack.model, fellBack.preview], ["from local", "local-id", true], "the fallback answer is the preview model's");
  const remoteAnswer = await summarize("facts", { ...hybrid, fetchImpl: async () => ok("from remote") });
  assert.deepEqual([remoteAnswer.text, remoteAnswer.model], ["from remote", "hosted-id"]);
  assert.equal("preview" in remoteAnswer, false, "the remote model is not a preview");
  const privateAnswer = await summarize("facts", { ...hybrid, private: true, fetchImpl: async () => ok("kept local") });
  assert.equal(privateAnswer.preview, true, "a private call is answered by the preview local model");

  // The other way round: a preview remote model, and a local model that is not one.
  const flipped = normalizeLlmConfig({ mode: "hybrid", local: "near", remote: "far", models: [{ ...PREVIEW_LOCAL, preview: false }, { ...PLAIN_REMOTE, preview: true }] });
  const flippedProfiles = listProfiles(flipped, {});
  const other = modelRequestOptions({ profile: flippedProfiles[0], profiles: flippedProfiles, config: flipped });
  assert.equal((await summarize("facts", { ...other, fetchImpl: async () => ok("from remote") })).preview, true);
  let calls = 0;
  const localAnswer = await summarize("facts", { ...other, fetchImpl: async () => { calls += 1; return calls === 1 ? { ok: false, status: 503 } : ok("from local"); } });
  assert.equal(localAnswer.text, "from local");
  assert.equal("preview" in localAnswer, false);
});

test("a call that names no endpoint takes LOCAL_LLM_PREVIEW with the environment's model", async () => {
  const names = ["LOCAL_LLM_BASE_URL", "LOCAL_LLM_MODEL", "LOCAL_LLM_API", "LOCAL_LLM_API_KEY", "LOCAL_LLM_PREVIEW"];
  const saved = Object.fromEntries(names.map((name) => [name, process.env[name]]));
  const fetchImpl = async () => ({ ok: true, status: 200, async json() { return { choices: [{ message: { content: "restated" } }] }; } });
  try {
    for (const name of names) delete process.env[name];
    process.env.LOCAL_LLM_BASE_URL = "http://127.0.0.1:1/v1";
    process.env.LOCAL_LLM_PREVIEW = "1";
    assert.equal((await summarize("facts", { fetchImpl })).preview, true);
    // A model that names its own endpoint is not the environment's, so the variable does not mark it.
    assert.equal("preview" in (await summarize("facts", { baseUrl: "http://127.0.0.1:2/v1", fetchImpl })), false);
    delete process.env.LOCAL_LLM_PREVIEW;
    assert.equal("preview" in (await summarize("facts", { fetchImpl })), false);
  } finally {
    for (const [name, value] of Object.entries(saved)) {
      if (value === undefined) delete process.env[name];
      else process.env[name] = value;
    }
  }
});
