import assert from "node:assert/strict";
import { mkdtemp, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { summarize } from "../src/llm.mjs";
import {
  ENV_PROFILE,
  environmentProfile,
  listProfiles,
  loadLlmConfig,
  loadModelEnv,
  normalizeLlmConfig,
  probeEnv,
  readSelection,
  resolveLlm,
  summarizeOptions,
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
  assert.deepEqual(config.models[0], { name: "omlx", label: "oMLX", baseUrl: "http://127.0.0.1:8000/v1", api: "openai", model: "big", apiKeyEnv: "OMLX_API_KEY", systemPrompt: undefined, timeoutMs: 600_000, allowRemote: false });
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
    [{ models: [{ ...good, systemPrompt: 5 }] }, /systemPrompt/],
    [{ default: "ghost", models: [good] }, /"default" names "ghost"/],
  ];
  for (const [value, message] of cases) assert.throws(() => normalizeLlmConfig(value), message, JSON.stringify(value).slice(0, 80));
  assert.doesNotThrow(() => normalizeLlmConfig({ default: ENV_PROFILE, models: [good] }), "the default may be the environment's model");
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
  assert.deepEqual(config.models.map((m) => [m.name, m.api]), [["omlx", "openai"], ["ollama", "openai"], ["claude", "anthropic"], ["gateway", "anthropic"]]);
  for (const hosted of config.models.filter((m) => m.api === "anthropic")) assert.equal(hosted.allowRemote, true, `${hosted.name} says it leaves the machine`);
  assert.equal(config.models.filter((m) => m.allowRemote).length, 2, "only the hosted ones may leave");
  assert.equal(JSON.stringify(config).includes("sk-"), false);
});
