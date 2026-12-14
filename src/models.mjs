import { mkdir, readFile, rename, writeFile } from "node:fs/promises";
import path from "node:path";
import { APIS, isLocalModelUrl } from "./llm.mjs";
import { loadOptionEvalConfig } from "./option-eval-config.mjs";

// Which model the harness talks to. Several can be set in config/llm.json and
// one chosen (from the dashboard's Model chip, or `--llm <name>` on a command);
// the choice is kept in .state/llm-selection.json, a different file from this config
// so that saving a choice can never overwrite the list of models;
// the LOCAL_LLM_* variables stay as the model to fall back on, so a setup with no
// config file works exactly as it always has.
//
// "mode" is "single" or "hybrid". Missing mode means single, so a current file
// keeps calling the one selected model and nothing else. single is one place:
// the selected model is the only call, with no fallback. A loopback baseUrl
// (127.0.0.1, localhost, ::1, or a name ending in .localhost) is local.
// allowRemote true is remote. Choosing omlx or ollama is the local place, and
// choosing a hosted model is the remote place.
//
// hybrid uses both, and both are required. "local" names a local model in the
// list (ollama or omlx). "remote" names a remote model in the list. A private
// call (private: true on summarize) goes only to the local model. An ordinary
// summary tries the remote model first, then the local model after a provider
// error.
//
//   { "default": "omlx",
//     "models": [
//       { "name": "omlx", "label": "oMLX (local)", "baseUrl": "http://127.0.0.1:8000/v1",
//         "model": "my-model", "apiKeyEnv": "OMLX_API_KEY", "timeoutSeconds": 600,
//         "maxTokens": 1500, "taskMaxTokens": { "tidy": 2000 } },
//       { "name": "ollama", "baseUrl": "http://127.0.0.1:11434/v1", "model": "qwen" },
//       { "name": "claude", "api": "anthropic", "baseUrl": "https://api.anthropic.com",
//         "model": "claude-sonnet-5-5", "apiKeyEnv": "ANTHROPIC_API_KEY", "allowRemote": true }
//     ] }
//
// An API key is never written in the file. A model names the environment
// variable that holds it (apiKeyEnv), so the key stays in .env with the others,
// and a model with no apiKeyEnv sends no key, rather than some other model's.
//
// In single mode, which one is used, in order: the one chosen (saved in
// .state/llm-selection.json), the file's "default", the LOCAL_LLM_* variables,
// then the first model in the file. hybrid does not use that choice for the call.

export const ENV_PROFILE = "env";
const NAME = /^[A-Za-z0-9][A-Za-z0-9._-]{0,40}$/;
const ENV_NAME = /^[A-Za-z_][A-Za-z0-9_]{0,63}$/;

// One fallback for the dashboard's brief-type tasks (state brief, digest, note, tidy).
// A model may set maxTokens, and taskMaxTokens may override one of those four.
// Report summaries do not read either field, and there is no LOCAL_LLM_MAX_TOKENS:
// one environment variable cannot give different models different budgets.
export const DEFAULT_BRIEF_MAX_TOKENS = 1500;
const BRIEF_TASK_NAMES = ["brief", "digest", "note", "tidy"];

export function briefTokenBudget(model, task) {
  if (!BRIEF_TASK_NAMES.includes(task)) {
    throw new Error("A brief token budget is only for brief, digest, note, and tidy.");
  }
  const tasks = model?.taskMaxTokens;
  if (tasks && typeof tasks === "object" && Object.hasOwn(tasks, task)) return tasks[task];
  if (model?.maxTokens !== undefined) return model.maxTokens;
  return DEFAULT_BRIEF_MAX_TOKENS;
}

function requireTokenBudget(value, label) {
  if (!Number.isInteger(value) || value < 100 || value > 8000) {
    throw new Error(`${label} must be a whole number from 100 to 8000.`);
  }
  return value;
}

// Left out, or null, means no per-task overrides. A present value has to be an
// object whose keys are only the four brief-type tasks.
function taskTokenBudgets(value, name) {
  const raw = value ?? undefined;
  if (raw === undefined) return undefined;
  if (typeof raw !== "object" || Array.isArray(raw)) throw new Error(`llm config model "${name}": "taskMaxTokens" must be an object.`);
  const unknown = Object.keys(raw).filter((key) => !BRIEF_TASK_NAMES.includes(key));
  if (unknown.length > 0) throw new Error(`llm config model "${name}": "taskMaxTokens" may only have brief, digest, note, and tidy.`);
  const tasks = {};
  for (const key of BRIEF_TASK_NAMES) {
    if (!Object.hasOwn(raw, key)) continue;
    const taskValue = raw[key] ?? undefined;
    if (taskValue === undefined) continue;
    tasks[key] = requireTokenBudget(taskValue, `llm config model "${name}": "taskMaxTokens.${key}"`);
  }
  return Object.keys(tasks).length > 0 ? tasks : undefined;
}

// The config, or null when there is none (the environment is then the only
// model). A file that exists but is wrong throws, saying what to fix.
export async function loadLlmConfig(file) {
  let raw;
  try {
    raw = await readFile(file, "utf8");
  } catch (error) {
    if (error?.code === "ENOENT") return null;
    throw error;
  }
  let value;
  try {
    value = JSON.parse(raw);
  } catch {
    throw new Error(`${file} is not valid JSON.`);
  }
  return normalizeLlmConfig(value);
}

// Settings for the model's chat template, sent as "chat_template_kwargs" on an
// OpenAI-style request. The one that matters here is {"enable_thinking": false}:
// a model that reasons first (a Gemma 4 build under oMLX) otherwise spends its
// whole token budget on reasoning and returns no answer text. A few plain
// values only, so the file cannot carry anything but template switches.
const KWARG_NAME = /^[A-Za-z_][A-Za-z0-9_]{0,39}$/;
const MAX_KWARGS = 8;

function normalizeChatTemplateKwargs(value, name, api) {
  if (value === undefined) return undefined;
  const where = `llm config model "${name}": "chatTemplateKwargs"`;
  if (api !== "openai") throw new Error(`${where} is only sent on the "openai" API.`);
  if (!value || typeof value !== "object" || Array.isArray(value)) throw new Error(`${where} must be an object, such as {"enable_thinking": false}.`);
  const entries = Object.entries(value);
  if (entries.length > MAX_KWARGS) throw new Error(`${where} has more than ${MAX_KWARGS} settings.`);
  const kwargs = {};
  for (const [key, setting] of entries) {
    if (!KWARG_NAME.test(key)) throw new Error(`${where} has a setting name that is not letters, digits and underscores: "${key.slice(0, 40)}".`);
    const plain = typeof setting === "boolean" || (typeof setting === "number" && Number.isFinite(setting)) || (typeof setting === "string" && setting.length <= 200);
    if (!plain) throw new Error(`${where}: "${key}" must be true or false, a number, or short text.`);
    kwargs[key] = setting;
  }
  return entries.length === 0 ? undefined : kwargs;
}

export function normalizeLlmConfig(value) {
  if (!value || typeof value !== "object" || Array.isArray(value)) throw new Error("llm config must be an object.");
  if (value.enabled === false) return null;
  if (!Array.isArray(value.models) || value.models.length === 0) throw new Error('llm config needs "models": a list with at least one model.');
  const seen = new Set();
  const models = value.models.map((entry, index) => {
    const where = `llm config model ${index + 1}`;
    if (!entry || typeof entry !== "object" || Array.isArray(entry)) throw new Error(`${where} must be an object.`);
    if ("apiKey" in entry) throw new Error(`${where}: do not put an API key in the file. Put it in .env and name the variable with "apiKeyEnv".`);
    const name = String(entry.name ?? "");
    if (!NAME.test(name)) throw new Error(`${where} needs a "name" of letters, digits, dots, dashes or underscores.`);
    if (name === ENV_PROFILE) throw new Error(`${where}: the name "${ENV_PROFILE}" is the LOCAL_LLM_* variables; pick another.`);
    if (seen.has(name)) throw new Error(`llm config has two models named "${name}".`);
    seen.add(name);
    let url;
    try {
      url = new URL(String(entry.baseUrl ?? ""));
    } catch {
      throw new Error(`llm config model "${name}" needs "baseUrl", such as "http://127.0.0.1:8000/v1".`);
    }
    if (!/^https?:$/.test(url.protocol)) throw new Error(`llm config model "${name}": "baseUrl" must be http or https.`);
    if (url.username || url.password) throw new Error(`llm config model "${name}": "baseUrl" must not contain a user name or password.`);
    const api = entry.api === undefined ? "openai" : String(entry.api);
    if (!APIS.includes(api)) throw new Error(`llm config model "${name}": "api" must be one of: ${APIS.join(", ")}.`);
    if (entry.apiKeyEnv !== undefined && !ENV_NAME.test(String(entry.apiKeyEnv))) throw new Error(`llm config model "${name}": "apiKeyEnv" is the name of an environment variable, such as "OMLX_API_KEY".`);
    const seconds = entry.timeoutSeconds ?? undefined;
    if (seconds !== undefined && (!Number.isFinite(seconds) || seconds < 1 || seconds > 3600)) throw new Error(`llm config model "${name}": "timeoutSeconds" must be between 1 and 3600.`);
    if (entry.systemPrompt !== undefined && typeof entry.systemPrompt !== "string") throw new Error(`llm config model "${name}": "systemPrompt" must be text.`);
    // A preview model is labelled in the report, and its text stays off Slack,
    // Teams and email (see externalReportMarkdown in channels.mjs).
    if (entry.preview !== undefined && typeof entry.preview !== "boolean") throw new Error(`llm config model "${name}": "preview" must be true or false.`);
    const chatTemplateKwargs = normalizeChatTemplateKwargs(entry.chatTemplateKwargs, name, api);
    // Same shape of check as timeoutSeconds: left out is fine, a present value
    // has to be in range, and a bad one throws so the dashboard can report it.
    const maxTokens = entry.maxTokens ?? undefined;
    if (maxTokens !== undefined) requireTokenBudget(maxTokens, `llm config model "${name}": "maxTokens"`);
    const taskMaxTokens = taskTokenBudgets(entry.taskMaxTokens, name);
    return {
      name,
      label: String(entry.label ?? name).slice(0, 80),
      baseUrl: url.toString().replace(/\/$/, ""),
      api,
      model: String(entry.model ?? "local"),
      apiKeyEnv: entry.apiKeyEnv === undefined ? "" : String(entry.apiKeyEnv),
      systemPrompt: entry.systemPrompt,
      ...(chatTemplateKwargs ? { chatTemplateKwargs } : {}),
      timeoutMs: seconds === undefined ? undefined : Math.round(seconds * 1000),
      allowRemote: entry.allowRemote === true,
      maxTokens,
      taskMaxTokens,
      // Only present when true, so a model that is not a preview keeps its keys.
      ...(entry.preview === true ? { preview: true } : {}),
    };
  });
  const fallback = value.default === undefined ? "" : String(value.default);
  if (fallback && !seen.has(fallback) && fallback !== ENV_PROFILE) throw new Error(`llm config "default" names "${fallback}", which is not one of the models.`);
  const mode = value.mode === undefined ? "single" : value.mode;
  if (mode !== "single" && mode !== "hybrid") throw new Error('llm config "mode" must be "single" or "hybrid".');
  // single does not require "local" or "remote". hybrid does, and each name
  // has to be the kind of model it claims.
  if (mode !== "hybrid") return { mode, local: "", remote: "", default: fallback, models };
  const localName = typeof value.local === "string" ? value.local : "";
  const remoteName = typeof value.remote === "string" ? value.remote : "";
  if (!localName) throw new Error('llm config mode "hybrid" needs "local": the name of a loopback model in the list.');
  if (!seen.has(localName)) throw new Error(`llm config "local" names "${localName}", which is not one of the models.`);
  if (!remoteName) throw new Error('llm config mode "hybrid" needs "remote": the name of a model with "allowRemote": true.');
  if (!seen.has(remoteName)) throw new Error(`llm config "remote" names "${remoteName}", which is not one of the models.`);
  const localModel = models.find((entry) => entry.name === localName);
  const remoteModel = models.find((entry) => entry.name === remoteName);
  if (!isLocalModelUrl(localModel.baseUrl)) throw new Error(`llm config "local" "${localName}" is not a loopback model. A loopback baseUrl is 127.0.0.1, localhost, ::1, or a name ending in .localhost.`);
  if (remoteModel.allowRemote !== true) throw new Error(`llm config "remote" "${remoteName}" must set "allowRemote": true.`);
  return { mode, local: localName, remote: remoteName, default: fallback, models };
}

// The LOCAL_LLM_* variables as a model, or null when no URL is set.
export function environmentProfile(env = process.env) {
  if (!env.LOCAL_LLM_BASE_URL) return null;
  return {
    name: ENV_PROFILE,
    label: "Environment (LOCAL_LLM_*)",
    baseUrl: env.LOCAL_LLM_BASE_URL,
    api: APIS.includes(env.LOCAL_LLM_API) ? env.LOCAL_LLM_API : "openai",
    model: env.LOCAL_LLM_MODEL || "local",
    apiKey: env.LOCAL_LLM_API_KEY || "",
    systemPrompt: env.LOCAL_LLM_SYSTEM_PROMPT || undefined,
    timeoutMs: undefined,
    allowRemote: env.LOCAL_LLM_ALLOW_REMOTE === "1",
    source: "environment",
    ...(env.LOCAL_LLM_PREVIEW === "1" ? { preview: true } : {}),
  };
}

// Every model that can be chosen: those in the file, then the environment's.
export function listProfiles(config, env = process.env) {
  const profiles = (config?.models ?? []).map((entry) => ({
    name: entry.name,
    label: entry.label,
    baseUrl: entry.baseUrl,
    api: entry.api,
    model: entry.model,
    // Resolved from the named variable, and an empty string when there is none:
    // never undefined, so nothing downstream falls back to another model's key.
    apiKey: entry.apiKeyEnv ? String(env[entry.apiKeyEnv] ?? "") : "",
    apiKeyEnv: entry.apiKeyEnv,
    systemPrompt: entry.systemPrompt,
    chatTemplateKwargs: entry.chatTemplateKwargs,
    timeoutMs: entry.timeoutMs,
    allowRemote: entry.allowRemote,
    maxTokens: entry.maxTokens,
    taskMaxTokens: entry.taskMaxTokens,
    source: "config",
    ...(entry.preview === true ? { preview: true } : {}),
  }));
  const fromEnv = environmentProfile(env);
  if (fromEnv) profiles.push(fromEnv);
  return profiles;
}

export async function readSelection(file) {
  try {
    const value = JSON.parse(await readFile(file, "utf8"));
    return typeof value?.selected === "string" ? value.selected : "";
  } catch {
    return "";
  }
}

export async function writeSelection(file, name) {
  await mkdir(path.dirname(file), { recursive: true });
  const tmp = `${file}.tmp`;
  await writeFile(tmp, `${JSON.stringify({ selected: name }, null, 2)}\n`, "utf8");
  await rename(tmp, file);
}

// Which model is in use, and why. `name` is a choice made now (a --llm flag).
export async function resolveLlm({ configFile, stateFile, env = process.env, name = "" }) {
  const config = configFile ? await loadLlmConfig(configFile) : null;
  const profiles = listProfiles(config, env);
  const byName = (wanted) => profiles.find((profile) => profile.name === wanted);
  if (name) {
    const wanted = byName(name);
    if (!wanted) throw new Error(`Unknown model "${name}". Choose one of: ${profiles.map((p) => p.name).join(", ") || "(none configured)"}.`);
    return { profiles, profile: wanted, how: "chosen for this command", config };
  }
  const saved = stateFile ? await readSelection(stateFile) : "";
  if (saved && byName(saved)) return { profiles, profile: byName(saved), how: "chosen", config };
  const stale = saved && !byName(saved) ? ` ("${saved}" is no longer configured)` : "";
  if (config?.default && byName(config.default)) return { profiles, profile: byName(config.default), how: `the default in llm.json${stale}`, config };
  const fromEnv = byName(ENV_PROFILE);
  if (fromEnv) return { profiles, profile: fromEnv, how: `the LOCAL_LLM_* variables${stale}`, config };
  if (profiles[0]) return { profiles, profile: profiles[0], how: `the first model in llm.json${stale}`, config };
  return { profiles, profile: null, how: "none configured", config };
}

// What summarize() takes. Every secret-bearing field is set explicitly, so a
// model that has no key sends none instead of reading LOCAL_LLM_API_KEY.
export function summarizeOptions(profile) {
  if (!profile) return {};
  const options = { baseUrl: profile.baseUrl, api: profile.api ?? "openai", model: profile.model, apiKey: profile.apiKey ?? "", allowRemote: profile.allowRemote, ...(profile.preview === true ? { preview: true } : {}) };
  if (profile.systemPrompt !== undefined) options.systemPrompt = profile.systemPrompt;
  if (profile.timeoutMs !== undefined) options.timeoutMs = profile.timeoutMs;
  if (profile.chatTemplateKwargs !== undefined) options.chatTemplateKwargs = profile.chatTemplateKwargs;
  // Kept off maxTokens so a report summary does not pick up a brief-task budget.
  // taskModelOptions reads briefTokens when a hybrid call has two models.
  if (profile.maxTokens !== undefined || profile.taskMaxTokens !== undefined) {
    options.briefTokens = {};
    if (profile.maxTokens !== undefined) options.briefTokens.maxTokens = profile.maxTokens;
    if (profile.taskMaxTokens !== undefined) options.briefTokens.taskMaxTokens = profile.taskMaxTokens;
  }
  return options;
}

// What a command passes to summarize(). single (and a missing mode) is the
// selected model alone. hybrid carries the named local and remote models, and
// summarize() decides which one runs.
export function modelRequestOptions({ profile, profiles = [], config = null } = {}) {
  const selected = summarizeOptions(profile);
  if (config?.mode !== "hybrid") return selected;
  const byName = (name) => profiles.find((item) => item.name === name);
  return {
    mode: "hybrid",
    local: summarizeOptions(byName(config.local)),
    remote: summarizeOptions(byName(config.remote)),
  };
}

// The same model as the LOCAL_LLM_* variables, which is what the dashboard's
// status probe reads.
export function probeEnv(profile) {
  if (!profile) return {};
  return {
    LOCAL_LLM_BASE_URL: profile.baseUrl,
    LOCAL_LLM_API: profile.api ?? "openai",
    LOCAL_LLM_MODEL: profile.model,
    LOCAL_LLM_API_KEY: profile.apiKey ?? "",
    LOCAL_LLM_ALLOW_REMOTE: profile.allowRemote ? "1" : "",
  };
}

// A cron job has no business holding the rest of .env (a Slack webhook, a Jira
// token), so it does not read it. It may still need to reach a model, whose URL
// and key live there. This reads from a .env-style file only the model's
// variables: LOCAL_LLM_*, and the variables a model in llm.json names as its key
// (apiKeyEnv). Everything else in the file is left unread, a variable already in
// the environment wins over the file, and no file is no error. It returns the
// names it set, never the values.
//
// The option scorer's key is read the same way: the variable that
// config/option-eval.json names as "apiKeyEnv". That file is optionEvalConfigFile
// when one is given, else option-eval.json beside configFile.
export async function loadModelEnv(file, { env = process.env, configFile = "", optionEvalConfigFile = "" } = {}) {
  let text;
  try {
    text = await readFile(file, "utf8");
  } catch (error) {
    if (error?.code === "ENOENT") return [];
    throw error;
  }
  const keyNames = new Set();
  if (configFile) {
    try {
      for (const model of (await loadLlmConfig(configFile))?.models ?? []) if (model.apiKeyEnv) keyNames.add(model.apiKeyEnv);
    } catch {
      // A config that is wrong is reported when the model is resolved; here it only means no extra names.
    }
  }
  const scorerFile = optionEvalConfigFile || (configFile ? path.join(path.dirname(configFile), "option-eval.json") : "");
  if (scorerFile) {
    try {
      const scorer = await loadOptionEvalConfig(scorerFile);
      if (scorer.apiKeyEnv) keyNames.add(scorer.apiKeyEnv);
    } catch {
      // A wrong file is reported where the scorer is set up; here it only means no extra name.
    }
  }
  const loaded = [];
  for (const line of text.split(/\r?\n/)) {
    const match = /^\s*(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*?)\s*$/.exec(line);
    if (!match) continue;
    const [, name, raw] = match;
    if (!/^LOCAL_LLM_[A-Z0-9_]+$/.test(name) && !keyNames.has(name)) continue;
    if (env[name] !== undefined && env[name] !== "") continue;
    env[name] = unquoteEnvValue(raw);
    loaded.push(name);
  }
  return loaded;
}

function unquoteEnvValue(raw) {
  const quote = raw[0];
  if (quote === '"' || quote === "'") {
    const end = raw.indexOf(quote, 1);
    return end === -1 ? raw.slice(1) : raw.slice(1, end);
  }
  // Unquoted: a " #" starts a comment.
  return raw.replace(/\s+#.*$/, "");
}
