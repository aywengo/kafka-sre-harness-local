// config/option-eval.json: which backend scores an option an operator is asked
// about (src/option-scorer.mjs), kept on disk so Pi, the Claude Code hook and
// the options command read the same choice. A missing file is the default:
// the deterministic rules, with no network call.
//
//   { "enabled": true, "backend": "deterministic", "timeoutMs": 1500 }
//
// An API key is never written in the file. "apiKeyEnv" names the environment
// variable that holds it, and no other variable is ever read for it. An error
// names the field that is wrong and never repeats a URL, a key or a value.

import { readFile, stat } from "node:fs/promises";
import { isLocalModelUrl } from "./llm.mjs";
import {
  DEFAULT_PROBE_CONCURRENCY,
  DEFAULT_UNCERTAINTY_BAND,
  MAX_CALIBRATION_FILE_BYTES,
  MAX_PROBE_CONCURRENCY,
  MIN_PROBE_CONCURRENCY,
  checkedCalibrationPath,
  checkedProbeConcurrency,
  checkedUncertaintyBand,
} from "./option-calibration.mjs";
import { BACKENDS } from "./option-scorer.mjs";

export { DEFAULT_PROBE_CONCURRENCY, DEFAULT_UNCERTAINTY_BAND, MAX_CALIBRATION_FILE_BYTES, MAX_PROBE_CONCURRENCY, MIN_PROBE_CONCURRENCY };

// "calibrationFile" names a calibration file (src/option-calibration.mjs), "probeConcurrency"
// is how many probe requests of one option may be out at once (1 to 7, 4 when it is not given),
// and "uncertaintyBand" is the [lo, hi] a calibrated probability is flagged inside
// ([0.25, 0.75] when it is not given). A value that is given and wrong is refused here: it is
// never moved into range. A calibration file that is named and cannot be used is not an error
// of this file: the scorer then answers from the rules alone and says why.
export const OPTION_EVAL_KEYS = Object.freeze([
  "enabled", "backend", "timeoutMs", "baseUrl", "model", "allowRemote", "apiKeyEnv",
  "calibrationFile", "probeConcurrency", "uncertaintyBand",
]);
export const DEFAULT_OPTION_EVAL_TIMEOUT_MS = 1500;
export const MIN_OPTION_EVAL_TIMEOUT_MS = 50;
export const MAX_OPTION_EVAL_TIMEOUT_MS = 15000;
export const MAX_OPTION_EVAL_FILE_BYTES = 16384;
export const JEV_DEFAULT_BASE_URL = "https://api.typesafe.ai/v1/systemone";
export const JEV_DEFAULT_MODEL = "jev-latest";

const ENV_NAME = /^[A-Za-z_][A-Za-z0-9_]{0,63}$/;
const MODEL_NAME = /^[A-Za-z0-9][A-Za-z0-9._:/@+-]{0,199}$/;
const MAX_URL_CHARS = 2048;

// What a missing file means. A new object each time, so a caller cannot change it for the next one.
export function defaultOptionEvalConfig() {
  return { enabled: true, backend: "deterministic", timeoutMs: DEFAULT_OPTION_EVAL_TIMEOUT_MS };
}

function refuse(message) {
  return new Error(`option-eval config: ${message}`);
}

// The object's own fields, read from their descriptors so no getter is called.
// Only a plain object with plain, enumerable, named data fields is read.
function ownFields(value) {
  if (value === null || typeof value !== "object" || Array.isArray(value)) throw refuse("it must be a JSON object.");
  const proto = Object.getPrototypeOf(value);
  if (proto !== Object.prototype && proto !== null) throw refuse("it must be a plain object.");
  const fields = {};
  for (const key of Reflect.ownKeys(value)) {
    if (typeof key !== "string") throw refuse("it has a key that is not a name.");
    const d = Object.getOwnPropertyDescriptor(value, key);
    if (!d || d.get !== undefined || d.set !== undefined || !Object.hasOwn(d, "value") || !d.enumerable) {
      throw refuse("every field must be a plain value.");
    }
    if (key === "apiKey") throw refuse('do not put an API key in the file. Put it in .env and name the variable with "apiKeyEnv".');
    if (!OPTION_EVAL_KEYS.includes(key)) throw refuse(`it has a field that is not one of: ${OPTION_EVAL_KEYS.join(", ")}.`);
    Object.defineProperty(fields, key, { value: d.value, enumerable: true, writable: true, configurable: true });
  }
  return fields;
}

// The URL as it is used, or an error that does not repeat it.
function checkedUrl(raw) {
  if (typeof raw !== "string" || raw === "" || raw.length > MAX_URL_CHARS) throw refuse(`"baseUrl" must be text of at most ${MAX_URL_CHARS} characters.`);
  let url;
  try {
    url = new URL(raw);
  } catch {
    throw refuse('"baseUrl" is not a URL.');
  }
  if (url.protocol !== "http:" && url.protocol !== "https:") throw refuse('"baseUrl" must be http or https.');
  if (url.username || url.password) throw refuse('"baseUrl" must not contain a user name or password.');
  return { text: raw, url };
}

// The checked config: { enabled, backend, timeoutMs } and, when they apply,
// baseUrl, model, allowRemote and apiKeyEnv. Throws one short line for the
// first thing that is wrong.
export function parseOptionEvalConfig(value) {
  const fields = ownFields(value);
  if (typeof fields.enabled !== "boolean") throw refuse('"enabled" must be true or false.');
  const enabled = fields.enabled;
  const backend = fields.backend === undefined ? "deterministic" : fields.backend;
  if (typeof backend !== "string" || !BACKENDS.includes(backend)) throw refuse(`"backend" must be one of: ${BACKENDS.join(", ")}.`);
  const timeoutMs = fields.timeoutMs === undefined ? DEFAULT_OPTION_EVAL_TIMEOUT_MS : fields.timeoutMs;
  if (!Number.isInteger(timeoutMs) || timeoutMs < MIN_OPTION_EVAL_TIMEOUT_MS || timeoutMs > MAX_OPTION_EVAL_TIMEOUT_MS) {
    throw refuse(`"timeoutMs" must be a whole number from ${MIN_OPTION_EVAL_TIMEOUT_MS} to ${MAX_OPTION_EVAL_TIMEOUT_MS}.`);
  }
  if (fields.allowRemote !== undefined && typeof fields.allowRemote !== "boolean") throw refuse('"allowRemote" must be true or false.');
  if (fields.apiKeyEnv !== undefined && (typeof fields.apiKeyEnv !== "string" || !ENV_NAME.test(fields.apiKeyEnv))) {
    throw refuse('"apiKeyEnv" is the name of an environment variable, not a key.');
  }
  if (fields.model !== undefined && (typeof fields.model !== "string" || !MODEL_NAME.test(fields.model))) {
    throw refuse('"model" must be a model name of letters, digits and . _ : / @ + -.');
  }
  const given = fields.baseUrl === undefined ? null : checkedUrl(fields.baseUrl);
  const calibrationFile = fields.calibrationFile === undefined ? undefined : checkedCalibrationPath(fields.calibrationFile);
  const probeConcurrency = fields.probeConcurrency === undefined ? undefined : checkedProbeConcurrency(fields.probeConcurrency);
  const uncertaintyBand = fields.uncertaintyBand === undefined ? undefined : checkedUncertaintyBand(fields.uncertaintyBand);

  let baseUrl = given?.text;
  let model = fields.model;
  if (backend === "jev") {
    if (baseUrl === undefined) baseUrl = JEV_DEFAULT_BASE_URL;
    if (model === undefined) model = JEV_DEFAULT_MODEL;
    if (given && given.url.protocol !== "https:" && !isLocalModelUrl(baseUrl)) throw refuse('"baseUrl" must be https for the "jev" backend.');
    if (enabled && fields.allowRemote !== true) throw refuse('the "jev" backend is a remote service, so it needs "allowRemote": true.');
    if (enabled && fields.apiKeyEnv === undefined) throw refuse('the "jev" backend needs "apiKeyEnv": the name of the variable that holds its key.');
  }
  if (backend === "local-logprobs") {
    // A local model is on this machine. In this file nothing makes it remote:
    // not "allowRemote", not https, and not a backend that is switched off.
    if (fields.allowRemote === true) throw refuse('the "local-logprobs" backend is a model on this machine, so it does not take "allowRemote": true.');
    if (baseUrl !== undefined && !isLocalModelUrl(baseUrl)) throw refuse('"baseUrl" must be on this machine (loopback) for the "local-logprobs" backend.');
    if (enabled && baseUrl === undefined) throw refuse('the "local-logprobs" backend needs "baseUrl".');
    if (enabled && model === undefined) throw refuse('the "local-logprobs" backend needs "model".');
  }

  const config = { enabled, backend, timeoutMs };
  if (baseUrl !== undefined) config.baseUrl = baseUrl;
  if (model !== undefined) config.model = model;
  if (fields.allowRemote !== undefined) config.allowRemote = fields.allowRemote;
  if (fields.apiKeyEnv !== undefined) config.apiKeyEnv = fields.apiKeyEnv;
  if (calibrationFile !== undefined) config.calibrationFile = calibrationFile;
  if (probeConcurrency !== undefined) config.probeConcurrency = probeConcurrency;
  if (uncertaintyBand !== undefined) config.uncertaintyBand = uncertaintyBand;
  return config;
}

// The config in the file. No file is the default. A file that is there and
// wrong throws one short line, and never the text that was in it.
export async function loadOptionEvalConfig(file) {
  let text;
  try {
    const info = await stat(file);
    if (!info.isFile()) throw refuse("it is not a regular file.");
    if (info.size > MAX_OPTION_EVAL_FILE_BYTES) throw refuse(`it is longer than ${MAX_OPTION_EVAL_FILE_BYTES} bytes.`);
    text = await readFile(file, "utf8");
  } catch (error) {
    if (error?.code === "ENOENT") return defaultOptionEvalConfig();
    if (String(error?.message ?? "").startsWith("option-eval config: ")) throw error;
    throw refuse("the file could not be read.");
  }
  if (Buffer.byteLength(text, "utf8") > MAX_OPTION_EVAL_FILE_BYTES) throw refuse(`it is longer than ${MAX_OPTION_EVAL_FILE_BYTES} bytes.`);
  let value;
  try {
    value = JSON.parse(text);
  } catch {
    // JSON.parse quotes what it could not read, so its own message is not passed on.
    throw refuse("the file is not valid JSON.");
  }
  return parseOptionEvalConfig(value);
}

// What scoreAskOption takes as its settings. The key comes from the variable
// the config names and from nowhere else: with no "apiKeyEnv" it is "", so no
// other model's key is ever sent. A config that is switched off gives
// { enabled: false, backend: "deterministic" }. With KAFKA_SRE_SANDBOX=1 in env
// or in this process the settings carry sandbox: true, and the scorer refuses "jev" and any
// "local-logprobs" URL that is not loopback before it sends anything.
export function resolveOptionScorerOptions(config, env = process.env) {
  const checked = parseOptionEvalConfig(config);
  if (checked.enabled === false) return { enabled: false, backend: "deterministic" };
  const source = env !== null && typeof env === "object" ? env : {};
  const options = { enabled: true, backend: checked.backend, timeoutMs: checked.timeoutMs };
  if (checked.baseUrl !== undefined) options.baseUrl = checked.baseUrl;
  if (checked.model !== undefined) options.model = checked.model;
  if (checked.allowRemote !== undefined) options.allowRemote = checked.allowRemote;
  options.apiKey = checked.apiKeyEnv ? String(source[checked.apiKeyEnv] ?? "") : "";
  // Passed on only when the file gave them, so the settings of every other config are what they were.
  if (checked.calibrationFile !== undefined) options.calibrationFile = checked.calibrationFile;
  if (checked.probeConcurrency !== undefined) options.probeConcurrency = checked.probeConcurrency;
  if (checked.uncertaintyBand !== undefined) options.uncertaintyBand = checked.uncertaintyBand;
  // A sandbox rehearsal: the scorer then sends nothing off this machine. The key is left out
  // when the variable is not set, so the settings of every other run are what they were.
  // The process's own variable counts whatever env was given, so an env cannot hide a sandbox.
  if (source?.KAFKA_SRE_SANDBOX === "1" || process.env?.KAFKA_SRE_SANDBOX === "1") options.sandbox = true;
  return options;
}
