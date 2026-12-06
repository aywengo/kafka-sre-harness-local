// The riskJudge key of config/verifier.json: the one switch for the optional
// secondary review. It lives apart from the hook so the overlay config can
// check it without a cycle. The rules are those of the verifier's judge flags
// (contract v1, section 13). An error line never holds the URL or the model.

export const CONFIG_FILE = "config/verifier.json";
export const DEFAULT_JUDGE_TIMEOUT = 2000;
export const JUDGE_TIMEOUT_RANGE = Object.freeze({ min: 50, max: 30000 });
export const MAX_JUDGE_URL_LENGTH = 2048;

// Off is the default: a missing file, a missing key and enabled: false.
export const DEFAULT_RISK_JUDGE = Object.freeze({ enabled: false });

const HOST_AND_PATH = /^http:\/\/(?:127\.0\.0\.1|localhost|\[::1\])(?::([1-9][0-9]{0,4}))?((?:\/[A-Za-z0-9._~-]+)*)\/?$/;
const MODEL_RULE = /^[A-Za-z0-9][A-Za-z0-9._:/@+-]{0,199}$/;
const KEYS = new Set(["enabled", "url", "model", "timeoutMs"]);

function plain(value) {
  return Boolean(value) && typeof value === "object" && !Array.isArray(value);
}

// True when value is a plain http loopback URL in the grammar of the service.
export function judgeUrlOk(value) {
  if (typeof value !== "string" || value.length > MAX_JUDGE_URL_LENGTH) return false;
  const found = HOST_AND_PATH.exec(value);
  if (!found) return false;
  if (found[1] !== undefined && Number(found[1]) > 65535) return false;
  return found[2].split("/").every((part) => part !== "." && part !== "..");
}

export function judgeModelOk(value) {
  return typeof value === "string" && MODEL_RULE.test(value);
}

export function judgeTimeoutOk(value) {
  return Number.isInteger(value) && value >= JUDGE_TIMEOUT_RANGE.min && value <= JUDGE_TIMEOUT_RANGE.max;
}

// Checks the value of the riskJudge key, or undefined when the key is absent.
// Returns { enabled: false } or { enabled, url, model, timeoutMs } (with only
// the members that were given when it is off). Throws one short line.
export function parseRiskJudgeConfig(value) {
  if (value === undefined) return { ...DEFAULT_RISK_JUDGE };
  if (!plain(value)) throw new Error(`${CONFIG_FILE} riskJudge must be an object.`);
  for (const key of Object.keys(value)) {
    if (!KEYS.has(key)) throw new Error(`${CONFIG_FILE} riskJudge has an unknown key: ${key}.`);
  }
  if (typeof value.enabled !== "boolean") throw new Error(`${CONFIG_FILE} riskJudge.enabled must be true or false.`);
  const out = { enabled: value.enabled };
  if (value.url !== undefined) {
    if (!judgeUrlOk(value.url)) throw new Error(`${CONFIG_FILE} riskJudge.url must be a plain http URL on 127.0.0.1, localhost or [::1].`);
    out.url = value.url;
  }
  if (value.model !== undefined) {
    if (!judgeModelOk(value.model)) throw new Error(`${CONFIG_FILE} riskJudge.model is not a valid model name.`);
    out.model = value.model;
  }
  if (value.timeoutMs !== undefined) {
    if (!judgeTimeoutOk(value.timeoutMs)) throw new Error(`${CONFIG_FILE} riskJudge.timeoutMs must be an integer from 50 to 30000.`);
    out.timeoutMs = value.timeoutMs;
  }
  if (value.enabled) {
    if (out.url === undefined) throw new Error(`${CONFIG_FILE} riskJudge.url is required when the judge is enabled.`);
    if (out.model === undefined) throw new Error(`${CONFIG_FILE} riskJudge.model is required when the judge is enabled.`);
    out.timeoutMs ??= DEFAULT_JUDGE_TIMEOUT;
  }
  return out;
}
