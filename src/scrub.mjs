// What must never be stored, shown or sent on. This is a leaf module: it
// imports nothing, so k8s.mjs, triage.mjs, memory.mjs and bundle.mjs can all use it.

// Every pattern here runs on untrusted text, so each one must stay linear: no
// two unbounded runs that can overlap, and a bound on any run that precedes a
// word.
// A complete PEM block. The body stops at any run of five dashes, so a text full
// of BEGIN lines is not rescanned once per line.
const PEM = /-----BEGIN [A-Z0-9 ]{1,40}-----(?:[^-]|-(?!----))*?-----END [A-Z0-9 ]{1,40}-----/g;
// A BEGIN line with no END line: the marker and the base64 lines after it, nothing else.
const PEM_OPEN = /-----BEGIN [A-Z0-9 ]{1,40}-----(?:\r?\n[A-Za-z0-9+/=]+[ \t]*(?=\r?\n|$))*/g;
const CREDENTIAL_WORDS = "token|password|passwd|secret|credential|passphrase|api[_-]?key|apikey|private[_-]?key|bearer|authorization";
// Flag names only. token and secret must not continue into a lowercase letter,
// so --max-tokens and --tokens are left alone, while --token, --token-file and
// --tokenFile still match.
const FLAG_WORDS = "token(?![a-z])|password|passwd|secret(?![a-z])|credentials?|passphrase|api[_-]?key|apikey|private[_-]?key|bearer|authorization";
// Node 22 rejects an inline (?-i:) group. Fold each letter by hand and leave
// the lowercase lookahead as written, so the flag match is case-insensitive
// without also folding [a-z].
function foldLetters(source) {
  let out = "";
  for (let i = 0; i < source.length; i += 1) {
    if (source.startsWith("(?![a-z])", i)) {
      out += "(?![a-z])";
      i += "(?![a-z])".length - 1;
      continue;
    }
    const ch = source[i];
    if (ch >= "a" && ch <= "z") out += `[${ch}${ch.toUpperCase()}]`;
    else if (ch >= "A" && ch <= "Z") out += `[${ch.toLowerCase()}${ch}]`;
    else out += ch;
  }
  return out;
}
const flagWords = foldLetters(FLAG_WORDS);
const fileFlags = foldLetters("kubeconfig|client-key|client-certificate");
// A flag, with one or two dashes, whose name holds a credential word, plus the
// three file flags. A value that opens with a quote runs to the matching quote
// on the same line.
const SECRET_FLAG = new RegExp(`((?<![\\w-])--?[A-Za-z0-9_.-]{0,64}(?:${flagWords}|${fileFlags})[A-Za-z0-9_.-]{0,64}(?:\\s*=\\s*|\\s+))(?:"[^"\\n]*"|'[^'\\n]*'|\\S+)`, "g");
// user:password@ in a URL.
const URL_USERINFO = /(:\/\/)[^\s/@:]{1,64}:[^\s/@]{1,128}@/g;
const WEBHOOK = /https?:\/\/\S{0,200}?(?:hooks\.slack\.com|webhook\.office\.com|outlook\.office\.com\/webhook)\S*/gi;
const SLACK_TOKEN = /\bxox[baprs]-[A-Za-z0-9-]+\b/g;
// A token that stands by itself, with no flag or name in front of it. The fixed
// prefix is what is matched. Each pattern has one run after the prefix, so it
// stays linear.
const GITHUB_TOKEN = /\bgh[pousr]_[A-Za-z0-9]{20,}\b/g;
const GITHUB_PAT = /\bgithub_pat_[A-Za-z0-9_]{20,}\b/g;
const AWS_ACCESS_KEY_ID = /\b(?:AKIA|ASIA)[0-9A-Z]{16}\b/g;
const API_KEY_PREFIX = /\bsk-(?:ant-[A-Za-z0-9_-]{20,}|proj-[A-Za-z0-9_-]{20,}|[A-Za-z0-9]{20,})\b/g;

// Remove what must never be stored or shared: PEM blocks, credential flags,
// webhook URLs, Slack tokens, GitHub tokens, AWS access key IDs, and sk- API
// keys. No length limit; each caller picks its own.
export function redactSecrets(value) {
  return String(value ?? "")
    .replace(PEM, "[redacted]")
    .replace(PEM_OPEN, "[redacted]")
    .replace(SECRET_FLAG, "$1[redacted]")
    .replace(WEBHOOK, "[redacted]")
    .replace(URL_USERINFO, "$1[redacted]@")
    .replace(SLACK_TOKEN, "[redacted]")
    .replace(GITHUB_TOKEN, "[redacted]")
    .replace(GITHUB_PAT, "[redacted]")
    .replace(AWS_ACCESS_KEY_ID, "[redacted]")
    .replace(API_KEY_PREFIX, "[redacted]");
}

// Free text from a cluster or an incident is not a credential field by name, so
// it can echo a credential back. This adds the shapes it can carry: an
// Authorization or Bearer value, and name=value / name: value for the usual
// secret names. The shape is what is caught, never a particular value.
// The name ends in a credential word, with up to 32 word characters, dots or
// dashes in front (KAFKA_PASSWORD, ssl.keystore.password), and may then add
// key or value (secretKey, AWS_SECRET_ACCESS_KEY, clientSecretValue). Nothing
// else may follow the word, so token-expiry, tokens and secretName are left alone.
const SECRET_PAIR = /([\w.-]{0,32}(?:password|passwd|passphrase|secret|token|api[_-]?key|private[_-]?key|access[_-]?key|credentials?)(?:[_.-]?(?:key|value))?["']?\s*[:=]\s*)(?!\[redacted\])(?:"[^"\n]*"|'[^'\n]*'|["']?[^\s"',;)}\]]+)/gi;
const AUTH_HEADER = /\b(authorization["']?\s*[:=]\s*["']?)(?:bearer\s+|basic\s+)?[^\s"',;]+/gi;
const BEARER = /\b(bearer\s+)[A-Za-z0-9._~+/=-]{8,}/gi;

// A flag whose name holds a credential word and that is followed by a value,
// as --token VALUE, --token=VALUE or --password VALUE. The value is not looked
// at. A flag with no credential word in its name, like --tail 5, is not caught.
const CREDENTIAL_FLAG = new RegExp(`(?:^|\\s)--?[A-Za-z0-9_.-]{0,64}(?:${flagWords})[A-Za-z0-9_.-]{0,64}(?:=|\\s+)\\S`);

export function holdsCredentialFlag(text) {
  return CREDENTIAL_FLAG.test(String(text ?? ""));
}

export function scrubText(text) {
  return redactSecrets(text)
    .replace(AUTH_HEADER, "$1[redacted]")
    .replace(BEARER, "$1[redacted]")
    .replace(SECRET_PAIR, "$1[redacted]");
}

const CANARY = /SYNTHETIC-SECRET-MARKER-[A-Za-z0-9]+/g;
const PEM_MARK = /-----BEGIN [A-Z0-9 ]{1,40}-----/;
const KEEP_IDS = new Set(["role", "id", "toolCallId", "name"]);

function scrubStringValue(text, depth) {
  const scrubbed = scrubText(text).replace(CANARY, "[redacted]");
  const trimmed = scrubbed.trim();
  if (depth < 8 && ((trimmed.startsWith("{") && trimmed.endsWith("}")) || (trimmed.startsWith("[") && trimmed.endsWith("]")))) {
    try {
      const parsed = JSON.parse(trimmed);
      if (parsed && typeof parsed === "object") return JSON.stringify(scrubStructured(parsed, depth + 1));
    } catch {
      // The string is not JSON. The scrubbed text is the value.
    }
  }
  return scrubbed;
}

// Walk objects, arrays, strings, and JSON strings. Numbers and booleans stay.
export function scrubStructured(value, depth = 0) {
  if (depth > 40) return "[redacted]";
  if (typeof value === "string") return scrubStringValue(value, depth);
  if (Array.isArray(value)) return value.map((item) => scrubStructured(item, depth + 1));
  if (value && typeof value === "object") {
    const out = {};
    for (const [key, item] of Object.entries(value)) {
      out[key] = scrubStructured(item, depth + 1);
    }
    return out;
  }
  return value;
}

// A projection for model history. Tool ids and roles stay. A name that itself
// holds a secret is still scrubbed.
export function scrubProjection(value, depth = 0) {
  if (Array.isArray(value)) return value.map((item) => scrubProjection(item, depth + 1));
  if (value && typeof value === "object") {
    const out = {};
    for (const [key, item] of Object.entries(value)) {
      if (KEEP_IDS.has(key) && (typeof item === "string" || typeof item === "number") && !secretText(item)) {
        out[key] = item;
      } else {
        out[key] = scrubProjection(item, depth + 1);
      }
    }
    return out;
  }
  if (typeof value === "string") return scrubStringValue(value, depth);
  return value;
}

function secretText(value) {
  if (typeof value !== "string") return false;
  return value.includes("SYNTHETIC-SECRET-MARKER-") || PEM_MARK.test(value) || scrubText(value) !== value;
}

// True when a serialized payload would still send a canary or a PEM header.
export function payloadStillSecret(value) {
  const serial = typeof value === "string" ? value : JSON.stringify(value);
  return /SYNTHETIC-SECRET-MARKER-[A-Za-z0-9]+/.test(serial) || /-----BEGIN [A-Z0-9 ]{1,40}-----/.test(serial);
}
