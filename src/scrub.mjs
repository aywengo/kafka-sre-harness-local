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

// A dash or underscore suffix is part of the marker, so canary-123 does not
// leave a trailing tail. The pattern is not global: callers that replace build
// a fresh copy, and a test must not keep lastIndex.
const CANARY = /SYNTHETIC-SECRET-MARKER-[A-Za-z0-9]+(?:[-_][A-Za-z0-9]+)*/;
const PEM_MARK = /-----BEGIN [A-Z0-9 ]{1,40}-----/;
const KEEP_IDS = new Set(["role", "id", "toolCallId", "name"]);
// A context hook that walks a cycle or a few thousand levels throws, and Pi
// then replays the original messages. Stop well under the stack limit.
export const SCRUB_DEPTH_CAP = 32;
// Credential words inside a key. CamelCase, snake_case and kebab-case are split
// into tokens first. A concatenated name (privatekey, SECRETKEY, passwordvalue)
// is matched in any case. A final name, expiry or tokens keeps secretName,
// tokenExpiry, token-expiry, maxTokens and the key "tokens" intact.
const CREDENTIAL_TOKENS = new Set([
  "password", "passwd", "passphrase", "secret", "token", "cookie",
  "bearer", "authorization", "credential", "credentials", "apikey",
]);
const CREDENTIAL_PAIRS = new Set(["apikey", "privatekey", "accesskey"]);
const SENSITIVE_KEY = /^(?:[\w.-]{0,64}[_.-])?(?:password|passwd|passphrase|secret|token|api[_-]?key|apikey|private[_-]?key|access[_-]?key|credentials?|authorization|cookie|bearer)(?:[_.-]?(?:key|value))?$/i;

function replaceCanary(text) {
  return String(text).replace(new RegExp(CANARY.source, "g"), "[redacted]");
}

function keyTokens(key) {
  return String(key)
    .replace(/([a-z0-9])([A-Z])/g, "$1 $2")
    .replace(/([A-Z]+)([A-Z][a-z])/g, "$1 $2")
    .split(/[^A-Za-z0-9]+/)
    .filter(Boolean)
    .map((part) => part.toLowerCase());
}

function sensitiveKey(key) {
  const tokens = keyTokens(key);
  if (tokens.length === 0) return false;
  const last = tokens[tokens.length - 1];
  if (last === "name" || last === "expiry" || last === "tokens") return false;
  if (SENSITIVE_KEY.test(key)) return true;
  if (tokens.some((token) => CREDENTIAL_TOKENS.has(token))) return true;
  for (let i = 0; i < tokens.length - 1; i += 1) {
    if (CREDENTIAL_PAIRS.has(`${tokens[i]}${tokens[i + 1]}`)) return true;
  }
  return false;
}

function closedJsonShape(text) {
  return (text.startsWith("{") && text.endsWith("}")) || (text.startsWith("[") && text.endsWith("]"));
}

// A serialized tool-argument string, including one cut off before the closing
// bracket. A broker log or a Helm template does not start this way.
function serializedArgumentFragment(text) {
  return /^\{\s*["']/.test(text) || /^\[\s*[[{"']/.test(text);
}

// A truncated JSON fragment that already names a credential. The key is what
// is matched, so a log line that merely contains "token:" is left to scrubText.
const JSON_CREDENTIAL_KEY = /(?:^|[{,\[]\s*)["']?(?:password|passwd|passphrase|secret|token|api[_-]?key|apikey|private[_-]?key|access[_-]?key|credentials?|authorization|cookie|bearer)(?:[_.-]?(?:key|value))?["']?\s*:/i;

// Quoted object keys in a fragment that did not parse. The first array element
// may be null, a number, or anything else; the key is what decides.
function inspectQuotedKeys(text) {
  let any = false;
  for (let i = 0; i < text.length; i += 1) {
    const quote = text[i];
    if (quote !== '"' && quote !== "'") continue;
    let j = i + 1;
    let key = "";
    let closed = false;
    while (j < text.length && key.length <= 200) {
      const ch = text[j];
      if (ch === "\\") {
        key += text[j + 1] ?? "";
        j += 2;
        continue;
      }
      if (ch === quote) {
        closed = true;
        j += 1;
        break;
      }
      key += ch;
      j += 1;
    }
    if (!closed) {
      i = Math.max(j - 1, i);
      continue;
    }
    let k = j;
    while (k < text.length && (text[k] === " " || text[k] === "\t" || text[k] === "\n" || text[k] === "\r")) k += 1;
    if (text[k] === ":") {
      any = true;
      if (sensitiveKey(key)) return { any: true, sensitive: true };
    }
    i = j - 1;
  }
  return { any, sensitive: false };
}

function incompleteSecretJson(text) {
  if (!text.startsWith("{") && !text.startsWith("[")) return false;
  const keys = inspectQuotedKeys(text);
  if (keys.sensitive || JSON_CREDENTIAL_KEY.test(text)) return true;
  return keys.any && secretText(text);
}

function scrubStringValue(text, depth, seen) {
  const trimmed = text.trim();
  const closed = closedJsonShape(trimmed);
  if (closed && depth < 8) {
    try {
      const parsed = JSON.parse(trimmed);
      if (parsed && typeof parsed === "object") {
        const serial = JSON.stringify(walk(parsed, depth + 1, seen, false));
        JSON.parse(serial);
        if (secretSerial(serial)) return "[redacted]";
        return serial;
      }
    } catch {
      // A bracketed broker log is not JSON. Decide from the text below.
    }
  }
  // Malformed argument JSON and a fragment that names a credential stay
  // withheld. Ordinary text that only begins and ends with a bracket is
  // scrubbed as prose, not replaced wholesale.
  if (serializedArgumentFragment(trimmed) || incompleteSecretJson(trimmed)) return "[redacted]";
  return replaceCanary(scrubText(text));
}

function walk(value, depth, seen, keepIds) {
  if (typeof value === "string") return scrubStringValue(value, depth, seen);
  if (value && typeof value === "object") {
    if (depth > SCRUB_DEPTH_CAP) return "[redacted]";
    if (seen.has(value)) return "[redacted]";
    seen.add(value);
    try {
      if (Array.isArray(value)) return value.map((item) => walk(item, depth + 1, seen, keepIds));
      const out = {};
      for (const [key, item] of Object.entries(value)) {
        const nextKey = replaceCanary(scrubText(key));
        if (sensitiveKey(key)) {
          out[nextKey] = "[redacted]";
          continue;
        }
        if (keepIds && KEEP_IDS.has(key) && (typeof item === "string" || typeof item === "number") && !secretText(item)) {
          out[nextKey] = item;
          continue;
        }
        out[nextKey] = walk(item, depth + 1, seen, keepIds);
      }
      return out;
    } finally {
      seen.delete(value);
    }
  }
  return value;
}

// Walk objects, arrays, strings, and JSON strings. Numbers and booleans stay.
// A sensitive key's value is the quoted string "[redacted]", never a bare token.
export function scrubStructured(value, depth = 0) {
  return walk(value, depth, new WeakSet(), false);
}

// A projection for model history. Tool ids and roles stay. A name that itself
// holds a secret is still scrubbed. Cycles and deep trees cannot throw.
export function scrubProjection(value, depth = 0) {
  return walk(value, depth, new WeakSet(), true);
}

function secretText(value) {
  if (typeof value !== "string" && typeof value !== "number") return false;
  const text = String(value);
  return CANARY.test(text) || PEM_MARK.test(text) || scrubText(text) !== text;
}

function secretSerial(serial) {
  return CANARY.test(serial) || PEM_MARK.test(serial);
}

// True when a serialized payload would still send a canary or a PEM header.
export function payloadStillSecret(value) {
  let serial;
  try {
    serial = typeof value === "string" ? value : JSON.stringify(value);
  } catch {
    return true;
  }
  return typeof serial === "string" && secretSerial(serial);
}
