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
// xoxb-, xoxp- and the rest, the app-level xapp-, the workflow xwfp-, and the
// rotating xoxe- and xoxe.xoxb- forms.
const SLACK_TOKEN = /\b(?:xoxe\.)?(?:xox[a-z]|xapp|xwfp)-[A-Za-z0-9-]+\b/g;
// The Socket Mode address carries a ticket, so all of it is a secret. A quote is
// not part of an address: it closes the value the address is in.
const SLACK_SOCKET = /\bwss?:\/\/[^\s"']+/gi;
// Grafana service account and cloud tokens.
const GRAFANA_TOKEN = /\bgl(?:sa|c)_[A-Za-z0-9_+/=-]{16,}/g;
// A JSON Web Token (a Microsoft Graph bearer token is one): three parts with dots,
// the first one starting with eyJ. A single pattern for it would scan a long word
// again from each eyJ in it, so a word is taken whole and looked at part by part.
const DOTTED_WORD = /[A-Za-z0-9_.-]+/g;
function withoutJwt(word) {
  if (!word.includes("eyJ")) return word;
  const parts = word.split(".");
  const out = [];
  for (let i = 0; i < parts.length; i += 1) {
    const start = /(?:^|-)eyJ/.exec(parts[i]);
    const from = start ? start.index + start[0].length - 3 : -1;
    if (from >= 0 && parts[i].length - from >= 11 && parts[i + 1]?.length >= 8 && parts[i + 2]?.length >= 8) {
      out.push(`${parts[i].slice(0, from)}[redacted]`);
      i += 2;
    } else out.push(parts[i]);
  }
  return out.join(".");
}
// A token that stands by itself, with no flag or name in front of it. The fixed
// prefix is what is matched. Each pattern has one run after the prefix, so it
// stays linear.
const GITHUB_TOKEN = /\bgh[pousr]_[A-Za-z0-9]{20,}\b/g;
const GITHUB_PAT = /\bgithub_pat_[A-Za-z0-9_]{20,}\b/g;
const AWS_ACCESS_KEY_ID = /\b(?:AKIA|ASIA)[0-9A-Z]{16}\b/g;
const API_KEY_PREFIX = /\bsk-(?:ant-[A-Za-z0-9_-]{20,}|proj-[A-Za-z0-9_-]{20,}|[A-Za-z0-9]{20,})\b/g;

// Remove what must never be stored or shared: PEM blocks, credential flags,
// webhook URLs, Slack tokens and Socket Mode addresses, Grafana tokens, JSON Web
// Tokens, GitHub tokens, AWS access key IDs, and sk- API keys. No length limit;
// each caller picks its own.
export function redactSecrets(value) {
  return String(value ?? "")
    .replace(PEM, "[redacted]")
    .replace(PEM_OPEN, "[redacted]")
    .replace(SECRET_FLAG, "$1[redacted]")
    .replace(WEBHOOK, "[redacted]")
    .replace(URL_USERINFO, "$1[redacted]@")
    .replace(SLACK_TOKEN, "[redacted]")
    .replace(SLACK_SOCKET, "[redacted]")
    .replace(GRAFANA_TOKEN, "[redacted]")
    .replace(DOTTED_WORD, withoutJwt)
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
// The same names with a quoted value. This one goes first: a link or a flag inside
// the quotes would take the closing quote with it, and the rest would stay. It
// leaves the quotes, so the patterns after it see a quoted value as before. After
// "?" or "&" the name is a parameter of a link, and a quote there closes the link.
const QUOTED_PAIR = /(?<![?&][\w.-]{0,32})([\w.-]{0,32}(?:password|passwd|passphrase|secret|token|api[_-]?key|private[_-]?key|access[_-]?key|credentials?)(?:[_.-]?(?:key|value))?["']?\s*[:=]\s*)(?:"[^"\n]*"|'[^'\n]*')/gi;
const emptied = (pair, name) => `${name}${pair.at(-1)}[redacted]${pair.at(-1)}`;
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
  const quoted = String(text ?? "").replace(PEM, "[redacted]").replace(PEM_OPEN, "[redacted]").replace(QUOTED_PAIR, emptied);
  return redactSecrets(quoted)
    .replace(AUTH_HEADER, "$1[redacted]")
    .replace(BEARER, "$1[redacted]")
    .replace(SECRET_PAIR, "$1[redacted]");
}
