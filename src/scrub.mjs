// What must never be stored, shown or sent on. This is a leaf module: it
// imports nothing, so k8s.mjs, triage.mjs, memory.mjs and bundle.mjs can all use it.

const PEM = /-----BEGIN [A-Z0-9 ]{1,40}-----[\s\S]*?-----END [A-Z0-9 ]{1,40}-----/g;
const SECRET_FLAG = /(--(?:token|password|kubeconfig|client-key|client-certificate)\s*(?:=|\s+)\s*)(\S+)/gi;
const WEBHOOK = /https?:\/\/\S*(?:hooks\.slack\.com|webhook\.office\.com|outlook\.office\.com\/webhook)\S*/gi;
const SLACK_TOKEN = /\bxox[baprs]-[A-Za-z0-9-]+\b/g;

// Remove what must never be stored or shared: PEM blocks, credential flags,
// webhook URLs, Slack tokens. No length limit; each caller picks its own.
export function redactSecrets(value) {
  return String(value ?? "")
    .replace(PEM, "[redacted]")
    .replace(SECRET_FLAG, "$1[redacted]")
    .replace(WEBHOOK, "[redacted]")
    .replace(SLACK_TOKEN, "[redacted]");
}

// Free text from a cluster or an incident is not a credential field by name, so
// it can echo a credential back. This adds the shapes it can carry: an
// Authorization or Bearer value, and name=value / name: value for the usual
// secret names. The shape is what is caught, never a particular value.
const SECRET_PAIR = /\b((?:password|passwd|secret|token|api[_-]?key|private[_-]?key|client[_-]?secret|access[_-]?key|credentials?)["']?\s*[:=]\s*["']?)([^\s"',;)}\]]+)/gi;
const AUTH_HEADER = /\b(authorization["']?\s*[:=]\s*["']?)(?:bearer\s+|basic\s+)?[^\s"',;]+/gi;
const BEARER = /\b(bearer\s+)[A-Za-z0-9._~+/=-]{8,}/gi;

// A flag whose name holds a credential word and that is followed by a value,
// as --token VALUE, --token=VALUE or --password VALUE. The value is not looked
// at. A flag with no credential word in its name, like --tail 5, is not caught.
const CREDENTIAL_FLAG = /(?:^|\s)--?[A-Za-z0-9_.-]*(?:token|password|passwd|secret|credential|passphrase|api[_-]?key|apikey|private[_-]?key|bearer|authorization)[A-Za-z0-9_.-]*(?:=|\s+)\S/i;

export function holdsCredentialFlag(text) {
  return CREDENTIAL_FLAG.test(String(text ?? ""));
}

export function scrubText(text) {
  return redactSecrets(text)
    .replace(AUTH_HEADER, "$1[redacted]")
    .replace(BEARER, "$1[redacted]")
    .replace(SECRET_PAIR, "$1[redacted]");
}
