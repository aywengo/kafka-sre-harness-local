import { serializedCredential } from "./verifier.mjs";

/**
 * Read-only gate for kubectl, oc, helm, and Kafka admin CLIs.
 *
 * read    — safe to run (allow is true)
 * confirm — mutates a cluster or registry; the environment's trust decides
 * block   — secrets, tokens, or shell injection; never unlocked
 *
 * Every result is { allow, kind, reason, actionClass }. actionClass is read,
 * write or destructive (null for a block). A call that is not positively known
 * to be a read or a write is destructive: an unknown call is never read as safe.
 * When a call matches both, destructive wins.
 */

// Shell chaining, substitution, redirection and ANSI-C quoting. Brace expansion needs a
// quote-aware scan of its own (hasBraceExpansion).
const META = /[;&|`<>]|\n|\$\(|\$\{|\$'/;

// A credential in a command-line flag name or value (kubectl, oc, helm, Kafka tools).
const CREDENTIAL_WORDS = "token|password|passwd|secret|credential|authorization|api[-_ ]?key|bearer|passphrase|private[-_ ]?key";
const CREDENTIAL_NAME = new RegExp(CREDENTIAL_WORDS, "i");
const CREDENTIAL_ASSIGN = new RegExp(`(?:${CREDENTIAL_WORDS})=`, "i");

// A credential in an MCP tool argument: a key, or a string value.
const ARGUMENT_KEY = new RegExp(CREDENTIAL_WORDS, "i");
// A key that is one of these words, alone or as a part (set-cookie, x_auth).
const ARGUMENT_KEY_PARTS = new Set(["cookie", "cookies", "auth", "cred", "creds"]);
// A string value is refused when it assigns a credential (a credential word, an optional closing quote and
// spaces, then : or =) or embeds a flag whose name holds a credential word. A word alone is not refused.
const ARGUMENT_CREDENTIAL_VALUE = new RegExp(`(?:${CREDENTIAL_WORDS})["']?\\s*[:=]`, "i");
const CREDENTIAL_FLAG_TEXT = new RegExp(`(?:^|\\s)-{1,2}[A-Za-z0-9_.-]*(?:${CREDENTIAL_WORDS})`, "i");
// A name followed by an optional closing quote, optional spaces, then : or =. The name is the whole run of
// characters directly before that which are not whitespace, a quote, a backtick, a backslash (an escaped quote
// in JSON text), ? & # (so a URL is judged by its parameter, not its path), : = or a comma.
const NAME_ASSIGNMENT = /([^\s"'`\\?&#:=,]+)["']?\s*[:=]/g;
// A whole value that is the name of a custom header: x- and then name characters.
const CUSTOM_HEADER_NAME = /^x-[a-z0-9_.-]+$/;
// Whole values that name a header carrying a credential.
const CREDENTIAL_HEADERS = new Set(["authorization", "proxy-authorization", "cookie", "set-cookie"]);
// A URL with user information: :// then anything but / whitespace ? #, then @.
const USER_INFO_URL = /:\/\/[^/\s?#]*@/;

// User information after // anywhere in a word: a scheme-relative URL (//user:pass@host), one glued to a short
// flag (-s//u:pw@host) or after =.
const SCHEME_RELATIVE_USER_INFO = /\/\/[^/\s?#]*@/;

// A command-line word that is, or holds, a URL with user information.
function hasUserInfo(word) {
  return USER_INFO_URL.test(word) || SCHEME_RELATIVE_USER_INFO.test(word);
}

// Variables that move the cluster a kubectl or helm command reaches (the kubeconfig, or where it is found).
const TARGET_VARIABLES = ["HOME", "KUBECONFIG", "HELM_KUBECONTEXT", "HELM_KUBEAPISERVER", "HELM_NAMESPACE", "HELM_KUBETOKEN"];

const MAX_ARGUMENT_DEPTH = 32;

const READ_VERBS = new Set([
  "get",
  "describe",
  "logs",
  "top",
  "api-resources",
  "api-versions",
  "explain",
  "version",
  "cluster-info",
  "diff",
  "wait",
]);

// Flags that take a separate value, before the verb and after it.
const VALUE_FLAGS = new Set([
  "--context",
  "--cluster",
  "--user",
  "--namespace",
  "-n",
  "--kubeconfig",
  "--as",
  "--as-group",
  "--as-uid",
  "--cache-dir",
  "--certificate-authority",
  "--client-certificate",
  "--client-key",
  "--token",
  "--password",
  "--username",
  "--request-timeout",
  "-s",
  "--server",
  "-o",
  "--output",
  "-l",
  "--selector",
  "-c",
  "--container",
  "--tail",
  "--since",
  "--since-time",
  "--field-selector",
  "--sort-by",
  "--chunk-size",
  "--subresource",
  "--tls-server-name",
  "--proxy-url",
  "-v",
  "--v",
  "--vmodule",
  "--log-flush-frequency",
  "--stderrthreshold",
]);

// Flags with no value that may stand before the verb. Any other flag there that is not
// --flag=value hides where the verb is.
const KUBE_BOOLEAN_FLAGS = new Set([
  "--insecure-skip-tls-verify",
  "--warnings-as-errors",
  "--disable-compression",
  "--match-server-version",
  "--add-dir-header",
  "--alsologtostderr",
  "--logtostderr",
  "--skip-headers",
  "--skip-log-headers",
  "-h",
  "--help",
]);

// Flags that take a value and matter only when finding the resource a verb
// acts on (not when finding the verb itself).
const RESOURCE_VALUE_FLAGS = new Set([
  "-f",
  "--filename",
  "-k",
  "--kustomize",
  "-p",
  "--patch",
  "--patch-file",
  "--type",
  "--replicas",
  "--grace-period",
  "--timeout",
  "--image",
  "--field-manager",
  "--overrides",
]);

const KUBE_WRITE_VERBS = new Set([
  "annotate",
  "label",
  "patch",
  "apply",
  "edit",
  "scale",
  "set",
  "cordon",
  "uncordon",
  "create",
  "taint",
  "expose",
  "rollout",
]);

const KUBE_ROLLOUT_READS = new Set(["status", "history"]);

const HELM_WRITE_VERBS = new Set(["install", "upgrade", "rollback"]);

const HELM_VALUE_FLAGS = new Set([
  "-n",
  "--namespace",
  "--kube-context",
  "--kubeconfig",
  "--kube-apiserver",
  "--kube-as-user",
  "--kube-as-group",
  "--kube-ca-file",
  "--burst-limit",
  "--qps",
  "--registry-config",
  "--repository-cache",
  "--repository-config",
]);

const HELM_BOOLEAN_FLAGS = new Set(["--debug", "-h", "--help"]);

// `helm get` subcommands that print credential values or Secret manifests.
const HELM_GET_SECRET_SUBS = new Set(["values", "all", "manifest", "hooks"]);

const HARD_BLOCK_VERBS = new Set(["exec", "debug", "attach", "cp", "rsh", "rsync"]);

// Any binary named kafka-<words> (with .sh or .bat) is a Kafka admin tool, except this harness's own.
const KAFKA_TOOL = /^kafka-[a-z0-9]+(?:-[a-z0-9]+)*(?:\.sh|\.bat)?$/;
const OWN_TOOL = /^kafka-sre(?:-|\.|$)/;

const KAFKA_DESTRUCTIVE_FLAGS = [
  "--delete",
  "--delete-config",
  "--delete-offsets",
  "--reset-offsets",
  "--execute",
  "--remove",
  "--bootstrap-controller",
];

const KAFKA_WRITE_FLAGS = ["--create", "--alter", "--add-config", "--add"];

// A call is a read only with one of these. --bootstrap-server only says where to connect.
const KAFKA_READ_FLAGS = ["--list", "--describe", "--verify"];

const MCP_READ_PREFIXES = [
  "get_",
  "list_",
  "describe_",
  "export_",
  "compare_",
  "check_",
];

// Only these two spellings are the verifier. Mixed case, extra separators, and
// any other alias stay a different server. The eight leaves are exact case.
export const CANONICAL_VERIFIER_SERVER = "kafka-sre-verifier";
const VERIFIER_SERVER_LITERALS = new Set(["kafka-sre-verifier", "kafka_sre_verifier"]);
export const VERIFIER_LEAVES = new Set([
  "check_action",
  "plan_diagnostics",
  "check_config",
  "check_manifest",
  "check_command",
  "lookup_fact_frames",
  "lookup_kb",
  "evaluate_risk",
]);

export function canonicalMcpServer(value) {
  return typeof value === "string" && VERIFIER_SERVER_LITERALS.has(value) ? CANONICAL_VERIFIER_SERVER : "";
}

// Any server name shaped like the verifier (canonical or impostor), across
// hyphens, underscores, dots, colons, extra words, or alphanumeric collapse.
export function isVerifierShapedServer(name) {
  if (typeof name !== "string" || !name) return false;
  if (VERIFIER_SERVER_LITERALS.has(name)) return true;
  if (/kafka.*sre.*verifier/i.test(name)) return true;
  return name.replace(/[^a-z0-9]/gi, "").toLowerCase().includes("kafkasreverifier");
}

// Broader than a single separator shape. The two canonical literals are not
// impostors. Mixed case, an extra word, collapsed separators, and a second hyphen are.
function impostorVerifierServer(server) {
  if (typeof server !== "string" || !server) return false;
  if (VERIFIER_SERVER_LITERALS.has(server)) return false;
  return isVerifierShapedServer(server);
}

function normalizeIdentifier(text) {
  return String(text).replace(/[^A-Za-z0-9]+/g, "_").replace(/^_+|_+$/g, "").toLowerCase();
}

export function reservedVerifierLeaf(leaf) {
  if (typeof leaf !== "string" || !leaf) return false;
  if (VERIFIER_LEAVES.has(leaf)) return true;
  const folded = leaf.toLowerCase();
  if (VERIFIER_LEAVES.has(folded)) return true;
  // Pi turns every character outside [A-Za-z0-9_] into "_", so check-command
  // is the same leaf as check_command before the gate sees the tool name.
  if (VERIFIER_LEAVES.has(leaf.replace(/[^A-Za-z0-9_]/g, "_").toLowerCase())) return true;
  const collapsed = normalizeIdentifier(leaf);
  if (!collapsed) return false;
  if (VERIFIER_LEAVES.has(collapsed)) return true;
  for (const reserved of VERIFIER_LEAVES) {
    if (collapsed.endsWith(`_${reserved}`) || collapsed.startsWith(`${reserved}_`)) return true;
  }
  return false;
}

// Detects boundary-split impostors like mcp__evil-check__command where the
// server suffix and leaf combine across separators into a reserved verifier leaf.
function boundarySplitVerifierLeaf(server, leaf) {
  if (typeof server !== "string" || !server || typeof leaf !== "string" || !leaf) return false;
  const normServer = normalizeIdentifier(server);
  const normLeaf = normalizeIdentifier(leaf);
  if (!normServer || !normLeaf) return false;
  const combined = `${normServer}_${normLeaf}`;
  for (const reserved of VERIFIER_LEAVES) {
    if (combined === reserved || combined.endsWith(`_${reserved}`)) return true;
  }
  return false;
}

// True when any tool name (MCP or bare) impersonates the verifier server or a
// verifier leaf across hyphen, dot, colon, or case normalization.
export function isVerifierLookalikeToolName(toolName) {
  if (typeof toolName !== "string" || !toolName) return false;
  if (toolName.startsWith("mcp__")) return verifierRelatedName(toolName);
  return isVerifierShapedServer(toolName) || reservedVerifierLeaf(toolName);
}

// mcp__<server>__<leaf>. One separator. The server may hold single underscores.
function anchoredMcp(toolName) {
  if (typeof toolName !== "string" || !toolName.startsWith("mcp__")) return null;
  const body = toolName.slice("mcp__".length);
  const splitAt = body.indexOf("__");
  if (splitAt <= 0) return null;
  const server = body.slice(0, splitAt);
  const leaf = body.slice(splitAt + 2);
  if (!server || !leaf || leaf.includes("__")) return null;
  return { server, leaf, canonical: canonicalMcpServer(server) };
}

// A name part ending in "_" matches anywhere in the tool name; any other part
// must be a whole word of it. A tool that is neither a read nor one of the write
// parts is destructive, so the destructive list only names the common cases.
const MCP_WRITE_PARTS = ["register", "create", "update", "alter", "restart", "pause", "resume", "approve", "add_"];

const MCP_DESTRUCTIVE_PARTS = ["delete", "remove", "drop", "clear", "restore", "migrate", "scale", "reset", "stop_"];

// A tool whose name has one of these as a word runs code or opens a session.
const MCP_BLOCKED_NAME_PARTS = new Set([
  "exec",
  "execute",
  "attach",
  "debug",
  "shell",
  "shells",
  "rsh",
  "ssh",
]);

// These name code only together with a verb that runs it: run_command, eval_script. get_commands reads.
const MCP_CODE_NAME_PARTS = new Set(["command", "commands", "script", "scripts", "code"]);
const MCP_RUN_PARTS = new Set(["run", "eval"]);

export function tokenize(command) {
  const out = [];
  let cur = "";
  let quote = null;
  for (const c of command) {
    if (quote) {
      if (c === quote) quote = null;
      else cur += c;
      continue;
    }
    if (c === '"' || c === "'") {
      quote = c;
      continue;
    }
    if (c === " " || c === "\t") {
      if (cur) out.push(cur);
      cur = "";
      continue;
    }
    cur += c;
  }
  if (cur) out.push(cur);
  return out;
}

// A word with its backslashes removed, as a POSIX shell passes it on.
function unescaped(token) {
  return token.replace(/\\/g, "");
}

function baseName(token) {
  const parts = token.split(/[/\\]/);
  return parts[parts.length - 1];
}

function isAssignment(token) {
  return /^[A-Za-z_][A-Za-z0-9_]*=/.test(token);
}

function flagTakesValue(flag) {
  const name = flag.split("=")[0];
  return VALUE_FLAGS.has(name);
}

function resourceIsSecret(resource) {
  if (!resource) return false;
  return resource
    .split(",")
    .some((part) => /^(secret|secrets)(\.|\/|$)/i.test(part));
}

function tokenIsSecretPath(token) {
  return /\/secrets?(?:\/|$|\?)/i.test(token);
}

function mcpMatches(leaf, parts) {
  return parts.some((part) => {
    if (part.endsWith("_")) return leaf.includes(part);
    return new RegExp(`(?:^|_)${part}(?:_|$)`).test(leaf);
  });
}

// Brace expansion: an unquoted { ... , ... } (or { ... .. ... }) in one word. A quoted JSON body, and
// a brace with no comma (stash@{0}), are not expansions.
function hasBraceExpansion(command) {
  let quote = null;
  const stack = [];
  for (let i = 0; i < command.length; i += 1) {
    const c = command[i];
    if (quote) {
      if (c === quote) quote = null;
      continue;
    }
    if (c === '"' || c === "'") {
      quote = c;
    } else if (c === " " || c === "\t") {
      stack.length = 0;
    } else if (c === "{") {
      stack.push(false);
    } else if (c === "," || (c === "." && command[i + 1] === ".")) {
      if (stack.length) stack[stack.length - 1] = true;
    } else if (c === "}") {
      if (stack.length && stack.pop()) return true;
    }
  }
  return false;
}

function shellFragment(command) {
  return META.test(command) || hasBraceExpansion(command);
}

// ---- which command is it? ---------------------------------------------------------------------------

// The names a command word can mean: as written, with a Windows path or directory dropped, lower case, and
// with a trailing .exe dropped; and again with backslashes removed (k\ubectl is kubectl to a POSIX shell).
// A backslash is not an escape to tokenize: on PowerShell it separates a path.
function binaryNames(token) {
  const clean = (text) => baseName(text).toLowerCase().replace(/\.exe$/, "");
  return [clean(token), clean(token.replace(/\\/g, ""))];
}

function gatedKind(token) {
  for (const name of binaryNames(token)) {
    if (name === "kubectl" || name === "oc") return "kube";
    if (name === "helm") return "helm";
    if (KAFKA_TOOL.test(name) && !OWN_TOOL.test(name)) return "kafka";
  }
  return "";
}

// An unquoted ?, * or [ : a shell expands it against the file names of the working directory, so the
// word the program receives is not the word that was written. Quote-aware, like the brace scan.
function hasUnquotedGlob(command) {
  let quote = null;
  for (const c of command) {
    if (quote) {
      if (c === quote) quote = null;
    } else if (c === '"' || c === "'") {
      quote = c;
    } else if (c === "?" || c === "*" || c === "[") {
      return true;
    }
  }
  return false;
}

const SHELLS = new Set(["bash", "sh", "zsh", "dash", "ksh", "fish", "pwsh", "powershell"]);
const POWERSHELLS = new Set(["pwsh", "powershell"]);
// Shell flags that take a value of their own, so `bash -o posix -c '...'` finds its -c.
const SHELL_VALUE_FLAGS = ["-o", "-O", "+o", "+O", "--rcfile", "--init-file"];
const POWERSHELL_VALUE_FLAGS = [
  "-executionpolicy", "-ep", "-workingdirectory", "-wd", "-configurationname", "-inputformat", "-outputformat",
  "-version", "-windowstyle", "-settingsfile", "-custompipename",
];

// Programs that run the rest of their command line, and the flags of their own that take a value.
const WRAPPER_VALUE_FLAGS = {
  env: ["-u", "--unset", "-C", "--chdir"],
  command: [],
  exec: ["-a"],
  sudo: ["-u", "-g", "-C", "-h", "-p", "-r", "-t", "-U", "-D", "-R", "--user", "--group", "--host", "--prompt", "--role", "--type", "--other-user", "--chdir", "--chroot"],
  doas: ["-u", "-C"],
  nohup: [],
  time: ["-f", "-o", "--format", "--output"],
  timeout: ["-s", "-k", "--signal", "--kill-after"],
  nice: ["-n", "--adjustment"],
  xargs: ["-n", "-I", "-L", "-P", "-s", "-d", "-E", "-a", "-J", "--max-args", "--replace", "--max-lines", "--max-procs", "--max-chars", "--delimiter", "--arg-file", "--eof"],
  watch: ["-n", "--interval"],
  stdbuf: [],
  setsid: [],
  busybox: [],
  caffeinate: ["-t", "-w"],
  arch: ["-e", "-d"],
  ionice: ["-c", "-n", "-p", "-P", "-u", "--class", "--classdata", "--pid", "--pgid", "--uid"],
  flock: ["-w", "-E", "--timeout", "--conflict-exit-code"],
  script: ["-t", "-T", "-I", "-O", "-B", "-E", "-o", "-m"],
  chrt: [],
  taskset: ["-c", "--cpu-list"],
  find: [],
  ssh: ["-b", "-c", "-D", "-E", "-e", "-F", "-I", "-i", "-J", "-L", "-l", "-m", "-O", "-o", "-p", "-Q", "-R", "-S", "-W", "-w"],
  su: [],
  runuser: [],
  // Run the words that follow as another user, in another root or on another host. Their own flags are not
  // parsed: a later word that names a gated binary makes the call unclear (see OPAQUE_WRAPPERS).
  pkexec: [],
  run0: [],
  setpriv: [],
  sg: [],
  chroot: [],
  autossh: [],
  mosh: [],
  parallel: ["-j", "-n", "-N", "-a", "-S", "-L", "-I", "-d", "--jobs", "--max-args", "--arg-file", "--sshlogin", "--sshloginfile", "--slf", "--delimiter"],
};

// Programs that add arguments of their own when they run: the gate cannot see the full argument list.
const RUNTIME_WRAPPERS = new Set(["xargs", "parallel"]);

// Programs that run the command somewhere other than where this machine's trust and ownership evidence apply.
const ELSEWHERE_WRAPPERS = {
  ssh: "ssh runs it on another host, where this machine's trust and ownership evidence do not apply",
  sudo: "sudo runs it as another user, with that user's home and kubeconfig, where this machine's trust and ownership evidence do not apply",
  doas: "doas runs it as another user, with that user's home and kubeconfig, where this machine's trust and ownership evidence do not apply",
  su: "su runs it as another user, with that user's home and kubeconfig, where this machine's trust and ownership evidence do not apply",
  runuser: "runuser runs it as another user, with that user's home and kubeconfig, where this machine's trust and ownership evidence do not apply",
  pkexec: "pkexec runs it as another user (root), with that user's home and kubeconfig, where this machine's trust and ownership evidence do not apply",
  run0: "run0 runs it as another user (root), with that user's home and kubeconfig, where this machine's trust and ownership evidence do not apply",
  setpriv: "setpriv runs it as another user, with that user's home and kubeconfig, where this machine's trust and ownership evidence do not apply",
  sg: "sg runs it as another user and group, with that user's home and kubeconfig, where this machine's trust and ownership evidence do not apply",
  chroot: "chroot runs it in another root, with another home and kubeconfig, where this machine's trust and ownership evidence do not apply",
  autossh: "autossh runs it on another host, where this machine's trust and ownership evidence do not apply",
  mosh: "mosh runs it on another host, where this machine's trust and ownership evidence do not apply",
};

// Wrappers whose own flags are not parsed. A call through one that names a gated binary is unclear and carries
// the elsewhere reason; one that names none is not this gate's business.
const OPAQUE_WRAPPERS = new Set(["pkexec", "run0", "setpriv", "sg", "chroot", "autossh", "mosh"]);

// The opaque wrappers whose first word after the flags is the program (pkexec, run0, setpriv).
const SIMPLE_FORM_WRAPPERS = new Set(["pkexec", "run0", "setpriv"]);

// Other names for a wrapper that are read as the same wrapper.
const WRAPPER_ALIASES = { genv: "env", gxargs: "xargs", gfind: "find", sem: "parallel" };

// su and runuser flags that take a value of their own.
const SU_VALUE_FLAGS = ["-s", "--shell", "-g", "--group", "-G", "--supp-group", "-w", "--whitelist-environment", "-T", "--session-command-timeout"];

// Every long option of su and runuser, and of the wrappers whose command is a flag value.
const SU_LONG_OPTIONS = [
  "--command", "--session-command", "--shell", "--group", "--supp-group", "--login", "--fast", "--preserve-environment",
  "--whitelist-environment", "--pty", "--user", "--help", "--version",
];
const FLOCK_LONG_OPTIONS = [
  "--shared", "--exclusive", "--unlock", "--nonblock", "--timeout", "--wait", "--conflict-exit-code", "--close", "--command",
  "--no-fork", "--verbose", "--help", "--version",
];
const SCRIPT_LONG_OPTIONS = [
  "--append", "--command", "--echo", "--return", "--flush", "--force", "--quiet", "--log-in", "--log-out", "--log-io",
  "--logging-format", "--log-timing", "--timing", "--output-limit", "--help", "--version",
];

// A long option written out in full when the token is an unambiguous prefix of one (the =value kept), as getopt_long
// reads it. An exact name wins; an ambiguous or unknown one is returned as written.
function canonicalLong(token, longOptions) {
  const eq = token.indexOf("=");
  const name = eq === -1 ? token : token.slice(0, eq);
  if (name.length < 3) return token;
  const matches = longOptions.includes(name) ? [name] : longOptions.filter((long) => long.startsWith(name));
  if (matches.length !== 1) return token;
  return eq === -1 ? matches[0] : `${matches[0]}${token.slice(eq)}`;
}

// What su and runuser run: { script } for -c / --command (a command line for the user's shell), { argv } for
// `runuser -u USER [--] cmd args`, and otherwise the words after the user name. The first word that is not a flag
// is the user name for su, and for runuser without -u.
function unwrapSwitchUser(wrapper, tokens, elsewhere) {
  let named = false;
  for (let i = 0; i < tokens.length; i += 1) {
    let token = tokens[i];
    if (token === "--") return { argv: tokens.slice(i + 1), assigns: [], elsewhere };
    // A long option may be abbreviated to any unambiguous prefix, and takes its value after = or as the next word.
    if (token.startsWith("--")) token = canonicalLong(token, SU_LONG_OPTIONS);
    if (token === "-c" || token === "--command" || token === "--session-command" || /^-[A-Za-z]*c$/.test(token)) return { script: tokens[i + 1] ?? "", assigns: [], elsewhere };
    if (token.startsWith("--command=")) return { script: token.slice("--command=".length), assigns: [], elsewhere };
    if (token.startsWith("--session-command=")) return { script: token.slice("--session-command=".length), assigns: [], elsewhere };
    if (/^-c./.test(token)) return { script: token.slice(2), assigns: [], elsewhere };
    if (wrapper === "runuser" && (token === "-u" || token === "--user")) {
      return { argv: tokens.slice(tokens[i + 2] === "--" ? i + 3 : i + 2), assigns: [], elsewhere };
    }
    if (wrapper === "runuser" && token.startsWith("--user=")) return { argv: tokens.slice(i + 1), assigns: [], elsewhere };
    if (token.startsWith("-") && token !== "-") {
      if (!token.includes("=") && SU_VALUE_FLAGS.includes(token)) i += 1;
    } else if (token !== "-" && !named) {
      named = true; // the user name
    } else if (token !== "-") {
      return { argv: tokens.slice(i), assigns: [], elsewhere };
    }
  }
  return { argv: [], assigns: [], elsewhere };
}

const FIND_EXEC_FLAGS = ["-exec", "-execdir", "-ok", "-okdir"];

// The long options of env that matter here. GNU env takes any unambiguous prefix of a long option.
const ENV_LONG_OPTIONS = ["--ignore-environment", "--unset", "--chdir", "--split-string"];

// An abbreviated long option of env, as the full option (with its =value kept).
function canonicalEnvOption(token) {
  if (!token.startsWith("--") || token.length < 3) return token;
  const [name, ...value] = token.split("=");
  const full = ENV_LONG_OPTIONS.find((long) => long.startsWith(name));
  if (!full) return token;
  return value.length ? `${full}=${value.join("=")}` : full;
}

// env -S 'line' is env's own argument line: its words are read like the words that follow env, so a leading
// -i, -u NAME or NAME=value in it counts. Returns the words with each -S replaced by its line (and each
// abbreviated long option written out), and the lines, which still get the fragment and glob checks.
// -S may sit anywhere in a cluster of short flags (-vS, -iS): the rest of the cluster after it, if any, else the
// next word, is the line. A line may hold -S again; that is expanded the same way, to a bounded depth, and past
// it `overflow` is set.
const MAX_ENV_SPLITS = 4;

function expandEnvSplit(tokens) {
  const out = [];
  const scripts = [];
  let queue = tokens;
  let i = 0;
  let splits = 0;
  while (i < queue.length) {
    const token = canonicalEnvOption(queue[i]);
    if (token === "--" || (!token.startsWith("-") && !isAssignment(token))) break;
    let line;
    let kept = "";
    if (token === "--split-string") {
      line = queue[i + 1] ?? "";
      i += 2;
    } else if (token.startsWith("--split-string=")) {
      line = token.slice("--split-string=".length);
      i += 1;
    } else if (!token.startsWith("--") && token.length > 1) {
      for (let j = 1; j < token.length; j += 1) {
        if (token[j] === "S") {
          const attached = token.slice(j + 1);
          line = attached || (queue[i + 1] ?? "");
          i += attached ? 1 : 2;
          kept = j > 1 ? token.slice(0, j) : "";
          break;
        }
        // These take a value: the rest of the cluster, or the next word.
        if ("uCPa".includes(token[j])) break;
      }
    }
    if (line !== undefined) {
      // env reads \_ (and \t \n \f \r \v) in a -S string as a space.
      line = line.replace(/\\[_tnfrv]/g, " ");
      splits += 1;
      if (splits > MAX_ENV_SPLITS) return { tokens: [], scripts, overflow: true };
      scripts.push(line);
      if (kept) out.push(kept);
      queue = [...tokenize(line), ...queue.slice(i)];
      i = 0;
      continue;
    }
    out.push(token);
    i += 1;
    if (["-u", "--unset", "-C", "--chdir"].includes(token) && i < queue.length) {
      out.push(queue[i]);
      i += 1;
    }
  }
  out.push(...queue.slice(i));
  return { tokens: out, scripts };
}

// How many words a flag takes: 2 when its value is the next word. A short cluster (-tp) takes a value
// when the last letter does; a letter earlier in the cluster has its value attached.
function flagWidth(token, valueFlags) {
  if (token.includes("=")) return 1;
  if (valueFlags.includes(token)) return 2;
  if (token.length > 2 && token[1] !== "-") {
    for (let j = 1; j < token.length; j += 1) {
      if (valueFlags.includes(`-${token[j]}`)) return j === token.length - 1 ? 2 : 1;
    }
  }
  return 1;
}

// The command flag in a cluster of short flags (-qc, -cLINE), or null: c counts only while every letter before it
// takes no value for this program. A letter that takes a value ends the scan (-Tc is -T with the value "c").
function clusterCommand(token, valueFlags) {
  if (!/^-[A-Za-z]{2,}/.test(token)) return null;
  for (let j = 1; j < token.length; j += 1) {
    if (token[j] === "c") return j === token.length - 1 ? { next: true } : { glued: token.slice(j + 1) };
    if (valueFlags.includes(`-${token[j]}`)) return null;
  }
  return null;
}

// A wrapper whose first word after its flags is not the program: flock FILE cmd, script FILE cmd, chrt PRIORITY
// cmd, taskset MASK cmd (not with -c), ssh HOST cmd.
const WRAPPER_SKIPS_WORD = new Set(["flock", "script", "chrt", "taskset", "ssh"]);
// A flag after which the rest is a command line in one string.
const WRAPPER_SCRIPT_FLAGS = { flock: ["-c", "--command"], script: ["-c", "--command"] };

function wrapperName(token) {
  for (const name of binaryNames(token)) {
    if (Object.hasOwn(WRAPPER_ALIASES, name)) return WRAPPER_ALIASES[name];
    if (Object.hasOwn(WRAPPER_VALUE_FLAGS, name) || SHELLS.has(name)) return name;
  }
  return "";
}

// What a wrapper runs: { argv } the words after its own flags, { script } a command line in one string
// (`sh -c`, `env -S`), or { lookup } for `command -v`.
function unwrap(wrapper, tokens) {
  if (SHELLS.has(wrapper)) {
    const powershell = POWERSHELLS.has(wrapper);
    for (let i = 0; i < tokens.length; i += 1) {
      const token = tokens[i];
      if (powershell) {
        if (/^-c(?:o(?:m(?:m(?:a(?:n(?:d)?)?)?)?)?)?$/i.test(token)) return { script: tokens.slice(i + 1).join(" ") };
        if (!token.startsWith("-")) return { argv: tokens.slice(i) };
        if (POWERSHELL_VALUE_FLAGS.includes(token.toLowerCase())) i += 1;
        continue;
      }
      if (SHELL_VALUE_FLAGS.includes(token)) {
        i += 1;
        continue;
      }
      if (token.startsWith("--rcfile=") || token.startsWith("--init-file=")) continue;
      if (!token.startsWith("-") && !token.startsWith("+")) return { argv: tokens.slice(i) };
      if (/^-[A-Za-z]*c[A-Za-z]*$/.test(token) || token === "--command") return { script: tokens[i + 1] ?? "" };
    }
    return { argv: [] };
  }
  if (wrapper === "find") {
    // Every execution action, each from the word after the flag to a word that is exactly ";", or a "+"
    // right after "{}", or the end. Any other word, a "+" or "\;" included, is an argument of the action.
    // A shell removes the backslashes of \{\} before find sees it, so {} is compared with them removed.
    const actions = [];
    let closed = 0;
    for (let i = 0; i < tokens.length; i += 1) {
      if (!FIND_EXEC_FLAGS.includes(tokens[i])) continue;
      let end = i + 1;
      while (end < tokens.length && tokens[end] !== ";" && !(tokens[end] === "+" && end - 1 > i && unescaped(tokens[end - 1]) === "{}")) end += 1;
      if (tokens[end] === ";") closed += 1;
      actions.push(tokens.slice(i + 1, end));
      i = end;
    }
    return { actions, closed, assigns: [] };
  }
  let scripts = [];
  if (wrapper === "env") {
    let overflow;
    ({ tokens, scripts, overflow } = expandEnvSplit(tokens));
    if (overflow) return { overflow: true, assigns: [], elsewhere: "env -S is nested too deeply to read, so the command may run with another home or kubeconfig than the one the gate matched" };
  }
  const elsewhere = wrapperElsewhere(wrapper, tokens);
  if (wrapper === "su" || wrapper === "runuser") return unwrapSwitchUser(wrapper, tokens, elsewhere);
  const valueFlags = WRAPPER_VALUE_FLAGS[wrapper];
  const scriptFlags = WRAPPER_SCRIPT_FLAGS[wrapper] ?? [];
  const assigns = [];
  const longOptions = wrapper === "flock" ? FLOCK_LONG_OPTIONS : wrapper === "script" ? SCRIPT_LONG_OPTIONS : null;
  // flock and script take their options in any order: after FILE there may be more (flock FILE --command=...).
  const optionsAfterFile = wrapper === "flock" || wrapper === "script";
  const remoteCommands = [];
  const commandLines = [];
  let usedCpuList = false;
  let skippedWord = false;
  let i = 0;
  while (i < tokens.length) {
    let token = tokens[i];
    if (token === "--") {
      i += 1;
      break;
    }
    if (wrapper === "env" && isAssignment(token)) {
      assigns.push(token);
      i += 1;
      continue;
    }
    if (!token.startsWith("-")) {
      if (optionsAfterFile && !skippedWord) {
        skippedWord = true;
        i += 1;
        continue;
      }
      break;
    }
    if (longOptions && token.startsWith("--")) token = canonicalLong(token, longOptions);
    if (wrapper === "env") {
      // env -S 'command line': the value is the command to run.
      if (token === "-S" || token === "--split-string") return { script: tokens[i + 1] ?? "", assigns, elsewhere };
      if (token.startsWith("--split-string=")) return { script: token.slice("--split-string=".length), assigns, elsewhere };
      if (/^-S./.test(token)) return { script: token.slice(2), assigns, elsewhere };
    }
    if (optionsAfterFile) {
      // The command flag: -c, --command, or -c at the start of a cluster whose earlier letters take no value (-qc).
      // A cluster whose earlier letter takes a value (-Tc: the timing file "c") is that flag with its glued value.
      // Every command flag is collected; the loop goes on, since a later one may run something else.
      let value;
      let width = 1;
      if (scriptFlags.includes(token)) {
        value = tokens[i + 1] ?? "";
        width = 2;
      } else if (token.startsWith("--command=")) {
        value = token.slice("--command=".length);
      } else {
        const cluster = clusterCommand(token, valueFlags);
        if (cluster) {
          value = cluster.next ? (tokens[i + 1] ?? "") : cluster.glued;
          width = cluster.next ? 2 : 1;
        }
      }
      if (value !== undefined) {
        commandLines.push(value);
        i += width;
        continue;
      }
    }
    if (wrapper === "ssh") {
      // -o RemoteCommand=LINE (or -oRemoteCommand=LINE, or "RemoteCommand LINE"; the option name is not case-sensitive).
      const option = token === "-o" ? (tokens[i + 1] ?? "") : token.startsWith("-o") ? token.slice(2) : "";
      const remote = /^remotecommand(?:\s*=\s*|\s+)(.*)$/is.exec(option);
      if (remote) remoteCommands.push(remote[1]);
    }
    if (wrapper === "command" && (token === "-v" || token === "-V")) return { lookup: true };
    if (wrapper === "taskset" && (token === "-c" || token === "--cpu-list")) usedCpuList = true;
    i += flagWidth(token, valueFlags);
  }
  if (commandLines.length === 1) return { script: commandLines[0], assigns, elsewhere };
  // More than one command flag: every line is resolved and the strictest wins.
  if (commandLines.length > 1) return { lines: commandLines, assigns, elsewhere };
  if (WRAPPER_SKIPS_WORD.has(wrapper) && !usedCpuList && !skippedWord) i += 1;
  // ssh joins every word after the destination with spaces and hands the line to a remote shell.
  if (wrapper === "ssh") {
    if (tokens[i] === "--") i += 1;
    return { script: [...remoteCommands, ...tokens.slice(i)].join(" "), assigns, elsewhere };
  }
  let argv = tokens.slice(i);
  if (wrapper === "timeout" && /^\d+(?:\.\d+)?[smhd]?$/.test(argv[0] ?? "")) argv = argv.slice(1);
  return { argv, assigns, elsewhere, scripts };
}

// Why a wrapper moves the command away from this machine's trust and ownership evidence, or "": ssh runs it
// on another host; sudo and doas run it as another user with another home; parallel -S runs it on another
// host; env -i, --ignore-environment, a bare -, or -u/--unset of a variable that locates the kubeconfig runs it
// with another home or kubeconfig.
function wrapperElsewhere(wrapper, tokens) {
  if (Object.hasOwn(ELSEWHERE_WRAPPERS, wrapper)) return ELSEWHERE_WRAPPERS[wrapper];
  if (wrapper === "parallel") {
    const valueFlags = WRAPPER_VALUE_FLAGS.parallel;
    for (let i = 0; i < tokens.length; i += 1) {
      const token = tokens[i];
      if (token === "--") break;
      if (!token.startsWith("-")) break;
      if (token === "-S" || token === "--slf" || token.startsWith("--sshlogin") || (token.startsWith("-S") && !token.startsWith("--"))) {
        return "parallel -S runs it on another host, where this machine's trust and ownership evidence do not apply";
      }
      if (!token.includes("=") && valueFlags.includes(token)) i += 1;
    }
    return "";
  }
  if (wrapper === "exec") {
    // bash's exec -c clears the environment, alone or in a cluster of flags (-cl); -a takes a value.
    for (let i = 0; i < tokens.length; i += 1) {
      const token = tokens[i];
      if (token === "--" || !token.startsWith("-") || token === "-") break;
      if (token.startsWith("--")) continue;
      for (let j = 1; j < token.length; j += 1) {
        if (token[j] === "c") return "exec -c clears the environment, so the command runs with another home or kubeconfig than the one the gate matched";
        if (token[j] === "a") {
          if (j === token.length - 1) i += 1;
          break;
        }
      }
    }
    return "";
  }
  if (wrapper !== "env") return "";
  const clears = "env clears the environment, so the command runs with another home or kubeconfig than the one the gate matched";
  const unsets = (name) => `env removes ${name} from the environment, so the command runs with another home or kubeconfig than the one the gate matched`;
  for (let i = 0; i < tokens.length; i += 1) {
    const token = tokens[i];
    if (token === "--") break;
    if (isAssignment(token)) continue;
    if (!token.startsWith("-")) break;
    if (token === "-" || token === "--ignore-environment") return clears;
    let name = "";
    if (token === "--unset" || token === "-u") {
      name = tokens[i + 1] ?? "";
      i += 1;
    } else if (token.startsWith("--unset=")) {
      name = token.slice("--unset=".length);
    } else if (token === "--chdir") {
      i += 1;
    } else if (!token.startsWith("--")) {
      // A short cluster such as -i, -0i or -uNAME: letters up to the first one that takes a value.
      for (let j = 1; j < token.length; j += 1) {
        const letter = token[j];
        if (letter === "i") return clears;
        if (letter === "u") {
          name = token.slice(j + 1);
          if (!name) {
            name = tokens[i + 1] ?? "";
            i += 1;
          }
          break;
        }
        if ("CSP".includes(letter)) {
          if (j === token.length - 1) i += 1;
          break;
        }
      }
    }
    if (name && TARGET_VARIABLES.includes(name.toUpperCase())) return unsets(name);
  }
  return "";
}

// The program word cannot be read: a variable, or a glob that a shell expands.
function dynamicWord(word) {
  return /[$?*[]/.test(word);
}

// Does any word, or any word inside a token (a quoted string, or a flag glued to its value with =: only a word
// that starts with - is split there, a NAME=value word is not), name a gated binary?
function namesGated(tokens) {
  return tokens.some((token) => token.split(/\s+/).some((word) => (word.startsWith("-") ? word.split("=") : [word]).some((part) => part && gatedKind(part))));
}

// The words of the tokens, a quoted string split into its own words, from each word that names a gated binary
// (also after an =) to the end: the command line that word would start.
function gatedTails(tokens) {
  const words = tokens.flatMap((token) => token.split(/\s+/).filter(Boolean));
  const tails = [];
  words.forEach((word, index) => {
    const starts = [word, ...(word.startsWith("-") ? [...word.matchAll(/=/g)].map((match) => word.slice(match.index + 1)) : [])];
    const start = starts.find((candidate) => candidate && gatedKind(candidate));
    if (start) tails.push([start, ...words.slice(index + 1)]);
  });
  return tails;
}

// An unclear item: a shell or wrapper runs words that cannot be lined up and one of them names a gated binary.
// A Secret or a credential is a block however it is wrapped: when the words from any gated binary to the end
// classify as a block (of more than the bare program name), the item says so.
function unclearItem(tokens, elsewhere) {
  const item = { kind: "unclear", elsewhere: elsewhere ?? "" };
  for (const tail of gatedTails(tokens)) {
    if (tail.length < 2) continue;
    const result = classifyArgv(tail);
    if (result.kind === "block") {
      item.blocked = result.reason;
      break;
    }
  }
  return item;
}

// Which commands the words run, looking through env, sudo, timeout, `sh -c "..."`, find actions and the like.
// ONE resolution feeds the classifier, the target match and the ownership redirect. It is a list of items
// (find can run several commands), each one of:
//   { kind: "kube" | "helm" | "kafka", cmd, assigns, glob, runtime, elsewhere }
//       cmd         the gated command, with the arguments' backslashes removed
//       assigns     the NAME=value words set in front of it, on its own line or through `env`
//       glob        the command line has an unquoted ?, * or [
//       runtime     its arguments arrive only when it runs (xargs, parallel, or a find {} substitution)
//       elsewhere   a reason, when it runs on another host, as another user, or with another home or kubeconfig
//   { kind: "fragment" }  a shell fragment inside a `-c` string
//   { kind: "dynamic" }   the program word holds a variable or a glob
//   { kind: "unclear" }   a shell or wrapper that runs words which cannot be lined up, one of which names a gated binary
//   { kind: "" }          nothing the gate covers
function resolveItems(argv, depth = 0, glob = false, context = {}) {
  const cmd = stripAssignments(argv);
  if (!cmd.length) return [{ kind: "" }];
  const lead = argv.slice(0, argv.length - cmd.length);
  if (dynamicWord(cmd[0])) return [{ kind: "dynamic", elsewhere: context.elsewhere ?? "" }];
  const kind = gatedKind(cmd[0]);
  if (kind) {
    return [{
      kind,
      cmd: [cmd[0], ...cmd.slice(1).map((token) => token.replace(/\\/g, ""))],
      assigns: lead,
      glob,
      runtime: Boolean(context.runtime),
      elsewhere: context.elsewhere ?? "",
    }];
  }
  const wrapper = wrapperName(cmd[0]);
  if (!wrapper) return [{ kind: "" }];
  if (depth > 5) return [unclearItem(cmd.slice(1), context.elsewhere)];
  if (OPAQUE_WRAPPERS.has(wrapper)) {
    // The flags of these are not parsed. Leading words that start with - are skipped; when the next word is a
    // gated binary the rest is resolved normally, with the elsewhere fact. Any other form that names a gated
    // binary is unclear.
    const elsewhere = context.elsewhere || ELSEWHERE_WRAPPERS[wrapper];
    let first = 1;
    while (first < cmd.length && cmd[first].startsWith("-")) first += 1;
    // Only for these three: for sg the first word is a group, for chroot the new root, for autossh and mosh a host.
    if (SIMPLE_FORM_WRAPPERS.has(wrapper) && first < cmd.length && gatedKind(cmd[first])) {
      return resolveItems(cmd.slice(first), depth + 1, glob, { ...context, elsewhere })
        .map((item) => (item.assigns ? { ...item, assigns: [...lead, ...item.assigns] } : item));
    }
    return namesGated(cmd.slice(1)) ? [unclearItem(cmd.slice(1), elsewhere)] : [{ kind: "" }];
  }
  const inner = unwrap(wrapper, cmd.slice(1));
  if (inner.lookup) return [{ kind: "" }];
  const prefix = [...lead, ...(inner.assigns ?? [])];
  const next = {
    runtime: Boolean(context.runtime) || RUNTIME_WRAPPERS.has(wrapper),
    elsewhere: context.elsewhere || inner.elsewhere || "",
    tally: context.tally,
  };
  if (inner.overflow) return namesGated(cmd.slice(1)) ? [unclearItem(cmd.slice(1), next.elsewhere)] : [{ kind: "" }];
  // The lines of env -S are shell text: the same fragment and glob checks as sh -c.
  const lines = inner.scripts ?? [];
  if (lines.some((line) => shellFragment(line))) return [{ kind: "fragment" }];
  const lineGlob = glob || lines.some((line) => hasUnquotedGlob(line));
  let found;
  if (inner.script !== undefined) {
    if (shellFragment(inner.script)) return [{ kind: "fragment" }];
    // The words of a string are not words of the argv: a ; that ends a find action in them is not counted.
    found = resolveItems(tokenize(inner.script), depth + 1, glob || hasUnquotedGlob(inner.script), { ...next, tally: null });
  } else if (inner.lines) {
    if (inner.lines.some((line) => shellFragment(line))) return [{ kind: "fragment" }];
    found = inner.lines.flatMap((line) => resolveItems(tokenize(line), depth + 1, glob || hasUnquotedGlob(line), { ...next, tally: null }));
  } else if (inner.actions) {
    // A find action with {} (also written \{\}) gets a word at run time. An action that names a gated binary it
    // cannot line up is unclear, whatever the other actions resolve to.
    if (next.tally) next.tally.closed += inner.closed ?? 0;
    found = inner.actions.flatMap((action) => {
      const items = resolveItems(action, depth + 1, glob, { ...next, runtime: next.runtime || action.some((token) => unescaped(token).includes("{}")) })
        .filter((item) => item.kind);
      return !items.length && namesGated(action) ? [unclearItem(action, next.elsewhere)] : items;
    });
  } else {
    found = resolveItems(inner.argv, depth + 1, lineGlob, next);
  }
  found = found.filter((item) => item.kind);
  // A list always has gaps: a shell or wrapper that names a gated binary anywhere is not run unseen.
  if (!found.length) return namesGated(cmd.slice(1)) ? [unclearItem(cmd.slice(1), next.elsewhere)] : [{ kind: "" }];
  return found.map((item) => (item.assigns ? { ...item, assigns: [...prefix, ...item.assigns] } : item));
}

function isGated(item) {
  return item.kind === "kube" || item.kind === "helm" || item.kind === "kafka";
}

// The words of a command given as a string or as an argv array, or null for anything else.
function wordsOf(command) {
  if (typeof command === "string") return tokenize(command);
  if (Array.isArray(command) && command.every((word) => typeof word === "string")) return command;
  return null;
}

function stripAssignments(argv) {
  let i = 0;
  while (i < argv.length && isAssignment(argv[i])) i += 1;
  return argv.slice(i);
}

// ---- classifying ------------------------------------------------------------------------------------

// A credential in the command line of a gated binary: a flag whose name says so
// (bare, --flag=value, or --flag value), or any argument that assigns one.
function credentialInTokens(tokens) {
  for (const token of tokens.slice(1)) {
    if (token.startsWith("-") && CREDENTIAL_NAME.test(token.split("=")[0])) {
      return "The command carries a token, password, secret or credential flag.";
    }
    if (CREDENTIAL_ASSIGN.test(token)) {
      return "The command carries a password, token, secret or credential value on the command line.";
    }
    if (hasUserInfo(token)) {
      return "The command carries a URL with user information (a user name or password before the @) on the command line.";
    }
  }
  return "";
}

// The verb of a kubectl or oc command, and the tokens after it. A flag in front of the verb that is
// not --flag=value, not a known value flag and not a known boolean flag hides where the verb is: then
// verb is undefined and `unlocated` names the flag.
function kubeParts(tokens) {
  let i = 1;
  while (i < tokens.length) {
    const token = tokens[i];
    if (!token.startsWith("-")) break;
    if (token.includes("=")) i += 1;
    else if (flagTakesValue(token)) i += 2;
    else if (KUBE_BOOLEAN_FLAGS.has(token)) i += 1;
    else return { verb: undefined, unlocated: token, rest: tokens.slice(i + 1) };
  }
  return { verb: tokens[i], rest: tokens.slice(i + 1) };
}

// A flag that names a file: -f, -k, their long forms, or a single-dash cluster of letters that holds f or k
// (-Rf, -fmanifest.yaml). A cluster that starts with a short flag that takes a value (-lapp=kafka, -nkafka,
// -ofile) is that flag with its value, not a file flag. Words after `--` belong to the command that kubectl
// runs, not to kubectl.
function hasFileFlag(tokens) {
  for (const token of tokens) {
    if (token === "--") return false;
    if (token.startsWith("--")) {
      if (/^--(?:filename|kustomize)(?:=|$)/.test(token)) return true;
      continue;
    }
    const letters = /^-([A-Za-z]+)/.exec(token)?.[1];
    if (!letters || "lnocpsv".includes(letters[0])) continue;
    if (/[fk]/.test(letters)) return true;
  }
  return false;
}

// --force, --prune and --grace-period=0 make a call destructive whatever its verb.
function kubeForced(tokens) {
  for (let i = 1; i < tokens.length; i += 1) {
    const token = tokens[i];
    const name = token.split("=")[0];
    if (name === "--force" || name === "--prune") return true;
    if (name === "--grace-period") {
      const value = token.includes("=") ? token.slice(token.indexOf("=") + 1) : tokens[i + 1];
      if (value !== undefined && /^0+s?$/.test(value)) return true;
    }
  }
  return false;
}

// Reads: the read verbs, rollout status and history, auth can-i and auth whoami. The second word of the
// last three must directly follow the first: a flag between them hides what it is.
function kubeIsRead(verb, rest) {
  if (READ_VERBS.has(verb)) return true;
  if (verb === "rollout") return KUBE_ROLLOUT_READS.has(rest[0]);
  if (verb === "auth") return rest[0] === "can-i" || rest[0] === "whoami";
  return false;
}

function classifyKube(tokens) {
  const credential = credentialInTokens(tokens);
  if (credential) return block(credential);
  if (tokens.some(tokenIsSecretPath)) return block("Refusing to read or write Secrets.");
  // A percent-encoded word can hide a path (/api/v1/namespaces/kafka/%73ecrets).
  if (tokens.some((token) => /%[0-9a-f]{2}/i.test(token))) {
    return block("Refusing a percent-encoded word in a kubectl or oc command: it can hide a Secret path.");
  }

  const parsed = kubeParts(tokens);
  if (parsed.unlocated) {
    // The verb cannot be located, so look at every word: a verb that runs code, kubectl config, or a Secret.
    const words = positionalTokens(tokens.slice(1));
    if (words.some((word) => HARD_BLOCK_VERBS.has(word) || word === "config")) {
      return block("The command names exec, cp, config or a similar verb after a flag the gate does not know.");
    }
    const hidden = words.find(resourceIsSecret);
    if (hidden) return block(`Refusing to read or write ${hidden}.`);
    return confirm(`The flag ${parsed.unlocated} is not known, so the verb cannot be located. Put the verb first.`, "destructive");
  }
  const { verb, rest } = parsed;
  if (!verb) return block("kubectl needs a verb.");
  const words = positionalTokens(rest);

  if (verb === "config") return block("kubectl config can reveal or change credentials.");
  if (HARD_BLOCK_VERBS.has(verb)) return block(`${verb} can run code or copy data on a node.`);
  // Every positional word is checked, also after `--` and also with a flag and a separate value in front,
  // so nothing hides a Secret. `auth can-i get secrets` only asks a question, so only its first word counts.
  const secret = verb === "auth" ? [words[0]].find(resourceIsSecret) : words.find(resourceIsSecret);
  if (secret) return block(`Refusing to read or write ${secret}.`);
  if (verb === "create" && words.some((word) => /^tokens?$/i.test(word))) {
    return block("kubectl create token prints a credential.");
  }
  if ((verb === "rollout" || verb === "auth") && (rest[0] === undefined || rest[0].startsWith("-"))) {
    return confirm(`kubectl ${verb} has a flag or nothing where its subcommand should be, so it cannot be told from a change.`, "destructive");
  }
  // A file can name a Secret the gate cannot see. (`logs -f` follows and `diff -f` compares; they are not reads of a named object.)
  if ((verb === "get" || verb === "describe") && hasFileFlag(rest)) {
    return block(`kubectl ${verb} from a file: the gate cannot see which resource the file names, so name the resource instead.`);
  }
  if (kubeIsRead(verb, rest)) return allow(`${verb} is read-only.`);
  if (verb === "auth") return confirm(`kubectl auth ${rest[0] ?? "(no subcommand)"} can change access.`, "destructive");
  // `create` is a write only from a file; `create job x -- sh -c id` runs what it is given.
  const writes = KUBE_WRITE_VERBS.has(verb) && (verb !== "create" || hasFileFlag(rest));
  if (writes && !kubeForced(tokens)) return confirm(`${verb} can change the cluster.`, "write");
  return confirm(`${verb} can change or remove cluster resources.`, "destructive");
}

// The subcommand of a helm command. Same rule as for kubectl: a flag in front of it that is not
// --flag=value, a known value flag or a known boolean flag hides where it is.
function helmParts(tokens) {
  let i = 1;
  while (i < tokens.length) {
    const token = tokens[i];
    if (!token.startsWith("-")) break;
    if (token.includes("=")) i += 1;
    else if (HELM_VALUE_FLAGS.has(token)) i += 2;
    else if (HELM_BOOLEAN_FLAGS.has(token)) i += 1;
    else return { sub: undefined, unlocated: token, rest: tokens.slice(i + 1) };
  }
  return { sub: tokens[i], rest: tokens.slice(i + 1) };
}

// The verb or helm subcommand, after global flags. A value such as the context
// name is not the verb. Undefined when a flag hides it.
export function locatedVerb(tokens) {
  if (!Array.isArray(tokens) || tokens.length === 0) return "";
  const name = baseName(String(tokens[0])).toLowerCase().replace(/\.exe$/, "");
  if (name === "kubectl" || name === "oc") return kubeParts(tokens).verb ?? "";
  if (name === "helm") return helmParts(tokens).sub ?? "";
  return "";
}

function classifyHelm(tokens) {
  const credential = credentialInTokens(tokens);
  if (credential) return block(credential);
  const parsed = helmParts(tokens);
  const words = tokens.slice(1).filter((token) => !token.startsWith("-"));
  // `helm get values|all|manifest|hooks` prints credential values or Secret manifests.
  if ((parsed.sub === "get" || (parsed.unlocated && words.includes("get"))) && words.some((word) => HELM_GET_SECRET_SUBS.has(word))) {
    return block("helm get values, all, manifest and hooks print credential values or Secret manifests.");
  }
  // `helm env` prints HELM_KUBETOKEN when it is set.
  if (parsed.sub === "env" || (parsed.unlocated && words.includes("env"))) {
    return block("helm env prints HELM_KUBETOKEN when it is set, which is a credential.");
  }
  if (parsed.unlocated) {
    return confirm(`The flag ${parsed.unlocated} is not known, so the helm subcommand cannot be located. Put the subcommand first.`, "destructive");
  }
  const { sub, rest } = parsed;
  const read = new Set(["list", "ls", "status", "get", "history", "show", "search", "version", "env"]);
  // `repo list` is a read only when `list` is the word right after `repo`.
  if (sub === "repo" && rest[0] === "list") return allow("helm repo list is read-only.");
  if (read.has(sub)) return allow(`helm ${sub} is read-only.`);
  const forced = tokens.some((token) => token === "--force" || token.startsWith("--force="));
  if (HELM_WRITE_VERBS.has(sub) && !forced) return confirm(`helm ${sub} can change the cluster.`, "write");
  return confirm(`helm ${sub ?? "(no subcommand)"} can change or remove cluster resources.`, "destructive");
}

function kafkaFlagIn(flags, names) {
  return flags.filter((flag) => names.some((name) => flag === name || flag.startsWith(`${name}=`)));
}

function classifyKafka(tokens) {
  const credential = credentialInTokens(tokens);
  if (credential) return block(credential);
  const bin = baseName(tokens[0]);
  const flags = tokens.slice(1);
  const destructive = kafkaFlagIn(flags, KAFKA_DESTRUCTIVE_FLAGS);
  if (destructive.length > 0) return confirm(`${bin} ${destructive[0]} changes or removes Kafka data.`, "destructive");
  const write = kafkaFlagIn(flags, KAFKA_WRITE_FLAGS);
  if (write.length > 0) return confirm(`${bin} ${write[0]} changes Kafka.`, "write");
  if (kafkaFlagIn(flags, KAFKA_READ_FLAGS).length === 0) {
    return confirm(`${bin} has no read-only flag (--list, --describe, or --verify).`, "destructive");
  }
  return allow(`${bin} is a read-only invocation.`);
}

function allow(reason) {
  return { allow: true, kind: "read", reason, actionClass: "read" };
}

function confirm(reason, actionClass) {
  return { allow: false, kind: "confirm", reason, actionClass };
}

function block(reason) {
  return { allow: false, kind: "block", reason, actionClass: null };
}

// Outright refusal. decide() keeps this even when trust is allow-all, so it
// never becomes an ask.
function deny(reason, actionClass) {
  return { allow: false, kind: "deny", reason, actionClass };
}

// How strict a result is: block, then destructive, then write, then read.
function severity(result) {
  if (result.kind === "block") return 3;
  return { read: 0, write: 1, destructive: 2 }[result.actionClass] ?? 2;
}

// The result for one resolved item. `argv` is the whole command, for the `$` check.
function classifyItem(item, argv) {
  if (item.kind === "fragment") {
    return block("Refusing shell chaining, substitution, or redirection. Run one command.");
  }
  if (item.kind === "dynamic") {
    return confirm("The program word holds a variable or a glob, so the gate cannot tell which program runs. Write the program name out.", "destructive");
  }
  if (item.kind === "unclear") {
    // A Secret, a credential or a chaining character in the words that follow a gated binary is a block, however wrapped.
    if (item.blocked) return block(item.blocked);
    return confirm("A shell or wrapper runs a cluster or Kafka command that the gate cannot line up. Run the command on its own.", "destructive");
  }
  if (!isGated(item)) {
    // Any other binary is not this gate's business, so the credential checks below do not apply.
    return allow("Not a cluster or Kafka admin command.");
  }
  // A glob is expanded against the files of the working directory: secre? may become secrets.
  if (item.glob) {
    return block("Refusing an unquoted ?, * or [ in a cluster or Kafka command: a shell may expand it to another word. Quote it.");
  }
  // A variable can hold anything (a Secret kind, a flag), so no gated command may use one.
  if (argv.some((token) => token.includes("$"))) {
    return block("Refusing a shell variable or substitution ($) in a cluster or Kafka command: the gate cannot see what it holds.");
  }
  // A chaining, substitution or redirection character in a word of the command itself. In a command string
  // this is caught for the whole line; a list of words has no line, so each word is looked at.
  if (item.cmd.some((token) => META.test(token))) {
    return block("Refusing shell chaining, substitution, or redirection in a cluster or Kafka command. Run one command.");
  }
  // A credential set in front of the command, on its own line or through env.
  if (item.assigns.some((token) => CREDENTIAL_ASSIGN.test(token))) {
    return block("The command sets a token, password, secret or credential in its environment.");
  }
  if (item.assigns.some((token) => hasUserInfo(token))) {
    return block("The command sets a URL with user information (a user name or password before the @) in its environment.");
  }
  if (item.runtime) {
    return block(
      "The command's arguments arrive only when it runs (xargs, parallel, or a find {} substitution), so the gate cannot see the full argument list. Run the command on its own with its arguments written out.",
    );
  }
  if (item.kind === "kube") return classifyKube(item.cmd);
  if (item.kind === "helm") return classifyHelm(item.cmd);
  return classifyKafka(item.cmd);
}

// `glob` says the command line the words came from has an unquoted ?, * or [ (classifyShell finds out;
// a fixed argv has no shell and no glob). A find with several actions is as strict as its strictest one.
export function classifyArgv(argv, glob = false) {
  if (!argv.length) return block("Empty command.");
  if (!stripAssignments(argv).length) return block("Empty command.");
  const tally = { closed: 0 };
  const items = resolveItems(argv, 0, glob, { tally });
  // A list of words has no command line to scan, so when it runs a gated command, a chaining character in any
  // word of it is refused, not only in the gated command's own words. The one exception is a word that is
  // exactly ";" and that a real find consumed as the end of one of its actions (counted while resolving).
  if (items.some(isGated)) {
    let exempt = tally.closed;
    for (const token of argv) {
      if (token === ";" && exempt > 0) exempt -= 1;
      else if (META.test(token)) {
        return block("Refusing shell chaining, substitution, or redirection in a word of a command that runs kubectl, oc, helm or a Kafka tool. Run one command.");
      }
    }
  }
  let worst = null;
  for (const item of items) {
    const result = classifyItem(item, argv);
    if (!worst || severity(result) > severity(worst)) worst = result;
  }
  return worst;
}

export function classifyShell(command) {
  if (typeof command !== "string" || command.trim() === "") return block("Empty command.");
  if (shellFragment(command)) {
    return block("Refusing shell chaining, substitution, brace expansion, or redirection. Run one command.");
  }
  return classifyArgv(tokenize(command), hasUnquotedGlob(command));
}

// The kubectl, oc, helm, or Kafka argv a command actually runs, after wrappers
// the write gate already understands (sudo, ssh, env). Empty when this gate
// does not cover the command. The verifier uses the same split, so a read it
// allows is the same argv the verifier sees.
export function gatedCommands(command) {
  const argv = wordsOf(command);
  if (!argv || argv.length === 0) return [];
  const glob = typeof command === "string" ? hasUnquotedGlob(command) : false;
  const items = resolveItems(stripAssignments(argv), 0, glob, { tally: { closed: 0 } });
  const commands = [];
  for (const item of items) {
    if (item.kind === "kube" || item.kind === "helm" || item.kind === "kafka") commands.push(item.cmd);
  }
  return commands;
}

// ---- which environment does a command reach? --------------------------------------------------------

// The tokens a gated program reads as its own flags: those before `--`.
function ownFlags(tokens) {
  const end = tokens.indexOf("--");
  return end === -1 ? tokens.slice(1) : tokens.slice(1, end);
}

// Every value given to a flag, in either --flag value or --flag=value form (and -nvalue for a short flag).
function flagValues(tokens, longNames, shortName) {
  const values = [];
  for (let i = 0; i < tokens.length; i += 1) {
    const token = tokens[i];
    const eq = token.indexOf("=");
    const name = eq === -1 ? token : token.slice(0, eq);
    if (longNames.includes(name) || name === shortName) {
      values.push(eq !== -1 ? token.slice(eq + 1) : (tokens[i + 1] ?? ""));
    } else if (shortName && token.length > 2 && token.startsWith(shortName) && !token.startsWith("--")) {
      values.push(token.slice(2));
    }
  }
  return values;
}

/**
 * Hints used to pick an environment. Empty when the command names no target. `ambiguous` is set, to a
 * reason, when the command names its target twice or overrides it (--cluster, --server, --kubeconfig,
 * --kube-apiserver, a second --bootstrap-server): the cluster it reaches may not be the one the gate
 * would pick, so the caller refuses a mutation.
 */
export function commandTarget(command) {
  const words = wordsOf(command);
  if (!words) return {};
  const items = resolveItems(words);
  const gated = items.filter(isGated);
  // A command the gate cannot line up (unclear, or a variable program word) behind ssh, sudo, su and the like
  // still runs somewhere else: the target is not this machine's.
  const lost = items.filter((item) => !isGated(item) && item.elsewhere).map((item) => item.elsewhere);
  // The gate takes the class from the whole command and the trust from one environment: with several commands
  // of interest (gated, unclear or a variable program word) of which any is not a read, they may reach different
  // environments, so the target is not one.
  const ofInterest = items.filter((item) => isGated(item) || item.kind === "unclear" || item.kind === "dynamic");
  const several = ofInterest.length > 1 && ofInterest.some((item) => !classifyItem(item, words).allow);
  const severalReason = `it runs ${ofInterest.length} cluster or Kafka commands (find actions), and the class and the trust cannot be taken from different ones`;
  if (!gated.length) {
    const reasons = [...lost, ...(several ? [severalReason] : [])];
    return reasons.length ? { ambiguous: [...new Set(reasons)].join("; ") } : {};
  }
  const parts = gated.map(targetOf);
  const target = parts[0].target;
  const reasons = [...new Set([...parts.flatMap((part) => part.reasons), ...lost])];
  if (several) reasons.push(severalReason);
  if (reasons.length) target.ambiguous = reasons.join("; ");
  return target;
}

// The target hints of one gated command, and the reasons it may reach another one.
function targetOf(resolved) {
  const flags = ownFlags(resolved.cmd);
  const target = {};
  const reasons = [];
  // Run on another host, as another user, or with another home or kubeconfig: this machine's evidence does not apply.
  if (resolved.elsewhere) reasons.push(resolved.elsewhere);
  if (resolved.kind === "kafka") {
    const servers = flagValues(flags, ["--bootstrap-server"]);
    const controllers = flagValues(flags, ["--bootstrap-controller"]);
    if (servers[0]) target.bootstrap = servers[0];
    if (servers.length + controllers.length > 1) reasons.push("it names more than one --bootstrap-server or --bootstrap-controller");
  } else {
    const contextFlag = resolved.kind === "helm" ? "--kube-context" : "--context";
    const contexts = flagValues(flags, [contextFlag]);
    const namespaces = flagValues(flags, ["--namespace"], "-n");
    if (contexts[0]) target.kubeContext = contexts[0];
    if (namespaces[0]) target.namespace = namespaces[0];
    if (contexts.length > 1) reasons.push(`${contextFlag} is given ${contexts.length} times`);
    if (namespaces.length > 1) reasons.push(`the namespace is given ${namespaces.length} times`);
    // A raw request goes to the namespace in its path, whatever the namespace flag says.
    const rawNamespaces = [...new Set(flagValues(flags, ["--raw"]).map((value) => parseRawPath(value)?.namespace).filter(Boolean))];
    if (rawNamespaces.length > 1) reasons.push("--raw names more than one namespace");
    else if (rawNamespaces.length === 1) {
      if (namespaces.length === 0) target.namespace = rawNamespaces[0];
      else if (namespaces.some((value) => value !== rawNamespaces[0])) {
        reasons.push(`the namespace flag and the --raw path name different namespaces (${namespaces[0]} and ${rawNamespaces[0]})`);
      }
    }
    const overrides = resolved.kind === "helm" ? ["--kube-apiserver", "--kubeconfig"] : ["--cluster", "--server", "--kubeconfig"];
    for (const token of flags) {
      const name = token.split("=")[0];
      const short = resolved.kind === "kube" && token.length > 2 && token.startsWith("-s") && !token.startsWith("--");
      if (overrides.includes(name) || (resolved.kind === "kube" && name === "-s") || short) {
        reasons.push(`${name} points the command at another cluster`);
        break;
      }
    }
  }
  // A variable set in front of the command can point it at another cluster.
  if (resolved.kind !== "kafka") {
    const set = resolved.assigns.map((token) => token.split("=")[0]).find((name) => TARGET_VARIABLES.includes(name.toUpperCase()));
    if (set) reasons.push(`${set} is set in front of the command and points it at another cluster`);
  }
  return { target, reasons };
}

// ---- who owns the resource? -------------------------------------------------------------------------

// Exported read-only for the proposal mode, which reads the same kinds out of a manifest.
export const PVC_KINDS = new Set(["pvc", "pvcs", "persistentvolumeclaim", "persistentvolumeclaims"]);

// Strimzi custom resources that normally live in Git, with their plurals and short names.
const STRIMZI_CR_KINDS = new Set([
  ...["kafka", "kafkanodepool", "kafkatopic", "kafkauser", "kafkaconnect", "kafkaconnector", "kafkamirrormaker2", "kafkabridge"].flatMap(
    (kind) => [kind, `${kind}s`],
  ),
  "knp",
  "kt",
  "ku",
  "kc",
  "kctr",
  "kmm2",
  "kb",
]);

// The two operator-managed workloads of the pinned ownership model, with the kubectl spellings of each.
const STATEFULSET_KINDS = new Set(["statefulset", "statefulsets", "sts"]);
const STRIMZIPODSET_KINDS = new Set(["strimzipodset", "strimzipodsets", "sps"]);
export const WORKLOAD_KINDS = new Set([...STATEFULSET_KINDS, ...STRIMZIPODSET_KINDS]);

// The redirect of each workload, by ontology invariant (operational/ownership.yaml at the pin). Frozen, and
// shared with the proposal mode in src/gitops.mjs.
export const WORKLOAD_REDIRECTS = Object.freeze({
  statefulset: Object.freeze({
    invariant: "ksre:ownership-invariant/R4",
    target: "the owning Strimzi Kafka custom resource, or its KafkaNodePool (ask for a rolling restart with the strimzi.io/manual-rolling-update annotation)",
    reason: "A StatefulSet that the Strimzi Cluster Operator manages is reconciled from the Kafka custom resource.",
  }),
  strimzipodset: Object.freeze({
    invariant: "ksre:ownership-invariant/R5",
    target: "the owning Strimzi KafkaNodePool custom resource, or its Kafka custom resource (ask for a rolling restart with the strimzi.io/manual-rolling-update annotation)",
    reason: "A StrimziPodSet is created and reconciled by the Strimzi Cluster Operator from its KafkaNodePool and Kafka custom resources.",
  }),
});

// The redirect for the first workload kind among the given kinds, in the order given, or null.
export function workloadRedirect(kinds) {
  for (const kind of kinds) {
    const word = String(kind).toLowerCase();
    if (STATEFULSET_KINDS.has(word)) return WORKLOAD_REDIRECTS.statefulset;
    if (STRIMZIPODSET_KINDS.has(word)) return WORKLOAD_REDIRECTS.strimzipodset;
  }
  return null;
}

const GITOPS_VERBS = new Set(["edit", "patch", "apply", "replace", "delete", "scale", "set"]);
// The prohibited verbs of invariants R4 and R5. kubectl has no update or deletecollection subcommand (a
// collection delete is `delete --all`, which is the verb delete), so those two only ever match when the verb
// cannot be located, where every rule applies anyway. They are listed so the set is the ontology's.
const WORKLOAD_VERBS = new Set(["delete", "deletecollection", "patch", "edit", "scale", "apply", "replace", "set", "rollout", "update"]);

// The words after a verb that name a resource, not a flag or a flag's value. Everything after `--`
// is a word: it is read, so `-- secret x` and `-- sts/x` hide nothing.
function positionalTokens(rest) {
  const out = [];
  let afterDashes = false;
  for (let i = 0; i < rest.length; i += 1) {
    const token = rest[i];
    if (afterDashes) {
      out.push(token);
    } else if (token === "--") {
      afterDashes = true;
    } else if (token.startsWith("-")) {
      if (!token.includes("=") && (flagTakesValue(token) || RESOURCE_VALUE_FLAGS.has(token))) i += 1;
    } else {
      out.push(token);
    }
  }
  return out;
}

// The kinds a command names: every positional word, as a kind, a comma list of
// kinds, or kind/name. "kafkas.kafka.strimzi.io/x" is the kind "kafkas"; the API
// group is not checked. Every word is read, not only the first, so an unknown flag
// with a separate value in front of the resource cannot hide it. The price is an
// over-refusal, accepted: a resource whose name equals a kind word (a pod called
// "kafka") is redirected although it need not be.
function namedKinds(positionals) {
  return positionals.flatMap((word) => word.toLowerCase().split(",").map((part) => part.split("/")[0].split(".")[0]));
}

/**
 * Where a mutation must go instead, because someone else owns the resource.
 * Pure, and called only for a mutation that is not forbidden. Returns null, or
 * { invariant, target, reason }.
 *
 *   ksre:ownership-invariant/R2  delete of a PersistentVolumeClaim (always)
 *   ksre:ownership-invariant/R3  a change to a Strimzi custom resource, or any change from a
 *                                file, when gitopsManaged is true
 *   ksre:ownership-invariant/R4  a change to a StatefulSet (always): to the owning Kafka custom resource
 *   ksre:ownership-invariant/R5  a change to a StrimziPodSet (always): to the owning KafkaNodePool or
 *                                Kafka custom resource
 *
 * R4 here is stricter than the ontology on purpose. The ontology redirects a StatefulSet only when the
 * Cluster Operator was observed as its reconciler; this gate reads no cluster, so every StatefulSet in
 * a Strimzi environment is treated as the operator's.
 * When the verb cannot be located (an unknown flag in front of it) every rule applies to any verb.
 * R1 (the CA Secret) needs nothing here: every Secret operation is already a block.
 * MCP tools get no redirect: the resource a tool acts on cannot be read from its name.
 */
export function ownershipRedirect(command, options = {}) {
  const words = wordsOf(command);
  if (!words) return null;
  // A command may hold several (find actions): a redirect wins over an undetermined owner.
  let undetermined = null;
  for (const item of resolveItems(words)) {
    if (item.kind !== "kube") continue;
    const found = kubeRedirect(item, options);
    if (found?.undetermined) undetermined ??= found;
    else if (found) return found;
  }
  return undetermined;
}

// The API path of a raw request, as { namespace, resource, name }, or null when it does not name a resource:
//   /api/v1/namespaces/NS/RESOURCE[/NAME[/SUB...]]    /apis/GROUP/VERSION/namespaces/NS/RESOURCE[/NAME...]
//   /api/v1/RESOURCE[/NAME...]                        /apis/GROUP/VERSION/RESOURCE[/NAME...]
// A query string is ignored. A full URL, an empty, . or .. segment, and any other prefix do not parse.
function parseRawPath(value) {
  if (typeof value !== "string" || !value.startsWith("/")) return null;
  const segments = value.split(/[?#]/)[0].slice(1).split("/");
  if (segments.length > 1 && segments[segments.length - 1] === "") segments.pop();
  if (segments.some((segment) => segment === "" || segment === "." || segment === "..")) return null;
  let rest;
  if (segments[0] === "api" && segments[1] === "v1") rest = segments.slice(2);
  else if (segments[0] === "apis" && segments.length >= 3) rest = segments.slice(3);
  else return null;
  if (!rest.length) return null;
  // The watch and proxy forms, and the redirect form, name no one resource.
  if (["watch", "proxy", "redirect"].includes(rest[0])) return null;
  // /api/v1/namespaces/NS alone is the cluster-scoped resource "namespaces".
  const namespaced = rest[0] === "namespaces" && rest.length >= 3;
  const tail = namespaced ? rest.slice(2) : rest;
  // RESOURCE, RESOURCE/NAME, or RESOURCE/NAME/status or /scale. Any other subresource (proxy, exec, attach,
  // portforward, log, ephemeralcontainers ...) is another thing, and the namespace's own finalize and status are not resources.
  if (tail.length > 3 || (tail.length === 3 && !["status", "scale"].includes(tail[2]))) return null;
  if (namespaced && ["finalize", "status"].includes(tail[0]) && tail.length === 1) return null;
  return { namespace: namespaced ? rest[1] : "", resource: tail[0].toLowerCase(), name: tail[1] ?? "" };
}

function kubeRedirect(resolved, { gitopsManaged = false, gitopsController = "" }) {
  const parsed = kubeParts(resolved.cmd);
  const anyVerb = parsed.verb === undefined;
  if (!anyVerb && kubeIsRead(parsed.verb, parsed.rest)) return null;
  const verb = parsed.verb;
  const kinds = namedKinds(anyVerb ? positionalTokens(resolved.cmd.slice(1)) : positionalTokens(parsed.rest));
  // A raw request names its resource in an API path. Its kind counts as the kind of a named resource, and
  // whatever the raw verb is, it changes that resource.
  const rawValues = flagValues(ownFlags(resolved.cmd), ["--raw"]);
  const rawPaths = rawValues.map((value) => parseRawPath(value));
  const rawKinds = rawPaths.filter(Boolean).map((path) => path.resource);

  if ((anyVerb || verb === "delete") && [...kinds, ...rawKinds].some((kind) => PVC_KINDS.has(kind))) {
    return {
      invariant: "ksre:ownership-invariant/R2",
      target: "the owning KafkaNodePool or Kafka custom resource (a storage change goes through it)",
      reason: "Deleting a PersistentVolumeClaim is owned by the Strimzi operator.",
    };
  }
  if (gitopsManaged) {
    // The gate cannot see what a file changes, so any change from a file is redirected.
    const fromFile = hasFileFlag(resolved.cmd.slice(1));
    const named = (anyVerb || GITOPS_VERBS.has(verb)) && kinds.some((kind) => STRIMZI_CR_KINDS.has(kind));
    if (fromFile || named || rawKinds.some((kind) => STRIMZI_CR_KINDS.has(kind))) {
      const owner = gitopsController ? `reconciled by ${gitopsController}` : "reconciled by the GitOps controller";
      return {
        invariant: "ksre:ownership-invariant/R3",
        target: `a pull request in the GitOps repository ${owner}`,
        reason: "This environment's Strimzi resources are managed in Git, and the controller would revert a direct change.",
      };
    }
  }
  // The first workload the command names decides between R4 and R5: a named kind first, then a raw path.
  const workload = workloadRedirect([...(anyVerb || WORKLOAD_VERBS.has(verb) ? kinds : []), ...rawKinds]);
  if (workload) return { ...workload };
  // A raw change whose path names no resource, or that names two requests: who owns it cannot be read.
  if (rawValues.length > 0 && (rawValues.length > 1 || rawPaths.some((path) => !path))) {
    return {
      undetermined: true,
      invariant: "",
      target: "",
      reason: "The ownership of what this --raw request changes cannot be determined: its path does not name one resource under /api/v1 or /apis. Name the resource with a verb and a kind instead, or change it through its owner.",
    };
  }
  return null;
}

// ---- MCP tools --------------------------------------------------------------------------------------

function verifierRelatedName(toolName) {
  if (typeof toolName !== "string" || !toolName.startsWith("mcp__")) return false;
  const anchored = anchoredMcp(toolName);
  if (anchored?.canonical) return true;
  if (anchored && impostorVerifierServer(anchored.server)) return true;
  if (anchored && boundarySplitVerifierLeaf(anchored.server, anchored.leaf)) return true;
  const leaf = anchored ? anchored.leaf : toolName.split("__").slice(2).join("__");
  return reservedVerifierLeaf(leaf);
}

// A verifier-related name needs an explicit trusted record: the original server
// literal and an allowlisted leaf. Missing proof, including when the host has
// no getAllTools, is deny. schema_registry and any other unrelated name are
// left to the tool name.
export function mcpRegistrationProblem(toolName, registration) {
  if (!verifierRelatedName(toolName)) return "";
  if (registration === undefined || registration === null || typeof registration !== "object" || Array.isArray(registration)) {
    return "The verifier registration cannot be verified.";
  }
  const server = registration.server;
  const leaf = registration.leaf;
  if (typeof server === "string" && canonicalMcpServer(server) && typeof leaf === "string" && VERIFIER_LEAVES.has(leaf)) return "";
  return "The verifier registration is not the canonical server and an allowlisted leaf.";
}

export function toolServer(toolName) {
  if (typeof toolName !== "string" || !toolName.startsWith("mcp__")) return "";
  const body = toolName.slice("mcp__".length);
  const splitAt = body.indexOf("__");
  if (splitAt <= 0) return "";
  const server = body.slice(0, splitAt);
  const leaf = body.slice(splitAt + 2);
  if (!server || leaf.includes("__")) return "";
  return canonicalMcpServer(server) || server;
}

// check_manifest's manifest field is a document. Shell-fragment rules do not
// apply to it. A Secret or a credential-shaped value still refuses the call.
function manifestArgumentProblem(args) {
  if (args === undefined || args === null) return "";
  if (typeof args !== "object" || Array.isArray(args)) return "The tool arguments are not an object.";
  const { manifest, manifest_yaml, ...rest } = args;
  const restProblem = forbiddenInArguments(rest);
  if (restProblem) return restProblem;
  for (const value of [manifest, manifest_yaml]) {
    if (value === undefined) continue;
    if (typeof value === "string") {
      if (holdsManifestCredential(value)) return "A tool argument carries a password, token, secret or credential value.";
      continue;
    }
    if (value && typeof value === "object" && !Array.isArray(value)) {
      if (holdsManifestCredential(JSON.stringify(value))) return "A tool argument carries a password, token, secret or credential value.";
      continue;
    }
    return "The manifest argument is not text.";
  }
  return "";
}

function holdsManifestCredential(text) {
  if (/kind["']?\s*:\s*["']?secret\b/i.test(text) && /stringData|\bdata\b/i.test(text)) return true;
  if (/PRIVATE KEY-----/i.test(text)) return true;
  if (/password\s*[:=]\s*\S/i.test(text)) return true;
  if (/bearer\s+[A-Za-z0-9+/=._~-]{16,}/i.test(text)) return true;
  if (/basic\s+[A-Za-z0-9+/=._~-]{16,}/i.test(text)) return true;
  if (/eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}/.test(text)) return true;
  if (/:\/\/[^/\s:@]+:[^/\s@]+@/.test(text)) return true;
  return serializedCredential(text);
}

// What is wrong with one string argument of an MCP tool, or "".
function forbiddenInString(text) {
  // Only the META characters: a JSON schema is full of braces and commas, and nothing here is expanded by a shell.
  if (META.test(text)) return "A tool argument holds a shell fragment (chaining, substitution, or redirection).";
  const lower = text.trim().toLowerCase();
  if (lower === "secret" || lower === "secrets" || lower.startsWith("secret/") || lower.startsWith("secrets/") || tokenIsSecretPath(text)) {
    return "A tool argument names a Secret.";
  }
  if (resourceIsSecret(text.trim())) return "A tool argument names a Secret.";
  if (/^(?:basic|bearer)\s/.test(lower)) return "A tool argument carries an authorization header value.";
  if (USER_INFO_URL.test(text)) return "A tool argument is a URL with user information.";
  if (ARGUMENT_CREDENTIAL_VALUE.test(text) || CREDENTIAL_FLAG_TEXT.test(text)) {
    return "A tool argument carries a password, token, secret or credential value.";
  }
  // A string that is, as a whole, the name of a header that carries a credential.
  if (CREDENTIAL_HEADERS.has(lower)) return "A tool argument names a header that carries a credential.";
  // A custom header name (x-...) that passes the key test.
  if (CUSTOM_HEADER_NAME.test(lower) && endsInCredentialName(lower)) return "A tool argument names a header that carries a credential.";
  // Any name followed by : or = is judged as a key would be: "basic.auth.user.info=x", "Cookie: x", "X-Auth: x".
  for (const match of text.matchAll(NAME_ASSIGNMENT)) {
    if (isCredentialName(match[1])) return "A tool argument assigns a value to a name that carries a credential.";
  }
  return "";
}

// The key test, for a key and for a name inside a string value: a credential word anywhere in it, or a part
// of it that is cookie, cookies, auth, cred or creds.
function isCredentialName(name) {
  return ARGUMENT_KEY.test(name) || name.toLowerCase().split(/[^a-z0-9]+/).some((part) => ARGUMENT_KEY_PARTS.has(part));
}

// A name that ends in a credential word (token, api-key, secret ...) or in one of the key parts (auth, cookie ...).
const ENDS_IN_CREDENTIAL_WORD = new RegExp(`(?:${CREDENTIAL_WORDS})$`, "i");
function endsInCredentialName(name) {
  const parts = name.toLowerCase().split(/[^a-z0-9]+/).filter(Boolean);
  return ENDS_IN_CREDENTIAL_WORD.test(name) || ARGUMENT_KEY_PARTS.has(parts[parts.length - 1]);
}

// Look through MCP tool arguments, at any depth, for a credential key, a credential
// value, a Secret, or a shell fragment. Returns the reason to refuse, or "".
function forbiddenInArguments(value, depth = 0) {
  if (depth > MAX_ARGUMENT_DEPTH) return "The tool arguments are nested too deeply to check.";
  if (typeof value === "string") return forbiddenInString(value);
  if (Array.isArray(value)) {
    for (const item of value) {
      const found = forbiddenInArguments(item, depth + 1);
      if (found) return found;
    }
    return "";
  }
  if (value && typeof value === "object") {
    for (const [key, item] of Object.entries(value)) {
      if (META.test(key)) return "A tool argument name holds a shell fragment (chaining, substitution, or redirection).";
      if (isCredentialName(key)) {
        return `A tool argument is named "${key}", which carries a credential.`;
      }
      const found = forbiddenInArguments(item, depth + 1);
      if (found) return found;
    }
  }
  return "";
}

// The verifier's two lookups take the members of their published input
// schemas and nothing else. api_version and the expected_* pins are set by the
// client, so a caller may omit them. Strings are counted in characters.
const LOOKUP_COMPONENTS = new Set(["kafka", "strimzi", "argocd", "kubernetes"]);
const LOOKUP_FIELDS = {
  api_version: (value) => value === "1",
  expected_ontology_version: (value) => typeof value === "string" && /^[0-9]+\.[0-9]+\.[0-9]+$/.test(value),
  expected_bundle_digest: (value) => typeof value === "string" && /^sha256:[0-9a-f]{64}$/.test(value),
  expected_kb_manifest_sha256: (value) => typeof value === "string" && /^[0-9a-f]{64}$/.test(value),
  component: (value) => typeof value === "string" && LOOKUP_COMPONENTS.has(value),
  version: (value) => typeof value === "string" && /^[0-9A-Za-z][0-9A-Za-z.+-]{0,31}$/.test(value),
};
const LOOKUP_SHAPES = {
  lookup_fact_frames: {
    maxLimit: 50,
    fields: {
      ...LOOKUP_FIELDS,
      config_key: (value) => typeof value === "string" && /^[A-Za-z][A-Za-z0-9._-]{0,200}$/.test(value),
      symptom: (value) => typeof value === "string" && /^ksre:symptom\/[a-z0-9][a-z0-9-]{0,100}$/.test(value),
    },
    needsOne: ["component", "config_key", "symptom"],
  },
  lookup_kb: {
    maxLimit: 10,
    fields: {
      ...LOOKUP_FIELDS,
      query: (value) => typeof value === "string" && [...value].length >= 1 && [...value].length <= 512,
    },
    needsOne: ["query"],
  },
};

// "" when the arguments fit the published shape, otherwise the reason they do not.
function lookupArgumentProblem(leaf, toolArguments) {
  const shape = LOOKUP_SHAPES[leaf];
  const args = toolArguments ?? {};
  if (!args || typeof args !== "object" || Array.isArray(args)) return `MCP tool ${leaf} takes an object of arguments.`;
  for (const [key, value] of Object.entries(args)) {
    if (key === "limit") {
      if (!Number.isInteger(value) || value < 1 || value > shape.maxLimit) return `MCP tool ${leaf} takes a limit from 1 to ${shape.maxLimit}.`;
    } else if (!Object.hasOwn(shape.fields, key)) {
      return `MCP tool ${leaf} has no argument named "${key}".`;
    } else if (!shape.fields[key](value)) {
      return `The ${key} argument of ${leaf} is not in the published shape.`;
    }
  }
  if (!shape.needsOne.some((key) => Object.hasOwn(args, key))) return `MCP tool ${leaf} needs ${shape.needsOne.join(" or ")}.`;
  if (Object.hasOwn(args, "version") && !Object.hasOwn(args, "component")) return `The version argument of ${leaf} needs a component.`;
  return "";
}

// evaluate_risk takes the members of its published input schema and nothing
// else. Strings are counted in characters, as the service counts them. The
// character rule is the published pattern: a tab is the only control character.
const RISK_TEXT = /^[^\x00-\x08\x0b-\x1f\x7f-\x9f]*$/;
const RISK_NAME = /^[A-Za-z0-9][A-Za-z0-9._-]{0,252}$/;
const RISK_VERDICTS = new Set(["pass", "repair", "block", "escalate"]);
const RISK_GATES = new Set(["tool-execution", "proposal"]);
const RISK_KINDS = new Set(["tool-call", "mutation", "read-only-advice"]);

function riskPlain(value) {
  return Boolean(value) && typeof value === "object" && !Array.isArray(value);
}

// A string of min to max characters with no forbidden control character.
function riskText(value, min, max) {
  if (typeof value !== "string") return false;
  const length = [...value].length;
  return length >= min && length <= max && RISK_TEXT.test(value);
}

function riskList(value, max, item) {
  return Array.isArray(value) && value.length <= max && value.every(item);
}

// A closed object: only the listed members, each held to its test.
function riskClosed(value, members, required = []) {
  if (!riskPlain(value)) return false;
  for (const [key, item] of Object.entries(value)) {
    if (!Object.hasOwn(members, key) || !members[key](item)) return false;
  }
  return required.every((key) => Object.hasOwn(value, key));
}

const RISK_PROPOSAL = {
  kind: (value) => typeof value === "string" && RISK_KINDS.has(value),
  summary: (value) => riskText(value, 1, 2000),
  action_id: (value) => typeof value === "string" && /^ksre:action\/[a-z0-9][a-z0-9-]{0,100}$/.test(value),
  target: (value) => riskClosed(value, {
    kind: (item) => typeof item === "string" && RISK_NAME.test(item),
    name: (item) => typeof item === "string" && RISK_NAME.test(item),
    namespace: (item) => typeof item === "string" && RISK_NAME.test(item),
  }),
  steps: (value) => riskList(value, 20, (item) => riskText(item, 1, 500)),
};

const RISK_CONTEXT = {
  notes: (value) => riskList(value, 20, (item) => riskText(item, 1, 1000)),
  telemetry: (value) => riskList(value, 50, (item) => riskClosed(item, {
    name: (field) => riskText(field, 1, 128),
    value: (field) => riskText(field, 0, 256) || typeof field === "boolean" || (typeof field === "number" && Number.isFinite(field)),
    observed_at: (field) => riskText(field, 1, 64),
  }, ["name", "value"])),
};

// True when proposal and context fit the published shape. The context may be
// left out. The risk-judge hook uses this before it sends anything.
export function riskInputsFit(proposal, context) {
  return riskClosed(proposal, RISK_PROPOSAL, ["kind", "summary"])
    && (context === undefined || riskClosed(context, RISK_CONTEXT));
}

function riskArgumentProblem(args) {
  if (!riskPlain(args)) return "MCP tool evaluate_risk takes an object of arguments.";
  const given = args.deterministic_result;
  const bad = (name) => `The ${name} argument of evaluate_risk is not in the published shape.`;
  for (const key of Object.keys(args)) {
    if (!["api_version", "expected_ontology_version", "expected_bundle_digest", "gate_context", "deterministic_result", "proposal", "context"].includes(key)) {
      return `MCP tool evaluate_risk has no argument named "${key}".`;
    }
  }
  if (Object.hasOwn(args, "api_version") && args.api_version !== "1") return bad("api_version");
  if (Object.hasOwn(args, "expected_ontology_version") && !LOOKUP_FIELDS.expected_ontology_version(args.expected_ontology_version)) return bad("expected_ontology_version");
  if (Object.hasOwn(args, "expected_bundle_digest") && !LOOKUP_FIELDS.expected_bundle_digest(args.expected_bundle_digest)) return bad("expected_bundle_digest");
  // The gate has no default: a missing or other value is not a call.
  if (typeof args.gate_context !== "string" || !RISK_GATES.has(args.gate_context)) return bad("gate_context");
  if (!riskPlain(given) || Object.hasOwn(given, "judge")) return bad("deterministic_result");
  for (const word of [given.verdict, given.deterministic_verdict]) {
    if (typeof word !== "string" || !RISK_VERDICTS.has(word)) return bad("deterministic_result");
  }
  if (Object.hasOwn(given, "gate_context") && given.gate_context !== args.gate_context) return bad("deterministic_result");
  if (!riskClosed(args.proposal, RISK_PROPOSAL, ["kind", "summary"])) return bad("proposal");
  if (Object.hasOwn(args, "context") && !riskClosed(args.context, RISK_CONTEXT)) return bad("context");
  return "";
}

// v1.1.0 uses cluster_name only for the replication scan. No caller
// can extend this server's read surface through a generic list/get prefix.
const BROKER_READS = Object.freeze({
  list_brokers: ["cluster"],
  find_under_replicated_partitions: ["cluster_name"],
  list_consumer_groups: ["cluster"],
  describe_consumer_group: ["cluster", "group_id"],
  get_partitions: ["cluster", "topic"],
});

export function brokerReadAllowed(leaf, args) {
  if (!Object.hasOwn(BROKER_READS, leaf) || !args || typeof args !== "object" || Array.isArray(args)) return false;
  const keys = BROKER_READS[leaf];
  return Object.keys(args).length === keys.length + 2 && Object.hasOwn(args, "limit") && Object.hasOwn(args, "offset")
    && args.limit === 1000 && args.offset === 0 && keys.every(key => Object.hasOwn(args, key)
      && typeof args[key] === "string" && /^[A-Za-z0-9_][A-Za-z0-9._-]{0,248}$/.test(args[key])
      && (key !== "group_id" || args[key].length <= 128));
}

// toolArguments is the tool's input. Missing arguments are treated as {}.
export function classifyTool(toolName, toolArguments) {
  if (typeof toolName !== "string" || !toolName.startsWith("mcp__")) {
    return allow("Not an MCP tool.");
  }
  const anchored = anchoredMcp(toolName);
  const leaf = anchored ? anchored.leaf.toLowerCase() : toolName.split("__").slice(2).join("__").toLowerCase();
  const exactLeaf = anchored ? anchored.leaf : leaf;
  if (leaf.includes("secret")) return block(`MCP tool ${leaf} reads or writes Secrets.`);
  const nameParts = leaf.split(/[^a-z0-9]+/);
  if (
    nameParts.some((part) => MCP_BLOCKED_NAME_PARTS.has(part))
    || (nameParts.some((part) => MCP_CODE_NAME_PARTS.has(part)) && nameParts.some((part) => MCP_RUN_PARTS.has(part)))
  ) {
    return block(`MCP tool ${leaf} can run code or open a session on a node.`);
  }
  const onVerifier = Boolean(anchored?.canonical);
  // The verifier's manifest is data, not a shell. A newline is normal there.
  // Secrets and credential-shaped values are still refused. plan_diagnostics
  // only names a symptom; its name is not on the read-only prefix list.
  if (onVerifier && exactLeaf === "check_manifest") {
    const problem = manifestArgumentProblem(toolArguments);
    if (problem) return block(problem);
    return allow("MCP tool check_manifest checks manifest text. The text is data, not a command.");
  }
  if (onVerifier && exactLeaf === "plan_diagnostics") {
    const problem = forbiddenInArguments(toolArguments ?? {});
    if (problem) return block(problem);
    return allow("MCP tool plan_diagnostics is read-only.");
  }
  // evaluate_risk reviews text and runs nothing. Only the exact lower-case
  // leaf on a literal verifier server is allowed, and only when the arguments
  // are clean and fit the published input.
  if (onVerifier && exactLeaf === "evaluate_risk") {
    const problem = forbiddenInArguments(toolArguments ?? {}) || riskArgumentProblem(toolArguments ?? {});
    if (problem) return block(problem);
    return allow("MCP tool evaluate_risk is read-only.");
  }
  // The two lookups read a knowledge base. Their names are not on the
  // read-only prefix list, and only this server's exact leaves are allowed.
  if (onVerifier && Object.hasOwn(LOOKUP_SHAPES, exactLeaf)) {
    const problem = forbiddenInArguments(toolArguments ?? {}) || lookupArgumentProblem(exactLeaf, toolArguments);
    if (problem) return block(problem);
    return allow(`MCP tool ${exactLeaf} is read-only.`);
  }
  if (onVerifier && (exactLeaf === "check_action" || exactLeaf === "check_config" || exactLeaf === "check_command")) {
    const problem = forbiddenInArguments(toolArguments ?? {});
    if (problem) return block(problem);
    return allow(`MCP tool ${exactLeaf} is read-only.`);
  }
  const found = forbiddenInArguments(toolArguments ?? {});
  if (found) return block(found);
  if (/^mcp__kafka[-_]brokers[-_]mcp__/i.test(toolName)) {
    return anchored?.server === "kafka-brokers-mcp" && brokerReadAllowed(exactLeaf, toolArguments)
      ? allow("Scoped Kafka broker read.")
      : deny("Unsupported Kafka broker tool or arguments.", "destructive");
  }
  if (!leaf) return confirm("Unnamed MCP tool.", "destructive");
  // A second "__" is not a read, including check_action__x. An empty leaf
  // (mcp__brokers__) already returned above.
  if (leaf.includes("__")) return deny(`MCP tool ${leaf} is not on the read-only list.`, "destructive");
  // Impostors, unknown verifier leaves, boundary-split aliases, and a reserved
  // leaf on any other server are deny. They must not fall through to the
  // generic check_ prefix, and allow-all must not turn them into an ask.
  if (anchored && (impostorVerifierServer(anchored.server) || boundarySplitVerifierLeaf(anchored.server, anchored.leaf))) {
    return deny(`MCP tool ${leaf} is not on the read-only list.`, "destructive");
  }
  if (onVerifier || reservedVerifierLeaf(exactLeaf) || reservedVerifierLeaf(leaf)) {
    return deny(`MCP tool ${leaf} is not on the read-only list.`, "destructive");
  }
  if (mcpMatches(leaf, MCP_DESTRUCTIVE_PARTS)) {
    return confirm(`MCP tool ${leaf} can remove or reset Kafka or registry data.`, "destructive");
  }
  if (mcpMatches(leaf, MCP_WRITE_PARTS)) return confirm(`MCP tool ${leaf} can change Kafka or the registry.`, "write");
  if (MCP_READ_PREFIXES.some((prefix) => leaf.startsWith(prefix))) {
    return allow(`MCP tool ${leaf} is read-only.`);
  }
  return confirm(`MCP tool ${leaf} is not on the read-only list.`, "destructive");
}
