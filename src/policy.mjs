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
const ARGUMENT_CREDENTIAL_VALUE = /(?:password|passwd|token|secret|credential)\s*[:=]/i;
const CREDENTIAL_FLAG_TEXT = /(?:^|\s)--(?:token|password)(?:=|\s|$)/i;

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
  parallel: ["-j", "-n", "-N", "-a", "-S", "-L", "-I", "-d", "--jobs", "--max-args", "--arg-file", "--sshlogin", "--delimiter"],
};

// A wrapper whose first word after its flags is not the program: flock FILE cmd, script FILE cmd, chrt PRIORITY
// cmd, taskset MASK cmd (not with -c), ssh HOST cmd.
const WRAPPER_SKIPS_WORD = new Set(["flock", "script", "chrt", "taskset", "ssh"]);
// A flag after which the rest is a command line in one string.
const WRAPPER_SCRIPT_FLAGS = { flock: ["-c", "--command"], script: ["-c", "--command"] };

function wrapperName(token) {
  for (const name of binaryNames(token)) {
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
    const at = tokens.findIndex((token) => ["-exec", "-execdir", "-ok", "-okdir"].includes(token));
    if (at === -1) return { argv: [], assigns: [] };
    return { argv: tokens.slice(at + 1).filter((token) => token !== "{}" && token !== "+"), assigns: [] };
  }
  const valueFlags = WRAPPER_VALUE_FLAGS[wrapper];
  const scriptFlags = WRAPPER_SCRIPT_FLAGS[wrapper] ?? [];
  const assigns = [];
  let usedCpuList = false;
  let i = 0;
  while (i < tokens.length) {
    const token = tokens[i];
    if (token === "--") {
      i += 1;
      break;
    }
    if (wrapper === "env" && isAssignment(token)) {
      assigns.push(token);
      i += 1;
      continue;
    }
    if (!token.startsWith("-")) break;
    if (wrapper === "env") {
      // env -S 'command line': the value is the command to run.
      if (token === "-S" || token === "--split-string") return { script: tokens[i + 1] ?? "", assigns };
      if (token.startsWith("--split-string=")) return { script: token.slice("--split-string=".length), assigns };
      if (/^-S./.test(token)) return { script: token.slice(2), assigns };
    }
    if (scriptFlags.includes(token)) return { script: tokens[i + 1] ?? "", assigns };
    if (wrapper === "command" && (token === "-v" || token === "-V")) return { lookup: true };
    if (wrapper === "taskset" && (token === "-c" || token === "--cpu-list")) usedCpuList = true;
    i += token.includes("=") || !valueFlags.includes(token) ? 1 : 2;
  }
  if (WRAPPER_SKIPS_WORD.has(wrapper) && !usedCpuList) i += 1;
  let argv = tokens.slice(i);
  if (wrapper === "timeout" && /^\d+(?:\.\d+)?[smhd]?$/.test(argv[0] ?? "")) argv = argv.slice(1);
  return { argv, assigns };
}

// The program word cannot be read: a variable, or a glob that a shell expands.
function dynamicWord(word) {
  return /[$?*[]/.test(word);
}

// Does any word, or any whitespace-separated word inside a token (a quoted string), name a gated binary?
function namesGated(tokens) {
  return tokens.some((token) => token.split(/\s+/).some((word) => word && gatedKind(word)));
}

// Which gated command the words run, looking through env, sudo, timeout, `sh -c "..."` and the like.
// Returns { kind: "kube" | "helm" | "kafka", cmd } with the arguments' backslashes removed, or
// { kind: "fragment" } (a shell fragment inside a `-c` string), { kind: "dynamic" } (the program word
// holds a variable or a glob), { kind: "unclear" } (a shell or wrapper that runs words which cannot be
// lined up, one of which names a gated binary), or { kind: "" }.
// A gated result also carries `assigns`: the NAME=value words that were set in front of the command,
// on its own line or through `env`; and `glob`: the command line has an unquoted ?, * or [.
function resolveArgv(argv, depth = 0, glob = false) {
  const cmd = stripAssignments(argv);
  if (!cmd.length) return { kind: "" };
  const lead = argv.slice(0, argv.length - cmd.length);
  if (dynamicWord(cmd[0])) return { kind: "dynamic" };
  const kind = gatedKind(cmd[0]);
  if (kind) return { kind, cmd: [cmd[0], ...cmd.slice(1).map((token) => token.replace(/\\/g, ""))], assigns: lead, glob };
  const wrapper = wrapperName(cmd[0]);
  if (!wrapper) return { kind: "" };
  if (depth > 5) return { kind: "unclear" };
  const inner = unwrap(wrapper, cmd.slice(1));
  if (inner.lookup) return { kind: "" };
  const innerAssigns = inner.assigns ?? [];
  if (inner.script !== undefined) {
    if (shellFragment(inner.script)) return { kind: "fragment" };
    const nested = resolveArgv(tokenize(inner.script), depth + 1, glob || hasUnquotedGlob(inner.script));
    if (nested.assigns) return { ...nested, assigns: [...lead, ...innerAssigns, ...nested.assigns] };
    if (nested.kind) return nested;
    return namesGated(cmd.slice(1)) ? { kind: "unclear" } : { kind: "" };
  }
  const resolved = resolveArgv(inner.argv, depth + 1, glob);
  if (resolved.assigns) return { ...resolved, assigns: [...lead, ...innerAssigns, ...resolved.assigns] };
  if (resolved.kind) return resolved;
  // A list always has gaps: a shell or wrapper that names a gated binary anywhere is not run unseen.
  return namesGated(cmd.slice(1)) ? { kind: "unclear" } : { kind: "" };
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

// `glob` says the command line the words came from has an unquoted ?, * or [ (classifyShell finds out;
// a fixed argv has no shell and no glob).
export function classifyArgv(argv, glob = false) {
  if (!argv.length) return block("Empty command.");
  if (!stripAssignments(argv).length) return block("Empty command.");
  const resolved = resolveArgv(argv, 0, glob);
  if (resolved.kind === "fragment") {
    return block("Refusing shell chaining, substitution, or redirection. Run one command.");
  }
  if (resolved.kind === "dynamic") {
    return confirm("The program word holds a variable or a glob, so the gate cannot tell which program runs. Write the program name out.", "destructive");
  }
  if (resolved.kind === "unclear") {
    return confirm("A shell or wrapper runs a cluster or Kafka command that the gate cannot line up. Run the command on its own.", "destructive");
  }
  if (resolved.kind === "kube" || resolved.kind === "helm" || resolved.kind === "kafka") {
    // A glob is expanded against the files of the working directory: secre? may become secrets.
    if (resolved.glob) {
      return block("Refusing an unquoted ?, * or [ in a cluster or Kafka command: a shell may expand it to another word. Quote it.");
    }
    // A variable can hold anything (a Secret kind, a flag), so no gated command may use one.
    if (argv.some((token) => token.includes("$"))) {
      return block("Refusing a shell variable or substitution ($) in a cluster or Kafka command: the gate cannot see what it holds.");
    }
    // A credential set in front of the command, on its own line or through env.
    if (resolved.assigns.some((token) => CREDENTIAL_ASSIGN.test(token))) {
      return block("The command sets a token, password, secret or credential in its environment.");
    }
  }
  if (resolved.kind === "kube") return classifyKube(resolved.cmd);
  if (resolved.kind === "helm") return classifyHelm(resolved.cmd);
  if (resolved.kind === "kafka") return classifyKafka(resolved.cmd);
  // Any other binary is not this gate's business, so the credential checks above do not apply.
  return allow("Not a cluster or Kafka admin command.");
}

export function classifyShell(command) {
  if (typeof command !== "string" || command.trim() === "") return block("Empty command.");
  if (shellFragment(command)) {
    return block("Refusing shell chaining, substitution, brace expansion, or redirection. Run one command.");
  }
  return classifyArgv(tokenize(command), hasUnquotedGlob(command));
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
  if (typeof command !== "string") return {};
  const resolved = resolveArgv(tokenize(command));
  if (resolved.kind !== "kube" && resolved.kind !== "helm" && resolved.kind !== "kafka") return {};
  const flags = ownFlags(resolved.cmd);
  const target = {};
  const reasons = [];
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
    const names = ["HOME", "KUBECONFIG", "HELM_KUBECONTEXT", "HELM_KUBEAPISERVER", "HELM_NAMESPACE", "HELM_KUBETOKEN"];
    const set = resolved.assigns.map((token) => token.split("=")[0]).find((name) => names.includes(name.toUpperCase()));
    if (set) reasons.push(`${set} is set in front of the command and points it at another cluster`);
  }
  if (reasons.length) target.ambiguous = reasons.join("; ");
  return target;
}

// ---- who owns the resource? -------------------------------------------------------------------------

const PVC_KINDS = new Set(["pvc", "pvcs", "persistentvolumeclaim", "persistentvolumeclaims"]);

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

const WORKLOAD_KINDS = new Set(["statefulset", "statefulsets", "sts", "strimzipodset", "strimzipodsets", "sps"]);

const GITOPS_VERBS = new Set(["edit", "patch", "apply", "replace", "delete", "scale", "set"]);
const WORKLOAD_VERBS = new Set(["delete", "patch", "edit", "scale", "apply", "replace", "set", "rollout"]);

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
 *   harness:operator-managed-workload (harness-local, no ontology id)
 *                                a change to a StatefulSet or StrimziPodSet (always)
 *
 * When the verb cannot be located (an unknown flag in front of it) every rule applies to any verb.
 * R1 (the CA Secret) needs nothing here: every Secret operation is already a block.
 * MCP tools get no redirect: the resource a tool acts on cannot be read from its name.
 */
export function ownershipRedirect(command, { gitopsManaged = false, gitopsController = "" } = {}) {
  if (typeof command !== "string") return null;
  const resolved = resolveArgv(tokenize(command));
  if (resolved.kind !== "kube") return null;
  const parsed = kubeParts(resolved.cmd);
  const anyVerb = parsed.verb === undefined;
  if (!anyVerb && kubeIsRead(parsed.verb, parsed.rest)) return null;
  const verb = parsed.verb;
  const kinds = namedKinds(anyVerb ? positionalTokens(resolved.cmd.slice(1)) : positionalTokens(parsed.rest));

  if ((anyVerb || verb === "delete") && kinds.some((kind) => PVC_KINDS.has(kind))) {
    return {
      invariant: "ksre:ownership-invariant/R2",
      target: "the owning KafkaNodePool or Kafka custom resource (a storage change goes through it)",
      reason: "Deleting a PersistentVolumeClaim is owned by the Strimzi operator.",
    };
  }
  if (gitopsManaged) {
    // The gate cannot see what a file changes, so any change from a file is redirected.
    const fromFile = hasFileFlag(resolved.cmd.slice(1));
    if (fromFile || ((anyVerb || GITOPS_VERBS.has(verb)) && kinds.some((kind) => STRIMZI_CR_KINDS.has(kind)))) {
      const owner = gitopsController ? `reconciled by ${gitopsController}` : "reconciled by the GitOps controller";
      return {
        invariant: "ksre:ownership-invariant/R3",
        target: `a pull request in the GitOps repository ${owner}`,
        reason: "This environment's Strimzi resources are managed in Git, and the controller would revert a direct change.",
      };
    }
  }
  if ((anyVerb || WORKLOAD_VERBS.has(verb)) && kinds.some((kind) => WORKLOAD_KINDS.has(kind))) {
    return {
      invariant: "harness:operator-managed-workload",
      target: "the owning Strimzi custom resource (ask for a rolling restart with the strimzi.io/manual-rolling-update annotation)",
      reason: "A StatefulSet or StrimziPodSet is owned by the Strimzi operator.",
    };
  }
  return null;
}

// ---- MCP tools --------------------------------------------------------------------------------------

export function toolServer(toolName) {
  if (typeof toolName !== "string" || !toolName.startsWith("mcp__")) return "";
  return toolName.split("__")[1] ?? "";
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
  if (/:\/\/[^/\s?#]*@/.test(text)) return "A tool argument is a URL with user information.";
  if (ARGUMENT_CREDENTIAL_VALUE.test(text) || CREDENTIAL_FLAG_TEXT.test(text)) {
    return "A tool argument carries a password, token, secret or credential value.";
  }
  return "";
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
      if (ARGUMENT_KEY.test(key) || key.toLowerCase().split(/[^a-z0-9]+/).some((part) => ARGUMENT_KEY_PARTS.has(part))) {
        return `A tool argument is named "${key}", which carries a credential.`;
      }
      const found = forbiddenInArguments(item, depth + 1);
      if (found) return found;
    }
  }
  return "";
}

// toolArguments is the tool's input. Missing arguments are treated as {}.
export function classifyTool(toolName, toolArguments) {
  if (typeof toolName !== "string" || !toolName.startsWith("mcp__")) {
    return allow("Not an MCP tool.");
  }
  const leaf = toolName.split("__").slice(2).join("__").toLowerCase();
  if (leaf.includes("secret")) return block(`MCP tool ${leaf} reads or writes Secrets.`);
  const nameParts = leaf.split(/[^a-z0-9]+/);
  if (
    nameParts.some((part) => MCP_BLOCKED_NAME_PARTS.has(part))
    || (nameParts.some((part) => MCP_CODE_NAME_PARTS.has(part)) && nameParts.some((part) => MCP_RUN_PARTS.has(part)))
  ) {
    return block(`MCP tool ${leaf} can run code or open a session on a node.`);
  }
  const found = forbiddenInArguments(toolArguments ?? {});
  if (found) return block(found);
  if (!leaf) return confirm("Unnamed MCP tool.", "destructive");
  if (mcpMatches(leaf, MCP_DESTRUCTIVE_PARTS)) {
    return confirm(`MCP tool ${leaf} can remove or reset Kafka or registry data.`, "destructive");
  }
  if (mcpMatches(leaf, MCP_WRITE_PARTS)) return confirm(`MCP tool ${leaf} can change Kafka or the registry.`, "write");
  if (MCP_READ_PREFIXES.some((prefix) => leaf.startsWith(prefix))) {
    return allow(`MCP tool ${leaf} is read-only.`);
  }
  return confirm(`MCP tool ${leaf} is not on the read-only list.`, "destructive");
}
