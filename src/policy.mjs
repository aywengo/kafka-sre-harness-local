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

const META = /[;&|`<>]|\n|\$\(|\$\{/;

// A credential in a flag name, in a value, or in an MCP argument key.
const CREDENTIAL_NAME = /token|password|passwd|secret|credential/i;
const CREDENTIAL_ASSIGN = /(?:password|passwd|token|secret|credential)=/i;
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
  "auth",
  "wait",
]);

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

const HELM_VALUE_FLAGS = new Set(["-n", "--namespace", "--kube-context", "--kubeconfig", "--kube-apiserver", "--kube-as-user", "--kube-as-group", "--kube-ca-file", "--burst-limit", "--qps", "--registry-config", "--repository-cache", "--repository-config"]);

const HARD_BLOCK_VERBS = new Set(["exec", "debug", "attach", "cp"]);

const KAFKA_BINS = new Set([
  "kafka-topics",
  "kafka-topics.sh",
  "kafka-consumer-groups",
  "kafka-consumer-groups.sh",
  "kafka-configs",
  "kafka-configs.sh",
  "kafka-acls",
  "kafka-acls.sh",
  "kafka-reassign-partitions",
  "kafka-reassign-partitions.sh",
]);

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

const KAFKA_READ_FLAGS = ["--list", "--describe", "--verify", "--bootstrap-server"];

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

const MCP_BLOCKED_NAME_PARTS = new Set(["exec", "attach", "debug"]);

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

// The verb of a kubectl or oc command, and the tokens after it.
function kubeParts(tokens) {
  let i = 1;
  while (i < tokens.length) {
    const token = tokens[i];
    if (token.startsWith("-")) {
      if (!token.includes("=") && flagTakesValue(token)) i += 1;
      i += 1;
      continue;
    }
    break;
  }
  return { verb: tokens[i], rest: tokens.slice(i + 1) };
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

function classifyKube(tokens) {
  const credential = credentialInTokens(tokens);
  if (credential) return block(credential);
  if (tokens.some(tokenIsSecretPath)) return block("Refusing to read or write Secrets.");

  const { verb, rest } = kubeParts(tokens);
  if (!verb) return block("kubectl needs a verb.");
  const resource = firstResource(rest);

  if (verb === "config") return block("kubectl config can reveal or change credentials.");
  if (HARD_BLOCK_VERBS.has(verb)) return block(`${verb} can run code or copy data on a node.`);
  // Every positional word is checked, not only the first, so an unknown flag with a separate value
  // in front of the resource cannot hide a Secret. `auth can-i get secrets` only asks a question.
  const secret = verb === "auth" ? (resourceIsSecret(resource) ? resource : null) : positionalTokens(rest).find(resourceIsSecret);
  if (secret) return block(`Refusing to read or write ${secret}.`);
  if (verb === "create" && resource && /^tokens?$/i.test(resource)) {
    return block("kubectl create token prints a credential.");
  }
  if (verb === "auth") {
    const sub = firstResource(rest);
    if (sub === "can-i" || sub === "whoami") return allow(`kubectl auth ${sub} is read-only.`);
    return confirm(`kubectl auth ${sub ?? "(no subcommand)"} can change access.`, "destructive");
  }
  if (READ_VERBS.has(verb)) return allow(`${verb} is read-only.`);
  if (verb === "rollout" && KUBE_ROLLOUT_READS.has(firstResource(rest))) {
    return allow(`rollout ${firstResource(rest)} is read-only.`);
  }
  if (KUBE_WRITE_VERBS.has(verb) && !kubeForced(tokens)) return confirm(`${verb} can change the cluster.`, "write");
  return confirm(`${verb} can change or remove cluster resources.`, "destructive");
}

function firstResource(rest) {
  for (let i = 0; i < rest.length; i += 1) {
    const token = rest[i];
    if (!token.startsWith("-")) return token;
    if (!token.includes("=") && flagTakesValue(token)) i += 1;
  }
  return null;
}

function classifyHelm(tokens) {
  const credential = credentialInTokens(tokens);
  if (credential) return block(credential);
  // Skip the global flags before the subcommand (an unknown flag with a separate value ends up as
  // the "subcommand", which is not a read, so it is destructive).
  let i = 1;
  while (i < tokens.length && tokens[i].startsWith("-")) {
    i += !tokens[i].includes("=") && HELM_VALUE_FLAGS.has(tokens[i]) ? 2 : 1;
  }
  const sub = tokens[i];
  const read = new Set(["list", "ls", "status", "get", "history", "show", "search", "version", "env"]);
  if (sub === "repo" && tokens[i + 1] === "list") return allow("helm repo list is read-only.");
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

// The binary gated by this policy, or "" for any other command.
function gatedBinary(bin) {
  if (bin === "kubectl" || bin === "oc") return "kube";
  if (bin === "helm") return "helm";
  if (KAFKA_BINS.has(bin)) return "kafka";
  return "";
}

function stripAssignments(argv) {
  let i = 0;
  while (i < argv.length && isAssignment(argv[i])) i += 1;
  return argv.slice(i);
}

export function classifyArgv(argv) {
  if (!argv.length) return block("Empty command.");
  const cmd = stripAssignments(argv);
  if (!cmd.length) return block("Empty command.");
  const kind = gatedBinary(baseName(cmd[0]));
  if (kind === "kube") return classifyKube(cmd);
  if (kind === "helm") return classifyHelm(cmd);
  if (kind === "kafka") return classifyKafka(cmd);
  // Any other binary is not this gate's business, so the credential checks above do not apply.
  return allow("Not a cluster or Kafka admin command.");
}

export function classifyShell(command) {
  if (typeof command !== "string" || command.trim() === "") return block("Empty command.");
  if (META.test(command)) {
    return block("Refusing shell chaining, substitution, or redirection. Run one command.");
  }
  return classifyArgv(tokenize(command));
}

function flagValue(tokens, names) {
  const wanted = new Set(names);
  for (let i = 0; i < tokens.length; i += 1) {
    const token = tokens[i];
    const eq = token.indexOf("=");
    const name = eq === -1 ? token : token.slice(0, eq);
    if (!wanted.has(name)) continue;
    if (eq !== -1) return token.slice(eq + 1);
    const next = tokens[i + 1];
    return next && !next.startsWith("-") ? next : "";
  }
  return null;
}

/** Hints used to pick an environment. Empty when the command names no target. */
export function commandTarget(command) {
  if (typeof command !== "string") return {};
  const tokens = tokenize(command);
  let i = 0;
  while (i < tokens.length && isAssignment(tokens[i])) i += 1;
  const cmd = tokens.slice(i);
  if (!cmd.length) return {};
  const bin = baseName(cmd[0]);
  const target = {};
  if (bin === "kubectl" || bin === "oc" || bin === "helm") {
    const contextFlag = bin === "helm" ? ["--kube-context"] : ["--context"];
    const kubeContext = flagValue(cmd, contextFlag);
    const namespace = flagValue(cmd, ["-n", "--namespace"]);
    if (kubeContext) target.kubeContext = kubeContext;
    if (namespace) target.namespace = namespace;
    return target;
  }
  if (KAFKA_BINS.has(bin)) {
    const bootstrap = flagValue(cmd, ["--bootstrap-server"]);
    if (bootstrap) target.bootstrap = bootstrap;
  }
  return target;
}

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
]);

const WORKLOAD_KINDS = new Set(["statefulset", "statefulsets", "sts", "strimzipodset", "strimzipodsets", "sps"]);

const GITOPS_VERBS = new Set(["edit", "patch", "apply", "replace", "delete", "scale", "set"]);
const GITOPS_FILE_VERBS = new Set(["apply", "replace", "create", "delete"]);
const WORKLOAD_VERBS = new Set(["delete", "patch", "edit", "scale", "apply", "replace", "set", "rollout"]);

const FILE_FLAG = /^(?:-[fk](?:=.*|[^-].*)?|--(?:filename|kustomize)(?:=.*)?)$/;

// The words after a verb that name a resource, not a flag or a flag's value.
function positionalTokens(rest) {
  const out = [];
  for (let i = 0; i < rest.length; i += 1) {
    const token = rest[i];
    if (token === "--") break;
    if (token.startsWith("-")) {
      if (!token.includes("=") && (flagTakesValue(token) || RESOURCE_VALUE_FLAGS.has(token))) i += 1;
      continue;
    }
    out.push(token);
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
 *   ksre:ownership-invariant/R3  a change to a Strimzi custom resource, or a
 *                                change from a file, when gitopsManaged is true
 *   harness:operator-managed-workload (harness-local, no ontology id)
 *                                a change to a StatefulSet or StrimziPodSet (always)
 *
 * R1 (the CA Secret) needs nothing here: every Secret operation is already a block.
 * MCP tools get no redirect: the resource a tool acts on cannot be read from its name.
 */
export function ownershipRedirect(command, { gitopsManaged = false, gitopsController = "" } = {}) {
  if (typeof command !== "string") return null;
  const cmd = stripAssignments(tokenize(command));
  if (!cmd.length || gatedBinary(baseName(cmd[0])) !== "kube") return null;
  const { verb, rest } = kubeParts(cmd);
  if (!verb) return null;
  let positionals = positionalTokens(rest);
  // `rollout restart sts/x` and `set resources kafka/x`: the first word is a subcommand, not a resource.
  if (verb === "rollout" && KUBE_ROLLOUT_READS.has(positionals[0])) return null;
  if (verb === "rollout" || verb === "set") positionals = positionals.slice(1);
  const kinds = namedKinds(positionals);

  if (verb === "delete" && kinds.some((kind) => PVC_KINDS.has(kind))) {
    return {
      invariant: "ksre:ownership-invariant/R2",
      target: "the owning KafkaNodePool or Kafka custom resource (a storage change goes through it)",
      reason: "Deleting a PersistentVolumeClaim is owned by the Strimzi operator.",
    };
  }
  if (gitopsManaged) {
    const fromFile = GITOPS_FILE_VERBS.has(verb) && rest.some((token) => FILE_FLAG.test(token));
    if (fromFile || (GITOPS_VERBS.has(verb) && kinds.some((kind) => STRIMZI_CR_KINDS.has(kind)))) {
      const owner = gitopsController ? `reconciled by ${gitopsController}` : "reconciled by the GitOps controller";
      return {
        invariant: "ksre:ownership-invariant/R3",
        target: `a pull request in the GitOps repository ${owner}`,
        reason: "This environment's Strimzi resources are managed in Git, and the controller would revert a direct change.",
      };
    }
  }
  if (WORKLOAD_VERBS.has(verb) && kinds.some((kind) => WORKLOAD_KINDS.has(kind))) {
    return {
      invariant: "harness:operator-managed-workload",
      target: "the owning Strimzi custom resource (ask for a rolling restart with the strimzi.io/manual-rolling-update annotation)",
      reason: "A StatefulSet or StrimziPodSet is owned by the Strimzi operator.",
    };
  }
  return null;
}

export function toolServer(toolName) {
  if (typeof toolName !== "string" || !toolName.startsWith("mcp__")) return "";
  return toolName.split("__")[1] ?? "";
}

// Look through MCP tool arguments, at any depth, for a credential key, a credential
// value, or a shell fragment. Returns the reason to refuse, or "".
function forbiddenInArguments(value, depth = 0) {
  if (depth > MAX_ARGUMENT_DEPTH) return "The tool arguments are nested too deeply to check.";
  if (typeof value === "string") {
    if (META.test(value)) return "A tool argument holds a shell fragment (chaining, substitution, or redirection).";
    if (CREDENTIAL_ASSIGN.test(value) || CREDENTIAL_FLAG_TEXT.test(value)) {
      return "A tool argument carries a password, token, secret or credential value.";
    }
    return "";
  }
  if (Array.isArray(value)) {
    for (const item of value) {
      const found = forbiddenInArguments(item, depth + 1);
      if (found) return found;
    }
    return "";
  }
  if (value && typeof value === "object") {
    for (const [key, item] of Object.entries(value)) {
      if (CREDENTIAL_NAME.test(key)) return `A tool argument is named "${key}", which carries a credential.`;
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
  if (leaf.split(/[^a-z0-9]+/).some((part) => MCP_BLOCKED_NAME_PARTS.has(part))) {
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
