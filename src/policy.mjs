/**
 * Read-only gate for kubectl, oc, helm, and Kafka admin CLIs.
 *
 * allow   — safe to run
 * confirm — mutates a cluster or registry; interactive unlock may allow it
 * block   — secrets, tokens, or shell injection; never unlocked
 */

const META = /[;&|`<>]|\n|\$\(|\$\{/;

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

const KAFKA_WRITE_FLAGS = [
  "--create",
  "--delete",
  "--alter",
  "--delete-config",
  "--add-config",
  "--reset-offsets",
  "--delete-offsets",
  "--execute",
  "--add",
  "--remove",
  "--bootstrap-controller",
];

const KAFKA_READ_FLAGS = ["--list", "--describe", "--verify", "--bootstrap-server"];

const MCP_READ_PREFIXES = [
  "get_",
  "list_",
  "describe_",
  "export_",
  "compare_",
  "check_",
];

const MCP_WRITE_PARTS = [
  "delete",
  "register",
  "restore",
  "migrate",
  "create",
  "update",
  "alter",
  "remove",
  "drop",
  "clear",
  "restart",
  "scale",
  "pause",
  "resume",
  "approve",
  "stop_",
  "add_",
];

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

function mcpWrites(leaf) {
  return MCP_WRITE_PARTS.some((part) => {
    if (part.endsWith("_")) return leaf.includes(part);
    return new RegExp(`(?:^|_)${part}(?:_|$)`).test(leaf);
  });
}

function classifyKube(tokens) {
  const joined = tokens.join(" ");
  if (/(^|\s)--token(=|\s|$)/.test(joined) || /(^|\s)--password(=|\s|$)/.test(joined)) {
    return block("The command carries a token or password on the command line.");
  }
  if (tokens.some(tokenIsSecretPath)) return block("Refusing to read or write Secrets.");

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

  const verb = tokens[i];
  if (!verb) return block("kubectl needs a verb.");
  const rest = tokens.slice(i + 1);
  const resource = firstResource(rest);

  if (verb === "config") return block("kubectl config can reveal or change credentials.");
  if (HARD_BLOCK_VERBS.has(verb)) return block(`${verb} can run code or copy data on a node.`);
  if (resourceIsSecret(resource)) return block(`Refusing to read or write ${resource}.`);
  if (verb === "auth") {
    const sub = firstResource(rest);
    if (sub === "can-i" || sub === "whoami") return allow(`kubectl auth ${sub} is read-only.`);
    return confirm(`kubectl auth ${sub ?? "(no subcommand)"} can change access.`);
  }
  if (READ_VERBS.has(verb)) {
    return { allow: true, kind: "read", reason: `${verb} is read-only.` };
  }
  return confirm(`${verb} can change the cluster.`);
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
  const sub = tokens[1];
  const read = new Set(["list", "ls", "status", "get", "history", "show", "search", "version", "env"]);
  if (sub === "repo" && tokens[2] === "list") {
    return { allow: true, kind: "read", reason: "helm repo list is read-only." };
  }
  if (read.has(sub)) return { allow: true, kind: "read", reason: `helm ${sub} is read-only.` };
  return confirm(`helm ${sub ?? "(no subcommand)"} can change the cluster.`);
}

function classifyKafka(tokens) {
  const bin = baseName(tokens[0]);
  const flags = tokens.slice(1);
  const write = flags.filter((flag) => KAFKA_WRITE_FLAGS.some((name) => flag === name || flag.startsWith(`${name}=`)));
  if (write.length > 0) return confirm(`${bin} ${write[0]} changes Kafka.`);
  const read = flags.some((flag) => KAFKA_READ_FLAGS.some((name) => flag === name || flag.startsWith(`${name}=`)));
  if (!read) return confirm(`${bin} has no read-only flag (--list, --describe, or --verify).`);
  return { allow: true, kind: "read", reason: `${bin} is a read-only invocation.` };
}

function allow(reason) {
  return { allow: true, kind: "read", reason };
}

function confirm(reason) {
  return { allow: false, kind: "confirm", reason };
}

function block(reason) {
  return { allow: false, kind: "block", reason };
}

export function classifyArgv(argv) {
  if (!argv.length) return block("Empty command.");
  let i = 0;
  while (i < argv.length && isAssignment(argv[i])) i += 1;
  const cmd = argv.slice(i);
  if (!cmd.length) return block("Empty command.");
  const bin = baseName(cmd[0]);
  if (bin === "kubectl" || bin === "oc") return classifyKube(cmd);
  if (bin === "helm") return classifyHelm(cmd);
  if (KAFKA_BINS.has(bin)) return classifyKafka(cmd);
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

export function toolServer(toolName) {
  if (typeof toolName !== "string" || !toolName.startsWith("mcp__")) return "";
  return toolName.split("__")[1] ?? "";
}

export function classifyTool(toolName) {
  if (typeof toolName !== "string" || !toolName.startsWith("mcp__")) {
    return allow("Not an MCP tool.");
  }
  const leaf = toolName.split("__").slice(2).join("__").toLowerCase();
  if (!leaf) return confirm("Unnamed MCP tool.");
  if (mcpWrites(leaf)) return confirm(`MCP tool ${leaf} can change Kafka or the registry.`);
  if (MCP_READ_PREFIXES.some((prefix) => leaf.startsWith(prefix))) {
    return allow(`MCP tool ${leaf} is read-only.`);
  }
  return confirm(`MCP tool ${leaf} is not on the read-only list.`);
}
