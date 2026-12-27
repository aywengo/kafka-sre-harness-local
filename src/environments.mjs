import { CANONICAL_VERIFIER_SERVER, VERIFIER_LEAVES, canonicalMcpServer, classifyArgv, classifyShell, classifyTool, commandTarget, isVerifierShapedServer, mcpRegistrationProblem, ownershipRedirect, toolServer } from "./policy.mjs";
import { DEFAULT_EVERY, parseEvery } from "./time.mjs";

const TRUST_ALIASES = {
  "read-only": "read-only",
  readonly: "read-only",
  deny: "read-only",
  ask: "ask",
  confirm: "ask",
  approval: "ask",
  "ask-for-approval": "ask",
  "allow-all": "allow-all",
  allow: "allow-all",
  auto: "allow-all",
  "auto-allow-all": "allow-all",
};

const TRUST_RANK = {
  "read-only": 0,
  ask: 1,
  "allow-all": 2,
};

function asList(value) {
  if (value == null || value === "") return [];
  const items = Array.isArray(value) ? value : [value];
  return items.map((item) => String(item).trim()).filter(Boolean);
}

// Each entry is a KafkaConnect CR name, either a bare string (same namespace as
// the environment) or { name, namespace } (a different namespace, e.g. a
// Connect cluster that runs apart from the Kafka cluster).
function asKafkaConnectList(value, defaultNamespace) {
  if (value == null || value === "") return [];
  const items = Array.isArray(value) ? value : [value];
  return items.map((item) => {
    if (item && typeof item === "object") {
      const name = String(item.name ?? "").trim();
      if (!name) throw new Error("A kafkaConnect entry is missing a name.");
      const namespace = item.namespace ? String(item.namespace).trim() : defaultNamespace;
      return { name, namespace };
    }
    const name = String(item).trim();
    return name ? { name, namespace: defaultNamespace } : null;
  }).filter(Boolean);
}

// How to (re)establish network access to this environment's cluster before
// reading it -- a bastion tunnel, an IAP port-forward, a VPN check script,
// whatever the operator's own infra requires. Optional: an environment with
// no reachability problem (or no such script) just omits it. command and
// args are run with execFile, never a shell, so this is never parsed as a
// shell command line regardless of what the script's own output or argv
// contain. It runs in two cases: an explicit "connect" (the CLI command or
// the dashboard's Reconnect), and before a loop reads this environment, but
// only when a cheap probe shows the cluster does not answer (see
// ensureReachable in connect.mjs). Its stdin is closed, so a script that
// stops to ask a question fails fast instead of hanging an unattended run.
function asConnect(value, name) {
  if (value == null || value === "") return null;
  if (typeof value !== "object" || Array.isArray(value)) {
    throw new Error(`Environment ${name} has an invalid connect value. Use { "command": "...", "args": [...] }.`);
  }
  const command = String(value.command ?? "").trim();
  if (!command) throw new Error(`Environment ${name} has a connect block with no command.`);
  const args = asList(value.args);
  const timeoutMs = value.timeoutMs != null ? Number(value.timeoutMs) : 120_000;
  if (!Number.isFinite(timeoutMs) || timeoutMs <= 0) {
    throw new Error(`Environment ${name} has an invalid connect.timeoutMs.`);
  }
  return { command, args, timeoutMs };
}

// How often this environment is health-checked by a schedule that does not
// set its own. "15m", "1h", "1d". Validated here so a typo fails when the config
// is read, not on some tick hours later.
function asHealthEvery(value, name) {
  if (value == null || value === "") return DEFAULT_EVERY;
  const text = String(value).trim();
  try {
    parseEvery(text);
  } catch {
    throw new Error(`Environment ${name} has an invalid healthEvery "${value}". Use 15m, 1h, or 1d.`);
  }
  return text;
}

// The least free space a broker data volume may have before it is a finding,
// as a percentage. 20 unless the environment says otherwise.
function asMinFreePercent(value, name) {
  if (value == null || value === "") return 20;
  const number = Number(value);
  if (!Number.isFinite(number) || number < 1 || number > 99) {
    throw new Error(`Environment ${name} has an invalid diskFreeMinPercent "${value}". Use a number from 1 to 99.`);
  }
  return number;
}

// How many hours ahead a broker disk is projected to fall below the minimum
// before it is a finding. 24 by default; 0 turns the forecast off, leaving only
// the check on free space now.
function asForecastHours(value, name) {
  if (value == null || value === "") return 24;
  const number = Number(value);
  if (!Number.isInteger(number) || number < 0 || number > 168) {
    throw new Error(`Environment ${name} has an invalid diskForecastHours "${value}". Use a whole number of hours from 0 to 168 (0 turns it off).`);
  }
  return number;
}

// Where disk readings come from: Cloud Monitoring, for the project and cluster
// in the kube context unless this names others. false switches the check off.
function asMonitoring(value, name) {
  if (value == null || value === "") return null;
  if (value === false) return false;
  if (typeof value !== "object" || Array.isArray(value)) {
    throw new Error(`Environment ${name} has an invalid monitoring value. Use false, or { "project": "...", "cluster": "..." }.`);
  }
  const project = value.project == null ? "" : String(value.project).trim();
  const cluster = value.cluster == null ? "" : String(value.cluster).trim();
  return { ...(project ? { project } : {}), ...(cluster ? { cluster } : {}) };
}

const DAY_MS = 24 * 60 * 60 * 1000;
const DEFAULT_OWNERSHIP_MAX_AGE_DAYS = 30;

// When the operator last confirmed who owns this cluster's resources, and whether
// they live in Git. Optional on an environment, but a mutation is refused without
// it: absent metadata is never read as "not managed".
//   verifiedAt       required, an ISO date or date-time
//   gitopsManaged    required boolean, no default
//   gitopsController optional, for example "argocd"
//   maxAgeDays       optional whole number 1 to 365, default 30
function asOwnership(value, name) {
  if (value == null) return null;
  if (typeof value !== "object" || Array.isArray(value)) {
    throw new Error(`Environment ${name} has an invalid ownership value. Use { "verifiedAt": "2026-01-31", "gitopsManaged": false }.`);
  }
  const verifiedAt = typeof value.verifiedAt === "string" ? value.verifiedAt.trim() : "";
  if (!/^\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}.*)?$/.test(verifiedAt) || !Number.isFinite(Date.parse(verifiedAt))) {
    throw new Error(`Environment ${name} has an invalid ownership.verifiedAt "${value.verifiedAt ?? ""}". Use an ISO date or date-time.`);
  }
  if (typeof value.gitopsManaged !== "boolean") {
    throw new Error(`Environment ${name} has an invalid ownership.gitopsManaged. Use true or false; there is no default.`);
  }
  let gitopsController = "";
  if (value.gitopsController != null) {
    gitopsController = typeof value.gitopsController === "string" ? value.gitopsController.trim() : "";
    if (!gitopsController) {
      throw new Error(`Environment ${name} has an invalid ownership.gitopsController. Use a non-empty name such as "argocd".`);
    }
  }
  let maxAgeDays = DEFAULT_OWNERSHIP_MAX_AGE_DAYS;
  if (value.maxAgeDays != null && value.maxAgeDays !== "") {
    maxAgeDays = Number(value.maxAgeDays);
    if (!Number.isInteger(maxAgeDays) || maxAgeDays < 1 || maxAgeDays > 365) {
      throw new Error(`Environment ${name} has an invalid ownership.maxAgeDays "${value.maxAgeDays}". Use a whole number of days from 1 to 365.`);
    }
  }
  return { verifiedAt, gitopsManaged: value.gitopsManaged, gitopsController, maxAgeDays };
}

export function canonicalTrust(value, name) {
  if (value == null || value === "") return "read-only";
  const key = String(value).trim().toLowerCase().replace(/[\s_]+/g, "-");
  const trust = TRUST_ALIASES[key];
  if (!trust) {
    throw new Error(`Environment ${name} has unknown trust "${value}". Use read-only, ask, or allow-all.`);
  }
  return trust;
}

function normalizeServer(value) {
  return String(value).trim().toLowerCase().replace(/-/g, "_");
}

// The two verifier spellings store one canonical id. Every other server keeps
// the legacy underscore form, so schema-registry still matches schema_registry.
function mcpServerId(value) {
  const text = String(value).trim();
  return canonicalMcpServer(text) || normalizeServer(text);
}

function verifierShaped(id) {
  return id === CANONICAL_VERIFIER_SERVER || isVerifierShapedServer(id);
}

function normalize(entry, seen) {
  if (!entry || typeof entry !== "object") throw new Error("Each environment must be an object.");
  const name = String(entry.name ?? "").trim();
  if (!name) throw new Error("An environment is missing a name.");
  if (seen.has(name)) throw new Error(`Duplicate environment "${name}".`);
  seen.add(name);
  if (!entry.kubeContext) throw new Error(`Environment ${name} has no kubeContext.`);
  const namespace = entry.namespace ? String(entry.namespace) : "kafka";
  return {
    name,
    trust: canonicalTrust(entry.trust, name),
    kubeContext: String(entry.kubeContext),
    namespace,
    kafka: entry.kafka ? String(entry.kafka) : "",
    kafkaConnect: asKafkaConnectList(entry.kafkaConnect, namespace),
    connect: asConnect(entry.connect, name),
    healthEvery: asHealthEvery(entry.healthEvery, name),
    diskFreeMinPercent: asMinFreePercent(entry.diskFreeMinPercent, name),
    diskForecastHours: asForecastHours(entry.diskForecastHours, name),
    monitoring: asMonitoring(entry.monitoring, name),
    schemaRegistryUrl: entry.schemaRegistryUrl ? String(entry.schemaRegistryUrl) : "",
    bootstrapServers: asList(entry.bootstrapServers),
    ...(entry.brokerMcp !== undefined && { brokerMcp: entry.brokerMcp }),
    mcp: asList(entry.mcp).map(mcpServerId),
    ownership: asOwnership(entry.ownership, name),
  };
}

export function listEnvironments(config) {
  const raw = config?.environments ?? config?.clusters ?? [];
  if (!Array.isArray(raw)) throw new Error("environments must be an array.");
  const seen = new Set();
  return raw.map((entry) => normalize(entry, seen));
}

export function strictestTrust(trusts) {
  return trusts.reduce((best, trust) => (TRUST_RANK[trust] < TRUST_RANK[best] ? trust : best));
}

export function matchEnvironments(environments, target) {
  if (!target) return [];
  if (target.mcp) {
    const id = mcpServerId(target.mcp);
    return environments.filter((env) => env.mcp.includes(id));
  }
  if (target.bootstrap) {
    return environments.filter((env) => env.bootstrapServers.includes(target.bootstrap));
  }
  if (target.kubeContext) {
    return environments.filter((env) => {
      if (env.kubeContext !== target.kubeContext) return false;
      if (!target.namespace) return true;
      if (env.namespace === target.namespace) return true;
      return env.kafkaConnect.some((connect) => connect.namespace === target.namespace);
    });
  }
  return [];
}

// Ownership evidence for the chosen environments at `now`. The worst one wins
// (missing, then stale, then fresh), and gitopsManaged is true if any chosen
// environment says so. With no environment at all there is no evidence.
export function ownershipEvidence(chosen, now = new Date()) {
  if (!chosen || chosen.length === 0) return { state: "missing", gitopsManaged: false, gitopsController: "" };
  const at = now instanceof Date ? now.getTime() : new Date(now).getTime();
  let state = "fresh";
  for (const env of chosen) {
    const own = env.ownership;
    let one = "fresh";
    if (!own) one = "missing";
    else {
      const age = at - Date.parse(own.verifiedAt);
      if (!Number.isFinite(age) || age > own.maxAgeDays * DAY_MS || age < -DAY_MS) one = "stale";
    }
    if (one === "missing" || (one === "stale" && state === "fresh")) state = one;
  }
  const managed = chosen.filter((env) => env.ownership?.gitopsManaged);
  const gitopsController = managed.map((env) => env.ownership.gitopsController).find(Boolean) ?? "";
  return { state, gitopsManaged: managed.length > 0, gitopsController };
}

/**
 * The one decision for a call the policy has classified. Pure: no clock but
 * options.now, no environment variables. Order:
 *   1. a forbidden call is `block` at every trust level
 *   2. a read is `allow`
 *   2b. a mutation whose target is ambiguous (a repeated or overridden target flag) is `deny`
 *   3. a mutation without fresh ownership evidence is held (`deny`), before any redirect
 *   4. a mutation with fresh evidence that someone else owns is `redirect`
 *   5. otherwise trust decides: read-only `deny`, ask `ask`, allow-all `allow`
 *      for a write and `ask` for a destructive call
 * The result has allow, kind, reason, action (allow, ask, deny, redirect or block),
 * actionClass, and where they apply trust, environment, ownership and redirect.
 * `redirectFor(evidence)` returns the redirect for the call, or null.
 */
// A canonical verifier read needs exactly one environment that lists that server.
// No list (null, or empty) stays an early allow. A duplicate spelling, a second
// verifier-shaped id, or two holders is a deny before that allow.
function verifierBindingProblem(environments, target) {
  if (target?.mcp !== CANONICAL_VERIFIER_SERVER) return "";
  if (!Array.isArray(environments) || environments.length === 0) return "";
  let collision = false;
  let conflict = false;
  const holders = [];
  for (const env of environments) {
    const ids = Array.isArray(env.mcp) ? env.mcp : [];
    const canonicalCount = ids.filter((id) => id === CANONICAL_VERIFIER_SERVER).length;
    const otherShaped = ids.some((id) => id !== CANONICAL_VERIFIER_SERVER && verifierShaped(id));
    if (canonicalCount > 1) collision = true;
    if (canonicalCount > 0 && otherShaped) conflict = true;
    if (canonicalCount > 0) holders.push(env);
  }
  if (collision) return "The verifier server binding is a registration collision.";
  if (conflict) return "The verifier server binding conflicts.";
  if (holders.length === 0) return "The verifier server binding is absent.";
  if (holders.length > 1) return "The verifier server binding is ambiguous.";
  return "";
}

export function decide(decision, environments, target, { now = new Date(), redirectFor = () => null } = {}) {
  if (decision.kind === "block") return { ...decision, action: "block" };
  // A reserved verifier leaf or an impostor is deny before trust. allow-all
  // must not turn it into an ask.
  if (decision.kind === "deny") return { ...decision, allow: false, action: "deny" };
  if (decision.allow) {
    const binding = verifierBindingProblem(environments, target);
    if (binding) {
      return {
        allow: false,
        kind: "deny",
        action: "deny",
        actionClass: decision.actionClass,
        reason: binding,
      };
    }
    return { ...decision, action: "allow" };
  }

  // A mutation that names its target twice, or overrides it, cannot be matched to one environment: the
  // trust and the evidence of the one the gate picked may not be those of the cluster the tool reaches.
  if (target?.ambiguous) {
    return {
      allow: false,
      kind: "deny",
      action: "deny",
      actionClass: decision.actionClass,
      reason: `The target cannot be resolved to one environment (${target.ambiguous}). Run the command here, as this user and with this home, naming its target with one --context (or one --bootstrap-server) only, and no other target flag. ${decision.reason}`,
    };
  }

  const hasEnvironments = Array.isArray(environments) && environments.length > 0;
  const matched = hasEnvironments ? matchEnvironments(environments, target) : [];
  const chosen = hasEnvironments ? (matched.length > 0 ? matched : environments) : [];
  const names = chosen.map((env) => env.name).join(", ");
  const where = matched.length === 0 ? `unmatched (${names})` : names;
  const evidence = ownershipEvidence(chosen, now);
  const base = { actionClass: decision.actionClass, ownership: evidence.state };

  if (!hasEnvironments) {
    return {
      ...base,
      allow: false,
      kind: "deny",
      action: "deny",
      reason: `No environment is configured, so there is no ownership evidence. The call is refused until the environment's ownership is recorded. ${decision.reason}`,
    };
  }
  const trust = strictestTrust(chosen.map((env) => env.trust));
  const placed = { ...base, trust, environment: where };

  if (evidence.state !== "fresh") {
    return {
      ...placed,
      allow: false,
      kind: "deny",
      action: "deny",
      reason: `Ownership evidence for ${where} is ${evidence.state}. The call is refused until it is recorded or renewed. ${decision.reason}`,
    };
  }
  const redirect = redirectFor(evidence);
  // A raw change whose path names no resource: there is no owner to redirect to, so it is refused.
  if (redirect?.undetermined) {
    return {
      ...placed,
      allow: false,
      kind: "deny",
      action: "deny",
      reason: `${redirect.reason} ${decision.reason}`,
    };
  }
  if (redirect) {
    return {
      ...placed,
      allow: false,
      kind: "deny",
      action: "redirect",
      redirect: { invariant: redirect.invariant, target: redirect.target },
      reason: `${redirect.reason} Do not run it here (${redirect.invariant}). Change ${redirect.target} instead.`,
    };
  }
  if (trust === "allow-all") {
    if (decision.actionClass === "destructive") {
      return {
        ...placed,
        allow: false,
        kind: "confirm",
        action: "ask",
        reason: `Environment ${where} trust is allow-all. A destructive call needs the operator's approval for each call even under allow-all. ${decision.reason}`,
      };
    }
    return {
      ...placed,
      allow: true,
      kind: "allow",
      action: "allow",
      reason: `Environment ${where} trust is allow-all. ${decision.reason}`,
    };
  }
  if (trust === "ask") {
    return {
      ...placed,
      allow: false,
      kind: "confirm",
      action: "ask",
      reason: `Environment ${where} trust is ask. ${decision.reason}`,
    };
  }
  return {
    ...placed,
    allow: false,
    kind: "deny",
    action: "deny",
    reason: `Environment ${where} trust is read-only. ${decision.reason}`,
  };
}

// options: { now = new Date() }
export function enforceShell(command, environments, options = {}) {
  return decide(classifyShell(command), environments, commandTarget(command), {
    now: options.now,
    redirectFor: (evidence) => ownershipRedirect(command, evidence),
  });
}

// The same decision for a command that is already a list of words (the shell has split and unquoted it), so
// no glob or brace scan applies. The environment match and the ownership redirect are the string path's.
// options: { now = new Date() }
export function enforceArgv(argv, environments, options = {}) {
  const words = Array.isArray(argv) && argv.every((word) => typeof word === "string") ? argv : [];
  return decide(classifyArgv(words, false), environments, commandTarget(words), {
    now: options.now,
    redirectFor: (evidence) => ownershipRedirect(words, evidence),
  });
}

// options: { now = new Date(), arguments, registration } where arguments is the
// tool's input. An MCP tool is never redirected: the resource it acts on cannot
// be read from its name. Deny and block are decided before registration, so an
// impostor stays the policy deny under allow-all. A call that would be allowed
// still needs a trusted registration record.
export function enforceTool(toolName, environments, options = {}) {
  const classified = classifyTool(toolName, options.arguments);
  let server = toolServer(toolName);
  const recorded = options.registration;
  if (
    recorded
    && typeof recorded === "object"
    && !Array.isArray(recorded)
    && canonicalMcpServer(recorded.server)
    && VERIFIER_LEAVES.has(recorded.leaf)
  ) {
    server = CANONICAL_VERIFIER_SERVER;
  }
  if (classified.kind === "deny" || classified.kind === "block") {
    return decide(classified, environments, server ? { mcp: server } : {}, { now: options.now });
  }
  const registration = mcpRegistrationProblem(toolName, options.registration);
  if (registration) {
    return {
      allow: false,
      kind: "deny",
      action: "deny",
      actionClass: classified.actionClass ?? "destructive",
      reason: registration,
    };
  }
  return decide(classified, environments, server ? { mcp: server } : {}, {
    now: options.now,
  });
}
