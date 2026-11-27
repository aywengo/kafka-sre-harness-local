import { classifyShell, classifyTool, commandTarget, toolServer } from "./policy.mjs";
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
    mcp: asList(entry.mcp).map(normalizeServer),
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
    const id = normalizeServer(target.mcp);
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

export function applyEnvironmentTrust(decision, environments, target) {
  if (!environments || environments.length === 0) return decision;
  if (decision.kind === "block" || decision.allow) return decision;
  const matched = matchEnvironments(environments, target);
  const chosen = matched.length > 0 ? matched : environments;
  const trust = strictestTrust(chosen.map((env) => env.trust));
  const names = chosen.map((env) => env.name).join(", ");
  const where = matched.length === 0 ? `unmatched (${names})` : names;
  if (trust === "allow-all") {
    return {
      allow: true,
      kind: "allow",
      trust,
      environment: where,
      reason: `Environment ${where} trust is allow-all. ${decision.reason}`,
    };
  }
  if (trust === "ask") {
    return {
      ...decision,
      trust,
      environment: where,
      reason: `Environment ${where} trust is ask. ${decision.reason}`,
    };
  }
  return {
    allow: false,
    kind: "deny",
    trust,
    environment: where,
    reason: `Environment ${where} trust is read-only. ${decision.reason}`,
  };
}

export function enforceShell(command, environments) {
  return applyEnvironmentTrust(classifyShell(command), environments, commandTarget(command));
}

export function enforceTool(toolName, environments) {
  const server = toolServer(toolName);
  return applyEnvironmentTrust(classifyTool(toolName), environments, server ? { mcp: server } : {});
}
