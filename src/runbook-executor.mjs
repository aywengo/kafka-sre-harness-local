import { execFile } from "node:child_process";
import { createHash, randomBytes } from "node:crypto";
import { lstat, mkdir, open, readFile, readlink, rename, unlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { INCIDENT_ID as AUDIT_INCIDENT_ID, hashRequest, recordAudit, resolveAuditDir, reviewFields } from "./audit.mjs";
import { enforceArgv, listEnvironments, ownershipEvidence } from "./environments.mjs";
import { acquireLoopLock, FileLockTimeoutError, LoopBusyError } from "./lock.mjs";
import { loadRunbooks, matchRunbooks } from "./runbooks.mjs";
import { callVerifier, permitsExecution, verdictOf } from "./verifier.mjs";
import { looksOpaque } from "./verifier-repair.mjs";
import { CONFLICT_NOTE, conflictingOccurrence, trustedOccurrence, withOccurrenceLock } from "./webhooks.mjs";

// Opt-in execution of a matched runbook for one normalized incident. The webhook
// receiver does not call this. An alert can select a match. It cannot select a
// command, a trust level, or an approval. Markdown in the runbook is shown to the
// operator and is never executed. Only the registered actions below can run, and
// only after the write gate and the alert rules both allow that step.

const execFileAsync = promisify(execFile);
const LOCK = Symbol("runbookExecutorLock");
let lockSeq = 0;
const chains = new Map();

const TRUSTS = new Set(["read-only", "ask", "allow-all"]);
const STATUSES = new Set(["firing", "resolved", "acknowledged"]);
const BANNED_KEYS = new Set(["__proto__", "constructor", "toString", "valueOf"]);
const GATE_WORDS = new Set(["allow", "ask", "deny", "redirect", "block"]);
const PROGRAM = /^(kubectl|oc|helm|kafka-[\w.-]+)$/;
const INCIDENT_ID = /^[A-Za-z0-9][A-Za-z0-9:._-]{0,200}$/;
const FORBIDDEN_INCIDENT_KEYS = ["command", "argv", "script", "shell", "actions", "runbook", "approval"];
const PROTOTYPE_KEYS = new Set(["__proto__", "constructor", "prototype"]);
const DEFAULT_TTL_SECONDS = 900;
const DEFAULT_TIMEOUT_MS = 10_000;
// The store lock is held for a few file reads and writes at a time.
const STORE_LOCK_WAIT_MS = 5_000;

export const EVIDENCE_FIELDS = Object.freeze([
  ["lagTrend", "Lag trend"],
  ["partitionSkew", "Partition skew"],
  ["rebalances", "Rebalances"],
  ["downstreamCapacity", "Downstream capacity"],
]);

export const RECOVERY_FIELDS = Object.freeze([
  ["consumerProgress", "Consumer progress"],
  ["applicationImpact", "Application impact"],
]);

// Registered typed actions for the consumer-lag runbook. Arguments come from the
// environment. The alert text is not read here. Scale and offset reset are
// registered so a preview can show the gate's word, and so a lag alert cannot
// invent a different command that does the same thing. Neither is enabled for
// an automatic run.
const CONSUMER_LAG_ACTIONS = [
  {
    id: "inspect-consumer-lag",
    title: "Read the Kafka resource for this environment",
    effect: "Reads the Kafka custom resource. It changes nothing and it does not read consumer offsets.",
    risk: "A read can add load on the API server. It does not change the cluster.",
    recovery: "Nothing to undo. Do not declare the incident recovered from this read.",
    destructive: false,
    enabled: true,
    lagForbidden: false,
    argv(env) {
      return ["kubectl", "--context", env.kubeContext, "-n", env.namespace, "get", "kafka", env.kafka, "-o", "json"];
    },
  },
  {
    id: "scale-consumer-workload",
    title: "Scale the broker StatefulSet",
    effect: "Would change the replica count of the broker StatefulSet.",
    risk: "Strimzi owns that workload. A direct scale fights the operator and can drop availability.",
    recovery: "Do not scale from a lag alert. Recovery is consumer progress, not a replica count.",
    destructive: false,
    enabled: false,
    lagForbidden: true,
    argv(env) {
      return ["kubectl", "--context", env.kubeContext, "-n", env.namespace, "scale", "statefulset", `${env.kafka}-kafka`, "--replicas=4"];
    },
  },
  {
    id: "patch-kafka-resource",
    title: "Patch the Kafka custom resource",
    effect: "Would patch the Strimzi Kafka resource directly.",
    risk: "On a GitOps environment the controller reverts a direct patch, and the source of truth is the Git repository.",
    recovery: "Change the GitOps repository instead. There is no in-place undo here.",
    destructive: false,
    enabled: false,
    lagForbidden: true,
    argv(env) {
      return ["kubectl", "--context", env.kubeContext, "-n", env.namespace, "patch", "kafka", env.kafka, "--type=merge"];
    },
  },
  {
    id: "reset-offsets",
    title: "Reset consumer group offsets",
    effect: "Would move the consumer group to the latest offsets.",
    risk: "An offset reset drops or replays messages. A lag alert is not evidence that this is safe.",
    recovery: "There is no automatic undo. Do not run it because the alert fired.",
    destructive: true,
    enabled: false,
    lagForbidden: true,
    argv(env, measured) {
      const bootstrap = env.bootstrapServers?.[0];
      const group = measured?.group;
      const partitions = measured?.partitions;
      if (!bootstrap || typeof group !== "string" || !/^[A-Za-z0-9._-]{1,128}$/.test(group)) return null;
      if (!Array.isArray(partitions) || partitions.length === 0 || partitions.length > 64) return null;
      if (!partitions.every((part) => Number.isInteger(part) && part >= 0 && part <= 4096)) return null;
      return ["kafka-consumer-groups.sh", "--bootstrap-server", bootstrap, "--group", group, "--reset-offsets", "--to-latest", "--execute"];
    },
  },
];

const REGISTRY = new Map([["consumer-lag", CONSUMER_LAG_ACTIONS]]);

function sha256(text) {
  return createHash("sha256").update(text).digest("hex");
}

function canonical(value) {
  if (Array.isArray(value)) return `[${value.map(canonical).join(",")}]`;
  if (value && typeof value === "object") {
    return `{${Object.keys(value).sort().map((key) => `${JSON.stringify(key)}:${canonical(value[key])}`).join(",")}}`;
  }
  return JSON.stringify(value ?? null);
}

function clock(now) {
  const date = now instanceof Date ? now : new Date(now ?? Date.now());
  const ms = date.getTime();
  if (!Number.isFinite(ms)) throw new Error("The clock value is not a time.");
  return date;
}

function safeArgv(parts) {
  if (!Array.isArray(parts) || parts.length < 2 || !PROGRAM.test(parts[0])) return null;
  for (const part of parts) {
    if (typeof part !== "string" || part.length === 0 || part.length > 200) return null;
    if (/[\0\r\n;&|`$<>]/.test(part)) return null;
  }
  return parts;
}

function revisionOf(runbook) {
  return sha256(canonical({
    name: runbook.name,
    title: runbook.title,
    appliesTo: runbook.appliesTo,
    check: runbook.check,
    change: runbook.change,
  }));
}

export function parseExecutionConfig(value) {
  if (value == null) return { environments: {}, approvalTtlSeconds: DEFAULT_TTL_SECONDS };
  if (typeof value !== "object" || Array.isArray(value)) throw new Error("Runbook execution config must be an object.");
  const raw = value.environments ?? {};
  if (typeof raw !== "object" || raw === null || Array.isArray(raw)) throw new Error("environments must be an object keyed by environment name.");
  const environments = Object.create(null);
  for (const [name, entry] of Object.entries(raw)) {
    if (!/^[a-z0-9][a-z0-9-]{0,63}$/.test(name)) throw new Error(`Invalid environment name "${name}".`);
    if (!entry || typeof entry !== "object" || typeof entry.enabled !== "boolean") {
      throw new Error(`Environment ${name} needs { "enabled": true } or { "enabled": false }.`);
    }
    environments[name] = { enabled: entry.enabled };
  }
  let approvalTtlSeconds = DEFAULT_TTL_SECONDS;
  if (value.approvalTtlSeconds != null && value.approvalTtlSeconds !== "") {
    approvalTtlSeconds = Number(value.approvalTtlSeconds);
    if (!Number.isInteger(approvalTtlSeconds) || approvalTtlSeconds < 60 || approvalTtlSeconds > 86400) {
      throw new Error("approvalTtlSeconds must be a whole number from 60 to 86400.");
    }
  }
  return { environments, approvalTtlSeconds };
}

export async function loadExecutionConfig(file) {
  if (!file) return parseExecutionConfig(null);
  try {
    return parseExecutionConfig(JSON.parse(await readFile(file, "utf8")));
  } catch (error) {
    if (error?.code === "ENOENT") return parseExecutionConfig(null);
    if (error instanceof SyntaxError) throw new Error("Runbook execution config is not valid JSON.");
    throw error;
  }
}

export function executionEnabledFor(config, name) {
  return config?.environments?.[name]?.enabled === true;
}

function present(value) {
  return value != null && value !== "";
}

function measuredRecord(value) {
  if (!value || typeof value !== "object" || Array.isArray(value) || value.source !== "measured") return {};
  return value;
}

function shownValue(value) {
  if (typeof value === "string") return value.replace(/[\r\n]/g, " ").slice(0, 160);
  if (typeof value === "number" && Number.isFinite(value)) return String(value);
  return "present";
}

export function viewEvidence(source) {
  const raw = measuredRecord(source);
  const fields = [];
  for (const [key, label] of [...EVIDENCE_FIELDS, ...RECOVERY_FIELDS]) {
    const value = raw[key];
    const state = present(value) ? "present" : "missing";
    fields.push({ key, label, state, value: state === "present" ? shownValue(value) : "" });
  }
  return fields;
}

export function recoveryVerified(source) {
  const raw = measuredRecord(source);
  const progress = raw.consumerProgress;
  const impact = raw.applicationImpact;
  return Boolean(
    progress && typeof progress === "object" && !Array.isArray(progress) && progress.recovered === true
    && impact && typeof impact === "object" && !Array.isArray(impact) && impact.healthy === true,
  );
}

function stopped(reason, extra = {}) {
  return {
    stopped: reason,
    candidates: extra.candidates ?? [],
    incidentId: extra.incidentId ?? "",
    status: extra.status ?? "",
    trust: "",
    executionEnabled: false,
    offerApproval: false,
    match: null,
    target: null,
    evidence: viewEvidence(extra.incident ?? {}),
    verifiedRecovery: false,
    steps: [],
    manual: [],
    preconditions: [],
    decisions: [],
    executed: [],
    calls: 0,
  };
}

function screenIncident(incident) {
  if (!incident || typeof incident !== "object" || Array.isArray(incident)) return "The incident must be an object.";
  for (const key of Object.getOwnPropertyNames(incident)) {
    if (PROTOTYPE_KEYS.has(key)) return "The incident carries a prototype key. An alert cannot grant those.";
  }
  for (const key of FORBIDDEN_INCIDENT_KEYS) {
    if (Object.hasOwn(incident, key)) return "The incident carries a command, a runbook name, or an approval. An alert cannot grant those.";
  }
  if (typeof incident.id !== "string" || !INCIDENT_ID.test(incident.id) || incident.id.includes("..") || BANNED_KEYS.has(incident.id)) {
    return "The incident id is missing or not a plain id.";
  }
  if (!STATUSES.has(incident.status)) return "The incident status must be firing, resolved, or acknowledged.";
  if (typeof incident.text !== "string" || incident.text.length === 0 || incident.text.length > 4000) return "The incident text must be a short string.";
  if (incident.cluster != null && typeof incident.cluster !== "string") return "The incident cluster must be a string when it is set.";
  if (incident.namespace != null && typeof incident.namespace !== "string") return "The incident namespace must be a string when it is set.";
  return "";
}

function resolveTarget(incident, environments) {
  const cluster = typeof incident.cluster === "string" ? incident.cluster.trim() : "";
  if (!cluster) {
    return { reason: "ambiguous-target", candidates: environments.map((env) => env.name) };
  }
  const matches = environments.filter((env) => env.name === cluster);
  if (matches.length === 0) return { reason: "unknown-target", candidates: [] };
  if (matches.length > 1) return { reason: "ambiguous-target", candidates: matches.map((env) => env.name) };
  const env = matches[0];
  const namespace = typeof incident.namespace === "string" && incident.namespace.trim() ? incident.namespace.trim() : env.namespace;
  const allowed = namespace === env.namespace || (env.kafkaConnect ?? []).some((connect) => connect.namespace === namespace);
  if (!allowed) return { reason: "namespace-not-configured", candidates: [env.name], namespace };
  return { env, namespace };
}

function manualSteps(runbook, evidence) {
  const lines = [];
  for (const field of evidence) {
    if (EVIDENCE_FIELDS.some(([key]) => key === field.key) || RECOVERY_FIELDS.some(([key]) => key === field.key)) {
      lines.push(`${field.label}: ${field.state}`);
    }
  }
  for (const command of runbook.check ?? []) lines.push(`Advisory check, not executed from the alert: ${command}`);
  for (const command of runbook.change ?? []) lines.push(`Operator only, not run from the alert: ${command}`);
  lines.push("Verify recovery against consumer progress and application impact before declaring success.");
  return lines.map((text, index) => ({ n: index + 1, text }));
}

function annotate(action, env, environments, now, trust, executionEnabled, measured) {
  const argv = safeArgv(action.argv(env, measured));
  const gate = argv ? enforceArgv(argv, environments, { now }) : { action: "deny", reason: "The action has no safe arguments.", actionClass: null };
  let disposition = "manual";
  let runs = false;
  let note = "Shown for the operator. The executor does not run it.";
  if (!argv) {
    note = "This registered action has no safe arguments, so it cannot run.";
  } else if (gate.action === "block") {
    disposition = "block";
    note = "No approval overrides a block.";
  } else if (gate.action === "deny") {
    disposition = "deny";
    note = "No approval overrides a denial.";
  } else if (gate.action === "redirect") {
    disposition = "redirect";
    note = "No approval overrides an ownership redirect.";
  } else if (trust === "read-only") {
    disposition = "manual";
    note = "read-only runs no step, including a diagnostic. Approval is not offered.";
  } else if (!action.enabled) {
    disposition = "manual";
    note = "This step is disabled. An approval does not enable it.";
  } else if (action.lagForbidden) {
    disposition = "manual";
    note = "A consumer lag alert does not run this step.";
  } else if (action.destructive || gate.actionClass === "destructive") {
    disposition = "approve-step";
    note = "A destructive step needs the exact plan decision and a fresh single-use approval of this step.";
  } else if (!executionEnabled) {
    disposition = trust === "ask" ? "confirm" : "auto";
    note = "Execution is off for this environment. The plan stays proposal-only.";
  } else if (trust === "ask") {
    disposition = "confirm";
    note = "Wait for an approval of this plan before the first step. Rejection, silence, or expiry runs nothing.";
  } else if (trust === "allow-all" && gate.action === "allow") {
    disposition = "auto";
    runs = true;
    note = "This enabled step can run once under allow-all.";
  } else {
    note = "The gate did not allow an automatic run.";
  }
  if (action.lagForbidden && disposition !== "approve-step") {
    note = `${note} A consumer lag alert does not scale or reset offsets.`;
  }
  return {
    id: action.id,
    title: action.title,
    effect: action.effect,
    risk: action.risk,
    recovery: action.recovery,
    destructive: action.destructive === true || gate.actionClass === "destructive",
    enabled: action.enabled,
    lagForbidden: action.lagForbidden,
    argv,
    gate: {
      action: gate.action,
      reason: gate.reason ?? "",
      actionClass: gate.actionClass ?? "",
      invariant: gate.redirect?.invariant ?? "",
      redirect: gate.redirect?.target ?? "",
    },
    disposition,
    runs,
    note,
  };
}

function scopeOf(env, namespace, measured) {
  const group = typeof measured?.group === "string" && /^[A-Za-z0-9._-]{1,128}$/.test(measured.group) ? measured.group : "";
  const partitions = Array.isArray(measured?.partitions)
    ? measured.partitions.filter((part) => Number.isInteger(part) && part >= 0 && part <= 4096).slice(0, 64)
    : [];
  return { cluster: env.name, namespace, kubeContext: env.kubeContext, kafka: env.kafka, group, partitions };
}

export function buildPlan({
  incident,
  runbooks,
  environments,
  now = new Date(),
  executionEnabled = false,
  trust = "",
  offline = true,
  measured = null,
  approvalTtlSeconds = DEFAULT_TTL_SECONDS,
  registry = null,
} = {}) {
  const problem = screenIncident(incident);
  if (problem) return stopped("untrusted-incident", { incident, incidentId: typeof incident?.id === "string" ? incident.id : "", status: incident?.status ?? "" });
  const at = clock(now);
  let envs = Array.isArray(environments) ? environments : [];
  if (offline && trust) {
    if (!TRUSTS.has(trust)) throw new Error("trust must be read-only, ask, or allow-all.");
    const cluster = typeof incident.cluster === "string" ? incident.cluster.trim() : "";
    envs = envs.map((env) => (env.name === cluster ? { ...env, trust } : env));
  }
  const target = resolveTarget(incident, envs);
  if (target.reason) return stopped(target.reason, { incident, incidentId: incident.id, status: incident.status, candidates: target.candidates });
  const hits = matchRunbooks((runbooks ?? []).filter((runbook) => runbook.pattern && runbook.problems.length === 0), incident.text);
  if (hits.length === 0) return stopped("no-match", { incident, incidentId: incident.id, status: incident.status });
  if (hits.length > 1) {
    return stopped("ambiguous-match", {
      incident,
      incidentId: incident.id,
      status: incident.status,
      candidates: hits.map((runbook) => `${runbook.name} (${runbook.source ?? "local"})`),
    });
  }
  const runbook = hits[0];
  const env = target.env;
  const liveTrust = env.trust;
  const integrationId = typeof incident.integrationId === "string" && /^[a-z0-9][a-z0-9-]{0,63}$/.test(incident.integrationId)
    ? incident.integrationId
    : "";
  const evidence = ownershipEvidence([env], at);
  const reading = measuredRecord(measured);
  const fields = viewEvidence(reading);
  const actions = (registry instanceof Map ? registry : REGISTRY).get(runbook.name) ?? [];
  const steps = actions.map((action) => annotate(action, env, envs, at, liveTrust, executionEnabled, reading));
  const preconditions = [
    `status:${incident.status}`,
    `trust:${liveTrust}`,
    `ownership:${evidence.state}`,
    `gitops:${evidence.gitopsManaged ? (evidence.gitopsController || "yes") : "no"}`,
    `execution:${executionEnabled ? "on" : "off"}`,
    ...fields.map((field) => `${field.key}:${field.state}:${field.value}`),
  ];
  return {
    stopped: "",
    candidates: [],
    incidentId: incident.id,
    integrationId,
    status: incident.status,
    source: typeof incident.source === "string" ? incident.source : "file",
    trust: liveTrust,
    executionEnabled: executionEnabled === true,
    offerApproval: liveTrust !== "read-only",
    gitops: evidence.gitopsManaged ? (evidence.gitopsController || "yes") : "no",
    ownership: evidence.state,
    match: { name: runbook.name, source: runbook.source ?? "local", title: runbook.title, revision: revisionOf(runbook) },
    target: scopeOf(env, target.namespace, reading),
    evidence: fields,
    verifiedRecovery: recoveryVerified(reading),
    approvalTtlSeconds,
    steps,
    manual: manualSteps(runbook, fields),
    preconditions,
    decisions: [],
    executed: [],
    calls: 0,
    now: at.toISOString(),
  };
}

function bindingFor(plan, kind, stepId) {
  const steps = kind === "step" ? plan.steps.filter((step) => step.id === stepId && step.argv) : plan.steps.filter((step) => step.argv);
  return {
    incidentId: plan.incidentId,
    integrationId: plan.integrationId || "",
    target: plan.target,
    runbook: { name: plan.match.name, revision: plan.match.revision },
    actions: steps.map((step) => ({ id: step.id, argv: step.argv })),
    preconditions: plan.preconditions,
    evidence: (plan.evidence ?? []).map((field) => ({ key: field.key, state: field.state, value: field.value })),
    kind,
    stepId: kind === "step" ? stepId : null,
  };
}

export function buildApproval(plan, { kind = "plan", stepId = null, decision = "confirm", now, ttlMs } = {}) {
  if (plan.stopped) throw new Error("There is no plan to approve.");
  if (kind !== "plan" && kind !== "step") throw new Error("approval kind must be plan or step.");
  if (kind === "step" && !plan.steps.some((step) => step.id === stepId)) throw new Error("The step is not in the plan.");
  const capMs = (plan.approvalTtlSeconds ?? DEFAULT_TTL_SECONDS) * 1000;
  const requested = ttlMs == null ? capMs : Number(ttlMs);
  if (!Number.isInteger(requested) || requested < 1000 || requested > capMs) {
    throw new Error("Approval lifetime exceeds the configured approvalTtlSeconds.");
  }
  const at = clock(now ?? plan.now);
  return {
    ...bindingFor(plan, kind, stepId),
    decision,
    issuedAt: at.toISOString(),
    expiresAt: new Date(at.getTime() + requested).toISOString(),
  };
}

function approvalHash(approval) {
  return sha256(canonical({
    incidentId: approval.incidentId,
    integrationId: approval.integrationId || "",
    target: approval.target,
    runbook: approval.runbook,
    actions: approval.actions,
    preconditions: approval.preconditions,
    evidence: approval.evidence,
    kind: approval.kind,
    stepId: approval.stepId ?? null,
    issuedAt: approval.issuedAt,
    expiresAt: approval.expiresAt,
    decision: approval.decision,
  }));
}

function approvalMatches(approval, expected) {
  if (!approval || typeof approval !== "object") return false;
  return canonical({
    incidentId: approval.incidentId,
    integrationId: approval.integrationId || "",
    target: approval.target,
    runbook: approval.runbook,
    actions: approval.actions,
    preconditions: approval.preconditions,
    evidence: approval.evidence,
    kind: approval.kind,
    stepId: approval.stepId ?? null,
  }) === canonical(expected);
}

function approvalPair(approval) {
  if (!approval || typeof approval !== "object") return { plan: null, step: null };
  if (approval.plan || approval.step) return { plan: approval.plan ?? null, step: approval.step ?? null };
  if (approval.kind === "step") return { plan: null, step: approval };
  return { plan: approval, step: null };
}

function lifetimeOk(approval, plan) {
  const issued = Date.parse(approval?.issuedAt ?? "");
  const expires = Date.parse(approval?.expiresAt ?? "");
  const nowMs = Date.parse(plan.now);
  const ttlSeconds = Number(plan?.approvalTtlSeconds ?? DEFAULT_TTL_SECONDS);
  const ttlMs = ttlSeconds * 1000;
  if (!Number.isFinite(ttlMs) || ttlMs <= 0) return false;
  if (!Number.isFinite(issued) || !Number.isFinite(expires) || !Number.isFinite(nowMs)) return false;
  if (expires <= issued || expires - issued > ttlMs) return false;
  // issuedAt <= now < expiry, and the expiry cannot sit past now plus the configured lifetime.
  if (issued > nowMs || expires <= nowMs || expires > nowMs + ttlMs) return false;
  return true;
}

function plainObject(value) {
  return Boolean(value) && typeof value === "object" && !Array.isArray(value);
}

function expectedBinding(plan, kind, stepId) {
  return bindingFor(plan, kind, stepId);
}

function blankState() {
  return { version: 1, incidents: Object.create(null) };
}

function bucket(state, incidentId, scope = "") {
  const key = `${incidentId}\n${scope}`;
  if (!plainObject(state.incidents)) state.incidents = Object.create(null);
  if (!Object.hasOwn(state.incidents, key)) {
    state.incidents[key] = { approvals: Object.create(null), steps: Object.create(null) };
  }
  const row = state.incidents[key];
  if (!plainObject(row.approvals)) row.approvals = Object.create(null);
  if (!plainObject(row.steps)) row.steps = Object.create(null);
  return row;
}

function presentedApprovalHashes(approval) {
  const pair = approvalPair(approval);
  const hashes = [];
  if (pair.plan && typeof pair.plan === "object") hashes.push(approvalHash(pair.plan));
  if (pair.step && typeof pair.step === "object") hashes.push(approvalHash(pair.step));
  return hashes;
}

function rowCarriesSpend(row) {
  if (!plainObject(row)) return false;
  const approvals = plainObject(row.approvals) ? Object.keys(row.approvals).length : 0;
  const steps = plainObject(row.steps) ? Object.keys(row.steps).length : 0;
  return approvals > 0 || steps > 0;
}

function stepRank(status) {
  if (status === "executed") return 3;
  if (status === "uncertain" || status === "started") return 2;
  if (status === "failed") return 1;
  return 0;
}

// executed beats uncertain and started. Those beat failed.
function stricterStep(current, incoming) {
  if (!incoming?.status) return current;
  if (!current?.status) return incoming;
  return stepRank(incoming.status) > stepRank(current.status) ? incoming : current;
}

function legacyRow(state, incidentId) {
  if (!plainObject(state?.incidents) || typeof incidentId !== "string" || !Object.hasOwn(state.incidents, incidentId)) return null;
  return state.incidents[incidentId];
}

function bindsThisTarget(candidate, plan) {
  if (!candidate || typeof candidate !== "object" || Array.isArray(candidate) || !plan) return false;
  const target = candidate.target;
  if (!target || typeof target !== "object") return false;
  return candidate.incidentId === plan.incidentId
    && (candidate.integrationId || "") === (plan.integrationId || "")
    && (target.cluster || "") === (plan.target?.cluster || "")
    && (target.namespace || "") === (plan.target?.namespace || "");
}

// A hash hit is ownership only when that approval object binds to this incident,
// integration, cluster, and namespace. Another target's approval does not.
function ownsLegacy(legacy, approval, plan) {
  if (!legacy || !plan) return false;
  const pair = approvalPair(approval);
  const candidates = [pair.plan, pair.step].filter((item) => item && typeof item === "object");
  return candidates.some((candidate) => bindsThisTarget(candidate, plan) && Object.hasOwn(legacy.approvals ?? {}, approvalHash(candidate)));
}

// Drop only the failed step. Approvals and every other step stay visible.
function legacyWithoutFailedStep(legacy, stepId) {
  if (!legacy || legacy.steps?.[stepId]?.status !== "failed") return legacy ?? null;
  const steps = Object.create(null);
  for (const [id, entry] of Object.entries(legacy.steps)) {
    if (id !== stepId) steps[id] = entry;
  }
  return { approvals: legacy.approvals ?? Object.create(null), steps };
}

function legacyBusy(state, incidentId, scope) {
  if (!plainObject(state?.incidents)) return false;
  const destination = `${incidentId}\n${scope}`;
  const prefix = `${incidentId}\n`;
  return Object.keys(state.incidents).some((key) => key.startsWith(prefix) && key !== destination && rowCarriesSpend(state.incidents[key]));
}

// Move the incident-id row onto this target only after ownership is unique.
// A refused visit never calls this. Shared step ids keep the stricter status.
function settleLegacyRecord(state, incidentId, scope) {
  const legacy = legacyRow(state, incidentId);
  if (!legacy) return;
  const destination = `${incidentId}\n${scope}`;
  if (!Object.hasOwn(state.incidents, destination)) {
    state.incidents[destination] = legacy;
  } else {
    const dest = state.incidents[destination];
    if (!plainObject(dest.approvals)) dest.approvals = Object.create(null);
    if (!plainObject(dest.steps)) dest.steps = Object.create(null);
    for (const [hash, entry] of Object.entries(legacy.approvals ?? {})) {
      if (!Object.hasOwn(dest.approvals, hash)) dest.approvals[hash] = entry;
    }
    for (const [stepId, entry] of Object.entries(legacy.steps ?? {})) {
      dest.steps[stepId] = stricterStep(dest.steps[stepId], entry);
    }
  }
  delete state.incidents[incidentId];
}

function copyMap(value, label) {
  if (value == null) return Object.create(null);
  if (!plainObject(value)) throw new Error("Runbook executor state could not be read.");
  const out = Object.create(null);
  for (const [key, entry] of Object.entries(value)) {
    if (BANNED_KEYS.has(key) || !plainObject(entry)) throw new Error(`Runbook executor state could not be read. ${label}`);
    out[key] = entry;
  }
  return out;
}

async function loadState(file, fallback) {
  if (!file) return fallback ?? blankState();
  try {
    const parsed = JSON.parse(await readFile(file, "utf8"));
    if (!plainObject(parsed) || parsed.version !== 1 || !plainObject(parsed.incidents)) {
      throw new Error("Runbook executor state could not be read.");
    }
    const incidents = Object.create(null);
    for (const [id, row] of Object.entries(parsed.incidents)) {
      if (BANNED_KEYS.has(id) || !plainObject(row)) throw new Error("Runbook executor state could not be read.");
      incidents[id] = { approvals: copyMap(row.approvals, "approvals"), steps: copyMap(row.steps, "steps") };
    }
    return { version: 1, incidents };
  } catch (error) {
    if (error?.code === "ENOENT") return fallback ?? blankState();
    if (error?.message?.startsWith("Runbook executor state could not be read.")) throw new Error("Runbook executor state could not be read.");
    throw new Error("Runbook executor state could not be read.");
  }
}

async function saveState(file, state, persist = true) {
  if (!file || persist === false) return;
  await mkdir(path.dirname(file), { recursive: true });
  const tmp = path.join(
    path.dirname(file),
    `.${path.basename(file)}.${process.pid}.${Date.now()}.${++lockSeq}.${randomBytes(4).toString("hex")}.tmp`,
  );
  const handle = await open(tmp, "wx");
  try {
    await handle.writeFile(`${JSON.stringify(state)}\n`, "utf8");
  } finally {
    await handle.close();
  }
  await rename(tmp, file);
}

async function withFileLock(file, fn) {
  if (!file) return fn();
  await mkdir(path.dirname(file), { recursive: true });
  const lock = `${file}.lock`;
  for (let attempt = 0; attempt < 80; attempt += 1) {
    try {
      const handle = await open(lock, "wx");
      try {
        return await fn();
      } finally {
        await handle.close();
        await unlink(lock).catch(() => {});
      }
    } catch (error) {
      if (error?.code !== "EEXIST") throw error;
      await new Promise((resolve) => setTimeout(resolve, 25));
    }
  }
  throw new Error("Runbook executor state is locked.");
}

function claimPath(file, incidentId, stepId, scope = "") {
  const name = `.${path.basename(file)}.${sha256(`${incidentId}\n${scope}\n${stepId}`).slice(0, 24)}.claim`;
  return path.join(path.dirname(file), name);
}

async function unlinkClaim(file, incidentId, stepId, scope = "") {
  if (!file) return;
  await unlink(claimPath(file, incidentId, stepId, scope)).catch(() => {});
}

async function claimStep(file, incidentId, stepId, scope = "") {
  if (!file) return { held: true, release: async () => {}, close: async () => {} };
  await mkdir(path.dirname(file), { recursive: true });
  const claim = claimPath(file, incidentId, stepId, scope);
  try {
    const handle = await open(claim, "wx");
    await handle.writeFile(`${process.pid}\n`);
    return {
      held: true,
      release: async () => {
        await handle.close();
        await unlink(claim).catch(() => {});
      },
      // An uncertain attempt keeps the claim file so another process cannot start the step.
      // The descriptor is closed here; the file stays until a confirmed outcome removes it.
      close: async () => {
        await handle.close().catch(() => {});
      },
    };
  } catch (error) {
    if (error?.code === "EEXIST") return { held: false, release: async () => {}, close: async () => {} };
    throw error;
  }
}

function stateKey(state, file) {
  if (file) return path.resolve(file);
  if (!state[LOCK]) state[LOCK] = `mem-${++lockSeq}-${randomBytes(4).toString("hex")}`;
  return state[LOCK];
}

function withLock(key, fn) {
  const prev = chains.get(key) ?? Promise.resolve();
  const run = prev.then(fn, fn);
  const settled = run.then(() => {}, () => {});
  chains.set(key, settled);
  return run;
}

function withTimeout(work, timeoutMs) {
  let timer;
  const timeout = new Promise((_, reject) => {
    timer = setTimeout(() => reject(Object.assign(new Error("timeout"), { code: "TIMEOUT" })), timeoutMs);
  });
  return Promise.race([Promise.resolve().then(work), timeout]).finally(() => clearTimeout(timer));
}

const STOP = new Set([
  "failed", "timeout", "uncertain", "needs-reconcile", "resolved", "read-only",
  "proposal-only", "declined", "expired", "incident-not-firing",
  "awaiting-approval", "stale-approval", "reused-approval",
  "verifier", "loop-busy", "occurrence-store-busy", "conflicting-occurrence",
]);
const GATE_REFUSALS = new Set(["read-only", "deny", "block", "redirect"]);
const FILE_FLAGS = ["config", "webhooks", "reconcile", "lock", "outbox", "audit", "dir", "examples"];
const FILE_VALUE_FLAGS = ["config", "webhooks", "execution", "state", "approval", "reconcile", "lock", "outbox", "audit", "dir", "examples"];

// parseArgs keeps "--trust=allow-all" as one key. Execute rejects that form too.
function executeClockOverride(flags) {
  if (!flags || typeof flags !== "object") return false;
  return Object.keys(flags).some((key) => key === "trust" || key === "now" || key.startsWith("trust=") || key.startsWith("now="));
}

function assertRunbookFlagValues(flags) {
  for (const name of FILE_VALUE_FLAGS) {
    if (!Object.hasOwn(flags, name) || flags[name] == null || flags[name] === true) continue;
    if (typeof flags[name] !== "string" || flags[name].trim() === "") throw new Error(`--${name} needs a file.`);
  }
  if (Object.hasOwn(flags, "incident") && flags.incident != null && flags.incident !== true) {
    if (typeof flags.incident !== "string" || flags.incident.trim() === "") {
      throw new Error("--incident needs the normalized incident file.");
    }
  }
  for (const name of ["now", "trust"]) {
    if (!Object.hasOwn(flags, name) || flags[name] == null || flags[name] === true) continue;
    if (typeof flags[name] !== "string" || flags[name].trim() === "") throw new Error(`--${name} needs a value.`);
  }
}

// A bare file flag is reported before the clock message. The clock message
// comes before an equals-form rejection, so --trust= and --now= on execute
// keep that clock message. Every other key that contains "=" is rejected,
// including a second form of a flag that was already set. The next word is
// not consumed as a value.
export function prepareRunbookFlags(flags, mode) {
  const source = flags && typeof flags === "object" ? flags : {};
  for (const name of FILE_FLAGS) {
    if (source[name] === true) throw new Error(`--${name} needs a file.`);
  }
  if (mode === "execute" && executeClockOverride(source)) {
    throw new Error("execute reads the environment trust and the clock. --trust and --now are not accepted.");
  }
  for (const key of Object.keys(source)) {
    if (key.includes("=")) throw new Error(`An equals form is not accepted: --${key}`);
  }
  assertRunbookFlagValues(source);
  return source;
}

function scopeText(plan) {
  return `${plan.integrationId || ""}\n${plan.target?.cluster || ""}\n${plan.target?.namespace || ""}`;
}

function auditIncidentId(incidentId) {
  if (typeof incidentId !== "string" || incidentId.length === 0) return undefined;
  if (AUDIT_INCIDENT_ID.test(incidentId) && !looksOpaque(incidentId)) return incidentId;
  const chunks = sha256(incidentId).slice(0, 40).match(/.{1,8}/g) ?? [];
  const derived = `inc_${chunks.join("_")}`;
  if (AUDIT_INCIDENT_ID.test(derived) && !looksOpaque(derived)) return derived;
  return undefined;
}

function ownershipWord(plan) {
  return plan?.ownership === "fresh" || plan?.ownership === "stale" || plan?.ownership === "missing" ? plan.ownership : undefined;
}

function reviewFromReply(reply) {
  const verdict = verdictOf(reply?.envelope);
  return {
    checked: true,
    sent: reply?.sent === true,
    verdict: verdict.verdict,
    codes: verdict.codes,
    rules: verdict.rules,
    claimStatus: verdict.claimStatus,
    failureMode: verdict.failureMode,
    envelope: reply?.envelope,
  };
}

const MAX_SYMLINK_HOPS = 8;

// Walk each path component. A symlink, including a dangling one, is read with
// readlink and the walk starts again so ancestor links such as /var are the
// same on both sides. Hop count is bounded. The walk follows those ancestors
// and does not reject them.
async function canonicalPath(file, hops = 0) {
  if (hops > MAX_SYMLINK_HOPS) throw new Error("The state path has too many symlinks.");
  const absolute = path.resolve(file);
  const root = path.parse(absolute).root;
  const segments = absolute.slice(root.length).split(path.sep).filter(Boolean);
  let current = root;
  for (let index = 0; index < segments.length; index += 1) {
    current = path.join(current, segments[index]);
    let stat;
    try {
      stat = await lstat(current);
    } catch (error) {
      if (error?.code === "ENOENT") return path.join(current, ...segments.slice(index + 1));
      throw error;
    }
    if (!stat.isSymbolicLink()) continue;
    const target = path.resolve(path.dirname(current), await readlink(current));
    const rest = segments.slice(index + 1);
    return canonicalPath(rest.length ? path.join(target, ...rest) : target, hops + 1);
  }
  return current;
}

function pathBoundary(file) {
  const absolute = path.resolve(file);
  const candidates = [
    path.resolve(process.cwd()),
    path.resolve(tmpdir()),
    "/tmp",
    "/private/tmp",
    "/var/folders",
    "/private/var/folders",
  ];
  let best = "";
  for (const candidate of candidates) {
    const rel = path.relative(candidate, absolute);
    if (rel.startsWith("..") || path.isAbsolute(rel)) continue;
    if (candidate.length > best.length) best = candidate;
  }
  return best || path.parse(absolute).root;
}

// Walk only below the workspace or the temp root. /tmp and /var are symlinks
// on macOS and stay above that root, so they are not a refusal. The first
// missing segment ends the walk.
async function assertNotSymlink(file) {
  const absolute = path.resolve(file);
  const boundary = pathBoundary(absolute);
  const rel = path.relative(boundary, absolute);
  if (!rel || rel.startsWith("..") || path.isAbsolute(rel)) return;
  let current = boundary;
  for (const segment of rel.split(path.sep).filter(Boolean)) {
    current = path.join(current, segment);
    let stat;
    try {
      stat = await lstat(current);
    } catch (error) {
      if (error?.code === "ENOENT") return;
      throw error;
    }
    if (stat.isSymbolicLink()) throw new Error("Execute does not write through a symlink.");
  }
}

function decideApproval(approval, plan, record, kind, stepId, seen, legacy) {
  if (!approval || typeof approval !== "object" || Array.isArray(approval)) return { call: false, reason: "awaiting-approval" };
  if (approval.decision !== "confirm") {
    if (approval.decision === "decline") return { call: false, reason: "declined" };
    return { call: false, reason: "awaiting-approval" };
  }
  if (!lifetimeOk(approval, plan)) return { call: false, reason: "expired" };
  if (approval.kind !== kind || (kind === "step" && approval.stepId !== stepId)) {
    return { call: false, reason: "stale-approval" };
  }
  const expected = expectedBinding(plan, kind, kind === "step" ? stepId : null);
  if (!approvalMatches(approval, expected)) return { call: false, reason: "stale-approval" };
  const hash = approvalHash(approval);
  const spent = Object.hasOwn(record.approvals, hash) || Boolean(legacy && Object.hasOwn(legacy.approvals ?? {}, hash));
  // A hash used earlier in this same run still covers the later confirm steps. A later run does not.
  if (spent && !(seen && seen.has(hash))) return { call: false, reason: "reused-approval" };
  return { call: true, reason: kind === "step" ? "step-approved" : "plan-approved", hash };
}

function authorize(step, plan, approval, record, seen, legacy) {
  if (plan.trust === "read-only") return { call: false, reason: "read-only" };
  if (plan.status !== "firing") {
    return { call: false, reason: plan.status === "resolved" ? "resolved" : "incident-not-firing" };
  }
  if (step.disposition === "block" || step.disposition === "deny" || step.disposition === "redirect") {
    return { call: false, reason: step.disposition };
  }
  if (!step.enabled) return { call: false, reason: "disabled" };
  if (step.lagForbidden) return { call: false, reason: "disabled" };
  if (!plan.executionEnabled) return { call: false, reason: "proposal-only" };
  const prior = stricterStep(record.steps[step.id], legacy?.steps?.[step.id]);
  if (prior?.status === "executed") return { call: false, reason: "duplicate" };
  if (prior?.status === "started" || prior?.status === "uncertain") return { call: false, reason: "uncertain" };
  if (prior) return { call: false, reason: "reconcile" };
  if (step.disposition === "auto" && step.runs) return { call: true, reason: "auto" };
  if (step.disposition !== "confirm" && step.disposition !== "approve-step") {
    return { call: false, reason: step.disposition === "manual" && !step.enabled ? "disabled" : "manual" };
  }
  const pair = approvalPair(approval);
  if (step.destructive || step.disposition === "approve-step") {
    const planDecision = decideApproval(pair.plan, plan, record, "plan", null, seen, legacy);
    if (!planDecision.call) return planDecision;
    const stepDecision = decideApproval(pair.step, plan, record, "step", step.id, seen, legacy);
    if (!stepDecision.call) return stepDecision;
    return { call: true, reason: "step-approved", hash: stepDecision.hash, hashes: [planDecision.hash, stepDecision.hash] };
  }
  return decideApproval(pair.plan, plan, record, "plan", null, seen, legacy);
}

async function reconcilePrior(reconcile, step) {
  try {
    const result = await reconcile(step);
    if (!result || result.known !== true) return { proceed: false, reason: "uncertain" };
    if (result.applied === true) return { proceed: false, reason: "already-applied", mark: "executed" };
    if (result.applied === false) return { proceed: true, reason: "reconciled" };
    return { proceed: false, reason: "uncertain" };
  } catch {
    return { proceed: false, reason: "uncertain" };
  }
}

export async function replayIncident({
  incident,
  runbooks,
  environments,
  executionEnabled = false,
  trust = "",
  approval = null,
  executor = null,
  now = new Date(),
  state = null,
  stateFile = null,
  timeoutMs = DEFAULT_TIMEOUT_MS,
  reconcile = null,
  execute = true,
  offline = true,
  measured = null,
  approvalTtlSeconds = DEFAULT_TTL_SECONDS,
  // A test can pass its own action map. The CLI never does, so an incident cannot register a command.
  registry = null,
  persist = true,
  lockFile = null,
  auditDir = null,
  // Execute passes a callback that re-reads disk state. Library callers omit
  // it and keep the objects they passed in.
  reload = null,
  // Execute also passes a function that runs its argument under the lock of the
  // occurrence store.
  storeLocked = null,
  verifier = null,
} = {}) {
  const liveNow = offline ? now : new Date();
  const liveTrust = offline ? trust : "";
  const planArgs = {
    incident, runbooks, environments, executionEnabled, trust: liveTrust, offline, measured, approvalTtlSeconds, registry,
  };
  const plan = buildPlan({ ...planArgs, now: liveNow });
  if (plan.stopped || !execute) return plan;
  const memory = state ?? blankState();
  const key = stateKey(memory, stateFile);
  const seenApprovals = new Set();
  let liveEnvironments = environments;
  const freshPlan = () => buildPlan({ ...planArgs, environments: liveEnvironments, now: offline ? now : new Date() });
  const auditLive = async (checked, step, { operator, review, finalVerdict }) => {
    if (offline || !auditDir) return;
    const gateAction = GATE_WORDS.has(step?.gate?.action) ? step.gate.action : "deny";
    const verdict = GATE_WORDS.has(finalVerdict) ? finalVerdict : "block";
    await recordAudit(auditDir, {
      event: "gate",
      source: "cli",
      tool: "gate",
      requestKind: "command",
      requestHash: hashRequest({ incidentId: checked.incidentId, argv: step?.argv }),
      incidentId: auditIncidentId(checked.incidentId),
      environment: checked.target?.cluster ? [checked.target.cluster] : [],
      environmentMatched: Boolean(checked.target?.cluster),
      gate: {
        action: gateAction,
        actionClass: step?.gate?.actionClass || "read",
        trust: checked.trust,
        ownership: ownershipWord(checked),
        redirectInvariant: step?.gate?.invariant || undefined,
      },
      verifier: review ? reviewFields(review) : { called: false, reviewed: false },
      finalVerdict: verdict,
      operator,
    }, new Date());
  };
  await withLock(key, async () => {
    let stop = false;
    for (const step of plan.steps) {
      if (stop) break;
      let job = null;
      let loopLock = null;
      // A rehearsal does not create a lock or a claim. Live execute takes the
      // loop lock before the claim, and a busy lock records nothing.
      const durable = persist === false ? null : stateFile;
      try {
        await withFileLock(durable, async () => {
          const loaded = await loadState(stateFile, memory);
          if (typeof reload === "function") {
            const refreshed = await reload();
            if (!refreshed?.incident || !Array.isArray(refreshed.environments)) {
              plan.decisions.push({ stepId: step.id, reason: refreshed?.refusal ?? "incident-not-firing" });
              stop = true;
              if (!Object.hasOwn(loaded.incidents ?? {}, plan.incidentId)) await saveState(stateFile, loaded, persist);
              return;
            }
            planArgs.incident = refreshed.incident;
            planArgs.environments = refreshed.environments;
            planArgs.executionEnabled = refreshed.executionEnabled === true;
            if (Number.isFinite(refreshed.approvalTtlSeconds)) planArgs.approvalTtlSeconds = refreshed.approvalTtlSeconds;
            if (Array.isArray(refreshed.runbooks)) planArgs.runbooks = refreshed.runbooks;
            liveEnvironments = refreshed.environments;
          }
          let checked = freshPlan();
          let freshStep = checked.steps.find((item) => item.id === step.id) ?? step;
          let scope = scopeText(checked);
          const destinationOf = () => `${checked.incidentId}\n${scope}`;
          const createdKeys = new Set();
          if (!Object.hasOwn(loaded.incidents, destinationOf())) createdKeys.add(destinationOf());
          let record = bucket(loaded, checked.incidentId, scope);
          const legacyPresent = () => Object.hasOwn(loaded.incidents, checked.incidentId);
          const dropEmptyCreated = () => {
            for (const key of createdKeys) {
              if (!rowCarriesSpend(loaded.incidents[key])) delete loaded.incidents[key];
            }
          };
          // The row moves only for a real run or a reconcile that rewrites a step,
          // and only when the presented approval binds to this target.
          const claimOwnerNow = () => {
            const row = legacyRow(loaded, checked.incidentId);
            const clusterName = String(scope).split("\n")[1] ?? "";
            if (!ownsLegacy(row, approval, checked) || !clusterName) return false;
            return !legacyBusy(loaded, checked.incidentId, scope);
          };
          const recordChanged = (reason) => reason === "already-applied" || reason === "failed";
          const refusalOf = (checkedPlan, stepPlan) => {
            if (checkedPlan.stopped) return checkedPlan.stopped;
            if (checkedPlan.status !== "firing") return checkedPlan.status === "resolved" ? "resolved" : "incident-not-firing";
            if (checkedPlan.trust === "read-only") return "read-only";
            if (checkedPlan.trust !== plan.trust || checkedPlan.ownership !== plan.ownership) return "stale-approval";
            if (canonical(checkedPlan.preconditions) !== canonical(plan.preconditions) || canonical(checkedPlan.target) !== canonical(plan.target)) {
              return "stale-approval";
            }
            if (checkedPlan.match?.revision !== plan.match?.revision) return "stale-approval";
            if (stepPlan.argv && stepPlan.enabled) {
              const liveGate = enforceArgv(stepPlan.argv, liveEnvironments, { now: clock(checkedPlan.now) });
              const recorded = stepPlan.gate ?? {};
              if (liveGate.action !== recorded.action || (liveGate.actionClass ?? "") !== (recorded.actionClass ?? "")) {
                return "stale-approval";
              }
            }
            if (stepPlan.enabled && (stepPlan.disposition === "confirm" || stepPlan.disposition === "approve-step")) {
              const pair = approvalPair(approval);
              if (pair.plan && !lifetimeOk(pair.plan, checkedPlan)) return "expired";
              if (pair.step && stepPlan.disposition === "approve-step" && !lifetimeOk(pair.step, checkedPlan)) return "expired";
            }
            return "";
          };
          const stopFor = async (reason, checkedPlan, stepPlan) => {
            if (loopLock) {
              await loopLock.release();
              loopLock = null;
            }
            if (!checkedPlan.stopped && checkedPlan.status) plan.status = checkedPlan.status;
            if (!checkedPlan.stopped && checkedPlan.trust) plan.trust = checkedPlan.trust;
            if (!checkedPlan.stopped && checkedPlan.ownership) plan.ownership = checkedPlan.ownership;
            plan.decisions.push({ stepId: step.id, reason });
            stop = true;
            if (GATE_REFUSALS.has(reason)) {
              await auditLive(checkedPlan, stepPlan, {
                operator: "not-asked",
                review: null,
                finalVerdict: reason === "read-only" ? "deny" : reason,
              });
            }
            if (legacyPresent()) {
              dropEmptyCreated();
              return;
            }
            await saveState(stateFile, loaded, persist);
          };
          const finishDecision = async (reason, checkedPlan, stepPlan) => {
            plan.decisions.push({ stepId: step.id, reason });
            if (STOP.has(reason)) stop = true;
            if (GATE_REFUSALS.has(reason)) {
              await auditLive(checkedPlan, stepPlan, {
                operator: "not-asked",
                review: null,
                finalVerdict: reason === "read-only" ? "deny" : reason,
              });
            }
            if (legacyPresent() && !recordChanged(reason)) {
              dropEmptyCreated();
              return;
            }
            if (recordChanged(reason) && legacyPresent() && claimOwnerNow()) {
              settleLegacyRecord(loaded, checked.incidentId, scope);
              record = loaded.incidents[destinationOf()];
            }
            await saveState(stateFile, loaded, persist);
          };
          const blocked = refusalOf(checked, freshStep);
          if (blocked) {
            await stopFor(blocked, checked, freshStep);
            return;
          }
          const legacyNow = legacyRow(loaded, checked.incidentId);
          let omitFailedLegacy = false;
          if (ownsLegacy(legacyNow, approval, checked) && !claimOwnerNow()) {
            dropEmptyCreated();
            throw new Error("The executor state is an older incident record and its target is not one binding.");
          }
          let decision = authorize(freshStep, checked, approval, record, seenApprovals, legacyNow);
          if (decision.reason === "uncertain" && typeof reconcile === "function") {
            const priorStatus = record.steps[step.id]?.status;
            if (priorStatus === "uncertain" || priorStatus === "started") {
              const judged = await reconcilePrior(reconcile, step);
              if (priorStatus === "uncertain" && judged.mark === "executed") {
                record.steps[step.id] = { status: "executed", at: plan.now };
                decision = { call: false, reason: "already-applied" };
                await unlinkClaim(durable, checked.incidentId, step.id, scope);
              } else if (judged.proceed === true) {
                record.steps[step.id] = { status: "failed", at: plan.now };
                decision = { call: false, reason: "failed" };
                await unlinkClaim(durable, checked.incidentId, step.id, scope);
              } else if (judged.mark === "executed") {
                record.steps[step.id] = { status: "executed", at: plan.now };
                decision = { call: false, reason: "already-applied" };
                await unlinkClaim(durable, checked.incidentId, step.id, scope);
              }
            }
          }
          if (decision.reason === "reconcile") {
            if (typeof reconcile !== "function") decision = { call: false, reason: "needs-reconcile" };
            else {
              const judged = await reconcilePrior(reconcile, step);
              if (!judged.proceed) {
                if (judged.mark) record.steps[step.id] = { status: judged.mark, at: plan.now };
                decision = { call: false, reason: judged.reason };
                if (judged.mark) await unlinkClaim(durable, checked.incidentId, step.id, scope);
              } else if (record.steps[step.id]?.status === "uncertain" || record.steps[step.id]?.status === "started") {
                decision = { call: false, reason: "uncertain" };
              } else if (stepRank(legacyNow?.steps?.[step.id]?.status) > stepRank("failed")) {
                const legacyStatus = legacyNow.steps[step.id].status;
                decision = { call: false, reason: legacyStatus === "executed" ? "duplicate" : "uncertain" };
              } else {
                delete record.steps[step.id];
                omitFailedLegacy = true;
                decision = authorize(freshStep, checked, approval, record, seenApprovals, legacyWithoutFailedStep(legacyNow, step.id));
              }
            }
          }
          if (!decision.call) {
            await finishDecision(decision.reason, checked, freshStep);
            return;
          }
          let review = null;
          if (!offline) {
            const reply = await callVerifier("check_command", {
              command: freshStep.argv,
              gate_context: "tool-execution",
            }, verifier ?? {});
            review = reviewFromReply(reply);
            if (!permitsExecution(reply.envelope)) {
              plan.decisions.push({ stepId: step.id, reason: "verifier" });
              stop = true;
              await auditLive(checked, freshStep, { operator: "not-asked", review, finalVerdict: "block" });
              if (legacyPresent()) dropEmptyCreated();
              else await saveState(stateFile, loaded, persist);
              return;
            }
          }
          if (!offline && lockFile) {
            try {
              loopLock = await acquireLoopLock(lockFile, { owner: "runbooks", environment: checked.target?.cluster || "" });
            } catch (error) {
              if (error instanceof LoopBusyError || error?.name === "LoopBusyError") {
                plan.decisions.push({ stepId: step.id, reason: "loop-busy" });
                stop = true;
                if (legacyPresent()) dropEmptyCreated();
                else await saveState(stateFile, loaded, persist);
                return;
              }
              throw error;
            }
          }
          // The verifier await sits between the first authorization and this
          // point. Read the occurrence, the trust, and the approval clock again
          // before a claim, a burned approval, or a started step. Execute does that
          // and the claim under the lock of the occurrence store, so a conflict or a
          // resolution is either seen here or stored after the claim. The step itself
          // runs after the store lock and the state lock are free.
          const claimNow = async (storeLock) => {
            if (!offline) {
              if (typeof reload === "function") {
                const again = await reload();
                if (!again?.incident || !Array.isArray(again.environments)) {
                  if (loopLock) {
                    await loopLock.release();
                    loopLock = null;
                  }
                  plan.decisions.push({ stepId: step.id, reason: again?.refusal ?? "incident-not-firing" });
                  stop = true;
                  if (legacyPresent()) dropEmptyCreated();
                  else await saveState(stateFile, loaded, persist);
                  return;
                }
                planArgs.incident = again.incident;
                planArgs.environments = again.environments;
                planArgs.executionEnabled = again.executionEnabled === true;
                if (Number.isFinite(again.approvalTtlSeconds)) planArgs.approvalTtlSeconds = again.approvalTtlSeconds;
                if (Array.isArray(again.runbooks)) planArgs.runbooks = again.runbooks;
                liveEnvironments = again.environments;
              }
              checked = freshPlan();
              freshStep = checked.steps.find((item) => item.id === step.id) ?? freshStep;
              const late = refusalOf(checked, freshStep);
              if (late) {
                await stopFor(late, checked, freshStep);
                return;
              }
              scope = scopeText(checked);
              if (!Object.hasOwn(loaded.incidents, destinationOf())) createdKeys.add(destinationOf());
              record = bucket(loaded, checked.incidentId, scope);
              const lateRow = legacyRow(loaded, checked.incidentId);
              const lateLegacy = omitFailedLegacy ? legacyWithoutFailedStep(lateRow, step.id) : lateRow;
              if (ownsLegacy(lateLegacy, approval, checked) && !claimOwnerNow()) {
                dropEmptyCreated();
                throw new Error("The executor state is an older incident record and its target is not one binding.");
              }
              decision = authorize(freshStep, checked, approval, record, seenApprovals, lateLegacy);
              if (!decision.call) {
                if (loopLock) {
                  await loopLock.release();
                  loopLock = null;
                }
                await finishDecision(decision.reason, checked, freshStep);
                return;
              }
            }
            if (storeLock && !await storeLock.held()) throw new Error("The occurrence store lock was lost before the claim. Nothing ran.");
            const claim = await claimStep(durable, checked.incidentId, step.id, scope);
            if (!claim.held) {
              if (loopLock) {
                await loopLock.release();
                loopLock = null;
              }
              plan.decisions.push({ stepId: step.id, reason: "uncertain" });
              stop = true;
              if (legacyPresent()) dropEmptyCreated();
              else await saveState(stateFile, loaded, persist);
              return;
            }
            if (claimOwnerNow() && legacyPresent()) {
              settleLegacyRecord(loaded, checked.incidentId, scope);
              record = loaded.incidents[destinationOf()];
            }
            const hashes = decision.hashes ?? (decision.hash ? [decision.hash] : []);
            for (const hash of hashes) {
              record.approvals[hash] = { usedAt: plan.now, decision: "confirm" };
              seenApprovals.add(hash);
            }
            record.steps[step.id] = { status: "started", at: plan.now };
            await saveState(stateFile, loaded, persist);
            job = {
              claim,
              freshStep,
              checked,
              review,
              operator: decision.reason === "auto" ? "not-asked" : "approved",
              scope,
              incidentId: checked.incidentId,
            };
          };
          try {
            await (typeof storeLocked === "function" ? storeLocked(claimNow) : claimNow(null));
          } catch (error) {
            if (!(error instanceof FileLockTimeoutError)) throw error;
            if (loopLock) {
              await loopLock.release();
              loopLock = null;
            }
            plan.decisions.push({ stepId: step.id, reason: "occurrence-store-busy" });
            stop = true;
            if (legacyPresent()) dropEmptyCreated();
            else await saveState(stateFile, loaded, persist);
          }
        });
        if (!job) continue;
        let outcome;
        try {
          outcome = await withTimeout(() => executor(job.freshStep, timeoutMs), timeoutMs);
        } catch (error) {
          outcome = {
            ok: false,
            uncertain: error?.code === "TIMEOUT",
            reason: error?.code === "TIMEOUT" ? "timeout" : "failed",
          };
        }
        const gateAction = GATE_WORDS.has(job.freshStep.gate?.action) ? job.freshStep.gate.action : "deny";
        await auditLive(job.checked, job.freshStep, { operator: job.operator, review: job.review, finalVerdict: gateAction });
        const uncertain = !(outcome?.ok === true && outcome.uncertain !== true)
          && (outcome?.uncertain === true || outcome?.reason === "timeout");
        await withFileLock(durable, async () => {
          const loaded = await loadState(stateFile, memory);
          const record = bucket(loaded, job.incidentId, job.scope);
          if (outcome?.ok === true && outcome.uncertain !== true) {
            record.steps[step.id] = { status: "executed", at: plan.now };
            plan.executed.push({ stepId: step.id, argv: job.freshStep.argv });
            plan.calls += 1;
            plan.decisions.push({ stepId: step.id, reason: "executed" });
            await saveState(stateFile, loaded, persist);
            await job.claim.release();
            return;
          }
          record.steps[step.id] = { status: uncertain ? "uncertain" : "failed", at: plan.now };
          plan.calls += 1;
          plan.decisions.push({ stepId: step.id, reason: uncertain ? "timeout" : "failed" });
          await saveState(stateFile, loaded, persist);
          if (uncertain) await job.claim.close();
          else await job.claim.release();
          stop = true;
        });
      } finally {
        if (loopLock) await loopLock.release();
      }
    }
    if (state && (persist !== false || !stateFile)) {
      const loaded = await loadState(stateFile, memory);
      if (state !== loaded) {
        state.version = loaded.version;
        state.incidents = loaded.incidents;
      }
    }
  });
  return plan;
}

function expiryLines(approval) {
  if (!approval || typeof approval !== "object") return [];
  if (typeof approval.expiresAt === "string") return [`Approval expiry: ${approval.expiresAt}`];
  const lines = [];
  if (typeof approval.plan?.expiresAt === "string") lines.push(`Plan approval expiry: ${approval.plan.expiresAt}`);
  if (typeof approval.step?.expiresAt === "string") lines.push(`Step approval expiry: ${approval.step.expiresAt}`);
  return lines;
}

export function formatReport(plan, { mode = "preview", offline = false, approval = null } = {}) {
  const lines = [
    "Runbook executor",
    `Mode: ${mode}`,
    `Incident: ${plan.incidentId || "(none)"}`,
    `Status: ${plan.status || "(none)"}`,
  ];
  if (plan.stopped) {
    lines.push(`Stopped: ${plan.stopped}`);
    if (plan.candidates.length) {
      lines.push("Candidates:");
      for (const candidate of plan.candidates) lines.push(`- ${candidate}`);
    }
    lines.push("Executed: 0");
    if (offline) lines.push("Offline replay: no cluster command was started.");
    return `${lines.join("\n")}\n`;
  }
  lines.push(
    `Target: ${plan.target.cluster} namespace ${plan.target.namespace} context ${plan.target.kubeContext} kafka ${plan.target.kafka}`,
    `Group: ${plan.target.group || "(not measured)"}`,
    `Partitions: ${plan.target.partitions?.length ? plan.target.partitions.join(",") : "(not measured)"}`,
    `Trust: ${plan.trust}`,
    `Execution: ${plan.executionEnabled ? "on" : "off"}`,
    `GitOps: ${plan.gitops}`,
    `Ownership: ${plan.ownership}`,
    `Match: ${plan.match.name} (${plan.match.source}) revision ${plan.match.revision}`,
    ...expiryLines(approval),
    "Match reason: one local runbook pattern matched the incident line.",
    `Approval: ${plan.offerApproval ? "required before any step that is not an enabled allow-all read" : "not offered"}`,
    "",
    "Preconditions",
  );
  for (const item of plan.preconditions) lines.push(`- ${item}`);
  lines.push(
    "",
    "Evidence",
  );
  for (const field of plan.evidence) {
    if (EVIDENCE_FIELDS.some(([key]) => key === field.key)) lines.push(`- ${field.label}: ${field.state === "missing" ? "missing" : field.value}`);
  }
  lines.push("", "Recovery");
  for (const field of plan.evidence) {
    if (RECOVERY_FIELDS.some(([key]) => key === field.key)) lines.push(`- ${field.label}: ${field.state === "missing" ? "missing" : field.value}`);
  }
  lines.push(`Verified recovery: ${plan.verifiedRecovery ? "yes" : "no"}`, "", "Steps");
  plan.steps.forEach((step, index) => {
    const redirect = step.gate.invariant ? ` ${step.gate.invariant}` : "";
    lines.push(`${index + 1}. ${step.id} ${step.disposition} gate ${step.gate.action}${redirect}`);
    lines.push(`   arguments: ${step.argv ? step.argv.join(" ") : "(none)"}`);
    lines.push(`   effect: ${step.effect}`);
    lines.push(`   risk: ${step.risk}`);
    lines.push(`   recovery: ${step.recovery}`);
    lines.push(`   note: ${step.note}`);
  });
  lines.push("", "Manual steps");
  for (const step of plan.manual) lines.push(`${step.n}. ${step.text}`);
  if (plan.decisions.length) {
    lines.push("", "Decisions");
    for (const decision of plan.decisions) lines.push(`- ${decision.stepId} ${decision.reason}`);
    if (plan.decisions.some((decision) => decision.reason === "conflicting-occurrence")) lines.push(CONFLICT_NOTE);
  }
  lines.push("", `Executed: ${plan.calls}`);
  if (mode === "preview") lines.push("Preview runs nothing.");
  if (offline) lines.push("Offline replay: no cluster command was started.");
  return `${lines.join("\n")}\n`;
}

export function processExecutor(execImpl = execFileAsync) {
  return async (step, timeoutMs = DEFAULT_TIMEOUT_MS) => {
    const argv = step.argv;
    if (!argv || !PROGRAM.test(argv[0])) return { ok: false, reason: "unregistered-program" };
    try {
      const { stdout } = await execImpl(argv[0], argv.slice(1), { timeout: timeoutMs, windowsHide: true, maxBuffer: 1024 * 1024 });
      if (!String(stdout ?? "").trim()) return { ok: false, uncertain: true, reason: "empty-output" };
      return { ok: true };
    } catch (error) {
      const uncertain = error?.killed === true || error?.code === "ETIMEDOUT";
      return { ok: false, uncertain, reason: uncertain ? "timeout" : "failed" };
    }
  };
}

function recordingExecutor(sink) {
  return async (step) => {
    sink.push(step.argv);
    return { ok: true };
  };
}

function incidentFromRow(incident, row) {
  const status = row.providerStatus === "unacknowledged" ? "firing" : row.providerStatus;
  return {
    id: incident.id,
    status,
    text: typeof incident.text === "string" ? incident.text : "",
    cluster: row.cluster,
    namespace: row.namespace,
    source: row.provider,
    integrationId: row.integrationId,
  };
}

async function selectOccurrence(webhookFile, incident) {
  if (!incident || typeof incident.id !== "string") return null;
  const unbound = await trustedOccurrence(webhookFile, incident.id);
  if (unbound) return unbound;
  const binding = {};
  if (typeof incident.integrationId === "string" && incident.integrationId) binding.integrationId = incident.integrationId;
  if (typeof incident.cluster === "string" && incident.cluster) binding.cluster = incident.cluster;
  if (typeof incident.namespace === "string" && incident.namespace) binding.namespace = incident.namespace;
  if (!binding.integrationId && !binding.cluster && !binding.namespace) return null;
  return trustedOccurrence(webhookFile, incident.id, binding);
}

async function readIncident(file) {
  let parsed;
  try {
    parsed = JSON.parse(await readFile(file, "utf8"));
  } catch (error) {
    if (error?.code === "ENOENT") throw new Error("The incident file was not found.");
    throw new Error("The incident file is not valid JSON.");
  }
  return parsed;
}

export async function runRunbookExecutorCommand({ positionals, flags, stdout, stderr, loadClusters, loadRunbooksImpl = loadRunbooks, execImpl }) {
  const mode = positionals[0];
  if (!["preview", "replay", "execute"].includes(mode) || positionals.length > 1) {
    throw new Error("runbooks takes preview, replay, or execute, and no other words.");
  }
  flags = prepareRunbookFlags(flags, mode);
  for (const name of FILE_FLAGS) {
    if (flags[name] === true) throw new Error(`--${name} needs a file.`);
  }
  if (flags.execution === true) throw new Error("--execution needs a file.");
  if (flags.approval === true) throw new Error("--approval needs a file.");
  if (flags.state === true) throw new Error("--state needs a file.");
  if (flags.now === true) throw new Error("--now needs a value.");
  if (typeof flags.incident !== "string" || !flags.incident) throw new Error("--incident needs the normalized incident file.");
  if (flags.trust != null && flags.trust !== true && !TRUSTS.has(flags.trust)) throw new Error("--trust must be read-only, ask, or allow-all.");
  if (flags.trust === true) throw new Error("--trust needs read-only, ask, or allow-all.");
  if (mode === "execute") {
    await assertNotSymlink(path.resolve(".state"));
    await assertNotSymlink(path.resolve(".state", "runbook-executor.json"));
    if (typeof flags.state === "string") await assertNotSymlink(path.resolve(flags.state));
  }
  const incident = await readIncident(flags.incident);
  const configDefault = mode === "execute" ? "config/clusters.json" : "config/clusters.example.json";
  const configPath = typeof flags.config === "string" ? flags.config : path.resolve(configDefault);
  const clusters = await loadClusters(configPath);
  const environments = listEnvironments(clusters);
  const executionPath = typeof flags.execution === "string"
    ? flags.execution
    : (mode === "execute" ? path.resolve("config/runbook-execution.json") : "");
  const execution = await loadExecutionConfig(executionPath);
  const folders = [
    { dir: typeof flags.dir === "string" ? flags.dir : path.resolve("runbooks"), source: "own" },
    { dir: typeof flags.examples === "string" ? flags.examples : path.resolve("examples/runbooks"), source: "example" },
  ];
  const runbooks = await loadRunbooksImpl(folders);
  const offline = mode !== "execute";
  const now = offline && typeof flags.now === "string" ? flags.now : new Date();
  let approval = null;
  if (typeof flags.approval === "string") {
    approval = JSON.parse(await readFile(flags.approval, "utf8"));
  }
  let reconcile = null;
  if (mode === "execute" && typeof flags.reconcile === "string") {
    const parsed = JSON.parse(await readFile(flags.reconcile, "utf8"));
    if (!parsed || typeof parsed !== "object" || parsed.known !== true || typeof parsed.applied !== "boolean") {
      throw new Error("--reconcile must be JSON with known true and applied true or false.");
    }
    reconcile = async () => ({ known: true, applied: parsed.applied === true });
  }
  let current = incident;
  let reload = null;
  let storeLocked = null;
  const webhookFile = typeof flags.webhooks === "string" ? flags.webhooks : path.resolve(".state/webhooks.json");
  if (mode === "execute") {
    const screened = screenIncident(incident);
    if (screened) throw new Error(screened);
  }
  // Preview and replay need no store, so a default one that cannot be read is no
  // reason to stop them. Execute reads it again below and fails.
  const conflict = typeof incident?.id === "string" && await conflictingOccurrence(webhookFile, incident).catch((error) => {
    if (typeof flags.webhooks === "string") throw error;
    if (offline) stderr("Warning: the default occurrence store could not be read, so the check for a conflicting occurrence was not done.\n");
    return false;
  });
  if (conflict) throw new Error(`The incident is conflicting and was refused. ${CONFLICT_NOTE}`);
  if (mode === "execute") {
    const row = await selectOccurrence(webhookFile, incident);
    if (!row) throw new Error("The incident is not a recorded webhook occurrence.");
    const status = row.providerStatus === "unacknowledged" ? "firing" : row.providerStatus;
    if (!STATUSES.has(status)) throw new Error("The recorded provider status cannot be executed.");
    current = incidentFromRow(incident, row);
    const selected = {
      integrationId: row.integrationId,
      cluster: row.cluster,
      namespace: row.namespace,
    };
    storeLocked = (fn) => withOccurrenceLock(webhookFile, fn, { timeoutMs: STORE_LOCK_WAIT_MS });
    reload = async () => {
      let raw;
      try {
        raw = await readIncident(flags.incident);
      } catch {
        return null;
      }
      if (screenIncident(raw)) return null;
      if (raw.id !== incident.id) return null;
      const freshClusters = await loadClusters(configPath);
      const freshEnvironments = listEnvironments(freshClusters);
      const freshExecution = await loadExecutionConfig(executionPath);
      const freshRunbooks = await loadRunbooksImpl(folders);
      const live = await trustedOccurrence(webhookFile, incident.id, selected);
      if (!live) return await conflictingOccurrence(webhookFile, { id: incident.id, ...selected }) ? { refusal: "conflicting-occurrence" } : null;
      const liveStatus = live.providerStatus === "unacknowledged" ? "firing" : live.providerStatus;
      if (!STATUSES.has(liveStatus)) return null;
      return {
        incident: incidentFromRow(raw, live),
        environments: freshEnvironments,
        executionEnabled: executionEnabledFor(freshExecution, live.cluster),
        approvalTtlSeconds: freshExecution.approvalTtlSeconds,
        runbooks: freshRunbooks,
      };
    };
  }
  const trusts = offline && mode === "replay" && !flags.trust ? ["read-only", "ask", "allow-all"] : [offline ? (flags.trust || "") : ""];
  const liveState = await canonicalPath(".state/runbook-executor.json");
  // No --state stays in memory and does not open the live file. A symlink that
  // resolves to that file is rejected before the file is read.
  const stateArg = typeof flags.state === "string" ? flags.state : "";
  if (mode === "replay" && stateArg && await canonicalPath(stateArg) === liveState) {
    throw new Error("--state resolves to the live executor state file. Replay does not read it.");
  }
  const replayState = mode === "replay" && stateArg ? stateArg : null;
  let exit = 0;
  for (const trust of trusts) {
    const cluster = typeof current.cluster === "string" ? current.cluster.trim() : "";
    const enabled = executionEnabledFor(execution, cluster);
    const executor = mode === "execute" ? processExecutor(execImpl) : recordingExecutor([]);
    const stateFile = mode === "execute"
      ? (typeof flags.state === "string" ? flags.state : liveState)
      : replayState;
    const plan = await replayIncident({
      incident: current,
      runbooks,
      environments,
      executionEnabled: enabled,
      trust,
      approval,
      executor,
      now,
      stateFile,
      execute: mode !== "preview",
      timeoutMs: DEFAULT_TIMEOUT_MS,
      offline,
      reconcile,
      approvalTtlSeconds: execution.approvalTtlSeconds,
      persist: mode === "execute",
      lockFile: mode === "execute" ? (typeof flags.lock === "string" ? flags.lock : path.resolve(".state/loop.lock")) : null,
      storeLocked,
      auditDir: mode === "execute"
        ? resolveAuditDir({
          flag: typeof flags.audit === "string" ? flags.audit : undefined,
          outbox: typeof flags.outbox === "string" ? flags.outbox : path.resolve("outbox"),
          env: process.env,
        })
        : null,
      reload,
    });
    if (plan.stopped) exit = 2;
    stdout(formatReport(plan, { mode, offline, approval }));
  }
  return exit;
}
