import { execFile } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdir, readFile, rename, writeFile } from "node:fs/promises";
import path from "node:path";
import { promisify } from "node:util";
import { enforceArgv, listEnvironments, ownershipEvidence } from "./environments.mjs";
import { loadRunbooks, matchRunbooks } from "./runbooks.mjs";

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
const PROGRAM = /^(kubectl|oc|helm|kafka-[\w.-]+)$/;
const INCIDENT_ID = /^[A-Za-z0-9][A-Za-z0-9:._-]{0,200}$/;
const FORBIDDEN_INCIDENT_KEYS = ["command", "argv", "script", "shell", "actions", "runbook", "approval"];
const DEFAULT_TTL_SECONDS = 900;
const DEFAULT_TIMEOUT_MS = 10_000;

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
    argv(env) {
      const bootstrap = env.bootstrapServers?.[0];
      if (!bootstrap) return null;
      return ["kafka-consumer-groups.sh", "--bootstrap-server", bootstrap, "--group", "orders-group", "--reset-offsets", "--to-latest", "--execute"];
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
  const environments = {};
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

function rawEvidence(incident) {
  const value = incident?.evidence;
  if (!value || typeof value !== "object" || Array.isArray(value)) return {};
  return value;
}

function present(value) {
  return value != null && value !== "";
}

export function viewEvidence(incident) {
  const raw = rawEvidence(incident);
  const fields = [];
  for (const [key, label] of [...EVIDENCE_FIELDS, ...RECOVERY_FIELDS]) {
    fields.push({ key, label, state: present(raw[key]) ? "present" : "missing" });
  }
  return fields;
}

export function recoveryVerified(incident) {
  const raw = rawEvidence(incident);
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
  for (const key of FORBIDDEN_INCIDENT_KEYS) {
    if (Object.hasOwn(incident, key)) return "The incident carries a command, a runbook name, or an approval. An alert cannot grant those.";
  }
  if (typeof incident.id !== "string" || !INCIDENT_ID.test(incident.id) || incident.id.includes("..")) return "The incident id is missing or not a plain id.";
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

function annotate(action, env, environments, now, trust, executionEnabled) {
  const argv = safeArgv(action.argv(env));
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
  } else if (action.lagForbidden && action.destructive) {
    disposition = "approve-step";
    note = "A consumer lag alert does not reset offsets. This step runs only with a fresh approval of this step alone.";
  } else if (action.lagForbidden || !action.enabled) {
    disposition = "manual";
    note = "A consumer lag alert does not run this step.";
  } else if (action.destructive) {
    disposition = "approve-step";
    note = "A destructive step needs a fresh approval of this step alone.";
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
    destructive: action.destructive,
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

export function buildPlan({ incident, runbooks, environments, now = new Date(), executionEnabled = false, trust = "" } = {}) {
  const problem = screenIncident(incident);
  if (problem) return stopped("untrusted-incident", { incident, incidentId: typeof incident?.id === "string" ? incident.id : "", status: incident?.status ?? "" });
  const at = clock(now);
  let envs = Array.isArray(environments) ? environments : [];
  if (trust) {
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
  const evidence = ownershipEvidence([env], at);
  const fields = viewEvidence(incident);
  const actions = REGISTRY.get(runbook.name) ?? [];
  const steps = actions.map((action) => annotate(action, env, envs, at, liveTrust, executionEnabled));
  const preconditions = [
    `status:${incident.status}`,
    `trust:${liveTrust}`,
    `ownership:${evidence.state}`,
    `gitops:${evidence.gitopsManaged ? (evidence.gitopsController || "yes") : "no"}`,
    `execution:${executionEnabled ? "on" : "off"}`,
    ...fields.map((field) => `${field.key}:${field.state}`),
  ];
  return {
    stopped: "",
    candidates: [],
    incidentId: incident.id,
    status: incident.status,
    source: typeof incident.source === "string" ? incident.source : "file",
    trust: liveTrust,
    executionEnabled: executionEnabled === true,
    offerApproval: liveTrust !== "read-only",
    gitops: evidence.gitopsManaged ? (evidence.gitopsController || "yes") : "no",
    ownership: evidence.state,
    match: { name: runbook.name, source: runbook.source ?? "local", title: runbook.title, revision: revisionOf(runbook) },
    target: { cluster: env.name, namespace: target.namespace, kubeContext: env.kubeContext, kafka: env.kafka },
    evidence: fields,
    verifiedRecovery: recoveryVerified(incident),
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
    target: plan.target,
    runbook: { name: plan.match.name, revision: plan.match.revision },
    actions: steps.map((step) => ({ id: step.id, argv: step.argv })),
    preconditions: plan.preconditions,
    kind,
    stepId: kind === "step" ? stepId : null,
  };
}

export function buildApproval(plan, { kind = "plan", stepId = null, decision = "confirm", now, ttlMs = DEFAULT_TTL_SECONDS * 1000 } = {}) {
  if (plan.stopped) throw new Error("There is no plan to approve.");
  if (kind !== "plan" && kind !== "step") throw new Error("approval kind must be plan or step.");
  if (kind === "step" && !plan.steps.some((step) => step.id === stepId)) throw new Error("The step is not in the plan.");
  const at = clock(now ?? plan.now);
  return {
    ...bindingFor(plan, kind, stepId),
    decision,
    expiresAt: new Date(at.getTime() + ttlMs).toISOString(),
  };
}

function approvalHash(approval) {
  return sha256(canonical({
    incidentId: approval.incidentId,
    target: approval.target,
    runbook: approval.runbook,
    actions: approval.actions,
    preconditions: approval.preconditions,
    kind: approval.kind,
    stepId: approval.stepId ?? null,
    expiresAt: approval.expiresAt,
    decision: approval.decision,
  }));
}

function approvalMatches(approval, expected) {
  if (!approval || typeof approval !== "object") return false;
  return canonical({
    incidentId: approval.incidentId,
    target: approval.target,
    runbook: approval.runbook,
    actions: approval.actions,
    preconditions: approval.preconditions,
    kind: approval.kind,
    stepId: approval.stepId ?? null,
  }) === canonical(expected);
}

function expectedBinding(plan, kind, stepId) {
  return bindingFor(plan, kind, stepId);
}

function blankState() {
  return { version: 1, incidents: {} };
}

function bucket(state, incidentId) {
  if (!state.incidents || typeof state.incidents !== "object") state.incidents = {};
  if (!state.incidents[incidentId]) state.incidents[incidentId] = { approvals: {}, steps: {} };
  return state.incidents[incidentId];
}

async function loadState(file, fallback) {
  if (!file) return fallback ?? blankState();
  try {
    const parsed = JSON.parse(await readFile(file, "utf8"));
    if (!parsed || parsed.version !== 1 || !parsed.incidents || typeof parsed.incidents !== "object") {
      throw new Error("Runbook executor state could not be read.");
    }
    return parsed;
  } catch (error) {
    if (error?.code === "ENOENT") return fallback ?? blankState();
    if (error?.message === "Runbook executor state could not be read.") throw error;
    throw new Error("Runbook executor state could not be read.");
  }
}

async function saveState(file, state) {
  if (!file) return;
  await mkdir(path.dirname(file), { recursive: true });
  const tmp = path.join(path.dirname(file), `.${path.basename(file)}.${process.pid}.${lockSeq}.tmp`);
  await writeFile(tmp, `${JSON.stringify(state)}\n`, "utf8");
  await rename(tmp, file);
}

function stateKey(state, file, incidentId) {
  if (file) return `${path.resolve(file)}:${incidentId}`;
  if (!state[LOCK]) state[LOCK] = `mem-${++lockSeq}`;
  return `${state[LOCK]}:${incidentId}`;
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
]);

function authorize(step, plan, approval, record) {
  if (plan.trust === "read-only") return { call: false, reason: "read-only" };
  if (plan.status !== "firing") {
    return { call: false, reason: plan.status === "resolved" ? "resolved" : "incident-not-firing" };
  }
  if (step.disposition === "block" || step.disposition === "deny" || step.disposition === "redirect") {
    return { call: false, reason: step.disposition };
  }
  if (!plan.executionEnabled) return { call: false, reason: "proposal-only" };
  if (approval && approval.decision === "decline") return { call: false, reason: "declined" };
  const prior = record.steps[step.id];
  if (prior?.status === "executed") return { call: false, reason: "duplicate" };
  if (prior) return { call: false, reason: "reconcile" };
  if (step.disposition === "auto" && step.runs) return { call: true, reason: "auto" };
  if (step.disposition !== "confirm" && step.disposition !== "approve-step") return { call: false, reason: "manual" };
  if (!approval) return { call: false, reason: "awaiting-approval" };
  const expires = Date.parse(approval.expiresAt ?? "");
  if (!Number.isFinite(expires) || expires <= Date.parse(plan.now)) return { call: false, reason: "expired" };
  const kind = step.disposition === "approve-step" ? "step" : "plan";
  if (approval.kind !== kind || (kind === "step" && approval.stepId !== step.id)) {
    return { call: false, reason: "stale-approval" };
  }
  const expected = expectedBinding(plan, kind, kind === "step" ? step.id : null);
  if (!approvalMatches(approval, expected)) return { call: false, reason: "stale-approval" };
  const hash = approvalHash(approval);
  if (record.approvals[hash]) return { call: false, reason: "reused-approval" };
  return { call: true, reason: kind === "step" ? "step-approved" : "plan-approved", hash };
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
} = {}) {
  const plan = buildPlan({ incident, runbooks, environments, now, executionEnabled, trust });
  if (plan.stopped || !execute) return plan;
  const memory = state ?? blankState();
  const key = stateKey(memory, stateFile, plan.incidentId);
  await withLock(key, async () => {
    const loaded = await loadState(stateFile, memory);
    const record = bucket(loaded, plan.incidentId);
    for (const step of plan.steps) {
      let decision = authorize(step, plan, approval, record);
      if (decision.reason === "reconcile") {
        if (typeof reconcile !== "function") decision = { call: false, reason: "needs-reconcile" };
        else {
          const judged = await reconcilePrior(reconcile, step);
          if (!judged.proceed) {
            if (judged.mark) record.steps[step.id] = { status: judged.mark, at: plan.now };
            decision = { call: false, reason: judged.reason };
          } else {
            delete record.steps[step.id];
            decision = authorize(step, plan, approval, record);
          }
        }
      }
      if (!decision.call) {
        plan.decisions.push({ stepId: step.id, reason: decision.reason });
        if (STOP.has(decision.reason)) break;
        continue;
      }
      if (decision.hash) record.approvals[decision.hash] = { usedAt: plan.now, decision: approval.decision };
      record.steps[step.id] = { status: "started", at: plan.now };
      await saveState(stateFile, loaded);
      let outcome;
      try {
        outcome = await withTimeout(() => executor(step, timeoutMs), timeoutMs);
      } catch (error) {
        outcome = { ok: false, uncertain: error?.code === "TIMEOUT", reason: error?.code === "TIMEOUT" ? "timeout" : "failed" };
      }
      if (outcome?.ok === true && outcome.uncertain !== true) {
        record.steps[step.id] = { status: "executed", at: plan.now };
        plan.executed.push({ stepId: step.id, argv: step.argv });
        plan.calls += 1;
        plan.decisions.push({ stepId: step.id, reason: "executed" });
        await saveState(stateFile, loaded);
        continue;
      }
      const uncertain = outcome?.uncertain === true || outcome?.reason === "timeout";
      record.steps[step.id] = { status: uncertain ? "uncertain" : "failed", at: plan.now };
      plan.calls += 1;
      plan.decisions.push({ stepId: step.id, reason: uncertain ? "timeout" : "failed" });
      await saveState(stateFile, loaded);
      break;
    }
    if (state && state !== loaded) {
      state.version = loaded.version;
      state.incidents = loaded.incidents;
    }
  });
  return plan;
}

export function formatReport(plan, { mode = "preview", offline = false } = {}) {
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
    `Trust: ${plan.trust}`,
    `Execution: ${plan.executionEnabled ? "on" : "off"}`,
    `GitOps: ${plan.gitops}`,
    `Ownership: ${plan.ownership}`,
    `Match: ${plan.match.name} (${plan.match.source}) revision ${plan.match.revision}`,
    "Match reason: one local runbook pattern matched the incident line.",
    `Approval: ${plan.offerApproval ? "required before any step that is not an enabled allow-all read" : "not offered"}`,
    "",
    "Evidence",
  );
  for (const field of plan.evidence) {
    if (EVIDENCE_FIELDS.some(([key]) => key === field.key)) lines.push(`- ${field.label}: ${field.state}`);
  }
  lines.push("", "Recovery");
  for (const field of plan.evidence) {
    if (RECOVERY_FIELDS.some(([key]) => key === field.key)) lines.push(`- ${field.label}: ${field.state}`);
  }
  lines.push(`Verified recovery: ${plan.verifiedRecovery ? "yes" : "no"}`, "", "Steps");
  plan.steps.forEach((step, index) => {
    const redirect = step.gate.invariant ? ` ${step.gate.invariant}` : "";
    lines.push(`${index + 1}. ${step.id} ${step.disposition} gate ${step.gate.action}${redirect}`);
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
  if (typeof flags.incident !== "string" || !flags.incident) throw new Error("--incident needs the normalized incident file.");
  if (flags.trust != null && flags.trust !== true && !TRUSTS.has(flags.trust)) throw new Error("--trust must be read-only, ask, or allow-all.");
  if (flags.trust === true) throw new Error("--trust needs read-only, ask, or allow-all.");
  const incident = await readIncident(flags.incident);
  const clusters = await loadClusters(flags.config || path.resolve("config/clusters.example.json"));
  const environments = listEnvironments(clusters);
  const execution = await loadExecutionConfig(typeof flags.execution === "string" ? flags.execution : "");
  const folders = [
    { dir: flags.dir || path.resolve("runbooks"), source: "own" },
    { dir: flags.examples || path.resolve("examples/runbooks"), source: "example" },
  ];
  const runbooks = await loadRunbooksImpl(folders);
  const now = typeof flags.now === "string" ? flags.now : new Date();
  let approval = null;
  if (typeof flags.approval === "string") {
    approval = JSON.parse(await readFile(flags.approval, "utf8"));
  }
  const trusts = mode === "replay" && !flags.trust ? ["read-only", "ask", "allow-all"] : [flags.trust || ""];
  const offline = mode === "replay";
  let exit = 0;
  for (const trust of trusts) {
    const cluster = typeof incident.cluster === "string" ? incident.cluster.trim() : "";
    const enabled = executionEnabledFor(execution, cluster);
    const executor = mode === "execute" ? processExecutor(execImpl) : recordingExecutor([]);
    const durable = mode === "execute" || (mode === "replay" && flags.trust);
    const stateFile = !durable ? null : (typeof flags.state === "string" ? flags.state : path.resolve(".state/runbook-executor.json"));
    const plan = await replayIncident({
      incident,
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
    });
    if (plan.stopped) exit = 2;
    stdout(formatReport(plan, { mode, offline }));
  }
  return exit;
}
