import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { chmod, mkdtemp, mkdir, open, readdir, readFile, symlink, unlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { INCIDENT_ID as AUDIT_INCIDENT_ID } from "../src/audit.mjs";
import { listEnvironments } from "../src/environments.mjs";
import { acquireLoopLock } from "../src/lock.mjs";
import { loadRunbooks } from "../src/runbooks.mjs";
import { passEnvelope } from "../src/verifier.mjs";
import { startFixture } from "./verifier-fixture.mjs";
import { handleWebhookRequest, loadWebhookConfig, parseWebhookConfig, signGrafana, trustedOccurrence } from "../src/webhooks.mjs";
import {
  buildApproval,
  buildPlan,
  executionEnabledFor,
  formatReport,
  loadExecutionConfig,
  parseExecutionConfig,
  processExecutor,
  recoveryVerified,
  replayIncident,
  runRunbookExecutorCommand,
} from "../src/runbook-executor.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const NOW = "2026-12-21T09:00:00.000Z";
const OWNED = { verifiedAt: "2026-12-01", gitopsManaged: true, gitopsController: "argocd" };

function incident(overrides = {}) {
  return {
    id: "grafana:abc123fingerprint:2026-12-21T08:00:00.000000000Z",
    source: "grafana",
    status: "firing",
    cluster: "demo",
    namespace: "kafka",
    playbook: "consumer-lag",
    text: "Consumer group orders-group lag is climbing",
    evidence: {},
    ...overrides,
  };
}

function occurrenceKey(item = incident()) {
  const integrationId = typeof item.integrationId === "string" && /^[a-z0-9][a-z0-9-]{0,63}$/.test(item.integrationId)
    ? item.integrationId
    : "";
  const cluster = typeof item.cluster === "string" ? item.cluster.trim() : "";
  const namespace = typeof item.namespace === "string" ? item.namespace.trim() : "";
  return `${item.id}\n${integrationId}\n${cluster}\n${namespace}`;
}

function environments(trust = "allow-all", extra = {}) {
  return listEnvironments({
    environments: [{
      name: "demo",
      trust,
      kubeContext: "kind-strimzi",
      namespace: "kafka",
      kafka: "demo",
      bootstrapServers: ["127.0.0.1:9092"],
      ownership: OWNED,
      ...extra,
    }, {
      name: "lab",
      trust: "read-only",
      kubeContext: "kind-lab",
      namespace: "kafka",
      kafka: "lab",
      bootstrapServers: ["127.0.0.1:9093"],
      ownership: { verifiedAt: "2026-12-01", gitopsManaged: false },
    }],
  });
}

let books;
async function examples() {
  books ??= await loadRunbooks([{ dir: path.join(root, "examples", "runbooks"), source: "example" }]);
  return books;
}

function blank() {
  return { version: 1, incidents: {} };
}

async function run(options = {}) {
  const calls = [];
  const trust = options.trust ?? "allow-all";
  const envs = options.environments ?? environments(trust);
  const runbooks = options.runbooks ?? await examples();
  const current = options.incident ?? incident();
  const executor = options.executor ?? (async (step) => {
    calls.push(step.argv);
    return { ok: true };
  });
  const plan = await replayIncident({
    incident: current,
    runbooks,
    environments: envs,
    executionEnabled: options.executionEnabled ?? true,
    approval: options.approval ?? null,
    executor,
    now: options.now ?? NOW,
    state: options.state ?? blank(),
    stateFile: options.stateFile ?? null,
    timeoutMs: options.timeoutMs ?? 10_000,
    reconcile: options.reconcile ?? null,
    execute: options.execute !== false,
    offline: options.offline !== false,
    measured: options.measured ?? null,
    approvalTtlSeconds: options.approvalTtlSeconds,
    registry: options.registry ?? null,
  });
  return {
    plan,
    calls,
    report: formatReport(plan, {
      mode: options.mode ?? "replay",
      offline: options.offline !== false,
      approval: options.approval ?? null,
    }),
  };
}

function argvText(calls) {
  return calls.map((argv) => argv.join(" ")).join("\n");
}

test("the example execution file is proposal-only for every environment", async () => {
  const config = await loadExecutionConfig(path.join(root, "config", "runbook-execution.example.json"));
  assert.equal(executionEnabledFor(config, "demo"), false);
  assert.equal(executionEnabledFor(config, "lab"), false);
  assert.equal(executionEnabledFor(config, "prod"), false);
  assert.equal(config.approvalTtlSeconds, 900);
  assert.throws(() => parseExecutionConfig({ environments: { demo: { enabled: "yes" } } }), /enabled/);
});

test("the same lag alert executes nothing in read-only, nothing before confirmation in ask, and one eligible step in allow-all", async () => {
  const runbooks = await examples();
  const readOnly = await run({ trust: "read-only", runbooks, approval: null });
  assert.equal(readOnly.calls.length, 0);
  assert.equal(readOnly.plan.offerApproval, false);
  assert.match(readOnly.report, /Trust: read-only/);
  assert.match(readOnly.report, /Approval: not offered/);
  assert.match(readOnly.report, /1\. inspect-consumer-lag manual gate allow/);
  assert.match(readOnly.report, /read-only runs no step/);

  const asking = await run({ trust: "ask", runbooks });
  assert.equal(asking.calls.length, 0);
  assert.match(asking.report, /1\. inspect-consumer-lag confirm gate allow/);
  assert.equal(asking.plan.decisions[0].reason, "awaiting-approval");

  const plan = buildPlan({
    incident: incident(),
    runbooks,
    environments: environments("ask"),
    now: NOW,
    executionEnabled: true,
  });
  const confirmed = await run({
    trust: "ask",
    runbooks,
    approval: buildApproval(plan, { now: NOW, decision: "confirm" }),
  });
  assert.equal(confirmed.calls.length, 1);
  assert.deepEqual(confirmed.calls[0], ["kubectl", "--context", "kind-strimzi", "-n", "kafka", "get", "kafka", "demo", "-o", "json"]);

  const allowed = await run({ trust: "allow-all", runbooks });
  assert.equal(allowed.calls.length, 1);
  assert.deepEqual(allowed.calls[0], confirmed.calls[0]);
  assert.match(allowed.report, /1\. inspect-consumer-lag auto gate allow/);
  assert.equal(allowed.plan.verifiedRecovery, false);
  for (const result of [readOnly, asking, confirmed, allowed]) {
    assert.equal(argvText(result.calls).includes("scale"), false);
    assert.equal(argvText(result.calls).includes("--reset-offsets"), false);
    assert.match(result.report, /Lag trend: missing/);
    assert.match(result.report, /Partition skew: missing/);
    assert.match(result.report, /Rebalances: missing/);
    assert.match(result.report, /Downstream capacity: missing/);
    assert.match(result.report, /Consumer progress: missing/);
    assert.match(result.report, /Application impact: missing/);
    assert.match(result.report, /Verified recovery: no/);
    assert.match(result.report, /Manual steps/);
  }
});

test("execution off keeps allow-all at proposal-only, and a decline, expiry, reuse, or changed binding runs nothing", async () => {
  const runbooks = await examples();
  const held = await run({ trust: "allow-all", runbooks, executionEnabled: false });
  assert.equal(held.calls.length, 0);
  assert.match(held.report, /Execution: off/);
  assert.match(held.report, /proposal-only/);

  const envs = environments("ask");
  const plan = buildPlan({ incident: incident(), runbooks, environments: envs, now: NOW, executionEnabled: true });
  const declined = buildApproval(plan, { now: NOW, decision: "decline" });
  const decline = await run({ trust: "ask", runbooks, environments: envs, approval: declined });
  assert.equal(decline.calls.length, 0);
  assert.equal(decline.plan.decisions[0].reason, "declined");
  assert.ok(decline.plan.manual.length > 3);

  const expired = buildApproval(plan, { now: NOW, decision: "confirm" });
  expired.expiresAt = "2020-01-01T00:00:00.000Z";
  const expiry = await run({ trust: "ask", runbooks, environments: envs, approval: expired });
  assert.equal(expiry.calls.length, 0);
  assert.equal(expiry.plan.decisions[0].reason, "expired");

  const approval = buildApproval(plan, { now: NOW, decision: "confirm", ttlMs: 60_000 });
  const state = blank();
  const first = await run({ trust: "ask", runbooks, environments: envs, approval, state });
  assert.equal(first.calls.length, 1);
  delete state.incidents[occurrenceKey()].steps["inspect-consumer-lag"];
  const calls = [];
  const reused = await replayIncident({
    incident: incident(),
    runbooks,
    environments: envs,
    executionEnabled: true,
    approval,
    executor: async (step) => { calls.push(step.argv); return { ok: true }; },
    now: NOW,
    state,
  });
  assert.equal(calls.length, 0);
  assert.equal(reused.calls, 0);
  assert.equal(reused.decisions[0].reason, "reused-approval");

  const moved = buildApproval(plan, { now: NOW, decision: "confirm", ttlMs: 120_000 });
  moved.target = { ...moved.target, namespace: "kafka-connect" };
  const target = await run({ trust: "ask", runbooks, environments: envs, approval: moved });
  assert.equal(target.calls.length, 0);
  assert.equal(target.plan.decisions[0].reason, "stale-approval");

  const edited = buildApproval(plan, { now: NOW, decision: "confirm", ttlMs: 180_000 });
  edited.runbook = { ...edited.runbook, revision: "changed" };
  const revision = await run({ trust: "ask", runbooks, environments: envs, approval: edited });
  assert.equal(revision.calls.length, 0);
  assert.equal(revision.plan.decisions[0].reason, "stale-approval");

  const args = buildApproval(plan, { now: NOW, decision: "confirm", ttlMs: 240_000 });
  args.actions = args.actions.map((action) => ({ ...action, argv: [...action.argv] }));
  args.actions[0].argv[0] = "helm";
  const changed = await run({ trust: "ask", runbooks, environments: envs, approval: args });
  assert.equal(changed.calls.length, 0);
  assert.equal(changed.plan.decisions[0].reason, "stale-approval");
});

test("an ambiguous match or target stops with the candidates and runs nothing", async () => {
  const runbooks = await examples();
  const lag = runbooks.find((item) => item.name === "consumer-lag");
  const ambiguous = await run({
    runbooks: [...runbooks, { ...lag, name: "lag-copy", source: "own" }],
  });
  assert.equal(ambiguous.plan.stopped, "ambiguous-match");
  assert.equal(ambiguous.calls.length, 0);
  assert.match(ambiguous.report, /consumer-lag \(example\)/);
  assert.match(ambiguous.report, /lag-copy \(own\)/);

  const missingCluster = await run({ incident: incident({ cluster: "" }) });
  assert.equal(missingCluster.plan.stopped, "ambiguous-target");
  assert.equal(missingCluster.calls.length, 0);
  assert.match(missingCluster.report, /- demo/);
  assert.match(missingCluster.report, /- lab/);

  const unknown = await run({ incident: incident({ cluster: "missing" }) });
  assert.equal(unknown.plan.stopped, "unknown-target");
  assert.equal(unknown.calls.length, 0);

  const namespace = await run({ incident: incident({ namespace: "other" }) });
  assert.equal(namespace.plan.stopped, "namespace-not-configured");
  assert.equal(namespace.calls.length, 0);

  const none = await run({ incident: incident({ text: "schema subject compatibility check failed", playbook: "consumer-lag" }) });
  assert.equal(none.plan.stopped, "no-match");
  assert.equal(none.calls.length, 0);
});

test("a duplicate alert, a resolution while waiting, and an embedded command do not run a step", async () => {
  const runbooks = await examples();
  const state = blank();
  const first = await run({ trust: "allow-all", runbooks, state });
  assert.equal(first.calls.length, 1);
  const second = await run({ trust: "allow-all", runbooks, state });
  assert.equal(second.calls.length, 0);
  assert.equal(second.plan.decisions[0].reason, "duplicate");

  const envs = environments("ask");
  const plan = buildPlan({ incident: incident(), runbooks, environments: envs, now: NOW, executionEnabled: true });
  const approval = buildApproval(plan, { now: NOW, decision: "confirm", ttlMs: 300_000 });
  const resolved = await run({
    trust: "ask",
    runbooks,
    environments: envs,
    approval,
    incident: incident({ status: "resolved" }),
  });
  assert.equal(resolved.calls.length, 0);
  assert.equal(resolved.plan.decisions[0].reason, "resolved");
  assert.ok(resolved.plan.manual.length > 0);
  assert.match(resolved.report, /Manual steps/);

  const hostile = await run({ incident: incident({ command: "kubectl delete pod demo-broker-0" }) });
  assert.equal(hostile.plan.stopped, "untrusted-incident");
  assert.equal(hostile.calls.length, 0);
});

test("a consumer lag alert alone never scales or resets offsets, and approval cannot override a redirect", async () => {
  const runbooks = await examples();
  const marker = "RAWMARKER-do-not-run";
  const alone = await run({
    trust: "allow-all",
    runbooks,
    incident: incident({ text: `Consumer group other-group lag is climbing ${marker}`, model: "reset the offsets and scale now" }),
  });
  assert.equal(alone.calls.length, 1);
  assert.equal(argvText(alone.calls).includes("scale"), false);
  assert.equal(argvText(alone.calls).includes("--reset-offsets"), false);
  assert.equal(argvText(alone.calls).includes("other-group"), false);
  assert.equal(alone.report.includes(marker), false);
  assert.match(alone.report, /scale-consumer-workload redirect gate redirect ksre:ownership-invariant\/R4/);
  assert.match(alone.report, /patch-kafka-resource redirect gate redirect ksre:ownership-invariant\/R3/);
  assert.match(alone.report, /reset-offsets manual gate deny/);
  assert.match(alone.report, /Group: \(not measured\)/);
  assert.match(alone.report, /Partitions: \(not measured\)/);

  const envs = environments("allow-all");
  const plan = buildPlan({ incident: incident(), runbooks, environments: envs, now: NOW, executionEnabled: true });
  const scale = buildApproval(plan, { kind: "step", stepId: "scale-consumer-workload", now: NOW, ttlMs: 60_000 });
  const redirected = await run({ trust: "allow-all", runbooks, environments: envs, approval: scale });
  assert.equal(redirected.calls.length, 1);
  assert.equal(argvText(redirected.calls).includes("scale"), false);
  assert.equal(redirected.plan.decisions.some((item) => item.stepId === "scale-consumer-workload" && item.reason === "redirect"), true);

  const patch = buildApproval(plan, { kind: "step", stepId: "patch-kafka-resource", now: NOW, ttlMs: 120_000 });
  const gitops = await run({ trust: "allow-all", runbooks, environments: envs, approval: patch });
  assert.equal(gitops.calls.length, 1);
  assert.equal(argvText(gitops.calls).includes("patch"), false);
  assert.equal(gitops.plan.decisions.some((item) => item.stepId === "patch-kafka-resource" && item.reason === "redirect"), true);

  const planApproval = buildApproval(plan, { now: NOW, decision: "confirm", ttlMs: 180_000 });
  const planned = await run({ trust: "allow-all", runbooks, environments: envs, approval: planApproval });
  assert.equal(planned.calls.length, 1);
  assert.equal(argvText(planned.calls).includes("--reset-offsets"), false);
  assert.equal(argvText(planned.calls).includes("scale"), false);

  const reset = buildApproval(plan, { kind: "step", stepId: "reset-offsets", now: NOW, ttlMs: 240_000 });
  const approved = await run({ trust: "allow-all", runbooks, environments: envs, approval: reset });
  assert.equal(approved.calls.length, 1);
  assert.equal(approved.calls.filter((argv) => argv.includes("--reset-offsets")).length, 0);
  assert.equal(approved.calls.filter((argv) => argv.includes("orders-group")).length, 0);
  assert.equal(approved.calls.filter((argv) => argv.includes("scale")).length, 0);
  assert.equal(approved.plan.decisions.some((item) => item.stepId === "reset-offsets" && item.reason === "disabled"), true);
});

test("an offset reset approval is not reused, and read-only ignores it", async () => {
  const runbooks = await examples();
  const envs = environments("allow-all");
  const plan = buildPlan({ incident: incident(), runbooks, environments: envs, now: NOW, executionEnabled: true });
  const reset = buildApproval(plan, { kind: "step", stepId: "reset-offsets", now: NOW, ttlMs: 300_000 });
  const state = blank();
  const calls = [];
  const executor = async (step) => { calls.push(step.argv); return { ok: true }; };
  const first = await replayIncident({
    incident: incident(), runbooks, environments: envs, executionEnabled: true, approval: reset, executor, now: NOW, state,
  });
  assert.equal(first.calls, 1);
  assert.equal(calls.filter((argv) => argv.includes("--reset-offsets")).length, 0);
  const second = await replayIncident({
    incident: incident(), runbooks, environments: envs, executionEnabled: true, approval: reset, executor, now: NOW, state,
  });
  assert.equal(second.calls, 0);
  assert.equal(calls.length, 1);
  assert.equal(second.decisions[0].reason, "duplicate");
  const reusedCalls = [];
  const reused = await replayIncident({
    incident: incident({ id: "grafana:resetreuse01:2026-12-21T08:00:00.000Z" }), runbooks, environments: envs, executionEnabled: true, approval: reset,
    executor: async (step) => { reusedCalls.push(step.argv); return { ok: true }; },
    now: NOW, state: blank(),
  });
  assert.equal(reusedCalls.filter((argv) => argv.includes("--reset-offsets")).length, 0);
  assert.equal(reused.decisions.some((item) => item.stepId === "reset-offsets" && item.reason === "disabled"), true);

  const readOnly = await run({
    trust: "read-only",
    runbooks,
    approval: reset,
  });
  assert.equal(readOnly.calls.length, 0);
  assert.equal(readOnly.plan.decisions[0].reason, "read-only");
});

test("concurrent replays and a restart from the state file run the eligible step once", async () => {
  const runbooks = await examples();
  const state = blank();
  const calls = [];
  const executor = async (step) => { calls.push(step.argv); return { ok: true }; };
  const shared = {
    incident: incident(), runbooks, environments: environments("allow-all"), executionEnabled: true, executor, now: NOW, state,
  };
  const [left, right] = await Promise.all([replayIncident(shared), replayIncident({ ...shared })]);
  assert.equal(calls.length, 1);
  assert.equal(left.calls + right.calls, 1);

  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-executor-"));
  const stateFile = path.join(dir, "executor.json");
  const diskCalls = [];
  const once = await replayIncident({
    ...shared,
    state: null,
    stateFile,
    executor: async (step) => { diskCalls.push(step.argv); return { ok: true }; },
  });
  assert.equal(once.calls, 1);
  const restarted = await replayIncident({
    ...shared,
    state: null,
    stateFile,
    executor: async (step) => { diskCalls.push(step.argv); return { ok: true }; },
  });
  assert.equal(restarted.calls, 0);
  assert.equal(restarted.decisions[0].reason, "duplicate");
  assert.equal(diskCalls.length, 1);
  const saved = JSON.parse(await readFile(stateFile, "utf8"));
  assert.equal(saved.incidents[occurrenceKey()].steps["inspect-consumer-lag"].status, "executed");
});

test("a timeout or a failed step stops, and a retry waits for a reconcile that knows the outcome", async () => {
  const runbooks = await examples();
  const envs = environments("allow-all");
  const calls = [];
  const hang = async () => {
    calls.push("hang");
    return new Promise(() => {});
  };
  const state = blank();
  const timed = await replayIncident({
    incident: incident(), runbooks, environments: envs, executionEnabled: true, executor: hang, now: NOW, state, timeoutMs: 20,
  });
  assert.equal(timed.calls, 1);
  assert.equal(timed.decisions.some((item) => item.reason === "timeout"), true);
  const blocked = await replayIncident({
    incident: incident(), runbooks, environments: envs, executionEnabled: true, executor: hang, now: NOW, state, timeoutMs: 20,
  });
  assert.equal(blocked.calls, 0);
  assert.equal(blocked.decisions[0].reason, "uncertain");
  assert.equal(calls.length, 1);

  const unknown = await replayIncident({
    incident: incident(), runbooks, environments: envs, executionEnabled: true, executor: hang, now: NOW, state,
    reconcile: async () => ({ known: false }),
  });
  assert.equal(unknown.calls, 0);
  assert.equal(unknown.decisions[0].reason, "uncertain");
  assert.equal(calls.length, 1);

  const applied = blank();
  await replayIncident({
    incident: incident(), runbooks, environments: envs, executionEnabled: true, executor: hang, now: NOW, state: applied, timeoutMs: 20,
  });
  const done = await replayIncident({
    incident: incident(), runbooks, environments: envs, executionEnabled: true,
    executor: async () => { calls.push("retry"); return { ok: true }; },
    now: NOW, state: applied, reconcile: async () => ({ known: true, applied: true }),
  });
  assert.equal(done.calls, 0);
  assert.equal(done.decisions[0].reason, "already-applied");
  assert.equal(calls.includes("retry"), false);

  const open = blank();
  await replayIncident({
    incident: incident(), runbooks, environments: envs, executionEnabled: true, executor: hang, now: NOW, state: open, timeoutMs: 20,
  });
  const retry = await replayIncident({
    incident: incident(), runbooks, environments: envs, executionEnabled: true,
    executor: async (step) => { calls.push(step.id); return { ok: true }; },
    now: NOW, state: open, reconcile: async () => ({ known: true, applied: false }),
  });
  assert.equal(retry.calls, 0);
  assert.equal(retry.decisions[0].reason, "failed");
  assert.equal(calls.includes("inspect-consumer-lag"), false);

  const failedState = blank();
  const failedCalls = [];
  const failed = await replayIncident({
    incident: incident(), runbooks, environments: envs, executionEnabled: true,
    executor: async () => { failedCalls.push("fail"); return { ok: false }; },
    now: NOW, state: failedState,
  });
  assert.equal(failed.calls, 1);
  assert.equal(failed.decisions.some((item) => item.reason === "failed"), true);
  const held = await replayIncident({
    incident: incident(), runbooks, environments: envs, executionEnabled: true,
    executor: async () => { failedCalls.push("again"); return { ok: true }; },
    now: NOW, state: failedState,
  });
  assert.equal(held.calls, 0);
  assert.equal(held.decisions[0].reason, "needs-reconcile");
  assert.deepEqual(failedCalls, ["fail"]);
});

test("recovery is verified only from consumer progress and application impact", async () => {
  const runbooks = await examples();
  const claimed = {
    lagTrend: "flat for 10m",
    partitionSkew: "highest partition is 2 messages ahead",
    rebalances: "1 in 15m",
    downstreamCapacity: "orders service p99 is inside its limit",
    consumerProgress: { recovered: true },
    applicationImpact: { healthy: true },
  };
  const partial = await run({
    incident: incident({ evidence: claimed }),
  });
  assert.equal(partial.plan.verifiedRecovery, false);
  assert.match(partial.report, /Lag trend: missing/);
  assert.match(partial.report, /Application impact: missing/);
  assert.equal(recoveryVerified({ evidence: { consumerProgress: "recovered", applicationImpact: { healthy: true } } }), false);
  assert.equal(recoveryVerified({ source: "measured", ...claimed }), true);
  const ready = await run({
    incident: incident({ evidence: claimed }),
    measured: { source: "measured", ...claimed },
  });
  assert.equal(ready.plan.verifiedRecovery, true);
  assert.match(ready.report, /Lag trend: flat for 10m/);
  assert.match(ready.report, /Verified recovery: yes/);
  assert.equal(ready.calls.length, 1);
  assert.equal(ready.calls[0].includes("scale"), false);
});

test("the process executor is the only caller of a program, and only for an allowed step", async () => {
  const runbooks = await examples();
  const seen = [];
  const executor = processExecutor(async (command, args) => {
    seen.push([command, ...args]);
    return { stdout: "{\"kind\":\"Kafka\"}\n" };
  });
  const plan = await replayIncident({
    incident: incident(),
    runbooks,
    environments: environments("allow-all"),
    executionEnabled: true,
    executor,
    now: NOW,
    state: blank(),
  });
  assert.equal(plan.calls, 1);
  assert.deepEqual(seen, [plan.executed[0].argv]);
  const empty = await replayIncident({
    incident: incident({ id: "grafana:emptyoutput01:2026-12-21T08:00:00.000Z" }),
    runbooks,
    environments: environments("allow-all"),
    executionEnabled: true,
    executor: processExecutor(async () => ({ stdout: "" })),
    now: NOW,
    state: blank(),
  });
  assert.equal(empty.calls, 1);
  assert.equal(empty.decisions.some((item) => item.reason === "timeout"), true);
});

test("preview and replay from the CLI stay off the cluster", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-executor-cli-"));
  const bin = path.join(dir, "bin");
  const mark = path.join(dir, "kubectl-was-called");
  await mkdir(bin);
  await writeFile(path.join(bin, "kubectl"), `#!/bin/sh\necho called > ${JSON.stringify(mark)}\nexit 1\n`, { mode: 0o755 });
  const env = { ...process.env, PATH: `${bin}${path.delimiter}${process.env.PATH ?? ""}`, NO_COLOR: "1" };
  delete env.FORCE_COLOR;
  delete env.CLICOLOR_FORCE;
  const args = ["src/cli.mjs", "runbooks", "replay", "--incident", "fixtures/runbook-executor/consumer-lag.json", "--config", "config/clusters.example.json", "--execution", "config/runbook-execution.example.json", "--examples", "examples/runbooks", "--dir", path.join(dir, "none"), "--now", NOW];
  const replay = spawnSync(process.execPath, args, { cwd: root, env, encoding: "utf8" });
  assert.equal(replay.status, 0, replay.stderr);
  for (const trust of ["read-only", "ask", "allow-all"]) assert.match(replay.stdout, new RegExp(`Trust: ${trust}`));
  assert.equal([...replay.stdout.matchAll(/Executed: 0/g)].length, 3);
  assert.match(replay.stdout, /Offline replay: no cluster command was started\./);
  assert.match(replay.stdout, /Approval: not offered/);
  await assert.rejects(readFile(mark, "utf8"));

  const preview = spawnSync(process.execPath, ["src/cli.mjs", "runbooks", "preview", ...args.slice(3)], { cwd: root, env, encoding: "utf8" });
  assert.equal(preview.status, 0, preview.stderr);
  assert.match(preview.stdout, /Mode: preview/);
  assert.match(preview.stdout, /Preview runs nothing\./);
  assert.match(preview.stdout, /Trust: ask/);
  assert.match(preview.stdout, /Executed: 0/);
  const help = spawnSync(process.execPath, ["src/cli.mjs", "help"], { cwd: root, env, encoding: "utf8" });
  assert.match(help.stdout, /runbooks preview --incident/);
  assert.match(help.stdout, /runbooks replay --incident/);
  assert.match(help.stdout, /runbooks execute --incident/);
  const kept = path.join(dir, "kept-executor.json");
  await writeFile(kept, "{\"version\":1,\"incidents\":{}}\n");
  const rehearsal = spawnSync(process.execPath, [...args, "--state", kept], { cwd: root, env, encoding: "utf8" });
  assert.equal(rehearsal.status, 0, rehearsal.stderr);
  assert.equal(await readFile(kept, "utf8"), "{\"version\":1,\"incidents\":{}}\n");
  assert.equal((await readdir(dir)).some((name) => name.endsWith(".lock") || name.endsWith(".claim")), false);
});

const MEASURED = {
  source: "measured",
  lagTrend: "flat for 10m",
  partitionSkew: "highest partition is 2 messages ahead",
  rebalances: "1 in 15m",
  downstreamCapacity: "orders service p99 is inside its limit",
  group: "orders-group",
  partitions: [0, 1],
};

function enabledReset() {
  return new Map([["consumer-lag", [{
    id: "reset-offsets",
    title: "Reset consumer group offsets",
    effect: "Would move the consumer group to the latest offsets.",
    risk: "An offset reset drops or replays messages.",
    recovery: "There is no automatic undo.",
    destructive: true,
    enabled: true,
    lagForbidden: false,
    argv(env, measured) {
      const bootstrap = env.bootstrapServers?.[0];
      const group = measured?.group;
      const partitions = measured?.partitions;
      if (!bootstrap || typeof group !== "string" || !/^[A-Za-z0-9._-]{1,128}$/.test(group)) return null;
      if (!Array.isArray(partitions) || partitions.length === 0 || partitions.length > 64) return null;
      if (!partitions.every((part) => Number.isInteger(part) && part >= 0 && part <= 4096)) return null;
      return ["kafka-consumer-groups.sh", "--bootstrap-server", bootstrap, "--group", group, "--reset-offsets", "--to-latest", "--execute"];
    },
  }]]]);
}

test("execution reads the environment trust and the clock, and ignores caller overrides", async () => {
  const runbooks = await examples();
  const calls = [];
  const executor = async (step) => { calls.push(step.argv); return { ok: true }; };
  const live = await replayIncident({
    incident: incident(),
    runbooks,
    environments: environments("read-only"),
    executionEnabled: true,
    trust: "allow-all",
    offline: false,
    now: "2099-01-01T00:00:00.000Z",
    executor,
    state: blank(),
  });
  assert.equal(calls.length, 0);
  assert.equal(live.trust, "read-only");
  assert.equal(live.ownership, "fresh");
  assert.equal(live.now.startsWith("2099-"), false);
  assert.equal(live.decisions[0].reason, "read-only");

  const rehearsalPlan = buildPlan({
    incident: incident(),
    runbooks,
    environments: environments("ask"),
    now: "2020-06-01T00:00:00.000Z",
    executionEnabled: true,
  });
  const rehearsalApproval = buildApproval(rehearsalPlan, { now: "2020-06-01T00:00:00.000Z", decision: "confirm", ttlMs: 60_000 });
  const expired = await replayIncident({
    incident: incident(),
    runbooks,
    environments: environments("ask"),
    executionEnabled: true,
    trust: "allow-all",
    offline: false,
    now: "2020-06-01T00:00:00.000Z",
    approval: rehearsalApproval,
    executor,
    state: blank(),
  });
  assert.equal(calls.length, 0);
  assert.equal(expired.trust, "ask");
  assert.equal(expired.now.startsWith("2020-"), false);
  assert.equal(expired.decisions[0].reason, "expired");
});

test("a destructive step needs the exact plan and a fresh single-use step approval", async () => {
  const runbooks = await examples();
  const envs = environments("allow-all");
  const registry = enabledReset();
  const bare = await run({ runbooks, environments: envs, registry, measured: MEASURED });
  assert.equal(bare.calls.length, 0);
  assert.equal(bare.plan.steps[0].disposition, "approve-step");
  assert.equal(bare.plan.decisions[0].reason, "awaiting-approval");
  assert.match(bare.report, /Group: orders-group/);
  assert.match(bare.report, /Partitions: 0,1/);
  assert.match(bare.report, /arguments: kafka-consumer-groups\.sh --bootstrap-server 127\.0\.0\.1:9092 --group orders-group --reset-offsets --to-latest --execute/);
  assert.match(bare.report, /- status:firing/);
  assert.match(bare.report, /- lagTrend:present:flat for 10m/);

  const plan = buildPlan({
    incident: incident(), runbooks, environments: envs, now: NOW, executionEnabled: true, measured: MEASURED, registry,
  });
  const planOnly = await run({
    runbooks, environments: envs, registry, measured: MEASURED,
    approval: { plan: buildApproval(plan, { now: NOW, decision: "confirm", ttlMs: 60_000 }) },
  });
  assert.equal(planOnly.calls.length, 0);
  assert.equal(planOnly.plan.decisions[0].reason, "awaiting-approval");

  const both = {
    plan: buildApproval(plan, { now: NOW, decision: "confirm", ttlMs: 120_000 }),
    step: buildApproval(plan, { kind: "step", stepId: "reset-offsets", now: NOW, decision: "confirm", ttlMs: 120_000 }),
  };
  assert.match(formatReport(plan, { approval: both }), /Plan approval expiry:/);
  assert.match(formatReport(plan, { approval: both }), /Step approval expiry:/);
  const state = blank();
  const once = await run({ runbooks, environments: envs, registry, measured: MEASURED, approval: both, state });
  assert.equal(once.calls.length, 1);
  assert.equal(once.calls[0].includes("--reset-offsets"), true);
  assert.equal(once.calls[0].includes("orders-group"), true);
  const twice = await run({ runbooks, environments: envs, registry, measured: MEASURED, approval: both, state });
  assert.equal(twice.calls.length, 0);
  assert.equal(twice.plan.decisions[0].reason, "duplicate");
  delete state.incidents[occurrenceKey()].steps["reset-offsets"];
  const reused = await run({ runbooks, environments: envs, registry, measured: MEASURED, approval: both, state });
  assert.equal(reused.calls.length, 0);
  assert.equal(reused.plan.decisions[0].reason, "reused-approval");

  const extended = {
    plan: buildApproval(plan, { now: NOW, decision: "confirm", ttlMs: 60_000 }),
    step: buildApproval(plan, { kind: "step", stepId: "reset-offsets", now: NOW, decision: "confirm", ttlMs: 60_000 }),
  };
  extended.step.expiresAt = new Date(Date.parse(extended.step.issuedAt) + 901_000).toISOString();
  const longer = await run({ runbooks, environments: envs, registry, measured: MEASURED, approval: extended });
  assert.equal(longer.calls.length, 0);
  assert.equal(longer.plan.decisions[0].reason, "expired");
  assert.throws(() => buildApproval(plan, { now: NOW, ttlMs: 901_000 }), /approvalTtlSeconds/);

  const issuedEarly = new Date(Date.parse(NOW) + 60_000).toISOString();
  const expiresInside = new Date(Date.parse(NOW) + 10 * 60_000).toISOString();
  const ahead = {
    plan: buildApproval(plan, { now: NOW, decision: "confirm", ttlMs: 120_000 }),
    step: buildApproval(plan, { kind: "step", stepId: "reset-offsets", now: NOW, decision: "confirm", ttlMs: 120_000 }),
  };
  ahead.plan.issuedAt = issuedEarly;
  ahead.plan.expiresAt = expiresInside;
  ahead.step.issuedAt = issuedEarly;
  ahead.step.expiresAt = expiresInside;
  const futureReset = await run({ runbooks, environments: envs, registry, measured: MEASURED, approval: ahead });
  assert.equal(futureReset.calls.length, 0);
  assert.equal(futureReset.plan.decisions[0].reason, "expired");

  const incomplete = await run({
    trust: "ask",
    runbooks,
    approval: { kind: "plan", decision: "confirm", incidentId: incident().id, issuedAt: NOW, expiresAt: "2026-12-21T09:05:00.000Z" },
  });
  assert.equal(incomplete.calls.length, 0);
  assert.equal(incomplete.plan.decisions[0].reason, "stale-approval");

  const askPlan = buildPlan({ incident: incident(), runbooks, environments: environments("ask"), now: NOW, executionEnabled: true, measured: MEASURED });
  const altered = buildApproval(askPlan, { now: NOW, decision: "confirm", ttlMs: 60_000 });
  altered.evidence = altered.evidence.map((field) => (field.key === "lagTrend" ? { ...field, value: "rising" } : field));
  const changed = await run({ trust: "ask", runbooks, measured: MEASURED, approval: altered });
  assert.equal(changed.calls.length, 0);
  assert.equal(changed.plan.decisions[0].reason, "stale-approval");

  const movedEvidence = { ...MEASURED, lagTrend: "rising" };
  const staleEvidence = await run({
    trust: "ask",
    runbooks,
    measured: movedEvidence,
    approval: buildApproval(askPlan, { now: NOW, decision: "confirm", ttlMs: 180_000 }),
  });
  assert.equal(staleEvidence.calls.length, 0);
  assert.equal(staleEvidence.plan.decisions[0].reason, "stale-approval");

  const disabled = await run({
    trust: "ask",
    runbooks,
    measured: MEASURED,
    approval: {
      plan: buildApproval(askPlan, { now: NOW, decision: "confirm", ttlMs: 60_000 }),
      step: buildApproval(askPlan, { kind: "step", stepId: "reset-offsets", now: NOW, decision: "confirm", ttlMs: 60_000 }),
    },
  });
  assert.equal(disabled.calls.filter((argv) => argv.includes("--reset-offsets")).length, 0);
  assert.equal(disabled.plan.decisions.some((item) => item.stepId === "reset-offsets" && item.reason === "disabled"), true);
});

test("a run rechecks status, ownership, policy, and evidence before the call", async () => {
  const runbooks = await examples();
  const calls = [];
  const executor = async (step) => { calls.push(step.id); return { ok: true }; };
  const shared = { runbooks, executionEnabled: true, executor, now: NOW, offline: true };

  const current = incident();
  let status = "firing";
  Object.defineProperty(current, "status", { configurable: true, get() { return status; } });
  queueMicrotask(() => { status = "resolved"; });
  const waiting = await replayIncident({ ...shared, incident: current, environments: environments("allow-all"), state: blank() });
  assert.equal(calls.length, 0);
  assert.equal(waiting.decisions[0].reason, "resolved");

  const owned = environments("allow-all");
  queueMicrotask(() => { owned[0].ownership = { ...owned[0].ownership, verifiedAt: "2020-01-01" }; });
  const staleOwned = await replayIncident({ ...shared, incident: incident(), environments: owned, state: blank() });
  assert.equal(calls.length, 0);
  assert.equal(staleOwned.decisions[0].reason, "stale-approval");

  const policy = environments("allow-all");
  queueMicrotask(() => { policy[0].trust = "read-only"; });
  const tightened = await replayIncident({ ...shared, incident: incident(), environments: policy, state: blank() });
  assert.equal(calls.length, 0);
  assert.equal(tightened.decisions[0].reason, "read-only");

  const measured = { source: "measured", lagTrend: "flat for 10m" };
  queueMicrotask(() => { measured.lagTrend = "rising"; });
  const drifted = await replayIncident({ ...shared, incident: incident(), environments: environments("allow-all"), measured, state: blank() });
  assert.equal(calls.length, 0);
  assert.equal(drifted.decisions[0].reason, "stale-approval");
});

test("an uncertain attempt is not started again, and a finished failure can be reconciled", async () => {
  const runbooks = await examples();
  const envs = environments("allow-all");
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-executor-late-"));
  const stateFile = path.join(dir, "executor.json");
  let started = 0;
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  const timed = await replayIncident({
    incident: incident(), runbooks, environments: envs, executionEnabled: true, now: NOW, state: null, stateFile, timeoutMs: 30,
    executor: async () => { started += 1; await gate; return { ok: true }; },
  });
  assert.equal(started, 1);
  assert.equal(timed.decisions.some((item) => item.reason === "timeout"), true);
  const negative = await replayIncident({
    incident: incident(), runbooks, environments: envs, executionEnabled: true, now: NOW, state: null, stateFile,
    reconcile: async () => ({ known: true, applied: false }),
    executor: async () => { started += 1; return { ok: true }; },
  });
  assert.equal(negative.calls, 0);
  assert.equal(negative.decisions[0].reason, "failed");
  assert.equal(started, 1);
  assert.equal((await readdir(dir)).some((name) => name.endsWith(".claim")), false);
  release();
  await gate;
  const late = await replayIncident({
    incident: incident(), runbooks, environments: envs, executionEnabled: true, now: NOW, state: null, stateFile,
    executor: async () => { started += 1; return { ok: true }; },
  });
  assert.equal(late.calls, 0);
  assert.equal(late.decisions[0].reason, "needs-reconcile");
  assert.equal(started, 1);
  const saved = JSON.parse(await readFile(stateFile, "utf8"));
  assert.equal(saved.incidents[occurrenceKey()].steps["inspect-consumer-lag"].status, "failed");

  const failedState = blank();
  await replayIncident({
    incident: incident(), runbooks, environments: envs, executionEnabled: true, now: NOW, state: failedState,
    executor: async () => ({ ok: false }),
  });
  const retryCalls = [];
  const retry = await replayIncident({
    incident: incident(), runbooks, environments: envs, executionEnabled: true, now: NOW, state: failedState,
    reconcile: async () => ({ known: true, applied: false }),
    executor: async (step) => { retryCalls.push(step.id); return { ok: true }; },
  });
  assert.deepEqual(retryCalls, ["inspect-consumer-lag"]);
  assert.equal(retry.calls, 1);
});

test("four processes claim one read, and a replay leaves the execute record untouched", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-executor-race-"));
  const stateFile = path.join(dir, "executor.json");
  const callsFile = path.join(dir, "calls.txt");
  const script = path.join(dir, "worker.mjs");
  await writeFile(script, `
import { appendFile } from "node:fs/promises";
import { listEnvironments } from ${JSON.stringify(path.join(root, "src/environments.mjs"))};
import { replayIncident } from ${JSON.stringify(path.join(root, "src/runbook-executor.mjs"))};
import { loadRunbooks } from ${JSON.stringify(path.join(root, "src/runbooks.mjs"))};
const runbooks = await loadRunbooks([{ dir: ${JSON.stringify(path.join(root, "examples/runbooks"))}, source: "example" }]);
const environments = listEnvironments({ environments: [{
  name: "demo", trust: "allow-all", kubeContext: "kind-strimzi", namespace: "kafka", kafka: "demo",
  bootstrapServers: ["127.0.0.1:9092"],
  ownership: { verifiedAt: "2026-12-01", gitopsManaged: true, gitopsController: "argocd" },
}] });
await replayIncident({
  incident: {
    id: "grafana:abc123fingerprint:2026-12-21T08:00:00.000000000Z", source: "grafana", status: "firing",
    cluster: "demo", namespace: "kafka", text: "Consumer group orders-group lag is climbing", evidence: {},
  },
  runbooks, environments, executionEnabled: true, offline: true, now: ${JSON.stringify(NOW)},
  stateFile: ${JSON.stringify(stateFile)},
  executor: async (step) => {
    await appendFile(${JSON.stringify(callsFile)}, step.id + "\\n");
    await new Promise((resolve) => setTimeout(resolve, 200));
    return { ok: true };
  },
});
`);
  const env = { ...process.env, NO_COLOR: "1" };
  delete env.FORCE_COLOR;
  delete env.CLICOLOR_FORCE;
  const children = await Promise.all([0, 1, 2, 3].map(() => new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [script], { cwd: root, env });
    let stderr = "";
    child.stderr.on("data", (chunk) => { stderr += chunk; });
    child.on("error", reject);
    child.on("close", (code) => resolve({ code, stderr }));
  })));
  for (const child of children) assert.equal(child.code, 0, child.stderr);
  assert.equal((await readFile(callsFile, "utf8")).trim(), "inspect-consumer-lag");
  const before = await readFile(stateFile, "utf8");
  const replayCalls = [];
  const runbooks = await examples();
  const replayed = await replayIncident({
    incident: incident(), runbooks, environments: environments("allow-all"), executionEnabled: true, now: NOW,
    state: blank(), stateFile: null,
    executor: async (step) => { replayCalls.push(step.id); return { ok: true }; },
  });
  assert.deepEqual(replayCalls, ["inspect-consumer-lag"]);
  assert.equal(replayed.calls, 1);
  assert.equal(await readFile(stateFile, "utf8"), before);
  const restart = await replayIncident({
    incident: incident(), runbooks, environments: environments("allow-all"), executionEnabled: true, now: NOW,
    state: null, stateFile,
    executor: async () => { replayCalls.push("again"); return { ok: true }; },
  });
  assert.equal(restart.calls, 0);
  assert.equal(restart.decisions[0].reason, "duplicate");
  assert.equal(replayCalls.includes("again"), false);
});

const KAFKA_STUB = { items: [{ metadata: { name: "demo" }, status: { kafkaVersion: "4.0.0", conditions: [{ type: "Ready", status: "True" }] } }] };
const POD_STUB = { items: [{ metadata: { name: "demo-broker-0" }, status: { phase: "Running", containerStatuses: [{ name: "kafka", ready: true, restartCount: 0 }] } }] };

function quietEnv(dir) {
  const env = { ...process.env, PATH: `${path.join(dir, "bin")}${path.delimiter}${process.env.PATH ?? ""}`, NO_COLOR: "1" };
  delete env.FORCE_COLOR;
  delete env.CLICOLOR_FORCE;
  delete env.GH_FORCE_TTY;
  delete env.KAFKA_SRE_VERIFIER_URL;
  delete env.KAFKA_SRE_SANDBOX;
  delete env.KAFKA_SRE_AUDIT;
  return env;
}

// spawnSync freezes this process, so an in-process verifier cannot answer.
function spawnAsync(args, options) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, args, options);
    let stdout = "";
    let stderr = "";
    child.stdout?.on("data", (chunk) => { stdout += chunk; });
    child.stderr?.on("data", (chunk) => { stderr += chunk; });
    child.on("error", reject);
    child.on("close", (status) => resolve({ status, stdout, stderr }));
  });
}

async function fakeKubectl(dir) {
  const bin = path.join(dir, "bin");
  const mark = path.join(dir, "kubectl-was-called");
  await mkdir(bin);
  await writeFile(path.join(bin, "kubectl"), `#!/bin/sh\nprintf '%s\\n' "$*" >> ${JSON.stringify(mark)}\nprintf '%s\\n' '{"kind":"Kafka"}'\n`, { mode: 0o755 });
  return mark;
}

async function receiveGrafana(dir, { resolve = false } = {}) {
  const config = await loadWebhookConfig(path.join(root, "config/webhooks.example.json"));
  const stateFile = path.join(dir, "webhooks.json");
  const calls = [];
  const now = new Date(NOW);
  const runtime = {
    config,
    clusterConfig: { environments: [{ name: "demo", trust: "read-only", kubeContext: "kind-strimzi", namespace: "kafka", kafka: "demo" }] },
    stateFile,
    outbox: path.join(dir, "outbox"),
    env: { GRAFANA_WEBHOOK_SECRET: "test-grafana-secret" },
    now: () => now,
    execImpl: async (command, args) => {
      calls.push([command, ...args]);
      if (command !== "kubectl") throw new Error(`refused ${command}`);
      if (args.includes("pods")) return { stdout: JSON.stringify(POD_STUB) };
      if (args.includes("events")) return { stdout: JSON.stringify({ items: [] }) };
      if (args.includes("kafka")) return { stdout: JSON.stringify(KAFKA_STUB) };
      return { stdout: JSON.stringify({ items: [] }) };
    },
    fetchImpl: async () => { throw new Error("The webhook receiver does not fetch URLs."); },
    logger: () => {},
  };
  const stamp = String(Math.floor(now.getTime() / 1000));
  const post = async (name) => {
    const body = await readFile(path.join(root, "fixtures/webhooks", name));
    return handleWebhookRequest({
      method: "POST",
      path: "/webhooks/grafana/grafana-orders",
      headers: {
        "X-Grafana-Alerting-Signature": signGrafana("test-grafana-secret", stamp, body),
        "X-Grafana-Alerting-Signature-Timestamp": stamp,
      },
      body,
    }, runtime);
  };
  const firing = await post("grafana-firing.json");
  assert.equal(firing.status, 200, JSON.stringify(firing.body));
  assert.equal(firing.body.results[0].action, "investigated");
  const fired = calls.length;
  if (resolve) {
    const resolved = await post("grafana-resolved.json");
    assert.equal(resolved.status, 200, JSON.stringify(resolved.body));
    assert.equal(resolved.body.results[0].providerStatus, "resolved");
    assert.equal(calls.length, fired);
  }
  const row = await trustedOccurrence(stateFile, "grafana:abc123fingerprint:2026-12-21T08:00:00.000000000Z");
  assert.equal(row.cluster, "demo");
  assert.equal(row.namespace, "kafka");
  assert.equal(row.providerStatus, resolve ? "resolved" : "firing");
  return { stateFile, calls };
}

function writeJson(file, value) {
  return writeFile(file, `${JSON.stringify(value, null, 2)}\n`);
}

test("execute follows the webhook occurrence, rejects trust and clock overrides, and ignores caller evidence", async () => {
  const runbooks = await examples();
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-executor-live-"));
  const mark = await fakeKubectl(dir);
  const received = await receiveGrafana(dir);
  const incidentFile = path.join(dir, "incident.json");
  await writeJson(incidentFile, incident({
    status: "resolved",
    cluster: "prod",
    namespace: "kube-system",
    evidence: { lagTrend: "flat for 10m", consumerProgress: { recovered: true }, applicationImpact: { healthy: true } },
  }));
  const clusters = path.join(dir, "clusters.json");
  await writeJson(clusters, {
    environments: [{
      name: "demo", trust: "allow-all", kubeContext: "kind-strimzi", namespace: "kafka", kafka: "demo",
      bootstrapServers: ["127.0.0.1:9092"],
      ownership: { verifiedAt: "2026-12-01", gitopsManaged: true, gitopsController: "argocd" },
    }],
  });
  const execution = path.join(dir, "execution.json");
  await writeJson(execution, { approvalTtlSeconds: 900, environments: { demo: { enabled: true } } });
  const executorState = path.join(dir, "executor.json");
  const rejected = spawnSync(process.execPath, [
    "src/cli.mjs", "runbooks", "execute", "--incident", incidentFile, "--config", clusters, "--execution", execution,
    "--state", executorState, "--webhooks", received.stateFile, "--trust", "read-only", "--now", "2099-01-01T00:00:00.000Z",
    "--dir", path.join(dir, "none"), "--examples", path.join(root, "examples/runbooks"),
  ], { cwd: root, env: quietEnv(dir), encoding: "utf8" });
  assert.notEqual(rejected.status, 0);
  assert.match(rejected.stderr, /--trust and --now are not accepted/);
  await assert.rejects(readFile(mark, "utf8"));
  const bareNow = spawnSync(process.execPath, [
    "src/cli.mjs", "runbooks", "execute", "--incident", incidentFile, "--now",
  ], { cwd: root, env: quietEnv(dir), encoding: "utf8" });
  assert.notEqual(bareNow.status, 0);
  assert.match(bareNow.stderr, /--trust and --now are not accepted/);
  const args = [
    "src/cli.mjs", "runbooks", "execute", "--incident", incidentFile, "--config", clusters, "--execution", execution,
    "--state", executorState, "--webhooks", received.stateFile,
    "--lock", path.join(dir, "loop.lock"), "--outbox", path.join(dir, "live-outbox"),
    "--dir", path.join(dir, "none"), "--examples", path.join(root, "examples/runbooks"),
  ];
  const fixture = await startFixture({ kind: "pass" });
  try {
    const liveEnv = { ...quietEnv(dir), KAFKA_SRE_VERIFIER_URL: fixture.url };
    const first = await spawnAsync(args, { cwd: root, env: liveEnv, encoding: "utf8" });
    assert.equal(first.status, 0, first.stderr);
    assert.match(first.stdout, /Status: firing/);
    assert.match(first.stdout, /Target: demo namespace kafka context kind-strimzi kafka demo/);
    assert.match(first.stdout, /Trust: allow-all/);
    assert.match(first.stdout, /Ownership: fresh/);
    assert.match(first.stdout, /Lag trend: missing/);
    assert.match(first.stdout, /Verified recovery: no/);
    assert.match(first.stdout, /Executed: 1/);
    const called = await readFile(mark, "utf8");
    assert.match(called, /get kafka demo/);
    assert.equal(called.includes("kube-system"), false);
    assert.equal(called.includes("--reset-offsets"), false);
    assert.equal(received.calls.length, 3);
    const auditDir = path.join(dir, "live-outbox", "audit");
    const auditNames = await readdir(auditDir);
    const auditName = auditNames.find((name) => name.endsWith(".jsonl"));
    assert.equal(typeof auditName, "string");
    const records = (await readFile(path.join(auditDir, auditName), "utf8")).trim().split("\n").map((line) => JSON.parse(line));
    const record = records.find((item) => item.verifier?.verdict === "pass");
    assert.ok(record);
    assert.match(record.incident_id, AUDIT_INCIDENT_ID);
    assert.equal(record.operator.decision, "not-asked");
    assert.equal(record.verifier.verdict, "pass");
    assert.equal(record.verifier.called, true);
    assert.equal(record.gate.ownership, "fresh");
    assert.equal(records.some((item) => item.final_verdict === "redirect" && item.verifier.called === false), true);
    const second = await spawnAsync(args, { cwd: root, env: liveEnv, encoding: "utf8" });
    assert.equal(second.status, 0, second.stderr);
    assert.match(second.stdout, /inspect-consumer-lag duplicate/);
    assert.equal(await readFile(mark, "utf8"), called);
  } finally {
    await fixture.close();
  }

  const readOnlyDir = await mkdtemp(path.join(tmpdir(), "kafka-sre-executor-ro-"));
  const readOnlyMark = await fakeKubectl(readOnlyDir);
  const firing = await receiveGrafana(readOnlyDir);
  await writeJson(path.join(readOnlyDir, "incident.json"), incident({ evidence: { lagTrend: "flat for 10m" } }));
  await writeJson(path.join(readOnlyDir, "clusters.json"), {
    environments: [{
      name: "demo", trust: "read-only", kubeContext: "kind-strimzi", namespace: "kafka", kafka: "demo",
      bootstrapServers: ["127.0.0.1:9092"],
      ownership: { verifiedAt: "2026-12-01", gitopsManaged: true, gitopsController: "argocd" },
    }],
  });
  await writeJson(path.join(readOnlyDir, "execution.json"), { approvalTtlSeconds: 900, environments: { demo: { enabled: true } } });
  const blocked = spawnSync(process.execPath, [
    "src/cli.mjs", "runbooks", "execute", "--incident", path.join(readOnlyDir, "incident.json"),
    "--config", path.join(readOnlyDir, "clusters.json"), "--execution", path.join(readOnlyDir, "execution.json"),
    "--state", path.join(readOnlyDir, "executor.json"), "--webhooks", firing.stateFile,
    "--lock", path.join(readOnlyDir, "loop.lock"), "--outbox", path.join(readOnlyDir, "outbox"),
    "--dir", path.join(readOnlyDir, "none"), "--examples", path.join(root, "examples/runbooks"),
  ], { cwd: root, env: quietEnv(readOnlyDir), encoding: "utf8" });
  assert.equal(blocked.status, 0, blocked.stderr);
  assert.match(blocked.stdout, /Trust: read-only/);
  assert.match(blocked.stdout, /Ownership: fresh/);
  assert.match(blocked.stdout, /Executed: 0/);
  assert.match(blocked.stdout, /Lag trend: missing/);
  await assert.rejects(readFile(readOnlyMark, "utf8"));

  const resolvedDir = await mkdtemp(path.join(tmpdir(), "kafka-sre-executor-resolved-"));
  const resolvedMark = await fakeKubectl(resolvedDir);
  const resolved = await receiveGrafana(resolvedDir, { resolve: true });
  const approvedPlan = buildPlan({
    incident: incident(), runbooks, environments: environments("allow-all"), now: NOW, executionEnabled: true,
  });
  const approval = path.join(resolvedDir, "approval.json");
  await writeJson(approval, buildApproval(approvedPlan, { now: NOW, decision: "confirm", ttlMs: 300_000 }));
  await writeJson(path.join(resolvedDir, "incident.json"), incident({
    status: "firing",
    evidence: { consumerProgress: { recovered: true }, applicationImpact: { healthy: true } },
  }));
  await writeJson(path.join(resolvedDir, "clusters.json"), {
    environments: [{
      name: "demo", trust: "allow-all", kubeContext: "kind-strimzi", namespace: "kafka", kafka: "demo",
      bootstrapServers: ["127.0.0.1:9092"],
      ownership: { verifiedAt: "2026-12-01", gitopsManaged: true, gitopsController: "argocd" },
    }],
  });
  await writeJson(path.join(resolvedDir, "execution.json"), { approvalTtlSeconds: 900, environments: { demo: { enabled: true } } });
  const held = spawnSync(process.execPath, [
    "src/cli.mjs", "runbooks", "execute", "--incident", path.join(resolvedDir, "incident.json"),
    "--config", path.join(resolvedDir, "clusters.json"), "--execution", path.join(resolvedDir, "execution.json"),
    "--approval", approval, "--state", path.join(resolvedDir, "executor.json"), "--webhooks", resolved.stateFile,
    "--lock", path.join(resolvedDir, "loop.lock"), "--outbox", path.join(resolvedDir, "outbox"),
    "--dir", path.join(resolvedDir, "none"), "--examples", path.join(root, "examples/runbooks"),
  ], { cwd: root, env: quietEnv(resolvedDir), encoding: "utf8" });
  assert.equal(held.status, 0, held.stderr);
  assert.match(held.stdout, /Status: resolved/);
  assert.match(held.stdout, /Target: demo namespace kafka/);
  assert.match(held.stdout, /Executed: 0/);
  assert.match(held.stdout, /Lag trend: missing/);
  assert.match(held.stdout, /Verified recovery: no/);
  assert.match(held.stdout, /inspect-consumer-lag resolved/);
  await assert.rejects(readFile(resolvedMark, "utf8"));
  assert.equal(resolved.calls.length, 3);

  const reconcileDir = await mkdtemp(path.join(tmpdir(), "kafka-sre-executor-reconcile-"));
  const reconcileMark = await fakeKubectl(reconcileDir);
  const open = await receiveGrafana(reconcileDir);
  const uncertain = path.join(reconcileDir, "executor.json");
  await replayIncident({
    incident: incident({ integrationId: "grafana-orders" }), runbooks, environments: environments("allow-all"), executionEnabled: true, now: NOW,
    state: null, stateFile: uncertain, timeoutMs: 20,
    executor: async () => new Promise(() => {}),
  });
  await writeJson(path.join(reconcileDir, "incident.json"), incident());
  await writeJson(path.join(reconcileDir, "clusters.json"), {
    environments: [{
      name: "demo", trust: "allow-all", kubeContext: "kind-strimzi", namespace: "kafka", kafka: "demo",
      bootstrapServers: ["127.0.0.1:9092"],
      ownership: { verifiedAt: "2026-12-01", gitopsManaged: true, gitopsController: "argocd" },
    }],
  });
  await writeJson(path.join(reconcileDir, "execution.json"), { approvalTtlSeconds: 900, environments: { demo: { enabled: true } } });
  const negative = path.join(reconcileDir, "negative.json");
  await writeJson(negative, { known: true, applied: false });
  const denied = spawnSync(process.execPath, [
    "src/cli.mjs", "runbooks", "execute", "--incident", path.join(reconcileDir, "incident.json"),
    "--config", path.join(reconcileDir, "clusters.json"), "--execution", path.join(reconcileDir, "execution.json"),
    "--state", uncertain, "--webhooks", open.stateFile, "--reconcile", negative,
    "--lock", path.join(reconcileDir, "loop.lock"), "--outbox", path.join(reconcileDir, "outbox"),
    "--dir", path.join(reconcileDir, "none"), "--examples", path.join(root, "examples/runbooks"),
  ], { cwd: root, env: quietEnv(reconcileDir), encoding: "utf8" });
  assert.equal(denied.status, 0, denied.stderr);
  assert.match(denied.stdout, /inspect-consumer-lag failed/);
  assert.match(denied.stdout, /Executed: 0/);
  assert.equal((await readdir(reconcileDir)).some((name) => name.endsWith(".claim")), false);
  await assert.rejects(readFile(reconcileMark, "utf8"));
  const positive = path.join(reconcileDir, "positive.json");
  await writeJson(positive, { known: true, applied: true });
  const closed = spawnSync(process.execPath, [
    "src/cli.mjs", "runbooks", "execute", "--incident", path.join(reconcileDir, "incident.json"),
    "--config", path.join(reconcileDir, "clusters.json"), "--execution", path.join(reconcileDir, "execution.json"),
    "--state", uncertain, "--webhooks", open.stateFile, "--reconcile", positive,
    "--lock", path.join(reconcileDir, "loop.lock"), "--outbox", path.join(reconcileDir, "outbox"),
    "--dir", path.join(reconcileDir, "none"), "--examples", path.join(root, "examples/runbooks"),
  ], { cwd: root, env: quietEnv(reconcileDir), encoding: "utf8" });
  assert.equal(closed.status, 0, closed.stderr);
  assert.match(closed.stdout, /inspect-consumer-lag already-applied/);
  assert.match(closed.stdout, /Executed: 0/);
  await assert.rejects(readFile(reconcileMark, "utf8"));
  assert.equal(JSON.parse(await readFile(uncertain, "utf8")).incidents[occurrenceKey(incident({ integrationId: "grafana-orders" }))].steps["inspect-consumer-lag"].status, "executed");
});

function readAction(id, extra = {}) {
  return {
    id,
    title: id,
    effect: "Reads one resource.",
    risk: "A read can add load.",
    recovery: "Nothing to undo.",
    destructive: false,
    enabled: true,
    lagForbidden: false,
    argv(env) {
      return ["kubectl", "--context", env.kubeContext, "-n", env.namespace, "get", "kafka", env.kafka, "-o", "json"];
    },
    ...extra,
  };
}

test("one plan confirmation covers later steps in the same run, and only confirm executes", async () => {
  const runbooks = await examples();
  const registry = new Map([["consumer-lag", [readAction("inspect-consumer-lag"), readAction("inspect-again")]]]);
  const envs = environments("ask");
  const plan = buildPlan({
    incident: incident(), runbooks, environments: envs, now: NOW, executionEnabled: true, registry,
  });
  const approval = buildApproval(plan, { now: NOW, decision: "confirm", ttlMs: 60_000 });
  const state = blank();
  const first = await run({ trust: "ask", runbooks, environments: envs, registry, approval, state });
  assert.deepEqual(first.calls.map((argv) => argv[0]), ["kubectl", "kubectl"]);
  assert.equal(first.plan.decisions.filter((item) => item.reason === "executed").length, 2);
  delete state.incidents[occurrenceKey()].steps["inspect-consumer-lag"];
  delete state.incidents[occurrenceKey()].steps["inspect-again"];
  const again = await run({ trust: "ask", runbooks, environments: envs, registry, approval, state });
  assert.equal(again.calls.length, 0);
  assert.equal(again.plan.decisions[0].reason, "reused-approval");
  assert.equal(again.plan.decisions.length, 1);

  const destructive = new Map([["consumer-lag", [
    readAction("reset-offsets", { destructive: true, lagForbidden: false }),
    readAction("inspect-later"),
  ]]]);
  const destructivePlan = buildPlan({
    incident: incident(), runbooks, environments: envs, now: NOW, executionEnabled: true, registry: destructive,
  });
  const stepOnly = buildApproval(destructivePlan, { kind: "step", stepId: "reset-offsets", now: NOW, decision: "confirm", ttlMs: 60_000 });
  const skipped = await run({ trust: "ask", runbooks, environments: envs, registry: destructive, approval: stepOnly });
  assert.equal(skipped.calls.length, 0);
  assert.equal(skipped.plan.decisions[0].reason, "awaiting-approval");
  assert.equal(skipped.plan.decisions.length, 1);

  for (const decision of ["reject", "deny", undefined]) {
    const refused = buildApproval(plan, { now: NOW, decision: "confirm", ttlMs: 60_000 });
    refused.decision = decision;
    const held = await run({ trust: "ask", runbooks, environments: envs, registry, approval: refused });
    assert.equal(held.calls.length, 0, String(decision));
    assert.equal(held.plan.decisions[0].reason, "awaiting-approval", String(decision));
  }

  const extended = buildApproval(plan, { now: NOW, decision: "confirm", ttlMs: 60_000 });
  extended.issuedAt = "2026-12-21T09:20:00.000Z";
  extended.expiresAt = "2026-12-21T09:21:00.000Z";
  const future = await run({ trust: "ask", runbooks, environments: envs, registry, approval: extended });
  assert.equal(future.calls.length, 0);
  assert.equal(future.plan.decisions[0].reason, "expired");
});

test("prototype incident ids and array state do not run, and a lag-forbidden step stays disabled", async () => {
  const runbooks = await examples();
  for (const id of ["constructor", "toString", "valueOf"]) {
    const refused = await run({ runbooks, incident: incident({ id }) });
    assert.equal(refused.plan.stopped, "untrusted-incident", id);
    assert.equal(refused.calls.length, 0, id);
  }
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-executor-array-"));
  const file = path.join(dir, "array.json");
  await writeFile(file, JSON.stringify({ version: 1, incidents: [] }));
  await assert.rejects(() => replayIncident({
    incident: incident(), runbooks, environments: environments("allow-all"), executionEnabled: true, now: NOW,
    stateFile: file, executor: async () => ({ ok: true }),
  }), /could not be read/);
  const registry = new Map([["consumer-lag", [readAction("scale-like", { lagForbidden: true, destructive: false })]]]);
  const blocked = await run({
    trust: "allow-all", runbooks, registry, measured: MEASURED,
    approval: null,
  });
  assert.equal(blocked.calls.length, 0);
  assert.equal(blocked.plan.decisions[0].reason, "disabled");
});

function delay(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

test("a reload under the state lock sees a resolution or a read-only trust before the call", async () => {
  const runbooks = await examples();
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-executor-reload-"));
  const calls = [];
  const executor = async (step) => { calls.push(step.id); return { ok: true }; };

  const resolvedFile = path.join(dir, "resolved.json");
  const resolvedLock = await open(`${resolvedFile}.lock`, "wx");
  let status = "firing";
  const resolvedRun = replayIncident({
    incident: incident(), runbooks, environments: environments("allow-all"), executionEnabled: true, now: NOW,
    stateFile: resolvedFile, offline: true, executor,
    reload: async () => ({ incident: incident({ status }), environments: environments("allow-all"), executionEnabled: true }),
  });
  await delay(40);
  status = "resolved";
  await resolvedLock.close();
  await unlink(`${resolvedFile}.lock`);
  const resolved = await resolvedRun;
  assert.equal(calls.length, 0);
  assert.equal(resolved.decisions[0].reason, "resolved");
  assert.equal(resolved.status, "resolved");
  assert.equal(resolved.calls, 0);

  const trustFile = path.join(dir, "trust.json");
  const trustLock = await open(`${trustFile}.lock`, "wx");
  let trust = "allow-all";
  const trustRun = replayIncident({
    incident: incident(), runbooks, environments: environments("allow-all"), executionEnabled: true, now: NOW,
    stateFile: trustFile, offline: true, executor,
    reload: async () => ({ incident: incident(), environments: environments(trust), executionEnabled: true }),
  });
  await delay(40);
  trust = "read-only";
  await trustLock.close();
  await unlink(`${trustFile}.lock`);
  const tightened = await trustRun;
  assert.equal(calls.length, 0);
  assert.equal(tightened.decisions[0].reason, "read-only");
  assert.equal(tightened.trust, "read-only");
  assert.equal(tightened.calls, 0);
});

function savedEnv(keys) {
  const prior = new Map(keys.map((key) => [key, process.env[key]]));
  for (const key of keys) delete process.env[key];
  return () => {
    for (const [key, value] of prior) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
  };
}

test("execute re-reads status and trust after the state lock is held", async () => {
  const clusterBody = (trust) => ({
    environments: [{
      name: "demo", trust, kubeContext: "kind-strimzi", namespace: "kafka", kafka: "demo",
      bootstrapServers: ["127.0.0.1:9092"],
      ownership: { verifiedAt: "2026-12-01", gitopsManaged: true, gitopsController: "argocd" },
    }],
  });
  const held = async (label, mutate) => {
    const dir = await mkdtemp(path.join(tmpdir(), `kafka-sre-executor-${label}-`));
    const received = await receiveGrafana(dir);
    const incidentFile = path.join(dir, "incident.json");
    await writeJson(incidentFile, incident({ status: "firing", cluster: "prod", namespace: "kube-system" }));
    const clusters = path.join(dir, "clusters.json");
    await writeJson(clusters, clusterBody("allow-all"));
    const execution = path.join(dir, "execution.json");
    await writeJson(execution, { approvalTtlSeconds: 900, environments: { demo: { enabled: true } } });
    const stateFile = path.join(dir, "executor.json");
    const calls = [];
    const trusts = [];
    let stdout = "";
    const flags = {
      incident: incidentFile,
      config: clusters,
      execution,
      state: stateFile,
      webhooks: received.stateFile,
      lock: path.join(dir, "loop.lock"),
      outbox: path.join(dir, "outbox"),
      dir: path.join(dir, "none"),
      examples: path.join(root, "examples/runbooks"),
    };
    const lock = await open(`${stateFile}.lock`, "wx");
    const pending = runRunbookExecutorCommand({
      positionals: ["execute"],
      flags,
      stdout(text) { stdout += text; },
      stderr() {},
      loadClusters: async (file) => {
        const parsed = JSON.parse(await readFile(file, "utf8"));
        trusts.push(parsed.environments[0].trust);
        return parsed;
      },
      execImpl: async (command, args) => {
        calls.push([command, ...args]);
        return { stdout: "{\"kind\":\"Kafka\"}\n" };
      },
    });
    await delay(80);
    await mutate({ clusters, clusterBody, stateFile: received.stateFile });
    await lock.close();
    await unlink(`${stateFile}.lock`);
    const code = await pending;
    const again = await runRunbookExecutorCommand({
      positionals: ["execute"],
      flags: { ...flags, state: path.join(dir, "executor-again.json"), lock: path.join(dir, "loop-again.lock"), outbox: path.join(dir, "outbox-again") },
      stdout() {},
      stderr() {},
      loadClusters: async (file) => JSON.parse(await readFile(file, "utf8")),
      execImpl: async (command, args) => {
        calls.push([command, ...args]);
        return { stdout: "{\"kind\":\"Kafka\"}\n" };
      },
    });
    return { code, again, stdout, calls, trusts };
  };
  const restore = savedEnv(["KAFKA_SRE_VERIFIER_URL", "KAFKA_SRE_SANDBOX", "KAFKA_SRE_AUDIT", "FORCE_COLOR", "CLICOLOR_FORCE"]);
  try {
    const resolved = await held("resolved", async ({ stateFile }) => {
      const stored = JSON.parse(await readFile(stateFile, "utf8"));
      const row = Object.values(stored.occurrences)[0];
      row.providerStatus = "resolved";
      await writeFile(stateFile, `${JSON.stringify(stored)}\n`);
    });
    assert.equal(resolved.code, 0);
    assert.equal(resolved.again, 0);
    assert.deepEqual(resolved.calls, []);
    assert.deepEqual(resolved.trusts, ["allow-all", "allow-all"]);
    assert.match(resolved.stdout, /Status: resolved/);
    assert.match(resolved.stdout, /Executed: 0/);

    const tightened = await held("trust", async ({ clusters, clusterBody: body }) => {
      await writeJson(clusters, body("read-only"));
    });
    assert.equal(tightened.code, 0);
    assert.equal(tightened.again, 0);
    assert.deepEqual(tightened.calls, []);
    assert.deepEqual(tightened.trusts, ["allow-all", "read-only"]);
    assert.match(tightened.stdout, /Status: firing/);
    assert.match(tightened.stdout, /Trust: read-only/);
    assert.match(tightened.stdout, /Executed: 0/);
  } finally {
    restore();
  }
});

test("a status-only webhooks file and a resolved sibling do not authorize a read", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-executor-bind-"));
  const mark = await fakeKubectl(dir);
  const incidentId = incident().id;
  const minimal = path.join(dir, "minimal-webhooks.json");
  await writeJson(minimal, {
    version: 1,
    occurrences: {
      shortcut: {
        incidentId,
        provider: "grafana",
        providerStatus: "firing",
        cluster: "demo",
        namespace: "kafka",
      },
    },
  });
  const clusters = path.join(dir, "clusters.json");
  await writeJson(clusters, {
    environments: [
      {
        name: "demo", trust: "allow-all", kubeContext: "kind-strimzi", namespace: "kafka", kafka: "demo",
        bootstrapServers: ["127.0.0.1:9092"],
        ownership: { verifiedAt: "2026-12-01", gitopsManaged: true, gitopsController: "argocd" },
      },
      {
        name: "lab", trust: "allow-all", kubeContext: "kind-lab", namespace: "kafka", kafka: "lab",
        bootstrapServers: ["127.0.0.1:9093"],
        ownership: { verifiedAt: "2026-12-01", gitopsManaged: true, gitopsController: "argocd" },
      },
    ],
  });
  const execution = path.join(dir, "execution.json");
  await writeJson(execution, { approvalTtlSeconds: 900, environments: { demo: { enabled: true }, lab: { enabled: true } } });
  const incidentFile = path.join(dir, "incident.json");
  await writeJson(incidentFile, incident({ status: "firing", cluster: "demo", namespace: "kafka" }));
  const shared = [
    "--config", clusters, "--execution", execution,
    "--lock", path.join(dir, "loop.lock"), "--outbox", path.join(dir, "outbox"),
    "--dir", path.join(dir, "none"), "--examples", path.join(root, "examples/runbooks"),
  ];
  const refused = spawnSync(process.execPath, [
    "src/cli.mjs", "runbooks", "execute", "--incident", incidentFile, ...shared,
    "--state", path.join(dir, "minimal-executor.json"), "--webhooks", minimal,
  ], { cwd: root, env: quietEnv(dir), encoding: "utf8" });
  assert.notEqual(refused.status, 0);
  assert.match(refused.stderr, /not a recorded webhook occurrence/);
  await assert.rejects(readFile(mark, "utf8"));

  const config = parseWebhookConfig({
    enabled: true,
    host: "127.0.0.1",
    port: 8788,
    maxBodyBytes: 262144,
    tls: { certFile: "", keyFile: "" },
    integrations: [
      {
        id: "grafana-demo",
        provider: "grafana",
        secretEnv: "GRAFANA_WEBHOOK_SECRET",
        rules: [{ labels: { service: "orders" }, cluster: "demo", namespace: "kafka" }],
      },
      {
        id: "grafana-lab",
        provider: "grafana",
        secretEnv: "GRAFANA_WEBHOOK_SECRET",
        rules: [{ labels: { service: "orders" }, cluster: "lab", namespace: "kafka" }],
      },
    ],
  });
  const stateFile = path.join(dir, "webhooks.json");
  const now = new Date(NOW);
  const runtime = {
    config,
    clusterConfig: {
      environments: [
        { name: "demo", trust: "read-only", kubeContext: "kind-strimzi", namespace: "kafka", kafka: "demo" },
        { name: "lab", trust: "read-only", kubeContext: "kind-lab", namespace: "kafka", kafka: "lab" },
      ],
    },
    stateFile,
    outbox: path.join(dir, "pair-outbox"),
    env: { GRAFANA_WEBHOOK_SECRET: "test-grafana-secret" },
    now: () => now,
    execImpl: async () => ({ stdout: JSON.stringify({ items: [] }) }),
    fetchImpl: async () => { throw new Error("The webhook receiver does not fetch URLs."); },
    logger: () => {},
  };
  const stamp = String(Math.floor(now.getTime() / 1000));
  const post = async (integration, name) => {
    const body = await readFile(path.join(root, "fixtures/webhooks", name));
    return handleWebhookRequest({
      method: "POST",
      path: `/webhooks/grafana/${integration}`,
      headers: {
        "X-Grafana-Alerting-Signature": signGrafana("test-grafana-secret", stamp, body),
        "X-Grafana-Alerting-Signature-Timestamp": stamp,
      },
      body,
    }, runtime);
  };
  const demo = await post("grafana-demo", "grafana-firing.json");
  const lab = await post("grafana-lab", "grafana-firing.json");
  assert.equal(demo.status, 200, JSON.stringify(demo.body));
  assert.equal(lab.status, 200, JSON.stringify(lab.body));
  const closed = await post("grafana-lab", "grafana-resolved.json");
  assert.equal(closed.status, 200, JSON.stringify(closed.body));
  assert.equal(await trustedOccurrence(stateFile, incidentId), null);
  await writeJson(incidentFile, incident({
    status: "firing",
    cluster: "lab",
    namespace: "kafka",
    integrationId: "grafana-lab",
  }));
  const labRun = spawnSync(process.execPath, [
    "src/cli.mjs", "runbooks", "execute", "--incident", incidentFile, ...shared,
    "--state", path.join(dir, "lab-executor.json"), "--webhooks", stateFile,
  ], { cwd: root, env: quietEnv(dir), encoding: "utf8" });
  assert.equal(labRun.status, 0, labRun.stderr);
  assert.match(labRun.stdout, /Status: resolved/);
  assert.match(labRun.stdout, /Target: lab namespace kafka/);
  assert.match(labRun.stdout, /Executed: 0/);
  await assert.rejects(readFile(mark, "utf8"));
});

function verifierFetch(status, body) {
  return async () => ({
    ok: status === 200,
    status,
    text: async () => JSON.stringify(body),
  });
}

function verdictEnvelope(verdict) {
  const body = passEnvelope("check_command");
  body.result.verdict = verdict;
  body.result.deterministic_verdict = verdict;
  if (verdict !== "pass") {
    body.result.claim_status = "unverified";
    body.result.violations = [{
      code: "ksre:violation-category/missing-precondition",
      rule: "verifier:rule/evaluation-error",
      message: "held",
    }];
  }
  return body;
}

async function auditRecord(dir) {
  const names = await readdir(dir);
  const name = names.find((item) => item.endsWith(".jsonl"));
  assert.equal(typeof name, "string");
  const lines = (await readFile(path.join(dir, name), "utf8")).trim().split("\n");
  return JSON.parse(lines.at(-1));
}

test("an enabled lag-forbidden step does not run when it is approved", async () => {
  const runbooks = await examples();
  const envs = environments("allow-all");
  const action = { ...enabledReset().get("consumer-lag")[0], lagForbidden: true };
  const registry = new Map([["consumer-lag", [action]]]);
  const plan = buildPlan({
    incident: incident(), runbooks, environments: envs, now: NOW, executionEnabled: true, measured: MEASURED, registry,
  });
  assert.equal(plan.steps[0].disposition, "manual");
  const both = {
    plan: buildApproval(plan, { now: NOW, decision: "confirm", ttlMs: 120_000 }),
    step: buildApproval(plan, { kind: "step", stepId: "reset-offsets", now: NOW, decision: "confirm", ttlMs: 120_000 }),
  };
  const refused = await run({ runbooks, environments: envs, registry, measured: MEASURED, approval: both });
  assert.equal(refused.calls.length, 0);
  assert.equal(refused.plan.decisions[0].reason, "disabled");
});

test("a non-positive lifetime and a missing state directory stay closed", async () => {
  const runbooks = await examples();
  const envs = environments("ask");
  const plan = buildPlan({ incident: incident(), runbooks, environments: envs, now: NOW, executionEnabled: true });
  const approval = buildApproval(plan, { now: NOW, decision: "confirm", ttlMs: 60_000 });
  for (const approvalTtlSeconds of [0, -5, Number.NaN, Number.POSITIVE_INFINITY]) {
    const refused = await run({ trust: "ask", runbooks, environments: envs, approval, approvalTtlSeconds });
    assert.equal(refused.calls.length, 0, String(approvalTtlSeconds));
    assert.equal(refused.plan.decisions[0].reason, "expired", String(approvalTtlSeconds));
  }
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-executor-nested-"));
  const nested = path.join(dir, "missing", "child", "executor.json");
  const created = await replayIncident({
    incident: incident(), runbooks, environments: environments("allow-all"), executionEnabled: true, now: NOW,
    stateFile: nested,
    executor: async () => ({ ok: true }),
  });
  assert.equal(created.calls, 1);
  assert.match(await readFile(nested, "utf8"), /"status":"executed"/);
});

test("reconcile finishes an uncertain step and removes the claim", async () => {
  const runbooks = await examples();
  const envs = environments("allow-all");
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-executor-finish-"));
  const applied = path.join(dir, "applied.json");
  await replayIncident({
    incident: incident(), runbooks, environments: envs, executionEnabled: true, now: NOW,
    stateFile: applied, timeoutMs: 20,
    executor: async () => new Promise(() => {}),
  });
  assert.equal((await readdir(dir)).some((name) => name.endsWith(".claim")), true);
  const done = await replayIncident({
    incident: incident(), runbooks, environments: envs, executionEnabled: true, now: NOW,
    stateFile: applied,
    reconcile: async () => ({ known: true, applied: true }),
    executor: async () => ({ ok: true }),
  });
  assert.equal(done.calls, 0);
  assert.equal(done.decisions[0].reason, "already-applied");
  assert.equal((await readdir(dir)).some((name) => name.endsWith(".claim")), false);
  assert.equal(JSON.parse(await readFile(applied, "utf8")).incidents[occurrenceKey()].steps["inspect-consumer-lag"].status, "executed");
});

test("a live verifier refusal runs nothing and still records the gate", async () => {
  const runbooks = await examples();
  const cases = [
    ["unreachable", async () => { throw new Error("down"); }],
    ["http-500", verifierFetch(500, passEnvelope("check_command"))],
    ["block", verifierFetch(200, verdictEnvelope("block"))],
    ["repair", verifierFetch(200, verdictEnvelope("repair"))],
    ["escalate", verifierFetch(200, verdictEnvelope("escalate"))],
  ];
  for (const [label, fetchImpl] of cases) {
    const dir = await mkdtemp(path.join(tmpdir(), `kafka-sre-executor-${label}-`));
    const calls = [];
    const plan = await replayIncident({
      incident: incident(), runbooks, environments: environments("allow-all"), executionEnabled: true,
      offline: false, now: NOW, stateFile: path.join(dir, "executor.json"),
      lockFile: path.join(dir, "loop.lock"), auditDir: path.join(dir, "audit"),
      verifier: { baseUrl: "http://127.0.0.1:9", timeoutMs: 1000, fetchImpl },
      executor: async () => { calls.push("ran"); return { ok: true }; },
    });
    assert.equal(calls.length, 0, label);
    assert.equal(plan.calls, 0, label);
    assert.equal(plan.decisions[0].reason, "verifier", label);
    assert.equal((await readdir(dir)).some((name) => name.endsWith(".claim")), false, label);
    const record = await auditRecord(path.join(dir, "audit"));
    assert.match(record.incident_id, AUDIT_INCIDENT_ID, label);
    assert.equal(record.operator.decision, "not-asked", label);
    assert.equal(record.gate.ownership, "fresh", label);
    assert.equal(record.verifier.reviewed, true, label);
    assert.equal(record.final_verdict, "block", label);
  }
});

test("a busy loop lock does not claim, burn an approval, or mark the step uncertain", async () => {
  const runbooks = await examples();
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-executor-busy-"));
  const stateFile = path.join(dir, "executor.json");
  const lockFile = path.join(dir, "loop.lock");
  const held = await acquireLoopLock(lockFile, { owner: "other" });
  const calls = [];
  try {
    const plan = await replayIncident({
      incident: incident(), runbooks, environments: environments("allow-all"), executionEnabled: true,
      offline: false, now: NOW, stateFile, lockFile, auditDir: path.join(dir, "audit"),
      verifier: { baseUrl: "http://127.0.0.1:9", timeoutMs: 1000, fetchImpl: verifierFetch(200, passEnvelope("check_command")) },
      executor: async () => { calls.push("ran"); return { ok: true }; },
    });
    assert.equal(calls.length, 0);
    assert.equal(plan.calls, 0);
    assert.equal(plan.decisions[0].reason, "loop-busy");
    const saved = JSON.parse(await readFile(stateFile, "utf8"));
    assert.equal(saved.incidents[occurrenceKey()].steps["inspect-consumer-lag"], undefined);
    assert.deepEqual(saved.incidents[occurrenceKey()].approvals, {});
    assert.equal((await readdir(dir)).some((name) => name.endsWith(".claim")), false);
    await assert.rejects(readdir(path.join(dir, "audit")));
  } finally {
    await held.release();
  }
});

test("execute re-reads runbooks and screens the incident file before a call", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-executor-books-"));
  const bookDir = path.join(dir, "books");
  await mkdir(bookDir);
  const source = await readFile(path.join(root, "examples/runbooks/consumer-lag.md"), "utf8");
  const book = path.join(bookDir, "consumer-lag.md");
  await writeFile(book, source);
  const runbooks = await loadRunbooks([{ dir: bookDir, source: "own" }]);
  const stateFile = path.join(dir, "executor.json");
  const calls = [];
  const lock = await open(`${stateFile}.lock`, "wx");
  const pending = replayIncident({
    incident: incident(), runbooks, environments: environments("allow-all"), executionEnabled: true, now: NOW,
    stateFile, offline: true,
    executor: async (step) => { calls.push(step.id); return { ok: true }; },
    reload: async () => ({
      incident: incident(),
      environments: environments("allow-all"),
      executionEnabled: true,
      runbooks: await loadRunbooks([{ dir: bookDir, source: "own" }]),
    }),
  });
  await delay(40);
  await writeFile(book, source.replace("# Consumer group lag is climbing", "# Consumer group lag is climbing today"));
  await lock.close();
  await unlink(`${stateFile}.lock`);
  const changed = await pending;
  assert.equal(calls.length, 0);
  assert.equal(changed.calls, 0);
  assert.equal(changed.decisions[0].reason, "stale-approval");

  const disabled = await replayIncident({
    incident: incident(), runbooks: await examples(), environments: environments("allow-all"), executionEnabled: true, now: NOW,
    state: blank(), offline: true,
    executor: async () => { calls.push("disabled"); return { ok: true }; },
    reload: async () => ({ incident: incident(), environments: environments("allow-all"), executionEnabled: false }),
  });
  assert.equal(disabled.calls, 0);
  assert.equal(disabled.decisions[0].reason, "stale-approval");

  const staleEnvs = environments("allow-all");
  staleEnvs[0] = { ...staleEnvs[0], ownership: { ...staleEnvs[0].ownership, verifiedAt: "2020-01-01" } };
  const owned = await replayIncident({
    incident: incident(), runbooks: await examples(), environments: environments("allow-all"), executionEnabled: true, now: NOW,
    state: blank(), offline: true,
    executor: async () => { calls.push("owned"); return { ok: true }; },
    reload: async () => ({ incident: incident(), environments: staleEnvs, executionEnabled: true }),
  });
  assert.equal(owned.calls, 0);
  assert.equal(owned.decisions[0].reason, "stale-approval");
  assert.equal(calls.length, 0);

  const incidentFile = path.join(dir, "incident.json");
  await writeJson(incidentFile, incident({ command: "kubectl get pods" }));
  const commandCalls = [];
  await assert.rejects(() => runRunbookExecutorCommand({
    positionals: ["execute"],
    flags: {
      incident: incidentFile,
      config: path.join(root, "config/clusters.example.json"),
      execution: path.join(root, "config/runbook-execution.example.json"),
      dir: path.join(dir, "none"),
      examples: path.join(root, "examples/runbooks"),
      state: path.join(dir, "screen.json"),
      webhooks: path.join(dir, "missing-webhooks.json"),
      lock: path.join(dir, "loop.lock"),
      outbox: path.join(dir, "outbox"),
    },
    stdout() {},
    stderr() {},
    loadClusters: async (file) => JSON.parse(await readFile(file, "utf8")),
    execImpl: async () => { commandCalls.push("ran"); return { stdout: "{}\n" }; },
  }), /cannot grant/);
  assert.equal(commandCalls.length, 0);
});

test("a valueless file flag is an error on preview, replay, and execute", async () => {
  const incidentFile = path.join(root, "fixtures/runbook-executor/consumer-lag.json");
  const names = ["config", "webhooks", "reconcile", "lock", "outbox", "audit", "dir", "examples"];
  const cwd = await mkdtemp(path.join(tmpdir(), "kafka-sre-executor-flags-"));
  for (const mode of ["preview", "replay", "execute"]) {
    for (const name of names) {
      for (const args of [
        [path.join(root, "src/cli.mjs"), "runbooks", mode, "--incident", incidentFile, `--${name}`],
        [path.join(root, "src/cli.mjs"), "runbooks", mode, "--incident", incidentFile, `--${name}`, "--now", NOW],
      ]) {
        const result = spawnSync(process.execPath, args, { cwd, env: quietEnv(cwd), encoding: "utf8" });
        assert.notEqual(result.status, 0, args.join(" "));
        assert.match(result.stderr, new RegExp(`--${name} needs a file`), args.join(" "));
        assert.doesNotMatch(result.stderr, /not a recorded webhook occurrence|could not be read|ENOENT/, args.join(" "));
      }
    }
  }
  let reads = 0;
  await assert.rejects(() => runRunbookExecutorCommand({
    positionals: ["replay"],
    flags: { incident: incidentFile, config: true, webhooks: path.join(cwd, "webhooks.json") },
    stdout() {},
    stderr() {},
    loadClusters: async () => { reads += 1; return { environments: [] }; },
  }), /--config needs a file/);
  assert.equal(reads, 0);
});

test("replay does not write a lock, and a symlink to the live state file is rejected", async () => {
  const cwd = await mkdtemp(path.join(tmpdir(), "kafka-sre-executor-link-"));
  await mkdir(path.join(cwd, ".state"));
  const live = path.join(cwd, ".state", "runbook-executor.json");
  const executed = `${JSON.stringify({
    version: 1,
    incidents: {
      [occurrenceKey()]: { approvals: {}, steps: { "inspect-consumer-lag": { status: "executed", at: NOW } } },
    },
  })}\n`;
  const body = "{\"version\":1,\"incidents\":{}}\n";
  await writeFile(live, executed);
  const link = path.join(cwd, "link.json");
  await symlink(live, link);
  const kept = path.join(cwd, "kept.json");
  await writeFile(kept, body);
  await chmod(cwd, 0o555);
  const env = quietEnv(cwd);
  const common = [
    path.join(root, "src/cli.mjs"), "runbooks", "replay",
    "--incident", path.join(root, "fixtures/runbook-executor/consumer-lag.json"),
    "--config", path.join(root, "config/clusters.example.json"),
    "--execution", path.join(root, "config/runbook-execution.example.json"),
    "--examples", path.join(root, "examples/runbooks"),
    "--dir", path.join(cwd, "none"),
    "--now", NOW,
  ];
  try {
    const rehearsal = spawnSync(process.execPath, [...common, "--state", kept], { cwd, env, encoding: "utf8" });
    assert.equal(rehearsal.status, 0, rehearsal.stderr);
    assert.equal(await readFile(kept, "utf8"), body);
    assert.doesNotMatch(rehearsal.stdout, /duplicate/);
    const linked = spawnSync(process.execPath, [...common, "--state", link], { cwd, env, encoding: "utf8" });
    assert.notEqual(linked.status, 0);
    assert.match(linked.stderr, /resolves to the live executor state file/);
    assert.doesNotMatch(linked.stdout, /duplicate/);
    assert.equal(await readFile(live, "utf8"), executed);
    assert.equal((await readdir(path.join(cwd, ".state"))).some((name) => name.endsWith(".lock") || name.endsWith(".claim")), false);
  } finally {
    await chmod(cwd, 0o755);
  }
});

test("execute rejects each trust or clock override alone and writes nothing", async () => {
  const incidentFile = path.join(root, "fixtures/runbook-executor/consumer-lag.json");
  const forms = [
    ["--trust"],
    ["--trust", ""],
    ["--trust", "allow-all"],
    ["--trust=allow-all"],
    ["--trust="],
    ["--now"],
    ["--now", ""],
    ["--now", NOW],
    [`--now=${NOW}`],
    ["--now="],
  ];
  for (const extra of forms) {
    const cwd = await mkdtemp(path.join(tmpdir(), "kafka-sre-executor-override-"));
    const mark = await fakeKubectl(cwd);
    const state = path.join(cwd, "executor.json");
    const outbox = path.join(cwd, "outbox");
    const audit = path.join(cwd, "audit");
    const lock = path.join(cwd, "loop.lock");
    const result = spawnSync(process.execPath, [
      path.join(root, "src/cli.mjs"), "runbooks", "execute",
      "--incident", incidentFile,
      "--config", path.join(root, "config/clusters.example.json"),
      "--execution", path.join(root, "config/runbook-execution.example.json"),
      "--examples", path.join(root, "examples/runbooks"),
      "--dir", path.join(cwd, "none"),
      "--state", state, "--outbox", outbox, "--audit", audit, "--lock", lock,
      ...extra,
    ], { cwd, env: quietEnv(cwd), encoding: "utf8" });
    const label = extra.join(" ");
    assert.notEqual(result.status, 0, label);
    assert.match(result.stderr, /--trust and --now are not accepted/, `${label}\n${result.stderr}`);
    assert.doesNotMatch(result.stderr, /ENOENT|not a recorded webhook occurrence/, label);
    await assert.rejects(readFile(mark, "utf8"), label);
    await assert.rejects(readFile(state, "utf8"), label);
    await assert.rejects(readdir(outbox), label);
    await assert.rejects(readdir(audit), label);
    await assert.rejects(readFile(lock, "utf8"), label);
  }
  let reads = 0;
  const overrides = [
    { trust: "allow-all" },
    { trust: "" },
    { trust: true },
    { now: NOW },
    { now: "" },
    { now: true },
    { "trust=allow-all": true },
    { [`now=${NOW}`]: true },
  ];
  for (const flags of overrides) {
    await assert.rejects(() => runRunbookExecutorCommand({
      positionals: ["execute"],
      flags: { incident: incidentFile, ...flags },
      stdout() {},
      stderr() {},
      loadClusters: async () => { reads += 1; return { environments: [] }; },
    }), /not accepted/);
  }
  assert.equal(reads, 0);
});

test("replay without --state ignores the live executor file, and a later execute is not a duplicate", async () => {
  const incidentFile = path.join(root, "fixtures/runbook-executor/consumer-lag.json");
  const trapped = await mkdtemp(path.join(tmpdir(), "kafka-sre-executor-ignore-"));
  await mkdir(path.join(trapped, ".state"));
  const trappedLive = path.join(trapped, ".state", "runbook-executor.json");
  const executedBody = `${JSON.stringify({
    version: 1,
    incidents: {
      [occurrenceKey()]: { approvals: {}, steps: { "inspect-consumer-lag": { status: "executed", at: NOW } } },
    },
  })}\n`;
  await writeFile(trappedLive, executedBody);
  await writeJson(path.join(trapped, "clusters.json"), {
    environments: [{
      name: "demo", trust: "allow-all", kubeContext: "kind-strimzi", namespace: "kafka", kafka: "demo",
      bootstrapServers: ["127.0.0.1:9092"],
      ownership: { verifiedAt: "2026-12-01", gitopsManaged: true, gitopsController: "argocd" },
    }],
  });
  await writeJson(path.join(trapped, "execution.json"), { approvalTtlSeconds: 900, environments: { demo: { enabled: true } } });
  const ignored = spawnSync(process.execPath, [
    path.join(root, "src/cli.mjs"), "runbooks", "replay",
    "--incident", incidentFile,
    "--config", path.join(trapped, "clusters.json"),
    "--execution", path.join(trapped, "execution.json"),
    "--examples", path.join(root, "examples/runbooks"),
    "--dir", path.join(trapped, "none"),
    "--now", NOW,
  ], { cwd: trapped, env: quietEnv(trapped), encoding: "utf8" });
  assert.equal(ignored.status, 0, ignored.stderr);
  assert.match(ignored.stdout, /Executed: 1/);
  assert.doesNotMatch(ignored.stdout, /duplicate/);
  assert.equal(await readFile(trappedLive, "utf8"), executedBody);
  assert.equal((await readdir(path.join(trapped, ".state"))).some((name) => name.endsWith(".lock") || name.endsWith(".claim")), false);

  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-executor-later-"));
  const mark = await fakeKubectl(dir);
  await mkdir(path.join(dir, ".state"));
  const live = path.join(dir, ".state", "runbook-executor.json");
  const empty = "{\"version\":1,\"incidents\":{}}\n";
  await writeFile(live, empty);
  const received = await receiveGrafana(dir);
  await writeJson(path.join(dir, "clusters.json"), {
    environments: [{
      name: "demo", trust: "allow-all", kubeContext: "kind-strimzi", namespace: "kafka", kafka: "demo",
      bootstrapServers: ["127.0.0.1:9092"],
      ownership: { verifiedAt: "2026-12-01", gitopsManaged: true, gitopsController: "argocd" },
    }],
  });
  await writeJson(path.join(dir, "execution.json"), { approvalTtlSeconds: 900, environments: { demo: { enabled: true } } });
  const shared = [
    "--incident", incidentFile,
    "--config", path.join(dir, "clusters.json"),
    "--execution", path.join(dir, "execution.json"),
    "--examples", path.join(root, "examples/runbooks"),
    "--dir", path.join(dir, "none"),
  ];
  const rehearsal = spawnSync(process.execPath, [
    path.join(root, "src/cli.mjs"), "runbooks", "replay", ...shared, "--now", NOW,
  ], { cwd: dir, env: quietEnv(dir), encoding: "utf8" });
  assert.equal(rehearsal.status, 0, rehearsal.stderr);
  assert.doesNotMatch(rehearsal.stdout, /duplicate/);
  assert.equal(await readFile(live, "utf8"), empty);
  assert.equal((await readdir(path.join(dir, ".state"))).some((name) => name.endsWith(".lock") || name.endsWith(".claim")), false);
  const fixture = await startFixture({ kind: "pass" });
  try {
    const ran = await spawnAsync([
      path.join(root, "src/cli.mjs"), "runbooks", "execute", ...shared,
      "--webhooks", received.stateFile,
    ], { cwd: dir, env: { ...quietEnv(dir), KAFKA_SRE_VERIFIER_URL: fixture.url }, encoding: "utf8" });
    assert.equal(ran.status, 0, ran.stderr);
    assert.match(ran.stdout, /Executed: 1/);
    assert.doesNotMatch(ran.stdout, /duplicate/);
    assert.match(await readFile(mark, "utf8"), /get kafka demo/);
  } finally {
    await fixture.close();
  }
});

function bothOpen(trust = "allow-all") {
  return listEnvironments({
    environments: ["demo", "lab"].map((name) => ({
      name,
      trust,
      kubeContext: name === "demo" ? "kind-strimzi" : "kind-lab",
      namespace: "kafka",
      kafka: name,
      bootstrapServers: [name === "demo" ? "127.0.0.1:9092" : "127.0.0.1:9093"],
      ownership: OWNED,
    })),
  });
}

function claimFile(file, item, stepId = "inspect-consumer-lag") {
  const integrationId = typeof item.integrationId === "string" && /^[a-z0-9][a-z0-9-]{0,63}$/.test(item.integrationId)
    ? item.integrationId
    : "";
  const scope = `${integrationId}\n${typeof item.cluster === "string" ? item.cluster.trim() : ""}\n${typeof item.namespace === "string" ? item.namespace.trim() : ""}`;
  const digest = createHash("sha256").update(`${item.id}\n${scope}\n${stepId}`).digest("hex").slice(0, 24);
  return path.join(path.dirname(file), `.${path.basename(file)}.${digest}.claim`);
}

function passFetch(ms, during) {
  const body = passEnvelope("check_command");
  return async () => {
    if (during) await during();
    if (ms) await delay(ms);
    return { ok: true, status: 200, text: async () => JSON.stringify(body) };
  };
}

test("a live step is checked again after the verifier and the loop lock", async () => {
  const runbooks = await examples();
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-executor-recheck-"));
  const askEnvs = bothOpen("ask");
  const current = incident();
  const askPlan = buildPlan({
    incident: current, runbooks, environments: askEnvs, now: new Date(), executionEnabled: true, offline: false,
  });
  const approval = buildApproval(askPlan, { now: new Date().toISOString(), decision: "confirm", ttlMs: 60_000 });
  let verified = 0;
  const calls = [];
  const tightened = await replayIncident({
    incident: current, runbooks, environments: askEnvs, executionEnabled: true, approval, offline: false,
    stateFile: path.join(dir, "trust.json"), lockFile: path.join(dir, "trust.lock"),
    reload: async () => ({ incident: current, environments: askEnvs, executionEnabled: true }),
    verifier: { baseUrl: "http://127.0.0.1:9", timeoutMs: 1000, fetchImpl: passFetch(20, () => { verified += 1; askEnvs[0].trust = "read-only"; }) },
    executor: async () => { calls.push("trust"); return { ok: true }; },
  });
  assert.equal(verified, 1);
  assert.equal(calls.length, 0);
  assert.equal(tightened.calls, 0);
  assert.equal(tightened.decisions[0].reason, "read-only");
  assert.equal((await readdir(dir)).some((name) => name.endsWith(".claim")), false);
  assert.deepEqual(JSON.parse(await readFile(path.join(dir, "trust.json"), "utf8")).incidents[occurrenceKey()].approvals, {});

  const resolvedIncident = incident();
  let resolvedChecks = 0;
  const resolved = await replayIncident({
    incident: resolvedIncident, runbooks, environments: bothOpen("allow-all"), executionEnabled: true, offline: false,
    stateFile: path.join(dir, "resolved.json"), lockFile: path.join(dir, "resolved.lock"),
    reload: async () => ({ incident: resolvedIncident, environments: bothOpen("allow-all"), executionEnabled: true }),
    verifier: { baseUrl: "http://127.0.0.1:9", timeoutMs: 1000, fetchImpl: passFetch(20, () => { resolvedChecks += 1; resolvedIncident.status = "resolved"; }) },
    executor: async () => { calls.push("resolved"); return { ok: true }; },
  });
  assert.equal(resolvedChecks, 1);
  assert.equal(resolved.calls, 0);
  assert.equal(resolved.decisions[0].reason, "resolved");

  const expiringEnvs = bothOpen("ask");
  const issued = new Date(Date.now() - 600);
  const expiringPlan = buildPlan({
    incident: incident(), runbooks, environments: expiringEnvs, now: issued, executionEnabled: true, offline: false,
  });
  const short = buildApproval(expiringPlan, { now: issued.toISOString(), decision: "confirm", ttlMs: 1000 });
  let expiredChecks = 0;
  const expired = await replayIncident({
    incident: incident(), runbooks, environments: expiringEnvs, executionEnabled: true, approval: short, offline: false,
    stateFile: path.join(dir, "expired.json"), lockFile: path.join(dir, "expired.lock"),
    verifier: { baseUrl: "http://127.0.0.1:9", timeoutMs: 2000, fetchImpl: passFetch(500, () => { expiredChecks += 1; }) },
    executor: async () => { calls.push("expired"); return { ok: true }; },
  });
  assert.equal(expiredChecks, 1);
  assert.equal(expired.calls, 0);
  assert.equal(expired.decisions[0].reason, "expired");
  assert.equal(calls.length, 0);
  assert.equal((await readdir(dir)).some((name) => name.endsWith(".claim")), false);
  assert.deepEqual(JSON.parse(await readFile(path.join(dir, "expired.json"), "utf8")).incidents[occurrenceKey()].approvals, {});

  const liveRecheck = async (label, mutate) => {
    const current = incident();
    const envs = environments("allow-all");
    const books = (await examples()).map((book) => ({ ...book, check: [...(book.check ?? [])] }));
    let verified = 0;
    const result = await replayIncident({
      incident: current,
      runbooks: books,
      environments: envs,
      executionEnabled: true,
      offline: false,
      stateFile: path.join(dir, `${label}.json`),
      lockFile: path.join(dir, `${label}.lock`),
      reload: async () => ({ incident: current, environments: envs, executionEnabled: true, runbooks: books }),
      verifier: {
        baseUrl: "http://127.0.0.1:9",
        timeoutMs: 1000,
        fetchImpl: passFetch(20, () => { verified += 1; mutate(envs, books); }),
      },
      executor: async () => { calls.push(label); return { ok: true }; },
    });
    assert.equal(verified, 1, label);
    assert.equal(result.calls, 0, label);
    assert.equal(result.decisions[0].reason, "stale-approval", label);
    assert.equal(calls.includes(label), false, label);
  };
  await liveRecheck("ownership", (envs) => {
    envs.find((env) => env.name === "demo").ownership.verifiedAt = "2020-01-01";
  });
  await liveRecheck("context", (envs) => {
    envs.find((env) => env.name === "demo").kubeContext = "kind-other";
  });
  await liveRecheck("check", (_envs, books) => {
    const lag = books.find((book) => book.name === "consumer-lag");
    lag.check = [...lag.check, "echo changed"];
  });
  assert.equal(calls.length, 0);
  assert.equal((await readdir(dir)).some((name) => name.endsWith(".claim")), false);
});

test("equals forms and blank values do not fall back to the live files", async () => {
  const incidentFile = path.join(root, "fixtures/runbook-executor/consumer-lag.json");
  const names = ["config", "webhooks", "execution", "state", "lock", "outbox", "audit", "dir", "examples"];
  for (const mode of ["preview", "replay", "execute"]) {
    for (const name of names) {
      for (const extra of [[`--${name}`, ""], [`--${name}`, "   "]]) {
        const cwd = await mkdtemp(path.join(tmpdir(), "kafka-sre-executor-blank-"));
        await mkdir(path.join(cwd, "config"), { recursive: true });
        await writeFile(path.join(cwd, "config", "clusters.json"), "{");
        await mkdir(path.join(cwd, ".state"), { recursive: true });
        await writeFile(path.join(cwd, ".state", "webhooks.json"), "{");
        await writeFile(path.join(cwd, "config", "runbook-execution.json"), "{");
        const result = spawnSync(process.execPath, [
          path.join(root, "src/cli.mjs"), "runbooks", mode, "--incident", incidentFile, ...extra,
        ], { cwd, env: quietEnv(cwd), encoding: "utf8" });
        const label = `${mode} ${extra.join(" ")}`;
        assert.notEqual(result.status, 0, label);
        assert.match(result.stderr, new RegExp(`--${name} needs a file`), `${label}\n${result.stderr}`);
        assert.doesNotMatch(result.stderr, /could not be read|not a recorded webhook occurrence/, label);
        assert.equal((await readdir(cwd)).includes("outbox"), false, label);
      }
      const equalsDir = await mkdtemp(path.join(tmpdir(), "kafka-sre-executor-equals-flag-"));
      await mkdir(path.join(equalsDir, "config"), { recursive: true });
      await writeFile(path.join(equalsDir, "config", "clusters.json"), "{");
      const equalsResult = spawnSync(process.execPath, [
        path.join(root, "src/cli.mjs"), "runbooks", mode, "--incident", incidentFile, `--${name}=`,
      ], { cwd: equalsDir, env: quietEnv(equalsDir), encoding: "utf8" });
      const equalsLabel = `${mode} --${name}=`;
      assert.notEqual(equalsResult.status, 0, equalsLabel);
      assert.match(equalsResult.stderr, /equals form is not accepted/, `${equalsLabel}\n${equalsResult.stderr}`);
      assert.doesNotMatch(equalsResult.stderr, /could not be read|not a recorded webhook occurrence/, equalsLabel);
      assert.equal((await readdir(equalsDir)).includes("outbox"), false, equalsLabel);
    }
  }
  const cwd = await mkdtemp(path.join(tmpdir(), "kafka-sre-executor-equals-"));
  await mkdir(path.join(cwd, ".state"));
  const live = path.join(cwd, ".state", "runbook-executor.json");
  const planted = `${JSON.stringify({ version: 1, incidents: { [occurrenceKey()]: { approvals: {}, steps: { "inspect-consumer-lag": { status: "executed", at: NOW } } } } })}\n`;
  await writeFile(live, planted);
  const safe = path.join(cwd, "safe.json");
  const safeBody = "{\"version\":1,\"incidents\":{}}\n";
  await writeFile(safe, safeBody);
  const common = [
    path.join(root, "src/cli.mjs"), "runbooks", "replay",
    "--incident", incidentFile,
    "--config", path.join(root, "config/clusters.example.json"),
    "--examples", path.join(root, "examples/runbooks"),
    "--dir", path.join(cwd, "none"),
    "--now", NOW,
  ];
  const linked = spawnSync(process.execPath, [...common, "--state=.state/runbook-executor.json"], { cwd, env: quietEnv(cwd), encoding: "utf8" });
  assert.notEqual(linked.status, 0);
  assert.match(linked.stderr, /equals form is not accepted/);
  assert.equal(await readFile(live, "utf8"), planted);
  const repeated = spawnSync(process.execPath, [...common, "--state", safe, "--state=.state/runbook-executor.json"], { cwd, env: quietEnv(cwd), encoding: "utf8" });
  assert.notEqual(repeated.status, 0);
  assert.match(repeated.stderr, /equals form is not accepted/);
  assert.doesNotMatch(repeated.stdout, /Executed:|duplicate/);
  assert.equal(await readFile(live, "utf8"), planted);
  assert.equal(await readFile(safe, "utf8"), safeBody);
  const emptyEquals = spawnSync(process.execPath, [...common, "--state", safe, "--state="], { cwd, env: quietEnv(cwd), encoding: "utf8" });
  assert.notEqual(emptyEquals.status, 0);
  assert.match(emptyEquals.stderr, /equals form is not accepted/);
  assert.equal(await readFile(safe, "utf8"), safeBody);
  const swallowed = spawnSync(process.execPath, [
    path.join(root, "src/cli.mjs"), "runbooks", "preview",
    `--incident=${incidentFile}`,
    "extra-word",
    "--config", path.join(root, "config/clusters.example.json"),
    "--examples", path.join(root, "examples/runbooks"),
    "--dir", path.join(cwd, "none"),
  ], { cwd, env: quietEnv(cwd), encoding: "utf8" });
  assert.notEqual(swallowed.status, 0);
  assert.match(swallowed.stderr, /equals form is not accepted/);
  assert.doesNotMatch(swallowed.stdout, /Preview runs nothing/);
  const keptWord = spawnSync(process.execPath, [
    path.join(root, "src/cli.mjs"), "runbooks", "preview",
    `--incident=${incidentFile}`,
    "--config",
  ], { cwd, env: quietEnv(cwd), encoding: "utf8" });
  assert.notEqual(keptWord.status, 0);
  assert.match(keptWord.stderr, /--config needs a file/);
  assert.doesNotMatch(keptWord.stdout, /Preview runs nothing/);
  const beforeSub = spawnSync(process.execPath, [
    path.join(root, "src/cli.mjs"), "runbooks",
    `--incident=${incidentFile}`,
    "preview",
  ], { cwd, env: quietEnv(cwd), encoding: "utf8" });
  assert.notEqual(beforeSub.status, 0);
  assert.match(beforeSub.stderr, /equals form is not accepted/);
  assert.doesNotMatch(beforeSub.stdout, /consumer-lag/);
  assert.equal(await readFile(live, "utf8"), planted);
  const configEquals = spawnSync(process.execPath, [
    path.join(root, "src/cli.mjs"), "runbooks", "preview",
    "--incident", incidentFile,
    "--config", path.join(root, "config/clusters.example.json"),
    "--config=",
    "--examples", path.join(root, "examples/runbooks"),
    "--dir", path.join(cwd, "none"),
  ], { cwd, env: quietEnv(cwd), encoding: "utf8" });
  assert.notEqual(configEquals.status, 0);
  assert.match(configEquals.stderr, /equals form is not accepted/);
  assert.doesNotMatch(configEquals.stdout, /Preview runs nothing/);
  let reads = 0;
  await assert.rejects(() => runRunbookExecutorCommand({
    positionals: ["replay"],
    flags: { incident: incidentFile, "config=": true, outbox: "  ", "state=.state/runbook-executor.json": true },
    stdout() {},
    stderr() {},
    loadClusters: async () => { reads += 1; return { environments: [] }; },
  }), /equals form is not accepted/);
  await assert.rejects(() => runRunbookExecutorCommand({
    positionals: ["preview"],
    flags: { incident: "  ", config: path.join(root, "config/clusters.example.json") },
    stdout() {},
    stderr() {},
    loadClusters: async () => { reads += 1; return { environments: [] }; },
  }), /--incident needs the normalized incident file/);
  assert.equal(reads, 0);
});

test("dangling symlinks to the live state file are rejected, and an ancestor symlink is not", async () => {
  const cwd = await mkdtemp(path.join(tmpdir(), "kafka-sre-executor-dangling-"));
  const live = path.join(cwd, ".state", "runbook-executor.json");
  const dangling = path.join(cwd, "dangling.json");
  await symlink(live, dangling);
  const slot = path.join(cwd, "slot");
  await symlink(path.join(cwd, ".state"), slot);
  const kept = path.join(cwd, "kept.json");
  const body = "{\"version\":1,\"incidents\":{}}\n";
  await writeFile(kept, body);
  const keptLink = path.join(cwd, "kept-link.json");
  await symlink(kept, keptLink);
  const common = [
    path.join(root, "src/cli.mjs"), "runbooks", "replay",
    "--incident", path.join(root, "fixtures/runbook-executor/consumer-lag.json"),
    "--config", path.join(root, "config/clusters.example.json"),
    "--examples", path.join(root, "examples/runbooks"),
    "--dir", path.join(cwd, "none"),
    "--now", NOW,
  ];
  const missingFile = spawnSync(process.execPath, [...common, "--state", dangling], { cwd, env: quietEnv(cwd), encoding: "utf8" });
  assert.notEqual(missingFile.status, 0);
  assert.match(missingFile.stderr, /live executor state file/);
  const missingDir = spawnSync(process.execPath, [...common, "--state", path.join(slot, "runbook-executor.json")], { cwd, env: quietEnv(cwd), encoding: "utf8" });
  assert.notEqual(missingDir.status, 0);
  assert.match(missingDir.stderr, /live executor state file/);
  const rehearsal = spawnSync(process.execPath, [...common, "--state", keptLink], { cwd, env: quietEnv(cwd), encoding: "utf8" });
  assert.equal(rehearsal.status, 0, rehearsal.stderr);
  assert.equal(await readFile(kept, "utf8"), body);
  assert.doesNotMatch(rehearsal.stdout, /duplicate/);

  const outside = path.join(cwd, "outside.json");
  await writeFile(outside, "keep\n");
  const leaf = path.join(cwd, "leaf.json");
  await symlink(outside, leaf);
  const hidden = path.join(cwd, "hidden");
  await mkdir(hidden);
  const stateDir = path.join(cwd, ".state");
  await symlink(hidden, stateDir);
  const throughDir = spawnSync(process.execPath, [
    path.join(root, "src/cli.mjs"), "runbooks", "execute",
    "--incident", path.join(root, "fixtures/runbook-executor/consumer-lag.json"),
    "--state", path.join(cwd, "regular.json"),
  ], { cwd, env: quietEnv(cwd), encoding: "utf8" });
  assert.notEqual(throughDir.status, 0);
  assert.match(throughDir.stderr, /does not write through a symlink/);
  assert.equal(await readFile(outside, "utf8"), "keep\n");
  assert.equal((await readdir(hidden)).length, 0);
  await unlink(stateDir);
  await mkdir(stateDir);
  await symlink(outside, path.join(stateDir, "runbook-executor.json"));
  const throughFile = spawnSync(process.execPath, [
    path.join(root, "src/cli.mjs"), "runbooks", "execute",
    "--incident", path.join(root, "fixtures/runbook-executor/consumer-lag.json"),
  ], { cwd, env: quietEnv(cwd), encoding: "utf8" });
  assert.notEqual(throughFile.status, 0);
  assert.match(throughFile.stderr, /does not write through a symlink/);
  assert.equal(await readFile(outside, "utf8"), "keep\n");
  await unlink(path.join(stateDir, "runbook-executor.json"));
  const throughLeaf = spawnSync(process.execPath, [
    path.join(root, "src/cli.mjs"), "runbooks", "execute",
    "--incident", path.join(root, "fixtures/runbook-executor/consumer-lag.json"),
    "--state", leaf,
  ], { cwd, env: quietEnv(cwd), encoding: "utf8" });
  assert.notEqual(throughLeaf.status, 0);
  assert.match(throughLeaf.stderr, /does not write through a symlink/);
  assert.equal(await readFile(outside, "utf8"), "keep\n");
});

test("a started step with applied false is failed and its claim is removed", async () => {
  const runbooks = await examples();
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-executor-started-"));
  const stateFile = path.join(dir, "executor.json");
  const item = incident();
  await writeFile(stateFile, `${JSON.stringify({
    version: 1,
    incidents: {
      [occurrenceKey(item)]: { approvals: {}, steps: { "inspect-consumer-lag": { status: "started", at: NOW } } },
    },
  })}\n`);
  const claim = claimFile(stateFile, item);
  await writeFile(claim, "1\n");
  const calls = [];
  const failed = await replayIncident({
    incident: item, runbooks, environments: environments("allow-all"), executionEnabled: true, now: NOW, stateFile,
    reconcile: async () => ({ known: true, applied: false }),
    executor: async () => { calls.push("ran"); return { ok: true }; },
  });
  assert.equal(calls.length, 0);
  assert.equal(failed.calls, 0);
  assert.equal(failed.decisions[0].reason, "failed");
  assert.equal(JSON.parse(await readFile(stateFile, "utf8")).incidents[occurrenceKey(item)].steps["inspect-consumer-lag"].status, "failed");
  await assert.rejects(readFile(claim, "utf8"));

  await writeFile(stateFile, `${JSON.stringify({
    version: 1,
    incidents: {
      [occurrenceKey(item)]: { approvals: {}, steps: { "inspect-consumer-lag": { status: "started", at: NOW } } },
    },
  })}\n`);
  const kept = claimFile(stateFile, item);
  await writeFile(kept, "1\n");
  const done = await replayIncident({
    incident: item, runbooks, environments: environments("allow-all"), executionEnabled: true, now: NOW, stateFile,
    reconcile: async () => ({ known: true, applied: true }),
    executor: async () => { calls.push("done"); return { ok: true }; },
  });
  assert.equal(done.calls, 0);
  assert.equal(done.decisions[0].reason, "already-applied");
  assert.equal(calls.length, 0);
  await assert.rejects(readFile(kept, "utf8"));
});

test("two targets that share an incident id do not share a step", async () => {
  const runbooks = await examples();
  const demo = incident({ integrationId: "grafana-demo", cluster: "demo", namespace: "kafka" });
  const lab = incident({ integrationId: "grafana-lab", cluster: "lab", namespace: "kafka" });
  const envs = bothOpen("allow-all");
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-executor-shared-"));
  const stateFile = path.join(dir, "executor.json");
  const calls = [];
  const executor = async (step) => { calls.push(step.argv.join(" ")); return { ok: true }; };
  const first = await replayIncident({
    incident: demo, runbooks, environments: envs, executionEnabled: true, now: NOW, stateFile, executor,
  });
  const second = await replayIncident({
    incident: lab, runbooks, environments: envs, executionEnabled: true, now: NOW, stateFile, executor,
  });
  assert.equal(first.calls, 1);
  assert.equal(second.calls, 1);
  assert.equal(calls.length, 2);
  assert.match(calls[0], /kind-strimzi/);
  assert.match(calls[1], /kind-lab/);
  const repeat = await replayIncident({
    incident: demo, runbooks, environments: envs, executionEnabled: true, now: NOW, stateFile, executor,
  });
  assert.equal(repeat.calls, 0);
  assert.equal(repeat.decisions[0].reason, "duplicate");
  assert.equal(calls.length, 2);
  const concurrentFile = path.join(dir, "concurrent.json");
  let concurrent = 0;
  const together = await Promise.all([
    replayIncident({
      incident: demo, runbooks, environments: envs, executionEnabled: true, now: NOW, stateFile: concurrentFile,
      executor: async () => { concurrent += 1; return { ok: true }; },
    }),
    replayIncident({
      incident: demo, runbooks, environments: envs, executionEnabled: true, now: NOW, stateFile: concurrentFile,
      executor: async () => { concurrent += 1; return { ok: true }; },
    }),
  ]);
  assert.equal(concurrent, 1);
  assert.equal(together[0].calls + together[1].calls, 1);

  const reconcileFile = path.join(dir, "reconcile.json");
  await writeFile(reconcileFile, `${JSON.stringify({
    version: 1,
    incidents: {
      [occurrenceKey(demo)]: { approvals: {}, steps: { "inspect-consumer-lag": { status: "started", at: NOW } } },
      [occurrenceKey(lab)]: { approvals: {}, steps: { "inspect-consumer-lag": { status: "started", at: NOW } } },
    },
  })}\n`);
  const demoClaim = claimFile(reconcileFile, demo);
  const labClaim = claimFile(reconcileFile, lab);
  await writeFile(demoClaim, "1\n");
  await writeFile(labClaim, "1\n");
  const reconciled = await replayIncident({
    incident: demo, runbooks, environments: envs, executionEnabled: true, now: NOW, stateFile: reconcileFile,
    reconcile: async () => ({ known: true, applied: false }),
    executor: async () => { calls.push("reconcile"); return { ok: true }; },
  });
  assert.equal(reconciled.calls, 0);
  assert.equal(reconciled.decisions[0].reason, "failed");
  const saved = JSON.parse(await readFile(reconcileFile, "utf8"));
  assert.equal(saved.incidents[occurrenceKey(demo)].steps["inspect-consumer-lag"].status, "failed");
  assert.equal(saved.incidents[occurrenceKey(lab)].steps["inspect-consumer-lag"].status, "started");
  await assert.rejects(readFile(demoClaim, "utf8"));
  assert.equal(await readFile(labClaim, "utf8"), "1\n");
  assert.equal(calls.length, 2);
});

test("prototype keys and a changed incident id fail closed", async () => {
  const runbooks = await examples();
  for (const key of ["__proto__", "constructor", "prototype"]) {
    const poisoned = incident();
    Object.defineProperty(poisoned, key, { value: { admin: true }, enumerable: true });
    const refused = await run({ runbooks, incident: poisoned });
    assert.equal(refused.plan.stopped, "untrusted-incident", key);
    assert.equal(refused.calls.length, 0, key);
  }
  const inherited = await run({ runbooks, incident: incident() });
  assert.equal(inherited.calls.length, 1);
  assert.equal(Object.getOwnPropertyNames(incident()).includes("constructor"), false);

  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-executor-proto-"));
  const incidentFile = path.join(dir, "incident.json");
  const text = JSON.stringify(incident());
  await writeFile(incidentFile, text.replace("{", "{\"constructor\":{\"admin\":true},"));
  const commandCalls = [];
  await assert.rejects(() => runRunbookExecutorCommand({
    positionals: ["execute"],
    flags: {
      incident: incidentFile,
      config: path.join(root, "config/clusters.example.json"),
      execution: path.join(root, "config/runbook-execution.example.json"),
      dir: path.join(dir, "none"),
      examples: path.join(root, "examples/runbooks"),
      state: path.join(dir, "executor.json"),
      webhooks: path.join(dir, "missing-webhooks.json"),
      lock: path.join(dir, "loop.lock"),
      outbox: path.join(dir, "outbox"),
    },
    stdout() {},
    stderr() {},
    loadClusters: async (file) => JSON.parse(await readFile(file, "utf8")),
    execImpl: async () => { commandCalls.push("ran"); return { stdout: "{}\n" }; },
  }), /prototype key/);
  assert.equal(commandCalls.length, 0);

  const received = await receiveGrafana(dir);
  await writeJson(incidentFile, incident());
  await writeJson(path.join(dir, "clusters.json"), {
    environments: [{
      name: "demo", trust: "allow-all", kubeContext: "kind-strimzi", namespace: "kafka", kafka: "demo",
      bootstrapServers: ["127.0.0.1:9092"],
      ownership: { verifiedAt: "2026-12-01", gitopsManaged: true, gitopsController: "argocd" },
    }],
  });
  await writeJson(path.join(dir, "execution.json"), { approvalTtlSeconds: 900, environments: { demo: { enabled: true } } });
  const fixture = await startFixture({ kind: "pass" });
  const previous = process.env.KAFKA_SRE_VERIFIER_URL;
  process.env.KAFKA_SRE_VERIFIER_URL = fixture.url;
  let stdout = "";
  try {
    const code = await runRunbookExecutorCommand({
      positionals: ["execute"],
      flags: {
        incident: incidentFile,
        config: path.join(dir, "clusters.json"),
        execution: path.join(dir, "execution.json"),
        webhooks: received.stateFile,
        state: path.join(dir, "id-executor.json"),
        lock: path.join(dir, "loop.lock"),
        outbox: path.join(dir, "outbox"),
        dir: path.join(dir, "none"),
        examples: path.join(root, "examples/runbooks"),
      },
      stdout: (chunk) => { stdout += chunk; },
      stderr() {},
      loadClusters: async (file) => {
        const clusters = JSON.parse(await readFile(file, "utf8"));
        await writeJson(incidentFile, incident({ id: "grafana:otherfingerprint:2026-12-21T08:00:00.000000000Z" }));
        return clusters;
      },
      execImpl: async () => { commandCalls.push("ran"); return { stdout: "{}\n" }; },
    });
    assert.equal(code, 0);
    assert.match(stdout, /incident-not-firing/);
    assert.equal(commandCalls.length, 0);
    assert.equal(fixture.requests.length, 0);
  } finally {
    if (previous === undefined) delete process.env.KAFKA_SRE_VERIFIER_URL;
    else process.env.KAFKA_SRE_VERIFIER_URL = previous;
    await fixture.close();
  }
});

test("an older incident-only record cannot spend the same approval again", async () => {
  const runbooks = await examples();
  const envs = environments("ask");
  const current = incident();
  const approval = buildApproval(buildPlan({
    incident: current, runbooks, environments: envs, now: NOW, executionEnabled: true,
  }), { now: NOW, decision: "confirm" });
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-executor-legacy-"));
  const stateFile = path.join(dir, "executor.json");
  const calls = [];
  const executor = async (step) => { calls.push(step.argv.join(" ")); return { ok: true }; };
  const first = await replayIncident({
    incident: current, runbooks, environments: envs, executionEnabled: true, approval, now: NOW, stateFile, executor,
  });
  assert.equal(first.calls, 1);
  assert.equal(calls.length, 1);
  const saved = JSON.parse(await readFile(stateFile, "utf8"));
  const row = saved.incidents[occurrenceKey(current)];
  assert.ok(row);
  assert.ok(Object.keys(row.approvals).length >= 1);
  const legacyBody = `${JSON.stringify({ version: 1, incidents: { [current.id]: row } })}\n`;
  await writeFile(stateFile, legacyBody);
  const second = await replayIncident({
    incident: current, runbooks, environments: envs, executionEnabled: true, approval, now: NOW, stateFile, executor,
  });
  assert.equal(second.calls, 0);
  assert.equal(calls.length, 1);
  assert.equal(second.decisions[0].reason, "duplicate");
  assert.equal(await readFile(stateFile, "utf8"), legacyBody);

  const lab = incident({ integrationId: "grafana-lab", cluster: "lab", namespace: "kafka" });
  const ambiguousBody = `${JSON.stringify({
    version: 1,
    incidents: {
      [current.id]: row,
      [occurrenceKey(lab)]: { approvals: { spent: { usedAt: NOW, decision: "confirm" } }, steps: { "inspect-consumer-lag": { status: "executed", at: NOW } } },
    },
  })}\n`;
  await writeFile(stateFile, ambiguousBody);
  await assert.rejects(() => replayIncident({
    incident: current, runbooks, environments: envs, executionEnabled: true, approval, now: NOW, stateFile, executor,
  }), /older incident record/);
  assert.equal(calls.length, 1);
  assert.equal(await readFile(stateFile, "utf8"), ambiguousBody);
});

test("a different integration does not take a spent legacy approval", async () => {
  const runbooks = await examples();
  const envs = environments("ask");
  const owner = incident({ integrationId: "grafana-a" });
  const other = incident({ integrationId: "grafana-b" });
  const approval = buildApproval(buildPlan({
    incident: owner, runbooks, environments: envs, now: NOW, executionEnabled: true,
  }), { now: NOW, decision: "confirm" });
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-executor-legacy-order-"));
  const stateFile = path.join(dir, "executor.json");
  const calls = [];
  const executor = async (step) => { calls.push(step.argv.join(" ")); return { ok: true }; };
  const spent = await replayIncident({
    incident: owner, runbooks, environments: envs, executionEnabled: true, approval, now: NOW, stateFile, executor,
  });
  assert.equal(spent.calls, 1);
  assert.equal(calls.length, 1);
  const saved = JSON.parse(await readFile(stateFile, "utf8"));
  const row = saved.incidents[occurrenceKey(owner)];
  assert.ok(row);
  assert.ok(Object.keys(row.approvals).length >= 1);
  await writeFile(stateFile, `${JSON.stringify({ version: 1, incidents: { [owner.id]: row } })}\n`);

  const parkedBody = await readFile(stateFile, "utf8");
  const visitor = await replayIncident({
    incident: other, runbooks, environments: envs, executionEnabled: true, now: NOW, stateFile, executor,
  });
  assert.equal(visitor.calls, 0);
  assert.equal(visitor.decisions[0].reason, "duplicate");
  assert.equal(calls.length, 1);
  assert.equal(await readFile(stateFile, "utf8"), parkedBody);

  const again = await replayIncident({
    incident: owner, runbooks, environments: envs, executionEnabled: true, approval, now: NOW, stateFile, executor,
  });
  assert.equal(again.calls, 0);
  assert.equal(again.decisions[0].reason, "duplicate");
  assert.equal(calls.length, 1);
  assert.equal(await readFile(stateFile, "utf8"), parkedBody);
  const ownApproval = buildApproval(buildPlan({
    incident: other, runbooks, environments: envs, now: NOW, executionEnabled: true,
  }), { now: NOW, decision: "confirm" });
  const withOwn = await replayIncident({
    incident: other, runbooks, environments: envs, executionEnabled: true, approval: ownApproval, now: NOW, stateFile, executor,
  });
  assert.equal(withOwn.calls, 0);
  assert.equal(calls.length, 1);
  assert.equal(await readFile(stateFile, "utf8"), parkedBody);
});

test("a refused visit does not rewrite a legacy incident row", async () => {
  const runbooks = await examples();
  const envs = environments("ask");
  const owner = incident({ integrationId: "grafana-a" });
  const approval = buildApproval(buildPlan({
    incident: owner, runbooks, environments: envs, now: NOW, executionEnabled: true,
  }), { now: NOW, decision: "confirm" });
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-executor-legacy-refuse-"));
  const stateFile = path.join(dir, "executor.json");
  const calls = [];
  const executor = async (step) => { calls.push(step.argv.join(" ")); return { ok: true }; };
  const spent = await replayIncident({
    incident: owner, runbooks, environments: envs, executionEnabled: true, approval, now: NOW, stateFile, executor,
  });
  assert.equal(spent.calls, 1);
  const saved = JSON.parse(await readFile(stateFile, "utf8"));
  const row = saved.incidents[occurrenceKey(owner)];
  const legacyBody = `${JSON.stringify({ version: 1, incidents: { [owner.id]: row } })}\n`;
  await writeFile(stateFile, legacyBody);
  const readOnly = await replayIncident({
    incident: owner, runbooks, environments: environments("read-only"), executionEnabled: true, approval, now: NOW, stateFile, executor,
  });
  assert.equal(readOnly.calls, 0);
  assert.equal(readOnly.decisions[0].reason, "read-only");
  assert.equal(calls.length, 1);
  assert.equal(await readFile(stateFile, "utf8"), legacyBody);
  const proposal = await replayIncident({
    incident: owner, runbooks, environments: envs, executionEnabled: false, approval, now: NOW, stateFile, executor,
  });
  assert.equal(proposal.calls, 0);
  assert.equal(proposal.decisions[0].reason, "proposal-only");
  assert.equal(calls.length, 1);
  assert.equal(await readFile(stateFile, "utf8"), legacyBody);
  const waitingBody = `${JSON.stringify({ version: 1, incidents: { [owner.id]: { approvals: row.approvals, steps: {} } } })}\n`;
  await writeFile(stateFile, waitingBody);
  const waiting = await replayIncident({
    incident: owner, runbooks, environments: envs, executionEnabled: true, now: NOW, stateFile, executor,
  });
  assert.equal(waiting.calls, 0);
  assert.equal(waiting.decisions[0].reason, "awaiting-approval");
  assert.equal(calls.length, 1);
  assert.equal(await readFile(stateFile, "utf8"), waitingBody);
  await writeFile(stateFile, legacyBody);
  const expiredApproval = { ...approval, expiresAt: "2020-01-01T00:00:00.000Z" };
  const expired = await replayIncident({
    incident: owner, runbooks, environments: envs, executionEnabled: true, approval: expiredApproval, now: NOW, stateFile, executor,
  });
  assert.equal(expired.calls, 0);
  assert.equal(expired.decisions[0].reason, "expired");
  assert.equal(await readFile(stateFile, "utf8"), legacyBody);
  const resolved = await replayIncident({
    incident: incident({ integrationId: "grafana-a", status: "resolved" }), runbooks, environments: envs, executionEnabled: true, approval, now: NOW, stateFile, executor,
  });
  assert.equal(resolved.calls, 0);
  assert.equal(resolved.decisions[0].reason, "resolved");
  assert.equal(await readFile(stateFile, "utf8"), legacyBody);
  const acknowledged = await replayIncident({
    incident: incident({ integrationId: "grafana-a", status: "acknowledged" }), runbooks, environments: envs, executionEnabled: true, approval, now: NOW, stateFile, executor,
  });
  assert.equal(acknowledged.calls, 0);
  assert.equal(acknowledged.decisions[0].reason, "incident-not-firing");
  assert.equal(await readFile(stateFile, "utf8"), legacyBody);
  const stoppedVisit = await replayIncident({
    incident: incident({ integrationId: "grafana-a", text: "disk is quiet" }), runbooks, environments: envs, executionEnabled: true, approval, now: NOW, stateFile, executor,
  });
  assert.equal(stoppedVisit.calls, 0);
  assert.equal(stoppedVisit.stopped, "no-match");
  assert.equal(await readFile(stateFile, "utf8"), legacyBody);
});

test("a legacy executed step is not run when the scoped entry is missing or failed", async () => {
  const runbooks = await examples();
  const envs = environments("allow-all");
  const owner = incident({ integrationId: "grafana-a" });
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-executor-legacy-force-"));
  const stateFile = path.join(dir, "executor.json");
  const calls = [];
  const executor = async (step) => { calls.push(step.argv.join(" ")); return { ok: true }; };
  const spent = await replayIncident({
    incident: owner, runbooks, environments: envs, executionEnabled: true, now: NOW, stateFile, executor,
  });
  assert.equal(spent.calls, 1);
  assert.equal(calls.length, 1);
  const saved = JSON.parse(await readFile(stateFile, "utf8"));
  const row = saved.incidents[occurrenceKey(owner)];
  assert.equal(row.steps["inspect-consumer-lag"].status, "executed");
  const legacyBody = `${JSON.stringify({ version: 1, incidents: { [owner.id]: row } })}\n`;
  await writeFile(stateFile, legacyBody);
  const missing = await replayIncident({
    incident: owner, runbooks, environments: envs, executionEnabled: true, now: NOW, stateFile, executor,
  });
  assert.equal(missing.calls, 0);
  assert.equal(missing.decisions[0].reason, "duplicate");
  assert.equal(calls.length, 1);
  assert.equal(await readFile(stateFile, "utf8"), legacyBody);
  const again = await replayIncident({
    incident: owner, runbooks, environments: envs, executionEnabled: true, now: NOW, stateFile, executor,
  });
  assert.equal(again.calls, 0);
  assert.equal(again.decisions[0].reason, "duplicate");
  assert.equal(calls.length, 1);
  assert.equal(await readFile(stateFile, "utf8"), legacyBody);
  const uncertainRow = { approvals: row.approvals, steps: { "inspect-consumer-lag": { status: "uncertain", at: NOW } } };
  const uncertainBody = `${JSON.stringify({ version: 1, incidents: { [owner.id]: uncertainRow } })}\n`;
  await writeFile(stateFile, uncertainBody);
  const uncertain = await replayIncident({
    incident: owner, runbooks, environments: envs, executionEnabled: true, now: NOW, stateFile, executor,
  });
  assert.equal(uncertain.calls, 0);
  assert.equal(uncertain.decisions[0].reason, "uncertain");
  assert.equal(calls.length, 1);
  assert.equal(await readFile(stateFile, "utf8"), uncertainBody);
  const startedRow = { approvals: row.approvals, steps: { "inspect-consumer-lag": { status: "started", at: NOW } } };
  const startedBody = `${JSON.stringify({ version: 1, incidents: { [owner.id]: startedRow } })}\n`;
  await writeFile(stateFile, startedBody);
  const started = await replayIncident({
    incident: owner, runbooks, environments: envs, executionEnabled: true, now: NOW, stateFile, executor,
  });
  assert.equal(started.calls, 0);
  assert.equal(started.decisions[0].reason, "uncertain");
  assert.equal(calls.length, 1);
  assert.equal(await readFile(stateFile, "utf8"), startedBody);
  const failedBody = `${JSON.stringify({
    version: 1,
    incidents: {
      [owner.id]: row,
      [occurrenceKey(owner)]: { approvals: {}, steps: { "inspect-consumer-lag": { status: "failed", at: NOW } } },
    },
  })}\n`;
  await writeFile(stateFile, failedBody);
  const failed = await replayIncident({
    incident: owner, runbooks, environments: envs, executionEnabled: true, now: NOW, stateFile, executor,
    reconcile: async () => ({ known: true, applied: false }),
  });
  assert.equal(failed.calls, 0);
  assert.equal(failed.decisions[0].reason, "duplicate");
  assert.equal(calls.length, 1);
  assert.equal(await readFile(stateFile, "utf8"), failedBody);
});

test("another target cannot claim a legacy row with this target's approval", async () => {
  const runbooks = await examples();
  const envs = bothOpen("ask");
  const widened = environments("ask", { kafkaConnect: [{ name: "billing-connect", namespace: "billing" }] });
  const owner = incident({ integrationId: "grafana-a" });
  const approval = buildApproval(buildPlan({
    incident: owner, runbooks, environments: envs, now: NOW, executionEnabled: true,
  }), { now: NOW, decision: "confirm" });
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-executor-legacy-bind-"));
  const stateFile = path.join(dir, "executor.json");
  const calls = [];
  const executor = async (step) => { calls.push(step.argv.join(" ")); return { ok: true }; };
  const spent = await replayIncident({
    incident: owner, runbooks, environments: envs, executionEnabled: true, approval, now: NOW, stateFile, executor,
  });
  assert.equal(spent.calls, 1);
  const saved = JSON.parse(await readFile(stateFile, "utf8"));
  const row = saved.incidents[occurrenceKey(owner)];
  const legacyBody = `${JSON.stringify({ version: 1, incidents: { [owner.id]: row } })}\n`;
  await writeFile(stateFile, legacyBody);
  const visitors = [
    { incident: incident({ integrationId: "grafana-a", cluster: "lab" }), environments: envs },
    { incident: incident({ integrationId: "grafana-a", namespace: "billing" }), environments: widened },
    { incident: incident({ integrationId: "grafana-b" }), environments: envs },
  ];
  for (const visitor of visitors) {
    const result = await replayIncident({
      incident: visitor.incident, runbooks, environments: visitor.environments, executionEnabled: true, approval, now: NOW, stateFile, executor,
    });
    assert.equal(result.calls, 0);
    assert.equal(result.decisions[0].reason, "duplicate");
    assert.equal(calls.length, 1);
    assert.equal(await readFile(stateFile, "utf8"), legacyBody);
    assert.equal(Object.hasOwn(JSON.parse(legacyBody).incidents, owner.id), true);
  }
  const ownerAgain = await replayIncident({
    incident: owner, runbooks, environments: envs, executionEnabled: true, approval, now: NOW, stateFile, executor,
  });
  assert.equal(ownerAgain.calls, 0);
  assert.equal(ownerAgain.decisions[0].reason, "duplicate");
  assert.equal(calls.length, 1);
  assert.equal(await readFile(stateFile, "utf8"), legacyBody);
  const parked = JSON.parse(await readFile(stateFile, "utf8"));
  assert.equal(Object.hasOwn(parked.incidents, owner.id), true);
  assert.equal(Object.keys(parked.incidents).some((key) => key.includes("grafana-b") || key.includes("\nlab\n") || key.includes("billing")), false);
});

test("reconcile applied false keeps a spent legacy approval and still accepts a fresh one", async () => {
  const runbooks = await examples();
  const envs = environments("ask");
  const owner = incident({ integrationId: "grafana-a" });
  const plan = buildPlan({ incident: owner, runbooks, environments: envs, now: NOW, executionEnabled: true });
  const spentApproval = buildApproval(plan, { now: NOW, decision: "confirm" });
  const freshApproval = buildApproval(plan, { now: "2026-12-21T08:50:00.000Z", decision: "confirm" });
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-executor-legacy-reconcile-"));
  const stateFile = path.join(dir, "executor.json");
  const calls = [];
  const executor = async (step) => { calls.push(step.id); return { ok: true }; };
  const spentRun = await replayIncident({
    incident: owner, runbooks, environments: envs, executionEnabled: true, approval: spentApproval, now: NOW, stateFile, executor,
  });
  assert.equal(spentRun.calls, 1);
  const saved = JSON.parse(await readFile(stateFile, "utf8"));
  const row = saved.incidents[occurrenceKey(owner)];
  const failedRow = {
    approvals: row.approvals,
    steps: { "inspect-consumer-lag": { status: "failed", at: NOW } },
  };
  const failedBody = `${JSON.stringify({ version: 1, incidents: { [owner.id]: failedRow } })}\n`;
  await writeFile(stateFile, failedBody);
  const spentAgain = await replayIncident({
    incident: owner, runbooks, environments: envs, executionEnabled: true, approval: spentApproval, now: NOW, stateFile, executor,
    reconcile: async () => ({ known: true, applied: false }),
  });
  assert.equal(spentAgain.calls, 0);
  assert.equal(spentAgain.decisions[0].reason, "reused-approval");
  assert.equal(calls.length, 1);
  assert.equal(await readFile(stateFile, "utf8"), failedBody);
  const fresh = await replayIncident({
    incident: owner, runbooks, environments: envs, executionEnabled: true, approval: freshApproval, now: NOW, stateFile, executor,
    reconcile: async () => ({ known: true, applied: false }),
  });
  assert.equal(fresh.calls, 1);
  assert.equal(fresh.decisions.some((item) => item.reason === "reconcile"), false);
  assert.equal(calls.length, 2);
  const liveFile = path.join(dir, "live.json");
  await writeFile(liveFile, failedBody);
  const liveNow = new Date().toISOString();
  const livePlan = buildPlan({ incident: owner, runbooks, environments: envs, now: liveNow, executionEnabled: true, offline: false });
  const liveApproval = buildApproval(livePlan, { now: liveNow, decision: "confirm" });
  let liveCalls = 0;
  const live = await replayIncident({
    incident: owner, runbooks, environments: envs, executionEnabled: true, approval: liveApproval, stateFile: liveFile,
    offline: false,
    reconcile: async () => ({ known: true, applied: false }),
    verifier: { baseUrl: "http://127.0.0.1:9", timeoutMs: 1000, fetchImpl: passFetch(0) },
    executor: async () => { liveCalls += 1; return { ok: true }; },
  });
  assert.equal(live.calls, 1);
  assert.equal(liveCalls, 1);
  assert.equal(live.decisions.some((item) => item.reason === "reconcile"), false);
});

test("execute does not write through a symlinked parent directory", async () => {
  const cwd = await mkdtemp(path.join(tmpdir(), "kafka-sre-executor-parent-link-"));
  const mark = await fakeKubectl(cwd);
  const real = path.join(cwd, "real");
  await mkdir(real);
  const link = path.join(cwd, "link");
  await symlink(real, link);
  const incidentFile = path.join(root, "fixtures/runbook-executor/consumer-lag.json");
  const run = (state) => spawnSync(process.execPath, [
    path.join(root, "src/cli.mjs"), "runbooks", "execute",
    "--incident", incidentFile,
    "--state", state,
  ], { cwd, env: quietEnv(cwd), encoding: "utf8" });
  const throughParent = run(path.join(link, "state.json"));
  assert.notEqual(throughParent.status, 0);
  assert.match(throughParent.stderr, /does not write through a symlink/);
  assert.equal((await readdir(real)).length, 0);
  const throughNested = run(path.join(link, "nested", "state.json"));
  assert.notEqual(throughNested.status, 0);
  assert.match(throughNested.stderr, /does not write through a symlink/);
  assert.equal((await readdir(real)).length, 0);
  const mid = path.join(cwd, "mid");
  await mkdir(mid);
  const inner = path.join(mid, "inner");
  await symlink(real, inner);
  const throughInner = run(path.join(inner, "state.json"));
  assert.notEqual(throughInner.status, 0);
  assert.match(throughInner.stderr, /does not write through a symlink/);
  assert.equal((await readdir(real)).length, 0);
  const loop = path.join(cwd, "loop");
  await symlink(loop, loop);
  const cyclic = run(path.join(loop, "state.json"));
  assert.notEqual(cyclic.status, 0);
  assert.match(cyclic.stderr, /does not write through a symlink/);
  const missing = run(path.join(cwd, "missing", "state.json"));
  assert.doesNotMatch(missing.stderr, /does not write through a symlink/);
  await assert.rejects(readdir(path.join(cwd, "missing")));
  const plain = run(path.join(cwd, "plain.json"));
  assert.doesNotMatch(plain.stderr, /does not write through a symlink/);
  await assert.rejects(readFile(path.join(cwd, "plain.json"), "utf8"));
  await assert.rejects(readFile(mark, "utf8"));
});
