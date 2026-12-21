import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtemp, mkdir, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { listEnvironments } from "../src/environments.mjs";
import { loadRunbooks } from "../src/runbooks.mjs";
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
} from "../src/runbook-executor.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const NOW = "2026-12-21T09:00:00.000Z";
const OWNED = { verifiedAt: "2026-12-01", gitopsManaged: true, gitopsController: "argocd" };

function incident(overrides = {}) {
  return {
    id: "grafana:abc123fingerprint:2026-12-21T08:00:00.000Z",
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
  });
  return { plan, calls, report: formatReport(plan, { mode: options.mode ?? "replay", offline: true }) };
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
  delete state.incidents[incident().id].steps["inspect-consumer-lag"];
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
  assert.match(alone.report, /reset-offsets approve-step gate ask/);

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
  assert.equal(approved.calls.length, 2);
  assert.equal(approved.calls.filter((argv) => argv.includes("--reset-offsets")).length, 1);
  assert.equal(approved.calls.filter((argv) => argv.includes("scale")).length, 0);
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
  assert.equal(first.calls, 2);
  assert.equal(calls.filter((argv) => argv.includes("--reset-offsets")).length, 1);
  const second = await replayIncident({
    incident: incident(), runbooks, environments: envs, executionEnabled: true, approval: reset, executor, now: NOW, state,
  });
  assert.equal(second.calls, 0);
  assert.equal(calls.length, 2);
  assert.equal(second.decisions[0].reason, "duplicate");
  delete state.incidents[incident().id].steps["reset-offsets"];
  const reusedCalls = [];
  const reused = await replayIncident({
    incident: incident(), runbooks, environments: envs, executionEnabled: true, approval: reset,
    executor: async (step) => { reusedCalls.push(step.argv); return { ok: true }; },
    now: NOW, state,
  });
  assert.equal(reusedCalls.length, 0);
  assert.equal(reused.decisions.some((item) => item.stepId === "reset-offsets" && item.reason === "reused-approval"), true);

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
  assert.equal(saved.incidents[incident().id].steps["inspect-consumer-lag"].status, "executed");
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
  assert.equal(blocked.decisions[0].reason, "needs-reconcile");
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
  assert.equal(retry.calls, 1);
  assert.equal(calls.includes("inspect-consumer-lag"), true);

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
  const partial = await run({
    incident: incident({ evidence: { lagTrend: "flat for 10m", consumerProgress: { recovered: true } } }),
  });
  assert.equal(partial.plan.verifiedRecovery, false);
  assert.match(partial.report, /Lag trend: present/);
  assert.match(partial.report, /Application impact: missing/);
  assert.equal(recoveryVerified({ evidence: { consumerProgress: "recovered", applicationImpact: { healthy: true } } }), false);
  const ready = await run({
    incident: incident({
      evidence: {
        lagTrend: "flat for 10m",
        partitionSkew: "highest partition is 2 messages ahead",
        rebalances: "1 in 15m",
        downstreamCapacity: "orders service p99 is inside its limit",
        consumerProgress: { recovered: true },
        applicationImpact: { healthy: true },
      },
    }),
  });
  assert.equal(ready.plan.verifiedRecovery, true);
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
});
