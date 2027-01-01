// The diagnose command. Nothing here reads a cluster or asks a model: the
// spawned runs find a fake kubectl first on PATH and an invented kube context,
// and the verifier is the scripted fixture, or the pinned service on loopback.

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { access, chmod, mkdir, mkdtemp, readFile, readdir, realpath, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import {
  DIAGNOSE_SELECTORS,
  MAX_DIAGNOSE_FILE_BYTES,
  readDiagnoseEvidence,
  diagnoseArgs,
  formatDiagnoseDryRun,
  observedCollectors,
  runDiagnose,
  selectDiagnosePlan,
  summarizeDiagnoseResult,
} from "../src/diagnose.mjs";
import { ONTOLOGY_COLLECTOR_COMMANDS, SUBSTITUTION_SCHEMA, collectorAction, collectorParams, receiptHash, validateDiagnosticPlan } from "../src/diagnostic-plan.mjs";
import { listEnvironments } from "../src/environments.mjs";
import { LoopBusyError } from "../src/lock.mjs";
import { readSessionTraces } from "../src/memory-traces.mjs";
import { verifyGatedCommand } from "../src/verifier-execution.mjs";
import { startPinnedVerifier } from "./pinned-verifier.mjs";
import { lookupDetails, lookupRecord, planScript, startFixture } from "./verifier-fixture.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const EXAMPLES = path.join(root, "examples", "runbooks");
const DASH = "—";

const BROKER = "ksre:collector/inspect-broker-health";
const STORAGE = "ksre:collector/inspect-storage-status";
const OWNERSHIP = "ksre:collector/inspect-resource-ownership";
const ISR = "ksre:collector/inspect-isr-status";
const CFS = "ksre:collector/inspect-cfs-cpu-throttling";
const TLS = "ksre:collector/inspect-tls-cert-metadata";
const ARGOCD = "ksre:collector/inspect-argocd-sync-drift";
const GROUP = "ksre:collector/inspect-consumer-group-state";
const SCHEMA = "ksre:collector/inspect-schema-compatibility";
// A collector id the harness has no read for. The pinned ontology names none
// such any more, so the tests of the unmapped path use this one.
const UNMAPPED = "ksre:collector/inspect-unmapped-probe";
const SYMPTOM = "ksre:symptom/under-replicated-partitions";
const FINDING = "Pod lab-broker-0 phase Running, not ready: kafka CrashLoopBackOff restarts 4";

// Contexts no kubeconfig holds. A run that got past the fake kubectl would reach nothing.
// In-process tests inject a fixed clock (2026-12-02); CLI subprocesses read the real clock,
// so layout() writes a copy with today's synthetic ownership date.
const TODAY = new Date().toISOString().slice(0, 10);
function configWithVerifiedAt(verifiedAt) {
  return {
    environments: [
      { name: "lab", trust: "allow-all", kubeContext: "ctx-diagnose-lab", namespace: "kafka", kafka: "lab", ownership: { verifiedAt, gitopsManaged: false } },
      { name: "bare", trust: "ask", kubeContext: "ctx-diagnose-bare", namespace: "kafka" },
      { name: "prod", trust: "read-only", kubeContext: "ctx-diagnose-prod", namespace: "kafka", kafka: "payments" },
    ],
  };
}
const CONFIG = configWithVerifiedAt("2026-12-01");
const LIVE_CONFIG = configWithVerifiedAt(TODAY);
const LAB = listEnvironments(CONFIG)[0];
const BASE = "kubectl --context ctx-diagnose-lab -n kafka";
const GET_PODS = `${BASE} get pods -l strimzi.io/cluster=lab -o wide`;
const GET_PVC = `${BASE} get pvc -l strimzi.io/cluster=lab`;
const GET_KAFKA = `${BASE} get kafka lab -o json`;

const FAKE_KUBECTL = `#!/bin/sh
printf '%s\\n' "$(basename "$0") $*" >> "$DIAGNOSE_CALLS"
if [ -n "$DIAGNOSE_PWD" ]; then pwd > "$DIAGNOSE_PWD"; fi
case " $* " in
  *" pvc "*)
    if [ "$DIAGNOSE_FAIL_PVC" = "1" ]; then
      echo "error: the pvc read was refused by the fake" >&2
      exit 1
    fi
    ;;
esac
if [ -n "$DIAGNOSE_STDOUT" ] && [ -f "$DIAGNOSE_STDOUT" ]; then
  cat "$DIAGNOSE_STDOUT"
  exit 0
fi
printf '%s\\n' '{"apiVersion":"v1","kind":"List","items":[]}'
`;

async function layout() {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-diagnose-"));
  const bin = path.join(dir, "bin");
  await mkdir(bin);
  await mkdir(path.join(dir, "runbooks"));
  for (const name of ["kubectl", "oc", "helm"]) {
    await writeFile(path.join(bin, name), FAKE_KUBECTL);
    await chmod(path.join(bin, name), 0o755);
  }
  const config = path.join(dir, "clusters.json");
  await writeFile(config, JSON.stringify(LIVE_CONFIG));
  const calls = path.join(dir, "calls.log");
  await writeFile(calls, "");
  return {
    dir,
    bin,
    config,
    calls,
    runbooks: path.join(dir, "runbooks"),
    memory: path.join(dir, "memory"),
    outbox: path.join(dir, "outbox"),
    audit: path.join(dir, "audit"),
    lock: path.join(dir, "state", "loop.lock"),
  };
}

function envFor(ctx, verifierUrl, extra = {}) {
  const env = { ...process.env };
  for (const name of Object.keys(env)) {
    if (name.startsWith("KAFKA_SRE_") || name.startsWith("DIAGNOSE_") || name.startsWith("SLACK_")) delete env[name];
  }
  env.PATH = `${ctx.bin}${path.delimiter}${env.PATH ?? ""}`;
  env.KUBECONFIG = "/dev/null";
  env.DIAGNOSE_CALLS = ctx.calls;
  env.KAFKA_SRE_VERIFIER_URL = verifierUrl;
  env.KAFKA_SRE_VERIFIER_TIMEOUT_MS = "20000";
  env.GIT_TERMINAL_PROMPT = "0";
  return { ...env, ...extra };
}

// The places every run gets, unless the test leaves them to a sandbox workdir.
function places(ctx) {
  return ["--config", ctx.config, "--memory", ctx.memory, "--outbox", ctx.outbox, "--audit", ctx.audit, "--lock", ctx.lock, "--dir", ctx.runbooks];
}

function cli(ctx, verifierUrl, args, { env = {}, withPlaces = true, timeoutMs = 60000 } = {}) {
  return harness(ctx, verifierUrl, ["diagnose", ...args, ...(withPlaces ? places(ctx) : [])], { env, timeoutMs });
}

// Any command of the CLI, with the fake kubectl first on PATH.
async function harness(ctx, verifierUrl, args, { env = {}, timeoutMs = 60000 } = {}) {
  await writeFile(ctx.calls, "");
  const argv = ["src/cli.mjs", ...args];
  const child = spawn(process.execPath, argv, { cwd: root, env: envFor(ctx, verifierUrl, env) });
  let stdout = "";
  let stderr = "";
  child.stdout.setEncoding("utf8");
  child.stderr.setEncoding("utf8");
  child.stdout.on("data", (chunk) => { stdout += chunk; });
  child.stderr.on("data", (chunk) => { stderr += chunk; });
  const result = await new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      child.kill("SIGKILL");
      reject(new Error(`timeout ${args.join(" ")}\n${stdout}\n${stderr}`));
    }, timeoutMs);
    child.on("close", (code) => {
      clearTimeout(timer);
      resolve({ code, stdout, stderr });
    });
  });
  result.calls = (await readFile(ctx.calls, "utf8")).split("\n").filter(Boolean);
  return result;
}

async function exists(file) {
  try {
    await access(file);
    return true;
  } catch {
    return false;
  }
}

// Every line of every .jsonl file under dir, parsed, and the text of them all.
async function jsonl(dir) {
  const rows = [];
  let text = "";
  let entries = [];
  try {
    entries = await readdir(dir, { recursive: true, withFileTypes: true });
  } catch (error) {
    if (error.code === "ENOENT" || error.code === "ENOTDIR") return { rows, text };
    throw error;
  }
  for (const entry of entries) {
    if (!entry.isFile()) continue;
    const body = await readFile(path.join(entry.parentPath ?? entry.path, entry.name), "utf8");
    text += body;
    if (!entry.name.endsWith(".jsonl")) continue;
    for (const line of body.split("\n")) {
      if (line) rows.push({ file: entry.name, ...JSON.parse(line) });
    }
  }
  return { rows, text };
}

function ontologyFixture(collectors = [BROKER, UNMAPPED, STORAGE, OWNERSHIP], extra = {}) {
  return startFixture({ byTool: { plan_diagnostics: planScript(collectors), ...extra } });
}

// runDiagnose in this process, with a runner that starts nothing.
async function inProcess(flags, options = {}) {
  let printed = "";
  const calls = [];
  const remembered = [];
  const run = await runDiagnose({
    args: diagnoseArgs({ cluster: "lab", ...flags }),
    config: CONFIG,
    runbookFolders: [{ dir: EXAMPLES, source: "example" }],
    now: new Date("2026-12-02T00:00:00Z"),
    env: {},
    // Never the repository's own outbox.
    auditDir: path.join(await mkdtemp(path.join(tmpdir(), "kafka-sre-diagnose-audit-")), "audit"),
    out: (text) => { printed += text; },
    remember: async (fields) => { remembered.push(fields); },
    verifyExecution: async () => ({ checked: true, sent: true, execute: true, verdict: "pass", claimStatus: "observed", codes: [], rules: [] }),
    runCommand: async (argv, settings) => {
      calls.push({ line: argv.join(" "), settings });
      return { return_code: 0, stdout: "ok\n", stderr: "" };
    },
    ...options,
  });
  return { run, printed, calls, remembered };
}

test("the flags of diagnose are checked before anything is read", () => {
  assert.deepEqual(DIAGNOSE_SELECTORS, ["symptom", "runbook", "finding", "plan"]);
  // parseArgs gives --symptom as a list, because another command repeats it.
  assert.deepEqual(diagnoseArgs({ cluster: "lab", symptom: [SYMPTOM] }), { cluster: "lab", selector: "symptom", value: SYMPTOM, dryRun: false, json: false, parameters: {} });
  assert.deepEqual(diagnoseArgs({ cluster: "lab", runbook: "broker-pod-not-ready", "dry-run": true, json: true }), { cluster: "lab", selector: "runbook", value: "broker-pod-not-ready", dryRun: true, json: true, parameters: {} });
  // The collector parameters: only the ones given, each a literal of its own shape, and only with --symptom.
  assert.deepEqual(diagnoseArgs({ cluster: "lab", symptom: [SYMPTOM], group: "orders-consumer", topic: "orders.v1", "broker-id": "2", subject: "orders-value" }).parameters, { group_id: "orders-consumer", topic: "orders.v1", broker_id: 2, subject: "orders-value" });
  assert.deepEqual(diagnoseArgs({ cluster: "lab", symptom: [SYMPTOM], "broker-id": "0" }).parameters, { broker_id: 0 });
  const refusedParameter = (flags, pattern) => assert.throws(() => diagnoseArgs({ cluster: "lab", symptom: [SYMPTOM], ...flags }), pattern, JSON.stringify(flags));
  refusedParameter({ group: true }, /--group needs a consumer group id\./);
  refusedParameter({ group: "orders consumer" }, /--group needs a consumer group id\./);
  refusedParameter({ group: "${GROUP}" }, /--group needs a consumer group id\./);
  refusedParameter({ group: "-leading" }, /--group needs a consumer group id\./);
  refusedParameter({ topic: true }, /--topic needs a topic name\./);
  refusedParameter({ topic: ".." }, /--topic needs a topic name\./);
  refusedParameter({ topic: "orders,strimzi.io/cluster=prod" }, /--topic needs a topic name\./);
  refusedParameter({ subject: true }, /--subject needs a Schema Registry subject\./);
  refusedParameter({ subject: "orders/value" }, /--subject needs a Schema Registry subject\./);
  for (const value of [true, "", "-1", "1.5", "01", "two", "10000", "1e2"]) refusedParameter({ "broker-id": value }, /--broker-id needs a broker number from 0 to 9999\./);
  for (const [flag, value] of [["group", "g"], ["topic", "t"], ["broker-id", "1"], ["subject", "s"]]) {
    for (const selector of [{ runbook: "x" }, { finding: "y" }, { plan: "z.json" }]) {
      assert.throws(() => diagnoseArgs({ cluster: "lab", ...selector, [flag]: value }), new RegExp(`--${flag} goes with --symptom`), `${flag} ${JSON.stringify(selector)}`);
    }
  }
  assert.equal(diagnoseArgs({ cluster: "lab", finding: FINDING }).selector, "finding");
  assert.equal(diagnoseArgs({ cluster: "lab", plan: "plan.json" }).selector, "plan");

  const refused = (flags, pattern, positionals) => assert.throws(() => diagnoseArgs(flags, positionals), pattern, JSON.stringify(flags));
  refused({ runbook: "x" }, /diagnose needs --cluster <env>\./);
  refused({ cluster: true, runbook: "x" }, /diagnose needs --cluster <env>\./);
  refused({ cluster: "lab" }, /exactly one of --symptom, --runbook, --finding and --plan\./);
  refused({ cluster: "lab", symptom: [SYMPTOM], runbook: "x" }, /exactly one of .* got --symptom and --runbook\./);
  refused({ cluster: "lab", runbook: "x", finding: "y", plan: "z" }, /got --runbook and --finding and --plan\./);
  refused({ cluster: "lab", symptom: true }, /--symptom needs a ksre:symptom id\./);
  refused({ cluster: "lab", symptom: [SYMPTOM, SYMPTOM] }, /diagnose takes one --symptom\./);
  refused({ cluster: "lab", runbook: true }, /--runbook needs a runbook name\./);
  refused({ cluster: "lab", finding: true }, /--finding needs the finding line\./);
  refused({ cluster: "lab", plan: true }, /--plan needs a plan file\./);
  refused({ cluster: "lab", runbook: "x", "dry-run": "yes" }, /--dry-run takes no value\./);
  refused({ cluster: "lab", runbook: "x", json: "yes" }, /--json takes no value\./);
  refused({ cluster: "lab", runbook: "x" }, /diagnose takes flags only\./, ["extra"]);
});

// A parameter value for every collector that takes one.
const ALL_PARAMS = { group_id: "orders-consumer", topic: "orders", broker_id: 1, subject: "orders-value" };

test("the ontology map holds all nine collectors in a fixed order: eight kubectl gets and one registry read", () => {
  assert.deepEqual(Object.keys(ONTOLOGY_COLLECTOR_COMMANDS), [BROKER, STORAGE, OWNERSHIP, ISR, TLS, ARGOCD, CFS, GROUP, SCHEMA]);
  assert.equal(Object.isFrozen(ONTOLOGY_COLLECTOR_COMMANDS), true);
  const named = { kubeContext: "ctx-diagnose-lab", namespace: "kafka", kafka: "lab" };
  const unnamed = { kubeContext: "ctx-diagnose-lab", namespace: "kafka", kafka: "" };
  assert.equal(ONTOLOGY_COLLECTOR_COMMANDS[BROKER].command(named), GET_PODS);
  assert.equal(ONTOLOGY_COLLECTOR_COMMANDS[STORAGE].command(named), GET_PVC);
  assert.equal(ONTOLOGY_COLLECTOR_COMMANDS[OWNERSHIP].command(named), GET_KAFKA);
  assert.equal(ONTOLOGY_COLLECTOR_COMMANDS[OWNERSHIP].command(unnamed), `${BASE} get kafka -o json`);
  assert.match(ONTOLOGY_COLLECTOR_COMMANDS[OWNERSHIP].covers, /ownerReferences/);
  assert.equal(ONTOLOGY_COLLECTOR_COMMANDS[BROKER].command(named, { broker_id: 0 }), `${BASE} get pods -l strimzi.io/cluster=lab,apps.kubernetes.io/pod-index=0 -o wide`);
  assert.equal(ONTOLOGY_COLLECTOR_COMMANDS[ISR].command(named), `${BASE} get kafkatopics -l strimzi.io/cluster=lab -o json`);
  assert.equal(ONTOLOGY_COLLECTOR_COMMANDS[ISR].command(named, { topic: "orders" }), `${BASE} get kafkatopics -l strimzi.io/cluster=lab --field-selector metadata.name=orders -o json`);
  // The six newer collectors build nothing for an environment with no Kafka name: a read of
  // every Kafka in the namespace could not be bound to one. The three older ones stay as they were.
  for (const id of [ISR, TLS, ARGOCD, CFS, GROUP]) {
    assert.equal(ONTOLOGY_COLLECTOR_COMMANDS[id].command(unnamed, ALL_PARAMS), null, id);
    assert.equal(collectorAction(id, unnamed, collectorParams(id, ALL_PARAMS)), null, id);
  }
  assert.equal(ONTOLOGY_COLLECTOR_COMMANDS[SCHEMA].tool(unnamed, { subject: "orders-value" }), null);
  assert.equal(collectorAction(SCHEMA, unnamed, { subject: "orders-value" }), null);
  assert.equal(ONTOLOGY_COLLECTOR_COMMANDS[BROKER].command(unnamed), `${BASE} get pods -l strimzi.io/kind=Kafka -o wide`);
  assert.equal(ONTOLOGY_COLLECTOR_COMMANDS[STORAGE].command(unnamed), `${BASE} get pvc -l strimzi.io/kind=Kafka`);
  assert.equal(ONTOLOGY_COLLECTOR_COMMANDS[TLS].command(named), `${BASE} get certificates -l strimzi.io/cluster=lab -o json`);
  assert.equal(ONTOLOGY_COLLECTOR_COMMANDS[TLS].allows_secrets, false);
  assert.equal(ONTOLOGY_COLLECTOR_COMMANDS[ARGOCD].command(named), `${BASE} get applications.argoproj.io -l strimzi.io/cluster=lab -o json`);
  assert.equal(ONTOLOGY_COLLECTOR_COMMANDS[CFS].command(named), `${BASE} get pods -l strimzi.io/cluster=lab,strimzi.io/broker-role=true -o json`);
  assert.equal(ONTOLOGY_COLLECTOR_COMMANDS[CFS].command(named, { broker_id: 2 }), `${BASE} get pods -l strimzi.io/cluster=lab,strimzi.io/broker-role=true,apps.kubernetes.io/pod-index=2 -o json`);
  assert.equal(ONTOLOGY_COLLECTOR_COMMANDS[GROUP].command(named, { group_id: "orders-consumer" }), `${BASE} get kafkaconsumergroups -l strimzi.io/cluster=lab --field-selector metadata.name=orders-consumer -o json`);
  // A collector that cannot run without a parameter gives nothing when it is missing: no value is made up.
  assert.equal(ONTOLOGY_COLLECTOR_COMMANDS[GROUP].command(named), null);
  assert.deepEqual(ONTOLOGY_COLLECTOR_COMMANDS[GROUP].requiredParams, ["group_id"]);
  assert.equal(ONTOLOGY_COLLECTOR_COMMANDS[SCHEMA].tool(named), null);
  assert.deepEqual(ONTOLOGY_COLLECTOR_COMMANDS[SCHEMA].requiredParams, ["subject"]);
  assert.deepEqual([ONTOLOGY_COLLECTOR_COMMANDS[SCHEMA].kind, ONTOLOGY_COLLECTOR_COMMANDS[SCHEMA].command], ["tool", undefined]);
  assert.deepEqual(ONTOLOGY_COLLECTOR_COMMANDS[SCHEMA].tool({ ...named, clusterName: "lab" }, { subject: "orders-value" }), {
    name: "mcp__schema-registry__get_subject_compatibility",
    arguments: { cluster: "lab", namespace: "kafka", kafka: "lab", subject: "orders-value" },
  });
  const older = new Set([BROKER, STORAGE, OWNERSHIP]);
  for (const id of Object.keys(ONTOLOGY_COLLECTOR_COMMANDS)) {
    for (const scope of older.has(id) ? [named, unnamed] : [named]) {
      for (const params of [ALL_PARAMS, { group_id: "g", subject: "s" }]) {
        const entry = ONTOLOGY_COLLECTOR_COMMANDS[id];
        const node = entry.kind === "tool" ? { tool: entry.tool(scope, params) } : { command: entry.command(scope, params) };
        const label = JSON.stringify(node);
        assert.equal(validateDiagnosticPlan({ nodes: [{ id: "x", after: null, ...node }] }).ok, true, label);
        // No collector reads a Secret, and none runs a command in a container.
        assert.doesNotMatch(label, /secret/i, label);
        assert.doesNotMatch(label, /\bexec\b|\bcp\b|\battach\b|port-forward/, label);
        if (node.command) assert.match(node.command, /^kubectl --context ctx-diagnose-lab -n kafka get /, label);
      }
    }
  }
});

test("--dry-run previews the plan of each selector, takes no lock and runs nothing", async () => {
  const ctx = await layout();
  const fixture = await ontologyFixture();
  // A lock another loop holds: a preview does not wait for it and does not touch it.
  await mkdir(path.dirname(ctx.lock), { recursive: true });
  const held = JSON.stringify({ owner: "tick", environment: "", pid: process.pid, at: new Date().toISOString(), token: "held-by-the-test" });
  await writeFile(ctx.lock, held);
  try {
    const symptom = await cli(ctx, fixture.url, ["--cluster", "lab", "--symptom", SYMPTOM, "--dry-run", "--json"]);
    assert.equal(symptom.code, 0, symptom.stderr);
    const preview = JSON.parse(symptom.stdout);
    assert.deepEqual(Object.keys(preview), ["ok", "dryRun", "cluster", "namespace", "source", "runbook", "planHash", "plan", "mappedCollectors", "unmappedCollectors", "abstentions", "skipped", "reason"]);
    assert.deepEqual([preview.ok, preview.dryRun, preview.cluster, preview.namespace, preview.source, preview.reason], [true, true, "lab", "kafka", "ontology", ""]);
    assert.deepEqual(preview.plan.nodes.map((node) => node.command), [GET_PODS, GET_PVC, GET_KAFKA]);
    assert.deepEqual(preview.plan.nodes.map((node) => node.guard), [null, { return_code: 0 }, { return_code: 0 }]);
    assert.equal(preview.planHash, validateDiagnosticPlan(preview.plan).planHash);
    assert.deepEqual(preview.mappedCollectors.map((item) => [item.collector, item.nodeId]), [[BROKER, "inspect-broker-health"], [STORAGE, "inspect-storage-status"], [OWNERSHIP, "inspect-resource-ownership"]]);
    assert.deepEqual(preview.unmappedCollectors, [UNMAPPED]);
    assert.deepEqual(preview.abstentions, [`Insufficient live evidence ${DASH} run ${UNMAPPED} first. Named by plan_diagnostics.`]);
    assert.deepEqual(symptom.calls, []);
    // Only plan_diagnostics was asked. No command was sent for a check.
    assert.deepEqual(fixture.requests.map((request) => request.body.symptom), [SYMPTOM]);

    const text = await cli(ctx, fixture.url, ["--cluster", "lab", "--symptom", SYMPTOM, "--dry-run"]);
    assert.equal(text.code, 0, text.stderr);
    assert.match(text.stdout, /^Kafka SRE diagnose, dry run: no command was run and no lock was taken\.\ncluster: lab\nnamespace: kafka\nsource: ontology\nplanHash: sha256:[0-9a-f]{64}\n/);
    assert.ok(text.stdout.includes(`- inspect-storage-status (after inspect-broker-health when {"return_code":0}): ${GET_PVC}`), text.stdout);
    assert.ok(text.stdout.includes(`- ${OWNERSHIP} -> node inspect-resource-ownership: `), text.stdout);
    assert.ok(text.stdout.includes(`- Insufficient live evidence ${DASH} run ${UNMAPPED} first.`), text.stdout);
    assert.equal(text.stdout, `${formatDiagnoseDryRun(preview)}\n`);

    const runbook = await cli(ctx, fixture.url, ["--cluster", "lab", "--runbook", "broker-pod-not-ready", "--dry-run", "--json"]);
    assert.equal(runbook.code, 0, runbook.stderr);
    const fromRunbook = JSON.parse(runbook.stdout);
    assert.deepEqual([fromRunbook.ok, fromRunbook.source, fromRunbook.runbook], [true, "runbook", "broker-pod-not-ready"]);
    assert.deepEqual(fromRunbook.plan.nodes.map((node) => node.command), [GET_PODS]);
    assert.equal(fromRunbook.skipped[0].reason, "placeholder");
    assert.equal(fromRunbook.skipped.every((item) => item.reason === "placeholder" || item.reason === "after-stop"), true);

    const finding = await cli(ctx, fixture.url, ["--cluster", "lab", "--finding", FINDING, "--dry-run", "--json"]);
    assert.equal(finding.code, 0, finding.stderr);
    const fromFinding = JSON.parse(finding.stdout);
    assert.deepEqual([fromFinding.ok, fromFinding.source, fromFinding.runbook, fromFinding.planHash], [true, "runbook", "broker-pod-not-ready", fromRunbook.planHash]);

    const planFile = path.join(ctx.dir, "plan.json");
    await writeFile(planFile, JSON.stringify({ nodes: [
      { id: "kafka", after: null, command: GET_KAFKA },
      { id: "pods", after: "kafka", command: GET_PODS, guard: { return_code: 0, stderr_empty: true } },
    ] }));
    const plan = await cli(ctx, fixture.url, ["--cluster", "lab", "--plan", planFile, "--dry-run", "--json"]);
    assert.equal(plan.code, 0, plan.stderr);
    const fromPlan = JSON.parse(plan.stdout);
    assert.deepEqual([fromPlan.ok, fromPlan.source, fromPlan.runbook], [true, "harness", null]);
    assert.deepEqual(fromPlan.plan.nodes.map((node) => node.id), ["kafka", "pods"]);
    assert.deepEqual(fromPlan.plan.nodes[1].guard, { return_code: 0, stderr_empty: true });

    for (const result of [text, runbook, finding, plan]) assert.deepEqual(result.calls, []);
    // Nothing was recorded for a preview, and the other loop's lock is as it was.
    assert.equal(await readFile(ctx.lock, "utf8"), held);
    assert.equal(await exists(ctx.memory), false);
    assert.equal(await exists(ctx.audit), false);
    assert.equal(await exists(ctx.outbox), false);
    assert.equal(fixture.requests.every((request) => request.url.includes("plan")), true);
  } finally {
    await fixture.close();
  }
});

test("a selector that gives no plan says why, exits 1 and runs nothing, with and without --dry-run", async () => {
  const ctx = await layout();
  const fixture = await ontologyFixture([UNMAPPED, "ksre:collector/inspect-unmapped-other"]);
  try {
    await writeFile(path.join(ctx.runbooks, "broken.md"), "# A page that is not a runbook\n\nNo sections here.\n");
    const templated = path.join(ctx.dir, "templated.json");
    await writeFile(templated, JSON.stringify({ nodes: [{ id: "r", after: null, command: `${BASE} get pod \${POD}` }] }));
    const notJson = path.join(ctx.dir, "not-json.json");
    await writeFile(notJson, "{ nodes: [ }");
    const tooLong = path.join(ctx.dir, "too-long.json");
    await writeFile(tooLong, JSON.stringify({ nodes: [{ id: "r", after: null, command: GET_PODS }], pad: "x".repeat(17000) }));

    const cases = [
      { args: ["--symptom", SYMPTOM], source: "ontology", reason: /No collector of the plan has a kubectl read in the harness\./ },
      { args: ["--symptom", "the brokers are down; kubectl delete ns kafka"], source: "ontology", reason: /The symptom is not a ksre:symptom id\./ },
      { args: ["--runbook", "no-such-runbook"], source: "runbook", reason: /No runbook is named "no-such-runbook"\. Known runbooks: .*broker-pod-not-ready/ },
      { args: ["--runbook", "broken"], source: "runbook", reason: /does not hold to the runbook format/ },
      { args: ["--finding", "nothing like a finding"], source: "runbook", reason: /No runbook matches the finding\./ },
      { args: ["--plan", templated], source: "harness", reason: /template or substitution marker/ },
      { args: ["--plan", notJson], source: "harness", reason: /The plan file is not JSON\./ },
      { args: ["--plan", tooLong], source: "harness", reason: /The plan file is longer than 16384 bytes\./ },
      { args: ["--plan", path.join(ctx.dir, "absent.json")], source: "harness", reason: /The plan file could not be read\./ },
    ];
    for (const item of cases) {
      for (const dryRun of [true, false]) {
        const result = await cli(ctx, fixture.url, ["--cluster", "lab", ...item.args, ...(dryRun ? ["--dry-run"] : []), "--json"]);
        const label = `${item.args.join(" ")} dryRun=${dryRun}`;
        assert.equal(result.code, 1, label);
        const body = JSON.parse(result.stdout);
        assert.deepEqual([body.ok, body.dryRun, body.cluster, body.namespace, body.source, body.plan, body.planHash], [false, dryRun, "lab", "kafka", item.source, null, null], label);
        assert.match(body.reason, item.reason, label);
        assert.deepEqual(result.calls, [], label);
      }
    }
    const unmapped = JSON.parse((await cli(ctx, fixture.url, ["--cluster", "lab", "--symptom", SYMPTOM, "--json"])).stdout);
    assert.deepEqual(unmapped.unmappedCollectors, [UNMAPPED, "ksre:collector/inspect-unmapped-other"]);
    assert.equal(unmapped.abstentions.length, 2);
    assert.deepEqual(unmapped.mappedCollectors, []);
    assert.deepEqual(unmapped.skipped, []);

    const human = await cli(ctx, fixture.url, ["--cluster", "lab", "--symptom", SYMPTOM]);
    assert.equal(human.code, 1);
    assert.match(human.stdout, /^Kafka SRE diagnose: cluster lab, namespace kafka, source ontology\.\nNo plan was built, so no command was run: /);
    assert.ok(human.stdout.includes(`- Insufficient live evidence ${DASH} run ${UNMAPPED} first.`), human.stdout);
    const preview = await cli(ctx, fixture.url, ["--cluster", "lab", "--finding", "nothing like a finding", "--dry-run"]);
    assert.equal(preview.code, 1);
    assert.match(preview.stdout, /planHash: none\n\nNo plan was built: No runbook matches the finding\./);

    // No lock was taken, and nothing was written, for a run with no plan.
    assert.equal(await exists(ctx.lock), false);
    assert.equal(await exists(ctx.memory), false);
    assert.equal(await exists(ctx.audit), false);
  } finally {
    await fixture.close();
  }

  // A verifier that does not answer gives no plan, and the reason says it did not answer.
  const closed = await startFixture();
  const url = closed.url;
  await closed.close();
  const down = await cli(ctx, url, ["--cluster", "lab", "--symptom", SYMPTOM, "--dry-run", "--json"], { env: { KAFKA_SRE_VERIFIER_TIMEOUT_MS: "500" } });
  assert.equal(down.code, 1);
  assert.match(JSON.parse(down.stdout).reason, /named no read-only collector for the symptom\. plan_diagnostics answered /);
  assert.deepEqual(down.calls, []);
});

test("the command line is refused before a file is read", async () => {
  const ctx = await layout();
  const cases = [
    [["--runbook", "broker-pod-not-ready"], /diagnose needs --cluster <env>\./],
    [["--cluster", "lab"], /diagnose needs exactly one of --symptom, --runbook, --finding and --plan\./],
    [["--cluster", "lab", "--symptom", SYMPTOM, "--runbook", "broker-pod-not-ready"], /got --symptom and --runbook\./],
    [["--cluster", "lab", "--symptom", SYMPTOM, "--symptom", SYMPTOM], /diagnose takes one --symptom\./],
    [["--cluster", "lab", "--symptom", "--dry-run"], /--symptom needs a ksre:symptom id\./],
    [["--cluster", "lab", "--runbook", "--json"], /--runbook needs a runbook name\./],
    [["--cluster", "lab", "--finding", "--plan", "--dry-run"], /--finding needs the finding line\./],
    [["--cluster", "lab", "--dry-run", "yes", "--runbook", "broker-pod-not-ready"], /--dry-run takes no value\./],
    [["--cluster", "lab", "--runbook", "broker-pod-not-ready", "--json", "yes"], /--json takes no value\./],
    [["--cluster", "lab", "extra", "--runbook", "broker-pod-not-ready"], /diagnose takes flags only\./],
    [["--cluster", "nowhere", "--runbook", "broker-pod-not-ready"], /Unknown environment "nowhere"\. Known environments: lab, bare, prod\./],
  ];
  for (const [args, pattern] of cases) {
    // The verifier address is one nothing listens on: a refused line never asks it.
    const result = await cli(ctx, "http://127.0.0.1:1", args);
    assert.equal(result.code, 1, args.join(" "));
    assert.match(result.stderr, pattern, args.join(" "));
    assert.equal(result.stdout, "", args.join(" "));
    assert.deepEqual(result.calls, [], args.join(" "));
  }
  // The flags are judged before the cluster file is opened.
  const missing = await cli(ctx, "http://127.0.0.1:1", ["--cluster", "lab", "--config", path.join(ctx.dir, "absent.json")], { withPlaces: false });
  assert.match(missing.stderr, /exactly one of --symptom/);
  assert.equal(await exists(ctx.lock), false);
  assert.equal(await exists(ctx.memory), false);
});

test("a live run reads through the fake kubectl and leaves receipts, substitution records, an action row and a trace", async () => {
  const ctx = await layout();
  const fixture = await ontologyFixture();
  try {
    const live = await cli(ctx, fixture.url, ["--cluster", "lab", "--symptom", SYMPTOM, "--json", "--correlation-id", "cor_diagnose0001"]);
    assert.equal(live.code, 0, `${live.stdout}\n${live.stderr}`);
    const body = JSON.parse(live.stdout);
    assert.deepEqual(Object.keys(body), [
      "ok", "dryRun", "cluster", "namespace", "source", "runbook", "planSource", "stopReason", "planHash", "correlationId", "failureClass", "code", "reason",
      "substitutions", "receipts", "notChecked", "mappedCollectors", "unmappedCollectors", "observedCollectors", "abstentions", "skipped", "audit",
    ]);
    assert.deepEqual(
      [body.ok, body.dryRun, body.cluster, body.namespace, body.source, body.planSource, body.stopReason, body.correlationId, body.failureClass, body.code, body.substitutions],
      [true, false, "lab", "kafka", "ontology", "ontology", "completed", "cor_diagnose0001", null, null, 2],
    );
    assert.match(body.planHash, /^sha256:[0-9a-f]{64}$/);
    assert.deepEqual(body.receipts.map((item) => [item.nodeId, item.literal, item.receipt.return_code, item.substituted]), [
      ["inspect-broker-health", GET_PODS, 0, false],
      ["inspect-storage-status", GET_PVC, 0, true],
      ["inspect-resource-ownership", GET_KAFKA, 0, true],
    ]);
    assert.match(body.receipts[0].receipt.stdout, /"kind":"List"/);
    assert.deepEqual(body.notChecked, []);
    assert.deepEqual(body.observedCollectors, [BROKER, STORAGE, OWNERSHIP]);
    assert.deepEqual(body.unmappedCollectors, [UNMAPPED]);
    assert.equal(body.abstentions.length, 1);
    assert.deepEqual(body.audit, { dir: ctx.audit, written: 6, failed: 0 });

    // The three reads ran as they were planned, in order, and nothing else did.
    assert.deepEqual(live.calls, [GET_PODS, GET_PVC, GET_KAFKA]);
    assert.deepEqual(fixture.requests.map((request) => request.url.replace("/v1/", "")).map((name) => name.replaceAll("-", "_")), ["plan_diagnostics", "check_command", "check_command", "check_command"]);

    const audit = await jsonl(ctx.audit);
    const substitutions = audit.rows.filter((row) => row.file.startsWith("substitutions-"));
    assert.deepEqual(substitutions.map((row) => [row.schema, row.node_id, row.plan_source, row.correlation_id, row.evidence_label]), [
      [SUBSTITUTION_SCHEMA, "inspect-broker-health", "ontology", "cor_diagnose0001", "Observed"],
      [SUBSTITUTION_SCHEMA, "inspect-storage-status", "ontology", "cor_diagnose0001", "Observed"],
      [SUBSTITUTION_SCHEMA, "inspect-resource-ownership", "ontology", "cor_diagnose0001", "Observed"],
    ]);
    assert.deepEqual(substitutions.map((row) => row.receipt_hash), body.receipts.map((item) => item.receiptHash));
    assert.equal(substitutions.every((row) => row.plan_hash === body.planHash && row.verifier.verdict === "pass" && row.gate.action === "allow" && row.gate.action_class === "read"), true);
    const gates = audit.rows.filter((row) => row.event === "gate");
    assert.equal(gates.length, 3);
    assert.equal(gates.every((row) => row.source === "cli" && row.final_verdict === "allow"), true, JSON.stringify(gates[0]));

    const actions = (await jsonl(path.join(ctx.memory, "actions"))).rows;
    assert.equal(actions.length, 1);
    assert.deepEqual([actions[0].kind, actions[0].source, actions[0].environment, actions[0].ok], ["diagnose", "cli", "lab", true]);
    assert.match(actions[0].summary, /^ontology plan sha256:[0-9a-f]{12} completed: 3 steps, 3 collectors observed, 0 not checked$/);

    const traces = await readSessionTraces(ctx.memory, {});
    assert.equal(traces.length, 1);
    assert.deepEqual([traces[0].kind, traces[0].source, traces[0].environment, traces[0].correlation_id, traces[0].outcome], ["diagnostic-plan", "cli", "lab", "cor_diagnose0001", "ok"]);
    assert.match(traces[0].session_id, /^cli-\d{4}-\d{2}-\d{2}$/);
    assert.match(traces[0].summary, /^diagnose: ontology plan /);
    assert.equal(traces[0].verified_checks.length, 1);
    // The lock was held for the run and given back.
    assert.equal(await exists(ctx.lock), false);

    // KAFKA_SRE_TRACES=0 keeps the action row and writes no trace.
    const quiet = await layout();
    const untraced = await cli(quiet, fixture.url, ["--cluster", "lab", "--runbook", "broker-pod-not-ready"], { env: { KAFKA_SRE_TRACES: "0" } });
    assert.equal(untraced.code, 0, untraced.stderr);
    assert.deepEqual(untraced.calls, [GET_PODS]);
    assert.match(untraced.stdout, /^Kafka SRE diagnose: cluster lab, namespace kafka, source runbook\.\nKafka SRE diagnostic plan sha256:[0-9a-f]{12}: 1 read-only step run, 0 without a model round-trip\. Stopped: completed\./);
    assert.match(untraced.stdout, /\nObserved\n- Step 1, node check-1: kubectl --context ctx-diagnose-lab /);
    assert.match(untraced.stdout, /\nNot checked\n- Nothing was left out/);
    assert.match(untraced.stdout, /\nSkipped runbook commands \(not run\)\n- placeholder: kubectl --context CONTEXT -n NAMESPACE describe pod POD\n/);
    assert.doesNotMatch(untraced.stdout, /Observed collectors/);
    const quietActions = (await jsonl(path.join(quiet.memory, "actions"))).rows;
    assert.deepEqual(quietActions.map((row) => [row.kind, row.environment, row.ok]), [["diagnose", "lab", true]]);
    assert.deepEqual(await readSessionTraces(quiet.memory, {}), []);
    assert.equal(await exists(path.join(quiet.memory, "traces")), false);

    // Memory that cannot be written does not fail the run or its output.
    const blocked = await layout();
    await writeFile(blocked.memory, "a file where the memory folder would be\n");
    const unrecorded = await cli(blocked, fixture.url, ["--cluster", "lab", "--finding", FINDING, "--json"]);
    assert.equal(unrecorded.code, 0, unrecorded.stderr);
    assert.match(unrecorded.stderr, /memory: not written/);
    assert.deepEqual([JSON.parse(unrecorded.stdout).ok, JSON.parse(unrecorded.stdout).runbook], [true, "broker-pod-not-ready"]);
  } finally {
    await fixture.close();
  }
});

test("a step that fails, a verifier that does not pass and a gate that does not say read all stop the run with exit 1", async () => {
  const ctx = await layout();
  const fixture = await ontologyFixture();
  try {
    // The second read fails: the third never runs, and only the first collector is observed.
    const failed = await cli(ctx, fixture.url, ["--cluster", "lab", "--symptom", SYMPTOM, "--json"], { env: { DIAGNOSE_FAIL_PVC: "1" } });
    assert.equal(failed.code, 1, failed.stderr);
    const body = JSON.parse(failed.stdout);
    assert.equal(body.ok, false);
    assert.notEqual(body.stopReason, "completed");
    assert.deepEqual(body.receipts.map((item) => [item.nodeId, item.receipt.return_code]), [["inspect-broker-health", 0], ["inspect-storage-status", 1]]);
    assert.equal(typeof body.receipts[1].failureClass, "string");
    assert.deepEqual(body.observedCollectors, [BROKER]);
    assert.deepEqual(body.notChecked.map((item) => item.nodeId), ["inspect-resource-ownership"]);
    assert.deepEqual(failed.calls, [GET_PODS, GET_PVC]);
    const actions = (await jsonl(path.join(ctx.memory, "actions"))).rows;
    assert.deepEqual(actions.map((row) => [row.kind, row.ok]), [["diagnose", false]]);
    const traces = await readSessionTraces(ctx.memory, {});
    assert.deepEqual(traces.map((row) => [row.kind, row.outcome, row.verified_checks.length, row.ruled_out.length]), [["diagnostic-plan", "failed", 0, 1]]);

    // A plan file is gated like any other plan: a write stops it before anything runs.
    const writing = path.join(ctx.dir, "writing.json");
    await writeFile(writing, JSON.stringify({ nodes: [
      { id: "roll", after: null, command: `${BASE} annotate strimzipodset lab-broker strimzi.io/manual-rolling-update=true` },
      { id: "pods", after: "roll", command: GET_PODS, guard: { return_code: 0 } },
    ] }));
    const gated = await cli(ctx, fixture.url, ["--cluster", "lab", "--plan", writing, "--json"]);
    assert.equal(gated.code, 1, gated.stderr);
    const refused = JSON.parse(gated.stdout);
    assert.deepEqual([refused.ok, refused.stopReason, refused.planSource, refused.receipts.length], [false, "safety-abort", "harness", 0]);
    assert.match(refused.reason, /A plan runs a call only when the gate says read and allow\./);
    assert.doesNotMatch(refused.reason, /trust is read-only/);
    assert.deepEqual(refused.notChecked.map((item) => item.nodeId), ["roll", "pods"]);
    assert.deepEqual(gated.calls, []);
    const human = await cli(ctx, fixture.url, ["--cluster", "lab", "--plan", writing]);
    assert.equal(human.code, 1);
    assert.match(human.stdout, /Stopped: safety-abort\./);
    assert.match(human.stdout, /\nObserved\n- Nothing\. No command was run\.\n/);
  } finally {
    await fixture.close();
  }

  const blocking = await ontologyFixture([BROKER, STORAGE], {
    check_command: { kind: "verdict", verdict: "block", violations: [{ code: "ksre:violation-category/unsupported-claim", category: "ksre:violation-category/unsupported-claim", rule: "verifier:rule/demo", message: "no" }] },
  });
  try {
    const stopped = await cli(ctx, blocking.url, ["--cluster", "lab", "--symptom", SYMPTOM, "--json"]);
    assert.equal(stopped.code, 1, stopped.stderr);
    const body = JSON.parse(stopped.stdout);
    assert.deepEqual([body.ok, body.stopReason, body.receipts.length, body.substitutions], [false, "verifier-abort", 0, 0]);
    assert.deepEqual(body.observedCollectors, []);
    assert.deepEqual(body.mappedCollectors.map((item) => item.collector), [BROKER, STORAGE]);
    assert.deepEqual(stopped.calls, []);
  } finally {
    await blocking.close();
  }
});

test("a run waits for no other loop: a held lock refuses it, and a preview does not need the lock", async () => {
  const ctx = await layout();
  const fixture = await ontologyFixture();
  try {
    await mkdir(path.dirname(ctx.lock), { recursive: true });
    const held = JSON.stringify({ owner: "tick", environment: "lab", pid: process.pid, at: new Date().toISOString(), token: "held-by-the-test" });
    await writeFile(ctx.lock, held);
    const busy = await cli(ctx, fixture.url, ["--cluster", "lab", "--symptom", SYMPTOM, "--json"]);
    assert.equal(busy.code, 1);
    assert.match(busy.stderr, new RegExp(`^Another loop is running: tick \\(pid ${process.pid}\\) since `));
    assert.equal(busy.stdout, "");
    assert.deepEqual(busy.calls, []);
    assert.equal(await exists(ctx.memory), false);
    assert.equal(await exists(ctx.audit), false);

    // In this process the refusal is the lock's own error, and no command starts.
    const refusedCalls = [];
    await assert.rejects(() => runDiagnose({
      args: diagnoseArgs({ cluster: "lab", runbook: "broker-pod-not-ready" }),
      config: CONFIG,
      lockFile: ctx.lock,
      runbookFolders: [{ dir: EXAMPLES, source: "example" }],
      auditDir: ctx.audit,
      env: {},
      out: () => {},
      runCommand: async (argv) => { refusedCalls.push(argv); return { return_code: 0, stdout: "", stderr: "" }; },
    }), (error) => error instanceof LoopBusyError && error.holder.owner === "tick");
    assert.deepEqual(refusedCalls, []);

    const preview = await cli(ctx, fixture.url, ["--cluster", "lab", "--symptom", SYMPTOM, "--dry-run", "--json"]);
    assert.equal(preview.code, 0, preview.stderr);
    assert.equal(JSON.parse(preview.stdout).ok, true);
    assert.equal(await readFile(ctx.lock, "utf8"), held);

    // While a run holds the lock it names the command and the environment.
    const seen = [];
    const { run } = await inProcess({ runbook: "broker-pod-not-ready" }, {
      lockFile: path.join(ctx.dir, "own", "loop.lock"),
      auditDir: ctx.audit,
      runCommand: async () => {
        seen.push(JSON.parse(await readFile(path.join(ctx.dir, "own", "loop.lock"), "utf8")));
        return { return_code: 0, stdout: "ok\n", stderr: "" };
      },
    });
    assert.equal(run.exitCode, 0);
    assert.deepEqual(seen.map((holder) => [holder.owner, holder.environment, holder.pid]), [["diagnose", "lab", process.pid]]);
    assert.equal(await exists(path.join(ctx.dir, "own", "loop.lock")), false);
  } finally {
    await fixture.close();
  }
});

test("a sandbox rehearsal keeps every file in its workdir and clamps the environment to read-only", async () => {
  const ctx = await layout();
  const fixture = await ontologyFixture();
  const work = await realpath(await mkdtemp(path.join(tmpdir(), "kafka-sre-diagnose-work-")));
  const pwdFile = path.join(ctx.dir, "pwd.txt");
  const sandbox = { KAFKA_SRE_SANDBOX: "1", KAFKA_SRE_SANDBOX_WORKDIR: work, KAFKA_SRE_SANDBOX_CONFIG: ctx.config, KAFKA_SRE_MEMORY: path.join(ctx.dir, "should-not-use"), DIAGNOSE_PWD: pwdFile };
  try {
    // No --config and no place flags: the sandbox variables decide them all.
    const live = await cli(ctx, fixture.url, ["--cluster", "lab", "--symptom", SYMPTOM, "--json", "--dir", ctx.runbooks], { env: sandbox, withPlaces: false });
    assert.equal(live.code, 0, `${live.stdout}\n${live.stderr}`);
    const body = JSON.parse(live.stdout);
    assert.deepEqual([body.ok, body.stopReason, body.receipts.length], [true, "completed", 3]);
    assert.equal(body.audit.dir, path.join(work, "outbox", "audit"));
    assert.deepEqual(live.calls, [GET_PODS, GET_PVC, GET_KAFKA]);
    // The reads started in the workdir.
    assert.equal(await realpath((await readFile(pwdFile, "utf8")).trim()), work);
    const audit = await jsonl(path.join(work, "outbox", "audit"));
    assert.equal(audit.rows.filter((row) => row.file.startsWith("substitutions-")).length, 3);
    assert.equal(audit.rows.filter((row) => row.event === "gate").length, 3);
    assert.deepEqual((await jsonl(path.join(work, "memory", "actions"))).rows.map((row) => row.kind), ["diagnose"]);
    assert.deepEqual((await readSessionTraces(path.join(work, "memory"), {})).map((row) => row.kind), ["diagnostic-plan"]);
    assert.equal(await exists(path.join(ctx.dir, "should-not-use")), false);
    assert.equal(await exists(ctx.memory), false);
    assert.equal(await exists(ctx.audit), false);

    // An audit folder outside the workdir is replaced by the one inside it.
    const outside = await cli(ctx, fixture.url, ["--cluster", "lab", "--runbook", "broker-pod-not-ready", "--json", "--audit", ctx.audit, "--dir", ctx.runbooks], { env: sandbox, withPlaces: false });
    assert.equal(outside.code, 0, outside.stderr);
    assert.equal(JSON.parse(outside.stdout).audit.dir, path.join(work, "outbox", "audit"));
    assert.equal(await exists(ctx.audit), false);

    // lab is allow-all in the file. In a rehearsal its trust is read-only, and the gate says so.
    const writing = path.join(ctx.dir, "writing.json");
    await writeFile(writing, JSON.stringify({ nodes: [{ id: "roll", after: null, command: `${BASE} annotate strimzipodset lab-broker strimzi.io/manual-rolling-update=true` }] }));
    const clamped = await cli(ctx, fixture.url, ["--cluster", "lab", "--plan", writing, "--json", "--config", ctx.config], { env: sandbox, withPlaces: false });
    assert.equal(clamped.code, 1, clamped.stderr);
    const refused = JSON.parse(clamped.stdout);
    assert.equal(refused.stopReason, "safety-abort");
    assert.match(refused.reason, /The write gate answered deny \(write\)\..*trust is read-only/);
    assert.deepEqual(clamped.calls, []);

    // Stale ownership evidence still fails closed before trust is evaluated.
    const staleConfig = path.join(ctx.dir, "clusters-stale.json");
    await writeFile(staleConfig, JSON.stringify(configWithVerifiedAt("2020-01-01")));
    const staleRun = await cli(ctx, fixture.url, ["--cluster", "lab", "--plan", writing, "--json", "--config", staleConfig], { env: { ...sandbox, KAFKA_SRE_SANDBOX_CONFIG: staleConfig }, withPlaces: false });
    assert.equal(staleRun.code, 1, staleRun.stderr);
    const staleBody = JSON.parse(staleRun.stdout);
    assert.equal(staleBody.stopReason, "safety-abort");
    assert.match(staleBody.reason, /Ownership evidence for lab is stale/);
    assert.deepEqual(staleRun.calls, []);
  } finally {
    await fixture.close();
  }
});

test("a credential in what a read returns, or in a plan, is scrubbed from every output and every record", async () => {
  // Synthetic values, put together at run time so no file holds one whole.
  const password = ["hunter", "-diagnose-", "x9", "Qq"].join("");
  const token = `${"gh"}${"p"}_${"A".repeat(36)}`;
  const keyId = `${"AK"}${"IA"}${"7".repeat(16)}`;
  const secrets = [password, token, keyId];
  const ctx = await layout();
  const fixture = await ontologyFixture([BROKER]);
  const leaked = path.join(ctx.dir, "leaked.txt");
  await writeFile(leaked, `NAME READY\nlab-broker-0 1/1\nKAFKA_PASSWORD=${password}\npushed with ${token}\nkey ${keyId}\n`);
  const clean = (text, label) => {
    for (const secret of secrets) assert.equal(text.includes(secret), false, `${label} holds a credential`);
  };
  try {
    const live = await cli(ctx, fixture.url, ["--cluster", "lab", "--symptom", SYMPTOM, "--json"], { env: { DIAGNOSE_STDOUT: leaked } });
    assert.equal(live.code, 0, live.stderr);
    clean(live.stdout, "the JSON output");
    clean(live.stderr, "stderr");
    const body = JSON.parse(live.stdout);
    assert.match(body.receipts[0].receipt.stdout, /lab-broker-0 1\/1/);
    assert.match(body.receipts[0].receipt.stdout, /\[redacted\]/);
    assert.deepEqual(body.observedCollectors, [BROKER]);

    const human = await cli(ctx, fixture.url, ["--cluster", "lab", "--symptom", SYMPTOM], { env: { DIAGNOSE_STDOUT: leaked } });
    assert.equal(human.code, 0, human.stderr);
    clean(human.stdout, "the text output");
    assert.match(human.stdout, /lab-broker-0 1\/1/);
    assert.match(human.stdout, /\[redacted\]/);

    // A plan that carries a token: the preview does not print it, and it stays JSON.
    const tokened = path.join(ctx.dir, "tokened.json");
    await writeFile(tokened, JSON.stringify({ nodes: [{ id: "pods", after: null, command: `${BASE} get pods --token ${token}` }] }));
    for (const format of [["--json"], []]) {
      const preview = await cli(ctx, fixture.url, ["--cluster", "lab", "--plan", tokened, "--dry-run", ...format]);
      assert.equal(preview.code, 0, preview.stderr);
      clean(preview.stdout, "the preview");
      assert.match(preview.stdout, /--token \[redacted\]/);
      if (format.length) assert.equal(JSON.parse(preview.stdout).plan.nodes[0].id, "pods");
    }
    // Run, it is stopped at the gate, and the refusal does not print the token either.
    const refused = await cli(ctx, fixture.url, ["--cluster", "lab", "--plan", tokened, "--json"]);
    assert.equal(refused.code, 1);
    clean(refused.stdout, "the refusal");
    assert.equal(JSON.parse(refused.stdout).receipts.length, 0);
    assert.deepEqual(refused.calls, []);

    for (const dir of [ctx.audit, ctx.memory, ctx.outbox]) clean((await jsonl(dir)).text, dir);
  } finally {
    await fixture.close();
  }

  // The same in this process, where the runner hands back the credential.
  const { run, printed } = await inProcess({ runbook: "broker-pod-not-ready", json: true }, {
    auditDir: path.join(ctx.dir, "in-process-audit"),
    runCommand: async () => ({ return_code: 0, stdout: `secretKey: ${password}\n${token}\n`, stderr: `Authorization: Bearer ${token}\n` }),
  });
  assert.equal(run.exitCode, 0);
  clean(printed, "the in-process output");
  assert.equal(JSON.parse(printed).receipts.length, 1);
  clean((await jsonl(path.join(ctx.dir, "in-process-audit"))).text, "the in-process audit");
});

test("the pieces of diagnose: the plan choice, the observed collectors and the summary", async () => {
  const fixture = await ontologyFixture([BROKER, UNMAPPED, OWNERSHIP]);
  try {
    const built = await selectDiagnosePlan(diagnoseArgs({ cluster: "lab", symptom: [SYMPTOM] }), { environment: LAB, verifierOptions: { baseUrl: fixture.url } });
    assert.deepEqual([built.source, built.plan.nodes.length, built.reason, built.runbook], ["ontology", 2, "", null]);
    assert.deepEqual(built.plan.nodes.map((node) => node.command), [GET_PODS, GET_KAFKA]);

    // A collector is observed when its node ran, exited 0 and has no failure class.
    const receipt = (nodeId, code, failureClass = null) => ({ nodeId, failureClass, receipt: { return_code: code, stdout: "", stderr: "" } });
    assert.deepEqual(observedCollectors(built, { receipts: [receipt("inspect-broker-health", 0), receipt("inspect-resource-ownership", 0)] }), [BROKER, OWNERSHIP]);
    assert.deepEqual(observedCollectors(built, { receipts: [receipt("inspect-broker-health", 0), receipt("inspect-resource-ownership", 1, "TEMPORARY")] }), [BROKER]);
    assert.deepEqual(observedCollectors(built, { receipts: [receipt("inspect-broker-health", 0, "TEMPORARY")] }), []);
    assert.deepEqual(observedCollectors(built, { receipts: [receipt("inspect-broker-health", 0), receipt("inspect-broker-health", 0)] }), [BROKER]);
    assert.deepEqual(observedCollectors(built, { receipts: [] }), []);
    assert.deepEqual(observedCollectors(built, null), []);
    // A runbook's nodes are not collectors, whatever they are called.
    assert.deepEqual(observedCollectors({ ...built, source: "runbook" }, { receipts: [receipt("inspect-broker-health", 0)] }), []);

    const summary = summarizeDiagnoseResult(LAB, built, { ok: true, stopReason: "completed", planHash: built.planHash, planSource: "ontology", correlationId: "cor_diagnose0002", receipts: [receipt("inspect-broker-health", 0)], notChecked: [], substitutions: 0, audit: { dir: "x", written: 2, failed: 0 } });
    assert.deepEqual([summary.ok, summary.dryRun, summary.cluster, summary.namespace, summary.stopReason, summary.failureClass, summary.code, summary.reason], [true, false, "lab", "kafka", "completed", null, null, ""]);
    assert.deepEqual(summary.observedCollectors, [BROKER]);
    assert.deepEqual(summary.unmappedCollectors, [UNMAPPED]);

    // The summary chains the receipts on new objects: null first, then the hash of the one before.
    // The result of the run is not changed, neither its list nor any item in it.
    const ranReceipts = [
      { ...receipt("inspect-broker-health", 0), receiptHash: `sha256:${"1".repeat(64)}` },
      { ...receipt("inspect-resource-ownership", 1, "TEMPORARY"), receiptHash: `sha256:${"2".repeat(64)}` },
      { ...receipt("inspect-broker-health", 0), receiptHash: `sha256:${"3".repeat(64)}` },
    ];
    const ranBefore = JSON.stringify(ranReceipts);
    const ranResult = Object.freeze({ ok: false, stopReason: "failure", receipts: Object.freeze(ranReceipts.map((item) => Object.freeze(item))), notChecked: [] });
    const chainedSummary = summarizeDiagnoseResult(LAB, built, ranResult);
    assert.deepEqual(chainedSummary.receipts.map((item) => item.predecessor_receipt_hash), [null, `sha256:${"1".repeat(64)}`, `sha256:${"2".repeat(64)}`]);
    assert.deepEqual(chainedSummary.receipts.map(({ predecessor_receipt_hash: _link, ...rest }) => rest), ranReceipts);
    assert.notEqual(chainedSummary.receipts, ranResult.receipts);
    chainedSummary.receipts.forEach((item, index) => assert.notEqual(item, ranResult.receipts[index]));
    assert.equal(JSON.stringify(ranResult.receipts), ranBefore);
    assert.equal(ranResult.receipts.some((item) => Object.hasOwn(item, "predecessor_receipt_hash")), false);
    assert.deepEqual(summarizeDiagnoseResult(LAB, built, { receipts: [] }).receipts, []);

    // An environment with no Kafka name reads every Kafka resource of the namespace.
    const bare = await selectDiagnosePlan(diagnoseArgs({ cluster: "bare", symptom: [SYMPTOM] }), { environment: listEnvironments(CONFIG)[1], verifierOptions: { baseUrl: fixture.url } });
    assert.deepEqual(bare.plan.nodes.map((node) => node.command), [
      "kubectl --context ctx-diagnose-bare -n kafka get pods -l strimzi.io/kind=Kafka -o wide",
      "kubectl --context ctx-diagnose-bare -n kafka get kafka -o json",
    ]);
  } finally {
    await fixture.close();
  }

  // The operator's own runbook comes first and hides an example of the same name.
  const ctx = await layout();
  const example = await readFile(path.join(EXAMPLES, "broker-pod-not-ready.md"), "utf8");
  await writeFile(path.join(ctx.runbooks, "broker-pod-not-ready.md"), example.replace("get pods -l strimzi.io/cluster=KAFKA -o wide", "get pods -l strimzi.io/cluster=KAFKA"));
  const own = await selectDiagnosePlan(diagnoseArgs({ cluster: "lab", runbook: "broker-pod-not-ready" }), { environment: LAB, runbookFolders: [{ dir: ctx.runbooks, source: "own" }, { dir: EXAMPLES, source: "example" }] });
  assert.deepEqual(own.plan.nodes.map((node) => node.command), [`${BASE} get pods -l strimzi.io/cluster=lab`]);

  // A run records one action through the hook it is given, and a hook that throws changes nothing.
  const { run, remembered, calls, printed } = await inProcess({ runbook: "broker-pod-not-ready" }, { auditDir: path.join(ctx.dir, "audit-a") });
  assert.equal(run.exitCode, 0);
  assert.deepEqual(calls.map((call) => call.line), [GET_PODS]);
  assert.deepEqual(remembered.map((row) => [row.kind, row.environment, row.ok]), [["diagnose", "lab", true]]);
  assert.match(printed, /Stopped: completed\./);
  const broken = await inProcess({ runbook: "broker-pod-not-ready" }, { auditDir: path.join(ctx.dir, "audit-b"), remember: async () => { throw new Error("memory is gone"); } });
  assert.equal(broken.run.exitCode, 0);
  assert.match(broken.printed, /Stopped: completed\./);
  // A preview records nothing and runs nothing.
  const preview = await inProcess({ runbook: "broker-pod-not-ready", "dry-run": true });
  assert.deepEqual([preview.run.exitCode, preview.run.dryRun, preview.calls.length, preview.remembered.length], [0, true, 0, 0]);
  await assert.rejects(() => runDiagnose({ args: diagnoseArgs({ cluster: "nowhere", runbook: "x" }), config: CONFIG, out: () => {} }), /Unknown environment "nowhere"/);
});

// ---- a diagnose --json file as evidence for triage --cite and health --cite

const SCOPE = { cluster: "lab", namespace: "kafka" };

// One receipt as a run writes it, with the hash of its return code and output.
function receiptOf(nodeId, literal, code = 0, failureClass = null, output = {}) {
  const receipt = { return_code: code, stdout: "", stderr: "", ...output };
  return { stepIndex: 0, nodeId, literal, substituted: false, truncated: false, failureClass, receipt, receiptHash: receiptHash(receipt) };
}

// Links the receipts as a run does: null for the first, then the hash of the one
// before. An item that already says what it follows, or is not an object, is left as it is.
function chained(receipts) {
  if (!Array.isArray(receipts)) return receipts;
  let before = null;
  return receipts.map((item) => {
    if (item === null || typeof item !== "object" || Array.isArray(item)) return item;
    const linked = Object.hasOwn(item, "predecessor_receipt_hash") ? item : { ...item, predecessor_receipt_hash: before };
    before = typeof item.receiptHash === "string" ? item.receiptHash : null;
    return linked;
  });
}

// The object a live `diagnose --symptom --json` run prints, with all three reads answered.
function diagnoseBody(overrides = {}) {
  const body = diagnoseFields(overrides);
  return { ...body, receipts: chained(body.receipts) };
}

function diagnoseFields(overrides) {
  return {
    ok: true,
    dryRun: false,
    cluster: "lab",
    namespace: "kafka",
    source: "ontology",
    runbook: null,
    planSource: "ontology",
    stopReason: "completed",
    planHash: `sha256:${"a".repeat(64)}`,
    receipts: [
      receiptOf("inspect-broker-health", GET_PODS),
      receiptOf("inspect-storage-status", GET_PVC),
      receiptOf("inspect-resource-ownership", GET_KAFKA),
    ],
    notChecked: [],
    mappedCollectors: [
      { collector: BROKER, nodeId: "inspect-broker-health", covers: "x" },
      { collector: STORAGE, nodeId: "inspect-storage-status", covers: "x" },
      { collector: OWNERSHIP, nodeId: "inspect-resource-ownership", covers: "x" },
    ],
    unmappedCollectors: [UNMAPPED],
    observedCollectors: [BROKER, STORAGE, OWNERSHIP],
    ...overrides,
  };
}

test("a diagnose file is read only when it is a live run for this environment, and its own list is never trusted", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-diagnose-file-"));
  let count = 0;
  const put = async (value) => {
    count += 1;
    const file = path.join(dir, `diagnose-${count}.json`);
    await writeFile(file, typeof value === "string" ? value : JSON.stringify(value));
    return file;
  };
  const read = async (value, scope = SCOPE) => readDiagnoseEvidence(await put(value), scope);
  const observed = async (value, scope) => (await read(value, scope)).observedCollectors;

  // Three reads that exited 0 are three collectors, in the order the plan mapped them.
  assert.deepEqual(await read(diagnoseBody()), { cluster: "lab", namespace: "kafka", source: "ontology", planHash: `sha256:${"a".repeat(64)}`, observedCollectors: [BROKER, STORAGE, OWNERSHIP] });
  assert.deepEqual(await observed(diagnoseBody(), { ...SCOPE, environment: LAB }), [BROKER, STORAGE, OWNERSHIP]);

  // What cannot be read at all.
  await assert.rejects(() => readDiagnoseEvidence(path.join(dir, "absent.json"), SCOPE), /The diagnose file could not be read/);
  await assert.rejects(() => readDiagnoseEvidence(dir, SCOPE), /The diagnose file is not a regular file/);
  await assert.rejects(() => readDiagnoseEvidence("/dev/null", SCOPE), /The diagnose file is not a regular file/);
  await symlink(dir, path.join(dir, "link-to-folder.json"));
  await assert.rejects(() => readDiagnoseEvidence(path.join(dir, "link-to-folder.json"), SCOPE), /not a regular file/);
  await assert.rejects(() => readDiagnoseEvidence("", SCOPE), /--diagnose-file needs a diagnose --json file\./);
  await assert.rejects(() => readDiagnoseEvidence(true, SCOPE), /--diagnose-file needs a diagnose --json file\./);
  assert.equal(MAX_DIAGNOSE_FILE_BYTES, 262144);
  const padded = (bytes) => {
    const body = JSON.stringify(diagnoseBody({ pad: "" }));
    return body.replace('"pad":""', `"pad":"${"x".repeat(bytes - Buffer.byteLength(body))}"`);
  };
  assert.equal(Buffer.byteLength(padded(MAX_DIAGNOSE_FILE_BYTES)), MAX_DIAGNOSE_FILE_BYTES);
  assert.deepEqual(await observed(padded(MAX_DIAGNOSE_FILE_BYTES)), [BROKER, STORAGE, OWNERSHIP], "256 KiB exactly is read");
  await assert.rejects(() => read(padded(MAX_DIAGNOSE_FILE_BYTES + 1)), /The diagnose file is longer than 262144 bytes/);
  for (const text of ["", "{", "not json", `${JSON.stringify(diagnoseBody())},`]) await assert.rejects(() => read(text), /The diagnose file is not JSON/, text);
  for (const value of [[diagnoseBody()], "a string", 7, null, true]) await assert.rejects(() => read(JSON.stringify(value)), /The diagnose file is not a JSON object/, JSON.stringify(value));

  // A preview ran nothing, whatever else the file says.
  await assert.rejects(() => read(diagnoseBody({ dryRun: true })), /A dry-run diagnose preview ran no commands and observes no collectors\./);
  const { receipts: _left, ...preview } = diagnoseBody({ dryRun: true });
  await assert.rejects(() => read(preview), /A dry-run diagnose preview ran no commands/);

  // Another environment or another namespace observes nothing here.
  await assert.rejects(() => read(diagnoseBody({ cluster: "prod" })), /The diagnose file is for cluster "prod", namespace "kafka"\. This run reads cluster "lab", namespace "kafka"/);
  await assert.rejects(() => read(diagnoseBody({ namespace: "kafka-2" })), /The diagnose file is for cluster "lab", namespace "kafka-2"\./);
  await assert.rejects(() => read(diagnoseBody(), { cluster: "prod", namespace: "kafka" }), /This run reads cluster "prod", namespace "kafka"/);
  await assert.rejects(() => read(diagnoseBody(), { cluster: "lab", namespace: "other" }), /This run reads cluster "lab", namespace "other"/);
  for (const cluster of [undefined, null, 7, ["lab"], { name: "lab" }]) await assert.rejects(() => read(diagnoseBody({ cluster })), /The diagnose file is for cluster \(none\)/);
  await assert.rejects(() => read(diagnoseBody({ namespace: undefined })), /namespace \(none\)/);
  // The run has to say what it reads: no scope matches no file.
  for (const scope of [{}, { cluster: "lab" }, { namespace: "kafka" }, { cluster: "", namespace: "" }]) {
    await assert.rejects(() => read(diagnoseBody(), scope), /cannot be checked without the environment and the namespace/);
    await assert.rejects(() => read(diagnoseBody({ cluster: undefined, namespace: undefined }), scope), /cannot be checked without/);
  }
  // A name from the file is shown short, on one line.
  await assert.rejects(() => read(diagnoseBody({ cluster: `x\n${"y".repeat(400)}` })), (error) => !error.message.includes("\n") && error.message.length < 400);

  // No receipts is no run: the output of a run that built no plan is refused too.
  const { receipts: _none, ...noPlan } = diagnoseBody({ ok: false, plan: null });
  await assert.rejects(() => read(noPlan), /^Error: Diagnose file has no receipts\.$/);
  for (const receipts of [null, {}, "none", 3]) await assert.rejects(() => read(diagnoseBody({ receipts })), /Diagnose file has no receipts\./);
  for (const mappedCollectors of [{}, "x", 3]) await assert.rejects(() => read(diagnoseBody({ mappedCollectors })), /mappedCollectors value that is not a list/);

  // A run whose steps all failed, or that read nothing, is a valid file that observed nothing.
  assert.deepEqual(await observed(diagnoseBody({ receipts: [] })), []);
  assert.deepEqual(await observed(diagnoseBody({ mappedCollectors: undefined })), []);
  assert.deepEqual(await observed(diagnoseBody({ mappedCollectors: null })), []);
  assert.deepEqual(await observed(diagnoseBody({ mappedCollectors: [] })), []);
  assert.deepEqual(await observed(diagnoseBody({ ok: false, stopReason: "failure", receipts: [receiptOf("inspect-broker-health", GET_PODS, 1, "TEMPORARY")] })), []);

  // The file's own observedCollectors is never read. Each collector needs its own receipt.
  assert.deepEqual(await observed(diagnoseBody({ receipts: [receiptOf("inspect-broker-health", GET_PODS)] })), [BROKER], "no receipt for the other two");
  assert.deepEqual(await observed(diagnoseBody({ receipts: [receiptOf("inspect-broker-health", GET_PODS), receiptOf("inspect-storage-status", GET_PVC, 1), receiptOf("inspect-resource-ownership", GET_KAFKA, 0, "TEMPORARY")] })), [BROKER]);
  for (const code of [1, 2, -1]) {
    assert.deepEqual(await observed(diagnoseBody({ receipts: [receiptOf("inspect-broker-health", GET_PODS, code)] })), [], `return_code ${String(code)}`);
  }
  // A receipt that is not the shape a run writes cannot be checked, so the file is refused.
  const notAReceipt = /^Error: Diagnose file receipt 1 is not a receipt of a diagnose run, so the file observes nothing\.$/;
  for (const code of ["0", null, true, -0.5]) {
    await assert.rejects(() => read(diagnoseBody({ receipts: [receiptOf("inspect-broker-health", GET_PODS, code)] })), notAReceipt, `return_code ${String(code)}`);
  }
  await assert.rejects(() => read(diagnoseBody({ receipts: [{ nodeId: "inspect-broker-health", literal: GET_PODS, failureClass: null, receipt: { stdout: "" } }] })), notAReceipt, "no return_code");
  for (const item of [{ nodeId: "inspect-broker-health", failureClass: null }, { nodeId: "inspect-storage-status", receipt: [] }, null, "x", [receiptOf("inspect-broker-health", GET_PODS)]]) {
    await assert.rejects(() => read(diagnoseBody({ receipts: [item] })), notAReceipt, JSON.stringify(item));
  }
  await assert.rejects(() => read(diagnoseBody({ receipts: [receiptOf("inspect-broker-health", GET_PODS), null] })), /Diagnose file receipt 2 is not a receipt of a diagnose run/);
  assert.deepEqual(await observed(diagnoseBody({ observedCollectors: [BROKER, STORAGE, OWNERSHIP, UNMAPPED], receipts: [] })), []);
  // A collector the harness has no read for cannot ride on a step that succeeded.
  assert.deepEqual(await observed(diagnoseBody({
    observedCollectors: [UNMAPPED],
    mappedCollectors: [{ collector: UNMAPPED, nodeId: "inspect-broker-health" }, { collector: UNMAPPED, nodeId: "inspect-unmapped-probe" }, { collector: STORAGE, nodeId: "inspect-broker-health" }],
    receipts: [receiptOf("inspect-broker-health", GET_PODS), receiptOf("inspect-unmapped-probe", GET_PODS)],
  })), []);
  assert.deepEqual(await observed(diagnoseBody({ mappedCollectors: [null, "x", { collector: 7, nodeId: "inspect-broker-health" }, { collector: "kubectl delete pod x", nodeId: "inspect-broker-health" }, { collector: BROKER }, { collector: BROKER, nodeId: "inspect-broker-health" }, { collector: BROKER, nodeId: "inspect-broker-health" }] })), [BROKER]);
  // The nodes of a runbook or a plan file are not collectors, whatever they are called.
  for (const source of ["runbook", "harness", "model", undefined, null, 7]) {
    assert.deepEqual(await observed(diagnoseBody({ source })), [], `source ${String(source)}`);
  }
  assert.equal((await read(diagnoseBody({ source: "runbook", planHash: "not a hash" }))).planHash, null);

  // With the environment, the receipt has to be the read of this kube context, namespace and Kafka name.
  const elsewhere = diagnoseBody({ receipts: [
    receiptOf("inspect-broker-health", GET_PODS.replace("ctx-diagnose-lab", "ctx-diagnose-prod")),
    receiptOf("inspect-storage-status", GET_PVC.replace("cluster=lab", "cluster=payments")),
    receiptOf("inspect-resource-ownership", GET_KAFKA),
  ] });
  assert.deepEqual(await observed(elsewhere, { ...SCOPE, environment: LAB }), [OWNERSHIP]);
  assert.deepEqual(await observed(diagnoseBody({ receipts: [{ ...receiptOf("inspect-broker-health", GET_PODS), literal: undefined }] }), { ...SCOPE, environment: LAB }), []);
  await assert.rejects(() => read(diagnoseBody(), { ...SCOPE, environment: { ...LAB, kubeContext: "not a context" } }), /cannot be checked against this environment/);
});

test("a diagnose file whose receipts do not hold is refused: a changed receipt, a missing hash, a broken chain", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-diagnose-chain-"));
  let count = 0;
  const read = async (value, scope = { ...SCOPE, environment: LAB }) => {
    count += 1;
    const file = path.join(dir, `chain-${count}.json`);
    await writeFile(file, JSON.stringify(value));
    return readDiagnoseEvidence(file, scope);
  };
  // A fresh body for each case, changed after its hashes and its chain were written.
  const edited = (edit, overrides) => {
    const body = diagnoseBody(overrides);
    edit(body);
    return body;
  };
  const three = () => [
    receiptOf("inspect-broker-health", GET_PODS, 0, null, { stdout: "lab-broker-0 1/1 Running\n" }),
    receiptOf("inspect-storage-status", GET_PVC, 1, "TEMPORARY", { stderr: "the server is busy\n" }),
    receiptOf("inspect-resource-ownership", GET_KAFKA, 0, null, { stdout: "{\"kind\":\"Kafka\"}\n" }),
  ];
  const mismatch = (index) => new RegExp(`^Error: Diagnose file receipt ${index} does not match its receiptHash: its return code or output is not what the run printed\\. The file observes nothing\\.$`);
  const unlinked = (index) => new RegExp(`^Error: Diagnose file receipt ${index} does not follow the receipt before it \\(predecessor_receipt_hash\\), so the file observes nothing\\.`);
  const unhashed = (index) => new RegExp(`^Error: Diagnose file receipt ${index} has no receiptHash, so the file observes nothing\\.`);

  // The chain as a run writes it: null, then the hash of the receipt before.
  const valid = diagnoseBody({ receipts: three() });
  assert.deepEqual(valid.receipts.map((item) => item.predecessor_receipt_hash), [null, valid.receipts[0].receiptHash, valid.receipts[1].receiptHash]);
  assert.equal(new Set(valid.receipts.map((item) => item.receiptHash)).size, 3);
  assert.deepEqual((await read(valid)).observedCollectors, [BROKER, OWNERSHIP]);
  assert.deepEqual((await read(valid, SCOPE)).observedCollectors, [BROKER, OWNERSHIP]);

  // A forged exit code: the failed read is made to look as if it had answered.
  await assert.rejects(() => read(edited((body) => {
    body.receipts[1].receipt.return_code = 0;
    body.receipts[1].failureClass = null;
  }, { receipts: three() })), mismatch(2));
  // Changed output, on a read that passed and on one that failed.
  await assert.rejects(() => read(edited((body) => { body.receipts[0].receipt.stdout = "lab-broker-0 1/1 Running\nlab-broker-1 1/1 Running\n"; }, { receipts: three() })), mismatch(1));
  await assert.rejects(() => read(edited((body) => { body.receipts[2].receipt.stdout = ""; }, { receipts: three() })), mismatch(3));
  await assert.rejects(() => read(edited((body) => { body.receipts[1].receipt.stderr = ""; }, { receipts: three() })), mismatch(2));
  await assert.rejects(() => read(edited((body) => { body.receipts[0].receipt.stderr = "warning\n"; }, { receipts: three() })), mismatch(1));
  await assert.rejects(() => read(edited((body) => { body.receipts[0].receipt.return_code = 1; }, { receipts: three() })), mismatch(1));

  // No hash, or something that is not one.
  await assert.rejects(() => read(edited((body) => { delete body.receipts[0].receiptHash; }, { receipts: three() })), unhashed(1));
  for (const value of [null, "", 7, "sha256:abc", `sha256:${"A".repeat(64)}`, `md5:${"a".repeat(64)}`]) {
    await assert.rejects(() => read(edited((body) => { body.receipts[2].receiptHash = value; }, { receipts: three() })), unhashed(3), String(value));
  }
  // The hash of another receipt is a hash, and not of this one.
  await assert.rejects(() => read(edited((body) => { body.receipts[1].receiptHash = body.receipts[0].receiptHash; }, { receipts: three() })), mismatch(2));

  // A broken chain: a wrong predecessor, none, one on the first receipt, a read cut out, the order changed.
  await assert.rejects(() => read(edited((body) => { body.receipts[2].predecessor_receipt_hash = body.receipts[0].receiptHash; }, { receipts: three() })), unlinked(3));
  await assert.rejects(() => read(edited((body) => { body.receipts[1].predecessor_receipt_hash = `sha256:${"0".repeat(64)}`; }, { receipts: three() })), unlinked(2));
  await assert.rejects(() => read(edited((body) => { body.receipts[1].predecessor_receipt_hash = null; }, { receipts: three() })), unlinked(2));
  await assert.rejects(() => read(edited((body) => { delete body.receipts[1].predecessor_receipt_hash; }, { receipts: three() })), unlinked(2));
  await assert.rejects(() => read(edited((body) => { delete body.receipts[0].predecessor_receipt_hash; }, { receipts: three() })), unlinked(1));
  await assert.rejects(() => read(edited((body) => { body.receipts[0].predecessor_receipt_hash = body.receipts[0].receiptHash; }, { receipts: three() })), unlinked(1));
  await assert.rejects(() => read(edited((body) => { body.receipts.splice(1, 1); }, { receipts: three() })), unlinked(2));
  await assert.rejects(() => read(edited((body) => { body.receipts.shift(); }, { receipts: three() })), unlinked(1));
  await assert.rejects(() => read(edited((body) => { body.receipts.reverse(); }, { receipts: three() })), unlinked(1));
  // A receipt changed and hashed again still breaks the chain behind it.
  await assert.rejects(() => read(edited((body) => {
    body.receipts[1].receipt.return_code = 0;
    body.receipts[1].failureClass = null;
    body.receipts[1].receiptHash = receiptHash(body.receipts[1].receipt);
  }, { receipts: three() })), unlinked(3));

  // The receipts are checked whatever the plan came from, though only an ontology run observes.
  assert.deepEqual((await read(diagnoseBody({ source: "runbook", receipts: three() }))).observedCollectors, []);
  await assert.rejects(() => read(edited((body) => { body.receipts[0].receipt.stdout = "x"; }, { source: "runbook", receipts: three() })), mismatch(1));
  // A file from before the chain was written has hashes and no predecessor, and is refused.
  await assert.rejects(() => read(edited((body) => { for (const item of body.receipts) delete item.predecessor_receipt_hash; })), unlinked(1));
  // The message holds no output of the file.
  await assert.rejects(() => read(edited((body) => { body.receipts[0].receipt.stdout = "a line only the edited file holds"; }, { receipts: three() })), (error) => !error.message.includes("only the edited file"));
});

test("what diagnose --json prints is a file its own reader accepts, also with a credential scrubbed and output cut", async () => {
  const fixture = await ontologyFixture([BROKER, STORAGE, OWNERSHIP]);
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-diagnose-roundtrip-"));
  try {
    // Synthetic values, put together at run time so no file holds one whole.
    const password = ["hunter", "-roundtrip-", "x9", "Qq"].join("");
    const token = `${"gh"}${"p"}_${"B".repeat(36)}`;
    const leaky = `lab-broker-0 1/1 Running\nsecretKey: ${password}\n${token}\n`;
    const { run, printed } = await inProcess({ symptom: [SYMPTOM], json: true }, {
      verifierOptions: { baseUrl: fixture.url },
      runCommand: async (argv) => {
        const line = argv.join(" ");
        if (line.includes(" get pods ")) return { return_code: 0, stdout: leaky, stderr: `Authorization: Bearer ${token}\n` };
        if (line.includes(" get pvc ")) return { return_code: 0, stdout: "x".repeat(40000), stderr: "" };
        return { return_code: 0, stdout: "{}\n", stderr: "" };
      },
    });
    const body = JSON.parse(printed);
    assert.equal(printed.includes(token), false);
    assert.equal(printed.includes(password), false);
    assert.deepEqual(body.receipts.map((item) => item.truncated), [false, true], "the plan stops at the read that was cut");
    assert.equal(run.result.receipts.every((item) => !Object.hasOwn(item, "predecessor_receipt_hash")), true, "the chain is written on the summary only");
    assert.deepEqual(run.summary.receipts.map((item) => item.predecessor_receipt_hash), [null, run.result.receipts[0].receiptHash]);
    assert.deepEqual(body.receipts, run.summary.receipts, "printing scrubs the receipts again and changes nothing in them");

    const file = path.join(dir, "diagnose.json");
    await writeFile(file, printed);
    assert.deepEqual((await readDiagnoseEvidence(file, { ...SCOPE, environment: LAB })).observedCollectors, [BROKER, STORAGE]);
    // The same file with the scrubbed output put back is not what the run printed.
    body.receipts[0].receipt.stdout = leaky;
    await writeFile(file, JSON.stringify(body));
    await assert.rejects(() => readDiagnoseEvidence(file, { ...SCOPE, environment: LAB }), /Diagnose file receipt 1 does not match its receiptHash/);
  } finally {
    await fixture.close();
  }
});

function hypothesisOf(markdown) {
  const lines = markdown.split("\n");
  const start = lines.indexOf("## Hypothesis");
  const body = [];
  for (let index = start + 1; start !== -1 && index < lines.length && !lines[index].startsWith("## "); index += 1) body.push(lines[index]);
  return body.join("\n");
}

function abstained(markdown) {
  const text = hypothesisOf(markdown);
  return [BROKER, STORAGE, OWNERSHIP, UNMAPPED].filter((check) => text.includes(`Insufficient live evidence ${DASH} run ${check} first`));
}

test("diagnose --json, kept in a file, tells triage --cite and health --cite which collectors were observed", async () => {
  const ctx = await layout();
  const none = { kind: "nohit" };
  // health has no symptom, so its preconditions come from the record lookup_kb cites.
  const record = lookupRecord({ id: "overlay:runbooks/urp.md#1", kind: "runbook", title: "Under-replicated partitions", required_collectors: [BROKER, STORAGE, OWNERSHIP, UNMAPPED], source: { lines: [1, 9], path: "runbooks/urp.md", upstream: [] } });
  const fixture = await startFixture({ byTool: {
    plan_diagnostics: planScript([BROKER, UNMAPPED, STORAGE, OWNERSHIP]),
    lookup_kb: { kind: "pass", details: lookupDetails([record]) },
    lookup_fact_frames: none,
  } });
  const report = ["--config", ctx.config, "--no-llm", "--cite", "--max-retries", "0", "--outbox", ctx.outbox, "--memory", ctx.memory, "--audit", ctx.audit, "--lock", ctx.lock];
  try {
    const live = await cli(ctx, fixture.url, ["--cluster", "lab", "--symptom", SYMPTOM, "--json"]);
    assert.equal(live.code, 0, `${live.stdout}\n${live.stderr}`);
    assert.deepEqual(JSON.parse(live.stdout).observedCollectors, [BROKER, STORAGE, OWNERSHIP]);
    const file = path.join(ctx.dir, "diagnose.json");
    await writeFile(file, live.stdout);

    // A fixture incident reads no cluster, so every collector it counts comes from the file.
    const incidentFile = path.join(ctx.dir, "urp.json");
    await writeFile(incidentFile, JSON.stringify({ source: "local", cluster: "lab", text: "Under-replicated partitions on lab.", symptom: SYMPTOM, observed: { pods: { items: [] } } }));
    const plain = await harness(ctx, fixture.url, ["triage", "--file", incidentFile, ...report]);
    assert.equal(plain.code, 0, plain.stderr);
    assert.deepEqual(plain.calls, []);
    assert.deepEqual(abstained(plain.stdout), [BROKER, STORAGE, OWNERSHIP, UNMAPPED]);
    const triaged = await harness(ctx, fixture.url, ["triage", "--file", incidentFile, ...report, "--diagnose-file", file]);
    assert.equal(triaged.code, 0, triaged.stderr);
    assert.deepEqual(triaged.calls, [], "the file is read, and no cluster is");
    assert.deepEqual(abstained(triaged.stdout), [UNMAPPED]);
    assert.match(triaged.stdout, /^## Cited\n\n- runbooks\/urp\.md lines 1-9 /m);
    assert.deepEqual(triaged.stdout.split("\n").filter((line) => line.startsWith("## ")), ["## What was reported", "## Observed", "## Findings", "## Cited", "## Hypothesis", "## Not checked", "## Model"]);

    // health reads the pods itself: that is broker health. The file adds the two reads health does not make.
    const alone = await harness(ctx, fixture.url, ["health", "--cluster", "lab", ...report]);
    assert.equal(alone.code, 0, alone.stderr);
    assert.equal(alone.calls.some((line) => line.includes(" get pods ")), true, alone.calls.join("\n"));
    assert.deepEqual(abstained(alone.stdout), [STORAGE, OWNERSHIP, UNMAPPED]);
    const withFile = await harness(ctx, fixture.url, ["health", "--cluster", "lab", ...report, "--diagnose-file", file]);
    assert.equal(withFile.code, 0, withFile.stderr);
    assert.deepEqual(abstained(withFile.stdout), [UNMAPPED]);

    // The file a run prints carries the hash of every receipt and the hash of the one before it.
    const printedReceipts = JSON.parse(live.stdout).receipts;
    assert.equal(printedReceipts.length, 3);
    assert.deepEqual(printedReceipts.map((item) => item.receiptHash), printedReceipts.map((item) => receiptHash(item.receipt)));
    assert.deepEqual(printedReceipts.map((item) => item.predecessor_receipt_hash), [null, printedReceipts[0].receiptHash, printedReceipts[1].receiptHash]);

    // An edited file: the list it claims and the mapping it claims count for nothing.
    const edited = JSON.parse(live.stdout);
    edited.observedCollectors = [BROKER, STORAGE, OWNERSHIP, UNMAPPED];
    edited.mappedCollectors.push({ collector: UNMAPPED, nodeId: "inspect-broker-health", covers: "x" });
    const editedFile = path.join(ctx.dir, "edited.json");
    await writeFile(editedFile, JSON.stringify(edited));
    const tampered = await harness(ctx, fixture.url, ["triage", "--file", incidentFile, ...report, "--diagnose-file", editedFile]);
    assert.equal(tampered.code, 0, tampered.stderr);
    assert.deepEqual(abstained(tampered.stdout), [UNMAPPED]);

    // A run whose second read failed observed the first one only.
    const half = await cli(ctx, fixture.url, ["--cluster", "lab", "--symptom", SYMPTOM, "--json"], { env: { DIAGNOSE_FAIL_PVC: "1" } });
    assert.equal(half.code, 1);
    const halfFile = path.join(ctx.dir, "half.json");
    await writeFile(halfFile, half.stdout);
    // The failed read is the second receipt, and it is chained to the first like any other.
    const halfReceipts = JSON.parse(half.stdout).receipts;
    assert.deepEqual(halfReceipts.map((item) => item.receipt.return_code === 0), [true, false]);
    assert.equal(halfReceipts[1].predecessor_receipt_hash, halfReceipts[0].receiptHash);
    const partial = await harness(ctx, fixture.url, ["triage", "--file", incidentFile, ...report, "--diagnose-file", halfFile]);
    assert.equal(partial.code, 0, partial.stderr);
    assert.deepEqual(abstained(partial.stdout), [STORAGE, OWNERSHIP, UNMAPPED]);

    // A runbook run has receipts and no collectors.
    const runbook = await cli(ctx, fixture.url, ["--cluster", "lab", "--runbook", "broker-pod-not-ready", "--json"]);
    assert.equal(runbook.code, 0, runbook.stderr);
    const runbookFile = path.join(ctx.dir, "runbook.json");
    await writeFile(runbookFile, runbook.stdout);
    const fromRunbook = await harness(ctx, fixture.url, ["triage", "--file", incidentFile, ...report, "--diagnose-file", runbookFile]);
    assert.equal(fromRunbook.code, 0, fromRunbook.stderr);
    assert.deepEqual(abstained(fromRunbook.stdout), [BROKER, STORAGE, OWNERSHIP, UNMAPPED]);

    // What stops the run does so before a cluster is read and before the verifier is asked.
    const asked = fixture.requests.length;
    const refuse = async (args, pattern, label) => {
      const run = await harness(ctx, fixture.url, args);
      assert.equal(run.code, 1, `${label}\n${run.stdout}`);
      assert.match(run.stderr, pattern, label);
      assert.deepEqual(run.calls, [], label);
      assert.equal(run.stdout, "", label);
    };
    const preview = await cli(ctx, fixture.url, ["--cluster", "lab", "--symptom", SYMPTOM, "--dry-run", "--json"]);
    const previewFile = path.join(ctx.dir, "preview.json");
    await writeFile(previewFile, preview.stdout);
    const afterPreview = fixture.requests.length;
    assert.equal(afterPreview, asked + 1, "the preview asked for its plan");
    const other = await cli(ctx, fixture.url, ["--cluster", "bare", "--symptom", SYMPTOM, "--json"]);
    assert.equal(other.code, 0, other.stderr);
    const otherFile = path.join(ctx.dir, "bare.json");
    await writeFile(otherFile, other.stdout);
    // Three edits of a real file. Each one would move a collector to observed, or hide a read that was cut out.
    const changed = async (name, source, edit) => {
      const body = JSON.parse(source);
      edit(body);
      const target = path.join(ctx.dir, name);
      await writeFile(target, JSON.stringify(body));
      return target;
    };
    // The read that failed is given exit code 0, and its hash is left as the run wrote it.
    const forgedFile = await changed("forged.json", half.stdout, (body) => {
      body.receipts[1].receipt.return_code = 0;
      body.receipts[1].failureClass = null;
    });
    // The first read is cut out, so the file starts in the middle of a chain.
    const cutFile = await changed("cut.json", live.stdout, (body) => {
      body.receipts = body.receipts.filter((item) => item.nodeId !== "inspect-broker-health");
    });
    const unhashedFile = await changed("unhashed.json", live.stdout, (body) => {
      for (const item of body.receipts) delete item.receiptHash;
    });
    const before = fixture.requests.length;
    const elsewhere = path.join(ctx.dir, "urp-elsewhere.json");
    await writeFile(elsewhere, JSON.stringify({ source: "local", cluster: "lab", namespace: "kafka-2", text: "x", symptom: SYMPTOM, observed: {} }));
    const notJson = path.join(ctx.dir, "not.json");
    await writeFile(notJson, "Kafka SRE diagnose: cluster lab\n");
    for (const command of [["triage", "--file", incidentFile], ["health", "--cluster", "lab"]]) {
      const name = command[0];
      await refuse([...command, ...report, "--diagnose-file", previewFile], /A dry-run diagnose preview ran no commands and observes no collectors\./, `${name} preview`);
      await refuse([...command, ...report, "--diagnose-file", otherFile], /The diagnose file is for cluster "bare", namespace "kafka"\. This run reads cluster "lab", namespace "kafka"/, `${name} other environment`);
      await refuse([...command, ...report, "--diagnose-file", path.join(ctx.dir, "absent.json")], /The diagnose file could not be read/, `${name} absent`);
      await refuse([...command, ...report, "--diagnose-file", ctx.dir], /The diagnose file is not a regular file/, `${name} folder`);
      await refuse([...command, ...report, "--diagnose-file", notJson], /The diagnose file is not JSON/, `${name} text output`);
      await refuse([...command, ...report, "--diagnose-file", forgedFile], /Diagnose file receipt 2 does not match its receiptHash/, `${name} forged return code`);
      await refuse([...command, ...report, "--diagnose-file", cutFile], /Diagnose file receipt 1 does not follow the receipt before it \(predecessor_receipt_hash\)/, `${name} cut chain`);
      await refuse([...command, ...report, "--diagnose-file", unhashedFile], /Diagnose file receipt 1 has no receiptHash/, `${name} no hash`);
      await refuse([...command, ...report, "--diagnose-file"], /--diagnose-file needs a diagnose --json file\./, `${name} bare flag`);
      await refuse([...command, ...report, "--diagnose-file", "--deliver", "local"], /--diagnose-file needs a diagnose --json file\./, `${name} flag then flag`);
      await refuse([...command, ...report.filter((word) => word !== "--cite"), "--diagnose-file", file], /--diagnose-file needs --cite/, `${name} without --cite`);
    }
    await refuse(["triage", "--file", elsewhere, ...report, "--diagnose-file", file], /The diagnose file is for cluster "lab", namespace "kafka"\. This run reads cluster "lab", namespace "kafka-2"/, "another namespace");
    assert.equal(fixture.requests.length, before, "a refused run asks the verifier nothing");
  } finally {
    await fixture.close();
  }
});

test("the pinned verifier passes every mapped collector command, and a live run through it completes", { timeout: 600000 }, async () => {
  const service = await startPinnedVerifier();
  const ctx = await layout();
  try {
    assert.deepEqual(Object.keys(ONTOLOGY_COLLECTOR_COMMANDS), [BROKER, STORAGE, OWNERSHIP, ISR, TLS, ARGOCD, CFS, GROUP, SCHEMA]);
    for (const id of Object.keys(ONTOLOGY_COLLECTOR_COMMANDS)) {
      // The registry read is a tool call, which the write gate answers for and the verifier is not asked about.
      if (ONTOLOGY_COLLECTOR_COMMANDS[id].kind === "tool") continue;
      for (const kafka of ["lab", ""]) {
        const command = ONTOLOGY_COLLECTOR_COMMANDS[id].command({ kubeContext: "ctx-diagnose-lab", namespace: "kafka", kafka }, ALL_PARAMS);
        // Only the three older collectors have a read for an environment with no Kafka name.
        if (kafka === "" && ![BROKER, STORAGE, OWNERSHIP].includes(id)) {
          assert.equal(command, null, id);
          continue;
        }
        const review = await verifyGatedCommand(command, { gateContext: "tool-execution", baseUrl: service.url, timeoutMs: 20000 });
        assert.deepEqual([review.checked, review.sent, review.execute, review.verdict], [true, true, true, "pass"], `${command}\n${service.stderr().slice(-2000)}`);
      }
    }

    // A plan file that chains the three reads runs against the real service, with the fake kubectl.
    const planFile = path.join(ctx.dir, "collectors.json");
    await writeFile(planFile, JSON.stringify({ nodes: [
      { id: "inspect-broker-health", after: null, command: GET_PODS },
      { id: "inspect-storage-status", after: "inspect-broker-health", command: GET_PVC, guard: { return_code: 0 } },
      { id: "inspect-resource-ownership", after: "inspect-storage-status", command: GET_KAFKA, guard: { return_code: 0 } },
    ] }));
    const live = await cli(ctx, service.url, ["--cluster", "lab", "--plan", planFile, "--json"], { timeoutMs: 120000 });
    assert.equal(live.code, 0, `${live.stdout}\n${live.stderr}\n${service.stderr().slice(-2000)}`);
    const body = JSON.parse(live.stdout);
    assert.deepEqual([body.ok, body.stopReason, body.planSource, body.receipts.length, body.substitutions], [true, "completed", "harness", 3, 2]);
    assert.deepEqual(live.calls, [GET_PODS, GET_PVC, GET_KAFKA]);
    assert.equal(live.calls.join("\n").includes(new URL(service.url).port), false);

    // The real plan_diagnostics names the consumer group collector. With no --group it is
    // skipped and says so: an abstention, no made-up group, and no run.
    const lag = await cli(ctx, service.url, ["--cluster", "lab", "--symptom", "ksre:symptom/consumer-lag-spike", "--json"], { timeoutMs: 120000 });
    assert.equal(lag.code, 1, lag.stderr);
    const abstained = JSON.parse(lag.stdout);
    assert.deepEqual([abstained.ok, abstained.plan, abstained.source], [false, null, "ontology"]);
    assert.deepEqual(abstained.skipped, [{ collector: GROUP, reason: "missing-parameter", parameter: "group_id" }]);
    assert.deepEqual([abstained.mappedCollectors, abstained.unmappedCollectors], [[], []]);
    assert.deepEqual(abstained.abstentions, [`Insufficient live evidence ${DASH} run ${GROUP} first. Named by plan_diagnostics.`]);
    assert.match(abstained.reason, /inspect-consumer-group-state needs --group, which was not given/);
    assert.deepEqual(lag.calls, []);
    const human = await cli(ctx, service.url, ["--cluster", "lab", "--symptom", "ksre:symptom/consumer-lag-spike"], { timeoutMs: 120000 });
    assert.equal(human.code, 1);
    assert.ok(human.stdout.includes(`\nSkipped collectors (not run)\n- missing-parameter (group_id): ${GROUP}`), human.stdout);
    assert.deepEqual(human.calls, []);

    // With --group and a recorded group resource, the read runs and the collector is observed.
    const recorded = path.join(ctx.dir, "group.json");
    await writeFile(recorded, JSON.stringify({ apiVersion: "v1", kind: "List", items: [{
      apiVersion: "kafka.example.io/v1alpha1",
      kind: "KafkaConsumerGroup",
      metadata: { name: "orders-consumer", namespace: "kafka", labels: { "strimzi.io/cluster": "lab" } },
      status: { state: "Stable", totalLag: 42, partitions: [{ topic: "orders", partition: 0, lag: 42 }] },
    }] }));
    const GET_GROUP = `${BASE} get kafkaconsumergroups -l strimzi.io/cluster=lab --field-selector metadata.name=orders-consumer -o json`;
    const withGroup = await cli(ctx, service.url, ["--cluster", "lab", "--symptom", "ksre:symptom/consumer-lag-spike", "--group", "orders-consumer", "--json"], { timeoutMs: 120000, env: { DIAGNOSE_STDOUT: recorded } });
    assert.equal(withGroup.code, 0, `${withGroup.stdout}\n${withGroup.stderr}`);
    const read = JSON.parse(withGroup.stdout);
    assert.deepEqual(withGroup.calls, [GET_GROUP]);
    assert.deepEqual([read.ok, read.stopReason, read.observedCollectors, read.abstentions, read.skipped], [true, "completed", [GROUP], [], []]);
    assert.deepEqual(read.mappedCollectors.map((item) => [item.collector, item.nodeId, item.params]), [[GROUP, "inspect-consumer-group-state", { group_id: "orders-consumer" }]]);
    const groupFile = path.join(ctx.dir, "group-diagnose.json");
    await writeFile(groupFile, withGroup.stdout);
    assert.deepEqual((await readDiagnoseEvidence(groupFile, { ...SCOPE, environment: LAB })).observedCollectors, [GROUP]);
    // The same read answered with an empty list observed no group: the run completes and credits nothing.
    const empty = await cli(ctx, service.url, ["--cluster", "lab", "--symptom", "ksre:symptom/consumer-lag-spike", "--group", "orders-consumer", "--json"], { timeoutMs: 120000 });
    assert.equal(empty.code, 0, empty.stderr);
    assert.deepEqual([JSON.parse(empty.stdout).receipts.length, JSON.parse(empty.stdout).observedCollectors], [1, []]);
  } finally {
    service.stop();
  }
});
