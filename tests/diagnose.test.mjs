// The diagnose command. Nothing here reads a cluster or asks a model: the
// spawned runs find a fake kubectl first on PATH and an invented kube context,
// and the verifier is the scripted fixture, or the pinned service on loopback.

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { access, chmod, mkdir, mkdtemp, readFile, readdir, realpath, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import {
  DIAGNOSE_SELECTORS,
  diagnoseArgs,
  formatDiagnoseDryRun,
  observedCollectors,
  runDiagnose,
  selectDiagnosePlan,
  summarizeDiagnoseResult,
} from "../src/diagnose.mjs";
import { ONTOLOGY_COLLECTOR_COMMANDS, SUBSTITUTION_SCHEMA, validateDiagnosticPlan } from "../src/diagnostic-plan.mjs";
import { listEnvironments } from "../src/environments.mjs";
import { LoopBusyError } from "../src/lock.mjs";
import { readSessionTraces } from "../src/memory-traces.mjs";
import { verifyGatedCommand } from "../src/verifier-execution.mjs";
import { startPinnedVerifier } from "./pinned-verifier.mjs";
import { planScript, startFixture } from "./verifier-fixture.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const EXAMPLES = path.join(root, "examples", "runbooks");
const DASH = "—";

const BROKER = "ksre:collector/inspect-broker-health";
const STORAGE = "ksre:collector/inspect-storage-status";
const OWNERSHIP = "ksre:collector/inspect-resource-ownership";
const ISR = "ksre:collector/inspect-isr-status";
const SYMPTOM = "ksre:symptom/under-replicated-partitions";
const FINDING = "Pod lab-broker-0 phase Running, not ready: kafka CrashLoopBackOff restarts 4";

// Contexts no kubeconfig holds. A run that got past the fake kubectl would reach nothing.
const CONFIG = {
  environments: [
    { name: "lab", trust: "allow-all", kubeContext: "ctx-diagnose-lab", namespace: "kafka", kafka: "lab", ownership: { verifiedAt: "2026-12-01", gitopsManaged: false } },
    { name: "bare", trust: "ask", kubeContext: "ctx-diagnose-bare", namespace: "kafka" },
    { name: "prod", trust: "read-only", kubeContext: "ctx-diagnose-prod", namespace: "kafka", kafka: "payments" },
  ],
};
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
  await writeFile(config, JSON.stringify(CONFIG));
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

async function cli(ctx, verifierUrl, args, { env = {}, withPlaces = true, timeoutMs = 60000 } = {}) {
  await writeFile(ctx.calls, "");
  const argv = ["src/cli.mjs", "diagnose", ...args, ...(withPlaces ? places(ctx) : [])];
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

function ontologyFixture(collectors = [BROKER, ISR, STORAGE, OWNERSHIP], extra = {}) {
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
  assert.deepEqual(diagnoseArgs({ cluster: "lab", symptom: [SYMPTOM] }), { cluster: "lab", selector: "symptom", value: SYMPTOM, dryRun: false, json: false });
  assert.deepEqual(diagnoseArgs({ cluster: "lab", runbook: "broker-pod-not-ready", "dry-run": true, json: true }), { cluster: "lab", selector: "runbook", value: "broker-pod-not-ready", dryRun: true, json: true });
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

test("the ontology map holds three truthful kubectl reads, in a fixed order, and leaves the rest unmapped", () => {
  assert.deepEqual(Object.keys(ONTOLOGY_COLLECTOR_COMMANDS), [BROKER, STORAGE, OWNERSHIP]);
  const named = { kubeContext: "ctx-diagnose-lab", namespace: "kafka", kafka: "lab" };
  const unnamed = { kubeContext: "ctx-diagnose-lab", namespace: "kafka", kafka: "" };
  assert.equal(ONTOLOGY_COLLECTOR_COMMANDS[BROKER].command(named), GET_PODS);
  assert.equal(ONTOLOGY_COLLECTOR_COMMANDS[STORAGE].command(named), GET_PVC);
  assert.equal(ONTOLOGY_COLLECTOR_COMMANDS[OWNERSHIP].command(named), GET_KAFKA);
  assert.equal(ONTOLOGY_COLLECTOR_COMMANDS[OWNERSHIP].command(unnamed), `${BASE} get kafka -o json`);
  assert.match(ONTOLOGY_COLLECTOR_COMMANDS[OWNERSHIP].covers, /ownerReferences/);
  for (const id of Object.keys(ONTOLOGY_COLLECTOR_COMMANDS)) {
    for (const scope of [named, unnamed]) {
      const command = ONTOLOGY_COLLECTOR_COMMANDS[id].command(scope);
      assert.equal(validateDiagnosticPlan({ nodes: [{ id: "x", after: null, command }] }).ok, true, command);
      assert.doesNotMatch(command, /secret/i, command);
    }
  }
  // One namespaced kubectl get cannot answer these, so no command stands in for them.
  for (const name of ["inspect-tls-cert-metadata", "inspect-argocd-sync-drift", "inspect-consumer-group-state", "inspect-isr-status", "inspect-cfs-cpu-throttling", "inspect-schema-compatibility"]) {
    assert.equal(Object.hasOwn(ONTOLOGY_COLLECTOR_COMMANDS, `ksre:collector/${name}`), false, name);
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
    assert.deepEqual(preview.unmappedCollectors, [ISR]);
    assert.deepEqual(preview.abstentions, [`Insufficient live evidence ${DASH} run ${ISR} first. Named by plan_diagnostics.`]);
    assert.deepEqual(symptom.calls, []);
    // Only plan_diagnostics was asked. No command was sent for a check.
    assert.deepEqual(fixture.requests.map((request) => request.body.symptom), [SYMPTOM]);

    const text = await cli(ctx, fixture.url, ["--cluster", "lab", "--symptom", SYMPTOM, "--dry-run"]);
    assert.equal(text.code, 0, text.stderr);
    assert.match(text.stdout, /^Kafka SRE diagnose, dry run: no command was run and no lock was taken\.\ncluster: lab\nnamespace: kafka\nsource: ontology\nplanHash: sha256:[0-9a-f]{64}\n/);
    assert.ok(text.stdout.includes(`- inspect-storage-status (after inspect-broker-health when {"return_code":0}): ${GET_PVC}`), text.stdout);
    assert.ok(text.stdout.includes(`- ${OWNERSHIP} -> node inspect-resource-ownership: `), text.stdout);
    assert.ok(text.stdout.includes(`- Insufficient live evidence ${DASH} run ${ISR} first.`), text.stdout);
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
  const fixture = await ontologyFixture([ISR, "ksre:collector/inspect-consumer-group-state"]);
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
    assert.deepEqual(unmapped.unmappedCollectors, [ISR, "ksre:collector/inspect-consumer-group-state"]);
    assert.equal(unmapped.abstentions.length, 2);
    assert.deepEqual(unmapped.mappedCollectors, []);

    const human = await cli(ctx, fixture.url, ["--cluster", "lab", "--symptom", SYMPTOM]);
    assert.equal(human.code, 1);
    assert.match(human.stdout, /^Kafka SRE diagnose: cluster lab, namespace kafka, source ontology\.\nNo plan was built, so no command was run: /);
    assert.ok(human.stdout.includes(`- Insufficient live evidence ${DASH} run ${ISR} first.`), human.stdout);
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
    assert.deepEqual(body.unmappedCollectors, [ISR]);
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
  const fixture = await ontologyFixture([BROKER, ISR, OWNERSHIP]);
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
    assert.deepEqual(summary.unmappedCollectors, [ISR]);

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

test("the pinned verifier passes every mapped collector command, and a live run through it completes", { timeout: 600000 }, async () => {
  const service = await startPinnedVerifier();
  const ctx = await layout();
  try {
    assert.deepEqual(Object.keys(ONTOLOGY_COLLECTOR_COMMANDS), [BROKER, STORAGE, OWNERSHIP]);
    for (const id of Object.keys(ONTOLOGY_COLLECTOR_COMMANDS)) {
      for (const kafka of ["lab", ""]) {
        const command = ONTOLOGY_COLLECTOR_COMMANDS[id].command({ kubeContext: "ctx-diagnose-lab", namespace: "kafka", kafka });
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

    // The real plan_diagnostics names a collector the harness cannot read: an abstention, and no run.
    const lag = await cli(ctx, service.url, ["--cluster", "lab", "--symptom", "ksre:symptom/consumer-lag-spike", "--json"], { timeoutMs: 120000 });
    assert.equal(lag.code, 1, lag.stderr);
    const abstained = JSON.parse(lag.stdout);
    assert.deepEqual([abstained.ok, abstained.plan, abstained.source], [false, null, "ontology"]);
    assert.deepEqual(abstained.unmappedCollectors, ["ksre:collector/inspect-consumer-group-state"]);
    assert.deepEqual(abstained.abstentions, [`Insufficient live evidence ${DASH} run ksre:collector/inspect-consumer-group-state first. Named by plan_diagnostics.`]);
    assert.deepEqual(lag.calls, []);
  } finally {
    service.stop();
  }
});
