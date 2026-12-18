import assert from "node:assert/strict";
import { mkdtemp, readFile, readdir, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import "./option-eval-fixture.mjs";
import { fileURLToPath } from "node:url";
import writeGate from "../.pi/extensions/write-gate.js";
import {
  DEFAULT_DIAGNOSTIC_LIMITS,
  GUARD_KEYS,
  ONTOLOGY_COLLECTOR_COMMANDS,
  SUBSTITUTION_SCHEMA,
  buildOntologyDiagnosticPlan,
  buildRunbookDiagnosticPlan,
  evaluateGuard,
  executeDiagnosticPlan,
  extractDiagnosticPlan,
  formatDiagnosticReceipts,
  planFromFindingRunbooks,
  planHash,
  receiptHash,
  recordSubstitution,
  resolveLimits,
  runArgv,
  substitutionAuditDir,
  validateDiagnosticPlan,
} from "../src/diagnostic-plan.mjs";
import { listEnvironments } from "../src/environments.mjs";
import { loadRunbooks, parseRunbook } from "../src/runbooks.mjs";
import { planScript, startFixture } from "./verifier-fixture.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const NOW = new Date("2026-12-02T00:00:00Z");
const DASH = "—";
const OWNED = { verifiedAt: "2026-12-01", gitopsManaged: false };

const ENVIRONMENTS = listEnvironments({ environments: [
  { name: "lab", trust: "allow-all", kubeContext: "kind-lab", namespace: "kafka", kafka: "lab", mcp: ["schema-registry-lab"], ownership: OWNED },
  { name: "stg", trust: "ask", kubeContext: "stg", namespace: "kafka", ownership: OWNED },
  { name: "prod", trust: "read-only", kubeContext: "prod", namespace: "kafka", ownership: OWNED },
  { name: "gitops", trust: "allow-all", kubeContext: "gitops", namespace: "kafka", ownership: { verifiedAt: "2026-12-01", gitopsManaged: true, gitopsController: "argocd" } },
  { name: "bare", trust: "allow-all", kubeContext: "bare", namespace: "kafka" },
] });
const LAB = ENVIRONMENTS[0];

const GET_KAFKA = "kubectl --context kind-lab -n kafka get kafka lab";
const GET_PODS = "kubectl --context kind-lab -n kafka get pods -l strimzi.io/cluster=lab";
const GET_EVENTS = "kubectl --context kind-lab -n kafka get events";

const PASS = async () => ({ checked: true, sent: true, execute: true, verdict: "pass", claimStatus: "observed", codes: [], rules: [] });

async function freshDir(name) {
  return mkdtemp(path.join(tmpdir(), `kafka-sre-edg-${name}-`));
}

// A runtime whose runner never starts a process. answers maps a command line to
// what it returns, and anything else exits 0 with "ok".
async function harness(overrides = {}, answers = {}) {
  const calls = [];
  const verified = [];
  const auditDir = path.join(await freshDir("audit"), "audit");
  const runtime = {
    environments: ENVIRONMENTS,
    now: NOW,
    auditDir,
    env: {},
    verifyExecution: async (command) => {
      verified.push(command);
      return PASS();
    },
    runCommand: async (argv, options) => {
      calls.push({ argv, options });
      const line = argv.join(" ");
      const answer = Object.hasOwn(answers, line) ? answers[line] : { return_code: 0, stdout: "ok\n", stderr: "" };
      if (answer instanceof Error) throw answer;
      return answer;
    },
    ...overrides,
  };
  return { runtime, calls, verified, auditDir, lines: () => calls.map((call) => call.argv.join(" ")) };
}

function chain(...commands) {
  return {
    nodes: commands.map((command, index) => (index === 0
      ? { id: `n${index + 1}`, after: null, command }
      : { id: `n${index + 1}`, after: `n${index}`, command, guard: { return_code: 0 } })),
  };
}

async function jsonLines(dir, pattern) {
  let names = [];
  try {
    names = (await readdir(dir)).filter((name) => pattern.test(name));
  } catch {
    return [];
  }
  const out = [];
  for (const name of names) {
    for (const line of (await readFile(path.join(dir, name), "utf8")).split("\n")) {
      if (line) out.push(JSON.parse(line));
    }
  }
  return out;
}

const SUBSTITUTIONS = /^substitutions-\d{4}-\d{2}\.jsonl$/;
const MONTH = /^\d{4}-\d{2}\.jsonl$/;

test("the limits are the documented bounds, and a caller can lower one but never raise it", () => {
  assert.deepEqual({ ...DEFAULT_DIAGNOSTIC_LIMITS }, {
    maxNodes: 8, maxSteps: 6, maxReceiptBytes: 16384, maxTotalPublicBytes: 65536, maxCommandLength: 512, maxPlanTextBytes: 16384,
  });
  assert.equal(resolveLimits({ maxSteps: 2 }).maxSteps, 2);
  assert.equal(resolveLimits({ maxSteps: 99 }).maxSteps, 6);
  assert.equal(resolveLimits({ maxSteps: 0 }).maxSteps, 6);
  assert.equal(resolveLimits({ maxNodes: "3" }).maxNodes, 8);
  assert.deepEqual(resolveLimits(null), { ...DEFAULT_DIAGNOSTIC_LIMITS });
});

test("a valid plan is normalized and hashed, and the hash does not depend on key order or an omitted null", () => {
  const checked = validateDiagnosticPlan(chain(GET_KAFKA, GET_PODS, GET_EVENTS));
  assert.equal(checked.ok, true);
  assert.equal(checked.root, "n1");
  assert.match(checked.planHash, /^sha256:[0-9a-f]{64}$/);
  assert.deepEqual(checked.plan.nodes[0], { id: "n1", after: null, command: GET_KAFKA, tool: null, guard: null });
  assert.deepEqual(checked.plan.nodes[1].guard, { return_code: 0 });
  assert.deepEqual(checked.children.get("n1"), ["n2"]);

  const reordered = validateDiagnosticPlan({ nodes: [
    { command: GET_KAFKA, guard: null, id: "n1", after: null },
    { guard: { return_code: 0 }, command: GET_PODS, after: "n1", id: "n2" },
    { id: "n3", guard: { return_code: 0 }, after: "n2", command: GET_EVENTS },
  ] });
  assert.equal(reordered.planHash, checked.planHash);
  assert.equal(planHash(checked.plan), checked.planHash);
  assert.notEqual(validateDiagnosticPlan(chain(GET_KAFKA, GET_PODS)).planHash, checked.planHash);

  const tool = validateDiagnosticPlan({ nodes: [{ id: "t", after: null, tool: { name: "mcp__schema_registry_lab__list_subjects", arguments: { prefix: "orders" } } }] });
  assert.equal(tool.ok, true);
  assert.deepEqual(tool.plan.nodes[0].tool, { name: "mcp__schema_registry_lab__list_subjects", arguments: { prefix: "orders" } });
});

test("a plan that breaks the contract is refused as CONTRACT_VIOLATION with a code", () => {
  const node = (id, after, extra = {}) => ({ id, after, command: GET_PODS, ...(after === null ? {} : { guard: { return_code: 0 } }), ...extra });
  const cases = [
    ["cycle", { nodes: [node("r", null), node("a", "b"), node("b", "a")] }],
    ["self-loop", { nodes: [node("r", null), node("a", "a")] }],
    ["missing-root", { nodes: [node("a", "b"), node("b", "a")] }],
    ["unknown-predecessor", { nodes: [node("r", null), node("a", "ghost")] }],
    ["duplicate-id", { nodes: [node("r", null), node("a", "r"), node("a", "r")] }],
    ["multiple-roots", { nodes: [node("r", null), node("s", null)] }],
    ["unknown-guard-key", { nodes: [node("r", null), node("a", "r", { guard: { stdout_matches: "x" } })] }],
    ["guard-shape", { nodes: [node("r", null), { id: "a", after: "r", command: GET_PODS }] }],
    ["guard-empty", { nodes: [node("r", null), node("a", "r", { guard: {} })] }],
    ["guard-value", { nodes: [node("r", null), node("a", "r", { guard: { return_code: "0" } })] }],
    ["guard-value", { nodes: [node("r", null), node("a", "r", { guard: { stderr_empty: "yes" } })] }],
    ["guard-path", { nodes: [node("r", null), node("a", "r", { guard: { json_equals: { path: "status.__proto__.x", value: 1 } } })] }],
    ["guard-path", { nodes: [node("r", null), node("a", "r", { guard: { json_equals: { path: "constructor.prototype", value: 1 } } })] }],
    ["root-guard", { nodes: [node("r", null, { guard: { return_code: 0 } })] }],
    ["unknown-node-key", { nodes: [node("r", null, { shell: true })] }],
    ["unknown-plan-key", { nodes: [node("r", null)], source: "runbook" }],
    ["node-id", { nodes: [node("bad id", null)] }],
    ["action-shape", { nodes: [{ id: "r", after: null }] }],
    ["action-shape", { nodes: [{ id: "r", after: null, command: GET_PODS, tool: { name: "mcp__a__list_x", arguments: {} } }] }],
    ["action-shape", { nodes: [{ id: "r", after: null, command: "   " }] }],
    ["tool-name", { nodes: [{ id: "r", after: null, tool: { name: "bash", arguments: { command: "kubectl delete pod x" } } }] }],
    ["command-too-long", { nodes: [{ id: "r", after: null, command: `kubectl get pods ${"x".repeat(520)}` }] }],
    ["too-many-nodes", { nodes: Array.from({ length: 9 }, (_, index) => node(`n${index}`, index === 0 ? null : `n${index - 1}`)) }],
    ["plan-shape", { nodes: [] }],
    ["plan-shape", null],
    ["template-injection", { nodes: [{ id: "r", after: null, command: "kubectl get pod ${POD}" }] }],
    ["template-injection", { nodes: [{ id: "r", after: null, command: "kubectl get pod {{pod}}" }] }],
    ["template-injection", { nodes: [{ id: "r", after: null, command: "kubectl get pod $(cat name)" }] }],
    ["template-injection", { nodes: [{ id: "r", after: null, command: "kubectl get pod `cat name`" }] }],
    ["non-literal-argument", { nodes: [{ id: "r", after: null, command: "kubectl get pods\nkubectl delete pod x" }] }],
    ["non-literal-argument", { nodes: [{ id: "r", after: null, command: "kubectl get pods\rx" }] }],
    ["non-literal-argument", { nodes: [{ id: "r", after: null, command: `kubectl get pods ${String.fromCharCode(7)}` }] }],
    ["template-injection", { nodes: [{ id: "r", after: null, tool: { name: "mcp__a__list_x", arguments: { topic: "${stdout}" } } }] }],
    ["template-injection", { nodes: [{ id: "r", after: null, tool: { name: "mcp__a__list_x", arguments: { deep: [{ "{{key}}": 1 }] } } }] }],
    ["non-literal-argument", { nodes: [{ id: "r", after: null, tool: { name: "mcp__a__list_x", arguments: { text: "a\nb" } } }] }],
    ["template-injection", { nodes: [{ id: "r", after: null, tool: { name: "mcp__a__list_${x}", arguments: {} } }] }],
  ];
  for (const [code, plan] of cases) {
    const checked = validateDiagnosticPlan(plan);
    assert.equal(checked.ok, false, code);
    assert.equal(checked.failureClass, "CONTRACT_VIOLATION", code);
    assert.equal(checked.code, code, `${code}: ${checked.reason}`);
    assert.equal(typeof checked.reason, "string");
    assert.equal(checked.plan, undefined);
  }
  assert.equal(validateDiagnosticPlan(chain(GET_KAFKA, GET_PODS), { maxNodes: 1 }).code, "too-many-nodes");
  assert.equal(validateDiagnosticPlan(chain(GET_KAFKA), { maxCommandLength: 10 }).code, "command-too-long");
});

test("every guard type is evaluated on the receipt alone, and all conditions of a guard must hold", () => {
  assert.deepEqual([...GUARD_KEYS], ["return_code", "stdout_contains", "stdout_equals", "stderr_empty", "json_equals"]);
  const receipt = { return_code: 0, stdout: "lab-broker-0 1/1 Running\n", stderr: "" };
  assert.equal(evaluateGuard({ return_code: 0 }, receipt), true);
  assert.equal(evaluateGuard({ return_code: 1 }, receipt), false);
  assert.equal(evaluateGuard({ stdout_contains: "Running" }, receipt), true);
  assert.equal(evaluateGuard({ stdout_contains: "CrashLoopBackOff" }, receipt), false);
  assert.equal(evaluateGuard({ stdout_equals: "lab-broker-0 1/1 Running" }, receipt), true);
  assert.equal(evaluateGuard({ stdout_equals: "lab-broker-0" }, receipt), false);
  assert.equal(evaluateGuard({ stderr_empty: true }, receipt), true);
  assert.equal(evaluateGuard({ stderr_empty: false }, receipt), false);
  assert.equal(evaluateGuard({ stderr_empty: false }, { ...receipt, stderr: "warning" }), true);

  const json = { return_code: 0, stdout: JSON.stringify({ status: { phase: "Running", replicas: 3, conditions: [{ type: "Ready", status: "True" }] }, items: [] }), stderr: "" };
  assert.equal(evaluateGuard({ json_equals: { path: "status.phase", value: "Running" } }, json), true);
  assert.equal(evaluateGuard({ json_equals: { path: "status.replicas", value: 3 } }, json), true);
  assert.equal(evaluateGuard({ json_equals: { path: "status.replicas", value: "3" } }, json), false);
  assert.equal(evaluateGuard({ json_equals: { path: "status.conditions.0.status", value: "True" } }, json), true);
  assert.equal(evaluateGuard({ json_equals: { path: "status.conditions.0", value: { status: "True", type: "Ready" } } }, json), true);
  assert.equal(evaluateGuard({ json_equals: { path: "items", value: [] } }, json), true);
  assert.equal(evaluateGuard({ json_equals: { path: "status.missing", value: null } }, json), false);
  assert.equal(evaluateGuard({ json_equals: { path: "status.phase", value: "Running" } }, receipt), false, "stdout that is not JSON never matches");

  // A path through the prototype chain never matches, whatever the value.
  for (const pathText of ["__proto__", "constructor", "status.__proto__", "constructor.prototype", "status.constructor.name"]) {
    assert.equal(evaluateGuard({ json_equals: { path: pathText, value: {} } }, json), false, pathText);
    assert.equal(evaluateGuard({ json_equals: { path: pathText, value: "Object" } }, json), false, pathText);
  }
  assert.equal(Object.hasOwn(Object.prototype, "polluted"), false);

  // AND: one condition that fails makes the guard fail.
  assert.equal(evaluateGuard({ return_code: 0, stdout_contains: "Running", stderr_empty: true }, receipt), true);
  assert.equal(evaluateGuard({ return_code: 0, stdout_contains: "Running", stderr_empty: false }, receipt), false);
  assert.equal(evaluateGuard({ return_code: 0, json_equals: { path: "status.phase", value: "Pending" } }, json), false);

  // What is not a guard is false, never true.
  for (const guard of [null, undefined, {}, [], "return_code", { stdout_matches: ".*" }, { return_code: 0, extra: 1 }]) {
    assert.equal(evaluateGuard(guard, receipt), false);
  }
  assert.equal(evaluateGuard({ return_code: 0 }, null), false);
});

const RUNBOOK = `# A broker pod is not ready

Applies to: \`^Pod \\S+ .*not ready\`
Shown as: finding
Example: \`Pod demo-broker-0 phase Running, not ready: kafka CrashLoopBackOff restarts 4\`

## Sign

A pod that is not ready.

## Check

\`\`\`bash
${GET_KAFKA}
node src/cli.mjs health --cluster lab --no-llm
${GET_PODS}
kubectl --context kind-lab -n kafka describe pod POD
${GET_EVENTS}
\`\`\`

## Decide

| What you found | What it means | What the operator changes |
| --- | --- | --- |
| A crash loop | The broker fails to start | The Kafka resource |

## Change (operator only)

\`\`\`bash
kubectl --context kind-lab -n kafka annotate strimzipodset lab-broker strimzi.io/manual-rolling-update=true
\`\`\`

## Record

- A note.

## Not checked

Partitions.
`;

test("a runbook's Check commands become a chain that leaves out the CLI and stops before a placeholder", async () => {
  const runbook = parseRunbook(RUNBOOK);
  assert.deepEqual(runbook.problems, []);
  const built = buildRunbookDiagnosticPlan(runbook);
  assert.equal(built.ok, true);
  assert.equal(built.source, "runbook");
  assert.deepEqual(built.plan.nodes, [
    { id: "check-1", after: null, command: GET_KAFKA, tool: null, guard: null },
    { id: "check-2", after: "check-1", command: GET_PODS, tool: null, guard: { return_code: 0 } },
  ]);
  assert.deepEqual(built.included, [GET_KAFKA, GET_PODS]);
  assert.deepEqual(built.skipped, [
    { command: "node src/cli.mjs health --cluster lab --no-llm", reason: "cli" },
    { command: "kubectl --context kind-lab -n kafka describe pod POD", reason: "placeholder" },
    { command: GET_EVENTS, reason: "after-stop" },
  ]);
  assert.equal(built.stoppedAt, "kubectl --context kind-lab -n kafka describe pod POD");
  assert.equal(validateDiagnosticPlan(built.plan).planHash, built.planHash);
  // The Change section is never planned.
  assert.equal(JSON.stringify(built).includes("annotate"), false);

  const withCli = buildRunbookDiagnosticPlan(runbook, { includeCli: true });
  assert.deepEqual(withCli.plan.nodes.map((node) => node.command), [GET_KAFKA, "node src/cli.mjs health --cluster lab --no-llm", GET_PODS]);
  assert.equal(withCli.skipped.some((item) => item.reason === "cli"), false);

  // A runbook that breaks the format, or is not one, gives no plan.
  assert.equal(buildRunbookDiagnosticPlan({ ...runbook, problems: ["x"] }).plan, null);
  assert.equal(buildRunbookDiagnosticPlan(null).ok, false);
  assert.equal(buildRunbookDiagnosticPlan(runbook, { limits: { maxNodes: 1 } }).plan.nodes.length, 1);

  // The shipped examples write CONTEXT and NAMESPACE, so without an environment nothing can run.
  const examples = await loadRunbooks([{ dir: path.join(root, "examples", "runbooks"), source: "example" }]);
  const pods = examples.find((item) => item.name === "broker-pod-not-ready");
  const bare = buildRunbookDiagnosticPlan(pods);
  assert.equal(bare.ok, false);
  assert.equal(bare.plan, null);
  assert.equal(bare.skipped[0].reason, "placeholder");
  assert.equal(bare.skipped.length, pods.check.length);

  // With a validated environment the three scope words are filled, and POD still stops the chain.
  const filled = buildRunbookDiagnosticPlan(pods, { environment: LAB });
  assert.deepEqual(filled.plan.nodes.map((node) => node.command), ["kubectl --context kind-lab -n kafka get pods -l strimzi.io/cluster=lab -o wide"]);
  assert.equal(filled.stoppedAt, "kubectl --context CONTEXT -n NAMESPACE describe pod POD");
  assert.equal(filled.skipped.length, pods.check.length - 1);

  // A context whose own name is in capitals is a value, not a word left to fill in.
  const capitals = buildRunbookDiagnosticPlan(pods, { environment: { ...LAB, kubeContext: "EKS-PROD" } });
  assert.deepEqual(capitals.plan.nodes.map((node) => node.command), ["kubectl --context EKS-PROD -n kafka get pods -l strimzi.io/cluster=lab -o wide"]);
  assert.equal(capitals.stoppedAt, "kubectl --context CONTEXT -n NAMESPACE describe pod POD");

  // An environment value that is not a plain name is refused, not put into a command.
  for (const kubeContext of ["lab; kubectl delete ns kafka", "${CTX}", "{{ctx}}", "a b", "$(whoami)", ""]) {
    const refused = buildRunbookDiagnosticPlan(pods, { environment: { ...LAB, kubeContext } });
    assert.equal(refused.plan, null, kubeContext);
    assert.equal(refused.ok, false);
  }

  const line = "Pod demo-broker-0 phase Running, not ready: kafka CrashLoopBackOff restarts 4";
  const found = planFromFindingRunbooks(examples, line, { environment: LAB });
  assert.equal(found.ok, true);
  assert.equal(found.runbook, "broker-pod-not-ready");
  assert.equal(found.matched, 1);
  assert.equal(found.plan.nodes.length, 1);
  const none = planFromFindingRunbooks(examples, "nothing like a finding", { environment: LAB });
  assert.equal(none.plan, null);
  assert.equal(none.matched, 0);
  assert.equal(planFromFindingRunbooks([{ ...pods, problems: ["broken"] }], line, { environment: LAB }).matched, 0);
});

test("the ontology builder maps known read collectors to kubectl gets scoped by the environment, and abstains on the rest", async () => {
  const known = Object.keys(ONTOLOGY_COLLECTOR_COMMANDS);
  assert.deepEqual(known.map((id) => id.replace("ksre:collector/inspect-", "")), [
    "broker-health", "storage-status", "resource-ownership", "isr-status", "tls-cert-metadata",
    "argocd-sync-drift", "cfs-cpu-throttling", "consumer-group-state", "schema-compatibility",
  ]);
  const labScope = { kubeContext: "kind-lab", namespace: "kafka", kafka: "lab", clusterName: "lab" };
  for (const id of known) {
    const entry = ONTOLOGY_COLLECTOR_COMMANDS[id];
    if (entry.kind === "tool") {
      const tool = entry.tool(labScope, { subject: "orders-value" });
      assert.equal(tool.name, "mcp__schema-registry__get_subject_compatibility", id);
      assert.equal(validateDiagnosticPlan({ nodes: [{ id: "x", after: null, tool }] }).ok, true, id);
      continue;
    }
    const command = entry.command(labScope, { group_id: "orders-consumer", topic: "orders", broker_id: 1 });
    assert.match(command, /^kubectl --context kind-lab -n kafka get /, id);
    assert.equal(validateDiagnosticPlan({ nodes: [{ id: "x", after: null, command }] }).ok, true, id);
  }
  // No collector of the pinned ontology is unmapped any more, so the abstention path is shown with an id nobody maps.
  const unknown = "ksre:collector/inspect-unmapped-probe";
  assert.equal(known.includes(unknown), false);
  const symptom = "ksre:symptom/under-replicated-partitions";
  const fixture = await startFixture({ byTool: { plan_diagnostics: planScript([known[0], unknown, known[1]]) } });
  try {
    const built = await buildOntologyDiagnosticPlan({ symptom, environment: LAB, verifierOptions: { baseUrl: fixture.url } });
    assert.equal(built.source, "ontology");
    assert.equal(built.plan.nodes.length, 2);
    assert.deepEqual(built.plan.nodes.map((node) => node.command), known.slice(0, 2).map((id) => ONTOLOGY_COLLECTOR_COMMANDS[id].command({ kubeContext: "kind-lab", namespace: "kafka", kafka: "lab" })));
    assert.equal(built.plan.nodes[0].after, null);
    assert.deepEqual(built.plan.nodes[1].guard, { return_code: 0 });
    assert.equal(built.plan.nodes[1].after, built.plan.nodes[0].id);
    assert.deepEqual(built.mappedCollectors.map((item) => item.collector), known.slice(0, 2));
    assert.deepEqual(built.unmappedCollectors, [unknown]);
    assert.deepEqual(built.abstentions, [`Insufficient live evidence ${DASH} run ${unknown} first. Named by plan_diagnostics.`]);
    assert.equal(built.contact.tool, "plan_diagnostics");
    assert.equal(built.contact.sent, true);
    assert.equal(built.contact.verdict, "pass");
    assert.match(built.planHash, /^sha256:/);
    assert.deepEqual(fixture.requests.map((request) => request.body.symptom), [symptom]);

    // An environment with no Kafka name selects by kind, as the collector does.
    const unnamed = await buildOntologyDiagnosticPlan({ symptom, environment: { ...LAB, kafka: "" }, verifierOptions: { baseUrl: fixture.url } });
    assert.match(unnamed.plan.nodes[0].command, /-l strimzi\.io\/kind=Kafka/);

    // Incident text is not a symptom id, and an unsafe scope is refused before anything is asked.
    const before = fixture.requests.length;
    for (const bad of ["the brokers are down; kubectl delete ns kafka", "ksre:symptom/${x}", "", null]) {
      const refused = await buildOntologyDiagnosticPlan({ symptom: bad, environment: LAB, verifierOptions: { baseUrl: fixture.url } });
      assert.equal(refused.plan, null);
    }
    for (const environment of [null, { ...LAB, namespace: "kafka; rm" }, { ...LAB, kubeContext: "{{ctx}}" }, { ...LAB, kafka: "lab ${x}" }, { ...LAB, namespace: "Kafka_NS" }]) {
      const refused = await buildOntologyDiagnosticPlan({ symptom, environment, verifierOptions: { baseUrl: fixture.url } });
      assert.equal(refused.plan, null);
      assert.deepEqual(refused.unmappedCollectors, []);
    }
    assert.equal(fixture.requests.length, before, "nothing was sent for a refused input");
  } finally {
    await fixture.close();
  }

  // Only collectors nobody maps: no plan, and every one is an abstention.
  const onlyUnknown = await startFixture({ byTool: { plan_diagnostics: planScript([unknown]) } });
  try {
    const built = await buildOntologyDiagnosticPlan({ symptom, environment: LAB, verifierOptions: { baseUrl: onlyUnknown.url } });
    assert.equal(built.plan, null);
    assert.deepEqual(built.unmappedCollectors, [unknown]);
    assert.equal(built.abstentions.length, 1);
  } finally {
    await onlyUnknown.close();
  }

  // A verifier that does not answer gives no plan and does not throw.
  const closed = await startFixture();
  const url = closed.url;
  await closed.close();
  const down = await buildOntologyDiagnosticPlan({ symptom, environment: LAB, verifierOptions: { baseUrl: url, timeoutMs: 500 } });
  assert.equal(down.plan, null);
  assert.equal(down.contact.verdict === "pass", false);
});

test("a DIAGNOSTIC_PLAN block is read once, and anything wrong with it is a contract violation", () => {
  const plan = chain(GET_KAFKA, GET_PODS);
  const block = (body) => `Here is what I will read.\n<DIAGNOSTIC_PLAN>\n${body}\n</DIAGNOSTIC_PLAN>\nThen I will look.`;
  assert.deepEqual(extractDiagnosticPlan("No plan in this reply."), { found: false });
  assert.deepEqual(extractDiagnosticPlan(null), { found: false });

  const good = extractDiagnosticPlan(block(JSON.stringify(plan)));
  assert.equal(good.found, true);
  assert.equal(good.ok, true);
  assert.equal(good.planHash, validateDiagnosticPlan(plan).planHash);
  const fenced = extractDiagnosticPlan(block(`\`\`\`json\n${JSON.stringify(plan, null, 2)}\n\`\`\``));
  assert.equal(fenced.ok, true);
  assert.equal(fenced.planHash, good.planHash);

  const refused = (text, code, limits) => {
    const found = extractDiagnosticPlan(text, limits);
    assert.equal(found.found, true, code);
    assert.equal(found.ok, false, code);
    assert.equal(found.failureClass, "CONTRACT_VIOLATION", code);
    assert.equal(found.code, code);
    assert.equal(found.plan, undefined);
  };
  refused(`${block(JSON.stringify(plan))}\n${block(JSON.stringify(plan))}`, "multiple-blocks");
  refused(`<DIAGNOSTIC_PLAN>${JSON.stringify(plan)}`, "unterminated-block");
  refused(block("{ nodes: [ }"), "malformed-json");
  refused(block("not json at all"), "malformed-json");
  refused(block(JSON.stringify(plan)), "oversized-block", { maxPlanTextBytes: 64 });
  refused(block(JSON.stringify({ nodes: [{ id: "r", after: null, command: `kubectl get pods ${"x".repeat(17000)}` }] })), "oversized-block");
  refused(block(JSON.stringify({ nodes: [
    { id: "r", after: null, command: GET_KAFKA },
    { id: "a", after: "b", command: GET_PODS, guard: { return_code: 0 } },
    { id: "b", after: "a", command: GET_PODS, guard: { return_code: 0 } },
  ] })), "cycle");
  refused(block(JSON.stringify({ nodes: [{ id: "r", after: null, command: "kubectl get pod ${POD}" }] })), "template-injection");
  refused(block(JSON.stringify([plan])), "plan-shape");
});

test("a chain of reads runs natively, one argv at a time and without a shell", async () => {
  const { runtime, calls, verified, lines } = await harness({ planSource: "runbook" });
  const result = await executeDiagnosticPlan(chain(GET_KAFKA, GET_PODS, GET_EVENTS), runtime);
  assert.equal(result.ok, true);
  assert.equal(result.stopReason, "completed");
  assert.equal(result.planSource, "runbook");
  assert.deepEqual(lines(), [GET_KAFKA, GET_PODS, GET_EVENTS]);
  assert.deepEqual(verified, [GET_KAFKA, GET_PODS, GET_EVENTS]);
  assert.deepEqual(calls[0].argv, ["kubectl", "--context", "kind-lab", "-n", "kafka", "get", "kafka", "lab"]);
  assert.equal(Number.isInteger(calls[0].options.timeoutMs), true);
  assert.equal(calls[0].options.maxBytes, 16384);
  assert.equal(result.receipts.length, 3);
  assert.equal(result.substitutions, 2);
  assert.deepEqual(result.receipts.map((item) => item.substituted), [false, true, true]);
  assert.deepEqual(result.notChecked, []);
  assert.match(result.correlationId, /^cor_[a-z0-9]{8,32}$/);
  const text = formatDiagnosticReceipts(result);
  assert.match(text, /3 read-only steps run, 2 without a model round-trip\. Stopped: completed\./);
  assert.match(text, /\nObserved\n- Step 1, node n1: kubectl --context kind-lab -n kafka get kafka lab\n/);
  assert.match(text, /\nNot checked\n- Nothing was left out/);
  assert.ok(text.indexOf("\nObserved\n") < text.indexOf("\nNot checked\n"));
});

test("the default runner starts the program itself, so shell syntax in a word stays a word", async () => {
  const word = "a;b $(echo x) > y | z";
  const done = await runArgv([process.execPath, "-e", "process.stdout.write(process.argv[1])", word], { timeoutMs: 20000 });
  assert.equal(done.return_code, 0);
  assert.equal(done.stdout, word);
  const failed = await runArgv([process.execPath, "-e", "process.stderr.write('boom'); process.exit(3)"], { timeoutMs: 20000 });
  assert.equal(failed.return_code, 3);
  assert.equal(failed.stderr, "boom");
  const missing = await runArgv(["kafka-sre-no-such-program-for-this-test"], { timeoutMs: 20000 });
  assert.equal(missing.return_code, -1);
  assert.equal(missing.errorCode, "ENOENT");
  assert.equal((await runArgv([], {})).return_code, -1);
});

test("a step the gate does not call read and allow stops the plan, and that step runs nothing", async (t) => {
  const cases = [
    ["write under allow-all", "kubectl --context kind-lab -n kafka annotate pod lab-broker-0 a=b", "allow", "write"],
    ["destructive", "kubectl --context kind-lab -n kafka delete pod lab-broker-0", "ask", "destructive"],
    ["ask", "kubectl --context stg -n kafka annotate pod x a=b", "ask", "write"],
    ["deny, read-only trust", "kubectl --context prod -n kafka annotate pod x a=b", "deny", "write"],
    ["deny, no ownership evidence", "kubectl --context bare -n kafka annotate pod x a=b", "deny", "write"],
    ["redirect, GitOps managed", "kubectl --context gitops -n kafka apply -f kafka.yaml", "redirect", "write"],
    ["block, a Secret", "kubectl get secret demo-user", "block", null],
    ["block, a credential flag", "kubectl get pods --token abc", "block", null],
    ["block, chaining", "kubectl get pods; kubectl delete pod x", "block", null],
  ];
  for (const [name, command, action, actionClass] of cases) {
    await t.test(`${name}, as a successor`, async () => {
      const { runtime, lines, verified, auditDir } = await harness();
      const result = await executeDiagnosticPlan(chain(GET_PODS, command, GET_EVENTS), runtime);
      assert.equal(result.ok, false);
      assert.equal(result.stopReason, "safety-abort");
      assert.deepEqual(lines(), [GET_PODS], "only the read before it ran");
      assert.deepEqual(verified, [GET_PODS], "the verifier is not asked about a call the gate refused");
      assert.equal(result.abortedNode, "n2");
      assert.equal(result.gate.action, action);
      assert.equal(result.gate.action_class, actionClass);
      assert.equal(result.receipts.length, 1);
      assert.equal(result.substitutions, 0);
      assert.deepEqual(result.notChecked.map((item) => item.nodeId), ["n2", "n3"]);
      const text = formatDiagnosticReceipts(result);
      assert.match(text, /Stopped: safety-abort\./);
      assert.match(text, /\nNot checked\n- Node n2: Not run\. The write gate answered /);
      // The refusal is in the audit log, with the gate's own word.
      const audit = await jsonLines(auditDir, MONTH);
      assert.equal(audit.length, 2);
      assert.equal(audit[1].gate.action, action);
      assert.equal(audit[1].gate.action_class, actionClass);
      assert.notEqual(audit[1].final_verdict, "allow");
      assert.equal(audit[1].correlation_id, result.correlationId);
      // Only the step that ran has a substitution receipt.
      assert.equal((await jsonLines(auditDir, SUBSTITUTIONS)).length, 1);
    });
    await t.test(`${name}, as the root`, async () => {
      const { runtime, lines, verified, auditDir } = await harness();
      const result = await executeDiagnosticPlan(chain(command, GET_PODS), runtime);
      assert.equal(result.stopReason, "safety-abort");
      assert.deepEqual(lines(), []);
      assert.deepEqual(verified, []);
      assert.deepEqual(result.receipts, []);
      assert.match(formatDiagnosticReceipts(result), /\nObserved\n- Nothing\. No command was run\./);
      assert.deepEqual(await jsonLines(auditDir, SUBSTITUTIONS), []);
    });
  }
});

test("a step the verifier does not pass stops the plan, and that step runs nothing", async (t) => {
  const answers = {
    repair: async () => ({ checked: true, sent: true, execute: false, verdict: "repair", codes: [], rules: [] }),
    block: async () => ({ checked: true, sent: true, execute: false, verdict: "block", codes: [], rules: [] }),
    escalate: async () => ({ checked: true, sent: true, execute: false, verdict: "escalate", codes: [], rules: [] }),
    "not checked": async () => ({ checked: false, execute: true, verdict: null }),
    "pass without execute": async () => ({ checked: true, sent: true, execute: false, verdict: "pass" }),
    "execute without pass": async () => ({ checked: true, sent: true, execute: true, verdict: null }),
    "no answer": async () => undefined,
    unreachable: async () => { throw new Error("connect ECONNREFUSED 127.0.0.1:8765"); },
  };
  for (const [name, answer] of Object.entries(answers)) {
    await t.test(name, async () => {
      const seen = [];
      const { runtime, lines, auditDir } = await harness({
        verifyExecution: async (command) => {
          seen.push(command);
          return command === GET_EVENTS ? answer() : PASS();
        },
      });
      const result = await executeDiagnosticPlan(chain(GET_PODS, GET_EVENTS, GET_KAFKA), runtime);
      assert.equal(result.stopReason, "verifier-abort");
      assert.equal(result.ok, false);
      assert.deepEqual(lines(), [GET_PODS]);
      assert.deepEqual(seen, [GET_PODS, GET_EVENTS]);
      assert.equal(result.abortedNode, "n2");
      assert.match(result.notChecked[0].reason, /verifier/);
      const audit = await jsonLines(auditDir, MONTH);
      assert.equal(audit.length, 2);
      assert.equal(audit[1].final_verdict, "block");
      assert.equal(audit[1].gate.action, "allow");
    });
  }

  await t.test("a real verifier that answers repair is not a pass", async () => {
    const fixture = await startFixture({ kind: "verdict", verdict: "repair", violations: [{ code: "ksre:violation-category/unsupported-claim", category: "ksre:violation-category/unsupported-claim", rule: "verifier:rule/demo", message: "no" }] });
    try {
      const { runtime, lines } = await harness({ verifyExecution: undefined, verifierOptions: { baseUrl: fixture.url } });
      const result = await executeDiagnosticPlan(chain(GET_PODS), runtime);
      assert.equal(result.stopReason, "verifier-abort");
      assert.deepEqual(lines(), []);
      assert.ok(fixture.requests.length >= 1);
    } finally {
      await fixture.close();
    }
  });

  await t.test("a real verifier that answers pass lets the read run", async () => {
    const fixture = await startFixture({ kind: "pass" });
    try {
      const { runtime, lines } = await harness({ verifyExecution: undefined, verifierOptions: { baseUrl: fixture.url } });
      const result = await executeDiagnosticPlan(chain(GET_PODS), runtime);
      assert.equal(result.stopReason, "completed");
      assert.deepEqual(lines(), [GET_PODS]);
    } finally {
      await fixture.close();
    }
  });

  await t.test("with no verifier listening, the default check fails closed", async () => {
    const closed = await startFixture();
    const url = closed.url;
    await closed.close();
    const { runtime, lines } = await harness({ verifyExecution: undefined, verifierOptions: { baseUrl: url, timeoutMs: 500 } });
    const result = await executeDiagnosticPlan(chain(GET_PODS), runtime);
    assert.equal(result.stopReason, "verifier-abort");
    assert.deepEqual(lines(), []);
  });
});

test("a command that is not exactly one kubectl, oc, helm or kafka-* command never runs, even when the gate calls it a read", async (t) => {
  for (const command of [
    "curl http://127.0.0.1:9/x",
    "sh -c ls",
    "cat notes.txt",
    "node src/cli.mjs health --cluster lab",
    "sudo kubectl get pods",
    "env kubectl get pods",
    "KUBECONFIG=/tmp/other kubectl get pods",
    "/usr/local/bin/kubectl get pods",
  ]) {
    await t.test(command, async () => {
      const { runtime, lines, verified } = await harness();
      const result = await executeDiagnosticPlan(chain(GET_PODS, command), runtime);
      assert.equal(result.stopReason, "verifier-abort");
      assert.deepEqual(lines(), [GET_PODS]);
      assert.deepEqual(verified, [GET_PODS], "the verifier is not asked about a command it cannot answer for");
      const alone = await harness();
      const first = await executeDiagnosticPlan(chain(command), alone.runtime);
      assert.equal(first.stopReason, "verifier-abort");
      assert.deepEqual(alone.lines(), []);
    });
  }
  for (const command of ["helm --kube-context kind-lab list -n kafka", "oc --context kind-lab -n kafka get pods"]) {
    await t.test(`${command} is a gated read and runs`, async () => {
      const { runtime, lines } = await harness();
      const result = await executeDiagnosticPlan(chain(command), runtime);
      assert.equal(result.stopReason, "completed");
      assert.deepEqual(lines(), [command]);
    });
  }
});

test("a template or a line break in an argument refuses the whole plan before anything runs", async () => {
  for (const [code, node] of [
    ["template-injection", { id: "n2", after: "n1", command: "kubectl -n kafka describe pod ${stdout}", guard: { return_code: 0 } }],
    ["template-injection", { id: "n2", after: "n1", command: "kubectl -n kafka describe pod {{n1.stdout}}", guard: { return_code: 0 } }],
    ["template-injection", { id: "n2", after: "n1", command: "kubectl -n kafka describe pod $(kubectl get pods -o name)", guard: { return_code: 0 } }],
    ["non-literal-argument", { id: "n2", after: "n1", command: "kubectl get pods\nkubectl delete pod x", guard: { return_code: 0 } }],
    ["template-injection", { id: "n2", after: "n1", tool: { name: "mcp__schema_registry_lab__get_subject", arguments: { subject: "{{n1.stdout}}" } }, guard: { return_code: 0 } }],
  ]) {
    const tools = [];
    const { runtime, lines, verified, auditDir } = await harness({ runTool: async (name) => { tools.push(name); return "x"; } });
    const result = await executeDiagnosticPlan({ nodes: [{ id: "n1", after: null, command: GET_PODS }, node] }, runtime);
    assert.equal(result.ok, false);
    assert.equal(result.stopReason, "contract-violation");
    assert.equal(result.failureClass, "CONTRACT_VIOLATION");
    assert.equal(result.code, code);
    assert.deepEqual(lines(), [], "not even the valid root runs");
    assert.deepEqual(verified, []);
    assert.deepEqual(tools, []);
    assert.deepEqual(result.receipts, []);
    assert.deepEqual(await jsonLines(auditDir, SUBSTITUTIONS), []);
    const text = formatDiagnosticReceipts(result);
    assert.match(text, /Stopped: contract-violation\./);
    assert.match(text, /\nNot checked\n- CONTRACT_VIOLATION \(/);
    assert.match(text, /No command was run\./);
  }
});

test("an MCP node runs only as a read tool the gate allows, through the tool runner", async () => {
  const LIST = "mcp__schema_registry_lab__list_subjects";
  const toolCalls = [];
  const runTool = async (name, args) => {
    toolCalls.push([name, args]);
    return { content: [{ type: "text", text: "orders-value" }] };
  };
  const plan = { nodes: [
    { id: "pods", after: null, command: GET_PODS },
    { id: "subjects", after: "pods", tool: { name: LIST, arguments: { prefix: "orders" } }, guard: { return_code: 0 } },
  ] };
  const ok = await harness({ runTool });
  const result = await executeDiagnosticPlan(plan, ok.runtime);
  assert.equal(result.stopReason, "completed");
  assert.deepEqual(toolCalls, [[LIST, { prefix: "orders" }]]);
  assert.equal(result.receipts[1].kind, "mcp-tool");
  assert.equal(result.receipts[1].receipt.stdout, "orders-value");
  const records = await jsonLines(ok.auditDir, SUBSTITUTIONS);
  assert.equal(records[1].request_kind, "mcp-tool");
  assert.deepEqual(records[1].literal_arguments, { tool: LIST, arguments: { prefix: "orders" } });
  assert.deepEqual(records[1].verifier, { called: false, reviewed: false, verdict: null, codes: [], rules: [] });

  // A tool error is a non-zero receipt, and an unknown failure stops the plan.
  const failing = await harness({ runTool: async () => ({ isError: true, content: [{ type: "text", text: "registry said no" }] }) });
  const failed = await executeDiagnosticPlan(plan, failing.runtime);
  assert.equal(failed.stopReason, "failure");
  assert.equal(failed.receipts[1].receipt.return_code, 1);

  toolCalls.length = 0;
  for (const [name, expected] of [
    ["mcp__schema_registry_lab__register_schema", "safety-abort"],
    ["mcp__schema_registry_lab__delete_subject", "safety-abort"],
    ["mcp__schema_registry_lab__get_secret", "safety-abort"],
    ["mcp__unknown_server__frobnicate", "safety-abort"],
  ]) {
    const { runtime, lines } = await harness({ runTool });
    const refused = await executeDiagnosticPlan({ nodes: [
      { id: "pods", after: null, command: GET_PODS },
      { id: "tool", after: "pods", tool: { name, arguments: {} }, guard: { return_code: 0 } },
    ] }, runtime);
    assert.equal(refused.stopReason, expected, name);
    assert.deepEqual(lines(), [GET_PODS]);
  }
  assert.deepEqual(toolCalls, [], "no refused tool was called");

  // A credential in a tool argument is the gate's block.
  const withKey = await harness({ runTool });
  const blocked = await executeDiagnosticPlan({ nodes: [{ id: "t", after: null, tool: { name: LIST, arguments: { password: "x" } } }] }, withKey.runtime);
  assert.equal(blocked.stopReason, "safety-abort");
  assert.equal(blocked.gate.action, "block");

  // A name that is not an MCP tool is a contract violation, so Pi's own tools cannot be planned.
  for (const name of ["bash", "write", "edit", "mcp__only_server"]) {
    const { runtime } = await harness({ runTool });
    const refused = await executeDiagnosticPlan({ nodes: [{ id: "t", after: null, tool: { name, arguments: { command: "kubectl delete pod x", path: "x" } } }] }, runtime);
    assert.equal(refused.stopReason, "contract-violation", name);
    assert.equal(refused.code, "tool-name");
  }

  // With no tool runner a read tool is refused, not skipped over.
  const without = await harness();
  const noRunner = await executeDiagnosticPlan(plan, without.runtime);
  assert.equal(noRunner.stopReason, "safety-abort");
  assert.deepEqual(without.lines(), [GET_PODS]);
  assert.deepEqual(toolCalls, []);
});

test("a successor is admitted only when exactly one guard holds", async (t) => {
  const DESCRIBE = "kubectl --context kind-lab -n kafka describe kafka lab";
  const branches = (first, second) => ({ nodes: [
    { id: "pods", after: null, command: GET_PODS },
    { id: "healthy", after: "pods", command: GET_EVENTS, guard: first },
    { id: "crashing", after: "pods", command: DESCRIBE, guard: second },
  ] });

  await t.test("one guard holds: that branch runs without a model round-trip", async () => {
    const { runtime, lines } = await harness({}, { [GET_PODS]: { return_code: 0, stdout: "lab-broker-0 0/1 CrashLoopBackOff\n", stderr: "" } });
    const result = await executeDiagnosticPlan(branches({ stdout_contains: "Running" }, { stdout_contains: "CrashLoopBackOff" }), runtime);
    assert.equal(result.stopReason, "completed");
    assert.deepEqual(lines(), [GET_PODS, DESCRIBE]);
    assert.equal(result.substitutions, 1);
    assert.deepEqual(result.notChecked, []);
  });

  await t.test("no guard holds: the plan stops as a guard miss", async () => {
    const { runtime, lines } = await harness({}, { [GET_PODS]: { return_code: 0, stdout: "lab-broker-0 0/1 Pending\n", stderr: "" } });
    const result = await executeDiagnosticPlan(branches({ stdout_contains: "Running" }, { stdout_contains: "CrashLoopBackOff" }), runtime);
    assert.equal(result.stopReason, "guard-miss");
    assert.equal(result.ok, false);
    assert.deepEqual(lines(), [GET_PODS]);
    assert.deepEqual(result.notChecked.map((item) => item.nodeId), ["healthy", "crashing"]);
    assert.match(formatDiagnosticReceipts(result), /Node healthy: Not run: no guard held after node pods/);
  });

  await t.test("two guards hold: the harness does not choose", async () => {
    const { runtime, lines } = await harness({}, { [GET_PODS]: { return_code: 0, stdout: "a Running\nb CrashLoopBackOff\n", stderr: "" } });
    const result = await executeDiagnosticPlan(branches({ stdout_contains: "Running" }, { stdout_contains: "CrashLoopBackOff" }), runtime);
    assert.equal(result.stopReason, "ambiguous-branch");
    assert.deepEqual(lines(), [GET_PODS]);
    assert.equal(result.receipts.length, 1);
    assert.equal(result.notChecked.length, 2);
  });

  await t.test("a leaf ends the plan as completed", async () => {
    const { runtime } = await harness();
    assert.equal((await executeDiagnosticPlan(chain(GET_PODS), runtime)).stopReason, "completed");
  });

  await t.test("a failure the classifier calls BAD_ARGUMENTS still reaches its guard", async () => {
    const { runtime, lines } = await harness({}, { [GET_KAFKA]: { return_code: 1, stdout: "", stderr: "Error from server (NotFound): kafkas.kafka.strimzi.io \"lab\" not found" } });
    const result = await executeDiagnosticPlan({ nodes: [
      { id: "kafka", after: null, command: GET_KAFKA },
      { id: "found", after: "kafka", command: GET_PODS, guard: { return_code: 0 } },
      { id: "absent", after: "kafka", command: GET_EVENTS, guard: { return_code: 1, stderr_empty: false } },
    ] }, runtime);
    assert.equal(result.stopReason, "completed");
    assert.deepEqual(lines(), [GET_KAFKA, GET_EVENTS]);
    assert.equal(result.receipts[0].failureClass, "BAD_ARGUMENTS");
  });
});

test("the step bound and the byte bounds stop a plan with what was read so far", async (t) => {
  await t.test("step cap", async () => {
    const { runtime, lines } = await harness({ limits: { maxSteps: 2 } });
    const result = await executeDiagnosticPlan(chain(GET_KAFKA, GET_PODS, GET_EVENTS), runtime);
    assert.equal(result.stopReason, "step-cap");
    assert.deepEqual(lines(), [GET_KAFKA, GET_PODS]);
    assert.deepEqual(result.notChecked.map((item) => item.nodeId), ["n3"]);
  });

  await t.test("the default is six steps, whatever the plan holds", async () => {
    const { runtime, lines } = await harness({ limits: { maxSteps: 50 } });
    const result = await executeDiagnosticPlan(chain(...Array.from({ length: 8 }, (_, index) => `${GET_PODS} --chunk-size=${index + 1}`)), runtime);
    assert.equal(result.stopReason, "step-cap");
    assert.equal(lines().length, 6);
    assert.equal(result.notChecked.length, 2);
  });

  await t.test("total byte cap", async () => {
    const { runtime, lines } = await harness({ limits: { maxTotalPublicBytes: 100, maxReceiptBytes: 80 } }, {
      [GET_KAFKA]: { return_code: 0, stdout: "k".repeat(60), stderr: "" },
      [GET_PODS]: { return_code: 0, stdout: "p".repeat(40), stderr: "" },
    });
    const result = await executeDiagnosticPlan(chain(GET_KAFKA, GET_PODS, GET_EVENTS), runtime);
    assert.equal(result.stopReason, "byte-cap");
    assert.deepEqual(lines(), [GET_KAFKA, GET_PODS]);
    const total = result.receipts.reduce((sum, item) => sum + Buffer.byteLength(item.receipt.stdout) + Buffer.byteLength(item.receipt.stderr), 0);
    assert.equal(total, 100);
  });

  await t.test("a receipt over its own bound is cut, and no guard is evaluated on cut output", async () => {
    const { runtime, lines } = await harness({ limits: { maxReceiptBytes: 64 } }, {
      [GET_KAFKA]: { return_code: 0, stdout: "é".repeat(200), stderr: "" },
    });
    const result = await executeDiagnosticPlan(chain(GET_KAFKA, GET_PODS), runtime);
    assert.equal(result.stopReason, "byte-cap");
    assert.deepEqual(lines(), [GET_KAFKA]);
    assert.equal(result.receipts[0].truncated, true);
    assert.equal(Buffer.byteLength(result.receipts[0].receipt.stdout) <= 64, true);
    assert.equal(result.receipts[0].receipt.stdout, "é".repeat(32), "a character is never cut in half");
    assert.match(formatDiagnosticReceipts(result), /output cut at the byte bound/);
  });
});

test("NEEDS_HUMAN and CONTRACT_VIOLATION stop the plan at once, before any guard", async () => {
  const always = { nodes: [
    { id: "pods", after: null, command: GET_PODS },
    { id: "next", after: "pods", command: GET_EVENTS, guard: { stderr_empty: false } },
  ] };
  const forbidden = await harness({}, { [GET_PODS]: { return_code: 1, stdout: "", stderr: "Error from server (Forbidden): pods is forbidden" } });
  const human = await executeDiagnosticPlan(always, forbidden.runtime);
  assert.equal(human.stopReason, "failure");
  assert.equal(human.failureClass, "NEEDS_HUMAN");
  assert.deepEqual(forbidden.lines(), [GET_PODS], "the guard would have held, and the successor still did not run");
  assert.equal(human.receipts[0].failureClass, "NEEDS_HUMAN");
  assert.match(formatDiagnosticReceipts(human), /Failure class: NEEDS_HUMAN\./);
  assert.deepEqual(human.notChecked.map((item) => item.nodeId), ["next"]);

  const unknown = await harness({}, { [GET_PODS]: { return_code: 2, stdout: "", stderr: "something odd" } });
  assert.equal((await executeDiagnosticPlan(always, unknown.runtime)).failureClass, "NEEDS_HUMAN");

  const broken = await harness({}, { [GET_PODS]: Object.assign(new Error("The Kafka list has no status.conditions"), { contract: "kafka-status-conditions" }) });
  const contract = await executeDiagnosticPlan(always, broken.runtime);
  assert.equal(contract.stopReason, "failure");
  assert.equal(contract.failureClass, "CONTRACT_VIOLATION");
  assert.deepEqual(broken.lines(), [GET_PODS]);

  const missing = await harness({}, { [GET_PODS]: { return_code: -1, stdout: "", stderr: "spawn kubectl ENOENT", errorCode: "ENOENT" } });
  assert.equal((await executeDiagnosticPlan(always, missing.runtime)).failureClass, "NEEDS_HUMAN");
});

test("receipts are scrubbed before they are stored, compared, shown or hashed, and each step leaves a certified substitution record", async () => {
  // Synthetic values, put together at run time so no credential shape is written in this file.
  const github = `${"gh"}${"p"}_${"A".repeat(36)}`;
  const aws = `${"AK"}${"IA"}${"B".repeat(16)}`;
  const apiKey = `${"sk"}-${"ant"}-${"c".repeat(24)}`;
  const password = ["hunter", "two", "synthetic", "value"].join("-");
  const leaky = {
    return_code: 0,
    stdout: `NAME READY\nlab-broker-0 1/1\nGITHUB ${github}\nkey ${aws}\npassword=${password}\n`,
    stderr: `warning: ${apiKey} was printed\n`,
  };
  const secrets = [github, aws, apiKey, password];
  const { runtime, auditDir, lines } = await harness({ planSource: "model", source: "pi" }, { [GET_PODS]: leaky });
  const plan = { nodes: [
    { id: "pods", after: null, command: GET_PODS },
    { id: "events", after: "pods", command: GET_EVENTS, guard: { return_code: 0, stdout_contains: "lab-broker-0", stderr_empty: false } },
    { id: "never", after: "pods", command: GET_KAFKA, guard: { stdout_contains: password } },
  ] };
  const result = await executeDiagnosticPlan(plan, runtime);
  assert.equal(result.stopReason, "completed", "a guard on the secret itself cannot hold: the receipt it reads is scrubbed");
  assert.deepEqual(lines(), [GET_PODS, GET_EVENTS]);

  const text = formatDiagnosticReceipts(result);
  const returned = JSON.stringify(result);
  for (const secret of secrets) {
    assert.equal(text.includes(secret), false);
    assert.equal(returned.includes(secret), false);
  }
  assert.match(text, /\[redacted\]/);
  assert.match(text, /lab-broker-0 1\/1/);
  assert.equal(result.receipts[0].receiptHash, receiptHash(result.receipts[0].receipt));
  assert.notEqual(result.receipts[0].receiptHash, receiptHash(leaky), "the hash is of the scrubbed receipt");

  const files = await readdir(auditDir);
  assert.equal(files.filter((name) => SUBSTITUTIONS.test(name)).length, 1);
  assert.equal(files.filter((name) => MONTH.test(name)).length, 1);
  const raw = await readFile(path.join(auditDir, files.find((name) => SUBSTITUTIONS.test(name))), "utf8");
  for (const secret of secrets) assert.equal(raw.includes(secret), false);
  assert.equal(raw.includes("lab-broker-0 1/1"), false, "a record holds the receipt's hash, not its text");
  if (process.platform !== "win32") {
    assert.equal((await stat(auditDir)).mode & 0o777, 0o700);
    assert.equal((await stat(path.join(auditDir, files.find((name) => SUBSTITUTIONS.test(name))))).mode & 0o777, 0o600);
  }

  const records = await jsonLines(auditDir, SUBSTITUTIONS);
  assert.equal(records.length, 2);
  const [first, second] = records;
  assert.deepEqual(Object.keys(second), [
    "schema", "timestamp", "correlation_id", "plan_hash", "plan_source", "node_id", "step_index",
    "predecessor_node_id", "predecessor_receipt_hash", "omitted_callback_id", "request_kind", "request_hash",
    "literal_arguments", "receipt_hash", "guard", "guard_matched", "gate", "verifier", "ontology",
    "verifier_commit", "service", "evidence_label",
  ]);
  assert.equal(first.schema, SUBSTITUTION_SCHEMA);
  assert.equal(SUBSTITUTION_SCHEMA, "certified-native-substitution/v1");
  assert.equal(first.plan_hash, result.planHash);
  assert.equal(first.plan_source, "model");
  assert.equal(first.correlation_id, result.correlationId);
  assert.equal(first.node_id, "pods");
  assert.equal(first.step_index, 0);
  assert.equal(first.predecessor_node_id, null);
  assert.equal(first.predecessor_receipt_hash, null);
  assert.equal(first.omitted_callback_id, null, "the root replaces no callback");
  assert.equal(first.guard, null);
  assert.equal(first.guard_matched, null);
  assert.equal(first.receipt_hash, result.receipts[0].receiptHash);
  assert.deepEqual(first.literal_arguments, { command: GET_PODS, argv: GET_PODS.split(" ") });
  assert.equal(first.evidence_label, "Observed");

  assert.equal(second.node_id, "events");
  assert.equal(second.step_index, 1);
  assert.equal(second.predecessor_node_id, "pods");
  assert.equal(second.predecessor_receipt_hash, first.receipt_hash);
  assert.match(second.omitted_callback_id, /^cb_[0-9a-f]{16}$/);
  assert.equal(second.request_kind, "command");
  assert.match(second.request_hash, /^sha256:[0-9a-f]{64}$/);
  assert.match(second.receipt_hash, /^sha256:[0-9a-f]{64}$/);
  assert.deepEqual(second.guard, { return_code: 0, stdout_contains: "lab-broker-0", stderr_empty: false });
  assert.equal(second.guard_matched, true);
  assert.deepEqual(second.gate, { action: "allow", action_class: "read", trust: null, ownership: null });
  assert.deepEqual(second.verifier, { called: true, reviewed: true, verdict: "pass", codes: [], rules: [] });
  assert.deepEqual(Object.keys(second.ontology), ["version", "git_commit", "bundle_digest"]);
  assert.match(second.verifier_commit, /^[0-9a-f]{40}$/);
  assert.deepEqual(Object.keys(second.service), ["pin_status", "release_tag", "stale"]);
  assert.equal(Number.isNaN(Date.parse(second.timestamp)), false);

  // The ordinary audit log keeps its own closed record for every step: 21 keys, hash only.
  const audit = await jsonLines(auditDir, MONTH);
  assert.equal(audit.length, 2);
  for (const line of audit) {
    assert.equal(Object.keys(line).length, 21);
    assert.equal(line.event, "gate");
    assert.equal(line.source, "pi");
    assert.equal(line.final_verdict, "allow");
    assert.equal(line.gate.action_class, "read");
    assert.equal(line.verifier.verdict, "pass");
    assert.equal(line.correlation_id, result.correlationId);
  }
  assert.equal(audit[1].request_hash, second.request_hash);
});

test("a token in an argument that ran is scrubbed in its record, and a record the scrubber would change is withheld", async () => {
  const github = `${"gh"}${"p"}_${"Z".repeat(36)}`;
  // The gate reads this as a plain label selector, so the step runs. The record must still not hold the value.
  const labelled = `kubectl --context kind-lab -n kafka get pods -l owner=${github}`;
  const LIST = "mcp__schema_registry_lab__list_subjects";
  const { runtime, auditDir, lines } = await harness({ runTool: async () => "orders-value" });
  const result = await executeDiagnosticPlan({ nodes: [
    { id: "pods", after: null, command: labelled },
    { id: "subjects", after: "pods", tool: { name: LIST, arguments: { prefix: github } }, guard: { return_code: 0 } },
  ] }, runtime);
  assert.equal(result.stopReason, "completed");
  assert.deepEqual(lines(), [labelled], "the command ran as written");
  const names = (await readdir(auditDir)).filter((name) => SUBSTITUTIONS.test(name));
  const raw = await readFile(path.join(auditDir, names[0]), "utf8");
  assert.equal(raw.includes(github), false);
  const records = await jsonLines(auditDir, SUBSTITUTIONS);
  assert.equal(records.length, 2);
  assert.equal(records[0].literal_arguments.command, "kubectl --context kind-lab -n kafka get pods -l owner=[redacted]");
  assert.equal(records[0].literal_arguments.argv.at(-1), "owner=[redacted]");
  assert.deepEqual(records[1].literal_arguments, { tool: LIST, arguments: { prefix: "[redacted]" } });
  assert.equal(JSON.stringify(result).includes(github), false);
  assert.equal(formatDiagnosticReceipts(result).includes(github), false);
  assert.match(formatDiagnosticReceipts(result), /owner=\[redacted\]/);

  // A record that still holds something the scrubber would change is not written as it is.
  const dir = path.join(await freshDir("withheld"), "audit");
  const record = {
    schema: SUBSTITUTION_SCHEMA,
    timestamp: "2026-12-02T00:00:00.000Z",
    correlation_id: "cor_0123456789abcdef",
    plan_hash: `sha256:${"a".repeat(64)}`,
    plan_source: "model",
    node_id: "pods",
    step_index: 0,
    request_hash: `sha256:${"b".repeat(64)}`,
    literal_arguments: { command: `kubectl get pods -l owner=${github}` },
    receipt_hash: `sha256:${"c".repeat(64)}`,
    evidence_label: "Observed",
  };
  const written = await recordSubstitution(dir, record, NOW);
  assert.equal(written.ok, true);
  assert.deepEqual(written.record.withheld, ["record"]);
  const [line] = await jsonLines(dir, SUBSTITUTIONS);
  assert.deepEqual(Object.keys(line), ["schema", "timestamp", "correlation_id", "plan_hash", "node_id", "step_index", "request_hash", "receipt_hash", "evidence_label", "withheld"]);
  assert.equal((await readdir(dir))[0], "substitutions-2026-12.jsonl");
  assert.equal(JSON.stringify(line).includes(github), false);
  const long = await recordSubstitution(dir, { ...record, literal_arguments: { command: "x".repeat(20000) } }, NOW);
  assert.deepEqual(long.record.withheld, ["record"]);
  // A writer that fails, or never returns, is ok: false and nothing is thrown.
  assert.equal((await recordSubstitution(dir, { ...record, literal_arguments: {} }, NOW, { write: async () => { throw new Error("disk"); } })).ok, false);
  assert.equal((await recordSubstitution(dir, { ...record, literal_arguments: {} }, NOW, { write: () => new Promise(() => {}), timeoutMs: 20 })).ok, false);
  assert.equal((await recordSubstitution("", { ...record, literal_arguments: {} }, NOW)).ok, false);
});

test("a sandbox workdir keeps both audit files inside it, and the child gets the sandbox variables", async () => {
  const workdir = await freshDir("sandbox");
  const elsewhere = await freshDir("root");
  const env = { KAFKA_SRE_SANDBOX: "1", KAFKA_SRE_SANDBOX_WORKDIR: workdir, KAFKA_SRE_SANDBOX_CONFIG: path.join(workdir, "config", "clusters.json"), PATH: "/usr/bin" };
  const inside = path.join(workdir, "outbox", "audit");
  assert.equal(substitutionAuditDir({ env, root: elsewhere }), inside);
  assert.equal(substitutionAuditDir({ env, root: elsewhere, auditDir: path.join(elsewhere, "audit") }), inside, "a folder outside the workdir is not used");
  assert.equal(substitutionAuditDir({ env: { ...env, KAFKA_SRE_AUDIT: path.join(elsewhere, "audit") }, root: elsewhere }), inside);
  assert.equal(substitutionAuditDir({ env: { ...env, KAFKA_SRE_AUDIT: path.join(workdir, "mine") } }), path.join(workdir, "mine"), "a folder inside it is kept");
  assert.equal(substitutionAuditDir({ env: {}, root: elsewhere }), path.join(elsewhere, "outbox", "audit"));
  assert.equal(substitutionAuditDir({ env: { KAFKA_SRE_AUDIT: path.join(elsewhere, "a") }, root: elsewhere }), path.join(elsewhere, "a"));
  assert.equal(substitutionAuditDir({ env: {}, outboxDir: path.join(elsewhere, "out") }), path.join(elsewhere, "out", "audit"));

  const { runtime, calls } = await harness({ env, root: elsewhere, auditDir: undefined });
  const result = await executeDiagnosticPlan(chain(GET_PODS, GET_EVENTS), runtime);
  assert.equal(result.stopReason, "completed");
  assert.equal(result.audit.dir, inside);
  assert.equal(result.audit.failed, 0);
  assert.equal(result.audit.written, 4);
  assert.equal((await jsonLines(inside, SUBSTITUTIONS)).length, 2);
  assert.equal((await jsonLines(inside, MONTH)).length, 2);
  assert.deepEqual(await readdir(elsewhere), [], "nothing was written under the harness root");
  for (const call of calls) {
    assert.equal(call.options.env.KAFKA_SRE_SANDBOX, "1");
    assert.equal(call.options.env.KAFKA_SRE_SANDBOX_WORKDIR, workdir);
    assert.equal(call.options.env.KAFKA_SRE_SANDBOX_CONFIG, env.KAFKA_SRE_SANDBOX_CONFIG);
    assert.equal(call.options.cwd, workdir);
  }
});

test("an audit folder that cannot be written changes nothing about the plan", async () => {
  const dir = await freshDir("blocked");
  const file = path.join(dir, "not-a-folder");
  await writeFile(file, "x", "utf8");
  const { runtime, lines } = await harness({ auditDir: path.join(file, "audit") });
  const result = await executeDiagnosticPlan(chain(GET_PODS, GET_EVENTS), runtime);
  assert.equal(result.stopReason, "completed");
  assert.equal(result.ok, true);
  assert.deepEqual(lines(), [GET_PODS, GET_EVENTS]);
  assert.equal(result.audit.written, 0);
  assert.equal(result.audit.failed, 4);
  assert.equal(await readFile(file, "utf8"), "x");

  // A write that never returns is bounded, and a refusal is still a refusal.
  const hung = await harness({ auditDir: path.join(file, "audit") });
  const refused = await executeDiagnosticPlan(chain("kubectl --context prod -n kafka delete pod x"), hung.runtime);
  assert.equal(refused.stopReason, "safety-abort");
  assert.deepEqual(hung.lines(), []);
});

// ---- the Pi extension -------------------------------------------------------------------------------

function piHarness(options = {}) {
  const handlers = {};
  const sent = [];
  const ran = [];
  const pi = {
    on(name, fn) { handlers[name] = fn; },
    sendUserMessage(text, how) { sent.push({ text, how }); },
  };
  return { handlers, sent, ran, pi, options: {
    now: NOW,
    verifyExecution: PASS,
    reviewText: async () => null,
    runDiagnosticCommand: async (argv) => {
      ran.push(argv.join(" "));
      return { return_code: 0, stdout: `ok ${ran.length}\n`, stderr: "" };
    },
    ...options,
  } };
}

async function loadPi(options = {}) {
  const made = piHarness(options);
  const memoryDir = path.join(await freshDir("pi-memory"), "memory");
  const auditDir = path.join(await freshDir("pi-audit"), "audit");
  writeGate(made.pi, { memoryDir, auditDir, ...made.options });
  return { ...made, auditDir };
}

const assistant = (text) => ({ message: { role: "assistant", content: [{ type: "text", text }] } });
const user = (text) => ({ message: { role: "user", content: text } });
const planReply = (plan) => `I will read the cluster first.\n<DIAGNOSTIC_PLAN>\n${JSON.stringify(plan)}\n</DIAGNOSTIC_PLAN>`;
const shownText = (result) => result.message.content.map((part) => part.text).join("\n");

test("the Pi extension runs a model-written plan natively only when it is turned on", async (t) => {
  const savedConfig = process.env.KAFKA_SRE_CONFIG;
  const savedSwitch = process.env.KAFKA_SRE_PI_DIAGNOSTIC_PLAN;
  process.env.KAFKA_SRE_CONFIG = path.join(await freshDir("pi-config"), "missing.json");
  delete process.env.KAFKA_SRE_PI_DIAGNOSTIC_PLAN;
  const plan = chain("kubectl get kafka -n kafka", "kubectl get pods -n kafka", "kubectl get events -n kafka");
  try {
    await t.test("off by default: the block is text, nothing runs and nothing is sent", async () => {
      const { handlers, sent, ran, auditDir } = await loadPi();
      const result = await handlers.message_end(assistant(planReply(plan)));
      assert.equal(result, undefined);
      assert.deepEqual(ran, []);
      assert.deepEqual(sent, []);
      assert.deepEqual(await jsonLines(auditDir, SUBSTITUTIONS), []);
    });

    await t.test("on: every step runs without a model turn in between, and one follow-up carries the receipts", async () => {
      const { handlers, sent, ran, auditDir } = await loadPi({ enableDiagnosticPlan: true });
      await handlers.message_end(user("why is lab not ready"));
      const result = await handlers.message_end(assistant(planReply(plan)));
      assert.deepEqual(ran, ["kubectl get kafka -n kafka", "kubectl get pods -n kafka", "kubectl get events -n kafka"]);
      assert.equal(sent.length, 1);
      assert.deepEqual(sent[0].how, { deliverAs: "followUp" });
      assert.match(sent[0].text, /3 read-only steps run, 2 without a model round-trip\. Stopped: completed\./);
      assert.match(sent[0].text, /\nObserved\n/);
      assert.match(sent[0].text, /ok 3/);
      assert.match(sent[0].text, /\nNot checked\n/);
      assert.match(shownText(result), /I will read the cluster first\./);
      assert.match(shownText(result), /Kafka SRE diagnostic plan: 3 read-only steps run, stopped: completed\. The receipts were sent to the model as a follow-up\./);
      const records = await jsonLines(auditDir, SUBSTITUTIONS);
      assert.equal(records.length, 3);
      assert.equal(records.every((record) => record.plan_source === "model"), true);
      const audit = await jsonLines(auditDir, MONTH);
      assert.equal(audit.length, 3);
      assert.equal(audit.every((line) => line.source === "pi"), true);

      // The echo of the follow-up is ours: it does not start a new operator prompt,
      // so the same plan again is not run again.
      assert.equal(await handlers.message_end(user(sent[0].text)), undefined);
      const repeated = await handlers.message_end(assistant(planReply(plan)));
      assert.equal(ran.length, 3);
      assert.equal(sent.length, 1);
      assert.match(shownText(repeated), /Not checked\. This plan already ran for this operator prompt\. No command was run\./);

      // At most two plans for one operator prompt.
      await handlers.message_end(assistant(planReply(chain("kubectl get pvc -n kafka"))));
      assert.equal(ran.length, 4);
      const third = await handlers.message_end(assistant(planReply(chain("kubectl get kafkatopics -n kafka"))));
      assert.equal(ran.length, 4);
      assert.match(shownText(third), /At most 2 diagnostic plans run for one operator prompt\. No command was run\./);

      // A new operator prompt starts again.
      await handlers.message_end(user("and now?"));
      await handlers.message_end(assistant(planReply(plan)));
      assert.equal(ran.length, 7);
    });

    await t.test("on through the environment variable", async () => {
      process.env.KAFKA_SRE_PI_DIAGNOSTIC_PLAN = "1";
      try {
        const { handlers, sent, ran } = await loadPi();
        await handlers.message_end(assistant(planReply(chain("kubectl get pods -n kafka"))));
        assert.deepEqual(ran, ["kubectl get pods -n kafka"]);
        assert.equal(sent.length, 1);
      } finally {
        delete process.env.KAFKA_SRE_PI_DIAGNOSTIC_PLAN;
      }
      process.env.KAFKA_SRE_PI_DIAGNOSTIC_PLAN = "true";
      try {
        const { handlers, ran } = await loadPi();
        await handlers.message_end(assistant(planReply(chain("kubectl get pods -n kafka"))));
        assert.deepEqual(ran, [], "only the value 1 turns it on");
      } finally {
        delete process.env.KAFKA_SRE_PI_DIAGNOSTIC_PLAN;
      }
    });

    await t.test("a plan that breaks the contract is quarantined with a note, and nothing runs or is sent", async () => {
      const { handlers, sent, ran } = await loadPi({ enableDiagnosticPlan: true });
      const cyclic = { nodes: [
        { id: "r", after: null, command: "kubectl get pods" },
        { id: "a", after: "b", command: "kubectl get pods", guard: { return_code: 0 } },
        { id: "b", after: "a", command: "kubectl get pods", guard: { return_code: 0 } },
      ] };
      for (const [reply, code] of [
        [planReply(cyclic), "cycle"],
        [planReply({ nodes: [{ id: "r", after: null, command: "kubectl describe pod ${POD}" }] }), "template-injection"],
        [`${planReply(plan)}\n${planReply(plan)}`, "multiple-blocks"],
        ["<DIAGNOSTIC_PLAN>{ not json</DIAGNOSTIC_PLAN>", "malformed-json"],
      ]) {
        const result = await handlers.message_end(assistant(reply));
        assert.match(shownText(result), new RegExp(`Kafka SRE diagnostic plan: Not checked\\. CONTRACT_VIOLATION \\(${code}\\): .* No command was run\\.`));
      }
      assert.deepEqual(ran, []);
      assert.deepEqual(sent, []);
    });

    await t.test("a write inside a plan is refused by the same gate, and the follow-up says what was not run", async () => {
      const { handlers, sent, ran } = await loadPi({ enableDiagnosticPlan: true });
      const result = await handlers.message_end(assistant(planReply(chain("kubectl get pods -n kafka", "kubectl delete pod lab-broker-0 -n kafka", "kubectl get events -n kafka"))));
      assert.deepEqual(ran, ["kubectl get pods -n kafka"]);
      assert.equal(sent.length, 1);
      assert.match(sent[0].text, /Stopped: safety-abort\./);
      assert.match(sent[0].text, /\nNot checked\n- Node n2: Not run\. The write gate answered deny \(destructive\)/);
      assert.match(shownText(result), /1 read-only step run, stopped: safety-abort\./);
    });

    await t.test("a verifier that does not pass stops a plan in Pi too", async () => {
      const { handlers, sent, ran } = await loadPi({ enableDiagnosticPlan: true, verifyExecution: async () => ({ checked: false, execute: true }) });
      await handlers.message_end(assistant(planReply(plan)));
      assert.deepEqual(ran, []);
      assert.match(sent[0].text, /Stopped: verifier-abort\./);
    });

    await t.test("with the real review and the real verifier check, a plain plan reply runs and is not quarantined", async () => {
      const fixture = await startFixture({ kind: "pass" });
      try {
        const { handlers, sent, ran } = await loadPi({ enableDiagnosticPlan: true, reviewText: undefined, verifyExecution: undefined, verifierUrl: fixture.url });
        const result = await handlers.message_end(assistant(planReply(plan)));
        assert.deepEqual(ran, ["kubectl get kafka -n kafka", "kubectl get pods -n kafka", "kubectl get events -n kafka"]);
        assert.equal(sent.length, 1, "one follow-up, and it is the receipts");
        assert.match(sent[0].text, /Stopped: completed\./);
        const shown = shownText(result);
        assert.equal(/Unverified|quarantine|repair attempt/i.test(shown), false, shown);
        assert.match(shown, /I will read the cluster first\./);
        assert.match(shown, /3 read-only steps run, stopped: completed\./);
        assert.ok(fixture.requests.length >= 3, "the verifier was asked about each command");
      } finally {
        await fixture.close();
      }
    });

    await t.test("a reply the verifier wants repaired gets the repair follow-up only, and its plan does not run", async () => {
      const code = "ksre:violation-category/invented-config-key";
      const rule = "verifier:rule/invented-config-key";
      const fixture = await startFixture({
        kind: "scripted",
        verdict: "repair",
        claim: "cited",
        violations: [{ code, category: code, rule, message: "The verifier found a problem." }],
        findings: [{ subject: "retention.bogus.ms", name: "retention.bogus.ms", code, rule, pinned_version: "0.3.0", alternative: "retention.ms", redirect_target: null, explanation: "retention.bogus.ms is not a Kafka config key." }],
      });
      try {
        const { handlers, sent, ran } = await loadPi({ enableDiagnosticPlan: true, reviewText: undefined, verifyExecution: undefined, verifierUrl: fixture.url });
        const reply = `Try this setting.\n\n\`\`\`properties\nretention.bogus.ms=1\n\`\`\`\n\n${planReply(plan)}`;
        const result = await handlers.message_end(assistant(reply));
        assert.deepEqual(ran, []);
        assert.equal(sent.length, 1);
        assert.match(sent[0].text, /repair attempt 1 of 1/);
        assert.equal(sent[0].text.includes("\nObserved\n"), false);
        assert.match(shownText(result), /Kafka SRE diagnostic plan: Not checked\. The verifier asked for a repair of this reply first\. No command was run\./);
      } finally {
        await fixture.close();
      }
    });

    await t.test("with no way to send a follow-up, the receipts are shown under the reply", async () => {
      const made = piHarness({ enableDiagnosticPlan: true });
      delete made.pi.sendUserMessage;
      writeGate(made.pi, { memoryDir: path.join(await freshDir("pi-memory"), "memory"), auditDir: path.join(await freshDir("pi-audit"), "audit"), ...made.options });
      const result = await made.handlers.message_end(assistant(planReply(chain("kubectl get pods -n kafka"))));
      assert.deepEqual(made.ran, ["kubectl get pods -n kafka"]);
      assert.match(shownText(result), /\nObserved\n- Step 1, node n1: kubectl get pods -n kafka/);
    });

    await t.test("an environments file that cannot be read stops the plan before anything runs", async () => {
      const file = path.join(await freshDir("pi-config"), "clusters.json");
      await writeFile(file, "{ not json", "utf8");
      const before = process.env.KAFKA_SRE_CONFIG;
      process.env.KAFKA_SRE_CONFIG = file;
      try {
        const { handlers, sent, ran } = await loadPi({ enableDiagnosticPlan: true });
        const result = await handlers.message_end(assistant(planReply(plan)));
        assert.deepEqual(ran, []);
        assert.deepEqual(sent, []);
        assert.match(shownText(result), /Kafka SRE diagnostic plan: Not checked\./);
      } finally {
        process.env.KAFKA_SRE_CONFIG = before;
      }
    });
  } finally {
    if (savedConfig === undefined) delete process.env.KAFKA_SRE_CONFIG;
    else process.env.KAFKA_SRE_CONFIG = savedConfig;
    if (savedSwitch === undefined) delete process.env.KAFKA_SRE_PI_DIAGNOSTIC_PLAN;
    else process.env.KAFKA_SRE_PI_DIAGNOSTIC_PLAN = savedSwitch;
  }
});
