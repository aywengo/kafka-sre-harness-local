// All nine ontology collectors and all five causal symptoms, offline. Nothing
// here reads a cluster or asks a model: kubectl is a fake first on PATH that
// answers with recorded Strimzi, Argo CD, cert-manager and metrics fixtures,
// the Schema Registry is an HTTP server of this process on loopback, and the
// verifier is the real pinned service on loopback. A service that does not
// start fails the file. Nothing here skips.

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { chmod, mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import http from "node:http";
import { tmpdir } from "node:os";
import path from "node:path";
import test, { after, before, describe } from "node:test";
import { fileURLToPath } from "node:url";
import { diagnoseArgs, observedCollectors, readDiagnoseEvidence, runDiagnose } from "../src/diagnose.mjs";
import {
  COLLECTOR_PARAMETERS,
  ONTOLOGY_COLLECTOR_COMMANDS,
  SCHEMA_COMPATIBILITY_TOOL,
  buildOntologyDiagnosticPlan,
  collectorAction,
  environmentScope,
  receiptHash,
  validateCollectorParams,
  validateDiagnosticPlan,
  verifyCollectorReceipt,
} from "../src/diagnostic-plan.mjs";
import { enforceShell, enforceTool, listEnvironments } from "../src/environments.mjs";
import { COMPATIBILITY_LEVELS, probeSubjectCompatibility } from "../src/registry.mjs";
import { scrubText } from "../src/scrub.mjs";
import { canonicalJson } from "../src/verifier.mjs";
import { verifyGatedCommand } from "../src/verifier-execution.mjs";
import { startPinnedVerifier } from "./pinned-verifier.mjs";
import { planScript, startFixture } from "./verifier-fixture.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const FIXTURES = path.join(root, "tests", "fixtures", "collectors-wave3");
const DASH = "—";

const BROKER = "ksre:collector/inspect-broker-health";
const STORAGE = "ksre:collector/inspect-storage-status";
const OWNERSHIP = "ksre:collector/inspect-resource-ownership";
const ISR = "ksre:collector/inspect-isr-status";
const TLS = "ksre:collector/inspect-tls-cert-metadata";
const ARGOCD = "ksre:collector/inspect-argocd-sync-drift";
const CFS = "ksre:collector/inspect-cfs-cpu-throttling";
const GROUP = "ksre:collector/inspect-consumer-group-state";
const SCHEMA = "ksre:collector/inspect-schema-compatibility";
const ALL = [BROKER, STORAGE, OWNERSHIP, ISR, TLS, ARGOCD, CFS, GROUP, SCHEMA];
// The three the harness read before, and the six it reads now.
const OLDER = [BROKER, STORAGE, OWNERSHIP];
const NEWER = [ISR, TLS, ARGOCD, CFS, GROUP, SCHEMA];

const URP = "ksre:symptom/urp-spike";
const LAG = "ksre:symptom/consumer-lag-spike";
const HANDSHAKE = "ksre:symptom/tls-handshake-failure";
const CRASHLOOP = "ksre:symptom/broker-crashloop";
const SERIALIZATION = "ksre:symptom/producer-serialization-error";

const BASE = "kubectl --context ctx-wave3-lab -n kafka";
const REMOTE_REGISTRY = "http://registry.example.invalid:8081";

// The recorded reads, as text. Each is what one read of a lab cluster returned.
const recorded = {};
for (const name of ["kafkatopics.json", "kafkaconsumergroups.json", "certificates.json", "applications.json", "pods-cfs.json", "pods-cpu-only.json", "podmetrics.json", "top-pod.txt", "pods-wide.txt", "pvc.txt"]) {
  recorded[name] = await readFile(path.join(FIXTURES, name), "utf8");
}
const registryFixture = JSON.parse(await readFile(path.join(FIXTURES, "schema-registry.json"), "utf8"));
const KAFKA_CR = JSON.stringify({
  apiVersion: "kafka.strimzi.io/v1beta2",
  kind: "Kafka",
  metadata: { name: "lab", namespace: "kafka", annotations: { "argocd.argoproj.io/tracking-id": "lab-kafka:kafka.strimzi.io/Kafka:kafka/lab" } },
  spec: { kafka: { replicas: 3 } },
  status: { conditions: [{ type: "Ready", status: "True" }] },
});

// Which recorded read answers a kubectl line. pods has two readers: the wide
// table for broker health and the JSON for CFS throttling.
function resourceOf(line) {
  const padded = ` ${line} `;
  if (padded.includes(" get kafkatopics ")) return "kafkatopics";
  if (padded.includes(" get kafkaconsumergroups ")) return "kafkaconsumergroups";
  if (padded.includes(" get certificates ")) return "certificates";
  if (padded.includes(" get applications.argoproj.io ")) return "applications";
  if (padded.includes(" get pvc ")) return "pvc";
  if (padded.includes(" get kafka ")) return "kafka";
  if (padded.includes(" get pods ")) return line.includes("broker-role=true") ? "pods-cfs" : "pods-wide";
  return "";
}

const GOOD_READS = Object.freeze({
  kafkatopics: recorded["kafkatopics.json"],
  kafkaconsumergroups: recorded["kafkaconsumergroups.json"],
  certificates: recorded["certificates.json"],
  applications: recorded["applications.json"],
  "pods-cfs": recorded["pods-cfs.json"],
  "pods-wide": recorded["pods-wide.txt"],
  pvc: recorded["pvc.txt"],
  kafka: KAFKA_CR,
});

const FAKE_KUBECTL = `#!/bin/sh
printf '%s\\n' "$(basename "$0") $*" >> "$WAVE3_CALLS"
f=""
case " $* " in
  *" get kafkatopics "*) f=kafkatopics ;;
  *" get kafkaconsumergroups "*) f=kafkaconsumergroups ;;
  *" get certificates "*) f=certificates ;;
  *" get applications.argoproj.io "*) f=applications ;;
  *" get pvc "*) f=pvc ;;
  *" get kafka "*) f=kafka ;;
  *" get pods "*)
    case " $* " in
      *"broker-role=true"*) f=pods-cfs ;;
      *) f=pods-wide ;;
    esac
    ;;
esac
if [ -n "$f" ] && [ -f "$WAVE3_READS/$f" ]; then
  cat "$WAVE3_READS/$f"
  exit 0
fi
printf '%s\\n' '{"apiVersion":"v1","kind":"List","items":[]}'
`;

// Every kubectl line and every registry request of the whole file, for the last test.
const ALL_KUBECTL = [];
const REGISTRY_REQUESTS = [];

let service;
let registry;
let registryUrl = "";
// How the loopback registry answers /subjects/<subject>/versions: "list", "empty" or "missing".
let versionsMode = "list";
let ctx;
let CONFIG;
let LAB;
let BARE;

function startRegistry() {
  const server = http.createServer((request, response) => {
    REGISTRY_REQUESTS.push({ method: request.method, url: request.url });
    const send = (status, body) => {
      response.writeHead(status, { "content-type": "application/vnd.schemaregistry.v1+json" });
      response.end(JSON.stringify(body));
    };
    const config = /^\/config\/([^/]+)$/.exec(request.url);
    const versions = /^\/subjects\/([^/]+)\/versions$/.exec(request.url);
    if (request.method !== "GET") return send(405, { error_code: 405 });
    if (request.url === "/config") return send(200, registryFixture.globalConfig);
    if (config) {
      const found = registryFixture.subjectConfig[decodeURIComponent(config[1])];
      return found ? send(200, found) : send(404, { error_code: 40401 });
    }
    if (versions) {
      const found = registryFixture.versions[decodeURIComponent(versions[1])];
      if (versionsMode === "missing" || !found) return send(404, { error_code: 40401 });
      return send(200, versionsMode === "empty" ? [] : found);
    }
    return send(404, { error_code: 404 });
  });
  return new Promise((resolve) => {
    server.listen(0, "127.0.0.1", () => resolve(server));
  });
}

async function stage(reads = GOOD_READS) {
  await rm(ctx.reads, { recursive: true, force: true });
  await mkdir(ctx.reads);
  for (const [name, text] of Object.entries(reads)) await writeFile(path.join(ctx.reads, name), text);
}

// One suite, so the verifier and the registry are started once for these tests
// and stopped after the last of them, also when tests/index.js runs this file
// beside the others. The tests run in order: the last one reads what the
// others ran.
describe("the nine collectors and the five symptoms against the pinned verifier", () => {

before(async () => {
  service = await startPinnedVerifier();
  registry = await startRegistry();
  registryUrl = `http://127.0.0.1:${registry.address().port}`;
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-wave3-"));
  const bin = path.join(dir, "bin");
  await mkdir(bin);
  for (const name of ["kubectl", "oc", "helm"]) {
    await writeFile(path.join(bin, name), FAKE_KUBECTL);
    await chmod(path.join(bin, name), 0o755);
  }
  // The CLI's gate reads the real clock, so the ownership evidence is dated today.
  const today = new Date().toISOString().slice(0, 10);
  CONFIG = { environments: [
    { name: "lab", trust: "ask", kubeContext: "ctx-wave3-lab", namespace: "kafka", kafka: "lab", schemaRegistryUrl: registryUrl, ownership: { verifiedAt: today, gitopsManaged: false } },
    { name: "bare", trust: "read-only", kubeContext: "ctx-wave3-bare", namespace: "kafka" },
    { name: "remote", trust: "read-only", kubeContext: "ctx-wave3-remote", namespace: "kafka", kafka: "lab", schemaRegistryUrl: REMOTE_REGISTRY },
  ] };
  [LAB, BARE] = listEnvironments(CONFIG);
  ctx = {
    dir,
    bin,
    reads: path.join(dir, "reads"),
    config: path.join(dir, "clusters.json"),
    evalConfig: path.join(dir, "option-eval.json"),
    calls: path.join(dir, "calls.log"),
    memory: path.join(dir, "memory"),
    outbox: path.join(dir, "outbox"),
    audit: path.join(dir, "audit"),
    lock: path.join(dir, "state", "loop.lock"),
    runbooks: path.join(dir, "runbooks"),
  };
  await mkdir(ctx.runbooks);
  await writeFile(ctx.config, JSON.stringify(CONFIG));
  await writeFile(ctx.evalConfig, JSON.stringify({ enabled: true, backend: "deterministic" }));
  await writeFile(ctx.calls, "");
  await stage();
}, { timeout: 400000 });

after(async () => {
  service?.stop();
  await new Promise((resolve) => {
    if (registry) registry.close(() => resolve());
    else resolve();
  });
});

function envFor(extra = {}) {
  const env = { ...process.env };
  for (const name of Object.keys(env)) {
    if (name.startsWith("KAFKA_SRE_") || name.startsWith("WAVE3_") || name.startsWith("SLACK_")) delete env[name];
  }
  env.PATH = `${ctx.bin}${path.delimiter}${env.PATH ?? ""}`;
  env.KUBECONFIG = "/dev/null";
  env.WAVE3_CALLS = ctx.calls;
  env.WAVE3_READS = ctx.reads;
  env.KAFKA_SRE_VERIFIER_URL = service.url;
  env.KAFKA_SRE_VERIFIER_TIMEOUT_MS = "20000";
  env.GIT_TERMINAL_PROMPT = "0";
  return { ...env, ...extra };
}

// One command of the CLI, with the fake kubectl first on PATH. Every place it
// writes to is under the test's own folder.
async function harness(args, { env = {}, timeoutMs = 120000 } = {}) {
  await writeFile(ctx.calls, "");
  const child = spawn(process.execPath, ["src/cli.mjs", ...args], { cwd: root, env: envFor(env) });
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
  ALL_KUBECTL.push(...result.calls);
  return result;
}

function places() {
  return ["--config", ctx.config, "--memory", ctx.memory, "--outbox", ctx.outbox, "--audit", ctx.audit, "--lock", ctx.lock];
}

function diagnoseCli(args, options) {
  return harness(["diagnose", ...args, "--json", ...places(), "--dir", ctx.runbooks], options);
}

let fileCount = 0;
async function put(value, name = "file") {
  fileCount += 1;
  const file = path.join(ctx.dir, `${name}-${fileCount}.json`);
  await writeFile(file, typeof value === "string" ? value : JSON.stringify(value));
  return file;
}

function hypothesisOf(markdown) {
  const lines = markdown.split("\n");
  const start = lines.indexOf("## Hypothesis");
  const body = [];
  for (let index = start + 1; start !== -1 && index < lines.length && !lines[index].startsWith("## "); index += 1) body.push(lines[index]);
  return body.join("\n");
}

function abstained(markdown) {
  const text = hypothesisOf(markdown);
  return ALL.filter((check) => text.includes(`Insufficient live evidence ${DASH} run ${check} first`));
}

async function triage(symptom, extra = []) {
  const incident = await put({ source: "local", cluster: "lab", text: "A symptom was reported on lab.", symptom, observed: {} }, "incident");
  return harness(["triage", "--file", incident, "--no-llm", "--cite", "--max-retries", "0", ...places(), ...extra]);
}

const OPTIONS = { question: "What next?", options: [
  { label: "Read the brokers again", command: `${BASE} get pods -l strimzi.io/cluster=lab` },
  { label: "Mark the broker as looked at", command: `${BASE} annotate pod lab-broker-0 example.io/checked=true` },
] };

// asked: other options to score in place of the two of OPTIONS. A request takes five at most.
async function options(symptom, extra = [], asked = null) {
  const file = await put(asked ? { ...OPTIONS, options: asked } : OPTIONS, "options");
  const run = await harness(["options", "--cluster", "lab", "--config", ctx.config, "--option-eval-config", ctx.evalConfig, "--file", file, "--symptom", symptom, "--memory", ctx.memory, "--no-llm", "--json", ...extra]);
  return { run, data: run.code === 0 ? JSON.parse(run.stdout) : null };
}

// runDiagnose in this process. The commands are checked by the real pinned
// verifier and answered from `reads`, by the kubectl resource they name.
// stderrs says what a read wrote to stderr beside its answer, by the same name.
async function inProcess({ cluster = "lab", symptom, flags = {}, reads = GOOD_READS, stderrs = {}, config = CONFIG, verifierUrl, fetchImpl, runTool, env = {} }) {
  let printed = "";
  const calls = [];
  const auditDir = path.join(await mkdtemp(path.join(tmpdir(), "kafka-sre-wave3-audit-")), "audit");
  const run = await runDiagnose({
    args: diagnoseArgs({ cluster, symptom: [symptom], json: true, ...flags }),
    config,
    runbookFolders: [],
    env,
    auditDir,
    verifierOptions: { baseUrl: verifierUrl ?? service.url, timeoutMs: 20000 },
    out: (text) => { printed += text; },
    runCommand: async (argv) => {
      const line = argv.join(" ");
      calls.push(line);
      ALL_KUBECTL.push(line);
      const name = resourceOf(line);
      return { return_code: 0, stdout: Object.hasOwn(reads, name) ? reads[name] : '{"apiVersion":"v1","kind":"List","items":[]}', stderr: Object.hasOwn(stderrs, name) ? stderrs[name] : "" };
    },
    ...(fetchImpl ? { fetchImpl } : {}),
    ...(runTool ? { runTool } : {}),
  });
  return { run, body: JSON.parse(printed), printed, calls };
}

async function evidence(value, cluster = "lab", config = CONFIG) {
  const environment = listEnvironments(config).find((item) => item.name === cluster);
  return (await readDiagnoseEvidence(await put(value, "diagnose"), { cluster, namespace: "kafka", environment })).observedCollectors;
}

// A diagnose file with the output of some receipts replaced, and every hash
// and every link of the chain worked out again, as whoever changed it would.
// An edit is the new stdout, or { stdout, stderr } with either one.
function forged(body, edits) {
  const out = structuredClone(body);
  let previous = null;
  for (const item of out.receipts) {
    if (Object.hasOwn(edits, item.nodeId)) {
      const edit = edits[item.nodeId];
      if (typeof edit === "string") item.receipt.stdout = edit;
      else Object.assign(item.receipt, edit);
    }
    item.receiptHash = receiptHash(item.receipt);
    item.predecessor_receipt_hash = previous;
    previous = item.receiptHash;
  }
  out.observedCollectors = out.mappedCollectors.map((item) => item.collector);
  return out;
}

// A fetch that answers as a Schema Registry does, and keeps what it was asked.
function registryFetch({ versions = [1, 2, 3], level = { compatibilityLevel: "BACKWARD" }, subjectLevel = true, log = [] } = {}) {
  const answer = (status, body) => ({ ok: status >= 200 && status < 300, status, json: async () => body });
  const fetchImpl = async (url, init) => {
    const target = new URL(String(url));
    log.push({ url: target.href, pathname: target.pathname, init });
    if (target.pathname === "/config/orders-value") return subjectLevel ? answer(200, level) : answer(404, { error_code: 40401 });
    if (target.pathname === "/config") return answer(200, { compatibilityLevel: "FULL" });
    if (target.pathname === "/subjects/orders-value/versions") return versions === 404 ? answer(404, { error_code: 40401 }) : answer(200, versions);
    return answer(404, {});
  };
  return { fetchImpl, log };
}

function ok(stdout) {
  return { return_code: 0, stdout, stderr: "" };
}

function edited(text, edit) {
  const value = JSON.parse(text);
  edit(value);
  return JSON.stringify(value);
}

const LAB_SCOPE = () => environmentScope(LAB);
const SCHEMA_PAYLOAD = (overrides = {}) => JSON.stringify({ kind: "SchemaSubjectCompatibility", cluster: "lab", namespace: "kafka", kafka: "lab", subject: "orders-value", compatibilityLevel: "BACKWARD", compatibilityScope: "subject", versionCount: 3, versions: [1, 2, 3], ...overrides });

// ---- 1. the nine collectors -------------------------------------------------------------------------

test("all nine collectors are mapped: eight kubectl gets the gate and the pinned verifier pass, and one registry tool the gate reads as a read", { timeout: 600000 }, async () => {
  assert.deepEqual(Object.keys(ONTOLOGY_COLLECTOR_COMMANDS), ALL);
  assert.equal(Object.isFrozen(ONTOLOGY_COLLECTOR_COMMANDS), true);
  assert.equal(ALL.every((id) => Object.isFrozen(ONTOLOGY_COLLECTOR_COMMANDS[id])), true);
  assert.deepEqual(COLLECTOR_PARAMETERS, ["group_id", "topic", "broker_id", "subject"]);
  assert.deepEqual(ALL.map((id) => [...ONTOLOGY_COLLECTOR_COMMANDS[id].params]), [["broker_id"], [], [], ["topic"], [], [], ["broker_id"], ["group_id"], ["subject"]]);
  assert.deepEqual(ALL.filter((id) => ONTOLOGY_COLLECTOR_COMMANDS[id].requiredParams.length > 0), [GROUP, SCHEMA]);
  assert.deepEqual(ALL.filter((id) => ONTOLOGY_COLLECTOR_COMMANDS[id].kind === "tool"), [SCHEMA]);
  assert.equal(ONTOLOGY_COLLECTOR_COMMANDS[TLS].allows_secrets, false);

  const environments = listEnvironments(CONFIG);
  const paramSets = [
    { group_id: "orders-consumer", subject: "orders-value" },
    { group_id: "Orders.Consumer_v2", subject: "orders-value", topic: "orders.v1", broker_id: 0 },
    { group_id: "orders-consumer", subject: "orders-value", topic: "orders", broker_id: 9999 },
  ];
  const seen = new Set();
  for (const kafka of ["lab", ""]) {
    const scope = environmentScope({ name: "lab", kubeContext: "ctx-wave3-lab", namespace: "kafka", kafka });
    assert.equal(scope.ok, true);
    for (const params of paramSets) {
      for (const id of ALL.filter((item) => item !== SCHEMA)) {
        const command = ONTOLOGY_COLLECTOR_COMMANDS[id].command(scope, params);
        // With no Kafka name only the three older collectors have a read. The newer
        // ones would read every Kafka of the namespace, so they build nothing.
        if (kafka === "" && !OLDER.includes(id)) {
          assert.equal(command, null, id);
          assert.equal(collectorAction(id, scope, params), null, id);
          continue;
        }
        assert.match(command, /^kubectl --context ctx-wave3-lab -n kafka get /, command);
        assert.doesNotMatch(command, /secret/i, command);
        assert.doesNotMatch(command, /\b(?:exec|cp|attach|port-forward|debug|run|apply|delete|patch)\b/, command);
        assert.equal(collectorAction(id, scope, params).literal, command);
        if (seen.has(command)) continue;
        seen.add(command);
        assert.equal(validateDiagnosticPlan({ nodes: [{ id: "x", after: null, command }] }).ok, true, command);
        const gate = enforceShell(command, environments, { now: new Date() });
        assert.deepEqual([gate.actionClass, gate.action], ["read", "allow"], command);
        const review = await verifyGatedCommand(command, { gateContext: "tool-execution", baseUrl: service.url, timeoutMs: 20000 });
        assert.deepEqual([review.checked, review.sent, review.execute, review.verdict], [true, true, true, "pass"], `${command}\n${service.stderr().slice(-2000)}`);
      }
    }
  }
  // 8 collectors with a Kafka name and 3 without one, and the three that take an optional parameter in three forms.
  assert.equal(seen.size >= 20, true, String(seen.size));

  // The registry read is a tool call: the write gate answers read and allow for every environment, and a plan holds it.
  assert.equal(SCHEMA_COMPATIBILITY_TOOL, "mcp__schema-registry__get_subject_compatibility");
  for (const environment of environments) {
    const scope = environmentScope(environment);
    const tool = ONTOLOGY_COLLECTOR_COMMANDS[SCHEMA].tool(scope, { subject: "orders-value" });
    if (!environment.kafka) {
      assert.equal(tool, null, `${environment.name} names no Kafka, so there is no registry read to bind to one`);
      assert.equal(collectorAction(SCHEMA, scope, { subject: "orders-value" }), null);
      continue;
    }
    assert.equal(tool.name, SCHEMA_COMPATIBILITY_TOOL);
    assert.deepEqual(tool.arguments, { cluster: environment.name, namespace: "kafka", kafka: environment.kafka, subject: "orders-value" });
    const gate = enforceTool(tool.name, environments, { now: new Date(), arguments: tool.arguments });
    assert.deepEqual([gate.actionClass, gate.action], ["read", "allow"], environment.name);
    assert.equal(validateDiagnosticPlan({ nodes: [{ id: "inspect-schema-compatibility", after: null, tool }] }).ok, true);
    assert.equal(collectorAction(SCHEMA, scope, { subject: "orders-value" }).literal, `${tool.name} ${canonicalJson(tool.arguments)}`);
  }
  // A required parameter that is missing gives no action: nothing is made up.
  assert.equal(collectorAction(GROUP, LAB_SCOPE(), {}), null);
  assert.equal(collectorAction(SCHEMA, LAB_SCOPE(), {}), null);
  assert.equal(collectorAction("ksre:collector/inspect-unmapped-probe", LAB_SCOPE(), {}), null);
});

test("every recorded fixture comes through the scrubber unchanged and counts for its own collector", () => {
  for (const [name, text] of Object.entries(recorded)) {
    assert.equal(scrubText(text), text, name);
    assert.equal(Buffer.byteLength(text) < 8192, true, `${name} fits a receipt`);
  }
  const scope = LAB_SCOPE();
  assert.equal(verifyCollectorReceipt(ISR, ok(recorded["kafkatopics.json"]), scope, {}), true);
  assert.equal(verifyCollectorReceipt(ISR, ok(recorded["kafkatopics.json"]), scope, { topic: "orders" }), true);
  assert.equal(verifyCollectorReceipt(ISR, ok(recorded["kafkatopics.json"]), scope, { topic: "payments" }), false, "a Strimzi KafkaTopic with a Ready condition and no in-sync replica telemetry");
  assert.equal(verifyCollectorReceipt(GROUP, ok(recorded["kafkaconsumergroups.json"]), scope, { group_id: "orders-consumer" }), true);
  assert.equal(verifyCollectorReceipt(TLS, ok(recorded["certificates.json"]), scope, {}), true);
  assert.equal(verifyCollectorReceipt(ARGOCD, ok(recorded["applications.json"]), scope, {}), true);
  assert.equal(verifyCollectorReceipt(CFS, ok(recorded["pods-cfs.json"]), scope, {}), true);
  assert.equal(verifyCollectorReceipt(CFS, ok(recorded["pods-cfs.json"]), scope, { broker_id: 1 }), true);
  assert.equal(verifyCollectorReceipt(SCHEMA, ok(SCHEMA_PAYLOAD()), scope, { subject: "orders-value" }), true);
  assert.equal(verifyCollectorReceipt(BROKER, ok(recorded["pods-wide.txt"]), scope, {}), true);
  assert.equal(verifyCollectorReceipt(BROKER, ok(recorded["pods-wide.txt"]), scope, { broker_id: 2 }), true);
  assert.equal(verifyCollectorReceipt(STORAGE, ok(recorded["pvc.txt"]), scope, {}), true);
  assert.equal(verifyCollectorReceipt(OWNERSHIP, ok(KAFKA_CR), scope, {}), true);
  // An environment that names no Kafka cluster binds none of the six newer reads.
  const own = { [ISR]: [recorded["kafkatopics.json"], {}], [TLS]: [recorded["certificates.json"], {}], [ARGOCD]: [recorded["applications.json"], {}], [CFS]: [recorded["pods-cfs.json"], {}], [GROUP]: [recorded["kafkaconsumergroups.json"], { group_id: "orders-consumer" }], [SCHEMA]: [SCHEMA_PAYLOAD(), { subject: "orders-value" }] };
  for (const [id, [stdout, params]] of Object.entries(own)) {
    assert.equal(verifyCollectorReceipt(id, ok(stdout), scope, params), true, id);
    assert.equal(verifyCollectorReceipt(id, ok(stdout), environmentScope(BARE), params), false, `${id} for an environment with no Kafka name`);
    assert.equal(verifyCollectorReceipt(id, ok(stdout), { ...scope, kafka: "" }, params), false, `${id} for a scope with an empty Kafka name`);
    assert.equal(verifyCollectorReceipt(id, ok(stdout), { ...scope, kafka: undefined }, params), false, `${id} for a scope with no Kafka name`);
  }
  assert.equal(verifyCollectorReceipt(SCHEMA, ok(SCHEMA_PAYLOAD({ kafka: undefined, cluster: "bare" })), environmentScope(BARE), { subject: "orders-value" }), false);

  // The three older collectors keep what they always took: text, an empty list, an empty object, no scope at all.
  for (const stdout of ["", "ok\n", "{}\n", '{"apiVersion":"v1","kind":"List","items":[]}', "x".repeat(4000)]) {
    for (const id of [BROKER, STORAGE, OWNERSHIP]) {
      assert.equal(verifyCollectorReceipt(id, ok(stdout), scope, {}), true, `${id} ${stdout.slice(0, 20)}`);
      assert.equal(verifyCollectorReceipt(id, ok(stdout), null, {}), true, `${id} with no scope`);
    }
  }
  // The six newer ones need their telemetry, in JSON, for a known scope.
  for (const id of [ISR, TLS, ARGOCD, CFS, GROUP, SCHEMA]) {
    const params = id === GROUP ? { group_id: "orders-consumer" } : (id === SCHEMA ? { subject: "orders-value" } : {});
    for (const stdout of ["", "ok\n", "{}", "[]", "null", '{"apiVersion":"v1","kind":"List","items":[]}', "not json", recorded["pods-wide.txt"]]) {
      assert.equal(verifyCollectorReceipt(id, ok(stdout), scope, params), false, `${id} ${stdout.slice(0, 20)}`);
    }
    const own = { [ISR]: recorded["kafkatopics.json"], [TLS]: recorded["certificates.json"], [ARGOCD]: recorded["applications.json"], [CFS]: recorded["pods-cfs.json"], [GROUP]: recorded["kafkaconsumergroups.json"], [SCHEMA]: SCHEMA_PAYLOAD() }[id];
    assert.equal(verifyCollectorReceipt(id, ok(own), scope, params), true, id);
    assert.equal(verifyCollectorReceipt(id, ok(own), null, params), false, `${id} with no scope`);
    assert.equal(verifyCollectorReceipt(id, ok(own), { ok: false, reason: "x" }, params), false, `${id} with a refused scope`);
    assert.equal(verifyCollectorReceipt(id, { return_code: 1, stdout: own, stderr: "" }, scope, params), false, `${id} exit 1`);
    assert.equal(verifyCollectorReceipt(id, { ...ok(own), failureClass: "TEMPORARY" }, scope, params), false, `${id} failure class`);
    assert.equal(verifyCollectorReceipt(id, null, scope, params), false);
    assert.equal(verifyCollectorReceipt(id, ok(own), scope, { ...params, unknown: "x" }), false, `${id} unknown parameter`);
    // One collector's read is not another's.
    for (const other of [ISR, TLS, ARGOCD, CFS, GROUP, SCHEMA].filter((item) => item !== id)) {
      const otherParams = other === GROUP ? { group_id: "orders-consumer" } : (other === SCHEMA ? { subject: "orders-value" } : {});
      assert.equal(verifyCollectorReceipt(other, ok(own), scope, otherParams), false, `${other} from the read of ${id}`);
    }
  }
  assert.equal(verifyCollectorReceipt("ksre:collector/inspect-unmapped-probe", ok(recorded["kafkatopics.json"]), scope, {}), false);
  assert.equal(verifyCollectorReceipt(GROUP, ok(recorded["kafkaconsumergroups.json"]), scope, {}), false, "no group id, no group");
  assert.equal(verifyCollectorReceipt(SCHEMA, ok(SCHEMA_PAYLOAD()), scope, {}), false, "no subject, no schema evidence");
});

test("collector parameters and the environment scope are literals, checked value by value", async () => {
  assert.deepEqual(validateCollectorParams(undefined), { ok: true, params: {} });
  assert.deepEqual(validateCollectorParams({}), { ok: true, params: {} });
  assert.deepEqual(validateCollectorParams({ group_id: "orders-consumer", topic: "orders.v1", broker_id: 0, subject: "orders-value" }), { ok: true, params: { group_id: "orders-consumer", topic: "orders.v1", broker_id: 0, subject: "orders-value" } });
  assert.deepEqual(validateCollectorParams({ broker_id: 9999 }, ["broker_id"]), { ok: true, params: { broker_id: 9999 } });
  const refused = [
    [], "group", 7, new Map(), new Date(0),
    { unknown: "x" }, { constructor: "x" }, { prototype: "x" }, JSON.parse('{"__proto__":"x"}'),
    { group_id: "" }, { group_id: "-x" }, { group_id: "a b" }, { group_id: "a,b" }, { group_id: "${GROUP}" }, { group_id: "{{group}}" }, { group_id: "a\nb" }, { group_id: "a`b`" }, { group_id: "x".repeat(129) }, { group_id: 7 },
    { topic: "." }, { topic: ".." }, { topic: "a/b" }, { topic: "a=b" }, { topic: "$(id)" }, { topic: "x".repeat(250) },
    { broker_id: -1 }, { broker_id: 10000 }, { broker_id: 1.5 }, { broker_id: "1" }, { broker_id: Number.NaN }, { broker_id: null },
    { subject: "" }, { subject: "a/b" }, { subject: "a b" }, { subject: "x".repeat(201) }, { subject: "a\u0000b" },
  ];
  for (const value of refused) assert.equal(validateCollectorParams(value).ok, false, JSON.stringify(value));
  // A key another collector takes is not this collector's.
  assert.equal(validateCollectorParams({ topic: "orders" }, ["broker_id"]).ok, false);
  assert.equal(validateCollectorParams({ group_id: "g", subject: "s" }, ["group_id"]).ok, false);

  // environmentScope still takes { kubeContext, namespace, kafka } alone, and now also the name and the registry.
  assert.deepEqual(environmentScope({ kubeContext: "ctx", namespace: "kafka", kafka: "lab" }), { ok: true, kubeContext: "ctx", namespace: "kafka", kafka: "lab", clusterName: "", schemaRegistryUrl: "" });
  assert.deepEqual(environmentScope({ kubeContext: "ctx", namespace: "kafka" }), { ok: true, kubeContext: "ctx", namespace: "kafka", kafka: "", clusterName: "", schemaRegistryUrl: "" });
  assert.deepEqual(environmentScope({ name: "lab", kubeContext: "ctx", namespace: "kafka", kafka: "lab", schemaRegistryUrl: " http://127.0.0.1:8081 " }), { ok: true, kubeContext: "ctx", namespace: "kafka", kafka: "lab", clusterName: "lab", schemaRegistryUrl: "http://127.0.0.1:8081" });
  assert.equal(environmentScope({ name: 7, kubeContext: "ctx", namespace: "kafka", schemaRegistryUrl: 7 }).clusterName, "");
  assert.equal(environmentScope({ kubeContext: "ctx", namespace: "kafka", schemaRegistryUrl: "http://127.0.0.1:8081/${x}" }).ok, false);
  assert.equal(environmentScope({ kubeContext: "ctx", namespace: "kafka", schemaRegistryUrl: "http://127.0.0.1:8081/\n" }).ok, true, "white space around the URL is trimmed");
  assert.equal(environmentScope({ kubeContext: "ctx", namespace: "kafka", schemaRegistryUrl: "http://127.0.0.1\n:8081" }).ok, false);

  // A parameter that is not a literal stops the plan before the verifier is asked.
  const fixture = await startFixture({ byTool: { plan_diagnostics: planScript([GROUP, SCHEMA, ISR]) } });
  try {
    for (const parameters of [{ group_id: "${GROUP}" }, { topic: ".." }, { broker_id: -1 }, { subject: "a/b" }, { unknown: "x" }, "group", ["g"]]) {
      const built = await buildOntologyDiagnosticPlan({ symptom: URP, environment: LAB, parameters, verifierOptions: { baseUrl: fixture.url } });
      assert.deepEqual([built.plan, built.mappedCollectors, built.unmappedCollectors, built.skipped], [null, [], [], []], JSON.stringify(parameters));
      assert.match(built.reason, /parameter/, JSON.stringify(parameters));
    }
    assert.equal(fixture.requests.length, 0, "plan_diagnostics was not asked for a refused parameter");

    // Each mapped collector keeps only the parameters it takes.
    const built = await buildOntologyDiagnosticPlan({ symptom: URP, environment: LAB, parameters: { group_id: "orders-consumer", subject: "orders-value", topic: "orders", broker_id: 1 }, verifierOptions: { baseUrl: fixture.url } });
    assert.deepEqual(built.mappedCollectors.map((item) => [item.collector, item.nodeId, item.params]), [
      [GROUP, "inspect-consumer-group-state", { group_id: "orders-consumer" }],
      [SCHEMA, "inspect-schema-compatibility", { subject: "orders-value" }],
      [ISR, "inspect-isr-status", { topic: "orders" }],
    ]);
    assert.deepEqual(built.plan.nodes.map((node) => [node.id, node.command === null, node.tool === null]), [["inspect-consumer-group-state", false, true], ["inspect-schema-compatibility", true, false], ["inspect-isr-status", false, true]]);
    assert.deepEqual([built.skipped, built.unmappedCollectors, built.abstentions], [[], [], []]);
    const noParams = await buildOntologyDiagnosticPlan({ symptom: URP, environment: LAB, verifierOptions: { baseUrl: fixture.url } });
    assert.deepEqual(noParams.mappedCollectors.map((item) => [item.collector, Object.hasOwn(item, "params")]), [[ISR, false]]);
    assert.deepEqual(noParams.skipped, [{ collector: GROUP, reason: "missing-parameter", parameter: "group_id" }, { collector: SCHEMA, reason: "missing-parameter", parameter: "subject" }]);
    assert.deepEqual(noParams.abstentions, [GROUP, SCHEMA].map((check) => `Insufficient live evidence ${DASH} run ${check} first. Named by plan_diagnostics.`));
  } finally {
    await fixture.close();
  }
});

// ---- 2. the five symptoms, end to end ---------------------------------------------------------------

const SYMPTOMS = [
  { symptom: URP, flags: ["--topic", "orders", "--broker-id", "0"], collectors: [CFS, ISR], calls: [
    `${BASE} get pods -l strimzi.io/cluster=lab,strimzi.io/broker-role=true,apps.kubernetes.io/pod-index=0 -o json`,
    `${BASE} get kafkatopics -l strimzi.io/cluster=lab --field-selector metadata.name=orders -o json`,
  ],
    // The read of broker 0 counts for the annotation on broker 0, and the read of topic orders for neither option.
    credit: { read: [], change: [CFS] }, ceiling: 68,
    exact: `${BASE} get kafkatopic/orders pod/lab-broker-0`, others: [
      // Each keeps the read of the one it names exactly, and loses the other.
      [`${BASE} get kafkatopic/payments pod/lab-broker-0`, [CFS]], [`${BASE} get kafkatopic/orders pod/lab-broker-1`, [ISR]],
      [`${BASE} get kafkatopic/Orders pod/lab-broker-0`, [CFS]], [`${BASE} get kafkatopic/orders pod/redis-0`, [ISR]],
    ] },
  { symptom: LAG, flags: ["--group", "orders-consumer"], collectors: [GROUP], calls: [
    `${BASE} get kafkaconsumergroups -l strimzi.io/cluster=lab --field-selector metadata.name=orders-consumer -o json`,
  ],
    credit: { read: [], change: [] }, ceiling: null,
    exact: `${BASE} get kafkaconsumergroup orders-consumer`, others: [
      [`${BASE} get kafkaconsumergroup billing-consumer`, []], [`${BASE} get kafkaconsumergroup Orders-Consumer`, []],
      // A selector names no group, even the one the run itself read with.
      [`${BASE} get kafkaconsumergroups -l strimzi.io/cluster=lab --field-selector metadata.name=orders-consumer`, []],
      [`${BASE} get kafkaconsumergroups`, []],
    ] },
  // A read with no parameter is of the whole environment, and counts for every option in its namespace.
  { symptom: HANDSHAKE, flags: [], collectors: [TLS], calls: [`${BASE} get certificates -l strimzi.io/cluster=lab -o json`], credit: { read: [TLS], change: [TLS] }, ceiling: 100, exact: null, others: [] },
  { symptom: CRASHLOOP, flags: [], collectors: [STORAGE, BROKER], calls: [
    `${BASE} get pvc -l strimzi.io/cluster=lab`,
    `${BASE} get pods -l strimzi.io/cluster=lab -o wide`,
  ], credit: { read: [STORAGE, BROKER], change: [STORAGE, BROKER] }, ceiling: 100, exact: null, others: [] },
  // Neither option names a subject, so neither is credited with the read of one.
  { symptom: SERIALIZATION, flags: ["--subject", "orders-value"], collectors: [SCHEMA], calls: [], credit: { read: [], change: [] }, ceiling: 35, exact: null, others: [] },
];
// What the options of a symptom whose read is of the whole environment are not credited with: another cluster, another namespace.
const ELSEWHERE = [`${BASE} get pods -l strimzi.io/cluster=other`, "kubectl --context ctx-wave3-lab -n kafka-two get pods", `${BASE} get pods --field-selector metadata.namespace=kafka-two`, `${BASE} get pods -A`];

test("all five causal symptoms run end to end: diagnose, then triage --cite and options with its file", { timeout: 600000 }, async () => {
  await stage();
  versionsMode = "list";
  for (const item of SYMPTOMS) {
    const label = item.symptom;
    const asked = REGISTRY_REQUESTS.length;
    const live = await diagnoseCli(["--cluster", "lab", "--symptom", item.symptom, ...item.flags]);
    assert.equal(live.code, 0, `${label}\n${live.stdout}\n${live.stderr}\n${service.stderr().slice(-2000)}`);
    const body = JSON.parse(live.stdout);
    assert.deepEqual([body.ok, body.dryRun, body.cluster, body.namespace, body.source, body.stopReason], [true, false, "lab", "kafka", "ontology", "completed"], label);
    assert.deepEqual(body.mappedCollectors.map((mapped) => mapped.collector), item.collectors, label);
    assert.deepEqual(body.observedCollectors, item.collectors, label);
    assert.deepEqual([body.unmappedCollectors, body.abstentions, body.skipped, body.notChecked], [[], [], [], []], label);
    assert.deepEqual(body.receipts.map((receipt) => receipt.receipt.return_code), item.collectors.map(() => 0), label);
    // The reads ran as planned, in order, and nothing else did.
    assert.deepEqual(live.calls, item.calls, label);
    const requests = REGISTRY_REQUESTS.slice(asked);
    if (item.symptom === SERIALIZATION) {
      assert.deepEqual(requests, [{ method: "GET", url: "/config/orders-value" }, { method: "GET", url: "/subjects/orders-value/versions" }]);
      assert.deepEqual(JSON.parse(body.receipts[0].receipt.stdout), { kind: "SchemaSubjectCompatibility", cluster: "lab", namespace: "kafka", kafka: "lab", subject: "orders-value", compatibilityLevel: "BACKWARD", compatibilityScope: "subject", versionCount: 3, versions: [1, 2, 3] });
      assert.equal(body.receipts[0].kind, "mcp-tool");
      assert.equal(body.receipts[0].literal, `${SCHEMA_COMPATIBILITY_TOOL} {"cluster":"lab","kafka":"lab","namespace":"kafka","subject":"orders-value"}`);
    } else {
      assert.deepEqual(requests, [], `${label} asks no registry`);
    }
    const file = await put(live.stdout, "diagnose");
    assert.deepEqual(await evidence(live.stdout), item.collectors, label);

    // triage --cite: every collector the symptom needs is an abstention until the file says it was read.
    const plain = await triage(item.symptom);
    assert.equal(plain.code, 0, `${label}\n${plain.stderr}`);
    assert.deepEqual(abstained(plain.stdout).sort(), [...item.collectors].sort(), label);
    const cited = await triage(item.symptom, ["--diagnose-file", file]);
    assert.equal(cited.code, 0, `${label}\n${cited.stderr}`);
    assert.deepEqual(abstained(cited.stdout), [], label);
    assert.match(hypothesisOf(cited.stdout), /Candidate root causes from plan_diagnostics, none verified: ksre:root-cause\//, label);
    assert.deepEqual([plain.calls, cited.calls], [[], []], `${label}: triage reads the file, and no cluster`);

    // options: the missing checks hold the change option down, and the file lifts that for an
    // option that names what the run read: the same namespace, and the same topic, broker, group or subject.
    const probes = [...(item.exact ? [item.exact] : []), ...item.others.map(([command]) => command), ...(item.exact ? [] : ELSEWHERE)].map((command, at) => ({ label: `probe ${at}`, command }));
    const without = await options(item.symptom);
    assert.equal(without.run.code, 0, `${label}\n${without.run.stderr}`);
    assert.deepEqual([without.data.required_collectors, without.data.observed_collectors], [item.collectors, []], label);
    const withFile = await options(item.symptom, ["--diagnose-file", file]);
    assert.equal(withFile.run.code, 0, `${label}\n${withFile.run.stderr}`);
    assert.deepEqual([withFile.data.required_collectors, withFile.data.observed_collectors], [item.collectors, item.collectors], label);
    const missingOf = (credited) => item.collectors.filter((id) => !credited.includes(id));
    // What one option was credited with, as its Solves driver says it: all, or all but the ones it lists as missing.
    const creditedOf = (entry) => {
      if (/^Every required read-only check (?:was|is already) observed/.test(entry.solves_driver)) return item.collectors;
      const listed = /[Mm]issing required read-only check\(s\)(?: stay open)?: ([^.]+)\./.exec(entry.solves_driver);
      assert.ok(listed, entry.solves_driver);
      return missingOf(listed[1].split(", "));
    };
    const change = (data) => data.options.find((entry) => entry.label === "Mark the broker as looked at");
    const read = (data) => data.options.find((entry) => entry.label === "Read the brokers again");
    assert.deepEqual([change(without.data).gate, change(without.data).selectable], ["ask", true], label);
    assert.equal(change(without.data).solves_driver.startsWith(`Missing required read-only check(s): ${item.collectors.join(", ")}.`), true, change(without.data).solves_driver);
    assert.deepEqual([creditedOf(read(without.data)), creditedOf(change(without.data))], [[], []], label);
    assert.deepEqual([creditedOf(read(withFile.data)), creditedOf(change(withFile.data))], [item.credit.read, item.credit.change], label);
    const changeDriver = missingOf(item.credit.change).length === 0 ? "Every required read-only check was observed." : `Missing required read-only check(s): ${missingOf(item.credit.change).join(", ")}.`;
    assert.equal(change(withFile.data).solves_driver.startsWith(changeDriver), true, change(withFile.data).solves_driver);
    assert.equal(read(without.data).solves_driver.includes(`missing required read-only check(s) stay open: ${item.collectors.join(", ")}.`), true, read(without.data).solves_driver);
    if (missingOf(item.credit.read).length === 0) assert.equal(read(withFile.data).solves_driver, "Every required read-only check is already observed, so it adds little.", label);
    else assert.equal(read(withFile.data).solves_driver.includes(`missing required read-only check(s) stay open: ${missingOf(item.credit.read).join(", ")}.`), true, read(withFile.data).solves_driver);
    assert.equal(change(withFile.data).ceiling_percent >= change(without.data).ceiling_percent, true, label);
    // An annotation on a broker pod is not about a consumer group, so that ceiling is held
    // by the mismatch and not by a missing check. For the other four it is the checks: 35 with
    // none of them, 68 with one of two, 100 with all.
    if (item.ceiling !== null) {
      assert.deepEqual([change(without.data).ceiling_percent, change(withFile.data).ceiling_percent], [35, item.ceiling], label);
    }
    // The same file, with options that name exactly what it read, and options that name something else.
    const bound = await options(item.symptom, ["--diagnose-file", file], probes);
    assert.equal(bound.run.code, 0, `${label}\n${bound.run.stderr}`);
    const probe = (command) => {
      const found = bound.data.options.find((entry) => entry.label === probes.find((asked) => asked.command === command).label);
      assert.ok(found, `${label}: ${command} was scored: ${JSON.stringify(bound.data.options.map((entry) => entry.label))}`);
      return found;
    };
    if (item.exact) {
      assert.deepEqual(creditedOf(probe(item.exact)), item.collectors, `${label}: ${item.exact}`);
      assert.equal(probe(item.exact).solves_driver, "Every required read-only check is already observed, so it adds little.", item.exact);
    }
    for (const [command, credited] of item.others) assert.deepEqual(creditedOf(probe(command)), credited, `${label}: ${command}`);
    if (!item.exact) {
      for (const command of ELSEWHERE) assert.deepEqual(creditedOf(probe(command)), [], `${label}: ${command}`);
    }
    assert.deepEqual([without.run.calls, withFile.run.calls, bound.run.calls], [[], [], []], `${label}: options runs nothing`);
  }
});

test("the options command credits a read of --diagnose-file only to an option that names what it read", { timeout: 300000 }, async () => {
  await stage();
  // What one option was credited with, as its Solves driver says it.
  const creditedOf = (entry) => {
    if (/^Every required read-only check (?:was|is already) observed/.test(entry.solves_driver)) return [CFS, ISR];
    const listed = /[Mm]issing required read-only check\(s\)(?: stay open)?: ([^.]+)\./.exec(entry.solves_driver);
    assert.ok(listed, entry.solves_driver);
    return [CFS, ISR].filter((id) => !listed[1].split(", ").includes(id));
  };
  const scoredWith = async (file, table) => {
    const asked = table.map(([command], at) => ({ label: `option ${at}`, command }));
    const scored = await options(URP, file ? ["--diagnose-file", file] : [], asked);
    assert.equal(scored.run.code, 0, scored.run.stderr);
    assert.deepEqual(scored.run.calls, [], "options runs nothing");
    return table.map(([command], at) => [command, creditedOf(scored.data.options.find((entry) => entry.label === `option ${at}`))]);
  };
  const expected = (table) => table.map(([command, credited]) => [command, credited]);

  // The in-sync replicas were read for topic orders, and the throttling for every broker.
  const scopedRun = await diagnoseCli(["--cluster", "lab", "--symptom", URP, "--topic", "orders"]);
  assert.equal(scopedRun.code, 0, scopedRun.stderr);
  assert.deepEqual(JSON.parse(scopedRun.stdout).mappedCollectors.map((mapped) => [mapped.collector, mapped.params ?? {}]), [[CFS, {}], [ISR, { topic: "orders" }]]);
  const scoped = await put(scopedRun.stdout, "diagnose");
  const topicTable = [
    [`${BASE} get kafkatopic orders -o yaml`, [CFS, ISR]],
    [`${BASE} get kafkatopic payments -o yaml`, [CFS]],
    [`${BASE} get kafkatopic Orders -o yaml`, [CFS]],
    // An option that names no topic is not credited with the read of one.
    [`${BASE} get pods`, [CFS]],
    [`${BASE} annotate pod lab-broker-0 example.io/checked=true`, [CFS]],
  ];
  assert.deepEqual(await scoredWith(scoped, topicTable), expected(topicTable));
  const elsewhere = [
    [`${BASE} get kafkatopic -l strimzi.io/topic-name=orders`, [CFS]],
    [`${BASE} get kafkatopic orders -l strimzi.io/cluster=other`, []],
    ["kubectl --context ctx-wave3-lab -n kafka-two get kafkatopic orders", []],
    ["kubectl --context ctx-wave3-lab -n Kafka get kafkatopic orders", []],
    [`${BASE} get kafkatopic orders -A`, []],
  ];
  assert.deepEqual(await scoredWith(scoped, elsewhere), expected(elsewhere));
  // With no file nothing was observed, whatever an option names.
  assert.deepEqual(await scoredWith(null, topicTable), topicTable.map(([command]) => [command, []]));

  // The same symptom read for one broker as well: each read counts for the one it names.
  const brokerRun = await diagnoseCli(["--cluster", "lab", "--symptom", URP, "--topic", "orders", "--broker-id", "0"]);
  assert.equal(brokerRun.code, 0, brokerRun.stderr);
  const broker = await put(brokerRun.stdout, "diagnose");
  const brokerTable = [
    [`${BASE} logs lab-broker-0 -c kafka --previous --tail=10`, [CFS]],
    [`${BASE} logs lab-broker-1 -c kafka --previous --tail=10`, []],
    [`${BASE} logs redis-0`, []],
    [`${BASE} get pods -l apps.kubernetes.io/pod-index=0`, []],
    [`${BASE} get kafkatopic/orders pod/lab-broker-0`, [CFS, ISR]],
  ];
  assert.deepEqual(await scoredWith(broker, brokerTable), expected(brokerTable));

  // Read with no parameter, both checks are of the whole environment and count for every option in its namespace.
  const wholeRun = await diagnoseCli(["--cluster", "lab", "--symptom", URP]);
  assert.equal(wholeRun.code, 0, wholeRun.stderr);
  const whole = await put(wholeRun.stdout, "diagnose");
  const wholeTable = [
    [`${BASE} get kafkatopic payments -o yaml`, [CFS, ISR]],
    [`${BASE} get pods -l strimzi.io/cluster=lab`, [CFS, ISR]],
    [`${BASE} annotate pod lab-broker-0 example.io/checked=true`, [CFS, ISR]],
    [`${BASE} get pods -l strimzi.io/cluster=other`, []],
    ["kubectl --context ctx-wave3-lab -n kafka-two get pods", []],
  ];
  assert.deepEqual(await scoredWith(whole, wholeTable), expected(wholeTable));
});

test("the options command credits a read of one subject to a tool call that names the selected environment and that subject", { timeout: 300000 }, async () => {
  await stage();
  versionsMode = "list";
  const live = await diagnoseCli(["--cluster", "lab", "--symptom", SERIALIZATION, "--subject", "orders-value"]);
  assert.equal(live.code, 0, live.stderr);
  assert.deepEqual(JSON.parse(live.stdout).observedCollectors, [SCHEMA]);
  const file = await put(live.stdout, "diagnose");
  const ALREADY = "Every required read-only check is already observed, so it adds little.";
  const OPEN = `missing required read-only check(s) stay open: ${SCHEMA}.`;
  const call = (args) => ({ tool: { name: SCHEMA_COMPATIBILITY_TOOL, arguments: args } });
  const same = { cluster: "lab", namespace: "kafka", kafka: "lab", subject: "orders-value" };
  // true: the read of subject orders-value counts for the option. false: it does not.
  const scoredWith = async (extra, table) => {
    const asked = table.map(([, option], at) => ({ label: `option ${at}`, ...option }));
    const scored = await options(SERIALIZATION, extra, asked);
    assert.equal(scored.run.code, 0, scored.run.stderr);
    assert.deepEqual(scored.run.calls, [], "options runs nothing");
    assert.deepEqual(scored.data.required_collectors, [SCHEMA]);
    return table.map(([what], at) => {
      const entry = scored.data.options.find((item) => item.label === `option ${at}`);
      assert.ok(entry.solves_driver === ALREADY || entry.solves_driver.includes(OPEN), `${what}: ${entry.solves_driver}`);
      return [what, entry.solves_driver === ALREADY];
    });
  };
  const expected = (table) => table.map(([what, , credited]) => [what, credited]);
  const first = [
    ["the same environment, namespace, Kafka cluster and subject", call(same), true],
    ["the same, with no kafka given", call({ cluster: "lab", namespace: "kafka", subject: "orders-value" }), true],
    ["another subject", call({ ...same, subject: "payments-value" }), false],
    ["another cluster", call({ ...same, cluster: "remote" }), false],
    ["another namespace", call({ ...same, namespace: "kafka-two" }), false],
  ];
  assert.deepEqual(await scoredWith(["--diagnose-file", file], first), expected(first));
  const second = [
    ["a subject in another case", call({ ...same, subject: "Orders-Value" }), false],
    ["a cluster in another case", call({ ...same, cluster: "Lab" }), false],
    ["another Kafka cluster", call({ ...same, kafka: "payments" }), false],
    ["no cluster given", call({ namespace: "kafka", kafka: "lab", subject: "orders-value" }), false],
    ["no namespace given", call({ cluster: "lab", kafka: "lab", subject: "orders-value" }), false],
  ];
  assert.deepEqual(await scoredWith(["--diagnose-file", file], second), expected(second));
  const third = [
    // A Kafka tool command names no environment, so none is proven for it.
    ["a Kafka command with the same subject", { command: "kafka-avro-console-consumer --bootstrap-server localhost:9092 --subject orders-value" }, false],
    ["a kubectl read that names no subject", { command: `${BASE} get pods` }, false],
    ["a wrapper that sets another kubeconfig", { command: `KUBECONFIG=/tmp/other.yaml ${BASE} get pods` }, false],
  ];
  const scoredThird = await options(SERIALIZATION, ["--diagnose-file", file], third.map(([, option], at) => ({ label: `option ${at}`, ...option })));
  assert.equal(scoredThird.run.code, 0, scoredThird.run.stderr);
  for (const entry of scoredThird.data.options) assert.notEqual(entry.solves_driver, ALREADY, entry.label);
  // With no file nothing was observed, also for the call that names everything.
  assert.deepEqual(await scoredWith([], first), first.map(([what]) => [what, false]));
});

test("the collectors no symptom names are read through a plan too: Argo CD sync drift and resource ownership", { timeout: 120000 }, async () => {
  const fixture = await startFixture({ byTool: { plan_diagnostics: planScript([ARGOCD, OWNERSHIP]) } });
  try {
    const { body, calls } = await inProcess({ symptom: URP, verifierUrl: fixture.url });
    assert.deepEqual(calls, [`${BASE} get applications.argoproj.io -l strimzi.io/cluster=lab -o json`, `${BASE} get kafka lab -o json`]);
    assert.deepEqual([body.ok, body.stopReason, body.observedCollectors], [true, "completed", [ARGOCD, OWNERSHIP]]);
    assert.deepEqual(await evidence(body), [ARGOCD, OWNERSHIP]);
    // An Application with no synced revision, no source, or a credential in its source observes no drift.
    const scope = LAB_SCOPE();
    const app = recorded["applications.json"];
    const bad = [
      edited(app, (value) => { delete value.items[0].status.sync.revision; }),
      edited(app, (value) => { value.items[0].status.sync.revision = ""; }),
      edited(app, (value) => { delete value.items[0].status.sync.status; }),
      edited(app, (value) => { delete value.items[0].status; }),
      edited(app, (value) => { delete value.items[0].spec.source; }),
      edited(app, (value) => { value.items[0].spec.sources = []; delete value.items[0].spec.source; }),
      edited(app, (value) => { value.items[0].spec.source.repoURL = "https://deploy:hunter2@git.example.com/platform/kafka-gitops.git"; }),
      edited(app, (value) => { value.items[0].spec.source.password = "x"; }),
      edited(app, (value) => { value.items[0].kind = "AppProject"; }),
      edited(app, (value) => { value.items[0].spec.destination.namespace = "payments"; }),
      edited(app, (value) => { value.items[0].metadata.namespace = "argocd"; }),
      edited(app, (value) => { value.items[0].metadata.labels["strimzi.io/cluster"] = "payments"; }),
      edited(app, (value) => { delete value.items[0].metadata.labels; value.items[0].metadata.name = "another-app"; }),
    ];
    for (const stdout of bad) {
      assert.equal(verifyCollectorReceipt(ARGOCD, ok(stdout), scope, {}), false, stdout.slice(0, 200));
      assert.deepEqual(await evidence(forged(body, { "inspect-argocd-sync-drift": stdout })), [OWNERSHIP], stdout.slice(0, 200));
    }
    // Several sources bind the Application as one does.
    assert.equal(verifyCollectorReceipt(ARGOCD, ok(edited(app, (value) => {
      value.items[0].spec.sources = [value.items[0].spec.source];
      delete value.items[0].spec.source;
    })), scope, {}), true);
    // Another cluster's Kafka resource is not this environment's ownership evidence.
    const other = edited(KAFKA_CR, (value) => { value.metadata.name = "payments"; });
    assert.equal(verifyCollectorReceipt(OWNERSHIP, ok(other), scope, {}), false);
    assert.deepEqual(await evidence(forged(body, { "inspect-resource-ownership": other })), [ARGOCD]);
    const elsewhere = edited(KAFKA_CR, (value) => { value.metadata.namespace = "kafka-2"; });
    assert.deepEqual(await evidence(forged(body, { "inspect-resource-ownership": elsewhere })), [ARGOCD]);
  } finally {
    await fixture.close();
  }
});

// ---- 3. what must not count -------------------------------------------------------------------------

test("a collector that needs a parameter nobody gave is skipped: no command, no request, no credit", { timeout: 300000 }, async () => {
  await stage();
  for (const [symptom, collector, parameter, flag] of [[LAG, GROUP, "group_id", "--group"], [SERIALIZATION, SCHEMA, "subject", "--subject"]]) {
    const asked = REGISTRY_REQUESTS.length;
    for (const dryRun of [[], ["--dry-run"]]) {
      const run = await diagnoseCli(["--cluster", "lab", "--symptom", symptom, ...dryRun]);
      assert.equal(run.code, 1, `${symptom}\n${run.stderr}`);
      const body = JSON.parse(run.stdout);
      assert.deepEqual([body.ok, body.plan, body.planHash, body.source], [false, null, null, "ontology"], symptom);
      assert.deepEqual(body.skipped, [{ collector, reason: "missing-parameter", parameter }], symptom);
      assert.deepEqual([body.mappedCollectors, body.unmappedCollectors], [[], []], symptom);
      assert.deepEqual(body.abstentions, [`Insufficient live evidence ${DASH} run ${collector} first. Named by plan_diagnostics.`], symptom);
      assert.match(body.reason, new RegExp(`${collector.slice(collector.lastIndexOf("/") + 1)} needs ${flag}, which was not given`), symptom);
      assert.equal(Object.hasOwn(body, "receipts"), false, "nothing ran, so there is no receipt to count");
      assert.deepEqual(run.calls, [], symptom);
      // A run that built no plan has no receipts, so its output cannot be handed on as evidence.
      const file = await put(run.stdout, "skipped");
      await assert.rejects(() => readDiagnoseEvidence(file, { cluster: "lab", namespace: "kafka", environment: LAB }), /Diagnose file has no receipts\.|A dry-run diagnose preview ran no commands/, symptom);
      const refused = await triage(symptom, ["--diagnose-file", file]);
      assert.equal(refused.code, 1, symptom);
      assert.match(refused.stderr, /Diagnose file has no receipts\.|A dry-run diagnose preview ran no commands/, symptom);
    }
    assert.equal(REGISTRY_REQUESTS.length, asked, `${symptom}: the registry was not asked`);
    const text = await harness(["diagnose", "--cluster", "lab", "--symptom", symptom, ...places(), "--dir", ctx.runbooks]);
    assert.equal(text.code, 1);
    assert.ok(text.stdout.includes(`\nSkipped collectors (not run)\n- missing-parameter (${parameter}): ${collector}`), text.stdout);
    assert.ok(text.stdout.includes(`- Insufficient live evidence ${DASH} run ${collector} first.`), text.stdout);
    // Still an abstention, and still no credit, for triage and for options.
    assert.deepEqual(abstained((await triage(symptom)).stdout), [collector], symptom);
    assert.deepEqual((await options(symptom)).data.observed_collectors, [], symptom);
  }

  // A parameter that is not a literal of the right shape is refused before anything is read or asked.
  for (const [flags, pattern] of [
    [["--group", "orders consumer"], /--group needs a consumer group id\./],
    [["--group"], /--group needs a consumer group id\./],
    [["--topic", ".."], /--topic needs a topic name\./],
    [["--broker-id", "-1"], /--broker-id needs a broker number from 0 to 9999\./],
    [["--broker-id", "two"], /--broker-id needs a broker number from 0 to 9999\./],
    [["--subject", "orders/value"], /--subject needs a Schema Registry subject\./],
  ]) {
    const run = await harness(["diagnose", "--cluster", "lab", "--symptom", LAG, ...flags, ...places()]);
    assert.equal(run.code, 1, flags.join(" "));
    assert.match(run.stderr, pattern, flags.join(" "));
    assert.deepEqual([run.stdout, run.calls], ["", []], flags.join(" "));
  }
  const elsewhere = await harness(["diagnose", "--cluster", "lab", "--runbook", "broker-pod-not-ready", "--group", "orders-consumer", ...places()]);
  assert.equal(elsewhere.code, 1);
  assert.match(elsewhere.stderr, /--group goes with --symptom/);

  // One symptom with one collector skipped and one read: the read counts, the skipped one does not.
  const fixture = await startFixture({ byTool: { plan_diagnostics: planScript([GROUP, ISR, SCHEMA]) } });
  try {
    const { body, calls } = await inProcess({ symptom: URP, verifierUrl: fixture.url });
    assert.deepEqual(calls, [`${BASE} get kafkatopics -l strimzi.io/cluster=lab -o json`]);
    assert.deepEqual([body.ok, body.observedCollectors], [true, [ISR]]);
    assert.deepEqual(body.skipped, [{ collector: GROUP, reason: "missing-parameter", parameter: "group_id" }, { collector: SCHEMA, reason: "missing-parameter", parameter: "subject" }]);
    assert.equal(body.abstentions.length, 2);
    assert.deepEqual(await evidence(body), [ISR]);
    // A file that says a skipped collector was mapped still has no receipt for it.
    const claimed = structuredClone(body);
    claimed.observedCollectors = [ISR, GROUP, SCHEMA];
    claimed.mappedCollectors.push({ collector: GROUP, nodeId: "inspect-consumer-group-state", covers: "x" }, { collector: GROUP, nodeId: "inspect-isr-status", covers: "x", params: { group_id: "orders-consumer" } });
    assert.deepEqual(await evidence(claimed), [ISR]);
  } finally {
    await fixture.close();
  }
});

test("a registry that is not configured, or not on loopback in a sandbox, is never called", { timeout: 300000 }, async () => {
  // No schemaRegistryUrl: the collector is skipped as unconfigured.
  const counted = registryFetch();
  for (const dryRun of [false, true]) {
    const { run, body, calls } = await inProcess({ cluster: "bare", symptom: SERIALIZATION, flags: { subject: "orders-value", ...(dryRun ? { "dry-run": true } : {}) }, fetchImpl: counted.fetchImpl });
    assert.equal(run.exitCode, 1);
    assert.deepEqual([body.ok, body.plan, body.mappedCollectors], [false, null, []]);
    assert.deepEqual(body.skipped, [{ collector: SCHEMA, reason: "unconfigured-registry", parameter: "schemaRegistryUrl" }]);
    assert.deepEqual(body.abstentions, [`Insufficient live evidence ${DASH} run ${SCHEMA} first. Named by plan_diagnostics.`]);
    assert.match(body.reason, /inspect-schema-compatibility needs the environment's schemaRegistryUrl, which is not set/);
    assert.deepEqual(calls, []);
  }
  assert.equal(counted.log.length, 0, "no request for an unconfigured registry");
  const viaCli = await diagnoseCli(["--cluster", "bare", "--symptom", SERIALIZATION, "--subject", "orders-value"]);
  assert.equal(viaCli.code, 1);
  assert.deepEqual(JSON.parse(viaCli.stdout).skipped, [{ collector: SCHEMA, reason: "unconfigured-registry", parameter: "schemaRegistryUrl" }]);
  const text = await harness(["diagnose", "--cluster", "bare", "--symptom", SERIALIZATION, "--subject", "orders-value", ...places(), "--dir", ctx.runbooks]);
  assert.ok(text.stdout.includes(`\nSkipped collectors (not run)\n- unconfigured-registry (schemaRegistryUrl): ${SCHEMA}`), text.stdout);

  // A sandbox rehearsal with a registry that is not on loopback: refused before any request, and no credit.
  const remote = registryFetch();
  const sandboxed = await inProcess({ cluster: "remote", symptom: SERIALIZATION, flags: { subject: "orders-value" }, fetchImpl: remote.fetchImpl, env: { KAFKA_SRE_SANDBOX: "1" } });
  assert.equal(remote.log.length, 0, "no request left the machine");
  assert.equal(sandboxed.run.exitCode, 1);
  assert.deepEqual([sandboxed.body.ok, sandboxed.body.observedCollectors, sandboxed.body.receipts.length], [false, [], 1]);
  assert.deepEqual([sandboxed.body.receipts[0].receipt.return_code, sandboxed.body.receipts[0].receipt.stdout], [1, ""]);
  assert.match(sandboxed.body.receipts[0].receipt.stderr, /^refused-sandbox: /);
  assert.deepEqual(await evidence(sandboxed.body, "remote"), []);
  // Outside a sandbox the same environment is read (here by the counting fetch), and on loopback a sandbox reads too.
  const open = await inProcess({ cluster: "remote", symptom: SERIALIZATION, flags: { subject: "orders-value" }, fetchImpl: remote.fetchImpl });
  assert.deepEqual([open.body.observedCollectors, remote.log.length], [[SCHEMA], 2]);
  assert.equal(remote.log.every((entry) => entry.url.startsWith(`${REMOTE_REGISTRY}/`)), true);
  const loopback = registryFetch();
  const local = await inProcess({ symptom: SERIALIZATION, flags: { subject: "orders-value" }, fetchImpl: loopback.fetchImpl, env: { KAFKA_SRE_SANDBOX: "1" } });
  assert.deepEqual([local.body.observedCollectors, loopback.log.length], [[SCHEMA], 2]);

  // The default tool runner knows one tool. Any other name is refused and nothing is fetched.
  const other = registryFetch();
  const planFile = await put({ nodes: [{ id: "list", after: null, tool: { name: "mcp__schema-registry__list_subjects", arguments: {} } }] }, "plan");
  let printed = "";
  const viaPlan = await runDiagnose({
    args: diagnoseArgs({ cluster: "lab", plan: planFile, json: true }),
    config: CONFIG,
    env: {},
    auditDir: path.join(ctx.dir, "audit-other-tool"),
    verifierOptions: { baseUrl: service.url },
    fetchImpl: other.fetchImpl,
    out: (chunk) => { printed += chunk; },
  });
  assert.equal(viaPlan.exitCode, 1);
  assert.deepEqual([JSON.parse(printed).receipts[0].receipt.return_code, JSON.parse(printed).receipts[0].receipt.stderr], [1, "Unsupported diagnostic tool."]);
  assert.equal(other.log.length, 0);
});

test("the registry probe sends GET only, falls back to the global level, and never counts a policy with no registered version", async () => {
  const none = async () => { throw new Error("no request was expected"); };
  const quick = { delay: async () => {}, env: {} };
  // The subject and the URL are checked before anything is sent.
  for (const subject of [undefined, null, "", 7, "a/b", "a b", "../config", "-x", "x".repeat(201), "orders-value\n"]) {
    const refused = await probeSubjectCompatibility("http://127.0.0.1:8081", subject, { ...quick, fetchImpl: none });
    assert.deepEqual([refused.ok, refused.code, refused.return_code, refused.stdout, refused.payload], [false, "invalid-subject", 1, "", null], String(subject));
  }
  for (const [url, code] of [["", "unconfigured-registry"], [undefined, "unconfigured-registry"], ["not a url", "invalid-url"], ["ftp://127.0.0.1/x", "invalid-url"], ["file:///etc/hosts", "invalid-url"], ["http://reader:hunter2@127.0.0.1:8081", "invalid-url"], ["http://reader@127.0.0.1:8081", "invalid-url"]]) {
    const refused = await probeSubjectCompatibility(url, "orders-value", { ...quick, fetchImpl: none });
    assert.deepEqual([refused.ok, refused.code, refused.return_code, refused.stdout, refused.payload], [false, code, 1, "", null], String(url));
    assert.equal(refused.stderr.includes("hunter2"), false);
  }
  // A sandbox reads loopback only, whichever of the two places says it is a sandbox.
  for (const host of ["registry.example.invalid", "10.0.0.7", "127.0.0.2", "[::ffff:10.0.0.7]"]) {
    const refused = await probeSubjectCompatibility(`http://${host}:8081`, "orders-value", { fetchImpl: none, env: { KAFKA_SRE_SANDBOX: "1" } });
    assert.deepEqual([refused.ok, refused.code, refused.return_code, refused.stdout], [false, "refused-sandbox", 1, ""], host);
    assert.match(refused.error, /^refused-sandbox/);
  }
  for (const host of ["127.0.0.1", "localhost", "[::1]"]) {
    const read = registryFetch();
    const answered = await probeSubjectCompatibility(`http://${host}:8081`, "orders-value", { fetchImpl: read.fetchImpl, env: { KAFKA_SRE_SANDBOX: "1" } });
    assert.deepEqual([answered.ok, answered.return_code, read.log.length], [true, 0, 2], host);
  }

  // The read: two GETs, no redirect followed, a bound on each, and the payload a receipt carries.
  const read = registryFetch();
  const answered = await probeSubjectCompatibility("http://127.0.0.1:8081/ignored/path?x=1", "orders-value", { ...quick, cluster: "lab", namespace: "kafka", kafka: "lab", fetchImpl: read.fetchImpl });
  assert.deepEqual(read.log.map((entry) => entry.url), ["http://127.0.0.1:8081/config/orders-value", "http://127.0.0.1:8081/subjects/orders-value/versions"]);
  for (const entry of read.log) {
    assert.deepEqual([entry.init.method, entry.init.redirect, entry.init.body], ["GET", "error", undefined]);
    assert.equal(entry.init.signal instanceof AbortSignal, true);
  }
  const payload = { kind: "SchemaSubjectCompatibility", cluster: "lab", namespace: "kafka", kafka: "lab", subject: "orders-value", compatibilityLevel: "BACKWARD", compatibilityScope: "subject", versionCount: 3, versions: [1, 2, 3] };
  assert.deepEqual([answered.ok, answered.status, answered.code, answered.error, answered.return_code, answered.stderr], [true, 200, null, "", 0, ""]);
  assert.deepEqual(answered.payload, payload);
  assert.equal(answered.stdout, canonicalJson(payload));
  assert.equal(verifyCollectorReceipt(SCHEMA, answered, LAB_SCOPE(), { subject: "orders-value" }), true);
  // With no cluster, namespace or Kafka name given, the payload says so and is bound to no environment.
  const unbound = await probeSubjectCompatibility("http://127.0.0.1:8081", "orders-value", { ...quick, fetchImpl: registryFetch().fetchImpl });
  assert.deepEqual([unbound.payload.cluster, unbound.payload.namespace, Object.hasOwn(unbound.payload, "kafka")], ["", "", false]);
  assert.equal(verifyCollectorReceipt(SCHEMA, unbound, LAB_SCOPE(), { subject: "orders-value" }), false);

  // No level of its own: the global one, and the payload says which it is.
  const global = registryFetch({ subjectLevel: false });
  const fromGlobal = await probeSubjectCompatibility("http://127.0.0.1:8081", "orders-value", { ...quick, namespace: "kafka", fetchImpl: global.fetchImpl });
  assert.deepEqual(global.log.map((entry) => entry.pathname), ["/config/orders-value", "/config", "/subjects/orders-value/versions"]);
  assert.deepEqual([fromGlobal.ok, fromGlobal.payload.compatibilityLevel, fromGlobal.payload.compatibilityScope], [true, "FULL", "global"]);
  // The older field name is read too, and only a level the registry knows.
  assert.equal((await probeSubjectCompatibility("http://127.0.0.1:8081", "orders-value", { ...quick, fetchImpl: registryFetch({ level: { compatibility: "FORWARD_TRANSITIVE" } }).fetchImpl })).payload.compatibilityLevel, "FORWARD_TRANSITIVE");
  assert.deepEqual(COMPATIBILITY_LEVELS, ["BACKWARD", "BACKWARD_TRANSITIVE", "FORWARD", "FORWARD_TRANSITIVE", "FULL", "FULL_TRANSITIVE", "NONE"]);
  for (const level of [{ compatibilityLevel: "ANYTHING" }, { compatibilityLevel: 7 }, {}, [], "BACKWARD", null]) {
    const refused = await probeSubjectCompatibility("http://127.0.0.1:8081", "orders-value", { ...quick, fetchImpl: registryFetch({ level }).fetchImpl });
    assert.deepEqual([refused.ok, refused.code, refused.return_code, refused.stdout, refused.payload], [false, "contract-violation", 1, "", null], JSON.stringify(level));
  }

  // A compatibility mode with no registered version is a policy, not schema evidence: no version is made up.
  for (const versions of [[], 404, { versions: [1] }, "1", null, [0], [-1], [1.5], ["1"], [1, null]]) {
    const policy = registryFetch({ versions });
    const only = await probeSubjectCompatibility("http://127.0.0.1:8081", "orders-value", { ...quick, cluster: "lab", namespace: "kafka", kafka: "lab", fetchImpl: policy.fetchImpl });
    const label = JSON.stringify(versions);
    assert.deepEqual([only.ok, only.code, only.return_code, only.stdout], [false, "no-registered-versions", 1, ""], label);
    assert.deepEqual([only.payload.compatibilityLevel, only.payload.versionCount, only.payload.versions], ["BACKWARD", 0, []], label);
    assert.match(only.stderr, /lists no registered schema version for the subject/, label);
    assert.equal(verifyCollectorReceipt(SCHEMA, only, LAB_SCOPE(), { subject: "orders-value" }), false, label);
    // Even written out as if it had answered, a payload with no version is refused by the receipt check.
    assert.equal(verifyCollectorReceipt(SCHEMA, ok(canonicalJson(only.payload)), LAB_SCOPE(), { subject: "orders-value" }), false, label);
  }

  // A registry that fails says so, with exit 1 and nothing on stdout.
  const status = (code) => async () => ({ ok: false, status: code, json: async () => ({}) });
  for (const code of [401, 403, 500, 503]) {
    const failed = await probeSubjectCompatibility("http://127.0.0.1:8081", "orders-value", { ...quick, retryCap: 0, fetchImpl: status(code) });
    assert.deepEqual([failed.ok, failed.return_code, failed.stdout, failed.payload, failed.status], [false, 1, "", null, code], String(code));
    assert.match(failed.stderr, new RegExp(`returned HTTP ${code} for the compatibility config`), String(code));
  }
  const down = await probeSubjectCompatibility("http://127.0.0.1:8081", "orders-value", { ...quick, retryCap: 0, fetchImpl: async () => { throw Object.assign(new TypeError("fetch failed"), { cause: { code: "ECONNREFUSED" } }); } });
  assert.deepEqual([down.ok, down.code, down.return_code, down.stdout, down.payload], [false, "unreachable", 1, "", null]);
  const redirected = await probeSubjectCompatibility("http://127.0.0.1:8081", "orders-value", { ...quick, retryCap: 0, fetchImpl: async () => { throw new TypeError("redirect mode is set to error"); } });
  assert.deepEqual([redirected.ok, redirected.return_code, redirected.stdout], [false, 1, ""]);
  const versionsDown = await probeSubjectCompatibility("http://127.0.0.1:8081", "orders-value", { ...quick, retryCap: 0, fetchImpl: async (url) => (String(url).endsWith("/versions") ? { ok: false, status: 500, json: async () => ({}) } : { ok: true, status: 200, json: async () => ({ compatibilityLevel: "FULL" }) }) });
  assert.deepEqual([versionsDown.ok, versionsDown.code, versionsDown.return_code, versionsDown.payload], [false, "http-error", 1, null]);
});

test("CPU use alone is not CFS throttling: kubectl top, PodMetrics and a plain Pod credit nothing", { timeout: 300000 }, async () => {
  const scope = LAB_SCOPE();
  const cpuOnly = {
    "kubectl top pod": recorded["top-pod.txt"],
    PodMetrics: recorded["podmetrics.json"],
    "a plain Pod": recorded["pods-cpu-only.json"],
    "a Pod with a CPU use annotation": edited(recorded["pods-cpu-only.json"], (value) => { value.items[0].metadata.annotations = { "ksre.io/cpu-usage": "1920m", "ksre.io/cfs-periods": "6000" }; }),
    "a throttled counter that is not a number": edited(recorded["pods-cfs.json"], (value) => { for (const item of value.items) item.metadata.annotations["ksre.io/cfs-throttled-periods"] = "many"; }),
    "a negative counter": edited(recorded["pods-cpu-only.json"], (value) => { value.items[0].status.cfsThrottledPeriods = -1; }),
  };
  await stage();
  const good = await diagnoseCli(["--cluster", "lab", "--symptom", URP]);
  assert.deepEqual(JSON.parse(good.stdout).observedCollectors, [CFS, ISR]);
  const goodBody = JSON.parse(good.stdout);
  for (const [label, stdout] of Object.entries(cpuOnly)) {
    assert.equal(verifyCollectorReceipt(CFS, ok(stdout), scope, {}), false, label);
    // Through diagnose: the read answers, the chain goes on, and the collector is not credited.
    await stage({ ...GOOD_READS, "pods-cfs": stdout });
    const live = await diagnoseCli(["--cluster", "lab", "--symptom", URP]);
    assert.equal(live.code, 0, `${label}\n${live.stderr}`);
    const body = JSON.parse(live.stdout);
    assert.deepEqual(body.receipts.map((item) => [item.nodeId, item.receipt.return_code]), [["inspect-cfs-cpu-throttling", 0], ["inspect-isr-status", 0]], label);
    assert.deepEqual(body.observedCollectors, [ISR], label);
    // Through the file: the run's own output, the same output with the claim added, and a good file with the read swapped.
    assert.deepEqual(await evidence(live.stdout), [ISR], label);
    assert.deepEqual(await evidence({ ...body, observedCollectors: [CFS, ISR] }), [ISR], label);
    assert.deepEqual(await evidence(forged(goodBody, { "inspect-cfs-cpu-throttling": stdout })), [ISR], label);
  }
  // So the abstention stays, and the option ceiling stays down, for a run that read CPU use only.
  await stage({ ...GOOD_READS, "pods-cfs": recorded["podmetrics.json"] });
  const live = await diagnoseCli(["--cluster", "lab", "--symptom", URP]);
  const file = await put(live.stdout, "cpu-only");
  assert.deepEqual(abstained((await triage(URP, ["--diagnose-file", file])).stdout), [CFS]);
  const scored = await options(URP, ["--diagnose-file", file]);
  assert.deepEqual(scored.data.observed_collectors, [ISR]);
  assert.equal(scored.data.options.find((entry) => entry.gate === "ask").solves_driver.startsWith(`Missing required read-only check(s): ${CFS}.`), true);
  await stage();

  // The counter in every form the collector knows, on the pod or on one of its containers.
  for (const key of ["cfsThrottledPeriods", "cfs_throttled_periods", "throttledPeriods", "container_cpu_cfs_throttled_periods_total"]) {
    assert.equal(verifyCollectorReceipt(CFS, ok(edited(recorded["pods-cpu-only.json"], (value) => { value.items[0].status[key] = 0; })), scope, {}), true, key);
    assert.equal(verifyCollectorReceipt(CFS, ok(edited(recorded["pods-cpu-only.json"], (value) => { value.items[0].status.containerStatuses[0][key] = 1840; })), scope, {}), true, `${key} on a container`);
    assert.equal(verifyCollectorReceipt(CFS, ok(edited(recorded["pods-cpu-only.json"], (value) => { value.items[0].status[key] = "1840"; })), scope, {}), false, `${key} as text`);
  }
});

test("a compatibility mode with no registered schema version credits nothing, through diagnose and through the file", { timeout: 300000 }, async () => {
  versionsMode = "list";
  const good = await diagnoseCli(["--cluster", "lab", "--symptom", SERIALIZATION, "--subject", "orders-value"]);
  const goodBody = JSON.parse(good.stdout);
  assert.deepEqual(goodBody.observedCollectors, [SCHEMA]);
  try {
    for (const mode of ["empty", "missing"]) {
      versionsMode = mode;
      const asked = REGISTRY_REQUESTS.length;
      const live = await diagnoseCli(["--cluster", "lab", "--symptom", SERIALIZATION, "--subject", "orders-value"]);
      assert.equal(live.code, 1, mode);
      const body = JSON.parse(live.stdout);
      assert.deepEqual(REGISTRY_REQUESTS.slice(asked), [{ method: "GET", url: "/config/orders-value" }, { method: "GET", url: "/subjects/orders-value/versions" }], mode);
      assert.deepEqual([body.ok, body.observedCollectors, body.receipts[0].receipt.return_code, body.receipts[0].receipt.stdout], [false, [], 1, ""], mode);
      assert.match(body.receipts[0].receipt.stderr, /lists no registered schema version for the subject/, mode);
      assert.deepEqual(await evidence(live.stdout), [], mode);
      const file = await put(live.stdout, "policy-only");
      assert.deepEqual(abstained((await triage(SERIALIZATION, ["--diagnose-file", file])).stdout), [SCHEMA], mode);
      assert.deepEqual((await options(SERIALIZATION, ["--diagnose-file", file])).data.observed_collectors, [], mode);
    }
  } finally {
    versionsMode = "list";
  }
  // A subject the registry has no level for and no version of: the global level, and still no credit.
  const unknown = await diagnoseCli(["--cluster", "lab", "--symptom", SERIALIZATION, "--subject", "unregistered-value"]);
  assert.deepEqual([unknown.code, JSON.parse(unknown.stdout).observedCollectors], [1, []]);

  // A tampered file: the level is there, the versions are not, and every hash was worked out again.
  const policyOnly = [
    SCHEMA_PAYLOAD({ versionCount: 0, versions: [] }),
    SCHEMA_PAYLOAD({ versionCount: 0 }),
    SCHEMA_PAYLOAD({ versions: [] }),
    SCHEMA_PAYLOAD({ versionCount: 3, versions: undefined }),
    SCHEMA_PAYLOAD({ versionCount: 2 }),
    SCHEMA_PAYLOAD({ versions: [0, 1, 2] }),
    SCHEMA_PAYLOAD({ versions: ["1", "2", "3"] }),
    SCHEMA_PAYLOAD({ versionCount: "3" }),
    SCHEMA_PAYLOAD({ compatibilityLevel: "ANYTHING" }),
    SCHEMA_PAYLOAD({ compatibilityLevel: undefined }),
    SCHEMA_PAYLOAD({ compatible: "yes" }),
    SCHEMA_PAYLOAD({ is_compatible: 1 }),
    SCHEMA_PAYLOAD({ kind: "SchemaRegistryConfig" }),
  ];
  for (const stdout of policyOnly) {
    assert.equal(verifyCollectorReceipt(SCHEMA, ok(stdout), LAB_SCOPE(), { subject: "orders-value" }), false, stdout);
    assert.deepEqual(await evidence(forged(goodBody, { "inspect-schema-compatibility": stdout })), [], stdout);
    // Through diagnose, with a tool runner that answers with that payload.
    const { body } = await inProcess({ symptom: SERIALIZATION, flags: { subject: "orders-value" }, runTool: async () => ok(stdout) });
    assert.deepEqual([body.receipts[0].receipt.return_code, body.observedCollectors], [0, []], stdout);
    assert.deepEqual(await evidence(body), [], stdout);
  }
  for (const extra of [{ compatible: true }, { is_compatible: false }]) {
    assert.equal(verifyCollectorReceipt(SCHEMA, ok(SCHEMA_PAYLOAD(extra)), LAB_SCOPE(), { subject: "orders-value" }), true, JSON.stringify(extra));
  }
  assert.deepEqual(await evidence(forged(goodBody, { "inspect-schema-compatibility": SCHEMA_PAYLOAD() })), [SCHEMA], "the same forging with a whole payload counts, so the refusals above are about the payload");
});

// Each collector with its symptom, the node its receipt is under, its parameters, the read
// that answers it, and that read changed so it is about something else.
const SECRET_KEY = ["-----BEGIN ", "PRIVATE KEY-----"].join("");

function targetCases() {
  const topics = recorded["kafkatopics.json"];
  const groups = recorded["kafkaconsumergroups.json"];
  const certs = recorded["certificates.json"];
  const pods = recorded["pods-cfs.json"];
  const every = (text, edit) => edited(text, (value) => { for (const item of value.items) edit(item); });
  return [
    { collector: ISR, symptom: URP, nodeId: "inspect-isr-status", read: "kafkatopics", good: topics, flags: { topic: "orders" }, params: { topic: "orders" }, bad: {
      "another namespace": every(topics, (item) => { item.metadata.namespace = "kafka-2"; }),
      "another Kafka cluster": every(topics, (item) => { item.metadata.labels["strimzi.io/cluster"] = "payments"; }),
      "one record of another Kafka cluster": edited(topics, (value) => { value.items[1].metadata.labels["strimzi.io/cluster"] = "payments"; }),
      "no namespace": every(topics, (item) => { delete item.metadata.namespace; }),
      "no cluster label": every(topics, (item) => { delete item.metadata.labels; }),
      "another topic": edited(topics, (value) => { value.items = value.items.filter((item) => item.metadata.name !== "orders"); }),
      "no replication status": every(topics, (item) => { item.status = { observedGeneration: 2 }; }),
      "spec only": every(topics, (item) => { delete item.status; }),
    } },
    { collector: GROUP, symptom: LAG, nodeId: "inspect-consumer-group-state", read: "kafkaconsumergroups", good: groups, flags: { group: "orders-consumer" }, params: { group_id: "orders-consumer" }, bad: {
      "another namespace": every(groups, (item) => { item.metadata.namespace = "kafka-2"; }),
      "another Kafka cluster": every(groups, (item) => { item.metadata.labels["strimzi.io/cluster"] = "payments"; }),
      "another group": every(groups, (item) => { item.metadata.name = "billing-consumer"; }),
      "a group whose name only starts the same": every(groups, (item) => { item.metadata.name = "orders-consumer-v2"; }),
      "no state": every(groups, (item) => { delete item.status.state; }),
      "a state Kafka does not have": every(groups, (item) => { item.status.state = "Healthy"; }),
      "no lag": every(groups, (item) => { delete item.status.totalLag; delete item.status.partitions; }),
      "a negative lag": every(groups, (item) => { item.status.totalLag = -1; delete item.status.partitions; }),
      "lag as text": every(groups, (item) => { item.status.totalLag = "18250"; delete item.status.partitions; }),
    } },
    { collector: TLS, symptom: HANDSHAKE, nodeId: "inspect-tls-cert-metadata", read: "certificates", good: certs, flags: {}, params: {}, bad: {
      "another namespace": every(certs, (item) => { item.metadata.namespace = "kafka-2"; }),
      "another Kafka cluster": every(certs, (item) => { item.metadata.labels["strimzi.io/cluster"] = "payments"; }),
      "no expiry": every(certs, (item) => { delete item.status.notAfter; }),
      "an expiry that is not a date": every(certs, (item) => { item.status.notAfter = "soon"; }),
      "no issuer, names or renewal": every(certs, (item) => { delete item.spec.issuerRef; delete item.spec.dnsNames; delete item.status.renewalTime; }),
      "a ConfigMap": every(certs, (item) => { item.kind = "ConfigMap"; }),
    } },
    { collector: CFS, symptom: URP, nodeId: "inspect-cfs-cpu-throttling", read: "pods-cfs", good: pods, flags: { "broker-id": "1" }, params: { broker_id: 1 }, bad: {
      "another namespace": every(pods, (item) => { item.metadata.namespace = "kafka-2"; }),
      "another Kafka cluster": every(pods, (item) => { item.metadata.labels["strimzi.io/cluster"] = "payments"; }),
      "another broker": edited(pods, (value) => { value.items = value.items.filter((item) => item.metadata.name !== "lab-broker-1"); }),
      "a broker whose index only ends the same": edited(pods, (value) => { value.items = [value.items[1]]; value.items[0].metadata.name = "lab-broker-11"; value.items[0].metadata.labels["apps.kubernetes.io/pod-index"] = "11"; }),
    } },
  ];
}

test("a read about another namespace, another cluster or another group, topic or broker credits nothing, and neither does a Secret", { timeout: 600000 }, async () => {
  const scope = LAB_SCOPE();
  const secrets = (good) => ({
    "a Secret": JSON.stringify({ apiVersion: "v1", kind: "Secret", metadata: { name: "lab-cluster-ca", namespace: "kafka", labels: { "strimzi.io/cluster": "lab" } }, type: "Opaque", data: { "ca.crt": "c3ludGhldGlj" } }),
    "a list of Secrets": JSON.stringify({ apiVersion: "v1", kind: "SecretList", items: [] }),
    "a list with one Secret in it": edited(good, (value) => { value.items.push({ apiVersion: "v1", kind: "Secret", metadata: { name: "x", namespace: "kafka" } }); }),
    "a data map on a record": edited(good, (value) => { value.items[0].data = { "tls.key": "c3ludGhldGlj" }; }),
    "a stringData map on a record": edited(good, (value) => { value.items[0].stringData = { note: "synthetic" }; }),
    "a private key marker": edited(good, (value) => { value.items[0].metadata.annotations = { ...(value.items[0].metadata.annotations ?? {}), "example.io/key": `${SECRET_KEY} synthetic` }; }),
  });
  for (const item of targetCases()) {
    const good = await inProcess({ symptom: item.symptom, flags: item.flags });
    assert.equal(good.body.observedCollectors.includes(item.collector), true, item.collector);
    assert.equal(verifyCollectorReceipt(item.collector, ok(item.good), scope, item.params), true, item.collector);
    const others = good.body.observedCollectors.filter((id) => id !== item.collector);
    for (const [label, stdout] of Object.entries({ ...item.bad, ...secrets(item.good) })) {
      const at = `${item.collector}: ${label}`;
      assert.equal(verifyCollectorReceipt(item.collector, ok(stdout), scope, item.params), false, at);
      // Through diagnose, with that read answering.
      const { body } = await inProcess({ symptom: item.symptom, flags: item.flags, reads: { ...GOOD_READS, [item.read]: stdout } });
      assert.equal(body.receipts.some((receipt) => receipt.nodeId === item.nodeId && receipt.receipt.return_code === 0), true, at);
      assert.equal(body.observedCollectors.includes(item.collector), false, at);
      // Through the file: the run's output with the claim added, and a good run's file with the read swapped and hashed again.
      assert.equal((await evidence({ ...body, observedCollectors: good.body.observedCollectors })).includes(item.collector), false, at);
      assert.deepEqual(await evidence(forged(good.body, { [item.nodeId]: stdout })), others, at);
    }
    // The read is right and the parameter the file names is not the one the run was built with.
    const wrong = { [ISR]: { topic: "payments-archive" }, [GROUP]: { group_id: "billing-consumer" }, [CFS]: { broker_id: 7 } }[item.collector];
    if (wrong) {
      assert.equal(verifyCollectorReceipt(item.collector, ok(item.good), scope, wrong), false, `${item.collector}: another parameter`);
      const tampered = structuredClone(good.body);
      for (const mapped of tampered.mappedCollectors) if (mapped.collector === item.collector) mapped.params = wrong;
      assert.deepEqual(await evidence(tampered), others, `${item.collector}: parameters changed in the file`);
      const invalid = structuredClone(good.body);
      for (const mapped of invalid.mappedCollectors) if (mapped.collector === item.collector) mapped.params = { ...mapped.params, unknown: "x" };
      assert.deepEqual(await evidence(invalid), others, `${item.collector}: an unknown parameter in the file`);
    }
    // A required parameter left out of the file gives no read to compare with, so no credit.
    if (item.collector === GROUP) {
      const omitted = structuredClone(good.body);
      for (const mapped of omitted.mappedCollectors) delete mapped.params;
      assert.deepEqual(await evidence(omitted), [], "group_id left out of the file");
    }
    // The file of one environment is not evidence for another, whatever it says inside.
    await assert.rejects(() => evidence(good.body, "remote"), /The diagnose file is for cluster "lab"/, item.collector);
    const relabelled = { ...structuredClone(good.body), cluster: "remote" };
    assert.deepEqual(await evidence(relabelled, "remote"), [], `${item.collector}: relabelled for another environment`);
    // Without the environment there is no read to compare with, so only the three older reads can count.
    assert.deepEqual((await readDiagnoseEvidence(await put(good.body, "no-environment"), { cluster: "lab", namespace: "kafka" })).observedCollectors, []);
  }

  // The schema read: another subject, another environment, another namespace, another Kafka cluster.
  const good = await inProcess({ symptom: SERIALIZATION, flags: { subject: "orders-value" }, fetchImpl: registryFetch().fetchImpl });
  assert.deepEqual(good.body.observedCollectors, [SCHEMA]);
  const elsewhere = {
    "another subject": SCHEMA_PAYLOAD({ subject: "payments-value" }),
    "another environment": SCHEMA_PAYLOAD({ cluster: "prod" }),
    "no environment": SCHEMA_PAYLOAD({ cluster: "" }),
    "another namespace": SCHEMA_PAYLOAD({ namespace: "kafka-2" }),
    "another Kafka cluster": SCHEMA_PAYLOAD({ kafka: "payments" }),
    "no Kafka cluster": SCHEMA_PAYLOAD({ kafka: undefined }),
    "a Secret": JSON.stringify({ kind: "Secret", metadata: { namespace: "kafka" }, data: { password: "c3ludGhldGlj" } }),
    "a data map": SCHEMA_PAYLOAD({ data: { schema: "synthetic" } }),
    "a private key marker": SCHEMA_PAYLOAD({ note: `${SECRET_KEY} synthetic` }),
  };
  for (const [label, stdout] of Object.entries(elsewhere)) {
    assert.equal(verifyCollectorReceipt(SCHEMA, ok(stdout), scope, { subject: "orders-value" }), false, label);
    const { body } = await inProcess({ symptom: SERIALIZATION, flags: { subject: "orders-value" }, runTool: async () => ok(stdout) });
    assert.deepEqual(body.observedCollectors, [], label);
    assert.deepEqual(await evidence({ ...body, observedCollectors: [SCHEMA] }), [], label);
    assert.deepEqual(await evidence(forged(good.body, { "inspect-schema-compatibility": stdout })), [], label);
  }
  const otherSubject = structuredClone(good.body);
  otherSubject.mappedCollectors[0].params = { subject: "payments-value" };
  assert.deepEqual(await evidence(otherSubject), [], "the subject changed in the file");
  const noSubject = structuredClone(good.body);
  delete noSubject.mappedCollectors[0].params;
  assert.deepEqual(await evidence(noSubject), [], "the subject left out of the file");
  // A receipt of the read for another subject, under this subject's node.
  const swapped = structuredClone(good.body);
  swapped.receipts[0].literal = swapped.receipts[0].literal.replace("orders-value", "payments-value");
  assert.deepEqual(await evidence(swapped), [], "the receipt is of another subject's read");

  // The three older reads: text and plain JSON count as before, a Secret or another target does not.
  const crash = await inProcess({ symptom: CRASHLOOP, flags: { "broker-id": "2" } });
  assert.deepEqual(crash.calls, [`${BASE} get pvc -l strimzi.io/cluster=lab`, `${BASE} get pods -l strimzi.io/cluster=lab,apps.kubernetes.io/pod-index=2 -o wide`]);
  assert.deepEqual(crash.body.observedCollectors, [STORAGE, BROKER]);
  assert.deepEqual(crash.body.mappedCollectors.map((mapped) => mapped.params), [undefined, { broker_id: 2 }]);
  const podList = (edit) => edited(recorded["pods-cfs.json"], edit);
  const legacy = {
    "a Secret": [BROKER, JSON.stringify({ apiVersion: "v1", kind: "Secret", metadata: { name: "lab-cluster-ca", namespace: "kafka" }, data: { "ca.key": "c3ludGhldGlj" } })],
    "a Secret that is no longer JSON": [BROKER, '{"kind": "Secret", "data": {"ca.key": [redacted]}}'],
    "a list with a Secret": [STORAGE, JSON.stringify({ apiVersion: "v1", kind: "List", items: [{ kind: "Secret", metadata: { name: "x" } }] })],
    "a private key marker in text": [STORAGE, `NAME STATUS\n${SECRET_KEY}\n`],
    "pods of another namespace": [BROKER, podList((value) => { for (const item of value.items) item.metadata.namespace = "kafka-2"; })],
    "pods of another Kafka cluster": [BROKER, podList((value) => { for (const item of value.items) item.metadata.labels["strimzi.io/cluster"] = "payments"; })],
    "pods that are not broker 2": [BROKER, recorded["pods-cfs.json"]],
    "a table with no broker 2": [BROKER, recorded["pods-wide.txt"].split("\n").filter((line) => !line.startsWith("lab-broker-2")).join("\n")],
    "a table with broker 12 only": [BROKER, "NAME READY STATUS\nlab-broker-12 1/1 Running\n"],
    "nothing at all, when a broker was asked for": [BROKER, ""],
  };
  for (const [label, [collector, stdout]] of Object.entries(legacy)) {
    const params = collector === BROKER ? { broker_id: 2 } : {};
    const nodeId = collector.slice(collector.lastIndexOf("/") + 1);
    assert.equal(verifyCollectorReceipt(collector, ok(stdout), scope, params), false, label);
    assert.equal((await evidence(forged(crash.body, { [nodeId]: stdout }))).includes(collector), false, label);
    // A run scrubs key material out of a receipt before it is kept, so that one case is a file's alone.
    if (stdout.includes(SECRET_KEY)) continue;
    const { body } = await inProcess({ symptom: CRASHLOOP, flags: { "broker-id": "2" }, reads: { ...GOOD_READS, [collector === BROKER ? "pods-wide" : "pvc"]: stdout } });
    assert.equal(body.observedCollectors.includes(collector), false, label);
  }
  // What a run keeps of key material is a redaction mark, and the key is in no output.
  const leaked = await inProcess({ symptom: CRASHLOOP, reads: { ...GOOD_READS, pvc: `NAME STATUS\n${SECRET_KEY}\nc3ludGhldGlj\n` } });
  assert.equal(leaked.printed.includes("PRIVATE KEY"), false);
  assert.match(leaked.body.receipts[0].receipt.stdout, /\[redacted\]/);
  assert.equal(verifyCollectorReceipt(BROKER, ok(podList((value) => { value.items[0].metadata.labels["apps.kubernetes.io/pod-index"] = "2"; })), scope, { broker_id: 2 }), true, "a pod list with broker 2");
});

// ---- 3b. telemetry, binding and stderr --------------------------------------------------------------

// The six newer collectors in one plan, each with the read that answers it.
const NEWER_READS = [
  { collector: ISR, nodeId: "inspect-isr-status", read: "kafkatopics", good: () => recorded["kafkatopics.json"] },
  { collector: GROUP, nodeId: "inspect-consumer-group-state", read: "kafkaconsumergroups", good: () => recorded["kafkaconsumergroups.json"] },
  { collector: TLS, nodeId: "inspect-tls-cert-metadata", read: "certificates", good: () => recorded["certificates.json"] },
  { collector: ARGOCD, nodeId: "inspect-argocd-sync-drift", read: "applications", good: () => recorded["applications.json"] },
  { collector: CFS, nodeId: "inspect-cfs-cpu-throttling", read: "pods-cfs", good: () => recorded["pods-cfs.json"] },
];
const NEWER_PARAMS = { [GROUP]: { group_id: "orders-consumer" }, [SCHEMA]: { subject: "orders-value" } };

test("a Ready KafkaTopic with replica and partition counts and no in-sync replica telemetry credits nothing", { timeout: 600000 }, async () => {
  const scope = LAB_SCOPE();
  const topics = recorded["kafkatopics.json"];
  // The payments topic of the fixture: bound to the namespace and the cluster, Ready, and nothing about its ISR.
  const readyOnly = (edit = () => {}) => edited(topics, (value) => {
    value.items = value.items.filter((item) => item.metadata.name === "payments");
    edit(value.items[0]);
  });
  const noTelemetry = {
    "Ready=True alone": readyOnly(),
    "Ready=True with replica and partition counts": readyOnly((item) => { item.status.replicas = 3; item.status.partitions = 1; }),
    "Ready=False with replica and partition counts": readyOnly((item) => { item.status.conditions[0].status = "False"; item.status.replicas = 3; item.status.partitions = 1; }),
    "counts on the record itself": readyOnly((item) => { item.replicas = 3; item.partitions = 1; }),
    "a replication factor and a minimum ISR setting": readyOnly((item) => { item.status.replicationFactor = 3; item.spec.config = { "min.insync.replicas": "2" }; }),
    "an empty in-sync replica list": readyOnly((item) => { item.status.inSyncReplicas = []; }),
    "an under-replicated count as text": readyOnly((item) => { item.status.underReplicatedPartitions = "2"; }),
    "a negative under-replicated count": readyOnly((item) => { item.status.underReplicatedPartitions = -1; }),
    "partitions with replicas and no ISR": readyOnly((item) => { item.status.partitions = [{ partition: 0, leader: 0, replicas: [0, 1, 2] }]; }),
    "partitions with an ISR and no replicas": readyOnly((item) => { item.status.partitions = [{ partition: 0, isr: [0], replicas: [] }]; }),
    "one partition with its ISR and one without": readyOnly((item) => { item.status.partitions = [{ partition: 0, replicas: [0, 1], isr: [0, 1] }, { partition: 1, replicas: [1, 0] }]; }),
    "both topics, Ready and nothing more": edited(topics, (value) => { for (const item of value.items) item.status = { conditions: [{ type: "Ready", status: "True" }], replicas: 3, partitions: 3 }; }),
  };
  const good = await inProcess({ symptom: URP });
  assert.deepEqual(good.body.observedCollectors, [CFS, ISR]);
  for (const [label, stdout] of Object.entries(noTelemetry)) {
    assert.equal(verifyCollectorReceipt(ISR, ok(stdout), scope, {}), false, label);
    assert.equal(verifyCollectorReceipt(ISR, ok(stdout), scope, { topic: "payments" }), false, label);
    // Through diagnose: the read answers and exits 0, and the collector is not credited.
    const { body } = await inProcess({ symptom: URP, reads: { ...GOOD_READS, kafkatopics: stdout } });
    assert.deepEqual(body.receipts.map((item) => [item.nodeId, item.receipt.return_code]), [["inspect-cfs-cpu-throttling", 0], ["inspect-isr-status", 0]], label);
    assert.deepEqual(body.observedCollectors, [CFS], label);
    assert.equal(body.abstentions.length, 0, "the plan mapped it, so the abstention is the reader's to make from observedCollectors");
    // Through the file: the run's own output, the same with the claim added, and a good file with the read swapped.
    assert.deepEqual(await evidence(body), [CFS], label);
    assert.deepEqual(await evidence({ ...body, observedCollectors: [CFS, ISR] }), [CFS], label);
    assert.deepEqual(await evidence(forged(good.body, { "inspect-isr-status": stdout })), [CFS], label);
  }
  // The recorded read, asked for the topic that is Ready and nothing more.
  const asked = await inProcess({ symptom: URP, flags: { topic: "payments" } });
  assert.deepEqual(asked.body.observedCollectors, [CFS]);
  assert.deepEqual(await evidence({ ...asked.body, observedCollectors: [CFS, ISR] }), [CFS]);

  // Through the CLI and the real verifier, and on into triage and options: the abstention stays.
  await stage({ ...GOOD_READS, kafkatopics: noTelemetry["Ready=True with replica and partition counts"] });
  try {
    const live = await diagnoseCli(["--cluster", "lab", "--symptom", URP]);
    assert.equal(live.code, 0, live.stderr);
    assert.deepEqual(JSON.parse(live.stdout).observedCollectors, [CFS]);
    const file = await put(live.stdout, "ready-only");
    assert.deepEqual(await evidence(live.stdout), [CFS]);
    assert.deepEqual(abstained((await triage(URP, ["--diagnose-file", file])).stdout), [ISR]);
    const scored = await options(URP, ["--diagnose-file", file]);
    assert.deepEqual(scored.data.observed_collectors, [CFS]);
    assert.equal(scored.data.options.find((entry) => entry.gate === "ask").solves_driver.startsWith(`Missing required read-only check(s): ${ISR}.`), true);
  } finally {
    await stage();
  }

  // Each explicit form of the telemetry counts, on the status or on the record.
  const explicit = {
    "an under-replicated count of zero": (item) => { item.status.underReplicatedPartitions = 0; },
    "an ISR shrink rate": (item) => { item.status.isrShrinkRate = 0.5; },
    "an in-sync replica count": (item) => { item.status.inSyncReplicas = 3; },
    "an in-sync replica list": (item) => { item.status.inSyncReplicas = [0, 1, 2]; },
    "partitions with replicas and an ISR": (item) => { item.status.partitions = [{ partition: 0, replicas: [0, 1, 2], isr: [0] }]; },
    "partitions with an empty ISR": (item) => { item.status.partitions = [{ partition: 0, replicas: [0, 1, 2], isr: [] }]; },
    "a count on the record": (item) => { item.underReplicatedPartitions = 1; },
  };
  for (const [label, edit] of Object.entries(explicit)) {
    const stdout = readyOnly(edit);
    assert.equal(verifyCollectorReceipt(ISR, ok(stdout), scope, { topic: "payments" }), true, label);
    assert.deepEqual(await evidence(forged(good.body, { "inspect-isr-status": stdout })), [CFS, ISR], label);
  }
});

test("a newer collector is bound to the environment's Kafka by name: no Kafka name, two Kafkas in one read, or a record that is only called the same, credit nothing", { timeout: 600000 }, async () => {
  const scope = LAB_SCOPE();
  // Two Kafka deployments, lab and payments, share the namespace kafka. This environment reads
  // that namespace and names neither of them. It has a registry, so only the Kafka name is missing.
  const SHARED = { environments: [{ name: "shared", trust: "read-only", kubeContext: "ctx-wave3-bare", namespace: "kafka", schemaRegistryUrl: registryUrl }] };
  const WIDE = "kubectl --context ctx-wave3-bare -n kafka";
  const unconfigured = (collector) => ({ collector, reason: "unconfigured-kafka", parameter: "kafka" });
  const abstention = (collector) => `Insufficient live evidence ${DASH} run ${collector} first. Named by plan_diagnostics.`;
  const every = (text, edit) => edited(text, (value) => { for (const item of value.items) edit(item); });

  const all = await startFixture({ byTool: { plan_diagnostics: planScript(ALL) } });
  const five = await startFixture({ byTool: { plan_diagnostics: planScript(NEWER_READS.map((item) => item.collector)) } });
  try {
    // (a) No Kafka name: the six newer collectors are skipped and keep their line. The three older ones read as before.
    const asked = REGISTRY_REQUESTS.length;
    const flags = { group: "orders-consumer", subject: "orders-value", topic: "orders" };
    const counted = registryFetch();
    const shared = await inProcess({ cluster: "shared", config: SHARED, symptom: URP, flags, verifierUrl: all.url, fetchImpl: counted.fetchImpl });
    assert.deepEqual(shared.calls, [`${WIDE} get pods -l strimzi.io/kind=Kafka -o wide`, `${WIDE} get pvc -l strimzi.io/kind=Kafka`, `${WIDE} get kafka -o json`]);
    assert.deepEqual(shared.body.mappedCollectors.map((item) => item.collector), OLDER);
    assert.deepEqual(shared.body.skipped, [ISR, TLS, ARGOCD, CFS, GROUP, SCHEMA].map(unconfigured));
    assert.deepEqual(shared.body.abstentions, [ISR, TLS, ARGOCD, CFS, GROUP, SCHEMA].map(abstention));
    assert.deepEqual([shared.body.observedCollectors, shared.body.unmappedCollectors], [OLDER, []]);
    assert.deepEqual([counted.log.length, REGISTRY_REQUESTS.length], [0, asked], "the registry was not asked");
    assert.deepEqual(await evidence(shared.body, "shared", SHARED), OLDER);
    assert.deepEqual(await evidence({ ...shared.body, observedCollectors: ALL }, "shared", SHARED), OLDER);
    // A missing parameter and a missing registry are said first, as before.
    const bare = await inProcess({ cluster: "bare", symptom: URP, flags: { subject: "orders-value" }, verifierUrl: all.url });
    assert.deepEqual(bare.body.skipped, [unconfigured(ISR), unconfigured(TLS), unconfigured(ARGOCD), unconfigured(CFS), { collector: GROUP, reason: "missing-parameter", parameter: "group_id" }, { collector: SCHEMA, reason: "unconfigured-registry", parameter: "schemaRegistryUrl" }]);
    assert.deepEqual(bare.body.observedCollectors, OLDER);

    // With the real verifier, through the CLI: nothing of the plan can run, so there is no plan, no read and no file to hand on.
    for (const [symptom, extra, collectors] of [[URP, [], [CFS, ISR]], [HANDSHAKE, [], [TLS]], [LAG, ["--group", "orders-consumer"], [GROUP]]]) {
      for (const dryRun of [[], ["--dry-run"]]) {
        const run = await diagnoseCli(["--cluster", "bare", "--symptom", symptom, ...extra, ...dryRun]);
        assert.equal(run.code, 1, `${symptom}\n${run.stderr}`);
        const body = JSON.parse(run.stdout);
        assert.deepEqual([body.ok, body.plan, body.mappedCollectors, body.unmappedCollectors], [false, null, [], []], symptom);
        assert.deepEqual(body.skipped, collectors.map(unconfigured), symptom);
        assert.deepEqual(body.abstentions, collectors.map(abstention), symptom);
        assert.match(body.reason, /needs the environment's kafka name, which is not set/, symptom);
        assert.equal(Object.hasOwn(body, "receipts"), false, symptom);
        assert.deepEqual(run.calls, [], symptom);
        const file = await put(run.stdout, "no-kafka");
        await assert.rejects(() => readDiagnoseEvidence(file, { cluster: "bare", namespace: "kafka", environment: BARE }), /Diagnose file has no receipts\.|A dry-run diagnose preview ran no commands/, symptom);
      }
    }
    const text = await harness(["diagnose", "--cluster", "bare", "--symptom", HANDSHAKE, ...places(), "--dir", ctx.runbooks]);
    assert.equal(text.code, 1);
    assert.ok(text.stdout.includes(`\nSkipped collectors (not run)\n- unconfigured-kafka (kafka): ${TLS}`), text.stdout);
    assert.ok(text.stdout.includes(`- Insufficient live evidence ${DASH} run ${TLS} first.`), text.stdout);

    // Replay: a good run of the named environment, handed to the one with no Kafka name, credits no newer collector.
    const good = await inProcess({ symptom: URP, flags: { group: "orders-consumer" }, verifierUrl: five.url });
    const newer = NEWER_READS.map((item) => item.collector);
    assert.deepEqual(good.body.observedCollectors, newer);
    assert.deepEqual(await evidence(good.body), newer);
    const relabelled = { ...structuredClone(good.body), cluster: "bare" };
    assert.deepEqual(await evidence(relabelled, "bare"), []);
    assert.deepEqual(await evidence({ ...structuredClone(good.body), cluster: "shared" }, "shared", SHARED), []);
    // The same file, written as if the read of the whole namespace had been run for it, with every hash worked out again.
    const widened = structuredClone(relabelled);
    for (const item of widened.receipts) item.literal = item.literal.replace("ctx-wave3-lab", "ctx-wave3-bare").replace("strimzi.io/cluster=lab", "strimzi.io/kind=Kafka");
    assert.deepEqual(await evidence(forged(widened, {}), "bare"), []);
    const schemaRun = await inProcess({ symptom: SERIALIZATION, flags: { subject: "orders-value" }, fetchImpl: registryFetch().fetchImpl });
    assert.deepEqual(schemaRun.body.observedCollectors, [SCHEMA]);
    assert.deepEqual(await evidence({ ...structuredClone(schemaRun.body), cluster: "shared" }, "shared", SHARED), []);
    const unnamedSchema = forged({ ...structuredClone(schemaRun.body), cluster: "shared" }, { "inspect-schema-compatibility": SCHEMA_PAYLOAD({ cluster: "shared", kafka: undefined }) });
    unnamedSchema.receipts[0].literal = `${SCHEMA_COMPATIBILITY_TOOL} {"cluster":"shared","namespace":"kafka","subject":"orders-value"}`;
    assert.deepEqual(await evidence(forged(unnamedSchema, {}), "shared", SHARED), []);

    // (b) One read that returns records of both Kafkas of the namespace credits nothing, however the other one is named.
    // 2. A record with no cluster label, annotation or kafka field that is only called what the Kafka is called credits nothing.
    const second = (item, how) => {
      const other = structuredClone(item);
      other.metadata.name = `payments-${item.metadata.name}`;
      if (how === "label") other.metadata.labels = { ...other.metadata.labels, "strimzi.io/cluster": "payments" };
      if (how === "annotation") {
        delete other.metadata.labels["strimzi.io/cluster"];
        other.metadata.annotations = { ...(other.metadata.annotations ?? {}), "strimzi.io/cluster": "payments" };
      }
      if (how === "field") {
        delete other.metadata.labels["strimzi.io/cluster"];
        other.kafka = "payments";
      }
      return other;
    };
    const unlabelled = (item) => { delete item.metadata.labels["strimzi.io/cluster"]; };
    for (const item of NEWER_READS) {
      const text = item.good();
      const params = NEWER_PARAMS[item.collector] ?? {};
      const others = newer.filter((id) => id !== item.collector);
      const bad = {
        "lab and payments, by label": edited(text, (value) => { value.items.push(second(value.items[0], "label")); }),
        "lab and payments, by annotation": edited(text, (value) => { value.items.push(second(value.items[0], "annotation")); }),
        "lab and payments, by kafka field": edited(text, (value) => { value.items.push(second(value.items[0], "field")); }),
        "payments first, then lab": edited(text, (value) => { value.items.unshift(second(value.items[0], "label")); }),
        "a label for lab and an annotation for payments": every(text, (record) => { record.metadata.annotations = { ...(record.metadata.annotations ?? {}), "strimzi.io/cluster": "payments" }; }),
        "no label, annotation or kafka field": every(text, unlabelled),
      };
      // The group read is of one group by name, so a record called lab is another group. For the rest, the name alone must not bind.
      if (item.collector !== GROUP) {
        bad["no label, and a name that is the Kafka's name"] = every(text, (record) => { unlabelled(record); record.metadata.name = "lab"; });
        bad["no labels at all, and a name that is the Kafka's name"] = every(text, (record) => { delete record.metadata.labels; record.metadata.name = "lab"; });
      }
      for (const [label, stdout] of Object.entries(bad)) {
        const at = `${item.collector}: ${label}`;
        assert.equal(verifyCollectorReceipt(item.collector, ok(stdout), scope, params), false, at);
        const { body } = await inProcess({ symptom: URP, flags: { group: "orders-consumer" }, verifierUrl: five.url, reads: { ...GOOD_READS, [item.read]: stdout } });
        assert.equal(body.receipts.some((receipt) => receipt.nodeId === item.nodeId && receipt.receipt.return_code === 0), true, at);
        assert.deepEqual(body.observedCollectors, others, at);
        assert.deepEqual(await evidence(body), others, at);
        assert.deepEqual(await evidence({ ...body, observedCollectors: newer }), others, at);
        assert.deepEqual(await evidence(forged(good.body, { [item.nodeId]: stdout })), others, at);
      }
      // What does bind: the cluster label, the kafka field, or the cluster annotation on a record with no cluster label.
      const bound = {
        "the kafka field": every(text, (record) => { unlabelled(record); record.kafka = "lab"; }),
        "the cluster annotation": every(text, (record) => { unlabelled(record); record.metadata.annotations = { ...(record.metadata.annotations ?? {}), "strimzi.io/cluster": "lab" }; }),
        "the label and the annotation, both lab": every(text, (record) => { record.metadata.annotations = { ...(record.metadata.annotations ?? {}), "strimzi.io/cluster": "lab" }; }),
      };
      for (const [label, stdout] of Object.entries(bound)) {
        assert.equal(verifyCollectorReceipt(item.collector, ok(stdout), scope, params), true, `${item.collector}: ${label}`);
        assert.deepEqual(await evidence(forged(good.body, { [item.nodeId]: stdout })), newer, `${item.collector}: ${label}`);
      }
    }
    // The fixed cases of the review: an unlabelled Certificate and an unlabelled Application, each called lab.
    const certificate = JSON.stringify({ apiVersion: "cert-manager.io/v1", kind: "Certificate", metadata: { name: "lab", namespace: "kafka" }, spec: { dnsNames: ["lab-kafka-bootstrap.kafka.svc"], issuerRef: { kind: "ClusterIssuer", name: "internal-ca" } }, status: { notAfter: "2027-03-01T10:00:00Z", renewalTime: "2027-02-01T10:00:00Z" } });
    const application = JSON.stringify({ apiVersion: "argoproj.io/v1alpha1", kind: "Application", metadata: { name: "lab", namespace: "kafka" }, spec: { source: { repoURL: "https://git.example.com/platform/kafka-gitops.git", path: "lab" }, destination: { namespace: "kafka" } }, status: { sync: { status: "Synced", revision: "0123456789abcdef0123456789abcdef01234567" } } });
    for (const [collector, nodeId, read, stdout] of [[TLS, "inspect-tls-cert-metadata", "certificates", certificate], [ARGOCD, "inspect-argocd-sync-drift", "applications", application]]) {
      const others = newer.filter((id) => id !== collector);
      const labelled = edited(stdout, (value) => { value.metadata.labels = { "strimzi.io/cluster": "lab" }; });
      assert.equal(verifyCollectorReceipt(collector, ok(labelled), scope, {}), true, `${collector}: the same record with its cluster label`);
      for (const text of [stdout, JSON.stringify({ apiVersion: "v1", kind: "List", items: [JSON.parse(stdout)] })]) {
        assert.equal(verifyCollectorReceipt(collector, ok(text), scope, {}), false, collector);
        const { body } = await inProcess({ symptom: URP, flags: { group: "orders-consumer" }, verifierUrl: five.url, reads: { ...GOOD_READS, [read]: text } });
        assert.deepEqual(body.observedCollectors, others, collector);
        assert.deepEqual(await evidence({ ...body, observedCollectors: newer }), others, collector);
        assert.deepEqual(await evidence(forged(good.body, { [nodeId]: text })), others, collector);
      }
    }
    // A Kafka resource is the one kind whose own name says which Kafka it is.
    const kafkaCerts = (name) => JSON.stringify({ apiVersion: "kafka.strimzi.io/v1beta2", kind: "Kafka", metadata: { name, namespace: "kafka" }, status: { notAfter: "2027-03-01T10:00:00Z", issuer: "CN=cluster-ca" } });
    assert.equal(verifyCollectorReceipt(TLS, ok(kafkaCerts("lab")), scope, {}), true);
    assert.equal(verifyCollectorReceipt(TLS, ok(kafkaCerts("payments")), scope, {}), false);
    // An Application bound by its label still has to deploy into the environment's namespace.
    assert.equal(verifyCollectorReceipt(ARGOCD, ok(edited(recorded["applications.json"], (value) => { value.items[0].spec.destination.namespace = "payments"; })), scope, {}), false);
  } finally {
    await all.close();
    await five.close();
  }
});

test("a redaction mark or a private key marker on stderr credits nothing, whatever stdout holds", { timeout: 600000 }, async () => {
  const scope = LAB_SCOPE();
  const newer = [...NEWER_READS.map((item) => item.collector), SCHEMA];
  const fixture = await startFixture({ byTool: { plan_diagnostics: planScript(newer) } });
  try {
    const flags = { group: "orders-consumer", subject: "orders-value" };
    const good = await inProcess({ symptom: URP, flags, verifierUrl: fixture.url, fetchImpl: registryFetch().fetchImpl });
    assert.deepEqual(good.body.observedCollectors, newer);
    assert.deepEqual(good.body.receipts.map((item) => [item.receipt.return_code, item.receipt.stderr]), newer.map(() => [0, ""]));
    const marks = {
      "a redaction mark": "Warning: the value of spec.privateKey was [redacted]\n",
      "a redaction mark alone": "[redacted]",
      "a private key marker": `warning: skipped\n${SECRET_KEY}\nc3ludGhldGlj\n`,
    };
    const cases = [...NEWER_READS.map((item) => ({ ...item, stdout: item.good() })), { collector: SCHEMA, nodeId: "inspect-schema-compatibility", read: null, stdout: SCHEMA_PAYLOAD() }];
    for (const item of cases) {
      const params = NEWER_PARAMS[item.collector] ?? {};
      const others = newer.filter((id) => id !== item.collector);
      // The read itself is whole and bound: with a clean stderr, or a plain warning on it, it counts.
      assert.equal(verifyCollectorReceipt(item.collector, { return_code: 0, stdout: item.stdout, stderr: "" }, scope, params), true, item.collector);
      assert.equal(verifyCollectorReceipt(item.collector, { return_code: 0, stdout: item.stdout, stderr: "Warning: v1beta1 is deprecated\n" }, scope, params), true, item.collector);
      assert.equal(verifyCollectorReceipt(item.collector, { return_code: 0, stdout: item.stdout }, scope, params), true, `${item.collector} with no stderr`);
      assert.equal(verifyCollectorReceipt(item.collector, { return_code: 0, stdout: item.stdout, stderr: 7 }, scope, params), true, `${item.collector} with a stderr that is not text`);
      for (const [label, stderr] of Object.entries(marks)) {
        const at = `${item.collector}: ${label} on stderr`;
        assert.equal(verifyCollectorReceipt(item.collector, { return_code: 0, stdout: item.stdout, stderr }, scope, params), false, at);
        // Through diagnose: the read exits 0 with its whole answer on stdout and the mark on stderr.
        const run = await inProcess({
          symptom: URP,
          flags,
          verifierUrl: fixture.url,
          fetchImpl: registryFetch().fetchImpl,
          ...(item.read ? { stderrs: { [item.read]: stderr } } : { runTool: async () => ({ return_code: 0, stdout: item.stdout, stderr }) }),
        });
        const receipt = run.body.receipts.find((entry) => entry.nodeId === item.nodeId).receipt;
        assert.deepEqual([receipt.return_code, receipt.stdout], [0, item.stdout], at);
        assert.match(receipt.stderr, /\[redacted\]/, at);
        assert.equal(run.printed.includes("PRIVATE KEY"), false, at);
        assert.deepEqual(run.body.observedCollectors, others, at);
        // Through the file: the run's own output, the same with the claim added, and a good file with the stderr swapped.
        assert.deepEqual(await evidence(run.body), others, at);
        assert.deepEqual(await evidence({ ...run.body, observedCollectors: newer }), others, at);
        assert.deepEqual(await evidence(forged(good.body, { [item.nodeId]: { stderr } })), others, at);
      }
      assert.deepEqual(await evidence(forged(good.body, { [item.nodeId]: { stderr: "Warning: v1beta1 is deprecated\n" } })), newer, `${item.collector}: a plain warning in the file`);
    }
  } finally {
    await fixture.close();
  }

  // The three older collectors: a private key marker on stderr is refused for them too. A redaction mark there is not, as before.
  const crash = await inProcess({ symptom: CRASHLOOP });
  assert.deepEqual(crash.body.observedCollectors, [STORAGE, BROKER]);
  for (const [collector, stdout] of [[BROKER, recorded["pods-wide.txt"]], [STORAGE, recorded["pvc.txt"]], [OWNERSHIP, KAFKA_CR]]) {
    assert.equal(verifyCollectorReceipt(collector, { return_code: 0, stdout, stderr: `${SECRET_KEY}\n` }, scope, {}), false, collector);
    assert.equal(verifyCollectorReceipt(collector, { return_code: 0, stdout, stderr: `${SECRET_KEY}\n` }, null, {}), false, `${collector} with no scope`);
    assert.equal(verifyCollectorReceipt(collector, { return_code: 0, stdout, stderr: "Warning: [redacted]\n" }, scope, {}), true, collector);
  }
  assert.deepEqual(await evidence(forged(crash.body, { "inspect-storage-status": { stderr: `${SECRET_KEY}\n` } })), [BROKER]);
  assert.deepEqual(await evidence(forged(crash.body, { "inspect-broker-health": { stderr: `${SECRET_KEY}\n` } })), [STORAGE]);
});

// ---- 4. what was run, over the whole file -----------------------------------------------------------

test("no collector read a Secret, ran a command in a container or sent anything but a GET", () => {
  assert.equal(ALL_KUBECTL.length > 50, true, `the file ran ${ALL_KUBECTL.length} kubectl reads`);
  for (const line of ALL_KUBECTL) {
    assert.match(line, /^kubectl --context ctx-wave3-(?:lab|bare|remote) -n kafka get (?:pods|pvc|kafka|kafkatopics|certificates|applications\.argoproj\.io|kafkaconsumergroups)(?: |$)/, line);
    assert.doesNotMatch(line, /secret/i, line);
    assert.doesNotMatch(line, /\b(?:exec|cp|attach|port-forward|debug|run|apply|delete|patch|edit|create|replace|scale|rollout)\b/, line);
  }
  const resources = new Set(ALL_KUBECTL.map((line) => / get ([a-z.]+)/.exec(line)[1]));
  assert.deepEqual([...resources].sort(), ["applications.argoproj.io", "certificates", "kafka", "kafkaconsumergroups", "kafkatopics", "pods", "pvc"]);
  assert.equal(REGISTRY_REQUESTS.length >= 8, true, String(REGISTRY_REQUESTS.length));
  for (const request of REGISTRY_REQUESTS) {
    assert.equal(request.method, "GET", JSON.stringify(request));
    assert.match(request.url, /^\/config(?:\/[A-Za-z0-9._-]+)?$|^\/subjects\/[A-Za-z0-9._-]+\/versions$/, request.url);
  }
});

test("observedCollectors credits a receipt only for the environment it is given", () => {
  const built = { source: "ontology", mappedCollectors: [
    { collector: BROKER, nodeId: "inspect-broker-health", covers: "x" },
    { collector: ISR, nodeId: "inspect-isr-status", covers: "x", params: { topic: "orders" } },
  ] };
  const result = { receipts: [
    { nodeId: "inspect-broker-health", failureClass: null, receipt: ok(recorded["pods-wide.txt"]) },
    { nodeId: "inspect-isr-status", failureClass: null, receipt: ok(recorded["kafkatopics.json"]) },
  ] };
  assert.deepEqual(observedCollectors(built, result, LAB), [BROKER, ISR]);
  // With no environment there is nothing to bind the newer read to.
  assert.deepEqual(observedCollectors(built, result), [BROKER]);
  assert.deepEqual(observedCollectors(built, result, { ...LAB, namespace: "kafka-2" }), [BROKER]);
  assert.deepEqual(observedCollectors(built, result, { ...LAB, kafka: "payments" }), [BROKER]);
  assert.deepEqual(observedCollectors(built, result, { ...LAB, kubeContext: "not a context" }), [BROKER]);
  assert.deepEqual(observedCollectors({ ...built, source: "runbook" }, result, LAB), []);
});

});
