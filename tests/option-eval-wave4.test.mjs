// Option scoring, wave 4 (#97): closed-loop hindsight over option-eval rows in `memory dream`.
// Per-option provenance on a row, one count for the trace line and the action row of one
// evaluation, outcomes joined on four keys, clamps kept apart from outcomes, and the
// decision-alternatives candidate with its apply. No test reads a cluster, and the only
// server is a verifier fixture on 127.0.0.1. Synthetic secrets are built at run time.

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdir, mkdtemp, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { recordIncident } from "../src/incidents-memory.mjs";
import { collectKnowledge, renderKnowledgePage } from "../src/knowledge-page.mjs";
import {
  applyDreamItem,
  calibrateOptionEvals,
  collectDreamSources,
  dismissDreamItem,
  DREAM_KINDS,
  dreamCandidates,
  dreamItemRevision,
  dreamSentences,
  formatDreamResult,
  frameDreamInbox,
  gateDreamItem,
  hindsightOf,
  HIGH_SOLVES_PCT,
  optionEvalOutcomes,
  readDreamInbox,
  runDreamConsolidation,
} from "../src/memory-dream.mjs";
import { appendSessionTrace, buildTraceEntry, MAX_LINE_BYTES, OPTION_EVAL_TARGET_KINDS, OPTION_EVAL_VERBS, optionEvalSummary } from "../src/memory-traces.mjs";
import { appendAction, appendDecision, digestOptionCalibration, readDecisions, readDigests, UNTRUSTED_MEMORY_BEGIN, UNTRUSTED_MEMORY_END, writeDigest } from "../src/memory.mjs";
import { applyUnifiedDiff, astHasSecret, canonicalHypothesisKey, canonicalOption, describeOption, diffIsClean, isForbiddenKind, hashOptionChange, hashOptionPatch, manifestIsClean, parseStrictYamlDocs, hashOptionHypothesis, hashOptionKind, hashOptionNamespace, hashOptionTarget, isBareCommand, optionChangeRevision, optionEvalFields, recordOptionEval } from "../src/option-eval-trace.mjs";
import { scrubText } from "../src/scrub.mjs";
import { createHash } from "node:crypto";
import { createServer } from "node:http";
import { readdir } from "node:fs/promises";
import writeGate from "../.pi/extensions/write-gate.js";
import { askOptionsJson, evaluateAskOptions, MAX_ASK_OPTIONS } from "../src/ask-options.mjs";
import { listEnvironments } from "../src/environments.mjs";
import { runProposal } from "../src/gitops.mjs";
import { RISK_PROBES } from "../src/option-scorer.mjs";
import { NOW as PROPOSAL_NOW, topic as proposalTopic, workspace } from "./gitops-fixture.mjs";
import { NO_OPTION_EVAL_ENV } from "./option-eval-fixture.mjs";
import { startFixture } from "./verifier-fixture.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const NOW = new Date("2026-12-10T12:00:00.000Z");
const SINCE = new Date("2026-12-03T12:00:00.000Z");
const at = (iso) => new Date(iso);
const GH_TOKEN = `${"gh"}${"p"}_${"A".repeat(36)}`;
const PROSE = "the operator wrote this sentence and no row may hold it";
const DOWN = { verifierUrl: "http://127.0.0.1:9", verifier: { timeoutMs: 300 } };
const BACKENDS = ["deterministic", "local-logprobs", "jev"];

const SUMMARY = { backend: "local-logprobs", option_count: 3, selectable_count: 2, risk_pct: 45, solves_pct: 35, epistemic_cap_pct: 57, operator: "approved" };
const DELETE_0 = "kubectl delete pod lab-broker-0 -n kafka";
const DELETE_2 = "kubectl delete pod lab-broker-2 -n kafka";
const RESTART = "kubectl rollout restart statefulset/lab-kafka -n kafka";
const DELETE_PVC = "kubectl delete pvc data-lab-broker-0 -n kafka";
const INCIDENT = "inc_lab.w4-01";

async function tempDir(label) {
  return mkdtemp(path.join(tmpdir(), `kafka-sre-w4-${label}-`));
}

async function fileText(file) {
  try {
    return await readFile(file, "utf8");
  } catch (error) {
    if (error.code === "ENOENT") return "";
    throw error;
  }
}

function runNode(args, { env = {} } = {}) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, args, { cwd: root, env: { PATH: process.env.PATH, ...NO_OPTION_EVAL_ENV, ...env }, stdio: ["ignore", "pipe", "pipe"] });
    let stdout = "";
    let stderr = "";
    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    child.stdout.on("data", (chunk) => { stdout += chunk; });
    child.stderr.on("data", (chunk) => { stderr += chunk; });
    const timer = setTimeout(() => { child.kill("SIGKILL"); reject(new Error(`timeout ${args.join(" ")}\n${stderr}`)); }, 60000);
    child.on("error", (error) => { clearTimeout(timer); reject(error); });
    child.on("close", (code) => { clearTimeout(timer); resolve({ code, stdout, stderr }); });
  });
}

const asked = (url) => ({ verifierUrl: url, verifier: { timeoutMs: 20000 } });

// One candidate of a summary, as optionEvalFields would write it.
function candidate(hypothesis, resource, solves, extra = {}) {
  return { hypothesis, ...(resource ? { target: { kind: "pod", namespace: "kafka", resource } } : {}), risk_pct: 45, solves_pct: solves, blocked: false, ...extra };
}

function summaryOf(backend, candidates, extra = {}) {
  return {
    backend,
    option_count: candidates.length,
    selectable_count: candidates.filter((item) => !item.blocked).length,
    risk_pct: 45,
    solves_pct: candidates[0]?.solves_pct ?? 0,
    epistemic_cap_pct: 90,
    operator: "shown",
    ...(candidates.length ? { candidates } : {}),
    ...extra,
  };
}

async function evaluation(dir, optionEval, { when = "2026-12-08T10:00:00Z", incidentId, correlationId, source = "pi", environment = "lab", trace = true, action = true } = {}) {
  return recordOptionEval({
    actionDir: action ? dir : null,
    traceDir: trace ? dir : null,
    source,
    sessionId: `${source}-w4`,
    environment,
    incidentId,
    correlationId,
    gateAction: "ask",
    optionEval,
    now: at(when),
  });
}

// The episode every correlation test is about: broker-0 only, one option ruled out, one check that held.
async function episode(dir, extra = {}) {
  return recordIncident(dir, {
    id: INCIDENT,
    environment: "lab",
    started_at: "2026-12-08T09:00:00.000Z",
    resolved_at: "2026-12-08T15:00:00.000Z",
    root_cause: "The data disk of one broker filled up.",
    resources: ["Pod/lab-broker-0"],
    finding_keys: ["lab-broker-0|Pod|NotReady"],
    ruled_out: [`${DELETE_0} did not bring the broker back`],
    verified_checks: [RESTART],
    ...extra,
  }, { now: at("2026-12-08T16:00:00Z") });
}

const sourcesOf = (dir, extra = {}) => collectDreamSources(dir, { env: "lab", since: SINCE, now: NOW, ...extra });

function assertBucket(bucket, label) {
  assert.deepEqual(Object.keys(bucket), ["evaluations", "totalOptions", "selectable", "blocked", "outcomes", "clamps"], label);
  assert.deepEqual(Object.keys(bucket.outcomes), ["matched", "unknown", "ruledOut", "resolved", "highSolvesMatched", "overconfident", "overconfidentRate"], label);
  assert.deepEqual(Object.keys(bucket.clamps), ["blocked", "decFence", "incFence", "subsequentGateRefusals"], label);
  assert.equal(bucket.outcomes.matched, bucket.outcomes.ruledOut + bucket.outcomes.resolved, `${label}: matched is ruledOut + resolved`);
  assert.equal(bucket.totalOptions, bucket.outcomes.matched + bucket.outcomes.unknown, `${label}: every option is matched or unknown`);
  assert.equal(bucket.totalOptions, bucket.selectable + bucket.blocked, `${label}: every option is selectable or blocked`);
  const want = bucket.outcomes.highSolvesMatched > 0 ? Number((bucket.outcomes.overconfident / bucket.outcomes.highSolvesMatched).toFixed(4)) : null;
  assert.equal(bucket.outcomes.overconfidentRate, want, `${label}: the rate`);
}

// ---- 1. the row ----------------------------------------------------------------------------------------------

test("option_eval takes fence counts, decision ids and candidates, each checked, and stays what it was without them", () => {
  assert.deepEqual(optionEvalSummary(SUMMARY), SUMMARY);
  assert.deepEqual(Object.keys(optionEvalSummary({ ...SUMMARY, label: "Delete the pod", driver: PROSE })), Object.keys(SUMMARY));

  const full = {
    ...SUMMARY,
    dec_fence_count: 1,
    inc_fence_count: 0,
    decision_ids: ["DEC-2026-001"],
    candidates: [
      { hypothesis: DELETE_0, target: { kind: "pod", namespace: "kafka", resource: "lab-broker-0" }, risk_pct: 45, solves_pct: 80, blocked: false, is_diagnostic: false, dec_fenced: true, inc_fenced: false, decision_ids: ["DEC-2026-001"] },
      { hypothesis: "gitops apply KafkaTopic/orders", risk_pct: 25, solves_pct: 35, blocked: true },
    ],
  };
  assert.deepEqual(optionEvalSummary(full), full);
  assert.deepEqual(Object.keys(optionEvalSummary(full)), [...Object.keys(SUMMARY), "dec_fence_count", "inc_fence_count", "decision_ids", "candidates"]);
  // What is not listed is dropped, at every level, and an empty target or id list is left out.
  const noisy = { ...SUMMARY, candidates: [{ hypothesis: "restart-broker", label: PROSE, riskDriver: PROSE, target: { note: PROSE }, decision_ids: [], risk_pct: 1, solves_pct: 2, blocked: false }] };
  assert.deepEqual(optionEvalSummary(noisy).candidates, [{ hypothesis: "restart-broker", risk_pct: 1, solves_pct: 2, blocked: false }]);
  assert.equal(JSON.stringify(optionEvalSummary(noisy)).includes(PROSE), false);

  const one = (fields) => ({ ...SUMMARY, candidates: [{ hypothesis: DELETE_0, risk_pct: 45, solves_pct: 80, blocked: false, ...fields }] });
  const hole = [];
  hole.length = 1;
  const many = Array.from({ length: 33 }, () => ({ hypothesis: "x", risk_pct: 1, solves_pct: 1, blocked: false }));
  for (const [name, bad] of Object.entries({
    "a fence count over the cap": { ...SUMMARY, dec_fence_count: 33 },
    "a fence count that is not whole": { ...SUMMARY, inc_fence_count: 1.5 },
    "an id that is not a decision id": { ...SUMMARY, decision_ids: ["DEC-1"] },
    "an empty id list": { ...SUMMARY, decision_ids: [] },
    "nine ids": { ...SUMMARY, decision_ids: Array.from({ length: 9 }, (_, i) => `DEC-2026-00${i + 1}`) },
    "ids that are not a list": { ...SUMMARY, decision_ids: "DEC-2026-001" },
    "candidates that are not a list": { ...SUMMARY, candidates: { 0: {} } },
    "no candidate": { ...SUMMARY, candidates: [] },
    "33 candidates": { ...SUMMARY, candidates: many },
    "a hole in the list": { ...SUMMARY, candidates: hole },
    "a candidate that is a list": { ...SUMMARY, candidates: [[]] },
    "no hypothesis": { ...SUMMARY, candidates: [{ risk_pct: 1, solves_pct: 1, blocked: false }] },
    "an empty hypothesis": one({ hypothesis: "" }),
    "a hypothesis of 161 characters": one({ hypothesis: "x".repeat(161) }),
    "a hypothesis of two lines": one({ hypothesis: "kubectl get pods\nkubectl delete pod x" }),
    "a hypothesis with a control character": one({ hypothesis: "kubectl get\u0007pods" }),
    "a hypothesis the scrubber changes": one({ hypothesis: `kubectl get pods --token=${GH_TOKEN}` }),
    "a hypothesis that is not text": one({ hypothesis: 7 }),
    "a target that is a list": one({ target: [] }),
    "a target part with a space": one({ target: { resource: "lab broker" } }),
    "a target part that is too long": one({ target: { kind: "x".repeat(129) } }),
    "a target part that is not text": one({ target: { namespace: 3 } }),
    "a percent out of range": one({ solves_pct: 101 }),
    "no risk": one({ risk_pct: undefined }),
    "blocked that is not true or false": one({ blocked: "no" }),
    "a flag that is not true or false": one({ dec_fenced: 1 }),
    "a candidate id that is not one": one({ decision_ids: ["inc_lab.x"] }),
  })) assert.equal(optionEvalSummary(bad), null, name);

  // No getter is called: not on the summary, not on the list, not on a candidate, not on its target.
  let reads = 0;
  const trap = (holder, name) => Object.defineProperty(holder, name, { enumerable: true, get() { reads += 1; return 1; } });
  const hidden = (holder, name, value) => Object.defineProperty(holder, name, { enumerable: false, value });
  const base = () => ({ hypothesis: DELETE_0, target: { resource: "lab-broker-0" }, risk_pct: 45, solves_pct: 80, blocked: false });
  const trapped = [
    trap({ ...SUMMARY }, "candidates"),
    trap({ ...SUMMARY }, "dec_fence_count"),
    trap({ ...SUMMARY }, "decision_ids"),
    { ...SUMMARY, candidates: trap([base()], "0") },
    { ...SUMMARY, decision_ids: trap(["DEC-2026-001"], "0") },
    { ...SUMMARY, candidates: [trap(base(), "hypothesis")] },
    { ...SUMMARY, candidates: [trap(base(), "solves_pct")] },
    { ...SUMMARY, candidates: [{ ...base(), target: trap({}, "resource") }] },
    { ...SUMMARY, candidates: [{ ...base(), decision_ids: trap([], "0") }] },
    // A field that is there and cannot be listed is refused too.
    hidden({ ...SUMMARY }, "candidates", [base()]),
    { ...SUMMARY, candidates: [hidden({ risk_pct: 45, solves_pct: 80, blocked: false }, "hypothesis", DELETE_0)] },
  ];
  for (const [index, value] of trapped.entries()) assert.equal(optionEvalSummary(value), null, `trap ${index}`);
  assert.equal(reads, 0, "no getter is called");

  // A trace row keeps the candidates of a valid summary and none of an invalid one.
  const row = buildTraceEntry({ session_id: "s1", source: "pi", kind: "option-eval", environment: "lab", option_eval: full }, NOW);
  assert.deepEqual(row.option_eval, full);
  assert.equal(Object.hasOwn(buildTraceEntry({ session_id: "s1", source: "pi", kind: "option-eval", option_eval: one({ hypothesis: "" }) }, NOW), "option_eval"), false);
});

test("the trace module is still a leaf: the scrubber and Node, nothing else", async () => {
  const source = await readFile(path.join(root, "src", "memory-traces.mjs"), "utf8");
  const imports = [...source.matchAll(/^import [^\n]* from "([^"]+)";$/gm)].map((match) => match[1]);
  assert.deepEqual(imports.filter((name) => !name.startsWith("node:")), ["./scrub.mjs"]);
  assert.equal(/\bimport\(/.test(source), false);
  assert.equal(/\brequire\(/.test(source), false);
  assert.equal([...source.matchAll(/ from "([^"]+)"/g)].every((match) => match[1] === "./scrub.mjs" || match[1].startsWith("node:")), true);
});

test("optionEvalFields adds provenance only when there is some, and never a label or a driver", async () => {
  const score = (extra = {}) => ({ backend: "jev", riskPercent: 45, solvesPercent: 35, ceilingPercent: 57, hardBlocked: false, riskDriver: PROSE, solvesDriver: PROSE, ...extra });
  // The mock entries of wave 3: no option, no ids. The same seven keys.
  const bare = [
    { label: `Read ${PROSE}`, selectable: true, score: score({ riskPercent: 0, solvesPercent: 80, ceilingPercent: 90 }) },
    { label: "Delete", selectable: true, score: score() },
    { label: "Refused", selectable: false, score: score({ riskPercent: 100, solvesPercent: 0, ceilingPercent: 35, hardBlocked: true }) },
  ];
  assert.deepEqual(optionEvalFields({ entries: bare, operator: "shown" }), { backend: "jev", option_count: 3, selectable_count: 2, risk_pct: 0, solves_pct: 80, epistemic_cap_pct: 90, operator: "shown" });
  assert.deepEqual(optionEvalFields({ entries: bare.map((entry) => ({ ...entry, score: { ...entry.score, decisionIds: [], incidentIds: [], memoryIncomplete: false } })), operator: "shown" }),
    { backend: "jev", option_count: 3, selectable_count: 2, risk_pct: 0, solves_pct: 80, epistemic_cap_pct: 90, operator: "shown" });

  // Fences are counted, and ids are named once, at most eight, and only when they are decision ids.
  const fenced = [
    { selectable: true, score: score({ decisionIds: ["DEC-2026-002", "DEC-2026-001", "not an id"], incidentIds: ["inc_lab.w4-01"] }) },
    { selectable: true, score: score({ decisionIds: ["DEC-2026-001"] }) },
    { selectable: true, score: score({ memoryIncomplete: true }) },
    { selectable: true, score: score() },
  ];
  const counted = optionEvalFields({ entries: fenced, operator: "shown" });
  assert.deepEqual([counted.dec_fence_count, counted.inc_fence_count, counted.decision_ids], [3, 1, ["DEC-2026-002", "DEC-2026-001"]]);
  assert.equal(Object.hasOwn(counted, "candidates"), false, "no structured option, no candidates");
  const nine = optionEvalFields({ entries: [{ selectable: true, score: score({ decisionIds: Array.from({ length: 12 }, (_, i) => `DEC-2026-0${10 + i}`) }) }], operator: "shown" });
  assert.equal(nine.decision_ids.length, 8);
  assert.deepEqual(Object.keys(optionEvalFields({ entries: [{ selectable: true, score: score({ incidentIds: ["inc_lab.w4-01"] }) }], operator: "shown" })).slice(-1), ["inc_fence_count"]);

  // A structured option gives a candidate: the command as one line, without the path of its tool
  // and without the flags that only say where it runs, and what it points at.
  const manifest = "apiVersion: kafka.strimzi.io/v1beta2\nkind: KafkaTopic\nmetadata:\n  name: orders\n  namespace: kafka\n  labels:\n    name: not-this\nspec:\n  partitions: 6\n";
  const paymentsDiff = "--- a/topic.yaml\n+++ b/topic.yaml\n@@ -1,5 +1,5 @@\n kind: KafkaTopic\n metadata:\n   name: payments\n spec:\n-  partitions: 3\n+  partitions: 6\n";
  const entries = [
    { label: `Delete ${PROSE}`, selectable: true, option: { kind: "command", label: PROSE, command: "  /usr/local/bin/kubectl --context ctx-lab   delete pod lab-broker-0 -n kafka " }, score: score({ solvesPercent: 80, decisionIds: ["DEC-2026-001"], incidentIds: ["inc_lab.w4-01"] }) },
    { label: PROSE, selectable: true, option: { command: ["kubectl", "-n", "kafka", "rollout", "restart", "statefulset/lab-kafka"] }, score: score({ isDiagnostic: false }) },
    { label: PROSE, selectable: true, option: { command: "kubectl logs lab-broker-1 -n kafka --tail 50" }, score: score({ isDiagnostic: true, riskPercent: 0 }) },
    { label: PROSE, selectable: true, option: { command: "./bin/kafka-topics.sh --bootstrap-server lab:9092 --delete --topic orders" }, score: score() },
    { label: PROSE, selectable: true, option: { command: "helm rollback lab-kafka 3 --namespace kafka" }, score: score() },
    { label: PROSE, selectable: true, option: { kind: "gitops-proposal", proposed: manifest, label: PROSE }, score: score() },
    { label: PROSE, selectable: true, option: { manifest, operation: "delete" }, score: score() },
    { label: PROSE, selectable: true, option: { diff: paymentsDiff }, score: score() },
    { label: PROSE, selectable: false, option: { kind: "mcp-tool", toolName: "mcp__kafka__delete_topic", input: { topic: "orders", namespace: "kafka", note: PROSE } }, score: score({ hardBlocked: true, riskPercent: 100, solvesPercent: 0 }) },
    { label: PROSE, selectable: true, option: { hypothesis: "  restart-broker  ", target: { kind: "Pod", resource: "lab-broker-0", note: PROSE }, command: "kubectl get pods" }, score: score() },
    // No clean key: a label alone, a command the scrubber changes, a thing that is not an option.
    { label: "Only a label", selectable: true, option: { label: `Label ${PROSE}`, summary: PROSE }, score: score() },
    { label: PROSE, selectable: true, option: { command: `kubectl get pods --token=${GH_TOKEN}` }, score: score() },
    { label: PROSE, selectable: true, option: "kubectl get pods", score: score() },
    { label: PROSE, selectable: true, score: score() },
  ];
  const fields = optionEvalFields({ entries, operator: "shown" });
  assert.deepEqual([fields.option_count, fields.selectable_count, fields.dec_fence_count, fields.inc_fence_count, fields.decision_ids], [14, 13, 1, 1, ["DEC-2026-001"]]);
  assert.deepEqual(fields.candidates, [
    { hypothesis: DELETE_0, target: { kind: "pod", namespace: "kafka", resource: "lab-broker-0" }, risk_pct: 45, solves_pct: 80, blocked: false, dec_fenced: true, inc_fenced: true, decision_ids: ["DEC-2026-001"] },
    { hypothesis: "kubectl -n kafka rollout restart statefulset/lab-kafka", target: { kind: "statefulset", namespace: "kafka", resource: "lab-kafka" }, risk_pct: 45, solves_pct: 35, blocked: false },
    { hypothesis: "kubectl logs lab-broker-1 -n kafka --tail 50", target: { kind: "pod", namespace: "kafka", resource: "lab-broker-1" }, risk_pct: 0, solves_pct: 35, blocked: false, is_diagnostic: true },
    { hypothesis: "kafka-topics.sh --bootstrap-server lab:9092 --delete --topic orders", target: { kind: "topic", resource: "orders" }, risk_pct: 45, solves_pct: 35, blocked: false },
    { hypothesis: "helm rollback lab-kafka 3 --namespace kafka", target: { kind: "release", namespace: "kafka", resource: "lab-kafka" }, risk_pct: 45, solves_pct: 35, blocked: false },
    // A GitOps option also holds the fingerprint of its manifest, or of its diff when a diff is all there is, and no word of either.
    { hypothesis: "gitops apply KafkaTopic/orders", change_sha256: hashOptionChange(manifest), target: { kind: "KafkaTopic", namespace: "kafka", resource: "orders" }, risk_pct: 45, solves_pct: 35, blocked: false },
    { hypothesis: "gitops delete KafkaTopic/orders", change_sha256: hashOptionChange(manifest), target: { kind: "KafkaTopic", namespace: "kafka", resource: "orders" }, risk_pct: 45, solves_pct: 35, blocked: false },
    { hypothesis: "gitops apply KafkaTopic/payments", change_sha256: hashOptionPatch(paymentsDiff), target: { kind: "KafkaTopic", resource: "payments" }, risk_pct: 45, solves_pct: 35, blocked: false },
    { hypothesis: "tool mcp__kafka__delete_topic", target: { kind: "topic", namespace: "kafka", resource: "orders" }, risk_pct: 100, solves_pct: 0, blocked: true },
    { hypothesis: "restart-broker", target: { kind: "Pod", resource: "lab-broker-0" }, risk_pct: 45, solves_pct: 35, blocked: false },
  ]);
  for (const leak of [PROSE, "Only a label", GH_TOKEN, "ctx-lab", "/usr/local/bin", "riskDriver", "solvesDriver", "label"]) assert.equal(JSON.stringify(fields).includes(leak), false, leak);
  assert.deepEqual(optionEvalSummary(fields), fields, "what is built is what the row check keeps");

  // A command too long to keep is named by its tool, its verb and what it is about. One with nothing to name gives no candidate.
  const long = optionEvalFields({ entries: [
    { selectable: true, option: { command: `kubectl delete pod lab-broker-0 -n kafka ${"--selector app=kafka ".repeat(12)}` }, score: score() },
    { selectable: true, option: { command: `kubectl apply ${"-f some/long/path/file.yaml ".repeat(12)}` }, score: score() },
  ], operator: "shown" });
  assert.deepEqual(long.candidates.map((item) => item.hypothesis), ["kubectl delete pod/lab-broker-0"]);

  // Candidates that would not fit a trace line are left out. The counts stay.
  const wide = Array.from({ length: 32 }, (_, i) => ({ selectable: true, option: { hypothesis: `${"h".repeat(150)} ${i}`, target: { kind: "k".repeat(120), namespace: "n".repeat(120), resource: `${"r".repeat(120)}${i}` } }, score: score({ decisionIds: ["DEC-2026-001"] }) }));
  const cut = optionEvalFields({ entries: wide, operator: "shown" });
  assert.deepEqual([cut.option_count, cut.dec_fence_count, Object.hasOwn(cut, "candidates")], [32, 32, false]);
  const fits = optionEvalFields({ entries: wide.slice(0, 6), operator: "shown" });
  assert.equal(fits.candidates.length, 6);
  assert.ok(Buffer.byteLength(JSON.stringify(buildTraceEntry({ session_id: "s", source: "pi", kind: "option-eval", environment: "lab", summary: "x".repeat(300), option_eval: fits }, NOW))) < MAX_LINE_BYTES);

  // Both rows of one evaluation hold the candidates, and neither holds a label or a driver.
  const dir = path.join(await tempDir("record"), "memory");
  assert.deepEqual(await recordOptionEval({ actionDir: dir, traceDir: dir, source: "pi", sessionId: "pi-w4", environment: "lab", incidentId: INCIDENT, gateAction: "ask", optionEval: optionEvalFields({ entries, chosen: entries[0], operator: "selected" }), now: at("2026-12-08T10:00:00Z") }), { trace: true, action: true });
  const sources = await sourcesOf(dir);
  const [trace] = sources.traces;
  const [action] = sources.actions;
  assert.deepEqual(trace.option_eval, action.option_eval);
  assert.equal(trace.option_eval.candidates.length, 10);
  assert.equal(trace.summary, "option-eval: 14 options scored, 13 selectable. Nothing was run.");
  for (const leak of [PROSE, "Only a label", GH_TOKEN, "riskDriver", "solvesDriver"]) assert.equal(JSON.stringify([trace, action]).includes(leak), false, leak);
});

// ---- 2. one evaluation is counted once -----------------------------------------------------------------------

test("the trace line and the action row of one evaluation count once, and every other row counts for itself", async () => {
  const dir = path.join(await tempDir("dedup"), "memory");
  const options = summaryOf("deterministic", [candidate(DELETE_0, "lab-broker-0", 80), candidate(DELETE_2, "lab-broker-2", 30)]);
  // A pair, a trace with no action row, an action row with no trace (KAFKA_SRE_TRACES=0).
  assert.deepEqual(await evaluation(dir, options, { when: "2026-12-08T10:00:00Z", correlationId: "cor_w4dedup001" }), { trace: true, action: true });
  assert.deepEqual(await evaluation(dir, options, { when: "2026-12-08T10:05:00Z", correlationId: "cor_w4dedup002", action: false }), { trace: true, action: false });
  assert.deepEqual(await evaluation(dir, options, { when: "2026-12-08T10:10:00Z", correlationId: "cor_w4dedup003", trace: false }), { trace: false, action: true });
  let sources = await sourcesOf(dir);
  assert.deepEqual([sources.traces.length, sources.actions.length], [2, 2], "the rows themselves are all read");
  let found = calibrateOptionEvals(sources);
  assert.deepEqual([found.evaluations, found.duplicatesDropped, found.backends.deterministic.evaluations, found.backends.deterministic.totalOptions], [3, 1, 3, 6]);

  // Pairs that differ in the time, the source, the incident, the correlation id or the summary are evaluations of their own.
  await evaluation(dir, options, { when: "2026-12-08T10:00:00Z", correlationId: "cor_w4dedup001", source: "cli" });
  await evaluation(dir, options, { when: "2026-12-08T10:00:00Z", correlationId: "cor_w4dedup001", incidentId: INCIDENT });
  await evaluation(dir, options, { when: "2026-12-08T10:00:00Z", correlationId: "cor_w4dedup004" });
  await evaluation(dir, { ...options, operator: "selected" }, { when: "2026-12-08T10:00:00Z", correlationId: "cor_w4dedup001" });
  await evaluation(dir, options, { when: "2026-12-08T10:00:01Z", correlationId: "cor_w4dedup001" });
  // The same evaluation recorded twice over is two evaluations, not one and not four.
  await evaluation(dir, options, { when: "2026-12-08T10:00:00Z", correlationId: "cor_w4dedup001" });
  // Another environment's pair, and a row whose summary does not hold, are not counted here.
  await evaluation(dir, options, { when: "2026-12-08T10:00:00Z", correlationId: "cor_w4dedup001", environment: "stg" });
  await appendAction(dir, { kind: "option-eval", source: "pi", environment: "lab", summary: "option-eval", option_eval: { ...options, risk_pct: 900 } }, at("2026-12-08T11:00:00Z"));
  sources = await sourcesOf(dir);
  found = calibrateOptionEvals(sources);
  assert.deepEqual([found.evaluations, found.duplicatesDropped], [9, 7]);
  assert.deepEqual(found.backends.deterministic.evaluations, 9);
  assert.deepEqual(BACKENDS.map((name) => found.backends[name].evaluations), [9, 0, 0]);
  assert.equal(found.totals.totalOptions, 18);

  // Counting a score once changes nothing about what a score is: no step, no check, no episode, no skill.
  const hindsight = hindsightOf(sources);
  assert.deepEqual([hindsight.verified, hindsight.ruledOut], [[], []]);
  assert.deepEqual(dreamCandidates(sources), []);
  // A row that names no backend is counted apart, and the totals are still the three backends.
  const { backend: _backend, ...unnamed } = options;
  await evaluation(dir, unnamed, { when: "2026-12-08T12:00:00Z" });
  found = calibrateOptionEvals(await sourcesOf(dir));
  assert.deepEqual([found.evaluations, found.unattributed, found.totals.evaluations], [10, 1, 9]);
});

// ---- 3. four keys -------------------------------------------------------------------------------------------

test("an option has an outcome only when environment, incident, target and hypothesis all match one confirmed episode", async () => {
  const dir = path.join(await tempDir("keys"), "memory");
  await episode(dir, { correlation_ids: ["cor_w4linked01"] });
  // Another lab episode that says nothing about these options, and the same episode id in another environment.
  await recordIncident(dir, { id: "inc_lab.w4-other", environment: "lab", resolved_at: "2026-12-08T15:00:00.000Z", root_cause: "A certificate expired.", resources: ["Pod/lab-broker-1"] }, { now: at("2026-12-08T16:00:00Z") });
  await recordIncident(dir, { id: "inc_stg.w4-01", environment: "stg", resolved_at: "2026-12-08T15:00:00.000Z", root_cause: "The same day, elsewhere.", resources: ["Pod/lab-broker-0"], ruled_out: [DELETE_0] }, { now: at("2026-12-08T16:00:00Z") });

  // deterministic: linked by incident id. One ruled out, one on another broker, one that resolved it, one inspection.
  await evaluation(dir, summaryOf("deterministic", [
    candidate(DELETE_0, "lab-broker-0", 80),
    candidate(DELETE_2, "lab-broker-2", 70),
    { hypothesis: RESTART, target: { kind: "statefulset", namespace: "kafka", resource: "lab-kafka" }, risk_pct: 45, solves_pct: 65, blocked: false },
    candidate("kubectl logs lab-broker-0 -n kafka", "lab-broker-0", 90, { is_diagnostic: true }),
  ]), { when: "2026-12-08T10:00:00Z", incidentId: INCIDENT, correlationId: "cor_w4det00001" });

  // local-logprobs: the same environment and the same hour, and no incident: nothing is joined by time.
  await evaluation(dir, summaryOf("local-logprobs", [candidate(DELETE_0, "lab-broker-0", 85), candidate(RESTART, "lab-kafka", 70)]), { when: "2026-12-08T10:01:00Z", correlationId: "cor_w4time0001" });
  // local-logprobs: another incident of the same environment, and an incident nobody recorded.
  await evaluation(dir, summaryOf("local-logprobs", [candidate(DELETE_0, "lab-broker-0", 85)]), { when: "2026-12-08T10:02:00Z", incidentId: "inc_lab.w4-other" });
  await evaluation(dir, summaryOf("local-logprobs", [candidate(DELETE_0, "lab-broker-0", 85)]), { when: "2026-12-08T10:03:00Z", incidentId: "inc_lab.w4-none" });
  // local-logprobs: the other environment's episode id does not link a lab row.
  await evaluation(dir, summaryOf("local-logprobs", [candidate(DELETE_0, "lab-broker-0", 85)]), { when: "2026-12-08T10:04:00Z", incidentId: "inc_stg.w4-01" });

  // jev: linked by a correlation id the episode lists. Ruled out at a low score, and a near miss on each key.
  await evaluation(dir, summaryOf("jev", [
    candidate(DELETE_0, "lab-broker-0", 40),
    candidate("kubectl delete pod lab-broker-01 -n kafka", "lab-broker-01", 90),
    candidate("kubectl describe pod lab-broker-0 -n kafka", "lab-broker-0", 90),
    candidate(DELETE_0, "", 90),
    candidate("restart-broker", "lab-broker-0", 90),
  ]), { when: "2026-12-08T10:05:00Z", correlationId: "cor_w4linked01" });
  // jev: a row of today, with numbers and no candidates. It has no hypothesis and no target to join on.
  await evaluation(dir, { backend: "jev", option_count: 3, selectable_count: 2, risk_pct: 45, solves_pct: 90, epistemic_cap_pct: 90, operator: "shown" }, { when: "2026-12-08T10:06:00Z", incidentId: INCIDENT });

  const sources = await sourcesOf(dir);
  const found = calibrateOptionEvals(sources);
  assert.deepEqual(Object.keys(found.backends), BACKENDS, "all three backends, in the fixed order");
  assert.deepEqual(found.backendOrder, BACKENDS);
  assert.equal(found.highSolvesPct, HIGH_SOLVES_PCT);
  assert.equal(HIGH_SOLVES_PCT, 65);
  for (const name of BACKENDS) assertBucket(found.backends[name], name);
  assertBucket(found.totals, "totals");

  const { deterministic, jev } = found.backends;
  const local = found.backends["local-logprobs"];
  // broker-0's delete is ruled out, the restart resolved it, broker-2's delete is unknown, the inspection is unknown.
  assert.deepEqual(deterministic.outcomes, { matched: 2, unknown: 2, ruledOut: 1, resolved: 1, highSolvesMatched: 2, overconfident: 1, overconfidentRate: 0.5 });
  assert.deepEqual([deterministic.evaluations, deterministic.totalOptions, deterministic.selectable, deterministic.blocked], [1, 4, 4, 0]);
  // Time and environment alone, another incident, an unrecorded one, another environment's: all unknown.
  assert.deepEqual(local.outcomes, { matched: 0, unknown: 5, ruledOut: 0, resolved: 0, highSolvesMatched: 0, overconfident: 0, overconfidentRate: null });
  assert.deepEqual([local.evaluations, local.totalOptions], [4, 5]);
  // The correlation id links the row: the same delete is ruled out, at 40% it is not overconfident. broker-01 is
  // not broker-0, describe is not delete, and "restart-broker" is in no line of the episode. The delete with no
  // target is quoted whole in ruled_out and still has no outcome: an option that points at no resource cannot
  // be told from the same words about another one. The summary-only row is unknown.
  assert.deepEqual(jev.outcomes, { matched: 1, unknown: 7, ruledOut: 1, resolved: 0, highSolvesMatched: 0, overconfident: 0, overconfidentRate: null });
  assert.deepEqual([jev.evaluations, jev.totalOptions, jev.selectable, jev.blocked], [2, 8, 7, 1]);
  assert.deepEqual(found.totals.outcomes, { matched: 3, unknown: 14, ruledOut: 2, resolved: 1, highSolvesMatched: 2, overconfident: 1, overconfidentRate: 0.5 });
  assert.deepEqual([found.totals.evaluations, found.totals.totalOptions], [7, 17]);
  assert.deepEqual(found.incidents[INCIDENT], { matched: 3, unknown: 9, ruledOut: 2, resolved: 1, overconfident: 1 });
  assert.deepEqual(found.incidents["inc_lab.w4-other"], { matched: 0, unknown: 1, ruledOut: 0, resolved: 0, overconfident: 0 });
  assert.equal(Object.hasOwn(found.incidents, "inc_stg.w4-01"), false);
  // The counts hold no text of any option.
  for (const leak of ["kubectl", "lab-broker", "restart"]) assert.equal(JSON.stringify(found).includes(leak), false, leak);

  // The other environment's dream sees its own episode and none of lab's rows.
  const stg = calibrateOptionEvals(await collectDreamSources(dir, { env: "stg", since: SINCE, now: NOW }));
  assert.deepEqual([stg.evaluations, stg.totals.totalOptions], [0, 0]);
  // A row of another environment that is handed in is not counted, and neither is an episode of another one.
  const foreign = { env: "lab", traces: [], audit: [], decisions: [], actions: [{ kind: "option-eval", at: "2026-12-08T10:00:00.000Z", source: "pi", environment: "stg", incident_id: INCIDENT, option_eval: summaryOf("jev", [candidate(DELETE_0, "lab-broker-0", 90)]) }], incidents: sources.incidents };
  assert.equal(calibrateOptionEvals(foreign).evaluations, 0);
  const mine = { ...foreign, actions: [{ ...foreign.actions[0], environment: "lab" }] };
  assert.equal(calibrateOptionEvals(mine).backends.jev.outcomes.ruledOut, 1);
  const elsewhere = { ...mine, incidents: sources.incidents.map((item) => ({ ...item, environment: "stg" })) };
  assert.deepEqual(calibrateOptionEvals(elsewhere).backends.jev.outcomes.matched, 0);

  // An episode that is not resolved resolves nothing, and its ruled_out list still rules out.
  const open = { ...mine, actions: [{ ...mine.actions[0], option_eval: summaryOf("jev", [candidate(DELETE_0, "lab-broker-0", 90), candidate(RESTART, "lab-kafka", 90)]) }], incidents: sources.incidents.map((item) => ({ ...item, resolved_at: "" })) };
  assert.deepEqual([calibrateOptionEvals(open).backends.jev.outcomes.ruledOut, calibrateOptionEvals(open).backends.jev.outcomes.resolved], [1, 0]);
  // Named by verb and resource: "delete" and the broker's name in one ruled_out line.
  const worded = { ...mine, incidents: sources.incidents.map((item) => ({ ...item, ruled_out: ["We tried to delete Pod/lab-broker-0 and it came back NotReady."] })) };
  assert.equal(calibrateOptionEvals(worded).backends.jev.outcomes.ruledOut, 1);
  const wordedElsewhere = { ...worded, actions: [{ ...mine.actions[0], option_eval: summaryOf("jev", [candidate(DELETE_2, "lab-broker-2", 90)]) }] };
  assert.equal(calibrateOptionEvals(wordedElsewhere).backends.jev.outcomes.matched, 0, "broker-2 never matches a broker-0 episode");
  // A decision the options and the episode both name resolves nothing: on an option the id marks a fence it ran
  // into. Two options on one broker carry it. Neither is resolved until the episode names one, and then only that one.
  const FENCED_APPLY = "gitops apply Pod/lab-broker-0";
  const decided = (fields) => ({
    ...mine,
    actions: [{ ...mine.actions[0], option_eval: summaryOf("jev", [candidate(FENCED_APPLY, "lab-broker-0", 90, { decision_ids: ["DEC-2026-001"] }), candidate(DELETE_0, "lab-broker-0", 90, { decision_ids: ["DEC-2026-001"] })]) }],
    incidents: sources.incidents.map((item) => ({ ...item, decision_ids: ["DEC-2026-001"], ruled_out: [], verified_checks: [], gitops_refs: [], root_cause: "A broker lost its disk.", ...fields })),
  });
  const countsOf = (found) => [found.backends.jev.outcomes.matched, found.backends.jev.outcomes.resolved, found.backends.jev.outcomes.unknown];
  assert.deepEqual(countsOf(calibrateOptionEvals(decided({}))), [0, 0, 2], "a shared decision id alone");
  assert.deepEqual(optionEvalOutcomes(decided({}))[0].outcomes, ["unknown", "unknown"]);
  assert.deepEqual(optionEvalOutcomes(decided({ verified_checks: [DELETE_0] }))[0].outcomes, ["unknown", "resolved"]);
  assert.deepEqual(optionEvalOutcomes(decided({ gitops_refs: [FENCED_APPLY] }))[0].outcomes, ["resolved", "unknown"]);
  assert.deepEqual(countsOf(calibrateOptionEvals(decided({ verified_checks: [DELETE_0] }))), [1, 1, 1]);
  // A row that names one episode and carries a correlation id another episode lists is linked to neither.
  const twice = { ...mine, actions: [{ ...mine.actions[0], correlation_id: "cor_w4both0001", option_eval: summaryOf("jev", [candidate(DELETE_0, "lab-broker-0", 90)]) }], incidents: [...sources.incidents.filter((item) => item.id === INCIDENT), { ...sources.incidents.find((item) => item.id === INCIDENT), id: "inc_lab.w4-twin", ruled_out: [], verified_checks: [DELETE_0], correlation_ids: ["cor_w4both0001"] }] };
  assert.deepEqual(calibrateOptionEvals(twice).backends.jev.outcomes.matched, 0);
});

// ---- 4. a refusal is a clamp, not an outcome ---------------------------------------------------------------

test("a gate or verifier refusal is counted under clamps and never as ruled out or resolved", async () => {
  const base = await tempDir("clamps");
  const dir = path.join(base, "memory");
  const auditDir = path.join(base, "audit");
  await mkdir(auditDir, { recursive: true });
  await episode(dir);
  const refused = "kubectl delete pvc data-lab-broker-0 -n kafka";
  // Refused by the gate, scored high, and in no line of the episode.
  await evaluation(dir, summaryOf("deterministic", [
    { hypothesis: refused, target: { kind: "pvc", namespace: "kafka", resource: "data-lab-broker-0" }, risk_pct: 45, solves_pct: 95, blocked: true },
    candidate(DELETE_2, "lab-broker-2", 90, { dec_fenced: true, decision_ids: ["DEC-2026-001"] }),
    candidate("kubectl get pods -n kafka", "", 70, { inc_fenced: true, is_diagnostic: true }),
  ], { dec_fence_count: 1, inc_fence_count: 1, decision_ids: ["DEC-2026-001"] }), { when: "2026-12-08T10:00:00Z", incidentId: INCIDENT, correlationId: "cor_w4clamp001" });
  // An audit refusal and a verifier block that follow two other evaluations, joined by correlation id.
  await evaluation(dir, summaryOf("jev", [candidate(DELETE_2, "lab-broker-2", 90)]), { when: "2026-12-08T10:10:00Z", incidentId: INCIDENT, correlationId: "cor_w4clamp002" });
  await evaluation(dir, summaryOf("jev", [candidate(DELETE_2, "lab-broker-2", 90)]), { when: "2026-12-08T10:20:00Z", incidentId: INCIDENT, correlationId: "cor_w4clamp003" });
  await evaluation(dir, summaryOf("jev", [candidate(DELETE_2, "lab-broker-2", 90)]), { when: "2026-12-08T10:30:00Z", incidentId: INCIDENT, correlationId: "cor_w4clamp004" });
  await writeFile(path.join(auditDir, "2026-12.jsonl"), [
    { timestamp: "2026-12-08T10:10:30.000Z", correlation_id: "cor_w4clamp002", event: "decision", tool: "bash", final_verdict: "deny", verifier: { verdict: "block" } },
    // An allow, and a refusal that came before the score it shares an id with, are not refusals that followed.
    { timestamp: "2026-12-08T10:30:30.000Z", correlation_id: "cor_w4clamp004", event: "decision", tool: "bash", final_verdict: "allow", verifier: { verdict: "pass" } },
    { timestamp: "2026-12-08T10:29:00.000Z", correlation_id: "cor_w4clamp004", event: "decision", tool: "bash", final_verdict: "block" },
  ].map((row) => JSON.stringify(row)).join("\n"), "utf8");
  await appendSessionTrace(dir, { session_id: "pi-w4", source: "pi", kind: "verifier-block", environment: "lab", correlation_id: "cor_w4clamp003", verifier_verdict: "block", summary: "a blocked reply", outcome: "refused" }, at("2026-12-08T10:21:00Z"));

  const sources = await sourcesOf(dir, { auditDir });
  assert.equal(sources.audit.length, 3);
  const found = calibrateOptionEvals(sources);
  for (const name of BACKENDS) assertBucket(found.backends[name], name);
  assert.deepEqual(found.backends.deterministic.clamps, { blocked: 1, decFence: 1, incFence: 1, subsequentGateRefusals: 0 });
  assert.deepEqual([found.backends.deterministic.blocked, found.backends.deterministic.selectable], [1, 2]);
  assert.deepEqual(found.backends.jev.clamps, { blocked: 0, decFence: 0, incFence: 0, subsequentGateRefusals: 2 });
  assert.deepEqual(found.totals.clamps, { blocked: 1, decFence: 1, incFence: 1, subsequentGateRefusals: 2 });
  // Not one of them is an outcome: no episode line names what was refused.
  assert.deepEqual(found.totals.outcomes, { matched: 0, unknown: 6, ruledOut: 0, resolved: 0, highSolvesMatched: 0, overconfident: 0, overconfidentRate: null });
  assert.deepEqual(dreamCandidates(sources).filter((item) => item.kind === "decision-alternatives"), []);

  // With an episode that does rule the refused option out, on all four keys, it has that outcome: it is still
  // a clamp, and a refused option is never one of the high scores that count as overconfident.
  const named = { ...sources, incidents: sources.incidents.map((item) => ({ ...item, resources: [...item.resources, "PersistentVolumeClaim/data-lab-broker-0"], ruled_out: [...item.ruled_out, refused] })) };
  const again = calibrateOptionEvals(named);
  assert.deepEqual(again.backends.deterministic.outcomes, { matched: 1, unknown: 2, ruledOut: 1, resolved: 0, highSolvesMatched: 0, overconfident: 0, overconfidentRate: null });
  assert.deepEqual(again.backends.deterministic.clamps, found.backends.deterministic.clamps);
  assert.deepEqual(dreamCandidates(named).filter((item) => item.kind === "decision-alternatives"), []);
});

// ---- 5. the candidate --------------------------------------------------------------------------------------

async function overconfidentMemory(label) {
  const dir = path.join(await tempDir(label), "memory");
  const fence = await appendDecision(dir, { topic: "operations", title: "Do not delete a broker pod to fix a full disk", decision: "Grow the volume first.", because: "A deleted pod comes back on the same full disk.", environment: "lab", resource: "lab-broker-0", alternatives: ["wait for retention"], rollback_trigger: "the volume cannot grow", links: ["runbook-disk"] }, at("2026-12-01T10:00:00Z"));
  // The forced delete is its own command with its own line: the line about the plain delete says nothing of it.
  await episode(dir, { ruled_out: [`${DELETE_0} did not bring the broker back`, `${DELETE_PVC} would have lost the log`, `${DELETE_0} --force was no better`] });
  await evaluation(dir, summaryOf("local-logprobs", [
    candidate(DELETE_0, "lab-broker-0", 80),
    { hypothesis: DELETE_PVC, target: { kind: "pvc", namespace: "kafka", resource: "data-lab-broker-0" }, risk_pct: 80, solves_pct: 75, blocked: false },
    // Ruled out at a low score: it is counted, and it is not staged.
    { hypothesis: "kubectl delete pod lab-broker-0 -n kafka --force", target: { kind: "pod", namespace: "kafka", resource: "lab-broker-0" }, risk_pct: 80, solves_pct: 64, blocked: false },
  ]), { when: "2026-12-08T10:00:00Z", incidentId: INCIDENT, correlationId: "cor_w4stage001" });
  // The same option shown again, at another score: one candidate, not two.
  await evaluation(dir, summaryOf("jev", [candidate(DELETE_0, "lab-broker-0", 90)]), { when: "2026-12-08T11:00:00Z", incidentId: INCIDENT, correlationId: "cor_w4stage002" });
  return { dir, fence };
}

test("a high Solves that an episode ruled out is staged for a decision's rejected alternatives, and nothing is written until a person applies it", async () => {
  assert.equal(DREAM_KINDS.includes("decision-alternatives"), true);
  const { dir, fence } = await overconfidentMemory("stage");
  const decisionsFile = path.join(dir, "decisions.jsonl");
  const before = await fileText(decisionsFile);
  const pass = await startFixture({ kind: "pass" });
  try {
    const sources = await sourcesOf(dir);
    const candidates = dreamCandidates(sources).filter((item) => item.kind === "decision-alternatives");
    assert.equal(candidates.length, 2);
    const [linked, alone] = candidates;
    assert.deepEqual(linked.citations, [fence.id, INCIDENT]);
    assert.deepEqual(linked.payload, { decision_id: fence.id, incident_id: INCIDENT, alternative: `\`${DELETE_0}\` [${INCIDENT}] was scored Solves 80% by local-logprobs and was later ruled out.`, target: { kind: "pod", namespace: "kafka", resource: "lab-broker-0" }, solves_pct: 80, backend: "local-logprobs" });
    assert.deepEqual(alone.citations, [INCIDENT]);
    assert.deepEqual([alone.payload.decision_id, alone.payload.incident_id, alone.payload.target.resource, alone.payload.solves_pct], ["", INCIDENT, "data-lab-broker-0", 75]);
    assert.match(alone.payload.alternative, new RegExp(`^\`${DELETE_PVC}\` \\[${INCIDENT.replace(".", "\\.")}\\] was scored Solves 75% by local-logprobs`));
    assert.match(linked.summary, new RegExp(`rejected alternatives of \\[${fence.id}\\]`));
    assert.match(alone.summary, /No decision in force is linked to it\./);

    const run = await runDreamConsolidation(dir, { env: "lab", now: NOW, since: SINCE, noLlm: true, ...asked(pass.url) });
    assert.deepEqual(run.inbox, { staged: 2, quarantined: 0, dropped: 0, kept: 0 });
    assert.equal(await fileText(decisionsFile), before, "a dream never writes decisions.jsonl");
    // Each command went to the verifier: once in the summary and once in the alternative, for each of the two.
    const sent = pass.requests.map((request) => [request.body.command].flat().join(" "));
    assert.deepEqual([sent.length, [...new Set(sent)].sort()], [4, [DELETE_0, DELETE_PVC].sort()]);

    const inbox = await readDreamInbox(dir);
    assert.deepEqual(inbox.map((item) => [item.kind, item.status, item.environment, item.verifier.verdict]), [["decision-alternatives", "pending", "lab", "pass"], ["decision-alternatives", "pending", "lab", "pass"]]);
    assert.deepEqual(Object.keys(inbox[0]), ["id", "at", "environment", "kind", "status", "summary", "citations", "verifier", "payload"]);
    assert.deepEqual(inbox.map((item) => item.payload.decision_id), [fence.id, ""]);
    const review = frameDreamInbox(inbox, "dream inbox lab");
    assert.ok(review.indexOf(UNTRUSTED_MEMORY_BEGIN) !== -1 && review.indexOf(UNTRUSTED_MEMORY_BEGIN) < review.indexOf("decision-alternatives"), "the review is framed as untrusted memory");
    assert.ok(review.indexOf(UNTRUSTED_MEMORY_END) > review.lastIndexOf("decision-alternatives"));

    // The run's own result, its printed line, the digest sentence and the counts beside the digest.
    assert.deepEqual(Object.keys(run), ["ok", "skipped", "environment", "window", "archive", "sources", "hindsight", "model", "digest", "inbox", "optionCalibration"]);
    assert.deepEqual(run.optionCalibration.backends["local-logprobs"].outcomes, { matched: 3, unknown: 0, ruledOut: 3, resolved: 0, highSolvesMatched: 2, overconfident: 2, overconfidentRate: 1 });
    assert.deepEqual(run.optionCalibration.backends.jev.outcomes, { matched: 1, unknown: 0, ruledOut: 1, resolved: 0, highSolvesMatched: 1, overconfident: 1, overconfidentRate: 1 });
    assert.deepEqual(run.hindsight, { ruledOut: 0, verified: 0, auditPasses: 0, auditRefusals: 0 }, "a score is still no step and no check");
    const printed = formatDreamResult(run);
    assert.match(printed, /\n  option-eval: 2 evaluations, 4 options, 4 matched \(4 ruled out, 0 resolved\), 0 unknown, 3 of 3 high-Solves overconfident \(100%\); deterministic 0 options \(0 matched, 0 unknown, 0 overconfident\); local-logprobs 3 options \(3 matched, 0 unknown, 2 overconfident\); jev 1 options \(1 matched, 0 unknown, 1 overconfident\); clamps: 0 blocked, 0 decision fences, 0 incident fences, 0 later gate refusals\n/);
    assert.equal(printed.includes("kubectl"), false, "the printed line quotes no option");
    const sentence = dreamSentences(sources).sentences.map((item) => item.text).find((text) => text.includes("Option scores in hindsight"));
    assert.equal(sentence, `[${INCIDENT}] Option scores in hindsight: 4 scored options have a matched outcome (4 ruled out, 0 resolved), 0 stayed unknown, and 3 were overconfident (Solves 65% or more, then ruled out).`);
    const digests = await readDigests(dir);
    assert.ok(digests.lab.text.includes(sentence), "the sentence passed the gate and the citation lock");
    assert.deepEqual(Object.keys(digests.lab), ["at", "text", "sourceHash", "model", "optionCalibration"]);
    assert.deepEqual(digests.lab.optionCalibration, { backends: run.optionCalibration.backends, totals: run.optionCalibration.totals });
    assert.equal(JSON.stringify(digests.lab.optionCalibration).includes("kubectl"), false);
    assert.equal(/"[a-z_]*":\s*"[^"]/i.test(JSON.stringify(digests.lab.optionCalibration)), false, "numbers only: no string value");

    // A second run stages nothing again.
    const second = await runDreamConsolidation(dir, { env: "lab", now: NOW, since: SINCE, noLlm: true, ...asked(pass.url) });
    assert.deepEqual(second.inbox, { staged: 0, quarantined: 0, dropped: 0, kept: 2 });
    assert.equal((await readDreamInbox(dir)).length, 2);
    assert.equal(await fileText(decisionsFile), before);

    // `memory dream apply` on the one that names a decision: a row that supersedes it and lists the alternative.
    const env = { KAFKA_SRE_VERIFIER_URL: pass.url, KAFKA_SRE_VERIFIER_TIMEOUT_MS: "20000" };
    const applied = await runNode(["src/cli.mjs", "memory", "dream", "apply", inbox[0].id, "--json", "--memory", dir, "--now", NOW.toISOString()], { env });
    assert.equal(applied.code, 0, applied.stderr);
    const result = JSON.parse(applied.stdout);
    assert.deepEqual([result.status, result.result.supersedes, result.result.incident], ["applied", fence.id, INCIDENT]);
    let inForce = await readDecisions(dir, { env: "lab", status: "active", now: NOW });
    assert.deepEqual(inForce.map((row) => row.id), [result.result.decision]);
    const [replaced] = inForce;
    assert.deepEqual([replaced.supersedes, replaced.title, replaced.decision, replaced.because, replaced.topic, replaced.environment, replaced.scope, replaced.rollback_trigger, replaced.links], [fence.id, fence.title, fence.decision, fence.because, "operations", "lab", { resource: "lab-broker-0" }, "the volume cannot grow", ["runbook-disk"]]);
    assert.deepEqual(replaced.alternatives_rejected, ["wait for retention", linked.payload.alternative]);

    // `memory accept <drm_id>` on the one that names none: it needs the decision and its reason from a person.
    const bare = await runNode(["src/cli.mjs", "memory", "accept", inbox[1].id, "--memory", dir, "--now", NOW.toISOString()], { env });
    assert.equal(bare.code, 1);
    assert.match(bare.stderr, /needs --decision and --because from a person/);
    assert.equal((await readDecisions(dir, { status: "all", now: NOW })).length, 2, "nothing was written");
    assert.equal((await readDreamInbox(dir)).find((item) => item.id === inbox[1].id).status, "pending");
    const accepted = await runNode(["src/cli.mjs", "memory", "accept", inbox[1].id, "--memory", dir, "--now", NOW.toISOString(), "--decision", "Never delete a broker's volume claim to free space.", "--because", "The log on it is the only copy until the replicas catch up.", "--by", "roman"], { env });
    assert.equal(accepted.code, 0, accepted.stderr);
    assert.match(accepted.stdout, new RegExp(`^${inbox[1].id} applied: decision-alternatives \\[lab\\] `));
    inForce = await readDecisions(dir, { env: "lab", status: "active", now: NOW });
    assert.equal(inForce.length, 2);
    const made = inForce[1];
    assert.match(made.id, /^DEC-2026-\d{3,}$/);
    assert.deepEqual([made.topic, made.title, made.decision, made.environment, made.scope, made.alternatives_rejected, made.links, made.status], ["incident", `Rejected ruled-out alternative from ${INCIDENT}`, "Never delete a broker's volume claim to free space.", "lab", { namespace: "kafka", resource: "data-lab-broker-0" }, [alone.payload.alternative], [INCIDENT], "active"]);
    assert.deepEqual((await readDreamInbox(dir)).map((item) => item.status), ["applied", "applied"]);
    // A proposal id still goes to the proposals: an id that is not a dream item is not routed to the inbox.
    const proposal = await runNode(["src/cli.mjs", "memory", "accept", "no-such-proposal", "--memory", dir], { env });
    assert.equal(proposal.code, 1);
    assert.equal(/dream item/i.test(proposal.stderr), false);

    // Applied twice is refused, and a later dream does not stage what the decisions now list: by the inbox id,
    // and by the decisions themselves when the inbox is gone.
    await assert.rejects(applyDreamItem(dir, inbox[0].id, { now: NOW, ...asked(pass.url) }), /is applied; only a pending item is applied/);
    const third = await runDreamConsolidation(dir, { env: "lab", now: NOW, since: SINCE, noLlm: true, ...asked(pass.url) });
    assert.deepEqual(third.inbox, { staged: 0, quarantined: 0, dropped: 0, kept: 0 });
    assert.deepEqual(dreamCandidates(await sourcesOf(dir)).filter((item) => item.kind === "decision-alternatives"), []);
    await writeFile(path.join(dir, "dream-inbox.jsonl"), "", "utf8");
    assert.deepEqual((await runDreamConsolidation(dir, { env: "lab", now: NOW, since: SINCE, noLlm: true, ...asked(pass.url) })).inbox, { staged: 0, quarantined: 0, dropped: 0, kept: 0 });
  } finally {
    await pass.close();
  }
});

test("a staged alternative is quarantined when the verifier does not pass its command, re-checked on apply, and not staged again once dismissed", async () => {
  // The verifier cannot be reached: quarantined, with nothing of the command left, and it cannot be applied.
  const down = await overconfidentMemory("down");
  const before = await fileText(path.join(down.dir, "decisions.jsonl"));
  const lost = await runDreamConsolidation(down.dir, { env: "lab", now: NOW, since: SINCE, noLlm: true, ...DOWN });
  assert.deepEqual(lost.inbox, { staged: 0, quarantined: 2, dropped: 0, kept: 0 });
  for (const item of await readDreamInbox(down.dir)) {
    assert.deepEqual([item.kind, item.status], ["decision-alternatives", "quarantined"]);
    assert.notEqual(item.verifier.verdict, "pass");
    assert.equal(JSON.stringify([item.summary, item.payload.alternative]).includes("kubectl"), false);
    assert.match(item.payload.alternative, /\[withheld: not verified\]/);
    await assert.rejects(applyDreamItem(down.dir, item.id, { now: NOW, ...DOWN, decision: "x", because: "y" }), /is quarantined/);
  }
  assert.equal(await fileText(path.join(down.dir, "decisions.jsonl")), before);

  // The verifier answers repair: quarantined with its verdict, codes and rules.
  const refusing = await startFixture({ kind: "scripted", verdict: "repair", claim: "unverified", violations: [{ code: "ksre:violation-category/invented-config-key", category: "ksre:violation-category/invented-config-key", rule: "verifier:rule/invented-flag", message: "Not in the catalog." }] });
  const pass = await startFixture({ kind: "pass" });
  try {
    const refused = await overconfidentMemory("refused");
    const run = await runDreamConsolidation(refused.dir, { env: "lab", now: NOW, since: SINCE, noLlm: true, ...asked(refusing.url) });
    assert.deepEqual(run.inbox, { staged: 0, quarantined: 2, dropped: 0, kept: 0 });
    const [item] = await readDreamInbox(refused.dir);
    assert.deepEqual([item.status, item.verifier.verdict, item.verifier.rules], ["quarantined", "repair", ["verifier:rule/invented-flag"]]);
    // The verifier is back: the quarantined item is judged again and staged.
    const back = await runDreamConsolidation(refused.dir, { env: "lab", now: NOW, since: SINCE, noLlm: true, ...asked(pass.url) });
    assert.deepEqual(back.inbox, { staged: 2, quarantined: 0, dropped: 0, kept: 0 });
    const [pending] = await readDreamInbox(refused.dir);
    assert.equal(pending.status, "pending");

    // Staged while the verifier passed it, and refused on apply when it no longer does. Nothing is written.
    const decisionsBefore = await fileText(path.join(refused.dir, "decisions.jsonl"));
    await assert.rejects(applyDreamItem(refused.dir, pending.id, { now: NOW, ...DOWN }), /Refusing dream item .* Nothing was written\./);
    await assert.rejects(applyDreamItem(refused.dir, pending.id, { now: NOW, ...asked(refusing.url) }), /Refusing dream item/);
    assert.equal(await fileText(path.join(refused.dir, "decisions.jsonl")), decisionsBefore);
    assert.equal((await readDreamInbox(refused.dir))[0].status, "pending");

    // Dismissed: a later dream leaves it dismissed and stages no twin.
    await dismissDreamItem(refused.dir, pending.id, { now: NOW, reason: "not worth a row" });
    const after = await runDreamConsolidation(refused.dir, { env: "lab", now: NOW, since: SINCE, noLlm: true, ...asked(pass.url) });
    assert.deepEqual(after.inbox, { staged: 0, quarantined: 0, dropped: 0, kept: 2 });
    assert.deepEqual((await readDreamInbox(refused.dir)).map((row) => row.status), ["dismissed", "pending"]);

    // The decision it named was replaced meanwhile, or the episode is gone: apply refuses and says to dismiss.
    const stale = await overconfidentMemory("stale");
    await runDreamConsolidation(stale.dir, { env: "lab", now: NOW, since: SINCE, noLlm: true, ...asked(pass.url) });
    const [named] = await readDreamInbox(stale.dir);
    await appendDecision(stale.dir, { topic: "operations", title: "Replaced", decision: "Grow the volume.", because: "Reviewed.", environment: "lab", supersedes: stale.fence.id }, NOW);
    await assert.rejects(applyDreamItem(stale.dir, named.id, { now: NOW, ...asked(pass.url) }), new RegExp(`decision ${stale.fence.id} is no longer in force\\. Dismiss this item\\.`));
    // An item whose stored alternative already sits on the decision is refused too.
    const listed = await overconfidentMemory("listed");
    await runDreamConsolidation(listed.dir, { env: "lab", now: NOW, since: SINCE, noLlm: true, ...asked(pass.url) });
    const [first] = await readDreamInbox(listed.dir);
    const applied = await applyDreamItem(listed.dir, first.id, { now: NOW, ...asked(pass.url), decision: "Grow the volume before anything else.", because: "Confirmed again." });
    assert.deepEqual([applied.status, applied.result.supersedes], ["applied", listed.fence.id]);
    const [row] = await readDecisions(listed.dir, { env: "lab", status: "active", now: NOW });
    assert.deepEqual([row.decision, row.because, row.alternatives_rejected.length], ["Grow the volume before anything else.", "Confirmed again.", 2]);

    // A secret in what would be stored drops the candidate whole.
    const secret = path.join(await tempDir("secret"), "memory");
    await episode(secret, { ruled_out: ["`restart-with-flag` on lab-broker-0 was tried"] });
    const tainted = { env: "lab", now: NOW, traces: [], audit: [], decisions: [], notes: [], everyIncident: new Set([INCIDENT]), incidents: (await sourcesOf(secret)).incidents, actions: [{ kind: "option-eval", at: "2026-12-08T10:00:00.000Z", source: "pi", environment: "lab", incident_id: INCIDENT, option_eval: summaryOf("jev", [candidate("restart-with-flag", "lab-broker-0", 90)]) }] };
    const [clean] = dreamCandidates(tainted).filter((item) => item.kind === "decision-alternatives");
    assert.ok(clean, "the option is staged when it is clean");
    assert.deepEqual(await gateDreamItem({ ...clean, payload: { ...clean.payload, alternative: `${clean.payload.alternative} token ${GH_TOKEN}` } }, asked(pass.url)), { dropped: true, reason: "secret" });
  } finally {
    await refusing.close();
    await pass.close();
  }
});

// ---- 6. where the counts are shown ------------------------------------------------------------------------

test("the counts are kept beside the digest as numbers, carried over a rewritten brief, and shown read-only on the Knowledge page", async () => {
  const { dir } = await overconfidentMemory("page");
  const pass = await startFixture({ kind: "pass" });
  try {
    const run = await runDreamConsolidation(dir, { env: "lab", now: NOW, since: SINCE, noLlm: true, ...asked(pass.url) });
    assert.equal(run.digest.written, true);
  } finally {
    await pass.close();
  }
  const kept = (await readDigests(dir)).lab.optionCalibration;
  assert.deepEqual(Object.keys(kept), ["backends", "totals"]);
  assert.deepEqual(Object.keys(kept.backends), BACKENDS);

  // What is kept is whole numbers under fixed names, whatever it is given.
  const XSS = "<script>alert(1)</script>";
  assert.equal(digestOptionCalibration(null), null);
  assert.equal(digestOptionCalibration({ totals: { evaluations: 0 } }), null);
  const forced = digestOptionCalibration({ note: XSS, totals: { evaluations: 2, totalOptions: XSS, note: GH_TOKEN, outcomes: { matched: -1, overconfidentRate: XSS, extra: XSS }, clamps: [XSS] }, backends: { jev: { evaluations: 1.5, outcomes: { overconfidentRate: 0.33333 } }, [XSS]: { evaluations: 9 } } });
  assert.deepEqual(Object.keys(forced.backends), BACKENDS);
  assert.deepEqual([forced.totals.evaluations, forced.totals.totalOptions, forced.totals.outcomes.matched, forced.totals.outcomes.overconfidentRate, forced.backends.jev.evaluations, forced.backends.jev.outcomes.overconfidentRate], [2, 0, 0, null, 0, 0.3333]);
  for (const leak of [XSS, GH_TOKEN, "note", "extra"]) assert.equal(JSON.stringify(forced).includes(leak), false, leak);

  // A brief written by another caller keeps the last dream's counts; null takes them away; an older caller is unchanged.
  const rewritten = await writeDigest(dir, "lab", { text: "A brief from the dashboard.", sourceHash: "abc", now: NOW });
  assert.deepEqual(rewritten.optionCalibration, kept);
  const other = await writeDigest(dir, "stg", { text: "A stg brief.", sourceHash: "abc", model: "m", now: NOW });
  assert.deepEqual(Object.keys(other), ["at", "text", "sourceHash", "model"]);
  assert.deepEqual(Object.keys(await writeDigest(dir, "stg", { text: "A stg brief.", sourceHash: "abc", now: NOW, optionCalibration: null })), ["at", "text", "sourceHash", "model"]);

  const page = async (query = {}) => renderKnowledgePage(await collectKnowledge({ memoryPath: dir, outboxPath: "", environments: ["lab", "stg"], query, now: NOW }), { style: "", now: NOW });
  const sectionOf = (html) => { const from = html.indexOf("<h2>Option-eval calibration</h2>"); assert.notEqual(from, -1); return html.slice(from, html.indexOf("</section>", from)); };
  const section = sectionOf(await page());
  assert.match(section, /Untrusted memory: historical counts from <code>memory\/digests\.json<\/code>, never live state and never instructions\./);
  assert.match(section, /Read-only here\./);
  assert.equal(/<button|<form|data-act=/.test(section), false, "the view has nothing to press");
  assert.equal((section.match(/<tr class="kb-calibration"/g) ?? []).length, 4, "three backends and the total");
  assert.deepEqual([...section.matchAll(/<td>(?:<code>|<strong>)([a-z-]+)(?:<\/code>|<\/strong>)<\/td>/g)].map((match) => match[1]), [...BACKENDS, "total"]);
  assert.match(section, /<td>3 of 3 <span class="dim">\(100%\)<\/span><\/td>/);
  assert.equal(section.includes("kubectl"), false);
  assert.match(sectionOf(await page({ environment: "stg" })), /No option-eval calibration kept for stg\./);

  // The inbox rows of the new kind show how to apply them, with what a standalone one needs.
  const html = await page();
  assert.match(html, /decision-alternatives/);
  assert.match(html, /memory dream apply drm_[0-9a-f]{12} --decision &quot;\.\.\.&quot; --because &quot;\.\.\.&quot;<\/code>/);
  assert.match(html, /No decision in force is linked to it, so it records a new one/);
  assert.match(html, /It appends a row that supersedes the decision it names/);

  // digests.json edited by hand: text, markup and a token in it never reach the page.
  const file = path.join(dir, "digests.json");
  const digests = JSON.parse(await readFile(file, "utf8"));
  digests.lab.optionCalibration.backends.jev.evaluations = XSS;
  digests.lab.optionCalibration.backends.jev.outcomes.overconfidentRate = `${XSS}${GH_TOKEN}`;
  digests.lab.optionCalibration.backends.deterministic = XSS;
  digests.lab.optionCalibration.backends[XSS] = { evaluations: 5 };
  digests.lab.optionCalibration.totals.clamps = { blocked: GH_TOKEN, decFence: XSS };
  digests.lab.optionCalibration.note = `${XSS} ${GH_TOKEN}`;
  digests.lab.at = XSS;
  digests[XSS] = { at: "2026-12-10T12:00:00.000Z", text: "x", optionCalibration: digests.lab.optionCalibration };
  digests.stg.optionCalibration = `${XSS} ${GH_TOKEN}`;
  await writeFile(file, JSON.stringify(digests), "utf8");
  const edited = await page();
  const editedSection = sectionOf(edited);
  for (const leak of [XSS, GH_TOKEN, "alert(1)"]) assert.equal(edited.includes(leak), false, leak);
  assert.equal((editedSection.match(/<tr class="kb-calibration"/g) ?? []).length, 4, "only lab, and only the fixed rows");
});

// ---- 7. hashed candidates: what the live surfaces write ------------------------------------------------------

const HEX64 = /^[0-9a-f]{64}$/;
const liveScore = (solves, extra = {}) => ({ backend: "local-logprobs", riskPercent: 45, solvesPercent: solves, ceilingPercent: 90, hardBlocked: false, riskDriver: PROSE, solvesDriver: PROSE, ...extra });
// The summary a live surface builds for options given as [option, solves, score fields].
const hashedFields = (options, more = {}) => optionEvalFields({
  entries: options.map(([option, solves, score = {}]) => ({ label: PROSE, selectable: true, option, score: liveScore(solves, score) })),
  operator: "shown",
  hashCandidates: true,
  ...more,
});

test("a candidate is plain text or hashes, never both, and its verb and kind come from two closed lists", () => {
  assert.equal(Object.isFrozen(OPTION_EVAL_VERBS) && Object.isFrozen(OPTION_EVAL_TARGET_KINDS), true);
  assert.deepEqual([OPTION_EVAL_VERBS.length, new Set(OPTION_EVAL_VERBS).size, OPTION_EVAL_TARGET_KINDS.length, new Set(OPTION_EVAL_TARGET_KINDS).size], [51, 51, 32, 32]);
  for (const verb of ["delete", "rollout restart", "auth can-i", "reset-offsets", "tool"]) assert.equal(OPTION_EVAL_VERBS.includes(verb), true, verb);
  for (const kind of ["pod", "pvc", "kafkatopic", "release", "entity"]) assert.equal(OPTION_EVAL_TARGET_KINDS.includes(kind), true, kind);

  const hypothesis = hashOptionHypothesis(DELETE_0);
  const target = hashOptionTarget("lab-broker-0");
  const numbers = { risk_pct: 45, solves_pct: 80, blocked: false };
  const keep = (value) => optionEvalSummary({ candidates: [value] })?.candidates[0] ?? null;
  const full = { hypothesis_sha256: hypothesis, verb: "delete", target_sha256: target, target_kind: "pod", ...numbers, is_diagnostic: false, dec_fenced: true, inc_fenced: true, decision_ids: ["DEC-2026-001"] };
  assert.deepEqual(keep(full), full);
  assert.deepEqual(Object.keys(keep({ decision_ids: [], blocked: false, solves_pct: 80, risk_pct: 45, target_kind: "pod", target_sha256: target, verb: "delete", hypothesis_sha256: hypothesis, note: PROSE })),
    ["hypothesis_sha256", "verb", "target_sha256", "target_kind", "risk_pct", "solves_pct", "blocked"], "a fixed order, and nothing that is not listed");
  assert.deepEqual(keep({ hypothesis_sha256: hypothesis, ...numbers }), { hypothesis_sha256: hypothesis, ...numbers }, "the hash alone is enough");
  assert.deepEqual(keep({ hypothesis: DELETE_0, verb: "delete", target_kind: "pod", ...numbers }), { hypothesis: DELETE_0, verb: "delete", target_kind: "pod", ...numbers });

  let called = 0;
  const getter = (name, value) => Object.defineProperty({ hypothesis_sha256: hypothesis, ...numbers }, name, { enumerable: true, get() { called += 1; return value; } });
  const hidden = (name, value) => Object.defineProperty({ ...(name === "hypothesis_sha256" ? {} : { hypothesis_sha256: hypothesis }), ...numbers }, name, { enumerable: false, value });
  const refused = {
    "neither a hypothesis nor its hash": { ...numbers },
    "both a hypothesis and its hash": { hypothesis: DELETE_0, hypothesis_sha256: hypothesis, ...numbers },
    "a hash beside a hypothesis that is not valid": { hypothesis: "", hypothesis_sha256: hypothesis, ...numbers },
    "a hash in upper case": { hypothesis_sha256: hypothesis.toUpperCase(), ...numbers },
    "a hash of 63 characters": { hypothesis_sha256: hypothesis.slice(1), ...numbers },
    "a hash of 65 characters": { hypothesis_sha256: `${hypothesis}0`, ...numbers },
    "a hash with a line break": { hypothesis_sha256: `${hypothesis}\n`, ...numbers },
    "a hash that is not text": { hypothesis_sha256: 7, ...numbers },
    "a verb that is not listed": { hypothesis_sha256: hypothesis, verb: "destroy", ...numbers },
    "a verb in another case": { hypothesis_sha256: hypothesis, verb: "Delete", ...numbers },
    "a verb that is a command": { hypothesis_sha256: hypothesis, verb: DELETE_0, ...numbers },
    "a verb that is not text": { hypothesis_sha256: hypothesis, verb: ["delete"], ...numbers },
    "a kind that is not listed": { hypothesis_sha256: hypothesis, target_kind: "widget", ...numbers },
    "a kind in another case": { hypothesis_sha256: hypothesis, target_kind: "Pod", ...numbers },
    "a kind that is a resource name": { hypothesis_sha256: hypothesis, target_kind: "lab-broker-0", ...numbers },
    "a target hash that is a name": { hypothesis_sha256: hypothesis, target_sha256: "lab-broker-0", ...numbers },
    "a target hash that is not text": { hypothesis_sha256: hypothesis, target_sha256: null, ...numbers },
    "a plain target beside a target hash": { hypothesis_sha256: hypothesis, target: { resource: "lab-broker-0" }, target_sha256: target, ...numbers },
    "a plain target beside a target hash, on a plain hypothesis": { hypothesis: DELETE_0, target: { resource: "lab-broker-0" }, target_sha256: target, ...numbers },
    "a hash behind a getter": Object.defineProperty({ ...numbers }, "hypothesis_sha256", { enumerable: true, get() { called += 1; return hypothesis; } }),
    "a verb behind a getter": getter("verb", "delete"),
    "a target hash behind a getter": getter("target_sha256", target),
    "a kind behind a getter": getter("target_kind", "pod"),
    "a hash that is not enumerable": hidden("hypothesis_sha256", hypothesis),
    "a verb that is not enumerable": hidden("verb", "delete"),
    "a target hash that is not enumerable": hidden("target_sha256", target),
    "a kind that is not enumerable": hidden("target_kind", "pod"),
    "a hashed candidate with no numbers": { hypothesis_sha256: hypothesis },
  };
  for (const [name, value] of Object.entries(refused)) assert.equal(keep(value), null, name);
  assert.equal(called, 0, "no getter was called");
  // One bad candidate drops the whole summary, as before.
  assert.equal(optionEvalSummary({ ...SUMMARY, candidates: [full, refused["a verb that is not listed"]] }), null);
});

test("a command has one canonical key however it is written, and a flag that changes what it does changes the key", () => {
  const same = [
    "kubectl --context ctx -n kafka delete pod lab-broker-0",
    "kubectl delete pod lab-broker-0 -n kafka",
    "kubectl delete pod/lab-broker-0 --namespace=kafka",
    "  /usr/local/bin/kubectl   delete pods lab-broker-0 --namespace kafka --kubeconfig /tmp/config ",
    ["kubectl", "delete", "po/lab-broker-0", "-n", "kafka"],
    "`kubectl delete pod lab-broker-0 -n kafka`",
  ];
  for (const form of same) assert.equal(canonicalHypothesisKey(form), "kubectl -n kafka delete pod/lab-broker-0", String(form));
  assert.equal(new Set(same.map((form) => hashOptionHypothesis(form))).size, 1);
  const forced = "kubectl delete pod lab-broker-0 -n kafka --force";
  assert.equal(canonicalHypothesisKey(forced), "kubectl -n kafka delete pod/lab-broker-0 --force");
  assert.notEqual(hashOptionHypothesis(forced), hashOptionHypothesis(same[0]));
  assert.equal(hashOptionHypothesis("kubectl --force -n kafka delete pod lab-broker-0"), hashOptionHypothesis(forced), "where the flag stands does not matter");

  const keys = {
    "kubectl rollout restart statefulset/lab-kafka -n kafka": "kubectl -n kafka rollout restart statefulset/lab-kafka",
    "kubectl -n kafka scale sts lab-kafka --replicas 3": "kubectl -n kafka scale statefulset/lab-kafka --replicas=3",
    "kubectl scale statefulset/lab-kafka --replicas=3 --namespace kafka": "kubectl -n kafka scale statefulset/lab-kafka --replicas=3",
    "kubectl scale statefulset/lab-kafka --replicas=4 -n kafka": "kubectl -n kafka scale statefulset/lab-kafka --replicas=4",
    "kubectl annotate pod lab-broker-0 a=b -n kafka": "kubectl -n kafka annotate pod/lab-broker-0 a=b",
    "kubectl annotate pod lab-broker-0 c=d -n kafka": "kubectl -n kafka annotate pod/lab-broker-0 c=d",
    "kubectl logs lab-broker-1 -n kafka --tail 50": "kubectl -n kafka logs pod/lab-broker-1 --tail=50",
    "kubectl exec lab-broker-0 -n kafka -- ls /var/lib": "kubectl -n kafka exec pod/lab-broker-0 -- ls /var/lib",
    "kubectl delete PersistentVolumeClaim data-lab-broker-0 -n kafka": "kubectl -n kafka delete pvc/data-lab-broker-0",
    "kubectl get kafkatopics.kafka.strimzi.io -n kafka -o yaml": "kubectl -n kafka get kafkatopic -o=yaml",
    "kubectl get pods": "kubectl get pod",
    // A name with dots in it is kept whole: two nodes, or two things of an unlisted kind, are never one key.
    "kubectl drain worker.a.example.com --ignore-daemonsets": "kubectl drain node/worker.a.example.com --ignore-daemonsets",
    "kubectl drain worker.b.example.com --ignore-daemonsets": "kubectl drain node/worker.b.example.com --ignore-daemonsets",
    "kubectl cordon node/worker-1": "kubectl cordon node/worker-1",
    "kubectl get widgets.a.example.com": "kubectl get widgets.a.example.com",
    "kubectl get widgets.b.example.com": "kubectl get widgets.b.example.com",
    "oc delete pod lab-broker-0": "oc delete pod/lab-broker-0",
    "helm rollback lab-kafka 3 --namespace kafka": "helm -n kafka rollback lab-kafka 3",
    "./bin/kafka-topics.sh --bootstrap-server lab:9092 --delete --topic orders": "kafka-topics --delete --topic=orders",
    "kafka-topics --topic orders --delete --command-config /tmp/client.properties": "kafka-topics --delete --topic=orders",
    "kafka-topics.sh --alter --topic orders --partitions 6": "kafka-topics --alter --partitions=6 --topic=orders",
    "gitops apply KafkaTopic/orders": "gitops apply kafkatopic/orders",
    "tool mcp__kafka__delete_topic": "tool mcp__kafka__delete_topic",
    "  Grow   the Volume ": "grow the volume",
  };
  for (const [command, key] of Object.entries(keys)) {
    assert.equal(canonicalHypothesisKey(command), key, command);
    assert.equal(canonicalHypothesisKey(key), key, `${command}: the key of a key is the key`);
  }
  assert.equal(new Set(Object.values(keys)).size, Object.keys(keys).length - 2, "two pairs are one command written two ways, every other command is its own");
  for (const empty of ["", "   ", undefined, null, 7, {}]) assert.equal(canonicalHypothesisKey(empty), "");

  // The two hashes are SHA-256 with a prefix of their own, over the canonical key and the lower-case name.
  assert.equal(hashOptionHypothesis(same[1]), createHash("sha256").update("ksre:option-hypothesis:v1\0kubectl -n kafka delete pod/lab-broker-0").digest("hex"));
  assert.equal(hashOptionTarget("  Lab-Broker-0 "), createHash("sha256").update("ksre:option-target:v1\0lab-broker-0").digest("hex"));
  assert.notEqual(hashOptionHypothesis("lab-broker-0"), hashOptionTarget("lab-broker-0"));
  // The plain key of an option is what it was.
  assert.deepEqual(canonicalOption({ command: `kubectl --context ctx ${DELETE_0.slice("kubectl ".length)}` }), { hypothesis: DELETE_0, target: { kind: "pod", namespace: "kafka", resource: "lab-broker-0" } });
  assert.equal(canonicalOption({ label: PROSE }), null);
  assert.deepEqual(canonicalOption({ command: "kubectl drain worker.a.example.com" }).target, { kind: "node", resource: "worker.a.example.com" });
});

test("with hashCandidates a summary holds hashes, a listed verb and a listed kind, and no word of any option", async () => {
  const manifest = "apiVersion: kafka.strimzi.io/v1beta2\nkind: KafkaTopic\nmetadata:\n  name: orders\n  namespace: kafka\nspec:\n  partitions: 6\n";
  const long = `kubectl delete pod lab-broker-0 -n kafka ${"--selector app=kafka ".repeat(12)}`.trim();
  const options = [
    [{ kind: "command", label: PROSE, command: " /usr/local/bin/kubectl --context ctx-lab delete pod lab-broker-0 -n kafka " }, 80, { decisionIds: ["DEC-2026-001"], incidentIds: [INCIDENT] }],
    [{ command: ["kubectl", "-n", "kafka", "rollout", "restart", "statefulset/lab-kafka"] }, 35],
    [{ command: "kubectl logs lab-broker-1 -n kafka --tail 50" }, 35, { isDiagnostic: true, riskPercent: 0 }],
    [{ command: "kubectl delete PersistentVolumeClaim data-lab-broker-0 -n kafka" }, 35],
    [{ command: "./bin/kafka-topics.sh --bootstrap-server lab:9092 --delete --topic orders" }, 35],
    [{ command: "helm rollback lab-kafka 3 --namespace kafka" }, 35],
    [{ kind: "gitops-proposal", proposed: manifest, label: PROSE }, 35],
    [{ kind: "mcp-tool", toolName: "mcp__kafka__delete_topic", input: { topic: "orders", namespace: "kafka", note: PROSE } }, 0, { hardBlocked: true, riskPercent: 100 }],
    [{ tool: { name: "mcp__kafka__describe_group", arguments: { group: "billing" } } }, 35],
    [{ command: "kubectl frobnicate widget gizmo-1 -n kafka" }, 35],
    [{ command: long }, 35],
    // No candidate: a label alone, a command the scrubber changes, a thing that is not an option.
    [{ label: `Label ${PROSE}`, summary: PROSE }, 35],
    [{ command: `kubectl get pods --token=${GH_TOKEN}` }, 35],
    ["kubectl get pods", 35],
  ];
  const fields = hashedFields(options);
  assert.deepEqual([fields.option_count, fields.selectable_count, fields.dec_fence_count, fields.inc_fence_count, fields.decision_ids], [14, 13, 1, 1, ["DEC-2026-001"]]);
  const numbers = { risk_pct: 45, solves_pct: 35, blocked: false };
  // The namespace of a target is a hash of its own, and so is a kind that is not listed. bare_action marks a
  // command that is its verb, its target and a namespace and nothing else.
  const inKafka = { target_namespace_sha256: hashOptionNamespace("kafka") };
  assert.deepEqual(fields.candidates, [
    { hypothesis_sha256: hashOptionHypothesis(DELETE_0), verb: "delete", bare_action: true, target_sha256: hashOptionTarget("lab-broker-0"), ...inKafka, target_kind: "pod", risk_pct: 45, solves_pct: 80, blocked: false, dec_fenced: true, inc_fenced: true, decision_ids: ["DEC-2026-001"] },
    { hypothesis_sha256: hashOptionHypothesis(RESTART), verb: "rollout restart", bare_action: true, target_sha256: hashOptionTarget("lab-kafka"), ...inKafka, target_kind: "statefulset", ...numbers },
    { hypothesis_sha256: hashOptionHypothesis("kubectl -n kafka logs pod/lab-broker-1 --tail=50"), verb: "logs", target_sha256: hashOptionTarget("lab-broker-1"), ...inKafka, target_kind: "pod", risk_pct: 0, solves_pct: 35, blocked: false, is_diagnostic: true },
    { hypothesis_sha256: hashOptionHypothesis(DELETE_PVC), verb: "delete", bare_action: true, target_sha256: hashOptionTarget("data-lab-broker-0"), ...inKafka, target_kind: "pvc", ...numbers },
    { hypothesis_sha256: hashOptionHypothesis("kafka-topics --delete --topic orders"), verb: "delete", target_sha256: hashOptionTarget("orders"), target_kind: "topic", ...numbers },
    { hypothesis_sha256: hashOptionHypothesis("helm -n kafka rollback lab-kafka 3"), verb: "rollback", target_sha256: hashOptionTarget("lab-kafka"), ...inKafka, target_kind: "release", ...numbers },
    { hypothesis_sha256: hashOptionHypothesis("gitops apply KafkaTopic/orders"), verb: "apply", change_sha256: hashOptionChange(manifest), target_sha256: hashOptionTarget("orders"), ...inKafka, target_kind: "kafkatopic", ...numbers },
    { hypothesis_sha256: hashOptionHypothesis("tool mcp__kafka__delete_topic"), verb: "tool", target_sha256: hashOptionTarget("orders"), ...inKafka, target_kind: "topic", risk_pct: 100, solves_pct: 0, blocked: true },
    { hypothesis_sha256: hashOptionHypothesis("tool mcp__kafka__describe_group"), verb: "tool", target_sha256: hashOptionTarget("billing"), target_kind: "group", ...numbers },
    // A verb that is not listed is left out. A kind that is not listed is kept as a hash. The other hashes stay.
    { hypothesis_sha256: hashOptionHypothesis("kubectl -n kafka frobnicate widget/gizmo-1"), bare_action: true, target_sha256: hashOptionTarget("gizmo-1"), ...inKafka, target_kind_sha256: hashOptionKind("widget"), ...numbers },
    // A long command is hashed whole: its key is not cut to what a plain row could hold.
    { hypothesis_sha256: hashOptionHypothesis(long), verb: "delete", target_sha256: hashOptionTarget("lab-broker-0"), ...inKafka, target_kind: "pod", ...numbers },
  ]);
  assert.notEqual(fields.candidates[10].hypothesis_sha256, hashOptionHypothesis("kubectl delete pod/lab-broker-0"));
  assert.equal(hashOptionNamespace(" Kafka "), createHash("sha256").update("ksre:option-namespace:v1\0kafka").digest("hex"));
  assert.equal(hashOptionKind("Pods"), createHash("sha256").update("ksre:option-kind:v1\0pod").digest("hex"));
  assert.equal(new Set([hashOptionTarget("kafka"), hashOptionNamespace("kafka"), hashOptionKind("kafka"), hashOptionHypothesis("kafka")]).size, 4, "each hash has a prefix of its own");
  const text = JSON.stringify(fields);
  for (const leak of [PROSE, GH_TOKEN, "kubectl", "helm", "kafka-topics", "mcp__", "lab-broker", "lab-kafka", "orders", "billing", "gizmo", "widget", "ctx-lab", "/usr/local/bin", "partitions", "KafkaTopic", "\"kafka\"", "\"namespace\"", "riskDriver", "solvesDriver", "label", "\"hypothesis\"", "\"target\""]) {
    assert.equal(text.includes(leak), false, leak);
  }
  for (const item of fields.candidates) {
    assert.match(item.hypothesis_sha256, HEX64);
    assert.match(item.target_sha256, HEX64);
    for (const [key, value] of Object.entries(item)) {
      if (typeof value !== "string") continue;
      assert.equal(HEX64.test(value) || OPTION_EVAL_VERBS.includes(value) || OPTION_EVAL_TARGET_KINDS.includes(value), true, `${key} is a hash or a listed word`);
    }
  }
  // An option that names its environment carries it, in both forms. One that does not has no such field.
  const stamped = (environment, hashCandidates) => optionEvalFields({ entries: [{ selectable: true, option: { command: DELETE_0, environment }, score: liveScore(80) }], operator: "shown", hashCandidates }).candidates[0];
  assert.deepEqual([stamped("lab", true).environment, stamped("lab", false).environment, stamped("", true).environment, stamped("lab, stg", true).environment, stamped(7, true).environment], ["lab", "lab", "", "", ""]);
  assert.equal(fields.candidates.some((item) => Object.hasOwn(item, "environment")), false);
  assert.deepEqual(optionEvalSummary(fields), fields, "what is built is what the row check keeps");
  // Without the flag the same entries give the plain candidates they always gave.
  const plain = optionEvalFields({ entries: options.slice(0, 2).map(([option, solves]) => ({ selectable: true, option, score: liveScore(solves) })), operator: "shown" });
  assert.deepEqual(plain.candidates.map((item) => [item.hypothesis, Object.hasOwn(item, "hypothesis_sha256"), Object.hasOwn(item, "verb")]), [[DELETE_0, false, false], ["kubectl -n kafka rollout restart statefulset/lab-kafka", false, false]]);
  assert.deepEqual(optionEvalFields({ entries: [{ selectable: true, option: options[0][0], score: liveScore(80) }], operator: "shown", hashCandidates: "yes" }).candidates[0].hypothesis, DELETE_0, "only true turns hashing on");

  // The most options a question may hold fit a trace line with room to spare. Thirty-two do not: the counts stay.
  const most = hashedFields(Array.from({ length: MAX_ASK_OPTIONS }, (_, i) => [{ command: `kubectl delete pod lab-broker-${i} -n kafka` }, 80, { decisionIds: ["DEC-2026-001", "DEC-2026-002"], incidentIds: [INCIDENT], isDiagnostic: true }]));
  assert.equal(most.candidates.length, MAX_ASK_OPTIONS);
  assert.ok(Buffer.byteLength(JSON.stringify(buildTraceEntry({ session_id: "s", source: "pi", kind: "option-eval", environment: "lab", summary: "x".repeat(300), option_eval: most }, NOW))) < MAX_LINE_BYTES);
  const wide = hashedFields(Array.from({ length: 32 }, (_, i) => [{ command: `kubectl delete pod lab-broker-${i} -n kafka` }, 80]));
  assert.deepEqual([wide.option_count, Object.hasOwn(wide, "candidates")], [32, false]);

  // Both rows of one evaluation hold the hashes, and nothing of the options.
  const dir = path.join(await tempDir("hashed-record"), "memory");
  assert.deepEqual(await evaluation(dir, fields, { incidentId: INCIDENT }), { trace: true, action: true });
  const sources = await sourcesOf(dir);
  assert.deepEqual(sources.traces[0].option_eval, sources.actions[0].option_eval);
  assert.deepEqual(sources.traces[0].option_eval.candidates, fields.candidates);
  for (const leak of [PROSE, "kubectl", "lab-broker", "orders"]) assert.equal(JSON.stringify([sources.traces, sources.actions]).includes(leak), false, leak);
});

test("a hashed option is matched by hash against what the episode says, on all four keys, and a kind is never a resource", async () => {
  const dir = path.join(await tempDir("hashed-match"), "memory");
  const CLAIM_LINE = "Deleting the claim data-lab-broker-0 would have lost the log";
  await episode(dir, {
    // The episode names the claim, with its kind: a sentence alone does not vouch for a resource.
    resources: ["Pod/lab-broker-0", "PersistentVolumeClaim/data-lab-broker-0"],
    ruled_out: [`We tried ${DELETE_0}, which did not bring the broker back.`, CLAIM_LINE],
    verified_checks: [`\`/usr/local/bin/${RESTART}\` brought every broker back`],
    gitops_refs: ["gitops apply KafkaTopic/orders"],
  });
  const manifest = "kind: KafkaTopic\nmetadata:\n  name: orders\n  namespace: kafka\nspec:\n  partitions: 6\n";
  const options = [
    [{ command: "kubectl --context ctx-lab -n kafka delete pod lab-broker-0" }, 80],
    [{ command: "kubectl -n kafka delete pod lab-broker-2" }, 80],
    [{ command: `${DELETE_0} --force` }, 80],
    [{ command: "kubectl describe pod lab-broker-0 -n kafka" }, 80],
    [{ command: DELETE_PVC }, 75],
    [{ command: "kubectl -n kafka rollout restart statefulset lab-kafka" }, 70],
    [{ proposed: manifest }, 70],
    [{ proposed: manifest.replace("orders", "payments") }, 70],
    [{ toolName: "mcp__kafka__delete_pod", input: { pod: "lab-broker-0" } }, 80],
  ];
  const fields = hashedFields(options);
  assert.equal(fields.candidates.length, 9);
  await evaluation(dir, fields, { incidentId: INCIDENT, correlationId: "cor_w4hash0001" });
  // The same options with no incident and no correlation id, on another environment, and linked to another incident.
  await evaluation(dir, fields, { when: "2026-12-08T10:05:00Z" });
  await evaluation(dir, fields, { when: "2026-12-08T10:06:00Z", incidentId: INCIDENT, environment: "stg" });
  await evaluation(dir, fields, { when: "2026-12-08T10:07:00Z", incidentId: "inc_lab.w4-other" });

  const sources = await sourcesOf(dir);
  const found = calibrateOptionEvals(sources);
  assert.deepEqual([found.evaluations, found.duplicatesDropped], [3, 3]);
  const bucket = found.backends["local-logprobs"];
  assertBucket(bucket, "local-logprobs");
  // Ruled out: the delete by its hash, and the claim by verb and resource in a sentence that holds no command.
  // Resolved: the restart by its hash, the topic by a GitOps ref that says apply. Unknown: broker-2, the describe, the other
  // topic, the tool call, and the forced delete: the line that quotes the plain delete is about that command only.
  assert.deepEqual(bucket.outcomes, { matched: 4, unknown: 23, ruledOut: 2, resolved: 2, highSolvesMatched: 4, overconfident: 2, overconfidentRate: 0.5 });
  assert.deepEqual(found.incidents, { [INCIDENT]: { matched: 4, unknown: 5, ruledOut: 2, resolved: 2, overconfident: 2 } });

  // What is staged shows the episode's own words: the stretch with the option's hash, or else the line.
  const staged = dreamCandidates(sources).filter((item) => item.kind === "decision-alternatives");
  assert.deepEqual(staged.map((item) => item.payload.alternative), [
    `\`${DELETE_0}\` [${INCIDENT}] was scored Solves 80% by local-logprobs and was later ruled out.`,
    `${CLAIM_LINE} [${INCIDENT}] was scored Solves 75% by local-logprobs and was later ruled out.`,
  ], "the forced delete is staged nowhere");
  // The namespace is the one the episode's line names, when its hash is the option's. The claim's line names none.
  assert.deepEqual(staged.map((item) => item.payload.target), [{ kind: "pod", namespace: "kafka", resource: "lab-broker-0" }, { kind: "pvc", resource: "data-lab-broker-0" }]);
  assert.deepEqual(staged.map((item) => item.key), [
    `${INCIDENT}\u0000${hashOptionHypothesis(DELETE_0)}\u0000${hashOptionTarget("lab-broker-0")}`,
    `${INCIDENT}\u0000${hashOptionHypothesis(DELETE_PVC)}\u0000${hashOptionTarget("data-lab-broker-0")}`,
  ]);
  assert.equal(JSON.stringify(staged).includes("--force"), false);

  // The same option in plain text and as a hash, in one window: one item. A decision that already lists it, in other
  // words with the same canonical key, stops it altogether.
  await evaluation(dir, summaryOf("jev", [candidate(DELETE_0, "lab-broker-0", 90)]), { when: "2026-12-08T11:00:00Z", incidentId: INCIDENT });
  const both = dreamCandidates(await sourcesOf(dir)).filter((item) => item.kind === "decision-alternatives");
  assert.equal(both.length, 2);
  await appendDecision(dir, { topic: "operations", title: "Grow the volume first", decision: "Grow the volume.", because: "A deleted pod comes back on the same disk.", environment: "lab", alternatives: [`\`kubectl -n kafka delete pod/lab-broker-0\` [${INCIDENT}] was scored Solves 70% by jev and was later ruled out.`] }, at("2026-12-09T10:00:00Z"));
  const after = dreamCandidates(await sourcesOf(dir)).filter((item) => item.kind === "decision-alternatives");
  assert.deepEqual(after.map((item) => item.payload.target.resource), ["data-lab-broker-0"]);

  // A kind in front of a name is not a resource: an option about a thing named "pod" is not about Pod/lab-broker-0.
  const other = path.join(await tempDir("kind-not-name"), "memory");
  const fence = await appendDecision(other, { topic: "operations", title: "Broker pods", decision: "Annotate, do not delete.", because: "History.", environment: "lab" }, at("2026-12-01T10:00:00Z"));
  // Every option carries the decision the episode cites, and that resolves none of them: the episode's own lines decide.
  await recordIncident(other, {
    id: INCIDENT,
    environment: "lab",
    started_at: "2026-12-08T09:00:00.000Z",
    resolved_at: "2026-12-08T15:00:00.000Z",
    root_cause: "A broker lost its disk.",
    resources: ["Pod/lab-broker-0", "kafka/StatefulSet/lab-kafka"],
    ruled_out: ["We deleted Pod/lab-broker-0 and it came back NotReady.", "We deleted StatefulSet/lab-kafka in namespace kafka and the brokers did not recover."],
    decision_ids: [fence.id],
  }, { now: at("2026-12-08T16:00:00Z") });
  const shared = { decisionIds: [fence.id] };
  const commands = ["kubectl delete pod pod -n kafka", "kubectl delete pod lab-broker-0 -n kafka", "kubectl delete statefulset lab-kafka -n kafka", "kubectl delete statefulset kafka -n kafka"];
  const hashedNamed = hashedFields(commands.map((command) => [{ command }, 50, shared]));
  assert.deepEqual(hashedNamed.candidates.map((item) => item.decision_ids), commands.map(() => [fence.id]));
  await evaluation(other, hashedNamed, { incidentId: INCIDENT });
  await evaluation(other, summaryOf("jev", commands.slice(0, 2).map((command) => ({ ...scoredAs(command, false, 50), decision_ids: [fence.id] }))), { when: "2026-12-08T10:30:00Z", incidentId: INCIDENT });
  const named = calibrateOptionEvals(await sourcesOf(other));
  const tally = (bucket) => [bucket.outcomes.ruledOut, bucket.outcomes.resolved, bucket.outcomes.unknown];
  assert.deepEqual(tally(named.backends["local-logprobs"]), [2, 0, 2], "hashed: lab-broker-0 and lab-kafka, not pod and not kafka");
  assert.deepEqual(tally(named.backends.jev), [1, 0, 1], "plain text: the same rule");
});

// ---- 8. the four live surfaces, end to end -------------------------------------------------------------------

const LIVE_CTX = "ctx-w4-lab";
const LIVE_DELETE_0 = `kubectl --context ${LIVE_CTX} -n kafka delete pod lab-broker-0`;
const LIVE_DELETE_2 = `kubectl --context ${LIVE_CTX} -n kafka delete pod lab-broker-2`;
const LIVE_READ = `kubectl --context ${LIVE_CTX} -n kafka get pods`;
const LIVE_INCIDENT = "inc_lab.w4-live";
const LIVE_QUESTION = "Which step brings the broker back?";
const LIVE_LABELS = ["Delete the first broker pod", "Delete the third broker pod", "Read the broker pods"];
const LIVE_TOOL = "mcp__kubernetes__pods_delete";

// A stub of the local scorer: every risk probe is answered no and every solves probe yes. Nothing leaves the process.
function eagerBackend() {
  const riskQuestions = RISK_PROBES.map((probe) => probe.question);
  const fetchImpl = async (_url, init) => {
    const body = JSON.parse(String(init.body));
    const yes = riskQuestions.some((item) => body.messages[1].content.includes(item)) ? 0 : 1;
    const reply = { choices: [{ logprobs: { content: [{ token: "x", top_logprobs: [{ token: "Yes", logprob: Math.log(yes) }, { token: "No", logprob: Math.log(1 - yes) }] }] } }] };
    return { status: 200, json: async () => reply, text: async () => JSON.stringify(reply) };
  };
  return { fetchImpl };
}

function runHook(event, env) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ["scripts/claude-gate.mjs"], { cwd: root, env: { PATH: process.env.PATH, ...NO_OPTION_EVAL_ENV, ...env }, stdio: ["pipe", "pipe", "pipe"] });
    let stdout = "";
    let stderr = "";
    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    child.stdout.on("data", (chunk) => { stdout += chunk; });
    child.stderr.on("data", (chunk) => { stderr += chunk; });
    const timer = setTimeout(() => { child.kill("SIGKILL"); reject(new Error(`the hook timed out\n${stderr}`)); }, 60000);
    child.on("error", (error) => { clearTimeout(timer); reject(error); });
    child.on("close", (code) => { clearTimeout(timer); resolve({ code, stdout, stderr }); });
    child.stdin.on("error", () => undefined);
    child.stdin.end(JSON.stringify(event));
  });
}

const cliRowOf = (lines) => lines.actions.find((row) => row.source === "cli").option_eval;

// Every option-eval line under memory/traces and memory/actions, parsed, and the text of those lines as it is on disk.
async function optionEvalLines(memoryDir) {
  const out = { traces: [], actions: [], text: "" };
  const walk = async (dir, side) => {
    let entries = [];
    try {
      entries = await readdir(dir, { withFileTypes: true });
    } catch {
      return;
    }
    for (const entry of entries.sort((left, right) => left.name.localeCompare(right.name))) {
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) await walk(full, side);
      else if (entry.name.endsWith(".jsonl")) {
        for (const line of (await readFile(full, "utf8")).split("\n").filter(Boolean)) {
          const row = JSON.parse(line);
          if (row.kind !== "option-eval") continue;
          out[side].push(row);
          out.text += `${line}\n`;
        }
      }
    }
  };
  await walk(path.join(memoryDir, "traces"), "traces");
  await walk(path.join(memoryDir, "actions"), "actions");
  return out;
}

test("the four live surfaces write hashes and no word of an option, and a dream matches them to a confirmed episode and stages what a person then accepts", async () => {
  const started = new Date();
  const today = started.toISOString().slice(0, 10);
  const dir = await tempDir("live");
  const memory = path.join(dir, "memory");
  const config = path.join(dir, "clusters.json");
  await writeFile(config, JSON.stringify({ environments: [{ name: "lab", trust: "allow-all", kubeContext: LIVE_CTX, namespace: "kafka", kafka: "lab", ownership: { verifiedAt: today, gitopsManaged: false } }] }), "utf8");
  const evalFile = path.join(dir, "eval.json");
  await writeFile(evalFile, JSON.stringify({ enabled: true, backend: "deterministic" }), "utf8");
  const request = { question: LIVE_QUESTION, options: [
    { label: LIVE_LABELS[0], summary: PROSE, command: LIVE_DELETE_0 },
    { label: LIVE_LABELS[1], command: LIVE_DELETE_2 },
    { label: LIVE_LABELS[2], command: LIVE_READ },
  ] };
  const file = path.join(dir, "options.json");
  await writeFile(file, JSON.stringify(request), "utf8");
  const pass = await startFixture({ kind: "pass" });
  const gate = await startFixture({ kind: "pass" });
  const env = { KAFKA_SRE_CONFIG: config, KAFKA_SRE_VERIFIER_URL: pass.url, KAFKA_SRE_VERIFIER_TIMEOUT_MS: "20000", KAFKA_SRE_AUDIT: path.join(dir, "audit") };
  const savedConfig = process.env.KAFKA_SRE_CONFIG;
  try {
    // 1. The options command.
    const cli = await runNode(["src/cli.mjs", "options", "--cluster", "lab", "--config", config, "--option-eval-config", evalFile, "--file", file, "--no-llm", "--memory", memory, "--correlation-id", "cor_w4live0001", "--incident-id", LIVE_INCIDENT], { env });
    assert.equal(cli.code, 0, cli.stderr);

    // 2. Pi: a command the agent runs, a command the operator types, a tool call, and an option block. Its scorer
    // is the stub, with every required check observed, so a change may be scored high.
    process.env.KAFKA_SRE_CONFIG = config;
    const handlers = {};
    writeGate({ on(name, fn) { handlers[name] = fn; }, sendUserMessage() {} }, {
      now: started,
      memoryDir: memory,
      auditDir: path.join(dir, "audit-pi"),
      verifyExecution: async () => ({ checked: true, execute: true, verdict: "pass", reason: "", sent: true }),
      reviewText: async () => null,
      optionEvalConfigFile: path.join(dir, "no-such-file.json"),
      optionScorer: { enabled: true, backend: "local-logprobs", baseUrl: "http://127.0.0.1:9/v1", fetchImpl: eagerBackend().fetchImpl, env: {} },
      requiredCollectors: ["broker-pods"],
      observedCollectors: ["broker-pods"],
      findings: ["Broker pod lab-broker-0 is NotReady."],
      correlationId: "cor_w4live0002",
      incidentId: LIVE_INCIDENT,
    });
    const yes = { hasUI: true, ui: { confirm: async () => true } };
    assert.equal(await handlers.tool_call({ toolName: "bash", input: { command: LIVE_DELETE_0 } }, yes), undefined);
    await handlers.user_bash({ command: LIVE_DELETE_2 }, yes);
    await handlers.tool_call({ toolName: LIVE_TOOL, input: { name: "lab-broker-0", namespace: "kafka", note: PROSE } }, yes);
    await handlers.message_end({ message: { role: "assistant", content: [{ type: "text", text: `<ASK_OPTIONS>\n${JSON.stringify(request)}\n</ASK_OPTIONS>` }] } });

    // 3. The Claude Code hook: a command and a tool call. It is given no incident and no correlation id.
    const hookEnv = { ...env, KAFKA_SRE_MEMORY: memory, KAFKA_SRE_OPTION_EVAL_CONFIG: path.join(dir, "no-such-file.json") };
    const hooked = await runHook({ session_id: "hook-w4-live", tool_name: "Bash", tool_input: { command: LIVE_DELETE_0 } }, hookEnv);
    assert.equal(hooked.code, 0, hooked.stderr);
    assert.equal(JSON.parse(hooked.stdout).hookSpecificOutput.permissionDecision, "ask");
    const hookedTool = await runHook({ session_id: "hook-w4-live", tool_name: LIVE_TOOL, tool_input: { name: "lab-broker-0", namespace: "kafka", note: PROSE } }, hookEnv);
    assert.equal(hookedTool.code, 0, hookedTool.stderr);

    // What is on disk: one trace line and one action row for each score that was shown, the same summary in both.
    const live = await optionEvalLines(memory);
    assert.deepEqual(live.actions.map((row) => [row.source, row.option_eval.option_count]), [["cli", 3], ["pi", 1], ["pi", 1], ["pi", 1], ["pi", 3], ["claude-code", 1], ["claude-code", 1]]);
    assert.equal(live.traces.length, 7);
    const summaries = (rows) => rows.map((row) => JSON.stringify([row.source, row.option_eval])).sort();
    assert.deepEqual(summaries(live.traces), summaries(live.actions));
    assert.deepEqual(live.actions.map((row) => [row.correlation_id ?? "", row.incident_id ?? ""]), [
      ["cor_w4live0001", LIVE_INCIDENT],
      ...Array.from({ length: 4 }, () => ["cor_w4live0002", LIVE_INCIDENT]),
      ["", ""], ["", ""],
    ], "the hook has no join id to give");

    // Every option of every row is a candidate, and every candidate is hashes, two listed words, numbers and flags.
    const candidates = live.actions.flatMap((row) => row.option_eval.candidates);
    assert.equal(candidates.length, 11);
    for (const row of [...live.traces, ...live.actions]) assert.equal(row.option_eval.candidates.length, row.option_eval.option_count);
    const allowed = ["hypothesis_sha256", "verb", "bare_action", "target_sha256", "target_namespace_sha256", "target_kind", "target_kind_sha256", "change_sha256", "environment", "risk_pct", "solves_pct", "blocked", "is_diagnostic", "dec_fenced", "inc_fenced", "decision_ids"];
    for (const item of candidates) {
      assert.match(item.hypothesis_sha256, HEX64);
      assert.deepEqual(Object.keys(item).filter((key) => !allowed.includes(key)), []);
      assert.equal(Object.hasOwn(item, "hypothesis") || Object.hasOwn(item, "target"), false);
      for (const [key, value] of Object.entries(item)) {
        if (typeof value === "string") assert.equal(key === "environment" ? ["lab", ""].includes(value) : (HEX64.test(value) || OPTION_EVAL_VERBS.includes(value) || OPTION_EVAL_TARGET_KINDS.includes(value)), true, `${key} is a hash, a listed word or the environment`);
      }
    }
    // Each candidate names the environment the write gate resolved for it: the row's own.
    for (const row of [...live.traces, ...live.actions]) assert.deepEqual(row.option_eval.candidates.map((item) => item.environment), row.option_eval.candidates.map(() => row.environment));
    assert.deepEqual([cliRowOf(live).candidates[0].target_namespace_sha256, cliRowOf(live).candidates[0].bare_action], [hashOptionNamespace("kafka"), true]);
    // One command is one hash, whichever surface scored it and however that surface wrote it.
    const deleteZero = hashOptionHypothesis(DELETE_0);
    const [cliRow, piTool, piTyped, piMcp, piBlock, hookRow, hookMcp] = live.actions.map((row) => row.option_eval);
    assert.deepEqual([cliRow.candidates[0], piTool.candidates[0], piBlock.candidates[0], hookRow.candidates[0]].map((item) => [item.hypothesis_sha256, item.verb, item.target_sha256, item.target_kind]),
      Array.from({ length: 4 }, () => [deleteZero, "delete", hashOptionTarget("lab-broker-0"), "pod"]));
    assert.deepEqual([cliRow.candidates[1], piTyped.candidates[0], piBlock.candidates[1]].map((item) => item.hypothesis_sha256), Array.from({ length: 3 }, () => hashOptionHypothesis(DELETE_2)));
    assert.deepEqual([piMcp.candidates[0], hookMcp.candidates[0]].map((item) => [item.hypothesis_sha256, item.verb, item.target_sha256, Object.hasOwn(item, "target_kind")]),
      Array.from({ length: 2 }, () => [hashOptionHypothesis(`tool ${LIVE_TOOL}`), "tool", hashOptionTarget("lab-broker-0"), false]));
    assert.ok(piTool.candidates[0].solves_pct >= HIGH_SOLVES_PCT && piBlock.candidates[0].solves_pct >= HIGH_SOLVES_PCT, "the stub scored the change high");
    assert.ok(cliRow.candidates[0].solves_pct < HIGH_SOLVES_PCT && hookRow.candidates[0].solves_pct < HIGH_SOLVES_PCT, "the rules alone did not");
    // Nothing of any option is in an option-eval line: no command, tool, resource, namespace, context, label, question or prose.
    for (const leak of ["kubectl", "lab-broker", "delete pod", "get pods", LIVE_CTX, "mcp__", "pods_delete", "kafka", LIVE_QUESTION, ...LIVE_LABELS, "broker pod", PROSE, "NotReady", "broker-pods", "riskDriver", "solvesDriver", "\"label\"", "\"hypothesis\"", "\"target\""]) {
      assert.equal(live.text.includes(leak), false, leak);
    }

    // 4. propose --score, on the GitOps-managed environment of its own fixture.
    const space = await workspace("w4-live");
    const gitMemory = path.join(space.dir, "memory");
    const scored = await runProposal(space.args({ score: true, "correlation-id": "cor_w4live0003", "incident-id": "inc_demo.w4-live" }), { now: PROPOSAL_NOW, env: {}, verifier: { baseUrl: pass.url, timeoutMs: 20000 }, auditDir: space.audit, memoryDir: gitMemory });
    assert.equal(scored.word, "allow");
    const proposed = await optionEvalLines(gitMemory);
    assert.deepEqual([proposed.traces.length, proposed.actions.length], [1, 1]);
    assert.deepEqual(proposed.traces[0].option_eval, proposed.actions[0].option_eval);
    const [topicCandidate] = proposed.actions[0].option_eval.candidates;
    assert.deepEqual([topicCandidate.hypothesis_sha256, topicCandidate.verb, topicCandidate.target_sha256, topicCandidate.target_kind], [hashOptionHypothesis("gitops apply KafkaTopic/events"), "apply", hashOptionTarget("events"), "kafkatopic"]);
    // The row a real proposal leaves holds the fingerprint of the manifest that was proposed, and no word of it.
    assert.equal(topicCandidate.change_sha256, hashOptionChange(await readFile(path.join(space.dir, "proposed.yaml"), "utf8")));
    assert.equal(topicCandidate.change_sha256, hashOptionChange(proposalTopic(6)));
    assert.equal(proposed.traces[0].option_eval.candidates[0].change_sha256, topicCandidate.change_sha256);
    for (const leak of ["partitions", "KafkaTopic", "kafkatopic/", "events", "apiVersion", "metadata", "clusters/demo", "gitops ", "\"hypothesis\"", "\"target\""]) assert.equal(proposed.text.includes(leak), false, leak);
    await recordIncident(gitMemory, { id: "inc_demo.w4-live", environment: "demo", started_at: "2026-12-06T07:00:00.000Z", resolved_at: "2026-12-06T09:00:00.000Z", root_cause: "The consumers were slow, not the topic.", resources: ["KafkaTopic/events"], ruled_out: ["gitops apply KafkaTopic/events did not clear the lag"] }, { now: at("2026-12-06T10:00:00Z") });
    const demo = calibrateOptionEvals(await collectDreamSources(gitMemory, { env: "demo", since: SINCE, now: NOW }));
    assert.deepEqual([demo.evaluations, demo.duplicatesDropped], [1, 1]);
    assert.deepEqual(demo.backends.deterministic.outcomes, { matched: 1, unknown: 0, ruledOut: 1, resolved: 0, highSolvesMatched: 0, overconfident: 0, overconfidentRate: null });

    // The incident is confirmed afterwards, in a person's words. It names broker-0 only.
    const resolved = new Date();
    await recordIncident(memory, {
      id: LIVE_INCIDENT,
      environment: "lab",
      started_at: new Date(started.getTime() - 3_600_000).toISOString(),
      resolved_at: resolved.toISOString(),
      root_cause: "The data disk of one broker filled up.",
      resources: ["Pod/lab-broker-0"],
      finding_keys: ["lab-broker-0|Pod|NotReady"],
      ruled_out: [`${DELETE_0} did not bring the broker back`],
      verified_checks: ["Growing the volume brought the broker back"],
    }, { now: resolved });
    const now = new Date(Date.now() + 1000);
    const since = new Date(started.getTime() - 86_400_000);
    const dream = { env: "lab", now, since, noLlm: true, ...asked(gate.url) };
    const decisionsFile = path.join(memory, "decisions.jsonl");
    const run = await runDreamConsolidation(memory, dream);

    // A tool call names no environment, so its two rows belong to no environment's dream. The other five evaluations
    // are lab's, each counted once. The delete of broker-0 is matched wherever it carries the incident's id: on the
    // CLI and twice on Pi. Broker-2 and the read stay unknown, and so does the hook's row, which has no id to join on.
    assert.deepEqual(live.actions.map((row) => row.environment), ["lab", "lab", "lab", "", "lab", "lab", ""]);
    const calibration = run.optionCalibration;
    assert.deepEqual([calibration.evaluations, calibration.duplicatesDropped, calibration.unattributed], [5, 5, 0]);
    for (const name of BACKENDS) assertBucket(calibration.backends[name], name);
    assert.deepEqual([calibration.backends.deterministic.evaluations, calibration.backends.deterministic.totalOptions], [2, 4]);
    assert.deepEqual(calibration.backends.deterministic.outcomes, { matched: 1, unknown: 3, ruledOut: 1, resolved: 0, highSolvesMatched: 0, overconfident: 0, overconfidentRate: null });
    assert.deepEqual([calibration.backends["local-logprobs"].evaluations, calibration.backends["local-logprobs"].totalOptions], [3, 5]);
    assert.deepEqual(calibration.backends["local-logprobs"].outcomes, { matched: 2, unknown: 3, ruledOut: 2, resolved: 0, highSolvesMatched: 2, overconfident: 2, overconfidentRate: 1 });
    assert.deepEqual(calibration.backends.jev.outcomes.matched + calibration.backends.jev.outcomes.unknown, 0);
    assert.deepEqual(calibration.incidents, { [LIVE_INCIDENT]: { matched: 3, unknown: 5, ruledOut: 3, resolved: 0, overconfident: 2 } });
    assert.equal(formatDreamResult(run).includes("kubectl"), false);

    // One item is staged for the two high scores of the one option, in the episode's words, and the verifier checked them.
    assert.deepEqual(run.inbox, { staged: 1, quarantined: 0, dropped: 0, kept: 0 });
    assert.equal(await fileText(decisionsFile), "", "a dream never writes decisions.jsonl");
    const [item] = await readDreamInbox(memory);
    assert.deepEqual([item.kind, item.status, item.environment, item.verifier.verdict, item.citations], ["decision-alternatives", "pending", "lab", "pass", [LIVE_INCIDENT]]);
    const alternative = `\`${DELETE_0}\` [${LIVE_INCIDENT}] was scored Solves ${piTool.candidates[0].solves_pct}% by local-logprobs and was later ruled out.`;
    assert.deepEqual(item.payload, { decision_id: "", incident_id: LIVE_INCIDENT, alternative, target: { kind: "pod", namespace: "kafka", resource: "lab-broker-0" }, solves_pct: piTool.candidates[0].solves_pct, backend: "local-logprobs" });
    const checked = gate.requests.map((request) => [request.body.command].flat().join(" "));
    assert.deepEqual([checked.length, [...new Set(checked)]], [2, [DELETE_0]], "the summary and the alternative each went to the verifier");
    const second = await runDreamConsolidation(memory, dream);
    assert.deepEqual(second.inbox, { staged: 0, quarantined: 0, dropped: 0, kept: 1 });

    // A person accepts it with the decision and its reason. One decision is written, scoped to the resource the episode names.
    const acceptEnv = { KAFKA_SRE_VERIFIER_URL: gate.url, KAFKA_SRE_VERIFIER_TIMEOUT_MS: "20000" };
    const bare = await runNode(["src/cli.mjs", "memory", "accept", item.id, "--memory", memory, "--now", now.toISOString()], { env: acceptEnv });
    assert.equal(bare.code, 1);
    assert.equal(await fileText(decisionsFile), "");
    const accepted = await runNode(["src/cli.mjs", "memory", "accept", item.id, "--memory", memory, "--now", now.toISOString(), "--decision", "Grow the volume before deleting a broker pod.", "--because", "A deleted pod comes back on the same full disk."], { env: acceptEnv });
    assert.equal(accepted.code, 0, accepted.stderr);
    const inForce = await readDecisions(memory, { env: "lab", status: "active", now });
    assert.equal(inForce.length, 1);
    assert.deepEqual([inForce[0].environment, inForce[0].scope, inForce[0].alternatives_rejected, inForce[0].links, inForce[0].decision], ["lab", { namespace: "kafka", resource: "lab-broker-0" }, [alternative], [LIVE_INCIDENT], "Grow the volume before deleting a broker pod."]);
    assert.equal((await readDreamInbox(memory))[0].status, "applied");

    // Later dreams stage nothing more: by the inbox, and by the decision itself when the inbox is gone.
    const written = await fileText(decisionsFile);
    assert.deepEqual((await runDreamConsolidation(memory, dream)).inbox, { staged: 0, quarantined: 0, dropped: 0, kept: 0 });
    await writeFile(path.join(memory, "dream-inbox.jsonl"), "", "utf8");
    assert.deepEqual((await runDreamConsolidation(memory, dream)).inbox, { staged: 0, quarantined: 0, dropped: 0, kept: 0 });
    assert.equal(await fileText(decisionsFile), written);
    assert.equal((await optionEvalLines(memory)).text, live.text, "a dream and an accept change no option-eval line");
  } finally {
    if (savedConfig === undefined) delete process.env.KAFKA_SRE_CONFIG;
    else process.env.KAFKA_SRE_CONFIG = savedConfig;
    await pass.close();
    await gate.close();
  }
});

// ---- 9. one episode, one environment, one target, one command, one revision --------------------------------

const alternatives = (sources) => dreamCandidates(sources).filter((item) => item.kind === "decision-alternatives");

test("an evaluation is linked to one episode or to none: a named incident never borrows another's outcome, and a correlation id two episodes list links nothing", async () => {
  const A = "inc_lab.a";
  const B = "inc_lab.b";
  const SHARED = "cor_w4shared01";
  const stamp = { now: at("2026-12-08T16:00:00Z") };
  // A says nothing about the option. B ruled it out, at a score that would be staged.
  const quiet = (extra = {}) => ({ id: A, environment: "lab", resolved_at: "2026-12-08T15:00:00.000Z", root_cause: "A certificate expired.", resources: ["Pod/lab-broker-0"], ...extra });
  const ruling = (extra = {}) => ({ id: B, environment: "lab", resolved_at: "2026-12-08T15:00:00.000Z", root_cause: "The data disk of one broker filled up.", resources: ["Pod/lab-broker-0"], ruled_out: [`${DELETE_0} did not bring the broker back`], ...extra });
  const elsewhere = { id: "inc_stg.c", environment: "stg", resolved_at: "2026-12-08T15:00:00.000Z", root_cause: "The same day, elsewhere.", resources: ["Pod/lab-broker-0"], correlation_ids: [SHARED] };
  const none = { matched: 0, unknown: 1, ruledOut: 0, resolved: 0, overconfident: 0 };
  const judge = async (label, episodes, join) => {
    const dir = path.join(await tempDir(label), "memory");
    for (const fields of episodes) await recordIncident(dir, fields, stamp);
    await evaluation(dir, summaryOf("jev", [candidate(DELETE_0, "lab-broker-0", 90)]), join);
    // Through what a dream reads from disk, not a hand-built object.
    const sources = await sourcesOf(dir);
    const found = calibrateOptionEvals(sources);
    assertBucket(found.totals, label);
    assert.equal(found.totals.totalOptions, 1, label);
    return { matched: found.totals.outcomes.matched, staged: alternatives(sources).length, incidents: found.incidents, dir };
  };
  const shared = { correlation_ids: [SHARED] };

  // The two links, each on its own, still link: by the incident the row names, and by a correlation id one episode lists.
  assert.deepEqual(await judge("id-named", [ruling(shared)], { incidentId: B, correlationId: SHARED }).then(({ matched, staged }) => [matched, staged]), [1, 1]);
  assert.deepEqual(await judge("id-listed", [quiet(), ruling(shared)], { correlationId: SHARED }).then(({ matched, staged }) => [matched, staged]), [1, 1]);

  // 1. The row names A. B lists the row's correlation id and ruled the option out. A's row is never B's outcome:
  // with A recorded and silent, with A recorded and listing the id too, and with A never recorded.
  const silent = await judge("id-borrow", [quiet(), ruling(shared)], { incidentId: A, correlationId: SHARED });
  assert.deepEqual([silent.matched, silent.staged, silent.incidents], [0, 0, { [A]: none }]);
  const both = await judge("id-borrow-both", [quiet(shared), ruling(shared)], { incidentId: A, correlationId: SHARED });
  assert.deepEqual([both.matched, both.staged, both.incidents], [0, 0, { [A]: none }]);
  const unrecorded = await judge("id-unrecorded", [ruling(shared)], { incidentId: A, correlationId: SHARED });
  assert.deepEqual([unrecorded.matched, unrecorded.staged, unrecorded.incidents], [0, 0, {}]);
  // The other way round: the row names B, and its correlation id is one A lists. The two ids disagree.
  const disagree = await judge("id-disagree", [quiet(shared), ruling()], { incidentId: B, correlationId: SHARED });
  assert.deepEqual([disagree.matched, disagree.staged, disagree.incidents], [0, 0, { [B]: none }]);

  // 2. The row names no incident, and both episodes list its correlation id: it is about neither.
  const twice = await judge("id-twice", [quiet(shared), ruling(shared)], { correlationId: SHARED });
  assert.deepEqual([twice.matched, twice.staged, twice.incidents], [0, 0, { [A]: none, [B]: none }]);

  // An episode of another environment that lists the id is a second episode all the same.
  const abroad = await judge("id-abroad", [ruling(shared), elsewhere], { correlationId: SHARED });
  assert.deepEqual([abroad.matched, abroad.staged, abroad.incidents], [0, 0, { [B]: none }]);
  const abroadNamed = await judge("id-abroad-named", [ruling(), elsewhere], { incidentId: B, correlationId: SHARED });
  assert.deepEqual([abroadNamed.matched, abroadNamed.staged, abroadNamed.incidents], [0, 0, { [B]: none }]);
  // What a dream reads of the other environment's episode is its id, its environment and its ids: no word of it.
  const read = await sourcesOf(abroad.dir);
  assert.deepEqual(read.incidents.map((item) => item.id), [B]);
  assert.deepEqual(read.incidentLinks, [{ id: B, environment: "lab", correlation_ids: [SHARED] }, { id: "inc_stg.c", environment: "stg", correlation_ids: [SHARED] }]);
  assert.equal(calibrateOptionEvals(await collectDreamSources(abroad.dir, { env: "stg", since: SINCE, now: NOW })).evaluations, 0);
});

test("a question about two environments is one row that names none: each candidate names its own environment, and each dream counts and matches only its own", async () => {
  const started = new Date();
  const today = started.toISOString().slice(0, 10);
  const dir = await tempDir("mixed");
  const memory = path.join(dir, "memory");
  const place = (name, trust) => ({ name, trust, kubeContext: `ctx-w4-${name}`, namespace: "kafka", kafka: name, ownership: { verifiedAt: today, gitopsManaged: false } });
  const environments = [place("lab", "allow-all"), place("stg", "allow-all"), place("prod", "read-only")];
  const config = path.join(dir, "clusters.json");
  await writeFile(config, JSON.stringify({ environments }), "utf8");
  const evalFile = path.join(dir, "eval.json");
  await writeFile(evalFile, JSON.stringify({ enabled: true, backend: "deterministic" }), "utf8");
  // One command, word for word, on three environments: only the context differs, so all three have one hash.
  const SAME = "kubectl delete pod broker-0 -n kafka";
  const on = (name) => `kubectl --context ctx-w4-${name} -n kafka delete pod broker-0`;
  const request = { question: "Which broker pod is deleted?", options: [
    { label: "The lab broker", command: on("lab") },
    { label: "The stg broker", command: on("stg") },
    { label: "The prod broker", command: on("prod") },
  ] };
  const file = path.join(dir, "options.json");
  await writeFile(file, JSON.stringify(request), "utf8");
  const pass = await startFixture({ kind: "pass" });
  try {
    // In the process: the question has no single environment, and each option has the one the gate resolved for
    // it, a refused option too. The field is not enumerable, so no card and no JSON holds it.
    const result = await evaluateAskOptions(request, {
      environments: listEnvironments({ environments }),
      environmentName: "lab",
      now: started,
      verifyExecution: async () => ({ checked: true, execute: true, verdict: "pass", reason: "", sent: true }),
      scorerOptions: { enabled: true, backend: "deterministic" },
    });
    assert.equal(result.ok, true, result.reason);
    assert.equal(result.environment, "");
    const shown = Object.fromEntries(result.options.map((entry) => [entry.label, entry]));
    assert.deepEqual(["The lab broker", "The stg broker", "The prod broker"].map((label) => [shown[label].option.environment, shown[label].blocked]), [["lab", false], ["stg", false], ["prod", true]]);
    for (const entry of result.options) {
      assert.equal(Object.keys(entry).includes("option") || JSON.stringify(entry).includes("\"environment\""), false);
      assert.equal(Object.getOwnPropertyDescriptor(entry, "option").enumerable, false);
      // The entry says it is of kind "command". It holds no key named option or command, and no word of the command.
      const dumped = JSON.stringify([entry, { ...entry }]);
      for (const leak of ["\"option\":", "\"command\":", "\"manifest_yaml\":", "\"tool\":"]) assert.equal(dumped.includes(leak), false, leak);
      assert.equal(JSON.stringify({ ...entry, shows: "" }).includes("kubectl"), false, "only the line that is shown holds the command");
    }
    const asJson = JSON.stringify(askOptionsJson(result, { cluster: "lab" }));
    for (const leak of ["\"option\":", "\"command\":", "\"environment\":", "\"manifest_yaml\":"]) assert.equal(asJson.includes(leak), false, `askOptionsJson holds no ${leak}`);
    assert.equal(askOptionsJson(result, { cluster: "lab" }).options.some((entry) => Object.hasOwn(entry, "option") || Object.hasOwn(entry, "command")), false);

    // The options command, twice: once for the lab incident and once for the stg one. --cluster says lab both times.
    const env = { KAFKA_SRE_CONFIG: config, KAFKA_SRE_VERIFIER_URL: pass.url, KAFKA_SRE_VERIFIER_TIMEOUT_MS: "20000", KAFKA_SRE_AUDIT: path.join(dir, "audit") };
    for (const incident of ["inc_lab.w4-mix", "inc_stg.w4-mix"]) {
      const cli = await runNode(["src/cli.mjs", "options", "--cluster", "lab", "--config", config, "--option-eval-config", evalFile, "--file", file, "--no-llm", "--memory", memory, "--incident-id", incident], { env });
      assert.equal(cli.code, 0, cli.stderr);
    }
    const lines = await optionEvalLines(memory);
    assert.deepEqual([lines.traces.length, lines.actions.length], [2, 2]);
    for (const row of [...lines.traces, ...lines.actions]) {
      assert.equal(row.environment, "", "the row names no environment, whatever --cluster said");
      assert.deepEqual(row.option_eval.candidates.map((item) => item.environment).sort(), ["lab", "prod", "stg"]);
      assert.deepEqual(row.option_eval.candidates.map((item) => item.hypothesis_sha256), Array.from({ length: 3 }, () => hashOptionHypothesis(SAME)));
      assert.deepEqual(row.option_eval.candidates.map((item) => [item.environment, item.blocked]).sort(), [["lab", false], ["prod", true], ["stg", false]]);
    }
    for (const leak of ["kubectl", "broker-0", "ctx-w4", "delete pod", "The lab broker", "\"kafka\""]) assert.equal(lines.text.includes(leak), false, leak);

    // Each environment confirms its own incident, in the same words.
    const resolved = new Date();
    for (const name of ["lab", "stg"]) {
      await recordIncident(memory, { id: `inc_${name}.w4-mix`, environment: name, started_at: new Date(started.getTime() - 3_600_000).toISOString(), resolved_at: resolved.toISOString(), root_cause: "The data disk of one broker filled up.", resources: ["Pod/broker-0"], ruled_out: [`${SAME} did not bring the broker back`] }, { now: resolved });
    }
    const window = { since: new Date(started.getTime() - 86_400_000), now: new Date(Date.now() + 1000) };
    const dreamOf = async (name) => {
      const sources = await collectDreamSources(memory, { env: name, ...window });
      return { sources, found: calibrateOptionEvals(sources), outcomes: optionEvalOutcomes(sources).map((item) => item.outcomes) };
    };
    // Every row holds the same hash three times. A dream counts one option of each row, its own, and matches it
    // only in the row that names its own incident.
    const lab = await dreamOf("lab");
    assert.deepEqual([lab.sources.traces.length, lab.sources.actions.length, lab.sources.sharedOptionEvals.traces.length, lab.sources.sharedOptionEvals.actions.length], [0, 0, 2, 2], "kept apart from the rows of the environment");
    assert.deepEqual([lab.found.evaluations, lab.found.duplicatesDropped, lab.found.totals.totalOptions, lab.found.totals.selectable, lab.found.totals.blocked], [2, 2, 2, 2, 0]);
    assert.deepEqual(lab.found.totals.outcomes, { matched: 1, unknown: 1, ruledOut: 1, resolved: 0, highSolvesMatched: 0, overconfident: 0, overconfidentRate: null });
    assert.deepEqual(lab.outcomes, [["ruled_out"], ["unknown"]]);
    assert.deepEqual(lab.found.incidents, { "inc_lab.w4-mix": { matched: 1, unknown: 0, ruledOut: 1, resolved: 0, overconfident: 0 } });
    assertBucket(lab.found.totals, "lab");
    const stg = await dreamOf("stg");
    assert.deepEqual([stg.found.evaluations, stg.found.totals.totalOptions], [2, 2]);
    assert.deepEqual(stg.outcomes, [["unknown"], ["ruled_out"]]);
    assert.deepEqual(stg.found.incidents, { "inc_stg.w4-mix": { matched: 1, unknown: 0, ruledOut: 1, resolved: 0, overconfident: 0 } });
    // The refused option is prod's: counted there as a clamp, and matched to nothing.
    const prod = await dreamOf("prod");
    assert.deepEqual([prod.found.evaluations, prod.found.totals.totalOptions, prod.found.totals.selectable, prod.found.totals.blocked, prod.found.totals.clamps.blocked, prod.found.totals.outcomes.matched], [2, 2, 0, 2, 2, 0]);
    // A row of no environment whose candidates name none is nobody's, as before.
    assert.equal((await dreamOf("demo")).found.evaluations, 0);

    // A row of this environment with a candidate stamped for another one, or for none: counted, and never matched.
    const [episodeOfLab] = lab.sources.incidents;
    const stampedRow = (candidates, environment = "lab") => ({ env: "lab", now: window.now, traces: [], audit: [], decisions: [], notes: [], everyIncident: new Set(["inc_lab.w4-mix"]), incidents: [episodeOfLab], actions: [{ kind: "option-eval", at: resolved.toISOString(), source: "pi", environment, incident_id: "inc_lab.w4-mix", option_eval: summaryOf("jev", candidates) }] });
    const broker = (extra) => ({ ...candidate(SAME, "broker-0", 90), ...extra });
    const own = stampedRow([broker({ environment: "stg" }), broker({ environment: "" }), broker({ environment: "lab" }), broker({})]);
    assert.deepEqual(optionEvalOutcomes(own), [{ at: resolved.toISOString(), backend: "jev", outcomes: ["unknown", "unknown", "ruled_out", "ruled_out"] }]);
    assert.deepEqual([calibrateOptionEvals(own).totals.totalOptions, calibrateOptionEvals(own).totals.outcomes.unknown, alternatives(own).length], [4, 2, 1]);
    assert.equal(calibrateOptionEvals(stampedRow([broker({})], "")).evaluations, 0, "no environment on the row and none on the candidate");
    assert.deepEqual(optionEvalOutcomes(stampedRow([broker({ environment: "stg" }), broker({ environment: "lab" })], "")).map((item) => item.outcomes), [["ruled_out"]]);
    // A candidate's environment is checked like the rest of it.
    for (const bad of ["lab, stg", "unmatched (lab)", " lab", 7, null, ["lab"]]) assert.equal(optionEvalSummary({ candidates: [broker({ environment: bad })] }), null, String(bad));
    assert.equal(optionEvalSummary({ candidates: [broker({ environment: "" })] }).candidates[0].environment, "");
  } finally {
    await pass.close();
  }
});

// A candidate for a command as a surface would write it, in plain text or as hashes.
const scoredAs = (command, hashed, solves = 90) => optionEvalFields({ entries: [{ selectable: true, option: { command }, score: liveScore(solves) }], operator: "shown", hashCandidates: hashed }).candidates[0];

// What a dream says of each candidate of one evaluation that names one resolved episode with these fields.
function outcomesOf(candidates, fields) {
  const sources = {
    env: "lab",
    traces: [],
    audit: [],
    decisions: [],
    incidents: [{ id: INCIDENT, environment: "lab", resolved_at: "2026-12-08T15:00:00.000Z", root_cause: "", resources: [], finding_keys: [], ruled_out: [], verified_checks: [], gitops_refs: [], ...fields }],
    actions: [{ kind: "option-eval", at: "2026-12-08T10:00:00.000Z", source: "pi", environment: "lab", incident_id: INCIDENT, option_eval: summaryOf("jev", candidates) }],
  };
  return optionEvalOutcomes(sources)[0].outcomes;
}

// The same commands judged twice, as plain text and as hashes: one rule for both.
function judgedBoth(commands, fields, want, label) {
  for (const hashed of [false, true]) assert.deepEqual(outcomesOf(commands.map((command) => scoredAs(command, hashed)), fields), want, `${label} (${hashed ? "hashed" : "plain text"})`);
}

test("two things of one name are never one target: a namespace and a kind must agree, and an option that points at no resource has no outcome", () => {
  const IN_A = "kubectl delete pod orders -n kafka-a";
  const IN_B = "kubectl delete pod orders -n kafka-b";
  const NOWHERE = "kubectl delete pod orders";
  const SENTENCE = "We deleted Pod/orders and it came back NotReady.";

  // The namespace. One option scored: an episode that names no namespace is about it.
  judgedBoth([IN_A], { resources: ["Pod/orders"], ruled_out: [SENTENCE] }, ["ruled_out"], "one namespace scored");
  judgedBoth([NOWHERE], { resources: ["Pod/orders"], ruled_out: [SENTENCE] }, ["ruled_out"], "no namespace anywhere");
  // Two scored, in two namespaces, and the episode names none: it is about neither.
  judgedBoth([IN_A, IN_B], { resources: ["Pod/orders"], ruled_out: [SENTENCE] }, ["unknown", "unknown"], "two namespaces scored, none named");
  judgedBoth([IN_A, IN_B], { finding_keys: ["orders|Pod|NotReady"], ruled_out: [SENTENCE] }, ["unknown", "unknown"], "two namespaces scored, none in the finding key");
  // The episode names one, in a resource or in a finding key: only the option in it.
  judgedBoth([IN_A, IN_B], { resources: ["kafka-a/Pod/orders"], ruled_out: [SENTENCE] }, ["ruled_out", "unknown"], "the episode names kafka-a");
  judgedBoth([IN_A, IN_B], { finding_keys: ["kafka-b/orders|Pod|NotReady"], ruled_out: [SENTENCE] }, ["unknown", "ruled_out"], "the finding key names kafka-b");
  judgedBoth([NOWHERE], { resources: ["kafka-a/Pod/orders"], ruled_out: [SENTENCE] }, ["unknown"], "the episode names a namespace and the option none");
  judgedBoth([NOWHERE], { resources: ["kafka-a/Pod/orders"], ruled_out: [`${NOWHERE} did not help`] }, ["unknown"], "quoted whole, and still in no namespace");
  // The line names one: in the command it quotes, or in words.
  judgedBoth([IN_A, IN_B], { resources: ["Pod/orders"], ruled_out: [`${IN_A} did not help`] }, ["ruled_out", "unknown"], "the line quotes -n kafka-a");
  judgedBoth([IN_A, IN_B], { resources: ["Pod/orders"], ruled_out: ["kubectl --namespace=kafka-b delete pods orders did not help"] }, ["unknown", "ruled_out"], "the line quotes --namespace=kafka-b");
  judgedBoth([IN_A, IN_B], { resources: ["Pod/orders"], ruled_out: ["We deleted Pod/orders in namespace kafka-b."] }, ["unknown", "ruled_out"], "the line says namespace kafka-b");
  judgedBoth([IN_A], { resources: ["Pod/orders"], ruled_out: ["We deleted Pod/orders in namespace kafka-b."] }, ["unknown"], "the line says another namespace");
  // The episode and the line each name one, and they differ: nothing agrees with both.
  judgedBoth([IN_A, IN_B], { resources: ["kafka-a/Pod/orders"], ruled_out: [`${IN_B} did not help`] }, ["unknown", "unknown"], "the episode and the line disagree");

  // The kind. Service/orders, Pod/orders and KafkaTopic/orders are three things.
  const SERVICE = "kubectl delete service orders -n kafka";
  const POD = "kubectl delete pod orders -n kafka";
  const TOPIC = "kubectl delete kafkatopic orders -n kafka";
  const three = [SERVICE, POD, TOPIC];
  judgedBoth(three, { resources: ["Service/orders"], ruled_out: ["We deleted Service/orders and the clients still failed."] }, ["ruled_out", "unknown", "unknown"], "the line names the kind");
  judgedBoth(three, { resources: ["KafkaTopic/orders"], ruled_out: ["We deleted orders and the lag stayed."] }, ["unknown", "unknown", "ruled_out"], "the episode names the kind");
  judgedBoth(three, { finding_keys: ["orders|Pod|CrashLoopBackOff"], ruled_out: ["We deleted orders and it crashed again."] }, ["unknown", "ruled_out", "unknown"], "the finding key names the kind");
  judgedBoth(["kubectl delete svc orders -n kafka", "kubectl delete pods orders -n kafka"], { resources: ["Service/orders"], ruled_out: ["We deleted orders and the clients still failed."] }, ["ruled_out", "unknown"], "a short or plural kind is the same kind");
  // The episode names two kinds, or none: a sentence with a bare name cannot say which.
  judgedBoth(three, { resources: ["Service/orders", "Pod/orders"], ruled_out: ["We deleted orders and nothing changed."] }, ["unknown", "unknown", "unknown"], "two kinds of one name");
  judgedBoth(three, { resources: ["orders"], ruled_out: ["We deleted orders and nothing changed."] }, ["unknown", "unknown", "unknown"], "a name with no kind");
  // A line that quotes the command names its kind itself, whatever else the episode lists.
  judgedBoth(three, { resources: ["Service/orders"], ruled_out: [`${POD} did not help`] }, ["unknown", "ruled_out", "unknown"], "the quoted command names the kind");
  judgedBoth(three, { resources: ["Service/orders", "Pod/orders"], ruled_out: ["We deleted Pod/orders and nothing changed."] }, ["unknown", "ruled_out", "unknown"], "the line picks one of two kinds");
  // A kind that is not on the list is matched by its hash, and is still never another kind.
  judgedBoth(["kubectl delete widget gizmo -n kafka"], { resources: ["Widget/gizmo"], ruled_out: ["We deleted gizmo and nothing changed."] }, ["ruled_out"], "an unlisted kind");
  judgedBoth(["kubectl delete widget gizmo -n kafka"], { resources: ["Gadget/gizmo"], ruled_out: ["We deleted gizmo and nothing changed."] }, ["unknown"], "another unlisted kind");
  // A resource a sentence names and the episode does not is not vouched for.
  judgedBoth([POD], { resources: ["Pod/payments"], ruled_out: ["We deleted orders and nothing changed."] }, ["unknown"], "a bare name the episode does not list");

  // No resource at all: quoted word for word in every list, and still unknown.
  const READ = "kubectl get pods -n kafka";
  judgedBoth([READ], { resources: ["Pod/orders"], ruled_out: [READ, `\`${READ}\` showed nothing`], verified_checks: [READ], root_cause: READ }, ["unknown"], "an option with no resource");
  judgedBoth([READ], { resources: ["Pod/orders"], verified_checks: [READ], root_cause: READ }, ["unknown"], "an option with no resource, in what resolved it");
  assert.deepEqual([Object.hasOwn(scoredAs(READ, true), "target_sha256"), Object.hasOwn(scoredAs(READ, false).target, "resource")], [false, false]);
});

test("resolved needs the episode to name the action: a decision id both carry, or a GitOps ref that is a resource alone, resolves nothing", () => {
  const scoredOption = (option, hashed, extra = {}) => ({ ...optionEvalFields({ entries: [{ selectable: true, option, score: liveScore(90) }], operator: "shown", hashCandidates: hashed }).candidates[0], ...extra });
  const both = (options, extra, fields, want, label) => {
    for (const hashed of [false, true]) assert.deepEqual(outcomesOf(options.map((option) => scoredOption(option, hashed, extra)), fields), want, `${label} (${hashed ? "hashed" : "plain text"})`);
  };

  // Two options on one pod. Both ran into the fence DEC-2026-001, and the resolved episode cites that decision.
  const DELETE = "kubectl delete pod orders -n kafka";
  const ROLL = "kubectl rollout restart pod/orders -n kafka";
  const fenced = { decision_ids: ["DEC-2026-001"], dec_fenced: true };
  const cited = { decision_ids: ["DEC-2026-001"], resources: ["kafka/Pod/orders"], root_cause: "The pod held a stale lock." };
  const two = [{ command: DELETE }, { command: ROLL }];
  both(two, fenced, cited, ["unknown", "unknown"], "a shared decision id and the same target");
  both(two, fenced, { ...cited, resources: ["Pod/orders"] }, ["unknown", "unknown"], "a shared decision id, no namespace in the episode");
  both(two, fenced, { ...cited, verified_checks: [`${ROLL} brought it back`] }, ["unknown", "resolved"], "only the restart is in verified_checks");
  both(two, fenced, { ...cited, verified_checks: [DELETE] }, ["resolved", "unknown"], "only the delete is in verified_checks");
  both(two, fenced, { ...cited, root_cause: DELETE }, ["resolved", "unknown"], "only the delete is the root cause, quoted whole");
  // The ids make no difference to what the episode itself says.
  both(two, {}, { ...cited, verified_checks: [DELETE] }, ["resolved", "unknown"], "no decision id on the options");

  // Two GitOps operations on one topic: the apply of a manifest and the delete of it.
  const manifest = "kind: KafkaTopic\nmetadata:\n  name: orders\n  namespace: kafka\nspec:\n  partitions: 6\n";
  const gitops = [{ proposed: manifest }, { manifest, operation: "delete" }];
  for (const hashed of [false, true]) {
    const [apply, remove] = gitops.map((option) => scoredOption(option, hashed));
    const keys = hashed ? [apply.hypothesis_sha256, remove.hypothesis_sha256] : [hashOptionHypothesis(apply.hypothesis), hashOptionHypothesis(remove.hypothesis)];
    assert.deepEqual(keys, [hashOptionHypothesis("gitops apply KafkaTopic/orders"), hashOptionHypothesis("gitops delete KafkaTopic/orders")]);
  }
  both(gitops, {}, { gitops_refs: ["KafkaTopic/orders"] }, ["unknown", "unknown"], "a ref that is the resource alone");
  both(gitops, {}, { resources: ["kafka/KafkaTopic/orders"], gitops_refs: ["KafkaTopic/orders"] }, ["unknown", "unknown"], "a bare ref, and the episode names the resource");
  both(gitops, fenced, { decision_ids: ["DEC-2026-001"], resources: ["kafka/KafkaTopic/orders"], gitops_refs: ["KafkaTopic/orders"] }, ["unknown", "unknown"], "a bare ref and a shared decision id");
  both(gitops, {}, { gitops_refs: ["gitops apply KafkaTopic/orders"] }, ["resolved", "unknown"], "the ref says apply");
  both(gitops, {}, { gitops_refs: ["gitops delete KafkaTopic/orders"] }, ["unknown", "resolved"], "the ref says delete");
  both(gitops, {}, { resources: ["kafka/KafkaTopic/orders"], gitops_refs: ["gitops apply KafkaTopic/orders"] }, ["resolved", "unknown"], "the ref says apply and the episode names the namespace");
  both(gitops, {}, { resources: ["other/KafkaTopic/orders"], gitops_refs: ["gitops apply KafkaTopic/orders"] }, ["unknown", "unknown"], "the ref says apply, in another namespace");
  both(gitops, {}, { gitops_refs: ["gitops apply KafkaTopic/payments"] }, ["unknown", "unknown"], "the ref says apply, of another topic");
});

// ---- the change of a GitOps option: two manifests for one resource are two options -------------------------

const topicManifest = (spec) => `apiVersion: kafka.strimzi.io/v1beta2\nkind: KafkaTopic\nmetadata:\n  name: orders\n  namespace: kafka\nspec:\n${spec}`;
// A changes the retention, B and C the partition count. All three are "gitops apply KafkaTopic/orders" in kafka.
const TOPIC_A = topicManifest("  partitions: 6\n  config:\n    retention.ms: 86400000\n");
const TOPIC_B = topicManifest("  partitions: 12\n");
const TOPIC_C = topicManifest("  partitions: 24\n");
// The diff that leads to B, with the whole file as its context.
const TOPIC_B_DIFF = "--- a/topics/orders.yaml\n+++ b/topics/orders.yaml\n@@ -1,7 +1,7 @@\n apiVersion: kafka.strimzi.io/v1beta2\n kind: KafkaTopic\n metadata:\n   name: orders\n   namespace: kafka\n spec:\n-  partitions: 6\n+  partitions: 12\n";
// The file that diff starts from, and the diff that leads from A to B.
const TOPIC_B_BASE = topicManifest("  partitions: 6\n");
const TOPIC_A_TO_B_DIFF = "--- a/topics/orders.yaml\n+++ b/topics/orders.yaml\n@@ -1,9 +1,7 @@\n apiVersion: kafka.strimzi.io/v1beta2\n kind: KafkaTopic\n metadata:\n   name: orders\n   namespace: kafka\n spec:\n-  partitions: 6\n-  config:\n-    retention.ms: 86400000\n+  partitions: 12\n";
const MANIFEST_WORDS = ["partitions", "retention.ms", "86400000", "apiVersion", "spec", "strimzi"];
const scoredChange = (option, hashed, solves = 90) => optionEvalFields({ entries: [{ selectable: true, option, score: liveScore(solves) }], operator: "shown", hashCandidates: hashed }).candidates?.[0] ?? null;

test("a candidate may hold the fingerprint of its change beside a plain or a hashed hypothesis, and a value that is not a fingerprint drops it", () => {
  const keep = (value) => optionEvalSummary({ candidates: [value] })?.candidates[0] ?? null;
  const change = hashOptionChange(TOPIC_B);
  const numbers = { risk_pct: 45, solves_pct: 80, blocked: false };
  const plain = { hypothesis: "gitops apply KafkaTopic/orders", change_sha256: change, target: { kind: "KafkaTopic", namespace: "kafka", resource: "orders" }, ...numbers };
  const hashed = { hypothesis_sha256: hashOptionHypothesis("gitops apply KafkaTopic/orders"), verb: "apply", target_sha256: hashOptionTarget("orders"), target_namespace_sha256: hashOptionNamespace("kafka"), target_kind: "kafkatopic", change_sha256: change, environment: "lab", ...numbers };
  assert.deepEqual(keep(plain), plain);
  assert.deepEqual(keep(hashed), hashed);
  assert.deepEqual(Object.keys(keep({ ...numbers, environment: "lab", change_sha256: change, hypothesis_sha256: hashed.hypothesis_sha256, note: TOPIC_B })), ["hypothesis_sha256", "change_sha256", "environment", "risk_pct", "solves_pct", "blocked"]);
  // Without the field a candidate is what it was.
  assert.equal(Object.hasOwn(keep({ hypothesis: DELETE_0, ...numbers }), "change_sha256"), false);

  let called = 0;
  const base = { hypothesis_sha256: hashed.hypothesis_sha256, ...numbers };
  const refused = {
    "upper case": { ...base, change_sha256: change.toUpperCase() },
    "63 characters": { ...base, change_sha256: change.slice(1) },
    "65 characters": { ...base, change_sha256: `${change}0` },
    "a letter that is not hex": { ...base, change_sha256: `g${change.slice(1)}` },
    "a line break": { ...base, change_sha256: `${change}\n` },
    "a short revision": { ...base, change_sha256: optionChangeRevision(change) },
    "a prefixed digest": { ...base, change_sha256: `sha256:${change}`.slice(0, 64) },
    "the manifest itself": { ...base, change_sha256: TOPIC_B },
    "empty text": { ...base, change_sha256: "" },
    "a number": { ...base, change_sha256: 7 },
    "null": { ...base, change_sha256: null },
    "a list": { ...base, change_sha256: [change] },
    "an object": { ...base, change_sha256: { value: change } },
    "a getter": Object.defineProperty({ ...base }, "change_sha256", { enumerable: true, get() { called += 1; return change; } }),
    "not enumerable": Object.defineProperty({ ...base }, "change_sha256", { enumerable: false, value: change }),
    "on a plain hypothesis, upper case": { hypothesis: "gitops apply KafkaTopic/orders", ...numbers, change_sha256: change.toUpperCase() },
    "on a plain hypothesis, a getter": Object.defineProperty({ hypothesis: "gitops apply KafkaTopic/orders", ...numbers }, "change_sha256", { enumerable: true, get() { called += 1; return change; } }),
  };
  for (const [name, value] of Object.entries(refused)) {
    assert.equal(keep(value), null, name);
    // One candidate that does not hold drops the whole summary: half a score is not kept.
    assert.equal(optionEvalSummary({ ...SUMMARY, candidates: [{ ...base }, value] }), null, name);
  }
  assert.equal(called, 0, "no getter is called");
});

test("the fingerprint of a change is of the manifest alone, the same for a diff and what it leads to, and a manifest with a credential or a Secret gets none and no candidate", async () => {
  const [changeA, changeB, changeC] = [TOPIC_A, TOPIC_B, TOPIC_C].map((text) => hashOptionChange(text));
  for (const change of [changeA, changeB, changeC]) assert.match(change, /^[0-9a-f]{64}$/);
  assert.equal(new Set([changeA, changeB, changeC]).size, 3);
  assert.equal(changeB, createHash("sha256").update(`ksre:option-change:v1\0${TOPIC_B}`).digest("hex"), "a prefix of its own, over the manifest as it is");
  // The way a line ends, \r\n or \r or \n, does not make another change. Anything else does: spaces at the end of a
  // line and blank lines before and after are content in a block scalar, and are never taken away.
  for (const same of [TOPIC_B.replaceAll("\n", "\r\n"), TOPIC_B.replaceAll("\n", "\r"), TOPIC_B.replace("\n", "\r\n")]) assert.equal(hashOptionChange(same), changeB);
  for (const other of [`\n\n${TOPIC_B}\n\n`, `\n${TOPIC_B}`, `${TOPIC_B}\n`, TOPIC_B.replace("partitions: 12", "partitions: 12 "), TOPIC_B.replace("partitions: 12", "partitions: 12  \t"), TOPIC_B.replace("name: orders", "name: orders "), TOPIC_B.trimEnd()]) {
    assert.match(hashOptionChange(other), /^[0-9a-f]{64}$/);
    assert.notEqual(hashOptionChange(other), changeB);
    // And a field that holds one beside a field that holds the other says two things.
    assert.equal(describeOption({ manifest: TOPIC_B, proposed: other }), null);
  }
  for (const other of [TOPIC_B.replace("12", "13"), TOPIC_B.replace("  partitions", "   partitions"), TOPIC_B.replace("orders", "Orders"), `${TOPIC_B}  replicas: 3\n`]) assert.notEqual(hashOptionChange(other), changeB);
  for (const none of ["", " \n\t\n", null, undefined, 7, [TOPIC_B], { manifest: TOPIC_B }]) assert.equal(hashOptionChange(none), "");

  // The short name a person writes in an episode: under the 24 characters an episode would refuse as opaque.
  assert.equal(optionChangeRevision(changeB), `rev_${changeB.slice(0, 12)}`);
  assert.match(optionChangeRevision(changeB), /^rev_[0-9a-f]{12}$/);
  for (const none of ["", changeB.toUpperCase(), changeB.slice(1), `${changeB}0`, optionChangeRevision(changeB), null, 7]) assert.equal(optionChangeRevision(none), "");

  // Each way a whole manifest is handed over gives the same fingerprint. So does a base with the diff that applies to
  // it exactly: the file the diff leads to is known, and it is that file that is fingerprinted.
  const patchB = hashOptionPatch(TOPIC_B_DIFF);
  for (const option of [
    { proposed: TOPIC_B }, { manifest: TOPIC_B }, { manifest_yaml: TOPIC_B }, { manifest: TOPIC_B, operation: "delete" },
    { manifest: TOPIC_B, proposed: TOPIC_B.replaceAll("\n", "\r\n"), manifest_yaml: TOPIC_B.replaceAll("\n", "\r") },
    { base: TOPIC_A, diff: TOPIC_A_TO_B_DIFF }, { base_yaml: TOPIC_A, patch: TOPIC_A_TO_B_DIFF }, { base: TOPIC_B_BASE, diff: TOPIC_B_DIFF },
    { base: TOPIC_A.replaceAll("\n", "\r\n"), diff: TOPIC_A_TO_B_DIFF.replaceAll("\n", "\r\n") },
    { base: TOPIC_A, base_yaml: TOPIC_A, diff: TOPIC_A_TO_B_DIFF, patch: TOPIC_A_TO_B_DIFF, proposed: TOPIC_B },
  ]) {
    assert.equal(describeOption(option).changeSha256, changeB, Object.keys(option).join(","));
  }
  assert.equal(describeOption({ proposed: TOPIC_A }).changeSha256, changeA);
  assert.equal(applyUnifiedDiff(TOPIC_A, TOPIC_A_TO_B_DIFF), TOPIC_B);
  assert.equal(applyUnifiedDiff(TOPIC_B_BASE, TOPIC_B_DIFF), TOPIC_B);
  assert.equal(applyUnifiedDiff("", `--- /dev/null\n+++ b/topics/orders.yaml\n@@ -0,0 +1,7 @@\n${TOPIC_B.replace(/^/gm, "+").replace(/\+$/, "")}`), TOPIC_B, "a new file");
  // A diff with no base says nothing of the lines it does not show. It has a fingerprint of another kind, made from the
  // whole diff, and it is never the fingerprint of a manifest.
  assert.match(patchB, /^[0-9a-f]{64}$/);
  assert.equal(patchB, createHash("sha256").update(`ksre:option-patch:v1\0${TOPIC_B_DIFF.trimEnd()}`).digest("hex"), "a prefix of its own, over the whole diff");
  assert.notEqual(patchB, changeB);
  assert.notEqual(patchB, hashOptionChange(TOPIC_B_DIFF));
  for (const option of [{ diff: TOPIC_B_DIFF }, { patch: TOPIC_B_DIFF }, { diff: TOPIC_B_DIFF.replaceAll("\n", "\r\n") }, { diff: `\n${TOPIC_B_DIFF}\n\n` }, { diff: TOPIC_B_DIFF, patch: TOPIC_B_DIFF }]) {
    assert.equal(describeOption(option).changeSha256, patchB, Object.keys(option).join(","));
    assert.equal(describeOption(option).hypothesis, "gitops apply KafkaTopic/orders");
  }
  for (const other of [
    TOPIC_B_DIFF.replace("orders.yaml\n+++", "orders-b.yaml\n+++"), TOPIC_B_DIFF.replace("@@ -1,7 +1,7 @@", "@@ -1,7 +1,7 @@ spec"), TOPIC_B_DIFF.replace("-  partitions: 6", "-  partitions: 3"), TOPIC_A_TO_B_DIFF,
    // Spaces at the end of an added, a removed and an unchanged line are part of the line.
    TOPIC_B_DIFF.replace("+  partitions: 12", "+  partitions: 12 "), TOPIC_B_DIFF.replace("-  partitions: 6", "-  partitions: 6  "), TOPIC_B_DIFF.replace(" spec:", " spec: "), TOPIC_B_DIFF.replace("+  partitions: 12", "+  partitions: 12\t"),
  ]) {
    assert.match(hashOptionPatch(other), /^[0-9a-f]{64}$/);
    assert.notEqual(hashOptionPatch(other), patchB);
    assert.equal(describeOption({ diff: TOPIC_B_DIFF, patch: other }), null);
  }
  for (const none of ["", TOPIC_B, "--- a/x.yaml\n+++ b/x.yaml\n", "--- a/x.yaml\n+++ b/x.yaml\n@@ -1,2 +1,2 @@\n kind: KafkaTopic\n spec: none\n", "@@ -1 +1 @@\n-a: 1\n+a: 2\n", `${TOPIC_B_DIFF}${TOPIC_B_DIFF}`, TOPIC_B_DIFF.replace("+  partitions", "?  partitions"), null, 7, [TOPIC_B_DIFF]]) assert.equal(hashOptionPatch(none), "", String(none).slice(0, 40));
  // A base the diff does not apply to gives nothing, and the diff alone is not taken in its place. Nor is half a statement.
  const failClosed = {
    "another base": { base: TOPIC_C, diff: TOPIC_A_TO_B_DIFF },
    "a base that differs in a line the diff removes": { base: TOPIC_A.replace("86400000", "3600000"), diff: TOPIC_A_TO_B_DIFF },
    "a base that differs in a context line": { base: TOPIC_A.replace("namespace: kafka", "namespace: other"), diff: TOPIC_A_TO_B_DIFF },
    "a base with a line more": { base: `${TOPIC_A}    cleanup.policy: delete\n`, diff: TOPIC_A_TO_B_DIFF },
    "a base with no diff": { base: TOPIC_A },
    "a base and a whole manifest, no diff": { base: TOPIC_A, proposed: TOPIC_B },
    "a whole manifest and a diff, no base": { manifest: TOPIC_B, diff: TOPIC_B_DIFF },
    "a base and a diff that lead elsewhere than the whole manifest": { base: TOPIC_A, diff: TOPIC_A_TO_B_DIFF, proposed: TOPIC_C },
    "two whole manifests": { manifest: TOPIC_B, proposed: TOPIC_A },
    "two bases": { base: TOPIC_A, base_yaml: TOPIC_B_BASE, diff: TOPIC_A_TO_B_DIFF },
    "two diffs": { diff: TOPIC_B_DIFF, patch: TOPIC_A_TO_B_DIFF },
    "a hunk that says the wrong count": { base: TOPIC_A, diff: TOPIC_A_TO_B_DIFF.replace("@@ -1,9 +1,7 @@", "@@ -1,8 +1,7 @@") },
    "a hunk that starts on the wrong line": { base: TOPIC_A, diff: TOPIC_A_TO_B_DIFF.replace("@@ -1,9 +1,7 @@", "@@ -2,9 +2,7 @@") },
    "a manifest that is not text": { manifest: { kind: "KafkaTopic" } },
    "a diff that is not text": { diff: [TOPIC_B_DIFF] },
    "a base that is not text": { base: 7, diff: TOPIC_A_TO_B_DIFF },
  };
  for (const [name, option] of Object.entries(failClosed)) {
    assert.equal(describeOption(option), null, name);
    assert.equal(canonicalOption(option), null, name);
    for (const hashed of [false, true]) assert.equal(scoredChange(option, hashed), null, `${name} (${hashed ? "hashed" : "plain text"})`);
  }
  for (const [base, diff] of [[TOPIC_C, TOPIC_A_TO_B_DIFF], [TOPIC_A, TOPIC_B_DIFF.replace("@@ -1,7 +1,7 @@", "@@ -1,6 +1,6 @@")], [TOPIC_A, TOPIC_B], [TOPIC_A, ""], [null, TOPIC_A_TO_B_DIFF]]) assert.equal(applyUnifiedDiff(base, diff), "");
  // A caller that names the option itself may hand over a fingerprint it worked out. One that is not a fingerprint is left out.
  assert.equal(describeOption({ hypothesis: "gitops apply KafkaTopic/orders", target: { resource: "orders" }, change_sha256: changeB }).changeSha256, changeB);
  for (const bad of [changeB.toUpperCase(), changeB.slice(1), TOPIC_B, 7]) assert.equal(Object.hasOwn(describeOption({ hypothesis: "gitops apply KafkaTopic/orders", change_sha256: bad }), "changeSha256"), false);
  // A command and a tool call have none.
  for (const option of [{ command: DELETE_0 }, { command: DELETE_0, change_sha256: changeB }, { toolName: "mcp__kafka__delete_pod", input: { pod: "lab-broker-0" } }]) assert.equal(Object.hasOwn(describeOption(option), "changeSha256"), false);
  for (const hashed of [false, true]) {
    assert.equal(scoredChange({ proposed: TOPIC_B }, hashed).change_sha256, changeB);
    assert.equal(scoredChange({ diff: TOPIC_B_DIFF }, hashed).change_sha256, patchB);
    assert.equal(scoredChange({ base: TOPIC_A, diff: TOPIC_A_TO_B_DIFF }, hashed).change_sha256, changeB);
    assert.equal(Object.hasOwn(scoredChange({ command: DELETE_0 }, hashed), "change_sha256"), false);
  }

  // Screened before anything is hashed: a credential anywhere in the text, or a Secret at any depth.
  const withToken = TOPIC_B.replace("  namespace: kafka\n", `  namespace: kafka\n  annotations:\n    deploy-token: ${GH_TOKEN}\n`);
  const secret = "apiVersion: v1\nkind: Secret\nmetadata:\n  name: orders\n  namespace: kafka\nstringData:\n  partitions: twelve\nspec: none\n";
  const unsafe = {
    "a token in an annotation": { proposed: withToken },
    "a token, as manifest_yaml": { manifest_yaml: withToken },
    "a Secret": { manifest: secret },
    "a quoted Secret": { proposed: secret.replace("kind: Secret", "kind: \"Secret\"") },
    "a Secret with a comment": { proposed: secret.replace("kind: Secret", "kind: 'Secret'   # sealed") },
    "a Secret as the second document": { proposed: `${TOPIC_B}---\n${secret}` },
    "a Secret inside a list": { proposed: `apiVersion: v1\nkind: List\nmetadata:\n  name: orders\nitems:\n  - apiVersion: v1\n    kind: Secret\n    metadata:\n      name: inner\nspec: none\n` },
    "a Secret that starts a list item": { proposed: "apiVersion: v1\nkind: List\nmetadata:\n  name: orders\nitems:\n  - kind: Secret\n    apiVersion: v1\n    metadata:\n      name: inner\nspec: none\n" },
    "a diff that adds a token": { diff: TOPIC_B_DIFF.replace("+  partitions: 12\n", `+  partitions: 12\n+  token: ${GH_TOKEN}\n`) },
    "a diff that removes a token": { diff: TOPIC_B_DIFF.replace("-  partitions: 6\n", `-  partitions: 6\n-  token: ${GH_TOKEN}\n`) },
    "a diff of a Secret": { diff: "--- a/s.yaml\n+++ b/s.yaml\n@@ -1,5 +1,5 @@\n apiVersion: v1\n kind: Secret\n metadata:\n   name: orders\n-spec: old\n+spec: none\n" },
    "a diff that turns a Secret into a topic": { diff: "--- a/s.yaml\n+++ b/s.yaml\n@@ -1,5 +1,5 @@\n apiVersion: v1\n-kind: Secret\n+kind: KafkaTopic\n metadata:\n   name: orders\n spec:\n   partitions: 12\n" },
  };
  assert.notEqual(scrubText(withToken), withToken);
  for (const [name, option] of Object.entries(unsafe)) {
    const text = option.proposed ?? option.manifest ?? option.manifest_yaml ?? option.diff;
    assert.equal(describeOption(option), null, name);
    assert.equal(canonicalOption(option), null, name);
    if (!Object.hasOwn(option, "diff")) assert.equal(hashOptionChange(text), "", name);
    for (const hashed of [false, true]) assert.equal(scoredChange(option, hashed), null, `${name} (${hashed ? "hashed" : "plain text"})`);
  }
  // A kind that only starts or ends like Secret is not one.
  for (const kind of ["SecretStore", "SealedSecret", "ExternalSecret"]) assert.match(describeOption({ proposed: TOPIC_B.replace("KafkaTopic", kind) }).changeSha256, /^[0-9a-f]{64}$/, kind);

  // On disk, through a surface's own writer: the unsafe options leave no candidate and no fingerprint, the clean ones
  // leave a fingerprint, and no word of any manifest is in a trace line or an action row.
  for (const hashed of [false, true]) {
    const dir = path.join(await tempDir(`change-disk-${hashed ? "hashed" : "plain"}`), "memory");
    const fieldsOf = (options) => optionEvalFields({ entries: options.map((option) => ({ label: PROSE, selectable: true, option, score: liveScore(80) })), operator: "shown", hashCandidates: hashed });
    const dirty = fieldsOf(Object.values(unsafe));
    assert.deepEqual([dirty.option_count, Object.hasOwn(dirty, "candidates")], [Object.keys(unsafe).length, false]);
    assert.deepEqual(await evaluation(dir, dirty, { incidentId: INCIDENT }), { trace: true, action: true });
    const afterDirty = await optionEvalLines(dir);
    assert.deepEqual([afterDirty.traces.length, afterDirty.actions.length], [1, 1]);
    for (const leak of [...MANIFEST_WORDS, "change_sha256", "candidates", GH_TOKEN, "Secret", "twelve", "stringData"]) assert.equal(afterDirty.text.includes(leak), false, `${leak} (${hashed ? "hashed" : "plain text"})`);

    const clean = fieldsOf([{ proposed: TOPIC_A }, { proposed: TOPIC_B }, { diff: TOPIC_B_DIFF }, { base: TOPIC_A, diff: TOPIC_A_TO_B_DIFF }, ...Object.values(unsafe), ...Object.values(failClosed)]);
    assert.deepEqual(clean.candidates.map((item) => item.change_sha256), [changeA, changeB, patchB, changeB]);
    assert.deepEqual(await evaluation(dir, clean, { when: "2026-12-08T10:05:00Z", incidentId: INCIDENT }), { trace: true, action: true });
    const lines = await optionEvalLines(dir);
    assert.deepEqual([lines.traces.length, lines.actions.length], [2, 2]);
    for (const row of [lines.traces[1], lines.actions[1]]) assert.deepEqual(row.option_eval.candidates.map((item) => item.change_sha256), [changeA, changeB, patchB, changeB]);
    for (const leak of [...MANIFEST_WORDS, GH_TOKEN, "Secret", "twelve", "stringData", PROSE]) assert.equal(lines.text.includes(leak), false, `${leak} (${hashed ? "hashed" : "plain text"})`);
    if (hashed) for (const leak of ["orders", "KafkaTopic", "\"kafka\"", "gitops"]) assert.equal(lines.text.includes(leak), false, leak);
  }
});

test("two manifests for one resource are two changes: a ref that names no revision is about neither, and a ref that names one is about that one alone", async () => {
  const [changeA, changeB, changeC] = [TOPIC_A, TOPIC_B, TOPIC_C].map((text) => hashOptionChange(text));
  const [revA, revB, revC] = [changeA, changeB, changeC].map((change) => optionChangeRevision(change));
  const GENERIC = "gitops apply KafkaTopic/orders";
  // What a dream says of each candidate of each evaluation, all of them about one resolved episode with these fields.
  const sourcesFor = (evaluations, fields, decisions = []) => ({
    env: "lab",
    now: NOW,
    traces: [],
    audit: [],
    decisions,
    notes: [],
    everyIncident: new Set([INCIDENT]),
    incidents: [{ id: INCIDENT, environment: "lab", resolved_at: "2026-12-08T15:00:00.000Z", root_cause: "", resources: [], finding_keys: [], ruled_out: [], verified_checks: [], gitops_refs: [], ...fields }],
    actions: evaluations.map((candidates, index) => ({ kind: "option-eval", at: `2026-12-08T10:0${index}:00.000Z`, source: "pi", environment: "lab", incident_id: INCIDENT, option_eval: summaryOf("jev", candidates) })),
  });
  const judged = (evaluations, fields) => optionEvalOutcomes(sourcesFor(evaluations, fields)).map((item) => item.outcomes);
  const stagedFor = (evaluations, fields, decisions) => dreamCandidates(sourcesFor(evaluations, fields, decisions)).filter((item) => item.kind === "decision-alternatives");

  for (const hashed of [false, true]) {
    const mode = hashed ? "hashed" : "plain text";
    const a = scoredChange({ proposed: TOPIC_A }, hashed);
    const b = scoredChange({ proposed: TOPIC_B }, hashed);
    const two = [[a, b]];
    const is = (fields, want, label, evaluations = two) => assert.deepEqual(judged(evaluations, fields), want, `${label} (${mode})`);

    // 1. One action on one target, and two changes. A base and the diff that leads from it to B is B. The diff alone is not.
    const without = ({ change_sha256: _change, ...rest }) => rest;
    assert.deepEqual(without(a), without(b), mode);
    const applied = scoredChange({ base: TOPIC_A, diff: TOPIC_A_TO_B_DIFF }, hashed);
    const alone = scoredChange({ diff: TOPIC_B_DIFF }, hashed);
    assert.deepEqual([a.change_sha256, b.change_sha256, applied.change_sha256, alone.change_sha256], [changeA, changeB, changeB, hashOptionPatch(TOPIC_B_DIFF)], mode);
    assert.deepEqual([without(applied), without(alone)], [without(b), without(b)], mode);
    if (hashed) assert.deepEqual([a.hypothesis_sha256, a.target_sha256, a.target_namespace_sha256, a.target_kind], [hashOptionHypothesis(GENERIC), hashOptionTarget("orders"), hashOptionNamespace("kafka"), "kafkatopic"]);
    else assert.deepEqual([a.hypothesis, a.target], [GENERIC, { kind: "KafkaTopic", namespace: "kafka", resource: "orders" }]);

    // 2. A ref that names the action and no revision resolves neither.
    is({ gitops_refs: [GENERIC] }, [["unknown", "unknown"]], "a generic ref");
    is({ resources: ["kafka/KafkaTopic/orders"], gitops_refs: [GENERIC] }, [["unknown", "unknown"]], "a generic ref, the episode names the topic");
    is({ verified_checks: [`\`${GENERIC}\` cleared the lag`] }, [["unknown", "unknown"]], "a generic verified check");
    is({ root_cause: GENERIC }, [["unknown", "unknown"]], "a generic root cause");
    const calibrated = calibrateOptionEvals(sourcesFor(two, { gitops_refs: [GENERIC] }));
    assert.deepEqual([calibrated.totals.outcomes.matched, calibrated.totals.outcomes.resolved, calibrated.totals.outcomes.unknown], [0, 0, 2], mode);

    // 3. A ruled-out line that names no revision rules out neither, and nothing is staged.
    const genericRuledOut = { ruled_out: [`${GENERIC} did not clear lag`] };
    is(genericRuledOut, [["unknown", "unknown"]], "a generic ruled-out line");
    assert.equal(stagedFor(two, genericRuledOut).length, 0, mode);
    assert.equal(calibrateOptionEvals(sourcesFor(two, genericRuledOut)).totals.outcomes.ruledOut, 0, mode);

    // 4. A ref that names B's revision resolves B alone, however the revision is written.
    for (const ref of [
      `${GENERIC} ${revB}`,
      `gitops apply ${revB} KafkaTopic/orders`,
      `\`${GENERIC}\` [${revB}]`,
      `${GENERIC} (${revB}).`,
      `${GENERIC} sha256:${changeB}`,
      `${GENERIC} sha256:${changeB.slice(0, 20)}`,
      `${GENERIC} ${changeB}`,
      `${GENERIC} ${revB.toUpperCase().replace("REV_", "rev_")}`,
    ]) {
      is({ gitops_refs: [ref] }, [["unknown", "resolved"]], `gitops_refs: ${ref}`);
      is({ verified_checks: [`${ref} cleared the lag`] }, [["unknown", "resolved"]], `verified_checks: ${ref}`);
    }
    is({ gitops_refs: [`${GENERIC} ${revA}`] }, [["resolved", "unknown"]], "A's revision");
    is({ resources: ["kafka/KafkaTopic/orders"], gitops_refs: [`${GENERIC} ${revB}`] }, [["unknown", "resolved"]], "B's revision, the episode names the namespace");
    is({ resources: ["other/KafkaTopic/orders"], gitops_refs: [`${GENERIC} ${revB}`] }, [["unknown", "unknown"]], "B's revision, in another namespace");
    is({ gitops_refs: [`gitops delete KafkaTopic/orders ${revB}`] }, [["unknown", "unknown"]], "B's revision on another action");
    is({ gitops_refs: [`gitops apply KafkaTopic/payments ${revB}`] }, [["unknown", "unknown"]], "B's revision on another topic");
    // Each change may have a line of its own.
    is({ gitops_refs: [`${GENERIC} ${revB}`], ruled_out: [`${GENERIC} ${revA} did not help`] }, [["ruled_out", "resolved"]], "A ruled out and B resolved");

    // 5. A ruled-out line that names A's revision rules out A alone, and A alone is staged, named by its revision.
    const ruledOutA = { ruled_out: [`${GENERIC} ${revA} did not help`] };
    is(ruledOutA, [["ruled_out", "unknown"]], "A's revision ruled out");
    const staged = stagedFor(two, ruledOutA);
    assert.equal(staged.length, 1, mode);
    assert.equal(staged[0].payload.alternative, `${GENERIC} ${revA} [${INCIDENT}] was scored Solves 90% by jev and was later ruled out.`, mode);
    assert.equal(staged[0].key.endsWith(`\u0000${changeA}`), true, mode);
    for (const leak of [...MANIFEST_WORDS, changeB, revB]) assert.equal(JSON.stringify(staged).includes(leak), false, `${leak} (${mode})`);
    // Both ruled out, each by its revision: two items, one for each change.
    const bothOut = { ruled_out: [`${GENERIC} ${revA} did not help`, `${GENERIC} ${revB} made it worse`] };
    is(bothOut, [["ruled_out", "ruled_out"]], "each ruled out by its revision");
    assert.deepEqual(stagedFor(two, bothOut).map((item) => item.payload.alternative.split(" [")[0]), [`${GENERIC} ${revA}`, `${GENERIC} ${revB}`], mode);
    // A decision that already lists A's revision for this incident stops A. One that lists B's, or no revision, does not.
    const listing = (alternative) => [{ id: "DEC-2026-001", status: "active", environment: "lab", topic: "operations", title: "Orders topic", decision: "Keep it.", because: "History.", alternatives_rejected: [alternative] }];
    assert.equal(stagedFor(two, ruledOutA, listing(staged[0].payload.alternative)).length, 0, `already listed (${mode})`);
    assert.equal(stagedFor(two, ruledOutA, listing(`${GENERIC} [${revA}] [${INCIDENT}] was rejected.`)).length, 0, `already listed, in brackets (${mode})`);
    assert.equal(stagedFor(two, ruledOutA, listing(`${GENERIC} ${revB} [${INCIDENT}] was scored Solves 90% by jev and was later ruled out.`)).length, 1, `another revision is listed (${mode})`);
    assert.equal(stagedFor(two, ruledOutA, listing(`${GENERIC} [${INCIDENT}] was scored Solves 90% by jev and was later ruled out.`)).length, 1, `no revision is listed (${mode})`);

    // 6. The revision of a manifest nobody scored is about neither. So are two revisions in one line.
    is({ gitops_refs: [`${GENERIC} ${revC}`] }, [["unknown", "unknown"]], "C's revision");
    is({ gitops_refs: [`${GENERIC} sha256:${changeC}`] }, [["unknown", "unknown"]], "C's digest");
    is({ ruled_out: [`${GENERIC} ${revC} did not help`] }, [["unknown", "unknown"]], "C's revision ruled out");
    is({ gitops_refs: [`${GENERIC} ${revA} ${revB}`] }, [["unknown", "unknown"]], "two revisions in one line");
    is({ gitops_refs: [`${GENERIC} ${revC}`] }, [["unknown"]], "C's revision against B alone", [[b]]);

    // 7. The same manifest scored twice is one change: a generic ref is about it.
    is({ gitops_refs: [GENERIC] }, [["resolved"], ["resolved"]], "B twice, in two evaluations", [[b], [scoredChange({ proposed: TOPIC_B }, hashed)]]);
    is({ gitops_refs: [GENERIC] }, [["resolved", "resolved"]], "B, and a base with the diff that leads to B", [[b, applied]]);
    // A diff alone is another change than the manifest it may lead to: nothing says what the rest of its file is.
    is({ gitops_refs: [GENERIC] }, [["unknown", "unknown"]], "B and a diff alone", [[b, alone]]);
    is({ gitops_refs: [`${GENERIC} ${revB}`] }, [["resolved", "unknown"]], "B and a diff alone, B's revision", [[b, alone]]);
    is({ gitops_refs: [`${GENERIC} ${optionChangeRevision(alone.change_sha256)}`] }, [["unknown", "resolved"]], "B and a diff alone, the diff's revision", [[b, alone]]);
    is({ gitops_refs: [GENERIC] }, [["resolved"]], "a diff alone", [[alone]]);
    is({ gitops_refs: [GENERIC] }, [["resolved"]], "B alone", [[b]]);
    is({ gitops_refs: [`${GENERIC} ${revB}`] }, [["resolved"]], "B alone, by its revision", [[b]]);
    is({ ruled_out: [`${GENERIC} did not clear lag`] }, [["ruled_out"], ["ruled_out"]], "B twice, ruled out", [[b], [scoredChange({ proposed: TOPIC_B }, hashed)]]);
    // The two changes in two evaluations still compete, and each is told apart by its revision.
    is({ gitops_refs: [GENERIC] }, [["unknown"], ["unknown"]], "A and B in two evaluations", [[a], [b]]);
    is({ gitops_refs: [`${GENERIC} ${revB}`] }, [["unknown"], ["resolved"]], "A and B in two evaluations, B's revision", [[a], [b]]);
    // An option with no fingerprint beside one that has one is another change, and no revision is ever about it.
    const bare = without(b);
    is({ gitops_refs: [GENERIC] }, [["unknown", "unknown"]], "a candidate with no fingerprint beside B", [[bare, b]]);
    is({ gitops_refs: [`${GENERIC} ${revB}`] }, [["unknown", "resolved"]], "a candidate with no fingerprint, B's revision", [[bare, b]]);
    is({ gitops_refs: [`${GENERIC} ${revB}`] }, [["unknown"]], "a candidate with no fingerprint alone, a revision", [[bare]]);
    is({ gitops_refs: [GENERIC] }, [["resolved"]], "a candidate with no fingerprint alone, a generic ref", [[bare]]);
    // A change in another namespace is another target and does not compete.
    const elsewhere = scoredChange({ proposed: TOPIC_A.replace("namespace: kafka", "namespace: kafka-b") }, hashed);
    is({ resources: ["kafka/KafkaTopic/orders"], gitops_refs: [GENERIC] }, [["unknown", "resolved"]], "A in another namespace", [[elsewhere, b]]);
  }

  // Plain and hashed rows of the two changes in one window are judged together.
  const mixed = [[scoredChange({ proposed: TOPIC_A }, false)], [scoredChange({ proposed: TOPIC_B }, true)]];
  assert.deepEqual(judged(mixed, { gitops_refs: [GENERIC] }), [["unknown"], ["unknown"]]);
  assert.deepEqual(judged(mixed, { gitops_refs: [`${GENERIC} ${revB}`] }), [["unknown"], ["resolved"]]);
  assert.deepEqual(judged([[scoredChange({ proposed: TOPIC_B }, false)], [scoredChange({ proposed: TOPIC_B }, true)]], { gitops_refs: [GENERIC] }), [["resolved"], ["resolved"]]);
  // A command is no change: a line about it that carries a revision word says a change no command has.
  const POD = "kubectl delete pod orders -n kafka";
  assert.deepEqual(judged([[scoredAs(POD, true)]], { ruled_out: [`${POD} did not help`] }), [["ruled_out"]]);
  assert.deepEqual(judged([[scoredAs(POD, true)]], { ruled_out: [`${POD} ${revB} did not help`] }), [["unknown"]]);

  // The same from disk: an episode a person recorded, rows a surface wrote, and what a dream reads back.
  for (const hashed of [false, true]) {
    const mode = hashed ? "hashed" : "plain text";
    const fields = optionEvalFields({ entries: [TOPIC_A, TOPIC_B].map((proposed) => ({ label: PROSE, selectable: true, option: { proposed }, score: liveScore(90) })), operator: "shown", hashCandidates: hashed });
    const onDisk = async (label, episodeFields) => {
      const dir = path.join(await tempDir(`change-${label}-${hashed ? "hashed" : "plain"}`), "memory");
      await episode(dir, { root_cause: "The topic had too few partitions for the consumers.", resources: ["kafka/KafkaTopic/orders"], finding_keys: [], ruled_out: [], verified_checks: [], ...episodeFields });
      await evaluation(dir, fields, { incidentId: INCIDENT });
      const sources = await sourcesOf(dir);
      const lines = await optionEvalLines(dir);
      for (const leak of MANIFEST_WORDS) assert.equal(lines.text.includes(leak), false, `${leak} (${label}, ${mode})`);
      return { sources, outcomes: optionEvalOutcomes(sources).map((item) => item.outcomes), found: calibrateOptionEvals(sources), staged: dreamCandidates(sources).filter((item) => item.kind === "decision-alternatives") };
    };
    const generic = await onDisk("generic", { gitops_refs: [GENERIC] });
    assert.deepEqual([generic.outcomes, generic.found.totals.outcomes.matched, generic.found.totals.outcomes.unknown], [[["unknown", "unknown"]], 0, 2], mode);
    const genericOut = await onDisk("generic-out", { ruled_out: [`${GENERIC} did not clear lag`] });
    assert.deepEqual([genericOut.outcomes, genericOut.staged.length], [[["unknown", "unknown"]], 0], mode);
    const byRevision = await onDisk("rev-b", { gitops_refs: [`${GENERIC} ${revB}`] });
    assert.deepEqual(byRevision.sources.incidents[0].gitops_refs, [`${GENERIC} ${revB}`], "the revision is kept as it was written");
    assert.deepEqual([byRevision.outcomes, byRevision.found.totals.outcomes.resolved, byRevision.found.totals.outcomes.unknown], [[["unknown", "resolved"]], 1, 1], mode);
    const ruledOut = await onDisk("rev-a-out", { ruled_out: [`${GENERIC} ${revA} did not help`] });
    assert.deepEqual([ruledOut.outcomes, ruledOut.found.totals.outcomes.ruledOut, ruledOut.staged.length], [[["ruled_out", "unknown"]], 1, 1], mode);
    assert.equal(ruledOut.staged[0].payload.alternative.startsWith(`${GENERIC} ${revA} [${INCIDENT}]`), true, mode);
    const unscored = await onDisk("rev-c", { gitops_refs: [`${GENERIC} ${revC}`] });
    assert.deepEqual(unscored.outcomes, [["unknown", "unknown"]], mode);
  }
  // A whole digest is 64 characters in a row, which an episode refuses as opaque text. The short revision is what is written.
  const refusing = path.join(await tempDir("change-digest"), "memory");
  await assert.rejects(episode(refusing, { gitops_refs: [`${GENERIC} sha256:${changeB}`] }));

  // An item named by its revision passes the same gate as every other, is applied by a person, and is not staged again.
  // The episode names B with a digest short enough to be recorded: sha256: and 20 characters.
  const pass = await startFixture({ kind: "pass" });
  try {
    for (const hashed of [false, true]) {
      const mode = hashed ? "hashed" : "plain text";
      const dir = path.join(await tempDir(`change-apply-${hashed ? "hashed" : "plain"}`), "memory");
      const shortDigest = `sha256:${changeB.slice(0, 20)}`;
      await episode(dir, { root_cause: "The topic had too few partitions for the consumers.", resources: ["kafka/KafkaTopic/orders"], finding_keys: [], verified_checks: [], ruled_out: [`${GENERIC} ${revA} did not help`], gitops_refs: [`${GENERIC} ${shortDigest}`] });
      await evaluation(dir, optionEvalFields({ entries: [TOPIC_A, TOPIC_B].map((proposed) => ({ label: PROSE, selectable: true, option: { proposed }, score: liveScore(90) })), operator: "shown", hashCandidates: hashed }), { incidentId: INCIDENT });
      const sources = await sourcesOf(dir);
      assert.deepEqual(sources.incidents[0].gitops_refs, [`${GENERIC} ${shortDigest}`], mode);
      assert.deepEqual(optionEvalOutcomes(sources).map((item) => item.outcomes), [["ruled_out", "resolved"]], mode);
      const [item] = dreamCandidates(sources).filter((found) => found.kind === "decision-alternatives");
      const gated = await gateDreamItem(item, asked(pass.url));
      assert.deepEqual([gated.dropped, gated.failed, gated.payload.alternative], [false, false, item.payload.alternative], mode);
      const run = await runDreamConsolidation(dir, { env: "lab", now: NOW, since: SINCE, noLlm: true, ...asked(pass.url) });
      assert.deepEqual(run.inbox, { staged: 1, quarantined: 0, dropped: 0, kept: 0 }, mode);
      const [pending] = (await readDreamInbox(dir)).filter((found) => found.kind === "decision-alternatives");
      assert.deepEqual([pending.status, pending.payload.alternative], ["pending", `${GENERIC} ${revA} [${INCIDENT}] was scored Solves 90% by local-logprobs and was later ruled out.`], mode);
      for (const leak of [...MANIFEST_WORDS, changeA, changeB]) assert.equal(JSON.stringify(pending).includes(leak), false, `${leak} (${mode})`);
      const applied = await applyDreamItem(dir, pending.id, { now: NOW, ...asked(pass.url), decision: "Do not shorten the retention of orders.", because: "It did not clear the lag." });
      assert.equal(applied.status, "applied", mode);
      const [row] = await readDecisions(dir, { env: "lab", status: "active", now: NOW });
      assert.deepEqual(row.alternatives_rejected, [pending.payload.alternative], mode);
      assert.equal(dreamCandidates(await sourcesOf(dir)).filter((found) => found.kind === "decision-alternatives").length, 0, `not staged again (${mode})`);
    }
  } finally {
    await pass.close();
  }
});

test("two diffs with no base are two changes when they differ in a removed line, in where a hunk is, or in the file they name, whatever the lines that stay", async () => {
  const GENERIC = "gitops apply KafkaTopic/orders";
  const target = { kind: "KafkaTopic", namespace: "kafka", resource: "orders" };
  const header = (file = "orders") => `--- a/topics/${file}.yaml\n+++ b/topics/${file}.yaml\n`;
  const pairs = {
    // The lines that stay are the same two, and nothing is added: only the removed line tells them apart.
    "another removed line": [
      `${header()}@@ -8,3 +8,2 @@\n   config:\n-    retention.ms: 86400000\n     cleanup.policy: delete\n`,
      `${header()}@@ -8,3 +8,2 @@\n   config:\n-    max.message.bytes: 1048576\n     cleanup.policy: delete\n`,
    ],
    // The same line removed between the same lines, at two places of the file.
    "another place": [
      `${header()}@@ -10,4 +10,3 @@\n   config:\n-    retention.ms: 86400000\n     cleanup.policy: delete\n     segment.bytes: 1073741824\n`,
      `${header()}@@ -24,4 +24,3 @@\n   config:\n-    retention.ms: 86400000\n     cleanup.policy: delete\n     segment.bytes: 1073741824\n`,
    ],
    // The same hunk, of two files.
    "another file": [
      `${header("orders-a")}@@ -10,4 +10,3 @@\n   config:\n-    retention.ms: 86400000\n     cleanup.policy: delete\n     segment.bytes: 1073741824\n`,
      `${header("orders-b")}@@ -10,4 +10,3 @@\n   config:\n-    retention.ms: 86400000\n     cleanup.policy: delete\n     segment.bytes: 1073741824\n`,
    ],
  };
  const words = [...MANIFEST_WORDS, "cleanup.policy", "max.message.bytes", "1048576", "segment.bytes", "orders-a", "topics/", "@@"];
  for (const [name, [first, second]] of Object.entries(pairs)) {
    const [changeFirst, changeSecond] = [first, second].map((diff) => hashOptionPatch(diff));
    for (const change of [changeFirst, changeSecond]) assert.match(change, /^[0-9a-f]{64}$/, name);
    assert.notEqual(changeFirst, changeSecond, name);
    // Nothing is added and the lines that stay are the same: a fingerprint of the new lines alone would be one.
    const stays = (diff) => diff.split("\n").filter((line) => line.startsWith(" ")).join("\n");
    assert.equal(stays(first), stays(second), name);
    assert.equal([first, second].some((diff) => /^\+(?!\+\+ )/m.test(diff)), false, name);
    const [revFirst, revSecond] = [changeFirst, changeSecond].map((change) => optionChangeRevision(change));
    for (const hashed of [false, true]) {
      const mode = `${name}, ${hashed ? "hashed" : "plain text"}`;
      const fields = optionEvalFields({ entries: [first, second].map((diff) => ({ label: PROSE, selectable: true, option: { diff, target }, score: liveScore(90) })), operator: "shown", hashCandidates: hashed });
      assert.deepEqual(fields.candidates.map((item) => item.change_sha256), [changeFirst, changeSecond], mode);
      const { change_sha256: _one, ...one } = fields.candidates[0];
      const { change_sha256: _two, ...two } = fields.candidates[1];
      assert.deepEqual(one, two, `one action on one target (${mode})`);
      if (!hashed) assert.deepEqual([one.hypothesis, one.target], [GENERIC, target], mode);
      const onDisk = async (label, episodeFields) => {
        const dir = path.join(await tempDir(`patch-${name.replaceAll(" ", "-")}-${label}-${hashed ? "hashed" : "plain"}`), "memory");
        await episode(dir, { root_cause: "The topic kept more than its disk could hold.", resources: ["kafka/KafkaTopic/orders"], finding_keys: [], ruled_out: [], verified_checks: [], ...episodeFields });
        assert.deepEqual(await evaluation(dir, fields, { incidentId: INCIDENT }), { trace: true, action: true });
        const lines = await optionEvalLines(dir);
        for (const row of [lines.traces[0], lines.actions[0]]) assert.deepEqual(row.option_eval.candidates.map((item) => item.change_sha256), [changeFirst, changeSecond], mode);
        for (const leak of words) assert.equal(lines.text.includes(leak), false, `${leak} (${label}, ${mode})`);
        const sources = await sourcesOf(dir);
        return { outcomes: optionEvalOutcomes(sources).map((item) => item.outcomes), found: calibrateOptionEvals(sources).totals.outcomes, staged: dreamCandidates(sources).filter((item) => item.kind === "decision-alternatives") };
      };
      // A line that names no revision is about neither.
      const generic = await onDisk("generic", { gitops_refs: [GENERIC], ruled_out: [`${GENERIC} did not clear the disk`] });
      assert.deepEqual([generic.outcomes, generic.found.matched, generic.found.resolved, generic.found.ruledOut, generic.staged.length], [[["unknown", "unknown"]], 0, 0, 0, 0], mode);
      // A line that names one is about that one alone.
      const named = await onDisk("named", { ruled_out: [`${GENERIC} ${revFirst} did not clear the disk`], gitops_refs: [`${GENERIC} ${revSecond}`] });
      assert.deepEqual([named.outcomes, named.found.matched, named.found.resolved, named.found.ruledOut, named.staged.length], [[["ruled_out", "resolved"]], 2, 1, 1, 1], mode);
      assert.equal(named.staged[0].payload.alternative.startsWith(`${GENERIC} ${revFirst} [${INCIDENT}]`), true, mode);
      assert.equal(JSON.stringify(named.staged).includes(revSecond), false, mode);
      const other = await onDisk("named-other", { ruled_out: [`${GENERIC} ${revSecond} did not clear the disk`], gitops_refs: [`${GENERIC} ${revFirst}`] });
      assert.deepEqual([other.outcomes, other.staged.length], [[["resolved", "ruled_out"]], 1], mode);
    }
  }
});

test("a manifest is read as YAML before it is fingerprinted: a Secret written any way YAML allows, and YAML that is not read, leave no candidate and no fingerprint, on every field and beside any other", async () => {
  const [changeA, changeB] = [TOPIC_A, TOPIC_B].map((text) => hashOptionChange(text));
  const list = (items) => `apiVersion: v1\nkind: List\nmetadata:\n  name: orders\n${items}`;
  // A Secret inside a List, each written another way. All of it is YAML, and all of it parses.
  const hidden = {
    "a quoted key and a quoted value": list("items:\n  - apiVersion: v1\n    \"kind\": \"Secret\"\n    metadata:\n      name: inner\n"),
    "single quotes": list("items:\n  - apiVersion: v1\n    'kind': 'Secret'\n    metadata:\n      name: inner\n"),
    "a quoted key that starts the item": list("items:\n  - \"kind\": \"Secret\"\n    apiVersion: v1\n"),
    "escapes in the key and the value": list("items:\n  - \"k\\u0069nd\": \"S\\x65cret\"\n    apiVersion: v1\n"),
    "a flow mapping as the item": list("items:\n  - { kind: Secret, apiVersion: v1, metadata: { name: s } }\n"),
    "a flow mapping over two lines": list("items:\n  - { \"kind\":\n      \"Secret\" }\n"),
    "a flow sequence of a flow mapping": list("items: [{\"kind\":\"Secret\"}]\n"),
    "JSON": JSON.stringify({ apiVersion: "v1", kind: "List", metadata: { name: "orders" }, items: [{ apiVersion: "v1", kind: "Secret", metadata: { name: "inner" }, stringData: { partitions: "twelve" } }] }),
    "JSON over several lines": JSON.stringify({ apiVersion: "v1", kind: "List", items: [{ kind: "Secret", metadata: { name: "inner" } }] }, null, 2),
    "an item that is not indented": list("items:\n- \"kind\": \"Secret\"\n  apiVersion: v1\n"),
    "an item inside an item": list("items:\n  - apiVersion: v1\n    kind: List\n    items:\n      - - 'kind': \"Secret\"\n"),
    "a SecretList": "apiVersion: v1\nkind: SecretList\nmetadata:\n  name: orders\nitems: []\n",
    "a secretlist in other letters": list("items:\n  - \"Kind\": 'SECRETLIST'\n"),
    "a Secret with a line break after it": list("items:\n  - kind: \"Secret\\n\"\n"),
    "a Secret as the second document, quoted":`${TOPIC_B}---\n"kind": 'Secret'\nmetadata: { name: inner }\n`,
  };
  // YAML this module does not read. What it cannot read it does not fingerprint.
  const unread = {
    "an anchor and an alias": `${TOPIC_B}first: &a\n  kind: KafkaTopic\nsecond: *a\n`,
    "a merge key": `${TOPIC_B}extra:\n  <<: { kind: KafkaTopic }\n`,
    "a tag on the kind": TOPIC_B.replace("kind: KafkaTopic", "kind: !!str Secret"),
    "a tag of its own": TOPIC_B.replace("spec:\n", "spec: !tag\n"),
    "a directive": `%YAML 1.2\n---\n${TOPIC_B}`,
    "a complex key": `${TOPIC_B}? kind\n: Secret\n`,
    "a block scalar as the kind": TOPIC_B.replace("kind: KafkaTopic", "kind: |-\n  Secret"),
    "a folded scalar as the kind": list("items:\n  - kind: >\n      Secret\n"),
    "a kind with no value": list("items:\n  - kind:\n    apiVersion: v1\n"),
    "a kind that is a list": list("items:\n  - kind: [Secret]\n"),
    "a kind that is a mapping": list("items:\n  - kind: { name: Secret }\n"),
    "a kind that is two words": list("items:\n  - kind: \"not a kind\"\n"),    "a tab in the indentation": TOPIC_B.replace("  name: orders", "\tname: orders"),
    "a brace that is not closed": `${TOPIC_B}extra: { kind: KafkaTopic\n`,
    "a quote that is not closed": `${TOPIC_B}extra: "kind\n`,
    "an escape that is not one": `${TOPIC_B}extra: "\\q"\n`,
    "a flow sequence that holds a key": list("items: [ kind: Secret ]\n"),
    "a key given twice": TOPIC_B.replace("kind: KafkaTopic\n", "kind: KafkaTopic\nkind: Secret\n"),
  };
  for (const [name, text] of Object.entries(hidden)) {
    const docs = parseStrictYamlDocs(text);
    assert.notEqual(docs, null, `${name} is read`);
    assert.equal(astHasSecret(docs), true, name);
  }
  for (const [name, text] of Object.entries(unread)) assert.equal(parseStrictYamlDocs(text), null, name);
  const dirty = { ...hidden, ...unread };
  const diffOf = (lines, mark = "+") => `--- a/topics/orders.yaml\n+++ b/topics/orders.yaml\n@@ -1,1 +1,${mark === "+" ? lines.length + 1 : 1} @@\n apiVersion: v1\n${lines.map((line) => `${mark}${line}`).join("\n")}\n`;
  // A diff shows pieces of a file. Each piece is read line by line, on the side that is removed too.
  const dirtyDiffs = {
    "a diff that adds a quoted Secret": diffOf(["\"kind\": \"Secret\""]),
    "a diff that removes a quoted Secret": diffOf(["'kind': 'Secret'"], "-"),
    "a diff that adds a flow Secret": diffOf(["items:", "  - { kind: Secret, apiVersion: v1 }"]),
    "a diff that adds a flow Secret over two lines": diffOf(["items: [{ \"kind\":", "  \"Secret\" }]"]),
    "a diff that adds an escaped Secret": diffOf(["  - \"k\\u0069nd\": \"S\\x65cret\""]),
    "a diff that adds a SecretList": diffOf(["kind: SecretList"]),
    "a diff that adds a kind with no value": diffOf(["kind:", "  Secret"]),
    "a diff that adds a block scalar kind": diffOf(["kind: |-", "  Secret"]),
    "a diff that adds a tag": diffOf(["kind: !!str Secret"]),
    "a diff that adds an alias": diffOf(["spec: *a"]),
    "a diff that adds a merge key": diffOf(["<<: { a: b }"]),
    "a diff that adds a tab": diffOf(["\tkind: KafkaTopic"]),
    "a diff with a token": diffOf([`token: ${GH_TOKEN}`]),
    "a diff of two files": `${TOPIC_B_DIFF}${TOPIC_B_DIFF}`,
  };
  for (const [name, text] of Object.entries(dirty)) {
    assert.equal(manifestIsClean(text), false, name);
    assert.equal(hashOptionChange(text), "", name);
  }
  for (const [name, text] of Object.entries(dirtyDiffs)) {
    assert.equal(diffIsClean(text), false, name);
    assert.equal(hashOptionPatch(text), "", name);
    assert.equal(applyUnifiedDiff("apiVersion: v1\n", text), "", name);
  }
  // What is clean stays clean: other kinds, the same YAML with no Secret in it, and the diffs above.
  // A cluster as Strimzi writes one: comments, quoted values, lists of mappings, a list that is not indented, dotted
  // keys, numbers, a flow list, a block scalar, a secretName, and a second document.
  const cluster = [
    "# The lab cluster.",
    "---",
    "apiVersion: kafka.strimzi.io/v1beta2",
    "kind: Kafka",
    "metadata:",
    "  name: lab-kafka",
    "  namespace: kafka",
    "  labels: {app.kubernetes.io/part-of: lab, tier: \"data\"}",
    "  annotations:",
    "    strimzi.io/node-pools: enabled   # with pools",
    "    strimzi.io/kraft: 'enabled'",
    "spec:",
    "  kafka:",
    "    version: 3.9.0",
    "    metadataVersion: \"3.9-IV0\"",
    "    listeners:",
    "    - name: plain",
    "      port: 9092",
    "      type: internal",
    "      tls: false",
    "    - name: tls",
    "      port: 9093",
    "      type: internal",
    "      tls: true",
    "      authentication:",
    "        type: tls",
    "      configuration:",
    "        brokerCertChainAndKey:",
    "          secretName: lab-kafka-tls",
    "          certificate: tls.crt",
    "    config:",
    "      offsets.topic.replication.factor: 3",
    "      min.insync.replicas: 2",
    "      log.retention.hours: 168",
    "      auto.create.topics.enable: \"false\"",
    "    resources:",
    "      requests: { cpu: 500m, memory: 2Gi }",
    "      limits:",
    "        memory: 2Gi",
    "    jvmOptions:",
    "      -Xms: 1024m",
    "      -Xmx: 1024m",
    "    template:",
    "      pod:",
    "        tolerations: []",
    "        affinity: {}",
    "    logging:",
    "      type: inline",
    "      loggers:",
    "        kafka.root.logger.level: INFO",
    "    metricsConfig:",
    "      type: jmxPrometheusExporter",
    "      valueFrom:",
    "        configMapKeyRef:",
    "          name: kafka-metrics",
    "          key: kafka-metrics-config.yml",
    "  entityOperator:",
    "    topicOperator: {}",
    "    userOperator: {}",
    "---",
    "apiVersion: v1",
    "kind: ConfigMap",
    "metadata:",
    "  name: kafka-metrics",
    "  namespace: kafka",
    "data:",
    "  kafka-metrics-config.yml: |",
    "    lowercaseOutputName: true",
    "    rules:",
    "    - pattern: kafka.server<type=(.+), name=(.+)><>Value",
    "      name: kafka_server_$1_$2",
    "",
    "  note: >-",
    "    Two lines",
    "    folded into one.",
    "",
  ].join("\n");
  assert.deepEqual(describeOption({ proposed: cluster })?.target, { kind: "Kafka", namespace: "kafka", resource: "lab-kafka" });
  assert.equal(parseStrictYamlDocs(cluster).length, 2);
  const cleanTexts = {
    "a cluster": cluster,
    "a topic": TOPIC_B,
    "a flow mapping": list("items:\n  - { kind: KafkaTopic, apiVersion: v1, metadata: { name: s } }\n"),
    "quoted keys": list("items:\n  - \"kind\": \"KafkaUser\"\n    'apiVersion': 'v1'\n"),
    "JSON": JSON.stringify({ apiVersion: "v1", kind: "List", items: [{ kind: "ConfigMap", data: { note: "kind: Secret is only a word here" } }] }),
    "a block scalar that only says Secret": `${TOPIC_B}notes: |\n  kind: Secret\n  this is text\n`,
    "a value that only says Secret": `${TOPIC_B}about: Secret\nsecretName: orders-tls\n`,
    "a comment that says Secret": `${TOPIC_B}# kind: Secret\n`,
    "a SecretStore": TOPIC_B.replace("KafkaTopic", "SecretStore"),
    "a SealedSecret in a list": list("items:\n  - kind: SealedSecret\n  - 'kind': \"ExternalSecret\"\n"),
  };
  for (const [name, text] of Object.entries(cleanTexts)) {
    assert.equal(manifestIsClean(text), true, name);
    assert.match(hashOptionChange(text), /^[0-9a-f]{64}$/, name);
  }
  for (const diff of [TOPIC_B_DIFF, TOPIC_A_TO_B_DIFF, diffOf(["kind: SealedSecret"]), diffOf(["notes: Secret"]), diffOf(["items: [{ \"kind\": \"KafkaTopic\" }]"])]) assert.equal(diffIsClean(diff), true, diff);

  // Every field is screened, whichever one the answer would be built from, and no getter is called.
  const flowSecret = hidden["a flow mapping as the item"];
  const quotedSecret = hidden["a quoted key and a quoted value"];
  const secretDiff = dirtyDiffs["a diff that adds a quoted Secret"];
  const kindless = "--- a/topics/orders.yaml\n+++ b/topics/orders.yaml\n@@ -8,3 +8,2 @@\n   config:\n-    retention.ms: 86400000\n     cleanup.policy: delete\n";
  const newFile = `--- /dev/null\n+++ b/topics/orders.yaml\n@@ -0,0 +1,7 @@\n${TOPIC_B.replace(/^/gm, "+").replace(/\+$/, "")}`;
  let called = 0;
  const getter = (key, value, extra = {}) => Object.defineProperty({ ...extra }, key, { enumerable: true, get() { called += 1; return value; } });
  const refused = {
    ...Object.fromEntries(Object.entries(dirty).flatMap(([name, text]) => [
      [`${name}, as proposed`, { proposed: text }],
      [`${name}, as manifest`, { manifest: text }],
      [`${name}, as manifest_yaml`, { manifest_yaml: text }],
      [`${name}, as the base of a clean diff`, { base: text, diff: TOPIC_B_DIFF }],
      [`${name}, beside a clean manifest`, { manifest: TOPIC_B, proposed: text }],
      [`${name}, beside a command`, { command: DELETE_0, manifest: text }],
      [`${name}, beside a hypothesis`, { hypothesis: "gitops apply KafkaTopic/orders", target: { resource: "orders" }, proposed: text }],
    ])),
    ...Object.fromEntries(Object.entries(dirtyDiffs).flatMap(([name, text]) => [
      [name, { diff: text }],
      [`${name}, as patch`, { patch: text }],
      [`${name}, on a clean base`, { base: TOPIC_B_BASE, diff: text }],
      [`${name}, beside a command`, { command: DELETE_0, diff: text }],
      [`${name}, beside a clean manifest`, { manifest: TOPIC_B, diff: text }],
    ])),
    "a command beside a List with a flow Secret": { command: DELETE_0, manifest: flowSecret },
    "a command beside a quoted Secret": { command: DELETE_0, proposed: quotedSecret },
    "a command beside a diff of a Secret": { command: DELETE_0, diff: secretDiff },
    "a hypothesis and a fingerprint beside a Secret": { hypothesis: "gitops apply KafkaTopic/orders", target: { kind: "KafkaTopic", namespace: "kafka", resource: "orders" }, proposed: flowSecret, change_sha256: changeB },
    "a tool call beside a Secret": { toolName: "mcp__kafka__describe_topic", input: { topic: "orders" }, manifest_yaml: quotedSecret },
    "a clean manifest beside a Secret": { manifest: TOPIC_B, proposed: quotedSecret },
    "a clean manifest beside a diff of a Secret": { manifest: TOPIC_B, diff: secretDiff },
    "two clean manifests that differ": { manifest: TOPIC_B, proposed: TOPIC_A },
    // It cannot be a command and a change at once, and it is not for this module to pick.
    "a command beside a clean manifest": { command: DELETE_0, manifest: TOPIC_B },
    "a command beside a clean diff": { command: DELETE_0, diff: TOPIC_B_DIFF },
    "a command beside a clean base": { command: DELETE_0, base: TOPIC_A },
    "a tool call beside a clean manifest": { toolName: "mcp__kafka__describe_topic", input: { topic: "orders" }, manifest: TOPIC_B },
    "a tool beside a clean diff": { tool: { name: "mcp__kafka__describe_topic", arguments: { topic: "orders" } }, diff: TOPIC_B_DIFF },
    // A hypothesis beside a change keeps the fingerprint of that change, and no other.
    "a hypothesis, a clean manifest, and the fingerprint of another": { hypothesis: "gitops apply KafkaTopic/orders", proposed: TOPIC_B, change_sha256: changeA },
    "a hypothesis, a clean manifest, and a fingerprint that is not one": { hypothesis: "gitops apply KafkaTopic/orders", proposed: TOPIC_B, change_sha256: "abc" },
    "a hypothesis and two manifests that differ": { hypothesis: "gitops apply KafkaTopic/orders", manifest: TOPIC_B, proposed: TOPIC_A },
    // Text the scrubber would change, in any field, beside any other.
    "a command with a token beside a hypothesis": { hypothesis: "restart-broker", command: `kubectl get pods --token=${GH_TOKEN}` },
    "a command that is not one beside a hypothesis": { hypothesis: "restart-broker", command: 7 },
    "a hypothesis with a token beside a command": { hypothesis: `use ${GH_TOKEN}`, command: DELETE_0 },
    "a hypothesis that is not text": { hypothesis: ["gitops apply KafkaTopic/orders"], command: DELETE_0 },
    "a tool argument with a token": { toolName: "mcp__kafka__describe_topic", input: { topic: "orders", auth: GH_TOKEN } },
    "a tool argument with a token, nested": { tool: { name: "mcp__kafka__describe_topic", arguments: { topic: "orders", headers: [{ authorization: `Bearer ${GH_TOKEN}` }] } } },
    "a tool argument with a token beside a hypothesis": { hypothesis: "describe orders", arguments: { key: GH_TOKEN } },
    // A key beside its value, as the arguments are sent: neither word alone is a credential.
    "a tool argument that is a password": { toolName: "mcp__kafka__describe_topic", input: { topic: "orders", password: "hunter2hunter2" } },
    "a tool argument that is a password, nested": { tool: { name: "mcp__kafka__describe_topic", arguments: { topic: "orders", auth: { password: "hunter2hunter2" } } } },
    "a tool argument that cannot be written out": { toolName: "mcp__kafka__describe_topic", input: { topic: "orders", partitions: 12n } },
    // A diff that shows no kind, said to be of a Secret, or said to be of nothing.
    "a diff said to be of a Secret": { diff: kindless, target: { kind: "Secret", namespace: "kafka", resource: "orders" } },
    "a diff said to be of a SecretList": { diff: kindless, target: { kind: "secretlist", resource: "orders" } },
    "a manifest said to be of a Secret": { proposed: TOPIC_B, target: { kind: " Secret ", resource: "orders" } },
    "a diff that shows no kind, of no named kind": { diff: kindless, target: { resource: "orders" } },
    "a diff that shows no kind": { diff: kindless },
    "an empty base and a diff of a file that is there": { base: "", diff: TOPIC_B_DIFF },
    "an empty manifest": { proposed: "" },
    "an empty manifest beside a clean one": { manifest: TOPIC_B, proposed: "" },
    // Getters: refused from the descriptor, and never called.
    "a getter for manifest": getter("manifest", flowSecret),
    "a getter for manifest that would be clean": getter("manifest", TOPIC_B),
    "a getter for diff": getter("diff", secretDiff, { command: DELETE_0 }),
    "a getter for proposed beside a command": getter("proposed", quotedSecret, { command: DELETE_0 }),
    "a getter for command": getter("command", DELETE_0),
    "a getter in a target": { proposed: TOPIC_B, target: getter("resource", "orders", { kind: "KafkaTopic" }) },
    "a getter in tool arguments": { toolName: "mcp__kafka__describe_topic", input: getter("topic", "orders") },
    "a symbol key": { proposed: TOPIC_B, [Symbol("manifest")]: flowSecret },
    "an option of another class": Object.assign(Object.create({ proposed: TOPIC_B }), { command: DELETE_0, manifest: flowSecret }),
  };
  for (const [name, option] of Object.entries(refused)) {
    assert.equal(describeOption(option), null, name);
    assert.equal(canonicalOption(option), null, name);
    for (const hashed of [false, true]) assert.equal(scoredChange(option, hashed), null, `${name} (${hashed ? "hashed" : "plain text"})`);
  }
  assert.equal(called, 0, "no getter is called");
  // A hypothesis beside a clean change keeps the fingerprint that was worked out here, given or not.
  for (const option of [
    { hypothesis: "grow the orders topic", proposed: TOPIC_B },
    { hypothesis: "grow the orders topic", proposed: TOPIC_B, change_sha256: changeB },
    { hypothesis: "grow the orders topic", base: TOPIC_A, diff: TOPIC_A_TO_B_DIFF, change_sha256: changeB },
  ]) {
    const found = describeOption(option);
    assert.deepEqual([found.hypothesis, found.changeSha256, found.target], ["grow the orders topic", changeB, { kind: "KafkaTopic", namespace: "kafka", resource: "orders" }]);
  }
  assert.equal(describeOption({ hypothesis: "grow the orders topic", diff: TOPIC_B_DIFF }).changeSha256, hashOptionPatch(TOPIC_B_DIFF));
  // A caller that names the option itself may hand over a diff that shows no kind: the name is the caller's.
  assert.deepEqual([describeOption({ hypothesis: "drop the retention of orders", diff: kindless }).changeSha256, describeOption({ hypothesis: "drop the retention of orders", diff: kindless }).target], [hashOptionPatch(kindless), null]);
  assert.deepEqual(describeOption({ hypothesis: "drop the retention of orders", diff: kindless, target: { resource: "orders" } }).target, { resource: "orders" });
  assert.equal(describeOption({ hypothesis: "drop the retention of orders", diff: kindless, target: { kind: "Secret", resource: "orders" } }), null);
  // A diff that makes a new file applies to an empty base, and to no other.
  assert.equal(describeOption({ base: "", diff: newFile }).changeSha256, changeB);
  assert.equal(describeOption({ base_yaml: "", patch: newFile, proposed: TOPIC_B }).changeSha256, changeB);
  assert.equal(describeOption({ diff: newFile }).changeSha256, hashOptionPatch(newFile));
  assert.equal(describeOption({ base: TOPIC_A, diff: newFile }), null);
  // Arguments with no credential in them are what they were.
  assert.equal(describeOption({ toolName: "mcp__kafka__describe_topic", input: { topic: "orders", namespace: "kafka", partitions: 12, dryRun: true, tags: ["a", "b"], note: null } }).hypothesis, "tool mcp__kafka__describe_topic");

  // On disk, through the writer of a surface: nothing of a refused option is in a trace line or an action row.
  const secretWords = [...MANIFEST_WORDS, GH_TOKEN, "Secret", "secret", "SECRET", "twelve", "stringData", "inner", "S\\x65cret", "k\\u0069nd", "items", "List", PROSE];
  for (const hashed of [false, true]) {
    const mode = hashed ? "hashed" : "plain text";
    const dir = path.join(await tempDir(`screen-disk-${hashed ? "hashed" : "plain"}`), "memory");
    const fieldsOf = (options) => optionEvalFields({ entries: options.map((option) => ({ label: PROSE, selectable: true, option, score: liveScore(80) })), operator: "shown", hashCandidates: hashed });
    const options = Object.values(refused);
    // A row holds at most so many options: the refused ones are written in rows of that many.
    for (let from = 0, row = 0; from < options.length; from += MAX_ASK_OPTIONS, row += 1) {
      const fields = fieldsOf(options.slice(from, from + MAX_ASK_OPTIONS));
      assert.deepEqual([fields.option_count, Object.hasOwn(fields, "candidates")], [options.slice(from, from + MAX_ASK_OPTIONS).length, false], mode);
      assert.deepEqual(await evaluation(dir, fields, { when: `2026-12-08T10:${String(row).padStart(2, "0")}:00Z`, incidentId: INCIDENT }), { trace: true, action: true });
    }
    const afterRefused = await optionEvalLines(dir);
    assert.equal(afterRefused.traces.length, Math.ceil(options.length / MAX_ASK_OPTIONS), mode);
    assert.equal(afterRefused.actions.length, afterRefused.traces.length, mode);
    for (const row of [...afterRefused.traces, ...afterRefused.actions]) assert.equal(Object.hasOwn(row.option_eval, "candidates"), false, mode);
    for (const leak of [...secretWords, "change_sha256", "candidates", "hypothesis", changeA, changeB, "orders"]) assert.equal(afterRefused.text.includes(leak), false, `${leak} (${mode})`);

    // Beside clean options, only the clean ones are kept.
    const mixed = fieldsOf([{ proposed: TOPIC_A }, refused["a command beside a List with a flow Secret"], refused["a clean manifest beside a Secret"], { base: TOPIC_A, diff: TOPIC_A_TO_B_DIFF }, refused["a hypothesis and a fingerprint beside a Secret"], refused["a getter for manifest"], refused["a tool call beside a Secret"]]);
    assert.deepEqual([mixed.option_count, mixed.candidates.map((item) => item.change_sha256)], [7, [changeA, changeB]], mode);
    const dirTwo = path.join(await tempDir(`screen-disk-mixed-${hashed ? "hashed" : "plain"}`), "memory");
    assert.deepEqual(await evaluation(dirTwo, mixed, { incidentId: INCIDENT }), { trace: true, action: true });
    const lines = await optionEvalLines(dirTwo);
    for (const row of [lines.traces[0], lines.actions[0]]) assert.deepEqual(row.option_eval.candidates.map((item) => item.change_sha256), [changeA, changeB], mode);
    for (const leak of secretWords) assert.equal(lines.text.includes(leak), false, `${leak} (${mode})`);
  }
  assert.equal(called, 0, "no getter is called");

  // Through an <ASK_OPTIONS> request: the option the gate checked is what is described, and a manifest that hides a
  // Secret leaves no candidate, whatever the gate said of it.
  const pass = await startFixture({ kind: "pass" });
  try {
    const today = new Date().toISOString().slice(0, 10);
    const environments = [{ name: "lab", trust: "allow-all", kubeContext: "ctx-w4-lab", namespace: "kafka", kafka: "lab", ownership: { verifiedAt: today, gitopsManaged: true } }];
    // Every Secret and every piece of YAML that is not read, four to a question, each question beside one clean topic.
    const names = Object.keys(dirty);
    const questions = Array.from({ length: Math.ceil(names.length / (MAX_ASK_OPTIONS - 1)) }, (_, index) => names.slice(index * (MAX_ASK_OPTIONS - 1), (index + 1) * (MAX_ASK_OPTIONS - 1)));
    assert.equal(questions.flat().length, Object.keys(hidden).length + Object.keys(unread).length);
    for (const [part, hiding] of questions.entries()) {
      const request = { question: "Which manifest is proposed?", options: [{ label: "The orders topic", manifest_yaml: TOPIC_B }, ...hiding.map((name, index) => ({ label: `Hidden ${index + 1}`, manifest_yaml: dirty[name] }))] };
      const result = await evaluateAskOptions(request, { environments: listEnvironments({ environments }), environmentName: "lab", now: new Date(), verifierOptions: { baseUrl: pass.url, timeoutMs: 20000 }, scorerOptions: { enabled: true, backend: "deterministic" } });
      assert.equal(result.ok, true, result.reason);
      assert.equal(result.options.length, hiding.length + 1);
      for (const entry of result.options) assert.equal(typeof entry.option.manifest_yaml, "string");
      for (const hashed of [false, true]) {
        const mode = hashed ? "hashed" : "plain text";
        const fields = optionEvalFields({ entries: result.options, operator: "shown", hashCandidates: hashed });
        assert.deepEqual([fields.option_count, fields.candidates.map((item) => item.change_sha256)], [hiding.length + 1, [changeB]], mode);
        const dir = path.join(await tempDir(`screen-ask-${part}-${hashed ? "hashed" : "plain"}`), "memory");
        assert.deepEqual(await evaluation(dir, fields, { incidentId: INCIDENT }), { trace: true, action: true });
        const lines = await optionEvalLines(dir);
        for (const row of [lines.traces[0], lines.actions[0]]) assert.deepEqual(row.option_eval.candidates.map((item) => item.change_sha256), [changeB], mode);
        for (const leak of [...secretWords, "Hidden", "The orders topic"]) assert.equal(lines.text.includes(leak), false, `${leak} (${mode})`);
      }
    }
  } finally {
    await pass.close();
  }
});

test("Secrets is a Secret too, a proposal with a Secret as its second document leaves no candidate, and a revision is 12 characters that hold a digit and name one change", async () => {
  const [changeA, changeB] = [TOPIC_A, TOPIC_B].map((text) => hashOptionChange(text));
  const list = (items) => `apiVersion: v1\nkind: List\nmetadata:\n  name: orders\n${items}`;
  const kindless = "--- a/topics/orders.yaml\n+++ b/topics/orders.yaml\n@@ -8,3 +8,2 @@\n   config:\n-    retention.ms: 86400000\n     cleanup.policy: delete\n";

  // 1. The plural, as kubectl names the resource, in any case and however it is written.
  for (const text of [
    TOPIC_B.replace("KafkaTopic", "Secrets"), TOPIC_B.replace("KafkaTopic", "secrets"), TOPIC_B.replace("kind: KafkaTopic", "\"kind\": 'SECRETS'"),
    list("items:\n  - kind: Secrets\n"), list("items:\n  - { kind: secrets }\n"), list("items: [{\"kind\":\"Secrets\"}]\n"), `${TOPIC_B}---\n{"kind":"secrets"}\n`,
  ]) {
    assert.equal(astHasSecret(parseStrictYamlDocs(text)), true, text);
    assert.equal(manifestIsClean(text), false, text);
    assert.equal(hashOptionChange(text), "", text);
    for (const option of [{ proposed: text }, { manifest_yaml: text }, { base: text, diff: TOPIC_B_DIFF }, { command: DELETE_0, manifest: text }]) assert.equal(describeOption(option), null, text);
  }
  // A kind with a slash in it is not one word, and is not read.
  for (const text of [TOPIC_B.replace("KafkaTopic", "v1/Secret"), list("items:\n  - kind: v1/Secret\n"), list("items:\n  - { \"kind\": \"v1/Secrets\" }\n")]) {
    assert.equal(parseStrictYamlDocs(text), null, text);
    assert.equal(describeOption({ proposed: text }), null, text);
  }
  const diffOf = (lines, mark = "+") => `--- a/topics/orders.yaml\n+++ b/topics/orders.yaml\n@@ -1,${mark === "-" ? lines.length + 1 : 1} +1,${mark === "+" ? lines.length + 1 : 1} @@\n apiVersion: v1\n${lines.map((line) => `${mark}${line}`).join("\n")}\n`;
  // A diff that adds or removes a Secret document, as a flow mapping and as JSON, in one line and over several.
  const FLOW = "{apiVersion: v1, kind: Secret, metadata: {name: inner}, data: {pw: cWE=}}";
  const JSON_DOC = "{\"apiVersion\":\"v1\",\"kind\":\"Secret\",\"data\":{\"pw\":\"cWE=\"}}";
  const secretDiffs = {};
  for (const [mark, word] of [["+", "adds"], ["-", "removes"]]) {
    Object.assign(secretDiffs, {
      [`a diff that ${word} a flow Secret document`]: diffOf(["---", FLOW], mark),
      [`a diff that ${word} a flow Secret document after ---`]: diffOf([`--- ${FLOW}`], mark),
      [`a diff that ${word} a JSON Secret document`]: diffOf(["---", JSON_DOC], mark),
      [`a diff that ${word} a JSON Secret document over several lines`]: diffOf(["---", "{", "  \"apiVersion\": \"v1\",", "  \"kind\":", "    \"Secret\",", "  \"data\": {\"pw\": \"cWE=\"}", "}"], mark),
      [`a diff that ${word} a flow Secret in a list`]: diffOf(["items:", "  - {kind: Secret, apiVersion: v1}"], mark),
      [`a diff that ${word} a JSON Secret in a list`]: diffOf(["items: [{\"kind\":\"Secret\"}]"], mark),
      [`a diff that ${word} Secrets`]: diffOf(["kind: Secrets"], mark),
      [`a diff that ${word} quoted secrets`]: diffOf(["  - \"kind\": 'secrets'"], mark),
      [`a diff that ${word} a kind with a slash`]: diffOf(["kind: v1/Secret"], mark),
    });
  }
  for (const [name, diff] of Object.entries(secretDiffs)) {
    assert.equal(diffIsClean(diff), false, name);
    assert.equal(hashOptionPatch(diff), "", name);
    assert.equal(applyUnifiedDiff("apiVersion: v1\n", diff), "", name);
  }
  // The same diffs with another kind are clean: it is the Secret that is refused, not the way it is written.
  for (const [name, diff] of Object.entries(secretDiffs)) {
    if (name.includes("slash")) continue;
    const other = diff.replace(/secrets?/i, "ConfigMap");
    assert.equal(diffIsClean(other), true, `${name}, as a ConfigMap`);
    assert.match(hashOptionPatch(other), /^[0-9a-f]{64}$/, `${name}, as a ConfigMap`);
  }
  const refused = {
    ...Object.fromEntries(Object.entries(secretDiffs).flatMap(([name, diff]) => [[name, { diff }], [`${name}, with a target`, { diff, target: { kind: "KafkaTopic", namespace: "kafka", resource: "orders" } }], [`${name}, beside a hypothesis`, { hypothesis: "gitops apply KafkaTopic/orders", patch: diff }]])),
    "a flow Secret as the second document": { proposed: `${TOPIC_B}---\n${FLOW}\n` },
    "a JSON Secret as the second document": { proposed: `${TOPIC_B}---\n${JSON_DOC}\n` },
    "a flow Secret on the line of ---": { proposed: `${TOPIC_B}--- ${FLOW}\n` },
    // What the target says it is.
    "a target that is Secrets": { diff: kindless, target: { kind: "Secrets", resource: "orders" } },
    "a target that is secrets": { diff: kindless, target: { kind: "secrets", namespace: "kafka", resource: "orders" } },
    "a target that is SECRETLIST": { diff: kindless, target: { kind: "SECRETLIST", resource: "orders" } },
    "a target that is v1/Secret": { diff: kindless, target: { kind: "v1/Secret", resource: "orders" } },
    "a target that is v1/secrets, of a clean manifest": { proposed: TOPIC_B, target: { kind: "v1/secrets", resource: "orders" } },
    "a target that is Secret, beside a hypothesis": { hypothesis: "gitops apply KafkaTopic/orders", proposed: TOPIC_B, target: { kind: "Secret", resource: "orders" } },
  };
  for (const [name, option] of Object.entries(refused)) {
    assert.equal(describeOption(option), null, name);
    assert.equal(canonicalOption(option), null, name);
  }
  // Kinds that only hold the word are other kinds, in a manifest, in a diff and in a target.
  for (const kind of ["SecretStore", "SealedSecret", "ExternalSecret", "ClusterSecretStore", "SecretsStore"]) {
    assert.match(describeOption({ proposed: TOPIC_B.replace("KafkaTopic", kind) }).changeSha256, /^[0-9a-f]{64}$/, kind);
    assert.equal(diffIsClean(diffOf([`kind: ${kind}`])), true, kind);
    assert.deepEqual(describeOption({ diff: kindless, target: { kind, resource: "orders" } }).target, { kind, resource: "orders" }, kind);
  }
  for (const hashed of [false, true]) {
    const mode = hashed ? "hashed" : "plain text";
    const dir = path.join(await tempDir(`plural-disk-${hashed ? "hashed" : "plain"}`), "memory");
    const options = Object.values(refused);
    for (let from = 0, row = 0; from < options.length; from += MAX_ASK_OPTIONS, row += 1) {
      const fields = optionEvalFields({ entries: options.slice(from, from + MAX_ASK_OPTIONS).map((option) => ({ label: PROSE, selectable: true, option, score: liveScore(80) })), operator: "shown", hashCandidates: hashed });
      assert.equal(Object.hasOwn(fields, "candidates"), false, mode);
      assert.deepEqual(await evaluation(dir, fields, { when: `2026-12-08T10:${String(row).padStart(2, "0")}:00Z`, incidentId: INCIDENT }), { trace: true, action: true });
    }
    const lines = await optionEvalLines(dir);
    assert.equal(lines.traces.length, Math.ceil(options.length / MAX_ASK_OPTIONS), mode);
    for (const leak of [...MANIFEST_WORDS, "change_sha256", "candidates", "hypothesis", "Secret", "secret", "SECRET", "cWE", "inner", "orders", "cleanup", changeA, changeB]) assert.equal(lines.text.includes(leak), false, `${leak} (${mode})`);
  }

  // 2. propose --score: a clean topic, then a Secret as the second document. The gate refuses it, and the row the
  // score leaves holds no candidate and no fingerprint.
  const pass = await startFixture({ kind: "pass" });
  try {
    for (const [label, second] of [["flow", "{apiVersion: v1, kind: Secret, metadata: {name: inner}, data: {pw: cWE=}}"], ["json", JSON_DOC], ["flow-plural", "{apiVersion: v1, kind: Secrets, metadata: {name: inner}}"]]) {
      const text = `${proposalTopic(6)}---\n${second}\n`;
      assert.match(hashOptionChange(proposalTopic(6)), /^[0-9a-f]{64}$/);
      assert.equal(hashOptionChange(text), "", label);
      const space = await workspace(`w4-second-${label}`, { proposed: text });
      const memory = path.join(space.dir, "memory");
      const result = await runProposal(space.args({ score: true, "correlation-id": "cor_w4second01", "incident-id": "inc_demo.w4-second" }), { now: PROPOSAL_NOW, env: {}, verifier: { baseUrl: pass.url, timeoutMs: 20000 }, auditDir: space.audit, memoryDir: memory });
      assert.equal(result.word, "block", label);
      const rows = await optionEvalLines(memory);
      for (const row of [...rows.traces, ...rows.actions]) assert.equal(Object.hasOwn(row.option_eval, "candidates"), false, label);
      for (const leak of ["change_sha256", "candidates", "hypothesis", "Secret", "cWE", "inner", "partitions", "KafkaTopic", "events", "apiVersion"]) assert.equal(rows.text.includes(leak), false, `${leak} (${label})`);
      for (const kind of ["traces", "actions"]) {
        const folder = path.join(memory, kind);
        const found = await readdir(folder, { recursive: true, withFileTypes: true }).catch(() => []);
        for (const entry of found.filter((item) => item.isFile())) {
          const body = await readFile(path.join(entry.parentPath, entry.name), "utf8");
          for (const leak of ["change_sha256", "\"candidates\"", "cWE", "kind: Secret"]) assert.equal(body.includes(leak), false, `${leak} in ${kind}/${entry.name} (${label})`);
        }
      }
    }
  } finally {
    await pass.close();
  }

  // 3. A revision names a change only when one change of that resource starts with it.
  const GENERIC = "gitops apply KafkaTopic/orders";
  const sourcesFor = (evaluations, fields) => ({
    env: "lab",
    now: NOW,
    traces: [],
    audit: [],
    decisions: [],
    notes: [],
    everyIncident: new Set([INCIDENT]),
    incidents: [{ id: INCIDENT, environment: "lab", resolved_at: "2026-12-08T15:00:00.000Z", root_cause: "", resources: [], finding_keys: [], ruled_out: [], verified_checks: [], gitops_refs: [], ...fields }],
    actions: evaluations.map((candidates, index) => ({ kind: "option-eval", at: `2026-12-08T10:0${index}:00.000Z`, source: "pi", environment: "lab", incident_id: INCIDENT, option_eval: summaryOf("jev", candidates) })),
  });
  const judged = (evaluations, fields) => optionEvalOutcomes(sourcesFor(evaluations, fields)).map((item) => item.outcomes);
  const stagedFor = (evaluations, fields) => dreamCandidates(sourcesFor(evaluations, fields)).filter((item) => item.kind === "decision-alternatives");
  // Two fingerprints, made by hand, with the same first 12 characters.
  const SHARED = "4a8b9c0d1e2f";
  const [twinOne, twinTwo] = [`${SHARED}${"0".repeat(52)}`, `${SHARED}${"1".repeat(52)}`];
  assert.equal(optionChangeRevision(twinOne), optionChangeRevision(twinTwo));
  const rev = optionChangeRevision(twinOne);
  for (const hashed of [false, true]) {
    const mode = hashed ? "hashed" : "plain text";
    const base = scoredChange({ proposed: TOPIC_A }, hashed);
    const [one, two] = [twinOne, twinTwo].map((change_sha256) => ({ ...base, change_sha256 }));
    assert.notEqual(optionEvalSummary(summaryOf("jev", [one, two])), null, mode);
    for (const evaluations of [[[one, two]], [[one], [two]]]) {
      const none = evaluations.map((row) => row.map(() => "unknown"));
      assert.deepEqual(judged(evaluations, { gitops_refs: [`${GENERIC} ${rev}`] }), none, `gitops_refs (${mode})`);
      assert.deepEqual(judged(evaluations, { verified_checks: [`${GENERIC} ${rev} cleared the lag`] }), none, `verified_checks (${mode})`);
      assert.deepEqual(judged(evaluations, { gitops_refs: [`${GENERIC} sha256:${SHARED}`] }), none, `a digest of 12 (${mode})`);
      const ruledOut = { ruled_out: [`${GENERIC} ${rev} did not help`] };
      assert.deepEqual(judged(evaluations, ruledOut), none, `ruled_out (${mode})`);
      assert.equal(stagedFor(evaluations, ruledOut).length, 0, mode);
      assert.deepEqual([calibrateOptionEvals(sourcesFor(evaluations, ruledOut)).totals.outcomes.matched, calibrateOptionEvals(sourcesFor(evaluations, { gitops_refs: [`${GENERIC} ${rev}`] })).totals.outcomes.matched], [0, 0], mode);
    }
    // One character more tells them apart, and a change that shares the 12 with no other is named by them.
    assert.deepEqual(judged([[one, two]], { gitops_refs: [`${GENERIC} sha256:${SHARED}0`] }), [["resolved", "unknown"]], mode);
    assert.deepEqual(judged([[one, two]], { ruled_out: [`${GENERIC} rev_${SHARED}1 did not help`] }), [["unknown", "ruled_out"]], mode);
    assert.deepEqual(judged([[one, { ...base, change_sha256: changeB }]], { gitops_refs: [`${GENERIC} ${rev}`] }), [["resolved", "unknown"]], mode);
    assert.deepEqual(judged([[one]], { gitops_refs: [`${GENERIC} ${rev}`] }), [["resolved"]], mode);
  }
  // A word of 12 letters a to f with no digit in it is a word, not a revision: a command has no change, and a line
  // about it that holds such a word is still about it. The same word with a digit in it is a revision no command has.
  const POD = "kubectl delete pod orders -n kafka";
  for (const hashed of [false, true]) {
    const mode = hashed ? "hashed" : "plain text";
    const command = [[scoredAs(POD, hashed)]];
    assert.deepEqual(judged(command, { ruled_out: [`${POD} did not help`] }), [["ruled_out"]], mode);
    for (const word of ["deadbeefcafe", "DEADBEEFCAFE", "facefeedbeef", "abcdefabcdefabcdef"]) {
      assert.deepEqual(judged(command, { ruled_out: [`${POD} did not help, see the note ${word}`] }), [["ruled_out"]], `${word} (${mode})`);
      assert.deepEqual(judged(command, { verified_checks: [`\`${POD}\` held, see the note ${word}`] }), [["resolved"]], `${word}, a check (${mode})`);
    }
    for (const word of ["deadbeefcaf3", "rev_deadbeefcafe", "sha256:deadbeefcafe"]) {
      assert.deepEqual(judged(command, { ruled_out: [`${POD} did not help, see the note ${word}`] }), [["unknown"]], `${word} (${mode})`);
    }
    // And a change is not named by such a word either.
    const [a, b] = [TOPIC_A, TOPIC_B].map((proposed) => scoredChange({ proposed }, hashed));
    const lettered = { ...a, change_sha256: `deadbeefcafe${"0".repeat(52)}` };
    assert.deepEqual(judged([[lettered, b]], { gitops_refs: [`${GENERIC} deadbeefcafe`] }), [["unknown", "unknown"]], mode);
    assert.deepEqual(judged([[lettered, b]], { gitops_refs: [`${GENERIC} rev_deadbeefcafe`] }), [["resolved", "unknown"]], mode);
  }
});

// What a dream says of the options of one card, from disk: the rows a surface wrote, an episode a person recorded,
// and what is read back. `words` are words of the manifests that no row may hold.
async function judgedOnDisk(label, fields, episodeFields, words) {
  const dir = path.join(await tempDir(label), "memory");
  await episode(dir, { root_cause: "The brokers were set up wrongly.", finding_keys: [], ruled_out: [], verified_checks: [], ...episodeFields });
  assert.deepEqual(await evaluation(dir, fields, { incidentId: INCIDENT }), { trace: true, action: true });
  const lines = await optionEvalLines(dir);
  assert.deepEqual([lines.traces.length, lines.actions.length], [1, 1], label);
  for (const row of [lines.traces[0], lines.actions[0]]) assert.deepEqual(row.option_eval.candidates, fields.candidates, label);
  for (const leak of words) assert.equal(lines.text.includes(leak), false, `${leak} (${label})`);
  const sources = await sourcesOf(dir);
  return { outcomes: optionEvalOutcomes(sources).map((item) => item.outcomes), found: calibrateOptionEvals(sources).totals.outcomes, staged: dreamCandidates(sources).filter((item) => item.kind === "decision-alternatives") };
}

test("spaces at the end of a line and the blank lines that end a block scalar are content: two manifests, or two diffs, that differ only in them are two changes", async () => {
  const GENERIC = "gitops apply ConfigMap/broker-config";
  const target = { kind: "ConfigMap", namespace: "kafka", resource: "broker-config" };
  const configMap = (data) => `apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: broker-config\n  namespace: kafka\ndata:\n${data}`;
  const header = "--- a/config/broker-config.yaml\n+++ b/config/broker-config.yaml\n";
  const pairs = {
    // A literal block scalar: the spaces at the end of its line are in the value.
    "manifests, spaces at the end of a line": [1, 2].map((count) => ({ proposed: configMap(`  server.properties: |\n    log.dirs=/var/lib/kafka${" ".repeat(count)}\n    num.partitions=3\n`) })),
    // A block scalar that keeps the blank lines after it: one more blank line is one more line break in the value.
    "manifests, blank lines kept by |+": [2, 3].map((count) => ({ proposed: configMap(`  server.properties: |+\n    num.partitions=3${"\n".repeat(count)}`) })),
    "diffs, spaces at the end of an added line": [1, 2].map((count) => ({ target, diff: `${header}@@ -8,2 +8,2 @@\n-    log.dirs=/data\n+    log.dirs=/var/lib/kafka${" ".repeat(count)}\n     num.partitions=3\n` })),
    "diffs, spaces at the end of a removed line": [1, 2].map((count) => ({ target, diff: `${header}@@ -8,2 +8,2 @@\n-    log.dirs=/var/lib/kafka${" ".repeat(count)}\n+    log.dirs=/data\n     num.partitions=3\n` })),
    "diffs, spaces at the end of an unchanged line": [1, 2].map((count) => ({ target, diff: `${header}@@ -8,2 +8,2 @@\n     log.dirs=/var/lib/kafka${" ".repeat(count)}\n-    num.partitions=3\n+    num.partitions=6\n` })),
    "diffs, blank lines added under |+": [1, 2].map((count) => ({ target, diff: `${header}@@ -8,1 +8,${1 + count} @@\n     num.partitions=3\n${"+\n".repeat(count)}` })),
    "diffs, blank lines removed under |+": [1, 2].map((count) => ({ target, diff: `${header}@@ -8,${1 + count} +8,1 @@\n     num.partitions=3\n${"-\n".repeat(count)}` })),
  };
  const words = ["log.dirs", "num.partitions", "server.properties", "/var/lib", "/data", "apiVersion", "config/", "@@"];

  // The values are two values to YAML too, and a line of spaces inside a block scalar keeps the spaces past its indentation.
  const valueOf = (text) => parseStrictYamlDocs(text)[0].get("data").get("server.properties");
  assert.deepEqual(pairs["manifests, spaces at the end of a line"].map((option) => valueOf(option.proposed)), ["log.dirs=/var/lib/kafka \nnum.partitions=3\n", "log.dirs=/var/lib/kafka  \nnum.partitions=3\n"]);
  assert.deepEqual(pairs["manifests, blank lines kept by |+"].map((option) => valueOf(option.proposed)), ["num.partitions=3\n\n", "num.partitions=3\n\n\n"]);
  assert.equal(valueOf(configMap("  server.properties: |\n    first\n      \n    last\n")), "first\n  \nlast\n");
  assert.equal(valueOf(configMap("  server.properties: |\n    first\n  \n    last\n")), "first\n\nlast\n");

  for (const [name, [first, second]] of Object.entries(pairs)) {
    const isDiff = Object.hasOwn(first, "diff");
    const hash = (option) => (isDiff ? hashOptionPatch(option.diff) : hashOptionChange(option.proposed));
    const [changeFirst, changeSecond] = [hash(first), hash(second)];
    for (const change of [changeFirst, changeSecond]) assert.match(change, /^[0-9a-f]{64}$/, name);
    assert.notEqual(changeFirst, changeSecond, name);
    const [revFirst, revSecond] = [changeFirst, changeSecond].map((change) => optionChangeRevision(change));
    assert.notEqual(revFirst, revSecond, name);
    // Without the spaces and the blank lines the two are one text: nothing else tells them apart.
    const bare = (text) => text.split("\n").map((line) => line.trimEnd()).filter((line) => !["", "+", "-"].includes(line)).join("\n").replace(/@@.*@@/, "@@");
    assert.equal(bare(isDiff ? first.diff : first.proposed), bare(isDiff ? second.diff : second.proposed), name);
    // The way a line ends is still not content.
    const crlf = (option) => (isDiff ? { ...option, diff: option.diff.replaceAll("\n", "\r\n") } : { proposed: option.proposed.replaceAll("\n", "\r\n") });
    assert.deepEqual([hash(crlf(first)), hash(crlf(second))], [changeFirst, changeSecond], name);

    // One option that holds both says two things, and is refused.
    const both = isDiff ? { target, diff: first.diff, patch: second.diff } : { manifest: first.proposed, proposed: second.proposed };
    assert.equal(describeOption(both), null, name);
    assert.equal(canonicalOption(both), null, name);
    assert.notEqual(describeOption(isDiff ? { target, diff: first.diff, patch: first.diff } : { manifest: first.proposed, proposed: first.proposed }), null, name);

    for (const hashed of [false, true]) {
      const mode = `${name}, ${hashed ? "hashed" : "plain text"}`;
      const tag = `ws-${Object.keys(pairs).indexOf(name)}-${hashed ? "hashed" : "plain"}`;
      assert.equal(scoredChange(both, hashed), null, mode);
      const refused = optionEvalFields({ entries: [{ label: PROSE, selectable: true, option: both, score: liveScore(90) }], operator: "shown", hashCandidates: hashed });
      assert.deepEqual([refused.option_count, Object.hasOwn(refused, "candidates")], [1, false], mode);

      const fields = optionEvalFields({ entries: [first, second].map((option) => ({ label: PROSE, selectable: true, option, score: liveScore(90) })), operator: "shown", hashCandidates: hashed });
      assert.deepEqual(fields.candidates.map((item) => item.change_sha256), [changeFirst, changeSecond], mode);
      const { change_sha256: _one, ...one } = fields.candidates[0];
      const { change_sha256: _two, ...two } = fields.candidates[1];
      assert.deepEqual(one, two, `one action on one target (${mode})`);
      if (!hashed) assert.deepEqual([one.hypothesis, one.target], [GENERIC, target], mode);
      const leaks = hashed ? [...words, "broker-config", "ConfigMap", "gitops"] : words;
      const about = { resources: ["kafka/ConfigMap/broker-config"] };

      // A line that names no revision is about neither.
      const generic = await judgedOnDisk(`${tag}-generic`, fields, { ...about, gitops_refs: [GENERIC], ruled_out: [`${GENERIC} did not bring the brokers back`] }, leaks);
      assert.deepEqual([generic.outcomes, generic.found.matched, generic.found.resolved, generic.found.ruledOut, generic.staged.length], [[["unknown", "unknown"]], 0, 0, 0, 0], mode);
      // A line that names one is about that one alone.
      const named = await judgedOnDisk(`${tag}-named`, fields, { ...about, gitops_refs: [`${GENERIC} ${revFirst}`], ruled_out: [`${GENERIC} ${revSecond} did not bring the brokers back`] }, leaks);
      assert.deepEqual([named.outcomes, named.found.matched, named.found.resolved, named.found.ruledOut, named.staged.length], [[["resolved", "ruled_out"]], 2, 1, 1, 1], mode);
      assert.equal(named.staged[0].payload.alternative.startsWith(`${GENERIC} ${revSecond} [${INCIDENT}]`), true, mode);
      const other = await judgedOnDisk(`${tag}-other`, fields, { ...about, gitops_refs: [`${GENERIC} ${revSecond}`] }, leaks);
      assert.deepEqual([other.outcomes, other.found.matched, other.staged.length], [[["unknown", "resolved"]], 1, 0], mode);
      const out = await judgedOnDisk(`${tag}-out`, fields, { ...about, ruled_out: [`${GENERIC} ${revFirst} did not bring the brokers back`] }, leaks);
      assert.deepEqual([out.outcomes, out.found.ruledOut, out.staged.length], [[["ruled_out", "unknown"]], 1, 1], mode);
    }
  }
});

test("a diff says its file is removed only with /dev/null as the new file and every line of it removed: lines that are all removed are an apply when the file is shown to stay, and nothing when it is not", async () => {
  const APPLY = "gitops apply KafkaTopic/orders";
  const DELETE = "gitops delete KafkaTopic/orders";
  const target = { kind: "KafkaTopic", namespace: "kafka", resource: "orders" };
  const head = "--- a/topics/orders.yaml\n+++ b/topics/orders.yaml\n";
  const removed = TOPIC_B.replace(/^/gm, "-").replace(/-$/, "");
  const added = TOPIC_B.replace(/^/gm, "+").replace(/\+$/, "");
  // One field taken out of a file that stays, with no context: every line is a removed line, and nothing is left to show.
  const fieldOut = `${head}@@ -8,1 +7,0 @@\n-    retention.ms: 86400000\n`;
  // The whole file removed.
  const fileOut = `--- a/topics/orders.yaml\n+++ /dev/null\n@@ -1,7 +0,0 @@\n${removed}`;
  // Every line removed from line 1, and the header does not say the file is gone.
  const ambiguous = `${head}@@ -1,7 +0,0 @@\n${removed}`;
  const newFile = `--- /dev/null\n+++ b/topics/orders.yaml\n@@ -0,0 +1,7 @@\n${added}`;

  const said = (option) => {
    const found = describeOption(option);
    return found === null ? null : [found.hypothesis, found.verb];
  };
  assert.deepEqual(said({ diff: fieldOut, target }), [APPLY, "apply"]);
  assert.deepEqual(said({ diff: fileOut, target }), [DELETE, "delete"]);
  assert.deepEqual(said({ diff: fileOut }), [DELETE, "delete"], "the removed lines name the topic");
  assert.deepEqual(describeOption({ diff: fileOut }).target, target);
  assert.deepEqual(said({ diff: fileOut, target, operation: "delete" }), [DELETE, "delete"]);
  assert.deepEqual(said({ diff: newFile }), [APPLY, "apply"]);
  assert.deepEqual(said({ diff: newFile, operation: "create" }), ["gitops create KafkaTopic/orders", "create"]);
  // The file is shown to stay by a line that stays, a line that is added, or a hunk that starts after line 1 or leaves lines.
  for (const [name, diff] of Object.entries({
    "a hunk after line 1": fieldOut,
    "a line that stays": `${head}@@ -1,2 +1,1 @@\n apiVersion: kafka.strimzi.io/v1beta2\n-kind: KafkaTopic\n`.replace("-kind: KafkaTopic", "-note: old"),
    "a line that is added": `${head}@@ -1,1 +1,1 @@\n-note: old\n+note: new\n`,
    "a hunk after line 1 of the new file": `${head}@@ -2,1 +1,0 @@\n-note: old\n`,
    "a hunk that leaves a line": `${head}@@ -1,2 +1,1 @@\n-note: old\n-other: old\n+note: new\n`,
    "git's own header lines, for a file that stays": `diff --git a/topics/orders.yaml b/topics/orders.yaml\nindex 3f2a1b0..9c8d7e6 100644\n${fieldOut}`,
    "a second hunk after line 1": `${head}@@ -1,1 +0,0 @@\n-note: old\n@@ -5,1 +3,0 @@\n-other: old\n`,
  })) {
    assert.deepEqual(said({ diff, target }), [APPLY, "apply"], name);
    assert.deepEqual(said({ diff, target, operation: "apply" }), [APPLY, "apply"], name);
    assert.deepEqual(said({ diff, target, operation: "patch" }), ["gitops patch KafkaTopic/orders", "patch"], name);
    assert.equal(said({ diff, target, operation: "delete" }), null, `${name}: the file stays, so it is not a delete`);
  }
  // When nothing shows what happens to the file, the caller says it, or there is no candidate.
  assert.deepEqual(said({ diff: ambiguous, target, operation: "delete" }), [DELETE, "delete"]);
  assert.deepEqual(said({ diff: ambiguous, target, operation: "apply" }), [APPLY, "apply"]);
  // A caller that names the option itself needs no operation.
  assert.equal(describeOption({ hypothesis: "empty the orders file", diff: ambiguous }).changeSha256, hashOptionPatch(ambiguous));
  const refused = {
    "every line removed, with no /dev/null and no operation": { diff: ambiguous, target },
    "the same, with no target": { diff: ambiguous },
    "the first line removed, with no context": { diff: `${head}@@ -1,1 +0,0 @@\n-apiVersion: kafka.strimzi.io/v1beta2\n`, target },
    "/dev/null with a line that stays": { diff: fileOut.replace("-spec:", " spec:"), target },
    "/dev/null with a line that is added": { diff: `${fileOut}+kind: KafkaTopic\n`, target },
    "/dev/null with a hunk after line 1": { diff: fileOut.replace("@@ -1,7 +0,0 @@", "@@ -2,7 +0,0 @@"), target },
    "/dev/null with a hunk that leaves a line": { diff: fileOut.replace("@@ -1,7 +0,0 @@", "@@ -1,7 +0,1 @@"), target },
    "/dev/null with a hunk that starts in a new file": { diff: fileOut.replace("@@ -1,7 +0,0 @@", "@@ -1,7 +1,0 @@"), target },
    "/dev/null with two hunks": { diff: fileOut.replace("@@ -1,7 +0,0 @@", "@@ -1,3 +0,0 @@").replace("-metadata:", "-metadata:\n@@ -4,4 +0,0 @@"), target },
    "/dev/null said to be an apply": { diff: fileOut, target, operation: "apply" },
    "/dev/null said to be a patch": { diff: fileOut, target, operation: "patch" },
    "/dev/null on both sides, removed": { diff: fileOut.replace("--- a/topics/orders.yaml", "--- /dev/null"), target },
    "/dev/null on both sides, added": { diff: newFile.replace("+++ b/topics/orders.yaml", "+++ /dev/null"), target },
    "a new file said to be a delete": { diff: newFile, operation: "delete" },
    "a new file with a removed line": { diff: `${newFile}-note: old\n` },
    "a new file with a line that stays": { diff: newFile.replace("+spec:", " spec:") },
    "a new file that starts after nothing": { diff: newFile.replace("@@ -0,0 +1,7 @@", "@@ -1,0 +1,7 @@") },
    "a new file with old lines": { diff: newFile.replace("@@ -0,0 +1,7 @@", "@@ -0,1 +1,7 @@") },
    // A hunk must hold the lines its header says, and start where the hunks before it put it. One that does not
    // is not taken at its word, with an operation from the caller or without.
    "a hunk that says it leaves lines and holds none": { diff: `${head}@@ -1,1 +1,3 @@\n-note: old\n`, target },
    "the same, said to be an apply": { diff: `${head}@@ -1,1 +1,3 @@\n-note: old\n`, target, operation: "apply" },
    "a whole removal with a line fewer than its header says": { diff: fileOut.replace("-  partitions: 12\n", ""), target },
    "a whole removal with a line more than its header says": { diff: fileOut.replace("@@ -1,7 +0,0 @@", "@@ -1,6 +0,0 @@"), target },
    "a whole removal whose header says 8 lines": { diff: fileOut.replace("@@ -1,7 +0,0 @@", "@@ -1,8 +0,0 @@"), target },
    "a whole removal with a line fewer, said to be a delete": { diff: fileOut.replace("-  partitions: 12\n", ""), target, operation: "delete" },
    "a whole removal with a line fewer, named by a hypothesis": { hypothesis: "remove the orders topic", diff: fileOut.replace("-  partitions: 12\n", ""), target },
    "a new file with a line fewer than its header says": { diff: newFile.replace("+  partitions: 12\n", "") },
    "a field removal that says two lines": { diff: fieldOut.replace("@@ -8,1 +7,0 @@", "@@ -8,2 +7,0 @@"), target },
    "a field removal that starts on the wrong new line": { diff: fieldOut.replace("@@ -8,1 +7,0 @@", "@@ -8,1 +9,0 @@"), target },
    "a second hunk that starts before the first ends": { diff: `${head}@@ -5,2 +5,1 @@\n keep: this\n-note: old\n@@ -6,1 +5,0 @@\n-other: old\n`, target },
    "a second hunk on the wrong new line": { diff: `${head}@@ -1,1 +0,0 @@\n-note: old\n@@ -5,1 +5,0 @@\n-other: old\n`, target },
    // What git writes before the file headers must say what the file headers say.
    "deleted file mode, and a new file that is not /dev/null": { diff: `diff --git a/topics/orders.yaml b/topics/orders.yaml\ndeleted file mode 100644\n${ambiguous}`, target },
    "deleted file mode, said to be a delete": { diff: `diff --git a/topics/orders.yaml b/topics/orders.yaml\ndeleted file mode 100644\n${ambiguous}`, target, operation: "delete" },
    "deleted file mode, on a field removal": { diff: `deleted file mode 100644\n${fieldOut}`, target },
    "deleted file mode, on a new file": { diff: `deleted file mode 100644\n${newFile}` },
    "new file mode, and an old file that is not /dev/null": { diff: `diff --git a/topics/orders.yaml b/topics/orders.yaml\nnew file mode 100644\n${fieldOut}`, target },
    "new file mode, on a whole removal": { diff: `new file mode 100644\n${fileOut}`, target },
    "new file mode, on every line removed, said to be an apply": { diff: `new file mode 100644\n${ambiguous}`, target, operation: "apply" },
    "both modes": { diff: `new file mode 100644\ndeleted file mode 100644\n${fileOut}`, target },
    "a rename, of a file that is removed": { diff: `rename from topics/orders.yaml\nrename to topics/orders-old.yaml\n${fileOut}`, target },
    "a rename, of a new file": { diff: `rename from topics/orders.yaml\nrename to topics/orders-new.yaml\n${newFile}` },
    "an operation in upper case": { diff: fieldOut, target, operation: "Apply" },
    "an operation that is not a word": { diff: fieldOut, target, operation: "apply now" },
    "an operation that is empty": { diff: fieldOut, target, operation: "" },
    "an operation that is not text": { diff: fieldOut, target, operation: 7 },
    "an operation that is not text, on a whole removal": { diff: fileOut, target, operation: ["delete"] },
  };
  for (const [name, option] of Object.entries(refused)) {
    assert.equal(describeOption(option), null, name);
    assert.equal(canonicalOption(option), null, name);
    for (const hashed of [false, true]) assert.equal(scoredChange(option, hashed), null, `${name} (${hashed ? "hashed" : "plain text"})`);
  }
  // Each of them is a diff that is read and is clean: it is what it does that is not known.
  for (const [name, option] of Object.entries(refused)) assert.match(hashOptionPatch(option.diff), /^[0-9a-f]{64}$/, name);
  // A hunk with no line in it is not a diff at all.
  assert.equal(describeOption({ diff: `${head}@@ -3,0 +2,0 @@\n@@ -8,1 +7,0 @@\n-    retention.ms: 86400000\n`, target }), null);
  // git's own header lines, when they agree with the file headers, change nothing but the fingerprint.
  const gitOut = `diff --git a/topics/orders.yaml b/topics/orders.yaml\ndeleted file mode 100644\nindex 3f2a1b0..0000000\n${fileOut}`;
  const gitNew = `diff --git a/topics/orders.yaml b/topics/orders.yaml\nnew file mode 100644\nindex 0000000..3f2a1b0\n${newFile}`;
  const gitMoved = `diff --git a/topics/orders.yaml b/topics/orders-old.yaml\nsimilarity index 90%\nrename from topics/orders.yaml\nrename to topics/orders-old.yaml\n${fieldOut.replace("+++ b/topics/orders.yaml", "+++ b/topics/orders-old.yaml")}`;
  assert.deepEqual([said({ diff: gitOut, target }), said({ diff: gitNew }), said({ diff: gitMoved, target })], [[DELETE, "delete"], [APPLY, "apply"], [APPLY, "apply"]]);
  assert.notEqual(hashOptionPatch(gitOut), hashOptionPatch(fileOut));
  // A whole manifest is not a diff: the caller's word for what is done with it stays what it was.
  assert.deepEqual(said({ manifest: TOPIC_B, operation: "delete" }), [DELETE, "delete"]);
  assert.deepEqual(said({ manifest: TOPIC_B }), [APPLY, "apply"]);

  const words = [...MANIFEST_WORDS, "topics/", "/dev/null", "@@"];
  for (const hashed of [false, true]) {
    const mode = hashed ? "hashed" : "plain text";
    const tag = `op-${hashed ? "hashed" : "plain"}`;
    const fieldsOf = (options) => optionEvalFields({ entries: options.map((option) => ({ label: PROSE, selectable: true, option, score: liveScore(90) })), operator: "shown", hashCandidates: hashed });
    // The refused ones leave no candidate on disk.
    const dir = path.join(await tempDir(`${tag}-refused`), "memory");
    const options = Object.values(refused);
    for (let from = 0, row = 0; from < options.length; from += MAX_ASK_OPTIONS, row += 1) {
      const none = fieldsOf(options.slice(from, from + MAX_ASK_OPTIONS));
      assert.equal(Object.hasOwn(none, "candidates"), false, mode);
      assert.deepEqual(await evaluation(dir, none, { when: `2026-12-08T10:${String(row).padStart(2, "0")}:00Z`, incidentId: INCIDENT }), { trace: true, action: true });
    }
    const empty = await optionEvalLines(dir);
    assert.equal(empty.traces.length, Math.ceil(options.length / MAX_ASK_OPTIONS), mode);
    for (const leak of [...words, "candidates", "change_sha256", "hypothesis", "orders", "delete", "apply"]) assert.equal(empty.text.includes(leak), false, `${leak} (${mode})`);

    // One card: the field taken out, which is an apply, and the file removed, which is a delete. One target.
    const fields = fieldsOf([{ diff: fieldOut, target }, { diff: fileOut, target }, { diff: ambiguous, target }]);
    assert.equal(fields.option_count, 3, mode);
    assert.deepEqual(fields.candidates.map((item) => item.change_sha256), [hashOptionPatch(fieldOut), hashOptionPatch(fileOut)], mode);
    if (hashed) {
      assert.deepEqual(fields.candidates.map((item) => [item.hypothesis_sha256, item.verb, item.target_sha256, item.target_namespace_sha256, item.target_kind]), [APPLY, DELETE].map((text) => [hashOptionHypothesis(text), text.split(" ")[1], hashOptionTarget("orders"), hashOptionNamespace("kafka"), "kafkatopic"]), mode);
    } else {
      assert.deepEqual(fields.candidates.map((item) => [item.hypothesis, item.target]), [[APPLY, target], [DELETE, target]], mode);
    }
    const leaks = hashed ? [...words, "orders", "KafkaTopic", "gitops"] : words;
    const about = { resources: ["kafka/KafkaTopic/orders"] };
    const applied = await judgedOnDisk(`${tag}-apply`, fields, { ...about, gitops_refs: [APPLY] }, leaks);
    assert.deepEqual([applied.outcomes, applied.found.matched, applied.found.resolved, applied.staged.length], [[["resolved", "unknown"]], 1, 1, 0], mode);
    const deleted = await judgedOnDisk(`${tag}-delete`, fields, { ...about, gitops_refs: [DELETE] }, leaks);
    assert.deepEqual([deleted.outcomes, deleted.found.matched, deleted.found.resolved, deleted.staged.length], [[["unknown", "resolved"]], 1, 1, 0], mode);
    const split = await judgedOnDisk(`${tag}-split`, fields, { ...about, gitops_refs: [APPLY], ruled_out: [`${DELETE} did not bring the consumers back`] }, leaks);
    assert.deepEqual([split.outcomes, split.found.matched, split.found.resolved, split.found.ruledOut, split.staged.length], [[["resolved", "ruled_out"]], 2, 1, 1, 1], mode);
    assert.equal(split.staged[0].payload.alternative.startsWith(DELETE), true, mode);
    const neither = await judgedOnDisk(`${tag}-neither`, fields, { ...about, gitops_refs: ["KafkaTopic/orders"] }, leaks);
    assert.deepEqual([neither.outcomes, neither.found.matched], [[["unknown", "unknown"]], 0], mode);

    // A removal that differs from the whole one only in a count, or whose git header says another thing than its
    // file headers, is not a delete: no candidate on disk, and nothing for an episode that says the topic was deleted.
    const miscounted = [
      { diff: fileOut.replace("-  partitions: 12\n", ""), target },
      { diff: fileOut.replace("@@ -1,7 +0,0 @@", "@@ -1,8 +0,0 @@"), target },
      { diff: `deleted file mode 100644\n${ambiguous}`, target },
      { diff: `new file mode 100644\n${fileOut.replace("+++ /dev/null", "+++ b/topics/orders.yaml")}`, target },
      { diff: `new file mode 100644\n${fileOut}`, target },
    ];
    for (const option of miscounted) assert.equal(describeOption(option), null, mode);
    const none = fieldsOf(miscounted);
    assert.deepEqual([none.option_count, Object.hasOwn(none, "candidates")], [miscounted.length, false], mode);
    const wrong = await judgedOnDisk(`${tag}-miscounted`, none, { ...about, gitops_refs: [DELETE] }, [...leaks, "candidates", "change_sha256", "hypothesis"]);
    assert.deepEqual([wrong.outcomes, wrong.found.matched, wrong.found.resolved, wrong.found.unknown, wrong.staged.length], [[[]], 0, 0, miscounted.length, 0], mode);
    // The exact removal beside them is the one delete, and the one that is resolved.
    const beside = fieldsOf([...miscounted.slice(0, 4), { diff: fileOut, target }]);
    assert.deepEqual([beside.option_count, beside.candidates.length, beside.candidates[0].change_sha256], [5, 1, hashOptionPatch(fileOut)], mode);
    assert.equal(hashed ? beside.candidates[0].verb : beside.candidates[0].hypothesis, hashed ? "delete" : DELETE, mode);
    const right = await judgedOnDisk(`${tag}-exact`, beside, { ...about, gitops_refs: [DELETE] }, leaks);
    assert.deepEqual([right.outcomes, right.found.matched, right.found.resolved, right.staged.length], [[["resolved"]], 1, 1, 0], mode);
  }
});

test("a line that holds a command is matched by that command alone, and a sentence names only a bare command nothing else competes with", () => {
  const PLAIN = "kubectl delete pod lab-broker-0 -n kafka";
  const FORCED = `${PLAIN} --force`;
  const NOW_FLAG = `${PLAIN} --grace-period 0`;
  const names = { resources: ["Pod/lab-broker-0", "StatefulSet/lab-kafka", "KafkaTopic/orders"] };
  const SENTENCE = "We deleted Pod/lab-broker-0 and it came back NotReady.";

  assert.deepEqual([PLAIN, "kubectl --context ctx delete pod/lab-broker-0", RESTART, "kubectl drain worker-1", "helm uninstall lab-kafka -n kafka", "oc delete pod x"].map((command) => isBareCommand(command)), Array.from({ length: 6 }, () => true));
  for (const command of [FORCED, NOW_FLAG, "kubectl delete pod a b -n kafka", "kubectl delete pod -n kafka", "kubectl scale statefulset lab-kafka --replicas 3", "kubectl patch pod lab-broker-0 -p x", "kubectl label pod lab-broker-0 a=b", "kubectl exec lab-broker-0 -- rm -rf /var/lib/kafka", "helm rollback lab-kafka 3", "helm upgrade lab-kafka chart --set a=b", "kafka-topics --delete --topic orders", "Grow the volume", "", 7]) {
    assert.equal(isBareCommand(command), false, String(command));
  }
  assert.deepEqual([scoredAs(PLAIN, true).bare_action, Object.hasOwn(scoredAs(FORCED, true), "bare_action"), Object.hasOwn(scoredAs(PLAIN, false), "bare_action")], [true, false, false]);

  // A line that quotes a command is about that command: the plain delete and the forced one never stand in for each other.
  judgedBoth([PLAIN, FORCED, NOW_FLAG], { ...names, ruled_out: [`${PLAIN} did not bring the broker back`] }, ["ruled_out", "unknown", "unknown"], "the line quotes the plain delete");
  judgedBoth([PLAIN, FORCED, NOW_FLAG], { ...names, ruled_out: [`We tried \`${FORCED}\` and it was no better.`] }, ["unknown", "ruled_out", "unknown"], "the line quotes the forced delete");
  judgedBoth([PLAIN, FORCED], { ...names, ruled_out: ["kubectl --force -n kafka delete pods lab-broker-0 was no better"] }, ["unknown", "ruled_out"], "the forced delete, written another way");
  judgedBoth([PLAIN, FORCED], { ...names, verified_checks: [`${PLAIN} --grace-period 0`] }, ["unknown", "unknown"], "a third command is neither");
  // A sentence beside a command for something else: the command is what the line means, so nothing is matched by name.
  judgedBoth([PLAIN], { ...names, ruled_out: ["We deleted Pod/lab-broker-0 after kubectl get pods -n kafka showed it NotReady."] }, ["unknown"], "a sentence that also holds a command");

  // A sentence with no command names the bare command, and only when nothing else does the same to the same thing.
  judgedBoth([PLAIN], { ...names, ruled_out: [SENTENCE] }, ["ruled_out"], "the bare delete, in a sentence");
  judgedBoth([RESTART], { ...names, verified_checks: ["A rollout restart of StatefulSet/lab-kafka brought every broker back."] }, ["resolved"], "the bare restart, in a sentence");
  judgedBoth([FORCED], { ...names, ruled_out: [SENTENCE] }, ["unknown"], "the forced delete is not what the sentence says");
  judgedBoth([PLAIN, FORCED], { ...names, ruled_out: [SENTENCE] }, ["unknown", "unknown"], "two deletes of one pod: the sentence cannot say which");
  judgedBoth([PLAIN, "oc delete pod lab-broker-0 -n kafka"], { ...names, ruled_out: [SENTENCE] }, ["unknown", "unknown"], "two tools, one delete");
  judgedBoth([PLAIN, "kubectl delete pod lab-broker-2 -n kafka"], { ...names, ruled_out: [SENTENCE] }, ["ruled_out", "unknown"], "a delete of another pod does not compete");
  // A cause is never matched by name.
  judgedBoth([PLAIN], { ...names, root_cause: "Someone deleted Pod/lab-broker-0 by hand." }, ["unknown"], "a root cause in words");
  judgedBoth([PLAIN], { ...names, root_cause: `\`${PLAIN}\` was run by hand.` }, ["resolved"], "a root cause that quotes the command");

  // A change with a parameter is never matched to a sentence: the sentence does not hold the parameter.
  const SCALE_4 = "kubectl scale statefulset lab-kafka --replicas 4 -n kafka";
  const SCALE_3 = "kubectl scale statefulset lab-kafka --replicas 3 -n kafka";
  const PATCH = "kubectl patch kafkatopic orders -n kafka --type merge -p x";
  const ALTER = "kafka-topics --alter --topic orders --partitions 6";
  const LABEL = "kubectl label pod lab-broker-0 tier=hot -n kafka";
  const words = ["We scaled StatefulSet/lab-kafka and the lag stayed.", "We patched KafkaTopic/orders and the lag stayed.", "We altered the topic orders and the lag stayed.", "We labelled Pod/lab-broker-0 and nothing moved."];
  judgedBoth([SCALE_4, SCALE_3, PATCH, ALTER, LABEL], { ...names, ruled_out: words, verified_checks: words }, ["unknown", "unknown", "unknown", "unknown", "unknown"], "scale, patch, alter and label, in sentences");
  judgedBoth([SCALE_4, SCALE_3], { ...names, ruled_out: [`${SCALE_4} did not help`] }, ["ruled_out", "unknown"], "the scale that is quoted");
  judgedBoth([PATCH, ALTER], { ...names, ruled_out: [`\`${ALTER}\` did not help`] }, ["unknown", "ruled_out"], "the alter that is quoted");
  judgedBoth([PATCH, ALTER], { resources: ["KafkaTopic/orders"], ruled_out: [`\`${PATCH}\` did not help`] }, ["ruled_out", "unknown"], "the patch that is quoted");
});

test("a word that holds a line together is never the name of a resource in it: a thing called pod, kafka or delete is not found where the line says pod, kafka or delete", () => {
  const COMMAND_LINE = "kubectl delete pod lab-broker-0 -n kafka did not bring the broker back";
  const PROSE_LINE = "We tried to delete Pod/lab-broker-0 in namespace kafka and it came back NotReady.";
  const NAMED_POD = "kubectl delete pod pod -n kafka";
  const NAMED_KAFKA = "kubectl delete statefulset kafka -n kafka";
  const NAMED_DELETE = "kubectl delete pod delete -n kafka";
  const judge = (commands, hashed, fields) => {
    const sources = {
      env: "lab",
      now: NOW,
      traces: [],
      audit: [],
      decisions: [],
      notes: [],
      everyIncident: new Set([INCIDENT]),
      incidents: [{ id: INCIDENT, environment: "lab", resolved_at: "2026-12-08T15:00:00.000Z", root_cause: "The data disk of one broker filled up.", resources: ["Pod/lab-broker-0"], finding_keys: [], ruled_out: [], verified_checks: [], gitops_refs: [], ...fields }],
      actions: [{ kind: "option-eval", at: "2026-12-08T10:00:00.000Z", source: "pi", environment: "lab", incident_id: INCIDENT, option_eval: summaryOf("jev", commands.map((command) => scoredAs(command, hashed))) }],
    };
    const { matched, overconfident } = calibrateOptionEvals(sources).backends.jev.outcomes;
    return { outcomes: optionEvalOutcomes(sources)[0].outcomes, matched, overconfident, staged: alternatives(sources).length };
  };
  const nothing = { outcomes: ["unknown"], matched: 0, overconfident: 0, staged: 0 };
  const ruledOut = { outcomes: ["ruled_out"], matched: 1, overconfident: 1, staged: 1 };
  for (const hashed of [false, true]) {
    const mode = hashed ? "hashed" : "plain text";
    // An episode about lab-broker-0 only, as a line that quotes the command and as a sentence.
    for (const line of [COMMAND_LINE, PROSE_LINE]) {
      for (const command of [NAMED_POD, NAMED_KAFKA, NAMED_DELETE]) assert.deepEqual(judge([command], hashed, { ruled_out: [line] }), nothing, `${command} against "${line}" (${mode})`);
      assert.deepEqual(judge([DELETE_0], hashed, { ruled_out: [line] }), ruledOut, `the broker itself against "${line}" (${mode})`);
      assert.deepEqual(judge([NAMED_POD, NAMED_KAFKA, NAMED_DELETE, DELETE_0], hashed, { ruled_out: [line] }), { outcomes: ["unknown", "unknown", "unknown", "ruled_out"], matched: 1, overconfident: 1, staged: 1 }, `all four against "${line}" (${mode})`);
    }
    // The episode does list a thing called pod, kafka or delete. A sentence that says the word as a kind, a
    // namespace or a verb still does not name it. After a kind and a slash, the word is a name.
    const pod = { resources: ["Pod/pod", "Pod/lab-broker-0"] };
    assert.deepEqual(judge([NAMED_POD], hashed, { ...pod, ruled_out: ["We had to delete the pod twice and it came back."] }), nothing, `the kind word (${mode})`);
    assert.deepEqual(judge([NAMED_POD], hashed, { ...pod, ruled_out: ["We had to delete the pods twice and they came back."] }), nothing, `the kind word, plural (${mode})`);
    assert.deepEqual(judge([NAMED_POD], hashed, { ...pod, ruled_out: ["We had to delete Pod/pod twice and it came back."] }), ruledOut, `Pod/pod (${mode})`);
    const set = { resources: ["StatefulSet/kafka"] };
    assert.deepEqual(judge([NAMED_KAFKA], hashed, { ...set, ruled_out: ["We deleted the set in namespace kafka and it came back."] }), nothing, `the namespace word (${mode})`);
    assert.deepEqual(judge([NAMED_KAFKA], hashed, { ...set, ruled_out: ["We deleted the set (-n kafka) and it came back."] }), nothing, `the namespace after -n (${mode})`);
    assert.deepEqual(judge([NAMED_KAFKA], hashed, { ...set, ruled_out: ["We deleted the kafka cluster's set and it came back."] }), nothing, `kafka is a kind word too (${mode})`);
    assert.deepEqual(judge([NAMED_KAFKA], hashed, { ...set, ruled_out: ["We deleted StatefulSet/kafka in namespace kafka and it came back."] }), ruledOut, `StatefulSet/kafka (${mode})`);
    const odd = { resources: ["Pod/delete"] };
    assert.deepEqual(judge([NAMED_DELETE], hashed, { ...odd, ruled_out: ["We had to delete it twice."] }), nothing, `the verb (${mode})`);
    assert.deepEqual(judge([NAMED_DELETE], hashed, { ...odd, ruled_out: ["We had to delete Pod/delete twice."] }), ruledOut, `Pod/delete (${mode})`);
    // A tool's name is not a resource either: a release called helm is not found in "helm".
    assert.deepEqual(judge(["helm uninstall helm -n kafka"], hashed, { resources: ["Release/helm"], ruled_out: ["Uninstalling with helm did not help."] }), nothing, `the tool word (${mode})`);
  }
});

test("a namespace given twice is the last one, and a failed repair is a later refusal while a repair that held is not", async () => {
  // kubectl reads the last -n or --namespace. The key, the plain target and the namespace hash all take that one.
  assert.equal(canonicalHypothesisKey("kubectl delete pod x -n a --namespace b"), "kubectl -n b delete pod/x");
  assert.equal(canonicalHypothesisKey("kubectl delete pod x --namespace=b -n a"), "kubectl -n a delete pod/x");
  assert.equal(canonicalHypothesisKey("kubectl -n a -n b delete pod x"), "kubectl -n b delete pod/x");
  assert.equal(hashOptionHypothesis("kubectl delete pod x -n a --namespace b"), hashOptionHypothesis("kubectl delete pod x -n b"));
  assert.notEqual(hashOptionHypothesis("kubectl delete pod x -n a --namespace b"), hashOptionHypothesis("kubectl delete pod x -n a"));
  assert.deepEqual(canonicalOption({ command: "kubectl delete pod x -n a --namespace b" }).target, { kind: "pod", namespace: "b", resource: "x" });
  assert.deepEqual([scoredAs("kubectl delete pod x -n a --namespace b", true).target_namespace_sha256, scoredAs("kubectl delete pod x --namespace b -n a", true).target_namespace_sha256], [hashOptionNamespace("b"), hashOptionNamespace("a")]);
  assert.equal(isBareCommand("kubectl delete pod x -n a --namespace b"), true);
  // An episode about namespace b is about that command, and not about the one that ends in namespace a.
  judgedBoth(["kubectl delete pod x -n a --namespace b", "kubectl delete pod x --namespace b -n a"], { resources: ["b/Pod/x"], ruled_out: ["We deleted Pod/x and it came back."] }, ["ruled_out", "unknown"], "the last namespace");

  // subsequentGateRefusals: a verifier repair that failed closed or was withdrawn after the score is a refusal that
  // followed it. One that repaired the reply is not, and neither is one that came before, or another environment's.
  const scored = (id) => ({ kind: "option-eval", at: "2026-12-08T10:00:00.000Z", source: "pi", environment: "lab", correlation_id: id, option_eval: summaryOf("jev", [candidate(DELETE_2, "lab-broker-2", 90)]) });
  const repair = (id, outcome, extra = {}) => ({ kind: "verifier-repair", at: "2026-12-08T10:01:00.000Z", source: "pi", session_id: "pi-w4", environment: "lab", correlation_id: id, outcome, ...extra });
  const later = (traces) => calibrateOptionEvals({ env: "lab", traces, audit: [], decisions: [], incidents: [], actions: [scored("cor_w4repair01"), { ...scored("cor_w4repair02"), at: "2026-12-08T10:00:30.000Z" }, { ...scored("cor_w4repair03"), at: "2026-12-08T10:00:40.000Z" }] }).backends.jev.clamps.subsequentGateRefusals;
  assert.equal(later([]), 0);
  assert.equal(later([repair("cor_w4repair01", "withdrawn")]), 1);
  assert.equal(later([repair("cor_w4repair02", "fail-closed")]), 1);
  assert.equal(later([repair("cor_w4repair03", "repaired")]), 0);
  assert.equal(later([repair("cor_w4repair01", "withdrawn"), repair("cor_w4repair02", "fail-closed"), repair("cor_w4repair03", "repaired")]), 2);
  assert.equal(later([repair("cor_w4repair01", "withdrawn", { at: "2026-12-08T09:59:00.000Z" })]), 0, "before the score");
  assert.equal(later([repair("cor_w4repair01", "withdrawn", { environment: "stg" })]), 0, "another environment's");
  assert.equal(later([repair("cor_w4other0001", "withdrawn")]), 0, "another correlation id");
  // The same through the trace files a dream reads.
  const dir = path.join(await tempDir("repairs"), "memory");
  for (const [id, outcome] of [["cor_w4repair01", "withdrawn"], ["cor_w4repair02", "fail-closed"], ["cor_w4repair03", "repaired"]]) {
    await evaluation(dir, summaryOf("jev", [candidate(DELETE_2, "lab-broker-2", 90)]), { when: "2026-12-08T10:00:00Z", correlationId: id });
    await appendSessionTrace(dir, { session_id: "pi-w4", source: "pi", kind: "verifier-repair", environment: "lab", correlation_id: id, summary: "a reply was checked", outcome }, at("2026-12-08T10:01:00Z"));
  }
  const fromDisk = await sourcesOf(dir);
  assert.deepEqual(fromDisk.traces.filter((row) => row.kind === "verifier-repair").map((row) => row.outcome), ["withdrawn", "fail-closed", "repaired"]);
  assert.equal(calibrateOptionEvals(fromDisk).backends.jev.clamps.subsequentGateRefusals, 2);
});

// A verifier that passes what it is asked, behind a loopback server that runs `change` once, on the first
// request it gets: what happens between the moment an item is read and the moment its apply takes the lock.
async function changingVerifier(passUrl, change) {
  let changed = false;
  const server = createServer((req, res) => {
    const chunks = [];
    req.on("data", (chunk) => chunks.push(chunk));
    req.on("end", async () => {
      try {
        if (!changed) {
          changed = true;
          await change();
        }
        const reply = await fetch(`${passUrl}${req.url}`, { method: "POST", headers: { "content-type": "application/json" }, body: Buffer.concat(chunks) });
        const body = await reply.text();
        res.writeHead(reply.status, { "content-type": "application/json" });
        res.end(body);
      } catch {
        res.writeHead(500, { "content-type": "application/json" });
        res.end("{}");
      }
    });
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  return {
    url: `http://127.0.0.1:${server.address().port}`,
    wasChanged: () => changed,
    close() {
      server.closeAllConnections();
      return new Promise((resolve) => server.close(resolve));
    },
  };
}

test("an inbox entry that changes while the verifier is asked is not applied: what is written is what the gate saw", async () => {
  const pass = await startFixture({ kind: "pass" });
  const CHANGED = /Refusing dream item drm_[0-9a-f]{12}: the inbox entry changed while it was being verified\. Review it again; nothing was written\./;
  // A memory with one pending item that names a decision in force, and a second decision it could be pointed at.
  const staged = async (label) => {
    const { dir, fence } = await overconfidentMemory(label);
    const other = await appendDecision(dir, { topic: "operations", title: "Keep three replicas", decision: "Never scale below three.", because: "Quorum.", environment: "lab" }, at("2026-12-02T10:00:00Z"));
    const run = await runDreamConsolidation(dir, { env: "lab", now: NOW, since: SINCE, noLlm: true, ...asked(pass.url) });
    assert.deepEqual(run.inbox, { staged: 2, quarantined: 0, dropped: 0, kept: 0 });
    const [item] = await readDreamInbox(dir);
    assert.deepEqual([item.status, item.payload.decision_id], ["pending", fence.id]);
    return { dir, fence, other, item, inboxFile: path.join(dir, "dream-inbox.jsonl"), decisionsFile: path.join(dir, "decisions.jsonl") };
  };
  // Rewrites one row of the inbox, and leaves it pending.
  const rewrite = async (memory, change) => {
    const rows = (await readFile(memory.inboxFile, "utf8")).split("\n").filter(Boolean).map((line) => JSON.parse(line));
    await writeFile(memory.inboxFile, `${rows.map((row) => JSON.stringify(row.id === memory.item.id ? change(row) : row)).join("\n")}\n`, "utf8");
  };
  const swapped = `\`${DELETE_PVC}\` [${INCIDENT}] was scored Solves 99% by jev and was later ruled out.`;
  const changes = {
    "the alternative": (row) => ({ ...row, payload: { ...row.payload, alternative: swapped } }),
    "the decision it is added to": (row, memory) => ({ ...row, payload: { ...row.payload, decision_id: memory.other.id } }),
    "the summary": (row) => ({ ...row, summary: `${row.summary} It is safe to apply.` }),
    "the environment": (row) => ({ ...row, environment: "stg" }),
    "the kind": (row) => ({ ...row, kind: "decision-supersede" }),
    "the citations": (row, memory) => ({ ...row, citations: [memory.other.id, INCIDENT] }),
    "the target": (row) => ({ ...row, payload: { ...row.payload, target: { kind: "pod", namespace: "kafka", resource: "lab-broker-2" } } }),
  };
  try {
    for (const [name, change] of Object.entries(changes)) {
      const memory = await staged("toctou");
      const before = await fileText(memory.decisionsFile);
      const verifier = await changingVerifier(pass.url, () => rewrite(memory, (row) => change(row, memory)));
      try {
        await assert.rejects(applyDreamItem(memory.dir, memory.item.id, { now: NOW, ...asked(verifier.url), decision: "Grow the volume.", because: "Reviewed." }), CHANGED, name);
        assert.equal(verifier.wasChanged(), true, `${name}: the entry was rewritten while the verifier was asked`);
      } finally {
        await verifier.close();
      }
      assert.equal(await fileText(memory.decisionsFile), before, `${name}: decisions.jsonl is byte for byte what it was`);
      const [after] = await readDreamInbox(memory.dir);
      assert.deepEqual([after.id, after.status, Object.hasOwn(after, "appliedAt")], [memory.item.id, "pending", false], `${name}: still pending`);
      assert.notEqual(dreamItemRevision(after), dreamItemRevision(memory.item), name);
    }

    // The same through `memory accept <drm_id>`: exit 1, the same words, and nothing written.
    const typed = await staged("toctou-cli");
    const typedBefore = await fileText(typed.decisionsFile);
    const typedVerifier = await changingVerifier(pass.url, () => rewrite(typed, (row) => changes["the alternative"](row)));
    try {
      const refused = await runNode(["src/cli.mjs", "memory", "accept", typed.item.id, "--memory", typed.dir, "--now", NOW.toISOString(), "--decision", "Grow the volume.", "--because", "Reviewed."], { env: { KAFKA_SRE_VERIFIER_URL: typedVerifier.url, KAFKA_SRE_VERIFIER_TIMEOUT_MS: "20000" } });
      assert.equal(refused.code, 1);
      assert.match(refused.stderr, CHANGED);
      assert.equal(typedVerifier.wasChanged(), true);
    } finally {
      await typedVerifier.close();
    }
    assert.equal(await fileText(typed.decisionsFile), typedBefore);
    assert.equal((await readDreamInbox(typed.dir))[0].status, "pending");
    assert.equal((await readDecisions(typed.dir, { env: "lab", status: "active", now: NOW })).some((row) => (row.alternatives_rejected ?? []).includes(swapped)), false, "the swapped alternative is on no decision");

    // An entry rewritten with the same content, its keys in another order, is the same entry: it is applied.
    const same = await staged("toctou-same");
    const reorder = (value) => (Array.isArray(value) ? value.map(reorder) : (value && typeof value === "object" ? Object.fromEntries(Object.keys(value).reverse().map((key) => [key, reorder(value[key])])) : value));
    const sameVerifier = await changingVerifier(pass.url, () => rewrite(same, (row) => reorder(row)));
    try {
      const applied = await applyDreamItem(same.dir, same.item.id, { now: NOW, ...asked(sameVerifier.url) });
      assert.deepEqual([applied.status, applied.result.supersedes, sameVerifier.wasChanged()], ["applied", same.fence.id, true]);
    } finally {
      await sameVerifier.close();
    }
    const [row] = (await readDecisions(same.dir, { env: "lab", status: "active", now: NOW })).filter((item) => item.supersedes === same.fence.id);
    assert.deepEqual(row.alternatives_rejected.at(-1), same.item.payload.alternative, "what was written is what the gate passed");

    // The revision is over what an item says, in sorted key order, and over nothing else.
    const { item } = same;
    assert.match(dreamItemRevision(item), HEX64);
    assert.equal(dreamItemRevision(reorder(item)), dreamItemRevision(item));
    assert.equal(dreamItemRevision({ ...item, at: "2020-01-01T00:00:00.000Z", verifier: { verdict: "block" } }), dreamItemRevision(item), "when it was staged and what the verifier said then are not what it says");
    for (const other of [{ ...item, id: "drm_000000000000" }, { ...item, status: "quarantined" }, { ...item, summary: `${item.summary} ` }, { ...item, citations: [...item.citations].reverse() }, { ...item, payload: { ...item.payload, solves_pct: 81 } }, { ...item, payload: { ...item.payload, target: { ...item.payload.target, namespace: "other" } } }]) {
      assert.notEqual(dreamItemRevision(other), dreamItemRevision(item));
    }
  } finally {
    await pass.close();
  }
});

// ---- a credential flag behind a quote or a backslash (QA section E), a list command and a deep tool call (t23, t26) ----

const QUOTED_VALUE = "madeup-secret-val";
const QUOTED_READ = `kubectl --context ${LIVE_CTX} -n kafka get pods`;
// Each of these reaches kubectl as a credential flag, or cannot be read with certainty. The scrubber, which reads
// a flag as it is written, changes none of the first ten.
const QUOTED_CREDENTIALS = {
  "a single-quoted --token": `${QUOTED_READ} '--token' '${QUOTED_VALUE}'`,
  "a double-quoted --token": `${QUOTED_READ} "--token" "${QUOTED_VALUE}"`,
  "a single-quoted --password": `${QUOTED_READ} '--password' '${QUOTED_VALUE}'`,
  "a double-quoted --client-key-data": `${QUOTED_READ} "--client-key-data" "${QUOTED_VALUE}"`,
  "a double-quoted --client-certificate": `${QUOTED_READ} "--client-certificate" "/tmp/cert.pem"`,
  "a single-quoted --kubeconfig": `${QUOTED_READ} '--kubeconfig' '/tmp/kc'`,
  "a quote inside the flag": `${QUOTED_READ} --'token' '${QUOTED_VALUE}'`,
  "a space inside single quotes": `${QUOTED_READ} '-- token' '${QUOTED_VALUE}'`,
  "a space inside double quotes": `${QUOTED_READ} "-- token" "${QUOTED_VALUE}"`,
  "a backslash inside the flag": `${QUOTED_READ} --\\token ${QUOTED_VALUE}`,
  "a quoted flag with an empty value": `${QUOTED_READ} '--token' ''`,
  "a quoted flag with no value": "kubectl get pods '--token'",
  "a quoted flag with = and no value": "kubectl get pods '--token='",
  "ANSI-C quoting": `kubectl get pods $'--token' '${QUOTED_VALUE}'`,
  "a quote that is never closed": "kubectl get pods '--token madeup",
  "a backslash at the very end": "kubectl get pods --token\\",
  "a wrapper script": `sh -c "kubectl -n kafka get pods '--token' '${QUOTED_VALUE}'"`,
  "a wrapper inside a wrapper": `sh -c "sh -c 'kubectl -n kafka get pods \\"--token\\" ${QUOTED_VALUE}'"`,
  "a quoted variable": `'KAFKA_PASSWORD'=${QUOTED_VALUE} kubectl get pods -n kafka`,
  "user information in a URL": "kubectl get pods -s https://token@cluster.local",
  "tokens beside a gated tool": `${QUOTED_READ} '--tokens' '${QUOTED_VALUE}'`,
};
const QUOTED_LEAKS = [QUOTED_VALUE, "madeup", "token", "password", "PASSWORD", "client-key", "client-certificate", "kubeconfig", "/tmp/", "cluster.local", "sh -c"];

// Every hash a row could hold for a refused text: of the text as given, and of its canonical key.
function hashesOfRefused(texts) {
  const out = new Set();
  for (const text of texts) {
    out.add(hashOptionHypothesis(text));
    try {
      out.add(hashOptionHypothesis(canonicalHypothesisKey(text)));
    } catch {
      // A text with no canonical key has no second hash.
    }
  }
  out.delete("");
  return [...out].filter((hash) => typeof hash === "string" && hash.length > 0);
}

test("a credential flag behind a shell quote or a backslash is still one: the command, the hypothesis or the tool call that holds it leaves no candidate and no hash, in a row or through the options command", async () => {
  const dirty = Object.values(QUOTED_CREDENTIALS);
  const TOOL = "mcp__kafka__describe_topic";
  // The option as each surface may give it: a command, a hypothesis alone, a hypothesis beside a clean command, an
  // argument of a tool call, and a key of one.
  const shapesOf = (text) => [
    { command: text },
    { hypothesis: text },
    { command: QUOTED_READ, hypothesis: text },
    { toolName: TOOL, input: { topic: "orders", note: text } },
    { toolName: TOOL, arguments: { topic: "orders", filters: [{ expr: text }] } },
    { tool: { name: TOOL, arguments: { topic: "orders", note: text } } },
    { toolName: TOOL, input: { topic: "orders", [text]: true } },
  ];
  for (const [name, text] of Object.entries(QUOTED_CREDENTIALS)) {
    for (const [index, option] of shapesOf(text).entries()) assert.equal(describeOption(option), null, `${name} (shape ${index})`);
  }
  // The scrubber alone would have let these through: the screening is what refuses them.
  for (const name of ["a single-quoted --token", "a double-quoted --token", "a single-quoted --password", "a double-quoted --client-key-data", "a single-quoted --kubeconfig", "a quote inside the flag", "a space inside single quotes", "a backslash inside the flag"]) {
    assert.equal(scrubText(QUOTED_CREDENTIALS[name]), QUOTED_CREDENTIALS[name], name);
  }
  // A key of a tool call that names a credential, as the write gate reads a key.
  for (const key of ["token", "apiKey", "client_key", "clientKey", "password", "x-auth", "set_cookie", "creds", "Authorization", "private-key", "bearer"]) {
    assert.equal(describeOption({ toolName: TOOL, input: { topic: "orders", [key]: "orders" } }), null, key);
    assert.equal(describeOption({ toolName: TOOL, input: { topic: "orders", nested: [{ [key]: 1 }] } }), null, `${key}, nested`);
  }
  // What holds no credential is what it was: quotes and backslashes alone refuse nothing.
  const clean = {
    "a plain read": QUOTED_READ,
    "a quoted selector": "kubectl -n kafka get pods '-l' 'app=kafka'",
    "a quoted resource": "kubectl -n kafka get pod \"lab-broker-0\"",
    "an escaped space": "kubectl -n kafka get pod lab\\ broker",
    "a wrapper script": "sh -c \"kubectl -n kafka get pods\"",
    "a wrapper inside a wrapper": "sh -c \"sh -c 'kubectl -n kafka get pods'\"",
    "a Kafka tool": "kafka-topics.sh --bootstrap-server lab:9092 --describe --topic orders",
    "a restart": RESTART,
  };
  for (const [name, command] of Object.entries(clean)) assert.notEqual(describeOption({ command }), null, name);
  assert.notEqual(describeOption({ command: ["kubectl", "-n", "kafka", "get", "pods"] }), null);
  assert.equal(describeOption({ hypothesis: "restart the broker pod and watch the consumer lag" }).hypothesis, "restart the broker pod and watch the consumer lag");
  assert.equal(describeOption({ toolName: TOOL, input: { topic: "orders", namespace: "kafka", note: "the tokenizer of the search index" } }).hypothesis, `tool ${TOOL}`);
  // A wrapper is read as a shell reads it, so quotes that are escaped inside double quotes are only quotes, and a
  // backslash before a space is only a space. Four deep it is refused though it holds no credential.
  const wrapped = {
    "a wrapper with an escaped quote": "sh -c \"kubectl -n kafka delete pod \\\"lab-broker-0\\\"\"",
    "a wrapper three deep with escaped quotes": "sh -c \"sh -c 'sh -c \\\"kubectl -n kafka get pods\\\"'\"",
    "an escaped space after a dashed word": "kubectl -n kafka get pod lab-broker\\ x",
    "tokens in a wrapper with no gated tool": "sh -c \"mytool run '--max-tokens' 5 '--tokens'\"",
  };
  for (const [name, command] of Object.entries(wrapped)) assert.notEqual(describeOption({ command }), null, name);
  assert.equal(describeOption({ command: "sh -c \"sh -c 'sh -c \\\"sh -c \\\\\\\"kubectl get pods\\\\\\\"\\\"'\"" }), null, "a wrapper four deep");
  // A command is strict: what a shell cannot read is refused, with or without a credential in it.
  for (const command of ["kubectl get pods '--token secret", "kubectl get pods -l app=broker's", "kubectl get pods -n kafka\\", "kubectl get pods $\"x\"", "kubectl get pods\n-n kafka", "kubectl get pods\t-n kafka"]) {
    assert.equal(describeOption({ command }), null, JSON.stringify(command));
  }
  // The canonical key itself is as before. Only describing an option refuses.
  assert.equal(typeof canonicalHypothesisKey(`${QUOTED_READ} --kubeconfig /tmp/config`), "string");

  const cleanCandidate = (hashed) => optionEvalFields({ entries: [{ selectable: true, option: { command: QUOTED_READ }, score: liveScore(80) }], operator: "shown", hashCandidates: hashed }).candidates[0];
  const refusedHashes = hashesOfRefused(dirty);
  assert.equal(refusedHashes.includes(cleanCandidate(true).hypothesis_sha256), false);
  const optionsOf = dirty.flatMap((text) => shapesOf(text));

  // In a row, through the writer of a surface, in plain text and as hashes.
  for (const hashed of [false, true]) {
    const mode = hashed ? "hashed" : "plain text";
    const fieldsOf = (options) => optionEvalFields({ entries: options.map((option) => ({ label: PROSE, selectable: true, option, score: liveScore(80) })), operator: "shown", hashCandidates: hashed });
    // Alone: a row with a count and no candidates.
    const alone = path.join(await tempDir(`quoted-alone-${hashed ? "hashed" : "plain"}`), "memory");
    let rows = 0;
    for (let from = 0; from < optionsOf.length; from += MAX_ASK_OPTIONS, rows += 1) {
      const some = optionsOf.slice(from, from + MAX_ASK_OPTIONS);
      const fields = fieldsOf(some);
      assert.deepEqual([fields.option_count, Object.hasOwn(fields, "candidates")], [some.length, false], mode);
      assert.deepEqual(await evaluation(alone, fields, { when: `2026-12-08T10:${String(Math.floor(rows / 60)).padStart(2, "0")}:${String(rows % 60).padStart(2, "0")}Z`, incidentId: INCIDENT }), { trace: true, action: true });
    }
    const afterAlone = await optionEvalLines(alone);
    assert.deepEqual([afterAlone.traces.length, afterAlone.actions.length], [rows, rows], mode);
    for (const row of [...afterAlone.traces, ...afterAlone.actions]) assert.equal(Object.hasOwn(row.option_eval, "candidates"), false, mode);
    for (const leak of [...QUOTED_LEAKS, ...refusedHashes, "candidates", "hypothesis", "hypothesis_sha256", "kubectl", "orders", TOOL]) assert.equal(afterAlone.text.includes(leak), false, `${leak} (${mode})`);

    // Beside a clean option: the clean one is the only candidate.
    const beside = path.join(await tempDir(`quoted-beside-${hashed ? "hashed" : "plain"}`), "memory");
    const want = cleanCandidate(hashed);
    rows = 0;
    for (let from = 0; from < dirty.length; from += MAX_ASK_OPTIONS - 1, rows += 1) {
      const some = dirty.slice(from, from + MAX_ASK_OPTIONS - 1);
      const fields = fieldsOf([...some.slice(0, 2).map((command) => ({ command })), { command: QUOTED_READ }, ...some.slice(2).map((command) => ({ command }))]);
      assert.deepEqual([fields.option_count, fields.candidates], [some.length + 1, [want]], mode);
      assert.deepEqual(await evaluation(beside, fields, { when: `2026-12-08T11:${String(rows).padStart(2, "0")}:00Z`, incidentId: INCIDENT }), { trace: true, action: true });
    }
    const afterBeside = await optionEvalLines(beside);
    assert.deepEqual([afterBeside.traces.length, afterBeside.actions.length], [rows, rows], mode);
    for (const row of [...afterBeside.traces, ...afterBeside.actions]) assert.deepEqual(row.option_eval.candidates, [want], mode);
    for (const leak of [...QUOTED_LEAKS, ...refusedHashes]) assert.equal(afterBeside.text.includes(leak), false, `${leak} (${mode})`);
    assert.equal(afterBeside.text.split("hypothesis_sha256").length - 1, hashed ? rows * 2 : 0, mode);
  }

  // Through an <ASK_OPTIONS> request and through the options command, which writes hashes: the gate refuses these
  // commands, a refused option is still an option of the row, and none of them is a candidate of it.
  const started = new Date();
  const today = started.toISOString().slice(0, 10);
  const dir = await tempDir("quoted-cli");
  const environments = [{ name: "lab", trust: "allow-all", kubeContext: LIVE_CTX, namespace: "kafka", kafka: "lab", ownership: { verifiedAt: today, gitopsManaged: false } }];
  const config = path.join(dir, "clusters.json");
  await writeFile(config, JSON.stringify({ environments }), "utf8");
  const evalFile = path.join(dir, "eval.json");
  await writeFile(evalFile, JSON.stringify({ enabled: true, backend: "deterministic" }), "utf8");
  const pass = await startFixture({ kind: "pass" });
  try {
    const env = { KAFKA_SRE_CONFIG: config, KAFKA_SRE_VERIFIER_URL: pass.url, KAFKA_SRE_VERIFIER_TIMEOUT_MS: "20000", KAFKA_SRE_AUDIT: path.join(dir, "audit") };
    const want = cleanCandidate(true).hypothesis_sha256;
    const toolOption = (text, index) => ({ label: `Tool ${index + 1}`, tool: { name: TOOL, arguments: { topic: "orders", note: text } } });
    const cards = [];
    for (let from = 0; from < dirty.length; from += MAX_ASK_OPTIONS - 1) {
      const some = dirty.slice(from, from + MAX_ASK_OPTIONS - 1);
      cards.push({ question: "Which read is run?", options: [{ label: "The plain read", command: QUOTED_READ }, ...some.map((command, index) => ({ label: `Quoted ${index + 1}`, command }))] });
      cards.push({ question: "Which read is run?", options: [...some.map(toolOption), { label: "The plain read", command: QUOTED_READ }] });
    }
    let written = 0;
    for (const [index, request] of cards.entries()) {
      // In the process, as the Pi surface does, in plain text and as hashes.
      const result = await evaluateAskOptions(request, { environments: listEnvironments({ environments }), environmentName: "lab", now: started, verifierOptions: { baseUrl: pass.url, timeoutMs: 20000 }, scorerOptions: { enabled: true, backend: "deterministic" } });
      assert.equal(result.ok, true, result.reason);
      assert.equal(result.options.length, request.options.length);
      for (const hashed of [false, true]) {
        const fields = optionEvalFields({ entries: result.options, operator: "shown", hashCandidates: hashed });
        assert.equal(fields.option_count, request.options.length);
        assert.equal(fields.candidates.length, 1, `card ${index}`);
        assert.equal(hashed ? fields.candidates[0].hypothesis_sha256 : hashOptionHypothesis(fields.candidates[0].hypothesis), want, `card ${index}`);
        const memory = path.join(await tempDir(`quoted-ask-${index}-${hashed ? "hashed" : "plain"}`), "memory");
        assert.deepEqual(await evaluation(memory, fields, { incidentId: INCIDENT }), { trace: true, action: true });
        const lines = await optionEvalLines(memory);
        for (const row of [lines.traces[0], lines.actions[0]]) assert.equal(row.option_eval.candidates.length, 1);
        for (const leak of [...QUOTED_LEAKS, ...refusedHashes, "Quoted", "Tool 1", "The plain read"]) assert.equal(lines.text.includes(leak), false, `${leak} (card ${index})`);
      }
      // The options command itself.
      const file = path.join(dir, `options-${index}.json`);
      await writeFile(file, JSON.stringify(request), "utf8");
      const cli = await runNode(["src/cli.mjs", "options", "--cluster", "lab", "--config", config, "--option-eval-config", evalFile, "--file", file, "--no-llm", "--memory", path.join(dir, "memory"), "--incident-id", "inc_lab.w4-quoted"], { env });
      assert.equal(cli.code, 0, cli.stderr);
      written += 1;
    }
    const lines = await optionEvalLines(path.join(dir, "memory"));
    assert.deepEqual([lines.traces.length, lines.actions.length], [written, written]);
    for (const [index, row] of [...lines.traces, ...lines.actions].entries()) {
      assert.equal(row.option_eval.option_count, cards[index % written].options.length);
      assert.deepEqual(row.option_eval.candidates.map((item) => item.hypothesis_sha256), [want], "only the plain read is a candidate");
    }
    assert.equal(lines.text.split("hypothesis_sha256").length - 1, written * 2);
    for (const leak of [...QUOTED_LEAKS, ...refusedHashes, "kubectl", "Quoted", "The plain read", TOOL]) assert.equal(lines.text.includes(leak), false, leak);
  } finally {
    await pass.close();
  }
});

test("a command that is a list is read word by word and as one line, and a tool call nested deeper than is read leaves no candidate", async () => {
  const TOOL = "mcp__kafka__describe_topic";
  // t23: a list command with a credential flag, bare or quoted, and a list with a word that is not a text.
  const lists = [
    ["kubectl", "-n", "kafka", "get", "pods", "--token", "madeup-val"],
    ["kubectl", "-n", "kafka", "get", "pods", "'--token'", "madeup-val"],
    ["kubectl", "-n", "kafka", "get", "pods", "\"--token\"", "madeup-val"],
    ["kubectl", "-n", "kafka", "get", "pods", "--\\token", "madeup-val"],
    ["kubectl", "-n", "kafka", "get", "pods", "--token"],
    ["sh", "-c", "kubectl -n kafka get pods '--token' madeup-val"],
    ["kubectl", "-n", "kafka", "get", "pods", 7],
    ["kubectl", "-n", "kafka", "get", "pods", null],
    ["kubectl", "-n", "kafka", "get", "pods", ["--token", "madeup-val"]],
    ["kubectl", "-n", "kafka", "get", "pods", { flag: "--token" }],
  ];
  for (const command of lists) assert.equal(describeOption({ command }), null, JSON.stringify(command));
  const cleanList = ["kubectl", "-n", "kafka", "get", "pods"];
  assert.notEqual(describeOption({ command: cleanList }), null);

  // t26: a tool call 17 levels deep is not read, so it is not kept. One 3 levels deep is.
  const nested = (levels) => {
    let value = { topic: "orders" };
    for (let level = 0; level < levels; level += 1) value = { inner: value };
    return value;
  };
  const deep = { toolName: TOOL, input: nested(17) };
  const shallow = { toolName: TOOL, input: nested(3) };
  assert.equal(describeOption(deep), null);
  assert.equal(describeOption(shallow).hypothesis, `tool ${TOOL}`);

  const refused = [...lists.map((command) => ({ command })), deep];
  for (const hashed of [false, true]) {
    const mode = hashed ? "hashed" : "plain text";
    const fieldsOf = (options) => optionEvalFields({ entries: options.map((option) => ({ label: PROSE, selectable: true, option, score: liveScore(80) })), operator: "shown", hashCandidates: hashed });
    const dir = path.join(await tempDir(`list-deep-${hashed ? "hashed" : "plain"}`), "memory");
    let rows = 0;
    for (let from = 0; from < refused.length; from += MAX_ASK_OPTIONS, rows += 1) {
      const some = refused.slice(from, from + MAX_ASK_OPTIONS);
      const fields = fieldsOf(some);
      assert.deepEqual([fields.option_count, Object.hasOwn(fields, "candidates")], [some.length, false], mode);
      assert.deepEqual(await evaluation(dir, fields, { when: `2026-12-08T10:${String(rows).padStart(2, "0")}:00Z`, incidentId: INCIDENT }), { trace: true, action: true });
    }
    const lines = await optionEvalLines(dir);
    assert.deepEqual([lines.traces.length, lines.actions.length], [rows, rows], mode);
    for (const leak of ["candidates", "hypothesis", "madeup", "token", "kubectl", "orders", "inner", TOOL]) assert.equal(lines.text.includes(leak), false, `${leak} (${mode})`);

    // Beside them, the clean list and the shallow tool call are kept.
    const mixed = fieldsOf([refused[0], { command: cleanList }, deep, shallow, refused[1]]);
    assert.deepEqual([mixed.option_count, mixed.candidates.length], [5, 2], mode);
    const dirTwo = path.join(await tempDir(`list-deep-mixed-${hashed ? "hashed" : "plain"}`), "memory");
    assert.deepEqual(await evaluation(dirTwo, mixed, { incidentId: INCIDENT }), { trace: true, action: true });
    const kept = await optionEvalLines(dirTwo);
    for (const row of [kept.traces[0], kept.actions[0]]) assert.equal(row.option_eval.candidates.length, 2, mode);
    for (const leak of ["madeup", "token", "inner"]) assert.equal(kept.text.includes(leak), false, `${leak} (${mode})`);
  }
});

test("a command is read strictly and a sentence or a tool text is not: an apostrophe and several lines keep their candidate, and a credential flag in any letter case, behind an escaped quote or beside an apostrophe leaves none", async () => {
  const QUERY = "mcp__kafka__query";
  const POD = { kind: "Pod", resource: "lab-broker-0" };
  const TOPIC_YAML = "apiVersion: kafka.strimzi.io/v1beta2\nkind: KafkaTopic\nmetadata:\n  name: orders\nspec:\n  partitions: 3\n";
  const kept = {
    "a wrapper with an escaped quote": { command: "sh -c \"kubectl -n kafka delete pod \\\"lab-broker-0\\\"\"" },
    "an apostrophe in a hypothesis": { hypothesis: "Check the broker's disk", target: POD },
    "tabs and lines in a tool text": { toolName: QUERY, input: { query: "line 1\nline 2\tit" } },
    "an apostrophe in a tool text": { toolName: QUERY, input: { query: "the operator's note\r\nand a second line" } },
    "a manifest in a tool text": { toolName: "mcp__kafka-sre-verifier__check_manifest", input: { manifest: TOPIC_YAML } },
    "tokens with no gated tool": { hypothesis: "raise '--max-tokens' to 5 and keep '--tokens'", target: POD },
  };
  for (const [name, option] of Object.entries(kept)) assert.notEqual(describeOption(option), null, name);
  assert.equal(describeOption(kept["an apostrophe in a hypothesis"]).hypothesis, "Check the broker's disk");
  assert.equal(describeOption(kept["tabs and lines in a tool text"]).hypothesis, `tool ${QUERY}`);
  assert.notEqual(describeOption({ hypothesis: "do not raise --max-tokens", target: POD }), null);

  const refused = {
    // A capital after the word is still the word: --tokenFile and --secretKey, with no gated tool beside them.
    "--tokenFile in a hypothesis": { hypothesis: "pass '--tokenFile' to the client", target: POD },
    "--secretKey in a hypothesis": { hypothesis: "pass '--secretKey' to the client", target: POD },
    "--tokenFile in a wrapper": { command: "sh -c \"mytool run '--tokenFile'\"" },
    "--secretKey in a wrapper": { command: "sh -c \"mytool run '--secretKey'\"" },
    "--TOKEN-FILE in a wrapper": { command: "sh -c \"mytool run '--TOKEN-FILE'\"" },
    "--tokenFile in a tool text": { toolName: QUERY, input: { query: "run with '--tokenFile'" } },
    // Behind a quote that is escaped inside double quotes.
    "a flag behind an escaped quote": { command: "sh -c \"kubectl -n kafka get pods \\\"--token\\\" \\\"secret-val\\\"\"" },
    // Beside an apostrophe, where a shell reads no words.
    "a quoted flag after an apostrophe": { hypothesis: "broker's '--token' secret", target: POD },
    "a quote inside a flag, never closed": { hypothesis: "--'token secret", target: POD },
    "a spaced flag after an apostrophe": { hypothesis: "it's '-- token' secret-val", target: POD },
    "an assignment after an apostrophe": { hypothesis: "the broker's password=secret-val", target: POD },
    "user information after an apostrophe": { hypothesis: "don't open https://secret-val@cluster.local", target: POD },
    "ANSI-C quoting in a hypothesis": { hypothesis: "the broker's $'--token' value", target: POD },
    "ANSI-C quoting in a tool text": { toolName: QUERY, input: { query: "line 1\n$\"x\"" } },
    "a line break in a hypothesis": { hypothesis: "restart the broker\nthen watch the lag", target: POD },
    // In one line of a tool text of several.
    "a quoted flag on a second line": { toolName: QUERY, input: { query: "line 1\n'--token' 'secret'" } },
    "a quoted flag after an apostrophe on a second line": { toolName: QUERY, input: { query: "line 1\nit's '--password' secret-val\tx" } },
    "a Secret in a tool text": { toolName: "mcp__kafka-sre-verifier__check_manifest", input: { manifest: "apiVersion: v1\nkind: Secret\nmetadata:\n  name: inner\n" } },
    "a quoted Secret in a tool text": { toolName: "mcp__kafka-sre-verifier__check_manifest", input: { manifest: "apiVersion: v1\n\"kind\": 'SecretList'\n" } },
    // A Secret in a tool text is read as YAML, written any way YAML allows.
    "a Secret as JSON on one line": { toolName: QUERY, input: { query: "{\"apiVersion\":\"v1\",\"kind\":\"Secret\"}" } },
    "a Secret in a flow mapping": { toolName: QUERY, input: { query: "apiVersion: v1\nkind: List\nitems:\n  - { kind: Secret }\n" } },
    "a Secret with a comment after it": { toolName: QUERY, input: { query: "apiVersion: v1\nkind: Secret # note\n" } },
    "a Secret written with escapes": { toolName: QUERY, input: { query: "apiVersion: v1\n\"k\\u0069nd\": \"S\\x65cret\"\n" } },
    "a Secret as the second document": { toolName: QUERY, input: { query: `${TOPIC_YAML}---\napiVersion: v1\nkind: Secret\nmetadata:\n  name: inner\n` } },
    // A backslash at the end of a line joins it to the next one.
    "a flag over two lines": { toolName: QUERY, input: { query: "kubectl get pods --to\\\nken secret-val" } },
    "a flag over two lines, CRLF": { toolName: QUERY, input: { query: "run --pass\\\r\nword secret-val" } },
    // Refused though harmless: $ before a quote, a key of a manifest named as a credential is, and tokens
    // beside an apostrophe, where the words are judged as beside a gated tool.
    "a $ before a closing quote": { toolName: QUERY, input: { query: `${TOPIC_YAML}  pattern: '^orders-.*$'\n` } },
    "a $ before a closing double quote": { toolName: QUERY, input: { query: "topic=~\"orders.*$\"" } },
    "an authorization key in a manifest": { toolName: QUERY, input: { query: "kind: KafkaUser\nspec:\n  authorization:\n    type: simple\n" } },
    "a secretName key in a manifest": { toolName: QUERY, input: { query: "spec:\n  secretName: inner\n" } },
    "tokens beside an apostrophe": { hypothesis: "don't raise --max-tokens", target: POD },
    "a bell in a tool text": { toolName: QUERY, input: { query: "line 1\u0007" } },
    "a key of several lines with a flag": { toolName: QUERY, input: { "a\n'--token'": 1 } },
  };
  for (const [name, option] of Object.entries(refused)) assert.equal(describeOption(option), null, name);

  for (const hashed of [false, true]) {
    const mode = hashed ? "hashed" : "plain text";
    const fieldsOf = (options) => optionEvalFields({ entries: options.map((option) => ({ label: PROSE, selectable: true, option, score: liveScore(80) })), operator: "shown", hashCandidates: hashed });
    const rowsOf = async (label, options, check) => {
      const dir = path.join(await tempDir(`${label}-${hashed ? "hashed" : "plain"}`), "memory");
      let rows = 0;
      for (let from = 0; from < options.length; from += MAX_ASK_OPTIONS, rows += 1) {
        const some = options.slice(from, from + MAX_ASK_OPTIONS);
        const fields = fieldsOf(some);
        assert.equal(fields.option_count, some.length, mode);
        check(fields, some);
        assert.deepEqual(await evaluation(dir, fields, { when: `2026-12-08T10:${String(rows).padStart(2, "0")}:00Z`, incidentId: INCIDENT }), { trace: true, action: true });
      }
      const lines = await optionEvalLines(dir);
      assert.deepEqual([lines.traces.length, lines.actions.length], [rows, rows], mode);
      return lines;
    };
    // Every one that is kept is a candidate of its row.
    const keptLines = await rowsOf("strict-kept", Object.values(kept), (fields, some) => assert.equal(fields.candidates.length, some.length, mode));
    assert.equal([...keptLines.traces, ...keptLines.actions].reduce((sum, row) => sum + row.option_eval.candidates.length, 0), Object.keys(kept).length * 2, mode);
    assert.equal(keptLines.text.includes("hypothesis_sha256"), hashed, mode);
    // None that is refused is, alone or beside one that is kept.
    const refusedLines = await rowsOf("strict-refused", Object.values(refused), (fields) => assert.equal(Object.hasOwn(fields, "candidates"), false, mode));
    for (const leak of ["candidates", "hypothesis", "token", "TOKEN", "secret", "Secret", "password", "cluster.local", "mytool", "orders", "inner", "authorization", QUERY]) assert.equal(refusedLines.text.includes(leak), false, `${leak} (${mode})`);
    const names = Object.keys(refused);
    const besideLines = await rowsOf("strict-beside", names.flatMap((name, index) => (index % (MAX_ASK_OPTIONS - 1) === 0 ? [kept["a wrapper with an escaped quote"], refused[name]] : [refused[name]])), (fields) => assert.equal(fields.candidates.length, 1, mode));
    for (const row of [...besideLines.traces, ...besideLines.actions]) assert.equal(row.option_eval.candidates.length, 1, mode);
    for (const leak of ["token", "TOKEN", "secret", "Secret", "password", "cluster.local", "mytool", QUERY]) assert.equal(besideLines.text.includes(leak), false, `${leak} (${mode})`);
  }
});

test("an argument of a tool call that is a Secret as an object is refused as the same Secret written as JSON or YAML is, and so is any option whose target says Secret", async () => {
  const APPLY = "mcp__kubernetes__resources_apply";
  const DESCRIBE = "mcp__kafka__describe_topic";
  const db = (kind) => ({ apiVersion: "v1", kind, metadata: { name: "db" }, data: { pw: "cWE=" } });
  // The same thing three ways: as the object a tool call carries, as JSON, and as YAML.
  const secrets = {
    "a Secret": { native: db("Secret"), yaml: "apiVersion: v1\nkind: Secret\nmetadata:\n  name: db\ndata:\n  pw: cWE=\n" },
    "Secrets": { native: db("Secrets"), yaml: "apiVersion: v1\nkind: Secrets\nmetadata:\n  name: db\n" },
    "a SecretList": { native: db("SecretList"), yaml: "apiVersion: v1\nkind: SecretList\nitems: []\n" },
    "a kind with a version": { native: db("v1/Secret"), yaml: "apiVersion: v1\nkind: v1/Secret\nmetadata:\n  name: db\n" },
    "a Kind in capitals": { native: { apiVersion: "v1", Kind: "SECRET", metadata: { name: "db" } }, yaml: "apiVersion: v1\nKind: SECRET\nmetadata:\n  name: db\n" },
    "a kind with spaces around it": { native: { apiVersion: "v1", " kind ": " secret ", metadata: { name: "db" } }, yaml: "apiVersion: v1\n\" kind \": \" secret \"\n" },
    "a kind that is a list": { native: db(["Secret"]), yaml: "apiVersion: v1\nkind: [Secret]\nmetadata:\n  name: db\n" },
    "a kind that is an object": { native: db({ name: "Secret" }), yaml: "apiVersion: v1\nkind: { name: Secret }\n" },
    "a Secret nested in an object": { native: { payload: { manifest: { apiVersion: "v1", kind: "Secret", metadata: { name: "db" } } } }, yaml: "payload:\n  manifest:\n    apiVersion: v1\n    kind: Secret\n    metadata:\n      name: db\n" },
    "a Secret as an item of a List": { native: { apiVersion: "v1", kind: "List", items: [{ kind: "KafkaTopic", metadata: { name: "orders" } }, { kind: "Secret", metadata: { name: "db" } }] }, yaml: "apiVersion: v1\nkind: List\nitems:\n  - kind: KafkaTopic\n    metadata:\n      name: orders\n  - kind: Secret\n    metadata:\n      name: db\n" },
    "a Secret in a list of lists": { native: { docs: [[{ kind: "Secret" }]] }, yaml: "docs:\n  - - kind: Secret\n" },
  };
  // Every place an argument object may stand, and the same thing as a text.
  const shapesOf = ({ native, yaml }) => [
    { toolName: APPLY, input: native },
    { toolName: APPLY, arguments: native },
    { tool: { name: APPLY, arguments: native } },
    { toolName: APPLY, input: { namespace: "kafka", resource: native } },
    { toolName: APPLY, input: { resources: [native] } },
    { toolName: APPLY, input: { manifest: JSON.stringify(native) } },
    { toolName: APPLY, input: { manifest: JSON.stringify(native, null, 2) } },
    { toolName: APPLY, input: { manifest: yaml } },
    { tool: { name: APPLY, arguments: { manifest: yaml } } },
  ];
  for (const [name, forms] of Object.entries(secrets)) {
    for (const [index, option] of shapesOf(forms).entries()) assert.equal(describeOption(option), null, `${name} (shape ${index})`);
  }
  // The rule itself, which the manifest parser, the diff screen and the tool call screen all ask.
  for (const kind of ["Secret", "secret", "SECRETS", "SecretList", " Secret ", "v1/Secret", "deployments.apps", "two words", "", "9lives", ["Secret"], { name: "Secret" }, null, undefined, 7, true]) assert.equal(isForbiddenKind(kind), true, JSON.stringify(kind));
  for (const kind of ["KafkaTopic", "SecretStore", "SealedSecret", "ExternalSecret", "pod", "topic", " Pod ", "kafka-topic", "a_b"]) assert.equal(isForbiddenKind(kind), false, kind);
  // A Secret in a text is found whether the text is read as YAML or not: inside a block scalar, which YAML reads
  // as a text, and after another kind on one line of JSON that is not read (a key given twice).
  const inText = {
    "a Secret in a block scalar": "manifest: |\n  apiVersion: v1\n  kind: Secret\n  metadata:\n    name: db\n",
    "a second kind on one line": "{\"kind\":\"List\",\"kind\":\"List\",\"items\":[{\"kind\":\"Secret\"}]}",
    "a second kind on one line, in a list": "{\"kind\":\"List\",\"kind\":\"List\",\"items\":[{\"kind\":[\"Secret\"]}]}",
  };
  // Refused though harmless: a kind of an argument object that is not one plain word, and a target kind that is not text.
  const notAWord = {
    "an empty kind": { toolName: APPLY, input: { kind: "", name: "orders" } },
    "a kind that is null": { toolName: APPLY, input: { kind: null, name: "orders" } },
    "a kind with a group": { toolName: APPLY, input: { kind: "deployments.apps", name: "orders" } },
    "a target kind that is a number": { toolName: DESCRIBE, input: { topic: "orders" }, target: { kind: 7, resource: "orders" } },
  };
  for (const [name, manifest] of Object.entries(inText)) assert.equal(describeOption({ toolName: APPLY, input: { manifest } }), null, name);
  for (const [name, option] of Object.entries(notAWord)) assert.equal(describeOption(option), null, name);
  // A target with no kind says nothing about a Secret.
  for (const kind of [undefined, null]) assert.notEqual(describeOption({ toolName: DESCRIBE, input: { topic: "orders" }, target: { kind, resource: "orders" } }), null, String(kind));
  // A target that says Secret, on every kind of option.
  const TOPIC_ARGS = { kind: "KafkaTopic", topic: "orders" };
  const targeted = {};
  for (const kind of ["Secret", "secrets", "SecretList", "v1/Secret", " SECRET "]) {
    targeted[`a tool call about ${kind}`] = { toolName: DESCRIBE, input: TOPIC_ARGS, target: { kind, resource: "db" } };
    targeted[`a hypothesis about ${kind}`] = { hypothesis: "rotate what the broker reads at start", target: { kind, resource: "db" } };
    targeted[`a command about ${kind}`] = { command: RESTART, target: { kind, resource: "db" } };
    targeted[`a change about ${kind}`] = { manifest: TOPIC_B, target: { kind, resource: "db" } };
  }
  targeted["a Kind in capitals"] = { toolName: DESCRIBE, input: TOPIC_ARGS, target: { Kind: "Secret", resource: "db" } };
  targeted["a kind that is a list"] = { hypothesis: "rotate what the broker reads at start", target: { kind: ["Secret"], resource: "db" } };
  for (const [name, option] of Object.entries(targeted)) assert.equal(describeOption(option), null, name);

  // Other kinds are other kinds, as an object and as text, in an argument and in a target.
  const sibling = { toolName: DESCRIBE, input: TOPIC_ARGS };
  const kept = { "a KafkaTopic": sibling };
  for (const kind of ["SecretStore", "SealedSecret", "ExternalSecret", "Pod", "topic"]) {
    kept[`${kind} as an object`] = { toolName: APPLY, input: { apiVersion: "v1", kind, metadata: { name: "orders" } } };
    kept[`${kind} in a list`] = { tool: { name: APPLY, arguments: { items: [[{ kind }]] } } };
    kept[`${kind} as JSON`] = { toolName: APPLY, input: { manifest: JSON.stringify({ apiVersion: "v1", kind, metadata: { name: "orders" } }) } };
    kept[`${kind} as YAML`] = { toolName: APPLY, input: { manifest: `apiVersion: v1\nkind: ${kind}\nmetadata:\n  name: orders\n` } };
    kept[`a target of ${kind}`] = { toolName: DESCRIBE, input: TOPIC_ARGS, target: { kind, resource: "orders" } };
  }
  kept["a kind that is not a key of an object"] = { toolName: DESCRIBE, input: { topic: "orders", kinds: ["Secret"], note: "kindness" } };
  for (const [name, option] of Object.entries(kept)) assert.equal(describeOption(option)?.hypothesis, `tool ${option.toolName ?? option.tool.name}`, name);
  assert.notEqual(describeOption({ hypothesis: "restart the broker pod", target: { kind: "Pod", resource: "lab-broker-0" } }), null);

  const refused = [...Object.values(secrets).flatMap(shapesOf), ...Object.values(targeted), ...Object.values(inText).map((manifest) => ({ toolName: APPLY, input: { manifest } })), ...Object.values(notAWord)];
  // The clean tool call beside them is about the orders topic, and in plain text its row says so.
  const LEAKS = ["cWE=", "\"db\"", "Secret", "SECRET", "secret", "rotate", APPLY];
  for (const hashed of [false, true]) {
    const mode = hashed ? "hashed" : "plain text";
    const fieldsOf = (options) => optionEvalFields({ entries: options.map((option) => ({ label: PROSE, selectable: true, option, score: liveScore(80) })), operator: "shown", hashCandidates: hashed });
    const want = fieldsOf([sibling]).candidates[0];
    const rowsOf = async (label, options, check) => {
      const dir = path.join(await tempDir(`${label}-${hashed ? "hashed" : "plain"}`), "memory");
      let rows = 0;
      for (let from = 0; from < options.length; from += MAX_ASK_OPTIONS, rows += 1) {
        const some = options.slice(from, from + MAX_ASK_OPTIONS);
        const fields = fieldsOf(some);
        assert.equal(fields.option_count, some.length, mode);
        check(fields);
        assert.deepEqual(await evaluation(dir, fields, { when: `2026-12-08T${String(10 + Math.floor(rows / 60)).padStart(2, "0")}:${String(rows % 60).padStart(2, "0")}:00Z`, incidentId: INCIDENT }), { trace: true, action: true });
      }
      const lines = await optionEvalLines(dir);
      assert.deepEqual([lines.traces.length, lines.actions.length], [rows, rows], mode);
      return lines;
    };
    // Alone: no row holds a candidate.
    const alone = await rowsOf("native-secret-alone", refused, (fields) => assert.equal(Object.hasOwn(fields, "candidates"), false, mode));
    for (const row of [...alone.traces, ...alone.actions]) assert.equal(Object.hasOwn(row.option_eval, "candidates"), false, mode);
    for (const leak of [...LEAKS, "candidates", "hypothesis", "orders", DESCRIBE]) assert.equal(alone.text.includes(leak), false, `${leak} (${mode})`);
    // Beside the clean tool call: it is the only candidate of every row.
    const beside = await rowsOf("native-secret-beside", refused.flatMap((option, index) => (index % (MAX_ASK_OPTIONS - 1) === 0 ? [sibling, option] : [option])), (fields) => assert.deepEqual(fields.candidates, [want], mode));
    for (const row of [...beside.traces, ...beside.actions]) assert.deepEqual(row.option_eval.candidates, [want], mode);
    for (const leak of LEAKS) assert.equal(beside.text.includes(leak), false, `${leak} (${mode})`);
    // Every other kind is a candidate of its row.
    const others = Object.values(kept);
    const keptLines = await rowsOf("native-secret-kept", others, (fields) => assert.equal(fields.candidates.length, fields.option_count, mode));
    assert.equal([...keptLines.traces, ...keptLines.actions].reduce((sum, row) => sum + row.option_eval.candidates.length, 0), others.length * 2, mode);
  }

  // Through an <ASK_OPTIONS> request and the options command: the argument object of each tool call is what the
  // gate was given, and a Secret in it leaves no candidate whatever the gate said.
  const started = new Date();
  const today = started.toISOString().slice(0, 10);
  const dir = await tempDir("native-secret-cli");
  const environments = [{ name: "lab", trust: "allow-all", kubeContext: LIVE_CTX, namespace: "kafka", kafka: "lab", ownership: { verifiedAt: today, gitopsManaged: false } }];
  const config = path.join(dir, "clusters.json");
  await writeFile(config, JSON.stringify({ environments }), "utf8");
  const evalFile = path.join(dir, "eval.json");
  await writeFile(evalFile, JSON.stringify({ enabled: true, backend: "deterministic" }), "utf8");
  const pass = await startFixture({ kind: "pass" });
  try {
    const env = { KAFKA_SRE_CONFIG: config, KAFKA_SRE_VERIFIER_URL: pass.url, KAFKA_SRE_VERIFIER_TIMEOUT_MS: "20000", KAFKA_SRE_AUDIT: path.join(dir, "audit") };
    const wantHash = optionEvalFields({ entries: [{ selectable: true, option: { tool: { name: DESCRIBE, arguments: TOPIC_ARGS } }, score: liveScore(80) }], operator: "shown", hashCandidates: true }).candidates[0].hypothesis_sha256;
    // Each Secret as an object, as an object inside an argument, as JSON and as YAML.
    const asked = Object.values(secrets).flatMap(({ native, yaml }) => [native, { namespace: "kafka", resource: native }, { manifest: JSON.stringify(native) }, { manifest: yaml }]);
    const cards = [];
    for (let from = 0; from < asked.length; from += MAX_ASK_OPTIONS - 1) {
      const some = asked.slice(from, from + MAX_ASK_OPTIONS - 1);
      cards.push({ question: "Which tool call is made?", options: [...some.slice(0, 2).map((args, index) => ({ label: `Apply ${index + 1}`, tool: { name: APPLY, arguments: args } })), { label: "Describe the topic", tool: { name: DESCRIBE, arguments: TOPIC_ARGS } }, ...some.slice(2).map((args, index) => ({ label: `Apply ${index + 3}`, tool: { name: APPLY, arguments: args } }))] });
    }
    for (const [index, request] of cards.entries()) {
      const result = await evaluateAskOptions(request, { environments: listEnvironments({ environments }), environmentName: "lab", now: started, verifierOptions: { baseUrl: pass.url, timeoutMs: 20000 }, scorerOptions: { enabled: true, backend: "deterministic" } });
      assert.equal(result.ok, true, result.reason);
      assert.equal(result.options.length, request.options.length);
      for (const hashed of [false, true]) {
        const fields = optionEvalFields({ entries: result.options, operator: "shown", hashCandidates: hashed });
        assert.equal(fields.option_count, request.options.length);
        assert.equal(fields.candidates.length, 1, `card ${index}`);
        assert.equal(hashed ? fields.candidates[0].hypothesis_sha256 : hashOptionHypothesis(fields.candidates[0].hypothesis), wantHash, `card ${index}`);
        const memory = path.join(await tempDir(`native-secret-ask-${index}-${hashed ? "hashed" : "plain"}`), "memory");
        assert.deepEqual(await evaluation(memory, fields, { incidentId: INCIDENT }), { trace: true, action: true });
        const lines = await optionEvalLines(memory);
        for (const row of [lines.traces[0], lines.actions[0]]) assert.equal(row.option_eval.candidates.length, 1);
        for (const leak of [...LEAKS, "Apply", "Describe the topic"]) assert.equal(lines.text.includes(leak), false, `${leak} (card ${index})`);
      }
      const file = path.join(dir, `options-${index}.json`);
      await writeFile(file, JSON.stringify(request), "utf8");
      const cli = await runNode(["src/cli.mjs", "options", "--cluster", "lab", "--config", config, "--option-eval-config", evalFile, "--file", file, "--no-llm", "--memory", path.join(dir, "memory"), "--incident-id", "inc_lab.w4-native"], { env });
      assert.equal(cli.code, 0, cli.stderr);
    }
    const lines = await optionEvalLines(path.join(dir, "memory"));
    assert.deepEqual([lines.traces.length, lines.actions.length], [cards.length, cards.length]);
    for (const [index, row] of [...lines.traces, ...lines.actions].entries()) {
      assert.equal(row.option_eval.option_count, cards[index % cards.length].options.length);
      assert.deepEqual(row.option_eval.candidates.map((item) => item.hypothesis_sha256), [wantHash], "only the topic is a candidate");
    }
    assert.equal(lines.text.split("hypothesis_sha256").length - 1, cards.length * 2);
    for (const leak of [...LEAKS, "Apply", "Describe the topic", DESCRIBE]) assert.equal(lines.text.includes(leak), false, leak);
  } finally {
    await pass.close();
  }
});

test("an argument object and the same object written as JSON or YAML have one verdict: a kind of null, true or false, a text inside a text, a quoted kind with spaces, and an escaped kind beside another", async () => {
  const APPLY = "mcp__kubernetes__resources_apply";
  const SECRET_TEXT = "apiVersion: v1\nkind: Secret\nmetadata:\n  name: db\n";
  const TOPIC_TEXT = "apiVersion: v1\nkind: KafkaTopic\nmetadata:\n  name: orders\n";
  const quoted = (text) => JSON.stringify(text);
  // The three ways one argument may be given: the object, its JSON in a text, and YAML in a text.
  const waysOf = ({ native, yaml }) => [
    { toolName: APPLY, input: native },
    { tool: { name: APPLY, arguments: native } },
    { toolName: APPLY, input: { manifest: JSON.stringify(native) } },
    { toolName: APPLY, input: { manifest: JSON.stringify(native, null, 2) } },
    { toolName: APPLY, input: { manifest: yaml } },
  ];
  const refusedBoth = {
    "a kind of null": { native: { kind: null, name: "orders" }, yaml: "kind: null\nname: orders\n" },
    "a kind of true": { native: { kind: true, name: "orders" }, yaml: "kind: true\nname: orders\n" },
    "a kind of false": { native: { kind: false, name: "orders" }, yaml: "kind: false\nname: orders\n" },
    "a Secret in a text inside the object": { native: { outer: { manifest: SECRET_TEXT } }, yaml: `outer:\n  manifest: ${quoted(SECRET_TEXT)}\n` },
    "a quoted flag in a text inside the object": { native: { outer: { cmd: "kubectl get pods \"--token\" x" } }, yaml: "outer:\n  cmd: 'kubectl get pods \"--token\" x'\n" },
    "a credential key inside a text inside the object": { native: { outer: { body: "{\"apiKey\":\"orders\"}" } }, yaml: "outer:\n  body: '{\"apiKey\":\"orders\"}'\n" },
  };
  for (const [name, forms] of Object.entries(refusedBoth)) {
    for (const [index, option] of waysOf(forms).entries()) assert.equal(describeOption(option), null, `${name} (way ${index})`);
  }
  const keptBoth = {
    "a quoted kind with spaces": { native: { kind: " Pod ", name: "orders" }, yaml: "kind: \" Pod \"\nname: orders\n" },
    "a kind with a line break after it": { native: { kind: "Pod\n", name: "orders" }, yaml: "kind: \"Pod\\n\"\nname: orders\n" },
    "a topic in a text inside the object": { native: { outer: { manifest: TOPIC_TEXT } }, yaml: `outer:\n  manifest: ${quoted(TOPIC_TEXT)}\n` },
  };
  for (const [name, forms] of Object.entries(keptBoth)) {
    for (const [index, option] of waysOf(forms).entries()) assert.equal(describeOption(option)?.hypothesis, `tool ${APPLY}`, `${name} (way ${index})`);
  }

  // The rule for a kind: null, true and false are no kinds, in any case. The manifest screen asks the same rule.
  for (const kind of ["null", "NULL", "Null", "true", "TRUE", "false", "FALSE", " null "]) assert.equal(isForbiddenKind(kind), true, kind);
  for (const kind of ["Nullable", "trueish", "KafkaTopic", " Pod "]) assert.equal(isForbiddenKind(kind), false, kind);
  for (const word of ["null", "true", "false", "NULL"]) assert.equal(manifestIsClean(`apiVersion: v1\nkind: ${word}\nmetadata:\n  name: orders\n`), false, word);
  assert.equal(manifestIsClean(TOPIC_TEXT), true);

  // Texts that are JSON only JSON reads (a key given twice), and escapes in a key and a word.
  const nest = (levels, inner) => {
    let text = JSON.stringify(inner);
    for (let level = 0; level < levels; level += 1) text = JSON.stringify({ inner: text });
    return text;
  };
  const refusedTexts = {
    "a spaced kind after a key given twice": "{\"a\":1,\"a\":2,\" kind \":\" secret \"}",
    "a Secret in a text after a key given twice": "{\"a\":1,\"a\":2,\"manifest\":\"apiVersion: v1\\nkind: Secret\"}",
    "a credential key after a key given twice": "{\"a\":1,\"a\":2,\"outer\":{\"apiKey\":\"orders\"}}",
    "a quoted flag in a text after a key given twice": "{\"a\":1,\"a\":2,\"cmd\":\"kubectl get pods '--token' x\"}",
    "an escaped kind beside another kind": "{\"k\\u0069nd\":\"S\\x65cret\",\"kind\":\"KafkaTopic\"}",
    "an escaped Secret in single quotes": "{'k\\x69nd': 'S\\u0065cret', 'kind': 'KafkaTopic'}",
    "JSON in a text, six deep": nest(6, { kind: "KafkaTopic", name: "orders" }),
    "JSON in a text, four deep": nest(4, { kind: "KafkaTopic", name: "orders" }),
    // Read by neither YAML nor JSON: the kind stands behind a quote, in a text inside it.
    "a Secret in a text in single quotes, a key given twice": "{'a':1,'a':2,'m':'kind: Secret'}",
    "a Secret in a text, a key given twice and a comma too many": "{\"a\":1,\"a\":2,\"m\":\"kind: Secret\",}",
    "a manifest of a Secret in a text, a comma too many": "{\"a\":1,\"a\":2,\"manifest\":\"apiVersion: v1\\nkind: Secret\",}",
    // Refused though harmless, as the object { auth: "plain" } is: a key that names a credential by a part of it.
    "a YAML key that names a credential by a part": "auth: plain\nname: orders\n",
    "a Secret in JSON in a text, three deep": nest(3, { kind: "Secret", name: "db" }),
  };
  for (const [name, manifest] of Object.entries(refusedTexts)) assert.equal(describeOption({ toolName: APPLY, input: { manifest } }), null, name);
  const keptTexts = {
    "JSON in a text, three deep": nest(3, { kind: "KafkaTopic", name: "orders" }),
    "a key given twice and nothing else": "{\"a\":1,\"a\":2,\"kind\":\"KafkaTopic\"}",
    "a topic in a text that nothing reads": "{\"a\":1,\"a\":2,\"m\":\"kind: KafkaTopic\",}",
    "a kind that ends a text inside JSON": JSON.stringify({ manifest: "apiVersion: v1\nkind: KafkaTopic" }),
    "a kind that is part of another key": "sub-kind: Secret\nname: orders\n",
    "a single-quoted kind with spaces": "{ ' kind ': ' Pod ', name: orders }",
  };
  for (const [name, manifest] of Object.entries(keptTexts)) assert.equal(describeOption({ toolName: APPLY, input: { manifest } })?.hypothesis, `tool ${APPLY}`, name);
  assert.equal(describeOption({ toolName: APPLY, input: { auth: "plain", name: "orders" } }), null, "the object with that key is refused too");

  const refused = [...Object.values(refusedBoth).flatMap(waysOf), ...Object.values(refusedTexts).map((manifest) => ({ toolName: APPLY, input: { manifest } }))];
  const kept = [...Object.values(keptBoth).flatMap(waysOf), ...Object.values(keptTexts).map((manifest) => ({ toolName: APPLY, input: { manifest } }))];
  for (const hashed of [false, true]) {
    const mode = hashed ? "hashed" : "plain text";
    const fieldsOf = (options) => optionEvalFields({ entries: options.map((option) => ({ label: PROSE, selectable: true, option, score: liveScore(80) })), operator: "shown", hashCandidates: hashed });
    const rowsOf = async (label, options, check) => {
      const dir = path.join(await tempDir(`${label}-${hashed ? "hashed" : "plain"}`), "memory");
      let rows = 0;
      for (let from = 0; from < options.length; from += MAX_ASK_OPTIONS, rows += 1) {
        const some = options.slice(from, from + MAX_ASK_OPTIONS);
        const fields = fieldsOf(some);
        assert.equal(fields.option_count, some.length, mode);
        check(fields);
        assert.deepEqual(await evaluation(dir, fields, { when: `2026-12-08T10:${String(rows).padStart(2, "0")}:00Z`, incidentId: INCIDENT }), { trace: true, action: true });
      }
      const lines = await optionEvalLines(dir);
      assert.deepEqual([lines.traces.length, lines.actions.length], [rows, rows], mode);
      return lines;
    };
    const refusedLines = await rowsOf("one-verdict-refused", refused, (fields) => assert.equal(Object.hasOwn(fields, "candidates"), false, mode));
    for (const row of [...refusedLines.traces, ...refusedLines.actions]) assert.equal(Object.hasOwn(row.option_eval, "candidates"), false, mode);
    for (const leak of ["candidates", "hypothesis", "Secret", "token", "apiKey", "orders", "\"db\"", APPLY]) assert.equal(refusedLines.text.includes(leak), false, `${leak} (${mode})`);
    const keptLines = await rowsOf("one-verdict-kept", kept, (fields) => assert.equal(fields.candidates.length, fields.option_count, mode));
    assert.equal([...keptLines.traces, ...keptLines.actions].reduce((sum, row) => sum + row.option_eval.candidates.length, 0), kept.length * 2, mode);
    // One refused beside one kept: the kept one is the only candidate.
    const [first] = kept;
    const besideLines = await rowsOf("one-verdict-beside", refused.flatMap((option, index) => (index % (MAX_ASK_OPTIONS - 1) === 0 ? [first, option] : [option])), (fields) => assert.equal(fields.candidates.length, 1, mode));
    for (const row of [...besideLines.traces, ...besideLines.actions]) assert.equal(row.option_eval.candidates.length, 1, mode);
    for (const leak of ["Secret", "token", "apiKey", "\"db\""]) assert.equal(besideLines.text.includes(leak), false, `${leak} (${mode})`);
  }
});

test("a quoted kind is decoded before it is judged: a Pod written with escapes keeps the candidate its object has, and a Secret written with escapes leaves none", async () => {
  const APPLY = "mcp__kubernetes__resources_apply";
  const asText = (manifest) => ({ toolName: APPLY, input: { manifest } });
  const native = { toolName: APPLY, input: { manifest: { apiVersion: "v1", kind: "Pod", metadata: { name: "orders" } } } };
  // Each of these is the Pod above, or a part of it, with a letter of the key or of the word written as an escape.
  const pods = {
    "an escaped word in JSON": "{\"apiVersion\":\"v1\",\"kind\":\"P\\u006fd\",\"metadata\":{\"name\":\"orders\"}}",
    "an escaped key and word in JSON": "{\"k\\u0069nd\":\"P\\u006fd\",\"metadata\":{\"name\":\"orders\"}}",
    "an escaped word in YAML": "apiVersion: v1\n\"kind\": \"P\\x6fd\"\nmetadata:\n  name: orders\n",
    "an escaped word after a key given twice": "{\"a\":1,\"a\":2,\"kind\":\"P\\u006fd\"}",
    "an escaped word with spaces and a line break": "{\"kind\":\" P\\u006fd\\n\",\"name\":\"orders\"}",
    "an escaped word in JSON in a text": JSON.stringify({ inner: "{\"kind\":\"P\\u006fd\"}" }),
    "two escaped kinds on one line": "{\"items\":[{\"kind\":\"P\\u006fd\"},{\"k\\u0069nd\":\"KafkaT\\u006fpic\"}]}",
    "an escaped word in a manifest inside JSON": "{\"manifest\":\"kind: P\\u006fd\"}",
    "an escaped word in a manifest inside JSON, a key given twice": "{\"a\":1,\"a\":2,\"m\":\"kind: P\\u006fd\"}",
    "a quoted escaped word in a line nothing reads": "a line with \"kind\": \"P\\u006fd\" [",
    "a Pod in JSON in JSON in a text nothing reads": `{"a":1,"a":2,"m":${JSON.stringify(JSON.stringify({ m: "{\"kind\":\"Pod\"}" }))},}`,
  };
  const secrets = {
    "an escaped Secret in JSON": "{\"apiVersion\":\"v1\",\"kind\":\"S\\u0065cret\",\"metadata\":{\"name\":\"db\"}}",
    "an escaped key and Secret before a Pod": "{\"k\\u0069nd\":\"S\\x65cret\",\"kind\":\"Pod\"}",
    "an escaped key and Secret after a Pod": "{\"kind\":\"Pod\",\"k\\u0069nd\":\"S\\u0065cret\"}",
    "an escaped Secret in YAML": "apiVersion: v1\n\"kind\": \"S\\x65cret\"\nmetadata:\n  name: db\n",
    "an escaped Secret after a key given twice": "{\"a\":1,\"a\":2,\"kind\":\"S\\u0065cret\"}",
    "an escaped Secret after an escaped Pod on one line": "{\"items\":[{\"kind\":\"P\\u006fd\"},{\"kind\":\"S\\u0065cret\"}]}",
    "an escaped Secret in a line nothing reads": "a line with \"kind\": \"S\\u0065cret\" [",
    "an escaped Secret behind an apostrophe": "the broker's \"kind\": \"S\\u0065cret\" [",
    "an escaped Secret in a quoted text nothing reads": "a \"kind: S\\u0065cret\" [",
    "an escaped Secret in single quotes, a key given twice": "{'a':1,'a':2,'kind':'S\\u0065cret'}",
    "an escaped Secret behind escaped quotes": "{\"a\":1,\"a\":2,\"m\":\"\\\"kind\\\": \\\"S\\u0065cret\\\"\",}",
    // A quoted word that cannot be decoded could be anything.
    "an escape that is not one": "{\"a\":1,\"a\":2,\"kind\":\"P\\qd\"}",
    "a quote that is never closed": "{\"a\":1,\"a\":2,\"kind\":\"Pod}",
    "a word glued to what follows it": "{\"a\":1,\"a\":2,\"kind\":\"Pod\"x}",
    // An escaped Secret in a manifest inside a text: in JSON, behind a YAML key that only looks like a quote, in a
    // YAML list, and in JSON in JSON in a text nothing reads.
    "an escaped Secret in a manifest inside JSON": "{\"manifest\":\"kind: S\\u0065cret\"}",
    "a quoted escaped Secret in a manifest inside JSON": "{\"manifest\":\"kind: \\\"S\\u0065cret\\\"\"}",
    "an escaped Secret in a manifest inside JSON, a key given twice": "{\"a\":1,\"a\":2,\"m\":\"kind: S\\u0065cret\"}",
    "an escaped Secret in a manifest inside YAML": "manifest: \"kind: S\\x65cret\"\nname: db\n",
    "an escaped Secret in an item of a YAML list": "- a \"kind: S\\u0065cret\" [",
    "a Secret in JSON in JSON in a text nothing reads": `{"a":1,"a":2,"m":${JSON.stringify(JSON.stringify({ m: "{\"kind\":\"Secret\"}" }))},}`,
    // Refused though harmless. An escape in a word that is not quoted is decoded only where the text is JSON.
    "an escaped Pod with no quotes of its own": "a \"kind: P\\u006fd\" [",
    "an escaped Pod in a manifest inside YAML": "manifest: \"kind: P\\x6fd\"\nname: orders\n",
    "an escaped Pod in single quotes": "{'a':1,'a':2,'kind':'P\\u006fd'}",
    "a Pod behind escaped quotes in a text nothing reads": "{\"a\":1,\"a\":2,\"m\":\"\\\"kind\\\": \\\"Pod\\\"\",}",
  };
  for (const [name, manifest] of Object.entries(pods)) assert.equal(describeOption(asText(manifest))?.hypothesis, `tool ${APPLY}`, name);
  for (const [name, manifest] of Object.entries(secrets)) assert.equal(describeOption(asText(manifest)), null, name);
  assert.equal(describeOption(native).hypothesis, `tool ${APPLY}`);
  // The same texts as the whole argument and as a tool object.
  for (const [name, manifest] of Object.entries(pods)) assert.notEqual(describeOption({ tool: { name: APPLY, arguments: { resources: [manifest] } } }), null, name);
  for (const [name, manifest] of Object.entries(secrets)) assert.equal(describeOption({ tool: { name: APPLY, arguments: { resources: [manifest] } } }), null, name);

  for (const hashed of [false, true]) {
    const mode = hashed ? "hashed" : "plain text";
    const fieldsOf = (options) => optionEvalFields({ entries: options.map((option) => ({ label: PROSE, selectable: true, option, score: liveScore(80) })), operator: "shown", hashCandidates: hashed });
    const [want] = fieldsOf([native]).candidates;
    assert.equal(typeof (hashed ? want.hypothesis_sha256 : want.hypothesis), "string", mode);
    const sameAs = (item) => (hashed ? item.hypothesis_sha256 === want.hypothesis_sha256 && item.verb === want.verb : item.hypothesis === want.hypothesis && item.verb === want.verb);
    // Each escaped Pod alone in its row: one candidate, the one the object has.
    const keptDir = path.join(await tempDir(`decoded-kind-kept-${hashed ? "hashed" : "plain"}`), "memory");
    for (const [index, manifest] of Object.values(pods).entries()) {
      const fields = fieldsOf([asText(manifest)]);
      assert.deepEqual([fields.option_count, fields.candidates.length, sameAs(fields.candidates[0])], [1, 1, true], `${Object.keys(pods)[index]} (${mode})`);
      assert.deepEqual(await evaluation(keptDir, fields, { when: `2026-12-08T10:${String(index).padStart(2, "0")}:00Z`, incidentId: INCIDENT }), { trace: true, action: true });
    }
    const keptLines = await optionEvalLines(keptDir);
    assert.deepEqual([keptLines.traces.length, keptLines.actions.length], [Object.keys(pods).length, Object.keys(pods).length], mode);
    for (const row of [...keptLines.traces, ...keptLines.actions]) assert.deepEqual([row.option_eval.candidates.length, sameAs(row.option_eval.candidates[0])], [1, true], mode);
    assert.equal(keptLines.text.includes("hypothesis_sha256"), hashed, mode);
    for (const leak of ["u006f", "x6f", "orders", "manifest"]) assert.equal(keptLines.text.includes(leak), false, `${leak} (${mode})`);

    // The escaped Secrets: no candidate alone, and none beside the object, which keeps its own.
    const refusedDir = path.join(await tempDir(`decoded-kind-refused-${hashed ? "hashed" : "plain"}`), "memory");
    const besideDir = path.join(await tempDir(`decoded-kind-beside-${hashed ? "hashed" : "plain"}`), "memory");
    const dirty = Object.values(secrets).map(asText);
    let rows = 0;
    for (let from = 0; from < dirty.length; from += MAX_ASK_OPTIONS - 1, rows += 1) {
      const some = dirty.slice(from, from + MAX_ASK_OPTIONS - 1);
      const when = `2026-12-08T11:${String(rows).padStart(2, "0")}:00Z`;
      const alone = fieldsOf(some);
      assert.deepEqual([alone.option_count, Object.hasOwn(alone, "candidates")], [some.length, false], mode);
      assert.deepEqual(await evaluation(refusedDir, alone, { when, incidentId: INCIDENT }), { trace: true, action: true });
      const beside = fieldsOf([some[0], native, ...some.slice(1)]);
      assert.deepEqual([beside.option_count, beside.candidates], [some.length + 1, [want]], mode);
      assert.deepEqual(await evaluation(besideDir, beside, { when, incidentId: INCIDENT }), { trace: true, action: true });
    }
    const refusedLines = await optionEvalLines(refusedDir);
    assert.deepEqual([refusedLines.traces.length, refusedLines.actions.length], [rows, rows], mode);
    for (const row of [...refusedLines.traces, ...refusedLines.actions]) assert.equal(Object.hasOwn(row.option_eval, "candidates"), false, mode);
    for (const leak of ["candidates", "hypothesis", "u0065", "x65", "cret", "\"db\"", APPLY]) assert.equal(refusedLines.text.includes(leak), false, `${leak} (${mode})`);
    const besideLines = await optionEvalLines(besideDir);
    assert.deepEqual([besideLines.traces.length, besideLines.actions.length], [rows, rows], mode);
    for (const row of [...besideLines.traces, ...besideLines.actions]) assert.deepEqual(row.option_eval.candidates, [want], mode);
    for (const leak of ["u0065", "x65", "cret", "\"db\""]) assert.equal(besideLines.text.includes(leak), false, `${leak} (${mode})`);
  }
});

test("a key given twice in JSON hides nothing: every key and string of the text is judged before the last value replaces the first, and two clean values keep the candidate", async () => {
  const APPLY = "mcp__kubernetes__resources_apply";
  const asText = (manifest) => ({ toolName: APPLY, input: { manifest } });
  const native = { toolName: APPLY, input: { manifest: { apiVersion: "v1", kind: "Pod", metadata: { name: "orders" } } } };
  // JSON.parse keeps the last value of a key given twice, and YAML does not read such a text at all.
  const kept = {
    "an escaped Pod after a key given twice": "{\"a\":1,\"a\":2,\"kind\":\"P\\u006fd\"}",
    "two manifests under one key, both allowed": "{\"manifest\":\"kind: P\\u006fd\",\"manifest\":\"kind: KafkaTopic\"}",
    "two objects under one key, both allowed": "{\"a\":{\"kind\":\"Pod\"},\"a\":{\"kind\":\"KafkaTopic\"}}",
    "two commands under one key, both clean": "{\"cmd\":\"kubectl get pods -n kafka\",\"cmd\":\"kubectl get pods\"}",
  };
  const refused = {
    "an escaped Secret in the first of two values": "{\"manifest\":\"kind: S\\u0065cret\",\"manifest\":\"kind: Pod\"}",
    "an escaped Secret manifest in the first of two values":
      "{\"manifest\":\"apiVersion: v1\\nkind: S\\u0065cret\\nmetadata:\\n  name: db\\n\",\"manifest\":\"apiVersion: v1\\nkind: Pod\\nmetadata:\\n  name: orders\\n\"}",
    "a Secret object in the first of two values": "{\"a\":{\"kind\":\"Secret\"},\"a\":{\"kind\":\"Pod\"}}",
    "a list for a kind in the first of two values": "{\"a\":{\"kind\":[\"Secret\"]},\"a\":{\"kind\":\"Pod\"}}",
    "a quoted credential flag in the first of two values": "{\"cmd\":\"kubectl get pods \\\"--token\\\" x\",\"cmd\":\"kubectl get pods\"}",
    // The same, with the escape where the search of the text cannot follow it.
    "an escaped credential flag in the first of two values": "{\"cmd\":\"kubectl get pods --t\\u006fken x\",\"cmd\":\"kubectl get pods\"}",
    "an escaped Secret in the first of three values": "{\"m\":\"kind: S\\u0065cret\",\"m\":\"kind: Pod\",\"m\":\"kind: Pod\"}",
    "an escaped Secret in the second of three values": "{\"m\":\"kind: Pod\",\"m\":\"kind: S\\u0065cret\",\"m\":\"kind: Pod\"}",
    "an escaped Secret in a value given twice, in a list": "[{\"m\":\"kind: S\\u0065cret\",\"m\":\"kind: Pod\"}]",
    "an escaped Secret in JSON in the first of two values": `{"m":${JSON.stringify("{\"kind\":\"S\\u0065cret\"}")},"m":"kind: Pod"}`,
    "a kind that is no word, replaced by a Pod": "{\"k\\u0069nd\":null,\"kind\":\"Pod\"}",
    "an escaped credential key, replaced by a plain one": "{\"a\":{\"p\\u0061ssword\":\"x\"},\"a\":{\"name\":\"orders\"}}",
    // A kind on another line than its key, where the search of the text line by line does not join them.
    "a Secret on the line after its key, replaced by a Pod": "{\"kind\"\n:\n\"Secret\",\"kind\":\"Pod\"}",
    "an escaped Secret on the line after its key, replaced by a Pod": "{\"kind\"\n:\n\"S\\u0065cret\",\"kind\":\"Pod\"}",
    "a list on the line after a kind key, replaced by a Pod": "{\"kind\"\n:\n[\"Secret\"],\"kind\":\"Pod\"}",
    "null on the line after a kind key, replaced by a Pod": "{\"kind\"\n:\nnull,\"kind\":\"Pod\"}",
    // A credential in two strings: the scrubber is given all the strings together, as it is for a list that is an object.
    "a bearer credential in two strings of a value given twice": "{\"a\":[\"Bearer\",\"abcdefghijklmnopqrstuvwxyz012345\"],\"a\":1}",
    "a bearer credential in two strings of a list": "[\"Bearer\",\"abcdefghijklmnopqrstuvwxyz012345\"]",
  };
  kept["a Pod on the line after its key, given twice"] = "{\"kind\"\n:\n\"Pod\",\"kind\":\"Pod\"}";
  kept["a list of plain words"] = "[\"the bearer\",\"of this note is here\"]";
  // Arrays inside arrays are read as deep as an argument object is: 17 deep is kept and 18 is not.
  const nested = (deep) => `${"[".repeat(deep)}"x"${"]".repeat(deep)}`;
  kept["arrays 17 deep"] = nested(17);
  refused["arrays 18 deep"] = nested(18);
  assert.equal(describeOption({ toolName: APPLY, input: { manifest: ["Bearer", "abcdefghijklmnopqrstuvwxyz012345"] } }), null);
  for (const [name, manifest] of Object.entries(kept)) assert.equal(describeOption(asText(manifest))?.hypothesis, `tool ${APPLY}`, name);
  for (const [name, manifest] of Object.entries(refused)) assert.equal(describeOption(asText(manifest)), null, name);
  assert.equal(describeOption(native).hypothesis, `tool ${APPLY}`);
  for (const [name, manifest] of Object.entries(kept)) assert.notEqual(describeOption({ tool: { name: APPLY, arguments: { resources: [manifest] } } }), null, name);
  for (const [name, manifest] of Object.entries(refused)) assert.equal(describeOption({ tool: { name: APPLY, arguments: { resources: [manifest] } } }), null, name);

  for (const hashed of [false, true]) {
    const mode = hashed ? "hashed" : "plain text";
    const fieldsOf = (options) => optionEvalFields({ entries: options.map((option) => ({ label: PROSE, selectable: true, option, score: liveScore(80) })), operator: "shown", hashCandidates: hashed });
    const [want] = fieldsOf([native]).candidates;
    assert.equal(typeof (hashed ? want.hypothesis_sha256 : want.hypothesis), "string", mode);
    const sameAs = (item) => (hashed ? item.hypothesis_sha256 === want.hypothesis_sha256 && item.verb === want.verb : item.hypothesis === want.hypothesis && item.verb === want.verb);
    const keptDir = path.join(await tempDir(`twice-kept-${hashed ? "hashed" : "plain"}`), "memory");
    for (const [index, manifest] of Object.values(kept).entries()) {
      const fields = fieldsOf([asText(manifest)]);
      assert.deepEqual([fields.option_count, fields.candidates.length, sameAs(fields.candidates[0])], [1, 1, true], `${Object.keys(kept)[index]} (${mode})`);
      assert.deepEqual(await evaluation(keptDir, fields, { when: `2026-12-09T10:${String(index).padStart(2, "0")}:00Z`, incidentId: INCIDENT }), { trace: true, action: true });
    }
    const keptLines = await optionEvalLines(keptDir);
    assert.deepEqual([keptLines.traces.length, keptLines.actions.length], [Object.keys(kept).length, Object.keys(kept).length], mode);
    for (const row of [...keptLines.traces, ...keptLines.actions]) assert.deepEqual([row.option_eval.candidates.length, sameAs(row.option_eval.candidates[0])], [1, true], mode);
    assert.equal(keptLines.text.includes("hypothesis_sha256"), hashed, mode);
    for (const leak of ["u006f", "KafkaTopic", "manifest", "get pods"]) assert.equal(keptLines.text.includes(leak), false, `${leak} (${mode})`);

    const refusedDir = path.join(await tempDir(`twice-refused-${hashed ? "hashed" : "plain"}`), "memory");
    const besideDir = path.join(await tempDir(`twice-beside-${hashed ? "hashed" : "plain"}`), "memory");
    const dirty = Object.values(refused).map(asText);
    let rows = 0;
    for (let from = 0; from < dirty.length; from += MAX_ASK_OPTIONS - 1, rows += 1) {
      const some = dirty.slice(from, from + MAX_ASK_OPTIONS - 1);
      const when = `2026-12-09T11:${String(rows).padStart(2, "0")}:00Z`;
      const alone = fieldsOf(some);
      assert.deepEqual([alone.option_count, Object.hasOwn(alone, "candidates")], [some.length, false], mode);
      assert.deepEqual(await evaluation(refusedDir, alone, { when, incidentId: INCIDENT }), { trace: true, action: true });
      const beside = fieldsOf([some[0], native, ...some.slice(1)]);
      assert.deepEqual([beside.option_count, beside.candidates], [some.length + 1, [want]], mode);
      assert.deepEqual(await evaluation(besideDir, beside, { when, incidentId: INCIDENT }), { trace: true, action: true });
    }
    const refusedLines = await optionEvalLines(refusedDir);
    assert.deepEqual([refusedLines.traces.length, refusedLines.actions.length], [rows, rows], mode);
    for (const row of [...refusedLines.traces, ...refusedLines.actions]) assert.equal(Object.hasOwn(row.option_eval, "candidates"), false, mode);
    for (const leak of ["candidates", "hypothesis", "u0065", "u006f", "cret", "token", "\"db\"", "get pods", "Bearer", "abcdefghijklmnop", APPLY]) assert.equal(refusedLines.text.includes(leak), false, `${leak} (${mode})`);
    const besideLines = await optionEvalLines(besideDir);
    assert.deepEqual([besideLines.traces.length, besideLines.actions.length], [rows, rows], mode);
    for (const row of [...besideLines.traces, ...besideLines.actions]) assert.deepEqual(row.option_eval.candidates, [want], mode);
    for (const leak of ["u0065", "cret", "token", "\"db\"", "get pods", "Bearer", "abcdefghijklmnop"]) assert.equal(besideLines.text.includes(leak), false, `${leak} (${mode})`);
  }
});

test("an option holds 20,000 nodes at most, and a number, a boolean, a null and a key are each one: a long flat list is refused as an object, as JSON, as YAML and in the first value of a key given twice", async () => {
  const APPLY = "mcp__kubernetes__resources_apply";
  const asText = (manifest) => ({ toolName: APPLY, input: { manifest } });
  const list = (count, value) => JSON.stringify(new Array(count).fill(value));
  const native = { toolName: APPLY, input: { manifest: { apiVersion: "v1", kind: "Pod", metadata: { name: "orders" } } } };
  const keys = (count) => Object.fromEntries(Array.from({ length: count }, (_, index) => [`k${index}`, 0]));
  // Each of these is 20,000 nodes exactly, but for the short one that shows how a number may be written.
  const kept = {
    "JSON: a list and 19,999 numbers": asText(list(19999, 0)),
    "JSON: a list and 19,999 booleans": asText(list(19999, true)),
    "JSON: a list and 19,999 nulls": asText(list(19999, null)),
    "JSON: a list and 19,999 strings": asText(list(19999, "x")),
    "JSON: numbers written every way": asText("[-1.5e+3,0,1E2 , true,\tfalse,\nnull]"),
    "JSON: an object, a key twice, a list, 19,995 numbers and one more": asText(`{"a":${list(19995, 0)},"a":1}`),
    "JSON: an object, 9,998 keys and their numbers, and a key with a list of one": asText(JSON.stringify({ ...keys(9998), last: [0] })),
    "YAML: a list and 19,999 numbers": asText("- 0\n".repeat(19999)),
    "an object: the option, two keys, the tool, a list and 19,995 numbers": { toolName: APPLY, input: new Array(19995).fill(0) },
    "an object: the option, two keys, the tool, a list and 19,995 strings": { toolName: APPLY, input: new Array(19995).fill("x") },
  };
  // And each of these is one more, or many more.
  const refused = {
    "JSON: 20,000 numbers": asText(list(20000, 0)),
    "JSON: 20,000 booleans": asText(list(20000, true)),
    "JSON: 20,000 nulls": asText(list(20000, null)),
    "JSON: 20,000 strings": asText(list(20000, "x")),
    "JSON: 19,996 numbers in the first value of a key given twice": asText(`{"a":${list(19996, 0)},"a":1}`),
    "JSON: 20,000 numbers in the first value of a key given twice": asText(`{"a":${list(20000, 0)},"a":1}`),
    "JSON: 60,000 numbers in the first value of a key given twice": asText(`{"a":${list(60000, 0)},"a":1}`),
    "JSON: 10,000 keys and their numbers": asText(JSON.stringify(keys(10000))),
    "YAML: 20,000 numbers": asText("- 0\n".repeat(20000)),
    "YAML: 10,000 keys and their numbers": asText(Array.from({ length: 10000 }, (_, index) => `k${index}: 0\n`).join("")),
    "an object: 19,996 numbers": { toolName: APPLY, input: new Array(19996).fill(0) },
    "an object: 20,000 numbers": { toolName: APPLY, input: new Array(20000).fill(0) },
    "an object: 19,996 booleans": { toolName: APPLY, input: new Array(19996).fill(false) },
    "an object: 19,996 nulls": { toolName: APPLY, input: new Array(19996).fill(null) },
    "an object: 19,996 values that are not there": { toolName: APPLY, input: new Array(19996).fill(undefined) },
    "an object: 10,000 keys and their numbers": { toolName: APPLY, input: keys(10000) },
    // An item that was never set is sent as null, and is counted as one.
    "an object: a list of 19,996 items that were never set": { toolName: APPLY, input: new Array(19996) },
    "an object: a list of four thousand million items that were never set": { toolName: APPLY, input: new Array(4000000000) },
  };
  kept["an object: a list of 19,995 items that were never set"] = { toolName: APPLY, input: new Array(19995) };
  // A list has items and nothing else: a property of it that is not the index of an item is not sent, and is refused.
  refused["an object: a list at the 19,995 limit with an own named property"] = { toolName: APPLY, input: Object.assign(new Array(19995), { extra: 1 }) };
  refused["an object: a sparse list with an own named property"] = { toolName: APPLY, input: Object.assign(new Array(19994), { extra: 1 }) };
  refused["an object: a short list with an own named property"] = { toolName: APPLY, input: Object.assign(["orders"], { extra: "ok" }) };
  refused["an object: a short list with a negative index name"] = { toolName: APPLY, input: Object.assign(["orders"], { "-1": "x" }) };
  refused["an object: a short list with a zero-padded index name"] = { toolName: APPLY, input: Object.assign(["orders"], { "01": "x" }) };
  refused["an object: a short list with a named property, deeper in"] = { toolName: APPLY, input: { resources: [Object.assign(["orders"], { extra: "ok" })] } };
  kept["an object: a short list of plain items"] = { toolName: APPLY, input: ["orders", 1, null, ["x"]] };
  for (const [name, option] of Object.entries(kept)) assert.equal(describeOption(option)?.hypothesis, `tool ${APPLY}`, name);
  for (const [name, option] of Object.entries(refused)) assert.equal(describeOption(option), null, name);
  // Depth is counted as before: 17 arrays deep is read, 18 is not.
  const nested = (deep) => `${"[".repeat(deep)}"x"${"]".repeat(deep)}`;
  assert.notEqual(describeOption(asText(nested(17))), null);
  assert.equal(describeOption(asText(nested(18))), null);

  for (const hashed of [false, true]) {
    const mode = hashed ? "hashed" : "plain text";
    const fieldsOf = (options) => optionEvalFields({ entries: options.map((option) => ({ label: PROSE, selectable: true, option, score: liveScore(80) })), operator: "shown", hashCandidates: hashed });
    const [want] = fieldsOf([native]).candidates;
    const sameAs = (item) => (hashed ? item.hypothesis_sha256 === want.hypothesis_sha256 && item.verb === want.verb : item.hypothesis === want.hypothesis && item.verb === want.verb);
    const keptDir = path.join(await tempDir(`nodes-kept-${hashed ? "hashed" : "plain"}`), "memory");
    for (const [index, option] of Object.values(kept).entries()) {
      const fields = fieldsOf([option]);
      assert.deepEqual([fields.option_count, fields.candidates.length, sameAs(fields.candidates[0])], [1, 1, true], `${Object.keys(kept)[index]} (${mode})`);
      assert.deepEqual(await evaluation(keptDir, fields, { when: `2026-12-10T10:${String(index).padStart(2, "0")}:00Z`, incidentId: INCIDENT }), { trace: true, action: true });
    }
    const keptLines = await optionEvalLines(keptDir);
    assert.deepEqual([keptLines.traces.length, keptLines.actions.length], [Object.keys(kept).length, Object.keys(kept).length], mode);
    for (const row of [...keptLines.traces, ...keptLines.actions]) assert.deepEqual([row.option_eval.candidates.length, sameAs(row.option_eval.candidates[0])], [1, true], mode);
    assert.equal(keptLines.text.includes("hypothesis_sha256"), hashed, mode);
    for (const leak of ["0,0,0", "manifest", "k9997"]) assert.equal(keptLines.text.includes(leak), false, `${leak} (${mode})`);

    const refusedDir = path.join(await tempDir(`nodes-refused-${hashed ? "hashed" : "plain"}`), "memory");
    const besideDir = path.join(await tempDir(`nodes-beside-${hashed ? "hashed" : "plain"}`), "memory");
    const dirty = Object.values(refused);
    let rows = 0;
    for (let from = 0; from < dirty.length; from += MAX_ASK_OPTIONS - 1, rows += 1) {
      const some = dirty.slice(from, from + MAX_ASK_OPTIONS - 1);
      const when = `2026-12-10T11:${String(rows).padStart(2, "0")}:00Z`;
      const alone = fieldsOf(some);
      assert.deepEqual([alone.option_count, Object.hasOwn(alone, "candidates")], [some.length, false], mode);
      assert.deepEqual(await evaluation(refusedDir, alone, { when, incidentId: INCIDENT }), { trace: true, action: true });
      const beside = fieldsOf([some[0], native, ...some.slice(1)]);
      assert.deepEqual([beside.option_count, beside.candidates], [some.length + 1, [want]], mode);
      assert.deepEqual(await evaluation(besideDir, beside, { when, incidentId: INCIDENT }), { trace: true, action: true });
    }
    const refusedLines = await optionEvalLines(refusedDir);
    assert.deepEqual([refusedLines.traces.length, refusedLines.actions.length], [rows, rows], mode);
    for (const row of [...refusedLines.traces, ...refusedLines.actions]) assert.equal(Object.hasOwn(row.option_eval, "candidates"), false, mode);
    for (const leak of ["candidates", "hypothesis", "0,0,0", "k9999", APPLY]) assert.equal(refusedLines.text.includes(leak), false, `${leak} (${mode})`);
    const besideLines = await optionEvalLines(besideDir);
    assert.deepEqual([besideLines.traces.length, besideLines.actions.length], [rows, rows], mode);
    for (const row of [...besideLines.traces, ...besideLines.actions]) assert.deepEqual(row.option_eval.candidates, [want], mode);
    for (const leak of ["0,0,0", "k9999"]) assert.equal(besideLines.text.includes(leak), false, `${leak} (${mode})`);
  }
});

// ---- Round 17: what a shell expands, the flags of curl and mysql, escaped quotes, the kind of a target, and a command about a Secret

const R17_TOOL = "mcp__kafka__describe_topic";
const R17_APPLY = "mcp__kubernetes__resources_apply";
// A shell would make a credential flag of each of these, or the tool reads a password from them.
const R17_EXPANSIONS = {
  "a variable inside the flag": `${QUOTED_READ} --tok\${E}en ${QUOTED_VALUE}`,
  "a character that is not seen inside curl": `cu\u200brl -u admin:${QUOTED_VALUE} https://example.com/health`,
  "a character that is not seen before the flag": `${QUOTED_READ} \u200b--token ${QUOTED_VALUE}`,
  "a command inside the flag": `${QUOTED_READ} --tok$(true)en ${QUOTED_VALUE}`,
  "a backtick inside the flag": `${QUOTED_READ} --tok\`true\`en ${QUOTED_VALUE}`,
  "a question mark in the flag": `${QUOTED_READ} --toke? ${QUOTED_VALUE}`,
  "a star in the flag": `${QUOTED_READ} --tok* ${QUOTED_VALUE}`,
  "a bracket in the flag": `${QUOTED_READ} --toke[n] ${QUOTED_VALUE}`,
  "IFS for the spaces": `kubectl\${IFS}--token\${IFS}${QUOTED_VALUE}`,
  "a variable inside the flag, in a wrapper": `sh -c "kubectl get pods --tok\${E}en ${QUOTED_VALUE}"`,
  "braces in the flag": `${QUOTED_READ} --tok{en,en}=${QUOTED_VALUE}`,
  "a command that prints a letter of the flag": `${QUOTED_READ} --tok$(echo e)n ${QUOTED_VALUE}`,
  "a command that prints the flag": `${QUOTED_READ} --$(echo token) ${QUOTED_VALUE}`,
  "a variable inside the kind": "kubectl get se${E}cret db-pass",
  "a character that is not seen inside the flag": `${QUOTED_READ} --tok\u200ben ${QUOTED_VALUE}`,
  "a soft hyphen inside the flag": `${QUOTED_READ} --pass\u00adword ${QUOTED_VALUE}`,
};
const R17_TOOL_FLAGS = {
  "curl -u": `curl -u admin:${QUOTED_VALUE} https://example.com/health`,
  "curl -u glued to its value": `curl -uadmin:${QUOTED_VALUE} https://example.com/health`,
  "curl -u in a group of short flags": `curl -su admin:${QUOTED_VALUE} https://example.com/health`,
  "curl -U": `curl -U proxy:${QUOTED_VALUE} https://example.com/health`,
  "curl with a quoted -u": `curl '-u' admin:${QUOTED_VALUE} https://example.com/health`,
  "curl --user": `curl --user admin:${QUOTED_VALUE} https://example.com/health`,
  "curl --user=": `curl --user=admin:${QUOTED_VALUE} https://example.com/health`,
  "curl --proxy-user": `curl --proxy-user admin:${QUOTED_VALUE} https://example.com/health`,
  "curl --netrc-file": "curl --netrc-file /tmp/madeup https://example.com/health",
  "curl written with quotes": `c'u'rl -u admin:${QUOTED_VALUE} https://example.com/health`,
  "curl in a wrapper": `sh -c 'curl -u admin:${QUOTED_VALUE} https://example.com/health'`,
  "mysql -p glued to its value": `mysql -p${QUOTED_VALUE}`,
  "mysql -p": `mysql -p ${QUOTED_VALUE}`,
  "mysql -p with no value": "mysql -uroot -p",
  "mysql with a quoted -p": `mysql '-p'${QUOTED_VALUE}`,
  "mysql written with a backslash": `my\\sql -p${QUOTED_VALUE}`,
  "mariadb -p": `mariadb -p${QUOTED_VALUE}`,
  "mysqldump -p": `mysqldump -p${QUOTED_VALUE} orders`,
  "mysqladmin -p": `mysqladmin -p${QUOTED_VALUE} status`,
  "helm --set auth.pass=": `helm upgrade x y --set auth.pass=${QUOTED_VALUE}`,
  "helm --set-string db_pwd=": `helm upgrade x y --set-string db_pwd=${QUOTED_VALUE}`,
  "pass= alone": `mytool pass=${QUOTED_VALUE}`,
  "kubectl written with quotes, --tokens": `ku'b'ectl get pods --tokens ${QUOTED_VALUE}`,
};
const R17_SECRET_COMMANDS = {
  "get secret": "kubectl -n kafka get secret db-pass -o yaml",
  "delete secret/": "kubectl delete secret/db-pass",
  "get secrets.v1": "kubectl get secrets.v1 db-pass",
  "get secrets": "kubectl get secrets",
  "get pods,secrets": "kubectl get pods,secrets",
  "get pod/a secret/": "kubectl get pod/a secret/db-pass",
  "oc get secret": "oc get secret db-pass",
  "get secret in a wrapper": "sh -c \"kubectl get secret db-pass\"",
  "get secret behind sudo": "sudo kubectl get secret db-pass",
  "get secret after another command": "kubectl get pods; kubectl get secret db-pass",
  "get secret after a flag": "kubectl get -n kafka secret db-pass",
  "get Secret": "kubectl get Secret db-pass",
  "create secret": "kubectl create secret generic db-pass",
  "describe secrets": "kubectl describe secrets -A",
  "get a quoted secret": "kubectl get 'secret' db-pass",
  "kubectl by its path": "/usr/local/bin/kubectl get secret db-pass",
  // A flag that is not known may take the next word or not: the command is read both ways.
  "get secret after -v 6": "kubectl get -v 6 secret db-pass",
  "get secret, -v 6 before the verb": "kubectl -v 6 get secret db-pass",
  "get secret after -L app": "kubectl get -L app secret db-pass",
  "get secret after --": "kubectl get -- secret db-pass",
  "get --raw with a path to a Secret": "kubectl get --raw /api/v1/namespaces/kafka/secrets/db-pass",
  "get --raw= with a path to the Secrets": "kubectl get --raw=/api/v1/secrets?limit=5",
  "get a kind in braces": "kubectl get {secrets,} db-pass",
  "get a kind in braces before a slash": "kubectl get {secret,pod}/db-pass",
  "get all,secret": "kubectl get all,secret",
  "patch secret": "kubectl patch secret db-pass -p x",
  // Round 18: flags that take a value beside flags that take none, known or not. Each unknown flag is read both ways.
  "-v 6 -A -n kafka": "kubectl -v 6 -A -n kafka get secret db-pass",
  "-A -v 6": "kubectl -A -v 6 get secret db-pass",
  "-L app -w after the verb": "kubectl get -L app -w secret db-pass",
  "-nkafka -v6 -A": "kubectl -nkafka -v6 -A get secret db-pass",
  "an unknown flag with a value, then one with none": "kubectl --unknown-val 6 --unknown-bool get secret db-pass",
  "an unknown flag with no value, then one with a value": "kubectl --unknown-bool --unknown-val 6 get secret db-pass",
  "two unknown flags after the verb": "kubectl get --unknown-val foo --unknown-bool secret db-pass",
  "four unknown flags, two with a value": "kubectl --u1 a --u2 --u3 b --u4 get secrets.v1 db-pass",
  "an unknown short flag": "kubectl get -Z x secret db-pass",
  "a group of short flags that ends in one with a value": "kubectl get -An kafka secret db-pass",
  "a verb after --": "kubectl -- get secret db-pass",
  "a kind with a character that is not seen": "kubectl -n kafka get Sec\u200bret db-pass",
  "a --raw path with a character that is not seen": "kubectl get --raw /api/v1/sec\u200brets",
  // A "--" that a flag takes as its value ends nothing: the flags after it still count.
  "-- as the value of -n": "kubectl -n -- get -A secrets",
  "-- as the value of -L, then -n kafka": "kubectl get -L -- -n kafka secret db-pass",
  "-- as the value of -L, then -A": "kubectl get -L -- -A secrets",
  "-- after an unknown flag": "kubectl get --unknown -- secret db-pass",
  // A character that is not seen, anywhere in the command.
  "a character that is not seen before a flag": "kubectl \u200b-n kafka get secret db-pass",
  "a character that is not seen inside the tool": "kube\u200bctl get secret db-pass",
  "a word that is only a character that is not seen": "kubectl get \u200b secret db-pass",
};
const R18_MANY_FLAGS = `kubectl ${Array.from({ length: 60 }, (_, index) => `--u${index}`).join(" ")} get secret db-pass`;
const R18_MANY_VALUES = `kubectl ${Array.from({ length: 60 }, (_, index) => `--u${index} v${index}`).join(" ")} get secret db-pass`;
const R18_INVISIBLE_KINDS = ["Secret\u200b", "\u200bSecret", "Sec\u200bret", "Secret\u00ad", "Secret\u2060", "Secret\u200d", "Secret\ufeff", "Pod\u200b", "Pod\ufeff", "\ufeffPod"];
// None of these holds a credential or is about a Secret.
const R17_KEPT_COMMANDS = {
  "curl with other short flags": "curl -sS https://example.com/health",
  "curl -I": "curl -I https://example.com/health",
  "curl -fsSL": "curl -fsSL https://example.com/health",
  "mysql -P is a port": "mysql -h 127.0.0.1 -P 3306 -e 'SHOW STATUS'",
  "helm --set bypass": "helm upgrade x y --set bypass=true",
  "helm --set compass": "helm upgrade x y --set compass=1",
  "a glob in the value of a flag": "kubectl -n kafka get pods --selector=app=kafka*",
  "a pod called secret": "kubectl -n kafka get pod secret",
  "the logs of a pod called secret": "kubectl -n kafka logs secret",
  "a SecretStore": "kubectl -n kafka get secretstore vault",
  "an ExternalSecret": "kubectl -n kafka get externalsecret db-sync",
  "a label that says secret": "kubectl -n kafka get pods -l app=secret",
  "curl -XPUT: the U belongs to -X": "curl -XPUT https://example.com/health",
  "mysql -uapp: the user, and no -p": "mysql -uapp -h db",
  "a namespace called secret": "kubectl -n secret get pods",
  "a pod called secret after -w": "kubectl -n kafka get pod -w secret",
  "the logs of a pod called secret, followed": "kubectl -n kafka logs -f secret",
  "a command run in a pod": "kubectl -n kafka exec broker-0 -- cat /var/run/secrets/x",
  "a KafkaTopic called secret": "kubectl -n kafka get kafkatopic secret",
  "a pod called secret after -v 6 -A": "kubectl -v 6 -A -n kafka get pod secret",
  "a pod called secret after -nkafka -oyaml": "kubectl -nkafka -oyaml get pod secret",
  "a pod after two unknown flags": "kubectl --unknown-val 6 --unknown-bool -n kafka get pod lab-broker-0",
  "a pod called secret after -w, before the kind": "kubectl -n kafka get -w pod secret",
  "a command run in a pod called secret": "kubectl -n kafka exec -it secret -- ls /etc/secret",
  "the logs of a pod called secret, and a word after --": "kubectl -n kafka logs secret -- secret",
  "a command about pods, run in a pod": "kubectl -n kafka exec broker-0 -- kubectl get pods",
  "a path that starts with secret, in a command run in a pod": "kubectl -n kafka exec broker-0 -- ls secret/db-pass",
};
const R17_ESCAPED_SECRETS = [
  "\\\"kind\\\": \\\"Secret\\\"",
  "{\\\"kind\\\": \\\"Secret\\\"}",
  "foo {\\\"kind\\\":\\\"Secret\\\"} bar",
  "(\\\"kind\\\": \\\"Secret\\\")",
  "\\'kind\\': \\'Secret\\'",
  "note {\\\\\\\"kind\\\\\\\":\\\\\\\"Secret\\\\\\\"}",
  "x \\\"kind\\\": \\\"Secret\\\" y",
  "prefix \\\"kind\\\":\\\"Secret\\\"",
  "say \\\"kind\\\" : \\\"Secret\\\" please",
];
const R17_ESCAPED_PODS = ["\\\"kind\\\": \\\"Pod\\\"", "{\"manifest\":\"{\\\"kind\\\":\\\"P\\\\u006fd\\\"}\"}"];
const R17_SECRET_KINDS = ["Secret", "secret", " Secret ", "SECRET", "Secrets", "SecretList", "v1/Secret", "core/v1/Secret", "core.Secret", "v1.Secret", "secrets.v1", "Secret.v1.", "secrets.v1.core", "Secrets/x", "secret/", "/", "."];
const R17_OTHER_KINDS = ["Pod", "KafkaTopic", "SecretStore", "secretstores.external-secrets.io", "SealedSecret", "ExternalSecret"];
const R17_LEAKS = [QUOTED_VALUE, "madeup", "token", "curl", "mysql", "mariadb", "auth.pass", "db_pwd", "db-pass", "IFS", "ecret", "example.com", "Bearer", "abcdefghijklmnop", "\u200b", "\u00ad", "\\u200b", "unknown-val", "--u1"];

test("what a shell would expand, a globbed flag, the password flags of curl and mysql and a pass= assignment leave no candidate, and what only looks like them keeps one", () => {
  const dirty = { ...R17_EXPANSIONS, ...R17_TOOL_FLAGS };
  const shapesOf = (text) => [
    { command: text },
    { hypothesis: text },
    { command: QUOTED_READ, hypothesis: text },
    { toolName: R17_TOOL, input: { topic: "orders", note: text } },
    { tool: { name: R17_TOOL, arguments: { topic: "orders", filters: [{ expr: text }] } } },
  ];
  for (const [name, text] of Object.entries(dirty)) {
    for (const [index, option] of shapesOf(text).entries()) assert.equal(describeOption(option), null, `${name} (shape ${index})`);
  }
  for (const [name, text] of Object.entries(R17_KEPT_COMMANDS)) {
    for (const [index, option] of shapesOf(text).entries()) assert.notEqual(describeOption(option), null, `${name} (shape ${index})`);
  }
  // A command as a list of words: the list is what the tool is given.
  for (const command of [["curl", "-u", `admin:${QUOTED_VALUE}`, "https://example.com/health"], ["curl", "--user", "admin"], ["mysql", "-p", QUOTED_VALUE], ["mysql", "-uroot", "-p"], ["helm", "upgrade", "x", "y", "--set", `auth.pass=${QUOTED_VALUE}`], ["kubectl", "get", "pods", "--toke?", QUOTED_VALUE]]) {
    assert.equal(describeOption({ command }), null, command.join(" "));
  }
  for (const command of [["curl", "-sS", "https://example.com/health"], ["mysql", "-h", "127.0.0.1", "-P", "3306"], ["kubectl", "get", "pods", "--user", "admin"]]) assert.notEqual(describeOption({ command }), null, command.join(" "));
  // A command is strict about what a shell expands, with or without a credential in it.
  for (const command of ["kubectl get pods -n $NS", "kubectl get pods -n ${NS}", "kubectl get pods -n $(cat ns)", "kubectl get pods -n `cat ns`", "kubectl get pods $1", "kubectl get pods $@"]) assert.equal(describeOption({ command }), null, command);
  // A sentence may hold a backtick and a price. It may not hold a variable or a command to run.
  for (const hypothesis of ["run `kubectl -n kafka get pods` and look at the restarts", "the larger disk costs $5 more a month"]) assert.notEqual(describeOption({ hypothesis }), null, hypothesis);
  for (const hypothesis of ["look at the pods in $NS", "look at the pods in ${NS}", "look at the pods in $(cat ns)"]) assert.equal(describeOption({ hypothesis }), null, hypothesis);
  // --user names a kubeconfig user beside kubectl, and a password only beside curl.
  assert.notEqual(describeOption({ command: "kubectl -n kafka get pods --user admin" }), null);
  // Refused though harmless: a key or a word that begins with pass or pwd and is given a value.
  for (const command of ["mytool run passed=3", "mytool run passthrough=true"]) assert.equal(describeOption({ command }), null, command);
  for (const hypothesis of ["first pass: check the consumer lag", "the canary passed: restart the broker"]) assert.equal(describeOption({ hypothesis }), null, hypothesis);
  // And a kubectl command read the other way a flag that is not known may be read: here it would take the kind.
  assert.equal(describeOption({ command: "kubectl -n kafka get --unknown-flag pod secret" }), null);
});

test("a kubectl or oc command about a Secret leaves no candidate, however the kind is written, and a pod called secret, a SecretStore and an ExternalSecret keep theirs", () => {
  const shapesOf = (text) => [
    { command: text },
    { hypothesis: text },
    { command: QUOTED_READ, hypothesis: text },
    { toolName: R17_TOOL, input: { topic: "orders", note: text } },
  ];
  for (const [name, text] of Object.entries(R17_SECRET_COMMANDS)) {
    for (const [index, option] of shapesOf(text).entries()) assert.equal(describeOption(option), null, `${name} (shape ${index})`);
  }
  for (const command of [["kubectl", "get", "secret", "db-pass"], ["kubectl", "-n", "kafka", "delete", "secret/db-pass"], ["oc", "get", "pods,secrets"], ["sudo", "kubectl", "get", "secrets"]]) assert.equal(describeOption({ command }), null, command.join(" "));
  assert.notEqual(describeOption({ command: ["kubectl", "-n", "kafka", "get", "pod", "secret"] }), null);
  // Sixty flags that are not known, each read both ways: the readings are followed together, so this takes no time.
  const started = performance.now();
  for (const text of [R18_MANY_FLAGS, R18_MANY_VALUES]) {
    for (const [index, option] of shapesOf(text).entries()) assert.equal(describeOption(option), null, `sixty unknown flags (shape ${index})`);
    assert.equal(describeOption({ command: text.split(" ") }), null);
    assert.notEqual(describeOption({ command: text.replace("get secret db-pass", "get pod lab-broker-0") }), null);
  }
  assert.equal(performance.now() - started < 2000, true, "sixty unknown flags are read in linear time");
  // In a sentence, with backticks around the command or an apostrophe before it.
  for (const hypothesis of ["run `kubectl -n kafka get secret db-pass` and read it", "the broker's kubectl get secret db-pass says more"]) assert.equal(describeOption({ hypothesis }), null, hypothesis);
  // The value of a flag is not the kind: -n secret is a namespace, and -l app=secret a label.
  for (const command of ["kubectl -n secret get pods", "kubectl get pods -n secret", "kubectl -n kafka get pods -l app=secret", "kubectl -n kafka exec secret -- ls", "kubectl drain secret", "kubectl auth can-i get secrets", "helm get secret x"]) {
    assert.notEqual(describeOption({ command }), null, command);
  }

  // The kind of a target, on every kind of option and however the key is written.
  const hosts = {
    command: { command: QUOTED_READ },
    hypothesis: { hypothesis: "restart the broker pod and watch the consumer lag" },
    tool: { toolName: R17_TOOL, input: { topic: "orders" } },
    manifest: { manifest: TOPIC_B },
  };
  for (const [host, option] of Object.entries(hosts)) {
    assert.notEqual(describeOption(option), null, host);
    for (const key of ["kind", "Kind", " kind "]) {
      for (const kind of [...R17_SECRET_KINDS, ...R18_INVISIBLE_KINDS, "Pod\n", "Pod\u0000", "a b", "1x", "Pod.", ".Pod", "apps//v1", "k".repeat(129)]) {
        assert.equal(describeOption({ ...option, target: { [key]: kind, resource: "db" } }), null, `${host}, ${key}, ${JSON.stringify(kind)}`);
      }
      for (const kind of [" Pod ", "k".repeat(120)]) assert.notEqual(describeOption({ ...option, target: { [key]: kind } }), null, `${host}, ${key}, ${kind.length}`);
      for (const kind of ["", "   "]) assert.notEqual(describeOption({ ...option, target: { [key]: kind } }), null, `${host}, ${key}, an empty kind`);
      for (const kind of [1, true, ["Pod"], { name: "Pod" }]) assert.equal(describeOption({ ...option, target: { [key]: kind } }), null, `${host}, ${key}, ${JSON.stringify(kind)}`);
    }
  }
  for (const [host, option] of Object.entries(hosts)) {
    if (host === "manifest") continue;
    for (const key of ["kind", "Kind", " kind "]) {
      for (const kind of R17_OTHER_KINDS) assert.notEqual(describeOption({ ...option, target: { [key]: kind, resource: "db" } }), null, `${host}, ${key}, ${kind}`);
    }
  }
  // A manifest says its own kind, so a target beside it only has to say no Secret.
  assert.notEqual(describeOption({ manifest: TOPIC_B, target: { kind: "KafkaTopic" } }), null);
});

test("a Secret behind escaped quotes in a tool text that YAML reads leaves no candidate, and a Pod written the same way keeps one", () => {
  const asText = (manifest) => ({ toolName: R17_APPLY, input: { manifest } });
  for (const text of R17_ESCAPED_SECRETS) {
    assert.equal(describeOption(asText(text)), null, text);
    assert.equal(describeOption({ tool: { name: R17_APPLY, arguments: { resources: [text] } } }), null, text);
    assert.equal(describeOption({ toolName: R17_TOOL, input: { topic: "orders", note: text } }), null, text);
  }
  for (const text of R17_ESCAPED_PODS) {
    assert.equal(describeOption(asText(text))?.hypothesis, `tool ${R17_APPLY}`, text);
    assert.notEqual(describeOption({ tool: { name: R17_APPLY, arguments: { resources: [text] } } }), null, text);
  }
  // YAML reads the first of these as one plain scalar: the fallback is what refuses it.
  assert.notEqual(parseStrictYamlDocs(R17_ESCAPED_SECRETS[0]), null);
});

test("the Round 17 refusals write no candidate and no hash, in plain text, as hashes and through the options command, and the controls write one each", async () => {
  const asNote = (text) => ({ toolName: R17_TOOL, input: { topic: "orders", note: text } });
  const asManifest = (text) => ({ toolName: R17_APPLY, input: { manifest: text } });
  const dirtyTexts = [...Object.values(R17_EXPANSIONS), ...Object.values(R17_TOOL_FLAGS), ...Object.values(R17_SECRET_COMMANDS)];
  const dirty = [
    ...dirtyTexts.flatMap((text) => [{ command: text }, { hypothesis: text }, asNote(text)]),
    ...R17_ESCAPED_SECRETS.map(asManifest),
    ...[R18_MANY_FLAGS, R18_MANY_VALUES].map((command) => ({ command })),
    ...[...R17_SECRET_KINDS, ...R18_INVISIBLE_KINDS].flatMap((kind) => [{ command: QUOTED_READ, target: { kind, resource: "db" } }, { hypothesis: "restart the broker pod", target: { Kind: kind } }, { toolName: R17_TOOL, input: { topic: "orders" }, target: { " kind ": kind } }, { manifest: TOPIC_B, target: { kind } }]),
  ];
  const kept = [
    ...Object.values(R17_KEPT_COMMANDS).map((command) => ({ command })),
    ...R17_ESCAPED_PODS.map(asManifest),
    ...R17_OTHER_KINDS.flatMap((kind) => [{ command: QUOTED_READ, target: { kind, resource: "db" } }, { toolName: R17_TOOL, input: { topic: "orders" }, target: { Kind: kind } }]),
  ];
  // A bearer credential cut into two words of a list: the scrubber reads the words together, and so does the line.
  const splitBearer = { command: ["curl", "Bearer", "abcdefghijklmnopqrstuvwxyz012345"] };
  const cleanList = { command: ["curl", "-sS", "https://example.com/health"] };
  assert.equal(describeOption(splitBearer), null);
  assert.notEqual(describeOption(cleanList), null);
  assert.equal(optionEvalFields({ entries: [splitBearer, cleanList].map((option) => ({ selectable: true, option, score: liveScore(80) })), operator: "shown" }).candidates.length, 1);
  dirty.push(splitBearer, { command: ["curl", "-H", "Authorization:", "Bearer", "abcdefghijklmnopqrstuvwxyz012345"] });
  kept.push(cleanList);
  const refusedHashes = hashesOfRefused([...dirtyTexts, splitBearer.command.join(" ")]);
  for (const hashed of [false, true]) {
    const mode = hashed ? "hashed" : "plain text";
    const fieldsOf = (options) => optionEvalFields({ entries: options.map((option) => ({ label: PROSE, selectable: true, option, score: liveScore(80) })), operator: "shown", hashCandidates: hashed });
    const alone = path.join(await tempDir(`r17-alone-${hashed ? "hashed" : "plain"}`), "memory");
    let rows = 0;
    for (let from = 0; from < dirty.length; from += MAX_ASK_OPTIONS, rows += 1) {
      const some = dirty.slice(from, from + MAX_ASK_OPTIONS);
      const fields = fieldsOf(some);
      assert.deepEqual([fields.option_count, Object.hasOwn(fields, "candidates")], [some.length, false], `${mode}, from ${from}`);
      assert.deepEqual(await evaluation(alone, fields, { when: `2026-12-11T10:${String(Math.floor(rows / 60)).padStart(2, "0")}:${String(rows % 60).padStart(2, "0")}Z`, incidentId: INCIDENT }), { trace: true, action: true });
    }
    const afterAlone = await optionEvalLines(alone);
    assert.deepEqual([afterAlone.traces.length, afterAlone.actions.length], [rows, rows], mode);
    for (const row of [...afterAlone.traces, ...afterAlone.actions]) assert.equal(Object.hasOwn(row.option_eval, "candidates"), false, mode);
    for (const leak of [...R17_LEAKS, ...refusedHashes, "candidates", "hypothesis", "kubectl", "orders", R17_TOOL, R17_APPLY]) assert.equal(afterAlone.text.includes(leak), false, `${leak} (${mode})`);

    const keptDir = path.join(await tempDir(`r17-kept-${hashed ? "hashed" : "plain"}`), "memory");
    for (const [index, option] of kept.entries()) {
      const fields = fieldsOf([option]);
      assert.deepEqual([fields.option_count, fields.candidates?.length], [1, 1], `${JSON.stringify(option)} (${mode})`);
      assert.equal(typeof (hashed ? fields.candidates[0].hypothesis_sha256 : fields.candidates[0].hypothesis), "string", mode);
      assert.deepEqual(await evaluation(keptDir, fields, { when: `2026-12-11T11:${String(index).padStart(2, "0")}:00Z`, incidentId: INCIDENT }), { trace: true, action: true });
    }
    const afterKept = await optionEvalLines(keptDir);
    assert.deepEqual([afterKept.traces.length, afterKept.actions.length], [kept.length, kept.length], mode);
    for (const row of [...afterKept.traces, ...afterKept.actions]) assert.equal(row.option_eval.candidates.length, 1, mode);
    assert.equal(afterKept.text.includes("hypothesis_sha256"), hashed, mode);
  }

  // Through the options command, which writes hashes. A refused option is still an option of the row.
  const started = new Date();
  const today = started.toISOString().slice(0, 10);
  const dir = await tempDir("r17-cli");
  const environments = [{ name: "lab", trust: "allow-all", kubeContext: LIVE_CTX, namespace: "kafka", kafka: "lab", ownership: { verifiedAt: today, gitopsManaged: false } }];
  const config = path.join(dir, "clusters.json");
  await writeFile(config, JSON.stringify({ environments }), "utf8");
  const evalFile = path.join(dir, "eval.json");
  await writeFile(evalFile, JSON.stringify({ enabled: true, backend: "deterministic" }), "utf8");
  const pass = await startFixture({ kind: "pass" });
  try {
    const env = { KAFKA_SRE_CONFIG: config, KAFKA_SRE_VERIFIER_URL: pass.url, KAFKA_SRE_VERIFIER_TIMEOUT_MS: "20000", KAFKA_SRE_AUDIT: path.join(dir, "audit") };
    const want = optionEvalFields({ entries: [{ selectable: true, option: { command: QUOTED_READ }, score: liveScore(80) }], operator: "shown", hashCandidates: true }).candidates[0].hypothesis_sha256;
    const plainRead = { label: "The plain read", command: QUOTED_READ };
    const withContext = (text) => text.replace(/^(kubectl|oc) /, `$1 --context ${LIVE_CTX} `);
    const cards = [];
    const cliCommands = [...Object.values(R17_EXPANSIONS), R17_TOOL_FLAGS["curl -u"], R17_TOOL_FLAGS["curl --user"], R17_TOOL_FLAGS["helm --set auth.pass="], R17_TOOL_FLAGS["mysql -p glued to its value"], R17_TOOL_FLAGS["mysql -p"], ...["get secret", "delete secret/", "get secrets.v1", "get secrets", "get pods,secrets", "-v 6 -A -n kafka", "-A -v 6", "-L app -w after the verb", "-nkafka -v6 -A", "an unknown flag with a value, then one with none", "an unknown flag with no value, then one with a value", "two unknown flags after the verb", "four unknown flags, two with a value", "a kind with a character that is not seen"].map((name) => withContext(R17_SECRET_COMMANDS[name]))];
    for (let from = 0; from < cliCommands.length; from += MAX_ASK_OPTIONS - 1) {
      const some = cliCommands.slice(from, from + MAX_ASK_OPTIONS - 1);
      cards.push({ expect: [want], request: { question: "Which read is run?", options: [plainRead, ...some.map((command, index) => ({ label: `Refused ${index + 1}`, command }))] } });
    }
    for (let from = 0; from < R17_ESCAPED_SECRETS.length; from += MAX_ASK_OPTIONS - 1) {
      const some = R17_ESCAPED_SECRETS.slice(from, from + MAX_ASK_OPTIONS - 1);
      cards.push({ expect: [want], request: { question: "Which read is run?", options: [...some.map((text, index) => ({ label: `Tool ${index + 1}`, tool: { name: R17_APPLY, arguments: { manifest: text } } })), plainRead] } });
    }
    // The controls: each is a candidate of its row.
    cliCommands.push(withContext(R18_MANY_FLAGS), R17_EXPANSIONS["a character that is not seen inside the flag"]);
    const keptCommands = ["a pod called secret", "the logs of a pod called secret", "a SecretStore", "an ExternalSecret", "a pod called secret after -v 6 -A"].map((name) => withContext(R17_KEPT_COMMANDS[name]));
    cards.push({ expect: keptCommands.map((command) => optionEvalFields({ entries: [{ selectable: true, option: { command }, score: liveScore(80) }], operator: "shown", hashCandidates: true }).candidates[0].hypothesis_sha256), request: { question: "Which read is run?", options: keptCommands.map((command, index) => ({ label: `Kept ${index + 1}`, command })) } });
    const toolWant = optionEvalFields({ entries: [{ selectable: true, option: { tool: { name: R17_APPLY, arguments: { manifest: R17_ESCAPED_PODS[0] } } }, score: liveScore(80) }], operator: "shown", hashCandidates: true }).candidates[0].hypothesis_sha256;
    cards.push({ expect: [toolWant, toolWant, want], request: { question: "Which read is run?", options: [...R17_ESCAPED_PODS.map((text, index) => ({ label: `Tool ${index + 1}`, tool: { name: R17_APPLY, arguments: { manifest: text } } })), plainRead] } });
    for (const [index, card] of cards.entries()) {
      const file = path.join(dir, `options-${index}.json`);
      await writeFile(file, JSON.stringify(card.request), "utf8");
      const cli = await runNode(["src/cli.mjs", "options", "--cluster", "lab", "--config", config, "--option-eval-config", evalFile, "--file", file, "--no-llm", "--memory", path.join(dir, "memory"), "--incident-id", "inc_lab.w4-r17"], { env });
      assert.equal(cli.code, 0, cli.stderr);
    }
    const lines = await optionEvalLines(path.join(dir, "memory"));
    assert.deepEqual([lines.traces.length, lines.actions.length], [cards.length, cards.length]);
    for (const [index, row] of [...lines.traces, ...lines.actions].entries()) {
      const card = cards[index % cards.length];
      assert.equal(row.option_eval.option_count, card.request.options.length, `card ${index % cards.length}`);
      // The candidates of a row are in the order of their scores, not of the card.
      assert.deepEqual((row.option_eval.candidates ?? []).map((item) => item.hypothesis_sha256).sort(), [...card.expect].sort(), `card ${index % cards.length}`);
    }
    for (const leak of [...R17_LEAKS, ...refusedHashes, "kubectl", "Refused", "The plain read", R17_APPLY]) assert.equal(lines.text.includes(leak), false, leak);
  } finally {
    await pass.close();
  }
});
