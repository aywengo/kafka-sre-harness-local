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
import { canonicalHypothesisKey, canonicalOption, describeOption, hashOptionChange, hashOptionHypothesis, hashOptionKind, hashOptionNamespace, hashOptionTarget, isBareCommand, optionChangeRevision, optionEvalFields, recordOptionEval } from "../src/option-eval-trace.mjs";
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
  const entries = [
    { label: `Delete ${PROSE}`, selectable: true, option: { kind: "command", label: PROSE, command: "  /usr/local/bin/kubectl --context ctx-lab   delete pod lab-broker-0 -n kafka " }, score: score({ solvesPercent: 80, decisionIds: ["DEC-2026-001"], incidentIds: ["inc_lab.w4-01"] }) },
    { label: PROSE, selectable: true, option: { command: ["kubectl", "-n", "kafka", "rollout", "restart", "statefulset/lab-kafka"] }, score: score({ isDiagnostic: false }) },
    { label: PROSE, selectable: true, option: { command: "kubectl logs lab-broker-1 -n kafka --tail 50" }, score: score({ isDiagnostic: true, riskPercent: 0 }) },
    { label: PROSE, selectable: true, option: { command: "./bin/kafka-topics.sh --bootstrap-server lab:9092 --delete --topic orders" }, score: score() },
    { label: PROSE, selectable: true, option: { command: "helm rollback lab-kafka 3 --namespace kafka" }, score: score() },
    { label: PROSE, selectable: true, option: { kind: "gitops-proposal", proposed: manifest, label: PROSE }, score: score() },
    { label: PROSE, selectable: true, option: { manifest, operation: "delete" }, score: score() },
    { label: PROSE, selectable: true, option: { diff: "--- a/topic.yaml\n+++ b/topic.yaml\n@@ -1,6 +1,6 @@\n kind: KafkaTopic\n metadata:\n   name: payments\n spec:\n-  partitions: 3\n+  partitions: 6\n" }, score: score() },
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
    // A GitOps option also holds the fingerprint of its manifest, or of the new file of its diff, and no word of either.
    { hypothesis: "gitops apply KafkaTopic/orders", change_sha256: hashOptionChange(manifest), target: { kind: "KafkaTopic", namespace: "kafka", resource: "orders" }, risk_pct: 45, solves_pct: 35, blocked: false },
    { hypothesis: "gitops delete KafkaTopic/orders", change_sha256: hashOptionChange(manifest), target: { kind: "KafkaTopic", namespace: "kafka", resource: "orders" }, risk_pct: 45, solves_pct: 35, blocked: false },
    { hypothesis: "gitops apply KafkaTopic/payments", change_sha256: hashOptionChange("kind: KafkaTopic\nmetadata:\n  name: payments\nspec:\n  partitions: 6\n"), target: { kind: "KafkaTopic", resource: "payments" }, risk_pct: 45, solves_pct: 35, blocked: false },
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
  assert.equal(changeB, createHash("sha256").update(`ksre:option-change:v1\0${TOPIC_B.trimEnd()}`).digest("hex"), "a prefix of its own, over the manifest with no blank line after it");
  // Line ends, spaces at the end of a line and blank lines around it do not make another change. Anything else does.
  for (const same of [TOPIC_B.replaceAll("\n", "\r\n"), `\n\n${TOPIC_B}\n\n`, TOPIC_B.replace("partitions: 12", "partitions: 12  \t"), TOPIC_B.trimEnd()]) assert.equal(hashOptionChange(same), changeB);
  for (const other of [TOPIC_B.replace("12", "13"), TOPIC_B.replace("  partitions", "   partitions"), TOPIC_B.replace("orders", "Orders"), `${TOPIC_B}  replicas: 3\n`]) assert.notEqual(hashOptionChange(other), changeB);
  for (const none of ["", " \n\t\n", null, undefined, 7, [TOPIC_B], { manifest: TOPIC_B }]) assert.equal(hashOptionChange(none), "");

  // The short name a person writes in an episode: under the 24 characters an episode would refuse as opaque.
  assert.equal(optionChangeRevision(changeB), `rev_${changeB.slice(0, 12)}`);
  assert.match(optionChangeRevision(changeB), /^rev_[0-9a-f]{12}$/);
  for (const none of ["", changeB.toUpperCase(), changeB.slice(1), `${changeB}0`, optionChangeRevision(changeB), null, 7]) assert.equal(optionChangeRevision(none), "");

  // Each way a manifest is handed over gives the same fingerprint, and a diff gives that of its new file.
  for (const option of [{ proposed: TOPIC_B }, { manifest: TOPIC_B }, { manifest_yaml: TOPIC_B }, { diff: TOPIC_B_DIFF }, { diff: TOPIC_B_DIFF.replaceAll("\n", "\r\n") }, { manifest: TOPIC_B, operation: "delete" }]) {
    assert.equal(describeOption(option).changeSha256, changeB, Object.keys(option).join(","));
  }
  assert.equal(describeOption({ proposed: TOPIC_A }).changeSha256, changeA);
  // A caller that names the option itself may hand over a fingerprint it worked out. One that is not a fingerprint is left out.
  assert.equal(describeOption({ hypothesis: "gitops apply KafkaTopic/orders", target: { resource: "orders" }, change_sha256: changeB }).changeSha256, changeB);
  for (const bad of [changeB.toUpperCase(), changeB.slice(1), TOPIC_B, 7]) assert.equal(Object.hasOwn(describeOption({ hypothesis: "gitops apply KafkaTopic/orders", change_sha256: bad }), "changeSha256"), false);
  // A command and a tool call have none.
  for (const option of [{ command: DELETE_0 }, { command: DELETE_0, change_sha256: changeB }, { toolName: "mcp__kafka__delete_pod", input: { pod: "lab-broker-0" } }]) assert.equal(Object.hasOwn(describeOption(option), "changeSha256"), false);
  for (const hashed of [false, true]) {
    assert.equal(scoredChange({ proposed: TOPIC_B }, hashed).change_sha256, changeB);
    assert.equal(scoredChange({ diff: TOPIC_B_DIFF }, hashed).change_sha256, changeB);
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

    const clean = fieldsOf([{ proposed: TOPIC_A }, { proposed: TOPIC_B }, { diff: TOPIC_B_DIFF }, ...Object.values(unsafe)]);
    assert.deepEqual(clean.candidates.map((item) => item.change_sha256), [changeA, changeB, changeB]);
    assert.deepEqual(await evaluation(dir, clean, { when: "2026-12-08T10:05:00Z", incidentId: INCIDENT }), { trace: true, action: true });
    const lines = await optionEvalLines(dir);
    assert.deepEqual([lines.traces.length, lines.actions.length], [2, 2]);
    for (const row of [lines.traces[1], lines.actions[1]]) assert.deepEqual(row.option_eval.candidates.map((item) => item.change_sha256), [changeA, changeB, changeB]);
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

    // 1. One action on one target, and two changes. The diff that leads to B is B.
    const without = ({ change_sha256: _change, ...rest }) => rest;
    assert.deepEqual(without(a), without(b), mode);
    assert.deepEqual([a.change_sha256, b.change_sha256, scoredChange({ diff: TOPIC_B_DIFF }, hashed).change_sha256], [changeA, changeB, changeB], mode);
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
    is({ gitops_refs: [GENERIC] }, [["resolved", "resolved"]], "B and the diff that leads to B", [[b, scoredChange({ diff: TOPIC_B_DIFF }, hashed)]]);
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
