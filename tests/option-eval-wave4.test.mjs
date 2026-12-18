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
  dreamSentences,
  formatDreamResult,
  frameDreamInbox,
  gateDreamItem,
  hindsightOf,
  HIGH_SOLVES_PCT,
  readDreamInbox,
  runDreamConsolidation,
} from "../src/memory-dream.mjs";
import { appendSessionTrace, buildTraceEntry, MAX_LINE_BYTES, OPTION_EVAL_TARGET_KINDS, OPTION_EVAL_VERBS, optionEvalSummary } from "../src/memory-traces.mjs";
import { appendAction, appendDecision, digestOptionCalibration, readDecisions, readDigests, UNTRUSTED_MEMORY_BEGIN, UNTRUSTED_MEMORY_END, writeDigest } from "../src/memory.mjs";
import { canonicalHypothesisKey, canonicalOption, hashOptionHypothesis, hashOptionTarget, optionEvalFields, recordOptionEval } from "../src/option-eval-trace.mjs";
import { createHash } from "node:crypto";
import { readdir } from "node:fs/promises";
import writeGate from "../.pi/extensions/write-gate.js";
import { MAX_ASK_OPTIONS } from "../src/ask-options.mjs";
import { runProposal } from "../src/gitops.mjs";
import { RISK_PROBES } from "../src/option-scorer.mjs";
import { NOW as PROPOSAL_NOW, workspace } from "./gitops-fixture.mjs";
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
    { hypothesis: "gitops apply KafkaTopic/orders", target: { kind: "KafkaTopic", namespace: "kafka", resource: "orders" }, risk_pct: 45, solves_pct: 35, blocked: false },
    { hypothesis: "gitops delete KafkaTopic/orders", target: { kind: "KafkaTopic", namespace: "kafka", resource: "orders" }, risk_pct: 45, solves_pct: 35, blocked: false },
    { hypothesis: "gitops apply KafkaTopic/payments", target: { kind: "KafkaTopic", resource: "payments" }, risk_pct: 45, solves_pct: 35, blocked: false },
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
  // target is quoted whole in ruled_out, and nothing about it conflicts. The summary-only row is unknown.
  assert.deepEqual(jev.outcomes, { matched: 2, unknown: 6, ruledOut: 2, resolved: 0, highSolvesMatched: 1, overconfident: 1, overconfidentRate: 1 });
  assert.deepEqual([jev.evaluations, jev.totalOptions, jev.selectable, jev.blocked], [2, 8, 7, 1]);
  assert.deepEqual(found.totals.outcomes, { matched: 4, unknown: 13, ruledOut: 3, resolved: 1, highSolvesMatched: 3, overconfident: 2, overconfidentRate: 0.6667 });
  assert.deepEqual([found.totals.evaluations, found.totals.totalOptions], [7, 17]);
  assert.deepEqual(found.incidents[INCIDENT], { matched: 4, unknown: 8, ruledOut: 3, resolved: 1, overconfident: 2 });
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
  // A decision both name resolves only for an option that points at a resource of the episode.
  const decided = (resource) => ({ ...mine, actions: [{ ...mine.actions[0], option_eval: summaryOf("jev", [candidate("gitops apply Kafka/lab", resource, 90, { decision_ids: ["DEC-2026-001"] })]) }], incidents: sources.incidents.map((item) => ({ ...item, decision_ids: ["DEC-2026-001"] })) });
  assert.equal(calibrateOptionEvals(decided("lab-broker-0")).backends.jev.outcomes.resolved, 1);
  assert.equal(calibrateOptionEvals(decided("lab-broker-2")).backends.jev.outcomes.matched, 0);
  // Two linked episodes that disagree label nothing.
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
    candidate(refused, "data-lab-broker-0", 95, { blocked: true }),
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
  await episode(dir, { ruled_out: [`${DELETE_0} did not bring the broker back`, `${DELETE_PVC} would have lost the log`] });
  await evaluation(dir, summaryOf("local-logprobs", [
    candidate(DELETE_0, "lab-broker-0", 80),
    { hypothesis: DELETE_PVC, target: { kind: "pvc", namespace: "kafka", resource: "data-lab-broker-0" }, risk_pct: 80, solves_pct: 75, blocked: false },
    // Ruled out at a low score, an inspection, and a refused option: none of them is staged.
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
    await episode(secret, { ruled_out: ["restart-with-flag on lab-broker-0 was tried"] });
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
  assert.deepEqual(fields.candidates, [
    { hypothesis_sha256: hashOptionHypothesis(DELETE_0), verb: "delete", target_sha256: hashOptionTarget("lab-broker-0"), target_kind: "pod", risk_pct: 45, solves_pct: 80, blocked: false, dec_fenced: true, inc_fenced: true, decision_ids: ["DEC-2026-001"] },
    { hypothesis_sha256: hashOptionHypothesis(RESTART), verb: "rollout restart", target_sha256: hashOptionTarget("lab-kafka"), target_kind: "statefulset", ...numbers },
    { hypothesis_sha256: hashOptionHypothesis("kubectl -n kafka logs pod/lab-broker-1 --tail=50"), verb: "logs", target_sha256: hashOptionTarget("lab-broker-1"), target_kind: "pod", risk_pct: 0, solves_pct: 35, blocked: false, is_diagnostic: true },
    { hypothesis_sha256: hashOptionHypothesis(DELETE_PVC), verb: "delete", target_sha256: hashOptionTarget("data-lab-broker-0"), target_kind: "pvc", ...numbers },
    { hypothesis_sha256: hashOptionHypothesis("kafka-topics --delete --topic orders"), verb: "delete", target_sha256: hashOptionTarget("orders"), target_kind: "topic", ...numbers },
    { hypothesis_sha256: hashOptionHypothesis("helm -n kafka rollback lab-kafka 3"), verb: "rollback", target_sha256: hashOptionTarget("lab-kafka"), target_kind: "release", ...numbers },
    { hypothesis_sha256: hashOptionHypothesis("gitops apply KafkaTopic/orders"), verb: "apply", target_sha256: hashOptionTarget("orders"), target_kind: "kafkatopic", ...numbers },
    { hypothesis_sha256: hashOptionHypothesis("tool mcp__kafka__delete_topic"), verb: "tool", target_sha256: hashOptionTarget("orders"), target_kind: "topic", risk_pct: 100, solves_pct: 0, blocked: true },
    { hypothesis_sha256: hashOptionHypothesis("tool mcp__kafka__describe_group"), verb: "tool", target_sha256: hashOptionTarget("billing"), target_kind: "group", ...numbers },
    // A verb and a kind that are not listed are left out. The hashes stay.
    { hypothesis_sha256: hashOptionHypothesis("kubectl -n kafka frobnicate widget/gizmo-1"), target_sha256: hashOptionTarget("gizmo-1"), ...numbers },
    // A long command is hashed whole: its key is not cut to what a plain row could hold.
    { hypothesis_sha256: hashOptionHypothesis(long), verb: "delete", target_sha256: hashOptionTarget("lab-broker-0"), target_kind: "pod", ...numbers },
  ]);
  assert.notEqual(fields.candidates[10].hypothesis_sha256, hashOptionHypothesis("kubectl delete pod/lab-broker-0"));
  const text = JSON.stringify(fields);
  for (const leak of [PROSE, GH_TOKEN, "kubectl", "helm", "kafka-topics", "mcp__", "lab-broker", "lab-kafka", "orders", "billing", "gizmo", "ctx-lab", "/usr/local/bin", "partitions", "KafkaTopic", "namespace", "riskDriver", "solvesDriver", "label", "\"hypothesis\"", "\"target\""]) {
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
    ruled_out: [`We tried ${DELETE_0}, which did not bring the broker back.`, CLAIM_LINE],
    verified_checks: [`\`/usr/local/bin/${RESTART}\` brought every broker back`],
    gitops_refs: ["KafkaTopic/orders"],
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
  // Ruled out: the delete by its hash, the forced delete and the claim by verb and resource. Resolved: the restart
  // by its hash, the topic by its GitOps ref. Unknown: broker-2, the describe, the other topic, the tool call.
  assert.deepEqual(bucket.outcomes, { matched: 5, unknown: 22, ruledOut: 3, resolved: 2, highSolvesMatched: 5, overconfident: 3, overconfidentRate: 0.6 });
  assert.deepEqual(found.incidents, { [INCIDENT]: { matched: 5, unknown: 4, ruledOut: 3, resolved: 2, overconfident: 3 } });

  // What is staged shows the episode's own words: the stretch with the option's hash, or else the line.
  const staged = dreamCandidates(sources).filter((item) => item.kind === "decision-alternatives");
  assert.deepEqual(staged.map((item) => item.payload.alternative), [
    `\`${DELETE_0}\` [${INCIDENT}] was scored Solves 80% by local-logprobs and was later ruled out.`,
    `${CLAIM_LINE} [${INCIDENT}] was scored Solves 75% by local-logprobs and was later ruled out.`,
  ], "the forced delete matched the first line by name only, and that line is already staged");
  assert.deepEqual(staged.map((item) => item.payload.target), [{ kind: "pod", resource: "lab-broker-0" }, { kind: "pvc", resource: "data-lab-broker-0" }]);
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
  await recordIncident(other, { id: INCIDENT, environment: "lab", started_at: "2026-12-08T09:00:00.000Z", resolved_at: "2026-12-08T15:00:00.000Z", root_cause: "A broker lost its disk.", resources: ["Pod/lab-broker-0", "kafka/StatefulSet/lab-kafka"], decision_ids: [fence.id] }, { now: at("2026-12-08T16:00:00Z") });
  const shared = { decisionIds: [fence.id] };
  await evaluation(other, hashedFields([
    [{ command: "kubectl annotate pod pod a=b -n kafka" }, 50, shared],
    [{ command: "kubectl annotate pod lab-broker-0 a=b -n kafka" }, 50, shared],
    [{ command: "kubectl annotate statefulset lab-kafka a=b -n kafka" }, 50, shared],
    [{ command: "kubectl annotate statefulset kafka a=b -n kafka" }, 50, shared],
  ]), { incidentId: INCIDENT });
  await evaluation(other, summaryOf("jev", [
    candidate("annotate-the-thing-named-pod", "pod", 50, { decision_ids: [fence.id] }),
    candidate("annotate-broker-0", "lab-broker-0", 50, { decision_ids: [fence.id] }),
  ]), { when: "2026-12-08T10:30:00Z", incidentId: INCIDENT });
  const named = calibrateOptionEvals(await sourcesOf(other));
  assert.deepEqual([named.backends["local-logprobs"].outcomes.resolved, named.backends["local-logprobs"].outcomes.unknown], [2, 2], "hashed: lab-broker-0 and lab-kafka, not pod and not kafka");
  assert.deepEqual([named.backends.jev.outcomes.resolved, named.backends.jev.outcomes.unknown], [1, 1], "plain text: the same rule");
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
    const allowed = ["hypothesis_sha256", "verb", "target_sha256", "target_kind", "risk_pct", "solves_pct", "blocked", "is_diagnostic", "dec_fenced", "inc_fenced", "decision_ids"];
    for (const item of candidates) {
      assert.match(item.hypothesis_sha256, HEX64);
      assert.deepEqual(Object.keys(item).filter((key) => !allowed.includes(key)), []);
      assert.equal(Object.hasOwn(item, "hypothesis") || Object.hasOwn(item, "target"), false);
    }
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
    assert.deepEqual(item.payload, { decision_id: "", incident_id: LIVE_INCIDENT, alternative, target: { kind: "pod", resource: "lab-broker-0" }, solves_pct: piTool.candidates[0].solves_pct, backend: "local-logprobs" });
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
    assert.deepEqual([inForce[0].environment, inForce[0].scope, inForce[0].alternatives_rejected, inForce[0].links, inForce[0].decision], ["lab", { resource: "lab-broker-0" }, [alternative], [LIVE_INCIDENT], "Grow the volume before deleting a broker pod."]);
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
