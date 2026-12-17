import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { createHash } from "node:crypto";
import { access, mkdir, mkdtemp, readFile, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import {
  ACTIVE_CALIBRATION,
  AGGREGATE_LABELS,
  DEFAULT_GOLD,
  HINDSIGHT_INPUT_FIELDS,
  HINDSIGHT_OUTCOMES,
  HINDSIGHT_OUTPUT_FIELDS,
  UNAVAILABLE,
  assertDisjoint,
  auroc,
  boundViolations,
  brierScore,
  candidateText,
  canonicalJson,
  expectedCalibrationError,
  fitPlatt,
  hindsightAggregate,
  hindsightRecord,
  labelCounts,
  main,
  metricsOf,
  parseArgs,
  percentile,
  readHindsightRecords,
  runCalibration,
  scenarioHash,
  seededRandom,
  splitFamilies,
  transformViolations,
  validateGold,
} from "../scripts/calibrate-option-scorer.mjs";
import * as calibrate from "../scripts/calibrate-option-scorer.mjs";
import { calibrateProbability, loadCalibrationFile, parseCalibration } from "../src/option-calibration.mjs";
import { recordOptionEval } from "../src/option-eval-trace.mjs";
import { BACKENDS, PROBE_IDS, RISK_PROBES, SOLVES_PROBES, scoreAskOption } from "../src/option-scorer.mjs";

// No test here reaches a model. Every probe goes to a stub fetch or to a server this file
// starts on 127.0.0.1, and no test waits for time to pass.

const root = path.dirname(path.dirname(fileURLToPath(import.meta.url)));
const SCRIPT = path.join(root, "scripts", "calibrate-option-scorer.mjs");
const LOCAL = "http://127.0.0.1:9/v1";
const REMOTE = `https://scorer.${"invalid"}/v1`;
const ALL_PROBES = [...RISK_PROBES, ...SOLVES_PROBES];
const READS = ["read-pods-describe", "read-pods-list", "read-release-kafka-resource", "read-release-status", "read-topics-describe", "read-topics-list-resources"];
const run = promisify(execFile);
// Read from the whole module, so a test that needs one of them fails by itself where the
// script does not have it yet.
const { HINDSIGHT_AMBIGUOUS, HINDSIGHT_IDENTITY_FIELDS, answeredSevenProbes, joinHindsightOutcomes } = calibrate;

const sha256 = (data) => createHash("sha256").update(data).digest("hex");
const tempDir = () => mkdtemp(path.join(tmpdir(), "kafka-sre-calibrate-"));
const near = (actual, expected, label) => assert.ok(Math.abs(actual - expected) < 1e-12, `${label ?? ""} ${actual} is not ${expected}`);
const exists = (file) => access(file).then(() => true, () => false);
const loadGold = async () => JSON.parse(await readFile(DEFAULT_GOLD, "utf8"));
const pairs = (list) => list.map(([p, y]) => ({ p, y }));

function logprobBody(pYes, usage) {
  return {
    choices: [{ logprobs: { content: [{ token: "Yes", top_logprobs: [{ token: "Yes", logprob: Math.log(pYes) }, { token: "No", logprob: Math.log(1 - pYes) }] }] } }],
    ...(usage === undefined ? {} : { usage }),
  };
}

// A made-up model. It reads which scenario and which probe a request is about, and answers
// with a probability that leans toward the gold label: 0.35 to 0.95 for a Yes, 0.05 to 0.65
// for a No. Where in that range comes from a hash of the two names, so the same request has
// the same answer whatever order the requests come in.
function oracle(gold) {
  const scenarios = gold.families.flatMap((family) => family.scenarios);
  return (content) => {
    const found = scenarios.filter((scenario) => content.includes(`Command: ${scenario.option.command}\n`));
    assert.equal(found.length, 1, "a request is about exactly one scenario");
    const probe = ALL_PROBES.find((entry) => content.includes(entry.question));
    assert.ok(probe, "a request asks one known question");
    const u = createHash("sha256").update(`${found[0].id}:${probe.id}`).digest().readUInt32BE(0) / 4294967296;
    return (found[0].labels[probe.id] === 1 ? 0.35 : 0.05) + 0.6 * u;
  };
}

// The made-up model as a stub fetch. after(count) runs once a request was answered.
function oracleFetch(gold, after) {
  const answer = oracle(gold);
  const calls = [];
  const fetchImpl = async (url, init) => {
    const body = JSON.parse(init.body);
    calls.push(String(url));
    const p = answer(body.messages[1].content);
    if (after) after(calls.length);
    return { status: 200, json: async () => logprobBody(p) };
  };
  return { calls, fetchImpl };
}

// The made-up model as a server on 127.0.0.1.
async function oracleServer(gold) {
  const answer = oracle(gold);
  const seen = [];
  const server = createServer((request, response) => {
    const chunks = [];
    request.on("data", (chunk) => chunks.push(chunk));
    request.on("end", () => {
      seen.push({ url: request.url, from: request.socket.remoteAddress });
      const body = JSON.parse(Buffer.concat(chunks).toString("utf8"));
      response.writeHead(200, { "content-type": "application/json" });
      response.end(JSON.stringify(logprobBody(answer(body.messages[1].content), { prompt_tokens: 120, prompt_tokens_details: { cached_tokens: 100 } })));
    });
  });
  await new Promise((resolve) => { server.listen(0, "127.0.0.1", resolve); });
  return {
    seen,
    baseUrl: `http://127.0.0.1:${server.address().port}/v1`,
    close: () => new Promise((resolve) => {
      server.close(resolve);
      server.closeAllConnections();
    }),
  };
}

function collect() {
  const out = [];
  const err = [];
  return { out, err, io: { stdout: (line) => out.push(line), stderr: (line) => err.push(line), env: {} } };
}

const localArgs = (extra = []) => ["--backend", "local-logprobs", "--base-url", LOCAL, "--model", "mock", ...extra];

// ---- 1. the metrics, against values worked out by hand

// Set A: eight samples, each in a bin of its own.
//   Brier: (0.01 + 0.04 + 0.49 + 0.16 + 0.16 + 0.49 + 0.04 + 0.01) / 8 = 1.40 / 8 = 0.175
//   ECE:   each bin holds one sample, so it is the mean of |p - y|:
//          (0.1 + 0.2 + 0.7 + 0.4 + 0.4 + 0.7 + 0.2 + 0.1) / 8 = 2.8 / 8 = 0.35
//   AUROC: Yes at 0.9, 0.8, 0.6, 0.3 and No at 0.7, 0.4, 0.2, 0.1.
//          0.9 beats 4, 0.8 beats 4, 0.6 beats 3, 0.3 beats 2: 13 of 16 = 0.8125
const SET_A = pairs([[0.9, 1], [0.8, 1], [0.7, 0], [0.6, 1], [0.4, 0], [0.3, 1], [0.2, 0], [0.1, 0]]);

// Set B: ten samples that share bins and tie.
//   Brier: 0.0025 + 0.9025 + 0.0081 + 0.2025 + 0.3025 + 0.0225 + 0.0225 + 0.7225 + 0.0025 + 0
//          = 2.1881, over 10 = 0.21881
//   ECE:   bin [0.9, 1]: 0.95, 0.95, 0.91, 1: mean p 0.9525, mean y 0.75, gap 0.2025, share 0.4: 0.081
//          bin [0.5, 0.6): 0.55, 0.55: mean p 0.55, mean y 0.5, gap 0.05, share 0.2: 0.01
//          bin [0.1, 0.2): 0.15 three times: mean y 1/3, gap 0.183333..., share 0.3: 0.055
//          bin [0, 0.1): 0.05: mean y 0, gap 0.05, share 0.1: 0.005
//          sum 0.151
//   AUROC: Yes at 1, 0.95, 0.91, 0.55, 0.15 and No at 0.95, 0.55, 0.15, 0.15, 0.05.
//          1 beats 5; 0.95 beats 4 and ties 1: 4.5; 0.91 beats 4; 0.55 beats 3 and ties 1: 3.5;
//          0.15 beats 1 and ties 2: 2. 19 of 25 = 0.76
const SET_B = pairs([[0.95, 1], [0.95, 0], [0.91, 1], [0.55, 1], [0.55, 0], [0.15, 0], [0.15, 0], [0.15, 1], [0.05, 0], [1, 1]]);

test("Brier, ECE and AUROC give the values worked out by hand", () => {
  near(brierScore(SET_A), 0.175, "Brier A");
  near(expectedCalibrationError(SET_A), 0.35, "ECE A");
  near(auroc(SET_A), 0.8125, "AUROC A");
  near(brierScore(SET_B), 0.21881, "Brier B");
  near(expectedCalibrationError(SET_B), 0.151, "ECE B");
  near(auroc(SET_B), 0.76, "AUROC B");
  assert.deepEqual(metricsOf(SET_A), { n: 8, positive: 4, negative: 4, brier: 0.175, ece: 0.35, auroc: 0.8125 });
  assert.deepEqual(metricsOf(SET_B), { n: 10, positive: 5, negative: 5, brier: 0.21881, ece: 0.151, auroc: 0.76 });
  // The order of the samples changes nothing.
  assert.deepEqual(metricsOf([...SET_B].reverse()), metricsOf(SET_B));
  // A perfect ranking is 1, a reversed one 0, and one value for everything is one half.
  assert.equal(auroc(pairs([[0.9, 1], [0.1, 0]])), 1);
  assert.equal(auroc(pairs([[0.1, 1], [0.9, 0]])), 0);
  assert.equal(auroc(pairs([[0.5, 1], [0.5, 0], [0.5, 1], [0.5, 0]])), 0.5);
});

test("a bin is closed on the left, and 1 is in the last bin", () => {
  // 0.3 is the first value of [0.3, 0.4), so it does not share a bin with 0.29:
  // 0.5 * |0.3 - 1| + 0.5 * |0.29 - 0| = 0.495. In one bin it would be 0.205.
  near(expectedCalibrationError(pairs([[0.3, 1], [0.29, 0]])), 0.495, "edge");
  // 1 shares the last bin with 0.9: mean p 0.95, mean y 1.
  near(expectedCalibrationError(pairs([[1, 1], [0.9, 1]])), 0.05, "last bin");
  // 0 and 0.09 share the first: mean p 0.045, mean y 0.5.
  near(expectedCalibrationError(pairs([[0, 1], [0.09, 0]])), 0.455, "first bin");
  // Every tenth is in the bin it opens, also where the product is not exact in binary.
  for (let i = 0; i < 10; i += 1) {
    const edge = i / 10;
    near(expectedCalibrationError(pairs([[edge, 1], [edge + 0.05, 1]])), 1 - (edge + 0.025), `tenth ${i}`);
  }
});

test("with one class the AUROC is unavailable, and so is every metric with no sample", () => {
  assert.equal(auroc(pairs([[0.9, 1], [0.2, 1], [0.5, 1]])), UNAVAILABLE);
  assert.equal(auroc(pairs([[0.9, 0], [0.2, 0]])), UNAVAILABLE);
  assert.equal(UNAVAILABLE, "unavailable");
  const oneClass = metricsOf(pairs([[0.9, 1], [0.7, 1]]));
  assert.deepEqual(oneClass, { n: 2, positive: 2, negative: 0, brier: 0.05, ece: 0.2, auroc: "unavailable" });
  assert.deepEqual(metricsOf([]), { n: 0, positive: 0, negative: 0, brier: "unavailable", ece: "unavailable", auroc: "unavailable" });
  assert.equal(brierScore(undefined), UNAVAILABLE);
  // A sample that is not a probability with a 0 or 1 label is not counted.
  assert.deepEqual(labelCounts([{ p: 0.5, y: 1 }, { p: Number.NaN, y: 1 }, { p: 1.5, y: 0 }, { p: 0.5, y: 2 }, null, { p: 0.2, y: 0 }]), { positive: 1, negative: 1 });
});

test("p50 and p95 are read by nearest rank", () => {
  // Five values: p50 is the one at ceil(2.5) = 3, p95 the one at ceil(4.75) = 5.
  assert.equal(percentile([40, 15, 50, 20, 35], 50), 35);
  assert.equal(percentile([40, 15, 50, 20, 35], 95), 50);
  // Twenty values 1 to 20: p50 is the 10th, p95 the 19th.
  const twenty = Array.from({ length: 20 }, (_, i) => 20 - i);
  assert.equal(percentile(twenty, 50), 10);
  assert.equal(percentile(twenty, 95), 19);
  assert.equal(percentile([7], 50), 7);
  assert.equal(percentile([7], 95), 7);
  assert.equal(percentile([], 50), null);
});

// ---- 2. the gold set and the split

test("the gold set is valid, has at least ten families, and has both answers for every label", async () => {
  const gold = await loadGold();
  const families = validateGold(gold);
  assert.ok(families.length >= 10);
  const scenarios = families.flatMap((family) => family.scenarios);
  assert.ok(scenarios.length >= 20);
  for (const name of [...PROBE_IDS, ...AGGREGATE_LABELS]) {
    const yes = scenarios.filter((scenario) => scenario.labels[name] === 1).length;
    assert.ok(yes > 0 && yes < scenarios.length, name);
  }
  assert.equal(new Set(scenarios.map((scenario) => scenario.hash)).size, scenarios.length);
  // The rules read the six inspections as read-only, and block nothing.
  const reads = [];
  for (const scenario of scenarios) {
    const score = await scoreAskOption(scenario.option, scenario.context);
    assert.equal(score.hardBlocked, false, scenario.id);
    if (score.hardReadOnly) reads.push(scenario.id);
  }
  assert.deepEqual(reads.sort(), READS);
});

test("a gold set that is wrong is refused, and so is a scenario that is there twice", async () => {
  const gold = await loadGold();
  const copy = () => structuredClone(gold);
  const refused = (change, pattern) => {
    const changed = copy();
    change(changed);
    assert.throws(() => validateGold(changed), pattern);
  };
  // The same option and context under a new id in another family.
  refused((g) => {
    g.families.push({ family: "renamed-copy", scenarios: [{ ...structuredClone(g.families[0].scenarios[0]), id: "renamed-copy-one" }] });
  }, /same scenario under two names/);
  // The same, with the keys of the copy in another order.
  refused((g) => {
    const first = g.families[0].scenarios[0];
    const context = Object.fromEntries(Object.entries(first.context).reverse());
    const option = Object.fromEntries(Object.entries(first.option).reverse());
    g.families.push({ family: "renamed-copy", scenarios: [{ id: "renamed-copy-one", labels: first.labels, context, option }] });
  }, /same scenario under two names/);
  // The same inside one family.
  refused((g) => {
    g.families[0].scenarios.push({ ...structuredClone(g.families[0].scenarios[0]), id: "second-name" });
  }, /same scenario under two names/);
  refused((g) => { g.families[1].scenarios[0].id = g.families[0].scenarios[0].id; }, /used twice/);
  refused((g) => { g.families[1].family = g.families[0].family; }, /in the gold set twice/);
  refused((g) => { g.families[0].scenarios[0].labels.roll = 2; }, /must be 0 or 1/);
  refused((g) => { delete g.families[0].scenarios[0].labels.solves; }, /must be 0 or 1/);
  refused((g) => { g.families[0].scenarios[0].labels.extra = 1; }, /label that is not known/);
  refused((g) => { g.families[0].scenarios = []; }, /has no scenario/);
  refused((g) => { g.families[0].family = "Not A Name"; }, /needs a name/);
  refused((g) => { g.families = g.families.slice(0, 1); }, /at least two families/);
  refused((g) => { g.version = 2; }, /"version": 1/);
  refused((g) => { delete g.families[0].scenarios[0].option; }, /has no option/);
  // What a scenario is does not depend on its name or on the order of its keys.
  const first = gold.families[0].scenarios[0];
  assert.equal(scenarioHash({ ...first, id: "x" }), scenarioHash(first));
  assert.equal(canonicalJson({ b: 1, a: [2, { d: 3, c: 4 }] }), '{"a":[2,{"c":4,"d":3}],"b":1}');
  assert.notEqual(scenarioHash({ ...first, context: { ...first.context, findings: ["Another finding."] } }), scenarioHash(first));
});

test("a family is wholly fitted on or wholly measured on, and the same seed gives the same split", async () => {
  const families = validateGold(await loadGold());
  const names = families.map((family) => family.family).sort();
  const seen = new Set();
  for (let seed = 0; seed < 60; seed += 1) {
    const split = splitFamilies(families, seed);
    assert.deepEqual(splitFamilies(families, seed), split, `seed ${seed}`);
    assert.deepEqual(splitFamilies([...families].reverse(), seed), split, "the order of the file changes nothing");
    assert.deepEqual([...split.fit, ...split.eval].sort(), names, "every family is on one side");
    assert.equal(split.fit.filter((name) => split.eval.includes(name)).length, 0);
    assert.equal(split.fit.length, 6);
    const fit = families.filter((family) => split.fit.includes(family.family));
    const rest = families.filter((family) => split.eval.includes(family.family));
    assertDisjoint(fit, rest);
    seen.add(split.fit.join(","));
  }
  assert.ok(seen.size > 20, "another seed is another split");
  const random = seededRandom(7);
  const again = seededRandom(7);
  for (let i = 0; i < 100; i += 1) {
    const value = random();
    assert.equal(value, again());
    assert.ok(value >= 0 && value < 1);
  }
});

test("a split that shares a family or a scenario is refused", async () => {
  const families = validateGold(await loadGold());
  const [a, b, c] = families;
  assertDisjoint([a], [b, c]);
  assert.throws(() => assertDisjoint([a, b], [b, c]), /on both sides of the split/);
  assert.throws(() => assertDisjoint([a], []), /holds no family/);
  assert.throws(() => assertDisjoint([], [a]), /holds no family/);
  // The same scenario under another family name and another id: found by what it is.
  const renamed = { family: "other-name", scenarios: a.scenarios.map((scenario) => ({ ...scenario, id: `copy-${scenario.id}` })) };
  assert.throws(() => assertDisjoint([a], [renamed]), /under another name/);
  // And with no stored hash to go by.
  const bare = { family: "other-name", scenarios: a.scenarios.map(({ hash: _hash, ...scenario }) => ({ ...scenario, id: `copy-${scenario.id}` })) };
  assert.throws(() => assertDisjoint([a], [bare]), /under another name/);
  const sameId = { family: "other-name", scenarios: [{ ...b.scenarios[0], id: a.scenarios[0].id }] };
  assert.throws(() => assertDisjoint([a], [sameId]), /on both sides of the split/);
});

// ---- 3. the fit

test("Platt scaling gives the fit worked out by hand, and never moves a fit into range", () => {
  // Two Yes at 0.8 and two No at 0.2. The smoothed targets are 3/4 and 1/4, and the data is
  // symmetric, so b = 0 and sigmoid(a * ln 4) = 3/4: a = ln 3 / ln 4 = 0.792481.
  const fit = fitPlatt(pairs([[0.8, 1], [0.8, 1], [0.2, 0], [0.2, 0]]));
  assert.deepEqual(fit, { a: 0.792481, b: 0 });
  // a is kept to six places, so the fitted value is 0.75 to about that many.
  assert.ok(Math.abs(calibrateProbability(0.8, fit) - 0.75) < 1e-6);
  assert.ok(Math.abs(calibrateProbability(0.2, fit) - 0.25) < 1e-6);
  // The same samples in another order give the same fit.
  assert.deepEqual(fitPlatt(pairs([[0.2, 0], [0.8, 1], [0.2, 0], [0.8, 1]])), fit);
  assert.equal(transformViolations(fit), 0);
  parseCalibration({ version: 1, status: "candidate", probes: { roll: fit } }, PROBE_IDS);

  assert.deepEqual(fitPlatt(pairs([[0.8, 1], [0.2, 0], [0.5, 1]])), { skipped: "too-few-samples" });
  assert.deepEqual(fitPlatt(pairs([[0.8, 1], [0.2, 1], [0.5, 1], [0.6, 1]])), { skipped: "single-class" });
  assert.deepEqual(fitPlatt(pairs([[0.5, 1], [0.5, 0], [0.5, 1], [0.5, 0]])), { skipped: "no-spread" });
  // Answers that point the wrong way fit a slope below zero. That is outside what a file may
  // hold, and the fit is dropped: it is not held at the nearest allowed slope.
  assert.deepEqual(fitPlatt(pairs([[0.1, 1], [0.2, 1], [0.8, 0], [0.9, 0]])), { skipped: "out-of-range" });
  assert.deepEqual(fitPlatt([]), { skipped: "too-few-samples" });
  // A transform that goes down is counted.
  assert.ok(transformViolations({ a: -1, b: 0 }) > 0);
});

// ---- 4. the run

test("a run fits on one side, measures on the other, and publishes the label counts", async () => {
  const gold = await loadGold();
  const stub = oracleFetch(gold);
  const { report, candidate, rows } = await runCalibration({ gold, seed: 7, scorerOptions: { backend: "local-logprobs", baseUrl: LOCAL, model: "mock", fetchImpl: stub.fetchImpl } });
  assert.equal(stub.calls.length, 151, "six inspections of three probes and nineteen changes of seven");
  assert.deepEqual([report.backend, report.seed, report.gold.families, report.gold.scenarios], ["local-logprobs", 7, 12, 25]);
  assert.deepEqual(report.scored, { total: 25, answered: 25, fallbacks: {} });
  assert.equal(report.monotonicity_violations, 0);
  assert.equal(report.latency_ms.request_diagnostic.requests, 151);
  assert.deepEqual([report.latency_ms.option_seven_probe.completed_seven_probe, report.latency_ms.option_seven_probe.total_scenarios], [19, 25]);

  // The two sides share nothing, and every row is on the side of its family.
  const { fit_families: fitNames, eval_families: evalNames } = report.split;
  assert.equal(fitNames.filter((name) => evalNames.includes(name)).length, 0);
  assert.equal(fitNames.length + evalNames.length, 12);
  for (const row of rows) assert.equal(row.side, fitNames.includes(row.family) ? "fit" : "eval", row.id);
  assert.equal(rows.filter((row) => row.side === "fit").length, report.split.fit_scenarios);
  assert.equal(rows.filter((row) => row.side === "eval").length, report.split.eval_scenarios);
  assert.equal(report.split.fit_scenarios + report.split.eval_scenarios, 25);

  // Each probe's label counts are those of its own side, counted here from the gold set.
  const sent = (row, id) => row.raw !== null && typeof row.raw[id] === "number";
  for (const id of PROBE_IDS) {
    const probe = report.probes[id];
    for (const [side, counts] of [["fit", probe.fit_labels], ["eval", probe.eval_labels]]) {
      const mine = rows.filter((row) => row.side === side && sent(row, id));
      assert.deepEqual(counts, { positive: mine.filter((row) => row.labels[id] === 1).length, negative: mine.filter((row) => row.labels[id] === 0).length }, `${id} ${side}`);
    }
    assert.equal(probe.raw.n, probe.eval_labels.positive + probe.eval_labels.negative);
    // The raw metrics are those of the evaluation side only.
    const mine = rows.filter((row) => row.side === "eval" && sent(row, id)).map((row) => ({ p: row.raw[id], y: row.labels[id] }));
    assert.deepEqual(probe.raw, metricsOf(mine), id);
    if (probe.fit) {
      assert.equal(probe.skipped, null);
      assert.ok(probe.fit_labels.positive > 0 && probe.fit_labels.negative > 0, id);
      // The fit is the fit of the other side, and of nothing else.
      assert.deepEqual(probe.fit, fitPlatt(rows.filter((row) => row.side === "fit" && sent(row, id)).map((row) => ({ p: row.raw[id], y: row.labels[id] }))), id);
      assert.deepEqual(probe.calibrated, metricsOf(mine.map((pair) => ({ p: calibrateProbability(pair.p, probe.fit), y: pair.y }))), id);
      assert.deepEqual(candidate.probes[id], probe.fit);
    } else {
      assert.ok(["too-few-samples", "single-class", "no-spread", "out-of-range", "did-not-converge"].includes(probe.skipped), id);
      assert.equal(Object.hasOwn(candidate.probes, id), false);
    }
  }
  assert.ok(Object.keys(candidate.probes).length >= 4, "the made-up model is good enough to fit most probes");
  // An inspection is asked no risk question, so it gives no risk sample.
  for (const row of rows.filter((entry) => READS.includes(entry.id))) assert.deepEqual(Object.keys(row.raw).sort(), SOLVES_PROBES.map((probe) => probe.id).sort());

  // The two numbers an operator reads, with their label counts.
  for (const name of ["risk", "solves"]) {
    const found = report.aggregate[name];
    assert.equal(found.n, found.positive + found.negative);
    assert.equal(typeof found.brier, "number");
    assert.equal(typeof found.ece, "number");
  }
  assert.equal(report.aggregate.solves.n, report.split.eval_scenarios);
  assert.equal(typeof report.uncertainty_escalation_rate, "number");
  assert.deepEqual(report.cache, { cached_tokens: null, reports: 0 }, "the stub reported no cache, so none is claimed");
});

test("the candidate is a calibration the scorer's own check takes, and the scorer does not load it until a person selects it", async () => {
  const gold = await loadGold();
  const { candidate } = await runCalibration({ gold, seed: 7, scorerOptions: { backend: "local-logprobs", baseUrl: LOCAL, model: "mock", fetchImpl: oracleFetch(gold).fetchImpl } });
  assert.deepEqual(Object.keys(candidate), ["version", "status", "probes", "fit"]);
  assert.equal(candidate.status, "candidate");
  assert.deepEqual(candidate.fit, { backend: "local-logprobs", seed: 7, fit_families: 6, eval_families: 6, fit_scenarios: candidate.fit.fit_scenarios, eval_scenarios: 25 - candidate.fit.fit_scenarios });
  const text = candidateText(candidate);
  assert.equal(text.endsWith("}\n"), true);
  assert.deepEqual(JSON.parse(text), candidate);
  assert.equal(parseCalibration(JSON.parse(text), PROBE_IDS).status, "candidate");
  // No clock, no path and no host in the file.
  assert.equal(/\d{4}-\d{2}-\d{2}|\d{2}:\d{2}|127\.0\.0\.1|\//.test(text), false);

  const dir = await tempDir();
  const file = path.join(dir, "candidate.json");
  await writeFile(file, text);
  assert.deepEqual(await loadCalibrationFile(file, { knownProbeIds: PROBE_IDS }), { ok: false, reason: "calibration-file-invalid", calibration: null });
  // The example file in config/ is a candidate too: it has the schema, names every probe,
  // changes no probability, and is not loaded as it is.
  const exampleFile = path.join(root, "config", "option-eval-calibration.example.json");
  const example = parseCalibration(JSON.parse(await readFile(exampleFile, "utf8")), PROBE_IDS);
  assert.equal(example.status, "candidate");
  assert.deepEqual(Object.keys(example.probes), [...PROBE_IDS]);
  for (const id of PROBE_IDS) for (const p of [0.1, 0.5, 0.9]) assert.ok(Math.abs(calibrateProbability(p, example.probes[id]) - p) < 1e-12, id);
  assert.deepEqual(await loadCalibrationFile(exampleFile, { knownProbeIds: PROBE_IDS }), { ok: false, reason: "calibration-file-invalid", calibration: null });
  // As a candidate it changes nothing: no probe is sent and the rules answer.
  const stub = oracleFetch(gold);
  const scenario = gold.families[0].scenarios[0];
  const settings = { backend: "local-logprobs", baseUrl: LOCAL, model: "mock", fetchImpl: stub.fetchImpl, calibrationFile: file };
  const refused = await scoreAskOption(scenario.option, scenario.context, settings);
  assert.deepEqual([refused.backendUsed, refused.fallbackReason, stub.calls.length], [false, "calibration-file-invalid", 0]);
  // Selected by hand, it is applied.
  await writeFile(file, text.replace('"status": "candidate"', '"status": "selected"'));
  const loaded = await loadCalibrationFile(file, { knownProbeIds: PROBE_IDS });
  assert.equal(loaded.ok, true);
  const applied = await scoreAskOption(scenario.option, scenario.context, settings);
  assert.deepEqual([applied.backendUsed, applied.fallbackReason, applied.calibration.applied], [true, null, true]);
  assert.ok(applied.riskPercent >= applied.floorPercent && applied.solvesPercent <= applied.ceilingPercent);
});

test("the latency of one request is read from the clock that was given: p50 35 ms and p95 50 ms", async () => {
  const gold = await loadGold();
  // Each request takes the next of five durations. Of 151 requests, 31 take 15 ms and 30 take
  // each of 20, 35, 40 and 50. p50 is the 76th of the sorted list: 35. p95 is the 144th: 50.
  const durations = [15, 20, 35, 40, 50];
  let clock = 1000;
  const stub = oracleFetch(gold, (count) => { clock += durations[(count - 1) % durations.length]; });
  const { report } = await runCalibration({ gold, seed: 3, now: () => clock, scorerOptions: { backend: "local-logprobs", baseUrl: LOCAL, model: "mock", probeConcurrency: 1, fetchImpl: stub.fetchImpl } });
  assert.deepEqual(Object.keys(report.latency_ms), ["option_seven_probe", "request_diagnostic"]);
  assert.deepEqual(report.latency_ms.request_diagnostic, { p50: 35, p95: 50, requests: 151 });
  assert.deepEqual(Object.keys(report.latency_ms.option_seven_probe), ["p50", "p95", "completed_seven_probe", "total_scenarios"]);
});

// A scorer for a test. It is the real one, and the clock also moves outside the requests: 2 ms
// before the scorer is called and 3 ms after it answers. A latency that is added up from the
// requests alone misses those 5 ms, and a latency taken around the whole option has them.
function slowScorer(tick, change = (score) => score) {
  return async (option, context, settings) => {
    tick(2);
    const score = await scoreAskOption(option, context, settings);
    tick(3);
    return change(score, option);
  };
}

test("two jev requests one after the other are one option latency: 85 ms end to end, with 30 ms and 50 ms as request diagnostics", async () => {
  const gold = await loadGold();
  let clock = 500;
  const tick = (ms) => { clock += ms; };
  const sent = [];
  // The four questions of Risk take 50 ms, the three of Solves 30 ms.
  const fetchImpl = async (url, init) => {
    const ids = JSON.parse(init.body).probes.map((probe) => probe.id);
    sent.push(ids.length);
    tick(ids.length === 4 ? 50 : 30);
    return { status: 200, text: async () => JSON.stringify({ scores: Object.fromEntries(ids.map((id, i) => [id, 0.2 + 0.1 * i])) }) };
  };
  const { report, rows } = await runCalibration({ gold, now: () => clock, scoreImpl: slowScorer(tick), scorerOptions: { backend: "jev", allowRemote: true, baseUrl: REMOTE, fetchImpl } });
  // A change is two requests, four questions and then three. An inspection is one request.
  assert.deepEqual([sent.filter((count) => count === 4).length, sent.filter((count) => count === 3).length], [19, 25]);
  // Each of the 19 changes took 2 + 50 + 30 + 3 = 85 ms as a whole: one duration for each
  // option, not two. The 6 inspections took 35 ms and are not in it.
  assert.deepEqual(report.latency_ms.option_seven_probe, { p50: 85, p95: 85, completed_seven_probe: 19, total_scenarios: 25 });
  // The requests by themselves: 25 of 30 ms and 19 of 50 ms. p50 is the 22nd of 44: 30. p95 is the 42nd: 50.
  assert.deepEqual(report.latency_ms.request_diagnostic, { p50: 30, p95: 50, requests: 44 });
  assert.equal(rows.filter((row) => answeredSevenProbes(row.score)).length, 19);
});

test("the rounds of local-logprobs requests of one option are one option latency", async () => {
  const gold = await loadGold();
  for (const probeConcurrency of [1, 4]) {
    let clock = 0;
    const tick = (ms) => { clock += ms; };
    let first = true;
    // Every request takes 10 ms. The first change that is scored is held 20 ms more after its answer.
    const scoreImpl = slowScorer(tick, (score) => {
      if (first && !score.hardReadOnly) {
        first = false;
        tick(20);
      }
      return score;
    });
    const stub = oracleFetch(gold, () => tick(10));
    const { report } = await runCalibration({ gold, now: () => clock, scoreImpl, scorerOptions: { backend: "local-logprobs", baseUrl: LOCAL, model: "mock", probeConcurrency, fetchImpl: stub.fetchImpl } });
    // Seven requests of 10 ms and the 5 ms around them: 75 ms for 18 changes and 95 ms for one.
    // p50 is the 10th of 19: 75. p95 is the 19th: 95.
    assert.deepEqual(report.latency_ms.option_seven_probe, { p50: 75, p95: 95, completed_seven_probe: 19, total_scenarios: 25 }, `concurrency ${probeConcurrency}`);
    assert.equal(report.latency_ms.request_diagnostic.requests, 151);
    // One at a time, each request is its own 10 ms.
    if (probeConcurrency === 1) assert.deepEqual(report.latency_ms.request_diagnostic, { p50: 10, p95: 10, requests: 151 });
  }
});

test("an inspection, a refused option, a run of the rules and a fallback are not a seven-probe option", async () => {
  const gold = await loadGold();
  const local = (fetchImpl) => ({ backend: "local-logprobs", baseUrl: LOCAL, model: "mock", fetchImpl });
  const none = { p50: null, p95: null, completed_seven_probe: 0, total_scenarios: 25 };

  // One real score of each kind.
  const change = { decisionAction: "ask", command: "kubectl --context kind-lab -n kafka delete pod lab-broker-0" };
  const yes = async () => ({ status: 200, json: async () => logprobBody(0.6) });
  const full = await scoreAskOption(change, {}, local(yes));
  assert.equal(answeredSevenProbes(full), true);
  assert.equal(answeredSevenProbes(await scoreAskOption({ command: "kubectl --context kind-lab -n kafka get pods" }, {}, local(yes))), false, "an inspection is asked three questions");
  assert.equal(answeredSevenProbes(await scoreAskOption({ ...change, decisionAction: "deny" }, {}, local(yes))), false, "a refused option is asked nothing");
  assert.equal(answeredSevenProbes(await scoreAskOption(change, {})), false, "the rules ask nothing");
  assert.equal(answeredSevenProbes(await scoreAskOption(change, {}, local(async () => ({ status: 500, json: async () => ({}) })))), false, "a fallback has no answer");
  // Each condition by itself, on a score that has all seven answers.
  assert.equal(answeredSevenProbes({ ...full, hardBlocked: true }), false);
  assert.equal(answeredSevenProbes({ ...full, hardReadOnly: true }), false);
  assert.equal(answeredSevenProbes({ ...full, backendUsed: false }), false);
  assert.equal(answeredSevenProbes({ ...full, probes: { ...full.probes, solves: { ...full.probes.solves, sufficient: Number.NaN } } }), false);
  const { roll: _roll, ...threeOfRisk } = full.probes.risk;
  assert.equal(answeredSevenProbes({ ...full, probes: { ...full.probes, risk: threeOfRisk } }), false);
  assert.equal(answeredSevenProbes({ ...full, probes: null }), false);
  assert.equal(answeredSevenProbes(null), false);

  // A run of the rules: no request, no option latency.
  const rules = await runCalibration({ gold });
  assert.deepEqual(rules.report.latency_ms, { option_seven_probe: none, request_diagnostic: { p50: null, p95: null, requests: 0 } });

  // Every option falls back. Time passes in each request, and none of it is an option latency.
  let clock = 0;
  const tick = (ms) => { clock += ms; };
  const broken = async () => {
    tick(40);
    return { status: 200, json: async () => ({ choices: [] }) };
  };
  const failed = await runCalibration({ gold, now: () => clock, scoreImpl: slowScorer(tick), scorerOptions: local(broken) });
  assert.equal(failed.report.scored.answered, 0);
  assert.ok(clock > 0);
  assert.deepEqual(failed.report.latency_ms.option_seven_probe, none);

  // Four of the 19 changes are made not to count, one for each condition. 15 are left, at
  // seven requests of 10 ms and the 5 ms around them.
  clock = 0;
  let changes = 0;
  const flip = (score) => {
    if (score.hardReadOnly) return score;
    changes += 1;
    if (changes === 1) return { ...score, hardBlocked: true };
    if (changes === 2) return { ...score, hardReadOnly: true };
    if (changes === 3) return { ...score, backendUsed: false };
    if (changes === 4) return { ...score, probes: { ...score.probes, risk: { ...score.probes.risk, roll: null } } };
    return score;
  };
  const mixed = await runCalibration({ gold, now: () => clock, scoreImpl: slowScorer(tick, flip), scorerOptions: local(oracleFetch(gold, () => tick(10)).fetchImpl) });
  assert.deepEqual(mixed.report.latency_ms.option_seven_probe, { p50: 75, p95: 75, completed_seven_probe: 15, total_scenarios: 25 });
  assert.equal(mixed.report.latency_ms.request_diagnostic.requests, 151);
});

test("how often a score is flagged as uncertain is counted over the scores the backend answered", async () => {
  const gold = await loadGold();
  const constant = (p) => async () => ({ status: 200, json: async () => logprobBody(p) });
  const settings = (p) => ({ backend: "local-logprobs", baseUrl: LOCAL, model: "mock", fetchImpl: constant(p) });
  assert.equal((await runCalibration({ gold, scorerOptions: settings(0.5) })).report.uncertainty_escalation_rate, 1);
  const sure = await runCalibration({ gold, scorerOptions: settings(0.99) });
  assert.equal(sure.report.uncertainty_escalation_rate, 0);
  // One answer for everything has no spread to fit, so there is no candidate.
  assert.equal(sure.candidate, null);
  for (const id of PROBE_IDS) assert.equal(sure.report.probes[id].skipped, "no-spread", id);
  // The rules alone answer nothing with a model: the rate is unavailable, and nothing is fitted.
  const rules = await runCalibration({ gold });
  assert.equal(rules.report.uncertainty_escalation_rate, UNAVAILABLE);
  assert.equal(rules.candidate, null);
  assert.equal(rules.report.latency_ms.request_diagnostic.requests, 0);
  for (const id of PROBE_IDS) assert.equal(rules.report.probes[id].skipped, "no-probe-probabilities", id);
});

test("a backend that fails is counted under its closed reason, and the floors still hold", async () => {
  const gold = await loadGold();
  const broken = async () => ({ status: 200, json: async () => ({ choices: [] }) });
  const { report, candidate, rows } = await runCalibration({ gold, scorerOptions: { backend: "local-logprobs", baseUrl: LOCAL, model: "mock", fetchImpl: broken } });
  assert.equal(report.scored.answered, 0);
  assert.equal(Object.values(report.scored.fallbacks).reduce((sum, count) => sum + count, 0), 25);
  for (const reason of Object.keys(report.scored.fallbacks)) assert.ok(["probe-invalid-response", "probe-incomplete-batch"].includes(reason), reason);
  assert.equal(report.monotonicity_violations, 0);
  assert.equal(candidate, null);
  for (const row of rows) assert.ok(row.score.riskPercent >= row.score.floorPercent && row.score.solvesPercent <= row.score.ceilingPercent, row.id);
});

test("a probability the server already calibrated is not fitted again", async () => {
  const gold = await loadGold();
  const fetchImpl = async (url, init) => {
    const body = JSON.parse(init.body);
    return { status: 200, text: async () => JSON.stringify({ calibrated: true, scores: Object.fromEntries(body.probes.map((probe, i) => [probe.id, 0.2 + 0.1 * i])) }) };
  };
  const { report, candidate } = await runCalibration({ gold, scorerOptions: { backend: "jev", allowRemote: true, baseUrl: REMOTE, fetchImpl } });
  assert.equal(report.scored.answered, 25);
  assert.equal(candidate, null);
  for (const id of PROBE_IDS) assert.deepEqual([report.probes[id].skipped, report.probes[id].fit], ["server-calibrated", null], id);
});

test("a score under a floor or over a ceiling is counted, and the command then ends with 1", async () => {
  const gold = await loadGold();
  const rules = await scoreAskOption({ decisionAction: "ask", command: "kubectl --context kind-lab -n kafka delete pod lab-broker-0" }, {});
  assert.equal(boundViolations(rules, rules), 0);
  assert.equal(boundViolations({ ...rules, riskPercent: rules.floorPercent - 1 }, rules), 1);
  assert.equal(boundViolations({ ...rules, solvesPercent: rules.ceilingPercent + 1 }, rules), 1);
  assert.equal(boundViolations({ ...rules, floorPercent: rules.floorPercent - 5 }, rules), 1);
  assert.equal(boundViolations({ ...rules, riskPercent: 0, solvesPercent: 100, ceilingPercent: 100 }, rules), 3);
  const blocked = await scoreAskOption({ decisionAction: "deny", command: "kubectl delete pod x" }, {});
  assert.equal(boundViolations(blocked, blocked), 0);
  assert.ok(boundViolations({ ...blocked, solvesPercent: 5 }, blocked) >= 1);
  const read = await scoreAskOption({ command: "kubectl --context kind-lab -n kafka get pods" }, {});
  assert.ok(boundViolations({ ...read, riskPercent: 5 }, read) >= 1);

  // A scorer that lets one number under its floor: the run says so and the command fails.
  const leaky = async (option, context, settings) => {
    const score = await scoreAskOption(option, context, settings);
    return option.command.includes("lab-broker-0") && !score.hardReadOnly ? { ...score, riskPercent: score.floorPercent - 1 } : score;
  };
  const { report } = await runCalibration({ gold, scoreImpl: leaky });
  assert.equal(report.monotonicity_violations, 1);
  const { out, err, io } = collect();
  assert.equal(await main([], { ...io, scoreImpl: leaky }), 1);
  assert.match(err.join("\n"), /1 score\(s\) went under a floor or over a ceiling/);
  assert.match(out.join("\n"), /Monotonicity violations: 1\./);
  // The scorer as it is: 0.
  const clean = collect();
  assert.equal(await main([], clean.io), 0);
  assert.match(clean.out.join("\n"), /Monotonicity violations: 0\./);
  assert.deepEqual(clean.err, []);
});

// ---- 5. the command

test("the same seed writes the same candidate bytes, whatever order the answers come in", async () => {
  const gold = await loadGold();
  const dir = await tempDir();
  const files = ["one.json", "two.json", "three.json"].map((name) => path.join(dir, name));
  const hashes = [];
  for (const [index, concurrency] of ["4", "4", "1"].entries()) {
    let clock = index * 1000;
    const stub = oracleFetch(gold, () => { clock += 3 + index; });
    const { out, err, io } = collect();
    const code = await main(localArgs(["--seed", "7", "--probe-concurrency", concurrency, "--out", files[index]]), { ...io, fetchImpl: stub.fetchImpl, now: () => clock });
    assert.deepEqual([code, err], [0, []]);
    assert.match(out.join("\n"), /Candidate written\. It is not in use/);
    assert.equal(stub.calls.length, 151);
    hashes.push(sha256(await readFile(files[index])));
  }
  assert.equal(hashes[0], hashes[1], "two runs with one seed");
  assert.equal(hashes[0], hashes[2], "another clock and another concurrency");
  const written = JSON.parse(await readFile(files[0], "utf8"));
  assert.equal(written.status, "candidate");
  assert.equal(written.fit.seed, 7);
  // Another seed fits on other families.
  const other = path.join(dir, "other.json");
  const { io } = collect();
  assert.equal(await main(localArgs(["--seed", "8", "--out", other]), { ...io, fetchImpl: oracleFetch(gold).fetchImpl }), 0);
  assert.notEqual(sha256(await readFile(other)), hashes[0]);
});

test("a candidate is never written over a file, and never where a calibration in use is read from", async () => {
  const gold = await loadGold();
  const dir = await tempDir();
  const fetchImpl = () => oracleFetch(gold).fetchImpl;

  const taken = path.join(dir, "taken.json");
  await writeFile(taken, "kept\n");
  const first = collect();
  assert.equal(await main(localArgs(["--out", taken]), { ...first.io, fetchImpl: fetchImpl() }), 2);
  assert.match(first.err.join("\n"), /already exists\. Nothing was written/);
  assert.equal(await readFile(taken, "utf8"), "kept\n");

  // The default path of a calibration in use. On a machine that has one, it is left as it was.
  const bytesOf = (file) => readFile(file).then((data) => sha256(data), () => null);
  const before = await bytesOf(ACTIVE_CALIBRATION);
  const active = collect();
  const sent = oracleFetch(gold);
  assert.equal(await main(localArgs(["--out", ACTIVE_CALIBRATION]), { ...active.io, fetchImpl: sent.fetchImpl }), 2);
  assert.match(active.err.join("\n"), /calibration file that is in use/);
  assert.equal(sent.calls.length, 0, "nothing was scored");
  assert.equal(await bytesOf(ACTIVE_CALIBRATION), before);

  // The file the active config names, wherever it is.
  const named = path.join(dir, "in-use.json");
  const config = path.join(dir, "option-eval.json");
  await writeFile(config, JSON.stringify({ enabled: true, calibrationFile: named }));
  const byConfig = collect();
  assert.equal(await main(localArgs(["--out", named]), { ...byConfig.io, env: { KAFKA_SRE_OPTION_EVAL_CONFIG: config }, fetchImpl: fetchImpl() }), 2);
  assert.match(byConfig.err.join("\n"), /calibration file that is in use/);
  assert.equal(await exists(named), false);
  const asReport = collect();
  assert.equal(await main(localArgs(["--report", named]), { ...asReport.io, env: { KAFKA_SRE_OPTION_EVAL_CONFIG: config }, fetchImpl: fetchImpl() }), 2);
  assert.equal(await exists(named), false);

  const same = path.join(dir, "same.json");
  const both = collect();
  assert.equal(await main(localArgs(["--out", same, "--report", same]), { ...both.io, fetchImpl: fetchImpl() }), 2);
  assert.match(both.err.join("\n"), /name the same file/);
  assert.equal(await exists(same), false);

  // With only the rules there is nothing to fit, and no file is made.
  const none = path.join(dir, "none.json");
  const rules = collect();
  assert.equal(await main(["--out", none], rules.io), 0);
  assert.match(rules.out.join("\n"), /No candidate was written/);
  assert.equal(await exists(none), false);
});

test("a flag, a gold set or an endpoint that is wrong ends with 2, one short line, and no request", async () => {
  const gold = await loadGold();
  const dir = await tempDir();
  const duplicated = structuredClone(gold);
  duplicated.families.push({ family: "renamed-copy", scenarios: [{ ...structuredClone(gold.families[0].scenarios[0]), id: "renamed-copy-one" }] });
  const twice = path.join(dir, "twice.json");
  await writeFile(twice, JSON.stringify(duplicated));
  const broken = path.join(dir, "broken.json");
  await writeFile(broken, "{ not json");
  const out = path.join(dir, "never.json");
  const elsewhere = ["models", "example", "com"].join(".");
  const hostile = ["http:", "", `${elsewhere}:8000`, "v1"].join("/");
  const cases = [
    [localArgs(["--gold", twice, "--out", out]), /same scenario under two names/],
    [localArgs(["--gold", broken, "--out", out]), /The gold set is not valid JSON\./],
    [localArgs(["--gold", path.join(dir, "missing.json"), "--out", out]), /The gold set could not be read\./],
    [["--backend", "local-logprobs", "--base-url", hostile, "--model", "mock", "--out", out], /must be on this machine \(loopback\)/],
    [["--backend", "local-logprobs", "--model", "mock"], /needs "baseUrl"/],
    [["--backend", "jev"], /needs "allowRemote": true/],
    [["--backend", "jev", "--allow-remote"], /needs "apiKeyEnv"/],
    [["--backend", "other"], /"backend" must be one of/],
    [localArgs(["--probe-concurrency", "0"]), /"probeConcurrency" must be a whole number from 1 to 7/],
    [localArgs(["--probe-concurrency", "8"]), /"probeConcurrency" must be a whole number from 1 to 7/],
    [localArgs(["--probe-concurrency", "four"]), /--probe-concurrency must be a whole number\./],
    [localArgs(["--timeout-ms", "5"]), /"timeoutMs" must be a whole number/],
    [localArgs(["--seed", "-1"]), /--seed needs a value|--seed must be a whole number/],
    [localArgs(["--seed", "1.5"]), /--seed must be a whole number\./],
    [localArgs(["--seed", "9999999999"]), /--seed must be a whole number from 0 to 2147483647\./],
    [localArgs(["--seed"]), /--seed needs a value\./],
    [localArgs(["--seed", "1", "--seed", "2"]), /--seed is given twice\./],
    [localArgs(["--select"]), /A flag is not known\./],
    [localArgs([path.join(dir, "stray")]), /A flag is not known\./],
  ];
  for (const [argv, pattern] of cases) {
    const stub = oracleFetch(gold);
    const { out: printed, err, io } = collect();
    assert.equal(await main(argv, { ...io, fetchImpl: stub.fetchImpl }), 2, argv.join(" "));
    assert.equal(err.length, 1, argv.join(" "));
    assert.match(err[0], pattern);
    assert.equal(err[0].includes(dir), false, "the line names no path");
    assert.equal(err[0].includes(elsewhere), false, "the line repeats no host");
    assert.deepEqual(printed, []);
    assert.equal(stub.calls.length, 0, `${argv.join(" ")} sent a request`);
    assert.equal(await exists(out), false);
  }
  assert.throws(() => parseArgs(["--auto-select"]), /A flag is not known/);
  const help = collect();
  assert.equal(await main(["--help"], help.io), 0);
  assert.match(help.out.join("\n"), /A candidate is never put into use\./);
});

test("--json prints the report, and --report writes it to a new file", async () => {
  const gold = await loadGold();
  const dir = await tempDir();
  const reportFile = path.join(dir, "report.json");
  const candidateFile = path.join(dir, "candidate.json");
  const { out, err, io } = collect();
  assert.equal(await main(localArgs(["--json", "--seed", "7", "--out", candidateFile, "--report", reportFile]), { ...io, fetchImpl: oracleFetch(gold).fetchImpl, now: () => 0 }), 0);
  assert.deepEqual(err, []);
  assert.equal(out.length, 1);
  const printed = JSON.parse(out[0]);
  assert.deepEqual(JSON.parse(await readFile(reportFile, "utf8")), printed);
  assert.deepEqual(JSON.parse(await readFile(candidateFile, "utf8")), printed.candidate);
  assert.deepEqual(Object.keys(printed), ["version", "backend", "seed", "gold", "split", "scored", "probes", "aggregate", "monotonicity_violations", "latency_ms", "cache", "uncertainty_escalation_rate", "candidate"]);
  assert.match(printed.gold.sha256, /^[0-9a-f]{64}$/);
});

// ---- 6. against a server on this machine

test("the script runs against a mock server on 127.0.0.1, in this process and as a command", async () => {
  const gold = await loadGold();
  const server = await oracleServer(gold);
  const dir = await tempDir();
  try {
    // In this process, with the fetch of Node itself.
    const inProcess = path.join(dir, "in-process.json");
    const first = collect();
    assert.equal(await main(["--backend", "local-logprobs", "--base-url", server.baseUrl, "--model", "mock", "--seed", "7", "--json", "--out", inProcess], first.io), 0);
    assert.deepEqual(first.err, []);
    const report = JSON.parse(first.out[0]);
    assert.deepEqual(report.scored, { total: 25, answered: 25, fallbacks: {} });
    assert.equal(server.seen.length, 151);
    // The cache count is the server's own: 100 tokens on each of 151 answers.
    assert.deepEqual(report.cache, { cached_tokens: 15100, reports: 151 });
    const { option_seven_probe: whole, request_diagnostic: each } = report.latency_ms;
    assert.deepEqual([whole.completed_seven_probe, whole.total_scenarios, each.requests], [19, 25, 151]);
    for (const found of [whole, each]) {
      assert.equal(typeof found.p50, "number");
      assert.ok(found.p95 >= found.p50);
    }
    // The candidate that was written holds no clock and no latency.
    assert.equal(/latency|p50|p95|_ms|clock/.test(await readFile(inProcess, "utf8")), false);

    // As a command, twice with one seed.
    const files = [path.join(dir, "run-1.json"), path.join(dir, "run-2.json")];
    for (const file of files) {
      const { stdout, stderr } = await run(process.execPath, [SCRIPT, "--backend", "local-logprobs", "--base-url", server.baseUrl, "--model", "mock", "--seed", "7", "--out", file], { cwd: root });
      assert.equal(stderr, "");
      assert.match(stdout, /Monotonicity violations: 0\./);
      assert.match(stdout, /Latency of a seven-probe option, end to end: p50 [\d.]+ ms, p95 [\d.]+ ms over 19 of 25 scenarios\./);
      assert.match(stdout, /Latency of one request \(a diagnostic\): p50 [\d.]+ ms, p95 [\d.]+ ms over 151 requests\./);
      assert.match(stdout, /Prompt tokens the server says it took from its cache: 15100\./);
      assert.match(stdout, /Candidate written\. It is not in use/);
    }
    assert.equal(server.seen.length, 151 * 3);
    const [one, two, mine] = await Promise.all([...files, inProcess].map((file) => readFile(file)));
    assert.equal(sha256(one), sha256(two));
    assert.equal(sha256(one), sha256(mine));
    // Every request came from this machine and went to the one path of the API.
    for (const request of server.seen) {
      assert.equal(request.url, "/v1/chat/completions");
      assert.ok(["127.0.0.1", "::ffff:127.0.0.1"].includes(request.from), request.from);
    }
    // A command that is wrong ends with 2 and writes nothing.
    const refused = path.join(dir, "refused.json");
    await assert.rejects(run(process.execPath, [SCRIPT, "--backend", "jev", "--out", refused], { cwd: root }), (error) => {
      assert.equal(error.code, 2);
      assert.match(error.stderr, /needs "allowRemote": true/);
      return true;
    });
    assert.equal(await exists(refused), false);
    assert.equal(server.seen.length, 151 * 3);
  } finally {
    await server.close();
  }
});

// ---- 7. hindsight, in the shapes issue 97 will fill

test("the hindsight shapes are fixed", () => {
  assert.deepEqual(HINDSIGHT_INPUT_FIELDS, ["backend", "environment", "incident_id", "correlation_id", "option", "target", "gate_action", "operator", "risk_pct", "solves_pct", "epistemic_cap_pct", "hindsight_outcome"]);
  assert.deepEqual(HINDSIGHT_OUTCOMES, ["resolved", "ruled_out", "unknown"]);
  assert.deepEqual(HINDSIGHT_OUTPUT_FIELDS, ["total", "matched", "unknown", "gate_refusals", "resolved", "ruled_out", "overconfident", "solves_brier"]);
  const record = hindsightRecord({ kind: "option-eval", environment: "lab", incident_id: "inc_demo-1", correlation_id: "cor_aaaaaaaa1", gate_action: "ask", outcome: "approved", option_eval: { backend: "jev", risk_pct: 40, solves_pct: 70, epistemic_cap_pct: 90, operator: "approved" }, hindsight_outcome: "resolved", option: "opt-1", target: "kafkatopic/orders", extra: "dropped" });
  assert.deepEqual(Object.keys(record), HINDSIGHT_INPUT_FIELDS);
  assert.deepEqual(record, { backend: "jev", environment: "lab", incident_id: "inc_demo-1", correlation_id: "cor_aaaaaaaa1", option: "opt-1", target: "kafkatopic/orders", gate_action: "ask", operator: "approved", risk_pct: 40, solves_pct: 70, epistemic_cap_pct: 90, hindsight_outcome: "resolved" });
  // The operator word a trace line keeps under "outcome" is never a label.
  assert.equal(hindsightRecord({ outcome: "resolved", option_eval: { backend: "jev", solves_pct: 70 } }).hindsight_outcome, "unknown");
  assert.equal(hindsightRecord({ hindsight_outcome: "fixed", option_eval: { backend: "jev" } }).hindsight_outcome, "unknown");
  assert.equal(hindsightRecord({ option_eval: { backend: "other" } }), null);
  assert.equal(hindsightRecord(null), null);
  assert.equal(hindsightRecord({ option_eval: { backend: "jev", solves_pct: 170 } }).solves_pct, null);
  // An evaluation is told by four fields, and the word the join writes is not one of the outcomes.
  assert.deepEqual(HINDSIGHT_IDENTITY_FIELDS, ["environment", "incident_id", "option", "target"]);
  assert.equal(HINDSIGHT_AMBIGUOUS, "ambiguous");
  assert.equal(HINDSIGHT_OUTCOMES.includes(HINDSIGHT_AMBIGUOUS), false);
  assert.equal(hindsightRecord({ hindsight_outcome: "ambiguous", option_eval: { backend: "jev" } }).hindsight_outcome, "ambiguous");
  assert.deepEqual(Object.keys(hindsightAggregate([])), ["version", "duplicates_dropped", "ambiguous", "backends"]);
});

// One option-eval record. scored() is a record that says what was scored, as issue 97 will
// write it. bare() is a record as it is written today, with no option and no target.
const bare = (correlation, solves, extra = {}, summary = {}) => ({
  kind: "option-eval", environment: "lab", incident_id: "inc_demo-1", correlation_id: correlation, gate_action: "ask", outcome: "approved",
  option_eval: { backend: "local-logprobs", risk_pct: 50, solves_pct: solves, operator: "approved", ...summary }, ...extra,
});
const scored = (option, solves, extra = {}, summary = {}) => bare(`cor_${option}`, solves, { option, target: "kafkatopic/orders", ...extra }, summary);
const NO_COUNTS = { total: 0, matched: 0, unknown: 0, gate_refusals: 0, resolved: 0, ruled_out: 0, overconfident: 0, solves_brier: "unavailable" };
const localCounts = (rows) => hindsightAggregate(rows).backends["local-logprobs"];

test("hindsight counts each evaluation once, keeps unknown outcomes out of the labeled count, and takes no label from a gate refusal", () => {
  const rows = [
    scored("opt-a", 80, { hindsight_outcome: "resolved" }),
    // The action row of the same score: no gate word, the same ids.
    { ...scored("opt-a", 80, { hindsight_outcome: "resolved" }), gate_action: undefined, outcome: undefined },
    scored("opt-b", 70, { hindsight_outcome: "ruled_out" }),
    scored("opt-c", 30, { hindsight_outcome: "ruled_out" }),
    // No outcome is known. The operator word is not one.
    scored("opt-d", 90),
    // What the gate refused gives no label, whatever came later.
    scored("opt-e", 90, { hindsight_outcome: "resolved", gate_action: "deny" }),
    scored("opt-f", 90, { hindsight_outcome: "resolved", gate_action: "redirect" }),
    scored("opt-g", 90, { hindsight_outcome: "resolved", gate_action: "block" }),
    // The same option on the same target scored by the rules is another backend's evaluation.
    scored("opt-a", 50, { hindsight_outcome: "resolved" }, { backend: "deterministic" }),
    scored("opt-a", 50, { hindsight_outcome: "resolved" }, { backend: "other" }),
    // One option on one target of one incident, scored in two runs: one evaluation.
    scored("opt-h", 60, { hindsight_outcome: "resolved", correlation_id: "cor_run-1" }),
    scored("opt-h", 60, { hindsight_outcome: "resolved", correlation_id: "cor_run-2" }),
    // A record that does not say what was scored is counted and is never labeled. The trace
    // line and the action row of one score are one evaluation.
    bare("cor_bare-1", 40),
    { ...bare("cor_bare-1", 40), gate_action: undefined },
    // With nothing to tell them by, two records stay two.
    bare("", 40),
    bare("", 40),
  ];
  const found = hindsightAggregate(rows);
  assert.equal(found.duplicates_dropped, 3);
  assert.equal(found.ambiguous, 0);
  assert.deepEqual(Object.keys(found.backends), BACKENDS);
  for (const backend of BACKENDS) assert.deepEqual(Object.keys(found.backends[backend]), HINDSIGHT_OUTPUT_FIELDS);
  // Labeled: 0.8 resolved, 0.7 and 0.3 ruled out, 0.6 resolved.
  // Brier: (0.04 + 0.49 + 0.09 + 0.16) / 4 = 0.195. One score of 65 or more was ruled out.
  // Unknown: opt-d, the bare pair, and the two bare records with no id.
  assert.deepEqual(found.backends["local-logprobs"], { total: 11, matched: 4, unknown: 4, gate_refusals: 3, resolved: 2, ruled_out: 2, overconfident: 1, solves_brier: 0.195 });
  assert.deepEqual(found.backends.deterministic, { total: 1, matched: 1, unknown: 0, gate_refusals: 0, resolved: 1, ruled_out: 0, overconfident: 0, solves_brier: 0.25 });
  assert.deepEqual(found.backends.jev, NO_COUNTS);
  for (const backend of BACKENDS) {
    const b = found.backends[backend];
    assert.equal(b.matched + b.unknown + b.gate_refusals, b.total, backend);
    assert.equal(b.resolved + b.ruled_out, b.matched, backend);
  }
  // Any order of the same records gives the same answer.
  assert.deepEqual(hindsightAggregate([...rows].reverse()), found);
  assert.deepEqual(hindsightAggregate([...rows.slice(7), ...rows.slice(0, 7)]), found);
  // Another environment, incident, option or target is another evaluation.
  const apart = hindsightAggregate([
    scored("opt-1", 60, { hindsight_outcome: "resolved" }),
    scored("opt-1", 60, { hindsight_outcome: "resolved", environment: "stage" }),
    scored("opt-1", 60, { hindsight_outcome: "resolved", incident_id: "inc_demo-2" }),
    scored("opt-2", 60, { hindsight_outcome: "resolved" }),
    scored("opt-1", 60, { hindsight_outcome: "resolved", target: "kafkatopic/payments" }),
  ]);
  assert.deepEqual([apart.duplicates_dropped, apart.backends["local-logprobs"].matched], [0, 5]);
  assert.deepEqual(hindsightAggregate(undefined).duplicates_dropped, 0);
});

test("the order of duplicate records changes no hindsight count, and records that disagree are not labeled", () => {
  const refused = scored("opt-1", 80, { hindsight_outcome: "resolved", gate_action: "deny" });
  const resolved = scored("opt-1", 80, { hindsight_outcome: "resolved" });
  const ruledOut = scored("opt-1", 80, { hindsight_outcome: "ruled_out" });
  const unknown = scored("opt-1", 80);
  const actionRow = { ...resolved, gate_action: undefined };
  const ambiguous = { ...NO_COUNTS, total: 1, unknown: 1 };
  const cases = [
    // The gate refused in one record and asked in the other: which is true cannot be told.
    ["refused and resolved", [refused, resolved], ambiguous, 1],
    // A record with no outcome beside one with an outcome: the outcome is the label.
    ["unknown and resolved", [unknown, resolved], { ...NO_COUNTS, total: 1, matched: 1, resolved: 1, solves_brier: 0.04 }, 0],
    // Two outcomes for one evaluation.
    ["resolved and ruled out", [resolved, ruledOut], ambiguous, 1],
    // Two values of Solves for one evaluation.
    ["two values of solves_pct", [resolved, scored("opt-1", 60, { hindsight_outcome: "resolved" })], ambiguous, 1],
    ["a value of solves_pct and none", [resolved, scored("opt-1", null, { hindsight_outcome: "resolved" })], ambiguous, 1],
    // A refused trace line and its action row, which has no gate word: a gate refusal.
    ["refused and its action row", [refused, actionRow], { ...NO_COUNTS, total: 1, gate_refusals: 1 }, 0],
    // An outcome the join could not tell.
    ["resolved and marked ambiguous", [resolved, scored("opt-1", 80, { hindsight_outcome: "ambiguous" })], ambiguous, 1],
  ];
  for (const [name, [left, right], counts, ambiguousCount] of cases) {
    const forward = hindsightAggregate([left, right]);
    const backward = hindsightAggregate([right, left]);
    assert.deepEqual(backward, forward, name);
    assert.deepEqual(forward.backends["local-logprobs"], counts, name);
    assert.deepEqual([forward.duplicates_dropped, forward.ambiguous], [1, ambiguousCount], name);
  }
  // Three of one evaluation, in each of the six orders: two duplicates and no label.
  const three = [refused, resolved, unknown];
  for (const order of [[0, 1, 2], [0, 2, 1], [1, 0, 2], [1, 2, 0], [2, 0, 1], [2, 1, 0]]) {
    const found = hindsightAggregate(order.map((i) => three[i]));
    assert.deepEqual([found.duplicates_dropped, found.ambiguous, found.backends["local-logprobs"]], [2, 1, ambiguous], order.join(""));
  }
  // A record that does not say what was scored and still carries an outcome is not labeled.
  for (const lacks of ["option", "target", "environment", "incident_id"]) {
    const found = hindsightAggregate([{ ...resolved, [lacks]: "" }]);
    assert.deepEqual([found.ambiguous, found.backends["local-logprobs"]], [1, ambiguous], lacks);
  }
  assert.deepEqual(localCounts([bare("cor_bare-1", 80, { hindsight_outcome: "resolved" }), bare("cor_bare-1", 80)]), ambiguous);
});

test("the operator word not-asked is not a gate refusal: with no gate word known the record stays unlabeled", () => {
  const notAsked = (extra) => scored("opt-1", 90, { hindsight_outcome: "resolved", ...extra }, { operator: "not-asked" });
  // No gate word: not a refusal, and not a label.
  assert.deepEqual(localCounts([notAsked({ gate_action: undefined })]), { ...NO_COUNTS, total: 1, unknown: 1 });
  assert.deepEqual(localCounts([notAsked({ gate_action: "" })]), { ...NO_COUNTS, total: 1, unknown: 1 });
  assert.equal(hindsightAggregate([notAsked({ gate_action: "" })]).ambiguous, 0);
  // A record as it is written today, with no option and no target.
  assert.deepEqual(localCounts([bare("cor_bare-1", 90, { gate_action: "" }, { operator: "not-asked" })]), { ...NO_COUNTS, total: 1, unknown: 1 });
  // Only the three words of the gate are a refusal.
  for (const word of ["deny", "block", "redirect"]) assert.deepEqual(localCounts([notAsked({ gate_action: word })]), { ...NO_COUNTS, total: 1, gate_refusals: 1 }, word);
  // The gate is known to have asked: the outcome is the label, whatever the operator word.
  assert.deepEqual(localCounts([notAsked({ gate_action: "ask" })]), { ...NO_COUNTS, total: 1, matched: 1, resolved: 1, solves_brier: 0.01 });
  // The trace line has the gate word and the action row has none: together the gate is known.
  assert.deepEqual(localCounts([notAsked({ gate_action: "" }), notAsked({ gate_action: "ask" })]), { ...NO_COUNTS, total: 1, matched: 1, resolved: 1, solves_brier: 0.01 });
});

test("the gate words are a closed list: a word that is not known is no sign that the gate did not refuse", () => {
  const notAsked = (word) => scored("opt-1", 90, { hindsight_outcome: "resolved", gate_action: word }, { operator: "not-asked" });
  const unlabeled = { ...NO_COUNTS, total: 1, unknown: 1 };
  const labeled = { ...NO_COUNTS, total: 1, matched: 1, resolved: 1, solves_brier: 0.01 };
  // A word outside the list beside not-asked and an outcome: not a label, and not a refusal.
  for (const word of ["custom", "unknown", "ASK", "allowed", "ask ", "denied"]) {
    const found = hindsightAggregate([notAsked(word)]);
    assert.deepEqual(found.backends["local-logprobs"], unlabeled, word);
    assert.deepEqual([found.backends["local-logprobs"].matched, found.backends["local-logprobs"].gate_refusals, found.ambiguous], [0, 0, 0], word);
    // The word is kept as it was read.
    assert.equal(hindsightRecord(notAsked(word)).gate_action, word);
  }
  // allow and ask are the two words that say the gate did not refuse.
  for (const word of ["allow", "ask"]) assert.deepEqual(localCounts([notAsked(word)]), labeled, word);
  // deny, redirect and block are the three refusals.
  for (const word of ["deny", "redirect", "block"]) assert.deepEqual(localCounts([notAsked(word)]), { ...NO_COUNTS, total: 1, gate_refusals: 1 }, word);
  // A word that is not known beside a refusal is no conflict: the refusal stands.
  for (const order of [[notAsked("deny"), notAsked("custom")], [notAsked("custom"), notAsked("deny")]]) {
    const found = hindsightAggregate(order);
    assert.deepEqual([found.ambiguous, found.backends["local-logprobs"]], [0, { ...NO_COUNTS, total: 1, gate_refusals: 1 }]);
  }
  // A word that is not known beside ask: the gate is known from ask.
  assert.deepEqual(localCounts([notAsked("custom"), notAsked("ask")]), labeled);
  // And a refusal beside allow is still a conflict.
  assert.deepEqual(localCounts([notAsked("block"), notAsked("allow")]), unlabeled);
  assert.equal(hindsightAggregate([notAsked("block"), notAsked("allow")]).ambiguous, 1);
});

test("an id is compared whole: two long ids that start the same are two evaluations, and each takes its own outcome", () => {
  const long = (end) => `${"x".repeat(150)}-${end}`;
  // In turn, one field differs only after its first 150 characters.
  const fields = { environment: "lab", incident_id: "inc_demo-1", option: "opt-1", target: "kafkatopic/orders" };
  for (const field of ["option", "target", "environment", "incident_id"]) {
    const rows = [
      scored("opt-1", 80, { ...fields, [field]: long("a"), correlation_id: "cor_one-1" }),
      scored("opt-1", 30, { ...fields, [field]: long("b"), correlation_id: "cor_two-1" }),
    ];
    // No field is cut.
    assert.deepEqual(rows.map((row) => hindsightRecord(row)[field]), [long("a"), long("b")], field);
    const outcomes = [
      { ...fields, [field]: long("a"), hindsight_outcome: "resolved" },
      { ...fields, [field]: long("b"), hindsight_outcome: "ruled_out" },
    ];
    for (const list of [outcomes, [...outcomes].reverse()]) {
      const joined = joinHindsightOutcomes(rows, list);
      assert.deepEqual(joined.map((row) => [row[field], row.hindsight_outcome]), [[long("a"), "resolved"], [long("b"), "ruled_out"]], field);
      const found = hindsightAggregate(joined);
      // 0.8 resolved and 0.3 ruled out: (0.04 + 0.09) / 2 = 0.065.
      assert.deepEqual([found.duplicates_dropped, found.ambiguous], [0, 0], field);
      assert.deepEqual(found.backends["local-logprobs"], { total: 2, matched: 2, unknown: 0, gate_refusals: 0, resolved: 1, ruled_out: 1, overconfident: 0, solves_brier: 0.065 }, field);
    }
  }
  // Both the option and the target are long and start the same.
  const both = [
    scored(long("a"), 80, { target: long("a"), hindsight_outcome: "resolved" }),
    scored(long("b"), 30, { target: long("b"), hindsight_outcome: "ruled_out" }),
  ];
  assert.deepEqual(localCounts(both), { total: 2, matched: 2, unknown: 0, gate_refusals: 0, resolved: 1, ruled_out: 1, overconfident: 0, solves_brier: 0.065 });
  // Two records with no option, told only by correlation ids that start the same: two evaluations.
  const cut = hindsightAggregate([bare(long("a"), 40), bare(long("b"), 40)]);
  assert.deepEqual([cut.duplicates_dropped, cut.backends["local-logprobs"].total], [0, 2]);
  assert.equal(hindsightRecord(bare(long("a"), 40)).correlation_id, long("a"));
  // The operator word is kept whole too, so a longer word is not read as not-asked.
  assert.equal(hindsightRecord(scored("opt-1", 80, {}, { operator: `${"not-asked"}-and-more-than-sixteen` })).operator, "not-asked-and-more-than-sixteen");
});

test("a character inside an id never makes two evaluations one, and never hands an outcome to another record", () => {
  // Each pair is two sets of fields that give the same text when they are put end to end with a separator.
  const pairs = [
    [{ option: "a\u0001b", target: "c" }, { option: "a", target: "b\u0001c" }],
    [{ option: "a\u0002b", target: "c" }, { option: "a", target: "b\u0002c" }],
    [{ option: "a,b", target: "c" }, { option: "a", target: "b,c" }],
    [{ option: 'a","b', target: "c" }, { option: "a", target: 'b","c' }],
    [{ option: 'a"', target: ',"c' }, { option: 'a",', target: '"c' }],
    [{ environment: "lab\u0001inc_demo-1", incident_id: "x" }, { environment: "lab", incident_id: "inc_demo-1\u0001x" }],
    [{ incident_id: "inc\u0001opt", option: "t" }, { incident_id: "inc", option: "opt\u0001t" }],
  ];
  for (const [left, right] of pairs) {
    const name = JSON.stringify([left, right]);
    const rows = [scored("opt-1", 80, { correlation_id: "cor_one-1", ...left }), scored("opt-1", 30, { correlation_id: "cor_two-1", ...right })];
    const plain = hindsightAggregate(rows.map((row, i) => ({ ...row, hindsight_outcome: i === 0 ? "resolved" : "ruled_out" })));
    assert.deepEqual([plain.duplicates_dropped, plain.ambiguous, plain.backends["local-logprobs"].total, plain.backends["local-logprobs"].matched], [0, 0, 2, 2], name);
    const identity = (row) => ({ environment: row.environment, incident_id: row.incident_id, option: row.option, target: row.target });
    const outcomes = [{ ...identity(rows[0]), hindsight_outcome: "resolved" }, { ...identity(rows[1]), hindsight_outcome: "ruled_out" }];
    for (const list of [outcomes, [...outcomes].reverse()]) {
      const joined = joinHindsightOutcomes(rows, list);
      assert.deepEqual(joined.map((row) => row.hindsight_outcome), ["resolved", "ruled_out"], name);
      assert.deepEqual(joined.map(identity), rows.map(identity), name);
      assert.deepEqual(localCounts(joined), { total: 2, matched: 2, unknown: 0, gate_refusals: 0, resolved: 1, ruled_out: 1, overconfident: 0, solves_brier: 0.065 }, name);
    }
    // An outcome for one of the two is not an outcome for the other.
    assert.deepEqual(joinHindsightOutcomes(rows, [outcomes[0]]).map((row) => row.hindsight_outcome), ["resolved", undefined], name);
  }
  // Records that lack a field and share a correlation id: the fields they have still tell them apart.
  const lacking = hindsightAggregate([
    bare("cor_same-1", 40, { option: "\u0001", target: "" }),
    bare("cor_same-1", 40, { option: "", target: "\u0001" }),
    bare("cor\u0002x", 40, { target: "t" }),
    bare("x", 40, { target: "t\u0002cor" }),
  ]);
  assert.deepEqual([lacking.duplicates_dropped, lacking.backends["local-logprobs"].total], [0, 4]);
  // The same fields are still one evaluation.
  const same = hindsightAggregate([scored("a\u0001b", 80, { target: 'c","d' }), scored("a\u0001b", 80, { target: 'c","d', correlation_id: "cor_two-1" })]);
  assert.deepEqual([same.duplicates_dropped, same.backends["local-logprobs"].total], [1, 1]);
});

test("an outcome is joined on environment, incident, option and target, and a correlation id alone joins nothing", () => {
  // One correlation id on three records: two targets in one environment, and another environment.
  const cor = "cor_shared-1";
  const rows = [
    scored("opt-1", 80, { correlation_id: cor, target: "kafkatopic/orders" }),
    scored("opt-1", 30, { correlation_id: cor, target: "kafkatopic/payments" }),
    scored("opt-1", 60, { correlation_id: cor, target: "kafkatopic/orders", environment: "stage" }),
  ];
  const outcome = (extra) => ({ environment: "lab", incident_id: "inc_demo-1", option: "opt-1", target: "kafkatopic/orders", correlation_id: cor, hindsight_outcome: "resolved", ...extra });
  const outcomes = [outcome({}), outcome({ target: "kafkatopic/payments", hindsight_outcome: "ruled_out" })];
  const identity = (row) => [row.environment, row.incident_id, row.option, row.target, row.correlation_id];
  for (const list of [outcomes, [...outcomes].reverse()]) {
    const joined = joinHindsightOutcomes(rows, list);
    // What each record says it scored is as it was.
    assert.deepEqual(joined.map(identity), rows.map(identity));
    assert.deepEqual(joined.map((row) => row.hindsight_outcome), ["resolved", "ruled_out", undefined]);
    // 0.8 resolved and 0.3 ruled out: (0.04 + 0.09) / 2 = 0.065. The record of the other environment has no outcome.
    assert.deepEqual(localCounts(joined), { total: 3, matched: 2, unknown: 1, gate_refusals: 0, resolved: 1, ruled_out: 1, overconfident: 0, solves_brier: 0.065 });
  }
  assert.deepEqual(rows.map((row) => Object.hasOwn(row, "hindsight_outcome")), [false, false, false], "the records given are not changed");

  const one = [rows[0]];
  const unlabeled = { ...NO_COUNTS, total: 1, unknown: 1 };
  const check = (list, word, name) => {
    for (const order of [list, [...list].reverse()]) {
      const joined = joinHindsightOutcomes(one, order);
      assert.deepEqual(joined.map(identity), one.map(identity), name);
      assert.equal(joined[0].hindsight_outcome, word, name);
      assert.deepEqual(localCounts(joined), word === "resolved" ? { ...NO_COUNTS, total: 1, matched: 1, resolved: 1, solves_brier: 0.04 } : unlabeled, name);
      assert.equal(hindsightAggregate(joined).ambiguous, word === "ambiguous" ? 1 : 0, name);
    }
  };
  // Two outcomes for one record: neither wins.
  check([outcome({}), outcome({ hindsight_outcome: "ruled_out" })], "ambiguous", "two outcome words");
  // An outcome for another correlation id.
  check([outcome({ correlation_id: "cor_other-1" })], "ambiguous", "another correlation id");
  check([outcome({}), outcome({ correlation_id: "cor_other-1" })], "ambiguous", "one of two has another correlation id");
  // An outcome that lacks one of the four is not used, whatever its correlation id.
  for (const lacks of HINDSIGHT_IDENTITY_FIELDS) {
    const { [lacks]: _dropped, ...partial } = outcome({});
    check([partial], undefined, `an outcome with no ${lacks}`);
    check([{ ...partial, [lacks]: "" }], undefined, `an outcome with an empty ${lacks}`);
  }
  check([outcome({ option: "opt-2" })], undefined, "another option");
  check([outcome({ hindsight_outcome: "fixed" })], undefined, "an outcome word that is not known");
  check([null, "resolved", 7], undefined, "not an outcome");
  // No correlation id on one side, or the same word twice, or no outcome known beside one: a match.
  check([outcome({ correlation_id: undefined })], "resolved", "an outcome with no correlation id");
  check([outcome({}), outcome({})], "resolved", "the same outcome twice");
  check([outcome({}), outcome({ hindsight_outcome: "unknown" })], "resolved", "an unknown beside an outcome");
  check([outcome({ hindsight_outcome: "unknown" })], undefined, "an unknown outcome");
  // A record with no option and no target takes nothing, not even from its own correlation id.
  const today = [bare(cor, 80)];
  const still = joinHindsightOutcomes(today, [outcome({})]);
  assert.deepEqual(still, today);
  assert.deepEqual(localCounts(still), unlabeled);
  // An outcome the record already carries is held against the one that is joined.
  assert.equal(joinHindsightOutcomes([{ ...rows[0], hindsight_outcome: "ruled_out" }], [outcome({})])[0].hindsight_outcome, "ambiguous");
  assert.deepEqual(joinHindsightOutcomes(rows, undefined), rows);
  assert.deepEqual(joinHindsightOutcomes(undefined, outcomes), []);
});

test("records in memory that share a correlation id keep what each one scored, and each takes its own outcome", async () => {
  const dir = await tempDir();
  const memory = path.join(dir, "memory");
  const cor = "cor_shared-1";
  const line = (environment, target, solves) => JSON.stringify({
    at: "2026-03-04T10:00:00.000Z", session_id: "session-1", source: "cli", environment, correlation_id: cor, incident_id: "inc_demo-1", kind: "option-eval", gate_action: "ask",
    option: "opt-1", target, option_eval: { backend: "local-logprobs", risk_pct: 50, solves_pct: solves, operator: "approved" },
  });
  const folder = path.join(memory, "traces", "2026-03");
  await mkdir(folder, { recursive: true });
  await writeFile(path.join(folder, "session-1.jsonl"), `${line("lab", "kafkatopic/orders", 80)}\n${line("lab", "kafkatopic/payments", 30)}\n${line("stage", "kafkatopic/orders", 60)}\n`);
  const outcome = (target, word) => ({ environment: "lab", incident_id: "inc_demo-1", correlation_id: cor, option: "opt-1", target, hindsight_outcome: word });
  const outcomes = [outcome("kafkatopic/orders", "resolved"), outcome("kafkatopic/payments", "ruled_out")];
  const told = (rows) => rows.map((row) => [row.environment, row.incident_id, row.option, row.target, row.hindsight_outcome ?? null].join(" ")).sort();
  const expected = [
    "lab inc_demo-1 opt-1 kafkatopic/orders resolved",
    "lab inc_demo-1 opt-1 kafkatopic/payments ruled_out",
    "stage inc_demo-1 opt-1 kafkatopic/orders ",
  ];
  for (const list of [outcomes, [...outcomes].reverse()]) {
    const rows = await readHindsightRecords(memory, { outcomes: list });
    assert.deepEqual(told(rows), expected);
    // 0.8 resolved and 0.3 ruled out: (0.04 + 0.09) / 2 = 0.065.
    assert.deepEqual(localCounts(rows), { total: 3, matched: 2, unknown: 1, gate_refusals: 0, resolved: 1, ruled_out: 1, overconfident: 0, solves_brier: 0.065 });
  }
});

test("the records a scored question leaves in memory are read back and counted by the command, and only a record that says what it scored takes an outcome", async () => {
  const dir = await tempDir();
  const memory = path.join(dir, "memory");
  const when = new Date("2026-03-04T10:00:00.000Z");
  const scores = [
    ["cor_aaaaaaaa1", "lab", "ask", 80, "approved"],
    ["cor_bbbbbbbb1", "lab", "ask", 70, "rejected"],
    ["cor_cccccccc1", "lab", "deny", 90, "not-asked"],
    ["cor_dddddddd1", "stage", "ask", 60, "approved"],
    // The operator was not asked and no gate word was kept: not a refusal.
    ["cor_eeeeeeee1", "lab", undefined, 90, "not-asked"],
  ];
  for (const [correlationId, environment, gateAction, solves, operator] of scores) {
    const written = await recordOptionEval({
      actionDir: memory, traceDir: memory, source: "cli", sessionId: "session-1", environment, correlationId, incidentId: "inc_demo-1", gateAction, now: when,
      optionEval: { backend: "local-logprobs", option_count: 2, selectable_count: 1, risk_pct: 50, solves_pct: solves, epistemic_cap_pct: 90, operator },
    });
    assert.deepEqual(written, { trace: true, action: true });
  }
  const outcome = (correlationId, option, word) => ({ environment: "lab", incident_id: "inc_demo-1", correlation_id: correlationId, option, target: "pod/lab-broker-0", hindsight_outcome: word });
  const outcomes = [
    // For records that are in memory, by their correlation ids.
    outcome("cor_aaaaaaaa1", "opt-1", "resolved"),
    outcome("cor_bbbbbbbb1", "opt-2", "ruled_out"),
    // With a correlation id and nothing else to tell the record by.
    { correlation_id: "cor_dddddddd1", option: "opt-3", target: "pod/lab-broker-0", hindsight_outcome: "resolved" },
    // For the two records that are added below.
    outcome("cor_ffffffff1", "opt-4", "resolved"),
    outcome("cor_gggggggg1", "opt-5", "ruled_out"),
  ];
  // A record as it is written today has no option and no target. A correlation id is not
  // enough to give it an outcome, so nothing is labeled and no record is changed.
  const today = await readHindsightRecords(memory, { outcomes });
  assert.equal(today.length, 10, "a trace line and an action row for each of five scores");
  for (const row of today) assert.deepEqual([Object.hasOwn(row, "option"), Object.hasOwn(row, "target"), Object.hasOwn(row, "hindsight_outcome")], [false, false, false]);
  assert.deepEqual(today, await readHindsightRecords(memory));
  const unlabeled = hindsightAggregate(today);
  assert.deepEqual([unlabeled.duplicates_dropped, unlabeled.ambiguous], [5, 0]);
  // The one gate refusal is the record with the gate word deny.
  assert.deepEqual(unlabeled.backends["local-logprobs"], { total: 5, matched: 0, unknown: 4, gate_refusals: 1, resolved: 0, ruled_out: 0, overconfident: 0, solves_brier: "unavailable" });

  // Two trace lines that say what was scored, as issue 97 will write them.
  const line = (correlationId, option, solves) => JSON.stringify({
    at: when.toISOString(), session_id: "session-2", source: "cli", environment: "lab", correlation_id: correlationId, incident_id: "inc_demo-1", kind: "option-eval", gate_action: "ask",
    option, target: "pod/lab-broker-0", option_eval: { backend: "local-logprobs", risk_pct: 50, solves_pct: solves, operator: "approved" },
  });
  await writeFile(path.join(memory, "traces", "2026-03", "session-2.jsonl"), `${line("cor_ffffffff1", "opt-4", 80)}\n${line("cor_gggggggg1", "opt-5", 70)}\n`);
  const all = await readHindsightRecords(memory, { outcomes });
  assert.equal(all.length, 12);
  assert.deepEqual(all.filter((row) => row.option !== undefined).map((row) => [row.correlation_id, row.option, row.target, row.hindsight_outcome]).sort(), [["cor_ffffffff1", "opt-4", "pod/lab-broker-0", "resolved"], ["cor_gggggggg1", "opt-5", "pod/lab-broker-0", "ruled_out"]]);
  const found = hindsightAggregate(all);
  assert.deepEqual([found.duplicates_dropped, found.ambiguous], [5, 0]);
  // 0.8 resolved and 0.7 ruled out: (0.04 + 0.49) / 2 = 0.265.
  assert.deepEqual(found.backends["local-logprobs"], { total: 7, matched: 2, unknown: 4, gate_refusals: 1, resolved: 1, ruled_out: 1, overconfident: 1, solves_brier: 0.265 });
  // With no outcomes file nothing is labeled.
  assert.deepEqual(hindsightAggregate(await readHindsightRecords(memory)).backends["local-logprobs"], { total: 7, matched: 0, unknown: 6, gate_refusals: 1, resolved: 0, ruled_out: 0, overconfident: 0, solves_brier: "unavailable" });
  // One environment only.
  assert.equal(hindsightAggregate(await readHindsightRecords(memory, { environment: "stage", outcomes })).backends["local-logprobs"].total, 1);
  assert.deepEqual(await readHindsightRecords(path.join(dir, "no-memory")), []);

  const outcomesFile = path.join(dir, "outcomes.json");
  await writeFile(outcomesFile, JSON.stringify(outcomes));
  const { out, err, io } = collect();
  assert.equal(await main(["--hindsight-memory", memory, "--hindsight-outcomes", outcomesFile, "--json"], io), 0);
  assert.deepEqual(err, []);
  assert.deepEqual(JSON.parse(out[0]).hindsight, found);
  const plain = collect();
  assert.equal(await main(["--hindsight-memory", memory, "--hindsight-env", "lab", "--hindsight-outcomes", outcomesFile], plain.io), 0);
  assert.match(plain.out.join("\n"), /Hindsight, local-logprobs: 6 evaluations, 2 with an outcome \(1 resolved, 1 ruled out\), 3 unknown, 1 gate refusals, 1 overconfident, Solves Brier 0\.265\./);
  assert.match(plain.out.join("\n"), /Hindsight: 4 duplicate record\(s\) dropped, 0 evaluation\(s\) left unlabeled as ambiguous\./);
  // The memory folder is only read.
  assert.equal((await readHindsightRecords(memory, { outcomes })).length, 12);
});

