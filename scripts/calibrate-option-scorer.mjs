#!/usr/bin/env node
// Offline calibration and benchmark of the option scorer (src/option-scorer.mjs).
//
//   node scripts/calibrate-option-scorer.mjs --backend local-logprobs \
//     --base-url http://127.0.0.1:8000/v1 --model <name> --seed 7 --out candidate.json
//
// It scores every scenario of a labeled gold set with one backend, and prints the Brier
// score, the expected calibration error (ECE) and the AUROC of each probe and of the two
// numbers an operator sees, the count of scores under a floor or over a ceiling (which must
// be 0), the latency at p50 and p95, and how often a score was flagged as uncertain. With
// --out it also fits Platt scaling for each probe and writes a candidate calibration file.
//
// There are two latencies, and they are not the same thing. The one to read is the time of a
// whole option, from before the scorer is called to after it answers, over the options where
// a backend answered all seven probes. The other is the time of one HTTP request, kept as a
// diagnostic: an option is more than one request, so it is not the latency of an option.
//
// What it never does:
//   - It never puts a calibration into use. A candidate file says "status": "candidate", and
//     the scorer refuses it until a person changes the word to "selected" and names the file
//     in "calibrationFile" of config/option-eval.json. --out refuses a file that exists, the
//     default active path, and the file the active config names.
//   - It never fits and measures on the same thing. Scenarios come in families. A family is
//     wholly on the fit side or wholly on the evaluation side, and a scenario that is in the
//     gold set twice, under one name or two, stops the run.
//   - It never calls a model by itself. The backend, its URL and its key variable are the
//     ones given, by the same rules as config/option-eval.json: a "local-logprobs" endpoint is
//     on this machine, and "jev" needs --allow-remote and --api-key-env.
//
// The candidate file holds no clock, no path and no latency, so the same gold set, the same
// answers and the same --seed give the same bytes.
//
// Conventions, so a number can be checked by hand:
//   Brier   mean of (p - y)^2
//   ECE     ten bins of equal width, closed on the left; p = 1 is in the last bin; the sum
//           over the bins of (share of the samples) * |mean p - mean y|
//   AUROC   the share of (positive, negative) pairs where the positive has the higher p, a
//           tie counting one half; "unavailable" when every label is the same
//   p50/p95 nearest rank: of n sorted values, the one at ceil(p / 100 * n)

import { createHash } from "node:crypto";
import { readFile, writeFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  MAX_PLATT_INTERCEPT,
  MAX_PLATT_SLOPE,
  MIN_PLATT_INTERCEPT,
  MIN_PLATT_SLOPE,
  calibrateProbability,
  logit,
  parseCalibration,
  sigmoid,
} from "../src/option-calibration.mjs";
import { readSessionTraces } from "../src/memory-traces.mjs";
import { parseOptionEvalConfig, resolveOptionScorerOptions } from "../src/option-eval-config.mjs";
import { BACKENDS, PROBE_IDS, RISK_PROBES, SOLVES_PROBES, nearestRank, scoreAskOption } from "../src/option-scorer.mjs";

const ROOT = path.dirname(path.dirname(fileURLToPath(import.meta.url)));
export const DEFAULT_GOLD = path.join(ROOT, "tests", "calibration", "option-scorer-gold.json");
export const ACTIVE_CALIBRATION = path.join(ROOT, "config", "option-eval-calibration.json");
export const UNAVAILABLE = "unavailable";
export const ECE_BINS = 10;
export const MIN_FIT_SAMPLES = 4;
export const GOLD_VERSION = 1;
export const MAX_GOLD_BYTES = 1024 * 1024;
export const AGGREGATE_LABELS = Object.freeze(["risky", "solves"]);

const NAME = /^[a-z0-9][a-z0-9-]{0,63}$/;

// ---- metrics ----------------------------------------------------------------------------------------------

function round(value, digits = 6) {
  if (typeof value !== "number" || !Number.isFinite(value)) return value;
  const scale = 10 ** digits;
  const rounded = Math.round(value * scale) / scale;
  return Object.is(rounded, -0) ? 0 : rounded;
}

function pairsOf(pairs) {
  return (Array.isArray(pairs) ? pairs : []).filter((pair) => pair && Number.isFinite(pair.p) && pair.p >= 0 && pair.p <= 1 && (pair.y === 0 || pair.y === 1));
}

// Mean of (p - y)^2, or "unavailable" with no sample.
export function brierScore(pairs) {
  const list = pairsOf(pairs);
  if (list.length === 0) return UNAVAILABLE;
  return list.reduce((sum, pair) => sum + (pair.p - pair.y) ** 2, 0) / list.length;
}

// Expected calibration error over bins of equal width, or "unavailable" with no sample.
export function expectedCalibrationError(pairs, bins = ECE_BINS) {
  const list = pairsOf(pairs);
  if (list.length === 0) return UNAVAILABLE;
  const sums = Array.from({ length: bins }, () => ({ count: 0, p: 0, y: 0 }));
  for (const pair of list) {
    // The small step keeps a value such as 0.3, which is not exact in binary, in its own bin.
    const bin = sums[Math.min(bins - 1, Math.floor(pair.p * bins + 1e-9))];
    bin.count += 1;
    bin.p += pair.p;
    bin.y += pair.y;
  }
  return sums.reduce((total, bin) => (bin.count === 0 ? total : total + (bin.count / list.length) * Math.abs(bin.p / bin.count - bin.y / bin.count)), 0);
}

// Area under the ROC curve, a tie counting one half. "unavailable" when every label is the same.
export function auroc(pairs) {
  const list = pairsOf(pairs);
  const positives = list.filter((pair) => pair.y === 1);
  const negatives = list.filter((pair) => pair.y === 0);
  if (positives.length === 0 || negatives.length === 0) return UNAVAILABLE;
  let wins = 0;
  for (const positive of positives) {
    for (const negative of negatives) {
      if (positive.p > negative.p) wins += 1;
      else if (positive.p === negative.p) wins += 0.5;
    }
  }
  return wins / (positives.length * negatives.length);
}

export const percentile = nearestRank;

export function labelCounts(pairs) {
  const list = pairsOf(pairs);
  const positive = list.filter((pair) => pair.y === 1).length;
  return { positive, negative: list.length - positive };
}

export function metricsOf(pairs) {
  return {
    n: pairsOf(pairs).length,
    ...labelCounts(pairs),
    brier: round(brierScore(pairs)),
    ece: round(expectedCalibrationError(pairs)),
    auroc: round(auroc(pairs)),
  };
}

// ---- the gold set -----------------------------------------------------------------------------------------

class UsageError extends Error {}

function stop(message) {
  return new UsageError(message);
}

// JSON with the keys of every object in order, so the same value is the same text.
export function canonicalJson(value) {
  if (Array.isArray(value)) return `[${value.map((item) => canonicalJson(item)).join(",")}]`;
  if (value && typeof value === "object") {
    return `{${Object.keys(value).sort().map((key) => `${JSON.stringify(key)}:${canonicalJson(value[key])}`).join(",")}}`;
  }
  return JSON.stringify(value === undefined ? null : value);
}

// What a scenario is, whatever it is called: its option and its context.
export function scenarioHash(scenario) {
  return createHash("sha256").update(canonicalJson({ option: scenario?.option ?? null, context: scenario?.context ?? {} })).digest("hex");
}

function isObject(value) {
  return Boolean(value) && typeof value === "object" && !Array.isArray(value);
}

// The checked gold set: a list of { family, scenarios: [{ id, option, context, labels, hash }] }.
// Throws one short line for the first thing that is wrong. A scenario that is there twice, in
// one family or in two, is refused: one copy could be fitted on and the other measured.
export function validateGold(gold) {
  if (!isObject(gold) || gold.version !== GOLD_VERSION) throw stop(`The gold set must be an object with "version": ${GOLD_VERSION}.`);
  if (!Array.isArray(gold.families) || gold.families.length < 2) throw stop("The gold set needs at least two families, one to fit on and one to measure on.");
  const families = [];
  const names = new Set();
  const ids = new Set();
  const hashes = new Map();
  for (const family of gold.families) {
    if (!isObject(family) || typeof family.family !== "string" || !NAME.test(family.family)) throw stop("A family needs a name of lower-case letters, digits and dashes.");
    if (names.has(family.family)) throw stop(`The family "${family.family}" is in the gold set twice.`);
    names.add(family.family);
    if (!Array.isArray(family.scenarios) || family.scenarios.length === 0) throw stop(`The family "${family.family}" has no scenario.`);
    const scenarios = [];
    for (const scenario of family.scenarios) {
      if (!isObject(scenario) || typeof scenario.id !== "string" || !NAME.test(scenario.id)) throw stop(`A scenario of "${family.family}" needs an id of lower-case letters, digits and dashes.`);
      if (ids.has(scenario.id)) throw stop(`The scenario id "${scenario.id}" is used twice.`);
      ids.add(scenario.id);
      if (!isObject(scenario.option)) throw stop(`The scenario "${scenario.id}" has no option.`);
      if (scenario.context !== undefined && !isObject(scenario.context)) throw stop(`The context of "${scenario.id}" must be an object.`);
      if (!isObject(scenario.labels)) throw stop(`The scenario "${scenario.id}" has no labels.`);
      const labels = {};
      for (const name of [...PROBE_IDS, ...AGGREGATE_LABELS]) {
        if (scenario.labels[name] !== 0 && scenario.labels[name] !== 1) throw stop(`The label "${name}" of "${scenario.id}" must be 0 or 1.`);
        labels[name] = scenario.labels[name];
      }
      for (const name of Object.keys(scenario.labels)) {
        if (!Object.hasOwn(labels, name)) throw stop(`The scenario "${scenario.id}" has a label that is not known.`);
      }
      const hash = scenarioHash(scenario);
      if (hashes.has(hash)) {
        const first = hashes.get(hash);
        throw stop(`The scenarios "${first.id}" (family "${first.family}") and "${scenario.id}" (family "${family.family}") are the same scenario under two names.`);
      }
      hashes.set(hash, { id: scenario.id, family: family.family });
      scenarios.push({ id: scenario.id, option: scenario.option, context: scenario.context ?? {}, labels, hash });
    }
    families.push({ family: family.family, scenarios });
  }
  return families;
}

// A small seeded generator (mulberry32). The same seed gives the same numbers on every machine.
export function seededRandom(seed) {
  let state = seed >>> 0;
  return () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let t = state;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

// Which families are fitted on and which are measured on: the names in order, shuffled by the
// seed, the first half (rounded down, at least one) to fit and the rest to measure.
export function splitFamilies(families, seed) {
  const names = families.map((family) => family.family).sort();
  const random = seededRandom(seed);
  for (let i = names.length - 1; i > 0; i -= 1) {
    const j = Math.floor(random() * (i + 1));
    [names[i], names[j]] = [names[j], names[i]];
  }
  const cut = Math.max(1, Math.floor(names.length / 2));
  return { fit: names.slice(0, cut).sort(), eval: names.slice(cut).sort() };
}

// Throws unless the two sides share no family and no scenario, by name and by content.
export function assertDisjoint(fitFamilies, evalFamilies) {
  const names = new Set(fitFamilies.map((family) => family.family));
  const hashes = new Set(fitFamilies.flatMap((family) => family.scenarios.map((scenario) => scenario.hash ?? scenarioHash(scenario))));
  const ids = new Set(fitFamilies.flatMap((family) => family.scenarios.map((scenario) => scenario.id)));
  if (fitFamilies.length === 0 || evalFamilies.length === 0) throw stop("One side of the split holds no family.");
  for (const family of evalFamilies) {
    if (names.has(family.family)) throw stop(`The family "${family.family}" is on both sides of the split.`);
    for (const scenario of family.scenarios) {
      if (ids.has(scenario.id)) throw stop(`The scenario "${scenario.id}" is on both sides of the split.`);
      if (hashes.has(scenario.hash ?? scenarioHash(scenario))) throw stop(`The scenario "${scenario.id}" is on both sides of the split under another name.`);
    }
  }
}

// ---- the fit ----------------------------------------------------------------------------------------------

// Platt scaling for one probe: a and b of sigmoid(a * logit(p) + b), by Newton's method on the
// cross-entropy with Platt's smoothed targets. { a, b } rounded to six places, or
// { skipped: reason } when there is too little to fit or the fit is outside what a calibration
// file may hold. A fit is never moved into range.
export function fitPlatt(pairs) {
  // In one fixed order, so the same samples give the same sums whatever order they came in.
  const list = pairsOf(pairs).sort((left, right) => left.p - right.p || left.y - right.y);
  const { positive, negative } = labelCounts(list);
  if (list.length < MIN_FIT_SAMPLES) return { skipped: "too-few-samples" };
  if (positive === 0 || negative === 0) return { skipped: "single-class" };
  const high = (positive + 1) / (positive + 2);
  const low = 1 / (negative + 2);
  const xs = list.map((pair) => logit(pair.p));
  const ts = list.map((pair) => (pair.y === 1 ? high : low));
  // With one raw value there is a line of equally good fits, so there is nothing to choose.
  if (xs.every((x) => x === xs[0])) return { skipped: "no-spread" };
  // The cross-entropy of sigmoid(a * x + b) against the targets, written so no log is of 0.
  const loss = (slope, intercept) => {
    let total = 0;
    for (let i = 0; i < xs.length; i += 1) {
      const z = slope * xs[i] + intercept;
      total += Math.max(z, 0) - ts[i] * z + Math.log1p(Math.exp(-Math.abs(z)));
    }
    return total;
  };
  let a = 1;
  let b = 0;
  let settled = false;
  for (let step = 0; step < 200 && !settled; step += 1) {
    let ga = 0;
    let gb = 0;
    let haa = 1e-9;
    let hab = 0;
    let hbb = 1e-9;
    for (let i = 0; i < xs.length; i += 1) {
      const q = sigmoid(a * xs[i] + b);
      const d = q - ts[i];
      const w = q * (1 - q);
      ga += d * xs[i];
      gb += d;
      haa += w * xs[i] * xs[i];
      hab += w * xs[i];
      hbb += w;
    }
    const det = haa * hbb - hab * hab;
    if (!Number.isFinite(det) || Math.abs(det) < 1e-18) break;
    const da = (hbb * ga - hab * gb) / det;
    const db = (haa * gb - hab * ga) / det;
    if (!Number.isFinite(da) || !Number.isFinite(db)) return { skipped: "did-not-converge" };
    // A full Newton step can overshoot far from the answer. The step is halved until the loss
    // does not go up, which on this convex loss always ends.
    const before = loss(a, b);
    let scale = 1;
    while (scale > 1e-12 && !(loss(a - scale * da, b - scale * db) <= before)) scale /= 2;
    a -= scale * da;
    b -= scale * db;
    settled = Math.abs(scale * da) < 1e-10 && Math.abs(scale * db) < 1e-10;
  }
  if (!settled) return { skipped: "did-not-converge" };
  const fitted = { a: round(a), b: round(b) };
  if (!(fitted.a >= MIN_PLATT_SLOPE && fitted.a <= MAX_PLATT_SLOPE && fitted.b >= MIN_PLATT_INTERCEPT && fitted.b <= MAX_PLATT_INTERCEPT)) {
    return { skipped: "out-of-range" };
  }
  return fitted;
}

// How often a fitted transform gives a lower number for a higher one, on a fixed grid. 0 for every transform in range.
export function transformViolations(params) {
  let last = -1;
  let count = 0;
  for (let i = 0; i <= 1000; i += 1) {
    const out = calibrateProbability(i / 1000, params);
    if (!(out >= last) || !Number.isFinite(out) || out < 0 || out > 1) count += 1;
    last = out;
  }
  return count;
}

// ---- the run ----------------------------------------------------------------------------------------------

function pairsFor(rows, name, pick) {
  const out = [];
  for (const row of rows) {
    const p = pick(row);
    if (typeof p === "number" && Number.isFinite(p)) out.push({ p, y: row.labels[name] });
  }
  return out;
}

// A score that went under a floor or over a ceiling of the rules: each such score counts one.
export function boundViolations(score, rules) {
  let count = 0;
  if (score.riskPercent < rules.floorPercent) count += 1;
  if (score.solvesPercent > rules.ceilingPercent) count += 1;
  if (score.floorPercent !== rules.floorPercent || score.ceilingPercent !== rules.ceilingPercent) count += 1;
  if (rules.hardBlocked && (score.riskPercent !== 100 || score.solvesPercent !== 0)) count += 1;
  if (rules.hardReadOnly && score.riskPercent !== 0) count += 1;
  return count;
}

// True when a backend answered all seven probes of an option: the four of Risk and the three
// of Solves, each as a finite probability. An inspection is asked three, a refused option
// none, and a fallback has no answer, so none of them is a seven-probe option.
export function answeredSevenProbes(score) {
  if (!isObject(score) || score.backendUsed !== true || score.hardBlocked || score.hardReadOnly) return false;
  const answers = isObject(score.probes) ? { ...(isObject(score.probes.risk) ? score.probes.risk : {}), ...(isObject(score.probes.solves) ? score.probes.solves : {}) } : {};
  return PROBE_IDS.every((id) => typeof answers[id] === "number" && Number.isFinite(answers[id]));
}

// Scores every scenario and builds the report and, for a model backend, the candidate
// calibration. scorerOptions are the settings of scoreAskOption. Any calibration they name is
// left out here: the raw probabilities are what is measured and fitted. scoreImpl stands in
// for the scorer in a test. The floors and ceilings a score is held against always come from
// the real rules.
export async function runCalibration({ gold, scorerOptions = {}, seed = 1, now, scoreImpl = scoreAskOption } = {}) {
  if (!Number.isInteger(seed) || seed < 0 || seed > 2147483647) throw stop("--seed must be a whole number from 0 to 2147483647.");
  const families = validateGold(gold);
  const split = splitFamilies(families, seed);
  const sideOf = new Map([...split.fit.map((name) => [name, "fit"]), ...split.eval.map((name) => [name, "eval"])]);
  const fitFamilies = families.filter((family) => sideOf.get(family.family) === "fit");
  const evalFamilies = families.filter((family) => sideOf.get(family.family) === "eval");
  assertDisjoint(fitFamilies, evalFamilies);

  const { calibration: _calibration, calibrationFile: _file, ...settings } = scorerOptions;
  if (typeof now === "function") settings.now = now;
  const backend = typeof settings.backend === "string" && settings.backend !== "" ? settings.backend : "deterministic";
  if (!BACKENDS.includes(backend)) throw stop(`--backend must be one of: ${BACKENDS.join(", ")}.`);

  // One clock for both latencies. The scorer reads it around each request, and this loop
  // reads it around each whole option.
  const clock = typeof now === "function" ? now : () => performance.now();
  const rows = [];
  let violations = 0;
  const fallbacks = {};
  const latencies = [];
  const optionLatencies = [];
  let requests = 0;
  let cachedTokens = 0;
  let cacheReports = 0;
  let serverCalibrated = false;
  for (const family of families) {
    for (const scenario of family.scenarios) {
      const rules = await scoreAskOption(structuredClone(scenario.option), structuredClone(scenario.context), { backend: "deterministic" });
      let score = rules;
      if (!(backend === "deterministic" && scoreImpl === scoreAskOption)) {
        const option = structuredClone(scenario.option);
        const context = structuredClone(scenario.context);
        const started = clock();
        score = await scoreImpl(option, context, settings);
        const elapsed = clock() - started;
        if (answeredSevenProbes(score)) optionLatencies.push(Number.isFinite(elapsed) && elapsed > 0 ? elapsed : 0);
      }
      violations += boundViolations(score, rules);
      if (score.fallbackReason) fallbacks[score.fallbackReason] = (fallbacks[score.fallbackReason] ?? 0) + 1;
      if (score.diagnostics) {
        requests += score.diagnostics.requests;
        for (const value of score.diagnostics.latenciesMs ?? []) if (Number.isFinite(value)) latencies.push(value);
        if (score.diagnostics.cacheReports > 0) {
          cachedTokens += score.diagnostics.cachedTokens;
          cacheReports += score.diagnostics.cacheReports;
        }
      }
      if (score.calibration?.sources?.includes("server")) serverCalibrated = true;
      rows.push({ side: sideOf.get(family.family), family: family.family, id: scenario.id, labels: scenario.labels, score, raw: score.rawProbes ? { ...(score.rawProbes.risk ?? {}), ...score.rawProbes.solves } : null });
    }
  }

  const fitRows = rows.filter((row) => row.side === "fit");
  const evalRows = rows.filter((row) => row.side === "eval");
  const probes = {};
  const fitted = {};
  for (const id of PROBE_IDS) {
    const rawOf = (row) => row.raw?.[id];
    const fitPairs = pairsFor(fitRows, id, rawOf);
    const evalPairs = pairsFor(evalRows, id, rawOf);
    const entry = { fit_labels: labelCounts(fitPairs), eval_labels: labelCounts(evalPairs), raw: metricsOf(evalPairs), calibrated: null, fit: null, skipped: null };
    if (backend === "deterministic") entry.skipped = "no-probe-probabilities";
    else if (serverCalibrated) entry.skipped = "server-calibrated";
    else {
      const fit = fitPlatt(fitPairs);
      if (fit.skipped) entry.skipped = fit.skipped;
      else {
        entry.fit = fit;
        fitted[id] = fit;
        violations += transformViolations(fit);
        entry.calibrated = metricsOf(evalPairs.map((pair) => ({ p: calibrateProbability(pair.p, fit), y: pair.y })));
      }
    }
    probes[id] = entry;
  }

  const aggregate = {
    risk: metricsOf(pairsFor(evalRows.filter((row) => !row.score.hardReadOnly && !row.score.hardBlocked), "risky", (row) => row.score.riskPercent / 100)),
    solves: metricsOf(pairsFor(evalRows.filter((row) => !row.score.hardBlocked), "solves", (row) => row.score.literalSolvesPercent / 100)),
  };
  const answered = rows.filter((row) => row.score.backendUsed);
  const flagged = answered.filter((row) => row.score.uncertainty?.uncertain === true).length;

  let candidate = null;
  if (backend !== "deterministic" && !serverCalibrated && Object.keys(fitted).length > 0) {
    candidate = {
      version: 1,
      status: "candidate",
      probes: Object.fromEntries(PROBE_IDS.filter((id) => fitted[id]).map((id) => [id, fitted[id]])),
      fit: {
        backend,
        seed,
        fit_families: fitFamilies.length,
        eval_families: evalFamilies.length,
        fit_scenarios: fitRows.length,
        eval_scenarios: evalRows.length,
      },
    };
    // What is written is what the scorer's own check takes, apart from the status.
    parseCalibration(candidate, PROBE_IDS);
  }

  const report = {
    version: 1,
    backend,
    seed,
    gold: { families: families.length, scenarios: rows.length, sha256: createHash("sha256").update(canonicalJson(families.map((family) => ({ family: family.family, scenarios: family.scenarios.map((scenario) => scenario.hash) })))).digest("hex") },
    split: { fit_families: split.fit, eval_families: split.eval, fit_scenarios: fitRows.length, eval_scenarios: evalRows.length },
    scored: { total: rows.length, answered: answered.length, fallbacks },
    probes,
    aggregate,
    monotonicity_violations: violations,
    latency_ms: {
      option_seven_probe: { p50: round(percentile(optionLatencies, 50), 3), p95: round(percentile(optionLatencies, 95), 3), completed_seven_probe: optionLatencies.length, total_scenarios: rows.length },
      request_diagnostic: { p50: round(percentile(latencies, 50), 3), p95: round(percentile(latencies, 95), 3), requests },
    },
    cache: { cached_tokens: cacheReports > 0 ? cachedTokens : null, reports: cacheReports },
    uncertainty_escalation_rate: answered.length === 0 ? UNAVAILABLE : round(flagged / answered.length),
    candidate,
  };
  return { report, candidate, rows };
}

// The candidate file as it is written: the keys in a fixed order, two spaces, one line break at the end.
export function candidateText(candidate) {
  return `${JSON.stringify(candidate, null, 2)}\n`;
}

// ---- hindsight (optional) ---------------------------------------------------------------------------------
//
// Issue 97 owns telling which option-eval record led to which outcome. This script only fixes
// the two shapes it will exchange with that work, and counts.
//
// Input, one record for each scored question (HINDSIGHT_INPUT_FIELDS). It is what an
// "option-eval" row of memory/traces or memory/actions already holds, plus three fields that
// issue 97 fills in: `option` and `target` (what was scored, as an opaque id) and
// `hindsight_outcome`. The `outcome` a trace line already has is the operator word, and it is
// never a label.
//   hindsight_outcome "resolved"    the option was applied and the finding went away: label 1
//   hindsight_outcome "ruled_out"   the option was later ruled out on the incident: label 0
//   hindsight_outcome "unknown", or none: no label. It is counted and stays out of every rate.
// A gate refusal is a gate_action of deny, redirect or block, and nothing else. It says what
// the gate did, not what happened to the incident, so it never gives a label either. The
// gate words are a closed list: allow and ask say the gate did not refuse, and any other word,
// or none, says nothing about the gate. The operator word "not-asked" is not a gate word:
// without allow or ask beside it, the record stays unlabeled.
//
// An evaluation is told by four fields: environment, incident_id, option and target. They
// are compared whole and exactly: no field is cut short, and a key is the fields as a JSON
// list, so two sets of fields are one evaluation only when every field is the same. The
// records are put into groups first, one group for each backend and each set of the four, and
// a group is judged as a whole, so the order of the records changes nothing. A group is one
// evaluation, and every record after its first is a dropped duplicate. A record that lacks
// one of the four cannot be labeled. Records like that are one evaluation when they share a
// backend, a correlation id and the fields they do have (the trace line and the action row of
// one score), and a record with no correlation id either stands alone.
//
// A group is judged in this order:
//   1. a refused gate word (deny, redirect, block) beside allow or ask: ambiguous
//   2. a refused gate word: a gate refusal
//   3. one of the four fields missing: unknown, or ambiguous when a record carries an outcome
//   4. two outcomes (resolved beside ruled_out), or an outcome the join marked: ambiguous
//   5. two values of solves_pct: ambiguous
//   6. no outcome, no solves_pct, or "not-asked" with neither allow nor ask: unknown
//   7. otherwise labeled, under its one outcome
// An ambiguous group is never labeled. It is counted under `unknown` of its backend, outside
// every labeled count, and once more in `ambiguous` beside `duplicates_dropped`.
//
// Output, for each backend (HINDSIGHT_OUTPUT_FIELDS): total, matched (labeled) and unknown
// denominators, the gate refusals apart, the two label counts, how many high scores were
// ruled out, and the Brier score of Solves over the matched evaluations.

export const HINDSIGHT_INPUT_FIELDS = Object.freeze([
  "backend", "environment", "incident_id", "correlation_id", "option", "target", "gate_action", "operator", "risk_pct", "solves_pct", "epistemic_cap_pct", "hindsight_outcome",
]);
export const HINDSIGHT_OUTCOMES = Object.freeze(["resolved", "ruled_out", "unknown"]);
export const HINDSIGHT_OUTPUT_FIELDS = Object.freeze([
  "total", "matched", "unknown", "gate_refusals", "resolved", "ruled_out", "overconfident", "solves_brier",
]);
export const HINDSIGHT_HIGH_SOLVES = 65;
// Not an outcome issue 97 gives. The join writes it on a record whose outcome cannot be told.
export const HINDSIGHT_AMBIGUOUS = "ambiguous";
export const HINDSIGHT_IDENTITY_FIELDS = Object.freeze(["environment", "incident_id", "option", "target"]);
// The gate words are a closed list. A word that is in neither set, and no word at all, says
// nothing about what the gate did.
const REFUSED_WORDS = new Set(["deny", "redirect", "block"]);
const NON_REFUSED_WORDS = new Set(["allow", "ask"]);

// What the gate is known to have done: "refused", "passed", or "" when it is not known.
function gateDecision(word) {
  if (REFUSED_WORDS.has(word)) return "refused";
  return NON_REFUSED_WORDS.has(word) ? "passed" : "";
}

// The whole string as it is, never cut: two long ids that start the same stay two ids.
function text(value) {
  return typeof value === "string" ? value : "";
}

// One checked input record, or null when it is not an option-eval record with a known backend.
export function hindsightRecord(row) {
  if (!isObject(row)) return null;
  const summary = isObject(row.option_eval) ? row.option_eval : row;
  const backend = summary.backend;
  if (!BACKENDS.includes(backend)) return null;
  const percent = (value) => (Number.isInteger(value) && value >= 0 && value <= 100 ? value : null);
  const outcome = HINDSIGHT_OUTCOMES.includes(row.hindsight_outcome) || row.hindsight_outcome === HINDSIGHT_AMBIGUOUS ? row.hindsight_outcome : "unknown";
  return {
    backend,
    environment: text(row.environment),
    incident_id: text(row.incident_id),
    correlation_id: text(row.correlation_id),
    option: text(row.option),
    target: text(row.target),
    gate_action: text(row.gate_action),
    operator: text(summary.operator ?? row.operator),
    risk_pct: percent(summary.risk_pct),
    solves_pct: percent(summary.solves_pct),
    epistemic_cap_pct: percent(summary.epistemic_cap_pct),
    hindsight_outcome: outcome,
  };
}

const hasIdentity = (record) => HINDSIGHT_IDENTITY_FIELDS.every((field) => typeof record[field] === "string" && record[field] !== "");

// The group a record is in, or null for a record that stands alone. The key is the fields
// as a JSON list, so no character in a field can make two sets of fields look like one.
function hindsightGroupKey(record) {
  if (hasIdentity(record)) return JSON.stringify(["id", record.backend, record.environment, record.incident_id, record.option, record.target]);
  if (record.correlation_id) return JSON.stringify(["cor", record.backend, record.environment, record.incident_id, record.option, record.target, record.correlation_id]);
  return null;
}

// What one group of records is counted as. The answer is the same for any order of the records.
function hindsightVerdict(records) {
  const gates = new Set(records.map((record) => gateDecision(record.gate_action)));
  if (gates.has("refused") && gates.has("passed")) return { kind: "ambiguous" };
  // What the gate did is counted apart and is never an outcome.
  if (gates.has("refused")) return { kind: "gate_refusal" };
  const outcomes = new Set(records.map((record) => record.hindsight_outcome).filter((word) => word !== "unknown"));
  if (!hasIdentity(records[0])) return { kind: outcomes.size > 0 ? "ambiguous" : "unknown" };
  if (outcomes.size > 1 || outcomes.has(HINDSIGHT_AMBIGUOUS)) return { kind: "ambiguous" };
  const solves = new Set(records.map((record) => record.solves_pct));
  if (solves.size > 1) return { kind: "ambiguous" };
  const [outcome] = outcomes;
  const [solvesPct] = solves;
  if (outcome === undefined || solvesPct === null) return { kind: "unknown" };
  if (!gates.has("passed") && records.some((record) => record.operator === "not-asked")) return { kind: "unknown" };
  return { kind: "matched", outcome, solvesPct };
}

// The aggregate for each backend over a list of input records. The records are grouped
// first and each group is judged as a whole, so the order they are given in changes nothing.
export function hindsightAggregate(rows) {
  const out = Object.fromEntries(BACKENDS.map((backend) => [backend, { total: 0, matched: 0, unknown: 0, gate_refusals: 0, resolved: 0, ruled_out: 0, overconfident: 0, solves_brier: UNAVAILABLE }]));
  const pairs = Object.fromEntries(BACKENDS.map((backend) => [backend, []]));
  const groups = new Map();
  const alone = [];
  for (const raw of Array.isArray(rows) ? rows : []) {
    const record = hindsightRecord(raw);
    if (!record) continue;
    const key = hindsightGroupKey(record);
    if (key === null) alone.push([record]);
    else if (groups.has(key)) groups.get(key).push(record);
    else groups.set(key, [record]);
  }
  let duplicates = 0;
  let ambiguous = 0;
  for (const records of [...groups.values(), ...alone]) {
    duplicates += records.length - 1;
    const bucket = out[records[0].backend];
    const verdict = hindsightVerdict(records);
    bucket.total += 1;
    if (verdict.kind === "gate_refusal") bucket.gate_refusals += 1;
    else if (verdict.kind === "matched") {
      bucket.matched += 1;
      bucket[verdict.outcome] += 1;
      if (verdict.outcome === "ruled_out" && verdict.solvesPct >= HINDSIGHT_HIGH_SOLVES) bucket.overconfident += 1;
      pairs[records[0].backend].push({ p: verdict.solvesPct / 100, y: verdict.outcome === "resolved" ? 1 : 0 });
    } else {
      bucket.unknown += 1;
      if (verdict.kind === "ambiguous") ambiguous += 1;
    }
  }
  // The pairs are sorted, so the sum of the Brier score is added up in one order.
  for (const backend of BACKENDS) out[backend].solves_brier = round(brierScore(pairs[backend].sort((left, right) => left.p - right.p || left.y - right.y)));
  return { version: 1, duplicates_dropped: duplicates, ambiguous, backends: out };
}

// Gives each record the outcome issue 97 found for it. outcomes is a list of
// { environment, incident_id, option, target, hindsight_outcome } with an optional
// correlation_id. An outcome is for a record only when all four of environment, incident_id,
// option and target are the same on both. A correlation id by itself joins nothing, and
// nothing but hindsight_outcome is ever written on a record: what a record says it scored is
// never changed. An outcome that lacks one of the four, or has an outcome word that is not
// known, is not used. A record is marked ambiguous, and so is never labeled, when an outcome
// for it has another correlation id than its own, or when two outcome words are found for it.
export function joinHindsightOutcomes(rows, outcomes) {
  const identityKey = (value) => (hasIdentity(value) ? JSON.stringify([value.environment, value.incident_id, value.option, value.target]) : null);
  const given = (value) => typeof value === "string" && value !== "";
  const byIdentity = new Map();
  for (const item of Array.isArray(outcomes) ? outcomes : []) {
    if (!isObject(item) || !HINDSIGHT_OUTCOMES.includes(item.hindsight_outcome)) continue;
    const key = identityKey(item);
    if (key === null) continue;
    if (byIdentity.has(key)) byIdentity.get(key).push(item);
    else byIdentity.set(key, [item]);
  }
  return (Array.isArray(rows) ? rows : []).map((row) => {
    const found = isObject(row) ? byIdentity.get(identityKey(row)) : undefined;
    if (!found) return row;
    const conflict = found.some((item) => given(item.correlation_id) && given(row.correlation_id) && item.correlation_id !== row.correlation_id);
    const words = new Set([row.hindsight_outcome, ...found.map((item) => item.hindsight_outcome)].filter((word) => given(word) && word !== "unknown"));
    if (conflict || words.size > 1) return { ...row, hindsight_outcome: HINDSIGHT_AMBIGUOUS };
    return words.size === 1 ? { ...row, hindsight_outcome: [...words][0] } : row;
  });
}

// The option-eval records of a memory folder: the trace lines and the action rows, read as
// they are on disk, then joined with outcomes (see joinHindsightOutcomes). A record that
// src/option-eval-trace.mjs writes today has no option and no target, so it is counted and
// is never labeled. Issue 97 adds the two fields.
export async function readHindsightRecords(memoryDir, { environment, outcomes = [] } = {}) {
  const rows = [];
  const options = environment ? { environment } : {};
  for (const row of await readSessionTraces(memoryDir, options)) if (row.kind === "option-eval") rows.push(row);
  const { readRecentActions } = await import("../src/memory.mjs");
  for (const row of await readRecentActions(memoryDir, 100000)) {
    if (row?.kind !== "option-eval") continue;
    if (environment && row.environment !== environment) continue;
    rows.push(row);
  }
  return joinHindsightOutcomes(rows, outcomes);
}

// ---- the command ------------------------------------------------------------------------------------------

const HELP = `Usage: node scripts/calibrate-option-scorer.mjs [flags]

  --backend <name>           deterministic (the default), local-logprobs or jev
  --base-url <url>           the backend's endpoint; local-logprobs takes loopback only
  --model <name>             the model the backend is asked for
  --timeout-ms <n>           the budget of one request (50 to 15000, default 1500)
  --probe-concurrency <n>    probe requests out at once (1 to 7, default 4)
  --allow-remote             needed for jev
  --api-key-env <NAME>       the variable that holds the key; needed for jev
  --gold <file>              the labeled gold set (default tests/calibration/option-scorer-gold.json)
  --seed <n>                 decides which families are fitted on (default 1)
  --out <file>               write the candidate calibration here; the file must not exist
  --report <file>            write the whole report as JSON here; the file must not exist
  --json                     print the report as JSON
  --hindsight-memory <dir>   also count the option-eval records of this memory folder
  --hindsight-env <env>      only the records of this environment
  --hindsight-outcomes <f>   a JSON list of outcomes, joined by environment, incident, option and target
  --help

A candidate is never put into use. To use one, read the report, change "status" in the
file to "selected", and name the file in "calibrationFile" of config/option-eval.json.
`;

const VALUE_FLAGS = new Set(["--backend", "--base-url", "--model", "--timeout-ms", "--probe-concurrency", "--api-key-env", "--gold", "--seed", "--out", "--report", "--hindsight-memory", "--hindsight-env", "--hindsight-outcomes"]);
const BARE_FLAGS = new Set(["--allow-remote", "--json", "--help"]);

export function parseArgs(argv) {
  const flags = {};
  for (let i = 0; i < argv.length; i += 1) {
    const flag = argv[i];
    if (BARE_FLAGS.has(flag)) flags[flag] = true;
    else if (VALUE_FLAGS.has(flag)) {
      if (argv[i + 1] === undefined || argv[i + 1].startsWith("--")) throw stop(`${flag} needs a value.`);
      if (Object.hasOwn(flags, flag)) throw stop(`${flag} is given twice.`);
      flags[flag] = argv[i + 1];
      i += 1;
    } else throw stop("A flag is not known. Run with --help.");
  }
  return flags;
}

function wholeNumber(value, flag) {
  if (!/^\d{1,10}$/.test(String(value))) throw stop(`${flag} must be a whole number.`);
  return Number(value);
}

async function readJson(file, what) {
  let data;
  try {
    data = await readFile(file);
  } catch {
    throw stop(`${what} could not be read.`);
  }
  if (data.length > MAX_GOLD_BYTES) throw stop(`${what} is longer than ${MAX_GOLD_BYTES} bytes.`);
  try {
    return JSON.parse(data.toString("utf8"));
  } catch {
    throw stop(`${what} is not valid JSON.`);
  }
}

// Where a candidate must not be written: the default active path, and the file the active config names.
async function activePaths(env) {
  const active = new Set([path.resolve(ACTIVE_CALIBRATION)]);
  const configFile = typeof env?.KAFKA_SRE_OPTION_EVAL_CONFIG === "string" && env.KAFKA_SRE_OPTION_EVAL_CONFIG !== "" ? env.KAFKA_SRE_OPTION_EVAL_CONFIG : path.join(ROOT, "config", "option-eval.json");
  try {
    const named = JSON.parse(await readFile(configFile, "utf8"))?.calibrationFile;
    if (typeof named === "string" && named !== "") active.add(path.resolve(named));
  } catch {
    // No active config, or one that cannot be read: nothing more to keep clear of.
  }
  return active;
}

async function writeNew(file, data, what) {
  try {
    // "wx": the write fails when the file is there, so nothing is ever replaced.
    await writeFile(file, data, { flag: "wx", mode: 0o600 });
  } catch (error) {
    if (error?.code === "EEXIST") throw stop(`${what} already exists. Nothing was written: name a new file.`);
    throw stop(`${what} could not be written.`);
  }
}

function summaryLines(report, hindsight) {
  const show = (value) => (typeof value === "number" ? String(value) : String(value ?? UNAVAILABLE));
  const lines = [
    `Option scorer calibration: backend ${report.backend}, seed ${report.seed}.`,
    `Gold set: ${report.gold.families} families, ${report.gold.scenarios} scenarios. Fitted on ${report.split.fit_families.length} families (${report.split.fit_scenarios} scenarios), measured on ${report.split.eval_families.length} (${report.split.eval_scenarios}). No family is on both sides.`,
    `Scored: ${report.scored.total}, answered by the backend: ${report.scored.answered}.${Object.keys(report.scored.fallbacks).length ? ` Fallbacks: ${Object.entries(report.scored.fallbacks).map(([reason, count]) => `${reason} ${count}`).join(", ")}.` : ""}`,
    `Monotonicity violations: ${report.monotonicity_violations}.`,
    `Risk:   Brier ${show(report.aggregate.risk.brier)}, ECE ${show(report.aggregate.risk.ece)}, AUROC ${show(report.aggregate.risk.auroc)} (positive ${report.aggregate.risk.positive}, negative ${report.aggregate.risk.negative}).`,
    `Solves: Brier ${show(report.aggregate.solves.brier)}, ECE ${show(report.aggregate.solves.ece)}, AUROC ${show(report.aggregate.solves.auroc)} (positive ${report.aggregate.solves.positive}, negative ${report.aggregate.solves.negative}).`,
  ];
  for (const id of PROBE_IDS) {
    const probe = report.probes[id];
    const after = probe.calibrated ? `; calibrated Brier ${show(probe.calibrated.brier)}, ECE ${show(probe.calibrated.ece)}; a ${probe.fit.a}, b ${probe.fit.b}` : `; not fitted (${probe.skipped})`;
    lines.push(`  ${id}: Brier ${show(probe.raw.brier)}, ECE ${show(probe.raw.ece)}, AUROC ${show(probe.raw.auroc)} (positive ${probe.eval_labels.positive}, negative ${probe.eval_labels.negative}; fitted on positive ${probe.fit_labels.positive}, negative ${probe.fit_labels.negative})${after}`);
  }
  const whole = report.latency_ms.option_seven_probe;
  const each = report.latency_ms.request_diagnostic;
  lines.push(`Latency of a seven-probe option, end to end: p50 ${show(whole.p50)} ms, p95 ${show(whole.p95)} ms over ${whole.completed_seven_probe} of ${whole.total_scenarios} scenarios.`);
  lines.push(`Latency of one request (a diagnostic): p50 ${show(each.p50)} ms, p95 ${show(each.p95)} ms over ${each.requests} requests.`);
  lines.push(`Prompt tokens the server says it took from its cache: ${show(report.cache.cached_tokens)}.`);
  lines.push(`Uncertainty escalation rate: ${show(report.uncertainty_escalation_rate)}.`);
  if (hindsight) {
    for (const backend of BACKENDS) {
      const found = hindsight.backends[backend];
      if (found.total === 0) continue;
      lines.push(`Hindsight, ${backend}: ${found.total} evaluations, ${found.matched} with an outcome (${found.resolved} resolved, ${found.ruled_out} ruled out), ${found.unknown} unknown, ${found.gate_refusals} gate refusals, ${found.overconfident} overconfident, Solves Brier ${show(found.solves_brier)}.`);
    }
    lines.push(`Hindsight: ${hindsight.duplicates_dropped} duplicate record(s) dropped, ${hindsight.ambiguous} evaluation(s) left unlabeled as ambiguous.`);
  }
  return lines;
}

// Runs the command. io: { stdout, stderr } as functions that take one line, env, and the
// scorer's own test hooks (fetchImpl, now, setTimer). Resolves to the exit code: 0, 1 when a
// bound did not hold, 2 for a flag, a file or a config that is wrong.
export async function main(argv, io = {}) {
  const out = typeof io.stdout === "function" ? io.stdout : (line) => process.stdout.write(`${line}\n`);
  const err = typeof io.stderr === "function" ? io.stderr : (line) => process.stderr.write(`${line}\n`);
  const env = io.env ?? process.env;
  try {
    const flags = parseArgs(argv);
    if (flags["--help"]) {
      out(HELP.trimEnd());
      return 0;
    }
    const config = { enabled: true, backend: flags["--backend"] ?? "deterministic" };
    if (flags["--base-url"] !== undefined) config.baseUrl = flags["--base-url"];
    if (flags["--model"] !== undefined) config.model = flags["--model"];
    if (flags["--timeout-ms"] !== undefined) config.timeoutMs = wholeNumber(flags["--timeout-ms"], "--timeout-ms");
    if (flags["--probe-concurrency"] !== undefined) config.probeConcurrency = wholeNumber(flags["--probe-concurrency"], "--probe-concurrency");
    if (flags["--allow-remote"]) config.allowRemote = true;
    if (flags["--api-key-env"] !== undefined) config.apiKeyEnv = flags["--api-key-env"];
    // The same check as config/option-eval.json, so the same endpoints are refused.
    const scorerOptions = resolveOptionScorerOptions(parseOptionEvalConfig(config), env);
    for (const hook of ["fetchImpl", "setTimer"]) if (typeof io[hook] === "function") scorerOptions[hook] = io[hook];
    const seed = flags["--seed"] === undefined ? 1 : wholeNumber(flags["--seed"], "--seed");

    const targets = [];
    for (const flag of ["--out", "--report"]) {
      if (flags[flag] === undefined) continue;
      const target = path.resolve(flags[flag]);
      if ((await activePaths(env)).has(target)) throw stop(`${flag} names the calibration file that is in use. A candidate is never written there.`);
      targets.push([flag, target]);
    }
    if (targets.length === 2 && targets[0][1] === targets[1][1]) throw stop("--out and --report name the same file.");

    const gold = await readJson(flags["--gold"] ?? DEFAULT_GOLD, "The gold set");
    const { report, candidate } = await runCalibration({ gold, scorerOptions, seed, now: io.now, ...(typeof io.scoreImpl === "function" ? { scoreImpl: io.scoreImpl } : {}) });

    let hindsight = null;
    if (flags["--hindsight-memory"] !== undefined) {
      const outcomes = flags["--hindsight-outcomes"] === undefined ? [] : await readJson(flags["--hindsight-outcomes"], "The outcomes file");
      hindsight = hindsightAggregate(await readHindsightRecords(flags["--hindsight-memory"], { environment: flags["--hindsight-env"], outcomes }));
      report.hindsight = hindsight;
    }

    if (flags["--json"]) out(JSON.stringify(report, null, 2));
    else for (const line of summaryLines(report, hindsight)) out(line);

    for (const [flag, target] of targets) {
      if (flag === "--report") {
        await writeNew(target, `${JSON.stringify(report, null, 2)}\n`, "The report file");
      } else if (candidate) {
        await writeNew(target, candidateText(candidate), "The candidate file");
        if (!flags["--json"]) out('Candidate written. It is not in use: its status is "candidate", and nothing reads it until a person selects it.');
      } else if (!flags["--json"]) {
        out("No candidate was written: there was no probe to fit.");
      }
    }
    if (report.monotonicity_violations !== 0) {
      err(`${report.monotonicity_violations} score(s) went under a floor or over a ceiling.`);
      return 1;
    }
    return 0;
  } catch (error) {
    if (error instanceof UsageError || String(error?.message ?? "").startsWith("option-eval config: ")) {
      err(error.message);
      return 2;
    }
    err("The calibration run failed.");
    return 2;
  }
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  process.exitCode = await main(process.argv.slice(2));
}
