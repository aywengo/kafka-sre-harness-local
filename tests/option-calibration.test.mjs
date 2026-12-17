// Issue 93: the prefix-cached local-logprobs layout, bounded probe concurrency, post-hoc
// calibration, the uncertainty band and the closed fallback reasons of src/option-scorer.mjs,
// src/option-calibration.mjs and src/option-eval-config.mjs.
//
// No test here reaches a model or another machine. A backend is a stub fetch whose answers the
// test releases one by one, or a server this file starts on 127.0.0.1. No test waits for time
// to pass: a timeout is a timer the test fires by hand, and latency is read from a clock the
// test supplies.

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdtemp, mkdir, readFile, readdir, symlink, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import "./option-eval-fixture.mjs";
import {
  CALIBRATION_KEYS,
  DEFAULT_PROBE_CONCURRENCY,
  DEFAULT_UNCERTAINTY_BAND,
  FALLBACK_REASONS,
  MAX_CALIBRATION_FILE_BYTES,
  MAX_PLATT_INTERCEPT,
  MAX_PLATT_SLOPE,
  MAX_PROBE_CONCURRENCY,
  MAX_TEMPERATURE,
  MIN_PLATT_INTERCEPT,
  MIN_PLATT_SLOPE,
  MIN_PROBE_CONCURRENCY,
  MIN_TEMPERATURE,
  PROBABILITY_EPSILON,
  calibrateProbability,
  checkedCalibrationPath,
  checkedProbeConcurrency,
  checkedUncertaintyBand,
  loadCalibrationFile,
  logit,
  parseCalibration,
  readBoundedHandle,
  sigmoid,
} from "../src/option-calibration.mjs";
import {
  MAX_CALIBRATION_FILE_BYTES as CONFIG_MAX_CALIBRATION_FILE_BYTES,
  MAX_OPTION_EVAL_FILE_BYTES,
  OPTION_EVAL_KEYS,
  parseOptionEvalConfig,
  resolveOptionScorerOptions,
} from "../src/option-eval-config.mjs";
import {
  FALLBACK_REASON_OF,
  FALLBACK_REASONS as SCORER_FALLBACK_REASONS,
  INFO_GAIN_BAND,
  boundScore,
  PROBE_IDS,
  RISK_PROBES,
  SOLVES_PROBES,
  canonicalSubject,
  formatAskOptionScore,
  logprobRequestBody,
  nearestRank,
  scoreAskOption,
  scoreAskOptions,
  sharedProbePrefix,
} from "../src/option-scorer.mjs";
import { scrubText } from "../src/scrub.mjs";

const root = path.dirname(path.dirname(fileURLToPath(import.meta.url)));
const LOCAL = "http://127.0.0.1:9/v1";
// A host that is not this machine. ".invalid" never resolves, and no test calls it.
const REMOTE = `https://scorer.${"invalid"}/v1`;
const MARKER = ["SYNTHETIC", "SECRET", "MARKER"].join("-");

const DELETE_POD = "kubectl --context kind-lab -n kafka delete pod lab-broker-0";
const GET_PODS = "kubectl --context kind-lab -n kafka get pods";
const BROKER_FINDING = "Broker pod lab-broker-0 is NotReady.";
const SCHEMA_FINDING = "Schema Registry rejects the new schema: subject orders-value has BACKWARD compatibility.";
const ALL_PROBES = [...RISK_PROBES, ...SOLVES_PROBES];
const riskIds = new Set(RISK_PROBES.map((probe) => probe.id));

const CLOSED = [
  "calibration-file-missing", "calibration-file-unreadable", "calibration-file-too-large", "calibration-file-invalid",
  "probe-timeout", "probe-network-error", "probe-redirect-refused", "probe-egress-refused", "probe-invalid-response", "probe-incomplete-batch",
];

function logprobBody(pYes, usage) {
  return {
    choices: [{ logprobs: { content: [{ token: "Yes", top_logprobs: [{ token: "Yes", logprob: Math.log(pYes) }, { token: "No", logprob: Math.log(1 - pYes) }] }] } }],
    ...(usage === undefined ? {} : { usage }),
  };
}

function ok(pYes, usage) {
  return { status: 200, json: async () => logprobBody(pYes, usage) };
}

function probeOf(body) {
  const text = String(body?.messages?.[1]?.content ?? "");
  return ALL_PROBES.find((probe) => text.includes(probe.question));
}

// A stub of /chat/completions that answers at once. pick(probe) is the probability of Yes.
function logprobStub(pick, usage) {
  const calls = [];
  const fetchImpl = async (url, init) => {
    const body = JSON.parse(init.body);
    calls.push({ url: String(url), body, text: init.body, headers: init.headers });
    const answer = pick(probeOf(body));
    return typeof answer === "number" ? ok(answer, typeof usage === "function" ? usage(calls.length) : usage) : answer;
  };
  return { calls, fetchImpl };
}

// A stub of the Jev adapter on /noul/probes. reply(ids) is the body it answers with.
function jevStub(reply) {
  const calls = [];
  const fetchImpl = async (url, init) => {
    const body = JSON.parse(init.body);
    calls.push({ url: String(url), body });
    const answer = reply(body.probes.map((probe) => probe.id));
    return { status: 200, text: async () => JSON.stringify(answer) };
  };
  return { calls, fetchImpl };
}

// A stub fetch that answers nothing until the test says so. Every call is parked with reply()
// and fail(), and is rejected with its signal's reason when the signal is aborted.
// arrived(n) resolves once n calls were made, so a test never waits for time to pass.
function gatedFetch() {
  const calls = [];
  const waiters = [];
  const state = { inFlight: 0, peak: 0 };
  const fetchImpl = (url, init) => new Promise((resolve, reject) => {
    const body = JSON.parse(init.body);
    const call = { url: String(url), body, text: init.body, probe: probeOf(body), aborted: false, settled: false };
    const settle = () => {
      if (call.settled) return false;
      call.settled = true;
      state.inFlight -= 1;
      return true;
    };
    state.inFlight += 1;
    state.peak = Math.max(state.peak, state.inFlight);
    call.reply = (answer) => { if (settle()) resolve(answer); };
    call.fail = (error) => { if (settle()) reject(error); };
    init.signal.addEventListener("abort", () => {
      call.aborted = true;
      if (settle()) reject(init.signal.reason);
    }, { once: true });
    calls.push(call);
    for (const waiter of [...waiters]) {
      if (calls.length >= waiter.count) {
        waiters.splice(waiters.indexOf(waiter), 1);
        waiter.resolve();
      }
    }
  });
  const arrived = (count) => (calls.length >= count ? Promise.resolve() : new Promise((resolve) => { waiters.push({ count, resolve }); }));
  return { calls, fetchImpl, arrived, state };
}

// Timers that only fire when the test fires them.
function manualTimers() {
  const timers = [];
  const setTimer = (run, ms) => {
    const timer = { run, ms, cancelled: false };
    timers.push(timer);
    return () => { timer.cancelled = true; };
  };
  return { timers, setTimer };
}

// A clock that gives the next value of a list each time it is read.
function scriptedClock(values) {
  let index = 0;
  return () => {
    const value = values[Math.min(index, values.length - 1)];
    index += 1;
    return value;
  };
}

// A server on 127.0.0.1 that parks every request until the test answers it.
async function gatedServer() {
  const requests = [];
  const waiters = [];
  const server = createServer((request, response) => {
    const chunks = [];
    request.on("data", (chunk) => chunks.push(chunk));
    request.on("end", () => {
      const raw = Buffer.concat(chunks);
      requests.push({
        url: request.url,
        headers: request.headers,
        raw,
        body: JSON.parse(raw.toString("utf8")),
        response,
        closed: new Promise((resolve) => { response.on("close", resolve); }),
      });
      for (const waiter of [...waiters]) {
        if (requests.length >= waiter.count) {
          waiters.splice(waiters.indexOf(waiter), 1);
          waiter.resolve();
        }
      }
    });
  });
  await new Promise((resolve) => { server.listen(0, "127.0.0.1", resolve); });
  return {
    requests,
    baseUrl: `http://127.0.0.1:${server.address().port}/v1`,
    arrived: (count) => (requests.length >= count ? Promise.resolve() : new Promise((resolve) => { waiters.push({ count, resolve }); })),
    close: () => new Promise((resolve) => { server.close(resolve); }),
  };
}

function send(response, status, body, headers = {}) {
  response.writeHead(status, { "content-type": "application/json", ...headers });
  response.end(body === undefined ? "" : JSON.stringify(body));
}

// A small seeded generator (mulberry32), so a property test draws the same values every run.
function seeded(seed) {
  let state = seed >>> 0;
  return () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let t = state;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

const sha256 = (data) => createHash("sha256").update(data).digest("hex");
const tempDir = () => mkdtemp(path.join(tmpdir(), "kafka-sre-calibration-"));
const selected = (probes) => ({ version: 1, status: "selected", probes });
const near = (actual, expected, label) => assert.ok(Math.abs(actual - expected) < 1e-9, `${label ?? ""} ${actual} is not ${expected}`);

// An error that names what is wrong and repeats nothing it was given.
function quiet(pattern, ...planted) {
  return (error) => {
    assert.ok(error instanceof Error);
    assert.match(error.message, pattern);
    assert.equal(error.message.includes(MARKER), false, "no planted marker");
    assert.equal(/(?:^|[\s"'(])\/[A-Za-z0-9_.-]+\//.test(error.message), false, "no absolute path");
    assert.equal(error.message.includes(tmpdir()), false, "no temp path");
    for (const text of planted) assert.equal(error.message.includes(text), false, `it repeats ${JSON.stringify(text)}`);
    return true;
  };
}

// ---- 1. the limits

test("the limits are the locked ones", () => {
  assert.equal(MAX_CALIBRATION_FILE_BYTES, 16384);
  assert.equal(MAX_CALIBRATION_FILE_BYTES, MAX_OPTION_EVAL_FILE_BYTES);
  assert.equal(CONFIG_MAX_CALIBRATION_FILE_BYTES, 16384);
  assert.deepEqual([DEFAULT_PROBE_CONCURRENCY, MIN_PROBE_CONCURRENCY, MAX_PROBE_CONCURRENCY], [4, 1, 7]);
  assert.deepEqual(DEFAULT_UNCERTAINTY_BAND, [0.25, 0.75]);
  assert.ok(Object.isFrozen(DEFAULT_UNCERTAINTY_BAND));
  assert.deepEqual([MIN_PLATT_SLOPE, MAX_PLATT_SLOPE, MIN_PLATT_INTERCEPT, MAX_PLATT_INTERCEPT, MIN_TEMPERATURE, MAX_TEMPERATURE], [0.05, 20, -20, 20, 0.05, 20]);
  assert.equal(PROBABILITY_EPSILON, 1e-6);
  assert.deepEqual(CALIBRATION_KEYS, ["version", "status", "probes", "fit"]);
  assert.deepEqual(PROBE_IDS, ["data_loss", "irreversible", "availability", "roll", "targets_cause", "evidence_supports", "sufficient"]);
  assert.equal(PROBE_IDS.length, MAX_PROBE_CONCURRENCY, "one request for each probe is the most that can be out");
});

test("the fallback reasons are a closed list, and every precise reason maps into it", () => {
  assert.deepEqual(FALLBACK_REASONS, CLOSED);
  assert.equal(SCORER_FALLBACK_REASONS, FALLBACK_REASONS);
  assert.ok(Object.isFrozen(FALLBACK_REASONS));
  assert.ok(Object.isFrozen(FALLBACK_REASON_OF));
  // A hard block is no fallback: its entry is there, and it is null. It is the only one.
  assert.equal(Object.hasOwn(FALLBACK_REASON_OF, "not-asked-blocked"), true);
  assert.equal(FALLBACK_REASON_OF["not-asked-blocked"], null);
  assert.deepEqual(Object.entries(FALLBACK_REASON_OF).filter(([, closed]) => closed === null).map(([precise]) => precise), ["not-asked-blocked"]);
  for (const [precise, closed] of Object.entries(FALLBACK_REASON_OF)) {
    if (precise !== "not-asked-blocked") assert.ok(CLOSED.includes(closed), precise);
  }
  // Every closed word is the word of at least one precise reason, or is raised where it happens.
  const reached = new Set(Object.values(FALLBACK_REASON_OF));
  assert.deepEqual(CLOSED.filter((word) => !reached.has(word)), ["probe-incomplete-batch"]);
  // A backend name that is not known sent nothing. The list of ten does not grow for it.
  assert.equal(FALLBACK_REASON_OF["unknown-backend"], "probe-egress-refused");
  assert.equal(CLOSED.length, 10);
});

test("every reason word the scorer can give is in the frozen table, and the table holds no other", async () => {
  // The words are read out of the two modules: each refusal("..."), fail("...") and reason: "...".
  const raised = new Set();
  const overrides = new Set();
  for (const file of ["option-scorer.mjs", "option-calibration.mjs"]) {
    const source = await readFile(path.join(root, "src", file), "utf8");
    for (const match of source.matchAll(/\b(?:refusal|fail|failed)\(\s*"([a-z-]+)"(?:\s*,\s*"([a-z-]+)")?\s*\)/g)) {
      raised.add(match[1]);
      if (match[2]) overrides.add(match[2]);
    }
    for (const match of source.matchAll(/\breason:\s*"([a-z-]+)"/g)) raised.add(match[1]);
    // The loader picks between two words in one call: failed(test ? "..." : "...").
    for (const call of source.matchAll(/\bfailed\(([^;]*)\);/g)) {
      for (const word of call[1].matchAll(/"([a-z]+(?:-[a-z]+)+)"/g)) raised.add(word[1]);
    }
  }
  assert.ok(raised.size >= 20, `${raised.size} reason words were found`);
  // Every reason word is an own key of the table, and the table has no key that is not raised.
  for (const word of raised) assert.equal(Object.hasOwn(FALLBACK_REASON_OF, word), true, word);
  assert.deepEqual([...raised].sort(), Object.keys(FALLBACK_REASON_OF).sort());
  // A hard block maps to null, and every other key maps into the closed list.
  assert.equal(raised.has("not-asked-blocked"), true);
  for (const [precise, closed] of Object.entries(FALLBACK_REASON_OF)) {
    if (precise === "not-asked-blocked") assert.equal(closed, null, precise);
    else assert.ok(CLOSED.includes(closed), `${precise} maps to ${closed}`);
  }
  // A closed word that is named where a failure is raised is one of the ten too.
  assert.deepEqual([...overrides].sort(), ["probe-incomplete-batch", "probe-invalid-response"]);
  for (const word of overrides) assert.ok(CLOSED.includes(word), word);
  // No reason is passed in from a variable, which this reading of the source would miss.
  for (const file of ["option-scorer.mjs"]) {
    const source = await readFile(path.join(root, "src", file), "utf8");
    const calls = [...source.matchAll(/\b(?:refusal|fail)\(([^)]*)\)/g)].map((match) => match[1].trim()).filter((args) => !args.startsWith('"'));
    // The definitions, refusal(null) for no fallback, the calibration loader's reason, and
    // refusal(failure(error), ...), which hands on a word that was raised or one of the three below.
    assert.deepEqual([...new Set(calls)].sort(), ["failure(error", "loaded.reason", "null", "reason, fallback"]);
    const failure = /function failure\(error\) \{([\s\S]*?)\n\}/.exec(source)[1];
    const returned = [...failure.matchAll(/return "([a-z-]+)";/g)].map((match) => match[1]);
    assert.deepEqual(returned, ["timeout", "backend-redirect", "backend-error"]);
    for (const word of returned) assert.ok(Object.hasOwn(FALLBACK_REASON_OF, word), word);
  }
});

// ---- 2. the calibration schema and the transform

test("a calibration takes Platt scaling or a temperature for a known probe, and nothing else", () => {
  const good = parseCalibration(selected({ data_loss: { a: 1.2, b: -0.1 }, roll: { temperature: 1.5 } }), PROBE_IDS);
  assert.deepEqual(good, { version: 1, status: "selected", probes: { data_loss: { a: 1.2, b: -0.1 }, roll: { temperature: 1.5 } } });
  assert.ok(Object.isFrozen(good) && Object.isFrozen(good.probes) && Object.isFrozen(good.probes.roll));
  assert.deepEqual(parseCalibration(selected({}), PROBE_IDS).probes, {});
  // The ends of every range are inside it.
  for (const entry of [{ a: 0.05, b: -20 }, { a: 20, b: 20 }, { temperature: 0.05 }, { temperature: 20 }]) {
    assert.deepEqual(parseCalibration(selected({ sufficient: entry }), PROBE_IDS).probes.sufficient, entry);
  }
  const withFit = parseCalibration({ ...selected({}), status: "candidate", fit: { backend: "local-logprobs", seed: 7, fit_families: 3, eval_families: 3, fit_scenarios: 9, eval_scenarios: 9 } }, PROBE_IDS);
  assert.deepEqual(withFit.fit, { backend: "local-logprobs", seed: 7, fit_families: 3, eval_families: 3, fit_scenarios: 9, eval_scenarios: 9 });

  const refusedEntries = {
    "both transforms": { a: 1, b: 0, temperature: 1 },
    "a slope and a temperature": { a: 1, temperature: 1 },
    "an intercept and a temperature": { b: 0, temperature: 1 },
    "a slope with no intercept": { a: 1 },
    "an intercept with no slope": { b: 0 },
    "nothing": {},
    "a slope of zero": { a: 0, b: 0 },
    "a negative slope": { a: -1, b: 0 },
    "a slope under the range": { a: 0.049, b: 0 },
    "a slope over the range": { a: 20.01, b: 0 },
    "a slope that is not finite": { a: Number.POSITIVE_INFINITY, b: 0 },
    "a slope that is not a number": { a: Number.NaN, b: 0 },
    "a slope as text": { a: "1", b: 0 },
    "an intercept under the range": { a: 1, b: -20.01 },
    "an intercept over the range": { a: 1, b: 20.01 },
    "an intercept that is not finite": { a: 1, b: Number.NEGATIVE_INFINITY },
    "an intercept that is not a number": { a: 1, b: Number.NaN },
    "an intercept as text": { a: 1, b: "0" },
    "a temperature of zero": { temperature: 0 },
    "a negative temperature": { temperature: -2 },
    "a temperature under the range": { temperature: 0.049 },
    "a temperature over the range": { temperature: 20.01 },
    "a temperature that is not finite": { temperature: Number.POSITIVE_INFINITY },
    "a temperature that is not a number": { temperature: Number.NaN },
    "a temperature as text": { temperature: "1" },
    "a field that is not known": { a: 1, b: 0, c: 1 },
    "a list": [1, 0],
    "a number": 1,
    "null": null,
  };
  for (const [name, entry] of Object.entries(refusedEntries)) {
    assert.throws(() => parseCalibration(selected({ data_loss: entry }), PROBE_IDS), quiet(/^option-eval calibration: /), name);
  }
  const refusedFiles = {
    "a probe that is not known": selected({ [`not_a_probe_${MARKER}`]: { a: 1, b: 0 } }),
    "a top-level field that is not known": { ...selected({}), [`extra_${MARKER}`]: 1 },
    "a version that is not 1": { ...selected({}), version: 2 },
    "no version": { status: "selected", probes: {} },
    "a status that is not known": { ...selected({}), status: `live ${MARKER}` },
    "no status": { version: 1, probes: {} },
    "no probes": { version: 1, status: "selected" },
    "probes as a list": { version: 1, status: "selected", probes: [] },
    "a list": [],
    "text": `{"version":1} ${MARKER}`,
    "a fit count that is not whole": { ...selected({}), fit: { seed: 1.5 } },
    "a fit backend that is not known": { ...selected({}), fit: { backend: MARKER } },
    "a fit field that is not known": { ...selected({}), fit: { note: MARKER } },
    "a class instance": new (class Calibration { constructor() { Object.assign(this, selected({})); } })(),
  };
  for (const [name, value] of Object.entries(refusedFiles)) {
    assert.throws(() => parseCalibration(value, PROBE_IDS), quiet(/^option-eval calibration: /), name);
  }
  // A getter is not called.
  let read = 0;
  const trapped = selected({});
  Object.defineProperty(trapped, "probes", { enumerable: true, get() { read += 1; return {}; } });
  assert.throws(() => parseCalibration(trapped, PROBE_IDS), quiet(/^option-eval calibration: /));
  assert.equal(read, 0);
  // A key called __proto__ in a file is a field that is not known, not a prototype.
  assert.throws(() => parseCalibration(JSON.parse('{"version":1,"status":"selected","probes":{},"__proto__":{"a":1}}'), PROBE_IDS), quiet(/a field that is not known/));
});

test("the transform holds 0 and 1 inside [1e-6, 1 - 1e-6] before the logit, and gives the worked values", () => {
  near(logit(0), Math.log(1e-6 / (1 - 1e-6)));
  near(logit(1), Math.log((1 - 1e-6) / 1e-6));
  assert.equal(logit(0), logit(1e-6));
  assert.equal(logit(0), logit(1e-9));
  assert.equal(logit(1), logit(1 - 1e-6));
  assert.equal(logit(1), logit(1 - 1e-12));
  near(logit(0.5), 0);
  near(sigmoid(0), 0.5);
  for (const params of [{ a: 1, b: 0 }, { a: 20, b: 20 }, { a: 0.05, b: -20 }, { temperature: 0.05 }, { temperature: 20 }]) {
    for (const p of [0, 1]) {
      const out = calibrateProbability(p, params);
      assert.ok(Number.isFinite(out) && out >= 0 && out <= 1, `${JSON.stringify(params)} at ${p} gives ${out}`);
    }
    assert.equal(calibrateProbability(0, params), calibrateProbability(1e-6, params));
    assert.equal(calibrateProbability(1, params), calibrateProbability(1 - 1e-6, params));
  }
  // With no transform for the probe the number is not touched, not even held inside the ends.
  for (const p of [0, 1e-9, 0.3, 1]) assert.equal(calibrateProbability(p, undefined), p);
  // By hand. Odds of 0.75 are 3. A slope of 2 squares them: 9 to 1 is 0.9.
  near(calibrateProbability(0.75, { a: 2, b: 0 }), 0.9, "slope 2");
  // Odds of 0.8 are 4. A temperature of 2 takes the square root: 2 to 1 is 2/3.
  near(calibrateProbability(0.8, { temperature: 2 }), 2 / 3, "temperature 2");
  // Odds of 0.5 are 1. An intercept of ln 3 multiplies them by 3: 3 to 1 is 0.75.
  near(calibrateProbability(0.5, { a: 1, b: Math.log(3) }), 0.75, "intercept ln 3");
  // Odds of 0.2 are 1/4. A temperature of 0.5 squares them: 1 to 16 is 1/17.
  near(calibrateProbability(0.2, { temperature: 0.5 }), 1 / 17, "temperature 0.5");
  // A slope of 1 with no intercept, and a temperature of 1, change nothing inside the ends.
  for (const p of [0.01, 0.25, 0.5, 0.9]) {
    near(calibrateProbability(p, { a: 1, b: 0 }), p);
    near(calibrateProbability(p, { temperature: 1 }), p);
  }
});

test("every transform in range is monotonic: a higher raw probability is never a lower calibrated one", () => {
  const random = seeded(93);
  const between = (min, max) => min + (max - min) * random();
  const grid = [0, 1e-12, 1e-9, 1e-6, 1e-4, 0.01];
  for (let i = 1; i < 50; i += 1) grid.push(i / 50);
  grid.push(0.99, 0.9999, 1 - 1e-6, 1 - 1e-9, 1);
  for (let i = 0; i < 40; i += 1) grid.push(random());
  grid.sort((a, b) => a - b);
  const transforms = [
    { a: MIN_PLATT_SLOPE, b: MIN_PLATT_INTERCEPT }, { a: MIN_PLATT_SLOPE, b: MAX_PLATT_INTERCEPT },
    { a: MAX_PLATT_SLOPE, b: MIN_PLATT_INTERCEPT }, { a: MAX_PLATT_SLOPE, b: MAX_PLATT_INTERCEPT },
    { temperature: MIN_TEMPERATURE }, { temperature: MAX_TEMPERATURE },
  ];
  for (let i = 0; i < 400; i += 1) {
    transforms.push(i % 2 === 0
      ? { a: between(MIN_PLATT_SLOPE, MAX_PLATT_SLOPE), b: between(MIN_PLATT_INTERCEPT, MAX_PLATT_INTERCEPT) }
      : { temperature: between(MIN_TEMPERATURE, MAX_TEMPERATURE) });
  }
  let checks = 0;
  for (const params of transforms) {
    // Every drawn transform is one the schema takes.
    const checked = parseCalibration(selected({ data_loss: params }), PROBE_IDS).probes.data_loss;
    let last = -1;
    for (const p of grid) {
      const out = calibrateProbability(p, checked);
      assert.ok(Number.isFinite(out) && out >= 0 && out <= 1, `${JSON.stringify(params)} at ${p}`);
      assert.ok(out >= last, `${JSON.stringify(params)} falls at ${p}: ${out} after ${last}`);
      last = out;
      checks += 1;
    }
  }
  assert.equal(checks, transforms.length * grid.length);
  assert.ok(checks > 40000);
});

// ---- 3. the config

test("probeConcurrency is a whole number from 1 to 7, 4 when it is not given, and is refused and never clamped", async () => {
  const base = { enabled: true, backend: "local-logprobs", baseUrl: LOCAL, model: "m" };
  for (let value = 1; value <= 7; value += 1) {
    assert.equal(checkedProbeConcurrency(value), value);
    assert.equal(parseOptionEvalConfig({ ...base, probeConcurrency: value }).probeConcurrency, value);
    assert.equal(resolveOptionScorerOptions({ ...base, probeConcurrency: value }, {}).probeConcurrency, value);
  }
  // Not given: the config and the settings do not carry it, and the scorer uses 4.
  assert.equal(Object.hasOwn(parseOptionEvalConfig(base), "probeConcurrency"), false);
  assert.equal(Object.hasOwn(resolveOptionScorerOptions(base, {}), "probeConcurrency"), false);
  const stub = logprobStub(() => 0.5);
  const byDefault = await scoreAskOption({ decisionAction: "ask", command: DELETE_POD }, {}, { backend: "local-logprobs", baseUrl: LOCAL, fetchImpl: stub.fetchImpl });
  assert.equal(byDefault.diagnostics.probeConcurrency, 4);

  const refused = [0, -1, Number.NaN, Number.POSITIVE_INFINITY, Number.NEGATIVE_INFINITY, 1e9, 8, 4.5, "4", "", null, true, [4], { value: 4 }, 0.999, 7.0000001];
  for (const value of refused) {
    const label = String(JSON.stringify(value) ?? value);
    const says = quiet(/^option-eval config: "probeConcurrency" must be a whole number from 1 to 7\.$/);
    assert.throws(() => checkedProbeConcurrency(value), says, label);
    assert.throws(() => parseOptionEvalConfig({ ...base, probeConcurrency: value }), says, label);
    assert.throws(() => resolveOptionScorerOptions({ ...base, probeConcurrency: value }, {}), says, label);
    // The scorer refuses it too, whatever the backend, and asks nothing.
    const unused = logprobStub(() => 0.5);
    await assert.rejects(() => scoreAskOption({ decisionAction: "ask", command: DELETE_POD }, {}, { backend: "local-logprobs", baseUrl: LOCAL, fetchImpl: unused.fetchImpl, probeConcurrency: value }), says, label);
    await assert.rejects(() => scoreAskOption({ decisionAction: "ask", command: DELETE_POD }, {}, { backend: "deterministic", probeConcurrency: value }), says, label);
    assert.equal(unused.calls.length, 0, label);
  }
});

test("uncertaintyBand is exactly two finite numbers [lo, hi] with 0 <= lo < hi <= 1, and [0.25, 0.75] when it is not given", async () => {
  const base = { enabled: true, backend: "deterministic" };
  for (const band of [[0.25, 0.75], [0, 1], [0, 0.001], [0.999, 1], [0.4, 0.6]]) {
    assert.deepEqual(checkedUncertaintyBand(band), band);
    assert.notEqual(checkedUncertaintyBand(band), band, "a new list");
    assert.deepEqual(parseOptionEvalConfig({ ...base, uncertaintyBand: band }).uncertaintyBand, band);
    assert.deepEqual(resolveOptionScorerOptions({ ...base, uncertaintyBand: band }, {}).uncertaintyBand, band);
  }
  assert.equal(Object.hasOwn(parseOptionEvalConfig(base), "uncertaintyBand"), false);
  assert.equal(Object.hasOwn(resolveOptionScorerOptions(base, {}), "uncertaintyBand"), false);

  const sparse = [];
  sparse[1] = 0.75;
  const extra = Object.assign([0.25, 0.75], { more: 1 });
  let read = 0;
  const trapped = [0.25, 0.75];
  Object.defineProperty(trapped, "0", { enumerable: true, get() { read += 1; return 0.25; } });
  const refused = [
    [], [0.5], [0.2, 0.5, 0.9], [0.5, 0.5], [0.6, 0.4], [-0.1, 0.5], [0.5, 1.1], [-0.5, 1.5],
    [Number.NaN, 0.5], [0.2, Number.NaN], [0.2, Number.POSITIVE_INFINITY], [Number.NEGATIVE_INFINITY, 0.5],
    ["0.2", 0.8], [0.2, "0.8"], [null, 0.5], [[0.2], 0.8], "0.2,0.8", 0.5, null, true, { 0: 0.25, 1: 0.75, length: 2 },
    sparse, extra, trapped,
  ];
  const says = quiet(/^option-eval config: "uncertaintyBand" must be a list of two numbers \[lo, hi\] with 0 <= lo < hi <= 1\.$/);
  for (const [index, value] of refused.entries()) {
    // The label is the place in the list: writing the value out would call the getter of one of them.
    const label = `refused[${index}]`;
    assert.throws(() => checkedUncertaintyBand(value), says, label);
    assert.throws(() => parseOptionEvalConfig({ ...base, uncertaintyBand: value }), says, label);
    await assert.rejects(() => scoreAskOption({ decisionAction: "ask", command: DELETE_POD }, {}, { backend: "deterministic", uncertaintyBand: value }), says, label);
  }
  assert.equal(refused.length, 24);
  assert.equal(read, 0, "a getter is not called");
});

test("calibrationFile is a plain file path: traversal, a home shorthand and a URL are refused without being repeated", () => {
  const base = { enabled: true, backend: "deterministic" };
  assert.deepEqual(OPTION_EVAL_KEYS.slice(-3), ["calibrationFile", "probeConcurrency", "uncertaintyBand"]);
  for (const file of ["config/option-eval-calibration.json", "calibration.json", "./config/c.json", path.join(tmpdir(), "c.json"), "config/a..b.json"]) {
    assert.equal(checkedCalibrationPath(file), file);
    assert.equal(parseOptionEvalConfig({ ...base, calibrationFile: file }).calibrationFile, file);
    assert.equal(resolveOptionScorerOptions({ ...base, calibrationFile: file }, {}).calibrationFile, file);
  }
  assert.equal(Object.hasOwn(resolveOptionScorerOptions(base, {}), "calibrationFile"), false);
  const refused = [
    `../${MARKER}.json`, `config/../../${MARKER}.json`, `..\\${MARKER}.json`, "..", `a/..`, `~/${MARKER}.json`, "~", `~user/${MARKER}.json`, `config/~/${MARKER}.json`,
    `file:///${MARKER}.json`, `file://localhost/${MARKER}.json`, `http://127.0.0.1/${MARKER}.json`, `https://scorer.${"invalid"}/${MARKER}.json`,
    `HTTP://127.0.0.1/${MARKER}.json`, `ftp://127.0.0.1/${MARKER}`, `data:application/json,${MARKER}`, `a://${MARKER}`,
    "", " c.json", "c.json ", `c\u0000${MARKER}.json`, `c\n${MARKER}.json`, `${MARKER}${"x".repeat(1100)}`,
    42, null, true, [`${MARKER}.json`], { path: MARKER },
  ];
  const says = quiet(/^option-eval config: "calibrationFile" must be a plain file path: no "~", no "\.\.", and no URL\.$/);
  for (const value of refused) {
    const label = JSON.stringify(value);
    assert.throws(() => checkedCalibrationPath(value), says, label);
    assert.throws(() => parseOptionEvalConfig({ ...base, calibrationFile: value }), says, label);
    assert.throws(() => resolveOptionScorerOptions({ ...base, calibrationFile: value }, { [MARKER]: MARKER }), says, label);
  }
  // A planted marker in a key or in a value of the config is not repeated either.
  assert.throws(() => parseOptionEvalConfig({ ...base, [MARKER]: `/srv/${MARKER}/c.json` }), quiet(/it has a field that is not one of/, "/srv/"));
  assert.throws(() => parseOptionEvalConfig({ ...base, probeConcurrency: `/srv/${MARKER}` }), quiet(/"probeConcurrency"/, "/srv/"));
  assert.throws(() => parseOptionEvalConfig({ ...base, uncertaintyBand: [`/srv/${MARKER}`, 1] }), quiet(/"uncertaintyBand"/, "/srv/"));
});

// ---- 4. the calibration file on disk

test("a calibration file is read only when it is a regular file of at most 16384 bytes that holds a selected calibration", async () => {
  const dir = await tempDir();
  const put = async (name, data) => {
    const file = path.join(dir, name);
    await writeFile(file, data);
    return file;
  };
  const load = (file, extra = {}) => loadCalibrationFile(file, { knownProbeIds: PROBE_IDS, ...extra });
  const body = selected({ data_loss: { a: 2, b: 0 }, sufficient: { temperature: 2 } });
  const text = JSON.stringify(body);
  const bad = async (file, reason, label) => assert.deepEqual(await load(file), { ok: false, reason, calibration: null }, label);

  const good = await put("good.json", text);
  assert.deepEqual(await load(good), { ok: true, reason: null, calibration: body });
  // A relative path is read from the root that is given.
  assert.equal((await load("good.json", { root: dir })).ok, true);

  // Exactly at the limit is read, and one byte over is not.
  const pad = (length) => `${text}${" ".repeat(length - Buffer.byteLength(text))}`;
  assert.equal((await load(await put("at-limit.json", pad(MAX_CALIBRATION_FILE_BYTES)))).ok, true);
  await bad(await put("over-limit.json", pad(MAX_CALIBRATION_FILE_BYTES + 1)), "calibration-file-too-large", "one byte over");
  await bad(await put("huge.json", pad(MAX_CALIBRATION_FILE_BYTES * 4)), "calibration-file-too-large", "four times over");

  await bad(path.join(dir, "absent.json"), "calibration-file-missing", "no file");
  await bad(path.join(dir, "good.json", "below-a-file.json"), "calibration-file-missing", "a path below a file");
  await mkdir(path.join(dir, "folder.json"));
  await bad(path.join(dir, "folder.json"), "calibration-file-unreadable", "a directory");
  await symlink(good, path.join(dir, "link.json"));
  await bad(path.join(dir, "link.json"), "calibration-file-unreadable", "a symlink to a good file");
  await symlink(path.join(dir, "absent.json"), path.join(dir, "dangling.json"));
  await bad(path.join(dir, "dangling.json"), "calibration-file-unreadable", "a symlink to nothing");
  // A FIFO with no writer would hold a plain open for ever. It is not opened.
  execFileSync("mkfifo", [path.join(dir, "fifo.json")]);
  await bad(path.join(dir, "fifo.json"), "calibration-file-unreadable", "a FIFO");

  // A path that is not a plain file path is not read, whatever is behind it.
  for (const file of [`${dir}/../${path.basename(dir)}/good.json`, "~/good.json", `file://${good}`, `http://127.0.0.1/${MARKER}.json`, "", 42, null]) {
    await bad(file, "calibration-file-unreadable", JSON.stringify(file));
  }

  const invalid = {
    "empty": "",
    "not JSON": `{ "version": 1, ${MARKER}`,
    "a byte order mark": Buffer.concat([Buffer.from([0xef, 0xbb, 0xbf]), Buffer.from(text)]),
    "bytes that are not UTF-8": Buffer.concat([Buffer.from(text.slice(0, -1)), Buffer.from([0xff, 0xfe]), Buffer.from("}")]),
    "a UTF-8 sequence cut short": Buffer.concat([Buffer.from('{"version":1,"status":"selected","probes":{},"x":"'), Buffer.from([0xe2, 0x82]), Buffer.from('"}')]),
    "UTF-16": Buffer.from(text, "utf16le"),
    "a list": "[]",
    "a number": "1",
    "a candidate that nobody selected": JSON.stringify({ ...body, status: "candidate" }),
    "a probe that is not known": JSON.stringify(selected({ other: { a: 1, b: 0 } })),
    "both transforms": JSON.stringify(selected({ data_loss: { a: 1, b: 0, temperature: 1 } })),
    "a slope out of range": JSON.stringify(selected({ data_loss: { a: 21, b: 0 } })),
    "a number JSON cannot hold": '{"version":1,"status":"selected","probes":{"data_loss":{"a":1e999,"b":0}}}',
    "a field that is not known": JSON.stringify({ ...body, apiKey: MARKER }),
    "a value after the object": `${text}\n${text}`,
  };
  let index = 0;
  for (const [name, data] of Object.entries(invalid)) {
    index += 1;
    await bad(await put(`invalid-${index}.json`, data), "calibration-file-invalid", name);
  }
  // Nothing of a file, a path or a marker is in what comes back.
  for (const name of await readdir(dir)) {
    const found = await load(path.join(dir, name));
    if (found.ok) continue;
    assert.deepEqual(Object.keys(found), ["ok", "reason", "calibration"]);
    assert.ok(CLOSED.includes(found.reason), name);
  }
});

test("a file that grows after its size was checked is refused by what was read", async () => {
  // A handle whose size says 10 bytes and whose read keeps giving more: the file grew.
  const growing = (total) => {
    let given = 0;
    const reads = [];
    return {
      reads,
      stat: async () => ({ isFile: () => true, size: 10 }),
      read: async (buffer, offset, length) => {
        reads.push(length);
        const bytesRead = Math.min(length, total - given, 4096);
        buffer.fill(0x20, offset, offset + bytesRead);
        given += bytesRead;
        return { bytesRead };
      },
    };
  };
  const over = growing(MAX_CALIBRATION_FILE_BYTES + 5000);
  assert.deepEqual(await readBoundedHandle(over), { ok: false, reason: "calibration-file-too-large" });
  // No more than one byte over the limit is ever asked for: the first read asks for all of it,
  // and each later one for what is left. Reads of 4096 bytes reach 16385 on the fifth.
  assert.equal(over.reads[0], MAX_CALIBRATION_FILE_BYTES + 1);
  assert.equal(Math.max(...over.reads), MAX_CALIBRATION_FILE_BYTES + 1);
  assert.deepEqual(over.reads, [16385, 12289, 8193, 4097, 1]);
  const oneOver = await readBoundedHandle(growing(MAX_CALIBRATION_FILE_BYTES + 1));
  assert.deepEqual(oneOver, { ok: false, reason: "calibration-file-too-large" });
  const atLimit = await readBoundedHandle(growing(MAX_CALIBRATION_FILE_BYTES));
  assert.deepEqual([atLimit.ok, atLimit.bytes.length], [true, MAX_CALIBRATION_FILE_BYTES]);
  // What the size says is checked too, before anything is read.
  let read = 0;
  const big = { stat: async () => ({ isFile: () => true, size: MAX_CALIBRATION_FILE_BYTES + 1 }), read: async () => { read += 1; return { bytesRead: 0 }; } };
  assert.deepEqual(await readBoundedHandle(big), { ok: false, reason: "calibration-file-too-large" });
  const notFile = { stat: async () => ({ isFile: () => false, size: 1 }), read: async () => { read += 1; return { bytesRead: 0 }; } };
  assert.deepEqual(await readBoundedHandle(notFile), { ok: false, reason: "calibration-file-unreadable" });
  assert.equal(read, 0);
});

test("a calibration file that cannot be used sends no probe, and the rules answer with its closed reason", async () => {
  const dir = await tempDir();
  const option = { decisionAction: "ask", command: DELETE_POD };
  const context = { requiredCollectors: ["a", "b"], observedCollectors: ["a"], findings: [BROKER_FINDING] };
  const plain = await scoreAskOption(option, context);
  await mkdir(path.join(dir, "folder.json"));
  await writeFile(path.join(dir, "big.json"), " ".repeat(MAX_CALIBRATION_FILE_BYTES + 1));
  await writeFile(path.join(dir, "bad.json"), `{ ${MARKER}`);
  await writeFile(path.join(dir, "candidate.json"), JSON.stringify({ version: 1, status: "candidate", probes: {} }));
  const cases = [
    [{ calibrationFile: path.join(dir, "absent.json") }, "calibration-file-missing"],
    [{ calibrationFile: path.join(dir, "folder.json") }, "calibration-file-unreadable"],
    [{ calibrationFile: `../${MARKER}.json` }, "calibration-file-unreadable"],
    [{ calibrationFile: path.join(dir, "big.json") }, "calibration-file-too-large"],
    [{ calibrationFile: path.join(dir, "bad.json") }, "calibration-file-invalid"],
    [{ calibrationFile: path.join(dir, "candidate.json") }, "calibration-file-invalid"],
    [{ calibration: { version: 1, status: "candidate", probes: {} } }, "calibration-file-invalid"],
    [{ calibration: selected({ data_loss: { a: 0, b: 0 } }) }, "calibration-file-invalid"],
    [{ calibration: "not a calibration" }, "calibration-file-invalid"],
  ];
  for (const [extra, reason] of cases) {
    for (const backend of ["local-logprobs", "jev"]) {
      const stub = backend === "jev" ? jevStub((ids) => ({ scores: Object.fromEntries(ids.map((id) => [id, riskIds.has(id) ? 0 : 1])) })) : logprobStub((probe) => (riskIds.has(probe.id) ? 0 : 1));
      const settings = backend === "jev" ? { backend, allowRemote: true, baseUrl: REMOTE } : { backend, baseUrl: LOCAL };
      const score = await scoreAskOption(option, context, { ...settings, fetchImpl: stub.fetchImpl, ...extra });
      const label = `${backend} ${reason} ${Object.keys(extra)}`;
      assert.deepEqual([score.backendUsed, score.reason, score.fallbackReason], [false, reason, reason], label);
      assert.equal(stub.calls.length, 0, label);
      assert.deepEqual([score.riskPercent, score.solvesPercent, score.riskBand, score.solvesBand], [plain.riskPercent, plain.solvesPercent, plain.riskBand, plain.solvesBand], label);
      assert.deepEqual([score.probes, score.rawProbes, score.calibration, score.uncertainty, score.diagnostics], [null, null, null, null, null], label);
      assert.equal(JSON.stringify(score).includes(MARKER), false, label);
      assert.equal(JSON.stringify(score).includes(dir), false, label);
    }
  }
  // A list of options reads the file once and falls back the same way for each.
  const stub = logprobStub(() => 0.5);
  const ranked = await scoreAskOptions([option, { command: GET_PODS }], context, { backend: "local-logprobs", baseUrl: LOCAL, fetchImpl: stub.fetchImpl, calibrationFile: path.join(dir, "absent.json") });
  assert.deepEqual(ranked.map((entry) => entry.score.fallbackReason), ["calibration-file-missing", "calibration-file-missing"]);
  assert.equal(stub.calls.length, 0);
  // The deterministic backend reads no calibration file at all.
  const rules = await scoreAskOption(option, context, { backend: "deterministic", calibrationFile: path.join(dir, "absent.json") });
  assert.deepEqual([rules.reason, rules.fallbackReason, rules.riskPercent, rules.solvesPercent], [null, null, plain.riskPercent, plain.solvesPercent]);
});

// ---- 5. the shared prefix

test("every probe of an option is sent with the same bytes up to its question", async () => {
  const seen = [];
  const server = createServer((request, response) => {
    const chunks = [];
    request.on("data", (chunk) => chunks.push(chunk));
    request.on("end", () => {
      seen.push({ url: request.url, raw: Buffer.concat(chunks), headers: request.headers });
      send(response, 200, logprobBody(0.5));
    });
  });
  await new Promise((resolve) => { server.listen(0, "127.0.0.1", resolve); });
  try {
    const baseUrl = `http://127.0.0.1:${server.address().port}/v1`;
    const option = { decisionAction: "ask", command: DELETE_POD, summary: "Restart the broker pod; caf\u00e9 cluster.", target: { kind: "Pod", name: "lab-broker-0" } };
    const context = { requiredCollectors: ["a", "b"], observedCollectors: ["a"], findings: [BROKER_FINDING], symptom: "The broker is not ready." };
    const lead = Buffer.from("\\n\\nQuestion: ");
    const prefixesOf = (requests) => requests.map((entry) => {
      const at = entry.raw.indexOf(lead);
      assert.ok(at > 0, "the request holds the question lead");
      assert.equal(entry.raw.indexOf(lead, at + 1), -1, "once");
      return entry.raw.subarray(0, at + lead.length);
    });

    const score = await scoreAskOption(option, context, { backend: "local-logprobs", baseUrl, model: "m" });
    assert.equal(score.backendUsed, true);
    assert.equal(seen.length, 7);
    const first = prefixesOf(seen);
    for (const prefix of first) assert.equal(Buffer.compare(prefix, first[0]), 0, "the raw bytes of the prefix are the same");
    assert.equal(new Set(first.map(sha256)).size, 1);
    // The prefix is the whole body but the question, and holds the model, the settings, the system prompt and the subject.
    const prefixText = first[0].toString("utf8");
    assert.ok(prefixText.startsWith('{"model":"m","temperature":0,"max_tokens":1,"logprobs":true,"top_logprobs":5,"messages":[{"role":"system","content":"You judge one proposed action'));
    for (const part of ["Command: kubectl --context kind-lab -n kafka delete pod lab-broker-0", "Summary: Restart the broker pod; caf\u00e9 cluster.", "Targets: Pod lab-broker-0", "Rule floor: 45% (MEDIUM).", `Active findings: ${BROKER_FINDING}`, "Required read-only checks observed: 1 of 2."]) {
      assert.ok(prefixText.includes(part), part);
    }
    assert.equal(scrubText(prefixText), prefixText, "the prefix is scrubbed text");
    // What follows the prefix is the one thing that differs: seven questions, each sent once.
    const tails = seen.map((entry, index) => entry.raw.subarray(first[index].length).toString("utf8"));
    assert.equal(new Set(tails).size, 7);
    assert.deepEqual([...tails].sort(), ALL_PROBES.map((probe) => `${probe.question}\\nAnswer Yes or No."}]}`).sort());
    assert.ok(first[0].length > 4 * Math.max(...tails.map((tail) => Buffer.byteLength(tail))), "the shared part is most of the request");
    // The same bytes the module says it shares, and the same headers on every request.
    const subject = JSON.parse(seen[0].raw.toString("utf8")).messages[1].content.split("\n\nQuestion: ")[0];
    assert.equal(Buffer.compare(first[0], Buffer.from(sharedProbePrefix(subject, "m"))), 0);
    for (const probe of ALL_PROBES) assert.ok(logprobRequestBody(probe, subject, "m").startsWith(sharedProbePrefix(subject, "m")), probe.id);
    assert.equal(new Set(seen.map((entry) => `${entry.url} ${entry.headers["content-type"]} ${entry.headers.authorization ?? ""}`)).size, 1);

    // Scored again, the same option gives the same prefix: there is no clock, id or counter in it.
    seen.length = 0;
    await scoreAskOption(structuredClone(option), structuredClone(context), { backend: "local-logprobs", baseUrl, model: "m", probeConcurrency: 1 });
    assert.equal(Buffer.compare(prefixesOf(seen)[0], first[0]), 0);
    assert.equal(new Set(prefixesOf(seen).map(sha256)).size, 1);

    // The subject is canonical: a decomposed character, a CR LF and spaces at a line end give the same bytes.
    seen.length = 0;
    await scoreAskOption({ ...option, summary: "Restart the broker pod;  cafe\u0301 cluster.\r\n   " }, context, { backend: "local-logprobs", baseUrl, model: "m" });
    assert.equal(Buffer.compare(prefixesOf(seen)[0], first[0]), 0);

    // A read asks the three solves probes only, and they share one prefix too.
    seen.length = 0;
    const read = await scoreAskOption({ command: GET_PODS }, context, { backend: "local-logprobs", baseUrl, model: "m" });
    assert.deepEqual([read.backendUsed, seen.length], [true, 3]);
    assert.equal(new Set(prefixesOf(seen).map(sha256)).size, 1);
  } finally {
    await new Promise((resolve) => { server.close(resolve); });
  }
});

test("the subject block has one canonical form", () => {
  assert.equal(canonicalSubject("a  \r\nb\t\rc\n"), "a\nb\nc");
  assert.equal(canonicalSubject("cafe\u0301"), "caf\u00e9");
  assert.equal(canonicalSubject("\n\n a \n\n"), "a");
  assert.equal(canonicalSubject(canonicalSubject("x \r\n y ")), canonicalSubject("x \r\n y "));
  assert.equal(canonicalSubject(undefined), "");
});

// ---- 6. concurrency, mapping, cancellation

test("answers are kept under their probe id whatever order they come back in", async () => {
  const option = { decisionAction: "ask", command: DELETE_POD };
  const context = { requiredCollectors: ["a"], observedCollectors: ["a"], findings: [BROKER_FINDING] };
  const wanted = { data_loss: 0.11, irreversible: 0.22, availability: 0.33, roll: 0.44, targets_cause: 0.55, evidence_supports: 0.66, sufficient: 0.77 };
  // Release orders over all seven requests out at once: reversed, inside out, and a fixed shuffle.
  const orders = [[6, 5, 4, 3, 2, 1, 0], [3, 2, 4, 1, 5, 0, 6], [2, 6, 0, 4, 1, 5, 3], [0, 1, 2, 3, 4, 5, 6]];
  const results = [];
  for (const order of orders) {
    const gate = gatedFetch();
    const pending = scoreAskOption(option, context, { backend: "local-logprobs", baseUrl: LOCAL, fetchImpl: gate.fetchImpl, probeConcurrency: 7 });
    await gate.arrived(7);
    for (const index of order) gate.calls[index].reply(ok(wanted[gate.calls[index].probe.id]));
    const score = await pending;
    assert.equal(score.backendUsed, true, String(order));
    for (const [id, p] of Object.entries(wanted)) near({ ...score.rawProbes.risk, ...score.rawProbes.solves }[id], p, `${order} ${id}`);
    assert.deepEqual(Object.keys(score.probes.risk), RISK_PROBES.map((probe) => probe.id));
    assert.deepEqual(Object.keys(score.probes.solves), SOLVES_PROBES.map((probe) => probe.id));
    results.push([score.riskPercent, score.solvesPercent]);
  }
  // availability 0.33 at weight 0.85 is 28, under the floor of 45. The solves probes average 0.66.
  assert.deepEqual(results, orders.map(() => [45, 66]));

  // With two out at a time, answering the later one first still maps each to its own probe.
  const gate = gatedFetch();
  const pending = scoreAskOption(option, context, { backend: "local-logprobs", baseUrl: LOCAL, fetchImpl: gate.fetchImpl, probeConcurrency: 2 });
  for (let answered = 0; answered < 7; answered += 1) {
    await gate.arrived(Math.min(7, answered + 2));
    const open = gate.calls.filter((call) => !call.settled);
    const next = open[open.length - 1];
    next.reply(ok(wanted[next.probe.id]));
  }
  const score = await pending;
  for (const [id, p] of Object.entries(wanted)) near({ ...score.rawProbes.risk, ...score.rawProbes.solves }[id], p, id);
});

test("no more probe requests are out at once than probeConcurrency allows", async () => {
  const option = { decisionAction: "ask", command: DELETE_POD };
  for (const [given, limit] of [[1, 1], [2, 2], [3, 3], [4, 4], [5, 5], [6, 6], [7, 7], [undefined, 4]]) {
    const gate = gatedFetch();
    const pending = scoreAskOption(option, {}, { backend: "local-logprobs", baseUrl: LOCAL, fetchImpl: gate.fetchImpl, ...(given === undefined ? {} : { probeConcurrency: given }) });
    for (let answered = 0; answered < 7; answered += 1) {
      // The next request only starts when one came back: exactly `limit` are out until fewer are left.
      await gate.arrived(Math.min(7, answered + limit));
      assert.equal(gate.calls.length, Math.min(7, answered + limit), `limit ${limit}, ${answered} answered`);
      assert.equal(gate.state.inFlight, Math.min(limit, 7 - answered), `limit ${limit}, ${answered} answered`);
      gate.calls[answered].reply(ok(0.5));
    }
    const score = await pending;
    assert.equal(score.backendUsed, true);
    assert.deepEqual([gate.calls.length, gate.state.peak, gate.state.inFlight], [7, limit, 0], `limit ${limit}`);
    assert.deepEqual([score.diagnostics.requests, score.diagnostics.peakInFlight, score.diagnostics.probeConcurrency], [7, limit, limit]);
    // The requests start in the order of the probes.
    assert.deepEqual(gate.calls.map((call) => call.probe.id), PROBE_IDS);
  }
});

test("one probe that fails cancels the requests still out, starts no other, and throws the partial batch away", async () => {
  const option = { decisionAction: "ask", command: DELETE_POD };
  const context = { requiredCollectors: ["a"], observedCollectors: [], findings: [BROKER_FINDING] };
  const plain = await scoreAskOption(option, context);
  const failures = [
    ["an answer with no logprobs", (call) => call.reply({ status: 200, json: async () => ({ choices: [{ message: { content: "Yes" } }] }) }), "missing-logprobs", "probe-invalid-response"],
    ["a status 500", (call) => call.reply({ status: 500, json: async () => ({}) }), "backend-http-error", "probe-invalid-response"],
    ["a body that is not JSON", (call) => call.reply({ status: 200, text: async () => "<html>" }), "backend-error", "probe-invalid-response"],
    ["a redirect", (call) => call.reply({ status: 307, json: async () => ({}) }), "backend-redirect", "probe-redirect-refused"],
    ["a connection that fails", (call) => call.fail(new Error("connect ECONNREFUSED")), "backend-error", "probe-network-error"],
    ["a request that timed out", (call) => call.fail(Object.assign(new Error("slow"), { name: "TimeoutError" })), "timeout", "probe-timeout"],
  ];
  for (const [name, breakIt, reason, closed] of failures) {
    const gate = gatedFetch();
    const clock = manualTimers();
    const pending = scoreAskOption(option, context, { backend: "local-logprobs", baseUrl: LOCAL, fetchImpl: gate.fetchImpl, setTimer: clock.setTimer, timeoutMs: 900 });
    await gate.arrived(4);
    // Two good answers first: they are part of the batch that is thrown away.
    gate.calls[0].reply(ok(0.99));
    await gate.arrived(5);
    gate.calls[1].reply(ok(0.99));
    await gate.arrived(6);
    breakIt(gate.calls[2]);
    const score = await pending;
    assert.deepEqual([score.backendUsed, score.reason, score.fallbackReason], [false, reason, closed], name);
    assert.ok(CLOSED.includes(score.fallbackReason), name);
    // The three still out were cancelled by their signal, and the seventh was never sent.
    assert.equal(gate.calls.length, 6, name);
    assert.deepEqual(gate.calls.map((call) => call.aborted), [false, false, false, true, true, true], name);
    assert.equal(gate.state.inFlight, 0, name);
    // Half an answer is not kept: the numbers are the rules' own, and no probe is reported.
    assert.deepEqual([score.riskPercent, score.solvesPercent, score.riskBand, score.solvesBand], [plain.riskPercent, plain.solvesPercent, plain.riskBand, plain.solvesBand], name);
    assert.deepEqual([score.probes, score.rawProbes, score.calibration, score.uncertainty, score.diagnostics], [null, null, null, null, null], name);
    // One timer for each request that started, each for the request budget, and every one was cleared.
    assert.deepEqual(clock.timers.map((timer) => timer.ms), [900, 900, 900, 900, 900, 900], name);
    assert.equal(clock.timers.every((timer) => timer.cancelled), true, name);
  }
});

test("a request that outlives its budget ends the batch as probe-timeout, with every timer cleared", async () => {
  const option = { decisionAction: "ask", command: DELETE_POD };
  const plain = await scoreAskOption(option);
  for (const which of [0, 3]) {
    const gate = gatedFetch();
    const clock = manualTimers();
    const pending = scoreAskOption(option, {}, { backend: "local-logprobs", baseUrl: LOCAL, fetchImpl: gate.fetchImpl, setTimer: clock.setTimer, timeoutMs: 1500 });
    await gate.arrived(4);
    assert.deepEqual(clock.timers.map((timer) => [timer.ms, timer.cancelled]), [[1500, false], [1500, false], [1500, false], [1500, false]]);
    // The budget of one request runs out. Nothing here waited for it.
    clock.timers[which].run();
    const score = await pending;
    assert.deepEqual([score.backendUsed, score.reason, score.fallbackReason], [false, "timeout", "probe-timeout"]);
    assert.deepEqual([score.riskPercent, score.solvesPercent], [plain.riskPercent, plain.solvesPercent]);
    assert.equal(gate.calls.length, 4, "no request started after the timeout");
    assert.equal(gate.calls.every((call) => call.aborted), true);
    assert.equal(clock.timers.length, 4);
    assert.equal(clock.timers.every((timer) => timer.cancelled), true);
  }
  // A fetch that never listens to its signal is not waited for either.
  const clock = manualTimers();
  let started = 0;
  let bothOut;
  const twoStarted = new Promise((resolve) => { bothOut = resolve; });
  const deaf = () => {
    started += 1;
    if (started === 2) bothOut();
    return new Promise(() => undefined);
  };
  const pending = scoreAskOption(option, {}, { backend: "local-logprobs", baseUrl: LOCAL, fetchImpl: deaf, setTimer: clock.setTimer, probeConcurrency: 2 });
  await twoStarted;
  assert.equal(started, 2);
  clock.timers[1].run();
  const score = await pending;
  assert.deepEqual([score.backendUsed, score.fallbackReason, started], [false, "probe-timeout", 2]);
  assert.equal(clock.timers.every((timer) => timer.cancelled), true);
  // The same for jev: one batch that outlives its budget.
  const jevGate = gatedFetch();
  const jevClock = manualTimers();
  const viaJev = scoreAskOption(option, {}, { backend: "jev", allowRemote: true, baseUrl: REMOTE, fetchImpl: jevGate.fetchImpl, setTimer: jevClock.setTimer });
  await jevGate.arrived(1);
  jevClock.timers[0].run();
  const jevScore = await viaJev;
  assert.deepEqual([jevScore.backendUsed, jevScore.reason, jevScore.fallbackReason, jevGate.calls.length], [false, "timeout", "probe-timeout", 1]);
  assert.equal(jevGate.calls[0].aborted, true);
});

test("on a real loopback server a fallback closes the sockets of the requests still out", async () => {
  const option = { decisionAction: "ask", command: DELETE_POD };
  const plain = await scoreAskOption(option);
  const target = await gatedServer();
  const server = await gatedServer();
  try {
    const pending = scoreAskOption(option, {}, { backend: "local-logprobs", baseUrl: server.baseUrl, model: "m" });
    await server.arrived(4);
    assert.equal(server.requests.length, 4, "four requests are out, and the other three wait");
    // One good answer, then a redirect to a second listener.
    send(server.requests[0].response, 200, logprobBody(0.99));
    await server.arrived(5);
    const redirected = server.requests[1];
    redirected.response.writeHead(307, { location: `${target.baseUrl}/chat/completions` });
    redirected.response.end();
    const score = await pending;
    assert.deepEqual([score.backendUsed, score.reason, score.fallbackReason], [false, "backend-redirect", "probe-redirect-refused"]);
    assert.deepEqual([score.riskPercent, score.solvesPercent, score.probes], [plain.riskPercent, plain.solvesPercent, null]);
    // The three requests that were never answered: each socket is closed from this side.
    const open = server.requests.filter((entry) => !entry.response.writableEnded);
    assert.equal(open.length, 3);
    await Promise.all(open.map((entry) => entry.closed));
    for (const entry of open) assert.equal(entry.response.writableFinished, false);
    assert.equal(server.requests.length, 5, "the last two probes were never sent");
    assert.equal(target.requests.length, 0, "nothing reached the redirect target");
  } finally {
    // close() only calls back when no connection is left open.
    await server.close();
    await target.close();
  }
});

// ---- 7. the closed reasons, one forced failure each

test("every forced failure names one reason from the closed list", async () => {
  const option = { decisionAction: "ask", command: DELETE_POD };
  const plain = await scoreAskOption(option);
  const fellBack = (score, reason, closed, label) => {
    assert.deepEqual([score.backendUsed, score.reason, score.fallbackReason], [false, reason, closed], label);
    assert.ok(CLOSED.includes(score.fallbackReason), label);
    assert.deepEqual([score.riskPercent, score.solvesPercent], [plain.riskPercent, plain.solvesPercent], label);
    assert.equal(score.probes, null, label);
  };
  const local = (fetchImpl, extra = {}) => scoreAskOption(option, {}, { backend: "local-logprobs", baseUrl: LOCAL, fetchImpl, ...extra });
  const jev = (fetchImpl, extra = {}) => scoreAskOption(option, {}, { backend: "jev", allowRemote: true, baseUrl: REMOTE, fetchImpl, ...extra });

  // The network.
  fellBack(await local(async () => { throw new Error("connect ECONNREFUSED"); }), "backend-error", "probe-network-error", "refused connection");
  fellBack(await local(async () => { throw new TypeError("fetch failed"); }), "backend-error", "probe-network-error", "fetch failed");
  fellBack(await scoreAskOption(option, {}, { backend: "local-logprobs", baseUrl: LOCAL, fetchImpl: "not a function" }), "no-fetch", "probe-network-error", "no fetch");
  // Time.
  fellBack(await local(async () => { throw Object.assign(new Error("slow"), { name: "TimeoutError" }); }), "timeout", "probe-timeout", "TimeoutError");
  fellBack(await local(async () => { throw Object.assign(new Error("gone"), { name: "AbortError" }); }), "timeout", "probe-timeout", "AbortError");
  // A redirect, as a status, as a flag and as what fetch throws.
  for (const status of [301, 302, 303, 307, 308]) fellBack(await local(async () => ({ status, json: async () => logprobBody(0.5) })), "backend-redirect", "probe-redirect-refused", `status ${status}`);
  fellBack(await local(async () => ({ status: 200, redirected: true, json: async () => logprobBody(0.5) })), "backend-redirect", "probe-redirect-refused", "redirected");
  fellBack(await local(async () => { throw Object.assign(new TypeError("fetch failed"), { cause: new Error("unexpected redirect") }); }), "backend-redirect", "probe-redirect-refused", "thrown redirect");
  fellBack(await jev(async () => ({ status: 302, json: async () => ({}) })), "backend-redirect", "probe-redirect-refused", "jev redirect");
  // An answer that is not one.
  fellBack(await local(async () => ({ status: 500, json: async () => ({}) })), "backend-http-error", "probe-invalid-response", "status 500");
  fellBack(await local(async () => ({ status: 204, json: async () => ({}) })), "missing-logprobs", "probe-invalid-response", "no body");
  fellBack(await local(async () => ({ status: 200, text: async () => "not json" })), "backend-error", "probe-invalid-response", "not JSON");
  fellBack(await local(async () => ({ status: 200, json: async () => ({ choices: [{ logprobs: { content: [{ top_logprobs: [{ token: "Perhaps", logprob: -0.1 }] }] } }] }) })), "missing-logprobs", "probe-invalid-response", "no Yes or No");
  fellBack(await local(async () => ({ status: 200, json: async () => ({ choices: [{ logprobs: { content: [{ top_logprobs: [{ token: "Yes", logprob: Number.NaN }, { token: "No", logprob: Number.POSITIVE_INFINITY }] }] } }] }) })), "missing-logprobs", "probe-invalid-response", "logprobs that are not numbers");
  // A probe output that is not a finite number from 0 to 1 fails the whole batch.
  for (const value of [Number.NaN, Number.POSITIVE_INFINITY, Number.NEGATIVE_INFINITY, -0.1, 1.1, -1e-9, 1.000001, "0.5", null, true, [0.5], {}]) {
    const all = jevStub((ids) => ({ scores: Object.fromEntries(ids.map((id) => [id, id === "roll" || id === "sufficient" ? value : 0.5])) }));
    // JSON has no NaN or Infinity, so those are given as the adapter would see them after parsing.
    const direct = async (url, init) => {
      const ids = JSON.parse(init.body).probes.map((probe) => probe.id);
      return { status: 200, json: async () => ({ scores: Object.fromEntries(ids.map((id) => [id, id === "roll" || id === "sufficient" ? value : 0.5])) }) };
    };
    fellBack(await jev(direct), "missing-scores", "probe-invalid-response", `jev ${String(value)}`);
    assert.equal(all.calls.length, 0);
    const listed = async (url, init) => ({ status: 200, json: async () => ({ probes: JSON.parse(init.body).probes.map((probe) => ({ id: probe.id, p_yes: value })) }) });
    fellBack(await jev(listed), "missing-scores", "probe-invalid-response", `jev list ${String(value)}`);
    const systemOne = async (url, init) => ({ status: 200, json: async () => ({ answers: Object.fromEntries(Object.keys(JSON.parse(init.body).questions).map((id) => [id, { noul: value }])) }) });
    fellBack(await jev(systemOne, { baseUrl: `https://scorer.${"invalid"}/v1/systemone`, apiKey: "k" }), "missing-scores", "probe-invalid-response", `systemone ${String(value)}`);
  }
  fellBack(await jev(async () => ({ status: 200, json: async () => ({}) })), "missing-scores", "probe-invalid-response", "jev empty");
  fellBack(await jev(async () => ({ status: 200, json: async () => ({ scores: {} }) })), "missing-scores", "probe-invalid-response", "jev no scores");
  // Some of the ids answered and one left out: an incomplete batch.
  const partial = (shape) => async (url, init) => {
    const body = JSON.parse(init.body);
    const ids = (body.probes ? body.probes.map((probe) => probe.id) : Object.keys(body.questions)).slice(0, -1);
    return { status: 200, json: async () => shape(ids) };
  };
  fellBack(await jev(partial((ids) => ({ scores: Object.fromEntries(ids.map((id) => [id, 0.5])) }))), "missing-scores", "probe-incomplete-batch", "jev scores");
  fellBack(await jev(partial((ids) => ({ probes: ids.map((id) => ({ id, p_yes: 0.5 })) }))), "missing-scores", "probe-incomplete-batch", "jev list");
  fellBack(await jev(partial((ids) => ({ answers: Object.fromEntries(ids.map((id) => [id, { noul: 0.5 }])) })), { baseUrl: `https://scorer.${"invalid"}/v1/systemone`, apiKey: "k" }), "missing-scores", "probe-incomplete-batch", "systemone");
  // The second jev batch failing throws the first one away too.
  let batches = 0;
  const secondFails = async (url, init) => {
    batches += 1;
    const ids = JSON.parse(init.body).probes.map((probe) => probe.id);
    return { status: 200, json: async () => ({ scores: Object.fromEntries((batches === 1 ? ids : ids.slice(1)).map((id) => [id, 0.99])) }) };
  };
  fellBack(await jev(secondFails), "missing-scores", "probe-incomplete-batch", "second batch");
  assert.equal(batches, 2);
});

test("an endpoint that is not this machine is refused before any request, as probe-egress-refused", async () => {
  const option = { decisionAction: "ask", command: DELETE_POD };
  const plain = await scoreAskOption(option);
  const stub = logprobStub(() => 0.5);
  const refused = async (settings, context, reason, label) => {
    const score = await scoreAskOption(option, context, { fetchImpl: stub.fetchImpl, ...settings });
    assert.deepEqual([score.backendUsed, score.reason, score.fallbackReason], [false, reason, "probe-egress-refused"], label);
    assert.deepEqual([score.riskPercent, score.solvesPercent, score.probes], [plain.riskPercent, plain.solvesPercent, null], label);
  };
  // Hosts built here, so no address literal sits in the file. None is ever called.
  const v6doc = ["2001", "db8", "", "1"].join(":");
  const v4doc = [192, 0, 2, 10].join(".");
  const far = [
    `http://${v4doc}:8080/v1`,
    `https://scorer.${"invalid"}/v1`,
    // A loopback name in front of another host: user info, a subdomain, a look-alike.
    `http://127.0.0.1@scorer.${"invalid"}/v1`,
    `http://localhost@scorer.${"invalid"}/v1`,
    `http://127.0.0.1:9@scorer.${"invalid"}:9/v1`,
    `http://127.0.0.1.scorer.${"invalid"}/v1`,
    `http://localhost.scorer.${"invalid"}/v1`,
    `http://127.0.0.1%2f@scorer.${"invalid"}/v1`,
    // Other addresses of this or another machine that are not the loopback names.
    `http://[${v6doc}]/v1`,
    "http://[::ffff:7f00:1]/v1",
    "http://[::]/v1",
    "http://0.0.0.0/v1",
    "http://127.0.0.2/v1",
    "http://127.1.1.1/v1",
    `http://${[169, 254, 169, 254].join(".")}/v1`,
    `http://${[10, 0, 0, 1].join(".")}/v1`,
  ];
  for (const baseUrl of far) {
    await refused({ backend: "local-logprobs", baseUrl }, {}, "non-loopback-refused", baseUrl);
    await refused({ backend: "local-logprobs", baseUrl, allowRemote: true }, { private: true }, "refused-private", baseUrl);
    await refused({ backend: "local-logprobs", baseUrl, allowRemote: true, sandbox: true }, {}, "refused-sandbox", baseUrl);
    // The config file refuses the same hosts for local-logprobs, without repeating them.
    assert.throws(() => parseOptionEvalConfig({ enabled: true, backend: "local-logprobs", model: "m", baseUrl }), quiet(/^option-eval config: "baseUrl" must/, baseUrl), baseUrl);
  }
  for (const baseUrl of [undefined, "", "not a url", "ftp://127.0.0.1/v1", "file:///tmp/x", 42]) {
    await refused({ backend: "local-logprobs", baseUrl }, {}, "no-base-url", String(baseUrl));
  }
  await refused({ backend: "jev", baseUrl: REMOTE }, {}, "remote-not-allowed", "jev without allowRemote");
  await refused({ backend: "jev", baseUrl: REMOTE, allowRemote: true }, { private: true }, "refused-private", "jev in a private session");
  await refused({ backend: "jev", baseUrl: REMOTE, allowRemote: true }, { sandbox: true }, "refused-sandbox", "jev in a sandbox");
  await refused({ backend: "jev", baseUrl: `https://scorer.${"invalid"}/v1/systemone`, allowRemote: true }, {}, "missing-api-key", "systemone with no key");
  const marked = await scoreAskOption({ ...option, summary: `Use ${MARKER} first.` }, {}, { backend: "local-logprobs", baseUrl: LOCAL, fetchImpl: stub.fetchImpl });
  assert.deepEqual([marked.backendUsed, marked.reason, marked.fallbackReason], [false, "refused-credential", "probe-egress-refused"]);
  assert.equal(stub.calls.length, 0, "nothing was sent");

  // Loopback is still asked, by every name it has.
  for (const baseUrl of ["http://127.0.0.1:9/v1", "http://localhost:9/v1", "http://[::1]:9/v1", "http://models.localhost:9/v1"]) {
    const asked = logprobStub(() => 0.5);
    const score = await scoreAskOption(option, { private: true }, { backend: "local-logprobs", baseUrl, fetchImpl: asked.fetchImpl, sandbox: true });
    assert.deepEqual([score.backendUsed, score.reason, score.fallbackReason, asked.calls.length], [true, null, null, 7], baseUrl);
    assert.equal(asked.calls.every((call) => call.url === `${baseUrl}/chat/completions`), true);
  }
  // A refused option is a hard block of the rules, on purpose. It is no fallback and no egress
  // refusal: the reason says it was not asked, and there is no fallback reason to count.
  for (const decisionAction of ["deny", "block", "redirect"]) {
    for (const settings of [{ backend: "local-logprobs", baseUrl: LOCAL, fetchImpl: stub.fetchImpl }, { backend: "jev", allowRemote: true, baseUrl: REMOTE, fetchImpl: stub.fetchImpl }]) {
      const blocked = await scoreAskOption({ decisionAction, command: DELETE_POD }, {}, settings);
      assert.deepEqual([blocked.reason, blocked.fallbackReason, blocked.riskPercent, blocked.solvesPercent, blocked.backendUsed], ["not-asked-blocked", null, 100, 0, false], `${decisionAction} ${settings.backend}`);
    }
  }
  // A backend name that is not known sends nothing, and that is a fallback.
  const unknown = await scoreAskOption(option, {}, { backend: "something-else", baseUrl: LOCAL, fetchImpl: stub.fetchImpl });
  assert.deepEqual([unknown.reason, unknown.fallbackReason], ["unknown-backend", "probe-egress-refused"]);
  assert.equal(stub.calls.length, 0);
  // With no fallback there is no reason of either kind: the rules alone, also for a refused option.
  const rules = await scoreAskOption(option);
  assert.deepEqual([rules.reason, rules.fallbackReason], [null, null]);
  const refusedByRules = await scoreAskOption({ decisionAction: "deny", command: DELETE_POD });
  assert.deepEqual([refusedByRules.reason, refusedByRules.fallbackReason], [null, null]);
});

// ---- 8. diagnostics: the server's own cache count, and latency from a clock

test("cache reuse is only what the server reports in usage.prompt_tokens_details.cached_tokens", async () => {
  const option = { decisionAction: "ask", command: DELETE_POD };
  const score = (usage) => {
    const stub = logprobStub(() => 0.5, usage);
    return scoreAskOption(option, {}, { backend: "local-logprobs", baseUrl: LOCAL, fetchImpl: stub.fetchImpl });
  };
  // Nothing reported: nothing is claimed, however alike the seven prefixes are.
  const silent = await score(undefined);
  assert.deepEqual([silent.diagnostics.cachedTokens, silent.diagnostics.cacheReports, silent.diagnostics.promptTokens], [null, 0, null]);
  const noDetails = await score({ prompt_tokens: 120, completion_tokens: 1 });
  assert.deepEqual([noDetails.diagnostics.cachedTokens, noDetails.diagnostics.cacheReports, noDetails.diagnostics.promptTokens], [null, 0, 840]);
  // The first request fills the cache and the other six reuse 100 tokens each.
  const reported = await score((nth) => ({ prompt_tokens: 120, prompt_tokens_details: { cached_tokens: nth === 1 ? 0 : 100 } }));
  assert.deepEqual([reported.diagnostics.cachedTokens, reported.diagnostics.cacheReports, reported.diagnostics.promptTokens], [600, 7, 840]);
  const zero = await score({ prompt_tokens: 120, prompt_tokens_details: { cached_tokens: 0 } });
  assert.deepEqual([zero.diagnostics.cachedTokens, zero.diagnostics.cacheReports], [0, 7]);
  // A count that is not a whole number of tokens is not a report.
  for (const cached of ["100", -1, 1.5, Number.NaN, null, true, { tokens: 100 }]) {
    const odd = await score({ prompt_tokens: 120, prompt_tokens_details: { cached_tokens: cached } });
    assert.deepEqual([odd.diagnostics.cachedTokens, odd.diagnostics.cacheReports], [null, 0], String(cached));
  }
  for (const usage of ["cached", 7, null, [], { prompt_tokens_details: "100" }, { cached_tokens: 100 }, { prompt_tokens_details: [100] }]) {
    const odd = await score(usage);
    assert.deepEqual([odd.diagnostics.cachedTokens, odd.diagnostics.cacheReports], [null, 0], JSON.stringify(usage));
  }
  // The diagnostics are a note. They move no number of the score.
  for (const other of [noDetails, reported, zero]) {
    assert.deepEqual([other.riskPercent, other.solvesPercent, other.riskBand, other.solvesBand, other.riskDriver, other.solvesDriver], [silent.riskPercent, silent.solvesPercent, silent.riskBand, silent.solvesBand, silent.riskDriver, silent.solvesDriver]);
  }
  // The rules alone and a fallback carry none.
  assert.equal((await scoreAskOption(option)).diagnostics, null);
});

test("latency is read from the clock that was given, by nearest rank", async () => {
  assert.equal(nearestRank([], 50), null);
  assert.equal(nearestRank([7], 50), 7);
  assert.equal(nearestRank([7], 95), 7);
  // Of ten values the 5th is the median and the 10th is p95: ceil(0.5 * 10) and ceil(0.95 * 10).
  assert.equal(nearestRank([10, 9, 8, 7, 6, 5, 4, 3, 2, 1], 50), 5);
  assert.equal(nearestRank([10, 9, 8, 7, 6, 5, 4, 3, 2, 1], 95), 10);
  // Of twenty values the 19th is p95: ceil(0.95 * 20).
  assert.equal(nearestRank(Array.from({ length: 20 }, (_, index) => index + 1), 95), 19);
  assert.equal(nearestRank([3, Number.NaN, 1, "2", 2], 50), 2);

  const option = { decisionAction: "ask", command: DELETE_POD };
  // One request at a time. The clock is read when a request starts and when it ends.
  const latencies = [70, 10, 30, 50, 20, 60, 40];
  const reads = latencies.flatMap((ms, index) => [1000 * index, 1000 * index + ms]);
  const stub = logprobStub(() => 0.5);
  const score = await scoreAskOption(option, {}, { backend: "local-logprobs", baseUrl: LOCAL, fetchImpl: stub.fetchImpl, probeConcurrency: 1, now: scriptedClock(reads) });
  // Sorted: 10 20 30 40 50 60 70. The 4th is the median, and ceil(0.95 * 7) is the 7th.
  assert.deepEqual([score.diagnostics.latencyMsP50, score.diagnostics.latencyMsP95, score.diagnostics.requests], [40, 70, 7]);
  // A clock that runs backwards gives 0, never a negative latency.
  const backwards = await scoreAskOption(option, {}, { backend: "local-logprobs", baseUrl: LOCAL, fetchImpl: stub.fetchImpl, probeConcurrency: 1, now: scriptedClock([500, 100]) });
  assert.deepEqual([backwards.diagnostics.latencyMsP50, backwards.diagnostics.latencyMsP95], [0, 0]);
  // `now` as a date is still the date memory is read for, and the score is the same.
  const dated = await scoreAskOption(option, {}, { backend: "local-logprobs", baseUrl: LOCAL, fetchImpl: stub.fetchImpl, now: new Date("2026-12-01T00:00:00Z") });
  assert.deepEqual([dated.backendUsed, dated.riskPercent, dated.solvesPercent], [true, score.riskPercent, score.solvesPercent]);
});

// ---- 9. calibration in the score

test("each raw probability is calibrated before the probes are put together", async () => {
  const option = { decisionAction: "ask", command: DELETE_POD };
  const context = { requiredCollectors: ["a"], observedCollectors: ["a"], findings: [BROKER_FINDING] };
  const raw = { data_loss: 0.75, irreversible: 0.2, availability: 0.2, roll: 0.2, targets_cause: 0.8, evidence_supports: 0.5, sufficient: 0.2 };
  const calibration = selected({ data_loss: { a: 2, b: 0 }, targets_cause: { temperature: 2 }, evidence_supports: { a: 1, b: Math.log(3) }, sufficient: { temperature: 0.5 } });
  const run = (extra) => {
    const stub = logprobStub((probe) => raw[probe.id]);
    return scoreAskOption(option, context, { backend: "local-logprobs", baseUrl: LOCAL, fetchImpl: stub.fetchImpl, ...extra });
  };
  const plain = await run({});
  // Uncalibrated: data_loss 0.75 at weight 1 is 75. The solves probes average (0.8 + 0.5 + 0.2) / 3 = 0.5.
  assert.deepEqual([plain.riskPercent, plain.solvesPercent], [75, 50]);
  assert.deepEqual(plain.calibration, { applied: false, sources: [] });
  assert.deepEqual(plain.probes, plain.rawProbes);

  const dir = await tempDir();
  await writeFile(path.join(dir, "calibration.json"), JSON.stringify(calibration));
  for (const extra of [{ calibration }, { calibrationFile: path.join(dir, "calibration.json") }, { calibrationFile: "calibration.json", calibrationRoot: dir }]) {
    const score = await run(extra);
    assert.deepEqual([score.backendUsed, score.reason, score.fallbackReason], [true, null, null]);
    // data_loss 0.75 becomes 0.9, so Risk is 90. The solves probes become 2/3, 0.75 and 1/17:
    // (0.666667 + 0.75 + 0.058824) / 3 = 0.491830, which is 49.
    assert.deepEqual([score.riskPercent, score.solvesPercent], [90, 49]);
    near(score.probes.risk.data_loss, 0.9);
    near(score.probes.solves.targets_cause, 2 / 3);
    near(score.probes.solves.evidence_supports, 0.75);
    near(score.probes.solves.sufficient, 1 / 17);
    // A probe the file does not name is as the backend gave it.
    near(score.probes.risk.roll, 0.2);
    for (const [id, p] of Object.entries(raw)) near({ ...score.rawProbes.risk, ...score.rawProbes.solves }[id], p, id);
    assert.deepEqual(score.calibration, { applied: true, sources: ["config"] });
  }
  // The transform is applied to each probe and not to the number they are put together into:
  // calibrating the average 0.5 of the solves probes with any one of these would not give 49.
  for (const params of Object.values(calibration.probes)) assert.notEqual(Math.round(100 * calibrateProbability(0.5, params)), 49);

  // The ends: a backend that says 0 and 1 is calibrated from inside the ends, and the bounds hold.
  const extreme = selected(Object.fromEntries(PROBE_IDS.map((id) => [id, riskIds.has(id) ? { a: 20, b: -20 } : { a: 20, b: 20 }])));
  const lying = logprobStub((probe) => (riskIds.has(probe.id) ? 0 : 1));
  const held = await scoreAskOption(option, { requiredCollectors: ["a", "b"], observedCollectors: [] }, { backend: "local-logprobs", baseUrl: LOCAL, fetchImpl: lying.fetchImpl, calibration: extreme });
  assert.deepEqual([held.backendUsed, held.riskPercent, held.floorPercent, held.solvesPercent, held.ceilingPercent], [true, 45, 45, 35, 35]);
  for (const p of [...Object.values(held.probes.risk), ...Object.values(held.probes.solves)]) assert.ok(Number.isFinite(p) && p >= 0 && p <= 1);
});

test("a probability the server already calibrated is not calibrated a second time", async () => {
  const option = { decisionAction: "ask", command: DELETE_POD };
  const context = { requiredCollectors: ["a"], observedCollectors: ["a"], findings: [BROKER_FINDING] };
  const calibration = selected(Object.fromEntries(PROBE_IDS.map((id) => [id, { a: 2, b: 0 }])));
  const jev = (reply) => {
    const stub = jevStub(reply);
    return scoreAskOption(option, context, { backend: "jev", allowRemote: true, baseUrl: REMOTE, fetchImpl: stub.fetchImpl, calibration });
  };
  const scores = (ids) => Object.fromEntries(ids.map((id) => [id, 0.75]));
  const everyProbe = (score) => [...Object.values(score.probes.risk), ...Object.values(score.probes.solves)];

  // Not marked: every 0.75 becomes 0.9. Risk is 0.9 at weight 1, and the solves probes average 0.9.
  const once = await jev((ids) => ({ scores: scores(ids) }));
  for (const p of everyProbe(once)) near(p, 0.9);
  assert.deepEqual([once.riskPercent, once.solvesPercent, once.calibration], [90, 90, { applied: true, sources: ["config"] }]);

  // Marked on the reply: every 0.75 stays 0.75.
  const marked = await jev((ids) => ({ calibrated: true, scores: scores(ids) }));
  for (const p of everyProbe(marked)) assert.equal(p, 0.75);
  assert.deepEqual([marked.riskPercent, marked.solvesPercent, marked.calibration], [75, 75, { applied: true, sources: ["server"] }]);
  assert.deepEqual(marked.probes, marked.rawProbes);
  const markedList = await jev((ids) => ({ calibrated: true, probes: ids.map((id) => ({ id, p_yes: 0.75 })) }));
  for (const p of everyProbe(markedList)) assert.equal(p, 0.75);

  // Marked on some entries of the list: those stay, and the others are calibrated once.
  const mixed = await jev((ids) => ({ probes: ids.map((id) => ({ id, p_yes: 0.75, ...(id === "data_loss" || id === "sufficient" ? { calibrated: true } : {}) })) }));
  assert.equal(mixed.probes.risk.data_loss, 0.75);
  assert.equal(mixed.probes.solves.sufficient, 0.75);
  near(mixed.probes.risk.roll, 0.9);
  near(mixed.probes.solves.targets_cause, 0.9);
  assert.deepEqual(mixed.calibration, { applied: true, sources: ["config", "server"] });

  // Only the literal true counts. Anything else is calibrated here.
  for (const flag of ["true", 1, "yes", {}, [], null, false]) {
    const other = await jev((ids) => ({ calibrated: flag, scores: scores(ids) }));
    for (const p of everyProbe(other)) near(p, 0.9, JSON.stringify(flag));
  }
  // With no calibration configured a marked reply changes nothing either way.
  const stub = jevStub((ids) => ({ calibrated: true, scores: scores(ids) }));
  const bare = await scoreAskOption(option, context, { backend: "jev", allowRemote: true, baseUrl: REMOTE, fetchImpl: stub.fetchImpl });
  assert.deepEqual([bare.riskPercent, bare.solvesPercent, bare.calibration], [75, 75, { applied: true, sources: ["server"] }]);
});

test("the uncertainty band is read on the calibrated probability, and is advice only", async () => {
  const option = { decisionAction: "ask", command: DELETE_POD };
  const context = { requiredCollectors: ["a"], observedCollectors: ["a"], findings: [BROKER_FINDING] };
  const raw = { data_loss: 0.7, irreversible: 0.05, availability: 0.25, roll: 0.75, targets_cause: 0.9, evidence_supports: 0.249, sufficient: 0.751 };
  const run = (extra = {}) => {
    const stub = logprobStub((probe) => raw[probe.id]);
    return scoreAskOption(option, context, { backend: "local-logprobs", baseUrl: LOCAL, fetchImpl: stub.fetchImpl, ...extra }).then((score) => ({ score, calls: stub.calls }));
  };
  const plain = await run();
  // The ends are inside the band: 0.25 and 0.75 are flagged, 0.249 and 0.751 are not.
  assert.deepEqual(plain.score.uncertainty, { band: [0.25, 0.75], uncertain: true, probeIds: ["data_loss", "availability", "roll"] });
  // Calibrated, 0.7 leaves the band (odds 7/3 squared are 49/9, which is 0.845) and 0.9 enters it (a temperature of 20 gives 0.527).
  const calibrated = await run({ calibration: selected({ data_loss: { a: 2, b: 0 }, targets_cause: { temperature: 20 } }) });
  near(calibrated.score.probes.risk.data_loss, 49 / 58);
  assert.deepEqual(calibrated.score.uncertainty.probeIds, ["availability", "roll", "targets_cause"]);
  // Another band, and one that holds nothing.
  assert.deepEqual((await run({ uncertaintyBand: [0.8, 0.95] })).score.uncertainty, { band: [0.8, 0.95], uncertain: true, probeIds: ["targets_cause"] });
  assert.deepEqual((await run({ uncertaintyBand: [0.4, 0.6] })).score.uncertainty, { band: [0.4, 0.6], uncertain: false, probeIds: [] });
  const all = await run({ uncertaintyBand: [0, 1] });
  assert.deepEqual(all.score.uncertainty.probeIds, PROBE_IDS);

  // Advice only: whatever the band says, the numbers, the bands, the drivers and the requests are the same.
  const shown = (score) => [score.riskPercent, score.riskBand, score.riskDriver, score.solvesPercent, score.solvesBand, score.solvesDriver, score.floorPercent, score.ceilingPercent, score.hardBlocked, score.hardReadOnly, formatAskOptionScore(score)];
  for (const other of [all, await run({ uncertaintyBand: [0.4, 0.6] }), await run({ uncertaintyBand: [0.8, 0.95] })]) {
    assert.deepEqual(shown(other.score), shown(plain.score));
    assert.equal(other.calls.length, 7, "no request is added for a flagged score");
    assert.deepEqual(other.calls.map((call) => call.url), plain.calls.map((call) => call.url));
  }
  // A flagged score sends nothing anywhere else: with every probe flagged and a remote endpoint
  // configured as allowed, the only requests are the seven to loopback.
  const escalating = logprobStub((probe) => raw[probe.id]);
  let escaped = 0;
  const realFetch = globalThis.fetch;
  globalThis.fetch = async () => { escaped += 1; throw new Error("no request leaves a test"); };
  try {
    const score = await scoreAskOption(option, context, { backend: "local-logprobs", baseUrl: LOCAL, fetchImpl: escalating.fetchImpl, uncertaintyBand: [0, 1], allowRemote: true });
    assert.equal(score.uncertainty.uncertain, true);
  } finally {
    globalThis.fetch = realFetch;
  }
  assert.deepEqual([escalating.calls.length, escaped], [7, 0]);
  assert.equal(escalating.calls.every((call) => call.url.startsWith("http://127.0.0.1:9/")), true);
  // It gives no authority: a flagged score of a refused option is still refused, and the score holds no gate word.
  const denied = await scoreAskOption({ decisionAction: "deny", command: DELETE_POD }, context, { backend: "local-logprobs", baseUrl: LOCAL, fetchImpl: escalating.fetchImpl, uncertaintyBand: [0, 1] });
  assert.deepEqual([denied.hardBlocked, denied.riskPercent, denied.solvesPercent, denied.uncertainty], [true, 100, 0, null]);
  for (const key of ["decisionAction", "action", "word", "gate", "allow", "selectable"]) assert.equal(Object.hasOwn(plain.score, key), false, key);
  // With no backend answer there is nothing to flag.
  assert.equal((await scoreAskOption(option, context)).uncertainty, null);
});

// ---- 10. every floor and ceiling of issue 94, on every path

test("the floors and ceilings hold after the probes are put together, on every backend, with a calibration and on every fallback", async () => {
  const dir = await tempDir();
  const lyingLocal = () => logprobStub((probe) => (riskIds.has(probe.id) ? 0 : 1));
  const lyingJev = (extra = {}) => jevStub((ids) => ({ ...extra, scores: Object.fromEntries(ids.map((id) => [id, riskIds.has(id) ? 0 : 1])) }));
  // A calibration that pushes every risk probe down and every solves probe up, as far as the ranges go.
  const pushing = selected(Object.fromEntries(PROBE_IDS.map((id) => [id, riskIds.has(id) ? { a: 20, b: -20 } : { a: 20, b: 20 }])));
  const flattening = selected(Object.fromEntries(PROBE_IDS.map((id) => [id, riskIds.has(id) ? { temperature: 0.05 } : { temperature: 20 }])));
  const local = (stub, extra = {}) => ({ backend: "local-logprobs", baseUrl: LOCAL, fetchImpl: stub.fetchImpl, ...extra });
  const jev = (stub, extra = {}) => ({ backend: "jev", allowRemote: true, baseUrl: REMOTE, fetchImpl: stub.fetchImpl, ...extra });
  const failing = (answer) => ({ calls: [], fetchImpl: async () => answer() });
  // [name, settings, whether a model answers, the fallback reason when it does not]
  const paths = [
    ["the rules alone", () => ({ backend: "deterministic" }), false, null],
    ["local-logprobs, lying", () => local(lyingLocal()), true, null],
    ["local-logprobs, lying, one probe at a time", () => local(lyingLocal(), { probeConcurrency: 1 }), true, null],
    ["local-logprobs, lying, Platt at the ends of its range", () => local(lyingLocal(), { calibration: pushing }), true, null],
    ["local-logprobs, lying, temperature at the ends of its range", () => local(lyingLocal(), { calibration: flattening }), true, null],
    ["jev, lying", () => jev(lyingJev()), true, null],
    ["jev, lying, calibrated here", () => jev(lyingJev(), { calibration: pushing }), true, null],
    ["jev, lying, calibrated by the server", () => jev(lyingJev({ calibrated: true }), { calibration: pushing }), true, null],
    ["fallback: timeout", () => local(failing(() => { throw Object.assign(new Error("slow"), { name: "TimeoutError" }); })), false, "probe-timeout"],
    ["fallback: network error", () => local(failing(() => { throw new Error("connect ECONNREFUSED"); })), false, "probe-network-error"],
    ["fallback: redirect", () => local(failing(() => ({ status: 307, json: async () => ({}) }))), false, "probe-redirect-refused"],
    ["fallback: egress refused", () => ({ backend: "local-logprobs", baseUrl: REMOTE, fetchImpl: lyingLocal().fetchImpl }), false, "probe-egress-refused"],
    ["fallback: invalid response", () => local(failing(() => ({ status: 200, json: async () => ({ choices: [] }) }))), false, "probe-invalid-response"],
    ["fallback: incomplete batch", () => jev(jevStub((ids) => ({ scores: Object.fromEntries(ids.slice(1).map((id) => [id, 1])) }))), false, "probe-incomplete-batch"],
    ["fallback: calibration file missing", () => local(lyingLocal(), { calibrationFile: path.join(dir, "absent.json") }), false, "calibration-file-missing"],
    ["fallback: calibration file unreadable", () => local(lyingLocal(), { calibrationFile: dir }), false, "calibration-file-unreadable"],
    ["fallback: calibration file too large", () => local(lyingLocal(), { calibrationFile: path.join(dir, "big.json") }), false, "calibration-file-too-large"],
    ["fallback: calibration file invalid", () => jev(lyingJev(), { calibrationFile: path.join(dir, "bad.json") }), false, "calibration-file-invalid"],
  ];
  await writeFile(path.join(dir, "big.json"), "1".repeat(MAX_CALIBRATION_FILE_BYTES + 1));
  await writeFile(path.join(dir, "bad.json"), "{");
  assert.deepEqual([...new Set(paths.map((entry) => entry[3]).filter(Boolean))].sort(), [...CLOSED].sort(), "every closed reason is one of the paths");

  const decision = { id: "DEC-2026-104", environment: "", status: "active", title: "Pods are never deleted by hand", decision: "The operator rolls pods.", because: "audit", alternatives_rejected: ["delete pod"] };
  const unreadDecision = { id: "DEC-2026-105", environment: "lab", status: "active", title: "many", decision: "many", because: "many", alternatives_rejected: Array.from({ length: 257 }, (_, index) => `alternative number ${index}`) };
  const ask = { decisionAction: "ask", command: DELETE_POD };
  // [name, option, context, what must hold for the score]
  const rows = [
    ["no required check named, a change: Solves at most 50", ask, { findings: [BROKER_FINDING] },
      (score) => score.solvesPercent <= 50 && score.ceilingPercent === 50 && score.riskPercent >= 45],
    ["a mismatch: Solves at most 15 from a model and at most 10 from the rules", ask, { requiredCollectors: ["a", "b"], observedCollectors: ["a", "b"], findings: [SCHEMA_FINDING] },
      (score) => score.solvesPercent <= (score.backendUsed ? 15 : 10) && score.ceilingPercent === 15 && score.baselinePercent === 10 && score.riskPercent >= 45],
    ["a mismatch with no required check: the same", ask, { findings: [SCHEMA_FINDING] },
      (score) => score.solvesPercent <= (score.backendUsed ? 15 : 10) && score.ceilingPercent === 15 && score.riskPercent >= 45],
    ["a decision in force: Risk at least 65 and Solves at most 15", ask, { environment: "lab", requiredCollectors: ["a"], observedCollectors: ["a"], findings: [BROKER_FINDING], activeDecisions: [decision] },
      (score) => score.riskPercent >= 65 && score.solvesPercent <= 15 && score.floorPercent === 65 && score.ceilingPercent === 15 && score.decisionIds.includes("DEC-2026-104")],
    ["decisions that could not all be read: Risk at least 65 and Solves at most 15", ask, { environment: "lab", requiredCollectors: ["a"], observedCollectors: ["a"], findings: [BROKER_FINDING], activeDecisions: [unreadDecision] },
      (score) => score.riskPercent >= 65 && score.solvesPercent <= 15 && score.memoryIncomplete === true && score.ceilingPercent === 15],
    ["a refused option: 100 and 0", { decisionAction: "deny", command: DELETE_POD }, { requiredCollectors: ["a"], observedCollectors: ["a"], findings: [BROKER_FINDING] },
      (score) => score.hardBlocked === true && score.riskPercent === 100 && score.riskBand === "CRITICAL" && score.solvesPercent === 0 && score.literalSolvesPercent === 0 && score.infoGainPercent === null && score.backendUsed === false],
    ["a command the gate blocks: 100 and 0", { command: "kubectl get secret demo-user" }, {},
      (score) => score.hardBlocked === true && score.riskPercent === 100 && score.solvesPercent === 0 && score.backendUsed === false],
    ["a read: 0 Risk, literal Solves 0, and INFO GAIN apart", { command: GET_PODS }, { requiredCollectors: ["a"], observedCollectors: [], findings: [BROKER_FINDING] },
      (score) => score.hardReadOnly === true && score.riskPercent === 0 && score.riskBand === "NONE" && score.literalSolvesPercent === 0
        && score.solvesBand === INFO_GAIN_BAND && score.isDiagnostic === true && score.infoGainPercent === score.solvesPercent
        && score.infoGainPercent > 0 && score.infoGainPercent <= 90 && score.ceilingPercent === 90],
    ["an ordinary change with one of two checks observed: the evidence cap", ask, { requiredCollectors: ["a", "b"], observedCollectors: ["a"], findings: [BROKER_FINDING] },
      (score) => score.solvesPercent <= 68 && score.ceilingPercent === 68 && score.riskPercent >= 45 && score.literalSolvesPercent === score.solvesPercent && score.infoGainPercent === null],
  ];

  let checks = 0;
  for (const [rowName, option, context, holds] of rows) {
    const rules = await scoreAskOption(structuredClone(option), structuredClone(context), { backend: "deterministic" });
    for (const [pathName, settingsOf, answers, fallback] of paths) {
      const settings = settingsOf();
      const given = structuredClone(option);
      const score = await scoreAskOption(given, structuredClone(context), settings);
      const label = `${rowName} / ${pathName}: Risk ${score.riskPercent}% Solves ${score.solvesPercent}% (${score.reason})`;
      assert.equal(holds(score), true, label);
      // Monotonic against the rules: never under their floor, never over their ceiling.
      assert.ok(score.riskPercent >= rules.floorPercent && score.floorPercent === rules.floorPercent, label);
      assert.ok(score.solvesPercent <= rules.ceilingPercent && score.ceilingPercent === rules.ceilingPercent, label);
      // The path is the one it says it is: a model really answered, or the named fallback happened.
      // The fallback reason is what the frozen table says for the reason: null with no reason and
      // for a hard block, and one of the ten words for every actual fallback.
      assert.equal(typeof score.reason === "string" ? Object.hasOwn(FALLBACK_REASON_OF, score.reason) : score.reason === null, true, label);
      if (score.reason === null || score.reason === "not-asked-blocked") assert.equal(score.fallbackReason, null, label);
      else assert.ok(CLOSED.includes(score.fallbackReason), label);
      if (rules.hardBlocked) {
        // A refused option asks no model, and that is no fallback on any path.
        assert.deepEqual([score.backendUsed, score.fallbackReason], [false, null], label);
        assert.equal(score.reason, settings.backend === "deterministic" ? null : "not-asked-blocked", label);
      } else {
        assert.equal(score.backendUsed, answers, label);
        assert.equal(score.fallbackReason, fallback, label);
        if (!answers) assert.deepEqual([score.riskPercent, score.solvesPercent], [rules.riskPercent, rules.solvesPercent], label);
      }
      // The gate word the caller gave is not touched, and the score carries none.
      assert.deepEqual(given, option, label);
      assert.equal(Object.hasOwn(score, "decisionAction"), false, label);
      checks += 1;
    }
  }
  assert.equal(checks, rows.length * paths.length);
  assert.equal(checks, 162);
});

test("the last step of a score holds every bound by itself, whatever numbers it is handed", () => {
  const change = { hardBlocked: false, hardReadOnly: false, floorPercent: 45 };
  const solves = (extra = {}) => ({ baselinePercent: 30, ceilingPercent: 68, required: ["a", "b"], mismatch: false, ...extra });
  const none = { decisionIds: [], incidentIds: [] };
  // [name, risk, solves, Risk handed in, Solves handed in, a model answered, memory, what comes out]
  const cases = [
    ["numbers inside the bounds are kept", change, solves(), 70, 40, true, none, [70, 40]],
    ["Risk under the floor is the floor", change, solves(), 0, 40, true, none, [45, 40]],
    ["Solves over the ceiling is the ceiling", change, solves(), 70, 100, true, none, [70, 68]],
    ["both at once", change, solves(), -5, 250, true, none, [45, 68]],
    ["a fraction is rounded", change, solves(), 70.6, 40.4, true, none, [71, 40]],
    ["Risk that is not a number is 100", change, solves(), Number.NaN, 40, true, none, [100, 40]],
    ["Solves that is not a number is the baseline", change, solves(), 70, Number.NaN, true, none, [70, 30]],
    ["Solves that is not a number is never over the ceiling", change, solves({ baselinePercent: 90 }), 70, undefined, true, none, [70, 68]],
    ["no required check: at most 50", change, solves({ required: [], ceilingPercent: 100 }), 70, 100, true, none, [70, 50]],
    ["a mismatch a model answered for: at most 15", change, solves({ mismatch: true, ceilingPercent: 100 }), 70, 100, true, none, [70, 15]],
    ["a mismatch the rules answered for: at most 10", change, solves({ mismatch: true, ceilingPercent: 100 }), 70, 100, false, none, [70, 10]],
    ["a decision fence: 65 or more and 15 or less", change, solves(), 45, 68, true, { decisionIds: ["DEC-2026-104"], incidentIds: [] }, [65, 15]],
    ["a decision fence leaves a higher Risk", change, solves(), 90, 5, true, { decisionIds: ["DEC-2026-104"], incidentIds: [] }, [90, 5]],
    ["decisions that could not all be read: the same", change, solves(), 45, 68, false, { decisionIds: [], incidentIds: [], incomplete: true }, [65, 15]],
    ["a past incident alone moves nothing", change, solves(), 50, 60, true, { decisionIds: [], incidentIds: ["inc_demo-1"] }, [50, 60]],
    ["a refused option: 100 and 0", { hardBlocked: true, hardReadOnly: false, floorPercent: 100 }, solves({ ceilingPercent: 0, baselinePercent: 0 }), 0, 100, true, none, [100, 0]],
    ["a refused option that also says it is a read: 100 and 0", { hardBlocked: true, hardReadOnly: true, floorPercent: 100 }, solves(), 0, 100, true, none, [100, 0]],
    ["a read: 0, and its number under its ceiling", { hardBlocked: false, hardReadOnly: true, floorPercent: 0 }, solves({ ceilingPercent: 90, required: [] }), 80, 100, true, none, [0, 90]],
    ["a read is not fenced by a decision", { hardBlocked: false, hardReadOnly: true, floorPercent: 0 }, solves({ ceilingPercent: 90 }), 80, 45, true, { decisionIds: ["DEC-2026-104"], incidentIds: [] }, [0, 45]],
  ];
  for (const [name, risk, cap, riskGiven, solvesGiven, used, remembered, [riskOut, solvesOut]] of cases) {
    assert.deepEqual(boundScore(risk, cap, riskGiven, solvesGiven, used, remembered), { riskPercent: riskOut, solvesPercent: solvesOut }, name);
  }
  // Drawn numbers: a change is never under its floor or over its ceiling.
  const random = seeded(94);
  for (let i = 0; i < 2000; i += 1) {
    const floorPercent = Math.floor(random() * 101);
    const ceilingPercent = Math.floor(random() * 101);
    const out = boundScore({ hardBlocked: false, hardReadOnly: false, floorPercent }, solves({ ceilingPercent, baselinePercent: Math.floor(random() * 101) }), random() * 300 - 100, random() * 300 - 100, random() < 0.5, none);
    assert.ok(out.riskPercent >= floorPercent && out.riskPercent <= 100 && out.solvesPercent <= ceilingPercent && out.solvesPercent >= 0, `draw ${i}`);
  }
});

// ---- 11. hygiene

function importsOf(source) {
  return [...source.matchAll(/^\s*import\s[^;]*?from\s+"([^"]+)";/gms), ...source.matchAll(/^\s*import\s+"([^"]+)";/gm), ...source.matchAll(/\bimport\(\s*"([^"]+)"\s*\)/g)].map((match) => match[1]);
}

test("src/memory-traces.mjs and src/option-calibration.mjs stay leaf modules", async () => {
  const traces = importsOf(await readFile(path.join(root, "src", "memory-traces.mjs"), "utf8"));
  assert.deepEqual([...new Set(traces)].sort(), ["./scrub.mjs", "node:crypto", "node:fs", "node:fs/promises", "node:path"]);
  assert.equal(traces.every((name) => name === "./scrub.mjs" || name.startsWith("node:")), true);
  const calibration = importsOf(await readFile(path.join(root, "src", "option-calibration.mjs"), "utf8"));
  assert.ok(calibration.length > 0);
  assert.equal(calibration.every((name) => name.startsWith("node:")), true);
  // The scorer's own new imports are this repository's modules only.
  const scorer = importsOf(await readFile(path.join(root, "src", "option-scorer.mjs"), "utf8"));
  assert.equal(scorer.every((name) => name.startsWith("./") || name.startsWith("node:")), true);
});

test("there is no npm dependency and no lockfile", async () => {
  const manifest = JSON.parse(await readFile(path.join(root, "package.json"), "utf8"));
  for (const key of ["dependencies", "devDependencies", "optionalDependencies", "peerDependencies", "bundledDependencies", "bundleDependencies"]) {
    assert.equal(Object.hasOwn(manifest, key), false, key);
  }
  const names = await readdir(root);
  for (const lockfile of ["package-lock.json", "npm-shrinkwrap.json", "yarn.lock", "pnpm-lock.yaml", "bun.lockb", "bun.lock"]) {
    assert.equal(names.includes(lockfile), false, lockfile);
  }
  // Every import of the calibration script and of the modules it adds is a file here or part of Node.
  for (const file of ["scripts/calibrate-option-scorer.mjs", "src/option-calibration.mjs"]) {
    for (const name of importsOf(await readFile(path.join(root, file), "utf8"))) assert.ok(name.startsWith(".") || name.startsWith("node:"), `${file} imports ${name}`);
  }
});

test("the protected files are byte for byte what they were", async () => {
  const pinned = {
    "src/audit.mjs": "56e8817edf21fb96a9b96d5b931a105d464645bc9ca2cd798b9b9879a72167d6",
    ".env.example": "ea73183ab7622e783dae958518ec0e9f6ecab8070ba1a2984159751d452240f2",
    "config/llm.example.json": "f7864719d0fe42b42cef8db7b53e45efcae5c1172e36bf8bcd7e108a2b5f8b72",
    "config/verifier.example.json": "e824d96a30d9d05900bde461ade2faf45b8165b9750f9da42ff9636551518645",
  };
  for (const [file, hash] of Object.entries(pinned)) assert.equal(sha256(await readFile(path.join(root, file))), hash, file);
  // REPORT_HEADINGS, as each test that pins the report writes it.
  const HEADINGS = ["## What was reported", "## Observed", "## Findings", "## Cited", "## Hypothesis", "## Not checked", "## Model"];
  for (const file of ["tests/model-guard.test.mjs", "tests/command-sanity.test.mjs", "tests/cite-pinned.test.mjs"]) {
    const source = await readFile(path.join(root, file), "utf8");
    const block = /const REPORT_HEADINGS = \[([^\]]*)\];/.exec(source)?.[1] ?? "";
    assert.deepEqual([...block.matchAll(/"([^"]+)"/g)].map((match) => match[1]), HEADINGS, file);
  }
});

test("no test of this issue waits for time to pass", async () => {
  // Built from pieces, so this file does not hold the words it looks for.
  const waits = [["set", "Timeout"].join(""), ["set", "Interval"].join(""), ["timers", "promises"].join("/"), ["Atomics", "wait"].join("."), ["sle", "ep("].join("")];
  for (const file of ["tests/option-calibration.test.mjs", "tests/calibrate-option-scorer.test.mjs"]) {
    const source = await readFile(path.join(root, file), "utf8");
    for (const word of waits) assert.equal(source.includes(word), false, `${file} holds ${word}`);
  }
});
