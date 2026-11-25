import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtemp, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { CHECK_NAMES, checkParts } from "../src/checks.mjs";
import { findingKey } from "../src/findings.mjs";
import { alertMessage, describeLoops, evaluateRule, loopProblems, normalizeLoop, readLoopState, runLoops, writeLoopState } from "../src/loops.mjs";
import { resolveSchedules } from "../src/schedule.mjs";

const NOW = new Date("2026-11-24T12:00:00.000Z");
const later = (minutes) => new Date(NOW.getTime() + minutes * 60_000);

const CONNECTOR = (name, cause = "boom") => `KafkaConnector ${name} (east) Ready=False, connector state FAILED, tasks not ready: task-0 FAILED: ${cause}`;
const POD = "Pod broker-0 phase Running, not ready: kafka CrashLoopBackOff restarts 4";

function report(findings, extra = {}) {
  return { cluster: "stg", playbook: "strimzi-health", clusterRead: "live", check: "health", findings, gaps: [], ...extra };
}

test("the checks are a fixed set of read-only selections, and an unknown one is refused by name", () => {
  assert.deepEqual(CHECK_NAMES, ["health", "connectors", "pods", "disk", "registry"]);
  assert.deepEqual([...checkParts("connectors")], ["connect"]);
  assert.deepEqual([...checkParts("pods")], ["pods", "events"]);
  assert.equal(checkParts("health").size, 6);
  assert.throws(() => checkParts("lag"), /Unknown check "lag". Known checks: health, connectors, pods, disk, registry\./);
  assert.throws(() => checkParts("__proto__"), /Unknown check/);
});

test("a loop's check, trigger and alert are filled in, and each mistake says what to fix", () => {
  const base = { id: "a", cluster: "stg", every: "15m" };
  const triggered = { id: "b", cluster: "stg", after: "a", check: "connectors", match: "FAILED", min: 2, cooldown: "30m" };
  const all = [{ ...base, alert: { deliver: ["slack", "slack"], when: "findings" } }, triggered];

  const a = normalizeLoop(all[0], all);
  assert.deepEqual([a.check, a.after, a.trigger], ["health", "", null], "health is the default check");
  assert.deepEqual([a.alert.when, a.alert.min, a.alert.cooldown, a.alert.deliver], ["findings", 1, "1h", ["slack"]], "an alert defaults to one finding and an hour, and lists each target once");
  const b = normalizeLoop(triggered, all);
  assert.deepEqual([b.check, b.after, b.trigger.when, b.trigger.min, b.trigger.cooldownMs, b.trigger.matchText], ["connectors", "a", "new-findings", 2, 1_800_000, "FAILED"]);

  const bad = (schedule, pattern, list = [base]) => assert.throws(() => normalizeLoop({ ...schedule }, list), pattern);
  bad({ ...base, check: "lag" }, /Schedule a: "check" must be one of: health, connectors/);
  bad({ id: "x", cluster: "stg", after: "ghost" }, /Schedule x: "after" names "ghost", which is not a schedule/);
  bad({ id: "x", cluster: "stg", after: "x" }, /cannot name the schedule itself/);
  bad({ id: "x", cluster: "stg", after: "a", every: "1h" }, /takes no "every" or "dailyAt"/);
  bad({ id: "x", cluster: "prod", after: "a" }, /same environment \(prod\); "a" reads stg/);
  bad({ id: "x", cluster: "stg", after: "a", when: "sometimes" }, /"when" must be one of: findings, new-findings, unread/);
  bad({ id: "x", cluster: "stg", after: "a", match: "(" }, /"match" is not a valid pattern/);
  bad({ id: "x", cluster: "stg", after: "a", match: "x".repeat(201) }, /at most 200 characters/);
  bad({ id: "x", cluster: "stg", after: "a", min: 0 }, /"min" is a whole number from 1 to 1000/);
  bad({ id: "x", cluster: "stg", after: "a", cooldown: "soon" }, /"cooldown" is a time/);
  bad({ ...base, when: "findings" }, /"when" only applies to a loop with "after". For an alert, put it inside "alert"/);
  bad({ ...base, alert: "yes" }, /"alert" must be an object/);
  bad({ ...base, alert: { when: "findings" } }, /"alert.deliver" lists where to send it: slack, teams, email/);
  bad({ ...base, alert: { deliver: ["pager"] } }, /"alert.deliver"/);
  bad({ ...base, alert: { deliver: ["slack"], cluster: "x" } }, /"alert" has no "cluster"/);
  bad({ ...base, alert: { deliver: ["slack"], cooldown: "never" } }, /alert\."cooldown"/);

  // A loop that comes back round to itself is refused, naming the path.
  const cycle = [{ id: "p", cluster: "stg", after: "q" }, { id: "q", cluster: "stg", after: "p" }];
  assert.throws(() => normalizeLoop(cycle[0], cycle), /leads back to itself \(p -> q -> p\)/);
});

test("one bad loop is a problem on its own row, and the others are untouched", () => {
  const schedules = [
    { id: "ok", cluster: "stg", every: "15m" },
    { id: "typo", cluster: "stg", every: "15m", check: "nope" },
    { id: "child", cluster: "stg", after: "ok" },
  ];
  const problems = loopProblems(schedules);
  assert.deepEqual([...problems.keys()], ["typo"]);
  assert.match(problems.get("typo"), /^Schedule typo: "check" must be one of/);
  // A loop with no clock does not get one by default; it waits to be triggered.
  const resolved = resolveSchedules(schedules, [{ name: "stg", healthEvery: "1h" }]);
  assert.equal(resolved[0].every, "15m");
  assert.equal(resolved[2].every, undefined);
});

test("a rule is met by findings, by new findings, by a pattern and a count, or by an unreadable environment", () => {
  const rows = report([CONNECTOR("a"), CONNECTOR("b", "other"), POD]);
  const rule = (spec) => ({ when: "new-findings", match: null, min: 1, ...spec });
  assert.equal(evaluateRule(rule({ when: "findings" }), { report: rows }).lines.length, 3);
  assert.equal(evaluateRule(rule({ when: "findings", match: /^KafkaConnector/i }), { report: rows }).lines.length, 2, "a pattern narrows what counts");
  assert.equal(evaluateRule(rule({ when: "findings", min: 4 }), { report: rows }).matched, false, "min is a count of what matched");
  assert.equal(evaluateRule(rule({ when: "findings", min: 3 }), { report: rows }).matched, true);
  assert.equal(evaluateRule(rule({ when: "findings" }), { report: report([]) }).matched, false);

  // New means new since the last reading: the same connector failing with the task id changed is not new.
  const previousKeys = new Set(rows.findings.map((line) => findingKey(line)));
  assert.equal(evaluateRule(rule({}), { report: rows, previousKeys }).matched, false);
  const grown = report([...rows.findings, CONNECTOR("c")]);
  const added = evaluateRule(rule({}), { report: grown, previousKeys });
  assert.deepEqual(added.lines, [CONNECTOR("c")]);

  // An unreadable environment meets only an "unread" rule, which says why.
  const unread = report([], { clusterRead: "unread", gaps: ["stg is unreachable: refused"] });
  assert.deepEqual(evaluateRule(rule({ when: "unread" }), { report: unread, unread: true }), { matched: true, lines: ["stg is unreachable: refused"] });
  assert.equal(evaluateRule(rule({ when: "findings" }), { report: unread, unread: true }).matched, false);
  assert.equal(evaluateRule(rule({ when: "unread" }), { report: rows }).matched, false, "a readable environment is not unreadable");
});

// A harness that runs loops against a scripted list of reports, one per run of a loop, and records what it was asked.
function harness(schedules, scripts, { alertFails = false } = {}) {
  const log = { ran: [], alerts: [] };
  const queues = new Map(Object.entries(scripts).map(([id, list]) => [id, [...list]]));
  const run = async (schedule, { trigger }) => {
    log.ran.push({ id: schedule.id, check: schedule.check, trigger });
    const queue = queues.get(schedule.id) ?? [report([])];
    return queue.length > 1 ? queue.shift() : queue[0];
  };
  const alert = async (item) => {
    log.alerts.push({ id: item.schedule.id, lines: item.lines, when: item.spec.when });
    if (alertFails) throw new Error("webhook down");
  };
  const tick = (state, loopState, at = NOW) => runLoops({ schedules, state, loopState, now: at, run, alert });
  return { log, tick };
}

const PARENT = { id: "stg-health", cluster: "stg", every: "15m" };
const CHILD = { id: "stg-connectors", cluster: "stg", after: "stg-health", check: "connectors", match: "^KafkaConnector" };

test("a loop that finds something sets off the loop that follows it, once, with what it found", async () => {
  const { log, tick } = harness([PARENT, CHILD], { "stg-health": [report([CONNECTOR("a")]), report([CONNECTOR("a")]), report([CONNECTOR("a"), CONNECTOR("b")])] });
  const empty = { seen: {}, fired: {} };

  const first = await tick({}, empty);
  assert.deepEqual(log.ran.map((r) => r.id), ["stg-health", "stg-connectors"], "the child runs right after its parent, in the same tick");
  assert.deepEqual(log.ran[1].trigger, { parent: "stg-health", when: "new-findings", lines: [CONNECTOR("a")] });
  assert.equal(log.ran[1].check, "connectors");
  assert.deepEqual(first.results.map((r) => [r.id, r.ok, r.triggeredBy ?? ""]), [["stg-health", true, ""], ["stg-connectors", true, "stg-health"]]);
  assert.equal(first.state["stg-health"], NOW.toISOString(), "the parent is stamped");
  assert.equal(first.state["stg-connectors"], undefined, "the child has no clock, so no stamp");

  // The same finding the next time is not new: the child stays quiet.
  log.ran.length = 0;
  const second = await tick(first.state, first.loopState, later(20));
  assert.deepEqual(log.ran.map((r) => r.id), ["stg-health"]);
  assert.equal(second.results.length, 1);

  // A second connector failing is new, but the child's cooldown (an hour) has not passed since it last ran.
  log.ran.length = 0;
  const third = await tick(second.state, second.loopState, later(40));
  assert.deepEqual(log.ran.map((r) => r.id), ["stg-health"], "inside the cooldown it does not run again");
  assert.equal(third.results.length, 1);
});

test("after its cooldown a trigger fires again, and a trigger never starts on its own clock", async () => {
  const fresh = (n) => report([CONNECTOR(`c${n}`)]);
  const { log, tick } = harness([PARENT, CHILD], { "stg-health": [fresh(1), fresh(2), fresh(3)] });
  let result = await tick({}, { seen: {}, fired: {} });
  result = await tick(result.state, result.loopState, later(20));
  assert.deepEqual(log.ran.map((r) => r.id), ["stg-health", "stg-connectors", "stg-health"], "c2 is new but the child is cooling down");
  result = await tick(result.state, result.loopState, later(70));
  assert.deepEqual(log.ran.map((r) => r.id).slice(3), ["stg-health", "stg-connectors"], "an hour later it runs again");

  // Alone, with nothing due, the child never runs.
  const only = harness([PARENT, CHILD], {});
  const stamped = { "stg-health": NOW.toISOString() };
  const quiet = await only.tick(stamped, { seen: {}, fired: {} }, later(5));
  assert.deepEqual(quiet.results, []);
  assert.deepEqual(only.log.ran, []);
});

test("loops chain: the one that follows may itself be followed, and a failing follower does not fail the one before", async () => {
  const third = { id: "stg-pods", cluster: "stg", after: "stg-connectors", check: "pods", when: "findings" };
  const harnessed = harness([PARENT, CHILD, third], { "stg-health": [report([CONNECTOR("a")])], "stg-connectors": [report([CONNECTOR("a"), POD], { check: "connectors" })] });
  const outcome = await harnessed.tick({}, { seen: {}, fired: {} });
  assert.deepEqual(harnessed.log.ran.map((r) => [r.id, r.check]), [["stg-health", "health"], ["stg-connectors", "connectors"], ["stg-pods", "pods"]]);
  assert.equal(outcome.results.every((r) => r.ok), true);

  const broken = await runLoops({
    schedules: [PARENT, CHILD], state: {}, loopState: { seen: {}, fired: {} }, now: NOW,
    run: async (schedule) => { if (schedule.id === "stg-connectors") throw new Error("kubectl timed out"); return report([CONNECTOR("a")]); },
    alert: async () => {},
  });
  assert.equal(broken.state["stg-health"], NOW.toISOString(), "the parent still counts as having run");
  assert.deepEqual(broken.results.map((r) => [r.id, r.ok, r.error ?? ""]), [["stg-health", true, ""], ["stg-connectors", false, "kubectl timed out"]]);
});

test("an unreadable environment fails its loop, and sets off a loop or alert that asked for that", async () => {
  const unread = report([], { clusterRead: "unread", gaps: ["stg is unreachable: refused"] });
  const watcher = { id: "stg-down", cluster: "stg", after: "stg-health", when: "unread", check: "registry" };
  const alerting = { ...PARENT, alert: { when: "unread", deliver: ["slack"] } };
  const { log, tick } = harness([alerting, watcher, CHILD], { "stg-health": [unread] });
  const outcome = await tick({}, { seen: { "stg-health": ["old"] }, fired: {} });

  assert.deepEqual(log.ran.map((r) => r.id), ["stg-health", "stg-down"], "only the loop that asked about unreadable ran; the findings one did not");
  assert.deepEqual(log.alerts, [{ id: "stg-health", lines: ["stg is unreachable: refused"], when: "unread" }]);
  const parent = outcome.results.find((r) => r.id === "stg-health");
  assert.deepEqual([parent.ok, parent.error], [false, "stg is unreachable: refused"]);
  assert.equal(outcome.state["stg-health"], undefined, "an unread loop is not stamped, so it is tried again");
  assert.deepEqual(outcome.loopState.seen["stg-health"], ["old"], "and what it saw last is kept");
});

test("an alert goes out only when its rule is met, not again inside its cooldown, and says so when it cannot be sent", async () => {
  const loud = { ...PARENT, alert: { when: "findings", min: 2, match: "^KafkaConnector", deliver: ["slack", "teams"], cooldown: "30m" } };
  const script = [report([CONNECTOR("a")]), report([CONNECTOR("a"), CONNECTOR("b")]), report([CONNECTOR("a"), CONNECTOR("b")]), report([CONNECTOR("a"), CONNECTOR("b")])];
  const { log, tick } = harness([loud], { "stg-health": script });
  let result = await tick({}, { seen: {}, fired: {} });
  assert.deepEqual(log.alerts, [], "one connector is below min 2");
  result = await tick(result.state, result.loopState, later(15));
  assert.equal(log.alerts.length, 1);
  assert.deepEqual(log.alerts[0].lines, [CONNECTOR("a"), CONNECTOR("b")]);
  result = await tick(result.state, result.loopState, later(30));
  assert.equal(log.alerts.length, 1, "cooling down: 15 minutes since it went out");
  result = await tick(result.state, result.loopState, later(50));
  assert.equal(log.alerts.length, 2, "past 30 minutes it may speak again while the problem stands");

  // A "new-findings" alert is quiet while the same things keep failing.
  const news = harness([{ ...PARENT, alert: { deliver: ["slack"], cooldown: "1m" } }], { "stg-health": [report([CONNECTOR("a")]), report([CONNECTOR("a")]), report([CONNECTOR("a"), POD])] });
  let n = await news.tick({}, { seen: {}, fired: {} });
  n = await news.tick(n.state, n.loopState, later(15));
  n = await news.tick(n.state, n.loopState, later(30));
  assert.deepEqual(news.log.alerts.map((a) => a.lines.length), [1, 1], "first sight, then only the pod that is new");
  assert.deepEqual(news.log.alerts[1].lines, [POD]);

  // A delivery that fails is reported, and the loop itself still succeeded.
  const down = harness([{ ...PARENT, alert: { when: "findings", deliver: ["slack"] } }], { "stg-health": [report([POD])] }, { alertFails: true });
  const failed = await down.tick({}, { seen: {}, fired: {} });
  assert.deepEqual(failed.results.map((r) => [r.id, r.ok]), [["stg-health", true], ["stg-health (alert)", false]]);
});

test("a malformed loop is reported and never run, and the healthy ones still are", async () => {
  const broken = { id: "typo", cluster: "stg", every: "15m", check: "nope" };
  const { log, tick } = harness([PARENT, broken], {});
  const outcome = await tick({}, { seen: {}, fired: {} });
  assert.deepEqual(log.ran.map((r) => r.id), ["stg-health"]);
  assert.deepEqual(outcome.results.map((r) => [r.id, r.ok]), [["typo", false], ["stg-health", true]]);
  assert.match(outcome.results[0].error, /^Schedule typo: "check" must be one of/);
});

test("an alert reads short: what matched, how many, and where the rest is", () => {
  const spec = { when: "new-findings" };
  const text = alertMessage({ schedule: { id: "stg-health" }, report: { cluster: "stg" }, lines: [POD], spec, ref: "outbox/x.md" });
  assert.equal(text, `# ALERT stg: 1 new finding (loop stg-health)\n\n- ${POD}\n\nFull report: outbox/x.md\n`);
  const many = alertMessage({ schedule: { id: "l" }, report: { cluster: "stg" }, lines: Array.from({ length: 12 }, (_, i) => `finding ${i}`), spec: { when: "findings" }, ref: "" });
  assert.match(many, /^# ALERT stg: 12 findings \(loop l\)/);
  assert.match(many, /- finding 9\n- … and 2 more\n$/);
  assert.match(alertMessage({ schedule: { id: "l" }, report: { cluster: "stg" }, lines: ["stg is unreachable"], spec: { when: "unread" }, ref: "" }), /^# ALERT stg: not readable \(loop l\)/);
});

test("what a loop saw and when a trigger last fired are kept between ticks, and a damaged file is a fresh start", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-loops-"));
  const file = path.join(dir, "state", "loops.json");
  assert.deepEqual(await readLoopState(file), { seen: {}, fired: {} });
  await writeLoopState(file, { seen: { a: ["k1"] }, fired: { b: NOW.toISOString() } });
  assert.deepEqual(await readLoopState(file), { seen: { a: ["k1"] }, fired: { b: NOW.toISOString() } });
  await writeFile(file, "{ nope", "utf8");
  assert.deepEqual(await readLoopState(file), { seen: {}, fired: {} });
  await writeFile(file, JSON.stringify({ seen: "x", fired: null }), "utf8");
  assert.deepEqual(await readLoopState(file), { seen: {}, fired: {} });
  assert.match(await readFile(path.join(dir, "state", "loops.json"), "utf8"), /seen/);
});

test("the shipped config/schedules.example.json is valid, and its loops use what the harness has", async () => {
  const { readFile } = await import("node:fs/promises");
  const schedules = JSON.parse(await readFile(new URL("../config/schedules.example.json", import.meta.url), "utf8")).schedules;
  assert.equal(loopProblems(schedules).size, 0, JSON.stringify([...loopProblems(schedules)]));
  const environments = JSON.parse(await readFile(new URL("../config/clusters.example.json", import.meta.url), "utf8")).environments.map((e) => e.name);
  for (const schedule of schedules) assert.equal(environments.includes(schedule.cluster), true, `${schedule.id} names an environment the example has`);
  assert.deepEqual(schedules.map((s) => normalizeLoop(s, schedules).check), ["health", "connectors", "disk", "health"]);
  assert.equal(schedules.filter((s) => s.after).length, 1, "one loop is set off by another");
  assert.equal(schedules.filter((s) => s.alert).length, 1, "one loop alerts");
});

test("loops lists each loop with what it checks, what sets it off, its alert, and when it runs next", () => {
  const schedules = [
    { id: "stg-health", cluster: "stg", every: "15m", llm: true, alert: { when: "findings", match: "FAILED", min: 2, deliver: ["slack", "email"], cooldown: "2h" } },
    { id: "stg-connectors", cluster: "stg", after: "stg-health", check: "connectors", match: "^KafkaConnector", cooldown: "30m" },
    { id: "stg-morning", cluster: "stg", dailyAt: "07:30" },
    { id: "ghost", cluster: "nowhere", every: "1h" },
    { id: "typo", cluster: "stg", every: "15m", check: "nope" },
  ];
  const stamp = new Date(NOW.getTime() - 5 * 60_000).toISOString();
  const rows = describeLoops({ schedules, environments: [{ name: "stg", healthEvery: "1h" }], state: { "stg-health": stamp }, loopState: { seen: {}, fired: { "stg-connectors": "2026-11-24T10:00:00.000Z" } }, now: NOW });
  const row = (id) => rows.find((r) => r.id === id);

  assert.deepEqual([row("stg-health").clock, row("stg-health").check, row("stg-health").llm, row("stg-health").problem], ["every 15m", "health", true, ""]);
  assert.equal(row("stg-health").alert, "findings /FAILED/ x2 -> slack, email, cooldown 2h");
  assert.equal(row("stg-health").next, new Date(NOW.getTime() + 10 * 60_000 - 60_000).toISOString(), "ten minutes on, less the minute of slack a tick is allowed");
  assert.deepEqual([row("stg-connectors").clock, row("stg-connectors").check, row("stg-connectors").when, row("stg-connectors").next], ["after stg-health", "connectors", "new-findings /^KafkaConnector/, cooldown 30m", ""]);
  assert.equal(row("stg-connectors").last, "2026-11-24T10:00:00.000Z", "a follower's last run is when it last fired");
  assert.equal(row("stg-morning").clock, "daily 07:30");
  assert.match(row("ghost").problem, /"nowhere" is not an environment. Known: stg/);
  assert.match(row("typo").problem, /"check" must be one of/);
  assert.equal(row("typo").next, "", "a loop that would not run has no next time");
});

test("the loops command lists loops without touching a cluster, and fails on a problem", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-loops-cli-"));
  const run = (schedules) => {
    return writeFile(path.join(dir, "schedules.json"), JSON.stringify({ schedules }), "utf8").then(() => spawnSync(process.execPath, [
      "src/cli.mjs", "loops", "--now", NOW.toISOString(), "--config", "config/clusters.example.json", "--schedules", path.join(dir, "schedules.json"), "--state", path.join(dir, "none", "s.json"),
    ], { cwd: path.resolve(path.dirname(new URL(import.meta.url).pathname), ".."), encoding: "utf8", env: { PATH: "/nonexistent" } }));
  };
  const good = await run([{ id: "a", cluster: "demo", every: "15m" }, { id: "b", cluster: "demo", after: "a", check: "connectors" }]);
  assert.equal(good.status, 0, good.stderr);
  assert.match(good.stdout, /^a  demo  every 15m  check health\n  last never, next /);
  assert.match(good.stdout, /b  demo  after a  check connectors\n  runs when: new-findings, cooldown 1h\n  last never\n/);

  const bad = await run([{ id: "a", cluster: "demo", every: "15m", check: "lag" }]);
  assert.equal(bad.status, 1);
  assert.match(bad.stdout, /PROBLEM: Schedule a: "check" must be one of: health, connectors, pods, disk, registry\./);
  assert.equal((await run([])).stdout, "(no loops)\n");
});
