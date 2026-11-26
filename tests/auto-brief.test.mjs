import assert from "node:assert/strict";
import { mkdtemp, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import {
  AUTO_BRIEF_CHOICES, AUTO_BRIEF_INTERVALS, autoBriefLabel, autoBriefStatus, autoBriefStep, effectiveInterval, loadAutoBriefDefault,
  nextBriefAt, normalizeInterval, readAutoBrief, startAutoBrief, writeAutoBrief,
} from "../src/auto-brief.mjs";

const T = (iso) => new Date(iso);
const file = async () => path.join(await mkdtemp(path.join(tmpdir(), "kafka-sre-autobrief-")), "state", "auto-brief.json");

test("the choices are the ones asked for, in order, each with a label", () => {
  assert.deepEqual(AUTO_BRIEF_CHOICES, ["disabled", "5m", "15m", "30m", "1h", "3h", "6h", "12h", "1d"]);
  assert.deepEqual(Object.values(AUTO_BRIEF_INTERVALS), [5, 15, 30, 60, 180, 360, 720, 1440].map((minutes) => minutes * 60_000));
  assert.deepEqual(AUTO_BRIEF_CHOICES.map(autoBriefLabel), ["Disabled", "5 min", "15 min", "30 min", "1 hour", "3 hours", "6 hours", "12 hours", "1 day"]);
  for (const choice of AUTO_BRIEF_CHOICES) assert.equal(normalizeInterval(choice), choice);
  for (const bad of ["2h", "", "never", undefined, null, 5, "5M"]) assert.throws(() => normalizeInterval(bad), /Auto-brief is one of: disabled, 5m, 15m, 30m, 1h, 3h, 6h, 12h, 1d\./, String(bad));
});

test("config/dashboard.json may start it at a choice, and a mistake there is said and means disabled", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-autobrief-cfg-"));
  const f = path.join(dir, "dashboard.json");
  assert.deepEqual(await loadAutoBriefDefault(""), { interval: "disabled", error: "" });
  assert.deepEqual(await loadAutoBriefDefault(f), { interval: "disabled", error: "" }, "no file");
  await writeFile(f, JSON.stringify({ features: { knowledge: true } }), "utf8");
  assert.deepEqual(await loadAutoBriefDefault(f), { interval: "disabled", error: "" }, "a file that does not mention it");
  await writeFile(f, JSON.stringify({ autoBrief: "1h" }), "utf8");
  assert.deepEqual(await loadAutoBriefDefault(f), { interval: "1h", error: "" });
  await writeFile(f, JSON.stringify({ autoBrief: "2h" }), "utf8");
  const wrong = await loadAutoBriefDefault(f);
  assert.equal(wrong.interval, "disabled");
  assert.match(wrong.error, /"autoBrief" is wrong\. Auto-brief is one of: disabled/);
  await writeFile(f, "{ nope", "utf8");
  assert.deepEqual(await loadAutoBriefDefault(f), { interval: "disabled", error: "" }, "a file that is not JSON is the features loader's to report");
});

test("the choice and what came of the last try are kept, merged, and a damaged file is an empty one", async () => {
  const f = await file();
  assert.deepEqual(await readAutoBrief(f), { interval: "", lastAttemptAt: "", lastResult: null });
  assert.deepEqual(await readAutoBrief(""), { interval: "", lastAttemptAt: "", lastResult: null });
  await writeAutoBrief(f, { interval: "15m" });
  await writeAutoBrief(f, { lastAttemptAt: "2026-11-26T10:00:00.000Z", lastResult: { at: "2026-11-26T10:00:00.000Z", status: "written", detail: "x".repeat(500) } });
  const kept = await readAutoBrief(f);
  assert.equal(kept.interval, "15m", "writing the result did not lose the choice");
  assert.equal(kept.lastResult.status, "written");
  assert.equal(kept.lastResult.detail.length, 300, "bounded");
  await writeAutoBrief(f, { interval: "disabled" });
  assert.equal((await readAutoBrief(f)).lastAttemptAt, "2026-11-26T10:00:00.000Z", "and choosing again did not lose the last try");
  await assert.rejects(() => writeAutoBrief("", { interval: "1h" }), /nowhere to keep/);
  for (const bad of ["not json", "null", JSON.stringify({ interval: "2h", lastAttemptAt: "yesterday", lastResult: { status: 4 } })]) {
    await writeFile(f, bad, "utf8");
    assert.deepEqual(await readAutoBrief(f), { interval: "", lastAttemptAt: "", lastResult: null }, bad);
  }
  assert.equal(effectiveInterval({ interval: "" }, "1h"), "1h", "no choice made: the file's");
  assert.equal(effectiveInterval({ interval: "5m" }, "1h"), "5m", "a choice made on the page wins");
  assert.equal(effectiveInterval({ interval: "disabled" }, "1h"), "disabled", "including turning it off");
});

test("the next briefing is an interval after the last try, a little early is fine, and a first one is due at once", () => {
  const now = T("2026-11-26T10:00:00.000Z");
  assert.equal(nextBriefAt("disabled", "", now), null);
  assert.equal(nextBriefAt("nonsense", "", now), null);
  assert.equal(nextBriefAt("15m", "", now).getTime(), now.getTime(), "never run: due now");
  assert.equal(nextBriefAt("15m", "2026-11-26T09:50:00.000Z", now).toISOString(), "2026-11-26T10:04:00.000Z", "ten minutes ago: five to go, less the give (a tenth, but at most a minute)");
  assert.equal(nextBriefAt("5m", "2026-11-26T09:58:00.000Z", now).toISOString(), "2026-11-26T10:02:30.000Z", "a short interval gives less: a tenth of five minutes is thirty seconds");
  assert.equal(nextBriefAt("1d", "2026-11-26T09:00:00.000Z", now).toISOString(), "2026-11-27T08:59:00.000Z", "a day: the give is capped at a minute");
  assert.equal(nextBriefAt("5m", "2026-11-26T09:55:00.000Z", now).getTime(), now.getTime(), "due, and so now rather than a time in the past");
});

test("a look at the clock writes a briefing when one is due, and only then", async () => {
  const f = await file();
  const calls = [];
  const generate = (result) => async () => { calls.push(result.status); return result; };
  const step = (now, result, extra = {}) => autoBriefStep({ now: T(now), file: f, generate: generate(result), ...extra });

  // Disabled, and no default: nothing is asked, nothing is kept.
  assert.deepEqual(await step("2026-11-26T10:00:00.000Z", { status: "written" }), { status: "disabled" });
  assert.deepEqual(calls, []);

  // Enabled from the file's default: due at once, since it never ran.
  const first = await step("2026-11-26T10:00:00.000Z", { status: "written", detail: "kept" }, { defaultInterval: "15m" });
  assert.equal(first.status, "written");
  assert.deepEqual((await readAutoBrief(f)).lastResult, { at: "2026-11-26T10:00:00.000Z", status: "written", detail: "kept" });

  // Not due yet, then due after the interval (a little early counts).
  assert.deepEqual(await step("2026-11-26T10:05:00.000Z", { status: "written" }, { defaultInterval: "15m" }), { status: "waiting" });
  assert.equal((await step("2026-11-26T10:14:30.000Z", { status: "unchanged", detail: "same" }, { defaultInterval: "15m" })).status, "unchanged");
  assert.equal((await readAutoBrief(f)).lastAttemptAt, "2026-11-26T10:14:30.000Z", "an unchanged state still counts as the try: the next is an interval after it");
  assert.deepEqual(await step("2026-11-26T10:20:00.000Z", { status: "written" }, { defaultInterval: "15m" }), { status: "waiting" });

  // A busy model is not a try: it is looked at again at the next look.
  const busy = await step("2026-11-26T10:30:00.000Z", { status: "busy", detail: "in use" }, { defaultInterval: "15m" });
  assert.equal(busy.status, "busy");
  assert.equal((await readAutoBrief(f)).lastAttemptAt, "2026-11-26T10:14:30.000Z", "the last try is unchanged by a busy look");
  assert.equal((await step("2026-11-26T10:30:30.000Z", { status: "written" }, { defaultInterval: "15m" })).status, "written");

  // A failure is a try, and is kept, so a model that is down is asked once an interval, not every look.
  await step("2026-11-26T10:46:00.000Z", { status: "failed", detail: "The model was not reached." }, { defaultInterval: "15m" });
  assert.deepEqual((await readAutoBrief(f)).lastResult, { at: "2026-11-26T10:46:00.000Z", status: "failed", detail: "The model was not reached." });
  assert.deepEqual(await step("2026-11-26T10:47:00.000Z", { status: "written" }, { defaultInterval: "15m" }), { status: "waiting" });

  // A choice made on the page beats the default, and turning it off stops everything.
  await writeAutoBrief(f, { interval: "disabled" });
  assert.deepEqual(await step("2026-11-27T10:00:00.000Z", { status: "written" }, { defaultInterval: "15m" }), { status: "disabled" });
  await writeAutoBrief(f, { interval: "1d" });
  assert.deepEqual(await step("2026-11-26T20:00:00.000Z", { status: "written" }, { defaultInterval: "15m" }), { status: "waiting" }, "a day, not fifteen minutes");
  assert.equal((await step("2026-11-27T10:50:00.000Z", { status: "written" }, { defaultInterval: "15m" })).status, "written");
  assert.deepEqual(calls, ["written", "unchanged", "busy", "written", "failed", "written"]);
});

test("the page is told the choice, when the next is, and how the last went", async () => {
  const f = await file();
  const now = T("2026-11-26T10:00:00.000Z");
  assert.deepEqual(await autoBriefStatus({ file: f, now }), { interval: "disabled", label: "Disabled", fromConfig: false, nextAt: "", lastAttemptAt: "", lastResult: null, error: "" });
  const fromConfig = await autoBriefStatus({ file: f, defaultInterval: "30m", defaultError: "", now });
  assert.deepEqual([fromConfig.interval, fromConfig.label, fromConfig.fromConfig, fromConfig.nextAt], ["30m", "30 min", true, now.toISOString()]);
  await writeAutoBrief(f, { interval: "1h", lastAttemptAt: "2026-11-26T09:30:00.000Z", lastResult: { at: "2026-11-26T09:30:00.000Z", status: "unchanged", detail: "" } });
  const chosen = await autoBriefStatus({ file: f, defaultInterval: "30m", now });
  assert.deepEqual([chosen.interval, chosen.fromConfig, chosen.nextAt, chosen.lastResult.status], ["1h", false, "2026-11-26T10:29:00.000Z", "unchanged"]);
  assert.equal((await autoBriefStatus({ file: f, defaultError: "bad", now })).error, "bad");
});

test("the timer looks every tick, never twice at once, survives a failure, and stops", async () => {
  let started = 0;
  let finished = 0;
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  const errors = [];
  const timer = startAutoBrief({
    tickMs: 5,
    onError: (error) => errors.push(error.message),
    step: async () => { started += 1; if (started === 1) await gate; if (started === 3) throw new Error("boom"); finished += 1; },
  });
  await new Promise((resolve) => setTimeout(resolve, 60));
  assert.equal(started, 1, "a look that is still going is not joined by another");
  release();
  await new Promise((resolve) => setTimeout(resolve, 80));
  assert.ok(started >= 4, `it carried on after a failure (${started} looks)`);
  assert.deepEqual(errors, ["boom"]);
  timer.stop();
  const seen = started;
  await new Promise((resolve) => setTimeout(resolve, 40));
  assert.equal(started, seen, "stopped");
  assert.ok(finished >= 1);
});
