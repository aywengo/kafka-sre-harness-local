import assert from "node:assert/strict";
import test from "node:test";
import { dueSchedules, evaluateSchedules, resolveSchedules, runDue } from "../src/schedule.mjs";
import { DEFAULT_EVERY, dueSlackMs, formatWarsaw, isOverdue, nextDueAt, relativeAge, warsawClock } from "../src/time.mjs";

const schedules = [
  { id: "health", every: "15m", cluster: "demo" },
  { id: "morning", dailyAt: "07:30", timezone: "Europe/Warsaw", cluster: "demo" },
];

test("interval and Warsaw morning slot", () => {
  const morning = new Date("2026-11-20T07:00:00Z");
  const beforeMorning = new Date("2026-11-20T05:00:00Z");
  assert.deepEqual(dueSchedules(schedules, {}, morning).map((item) => item.id), ["health", "morning"]);
  assert.deepEqual(dueSchedules(schedules, {}, beforeMorning).map((item) => item.id), ["health"]);
  assert.deepEqual(
    dueSchedules(schedules, { health: "2026-11-20T06:50:00Z", morning: "2026-11-20T06:45:00Z" }, morning).map((item) => item.id),
    [],
  );
});

test("reports print an explicit Europe/Warsaw offset", () => {
  assert.equal(
    formatWarsaw(new Date("2026-11-20T17:00:00.000Z")),
    "2026-11-20T18:00:00.000+01:00 Europe/Warsaw",
  );
  assert.equal(
    formatWarsaw(new Date("2026-07-20T17:00:00.000Z")),
    "2026-07-20T19:00:00.000+02:00 Europe/Warsaw",
  );
  assert.equal(
    formatWarsaw(new Date("2026-11-20T17:00:00.500Z")),
    "2026-11-20T18:00:00.500+01:00 Europe/Warsaw",
  );
});

test("a failed run does not stamp the schedule", async () => {
  const now = new Date("2026-11-20T12:00:00Z");
  const { state, results } = await runDue({
    schedules,
    state: {},
    now,
    run: async (schedule) => {
      if (schedule.id === "morning") throw new Error("cluster unread");
      return "ok";
    },
  });
  assert.equal(state.health, now.toISOString());
  assert.equal(state.morning, undefined);
  assert.equal(results.find((item) => item.id === "morning").ok, false);
});

test("a 15-minute schedule is due when cron fires a few hundred milliseconds early", () => {
  const every = [{ id: "health", every: "15m", cluster: "demo" }];
  const last = "2026-11-24T05:00:00.482Z";
  // Cron fires on the quarter hour with jitter, and the stamp is the previous
  // tick's start time, so the next tick sees just under 15 minutes.
  const justUnder = new Date("2026-11-24T05:14:59.980Z");
  assert.deepEqual(dueSchedules(every, { health: last }, justUnder).map((item) => item.id), ["health"]);

  // Without any slack, this exact pattern would skip and the schedule would
  // quietly run every 30 minutes instead.
  const interval = 15 * 60_000;
  assert.equal(justUnder.getTime() - new Date(last).getTime() < interval, true);
});

test("the slack is small: a schedule is not due a few minutes early", () => {
  const every = [{ id: "health", every: "15m", cluster: "demo" }];
  const last = "2026-11-24T05:00:00.000Z";
  assert.deepEqual(dueSchedules(every, { health: last }, new Date("2026-11-24T05:13:00.000Z")), [], "2 minutes early");
  assert.deepEqual(dueSchedules(every, { health: last }, new Date("2026-11-24T05:10:00.000Z")), [], "5 minutes early");
  assert.equal(dueSchedules(every, { health: last }, new Date("2026-11-24T05:14:00.000Z")).length, 1, "the 60s cap");
});

test("the slack is 10% of the interval, capped at a minute", () => {
  assert.equal(dueSlackMs(5 * 60_000), 30_000);
  assert.equal(dueSlackMs(15 * 60_000), 60_000);
  assert.equal(dueSlackMs(60 * 60_000), 60_000);
  assert.equal(dueSlackMs(24 * 3_600_000), 60_000);
});

test("a schedule with no every or dailyAt uses its environment's cadence, defaulting to 15m", () => {
  assert.equal(DEFAULT_EVERY, "15m");
  const environments = [
    { name: "dev", healthEvery: "15m" },
    { name: "prod", healthEvery: "1h" },
  ];
  const resolved = resolveSchedules([
    { id: "dev-health", cluster: "dev" },
    { id: "prod-health", cluster: "prod" },
    { id: "ghost", cluster: "not-configured" },
    { id: "explicit", cluster: "prod", every: "5m" },
    { id: "morning", cluster: "prod", dailyAt: "07:30" },
  ], environments);
  const by = Object.fromEntries(resolved.map((item) => [item.id, item]));
  assert.equal(by["dev-health"].every, "15m");
  assert.equal(by["prod-health"].every, "1h");
  assert.equal(by.ghost.every, "15m", "an unknown cluster gets the default; the clear error comes later");
  assert.equal(by.explicit.every, "5m", "an explicit every wins over the environment's");
  assert.equal(by.morning.every, undefined, "dailyAt is left alone");
  assert.equal(by.morning.dailyAt, "07:30");
});

test("different environments run at their own cadence", () => {
  const environments = [{ name: "dev", healthEvery: "15m" }, { name: "prod", healthEvery: "1h" }];
  const resolved = resolveSchedules([
    { id: "dev-health", cluster: "dev" },
    { id: "prod-health", cluster: "prod" },
  ], environments);
  const state = { "dev-health": "2026-11-24T05:00:00.000Z", "prod-health": "2026-11-24T05:00:00.000Z" };
  const at = (iso) => dueSchedules(resolved, state, new Date(iso)).map((item) => item.id);
  assert.deepEqual(at("2026-11-24T05:15:00.000Z"), ["dev-health"], "dev is due after 15m, prod is not");
  assert.deepEqual(at("2026-11-24T06:00:00.000Z"), ["dev-health", "prod-health"], "both after an hour");
});

test("a schedule with no cadence at all is reported, not thrown", () => {
  // The exact failure from a dashboard started before cadence was inherited:
  // a schedule with neither every nor dailyAt.
  const { due, errors } = evaluateSchedules(
    [{ id: "dev-health", cluster: "dev" }, { id: "ok", every: "15m", cluster: "demo" }],
    {},
    new Date("2026-11-24T05:00:00Z"),
  );
  assert.deepEqual(due.map((item) => item.id), ["ok"]);
  assert.deepEqual(errors, [{ id: "dev-health", error: "Schedule dev-health needs every or dailyAt." }]);
});

test("one malformed schedule does not stop the healthy ones from running", async () => {
  const ran = [];
  const { state, results } = await runDue({
    schedules: [
      { id: "typo", every: "banana", cluster: "demo" },
      { id: "no-cadence", cluster: "demo" },
      { id: "healthy", every: "15m", cluster: "demo" },
    ],
    state: { typo: "2026-11-24T04:00:00.000Z" },
    now: new Date("2026-11-24T05:00:00Z"),
    run: async (schedule) => { ran.push(schedule.id); return "ok"; },
  });
  assert.deepEqual(ran, ["healthy"], "the healthy schedule still ran");
  const by = Object.fromEntries(results.map((item) => [item.id, item]));
  assert.equal(by.healthy.ok, true);
  assert.equal(by.typo.ok, false);
  assert.match(by.typo.error, /Unsupported interval "banana"/);
  assert.equal(by["no-cadence"].ok, false);
  assert.equal(state.healthy, "2026-11-24T05:00:00.000Z");
  assert.equal(state.typo, "2026-11-24T04:00:00.000Z", "a bad schedule is never stamped, so it is retried");
  assert.equal(state["no-cadence"], undefined);
});

test("a corrupt last-run stamp is reported for that schedule only", () => {
  const { due, errors } = evaluateSchedules(
    [{ id: "bad-stamp", every: "15m", cluster: "demo" }, { id: "ok", every: "15m", cluster: "demo" }],
    { "bad-stamp": "not-a-date" },
    new Date("2026-11-24T05:00:00Z"),
  );
  assert.deepEqual(due.map((item) => item.id), ["ok"]);
  assert.match(errors[0].error, /Bad last-run timestamp for bad-stamp/);
});

test("nextDueAt says when a schedule is next due, by the same rule as isDue", () => {
  const now = new Date("2026-11-24T05:50:00Z");
  // Slack included: a 15-minute schedule last run at 05:45:00.565 is due from 05:59:00.565.
  assert.equal(nextDueAt({ every: "15m" }, "2026-11-24T05:45:00.565Z", now).toISOString(), "2026-11-24T05:59:00.565Z");
  assert.equal(nextDueAt({ every: "15m" }, null, now).toISOString(), now.toISOString(), "never run: due now");
  assert.equal(nextDueAt({ every: "15m" }, "2026-11-24T05:00:00Z", now).toISOString(), now.toISOString(), "past due: now");
  // dailyAt 07:30 Warsaw is 06:30 UTC in November.
  assert.equal(nextDueAt({ dailyAt: "07:30" }, null, now).toISOString(), "2026-11-24T06:30:00.000Z");
  assert.equal(nextDueAt({ dailyAt: "07:30" }, "2026-11-24T06:31:00Z", new Date("2026-11-24T07:00:00Z")).toISOString(), "2026-11-25T06:30:00.000Z", "already ran today: tomorrow");
  assert.equal(nextDueAt({ dailyAt: "07:30" }, "2026-11-23T06:31:00Z", new Date("2026-11-24T07:00:00Z")).toISOString(), "2026-11-24T07:00:00.000Z", "missed today's slot: now");
});

test("isOverdue flags a schedule whose last success is older than twice its interval", () => {
  const now = new Date("2026-11-24T06:00:00Z");
  assert.equal(isOverdue({ every: "15m" }, "2026-11-24T05:31:00Z", now), false);
  assert.equal(isOverdue({ every: "15m" }, "2026-11-24T05:29:00Z", now), true);
  assert.equal(isOverdue({ every: "15m" }, null, now), false, "never run is due, not overdue");
  assert.equal(isOverdue({ every: "1h" }, "2026-11-24T04:30:00Z", now), false);
  assert.equal(isOverdue({ dailyAt: "07:30" }, "2026-11-22T06:30:00Z", now), true);
  assert.equal(isOverdue({ every: "15m" }, "not-a-date", now), false);
});

test("relativeAge and warsawClock are short and read at a glance", () => {
  const now = new Date("2026-11-24T06:00:00Z");
  assert.equal(relativeAge("2026-11-24T05:59:40Z", now), "just now");
  assert.equal(relativeAge("2026-11-24T05:57:00Z", now), "3 min ago");
  assert.equal(relativeAge("2026-11-24T03:00:00Z", now), "3 h ago");
  assert.equal(relativeAge("2026-11-20T06:00:00Z", now), "4 d ago");
  assert.equal(relativeAge("", now), "");
  assert.equal(relativeAge("garbage", now), "");
  assert.equal(warsawClock(new Date("2026-11-24T06:00:00Z")), "07:00");
  assert.equal(warsawClock(new Date("2026-07-24T06:00:00Z")), "08:00", "summer time");
});
