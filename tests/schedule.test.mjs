import assert from "node:assert/strict";
import test from "node:test";
import { dueSchedules, runDue } from "../src/schedule.mjs";
import { formatWarsaw } from "../src/time.mjs";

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
