import { DEFAULT_EVERY, isDue } from "./time.mjs";

// A schedule that sets neither `every` nor `dailyAt` is checked at its
// environment's healthEvery (15m unless that says otherwise). An explicit
// every or dailyAt on the schedule always wins. A schedule naming a cluster
// that is not configured gets the default, so the failure that follows is the
// clear "Unknown environment", not a confusing "needs every or dailyAt".
export function resolveSchedules(schedules, environments) {
  const byName = new Map((environments ?? []).map((environment) => [environment.name, environment]));
  return (schedules ?? []).map((schedule) => {
    if (schedule.every || schedule.dailyAt) return schedule;
    const every = byName.get(schedule.cluster)?.healthEvery ?? DEFAULT_EVERY;
    return { ...schedule, every };
  });
}

export function dueSchedules(schedules, state, now) {
  return schedules.filter((schedule) => isDue(schedule, state[schedule.id] ?? null, now));
}

export async function runDue({ schedules, state, now, run }) {
  const due = dueSchedules(schedules, state, now);
  const next = { ...state };
  const results = [];
  for (const schedule of due) {
    try {
      const result = await run(schedule);
      next[schedule.id] = now.toISOString();
      results.push({ id: schedule.id, ok: true, result });
    } catch (error) {
      results.push({ id: schedule.id, ok: false, error: error.message ?? String(error) });
    }
  }
  return { state: next, results };
}
