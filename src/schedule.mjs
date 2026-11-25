import { DEFAULT_EVERY, isDue } from "./time.mjs";

// A schedule that sets neither `every` nor `dailyAt` is checked at its
// environment's healthEvery (15m unless that says otherwise). An explicit
// every or dailyAt on the schedule always wins. A schedule naming a cluster
// that is not configured gets the default, so the failure that follows is the
// clear "Unknown environment", not a confusing "needs every or dailyAt".
export function resolveSchedules(schedules, environments) {
  const byName = new Map((environments ?? []).map((environment) => [environment.name, environment]));
  return (schedules ?? []).map((schedule) => {
    // A loop with no clock of its own ("after") is started by another loop, not by time.
    if (schedule.every || schedule.dailyAt || schedule.after) return schedule;
    const every = byName.get(schedule.cluster)?.healthEvery ?? DEFAULT_EVERY;
    return { ...schedule, every };
  });
}

export function dueSchedules(schedules, state, now) {
  return schedules.filter((schedule) => isDue(schedule, state[schedule.id] ?? null, now));
}

// Which schedules are due, judged one at a time. A schedule that cannot be
// judged (a typo in `every`, a corrupt stamp) is reported in `errors` instead of
// throwing, so one bad entry cannot stop the healthy ones from running. This
// matters most unattended: a single typo must not quietly halt all monitoring.
export function evaluateSchedules(schedules, state, now) {
  const due = [];
  const errors = [];
  for (const schedule of schedules) {
    try {
      if (isDue(schedule, state[schedule.id] ?? null, now)) due.push(schedule);
    } catch (error) {
      errors.push({ id: schedule.id, error: error.message ?? String(error) });
    }
  }
  return { due, errors };
}

export async function runDue({ schedules, state, now, run }) {
  const { due, errors } = evaluateSchedules(schedules, state, now);
  const next = { ...state };
  // A schedule that could not be evaluated counts as a failed run, so tick
  // exits non-zero and names it. It is never stamped, so it is retried.
  const results = errors.map((item) => ({ id: item.id, ok: false, error: item.error }));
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
