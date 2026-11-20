import { isDue } from "./time.mjs";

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
