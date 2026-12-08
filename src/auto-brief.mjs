import { randomUUID } from "node:crypto";
import { mkdir, readFile, rename, unlink, writeFile } from "node:fs/promises";
import path from "node:path";

// Auto-brief: the dashboard writes the state briefing by itself, every so often, and keeps each
// one in the journal. It runs in the dashboard's process, on a timer, so it runs while the
// dashboard does. It makes the same briefing as the "Brief the state" button, with the same
// model, and only when something has changed since the last one: a briefing every five minutes
// that says the same thing five minutes later is a model kept busy for nothing.
//
// The choice is made on the page, kept in .state/auto-brief.json, and can start from a default in
// config/dashboard.json:   { "autoBrief": "1h" }

export const AUTO_BRIEF_INTERVALS = {
  "5m": 5 * 60_000,
  "15m": 15 * 60_000,
  "30m": 30 * 60_000,
  "1h": 60 * 60_000,
  "3h": 3 * 60 * 60_000,
  "6h": 6 * 60 * 60_000,
  "12h": 12 * 60 * 60_000,
  "1d": 24 * 60 * 60_000,
};
export const AUTO_BRIEF_CHOICES = ["disabled", ...Object.keys(AUTO_BRIEF_INTERVALS)];

const LABELS = { disabled: "Disabled", "5m": "5 min", "15m": "15 min", "30m": "30 min", "1h": "1 hour", "3h": "3 hours", "6h": "6 hours", "12h": "12 hours", "1d": "1 day" };
export const autoBriefLabel = (choice) => LABELS[choice] ?? String(choice);

// A choice, or an error that names the ones there are.
export function normalizeInterval(value) {
  if (typeof value === "string" && AUTO_BRIEF_CHOICES.includes(value)) return value;
  throw new Error(`Auto-brief is one of: ${AUTO_BRIEF_CHOICES.join(", ")}.`);
}

// config/dashboard.json's starting choice: { interval, error }. Never throws: a file that is
// missing or has no autoBrief is disabled, and a wrong value is disabled with its reason.
export async function loadAutoBriefDefault(file) {
  if (!file) return { interval: "disabled", error: "" };
  let value;
  try {
    value = JSON.parse(await readFile(file, "utf8"));
  } catch (error) {
    return { interval: "disabled", error: error?.code === "ENOENT" || error instanceof SyntaxError ? "" : `${file} could not be read.` };
  }
  if (!value || typeof value !== "object" || value.autoBrief === undefined) return { interval: "disabled", error: "" };
  try {
    return { interval: normalizeInterval(value.autoBrief), error: "" };
  } catch (error) {
    return { interval: "disabled", error: `dashboard config "autoBrief" is wrong. ${error.message}` };
  }
}

// What is kept: the choice made on the page ("" until one is made), when it last tried and what came of it.
export async function readAutoBrief(file) {
  const empty = { interval: "", lastAttemptAt: "", lastResult: null };
  if (!file) return empty;
  try {
    const value = JSON.parse(await readFile(file, "utf8"));
    return {
      interval: AUTO_BRIEF_CHOICES.includes(value?.interval) ? value.interval : "",
      lastAttemptAt: Number.isFinite(Date.parse(value?.lastAttemptAt)) ? value.lastAttemptAt : "",
      lastResult: value?.lastResult && typeof value.lastResult.status === "string" ? { at: String(value.lastResult.at ?? ""), status: value.lastResult.status, detail: String(value.lastResult.detail ?? "").slice(0, 300) } : null,
    };
  } catch {
    return empty;
  }
}

export async function writeAutoBrief(file, patch) {
  if (!file) throw new Error("There is nowhere to keep the auto-brief setting.");
  const next = { ...(await readAutoBrief(file)), ...patch };
  await mkdir(path.dirname(file), { recursive: true });
  const tmp = `${file}.${process.pid}.${randomUUID()}.tmp`;
  try {
    await writeFile(tmp, `${JSON.stringify(next, null, 2)}\n`, "utf8");
    await rename(tmp, file);
  } catch (err) {
    await unlink(tmp).catch(() => {});
    throw err;
  }
  return next;
}

// The choice that counts: the one made on the page, else the file's starting one.
export const effectiveInterval = (saved, fallback) => (saved.interval !== "" ? saved.interval : fallback);

// A little give, a tenth of the interval and at most a minute, so a timer that fires a moment
// early does not wait a whole tick more.
function slackFor(ms) {
  return Math.min(60_000, Math.floor(ms / 10));
}

// When the next briefing is due: null if disabled, the time asked about if it never ran.
export function nextBriefAt(interval, lastAttemptAt, now) {
  if (interval === "disabled" || !AUTO_BRIEF_INTERVALS[interval]) return null;
  const ms = AUTO_BRIEF_INTERVALS[interval];
  const last = Date.parse(lastAttemptAt);
  if (!Number.isFinite(last)) return now;
  const due = last + ms - slackFor(ms);
  return due <= now.getTime() ? now : new Date(due);
}

// For the page: the choice, and what is known about the next and the last.
export async function autoBriefStatus({ file, defaultInterval = "disabled", defaultError = "", now }) {
  const saved = await readAutoBrief(file);
  const interval = effectiveInterval(saved, defaultInterval);
  const next = nextBriefAt(interval, saved.lastAttemptAt, now);
  return {
    interval,
    label: autoBriefLabel(interval),
    fromConfig: saved.interval === "" && interval !== "disabled",
    nextAt: next ? next.toISOString() : "",
    lastAttemptAt: saved.lastAttemptAt,
    lastResult: saved.lastResult,
    error: defaultError,
  };
}

// One look at the clock. `generate()` makes a briefing and says what came of it:
//   { status: "written" | "unchanged" | "nothing" | "failed" | "busy", detail }
// "busy" (the model is in use) is not an attempt, so it is tried again at the next look. Anything
// else is, and is kept with its time, so the next try is an interval after it.
export async function autoBriefStep({ now, file, defaultInterval = "disabled", generate }) {
  const saved = await readAutoBrief(file);
  const interval = effectiveInterval(saved, defaultInterval);
  if (interval === "disabled") return { status: "disabled" };
  if (nextBriefAt(interval, saved.lastAttemptAt, now).getTime() > now.getTime()) return { status: "waiting" };
  const result = await generate();
  if (result.status !== "busy") {
    await writeAutoBrief(file, { lastAttemptAt: now.toISOString(), lastResult: { at: now.toISOString(), status: result.status, detail: result.detail ?? "" } });
  }
  return result;
}

// The timer. Looks every `tickMs`, never two at once, never lets a failure stop it, and does not
// keep the process alive.
export function startAutoBrief({ step, tickMs = 30_000, onError = () => {} }) {
  let running = false;
  const timer = setInterval(async () => {
    if (running) return;
    running = true;
    try {
      await step();
    } catch (error) {
      onError(error);
    } finally {
      running = false;
    }
  }, tickMs);
  timer.unref?.();
  return { stop: () => clearInterval(timer) };
}
