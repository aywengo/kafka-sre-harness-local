import { mkdir, readFile, rename, writeFile } from "node:fs/promises";
import path from "node:path";
import { CHECK_NAMES } from "./checks.mjs";
import { findingKey } from "./findings.mjs";
import { runDue } from "./schedule.mjs";
import { nextDueAt, parseEvery } from "./time.mjs";

// Loops that depend on each other, and loops that speak up.
//
// A schedule says when it runs (every, dailyAt), what it reads (check), and
// optionally two more things:
//
//   after + when/match/min/cooldown   run because another loop, in this same tick,
//                                     found something (a trigger)
//   alert                             deliver this loop's report to a channel only
//                                     when it finds something (a threshold)
//
// Both only ever start a read-only check of the same environment, under the same
// lock and the same gate. Neither can start anything else, and nothing here acts
// on a cluster.

export const WHEN = ["findings", "new-findings", "unread"];
export const ALERT_TARGETS = ["slack", "teams", "email"];
const DEFAULT_COOLDOWN = "1h";
const MAX_MATCH = 200;
const MAX_MIN = 1000;
const SCHEDULE_KEYS_FOR_TRIGGER = ["when", "match", "min", "cooldown"];

function fail(schedule, message) {
  throw new Error(`Schedule ${schedule?.id ?? "(no id)"}: ${message}`);
}

function rule(schedule, spec, where, defaultWhen) {
  const when = spec.when === undefined ? defaultWhen : spec.when;
  if (!WHEN.includes(when)) fail(schedule, `${where}"when" must be one of: ${WHEN.join(", ")}.`);
  let match = null;
  if (spec.match !== undefined) {
    if (typeof spec.match !== "string" || !spec.match || spec.match.length > MAX_MATCH) fail(schedule, `${where}"match" is a pattern of at most ${MAX_MATCH} characters.`);
    try {
      match = new RegExp(spec.match, "i");
    } catch {
      fail(schedule, `${where}"match" is not a valid pattern.`);
    }
  }
  const min = spec.min === undefined ? 1 : spec.min;
  if (!Number.isInteger(min) || min < 1 || min > MAX_MIN) fail(schedule, `${where}"min" is a whole number from 1 to ${MAX_MIN}.`);
  const cooldown = spec.cooldown === undefined ? DEFAULT_COOLDOWN : spec.cooldown;
  let cooldownMs;
  try {
    cooldownMs = parseEvery(cooldown);
  } catch {
    fail(schedule, `${where}"cooldown" is a time such as "30m", "1h" or "1d".`);
  }
  return { when, match, matchText: spec.match ?? "", min, cooldown, cooldownMs };
}

// The loop fields of one schedule, checked and filled in. Throws, naming the
// schedule, for anything that would otherwise be ignored silently.
export function normalizeLoop(schedule, all = []) {
  const ids = new Set(all.map((item) => item.id));
  const check = schedule.check === undefined ? "health" : schedule.check;
  if (typeof check !== "string" || !CHECK_NAMES.includes(check)) fail(schedule, `"check" must be one of: ${CHECK_NAMES.join(", ")}.`);

  let trigger = null;
  if (schedule.after !== undefined) {
    if (typeof schedule.after !== "string" || !schedule.after) fail(schedule, '"after" is the id of another schedule.');
    if (schedule.after === schedule.id) fail(schedule, '"after" cannot name the schedule itself.');
    if (!ids.has(schedule.after)) fail(schedule, `"after" names "${schedule.after}", which is not a schedule.`);
    if (schedule.every || schedule.dailyAt) fail(schedule, '"after" starts a loop when another one finds something, so it takes no "every" or "dailyAt".');
    const parent = all.find((item) => item.id === schedule.after);
    if (parent.cluster !== schedule.cluster) fail(schedule, `"after" must name a schedule of the same environment (${schedule.cluster}); "${parent.id}" reads ${parent.cluster}.`);
    // Following the chain up must end at a loop with a clock, not come back round.
    const seen = new Set([schedule.id]);
    for (let at = parent; at; at = at.after ? all.find((item) => item.id === at.after) : null) {
      if (seen.has(at.id)) fail(schedule, `"after" leads back to itself (${[...seen].join(" -> ")} -> ${at.id}).`);
      seen.add(at.id);
    }
    trigger = rule(schedule, schedule, "", "new-findings");
  } else {
    for (const key of SCHEDULE_KEYS_FOR_TRIGGER) {
      if (schedule[key] !== undefined) fail(schedule, `"${key}" only applies to a loop with "after". For an alert, put it inside "alert".`);
    }
  }

  let alert = null;
  if (schedule.alert !== undefined) {
    const spec = schedule.alert;
    if (!spec || typeof spec !== "object" || Array.isArray(spec)) fail(schedule, '"alert" must be an object.');
    for (const key of Object.keys(spec)) {
      if (![...SCHEDULE_KEYS_FOR_TRIGGER, "deliver"].includes(key)) fail(schedule, `"alert" has no "${key}". It takes: when, match, min, cooldown, deliver.`);
    }
    if (!Array.isArray(spec.deliver) || spec.deliver.length === 0 || spec.deliver.some((target) => !ALERT_TARGETS.includes(target))) {
      fail(schedule, `"alert.deliver" lists where to send it: ${ALERT_TARGETS.join(", ")}.`);
    }
    alert = { ...rule(schedule, spec, "alert.", "new-findings"), deliver: [...new Set(spec.deliver)] };
  }
  return { check, after: schedule.after ?? "", trigger, alert };
}

// Every schedule's loop fields, judged one at a time: a bad entry is a problem
// on its own row and does not stop the others.
export function loopProblems(schedules) {
  const problems = new Map();
  for (const schedule of schedules ?? []) {
    try {
      normalizeLoop(schedule, schedules);
    } catch (error) {
      problems.set(schedule.id, error.message);
    }
  }
  return problems;
}

// What each loop is, as a list: for a person, or an agent, to read before
// changing one. It reads the files and the stamps and nothing else, so it never
// touches a cluster. `problems` is everything that would stop a loop running.
export function describeLoops({ schedules, environments = [], state = {}, loopState = { seen: {}, fired: {} }, now }) {
  const known = new Set(environments.map((environment) => environment.name));
  const problems = loopProblems(schedules);
  return (schedules ?? []).map((schedule) => {
    const problem = problems.get(schedule.id) ?? (known.has(schedule.cluster) ? "" : `Schedule ${schedule.id}: "${schedule.cluster}" is not an environment. Known: ${[...known].join(", ") || "(none)"}.`);
    let info = null;
    try {
      info = normalizeLoop(schedule, schedules);
    } catch {
      // The problem above says why.
    }
    const clock = schedule.after
      ? `after ${schedule.after}`
      : schedule.every ? `every ${schedule.every}` : schedule.dailyAt ? `daily ${schedule.dailyAt}` : "environment default";
    let next = "";
    if (!schedule.after && !problem) {
      try {
        next = nextDueAt(schedule.every || schedule.dailyAt ? schedule : { ...schedule, every: environments.find((e) => e.name === schedule.cluster)?.healthEvery ?? "15m" }, state[schedule.id] ?? null, now).toISOString();
      } catch {
        next = "";
      }
    }
    return {
      id: schedule.id,
      cluster: schedule.cluster,
      clock,
      check: info?.check ?? (schedule.check ?? "health"),
      when: info?.trigger ? `${info.trigger.when}${info.trigger.matchText ? ` /${info.trigger.matchText}/` : ""}${info.trigger.min > 1 ? ` x${info.trigger.min}` : ""}, cooldown ${info.trigger.cooldown}` : "",
      alert: info?.alert ? `${info.alert.when}${info.alert.matchText ? ` /${info.alert.matchText}/` : ""}${info.alert.min > 1 ? ` x${info.alert.min}` : ""} -> ${info.alert.deliver.join(", ")}, cooldown ${info.alert.cooldown}` : "",
      llm: schedule.llm === true,
      deliver: schedule.deliver ?? ["local"],
      last: schedule.after ? (loopState.fired?.[schedule.id] ?? "") : (state[schedule.id] ?? ""),
      next,
      problem,
    };
  });
}

// Whether a report meets a rule. `previousKeys` is what the same loop found the
// last time it read the cluster, so "new-findings" means new since then.
export function evaluateRule(spec, { report, unread = false, previousKeys = new Set() }) {
  if (unread) {
    return spec.when === "unread"
      ? { matched: true, lines: [String(report?.gaps?.[0] ?? "The environment could not be read.")] }
      : { matched: false, lines: [] };
  }
  if (spec.when === "unread") return { matched: false, lines: [] };
  const lines = (report?.findings ?? []).filter((line) => !spec.match || spec.match.test(line));
  const candidates = spec.when === "new-findings" ? lines.filter((line) => !previousKeys.has(findingKey(line))) : lines;
  return { matched: candidates.length >= spec.min, lines: candidates };
}

export function findingKeys(report) {
  return (report?.findings ?? []).map(findingKey);
}

// Remembered between ticks, apart from the schedules' own stamps: what each loop
// found last time (so "new" can be told), and when a trigger or alert last fired
// (so it is not repeated inside its cooldown).
export async function readLoopState(file) {
  try {
    const value = JSON.parse(await readFile(file, "utf8"));
    return {
      seen: value && typeof value.seen === "object" && value.seen ? value.seen : {},
      fired: value && typeof value.fired === "object" && value.fired ? value.fired : {},
    };
  } catch {
    return { seen: {}, fired: {} };
  }
}

export async function writeLoopState(file, state) {
  await mkdir(path.dirname(file), { recursive: true });
  const tmp = `${file}.tmp`;
  await writeFile(tmp, JSON.stringify(state, null, 2), "utf8");
  await rename(tmp, file);
}

function coolingDown(state, key, cooldownMs, now) {
  const last = state.fired[key] ? new Date(state.fired[key]).getTime() : NaN;
  return Number.isFinite(last) && now.getTime() - last < cooldownMs;
}

// The message an alert sends: short, and what matched, with where to read the rest.
export function alertMessage({ schedule, report, lines, spec, ref }) {
  const head = spec.when === "unread"
    ? `ALERT ${report.cluster}: not readable (loop ${schedule.id})`
    : `ALERT ${report.cluster}: ${lines.length} ${spec.when === "new-findings" ? "new " : ""}finding${lines.length === 1 ? "" : "s"} (loop ${schedule.id})`;
  return [
    `# ${head}`,
    "",
    ...lines.slice(0, 10).map((line) => `- ${line}`),
    ...(lines.length > 10 ? [`- … and ${lines.length - 10} more`] : []),
    "",
    ref ? `Full report: ${ref}` : "",
  ].filter((line, index, all) => !(line === "" && all[index - 1] === "")).join("\n").trimEnd() + "\n";
}

// --correlation-id and --incident-id for this tick. One id is shared by every
// loop the invocation runs. This module does not generate either id.
export function readLoopJoin(flags = {}) {
  return {
    correlationId: flags.correlationId ?? flags["correlation-id"],
    incidentId: flags.incidentId ?? flags["incident-id"],
  };
}

// Run what is due, then whatever those runs set off. `run(schedule, { trigger })`
// reads one environment and returns its report; `alert({ schedule, report, lines,
// spec })` delivers an alert. Both are given, so this holds no I/O of its own.
//
// A loop that triggers others does so right after it runs, in this tick, under
// the lock the tick already holds. A triggered loop is not stamped as having run
// on a clock (it has none); its own cooldown stops it repeating.
// correlationId and incidentId, or --correlation-id and --incident-id, are
// forwarded to every run in this tick. They are not generated here.
export async function runLoops({ schedules, state, loopState, now, run, alert, correlationId, incidentId, "correlation-id": correlationFlag, "incident-id": incidentFlag } = {}) {
  const join = readLoopJoin({ correlationId: correlationId ?? correlationFlag, incidentId: incidentId ?? incidentFlag });
  const problems = loopProblems(schedules);
  const normalized = new Map(schedules.filter((schedule) => !problems.has(schedule.id)).map((schedule) => [schedule.id, normalizeLoop(schedule, schedules)]));
  const byId = new Map(schedules.map((schedule) => [schedule.id, schedule]));
  const loop = { seen: { ...loopState.seen }, fired: { ...loopState.fired } };
  const extra = [];

  async function execute(schedule, trigger) {
    const info = normalized.get(schedule.id);
    const context = { trigger };
    if (join.correlationId !== undefined) context.correlationId = join.correlationId;
    if (join.incidentId !== undefined) context.incidentId = join.incidentId;
    const report = await run({ ...schedule, check: info.check }, context);
    const unread = report.clusterRead === "unread";
    const previousKeys = new Set(loop.seen[schedule.id] ?? []);

    if (info.alert) {
      const verdict = evaluateRule(info.alert, { report, unread, previousKeys });
      const key = `alert:${schedule.id}`;
      if (verdict.matched && !coolingDown(loop, key, info.alert.cooldownMs, now)) {
        loop.fired[key] = now.toISOString();
        try {
          await alert({ schedule, report, lines: verdict.lines, spec: info.alert });
        } catch (error) {
          extra.push({ id: `${schedule.id} (alert)`, ok: false, error: error.message ?? String(error) });
        }
      }
    }

    for (const [childId, childInfo] of normalized) {
      if (childInfo.after !== schedule.id) continue;
      const child = byId.get(childId);
      const verdict = evaluateRule(childInfo.trigger, { report, unread, previousKeys });
      if (!verdict.matched) continue;
      if (coolingDown(loop, childId, childInfo.trigger.cooldownMs, now)) continue;
      loop.fired[childId] = now.toISOString();
      try {
        const result = await execute(child, { parent: schedule.id, when: childInfo.trigger.when, lines: verdict.lines });
        extra.push({ id: childId, ok: true, result, triggeredBy: schedule.id });
      } catch (error) {
        extra.push({ id: childId, ok: false, error: error.message ?? String(error), triggeredBy: schedule.id });
      }
    }

    if (unread) throw new Error(report.gaps?.[0] || `${report.cluster} was not read.`);
    loop.seen[schedule.id] = findingKeys(report);
    return report;
  }

  // Only loops with a clock are due on their own; the rest wait to be triggered.
  const timed = schedules.filter((schedule) => !schedule.after && !problems.has(schedule.id));
  const { state: next, results } = await runDue({
    schedules: timed,
    state,
    now,
    run: (schedule) => execute(schedule, null),
  });
  const broken = [...problems].map(([id, error]) => ({ id, ok: false, error }));
  return { state: next, loopState: loop, results: [...broken, ...results, ...extra] };
}

