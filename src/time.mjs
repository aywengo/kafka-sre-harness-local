const EVERY = /^(\d+)(m|h|d)$/;

// How often an environment is checked when neither its schedule nor its own
// healthEvery says otherwise.
export const DEFAULT_EVERY = "15m";

// A schedule is due slightly before its interval is up. The last run is stamped
// with the previous tick's start time, and cron fires with a little jitter, so a
// tick that is due "now" routinely sees 14m59.9s elapsed. Without slack that
// tick is skipped and a 15-minute schedule quietly runs every 30. The slack is
// small: 10% of the interval, capped at a minute.
export function dueSlackMs(intervalMs) {
  return Math.min(60_000, Math.floor(intervalMs / 10));
}

export function parseEvery(value) {
  const match = EVERY.exec(value);
  if (!match) throw new Error(`Unsupported interval "${value}". Use 15m, 1h, or 1d.`);
  const amount = Number(match[1]);
  const unit = match[2];
  const scale = unit === "m" ? 60_000 : unit === "h" ? 3_600_000 : 86_400_000;
  return amount * scale;
}

function partsInZone(date, timeZone) {
  const fmt = new Intl.DateTimeFormat("en-US", {
    timeZone,
    hourCycle: "h23",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  });
  const bag = {};
  for (const part of fmt.formatToParts(date)) {
    if (part.type !== "literal") bag[part.type] = part.value;
  }
  return bag;
}

function zoneOffsetMs(date, timeZone) {
  const bag = partsInZone(date, timeZone);
  const asUtc = Date.UTC(
    Number(bag.year),
    Number(bag.month) - 1,
    Number(bag.day),
    Number(bag.hour),
    Number(bag.minute),
    Number(bag.second),
  );
  // The formatted parts have no fractional second. Drop it or the offset
  // comes out one minute short whenever the instant is not on a whole second.
  return asUtc - (date.getTime() - date.getMilliseconds());
}

/** UTC instant of hh:mm on the calendar day `now` has in `timeZone`. */
export function zonedSlot(now, hhmm, timeZone) {
  const match = /^(\d{2}):(\d{2})$/.exec(hhmm);
  if (!match) throw new Error(`dailyAt must be HH:MM, got "${hhmm}".`);
  const bag = partsInZone(now, timeZone);
  const guess = new Date(Date.UTC(
    Number(bag.year),
    Number(bag.month) - 1,
    Number(bag.day),
    Number(match[1]),
    Number(match[2]),
    0,
  ));
  return new Date(guess.getTime() - zoneOffsetMs(guess, timeZone));
}

function formatOffset(ms) {
  const sign = ms >= 0 ? "+" : "-";
  const abs = Math.abs(ms);
  const hours = Math.floor(abs / 3_600_000);
  const minutes = Math.floor((abs % 3_600_000) / 60_000);
  return `${sign}${String(hours).padStart(2, "0")}:${String(minutes).padStart(2, "0")}`;
}

export function formatWarsaw(date) {
  const timeZone = "Europe/Warsaw";
  const bag = partsInZone(date, timeZone);
  let year = Number(bag.year);
  let month = Number(bag.month);
  let day = Number(bag.day);
  let hour = Number(bag.hour);
  if (hour === 24) {
    hour = 0;
    const rolled = new Date(Date.UTC(year, month - 1, day + 1));
    year = rolled.getUTCFullYear();
    month = rolled.getUTCMonth() + 1;
    day = rolled.getUTCDate();
  }
  const ms = String(date.getMilliseconds()).padStart(3, "0");
  const stamp = [
    String(year).padStart(4, "0"),
    String(month).padStart(2, "0"),
    String(day).padStart(2, "0"),
  ].join("-");
  const clock = [String(hour).padStart(2, "0"), bag.minute, bag.second].join(":");
  return `${stamp}T${clock}.${ms}${formatOffset(zoneOffsetMs(date, timeZone))} Europe/Warsaw`;
}

export function isDue(schedule, lastIso, now) {
  const last = lastIso ? new Date(lastIso) : null;
  if (Number.isNaN(last?.getTime?.())) {
    throw new Error(`Bad last-run timestamp for ${schedule.id}.`);
  }
  if (schedule.every) {
    // Validate the cadence before the "never run" shortcut, so a typo is caught
    // on the first look rather than after the schedule has already run once.
    const interval = parseEvery(schedule.every);
    if (!last) return true;
    return now.getTime() - last.getTime() >= interval - dueSlackMs(interval);
  }
  if (schedule.dailyAt) {
    const slot = zonedSlot(now, schedule.dailyAt, schedule.timezone || "Europe/Warsaw");
    if (now < slot) return false;
    if (!last) return true;
    return last < slot;
  }
  throw new Error(`Schedule ${schedule.id} needs every or dailyAt.`);
}

// When a schedule next becomes due, by the same rule isDue uses (slack included).
// A schedule that is due now, or has never run, answers `now`. Pair it with the
// cron cadence to know when it will actually run: the first tick at or after it.
export function nextDueAt(schedule, lastIso, now) {
  const last = lastIso ? new Date(lastIso) : null;
  if (schedule.every) {
    if (!last || Number.isNaN(last.getTime())) return now;
    const interval = parseEvery(schedule.every);
    const at = new Date(last.getTime() + interval - dueSlackMs(interval));
    return at < now ? now : at;
  }
  if (schedule.dailyAt) {
    const timeZone = schedule.timezone || "Europe/Warsaw";
    const today = zonedSlot(now, schedule.dailyAt, timeZone);
    if (now < today) return today;
    if (!last || last < today) return now;
    return zonedSlot(new Date(now.getTime() + 86_400_000), schedule.dailyAt, timeZone);
  }
  return now;
}

// A schedule is overdue when its last success is older than twice its interval
// (for dailyAt, a day and a half): cron stopped, the laptop slept, or every run
// has been failing. A schedule that has never run is not overdue, just due.
export function isOverdue(schedule, lastIso, now) {
  if (!lastIso) return false;
  const last = new Date(lastIso);
  if (Number.isNaN(last.getTime())) return false;
  const limit = schedule.every ? 2 * parseEvery(schedule.every) : 36 * 3_600_000;
  return now.getTime() - last.getTime() > limit;
}

// "3 min ago", "2 h ago", "just now". Coarse on purpose: it is read at a glance.
export function relativeAge(fromIso, now) {
  const from = new Date(fromIso);
  if (!fromIso || Number.isNaN(from.getTime())) return "";
  const seconds = Math.max(0, Math.round((now.getTime() - from.getTime()) / 1000));
  if (seconds < 45) return "just now";
  const minutes = Math.round(seconds / 60);
  if (minutes < 60) return `${minutes} min ago`;
  const hours = Math.round(minutes / 60);
  if (hours < 48) return `${hours} h ago`;
  return `${Math.round(hours / 24)} d ago`;
}

// "06:00" on the Warsaw clock, the zone every report is written in.
export function warsawClock(date) {
  return new Intl.DateTimeFormat("en-GB", { timeZone: "Europe/Warsaw", hour: "2-digit", minute: "2-digit", hourCycle: "h23" }).format(date);
}

// The harness's own calendar day: Europe/Warsaw, the clock its reports use. A day is
// "YYYY-MM-DD", runs from local midnight to the next, and so is 23 or 25 hours long
// when the clocks change.
const DAY_ZONE = "Europe/Warsaw";
const DAY = /^(\d{4})-(\d{2})-(\d{2})$/;

export function isDay(value) {
  const match = DAY.exec(String(value ?? ""));
  if (!match) return false;
  const [year, month, day] = match.slice(1).map(Number);
  const date = new Date(Date.UTC(year, month - 1, day));
  return date.getUTCFullYear() === year && date.getUTCMonth() === month - 1 && date.getUTCDate() === day;
}

export function warsawDay(date) {
  const bag = partsInZone(date, DAY_ZONE);
  return `${bag.year}-${bag.month}-${bag.day}`;
}

export function shiftDay(day, days) {
  if (!isDay(day)) throw new Error(`"${day}" is not a day. A day is YYYY-MM-DD.`);
  const [year, month, d] = day.split("-").map(Number);
  return new Date(Date.UTC(year, month - 1, d + days)).toISOString().slice(0, 10);
}

// The instants a day starts and ends: [start, end).
export function dayBounds(day) {
  if (!isDay(day)) throw new Error(`"${day}" is not a day. A day is YYYY-MM-DD.`);
  const noon = (value) => new Date(`${value}T12:00:00.000Z`);
  return { start: zonedSlot(noon(day), "00:00", DAY_ZONE), end: zonedSlot(noon(shiftDay(day, 1)), "00:00", DAY_ZONE) };
}
