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
