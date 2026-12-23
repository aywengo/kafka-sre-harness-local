import { randomBytes } from "node:crypto";
import { link, mkdir, open, readFile, stat, unlink, utimes, writeFile } from "node:fs/promises";
import { hostname } from "node:os";
import path from "node:path";

// One loop at a time. A "loop" here is anything that reads a cluster or
// reshapes the connection to one: tick, health, triage, the dashboard's
// Run-a-check, and connect. They share one lock file because they interfere:
// the operator's tunnel script tears down the existing tunnel, so a connect
// during a read would cut that read off.
//
// The lock is a file created with O_EXCL, holding who took it. A lock is
// stale, and gets taken over, when its process is gone or it is older than
// staleMs, so a crashed run cannot wedge every later one.

export class LoopBusyError extends Error {
  constructor(holder) {
    const who = holder?.owner ? `${holder.owner} (pid ${holder.pid})` : "another process";
    const since = holder?.at ? ` since ${holder.at}` : "";
    super(`Another loop is running: ${who}${since}.`);
    this.name = "LoopBusyError";
    this.holder = holder ?? null;
  }
}

const DEFAULT_STALE_MS = 30 * 60_000;

function processAlive(pid) {
  if (!Number.isInteger(pid) || pid <= 0) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    // EPERM means it exists but is not ours to signal: still alive.
    return error?.code === "EPERM";
  }
}

async function readHolder(file) {
  try {
    return JSON.parse(await readFile(file, "utf8"));
  } catch {
    return null;
  }
}

function isStale(holder, now, staleMs) {
  if (!holder) return true;
  if (!processAlive(holder.pid)) return true;
  const at = Date.parse(holder.at);
  return Number.isFinite(at) && now.getTime() - at > staleMs;
}

// Who holds the lock right now, or null when it is free or stale.
export async function readLoopLock(file, { now = new Date(), staleMs = DEFAULT_STALE_MS } = {}) {
  if (!file) return null;
  const holder = await readHolder(file);
  if (!holder || isStale(holder, now, staleMs)) return null;
  return { owner: holder.owner, pid: holder.pid, at: holder.at, environment: holder.environment ?? "" };
}

// environment says which one is being read, so the dashboard can show that row
// as running. Empty means "whatever is due" (tick) or not about one environment.
export async function acquireLoopLock(file, { owner, environment = "", now = new Date(), staleMs = DEFAULT_STALE_MS } = {}) {
  await mkdir(path.dirname(file), { recursive: true });
  const token = randomBytes(8).toString("hex");
  const body = JSON.stringify({ owner, environment, pid: process.pid, at: now.toISOString(), token });

  for (let attempt = 0; attempt < 2; attempt += 1) {
    try {
      const handle = await open(file, "wx");
      try {
        await handle.writeFile(body, "utf8");
      } finally {
        await handle.close();
      }
      return {
        // Only remove the file if it is still ours. After a stale takeover the
        // file belongs to someone else, and deleting it would free their lock.
        release: async () => {
          const current = await readHolder(file);
          if (current?.token === token) await unlink(file).catch(() => {});
        },
      };
    } catch (error) {
      if (error?.code !== "EEXIST") throw error;
      const holder = await readHolder(file);
      if (!isStale(holder, now, staleMs)) throw new LoopBusyError(holder);
      await unlink(file).catch(() => {});
    }
  }
  throw new LoopBusyError(await readHolder(file));
}

// Run fn while holding the loop lock. With no lock file configured it just
// runs fn, which is how the tests and one-off callers opt out.
export async function withLoopLock(file, owner, fn, options = {}) {
  if (!file) return fn();
  const lock = await acquireLoopLock(file, { owner, ...options });
  try {
    return await fn();
  } finally {
    await lock.release();
  }
}

// A second, separate lock: a short one that guards a state file two processes
// write, such as .state/webhooks.json. It is never the loop lock, and nothing
// here takes the loop lock, so the two cannot wait on each other.
//
// - The lock file appears with its content already in it (a hard link to a
//   finished temporary file), so a reader never sees an empty holder.
// - The holder touches the file every second. A waiter takes the lock over when
//   the holder's process is gone, or when the file has not been touched for
//   staleMs of the waiter's own waiting. Time the machine spent asleep does not
//   count, so a laptop that wakes does not rob a live holder.
// - Release removes the file only when the token in it is still ours.

export class FileLockTimeoutError extends Error {
  constructor() {
    super("The state file is locked by another process.");
    this.name = "FileLockTimeoutError";
  }
}

const HEARTBEAT_MS = 1_000;
const MAX_WAIT_STEP_MS = 250;

async function touchedAt(file) {
  try {
    return (await stat(file)).mtimeMs;
  } catch {
    return null;
  }
}

async function createLinked(file, body, token) {
  const temp = `${file}.${process.pid}.${token}.tmp`;
  await writeFile(temp, body, { encoding: "utf8", flag: "wx", mode: 0o600 });
  try {
    await link(temp, file);
    return true;
  } catch (error) {
    if (error?.code === "EEXIST") return false;
    throw error;
  } finally {
    await unlink(temp).catch(() => {});
  }
}

// Remove a dead holder's file. Only one waiter does it at a time, and only when
// the file still holds the token that was judged dead: without that, a slow
// waiter could remove the lock a faster one has just taken.
async function removeStale(file, seenToken) {
  const guard = `${file}.takeover`;
  const token = randomBytes(8).toString("hex");
  if (!await createLinked(guard, JSON.stringify({ pid: process.pid, token }), token)) {
    const at = await touchedAt(guard);
    if (at !== null && Date.now() - at > 10_000) await unlink(guard).catch(() => {});
    return;
  }
  try {
    const holder = await readHolder(file);
    if ((holder?.token ?? "") === seenToken) await unlink(file).catch(() => {});
  } finally {
    await unlink(guard).catch(() => {});
  }
}

export async function acquireFileLock(file, { timeoutMs = 20_000, staleMs = 10_000 } = {}) {
  await mkdir(path.dirname(file), { recursive: true });
  const token = randomBytes(8).toString("hex");
  const body = JSON.stringify({ pid: process.pid, host: hostname(), token, at: new Date().toISOString() });
  let waited = 0;
  let quiet = 0;
  let seen = "";
  let step = 10;
  for (;;) {
    if (await createLinked(file, body, token)) break;
    const holder = await readHolder(file);
    const touched = await touchedAt(file);
    // It was released between the two calls: try again at once.
    if (touched === null) continue;
    const mark = `${holder?.token ?? ""}:${touched}`;
    if (mark !== seen) {
      seen = mark;
      quiet = 0;
    }
    // A process id means nothing on another host, so there only the touch counts.
    const gone = holder?.host === hostname() && !processAlive(holder.pid);
    if (gone || quiet >= staleMs) {
      await removeStale(file, holder?.token ?? "");
      quiet = 0;
    }
    if (waited >= timeoutMs) throw new FileLockTimeoutError();
    const pause = Math.ceil(step * (0.5 + Math.random() / 2));
    await new Promise((resolve) => setTimeout(resolve, pause));
    waited += pause;
    quiet += pause;
    step = Math.min(step * 2, MAX_WAIT_STEP_MS);
  }
  const heartbeat = setInterval(() => {
    const now = new Date();
    utimes(file, now, now).catch(() => {});
  }, HEARTBEAT_MS);
  heartbeat.unref();
  const held = async () => (await readHolder(file))?.token === token;
  return {
    held,
    release: async () => {
      clearInterval(heartbeat);
      if (await held()) await unlink(file).catch(() => {});
    },
  };
}

// Run fn while holding the lock. fn gets the lock, so it can check that it
// still holds it before it replaces a file.
export async function withStateLock(file, fn, options = {}) {
  const lock = await acquireFileLock(file, options);
  try {
    return await fn(lock);
  } finally {
    await lock.release();
  }
}
