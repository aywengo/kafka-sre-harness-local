import { randomBytes } from "node:crypto";
import { mkdir, open, readFile, unlink } from "node:fs/promises";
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
