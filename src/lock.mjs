import { execFile } from "node:child_process";
import { createHash, randomBytes } from "node:crypto";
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
// - A holder that is alive on this machine keeps the lock however long it is
//   silent. It may be stopped, or asleep between its last check and its rename,
//   and no check of its own can close that window. A waiter gives up after
//   timeoutMs and has written nothing.
// - A holder whose process is gone is replaced at once. So is one whose process id
//   belongs to another process now, which the start time in the file tells. When
//   the process id says nothing (another host, a record that was cut off), the file
//   has to stay untouched for staleMs of the waiter's own waiting. A holder
//   touches it every second.
// - Only one waiter removes a dead holder's file. See removeDead.
// - A file that holds something else is never removed. See lockRecord.
// - A holder that finds another token in the file has lost the lock: it stops
//   touching the file, and `lost` fires.
// - Release removes the file only when the token in it is still ours.

export class FileLockTimeoutError extends Error {
  constructor(pid) {
    super(`The state file is locked by another process${Number.isInteger(pid) ? ` (pid ${pid})` : ""}.`);
    this.name = "FileLockTimeoutError";
    this.pid = pid;
  }
}

// The name of a lock file is taken by a file that is not a lock.
export class NotALockError extends Error {
  constructor(file) {
    super(`The file ${file} is where a lock belongs, but it is not a lock. It was left as it is. Move it, or give it another name.`);
    this.name = "NotALockError";
  }
}

const HEARTBEAT_MS = 1_000;
const MAX_WAIT_STEP_MS = 250;
// How often a waiter looks again at whether the holder still runs.
const ALIVE_AGAIN_MS = 5_000;

// When a process started, as text that only has to be equal for the same process
// and different for a later one with the same id. "" when the system does not say.
async function startOf(pid) {
  try {
    if (process.platform === "linux") {
      // The name in the second field may hold spaces and brackets.
      const line = await readFile(`/proc/${pid}/stat`, "utf8");
      return line.slice(line.lastIndexOf(")") + 2).split(" ")[19] ?? "";
    }
    if (process.platform === "win32") return "";
    return await new Promise((resolve) => {
      execFile("/bin/ps", ["-o", "lstart=", "-p", String(pid)], { env: { LC_ALL: "C", TZ: "UTC" }, timeout: 2_000 }, (error, stdout) => resolve(error ? "" : stdout.trim()));
    });
  } catch {
    return "";
  }
}

let ownStart;

// Whether the process that wrote this holder runs on this machine. Without both
// start times a live process id counts as that process.
async function holderRuns(found) {
  if (!processAlive(found.pid)) return false;
  if (!found.started) return true;
  const started = await startOf(found.pid);
  return started === "" || started === found.started;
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

// What a lock file says, or null when a process died while it wrote one: the file is
// empty, or a record that was cut off. Anything else can be somebody's data, such as a
// state file whose path looks like the name of a lock, and nobody may remove it.
const RECORD = { pid: 0, host: "", started: "", token: "", at: "" };
function lockRecord(file, text) {
  try {
    const value = JSON.parse(text);
    if (Number.isInteger(value?.pid) && typeof value.host === "string" && value.token
      && Object.keys(value).every((name) => Object.hasOwn(RECORD, name) && typeof value[name] === typeof RECORD[name])) return value;
  } catch {
    // A cut-off record is the start of a whole one, once its values are left out.
    const start = text.replace(/\0+$/, "").replace(/^\{"pid":\d+/, '{"pid":0').replace(/("(?:host|started|token|at)":")[^"\n]+/g, "$1");
    if (start.trim() === "" || JSON.stringify(RECORD).startsWith(start)) return null;
  }
  throw new NotALockError(file);
}

// Who holds a lock file, or null when there is none. The key names this one
// holding: a token is never used twice, and a file without one goes by its inode.
async function inspect(file) {
  let info;
  let text;
  try {
    info = await stat(file);
    text = await readFile(file, "utf8");
  } catch (error) {
    if (error?.code === "ENOENT") return null;
    if (error?.code === "EISDIR") throw new NotALockError(file);
    // It can be the lock of another user, or data. Nobody removes it.
    return { key: "", touched: 0, unreadable: true };
  }
  const holder = lockRecord(file, text);
  const token = holder?.token ?? "";
  return { pid: holder?.pid, host: holder?.host, started: holder?.started, touched: info.mtimeMs, key: token || `${info.ino}:${info.mtimeMs}` };
}

// A laptop's host name changes with its network, so a live process id counts
// whatever host the file names.
function isDead(found, runs, isQuiet) {
  return !runs && !found.unreadable && (found.host === hostname() || isQuiet);
}

// Remove a dead holder's file. Whoever creates the claim file, which is named
// after the dead holder, is the only one allowed to. A claimant that died too is
// replaced the same way: by a claim named after it. The lock file can never hold
// the dead key again, so a waiter that is late finds another key and removes
// nothing.
async function removeDead(file, dead, body, token, staleMs) {
  const claims = [];
  let { key } = dead;
  while (claims.length < 8) {
    const claim = `${file}.takeover-${createHash("sha256").update(key).digest("hex").slice(0, 16)}`;
    claims.push(claim);
    if (await createLinked(claim, body, token)) {
      if ((await inspect(file))?.key === dead.key) await unlink(file).catch(() => {});
      for (const name of claims) await unlink(name).catch(() => {});
      return;
    }
    const claimant = await inspect(claim);
    if (!claimant || !isDead(claimant, await holderRuns(claimant), Date.now() - claimant.touched > staleMs)) return;
    key = claimant.key;
  }
}

export async function acquireFileLock(file, { timeoutMs = 20_000, staleMs = 10_000 } = {}) {
  await mkdir(path.dirname(file), { recursive: true });
  const token = randomBytes(8).toString("hex");
  ownStart ??= startOf(process.pid);
  const body = JSON.stringify({ pid: process.pid, host: hostname(), started: await ownStart, token, at: new Date().toISOString() });
  let waited = 0;
  let quiet = 0;
  let seen = "";
  let step = 10;
  let judged = { key: "", at: 0, runs: true };
  for (;;) {
    if (await createLinked(file, body, token)) break;
    const found = await inspect(file);
    if (found) {
      const mark = `${found.key}:${found.touched}`;
      if (mark !== seen) {
        seen = mark;
        quiet = 0;
      }
      if (judged.key !== found.key || waited - judged.at >= ALIVE_AGAIN_MS || !processAlive(found.pid)) {
        judged = { key: found.key, at: waited, runs: await holderRuns(found) };
      }
      if (isDead(found, judged.runs, quiet >= staleMs)) await removeDead(file, found, body, token, staleMs);
    }
    if (waited >= timeoutMs) throw new FileLockTimeoutError(found?.pid);
    const pause = Math.ceil(step * (0.5 + Math.random() / 2));
    await new Promise((resolve) => setTimeout(resolve, pause));
    waited += pause;
    quiet += pause;
    step = Math.min(step * 2, MAX_WAIT_STEP_MS);
  }
  const lost = new AbortController();
  const held = async () => {
    if (lost.signal.aborted) return false;
    let current;
    try {
      current = JSON.parse(await readFile(file, "utf8"));
    } catch (error) {
      // A read that failed for another reason says nothing about the owner, so
      // the answer is no and the next check may still say yes.
      if (error?.code !== "ENOENT" && !(error instanceof SyntaxError)) return false;
    }
    if (current?.token === token) return true;
    clearInterval(heartbeat);
    lost.abort();
    return false;
  };
  const heartbeat = setInterval(async () => {
    if (!await held()) return;
    const now = new Date();
    await utimes(file, now, now).catch(() => {});
  }, HEARTBEAT_MS);
  heartbeat.unref();
  return {
    held,
    lost: lost.signal,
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
