import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtemp, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { acquireLoopLock, LoopBusyError, readLoopLock, withLoopLock } from "../src/lock.mjs";

async function lockFile() {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-lock-"));
  return path.join(dir, "state", "loop.lock");
}

// A pid that is certainly gone: a child that already exited.
function deadPid() {
  return spawnSync(process.execPath, ["-e", ""]).pid;
}

test("a second loop is refused while the first holds the lock, and allowed after it ends", async () => {
  const file = await lockFile();
  const first = await acquireLoopLock(file, { owner: "tick" });
  await assert.rejects(
    () => acquireLoopLock(file, { owner: "dashboard check" }),
    (error) => error instanceof LoopBusyError && /tick/.test(error.message) && error.holder.pid === process.pid,
  );
  await first.release();
  const second = await acquireLoopLock(file, { owner: "dashboard check" });
  await second.release();
});

test("a lock whose process is gone is taken over", async () => {
  const file = await lockFile();
  const first = await acquireLoopLock(file, { owner: "tick" });
  const held = JSON.parse(await readFile(file, "utf8"));
  await writeFile(file, JSON.stringify({ ...held, pid: deadPid() }), "utf8");
  const second = await acquireLoopLock(file, { owner: "health" });
  const now = JSON.parse(await readFile(file, "utf8"));
  assert.equal(now.owner, "health");
  assert.equal(now.pid, process.pid);
  await second.release();
  await first.release();
});

test("a lock older than staleMs is taken over even if its process is alive", async () => {
  const file = await lockFile();
  await acquireLoopLock(file, { owner: "tick", now: new Date("2026-11-24T00:00:00Z") });
  await assert.rejects(
    () => acquireLoopLock(file, { owner: "health", now: new Date("2026-11-24T00:10:00Z"), staleMs: 30 * 60_000 }),
    LoopBusyError,
  );
  const taken = await acquireLoopLock(file, { owner: "health", now: new Date("2026-11-24T01:00:00Z"), staleMs: 30 * 60_000 });
  await taken.release();
});

test("releasing a lock that was taken over does not free the new holder's lock", async () => {
  const file = await lockFile();
  const first = await acquireLoopLock(file, { owner: "tick" });
  const held = JSON.parse(await readFile(file, "utf8"));
  await writeFile(file, JSON.stringify({ ...held, pid: deadPid() }), "utf8");
  const second = await acquireLoopLock(file, { owner: "health" });
  await first.release();
  await assert.rejects(() => acquireLoopLock(file, { owner: "third" }), LoopBusyError);
  await second.release();
});

test("readLoopLock reports a live holder and ignores a free or stale lock", async () => {
  const file = await lockFile();
  assert.equal(await readLoopLock(file), null);
  const lock = await acquireLoopLock(file, { owner: "tick" });
  const holder = await readLoopLock(file);
  assert.equal(holder.owner, "tick");
  assert.equal(holder.pid, process.pid);
  await lock.release();
  assert.equal(await readLoopLock(file), null);
  assert.equal(await readLoopLock(""), null);
});

test("withLoopLock releases on a throw, and with no file it just runs", async () => {
  const file = await lockFile();
  await assert.rejects(() => withLoopLock(file, "tick", async () => { throw new Error("boom"); }), /boom/);
  const again = await acquireLoopLock(file, { owner: "next" });
  await again.release();
  assert.equal(await withLoopLock("", "tick", async () => "ran"), "ran");
});
