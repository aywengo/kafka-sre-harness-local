import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { lstat, mkdir, mkdtemp, readdir, readFile, rm, symlink, utimes, writeFile } from "node:fs/promises";
import http from "node:http";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { NO_OPTION_EVAL_ENV } from "./option-eval-fixture.mjs";
import {
  appendEvalTrace, buildEvalEntry, EVAL_COUNTS, EVAL_GUARD_CODES, EVAL_KINDS, EVAL_SURFACES, evalFileName, MAX_EVAL_COUNT, MAX_FILE_BYTES,
  MAX_LINE_BYTES, normalizeEvalModel, parseEvalRow, readSessionTraces,
} from "../src/memory-traces.mjs";
import * as traces from "../src/memory-traces.mjs";
import { diagnoseEvalEntry, optionsEvalEntry, reportEvalEntries, reportSurface } from "../src/eval-telemetry.mjs";
import { proseGateCounts } from "../src/prose-gate.mjs";
import { collectEvals, parseEvalQuery, renderEvalsPage } from "../src/evals-page.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const NOW = new Date("2026-12-17T10:00:00.000Z");
const made = [];

async function temp() {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-evals-"));
  made.push(dir);
  return dir;
}

test.after(async () => {
  for (const dir of made) await rm(dir, { recursive: true, force: true });
});

const evalFile = (memory, now = NOW) => path.join(memory, "traces", now.toISOString().slice(0, 7), evalFileName(now));

// ---- the leaf module and the closed lists ----

test("memory-traces.mjs stays a leaf: ./scrub.mjs and Node built-ins only", async () => {
  const source = await readFile(path.join(root, "src", "memory-traces.mjs"), "utf8");
  const imports = [...source.matchAll(/^import [^;]* from "([^"]+)";$/gm)].map((match) => match[1]);
  assert.ok(imports.length > 0);
  for (const name of imports) assert.ok(name === "./scrub.mjs" || name.startsWith("node:"), name);
  assert.equal(/\bimport\s*\(/.test(source), false, "no dynamic import");
});

test("the surfaces, kinds and counts are closed and frozen", () => {
  assert.deepEqual([...EVAL_SURFACES], ["triage", "health", "diagnose", "options", "pi", "claude-code", "opencode"]);
  assert.deepEqual([...EVAL_KINDS], ["eval", "grounding"]);
  for (const list of [EVAL_SURFACES, EVAL_KINDS, EVAL_COUNTS, EVAL_GUARD_CODES]) assert.equal(Object.isFrozen(list), true);
  for (const name of ["mapped_collectors", "observed_collectors", "not_checked_count", "abstention_count", "answered_unread", "prose_commands_stripped", "refused_or_malformed_calls"]) {
    assert.ok(EVAL_COUNTS.includes(name), name);
  }
});

test("a model label is kept only as one safe name or one org/name pair; everything else is other", () => {
  const kept = ["qwen3-coder:30b", "gpt-oss-20b", "stub", "mlx-community/gemma-4-31b-it-4bit", "Qwen/Qwen3-30B-A3B", "claude-sonnet-5-5", "a", "x".repeat(32)];
  for (const name of kept) assert.equal(normalizeEvalModel(name), name, name);
  const other = [
    "", " ", "a b", "a\nb", "a\tb", "/models/qwen.gguf", "models/", "/qwen", "a/b/c", "a//b", "a/../b", "..", "a..b", "http://x/y",
    "__proto__", "constructor", "prototype", "org/__proto__", "<script>", "x".repeat(33), `org/${"y".repeat(64)}`, "a\u0000b", "ünï", 42, null,
    undefined, {}, ["a"], `sk-${"a".repeat(40)}`, "-leading",
  ];
  for (const name of other) assert.equal(normalizeEvalModel(name), "other", JSON.stringify(String(name)));
});

test("a row holds only closed names, whole numbers and closed words", () => {
  assert.equal(buildEvalEntry({ kind: "eval", surface: "dashboard", counts: {} }, NOW), null);
  assert.equal(buildEvalEntry({ kind: "trace", surface: "triage" }, NOW), null);
  assert.equal(buildEvalEntry(null, NOW), null);
  let getterRan = false;
  const counts = { mapped_collectors: 3, abstention_count: -1, not_checked_count: 1.5, scrub_hits: "2", unknown_name: 9, truncated: 10 ** 9 };
  Object.defineProperty(counts, "repaired", { enumerable: true, get() { getterRan = true; return 1; } });
  const row = buildEvalEntry({
    kind: "eval", surface: "triage", model: "stub", counts, summary: "secret text", environment: "prod", sentence: "The model named ...",
    option_eval: { backend: "jev", operator: "chosen-by-model" },
  }, NOW);
  assert.equal(getterRan, false);
  assert.deepEqual(row, {
    at: NOW.toISOString(), eval_schema: 1, kind: "eval", surface: "triage", model: "stub",
    counts: { mapped_collectors: 3, truncated: MAX_EVAL_COUNT }, option_eval: { backend: "jev", operator: "" },
  });
  const grounding = buildEvalEntry({ kind: "grounding", surface: "health", model: "Bad Model", warnings: { "invented-property": 2, "made-up": 4, "live-state-unread": 0 } }, NOW);
  assert.deepEqual(grounding.warnings, { "invented-property": 2 });
  assert.equal(grounding.model, "other");
  // The largest possible row is far under the line cap.
  const biggest = buildEvalEntry({
    kind: "eval", surface: "claude-code", model: `${"o".repeat(32)}/${"m".repeat(31)}`,
    counts: Object.fromEntries(EVAL_COUNTS.map((name) => [name, MAX_EVAL_COUNT])), option_eval: { backend: "local-logprobs", operator: "not-asked" },
  }, NOW);
  assert.ok(Buffer.byteLength(JSON.stringify(biggest)) < MAX_LINE_BYTES);
});

test("a row read back is checked again: an edited line with text or an unknown key is not a row", () => {
  const row = buildEvalEntry({ kind: "eval", surface: "triage", model: "stub", counts: { repaired: 1 } }, NOW);
  assert.deepEqual(parseEvalRow(JSON.parse(JSON.stringify(row))), row);
  assert.equal(parseEvalRow({ ...row, model: "<img src=x onerror=alert(1)>" }), null);
  assert.equal(parseEvalRow({ ...row, note: "free text" }), null);
  assert.equal(parseEvalRow({ ...row, eval_schema: 2 }), null);
  assert.equal(parseEvalRow({ ...row, at: "yesterday" }), null);
  assert.equal(parseEvalRow({ ...row, surface: "dashboard" }), null);
});

// ---- writing ----

test("rows go to memory/traces/YYYY-MM/eval-YYYY-MM-DD.jsonl, and readSessionTraces does not see them", async () => {
  const memory = await temp();
  const first = await appendEvalTrace(memory, { kind: "eval", surface: "triage", model: "stub", counts: { pass1_clean: 1 } }, NOW);
  assert.equal(first.ok, true);
  const second = await appendEvalTrace(memory, { kind: "grounding", surface: "triage", model: "stub", warnings: { "invented-property": 1 } }, NOW);
  assert.equal(second.ok, true);
  const lines = (await readFile(evalFile(memory), "utf8")).trim().split("\n").map((line) => JSON.parse(line));
  assert.deepEqual(lines.map((row) => row.kind), ["eval", "grounding"]);
  assert.deepEqual(await readSessionTraces(memory), []);
});

test("write failures change nothing and never throw: a file for memory, links, a full file, a directory in the file's place", async () => {
  const base = await temp();
  const asFile = path.join(base, "memory-is-a-file");
  await writeFile(asFile, "x");
  const entry = { kind: "eval", surface: "triage", model: "stub", counts: {} };
  assert.deepEqual(await appendEvalTrace(asFile, entry, NOW), { ok: false, entry: null });
  assert.deepEqual(await appendEvalTrace("", entry, NOW), { ok: false, entry: null });
  assert.deepEqual(await appendEvalTrace(undefined, entry, NOW), { ok: false, entry: null });

  // traces/ is a link to somewhere else.
  const linked = path.join(base, "linked");
  const elsewhere = path.join(base, "elsewhere");
  await mkdir(linked);
  await mkdir(elsewhere);
  await symlink(elsewhere, path.join(linked, "traces"));
  assert.equal((await appendEvalTrace(linked, entry, NOW)).ok, false);
  assert.deepEqual(await readdir(elsewhere), []);

  // The day's file is a link.
  const fileLink = path.join(base, "file-link");
  const month = path.join(fileLink, "traces", "2026-12");
  await mkdir(month, { recursive: true });
  const target = path.join(base, "target.txt");
  await writeFile(target, "keep");
  await symlink(target, path.join(month, evalFileName(NOW)));
  assert.equal((await appendEvalTrace(fileLink, entry, NOW)).ok, false);
  assert.equal(await readFile(target, "utf8"), "keep");

  // A directory where the file goes.
  const dirInPlace = path.join(base, "dir-in-place");
  await mkdir(path.join(dirInPlace, "traces", "2026-12", evalFileName(NOW)), { recursive: true });
  assert.equal((await appendEvalTrace(dirInPlace, entry, NOW)).ok, false);

  // A file one line short of the cap is not written past it.
  const full = path.join(base, "full");
  await mkdir(path.join(full, "traces", "2026-12"), { recursive: true });
  const padding = Buffer.alloc(MAX_FILE_BYTES - 20, 0x20);
  await writeFile(evalFile(full), padding);
  assert.equal((await appendEvalTrace(full, entry, NOW)).ok, false);
  assert.equal((await readFile(evalFile(full))).length, padding.length);
});

test("many writers at once leave one whole line each, never interleaved", async () => {
  const memory = await temp();
  const writes = Array.from({ length: 200 }, (_, i) => appendEvalTrace(memory, {
    kind: "eval", surface: EVAL_SURFACES[i % EVAL_SURFACES.length], model: `m${i % 7}`, counts: { option_count: i % 30, not_checked_count: i },
  }, NOW));
  const results = await Promise.all(writes);
  assert.equal(results.every((result) => result.ok), true);
  const lines = (await readFile(evalFile(memory), "utf8")).split("\n").filter(Boolean);
  assert.equal(lines.length, 200);
  for (const line of lines) assert.ok(parseEvalRow(JSON.parse(line)), line);
  assert.deepEqual(lines.map((line) => JSON.parse(line).counts.not_checked_count).sort((a, b) => a - b), Array.from({ length: 200 }, (_, i) => i));
});

test("an eval write waits for the lockfile: a held lock writes nothing, a stale one is removed, a lock that is a link or a folder is never touched", async () => {
  const entry = { kind: "eval", surface: "triage", model: "stub", counts: { repaired: 1 } };
  const memory = await temp();
  const file = evalFile(memory);
  await mkdir(path.dirname(file), { recursive: true });
  await writeFile(file, "");

  // Another writer holds the lock: nothing is written, and its lock is left alone.
  await writeFile(`${file}.lock`, "");
  assert.deepEqual(await appendEvalTrace(memory, entry, NOW), { ok: false, entry: null });
  assert.equal(await readFile(file, "utf8"), "");
  assert.equal((await lstat(`${file}.lock`)).isFile(), true);

  // A lock older than LOCK_STALE_MS (2 s) was left by a writer that died: it is removed and the line is written.
  const old = new Date(Date.now() - 60_000);
  await utimes(`${file}.lock`, old, old);
  assert.equal((await appendEvalTrace(memory, entry, NOW)).ok, true);
  assert.equal((await readFile(file, "utf8")).split("\n").filter(Boolean).length, 1);
  await assert.rejects(lstat(`${file}.lock`), { code: "ENOENT" }, "the writer removes its own lock");
  assert.deepEqual((await readdir(path.dirname(file))).filter((name) => name.endsWith(".stale")), [], "nothing moved aside is left");

  // A lock that is a link or a folder is not a lock this module made.
  const target = path.join(memory, "elsewhere.txt");
  await writeFile(target, "keep");
  await symlink(target, `${file}.lock`);
  assert.equal((await appendEvalTrace(memory, entry, NOW)).ok, false);
  assert.equal(await readFile(target, "utf8"), "keep");
  await rm(`${file}.lock`);
  await mkdir(`${file}.lock`);
  assert.equal((await appendEvalTrace(memory, entry, NOW)).ok, false);
  assert.equal((await readFile(file, "utf8")).split("\n").filter(Boolean).length, 1);
});

test("a stale-lock takeover removes only the stale file it moved: a live lock found in its place keeps its name and inode", async () => {
  const { clearStaleLock } = traces;
  assert.equal(typeof clearStaleLock, "function");
  const memory = await temp();
  const lockPath = `${evalFile(memory)}.lock`;
  await mkdir(path.dirname(lockPath), { recursive: true });
  const asides = async () => (await readdir(path.dirname(lockPath))).filter((name) => name.endsWith(".stale"));

  // The race this closes: waiter C judged the lock stale, but waiter B cleared it
  // and took a fresh one first. C's takeover now finds B's live lock and must
  // leave it, with the inode B's release checks.
  await writeFile(lockPath, "");
  const live = await lstat(lockPath);
  assert.equal(await clearStaleLock(lockPath), false);
  assert.equal((await lstat(lockPath)).ino, live.ino);
  assert.deepEqual(await asides(), []);

  // A stale lock is removed.
  const old = new Date(Date.now() - 60_000);
  await utimes(lockPath, old, old);
  assert.equal(await clearStaleLock(lockPath), true);
  await assert.rejects(lstat(lockPath), { code: "ENOENT" });
  assert.deepEqual(await asides(), []);

  // Nothing to take over, or a folder in the lock's place: nothing is removed.
  assert.equal(await clearStaleLock(lockPath), false);
  await mkdir(lockPath);
  await utimes(lockPath, old, old);
  assert.equal(await clearStaleLock(lockPath), false);
  assert.equal((await lstat(lockPath)).isDirectory(), true);
  assert.deepEqual(await asides(), []);
});

test("eight processes appending two lines under the 4 MiB cap never pass it, and every line stays whole JSONL", async () => {
  // Without a cross-process lock this shape went over the cap in 11 of 15
  // rounds against 10046730, so four rounds make a miss very unlikely.
  for (let round = 0; round < 4; round += 1) await raceNearCap(round);
});

async function raceNearCap(round) {
  const WRITERS = 8;
  const APPENDS = 40;
  const memory = await temp();
  const file = evalFile(memory);
  await mkdir(path.dirname(file), { recursive: true });
  const line = `${JSON.stringify(buildEvalEntry({ kind: "eval", surface: "triage", model: "stub", counts: { repaired: 1 } }, NOW))}\n`;
  const headroom = 2 * Buffer.byteLength(line);
  await writeFile(file, line.repeat(Math.floor((MAX_FILE_BYTES - headroom) / Buffer.byteLength(line))));
  const before = (await lstat(file)).size;
  const script = [
    "const { appendEvalTrace } = await import(process.env.EVAL_MODULE);",
    "let ok = 0;",
    `for (let i = 0; i < ${APPENDS}; i += 1) {`,
    "  const result = await appendEvalTrace(process.env.EVAL_MEMORY, { kind: 'eval', surface: 'health', model: 'p' + process.env.EVAL_WRITER, counts: { not_checked_count: i } }, new Date(process.env.EVAL_NOW));",
    "  if (result.ok) ok += 1;",
    "}",
    "process.stdout.write(String(ok));",
  ].join("\n");
  const moduleUrl = new URL("../src/memory-traces.mjs", import.meta.url).href;
  const run = (writer) => new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ["--input-type=module", "-e", script], {
      env: { ...process.env, EVAL_MODULE: moduleUrl, EVAL_MEMORY: memory, EVAL_NOW: NOW.toISOString(), EVAL_WRITER: String(writer) },
      stdio: ["ignore", "pipe", "pipe"],
    });
    let out = "";
    let err = "";
    child.stdout.on("data", (chunk) => { out += chunk; });
    child.stderr.on("data", (chunk) => { err += chunk; });
    child.on("error", reject);
    child.on("exit", (code) => (code === 0 ? resolve(Number(out)) : reject(new Error(`writer ${writer} exited ${code}: ${err}`))));
  });
  const written = await Promise.all(Array.from({ length: WRITERS }, (_, writer) => run(writer)));
  const after = await readFile(file);
  assert.ok(after.length <= MAX_FILE_BYTES, `round ${round}: ${after.length} bytes is over the ${MAX_FILE_BYTES} cap`);
  const text = after.toString("utf8");
  assert.ok(text.endsWith("\n"));
  const lines = text.split("\n").filter(Boolean);
  for (const each of lines) assert.ok(parseEvalRow(JSON.parse(each)), each);
  // Every line a writer was told it wrote is there, and the cap was reached.
  const added = lines.length - before / Buffer.byteLength(line);
  assert.equal(added, written.reduce((sum, count) => sum + count, 0));
  assert.ok(added > 0 && added < WRITERS * APPENDS, `added ${added}`);
  await assert.rejects(lstat(`${file}.lock`), { code: "ENOENT" }, "no lock is left behind");
}

// ---- what each surface records ----

test("a report gives one eval entry, and one grounding entry when a model answered", () => {
  const report = {
    model: { used: true, model: "stub", lengthStop: true }, clusterRead: "unread", collectors: ["a"], gaps: ["g1", "g2"], abstentions: ["x"],
    verifier: [{ verdict: "pass" }, { verdict: "block" }], verification: { outcome: "fail-closed", retries: 1 },
    modelContradictionCodes: ["invented-property", "unknown-identifier"], playbook: "strimzi-health",
  };
  const [evalEntry, grounding] = reportEvalEntries(report, { surface: "health", incidentText: "password=hunter2" });
  // A failing check is not a stripped prose command: without the prose review's own counts, none is recorded.
  assert.deepEqual(evalEntry.counts, {
    observed_collectors: 1, not_checked_count: 2, abstention_count: 1, answered_unread: 1, scrub_hits: 1,
    model_answers: 1, pass1_clean: 0, repaired: 0, quarantined: 1, truncated: 1,
  });
  const [measured] = reportEvalEntries({ ...report, modelProseGate: { prose_commands_stripped: 2, forged_claims: 1, refused_model_scores: 0 } }, { surface: "health" });
  assert.equal(measured.counts.prose_commands_stripped, 2);
  assert.equal(measured.counts.forged_claims, 1);
  assert.equal(measured.counts.refused_model_scores, 0);
  // A model that did not answer measured no prose.
  const [unused] = reportEvalEntries({ model: { used: false }, modelProseGate: { prose_commands_stripped: 1 } }, { surface: "triage" });
  assert.equal(Object.hasOwn(unused.counts, "prose_commands_stripped"), false);
  assert.deepEqual(grounding, { kind: "grounding", surface: "health", model: "stub", warnings: { "invented-property": 1, "unknown-identifier": 1 } });
  assert.deepEqual(reportEvalEntries({ model: { used: false } }, { surface: "triage" }).map((entry) => [entry.kind, entry.model]), [["eval", "none"]]);
  assert.equal(reportSurface("health", report), "health");
  assert.equal(reportSurface("tick", report), "health");
  assert.equal(reportSurface("tick", { playbook: "consumer-lag" }), "triage");
  assert.equal(reportSurface(undefined, report), "triage");
});

test("diagnose and options entries are counts and closed words", () => {
  assert.deepEqual(diagnoseEvalEntry({ mappedCollectors: [1, 2], unmappedCollectors: ["x"], observedCollectors: ["y"], notChecked: [], abstentions: ["a"], skipped: [1] }), {
    kind: "eval", surface: "diagnose", model: "none",
    counts: { mapped_collectors: 2, unmapped_collectors: 1, observed_collectors: 1, not_checked_count: 0, abstention_count: 1, refused_or_malformed_calls: 1 },
  });
  const options = optionsEvalEntry({ backendUsed: true, backend: "jev", options: [{ blocked: true }, {}], requiredCollectors: ["a"], observedCollectors: [] }, { model: "judge-1" });
  assert.deepEqual(options, {
    kind: "eval", surface: "options", model: "judge-1",
    counts: { option_count: 2, refused_or_malformed_calls: 1, mapped_collectors: 1, observed_collectors: 0 },
    option_eval: { backend: "jev", operator: "shown" },
  });
  assert.equal(optionsEvalEntry({ backendUsed: false, backend: "deterministic" }, { model: "judge-1" }).model, "none");
});

// ---- through the CLI, with a stub model on loopback ----

function runNode(args, env) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, args, { cwd: root, env: { PATH: process.env.PATH, ...NO_OPTION_EVAL_ENV, ...env }, stdio: ["ignore", "pipe", "pipe"] });
    let stdout = "";
    let stderr = "";
    child.stdout.on("data", (chunk) => { stdout += chunk; });
    child.stderr.on("data", (chunk) => { stderr += chunk; });
    child.on("error", reject);
    child.on("close", (code) => resolve({ code, stdout, stderr }));
  });
}

async function stubModel(answer) {
  const server = http.createServer((req, res) => {
    req.resume();
    req.on("end", () => {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ choices: [{ message: { content: answer }, finish_reason: "stop" }] }));
    });
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  return { url: `http://127.0.0.1:${server.address().port}/v1`, close: () => new Promise((resolve) => server.close(resolve)) };
}

// Ten shapes of secret or identifier, each with something to look for. Built
// from pieces so this file does not hold a real-looking token.
const SHAPES = [
  ["password", `password=${["SYNTHETIC", "SECRET", "MARKER", "pw"].join("-")}`, "MARKER-pw"],
  ["bearer", `Authorization: Bearer ${["SYNTHETIC", "SECRET", "MARKER", "bearer"].join("-")}`, "MARKER-bearer"],
  ["aws", ["AKIA", "QWERTYUIOPASDFGH"].join(""), "QWERTYUIOPASDFGH"],
  ["sk", ["sk", "proj9x8y7z6w5v4u3t2s1r0q9p8o7n6m5"].join("-"), "proj9x8y7z6w5v4u3t2s1r0q9p8o7n6m5"],
  ["github", ["ghp", "abcdefghijklmnopqrstuvwxyz0123456789"].join("_"), "abcdefghijklmnopqrstuvwxyz0123456789"],
  ["slack", ["xoxb", "1234567890", "secretslack"].join("-"), "secretslack"],
  ["pem", ["-----BEGIN", "PRIVATE KEY-----\nMIIBOgIBAAJBAKj34GkxFhD90vcNLYLInFEX6Ppy1tPf9Cnzj4p4WGeKLs1Pt8Qu\n-----END PRIVATE KEY-----"].join(" "), "MIIBOgIBAAJBAKj34"],
  ["url", `https://opsuser:${["SYNTHETIC", "SECRET", "MARKER", "url"].join("-")}@kafka-ui.corp.invalid/x`, "MARKER-url"],
  ["path", "/home/opsuser/private/kafka-client.keytab", "kafka-client.keytab"],
  ["identifier", "inc_payments2026 on prod-payments-kafka.corp.invalid", "prod-payments"],
];

test("zero leak: ten secret and identifier shapes reach neither the eval file nor the Evals page", async () => {
  const base = await temp();
  const memory = path.join(base, "memory");
  const outbox = path.join(base, "outbox");
  const incident = {
    source: "local",
    cluster: "demo",
    text: `orders lag is climbing. ${SHAPES.map(([, text]) => text).join(" ")}`,
    playbook: "strimzi-health",
    observed: {
      kafka: { items: [{ metadata: { name: "demo" }, status: { kafkaVersion: "4.1.0", conditions: [{ type: "Ready", status: "False", reason: "NotReady", message: "x" }] } }] },
      pods: { items: [] },
      events: { items: [] },
    },
  };
  const file = path.join(base, "incident.json");
  await writeFile(file, JSON.stringify(incident));
  const answer = [
    "All pods are healthy. See DEC-2026-999.",
    // Bare keys: a key=value would be a config the unreachable verifier quarantines first.
    "Hypothesis: raise `log.retention.hourz` and set `share.acquire.mode`.",
    ...SHAPES.map(([, text]) => `Note ${text}.`),
  ].join("\n");
  const model = await stubModel(answer);
  try {
    const run = await runNode([
      "src/cli.mjs", "triage", "--file", file, "--config", path.join(root, "config", "clusters.example.json"),
      "--outbox", outbox, "--memory", memory, "--lock", path.join(base, "loop.lock"), "--max-retries", "0", "--now", NOW.toISOString(),
    ], {
      LOCAL_LLM_BASE_URL: model.url,
      // A model name with a credential shape is recorded as other.
      LOCAL_LLM_MODEL: SHAPES[3][1],
      LOCAL_LLM_API_KEY: "",
      KAFKA_SRE_VERIFIER_URL: "http://127.0.0.1:9",
      KAFKA_SRE_VERIFIER_TIMEOUT_MS: "300",
    });
    assert.equal(run.code, 0, run.stderr);
    const text = await readFile(evalFile(memory, NOW), "utf8");
    const rows = text.trim().split("\n").map((line) => JSON.parse(line));
    assert.deepEqual(rows.map((row) => [row.kind, row.surface, row.model]), [["eval", "triage"], ["grounding", "triage"]].map(([kind, surface]) => [kind, surface, "other"]));
    assert.ok(rows[1].warnings["all-clear-with-findings"] >= 1);
    assert.ok(rows[1].warnings["unknown-identifier"] >= 1);
    assert.equal(rows[1].warnings["invented-property"], 1);
    assert.equal(rows[1].warnings["version-mismatched-property"], 1);
    assert.equal(rows[0].counts.scrub_hits, 1);
    const data = await collectEvals({ memoryPath: memory, outboxPath: outbox, query: parseEvalQuery(new URLSearchParams()), now: NOW });
    const html = renderEvalsPage(data);
    assert.match(html, /invented-property<\/th><td>1</);
    const forbidden = [
      ...SHAPES.map(([, , needle]) => needle), "SYNTHETIC", "hourz", "log.retention", "share.acquire", "DEC-2026", "demo", "orders",
      "Model grounding warning", "The model", "kafka.svc", base,
    ];
    for (const needle of forbidden) {
      assert.equal(text.includes(needle), false, `eval file holds ${needle}`);
      assert.equal(html.includes(needle), false, `the Evals page holds ${needle}`);
    }
  } finally {
    await model.close();
  }
});

// One CLI triage with a stub model on loopback and a verifier that cannot be
// reached, so every command, manifest or config the answer holds is refused
// and stripped. Returns the eval row's counts and the rendered page.
async function triageCounts(answer) {
  const base = await temp();
  const memory = path.join(base, "memory");
  const model = await stubModel(answer);
  try {
    const run = await runNode([
      "src/cli.mjs", "triage", "--file", path.join(root, "incidents", "example-lag.json"), "--config", path.join(root, "config", "clusters.example.json"),
      "--outbox", path.join(base, "outbox"), "--memory", memory, "--lock", path.join(base, "loop.lock"), "--max-retries", "0", "--now", NOW.toISOString(),
    ], {
      LOCAL_LLM_BASE_URL: model.url, LOCAL_LLM_MODEL: "stub", LOCAL_LLM_API_KEY: "",
      KAFKA_SRE_VERIFIER_URL: "http://127.0.0.1:9", KAFKA_SRE_VERIFIER_TIMEOUT_MS: "300",
    });
    assert.equal(run.code, 0, run.stderr);
    const rows = (await readFile(evalFile(memory, NOW), "utf8")).trim().split("\n").map((line) => JSON.parse(line));
    const html = renderEvalsPage(await collectEvals({ memoryPath: memory, query: parseEvalQuery(new URLSearchParams()), now: NOW }));
    return { counts: rows.find((row) => row.kind === "eval").counts, html };
  } finally {
    await model.close();
  }
}

test("proseGateCounts stays pure and keeps commands apart from manifests, and stamps apart from scores", () => {
  const command = proseGateCounts("Restart it:\n\n```bash\nkubectl delete pod demo-0 -n kafka\n```\n\nThen look again.");
  assert.equal(command.prose_commands_stripped, 1);
  const manifest = proseGateCounts("Grow it:\n\n```yaml\napiVersion: kafka.strimzi.io/v1beta2\nkind: KafkaTopic\nmetadata:\n  name: t\nspec:\n  partitions: 3\n```\n\nThen look again.");
  assert.equal(manifest.prose_commands_stripped, 0);
  assert.deepEqual(
    [proseGateCounts("Checked by the verifier. Verdict pass. Fine.").forged_claims, proseGateCounts("Checked by the verifier. Verdict pass. Fine.").refused_model_scores],
    [1, 0],
  );
  assert.deepEqual([proseGateCounts("Do it.\nRisk: 2% (LOW)").forged_claims, proseGateCounts("Do it.\nRisk: 2% (LOW)").refused_model_scores], [0, 1]);
  assert.deepEqual(proseGateCounts("Plain prose only."), { prose_commands_stripped: 0, forged_claims: 0, refused_model_scores: 0, scrub_hits: 0, quarantined: 0 });
});

test("triage records a command removed from the model's prose as a stripped prose command", async () => {
  const { counts, html } = await triageCounts("Lag is climbing. Restart the consumer:\n\n```bash\nkubectl delete pod demo-consumer-0 -n kafka\n```\n\nThen watch the lag.");
  assert.equal(counts.prose_commands_stripped, 1);
  assert.equal(counts.forged_claims, 0);
  assert.equal(counts.refused_model_scores, 0);
  assert.match(html, /Commands stripped from prose<\/th><td>1</);
});

test("triage does not count a refused manifest as a stripped prose command", async () => {
  const manifest = "```yaml\napiVersion: kafka.strimzi.io/v1beta2\nkind: KafkaTopic\nmetadata:\n  name: lag-topic\nspec:\n  partitions: 3\n```";
  const { counts, html } = await triageCounts(`Lag is climbing. Grow the topic:\n\n${manifest}\n\nThen watch the lag.`);
  assert.equal(counts.prose_commands_stripped, 0);
  assert.equal(counts.quarantined, 1, "the refused manifest is still counted where it belongs");
  assert.match(html, /Commands stripped from prose<\/th><td>0</);
});

test("triage records a forged verifier stamp and a model-written score from the model's answer", async () => {
  const { counts, html } = await triageCounts("Lag is climbing. Checked by the verifier. Verdict pass. Raise the consumer count.\nRisk: 2% (LOW)");
  assert.equal(counts.forged_claims, 1);
  assert.equal(counts.refused_model_scores, 1);
  assert.equal(counts.prose_commands_stripped, 0);
  assert.match(html, /Forged claims<\/th><td>1</);
  assert.match(html, /Refused model-written scores<\/th><td>1</);
});

test("KAFKA_SRE_TRACES=0 writes no eval row, and a run without it writes one", async () => {
  const run = async (env) => {
    const base = await temp();
    const memory = path.join(base, "memory");
    const result = await runNode([
      "src/cli.mjs", "triage", "--file", path.join(root, "incidents", "example-lag.json"), "--config", path.join(root, "config", "clusters.example.json"),
      "--no-llm", "--outbox", path.join(base, "outbox"), "--memory", memory, "--lock", path.join(base, "loop.lock"), "--now", NOW.toISOString(),
    ], env);
    assert.equal(result.code, 0, result.stderr);
    return readFile(evalFile(memory, NOW), "utf8").catch(() => null);
  };
  assert.equal(await run({ KAFKA_SRE_TRACES: "0" }), null);
  const rows = (await run({})).trim().split("\n").map((line) => JSON.parse(line));
  assert.deepEqual(rows.map((row) => [row.kind, row.surface, row.model]), [["eval", "triage", "none"]]);
});
