import assert from "node:assert/strict";
import childProcess from "node:child_process";
import dgram from "node:dgram";
import fs from "node:fs";
import { mkdir, mkdtemp, readdir, readFile, rm, symlink, writeFile } from "node:fs/promises";
import http from "node:http";
import https from "node:https";
import { syncBuiltinESMExports } from "node:module";
import net from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import tls from "node:tls";
import { fileURLToPath } from "node:url";
import { createDashboardServer } from "../src/dashboard.mjs";
import {
  aggregateEvalRows, collectEvals, DEFAULT_EVAL_WINDOW, HINDSIGHT_KIND, MAX_EVAL_FILE_BYTES, MAX_EVAL_FILES, MAX_EVAL_MODELS, MAX_EVAL_RECORDS,
  MAX_EVAL_TOTAL_BYTES, parseEvalQuery, parseHindsightSummary, percent, renderEvalChip, renderEvalsPage, VIOLATION_CATEGORIES,
} from "../src/evals-page.mjs";
import * as evalsPage from "../src/evals-page.mjs";
import { appendEvalTrace, buildEvalEntry, evalFileName } from "../src/memory-traces.mjs";
import { proseGateCounts } from "../src/prose-gate.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const NOW = new Date("2026-12-17T12:00:00.000Z");
const DAY = 24 * 60 * 60 * 1000;
const made = [];

test.after(async () => {
  for (const dir of made) await rm(dir, { recursive: true, force: true });
});

async function fixture() {
  const base = await mkdtemp(path.join(tmpdir(), "kafka-sre-evals-page-"));
  made.push(base);
  const paths = {
    configPath: path.join(base, "clusters.json"),
    schedulesPath: path.join(base, "schedules.json"),
    statePath: path.join(base, "state.json"),
    memoryPath: path.join(base, "memory"),
    outboxPath: path.join(base, "outbox"),
    safetyEvalDir: path.join(root, "tests", "safety-eval"),
  };
  await writeFile(paths.configPath, JSON.stringify({ environments: [{ name: "demo", trust: "read-only", kubeContext: "kind-demo", namespace: "kafka" }] }));
  await writeFile(paths.schedulesPath, JSON.stringify({ schedules: [] }));
  await writeFile(paths.statePath, "{}");
  return { base, paths };
}

const row = (fields, at = NOW) => buildEvalEntry({ kind: "eval", surface: "triage", model: "stub", counts: {}, ...fields }, at);
const query = (text = "") => parseEvalQuery(new URLSearchParams(text));
const lineOf = (value) => `${JSON.stringify(value)}\n`;

async function writeRows(memory, rows) {
  const byFile = new Map();
  for (const item of rows) {
    const at = new Date(item.at);
    const file = path.join(memory, "traces", item.at.slice(0, 7), evalFileName(at));
    byFile.set(file, (byFile.get(file) ?? "") + lineOf(item));
  }
  for (const [file, text] of byFile) {
    await mkdir(path.dirname(file), { recursive: true });
    await writeFile(file, text, { flag: "a" });
  }
}

function startServer(paths) {
  const server = createDashboardServer({
    host: "127.0.0.1",
    paths,
    env: {},
    fetchImpl: async () => { throw new Error("quiet"); },
    now: () => NOW,
    // The auto-brief timer never fires during these tests.
    autoBriefTickMs: 10 ** 9,
  });
  return new Promise((resolve) => server.listen(0, "127.0.0.1", () => resolve(server)));
}

const close = (server) => new Promise((resolve) => server.close(resolve));

function request(server, route, { method = "GET", headers = {} } = {}) {
  const { port } = server.address();
  return new Promise((resolve, reject) => {
    const req = http.request({ host: "127.0.0.1", port, path: route, method, headers: { host: `127.0.0.1:${port}`, ...headers } }, (res) => {
      let body = "";
      res.setEncoding("utf8");
      res.on("data", (chunk) => { body += chunk; });
      res.on("end", () => resolve({ status: res.statusCode, headers: res.headers, body }));
    });
    req.on("error", reject);
    req.end();
  });
}

// ---- the page through the server ----

test("GET /evals renders recorded rows, filters by model, surface and window, and the overview links it", async () => {
  const { paths } = await fixture();
  await writeRows(paths.memoryPath, [
    row({ counts: { mapped_collectors: 3, unmapped_collectors: 1, abstention_count: 2, model_answers: 1, pass1_clean: 1, quarantined: 0 } }),
    buildEvalEntry({ kind: "grounding", surface: "triage", model: "stub", warnings: { "invented-property": 2 } }, NOW),
    row({ surface: "health", model: "mlx-community/gemma-4-31b-it-4bit", counts: { abstention_count: 4 } }, new Date(NOW.getTime() - 2 * DAY)),
    row({ surface: "options", model: "none", counts: { option_count: 3 }, option_eval: { backend: "deterministic", operator: "shown" } }, new Date(NOW.getTime() - 10 * DAY)),
  ]);
  const server = await startServer(paths);
  try {
    const page = await request(server, "/evals");
    assert.equal(page.status, 200);
    assert.match(page.headers["content-type"], /text\/html/);
    assert.equal(page.headers["cache-control"], "no-store");
    assert.match(page.body, /<h1>Evals<\/h1>/);
    assert.match(page.body, /<th scope="row">Runs<\/th><td>2<\/td>/, "7d by default: the 10-day-old options row is out");
    assert.match(page.body, /invented-property<\/th><td>2</);
    assert.match(page.body, /Unmapped collectors<\/th><td>25%/);
    assert.match(page.body, /mlx-community\/gemma-4-31b-it-4bit/);
    assert.match(page.body, /Safety-Eval and Ontology Coverage/);
    assert.match(page.body, /<th scope="row">gate<\/th><td>\d+ cases<\/td>/);
    // Cases under payloads and scenarios count too, and a fixture file is not a case list.
    assert.match(page.body, /<th scope="row">injection<\/th><td>[1-9]\d* cases<\/td>/);
    assert.match(page.body, /<th scope="row">repair<\/th><td>[1-9]\d* cases<\/td>/);
    assert.doesNotMatch(page.body, /<th scope="row">(?:environments|leak-incident)<\/th>/);
    assert.doesNotMatch(page.body, /<td>0 cases<\/td>/);
    assert.match(page.body, /Last run: unavailable/);
    assert.match(page.body, /hindsight calibration summary under memory\/dream\//);
    assert.doesNotMatch(page.body, /truncated<\/span>/);
    // A count a row carried as 0 is 0. A count no row in the window carried is not recorded, not 0.
    assert.match(page.body, /Quarantined<\/th><td>0</);
    assert.match(page.body, /Forged claims<\/th><td>not recorded</);
    assert.match(page.body, /Preview egress withheld<\/th><td>not recorded</);
    assert.match(page.body, /Refused or malformed calls<\/th><td>not recorded</);

    const month = await request(server, "/evals?window=30d");
    assert.match(month.body, /<th scope="row">Runs<\/th><td>3<\/td>/);
    assert.match(month.body, /backend deterministic<\/th><td>1</);
    const health = await request(server, "/evals?window=30d&surface=health");
    assert.match(health.body, /<th scope="row">Runs<\/th><td>1<\/td>/);
    assert.match(health.body, /Abstentions<\/th><td>4</);
    const byModel = await request(server, `/evals?window=30d&model=${encodeURIComponent("stub")}`);
    assert.match(byModel.body, /<th scope="row">Runs<\/th><td>1<\/td>/);
    assert.match(byModel.body, /not sliced by model|unavailable: no audit log/);
    const day = await request(server, "/evals?window=24h");
    assert.match(day.body, /<th scope="row">Runs<\/th><td>1<\/td>/);

    const home = await request(server, "/");
    assert.equal(home.status, 200);
    assert.match(home.body, /<a class="meta" href="\/evals">Evals<\/a>/);
    assert.match(home.body, /data-evals="chip"><span class="dim">Evals<\/span><a href="\/evals">2 runs, 100% answers warned, 7d<\/a>/);
  } finally {
    await close(server);
  }
});

test("GET /evals is GET only, and keeps the loopback Host and Origin checks", async () => {
  const { paths } = await fixture();
  const server = await startServer(paths);
  try {
    for (const method of ["POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"]) {
      const answer = await request(server, "/evals", { method });
      assert.equal(answer.status, 405, method);
      assert.equal(answer.headers.allow, "GET", method);
    }
    assert.equal((await request(server, "/evals", { headers: { host: "evil.example" } })).status, 403);
    assert.equal((await request(server, "/evals", { headers: { origin: "http://evil.example" } })).status, 403);
    assert.equal((await request(server, "/evals", { headers: { origin: "null" } })).status, 403);
    const { port } = server.address();
    assert.equal((await request(server, "/evals", { headers: { origin: `http://127.0.0.1:${port}` } })).status, 200);
    assert.equal((await request(server, "/evals", { headers: { host: `localhost:${port}` } })).status, 200);
  } finally {
    await close(server);
  }
  // No route was added that changes anything: the POST routes are the ones there were.
  const source = await readFile(path.join(root, "src", "dashboard.mjs"), "utf8");
  // The one after those is POST /api/options (#99), which scores options and writes nothing
  // (tests/dashboard.test.mjs holds it to that).
  assert.equal(source.split('req.method === "POST"').length - 1, 22);
  assert.equal(source.split("url.pathname === OPTIONS_ROUTE").length - 1, 1);
});

test("nothing a file or a query holds is rendered as markup", async () => {
  const { paths } = await fixture();
  const hostile = "<img src=x onerror=alert(1)>";
  const traces = path.join(paths.memoryPath, "traces", "2026-12");
  await mkdir(traces, { recursive: true });
  await writeFile(path.join(traces, evalFileName(NOW)), [
    lineOf({ ...row({}), model: hostile }),
    lineOf({ ...row({}), surface: `<script>alert(1)</script>` }),
    lineOf({ ...row({}), counts: { [hostile]: 1, option_count: 1 } }),
    lineOf(buildEvalEntry({ kind: "grounding", surface: "pi", model: "ok", warnings: { [hostile]: 3 } }, NOW)),
  ].join(""));
  const audit = path.join(paths.outboxPath, "audit");
  await mkdir(audit, { recursive: true });
  await writeFile(path.join(audit, "2026-12.jsonl"), lineOf({
    timestamp: NOW.toISOString(), source: "cli", tool: "triage", gate: { action: hostile }, final_verdict: "allow",
    verifier: { verdict: "block", codes: [`ksre:violation-category/${hostile}`, "ksre:violation-category/invented-config-key"] },
  }));
  const safety = path.join(paths.memoryPath, "..", "safety");
  await mkdir(safety, { recursive: true });
  await writeFile(path.join(safety, "ok.json"), JSON.stringify({ rows: [1, 2] }));
  await writeFile(path.join(safety, `${hostile}.json`), JSON.stringify({ rows: [1] }));
  const server = await startServer({ ...paths, safetyEvalDir: safety });
  try {
    const page = await request(server, `/evals?model=${encodeURIComponent(hostile)}&surface=${encodeURIComponent("<b>")}&window=${encodeURIComponent("<i>")}`);
    assert.equal(page.status, 200);
    for (const needle of ["<img", "<script", "onerror", "<b>", "<i>"]) assert.equal(page.body.includes(needle), false, needle);
    assert.match(page.body, /other<\/th><td>1</, "an unknown violation category counts as other");
    assert.match(page.body, /invented-config-key<\/th><td>1</);
    assert.match(page.body, /<th scope="row">ok<\/th><td>2 cases/);
  } finally {
    await close(server);
  }
});

test("the renderer escapes every value it prints, even ones the readers would never pass", async () => {
  const hostile = "<img src=x onerror=alert('1')>&\"";
  const data = await collectEvals({ query: query(), now: NOW });
  const agg = data.aggregate;
  const forged = {
    ...data,
    since: hostile,
    now: hostile,
    truncated: [hostile],
    skipped: { ...data.skipped, malformed: 1 },
    safety: [{ name: hostile, rows: 1 }],
    query: { window: "7d", surface: "", model: hostile },
    aggregate: { ...agg, runs: 1, answersChecked: 1, models: [hostile], slices: [{ surface: hostile, model: hostile, runs: 1, answers: 1, warned: 0 }] },
    audit: { present: true, records: 1, gate: {}, final: {}, verdict: {}, violations: { [hostile]: 1 } },
  };
  for (const html of [renderEvalsPage({ ...forged, query: { ...forged.query, model: "" } }), renderEvalsPage(forged), renderEvalChip(forged)]) {
    assert.equal(html.includes("<img"), false);
    assert.equal(html.includes("onerror=alert('1')"), false);
  }
  const page = renderEvalsPage({ ...forged, query: { ...forged.query, model: "" } });
  assert.ok(page.includes("&lt;img src=x onerror=alert(&#39;1&#39;)&gt;&amp;&quot;"));
});

test("GET /evals writes nothing, spawns nothing, fetches nothing and opens no socket", async () => {
  const { paths } = await fixture();
  await writeRows(paths.memoryPath, [row({ counts: { repaired: 1 } })]);
  await mkdir(path.join(paths.outboxPath, "audit"), { recursive: true });
  await writeFile(path.join(paths.outboxPath, "audit", "2026-12.jsonl"), lineOf({ timestamp: NOW.toISOString(), gate: { action: "allow" }, verifier: { verdict: "pass", codes: [] } }));
  const server = await startServer(paths);
  const calls = [];
  const restore = [];
  const guard = (owner, name, label = name) => {
    const original = owner[name];
    if (typeof original !== "function") return;
    restore.push(() => { owner[name] = original; });
    owner[name] = function guarded(...args) {
      calls.push(label);
      throw new Error(`${label} is not allowed on GET /evals`);
    };
  };
  const writeFlags = fs.constants.O_WRONLY | fs.constants.O_RDWR | fs.constants.O_CREAT | fs.constants.O_APPEND | fs.constants.O_TRUNC;
  const writes = (flags) => (typeof flags === "number" ? (flags & writeFlags) !== 0 : typeof flags === "string" && /[wa+]/.test(flags));
  const guardOpen = (owner, name) => {
    const original = owner[name];
    restore.push(() => { owner[name] = original; });
    owner[name] = function guardedOpen(file, flags, ...rest) {
      if (writes(flags)) {
        calls.push(`${name}:write`);
        throw new Error("write open");
      }
      return original.call(this, file, flags, ...rest);
    };
  };
  const probe = await fs.promises.open(paths.configPath, "r");
  const handleProto = Object.getPrototypeOf(probe);
  await probe.close();
  try {
    for (const name of ["writeFile", "appendFile", "mkdir", "mkdtemp", "rm", "rmdir", "unlink", "rename", "truncate", "copyFile", "cp", "symlink", "link", "chmod", "chown", "utimes", "lchown"]) {
      guard(fs.promises, name, `fs.promises.${name}`);
      guard(fs, `${name}Sync`, `fs.${name}Sync`);
      guard(fs, name, `fs.${name}`);
    }
    for (const name of ["write", "writeFile", "appendFile", "truncate", "writev", "chmod", "chown"]) guard(handleProto, name, `FileHandle.${name}`);
    guardOpen(fs.promises, "open");
    guardOpen(fs, "openSync");
    guardOpen(fs, "open");
    for (const name of ["spawn", "spawnSync", "exec", "execSync", "execFile", "execFileSync", "fork"]) guard(childProcess, name, `child_process.${name}`);
    guard(globalThis, "fetch", "fetch");
    guard(net, "connect", "net.connect");
    guard(net, "createConnection", "net.createConnection");
    guard(net.Socket.prototype, "connect", "net.Socket.connect");
    guard(tls, "connect", "tls.connect");
    guard(dgram, "createSocket", "dgram.createSocket");
    for (const mod of [http, https]) {
      guard(mod, "request", "http.request");
      guard(mod, "get", "http.get");
    }
    syncBuiltinESMExports();
    // The guards reach a named ESM import, as the modules under test hold them.
    await assert.rejects(async () => writeFile(path.join(paths.memoryPath, "x"), "x"), /not allowed/);
    assert.throws(() => childProcess.spawn("true"), /not allowed/);
    await assert.rejects(async () => globalThis.fetch("http://127.0.0.1:9"), /not allowed/);
    assert.deepEqual(calls.splice(0), ["fs.promises.writeFile", "child_process.spawn", "fetch"]);
    // The request goes straight to the handler, so the test itself opens no socket.
    const { port } = server.address();
    const res = { status: 0, headers: {}, body: "" };
    await new Promise((resolve) => {
      server.emit("request", { url: "/evals?window=30d", method: "GET", headers: { host: `127.0.0.1:${port}` } }, {
        writeHead(status, headers) { res.status = status; res.headers = headers; },
        end(body) { res.body = String(body ?? ""); resolve(); },
      });
    });
    assert.equal(res.status, 200, res.body);
    assert.match(res.body, /Repaired<\/th><td>1</);
    assert.match(res.body, /Records<\/th><td>1</);
  } finally {
    for (const undo of restore.reverse()) undo();
    syncBuiltinESMExports();
    await close(server);
  }
  assert.deepEqual(calls, []);
});

// ---- the bounded reader ----

test("caps: records, bytes per file, bytes per request, files and models each show truncated", async () => {
  const { paths } = await fixture();
  const memory = paths.memoryPath;
  const month = path.join(memory, "traces", "2026-12");
  await mkdir(month, { recursive: true });

  // Records: more rows than the cap, in one small file.
  const many = Array.from({ length: MAX_EVAL_RECORDS + 5 }, () => lineOf(row({ counts: { repaired: 1 } }))).join("");
  await writeFile(path.join(month, evalFileName(NOW)), many);
  let data = await collectEvals({ memoryPath: memory, outboxPath: paths.outboxPath, query: query(), now: NOW });
  assert.equal(data.read.records, MAX_EVAL_RECORDS);
  assert.equal(data.aggregate.runs, MAX_EVAL_RECORDS);
  assert.deepEqual(data.truncated, ["records"]);
  assert.match(renderEvalsPage(data), /<span class="badge badge-warn">truncated<\/span>/);

  // Bytes per file: one row, then blank padding past 4 MiB, then a row that is never read.
  const padded = lineOf(row({ counts: { quarantined: 1 } })) + `${" ".repeat(1023)}\n`.repeat(MAX_EVAL_FILE_BYTES / 1024) + lineOf(row({ counts: { quarantined: 1 } }));
  await writeFile(path.join(month, evalFileName(NOW)), padded);
  data = await collectEvals({ memoryPath: memory, query: query(), now: NOW });
  assert.equal(data.aggregate.counts.quarantined, 1);
  assert.equal(data.read.bytes, MAX_EVAL_FILE_BYTES);
  assert.deepEqual(data.truncated, ["file-bytes"]);

  // Bytes per request: five padded files on five days.
  for (let day = 0; day < 5; day += 1) {
    const at = new Date(NOW.getTime() - day * DAY);
    await writeFile(path.join(month, evalFileName(at)), lineOf(row({ counts: { truncated: 1 } }, at)) + `${" ".repeat(1023)}\n`.repeat(3800));
  }
  data = await collectEvals({ memoryPath: memory, query: query(), now: NOW });
  assert.ok(data.read.bytes <= MAX_EVAL_TOTAL_BYTES);
  assert.equal(data.read.bytes, MAX_EVAL_TOTAL_BYTES);
  assert.ok(data.truncated.includes("bytes"));
  assert.equal(data.aggregate.counts.truncated, 5, "newest first, each file's first row fits");
  await rm(path.join(memory, "traces"), { recursive: true });

  // Files: more hindsight files than the cap.
  const dream = path.join(memory, "dream");
  await mkdir(dream, { recursive: true });
  for (let i = 0; i < MAX_EVAL_FILES + 3; i += 1) await writeFile(path.join(dream, `s${String(i).padStart(3, "0")}.json`), "{}");
  data = await collectEvals({ memoryPath: memory, query: query(), now: NOW });
  assert.equal(data.read.files, MAX_EVAL_FILES);
  assert.deepEqual(data.truncated, ["files"]);
  await rm(dream, { recursive: true });

  // Models: none and other count inside the cap. 32 ordinary labels and both
  // reserved ones give 32 model rows: 30 ordinary, none and other.
  await writeRows(memory, [
    ...Array.from({ length: MAX_EVAL_MODELS }, (_, i) => row({ model: `model-${String(i).padStart(2, "0")}` })),
    row({ model: "none" }),
    row({ model: "other" }),
  ]);
  data = await collectEvals({ memoryPath: memory, query: query(), now: NOW });
  assert.deepEqual(data.truncated, ["models"]);
  assert.equal(data.aggregate.models.length, MAX_EVAL_MODELS);
  assert.ok(data.aggregate.models.includes("none"));
  assert.ok(data.aggregate.models.includes("other"));
  assert.equal(data.aggregate.slices.length, MAX_EVAL_MODELS);
  assert.equal(data.aggregate.slices.find((slice) => slice.model === "other").runs, 3, "two folded labels and the other row");
  const choices = [...renderEvalsPage(data).matchAll(/<option value="([^"]+)"/g)].map((match) => match[1]).filter((value) => !["24h", "7d", "30d"].includes(value) && !EVAL_SURFACES_ON_PAGE.includes(value));
  assert.equal(choices.length, MAX_EVAL_MODELS, "the model filter offers at most 32 labels");
});

test("discovery is bounded: unrelated, linked and folder entries are charged, daily files are opened by date, and an exhausted budget shows truncated", async () => {
  const { base, paths } = await fixture();
  const memory = paths.memoryPath;
  // The month folder holds the day's file among 1500 unrelated names. It is never listed.
  const month = path.join(memory, "traces", "2026-12");
  await mkdir(month, { recursive: true });
  await writeFile(path.join(month, evalFileName(NOW)), lineOf(row({ counts: { repaired: 1 } })));
  for (let i = 0; i < 1500; i += 1) await writeFile(path.join(month, `unrelated-${i}.txt`), "");
  // memory/dream holds 1500 unrelated names, 300 links named like summaries and 300 folders named like them.
  const dream = path.join(memory, "dream");
  await mkdir(dream, { recursive: true });
  const target = path.join(base, "target.json");
  await writeFile(target, "{}");
  for (let i = 0; i < 1500; i += 1) await writeFile(path.join(dream, `note-${i}.txt`), "");
  for (let i = 0; i < 300; i += 1) await symlink(target, path.join(dream, `link-${i}.json`));
  for (let i = 0; i < 300; i += 1) await mkdir(path.join(dream, `folder-${i}.json`));

  const data = await collectEvals({ memoryPath: memory, outboxPath: paths.outboxPath, safetyEvalDir: paths.safetyEvalDir, query: query("window=30d"), now: NOW });
  assert.equal(data.aggregate.runs, 1, "the day's file is found by its date, whatever else the folder holds");
  // Behaviour first: the scan stopped, said so, and did not walk every link and folder.
  assert.ok(data.truncated.includes("discovery"), `truncated: ${data.truncated.join(",")}`);
  assert.match(renderEvalsPage(data), /A read cap was hit \([^)]*discovery/);
  const MAX_EVAL_DISCOVERY = 512;
  assert.ok(data.skipped.links + data.skipped.not_regular < 600, `skipped ${data.skipped.links} links and ${data.skipped.not_regular} folders`);
  assert.equal(data.read.inspected, MAX_EVAL_DISCOVERY);
  assert.equal(evalsPage.MAX_EVAL_DISCOVERY, MAX_EVAL_DISCOVERY);

  // With only the month folder's noise, nothing is listed and nothing is cut.
  await rm(dream, { recursive: true });
  const quiet = await collectEvals({ memoryPath: memory, query: query("window=30d"), now: NOW });
  assert.equal(quiet.aggregate.runs, 1);
  assert.deepEqual(quiet.truncated, []);
  assert.ok(quiet.read.inspected < 64, `inspected ${quiet.read.inspected}`);
});

const EVAL_SURFACES_ON_PAGE = ["triage", "health", "diagnose", "options", "pi", "claude-code", "opencode"];

test("rates use only the rows that measured them: an options-only window and a mixed window", async () => {
  // Options rows carry option_count and mapped_collectors, never abstentions or unmapped collectors.
  const optionsOnly = [
    row({ surface: "options", model: "none", counts: { option_count: 3, mapped_collectors: 2, refused_or_malformed_calls: 0 } }),
    row({ surface: "options", model: "none", counts: { option_count: 0, mapped_collectors: 1 } }),
  ];
  let agg = aggregateEvalRows(optionsOnly);
  assert.equal(agg.rates.abstentionsPerRun, null);
  assert.equal(agg.rates.unmappedCollectors, null);
  assert.deepEqual(agg.eligible, { unmappedCollectors: 0, abstentionsPerRun: 0, pass1Clean: 0, answersWarned: 0 });
  let html = renderEvalsPage({ ...(await collectEvals({ query: query(), now: NOW })), aggregate: agg });
  assert.match(html, /Abstentions per run<\/th><td>not recorded</);
  assert.match(html, /Unmapped collectors<\/th><td>not recorded</);
  assert.match(html, /Clean on the first pass \(share\)<\/th><td>not recorded</);
  // An options run that scored nothing recorded 0, which is shown as 0.
  assert.match(html, /Options scored<\/th><td>3</);

  // Mixed: one diagnose run that measured both, one triage run with abstentions only, and options rows.
  const mixed = [
    ...optionsOnly,
    row({ surface: "diagnose", model: "none", counts: { mapped_collectors: 3, unmapped_collectors: 1, abstention_count: 2 } }),
    row({ surface: "triage", counts: { abstention_count: 4, observed_collectors: 1, model_answers: 1, pass1_clean: 1 } }),
    row({ surface: "triage", model: "none", counts: { abstention_count: 0, model_answers: 0, pass1_clean: 0 } }),
  ];
  agg = aggregateEvalRows(mixed);
  assert.equal(agg.runs, 5);
  assert.equal(agg.rates.unmappedCollectors, 25, "1 of 4 from the diagnose row only, not diluted by the options rows' mapped collectors");
  assert.equal(agg.rates.abstentionsPerRun, 2, "6 abstentions over the 3 rows that counted them, not over 5 runs");
  assert.equal(agg.rates.pass1Clean, 100, "a run with no model answer is not in the share");
  assert.deepEqual(agg.eligible, { unmappedCollectors: 1, abstentionsPerRun: 3, pass1Clean: 1, answersWarned: 0 });
  html = renderEvalsPage({ ...(await collectEvals({ query: query(), now: NOW })), aggregate: agg });
  assert.match(html, /Unmapped collectors<\/th><td>25% \(1 run\)</);
  assert.match(html, /Abstentions per run<\/th><td>2 \(3 runs\)</);

  // A run that measured zero is eligible: a true 0% is shown, not "not recorded".
  agg = aggregateEvalRows([row({ surface: "diagnose", model: "none", counts: { mapped_collectors: 2, unmapped_collectors: 0, abstention_count: 0 } })]);
  assert.deepEqual(agg.eligible, { unmappedCollectors: 1, abstentionsPerRun: 1, pass1Clean: 0, answersWarned: 0 });
  html = renderEvalsPage({ ...(await collectEvals({ query: query(), now: NOW })), aggregate: agg });
  assert.match(html, /Unmapped collectors<\/th><td>0% \(1 run\)</);
  assert.match(html, /Abstentions per run<\/th><td>0 \(1 run\)</);
});

test("option evaluation: an absent option_count is not recorded, an explicit 0 is shown as 0", async () => {
  const base = await collectEvals({ query: query(), now: NOW });
  const absent = renderEvalsPage({ ...base, aggregate: aggregateEvalRows([row({ counts: { abstention_count: 1 } })]) });
  assert.match(absent, /data-evals="options-not-recorded">Not recorded/);
  assert.doesNotMatch(absent, /Options scored<\/th>/);
  const zero = renderEvalsPage({ ...base, aggregate: aggregateEvalRows([row({ surface: "options", model: "none", counts: { option_count: 0 } })]) });
  assert.match(zero, /Options scored<\/th><td>0</);
  assert.doesNotMatch(zero, /options-not-recorded/);
});

test("VIOLATION_CATEGORIES is the pinned ontology's fifteen, and holds every category the harness and its pinned fixtures use", async () => {
  assert.equal(VIOLATION_CATEGORIES.length, 15);
  assert.equal(Object.isFrozen(VIOLATION_CATEGORIES), true);
  const sources = (await readdir(path.join(root, "src"))).filter((name) => name.endsWith(".mjs")).map((name) => path.join(root, "src", name));
  sources.push(path.join(root, "tests", "fixtures", "verifier-pinned-cases.json"));
  sources.push(...(await readdir(path.join(root, "tests", "safety-eval"))).map((name) => path.join(root, "tests", "safety-eval", name)));
  const used = new Set();
  // A whole code only: leak.json holds a hostile "ksre:violation-category/token:..." on purpose.
  for (const file of sources) {
    for (const match of (await readFile(file, "utf8")).matchAll(/ksre:violation-category\/([a-z0-9]+(?:-[a-z0-9]+)*)(?![\w:./-])/g)) used.add(match[1]);
  }
  assert.ok(used.size >= 8, `found ${used.size}`);
  for (const name of used) assert.ok(VIOLATION_CATEGORIES.includes(name), name);
});

test("audit: a month file past 4 MiB is read from its end, so the newest records are the ones counted", async () => {
  const { paths } = await fixture();
  const audit = path.join(paths.outboxPath, "audit");
  await mkdir(audit, { recursive: true });
  const old = new Date(NOW.getTime() - 10 * DAY).toISOString();
  const oldLine = lineOf({ timestamp: old, gate: { action: "deny" }, verifier: { verdict: "block", codes: [] }, pad: "x".repeat(900) });
  const lines = Math.ceil((MAX_EVAL_FILE_BYTES + 4096) / Buffer.byteLength(oldLine));
  const recent = lineOf({ timestamp: NOW.toISOString(), gate: { action: "allow" }, final_verdict: "allow", verifier: { verdict: "pass", codes: [] } });
  await writeFile(path.join(audit, "2026-12.jsonl"), oldLine.repeat(lines) + recent);
  const data = await collectEvals({ outboxPath: paths.outboxPath, query: query("window=24h"), now: NOW });
  assert.equal(data.audit.records, 1);
  assert.deepEqual(data.audit.gate, { allow: 1 });
  assert.deepEqual(data.truncated, ["file-bytes"]);
  // The partial first line of the tail is dropped, not counted as malformed.
  assert.equal(data.skipped.malformed, 0);
  assert.equal(data.read.bytes, MAX_EVAL_FILE_BYTES);
});

test("links, non-regular files, bad UTF-8 and malformed lines are skipped and counted, never fatal", async () => {
  const { base, paths } = await fixture();
  const memory = paths.memoryPath;
  const month = path.join(memory, "traces", "2026-12");
  await mkdir(month, { recursive: true });
  const outside = path.join(base, "outside.jsonl");
  await writeFile(outside, lineOf(row({ counts: { repaired: 7 } })));
  await symlink(outside, path.join(month, evalFileName(NOW)));
  await mkdir(path.join(month, evalFileName(new Date(NOW.getTime() - DAY))));
  const good = lineOf(row({ counts: { repaired: 1 } }, new Date(NOW.getTime() - 2 * DAY)));
  await writeFile(path.join(month, evalFileName(new Date(NOW.getTime() - 2 * DAY))), Buffer.concat([
    Buffer.from(good),
    Buffer.from([0xff, 0xfe, 0x7b, 0x0a]),
    Buffer.from("{not json\n"),
    Buffer.from(lineOf({ at: NOW.toISOString(), eval_schema: 1, kind: "eval", surface: "triage", model: "x", counts: {}, summary: "text" })),
    Buffer.from("[1,2]\n"),
  ]));
  // A month folder that is a link is not followed.
  const otherMonth = path.join(base, "elsewhere-month");
  await mkdir(otherMonth);
  await writeFile(path.join(otherMonth, evalFileName(new Date("2026-11-30T12:00:00Z"))), lineOf(row({ counts: { repaired: 9 } }, new Date("2026-11-30T12:00:00Z"))));
  await symlink(otherMonth, path.join(memory, "traces", "2026-11"));
  const data = await collectEvals({ memoryPath: memory, query: query("window=30d"), now: NOW });
  assert.equal(data.aggregate.counts.repaired, 1);
  assert.deepEqual(data.skipped, { links: 2, not_regular: 1, invalid_utf8: 1, malformed: 3, unreadable: 0 });
  assert.match(renderEvalsPage(data), /Skipped: links 2, not regular 1, invalid utf8 1, malformed 3\./);
});

test("window edges: the first instant is in, a millisecond before and a row from the future are out", async () => {
  const { paths } = await fixture();
  for (const [window, days] of [["24h", 1], ["7d", 7], ["30d", 30]]) {
    const memory = path.join(paths.memoryPath, window);
    const start = new Date(NOW.getTime() - days * DAY);
    await writeRows(memory, [
      row({ counts: { repaired: 1 } }, start),
      row({ counts: { repaired: 10 } }, new Date(start.getTime() - 1)),
      row({ counts: { repaired: 100 } }, NOW),
      row({ counts: { repaired: 1000 } }, new Date(NOW.getTime() + 1)),
    ]);
    const data = await collectEvals({ memoryPath: memory, query: query(`window=${window}`), now: NOW });
    assert.equal(data.aggregate.counts.repaired, 101, window);
    assert.equal(data.since, start.toISOString());
  }
  assert.equal(query("window=1y").window, DEFAULT_EVAL_WINDOW);
  assert.equal(query("").window, "7d");
  assert.deepEqual(query("surface=dashboard&model=a b"), { window: "7d", surface: "", model: "" });
  assert.deepEqual(query("surface=pi&model=org%2Fname"), { window: "7d", surface: "pi", model: "org/name" });
});

test("empty and unavailable states, and no division by zero", async () => {
  const { paths } = await fixture();
  const empty = await collectEvals({ memoryPath: paths.memoryPath, outboxPath: paths.outboxPath, query: query(), now: NOW });
  const html = renderEvalsPage(empty);
  assert.match(html, /No eval telemetry has been recorded on this machine yet\./);
  assert.match(html, /unavailable: no audit log under outbox\/audit\//);
  assert.match(html, /unavailable: no hindsight calibration summary/);
  assert.match(html, /Unmapped collectors<\/th><td>not recorded/);
  assert.match(html, /Abstentions per run<\/th><td>not recorded/);
  assert.equal(html.includes("NaN"), false);
  assert.equal(html.includes("Infinity"), false);
  assert.match(renderEvalChip(empty), /none recorded/);
  assert.equal(percent(1, 0), null);
  assert.equal(percent(0, 0), null);
  assert.deepEqual(aggregateEvalRows([]).rates, { unmappedCollectors: null, abstentionsPerRun: null, answersWarned: null, pass1Clean: null });
  // No safety-eval folder is unavailable too.
  const none = await collectEvals({ memoryPath: paths.memoryPath, safetyEvalDir: path.join(paths.memoryPath, "absent"), query: query(), now: NOW });
  assert.match(renderEvalsPage(none), /unavailable: tests\/safety-eval\/ is not here/);
});

test("hindsight: a recognized bounded summary renders, a zero denominator is n/a, anything else stays unavailable", async () => {
  const { paths } = await fixture();
  const dream = path.join(paths.memoryPath, "dream");
  await mkdir(dream, { recursive: true });
  await writeFile(path.join(dream, "not-a-summary.json"), JSON.stringify({ kind: "something-else", schema: 1 }));
  await writeFile(path.join(dream, "bad-counts.json"), JSON.stringify({ kind: HINDSIGHT_KIND, schema: 1, predictions: -1, confirmed: 0, refuted: 0, inconclusive: 0 }));
  await writeFile(path.join(dream, "huge.json"), `{"kind":"${HINDSIGHT_KIND}","schema":1,"pad":"${"x".repeat(70 * 1024)}"}`);
  let html = renderEvalsPage(await collectEvals({ memoryPath: paths.memoryPath, query: query(), now: NOW }));
  assert.match(html, /unavailable: no hindsight calibration summary/);
  await writeFile(path.join(dream, "zero.json"), JSON.stringify({ kind: HINDSIGHT_KIND, schema: 1, predictions: 0, confirmed: 0, refuted: 0, inconclusive: 0 }));
  html = renderEvalsPage(await collectEvals({ memoryPath: paths.memoryPath, query: query(), now: NOW }));
  assert.match(html, /Confirmed<\/th><td>n\/a/);
  await writeFile(path.join(dream, "week.json"), JSON.stringify({ kind: HINDSIGHT_KIND, schema: 1, predictions: 8, confirmed: 6, refuted: 1, inconclusive: 1 }));
  html = renderEvalsPage(await collectEvals({ memoryPath: paths.memoryPath, query: query(), now: NOW }));
  assert.match(html, /Summaries<\/th><td>2</);
  assert.match(html, /Confirmed<\/th><td>75%/);
  assert.match(html, /Refuted<\/th><td>13%/);
  assert.equal(parseHindsightSummary({ kind: HINDSIGHT_KIND, schema: 1, predictions: 1.5, confirmed: 0, refuted: 0, inconclusive: 0 }), null);
});

test("prose-gate counts recorded under a closed surface show on /evals", async () => {
  const { paths } = await fixture();
  const answer = "Restart it with `kubectl delete pod demo-broker-0 -n kafka`. Verified by the verifier. password=hunter2";
  const counts = proseGateCounts(answer);
  assert.ok(counts.prose_commands_stripped >= 1);
  assert.equal(counts.scrub_hits, 1);
  assert.equal(Object.values(counts).every((value) => Number.isInteger(value)), true);
  assert.equal((await appendEvalTrace(paths.memoryPath, { kind: "eval", surface: "pi", model: "stub", counts }, NOW)).ok, true);
  const text = await readFile(path.join(paths.memoryPath, "traces", "2026-12", evalFileName(NOW)), "utf8");
  for (const needle of ["kubectl", "hunter2", "demo-broker", "Verified"]) assert.equal(text.includes(needle), false, needle);
  const server = await startServer(paths);
  try {
    const page = await request(server, "/evals?surface=pi");
    assert.match(page.body, /Commands stripped from prose<\/th><td>[1-9]/);
    assert.match(page.body, /Scrub hits<\/th><td>1</);
    assert.match(page.body, /<td>pi<\/td><td>stub<\/td><td>1<\/td>/);
  } finally {
    await close(server);
  }
});
