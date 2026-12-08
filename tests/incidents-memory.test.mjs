import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { access, mkdir, mkdtemp, readFile, readdir, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { loadJson } from "../src/clusters.mjs";
import { findingKey, resourceLabel } from "../src/findings.mjs";
import { matchPastIncidents, recordIncident } from "../src/incidents-memory.mjs";
import { triage } from "../src/triage.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const AT = "2026-12-08T08:00:00.000Z";
const EXACT = "demo-broker-0|Pod|not ready: CrashLoopBackOff";
const SAME_KIND = "demo-broker-1|Pod|not ready: ImagePullBackOff";
const OTHER_KIND = "demo-broker-0|Disk|free space below the 20% minimum";
const SECRET = "password=hunter2hunter2";
const PEM = "-----BEGIN CERTIFICATE-----";
const OPAQUE = "ab12ab12ab12ab12ab12ab12";

function run(args) {
  return spawnSync(process.execPath, ["src/cli.mjs", ...args], { cwd: root, encoding: "utf8" });
}

async function directory() {
  return mkdtemp(path.join(tmpdir(), "kafka-sre-incidents-"));
}

function episode(extra = {}) {
  return {
    id: "inc_demo.01",
    at: AT,
    environment: "prod",
    root_cause: "Broker disk filled.",
    ...extra,
  };
}

async function incidentFiles(dir) {
  const base = path.join(dir, "incidents");
  let months = [];
  try {
    months = await readdir(base);
  } catch (error) {
    if (error.code === "ENOENT") return "";
    throw error;
  }
  let text = "";
  for (const month of months) {
    const folder = path.join(base, month);
    const names = await readdir(folder);
    for (const name of names) text += await readFile(path.join(folder, name), "utf8");
  }
  return text;
}

function delay(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

test("record writes the json and the markdown, and a second record waits through the check", async () => {
  const dir = await directory();
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  let checking = false;
  const first = recordIncident(dir, episode({ id: "inc_lock.01" }), {
    afterCheck: async () => {
      checking = true;
      await gate;
    },
  });
  for (let i = 0; i < 50 && !checking; i += 1) await delay(5);
  assert.equal(checking, true);
  const lock = JSON.parse(await readFile(path.join(dir, ".memory.lock"), "utf8"));
  assert.equal(lock.owner, "memory:incident");
  let secondEntered = false;
  const second = recordIncident(dir, episode({ id: "inc_lock.02", root_cause: "Connector tasks failed." }), {
    afterCheck: async () => {
      secondEntered = true;
      const json = await readFile(path.join(dir, "incidents", "2026-12", "inc_lock.01.json"), "utf8");
      const md = await readFile(path.join(dir, "incidents", "2026-12", "inc_lock.01.md"), "utf8");
      assert.match(json, /inc_lock\.01/);
      assert.match(md, /Broker disk filled\./);
    },
  });
  await delay(30);
  assert.equal(secondEntered, false);
  await assert.rejects(() => access(path.join(dir, "incidents", "2026-12", "inc_lock.01.json")));
  await assert.rejects(() => access(path.join(dir, "incidents", "2026-12", "inc_lock.02.json")));
  release();
  const written = await first;
  await second;
  assert.equal(written.id, "inc_lock.01");
  const json = JSON.parse(await readFile(path.join(dir, "incidents", "2026-12", "inc_lock.01.json"), "utf8"));
  const md = await readFile(path.join(dir, "incidents", "2026-12", "inc_lock.01.md"), "utf8");
  const other = JSON.parse(await readFile(path.join(dir, "incidents", "2026-12", "inc_lock.02.json"), "utf8"));
  assert.equal(json.root_cause, "Broker disk filled.");
  assert.match(md, /# inc_lock\.01/);
  assert.match(md, /Broker disk filled\./);
  assert.equal(other.root_cause, "Connector tasks failed.");
  assert.equal(await readFile(path.join(dir, "incidents", "2026-12", "inc_lock.02.md"), "utf8").then((text) => text.includes("Connector tasks failed.")), true);
});

test("a failed write leaves neither file, and a failed replace keeps the pair", async () => {
  const dir = await directory();
  await assert.rejects(() => recordIncident(dir, episode(), { writeFault: "after-json" }), /incident write failed/);
  assert.equal(await incidentFiles(dir), "");
  await recordIncident(dir, episode());
  await assert.rejects(() => recordIncident(dir, episode({ root_cause: "A different cause." }), { writeFault: "after-json" }), /incident write failed/);
  const json = JSON.parse(await readFile(path.join(dir, "incidents", "2026-12", "inc_demo.01.json"), "utf8"));
  const md = await readFile(path.join(dir, "incidents", "2026-12", "inc_demo.01.md"), "utf8");
  assert.equal(json.root_cause, "Broker disk filled.");
  assert.match(md, /Broker disk filled\./);
  assert.equal(md.includes("A different cause."), false);
});

test("the UTC month of at picks the folder", async () => {
  const dir = await directory();
  await recordIncident(dir, episode({ at: "2026-01-01T00:30:00+02:00" }));
  const json = JSON.parse(await readFile(path.join(dir, "incidents", "2025-12", "inc_demo.01.json"), "utf8"));
  assert.equal(json.at, "2025-12-31T22:30:00.000Z");
});

test("--from-timeline copies correlation ids and targets and does not copy a summary", async () => {
  const dir = await directory();
  const month = path.join(dir, "actions", "2026-11");
  await mkdir(month, { recursive: true });
  const rows = [
    {
      at: "2026-11-02T00:00:00.000Z",
      kind: "triage",
      environment: "prod",
      ok: true,
      summary: `${SECRET} ${PEM} ${OPAQUE} see cor_hiddeninsummary`,
      incident_id: "inc_demo.01",
      correlation_id: "cor_fromaction01",
      target: { cluster: "demo", namespace: "kafka", resource: "demo-broker-0" },
    },
    {
      at: "2026-11-02T00:01:00.000Z",
      kind: "triage",
      environment: "prod",
      ok: true,
      summary: "clean",
      incident_id: "inc_demo.01",
      correlation_id: "cor_fromaction01",
      target: { resource: SECRET },
    },
    {
      at: "2026-11-02T00:02:00.000Z",
      kind: "triage",
      environment: "prod",
      ok: true,
      summary: "other incident",
      incident_id: "inc_other.02",
      correlation_id: "cor_otherincident1",
      target: { resource: "other-broker-0" },
    },
  ];
  await writeFile(path.join(month, "log.jsonl"), `${rows.map((row) => JSON.stringify(row)).join("\n")}\n`);
  await mkdir(path.join(dir, "decoy-audit"), { recursive: true });
  await writeFile(path.join(dir, "decoy-audit", "2026-12.jsonl"), `${JSON.stringify({
    correlation_id: "cor_auditonly01",
    incident_id: "inc_demo.01",
    summary: "auditsecretvalue",
  })}\n`);
  const recorded = run([
    "memory", "incident", "record",
    "--memory", dir,
    "--id", "inc_demo.01",
    "--env", "prod",
    "--cluster", "demo",
    "--root-cause", "Broker disk filled.",
    "--now", AT,
    "--from-timeline",
    "--json",
  ]);
  assert.equal(recorded.status, 0, recorded.stderr);
  const episode = JSON.parse(recorded.stdout);
  assert.deepEqual(episode.correlation_ids, ["cor_fromaction01"]);
  assert.deepEqual(episode.resources, ["demo-broker-0"]);
  assert.equal(episode.cluster, "demo");
  const stored = await incidentFiles(dir);
  for (const marker of [SECRET, PEM, OPAQUE, "cor_hiddeninsummary", "cor_otherincident1", "cor_auditonly01", "auditsecretvalue", "other-broker-0"]) {
    assert.equal(stored.includes(marker), false, marker);
  }
  assert.match(stored, /cor_fromaction01/);
  assert.match(stored, /demo-broker-0/);
});

test("a secret, PEM header, or opaque token in --root-cause or --id is rejected", async () => {
  const dir = await directory();
  const cases = [
    ["--id", "inc_demo.01", "--root-cause", SECRET],
    ["--id", "inc_demo.01", "--root-cause", PEM],
    ["--id", "inc_demo.01", "--root-cause", `token ${OPAQUE}`],
    ["--id", `inc_${OPAQUE}`, "--root-cause", "Broker disk filled."],
    ["--id", "inc_SYNTHETIC-SECRET-MARKER", "--root-cause", "Broker disk filled."],
  ];
  for (const extra of cases) {
    const result = run([
      "memory", "incident", "record",
      "--memory", dir,
      "--env", "prod",
      "--now", AT,
      ...extra,
    ]);
    assert.equal(result.status, 1, extra.join(" "));
    assert.equal(result.stdout.includes(SECRET), false);
    assert.equal(result.stdout.includes(OPAQUE), false);
    assert.equal(result.stderr.includes(SECRET), false);
    assert.equal(result.stderr.includes(OPAQUE), false);
    assert.equal(result.stderr.includes(PEM), false);
  }
  assert.equal(await incidentFiles(dir), "");
  const tooLong = run([
    "memory", "incident", "record",
    "--memory", dir,
    "--id", "inc_demo.01",
    "--env", "prod",
    "--root-cause", "disk filled ".repeat(40),
    "--now", AT,
  ]);
  assert.equal(tooLong.status, 1);
  assert.equal(await incidentFiles(dir), "");
});

test("a prod query does not return a stg episode", async () => {
  const dir = await directory();
  await recordIncident(dir, episode({
    id: "inc_stg.01",
    environment: "stg",
    finding_keys: [EXACT],
    resources: ["demo-broker-0"],
  }));
  await recordIncident(dir, episode({
    id: "inc_prod.01",
    finding_keys: [EXACT],
    resources: ["demo-broker-0"],
  }));
  const prod = await matchPastIncidents(dir, { environment: "prod", findingKeys: [EXACT], resources: ["demo-broker-0"] });
  assert.deepEqual(prod.map((row) => row.id), ["inc_prod.01"]);
  const listed = run(["memory", "incidents", "--memory", dir, "--env", "prod", "--json"]);
  assert.equal(listed.status, 0, listed.stderr);
  const rows = JSON.parse(listed.stdout);
  assert.deepEqual(rows.map((row) => row.id), ["inc_prod.01"]);
  assert.equal(listed.stdout.includes("inc_stg.01"), false);
  const stg = run(["memory", "incidents", "--memory", dir, "--env", "stg", "--finding-key", EXACT, "--json"]);
  assert.deepEqual(JSON.parse(stg.stdout).map((row) => row.id), ["inc_stg.01"]);
});

test("ranking is deterministic for exact keys, resources, kind, and ties", async () => {
  const dir = await directory();
  const rows = [
    { id: "inc_exact.02", finding_keys: [EXACT], resources: [], resolved_at: "2026-12-01T00:00:00.000Z" },
    { id: "inc_exact.01", finding_keys: [EXACT], resources: [], resolved_at: "2026-12-02T00:00:00.000Z" },
    { id: "inc_tie.b1", finding_keys: [SAME_KIND], resources: ["demo-broker-0"], resolved_at: "2026-11-01T00:00:00.000Z" },
    { id: "inc_tie.a1", finding_keys: [SAME_KIND], resources: ["demo-broker-0"], resolved_at: "2026-11-01T00:00:00.000Z" },
    { id: "inc_kind.01", finding_keys: [SAME_KIND, "other|Pod|not ready: OOMKilled"], resources: [], resolved_at: "2026-10-01T00:00:00.000Z" },
    { id: "inc_res.01", finding_keys: [], resources: ["demo-broker-0"], resolved_at: "2026-09-01T00:00:00.000Z" },
    { id: "inc_none.01", finding_keys: [OTHER_KIND], resources: ["other-broker"], resolved_at: "2026-12-08T00:00:00.000Z" },
    { id: "inc_both.01", finding_keys: [EXACT, SAME_KIND], resources: ["demo-broker-0"], resolved_at: "2026-08-01T00:00:00.000Z" },
  ];
  for (const row of rows) await recordIncident(dir, episode(row));
  const query = {
    environment: "prod",
    findingKeys: [EXACT],
    resources: ["demo-broker-0"],
    limit: 3,
  };
  const ranked = await matchPastIncidents(dir, query);
  assert.deepEqual(ranked.map((row) => [row.id, row.score]), [
    ["inc_both.01", 15],
    ["inc_exact.01", 10],
    ["inc_exact.02", 10],
  ]);
  const again = await matchPastIncidents(dir, query);
  assert.deepEqual(again.map((row) => row.id), ranked.map((row) => row.id));
  const rest = await matchPastIncidents(dir, { ...query, limit: 10 });
  assert.deepEqual(rest.map((row) => [row.id, row.score]), [
    ["inc_both.01", 15],
    ["inc_exact.01", 10],
    ["inc_exact.02", 10],
    ["inc_tie.a1", 5],
    ["inc_tie.b1", 5],
    ["inc_res.01", 4],
    ["inc_kind.01", 1],
  ]);
  assert.equal(rest.some((row) => row.id === "inc_none.01"), false);
  const kindOnly = await matchPastIncidents(dir, {
    environment: "prod",
    findingKeys: ["a|Pod|one", "b|Pod|two"],
    resources: [],
    limit: 10,
  });
  assert.equal(kindOnly.find((row) => row.id === "inc_kind.01").score, 1);
});

test("triage prints past incidents only when a match exists", async () => {
  const [config, incident] = await Promise.all([
    loadJson(new URL("../config/clusters.example.json", import.meta.url)),
    loadJson(new URL("../incidents/example-lag.json", import.meta.url)),
  ]);
  const now = new Date("2026-12-08T08:00:00.000Z");
  const options = {
    config,
    noLlm: true,
    now,
    execImpl: async () => {
      throw new Error("kubectl should not run");
    },
  };
  const baseline = await triage(incident, options);
  const empty = await directory();
  const withEmpty = await triage(incident, { ...options, memoryDir: empty });
  assert.equal(withEmpty.markdown, baseline.markdown);
  assert.equal(baseline.markdown.includes("Past incidents"), false);
  const key = findingKey(baseline.findings[0]);
  const resource = resourceLabel(baseline.findings[0]);
  const stgDir = await directory();
  await recordIncident(stgDir, episode({
    id: "inc_stg.09",
    environment: "stg",
    finding_keys: [key],
    resources: [resource],
    root_cause: "Staging volume was full.",
  }));
  const stgOnly = await triage(incident, { ...options, memoryDir: stgDir });
  assert.equal(stgOnly.markdown, baseline.markdown);
  const demoDir = await directory();
  await recordIncident(demoDir, episode({
    id: "inc_demo.42",
    environment: "demo",
    finding_keys: [key],
    resources: [resource],
    resolved_at: "2026-11-01T01:00:00.000Z",
    root_cause: "The broker was crash-looping on a bad volume.",
  }));
  const matched = await triage(incident, { ...options, memoryDir: demoDir });
  assert.match(matched.markdown, /## Past incidents \(historical — verify live\)/);
  assert.match(matched.markdown, /inc_demo\.42 \[demo\]/);
  assert.match(matched.markdown, /The broker was crash-looping on a bad volume\./);
  const observed = matched.markdown.split("## Observed")[1].split("## ")[0];
  assert.equal(observed.includes("inc_demo.42"), false);
  assert.equal(observed.includes("crash-looping"), false);
  assert.equal(baseline.markdown.includes("Past incidents"), false);
});
