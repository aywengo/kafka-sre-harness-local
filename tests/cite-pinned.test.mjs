// triage --cite and health --cite against the pinned loopback verifier.
// A service that does not start fails the test. Nothing here skips, and a
// scripted stand-in is not wired in.

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { chmod, mkdir, mkdtemp, readFile, readdir, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { ONTOLOGY_PIN } from "../src/ontology-pin.mjs";
import { startPinnedVerifier } from "./pinned-verifier.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const EXAMPLE = "config/clusters.example.json";
const INCIDENT = "incidents/example-lag.json";
const ONTOLOGY_COMMIT = "97b7c5fec8ea7598efd30608c633089a6e914057";
const LOOKUPS = ["lookup_kb", "plan_diagnostics", "lookup_fact_frames"];

const REPORT_HEADINGS = [
  "## What was reported",
  "## Observed",
  "## Findings",
  "## Cited",
  "## Hypothesis",
  "## Not checked",
  "## Model",
];

const REFUSED = /--cite is local only: a report that cites the local overlay stays in the local outbox\./;

function section(markdown, heading) {
  const lines = markdown.split("\n");
  const start = lines.findIndex((line) => line === `## ${heading}`);
  if (start === -1) return "";
  const body = [];
  for (let index = start + 1; index < lines.length; index += 1) {
    if (lines[index].startsWith("## ")) break;
    body.push(lines[index]);
  }
  return body.join("\n");
}

function assertReportHeadings(stdout) {
  const found = stdout.split("\n").filter((line) => REPORT_HEADINGS.includes(line));
  assert.deepEqual(found, REPORT_HEADINGS);
}

// A Cited record, or a Not checked line that names the lookup the service answered.
// The boilerplate for a run that never asked the verifier does not count.
function assertLookup(stdout, label) {
  assertReportHeadings(stdout);
  assert.match(stdout, /^## Cited$/m, label);
  assert.doesNotMatch(stdout, /The knowledge base was not asked/, label);
  assert.doesNotMatch(stdout, /did not answer on loopback/, label);
  const cited = section(stdout, "Cited");
  const missed = section(stdout, "Not checked");
  const realCitation = cited.split("\n").some((line) => line.startsWith("- ") && !line.includes("Nothing was cited"));
  const named = /lookup_kb|lookup_fact_frames|plan_diagnostics/.test(missed)
    || /no record the report can cite|No knowledge base is loaded/.test(missed);
  assert.ok(realCitation || named, `${label}\n--- cited ---\n${cited}\n--- not checked ---\n${missed}`);
}

async function writtenText(dir) {
  const names = await readdir(dir);
  const parts = [];
  for (const name of names) {
    try {
      parts.push(await readFile(path.join(dir, name), "utf8"));
    } catch {
      // A subdirectory is not a record.
    }
  }
  return parts.join("\n");
}

async function layout() {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-cite-"));
  const bin = path.join(dir, "bin");
  await mkdir(bin);
  await mkdir(path.join(dir, "outbox"));
  await mkdir(path.join(dir, "memory"));
  await mkdir(path.join(dir, "audit"));
  const script = `#!/bin/sh
printf '%s\\n' "$(basename "$0") $*" >> "$CITE_CALLS"
name=$(basename "$0")
if [ "$name" = "kubectl" ]; then
  printf '%s\\n' '{"apiVersion":"v1","kind":"List","items":[]}'
  exit 0
fi
exit 1
`;
  for (const name of ["kubectl", "gcloud", "oc", "helm"]) {
    const file = path.join(bin, name);
    await writeFile(file, script);
    await chmod(file, 0o755);
  }
  return {
    dir,
    bin,
    calls: path.join(dir, "calls.log"),
    outbox: path.join(dir, "outbox"),
    memory: path.join(dir, "memory"),
    audit: path.join(dir, "audit"),
    lock: path.join(dir, "loop.lock"),
  };
}

function envFor(ctx, serviceUrl) {
  const env = { ...process.env };
  delete env.SLACK_TOKEN;
  delete env.SLACK_WEBHOOK_URL;
  delete env.KAFKA_SRE_MEMORY;
  env.PATH = `${ctx.bin}${path.delimiter}${env.PATH ?? ""}`;
  env.CITE_CALLS = ctx.calls;
  env.KAFKA_SRE_AUDIT = ctx.audit;
  env.KAFKA_SRE_VERIFIER_URL = serviceUrl;
  env.KAFKA_SRE_VERIFIER_TIMEOUT_MS = "20000";
  env.KAFKA_SRE_VERIFIER_MAX_RETRIES = "0";
  env.GIT_TERMINAL_PROMPT = "0";
  return env;
}

async function run(ctx, serviceUrl, args, timeoutMs = 60000) {
  await writeFile(ctx.calls, "");
  const child = spawn(process.execPath, ["src/cli.mjs", ...args], { cwd: root, env: envFor(ctx, serviceUrl) });
  let stdout = "";
  let stderr = "";
  child.stdout.setEncoding("utf8");
  child.stderr.setEncoding("utf8");
  child.stdout.on("data", (chunk) => { stdout += chunk; });
  child.stderr.on("data", (chunk) => { stderr += chunk; });
  const result = await new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      child.kill("SIGKILL");
      reject(new Error(`timeout ${args.join(" ")}\n${stdout}\n${stderr}`));
    }, timeoutMs);
    child.on("close", (code) => {
      clearTimeout(timer);
      resolve({ code, stdout, stderr });
    });
  });
  result.calls = await readFile(ctx.calls, "utf8");
  return result;
}

test("triage --cite and health --cite ask the pinned verifier, and any other delivery is refused", { timeout: 600000 }, async () => {
  const service = await startPinnedVerifier();
  const ctx = await layout();
  try {
    const base = ["--config", EXAMPLE, "--no-llm", "--cite", "--max-retries", "0", "--outbox", ctx.outbox, "--memory", ctx.memory, "--audit", ctx.audit, "--lock", ctx.lock];
    for (const deliver of ["slack", "email", "teams", "local,slack"]) {
      const refused = await run(ctx, service.url, ["triage", "--file", INCIDENT, ...base, "--deliver", deliver]);
      assert.equal(refused.code, 1, refused.stderr);
      assert.match(refused.stderr, REFUSED);
      assert.equal(refused.calls, "", deliver);
      const health = await run(ctx, service.url, ["health", "--cluster", "demo", ...base, "--deliver", deliver]);
      assert.equal(health.code, 1, health.stderr);
      assert.match(health.stderr, REFUSED);
      assert.equal(health.calls, "", `health ${deliver}`);
    }

    const incident = JSON.parse(await readFile(path.join(root, INCIDENT), "utf8"));
    incident.deliver = "slack";
    const slackFile = path.join(ctx.dir, "deliver-slack.json");
    await writeFile(slackFile, JSON.stringify(incident));
    const fromFile = await run(ctx, service.url, ["triage", "--file", slackFile, ...base]);
    assert.equal(fromFile.code, 1, fromFile.stderr);
    assert.match(fromFile.stderr, REFUSED);
    assert.equal(fromFile.calls, "");

    const symptom = JSON.parse(await readFile(path.join(root, INCIDENT), "utf8"));
    symptom.symptom = "ksre:symptom/consumer-lag-spike";
    const symptomFile = path.join(ctx.dir, "symptom-lag.json");
    await writeFile(symptomFile, JSON.stringify(symptom));
    const triage = await run(ctx, service.url, ["triage", "--file", symptomFile, ...base, "--deliver", "local"], 90000);
    assert.equal(triage.code, 0, triage.stderr);
    assert.match(triage.stdout, /Cluster read: fixture/);
    assert.match(triage.stdout, /Consumer lag was not read\. This harness does not run kafka-consumer-groups\./);
    assert.doesNotMatch(triage.stdout, /lag(?:uage)?\s*(?:of|is|=|:)\s*\d+/i);
    assert.equal(triage.calls, "");
    assertLookup(triage.stdout, "triage");
    const heard = `${triage.stdout}\n${service.stderr()}`;
    for (const tool of LOOKUPS) assert.match(heard, new RegExp(tool), heard.slice(-3000));

    const health = await run(ctx, service.url, ["health", "--cluster", "demo", ...base, "--deliver", "local"], 90000);
    assert.equal(health.code, 0, health.stderr);
    assert.match(health.calls, /^kubectl /m);
    assert.equal(health.calls.includes(new URL(service.url).port), false);
    assertLookup(health.stdout, "health");

    const auditText = await writtenText(ctx.audit);
    const rows = auditText.split("\n").filter((line) => line.startsWith("{")).map((line) => JSON.parse(line));
    const released = rows.filter((row) => row.event === "report");
    assert.equal(released.length >= 2, true, auditText);
    assert.match(auditText, new RegExp(ONTOLOGY_COMMIT));
    for (const row of released) {
      // The configured identity: an unreleased commit of 0.4.0, which names no release tag.
      assert.equal(row.service.pin_status, "unreleased-commit");
      assert.equal(row.service.pin_status, ONTOLOGY_PIN.pin_status);
      assert.equal(row.service.release_tag, null);
      assert.equal(row.service.release_tag, ONTOLOGY_PIN.release_tag);
      assert.equal(row.service.stale, false);
      assert.equal(row.ontology.git_commit, ONTOLOGY_COMMIT);
      assert.equal(row.ontology.bundle_digest, ONTOLOGY_PIN.bundle_digest);
    }
  } finally {
    service.stop();
  }
});
