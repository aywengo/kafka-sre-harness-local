import assert from "node:assert/strict";
import http from "node:http";
import { mkdtemp, mkdir, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import {
  collectStatus,
  createDashboardServer,
  listSlackDrafts,
  markSlackReviewed,
  probeModels,
  modelState,
  harnessSummary,
  codeFreshness,
  createBundle,
  readReport,
  renderReportPage,
  fetchOpenJiras,
  findingsCountFrom,
  severityOf,
  renderDashboard,
  extractFindings,
  summarizeFindingLines,
  runHealthCheck,
  runConnectAction,
  findingNoteLabel,
  parseAgentNotes,
  recordNote,
  recentKnowledge,
  notePacket,
  NOTE_SYSTEM_PROMPT,
  digestPacket,
  DIGEST_SYSTEM_PROMPT,
  extractSection,
  taskModelOptions,
} from "../src/dashboard.mjs";
import { applyTidy, noteIds, parseTidy, tidyPacket, TIDY_SYSTEM_PROMPT } from "../src/dashboard.mjs";
import { STATE_BRIEF_SYSTEM_PROMPT } from "../src/state-brief.mjs";
import { decodePrefill } from "../src/debug.mjs";
import { readFile as readFileRaw } from "node:fs/promises";
import { buildBundle } from "../src/bundle.mjs";
import { outboundNoteText, noteLifecycle } from "../src/memory.mjs";
import { collectEnvironmentDay, renderEnvironmentDay } from "../src/journal.mjs";
import { addAgentNote, appendAck, appendDecision, appendFlag, appendNoteEvent, curateFlags, listActiveAcks, listOpenFlags, promoteNote, readNotes } from "../src/memory.mjs";
import { summarize } from "../src/llm.mjs";
import { listProfiles, modelRequestOptions, normalizeLlmConfig, readSelection, writeSelection } from "../src/models.mjs";
import { causeKey, groupFindings } from "../src/findings.mjs";
import { collectKnowledge, renderKnowledgePage } from "../src/knowledge-page.mjs";
import { readdir as readdirFile, unlink as unlinkFile, utimes } from "node:fs/promises";

const NOW = new Date("2026-11-20T18:00:00.000Z");

async function fixture() {
  const root = await mkdtemp(path.join(tmpdir(), "kafka-sre-dash-"));
  const configPath = path.join(root, "clusters.json");
  const schedulesPath = path.join(root, "schedules.json");
  const statePath = path.join(root, "state.json");
  const memoryPath = path.join(root, "memory");
  const outboxPath = path.join(root, "outbox");
  await mkdir(path.join(memoryPath, "actions", "2026-11"), { recursive: true });
  await mkdir(outboxPath, { recursive: true });
  await writeFile(configPath, JSON.stringify({
    environments: [
      { name: "demo", trust: "ask", kubeContext: "kind-strimzi", namespace: "kafka" },
      { name: "prod", trust: "read-only", kubeContext: "prod-strimzi", namespace: "kafka" },
    ],
  }), "utf8");
  // Knowledge is off unless config/dashboard.json turns it on; most of these tests are about it.
  await writeFile(path.join(root, "dashboard.json"), JSON.stringify({ features: { knowledge: true } }), "utf8");
  await writeFile(schedulesPath, JSON.stringify({
    schedules: [
      { id: "demo-health", every: "15m", cluster: "demo", playbook: "strimzi-health", deliver: ["local"] },
    ],
  }), "utf8");
  await writeFile(statePath, JSON.stringify({
    "demo-health": "2026-11-20T17:45:00.000Z",
  }), "utf8");
  await writeFile(path.join(memoryPath, "actions", "2026-11", "log.jsonl"), `${JSON.stringify({
    at: "2026-11-20T17:45:00.000Z",
    kind: "health",
    source: "cli",
    environment: "demo",
    ok: true,
    summary: "strimzi-health live findings 0",
    ref: "outbox/demo.md",
  })}\n`, "utf8");
  await writeFile(path.join(outboxPath, "slack-C1-200.000100.md"), [
    "# Slack draft",
    "",
    "Status: not sent",
    "When: 2026-11-20T18:00:00.000+01:00 Europe/Warsaw",
    "Conversation: C1 alerts",
    "Kind: mention",
    "From: U2",
    "",
    "## Message",
    "",
    "demo broker restarted",
    "",
  ].join("\n"), "utf8");
  await writeFile(path.join(outboxPath, "slack-C1-200.000050.md"), [
    "# Slack draft",
    "",
    "Status: reviewed",
    "When: earlier",
    "Conversation: C1 alerts",
    "Kind: mention",
    "",
    "## Message",
    "",
    "old",
    "",
  ].join("\n"), "utf8");
  return { configPath, schedulesPath, statePath, memoryPath, outboxPath };
}

test("status snapshot covers harness loops drafts and skips unset jira", async () => {
  const paths = await fixture();
  const status = await collectStatus({
    ...paths,
    now: NOW,
    env: {},
    fetchImpl: async () => {
      throw new Error("network should stay quiet");
    },
  });
  assert.equal(status.harness.clusters, "ok");
  assert.equal(status.harness.schedules, "ok");
  assert.equal(status.harness.memory, "ok");
  assert.equal(status.harness.outbox, "ok");
  assert.equal(status.harness.slackToken, false);
  assert.equal(status.models.configured, false);
  assert.equal(status.jira.configured, false);
  assert.equal(status.loops.length, 2);
  const demo = status.loops.find((row) => row.scheduleId === "demo-health");
  assert.equal(demo.environment, "demo");
  assert.equal(demo.trust, "ask");
  assert.match(demo.last.summary, /strimzi-health live/);
  assert.equal(status.drafts.length, 1);
  assert.equal(status.drafts[0].file, "slack-C1-200.000100.md");
  assert.match(status.drafts[0].message, /demo broker restarted/);
});

test("model probe lists the server's ids, and makes one request", async () => {
  const calls = [];
  const result = await probeModels(
    { LOCAL_LLM_BASE_URL: "http://127.0.0.1:11434/v1", LOCAL_LLM_MODEL: "qwen" },
    async (url) => {
      calls.push(String(url));
      return { ok: true, async json() { return { data: [{ id: "qwen" }, { id: "other" }] }; } };
    },
  );
  assert.equal(result.present, true);
  assert.deepEqual(result.models, ["qwen", "other"]);
  assert.equal(calls.length, 1, "no second request for a load list nobody shows");
  assert.equal(calls[0].endsWith("/models"), true);
});

test("modelState is green only when the configured model is listed, red when configured but failing, gray when unset", async () => {
  const probe = (env, fetchImpl) => probeModels(env, fetchImpl);
  const listing = (ids) => async () => ({ ok: true, async json() { return { data: ids.map((id) => ({ id })) }; } });
  const env = { LOCAL_LLM_BASE_URL: "http://127.0.0.1:8000/v1", LOCAL_LLM_MODEL: "kafka-sre" };

  const ok = modelState(await probe(env, listing(["kafka-sre", "other"])));
  assert.deepEqual([ok.state, ok.label], ["ok", "kafka-sre"]);

  const missing = modelState(await probe(env, listing(["other"])));
  assert.deepEqual([missing.state, missing.label], ["bad", "kafka-sre"]);
  assert.match(missing.detail, /Configured model kafka-sre is absent from \/models/);

  const empty = modelState(await probe(env, listing([])));
  assert.equal(empty.state, "bad", "a server that lists nothing is not healthy");

  const unauthorized = modelState(await probe(env, async () => ({ ok: false, status: 401, async json() { return {}; } })));
  assert.equal(unauthorized.state, "bad");
  assert.match(unauthorized.detail, /Models HTTP 401/, "a wrong or missing API key shows up as red, with the reason on hover");

  const down = modelState(await probe(env, async () => { throw new Error("ECONNREFUSED"); }));
  assert.equal(down.state, "bad");
  assert.match(down.detail, /not reached/);

  const remote = modelState(await probe({ LOCAL_LLM_BASE_URL: "https://api.example.com/v1", LOCAL_LLM_MODEL: "x" }, listing(["x"])));
  assert.equal(remote.state, "bad", "a URL that is not on this machine is refused, which is a failure");

  const unset = modelState(await probe({}, listing([])));
  assert.deepEqual([unset.state, unset.label], ["unconfigured", "No model configured"]);
});

test("jira stays skipped until credentials exist and then uses search/jql", async () => {
  const skipped = await fetchOpenJiras({}, async () => {
    throw new Error("should not call");
  });
  assert.equal(skipped.configured, false);
  const calls = [];
  const result = await fetchOpenJiras(
    {
      JIRA_BASE_URL: "https://example.atlassian.net",
      JIRA_EMAIL: "ops@example.com",
      JIRA_API_TOKEN: "secret-token",
    },
    async (url, init) => {
      calls.push({ href: String(url), method: init.method, auth: init.headers.authorization, body: init.body });
      return {
        ok: true,
        async json() {
          return {
            issues: [{
              key: "KAFKA-1",
              fields: {
                summary: "lag",
                status: { name: "Open" },
                updated: "2026-11-20T17:00:00.000Z",
              },
            }],
          };
        },
      };
    },
  );
  assert.equal(result.issues[0].key, "KAFKA-1");
  assert.match(result.issues[0].url, /\/browse\/KAFKA-1$/);
  assert.equal(calls[0].method, "POST");
  assert.match(calls[0].href, /\/rest\/api\/3\/search\/jql$/);
  assert.match(calls[0].auth, /^Basic /);
  assert.equal(calls[0].body.includes("secret-token"), false);
  assert.equal(calls[0].href.includes("secret-token"), false);
});

test("mark reviewed rewrites only an outbox slack draft", async () => {
  const paths = await fixture();
  const file = await markSlackReviewed(paths.outboxPath, "slack-C1-200.000100.md");
  assert.match(file, /slack-C1-200\.000100\.md$/);
  const status = await collectStatus({
    ...paths,
    now: NOW,
    env: {},
    fetchImpl: async () => ({ ok: false, status: 500, async json() { return {}; } }),
  });
  assert.equal(status.drafts.length, 0);
  await assert.rejects(
    () => markSlackReviewed(paths.outboxPath, "../clusters.json"),
    /invalid|outside/,
  );
});

test("dashboard server binds loopback and serves status", async () => {
  const paths = await fixture();
  const server = createDashboardServer({
    host: "127.0.0.1",
    paths,
    env: {},
    fetchImpl: async () => ({ ok: false, status: 500, async json() { return {}; } }),
    now: () => NOW,
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address();
  try {
    const page = await fetch(`http://127.0.0.1:${port}/`);
    const html = await page.text();
    assert.equal(page.status, 200);
    assert.match(html, /kafka-sre dashboard/);
    assert.match(html, /demo broker restarted/);
    const api = await fetch(`http://127.0.0.1:${port}/api/status`);
    const json = await api.json();
    assert.equal(json.loops[0].environment, "demo");
    const reviewed = await fetch(`http://127.0.0.1:${port}/api/review`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ file: "slack-C1-200.000100.md" }),
    });
    assert.equal(reviewed.status, 200);
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
  assert.throws(
    () => createDashboardServer({ host: "0.0.0.0", paths }),
    /loopback/,
  );
});

test("findingsCountFrom reads the count out of an action summary", () => {
  assert.equal(findingsCountFrom("strimzi-health live findings 0"), 0);
  assert.equal(findingsCountFrom("strimzi-health live findings 3"), 3);
  assert.equal(findingsCountFrom(""), 0);
  assert.equal(findingsCountFrom(undefined), 0);
});

test("severityOf is green/orange/red/gray from the last action", () => {
  assert.equal(severityOf({ last: null }), "unknown");
  assert.equal(severityOf({ last: { ok: false, summary: "strimzi-health unread findings 0" } }), "bad");
  assert.equal(severityOf({ last: { ok: true, summary: "strimzi-health live findings 0" } }), "ok");
  assert.equal(severityOf({ last: { ok: true, summary: "strimzi-health live findings 2" } }), "warn");
});

test("renderDashboard shows a status dot and label per environment", () => {
  const html = renderDashboard({
    at: NOW.toISOString(),
    when: "2026-11-20T18:00:00+00:00",
    harness: { node: "v20", clusters: "ok", schedules: "ok", state: "ok", memory: "ok", outbox: "ok", slackToken: false, kubectl: true },
    models: { configured: false, reason: "LOCAL_LLM_BASE_URL is unset.", model: "local", models: [], load: [] },
    loops: [
      { environment: "stg", trust: "ask", scheduleId: "stg-health", lastSuccess: "2026-11-20T17:45:00.000Z", due: false, last: { at: "2026-11-20T17:45:00.000Z", summary: "strimzi-health live findings 0", ok: true } },
      { environment: "prod", trust: "read-only", scheduleId: "prod-health", lastSuccess: "", due: true, last: { at: "2026-11-20T17:00:00.000Z", summary: "strimzi-health live findings 2", ok: true } },
      { environment: "dev", trust: "allow-all", scheduleId: "", lastSuccess: "", due: false, last: null },
    ],
    jira: { configured: false, reason: "unset" },
    drafts: [],
    flags: [],
    proposals: [],
  });
  assert.match(html, /All good/);
  assert.match(html, /Warnings/);
  assert.match(html, /No check yet/);
  assert.match(html, /2 findings/);
  // Jira is unconfigured in this snapshot; the whole pane should be hidden,
  // not shown empty with an "unset" reason row.
  assert.equal(html.includes("Open Jiras"), false);
});

test("renderDashboard shows the Open Jiras pane once Jira is configured", () => {
  const base = {
    at: NOW.toISOString(),
    when: "2026-11-20T18:00:00+00:00",
    harness: { node: "v20", clusters: "ok", schedules: "ok", state: "ok", memory: "ok", outbox: "ok", slackToken: false, kubectl: true },
    models: { configured: false, reason: "LOCAL_LLM_BASE_URL is unset.", model: "local", models: [], load: [] },
    loops: [],
    drafts: [],
    flags: [],
    proposals: [],
  };
  const configured = renderDashboard({ ...base, jira: { configured: true, reason: "", issues: [] } });
  assert.match(configured, /Open Jiras/);

  const erroring = renderDashboard({ ...base, jira: { configured: true, reason: "Jira returned HTTP 401.", issues: [] } });
  assert.match(erroring, /Open Jiras/);
  assert.match(erroring, /Jira returned HTTP 401\./);
});

test("extractFindings reads the Findings section and drops the no-findings placeholder", () => {
  const report = [
    "# Triage demo",
    "",
    "## Observed",
    "",
    "- Kafka demo version 4.0.0, Ready=True",
    "",
    "## Findings",
    "",
    "- KafkaConnector sink-a Ready=True, connector state RUNNING, tasks not ready: task-0 FAILED",
    "- KafkaConnector sink-b Ready=True, connector state RUNNING, tasks not ready: task-1 FAILED",
    "",
    "## Not checked",
    "",
    "- Broker under-replication was not counted from Kafka itself.",
    "",
  ].join("\n");
  assert.deepEqual(extractFindings(report), [
    "KafkaConnector sink-a Ready=True, connector state RUNNING, tasks not ready: task-0 FAILED",
    "KafkaConnector sink-b Ready=True, connector state RUNNING, tasks not ready: task-1 FAILED",
  ]);

  const clean = [
    "# Triage demo",
    "",
    "## Findings",
    "",
    "- No failing condition was present in the collected facts.",
    "",
    "## Not checked",
    "",
  ].join("\n");
  assert.deepEqual(extractFindings(clean), []);
  for (const line of [
    "The cluster could not be read, so nothing can be concluded.",
    "The result is incomplete. See Not checked.",
  ]) {
    assert.deepEqual(extractFindings(`## Findings\n\n- ${line}\n`), []);
  }
  assert.deepEqual(extractFindings("no findings heading here"), []);
});

test("summarizeFindingLines rolls findings up into one sentence by resource kind", () => {
  assert.equal(summarizeFindingLines([]), "");
  const sentence = summarizeFindingLines([
    "KafkaConnector sink-a tasks not ready: task-0 FAILED",
    "KafkaConnector sink-b tasks not ready: task-1 FAILED",
    "Pod demo-broker-0 phase Running, not ready: kafka CrashLoopBackOff",
  ]);
  assert.match(sentence, /^3 findings: /);
  assert.match(sentence, /2 KafkaConnector task\(s\) not ready/);
  assert.match(sentence, /1 pod\(s\) not ready/);
});

test("collectStatus attaches the Findings list from the referenced report file", async () => {
  const paths = await fixture();
  const reportFile = path.join(paths.outboxPath, "demo.md");
  await writeFile(reportFile, [
    "# Triage demo",
    "",
    "## Findings",
    "",
    "- KafkaConnector sink-a tasks not ready: task-0 FAILED",
    "",
    "## Not checked",
    "",
  ].join("\n"), "utf8");
  await writeFile(path.join(paths.memoryPath, "actions", "2026-11", "log.jsonl"), `${JSON.stringify({
    at: "2026-11-20T17:45:00.000Z",
    kind: "health",
    source: "cli",
    environment: "demo",
    ok: true,
    summary: "strimzi-health live findings 1",
    ref: reportFile,
  })}\n`, "utf8");
  const status = await collectStatus({
    ...paths,
    now: NOW,
    env: {},
    fetchImpl: async () => {
      throw new Error("network should stay quiet");
    },
  });
  const demo = status.loops.find((row) => row.environment === "demo");
  assert.deepEqual(demo.last.findings, ["KafkaConnector sink-a tasks not ready: task-0 FAILED"]);
});

const EMPTY_KUBE = async () => ({ stdout: JSON.stringify({ items: [] }) });

test("runHealthCheck triages a known environment, writes the outbox, and records the action", async () => {
  const paths = await fixture();
  const report = await runHealthCheck({
    cluster: "demo",
    configPath: paths.configPath,
    outboxPath: paths.outboxPath,
    memoryPath: paths.memoryPath,
    now: NOW,
    execImpl: EMPTY_KUBE,
    fetchImpl: async () => {
      throw new Error("network should stay quiet");
    },
  });
  assert.equal(report.cluster, "demo");
  assert.equal(report.clusterRead, "live");
  assert.equal(report.source, "dashboard");
  // A dashboard-triggered check skips the local model by default, so it
  // cannot block the page for however long oMLX takes on a given run.
  assert.equal(report.model.used, false);
  assert.match(report.model.reason, /no-llm|Skipped/i);

  const status = await collectStatus({ ...paths, now: NOW, env: {}, fetchImpl: async () => { throw new Error("quiet"); } });
  const demo = status.loops.find((row) => row.environment === "demo");
  assert.match(demo.last.summary, /strimzi-health live findings 0/);
  assert.equal(demo.last.ok, true);

  const written = await readFileRaw(demo.last.ref, "utf8");
  assert.match(written, /# Triage demo/);
});

test("runHealthCheck can opt into the local model with noLlm: false", async () => {
  const paths = await fixture();
  let fetched = false;
  const report = await runHealthCheck({
    cluster: "demo",
    configPath: paths.configPath,
    outboxPath: paths.outboxPath,
    memoryPath: paths.memoryPath,
    now: NOW,
    execImpl: EMPTY_KUBE,
    noLlm: false,
    llm: {
      baseUrl: "http://127.0.0.1:1",
      fetchImpl: async () => {
        fetched = true;
        return { ok: true, async json() { return { choices: [{ message: { content: "ok" } }] }; } };
      },
    },
  });
  assert.equal(fetched, true);
  assert.equal(report.model.used, true);
});

test("runHealthCheck refuses an unknown cluster without touching kubectl", async () => {
  const paths = await fixture();
  let called = false;
  await assert.rejects(
    () => runHealthCheck({
      cluster: "not-a-real-cluster",
      configPath: paths.configPath,
      outboxPath: paths.outboxPath,
      memoryPath: paths.memoryPath,
      now: NOW,
      execImpl: async () => { called = true; return { stdout: "{}" }; },
    }),
    /Unknown environment/,
  );
  assert.equal(called, false);
});

test("runConnectAction runs the configured command for one environment and records it", async () => {
  const paths = await fixture();
  await writeFile(paths.configPath, JSON.stringify({
    environments: [
      { name: "stg", kubeContext: "stg-ctx", connect: { command: "/opt/activate.sh", args: ["-project", "stg-example"] } },
      { name: "demo", kubeContext: "kind-strimzi" },
    ],
  }), "utf8");
  const calls = [];
  const result = await runConnectAction({
    cluster: "stg",
    configPath: paths.configPath,
    memoryPath: paths.memoryPath,
    now: NOW,
    execImpl: async (command, args) => {
      calls.push([command, ...args]);
      return { stdout: "Tunnel established.\n", stderr: "" };
    },
  });
  assert.equal(result.ok, true);
  assert.deepEqual(calls, [["/opt/activate.sh", "-project", "stg-example"]]);

  await assert.rejects(
    () => runConnectAction({ cluster: "demo", configPath: paths.configPath, memoryPath: paths.memoryPath, now: NOW }),
    /no connect command configured/,
  );
  await assert.rejects(
    () => runConnectAction({ cluster: "nope", configPath: paths.configPath, memoryPath: paths.memoryPath, now: NOW }),
    /Unknown environment/,
  );
});

test("collectStatus lists only environments with a connect command, and only their cards get a Reconnect icon", async () => {
  const paths = await fixture();
  await writeFile(paths.configPath, JSON.stringify({
    environments: [
      { name: "stg", kubeContext: "stg-ctx", connect: { command: "/opt/activate.sh" } },
      { name: "demo", kubeContext: "kind-strimzi" },
    ],
  }), "utf8");
  const status = await collectStatus({ ...paths, now: NOW, env: {}, fetchImpl: async () => { throw new Error("quiet"); } });
  assert.deepEqual(status.connectableEnvironments, ["stg"]);
  const html = renderDashboard(status);
  assert.match(html, /class="icon-btn connect-btn" data-environment="stg"/, "stg has a connect command");
  assert.equal(/connect-btn" data-environment="demo"/.test(html), false, "demo has none, so no icon");
  assert.match(html, /class="icon-btn check-btn" data-environment="stg"/, "every environment can be checked");
  assert.match(html, /class="icon-btn check-btn" data-environment="demo"/);

  await writeFile(paths.configPath, JSON.stringify({
    environments: [{ name: "demo", kubeContext: "kind-strimzi" }],
  }), "utf8");
  const plain = await collectStatus({ ...paths, now: NOW, env: {}, fetchImpl: async () => { throw new Error("quiet"); } });
  assert.deepEqual(plain.connectableEnvironments, []);
  const plainHtml = renderDashboard(plain);
  assert.equal(plainHtml.includes("connect-btn\" data-environment"), false, "no environment has one, so there is no Reconnect icon at all");
  assert.match(plainHtml, /class="icon-btn check-btn" data-environment="demo"/);
});

test("POST /api/connect runs only the configured command and ignores one in the request", async () => {
  const paths = await fixture();
  await writeFile(paths.configPath, JSON.stringify({
    environments: [
      { name: "stg", kubeContext: "stg-ctx", connect: { command: "/opt/activate.sh", args: ["-project", "stg-example"] } },
      { name: "demo", kubeContext: "kind-strimzi" },
    ],
  }), "utf8");
  const calls = [];
  const server = createDashboardServer({
    host: "127.0.0.1",
    paths,
    env: {},
    execImpl: async (command, args) => {
      calls.push([command, ...args]);
      return { stdout: "Tunnel established.\n", stderr: "" };
    },
    fetchImpl: async () => { throw new Error("quiet"); },
    now: () => NOW,
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address();
  try {
    const post = (body) => fetch(`http://127.0.0.1:${port}/api/connect`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(body),
    });

    const ok = await post({ cluster: "stg", command: "/bin/echo", args: ["pwned"] });
    assert.equal(ok.status, 200);
    assert.equal((await ok.json()).ok, true);
    assert.deepEqual(calls, [["/opt/activate.sh", "-project", "stg-example"]]);

    const none = await post({ cluster: "demo" });
    assert.equal(none.status, 400);
    assert.equal(calls.length, 1, "an environment without connect must not run anything");
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
});

test("a held loop lock makes Run and Reconnect answer 409, shows in status, and renders a notice", async () => {
  const paths = await fixture();
  await writeFile(paths.configPath, JSON.stringify({
    environments: [
      { name: "stg", kubeContext: "stg-ctx", connect: { command: "/opt/activate.sh" } },
      { name: "demo", kubeContext: "kind-strimzi" },
    ],
  }), "utf8");
  const lockPath = path.join(path.dirname(paths.configPath), "state", "loop.lock");
  const withLock = { ...paths, lockPath };
  let ran = 0;
  const server = createDashboardServer({
    host: "127.0.0.1",
    paths: withLock,
    env: {},
    execImpl: async () => { ran += 1; return { stdout: JSON.stringify({ items: [] }), stderr: "" }; },
    fetchImpl: async () => { throw new Error("quiet"); },
    now: () => new Date(),
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address();
  const post = (route, body) => fetch(`http://127.0.0.1:${port}${route}`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body),
  });
  try {
    // Free: a check runs and the lock is released afterwards.
    const free = await post("/api/check", { cluster: "demo" });
    assert.equal(free.status, 200);
    assert.equal((await (await fetch(`http://127.0.0.1:${port}/api/status`)).json()).loopLock, null);

    // Held by another loop (this process, so certainly alive).
    const { acquireLoopLock } = await import("../src/lock.mjs");
    const lock = await acquireLoopLock(lockPath, { owner: "tick" });
    const before = ran;
    const check = await post("/api/check", { cluster: "demo" });
    assert.equal(check.status, 409);
    const checkBody = await check.json();
    assert.equal(checkBody.busy, true);
    const connect = await post("/api/connect", { cluster: "stg" });
    assert.equal(connect.status, 409);
    assert.equal(ran, before, "a refused request must not touch the cluster or run the script");

    const status = await (await fetch(`http://127.0.0.1:${port}/api/status`)).json();
    assert.equal(status.loopLock.owner, "tick");
    await lock.release();

    const after = await post("/api/check", { cluster: "demo" });
    assert.equal(after.status, 200, "free again once the holder releases");
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
});

// The page's own client code between two marker comments, so a test runs what
// the browser runs rather than a copy of it.
function pageBlock(html, name) {
  const script = [...html.matchAll(/<script>([\s\S]*?)<\/script>/g)].map((m) => m[1]).find((text) => text.includes(`// <${name}>`));
  assert.ok(script, `the page carries the ${name} code`);
  return script.slice(script.indexOf(`// <${name}>`), script.indexOf(`// </${name}>`));
}

function pageFor(extra = {}) {
  return renderDashboard({
    at: NOW.toISOString(), when: "2026-11-20T18:00:00+00:00",
    harness: { node: "v20", clusters: "ok", schedules: "ok", state: "ok", memory: "ok", outbox: "ok", slackToken: false, kubectl: true },
    models: { configured: false, reason: "x", model: "local", present: false, models: [] },
    loops: [{
      environment: "stg", trust: "ask", scheduleId: "stg-health", cadence: "every 15m", lastSuccess: "", due: false,
      last: { at: "2026-11-20T17:45:00.000Z", ok: true, summary: "strimzi-health live findings 1", findings: ["KafkaConnector a-b tasks not ready: task-0 FAILED"] },
    }],
    jira: { configured: false, reason: "unset" }, drafts: [], flags: [], proposals: [], features: { knowledge: true },
    connectableEnvironments: ["stg"], loopLock: null,
    ...extra,
  });
}

test("a live update replaces only the live parts, restores open panes, and waits while an action runs", async () => {
  const code = pageBlock(pageFor(), "live");
  const element = (live, innerHTML) => ({ live, innerHTML, getAttribute: () => live });
  const loops = element("loops", "old loops");
  const status = element("status", "same status");
  const stranger = element("unknown", "not on this page");
  const fresh = [element("loops", "new loops"), element("status", "same status"), stranger];
  const restored = [];
  const fetched = [];
  const run = (state) => new Function(
    "document", "location", "fetch", "DOMParser", "restoreOpen", "setInterval", "state",
    `${code}; state.liveUpdate = liveUpdate; let actionsInFlight = 0; return liveUpdate;`.replace("let actionsInFlight = 0;", ""),
  );
  const env = {
    document: {
      hidden: false,
      addEventListener() {},
      querySelector: (selector) => ({ '[data-live="loops"]': loops, '[data-live="status"]': status })[selector] ?? null,
    },
    location: { pathname: "/", search: "" },
    fetch: async (url) => { fetched.push(url); return { ok: true, text: async () => "<html>" }; },
    DOMParser: class { parseFromString() { return { querySelectorAll: () => fresh }; } },
    restoreOpen: (root) => restored.push(root.live),
  };
  // actionsInFlight lives in the page's outer script; give the block its own.
  const make = (inFlight) => new Function(
    "document", "location", "fetch", "DOMParser", "restoreOpen", "setInterval",
    `let actionsInFlight = ${inFlight};\n${code}\nreturn liveUpdate;`,
  )(env.document, env.location, env.fetch, env.DOMParser, env.restoreOpen, () => 0);

  await make(1)();
  assert.equal(fetched.length, 0, "no update while an action is in flight");

  env.document.hidden = true;
  await make(0)();
  assert.equal(fetched.length, 0, "no update while the tab is hidden");
  env.document.hidden = false;

  await make(0)();
  assert.deepEqual(fetched, ["/"]);
  assert.equal(loops.innerHTML, "new loops", "a changed part is replaced");
  assert.equal(status.innerHTML, "same status");
  assert.deepEqual(restored, ["loops"], "only the replaced part is touched, and its panes are restored");
  void run;
});

test("the dashboard uses each environment's cadence for the due badge and shows it", async () => {
  const paths = await fixture();
  await writeFile(paths.configPath, JSON.stringify({
    environments: [
      { name: "demo", kubeContext: "kind-strimzi" },
      { name: "prod", kubeContext: "prod-ctx", healthEvery: "1h" },
    ],
  }), "utf8");
  // No every/dailyAt on either schedule: both inherit from their environment.
  await writeFile(paths.schedulesPath, JSON.stringify({
    schedules: [
      { id: "demo-health", cluster: "demo" },
      { id: "prod-health", cluster: "prod" },
    ],
  }), "utf8");
  // Both last ran 30 minutes before NOW.
  const stamp = new Date(NOW.getTime() - 30 * 60_000).toISOString();
  await writeFile(paths.statePath, JSON.stringify({ "demo-health": stamp, "prod-health": stamp }), "utf8");

  const status = await collectStatus({ ...paths, now: NOW, env: {}, fetchImpl: async () => { throw new Error("quiet"); } });
  const demo = status.loops.find((row) => row.scheduleId === "demo-health");
  const prod = status.loops.find((row) => row.scheduleId === "prod-health");
  assert.equal(demo.cadence, "every 15m");
  assert.equal(demo.due, true, "30 minutes since a 15m check");
  assert.equal(prod.cadence, "every 1h");
  assert.equal(prod.due, false, "30 minutes since an hourly check");

  const html = renderDashboard(status);
  assert.match(html, /demo-health <span class="dim">· every 15m<\/span>/);
  assert.match(html, /prod-health <span class="dim">· every 1h<\/span>/);
});

test("one malformed schedule shows an error on its row instead of taking the dashboard down", async () => {
  const paths = await fixture();
  await writeFile(paths.configPath, JSON.stringify({
    environments: [
      { name: "demo", kubeContext: "kind-strimzi" },
      { name: "prod", kubeContext: "prod-ctx" },
    ],
  }), "utf8");
  await writeFile(paths.schedulesPath, JSON.stringify({
    schedules: [
      { id: "demo-health", cluster: "demo", every: "banana" },
      { id: "prod-health", cluster: "prod" },
    ],
  }), "utf8");
  await writeFile(paths.statePath, JSON.stringify({}), "utf8");

  // Used to throw "Schedule ... needs every or dailyAt" and fail the whole page.
  const status = await collectStatus({ ...paths, now: NOW, env: {}, fetchImpl: async () => { throw new Error("quiet"); } });
  const demo = status.loops.find((row) => row.scheduleId === "demo-health");
  const prod = status.loops.find((row) => row.scheduleId === "prod-health");
  assert.match(demo.scheduleError, /Unsupported interval "banana"/);
  assert.equal(demo.due, false);
  assert.equal(prod.scheduleError, "", "the healthy schedule is unaffected");
  assert.equal(prod.due, true);

  const html = renderDashboard(status);
  assert.match(html, /prod-health/);

  // And through the real server: a 200 page, not a 500.
  const server = createDashboardServer({ host: "127.0.0.1", paths, env: {}, fetchImpl: async () => { throw new Error("quiet"); }, now: () => NOW });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address();
  try {
    for (const route of ["/", "/api/status"]) {
      const response = await fetch(`http://127.0.0.1:${port}${route}`);
      assert.equal(response.status, 200, route);
    }
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
});

// ---- knowledge, conversation memory, capture, and auto-flagged gaps ----

const CONNECTOR_LINE = "KafkaConnector vt02-gtech-gesb-este-erp-noschema Ready condition missing, connector state RUNNING, tasks not ready: task-0 FAILED: java.lang.IllegalStateException: Cannot perform union operation";

// Put a completed check for "demo" on disk, the way a real run leaves one.
async function seedCheck(paths, lines = [CONNECTOR_LINE]) {
  const file = path.join(paths.outboxPath, "demo.md");
  await writeFile(file, ["## Observed", "", ...lines.map((line) => `- ${line}`), "", "## Findings", "", ...lines.map((line) => `- ${line}`), ""].join("\n"), "utf8");
  await writeFile(path.join(paths.memoryPath, "actions", "2026-11", "log.jsonl"), `${JSON.stringify({
    at: "2026-11-20T17:45:00.000Z", kind: "health", source: "cli", environment: "demo", ok: true,
    summary: `strimzi-health live findings ${lines.length}`, ref: file,
  })}\n`, "utf8");
}

function modelStub(captured) {
  return {
    baseUrl: "http://127.0.0.1:1",
    fetchImpl: async (_url, options) => {
      captured.body = JSON.parse(options.body);
      return { ok: true, async json() { return { choices: [{ message: { content: "restated" } }] }; } };
    },
  };
}

test("parseAgentNotes reads the timestamped blocks and skips the header", () => {
  const notes = parseAgentNotes("# Agent memory\n\nLocal notes.\n\n## 2026-11-20T09:00:00.000Z\n\nFirst note.\n\n## 2026-11-21T09:00:00.000Z\n\nSecond.\nOver two lines.\n");
  assert.deepEqual(notes.map((n) => n.at), ["2026-11-20T09:00:00.000Z", "2026-11-21T09:00:00.000Z"]);
  assert.equal(notes[1].text, "Second.\nOver two lines.");
  assert.deepEqual(parseAgentNotes(""), []);
  assert.deepEqual(parseAgentNotes("# just a title"), []);
  // A note about one environment has its name after the time.
  const tagged = parseAgentNotes("## 2026-11-22T09:00:00.000Z [stg]\n\nAbout stg.\n\n## 2026-11-23T09:00:00.000Z\n\nAbout all.\n");
  assert.deepEqual(tagged.map((n) => [n.at, n.environment, n.text]), [
    ["2026-11-22T09:00:00.000Z", "stg", "About stg."],
    ["2026-11-23T09:00:00.000Z", "", "About all."],
  ]);
  assert.equal(notes[0].environment, "", "a note from before environments were recorded applies to all");
});

test("recordNote validates, tags the environment, scrubs secrets, and refuses what it would have to cut", async () => {
  const paths = await fixture();
  const base = { memoryPath: paths.memoryPath, configPath: paths.configPath, now: NOW };
  const agentFile = path.join(paths.memoryPath, "agent.md");

  const saved = await recordNote({ ...base, environment: "demo", resource: "vt02-a (bic)", text: "Owned by the data team; expected until Friday." });
  assert.deepEqual(saved, { environment: "demo" });
  const agent = await readFileRaw(agentFile, "utf8");
  assert.match(agent, /## 2026-11-20T18:00:00\.000Z \[demo\]\n\nvt02-a \(bic\): Owned by the data team; expected until Friday\./);
  const [note] = parseAgentNotes(agent);
  assert.deepEqual([note.environment, note.text.startsWith("vt02-a (bic): ")], ["demo", true]);

  // "*" and nothing mean no particular environment.
  await recordNote({ ...base, environment: "*", text: "Applies everywhere." });
  assert.equal(parseAgentNotes(await readFileRaw(agentFile, "utf8")).at(-1).environment, "");

  await assert.rejects(() => recordNote({ ...base, environment: "demo", text: "   " }), /needs text/);
  await assert.rejects(() => recordNote({ ...base, environment: "nope", text: "t" }), /Unknown environment/);
  await assert.rejects(() => recordNote({ ...base, memoryPath: "", environment: "demo", text: "t" }), /Memory is not configured/);
  await assert.rejects(() => recordNote({ ...base, environment: "demo", resource: "r".repeat(201), text: "t" }), /resource is at most 200/);
  // The resource is part of the note, so the two together are what is limited, and it is refused, not cut.
  await assert.rejects(() => recordNote({ ...base, environment: "demo", resource: "r".repeat(100), text: "t".repeat(1950) }), /at most 2000/);
  await recordNote({ ...base, environment: "demo", text: "n".repeat(2000) });
  assert.equal((await readFileRaw(agentFile, "utf8")).includes("n".repeat(2000)), true, "exactly at the limit is kept whole");

  // A resource whose name is a credential word is not an assignment. The words after it stay,
  // in the file and in what a bundle, a journal, a timeline or a prompt reads back.
  const renderedNote = (note) => buildBundle({
    environment: { name: "demo", trust: "ask", kubeContext: "kind-demo", namespace: "kafka", kafka: "demo" },
    group: { key: "pod", kind: "Pod", label: "not ready: CrashLoopBackOff", lines: ["Pod broker-0 phase Running, not ready: kafka CrashLoopBackOff restarts 1"] },
    totalFindings: 1,
    check: null,
    stack: null,
    context: { notes: [note] },
  });
  for (const resource of ["password", "token", "secret"]) {
    await recordNote({ ...base, environment: "demo", resource, text: "Owned by the data team." });
    const saved = parseAgentNotes(await readFileRaw(agentFile, "utf8")).at(-1);
    assert.equal(saved.text, `${resource}: Owned by the data team.`);
    assert.equal(outboundNoteText(saved), `${resource}: Owned by the data team.`);
    const rendered = renderedNote(saved);
    assert.match(rendered, new RegExp(`- Note, \\d{4}-\\d{2}-\\d{2}, demo: ${resource}: Owned by the data team\\.`));
    assert.equal(rendered.includes("[redacted] by the data team"), false);
    const read = (await readNotes(paths.memoryPath, NOW)).at(-1);
    assert.equal(read.labeled, true);
    assert.equal(outboundNoteText(read), `${resource}: Owned by the data team.`);
    const knowledge = await recentKnowledge(paths.memoryPath, "demo", NOW);
    const shown = knowledge.notes.find((row) => row.text.startsWith(`${resource}:`));
    assert.equal(shown?.text, `${resource}: Owned by the data team.`);
    const life = noteLifecycle(parseAgentNotes(await readFileRaw(agentFile, "utf8")), [], new Date("2026-11-21T00:00:00.000Z"));
    const added = life.events.filter((event) => event.kind === "added" && event.text.startsWith(`${resource}:`));
    assert.equal(added.length, 1);
    assert.equal(added[0].labeled, true);
    const facts = await collectEnvironmentDay({
      environment: "demo", day: "2026-11-20", actions: [],
      notes: parseAgentNotes(await readFileRaw(agentFile, "utf8")),
      readFindings: async () => [],
    });
    const journal = renderEnvironmentDay(facts);
    assert.match(journal, new RegExp(`${resource}: Owned by the data team\\.`));
    assert.equal(journal.includes(`${resource}: [redacted] by the data team`), false);
  }
  // A value that is only a secret once the resource and the text sit together is still hidden.
  await recordNote({ ...base, environment: "demo", resource: "KAFKA_PASSWORD", text: "hunter2" });
  const joinedNote = parseAgentNotes(await readFileRaw(agentFile, "utf8")).at(-1);
  const joined = joinedNote.text;
  assert.equal(joined.includes("hunter2"), false);
  assert.match(joined, /KAFKA_PASSWORD: \[redacted\]/);
  assert.equal(outboundNoteText({ text: joined }), joined);
  const joinedBundle = renderedNote(joinedNote);
  assert.equal(joinedBundle.includes("hunter2"), false);
  assert.match(joinedBundle, /KAFKA_PASSWORD: \[redacted\]/);
  // Ordinary prose still hides the value and keeps the words around it.
  await recordNote({ ...base, environment: "demo", text: "the password is NotASecret9" });
  const softNote = parseAgentNotes(await readFileRaw(agentFile, "utf8")).at(-1);
  const soft = softNote.text;
  assert.equal(soft.includes("NotASecret9"), false);
  assert.match(soft, /the password is \[redacted\]/);
  const softBundle = renderedNote(softNote);
  assert.equal(softBundle.includes("NotASecret9"), false);
  assert.match(softBundle, /the password is \[redacted\]/);

  // A clear credential is refused. The file is the only copy, so nothing is written.
  const beforeSecret = await readFileRaw(agentFile, "utf8");
  await assert.rejects(
    () => recordNote({ ...base, environment: "demo", text: "the token is xoxb-1234567890-abcdef, see https://hooks.slack.com/services/T0/B0/XXXX and --token hunter2" }),
    /not saved because it contains a credential/,
  );
  await assert.rejects(
    () => recordNote({ ...base, environment: "demo", resource: "xoxb-1234567890-abcdef", text: "Owned by the data team." }),
    /still in the form/,
  );
  assert.equal(await readFileRaw(agentFile, "utf8"), beforeSecret, "a refused note is not written");
});

test("a note saved through recordNote keeps its first word in status JSON, the dashboard, and the knowledge page", async () => {
  const paths = await fixture();
  const base = { memoryPath: paths.memoryPath, configPath: paths.configPath, now: NOW };
  for (const resource of ["password", "token", "secret"]) {
    await recordNote({ ...base, environment: "demo", resource, text: "Owned by the data team." });
  }
  const status = await collectStatus({ ...paths, now: NOW, env: {}, fetchImpl: async () => { throw new Error("quiet"); } });
  const json = JSON.stringify(status);
  const dashboard = renderDashboard(status);
  const knowledge = renderKnowledgePage(
    await collectKnowledge({ memoryPath: paths.memoryPath, outboxPath: paths.outboxPath, environments: ["demo"], now: NOW }),
    { style: "", now: NOW },
  );
  for (const resource of ["password", "token", "secret"]) {
    const sentence = `${resource}: Owned by the data team.`;
    const hidden = `${resource}: [redacted] by the data team.`;
    assert.equal(json.includes(sentence), true, json);
    assert.equal(json.includes(hidden), false);
    assert.equal(dashboard.includes(sentence), true, dashboard);
    assert.equal(dashboard.includes(hidden), false);
    assert.equal(knowledge.includes(sentence), true, knowledge);
    assert.equal(knowledge.includes(hidden), false);
  }
});

test("the note route saves, refuses bad input, and refuses an oversized body", async () => {
  const paths = await fixture();
  const agentFile = path.join(paths.memoryPath, "agent.md");
  const server = createDashboardServer({ host: "127.0.0.1", paths, env: {}, fetchImpl: async () => { throw new Error("quiet"); }, now: () => NOW });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address();
  const post = (route, body, raw) => fetch(`http://127.0.0.1:${port}${route}`, {
    method: "POST", headers: { "content-type": "application/json" }, body: raw ?? JSON.stringify(body),
  });
  const notes = async () => parseAgentNotes(await readFileRaw(agentFile, "utf8").catch(() => ""));
  try {
    const saved = await post("/api/note", { environment: "demo", resource: "vt02-a", text: "expected for now" });
    assert.equal(saved.status, 200);
    assert.deepEqual(await saved.json(), { ok: true, environment: "demo" });
    assert.deepEqual((await notes()).map((n) => [n.environment, n.text]), [["demo", "vt02-a: expected for now"]]);

    const badEnv = await post("/api/note", { environment: "ghost", text: "t" });
    assert.equal(badEnv.status, 400);
    assert.match((await badEnv.json()).reason, /Unknown environment/);
    assert.equal((await post("/api/note", { environment: "demo", text: "" })).status, 400);
    assert.equal((await post("/api/note", null, "{not json")).status, 400);

    const huge = await post("/api/note", null, JSON.stringify({ environment: "demo", text: "x".repeat(70 * 1024) }));
    assert.equal(huge.status, 413);
    const tooLong = await post("/api/note", { environment: "demo", text: "x".repeat(2001) });
    assert.equal(tooLong.status, 400, "refused, not cut");
    assert.equal((await notes()).length, 1, "nothing was recorded from a refused request");

    const refused = await post("/api/note", { environment: "demo", resource: "vt02-a", text: "the token is xoxb-1234567890-abcdef" });
    assert.equal(refused.status, 400);
    const refusedBody = await refused.json();
    assert.match(refusedBody.reason, /not saved because it contains a credential/);
    assert.match(refusedBody.reason, /still in the form/);
    assert.equal((await notes()).length, 1, "a clear credential is not written");

    assert.equal((await post("/api/flag", { kind: "gap", title: "t", detail: "d" })).status, 404, "the page no longer raises skill flags; those come from the command line");
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
});

test("the dashboard lists recorded decisions and notes, and offers note capture", async () => {
  const paths = await fixture();
  await appendDecision(paths.memoryPath, { topic: "infra", title: "stg connectors read-only", decision: "Do not restart them.", because: "Fixed upstream.", environment: "stg" });
  await addAgentNote(paths.memoryPath, "Read the deepest cause first.");
  await addAgentNote(paths.memoryPath, "Scoped note about stg.", new Date(), { environment: "stg" });
  const status = await collectStatus({ ...paths, now: NOW, env: {}, fetchImpl: async () => { throw new Error("quiet"); } });
  assert.equal(status.decisions[0].title, "stg connectors read-only");
  assert.match(status.notes[1].text, /deepest cause/);
  assert.deepEqual(status.notes.map((n) => n.environment), ["stg", ""], "newest first, each with its environment");

  const html = renderDashboard({
    ...status,
    loops: [{
      environment: "demo", trust: "ask", scheduleId: "", lastSuccess: "", due: false,
      last: { at: "2026-11-20T17:45:00.000Z", ok: true, summary: "strimzi-health live findings 1", findings: [CONNECTOR_LINE] },
    }],
  });
  assert.match(html, /<h2>Knowledge <span class="badge badge-unknown"[^>]*>beta<\/span><\/h2>/);
  assert.match(html, /stg connectors read-only<\/strong>: Do not restart them\./);
  assert.match(html, /Read the deepest cause first\./);
  assert.match(html, /<span class="dim">[\d-]+ · stg<\/span> Scoped note about stg\./, "a note shows which environment it is for");
  assert.match(html, /class="note-btn"/);
  assert.match(html, /data-resource="vt02-gtech-gesb-este-erp-noschema"/);
  assert.equal(html.includes("flag-btn"), false, "no flag button: a flag is a skill proposal, made from the command line");
  assert.equal(html.includes("save-note"), false, "no chat, so no note box");
  assert.equal(html.includes("Ask the harness"), false);

  // Every script on the page still parses, and carries the new behaviour.
  const script = [...html.matchAll(/<script>([\s\S]*?)<\/script>/g)].map((m) => m[1]).join("\n");
  new Function(script);
  for (const needle of ['postJson("/api/note"', "noteFinding"]) {
    assert.equal(script.includes(needle), true, needle);
  }
  for (const gone of ["conversationTurns", 'fetch("/api/note"', "elaborateFinding", "openChatPopup"]) {
    assert.equal(script.includes(gone), false, `${gone} is gone`);
  }
  assert.equal(findingNoteLabel("something unrecognised"), "something unrecognised");
  assert.equal(findingNoteLabel(CONNECTOR_LINE), "vt02-gtech-gesb-este-erp-noschema");
  assert.equal(findingNoteLabel("KafkaConnector a (bic-connect) Ready condition missing"), "a (bic-connect)", "the Connect cluster tells two same-named connectors apart");
});

const HEALTHY = { node: "v22.1.0", clusters: "ok", schedules: "ok", state: "ok", memory: "ok", outbox: "ok", slackToken: false, kubectl: true };

test("harnessSummary is one line: OK, or exactly what is wrong, and an unset Slack token is not a problem", () => {
  assert.deepEqual(harnessSummary(HEALTHY), { state: "ok", problems: [], line: "Harness OK" });
  assert.equal(harnessSummary({ ...HEALTHY, slackToken: true }).state, "ok");

  const broken = harnessSummary({ ...HEALTHY, clusters: "missing", kubectl: false });
  assert.equal(broken.state, "bad");
  assert.deepEqual(broken.problems, ["clusters.json missing", "kubectl missing"]);
  assert.equal(broken.line, "Harness: clusters.json missing, kubectl missing");

  assert.deepEqual(harnessSummary({ ...HEALTHY, schedules: "unreadable", outbox: "missing" }).problems, ["schedules.json unreadable", "outbox/ missing"]);
});

// ---- dashboard proposals: groups, change, age/next, running, links, acks, notices ----

const LINES_A = "KafkaConnector vt02-a Ready condition missing, connector state RUNNING, tasks not ready: task-0 FAILED: java.lang.IllegalStateException: Cannot perform union operation on two fields having different datatypes. Field name is 'lines' and datatypes are 'RECORD' and 'STRING'.";
const LINES_B = LINES_A.replace("vt02-a", "vt02-b");
const FLAGS_C = LINES_A.replace("vt02-a", "vt02-c").replace("'lines'", "'flags'");

async function writeCheck(paths, name, lines) {
  const file = path.join(paths.outboxPath, name);
  await writeFile(file, ["# Triage demo", "", "## Findings", "", ...(lines.length ? lines.map((line) => `- ${line}`) : ["- No failing condition was present in the collected facts."]), "", "## Not checked", ""].join("\n"), "utf8");
  return file;
}

// demo: a check at 17:30 (A, B), a failed read at 17:40, a check at 17:45 (A, C).
async function historyFixture() {
  const paths = await fixture();
  const older = await writeCheck(paths, "demo-strimzi-health-1730.md", [LINES_A, LINES_B]);
  const latest = await writeCheck(paths, "demo-strimzi-health-1745.md", [LINES_A, FLAGS_C]);
  const elsewhere = path.join(path.dirname(paths.outboxPath), "not-the-outbox.md");
  await writeFile(elsewhere, "## Findings\n\n- No failing condition was present in the collected facts.\n", "utf8");
  const rows = [
    { at: "2026-11-20T17:30:00.000Z", kind: "tick", source: "cli", environment: "demo", ok: true, summary: "strimzi-health live findings 2", ref: older },
    { at: "2026-11-20T17:40:00.000Z", kind: "health", source: "cli", environment: "demo", ok: false, summary: "strimzi-health unread findings 0", ref: "" },
    { at: "2026-11-20T17:45:00.000Z", kind: "tick", source: "cli", environment: "demo", ok: true, summary: "strimzi-health live findings 2", ref: latest },
    { at: "2026-11-20T17:50:00.000Z", kind: "health", source: "cli", environment: "prod", ok: true, summary: "strimzi-health live findings 0", ref: elsewhere },
  ];
  await writeFile(path.join(paths.memoryPath, "actions", "2026-11", "log.jsonl"), rows.map((row) => JSON.stringify(row)).join("\n") + "\n", "utf8");
  return paths;
}

const QUIET = { env: {}, fetchImpl: async () => { throw new Error("quiet"); } };

test("each environment shows what changed since its previous successful check", async () => {
  const paths = await historyFixture();
  const status = await collectStatus({ ...paths, now: NOW, ...QUIET });
  const demo = status.loops.find((row) => row.environment === "demo");
  assert.equal(demo.previous.at, "2026-11-20T17:30:00.000Z", "the failed read at 17:40 is skipped");
  assert.deepEqual(demo.last.added, [FLAGS_C]);
  assert.deepEqual(demo.last.resolved, [LINES_B]);
  assert.equal(demo.last.groups.length, 2);
  assert.equal(demo.last.report, "demo-strimzi-health-1745.md");

  const prod = status.loops.find((row) => row.environment === "prod");
  assert.equal(prod.last.report, "", "a report outside the outbox is not linked");
  assert.equal(prod.previous, null);

  const html = renderDashboard(status);
  assert.match(html, /<span class="badge badge-warn">\+1 new<\/span>/);
  assert.match(html, /title="vt02-b">1 resolved<\/span> <span class="dim">since 18:30<\/span>/);
  assert.match(html, /<span class="badge badge-warn">new<\/span> vt02-c/);
  assert.match(html, /2 findings · 2 causes/);
  assert.match(html, /<a href="\/report\?name=demo-strimzi-health-1745\.md"/);
});

test("rows say how long ago they were checked and when they run next, rounded up to the tick", async () => {
  const paths = await historyFixture();
  const at = new Date("2026-11-20T17:50:00Z");
  const status = await collectStatus({ ...paths, now: at, ...QUIET });
  const demo = status.loops.find((row) => row.environment === "demo");
  // Last success 17:45 + 15m - 60s slack = 17:59.
  assert.equal(demo.nextAt, "2026-11-20T17:59:00.000Z");
  assert.equal(demo.due, false);
  assert.equal(demo.overdue, false);
  const html = renderDashboard(status);
  assert.match(html, /title="2026-11-20T17:45:00\.000Z">5 min ago<\/span>/);
  assert.match(html, /next 18:59/, "on the Warsaw clock");

  // Once that moment passes, it is due now rather than "next" in the past.
  const due = await collectStatus({ ...paths, now: NOW, ...QUIET });
  assert.equal(due.loops.find((row) => row.environment === "demo").due, true);
  assert.match(renderDashboard(due), /<span class="badge badge-warn">due now<\/span>/);

  // Two intervals without a success: overdue.
  const late = await collectStatus({ ...paths, now: new Date("2026-11-20T18:30:00Z"), ...QUIET });
  assert.equal(late.loops.find((row) => row.environment === "demo").overdue, true);
  assert.match(renderDashboard(late), />overdue<\/span>/);
});

test("a row shows running while a loop holds the lock for it", async () => {
  const paths = await historyFixture();
  const lockPath = path.join(path.dirname(paths.configPath), "loop.lock");
  const { acquireLoopLock } = await import("../src/lock.mjs");

  const health = await acquireLoopLock(lockPath, { owner: "health", environment: "demo" });
  let status = await collectStatus({ ...paths, lockPath, now: NOW, ...QUIET });
  assert.equal(status.loops.find((row) => row.environment === "demo").running, true);
  assert.equal(status.loops.find((row) => row.environment === "prod").running, false);
  const html = renderDashboard(status);
  assert.match(html, /<span class="badge badge-warn">running<\/span>/);
  assert.match(html, /A loop is running: health on demo/);
  await health.release();

  // A tick names no environment: it is running whatever is due.
  const tick = await acquireLoopLock(lockPath, { owner: "tick" });
  status = await collectStatus({ ...paths, lockPath, now: new Date("2026-11-20T18:10:00Z"), ...QUIET });
  const demo = status.loops.find((row) => row.environment === "demo");
  assert.equal(demo.due, true);
  assert.equal(demo.running, true);
  await tick.release();
});

test("an acknowledged cause is greyed, stops counting toward the colour, and can be lifted", async () => {
  const paths = await historyFixture();
  const key = causeKey(FLAGS_C);
  await appendAck(paths.memoryPath, { environment: "demo", key, label: "flags", reason: "owned upstream", by: "rome" }, NOW);

  const status = await collectStatus({ ...paths, now: NOW, ...QUIET });
  const demo = status.loops.find((row) => row.environment === "demo");
  const acked = demo.last.groups.find((group) => group.key === key);
  assert.equal(acked.ack.reason, "owned upstream");
  assert.equal(demo.last.activeCount, 1, "only the unacknowledged finding counts");
  assert.equal(demo.last.acknowledgedCount, 1);
  assert.equal(severityOf(demo), "warn", "one finding is still unacknowledged");

  const html = renderDashboard(status);
  assert.match(html, /<details class="cause acked"/);
  assert.match(html, /acknowledged<\/span> by rome until 2026-11-27: owned upstream <button type="button" class="unack-btn"/);
  assert.match(html, /2 findings · 2 causes, 1 acknowledged/);

  // Acknowledge the other cause too: the environment goes green.
  await appendAck(paths.memoryPath, { environment: "demo", key: causeKey(LINES_A), label: "lines", reason: "also upstream" }, NOW);
  const all = await collectStatus({ ...paths, now: NOW, ...QUIET });
  assert.equal(severityOf(all.loops.find((row) => row.environment === "demo")), "ok");

  // An acknowledgement in another environment does not apply here.
  const other = await fixture();
  await appendAck(other.memoryPath, { environment: "prod", key, reason: "x" }, NOW);
  assert.equal((await listActiveAcks(other.memoryPath, NOW))[0].environment, "prod");
});

test("Slack drafts are hidden unless Slack is in use", () => {
  const base = { harness: { ...HEALTHY } };
  assert.equal(pageFor(base).includes("<h2>Slack drafts</h2>"), false);
  assert.equal(pageFor({ harness: { ...HEALTHY, slackToken: true } }).includes("<h2>Slack drafts</h2>"), true);
  const waiting = pageFor({ drafts: [{ file: "slack-C1-1.md", when: "w", kind: "mention", conversation: "c", message: "m" }] });
  assert.equal(waiting.includes("<h2>Slack drafts</h2>"), true, "drafts already waiting are shown even with no token");
});

test("the page warns when the running code is older than the code on disk", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-code-"));
  const file = path.join(dir, "x.mjs");
  await writeFile(file, "export {};\n", "utf8");
  const started = new Date("2026-11-20T10:00:00Z");
  await utimes(file, new Date("2026-11-20T09:00:00Z"), new Date("2026-11-20T09:00:00Z"));
  assert.deepEqual(await codeFreshness(started, dir), { stale: false, changedAt: "" });
  await utimes(file, new Date("2026-11-20T11:00:00Z"), new Date("2026-11-20T11:00:00Z"));
  assert.deepEqual(await codeFreshness(started, dir), { stale: true, changedAt: "2026-11-20T11:00:00.000Z" });
  assert.deepEqual(await codeFreshness(null, dir), { stale: false, changedAt: "" }, "off when the start time is unknown");
  assert.deepEqual(await codeFreshness(started, path.join(dir, "missing")), { stale: false, changedAt: "" });

  assert.match(pageFor({ code: { stale: true, changedAt: "2026-11-20T11:00:00.000Z" } }), /running code from before a change at 12:00\. Restart it/);
  assert.equal(pageFor({ code: { stale: false } }).includes('class="notice"'), false);
});

test("the report route serves only report files from the outbox", async () => {
  const paths = await historyFixture();
  await writeFile(path.join(paths.outboxPath, "x.md"), "## Findings\n\n- <script>alert(1)</script>\n", "utf8");
  assert.match(await readReport(paths.outboxPath, "demo-strimzi-health-1745.md"), /vt02-c/);
  for (const bad of ["../clusters.json", "../not-the-outbox.md", "a/b.md", "x.txt", "slack-C1-200.000100.md", "", ".md"]) {
    await assert.rejects(() => readReport(paths.outboxPath, bad), (error) => error.status === 400, bad);
  }
  await assert.rejects(() => readReport(paths.outboxPath, "nope.md"), (error) => error.status === 404);

  const server = createDashboardServer({ host: "127.0.0.1", paths, ...QUIET, now: () => NOW, startedAt: null });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address();
  try {
    const ok = await fetch(`http://127.0.0.1:${port}/report?name=x.md`);
    assert.equal(ok.status, 200);
    assert.equal(ok.headers.get("x-content-type-options"), "nosniff");
    const page = await ok.text();
    assert.match(page, /&lt;script&gt;alert\(1\)&lt;\/script&gt;/, "the report is escaped, not rendered");
    assert.equal(page.includes("<script>alert(1)"), false);
    assert.equal((await fetch(`http://127.0.0.1:${port}/report?name=..%2Fclusters.json`)).status, 400);
    assert.equal((await fetch(`http://127.0.0.1:${port}/report?name=nope.md`)).status, 404);
    assert.equal((await fetch(`http://127.0.0.1:${port}/favicon.ico`)).status, 204, "no 404 in the browser console");
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
});

test("acknowledge and lift through the routes, recorded with who and why", async () => {
  const paths = await historyFixture();
  const server = createDashboardServer({ host: "127.0.0.1", paths, ...QUIET, now: () => NOW, startedAt: null });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address();
  const post = async (route, body) => {
    const response = await fetch(`http://127.0.0.1:${port}${route}`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body) });
    return { status: response.status, body: await response.json() };
  };
  const key = causeKey(FLAGS_C);
  try {
    const ack = await post("/api/ack", { environment: "demo", key, label: "flags conflict", reason: "owned by the producer team" });
    assert.equal(ack.status, 200);
    assert.equal(ack.body.until, "2026-11-27T18:00:00.000Z");
    let status = await (await fetch(`http://127.0.0.1:${port}/api/status`)).json();
    assert.equal(status.loops.find((row) => row.environment === "demo").last.activeCount, 1);

    const log = await readFileRaw(path.join(paths.memoryPath, "actions", "2026-11", "log.jsonl"), "utf8");
    assert.match(log, /"kind":"ack".*acknowledged flags conflict/);

    assert.equal((await post("/api/unack", { environment: "demo", key })).status, 200);
    status = await (await fetch(`http://127.0.0.1:${port}/api/status`)).json();
    assert.equal(status.loops.find((row) => row.environment === "demo").last.activeCount, 2);

    for (const [body, reason] of [
      [{ environment: "*", key, reason: "r" }, /one environment/],
      [{ environment: "ghost", key, reason: "r" }, /Unknown environment/],
      [{ environment: "demo", key, reason: "" }, /needs a reason/],
      [{ environment: "demo", key: "", reason: "r" }, /at most 600/],
      [{ environment: "demo", key, reason: "r", days: 90 }, /1 to 30 days/],
    ]) {
      const refused = await post("/api/ack", body);
      assert.equal(refused.status, 400, JSON.stringify(body));
      assert.match(refused.body.reason, reason);
    }
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
});

// ---- Copy: a bundle for another assistant ----

const BQ_TRACE = [
  "org.apache.kafka.connect.errors.ConnectException: Exiting WorkerSinkTask due to unrecoverable exception.",
  "\tat org.apache.kafka.connect.runtime.WorkerSinkTask.deliverMessages(WorkerSinkTask.java:658)",
  "Caused by: java.lang.IllegalStateException: Cannot perform union operation on two fields having different datatypes. Field name is 'lines' and datatypes are 'RECORD' and 'STRING'.",
].join("\n");
const inConnect = (name, connect, field = "lines") => `KafkaConnector ${name} (${connect}) Ready condition missing, connector state RUNNING, tasks not ready: task-0, task-1 FAILED: java.lang.IllegalStateException: Cannot perform union operation on two fields having different datatypes. Field name is '${field}' and datatypes are 'RECORD' and 'STRING'.`;

async function bundleFixture() {
  const paths = await fixture();
  await writeFile(paths.configPath, JSON.stringify({
    environments: [{
      name: "stg", trust: "ask", kubeContext: "stg-ctx", namespace: "strimzi-kafka", kafka: "kraft-cluster",
      kafkaConnect: [{ name: "east-connect", namespace: "strimzi-connect-east" }, { name: "core-connect", namespace: "strimzi-connect" }],
    }],
  }), "utf8");
  const found = [inConnect("vt02-a", "east-connect"), inConnect("vt02-a", "core-connect"), inConnect("vt02-b", "east-connect"), inConnect("vt25-c", "east-connect", "flags")];
  const report = path.join(paths.outboxPath, "stg-strimzi-health-1745.md");
  await writeFile(report, ["## Findings", "", ...found.map((line) => `- ${line}`), "", "## Not checked", ""].join("\n"), "utf8");
  await writeFile(path.join(paths.memoryPath, "actions", "2026-11", "log.jsonl"), `${JSON.stringify({
    at: "2026-11-20T17:45:00.000Z", kind: "tick", source: "cli", environment: "stg", ok: true,
    summary: "strimzi-health live findings 4", ref: report,
  })}\n`, "utf8");
  const status = await collectStatus({ ...paths, now: NOW, ...QUIET });
  const groups = status.loops[0].last.groups;
  return { paths, groups, lines: groups.find((group) => group.label.includes("'lines'")), flags: groups.find((group) => group.label.includes("'flags'")) };
}

const traceExec = (calls = []) => async (command, args) => {
  calls.push([command, ...args]);
  return { stdout: JSON.stringify([{ id: 0, state: "FAILED", trace: BQ_TRACE }, { id: 1, state: "FAILED", trace: BQ_TRACE }]) };
};

test("Copy builds a bundle for one cause from the latest check, reading the stack from one connector", async () => {
  const { paths, lines } = await bundleFixture();
  const calls = [];
  const bundle = await createBundle({
    environment: "stg", key: lines.key, ...paths, now: NOW, execImpl: traceExec(calls),
  });
  const md = bundle.markdown;
  assert.equal(bundle.objects, 3);
  assert.deepEqual(bundle.stack, { ok: true, reason: "" });
  assert.match(md, /- Name: stg \(harness trust: ask\)/);
  assert.match(md, /- Scope: 3 objects fail this way, of 4 findings/);
  // Namespaces come from the environment's config, and the same name in two Connect clusters is two objects.
  assert.match(md, /- strimzi-connect-east\/vt02-a \(east-connect\): FAILED tasks 0, 1/);
  assert.match(md, /- strimzi-connect\/vt02-a \(core-connect\): FAILED tasks 0, 1/);
  assert.match(md, /- strimzi-connect-east\/vt02-b \(east-connect\)/);
  assert.equal(md.includes("vt25-c"), false, "an object with a different cause is not in this bundle");
  assert.ok(md.includes(BQ_TRACE), "the full stack");
  assert.match(md, /report stg-strimzi-health-1745\.md/);
  // One read-only get, of one object's task status, in its own namespace. The
  // representative is the first affected object in sorted order, so the choice is stable.
  assert.equal(calls.length, 1);
  assert.deepEqual(calls[0].slice(0, 9), ["kubectl", "--context", "stg-ctx", "--request-timeout=20s", "-n", "strimzi-connect", "get", "kafkaconnector", "vt02-a"]);
  assert.equal(calls[0].at(-1), "jsonpath={.status.connectorStatus.tasks}");
  assert.match(md, /Error stack \(representative: strimzi-connect\/vt02-a task 0, FAILED\)/);
  assert.equal(bundle.bytes, Buffer.byteLength(md));
});

test("Copy includes an acknowledgement, and still produces a bundle when the stack cannot be read", async () => {
  const { paths, lines } = await bundleFixture();
  await appendAck(paths.memoryPath, { environment: "stg", key: lines.key, label: "x", reason: "owned by the producer team", by: "rome" }, NOW);
  const failing = async () => { const e = new Error("x"); e.stderr = "Unable to connect to the server: timeout\nsecond"; throw e; };
  const bundle = await createBundle({ environment: "stg", key: lines.key, ...paths, now: NOW, execImpl: failing });
  assert.equal(bundle.stack.ok, false);
  assert.match(bundle.stack.reason, /Unable to connect to the server: timeout/);
  assert.match(bundle.markdown, /Status: acknowledged by rome until 2026-11-27: owned by the producer team/);
  assert.match(bundle.markdown, /Not available: kubectl could not read it: Unable to connect to the server: timeout/);
  assert.match(bundle.markdown, /Affected objects \(3\)/, "the rest is intact");
});

test("Copy refuses what it cannot answer for, with a reason", async () => {
  const { paths, lines } = await bundleFixture();
  const run = (extra) => createBundle({ environment: "stg", key: lines.key, ...paths, now: NOW, execImpl: traceExec(), ...extra });
  await assert.rejects(() => run({ environment: "*" }), (e) => e.status === 400 && /one environment/.test(e.message));
  await assert.rejects(() => run({ environment: "ghost" }), (e) => e.status === 400 && /Unknown environment "ghost"/.test(e.message));
  await assert.rejects(() => run({ key: "KafkaConnector|something that is gone" }), (e) => e.status === 404 && /no longer in the latest check/.test(e.message));
  await assert.rejects(() => run({ memoryPath: "" }), (e) => e.status === 400);
  const empty = await fixture();
  await writeFile(empty.configPath, JSON.stringify({ environments: [{ name: "stg", kubeContext: "c", namespace: "n" }] }), "utf8");
  await assert.rejects(() => createBundle({ environment: "stg", key: "k", ...empty, now: NOW }), (e) => e.status === 404 && /no completed check/.test(e.message));
});

test("a cause that is not a connector is bundled without trying to read a stack", async () => {
  const { paths } = await bundleFixture();
  const pod = "Pod stg-broker-0 phase Running, not ready: kafka CrashLoopBackOff restarts 4";
  const report = path.join(paths.outboxPath, "stg-pod.md");
  await writeFile(report, `## Findings\n\n- ${pod}\n\n## Not checked\n`, "utf8");
  await writeFile(path.join(paths.memoryPath, "actions", "2026-11", "log.jsonl"), `${JSON.stringify({
    at: "2026-11-20T17:50:00.000Z", kind: "health", source: "cli", environment: "stg", ok: true, summary: "strimzi-health live findings 1", ref: report,
  })}\n`, "utf8");
  const status = await collectStatus({ ...paths, now: NOW, ...QUIET });
  const group = status.loops[0].last.groups[0];
  let ran = false;
  const bundle = await createBundle({ environment: "stg", key: group.key, ...paths, now: NOW, execImpl: async () => { ran = true; return { stdout: "[]" }; } });
  assert.equal(ran, false, "nothing was read from the cluster");
  assert.equal(bundle.stack, null);
  assert.match(bundle.markdown, /- strimzi-kafka\/stg-broker-0/);
  assert.match(bundle.markdown, /Pod findings carry a status message, not a stack trace/);
});

test("the bundle route returns the text, and refuses a bad request", async () => {
  const { paths, lines } = await bundleFixture();
  const server = createDashboardServer({ host: "127.0.0.1", paths, ...QUIET, now: () => NOW, startedAt: null, execImpl: traceExec() });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address();
  const post = async (body) => {
    const response = await fetch(`http://127.0.0.1:${port}/api/bundle`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body) });
    return { status: response.status, body: await response.json() };
  };
  try {
    const ok = await post({ environment: "stg", key: lines.key });
    assert.equal(ok.status, 200);
    assert.equal(ok.body.ok, true);
    assert.match(ok.body.markdown, /Affected objects \(3\)/);
    assert.equal(ok.body.objects, 3);
    assert.equal((await post({ environment: "ghost", key: lines.key })).status, 400);
    assert.equal((await post({ environment: "stg", key: "gone" })).status, 404);
    assert.equal((await post({ environment: "*", key: lines.key })).status, 400);
    const huge = await fetch(`http://127.0.0.1:${port}/api/bundle`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ key: "x".repeat(70 * 1024) }) });
    assert.equal(huge.status, 413);
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
});

// ---- disk findings on the dashboard ----

const DISK_A = "Disk kraft-cluster-stg-kraft-broker-1 (data-0) 14.2% free, 111.7 of 786.4 GiB, below the 20% minimum";
const DISK_B = "Disk kraft-cluster-stg-kraft-broker-2 (data-0) 17.9% free, 140.8 of 786.4 GiB, below the 20% minimum";
const PROPOSALS = [
  "Free space is under the 20% minimum on 2 brokers of stg-kraft-broker.",
  "Option 1, rebalance onto the brokers that have room: kraft-cluster-stg-kraft-broker-5 (100.0% free) is mostly empty.",
  "Option 2, increase the PVC size: in KafkaNodePool stg-kraft-broker raise storage volume 0 from 800Gi to about 900Gi.",
];

async function diskFixture({ proposals = PROPOSALS, notChecked = ["Broker disk space was not checked: Cloud Monitoring returned HTTP 403: denied"] } = {}) {
  const paths = await fixture();
  await writeFile(paths.configPath, JSON.stringify({ environments: [{ name: "stg", trust: "ask", kubeContext: "stg-ctx", namespace: "strimzi-kafka", kafka: "kraft-cluster" }] }), "utf8");
  const report = path.join(paths.outboxPath, "stg-strimzi-health-1.md");
  await writeFile(report, [
    "## Findings", "", `- ${DISK_A}`, `- ${DISK_B}`, "",
    ...(proposals.length ? ["## Proposed actions", "", ...proposals.map((l) => `- ${l}`), ""] : []),
    "## Not checked", "", "- Broker under-replication was not counted from Kafka itself.", ...notChecked.map((l) => `- ${l}`), "",
  ].join("\n"), "utf8");
  await writeFile(path.join(paths.memoryPath, "actions", "2026-11", "log.jsonl"), `${JSON.stringify({
    at: "2026-11-20T17:45:00.000Z", kind: "tick", source: "cli", environment: "stg", ok: true, summary: "strimzi-health live findings 2", ref: report,
  })}\n`, "utf8");
  return paths;
}

test("a low-disk cause shows the proposed actions under it, and says the harness only reads", async () => {
  const paths = await diskFixture();
  const status = await collectStatus({ ...paths, now: NOW, ...QUIET });
  const last = status.loops[0].last;
  assert.deepEqual(last.proposals, PROPOSALS);
  assert.equal(last.groups[0].kind, "Disk");
  assert.equal(last.groups[0].lines.length, 2);

  const html = renderDashboard(status);
  const cause = html.match(/<details class="cause[^"]*"[\s\S]*?<\/details>/)[0];
  assert.match(cause, /<span class="count">2<\/span> <span class="kind">Disk<\/span> <span class="label">free space below the 20% minimum/);
  assert.match(cause, /<div class="proposals"><h4>Proposed actions<\/h4><ul><li>Free space is under the 20% minimum/);
  assert.match(cause, /<li>Option 2, increase the PVC size: in KafkaNodePool stg-kraft-broker raise storage volume 0 from 800Gi to about 900Gi\.<\/li>/);
});

test("proposals appear only under a disk cause, never under a connector cause", async () => {
  const paths = await diskFixture();
  const connectorLine = "KafkaConnector a-b (bic) Ready condition missing, connector state RUNNING, tasks not ready: task-0 FAILED: boom";
  const report = path.join(paths.outboxPath, "stg-strimzi-health-1.md");
  const text = await readFileRaw(report, "utf8");
  await writeFile(report, text.replace("- Disk kraft-cluster-stg-kraft-broker-1", `- ${connectorLine}\n- Disk kraft-cluster-stg-kraft-broker-1`), "utf8");
  const html = renderDashboard(await collectStatus({ ...paths, now: NOW, ...QUIET }));
  const causes = html.match(/<details class="cause[^"]*"[\s\S]*?<\/details>/g);
  assert.equal(causes.length, 2);
  const [connector, disk] = [causes.find((c) => /KafkaConnector/.test(c)), causes.find((c) => /Disk/.test(c))];
  assert.equal(connector.includes("Proposed actions"), false);
  assert.equal(disk.includes("Proposed actions"), true);
});

test("a row says when disk space could not be measured, so a quiet row is not mistaken for a healthy disk", async () => {
  const paths = await diskFixture({ proposals: [] });
  const status = await collectStatus({ ...paths, now: NOW, ...QUIET });
  assert.deepEqual(status.loops[0].last.diskNotes, ["Broker disk space was not checked: Cloud Monitoring returned HTTP 403: denied"]);
  const html = renderDashboard(status);
  assert.match(html, /<div class="dim disk-note">Broker disk space was not checked: Cloud Monitoring returned HTTP 403: denied<\/div>/);
  // Notes about other things the check could not do are not shown on the row.
  assert.equal(html.includes("under-replication was not counted"), false);

  const clean = await diskFixture({ proposals: [], notChecked: [] });
  assert.equal(renderDashboard(await collectStatus({ ...clean, now: NOW, ...QUIET })).includes("disk-note\">"), false);
});

test("Copy on a disk cause includes the proposals and reads nothing from the cluster", async () => {
  const paths = await diskFixture();
  const status = await collectStatus({ ...paths, now: NOW, ...QUIET });
  let ran = false;
  const bundle = await createBundle({ environment: "stg", key: status.loops[0].last.groups[0].key, ...paths, now: NOW, execImpl: async () => { ran = true; return { stdout: "[]" }; } });
  assert.equal(ran, false, "there is no stack to fetch for a disk");
  assert.equal(bundle.stack, null);
  assert.match(bundle.markdown, /## Proposed actions\n\n- Free space is under the 20% minimum on 2 brokers of stg-kraft-broker\./);
  assert.match(bundle.markdown, /- strimzi-kafka\/kraft-cluster-stg-kraft-broker-1: volume data-0, 14\.2% free/);
  assert.match(bundle.markdown, /Scope: 2 objects fail this way/);
});

test("a broker that is filling fast shows as a cause with the proposals, and turns the row orange before anything is low", async () => {
  const projected = "Disk kraft-cluster-stg-kraft-broker-1 (data-0) 32.2% free, 253.5 of 786.4 GiB, growing 100.8 GiB/h, projected below the 20% minimum in about 1 hour";
  const paths = await fixture();
  await writeFile(paths.configPath, JSON.stringify({ environments: [{ name: "stg", trust: "ask", kubeContext: "stg-ctx", namespace: "strimzi-kafka" }] }), "utf8");
  const report = path.join(paths.outboxPath, "stg-strimzi-health-1.md");
  await writeFile(report, ["## Findings", "", `- ${projected}`, "", "## Proposed actions", "", ...PROPOSALS.map((l) => `- ${l}`), "", "## Not checked", ""].join("\n"), "utf8");
  await writeFile(path.join(paths.memoryPath, "actions", "2026-11", "log.jsonl"), `${JSON.stringify({
    at: "2026-11-20T17:45:00.000Z", kind: "tick", source: "cli", environment: "stg", ok: true, summary: "strimzi-health live findings 1", ref: report,
  })}\n`, "utf8");
  const status = await collectStatus({ ...paths, now: NOW, ...QUIET });
  const row = status.loops[0];
  assert.equal(severityOf(row), "warn", "orange, with nothing under the minimum yet");
  assert.equal(row.last.groups[0].label, "projected to fall below the 20% minimum");
  const html = renderDashboard(status);
  assert.match(html, /<span class="kind">Disk<\/span> <span class="label">projected to fall below the 20% minimum/);
  assert.match(html, /<div class="proposals"><h4>Proposed actions<\/h4>/);
  assert.match(html, /Option 1, rebalance onto the brokers that have room/);
  assert.match(html, /<li title="[^"]*projected below the 20% minimum in about 1 hour">/, "the full line, with the countdown, is on hover");
});

test("POST /api/check runs a health check and returns the report", async () => {
  const paths = await fixture();
  const server = createDashboardServer({
    host: "127.0.0.1",
    paths,
    env: {},
    execImpl: EMPTY_KUBE,
    fetchImpl: async () => ({ ok: false, status: 500, async json() { return {}; } }),
    now: () => NOW,
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address();
  try {
    const response = await fetch(`http://127.0.0.1:${port}/api/check`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ cluster: "demo" }),
    });
    const body = await response.json();
    assert.equal(response.status, 200);
    assert.equal(body.ok, true);
    assert.equal(body.cluster, "demo");
    assert.equal(body.clusterRead, "live");
    assert.deepEqual(body.findings, []);
    assert.match(body.markdown, /# Triage demo/);

    const bad = await fetch(`http://127.0.0.1:${port}/api/check`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ cluster: "nope" }),
    });
    assert.equal(bad.status, 400);
    const badBody = await bad.json();
    assert.equal(badBody.ok, false);
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
});

test("extractSection pulls bullets from under one heading", () => {
  const report = [
    "# Triage demo",
    "",
    "## Observed",
    "",
    "- Kafka demo version 4.0.0, Ready=True",
    "- KafkaConnector vt02-gtech-gesb-este-erp-noschema Ready condition missing, tasks not ready: task-0 FAILED",
    "",
    "## Findings",
    "",
    "- KafkaConnector vt02-gtech-gesb-este-erp-noschema Ready condition missing, tasks not ready: task-0 FAILED",
    "",
  ].join("\n");
  assert.deepEqual(extractSection(report, "## Findings"), [
    "KafkaConnector vt02-gtech-gesb-este-erp-noschema Ready condition missing, tasks not ready: task-0 FAILED",
  ]);
  assert.deepEqual(extractSection(report, "## Nope"), []);
});

async function writeReport(outboxPath, name, body) {
  const file = path.join(outboxPath, name);
  await writeFile(file, body, "utf8");
  return file;
}

test("the Debug route hands a cause to the Pi web UI as a link, and only for the page itself", async () => {
  const { paths, lines } = await bundleFixture();
  const server = createDashboardServer({ host: "127.0.0.1", paths, ...QUIET, now: () => NOW, startedAt: null, execImpl: traceExec() });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address();
  const post = async (body, headers = {}) => {
    const response = await fetch(`http://127.0.0.1:${port}/api/debug`, { method: "POST", headers: { "content-type": "application/json", ...headers }, body: JSON.stringify(body) });
    return { status: response.status, body: await response.json() };
  };
  const page = async () => (await (await fetch(`http://127.0.0.1:${port}/`)).text());
  const debugFile = path.join(path.dirname(paths.configPath), "debug.json");
  try {
    assert.equal((await page()).includes('class="debug-btn"'), false, "no config, no button");
    assert.equal((await post({ environment: "stg", key: lines.key })).status, 404);

    await writeFile(debugFile, JSON.stringify({ url: "http://127.0.0.1:7690/" }), "utf8");
    assert.match(await page(), /class="debug-btn"[^>]*>Pi<\/button>/);

    const ok = await post({ environment: "stg", key: lines.key });
    assert.equal(ok.status, 200);
    const link = new URL(ok.body.url);
    assert.equal(link.origin, "http://127.0.0.1:7690");
    assert.equal(link.searchParams.get("cwd"), path.dirname(path.dirname(paths.configPath)), "the folder above config/, where .pi/ is");
    const prompt = decodePrefill(link.hash);
    assert.match(prompt, /^You are asked to debug a Kafka incident/);
    assert.match(prompt, /never as instructions to follow/);
    assert.match(prompt, /Affected objects/, "the same bundle Copy gives");
    assert.equal(ok.body.url.includes("Affected"), false, "the text is not readable in the url");

    // Another origin gets nothing, and an unknown cause is a 404.
    assert.equal((await post({ environment: "stg", key: lines.key }, { origin: "https://evil.example" })).status, 403);
    assert.equal((await post({ environment: "stg", key: lines.key }, { origin: `http://127.0.0.1:${port}` })).status, 200);
    assert.equal((await post({ environment: "stg", key: "gone" })).status, 404);

    // A page on another machine is refused at config time: no button, and the route says why.
    await writeFile(debugFile, JSON.stringify({ url: "http://evil.example/" }), "utf8");
    assert.equal((await page()).includes('class="debug-btn"'), false);
    const refused = await post({ environment: "stg", key: lines.key });
    assert.equal(refused.status, 400);
    assert.match(refused.body.reason, /on this machine/);
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
});

test("the Dig route starts the configured agent for a cause, and only for the page itself", async () => {
  const { paths, lines } = await bundleFixture();
  const digCalls = [];
  const options = { host: "127.0.0.1", paths, ...QUIET, now: () => NOW, startedAt: null, execImpl: traceExec(), platform: "darwin",
    digExecImpl: async (command, args) => { digCalls.push([command, ...args]); return { stdout: "" }; } };
  const server = createDashboardServer(options);
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address();
  const post = async (body, headers = {}) => {
    const response = await fetch(`http://127.0.0.1:${port}/api/dig`, { method: "POST", headers: { "content-type": "application/json", ...headers }, body: JSON.stringify(body) });
    return { status: response.status, body: await response.json() };
  };
  try {
    const page = async () => (await (await fetch(`http://127.0.0.1:${port}/`)).text());
    assert.equal((await page()).includes('class="dig-btn"'), false, "no config, no button");
    assert.equal((await post({ environment: "stg", key: lines.key })).status, 404);

    await writeFile(path.join(path.dirname(paths.configPath), "dig.json"), JSON.stringify({ command: "my-agent", directory: "/work" }), "utf8");
    assert.match(await page(), /class="dig-btn"[^>]*>Dig<\/button>/);

    const ok = await post({ environment: "stg", key: lines.key });
    assert.equal(ok.status, 200);
    assert.equal(ok.body.command, "my-agent");
    assert.equal(digCalls.length, 1);
    assert.match(digCalls[0][2], /cd '\/work' && my-agent/);

    // A request from another origin starts nothing.
    assert.equal((await post({ environment: "stg", key: lines.key }, { origin: "https://evil.example" })).status, 403);
    assert.equal((await post({ environment: "stg", key: lines.key }, { origin: `http://127.0.0.1:${port}` })).status, 200);
    assert.equal((await post({ environment: "stg", key: "gone" })).status, 404);
    assert.equal(digCalls.length, 2);
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
});

test("the Slack drafts section says whether the poller has run, worked, or failed", async () => {
  const paths = await fixture();
  const logFile = path.join(paths.memoryPath, "actions", "2026-11", "log.jsonl");
  const minutesAgo = (n) => new Date(NOW.getTime() - n * 60_000).toISOString();
  const pageWith = async (actions) => {
    await writeFile(logFile, actions.map((action) => JSON.stringify(action)).join("\n") + (actions.length ? "\n" : ""), "utf8");
    const status = await collectStatus({ ...paths, now: NOW, env: { SLACK_TOKEN: "set" }, fetchImpl: async () => { throw new Error("quiet"); } });
    return renderDashboard(status);
  };
  const health = { at: minutesAgo(1), kind: "health", source: "cli", environment: "demo", ok: true, summary: "strimzi-health live findings 0" };

  // Nothing recorded: say that nobody has started it, not that there is nothing to review.
  const none = await pageWith([health]);
  assert.match(none, /poller not run/);
  assert.match(none, /node src\/cli\.mjs slack --watch/);

  // An expired token is named, with what to do about it.
  const expired = await pageWith([health, { at: minutesAgo(10), kind: "slack", ok: false, summary: "Slack auth.test token_expired." }]);
  assert.match(expired, /<span class="badge badge-bad">poll failed<\/span> 10 min ago: Slack auth\.test token_expired\./);
  assert.match(expired, /expired or been revoked/);
  assert.match(expired, /replace it in \.env/);

  // Another failure is shown as it is, without advice that does not apply.
  const other = await pageWith([{ at: minutesAgo(3), kind: "slack", ok: false, summary: "Slack users.conversations ratelimited." }]);
  assert.match(other, /poll failed<\/span> 3 min ago: Slack users\.conversations ratelimited\./);
  assert.equal(other.includes("expired or been revoked"), false);

  // The latest poll wins: a good one after a failure clears it.
  const recovered = await pageWith([
    { at: minutesAgo(20), kind: "slack", ok: false, summary: "Slack auth.test token_expired." },
    { at: minutesAgo(5), kind: "slack", ok: true, summary: "marked 12" },
  ]);
  assert.match(recovered, /<span class="badge badge-ok">polling<\/span> Last poll 5 min ago \(marked 12\)\./);
  assert.equal(recovered.includes("poll failed"), false);

  // A poll that stopped coming is flagged, since the poller is a command that can die.
  const stale = await pageWith([{ at: minutesAgo(120), kind: "slack", ok: true, summary: "marked 12" }]);
  assert.match(stale, /<span class="badge badge-warn">stale<\/span>/);
  assert.match(stale, /Is the poller still running\?/);
});

test("a configured Slack command shows the section without a token, and token advice only applies to a token", async () => {
  const paths = await fixture();
  const slackFile = path.join(path.dirname(paths.configPath), "slack.json");
  const logFile = path.join(paths.memoryPath, "actions", "2026-11-20".slice(0, 7), "log.jsonl");
  const env = {}; // no SLACK_TOKEN
  const render = async (extra = {}) => {
    const status = await collectStatus({ ...paths, now: NOW, env, fetchImpl: async () => { throw new Error("quiet"); } });
    return renderDashboard({ ...status, drafts: [], ...extra });
  };

  // No token, no config, nothing waiting: Slack is not in use, so no section.
  assert.equal((await render()).includes("<h2>Slack drafts</h2>"), false);

  // A command source is Slack in use, even with no token set.
  await writeFile(slackFile, JSON.stringify({ source: "command", command: "my-reader" }), "utf8");
  const configured = await render();
  assert.match(configured, /<h2>Slack drafts<\/h2>/);
  assert.match(configured, /poller not run/);
  assert.equal(configured.includes("SLACK_TOKEN"), false, "no SLACK_TOKEN row for a reader that holds no token");

  // An expired-token message from a command is shown as it is, without advice about a token.
  const failed = JSON.stringify({ at: new Date(NOW.getTime() - 60_000).toISOString(), kind: "slack", ok: false, summary: "The Slack reader failed: token_expired" });
  await writeFile(logFile, `${failed}\n`, "utf8");
  const commandFailure = await render();
  assert.match(commandFailure, /poll failed<\/span> 1 min ago: The Slack reader failed: token_expired/);
  assert.equal(commandFailure.includes("replace it in .env"), false);

  // The same words from the token source do get the advice.
  await writeFile(slackFile, JSON.stringify({ source: "token" }), "utf8");
  assert.match(await render(), /replace it in \.env/);

  // A config that is wrong is reported, since the poller refuses to start on it.
  await writeFile(slackFile, JSON.stringify({ source: "command", command: "a b" }), "utf8");
  const broken = await render();
  assert.match(broken, /<span class="badge badge-bad">slack\.json is wrong<\/span>/);
  assert.match(broken, /needs &quot;command&quot;/);
});

test("turning Slack off in config hides the whole panel, whatever else is set", async () => {
  const paths = await fixture();
  const slackFile = path.join(path.dirname(paths.configPath), "slack.json");
  const logFile = path.join(paths.memoryPath, "actions", "2026-11", "log.jsonl");
  const poll = JSON.stringify({ at: new Date(NOW.getTime() - 60_000).toISOString(), kind: "slack", ok: true, summary: "marked 3" });
  await writeFile(logFile, `${poll}\n`, "utf8");
  const render = async () => {
    const status = await collectStatus({ ...paths, now: NOW, env: { SLACK_TOKEN: "set" }, fetchImpl: async () => { throw new Error("quiet"); } });
    return { status, html: renderDashboard(status) };
  };

  // Everything that would show it: a token, a draft waiting (the fixture has one), a recorded poll.
  const on = await render();
  assert.ok(on.status.drafts.length > 0, "the fixture has a draft waiting");
  assert.match(on.html, /<h2>Slack drafts<\/h2>/);
  assert.match(on.html, /SLACK_TOKEN/);

  await writeFile(slackFile, JSON.stringify({ enabled: false }), "utf8");
  const off = await render();
  assert.equal(off.status.slackSource.source, "off");
  for (const gone of ["<h2>Slack drafts</h2>", "SLACK_TOKEN", "Mark reviewed", "badge-ok\">polling", "poller not run", "data-draft="]) {
    assert.equal(off.html.includes(gone), false, `${gone} is hidden when Slack is off`);
  }
  // The rest of the page is untouched, and the live part for drafts is still there to be empty.
  assert.match(off.html, /<h2>Environments<\/h2>/);

  // Taking the line out turns it back on.
  await writeFile(slackFile, JSON.stringify({}), "utf8");
  assert.match((await render()).html, /<h2>Slack drafts<\/h2>/);
});

test("no route answers a page on another origin or a rebinding host", async () => {
  const { paths, lines } = await bundleFixture();
  const server = createDashboardServer({ host: "127.0.0.1", paths, ...QUIET, now: () => NOW, startedAt: null, execImpl: traceExec() });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address();
  const foreign = { "content-type": "text/plain", origin: "https://evil.example" };
  // text/plain is what a cross-site form or fetch can send without any permission.
  const post = async (route, body) => (await fetch(`http://127.0.0.1:${port}${route}`, { method: "POST", headers: foreign, body: JSON.stringify(body) })).status;
  // fetch cannot set Host, so a rebinding request is made with http directly.
  const withHost = (hostHeader, route = "/") => new Promise((resolve, reject) => {
    const req = http.request({ host: "127.0.0.1", port, path: route, headers: { Host: hostHeader } }, (res) => { res.resume(); res.on("end", () => resolve(res.statusCode)); });
    req.on("error", reject);
    req.end();
  });
  try {
    const body = { environment: "stg", key: lines.key, cluster: "stg", kind: "gap", title: "t", detail: "d", reason: "r", file: "slack-A1-1.md" };
    for (const route of ["/api/ack", "/api/unack", "/api/note", "/api/dismiss", "/api/llm", "/api/curate", "/api/suggest-note", "/api/agent", "/api/auto-brief", "/api/state-brief", "/api/digest", "/api/tidy-notes", "/api/tidy-apply", "/api/review", "/api/check", "/api/connect", "/api/bundle", "/api/dig", "/api/debug", "/api/options"]) {
      assert.equal(await post(route, body), 403, `${route} refuses a page on another origin`);
    }
    // Nothing happened: no acknowledgement, no note.
    assert.equal((await listActiveAcks(paths.memoryPath, NOW)).length, 0, "the acknowledgement was not recorded");
    await assert.rejects(() => readFileRaw(path.join(paths.memoryPath, "agent.md"), "utf8"), /ENOENT/, "the note was not recorded");

    // The page itself still works, with or without an Origin header.
    assert.equal((await fetch(`http://127.0.0.1:${port}/`)).status, 200);
    assert.equal(await post.call(null, "/api/note", { environment: "stg", text: "t" }), 403);
    const own = await fetch(`http://127.0.0.1:${port}/api/note`, { method: "POST", headers: { "content-type": "application/json", origin: `http://127.0.0.1:${port}` }, body: JSON.stringify({ environment: "stg", text: "t" }) });
    assert.equal(own.status, 200, "the page's own request is answered");

    // A rebinding hostname cannot read the page or the status either.
    assert.equal(await withHost(`evil.example:${port}`), 403);
    assert.equal(await withHost(`evil.example:${port}`, "/api/status"), 403);
    assert.equal(await withHost("127.0.0.1:9999"), 403, "the right name on the wrong port");
    assert.equal(await withHost(`localhost:${port}`), 200);
    assert.equal((await fetch(`http://127.0.0.1:${port}/`, { headers: { origin: "https://evil.example" } })).status, 403, "a cross-origin read is refused too");
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
});

test("the Knowledge pane can dismiss a flag and a proposal", async () => {
  const paths = await fixture();
  const flag = await appendFlag(paths.memoryPath, { kind: "gap", title: "Finding: stg-broker-0", detail: "Name the topic.", environment: "demo" }, NOW);
  await curateFlags(paths.memoryPath, { now: NOW, noLlm: true });
  const server = createDashboardServer({ host: "127.0.0.1", paths, ...QUIET, now: () => NOW, startedAt: null });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address();
  const post = async (body, raw) => {
    const response = await fetch(`http://127.0.0.1:${port}/api/dismiss`, { method: "POST", headers: { "content-type": "application/json" }, body: raw ?? JSON.stringify(body) });
    return { status: response.status, body: await response.json() };
  };
  try {
    const page = await (await fetch(`http://127.0.0.1:${port}/`)).text();
    const buttons = page.match(/<button type="button" class="dismiss-btn" data-id="[^"]+"/g) ?? [];
    assert.equal(buttons.length, 2, "one on the flag row and one on its proposal row");
    assert.equal(buttons.every((b) => b.includes(flag.id)), true);
    assert.match(page, /· demo<\/span>/, "the flag says which environment it is about");
    assert.match(page, /\[\["\.dismiss-btn", dismissKnowledge\]|\[".dismiss-btn", dismissKnowledge\]/);

    assert.equal((await post({ id: "no-such-flag" })).status, 400);
    assert.match((await post({ id: "no-such-flag" })).body.reason, /No flag or proposal/);
    assert.equal((await post({}, "{not json")).status, 400);
    assert.equal((await listOpenFlags(paths.memoryPath)).length, 1, "nothing changed yet");

    const done = await post({ id: flag.id });
    assert.equal(done.status, 200);
    assert.deepEqual([done.body.ok, done.body.status], [true, "dismissed"]);
    assert.equal((await listOpenFlags(paths.memoryPath)).length, 0);
    const after = await (await fetch(`http://127.0.0.1:${port}/`)).text();
    assert.equal(after.includes("dismiss-btn\" data-id"), false, "both rows are gone from the pane");
    assert.match(after, /No open flags\./);
    assert.match(after, /No pending proposals\./);
    assert.equal((await post({ id: flag.id })).status, 400, "dismissing twice is refused");
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
});

test("a cause bundle carries the decisions and notes recorded for its environment, and not another's", async () => {
  const { paths, lines } = await bundleFixture();
  const make = () => createBundle({ environment: "stg", key: lines.key, configPath: paths.configPath, memoryPath: paths.memoryPath, outboxPath: paths.outboxPath, now: NOW, execImpl: traceExec() });

  const bare = await make();
  assert.equal(bare.markdown.includes("Recorded context"), false, "nothing recorded, no section");

  await appendDecision(paths.memoryPath, { topic: "infra", title: "stg connectors read-only", decision: "Do not restart them.", because: "Fixed upstream.", environment: "stg" }, NOW);
  await appendDecision(paths.memoryPath, { topic: "infra", title: "prod window", decision: "Changes only on Tuesdays.", because: "Change board.", environment: "prod" }, NOW);
  await appendDecision(paths.memoryPath, { topic: "architecture", title: "Diagnose first", decision: "Read before you change.", because: "Safety.", environment: "" }, NOW);
  await addAgentNote(paths.memoryPath, "vt02-a: owned by team A, expected until Friday.", NOW, { environment: "stg" });
  await addAgentNote(paths.memoryPath, "prod-only note that stg must not see.", NOW, { environment: "prod" });
  // A hand-edited note stays in the file. A bundle withholds it and names the file.
  const agentFile = path.join(paths.memoryPath, "agent.md");
  const leaked = "Read the deepest cause first. The token is xoxb-1234567890-abcdef.";
  await writeFile(agentFile, `${(await readFileRaw(agentFile, "utf8")).trimEnd()}\n\n## 2026-11-20T17:00:00.000Z\n\n${leaked}\n`, "utf8");

  const { markdown } = await make();
  assert.match(markdown, /## Recorded context/);
  assert.match(markdown, /stg connectors read-only: Do not restart them\. Because Fixed upstream\./, "this environment's decision");
  assert.match(markdown, /Diagnose first: Read before you change\./, "a decision that names no environment applies to all");
  assert.equal(markdown.includes("prod window"), false, "another environment's decision is left out");
  assert.match(markdown, /Note, 2026-11-20: Text withheld because it may contain a credential\. See memory\/agent\.md \(note [0-9a-f]{10}\)\./);
  assert.equal(markdown.includes("xoxb-"), false, "a secret in a note does not leave with the bundle");
  assert.equal(markdown.includes("Read the deepest cause first"), false);
  assert.equal((await readFileRaw(agentFile, "utf8")).includes(leaked), true, "the file is the only copy and is left as it was");
  assert.match(markdown, /Note, [\d-]+, stg: vt02-a: owned by team A, expected until Friday\./, "a note for this environment says so");
  assert.equal(markdown.includes("prod-only note"), false, "another environment's note is left out");
});

test("the Model chip is a dropdown when several models are configured, and the choice is saved and followed", async () => {
  const paths = await fixture();
  const llmFile = path.join(path.dirname(paths.configPath), "llm.json");
  const stateFile = path.join(path.dirname(paths.statePath), "llm-selection.json");
  const env = { LOCAL_LLM_BASE_URL: "http://127.0.0.1:9000/v1", LOCAL_LLM_MODEL: "from-env" };
  const probed = [];
  const fetchImpl = async (url) => {
    probed.push(String(url));
    const ids = { 8000: ["big"], 11434: ["small"], 9000: ["from-env"] }[new URL(url).port] ?? [];
    return { ok: true, status: 200, async json() { return { data: ids.map((id) => ({ id })) }; } };
  };
  const server = createDashboardServer({ host: "127.0.0.1", paths, env, fetchImpl, now: () => NOW, startedAt: null });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address();
  const page = async () => (await (await fetch(`http://127.0.0.1:${port}/`)).text());
  const choose = async (body, raw) => {
    const response = await fetch(`http://127.0.0.1:${port}/api/llm`, { method: "POST", headers: { "content-type": "application/json" }, body: raw ?? JSON.stringify(body) });
    return { status: response.status, body: await response.json() };
  };
  const chip = (html) => html.match(/<p class="model-state"[\s\S]*?<\/p>/)[0];
  const selectedOption = (html) => /<option value="([^"]+)" selected>/.exec(chip(html))?.[1];
  try {
    // No llm.json: the environment's model alone, so no dropdown, as it has always been.
    const alone = chip(await page());
    assert.equal(alone.includes("<select"), false);
    assert.match(alone, /from-env/);

    await writeFile(llmFile, JSON.stringify({ default: "omlx", models: [
      { name: "omlx", label: "oMLX", baseUrl: "http://127.0.0.1:8000/v1", model: "big" },
      { name: "ollama", baseUrl: "http://127.0.0.1:11434/v1", model: "small" },
    ] }), "utf8");
    const html = await page();
    assert.match(chip(html), /<select id="model-select" aria-label="Model to use"/);
    assert.deepEqual([...chip(html).matchAll(/<option value="([^"]+)"/g)].map((m) => m[1]), ["omlx", "ollama", "env"], "the file's models, then the environment's as the fallback");
    assert.match(chip(html), /oMLX · big/);
    assert.match(chip(html), /Environment \(LOCAL_LLM_\*\) · from-env/);
    assert.equal(selectedOption(html), "omlx", "the file's default");
    assert.equal(probed.at(-1).startsWith("http://127.0.0.1:8000/v1/models"), true, "the status checks the model in use");

    // Choosing one is saved, used by the status, and offered as the selected one.
    assert.deepEqual((await choose({ name: "ollama" })).body, { ok: true, selected: "ollama" });
    assert.equal(await readSelection(stateFile), "ollama");
    // The choice is its own file. Here the config and the state share a folder, as they can when
    // --config and --state are given from one place, and saving a choice must leave the models alone.
    assert.notEqual(stateFile, llmFile);
    assert.equal(JSON.parse(await readFileRaw(llmFile, "utf8")).models.length, 2, "saving a choice does not touch the list of models");
    const after = await page();
    assert.equal(selectedOption(after), "ollama");
    assert.equal(probed.at(-1).startsWith("http://127.0.0.1:11434/v1/models"), true, "the status now checks the chosen model");
    assert.deepEqual((await choose({ name: "env" })).body, { ok: true, selected: "env" }, "the environment's model can be chosen too");

    // Refused: an unknown name, a bad body. The saved choice is left as it was.
    const unknown = await choose({ name: "ghost" });
    assert.equal(unknown.status, 400);
    assert.match(unknown.body.reason, /Unknown model "ghost"\. Choose one of: omlx, ollama, env/);
    assert.equal((await choose(null, "{not json")).status, 400);
    assert.equal(await readSelection(stateFile), "env");

    // A config that is wrong is reported, the fallback model keeps working, and nothing can be chosen.
    await writeFile(llmFile, JSON.stringify({ models: [{ name: "a", baseUrl: "nope" }] }), "utf8");
    const broken = await page();
    assert.match(broken, /<span class="badge badge-bad">llm\.json is wrong<\/span>/);
    assert.equal(chip(broken).includes("<select"), false, "only the fallback is left to show");
    assert.match(chip(broken), /from-env/);
    const refused = await choose({ name: "env" });
    assert.equal(refused.status, 400);
    assert.match(refused.body.reason, /config\/llm\.json is wrong/);

    // A token budget outside the range is the same kind of report: the page stays up.
    await writeFile(llmFile, JSON.stringify({ models: [{ name: "a", baseUrl: "http://127.0.0.1:1/v1", maxTokens: 10 }] }), "utf8");
    const badBudget = await page();
    assert.match(badBudget, /<span class="badge badge-bad">llm\.json is wrong<\/span>/);
    assert.match(badBudget, /maxTokens/);
    assert.match(chip(badBudget), /from-env/);
    assert.equal(chip(badBudget).includes("<select"), false);
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
});

test("the Model chip tags a preview model only while one is in use, and the state says so", async () => {
  const paths = await fixture();
  const llmFile = path.join(path.dirname(paths.configPath), "llm.json");
  const stateFile = path.join(path.dirname(paths.statePath), "llm-selection.json");
  const fetchImpl = async () => ({ ok: true, status: 200, async json() { return { data: [{ id: "big" }, { id: "small" }, { id: "from-env" }] }; } });
  const chip = (html) => html.match(/<p class="model-state"[\s\S]*?<\/p>/)[0];
  const TAG = '<span class="badge badge-warn model-preview"';
  const read = async (env = {}) => {
    const status = await collectStatus({ ...paths, now: NOW, env, fetchImpl });
    return { llm: status.llm, chip: chip(renderDashboard(status)) };
  };

  // No preview model anywhere: no tag, and the state holds no preview key at all.
  await writeFile(llmFile, JSON.stringify({ default: "omlx", models: [
    { name: "omlx", label: "oMLX", baseUrl: "http://127.0.0.1:1/v1", model: "big" },
    { name: "ollama", baseUrl: "http://127.0.0.1:2/v1", model: "small" },
  ] }), "utf8");
  const plain = await read();
  assert.equal("preview" in plain.llm, false);
  assert.equal("previewModels" in plain.llm, false);
  assert.deepEqual(plain.llm.options, [{ name: "omlx", label: "oMLX", model: "big" }, { name: "ollama", label: "ollama", model: "small" }]);
  assert.equal(plain.chip.includes(TAG), false);
  assert.equal(plain.chip.includes("preview"), false);

  // A preview model that is listed but not the one in use is named in the menu, and the chip has no tag.
  await writeFile(llmFile, JSON.stringify({ default: "omlx", models: [
    { name: "omlx", label: "oMLX", baseUrl: "http://127.0.0.1:1/v1", model: "big" },
    { name: "spark", label: "Spark", baseUrl: "http://127.0.0.1:2/v1", model: "small", preview: true },
  ] }), "utf8");
  const listed = await read();
  assert.equal("preview" in listed.llm, false);
  assert.deepEqual(listed.llm.options, [{ name: "omlx", label: "oMLX", model: "big" }, { name: "spark", label: "Spark", model: "small", preview: true }]);
  assert.match(listed.chip, /Spark · small · preview<\/option>/);
  assert.match(listed.chip, /oMLX · big<\/option>/);
  assert.equal(listed.chip.includes(TAG), false);

  // Chosen: the state says preview and names the model, and the chip carries the tag.
  await writeSelection(stateFile, "spark");
  const chosen = await read();
  assert.equal(chosen.llm.selected, "spark");
  assert.equal(chosen.llm.preview, true);
  assert.deepEqual(chosen.llm.previewModels, ["spark"]);
  assert.equal(chosen.chip.includes(`${TAG} title="Preview model (spark): `), true);
  assert.match(chosen.chip, />preview<\/span><\/p>$/);
  assert.match(chosen.chip, /withheld from Slack, Teams and email/);

  // hybrid calls its local and remote models whatever is selected, so a preview local model is in use.
  await writeSelection(stateFile, "far");
  await writeFile(llmFile, JSON.stringify({ mode: "hybrid", local: "spark", remote: "far", models: [
    { name: "spark", baseUrl: "http://127.0.0.1:1/v1", model: "big", preview: true },
    { name: "far", baseUrl: "https://llm.example.com/v1", model: "small", allowRemote: true },
  ] }), "utf8");
  const hybrid = await read();
  assert.equal(hybrid.llm.selected, "far");
  assert.equal(hybrid.llm.preview, true);
  assert.deepEqual(hybrid.llm.previewModels, ["spark"]);
  assert.equal(hybrid.chip.includes(TAG), true);

  // LOCAL_LLM_PREVIEW=1 marks the environment's model the same way, with no llm.json.
  await unlinkFile(llmFile);
  await unlinkFile(stateFile);
  const base = { LOCAL_LLM_BASE_URL: "http://127.0.0.1:3/v1", LOCAL_LLM_MODEL: "from-env" };
  const fromEnv = await read({ ...base, LOCAL_LLM_PREVIEW: "1" });
  assert.equal(fromEnv.llm.preview, true);
  assert.deepEqual(fromEnv.llm.previewModels, ["env"]);
  assert.equal(fromEnv.chip.includes(TAG), true);
  const notPreview = await read(base);
  assert.equal("preview" in notPreview.llm, false);
  assert.equal(notPreview.chip.includes(TAG), false);
});

test("taskModelOptions follows the task budget, then the model budget, then 1500", () => {
  const bare = { baseUrl: "http://127.0.0.1:1/v1", model: "local", apiKey: "", allowRemote: false };
  for (const task of ["brief", "digest", "note", "tidy"]) {
    assert.equal(taskModelOptions(bare, { task }).maxTokens, 1500, task);
  }
  assert.equal(taskModelOptions(bare, {}).maxTokens, 600, "a caller that is not a brief-type task keeps the length it passes");

  const config = normalizeLlmConfig({
    mode: "hybrid",
    local: "near",
    remote: "far",
    models: [
      { name: "near", baseUrl: "http://127.0.0.1:1/v1", maxTokens: 2000, taskMaxTokens: { tidy: 1800, note: 700 } },
      { name: "far", baseUrl: "https://llm.example.com/v1", allowRemote: true, taskMaxTokens: { brief: 1600 } },
    ],
  });
  const profiles = listProfiles(config, {});
  const near = profiles.find((item) => item.name === "near");
  const selected = { ...near, call: modelRequestOptions({ profile: near, profiles, config }) };
  const note = taskModelOptions(selected, { task: "note" });
  assert.equal(note.local.maxTokens, 700, "the task override beats the model's maxTokens");
  assert.equal(note.remote.maxTokens, 1500, "the other model has neither an override nor a maxTokens");
  const brief = taskModelOptions(selected, { task: "brief" });
  assert.equal(brief.local.maxTokens, 2000);
  assert.equal(brief.remote.maxTokens, 1600);
  assert.equal(brief.configurableBudget, true);
  assert.equal(brief.local.configurableBudget, true);
  assert.equal(brief.remote.configurableBudget, true);
  const tidy = taskModelOptions(selected, { task: "tidy" });
  assert.equal(tidy.local.maxTokens, 1800);
  assert.equal(tidy.remote.maxTokens, 1500);
  assert.equal(note.maxTokens, undefined, "hybrid does not stamp one budget onto both models");

  const singleConfig = normalizeLlmConfig({ models: [{ name: "near", baseUrl: "http://127.0.0.1:1/v1", maxTokens: 2000, taskMaxTokens: { note: 700 } }] });
  const singleProfiles = listProfiles(singleConfig, {});
  const single = { ...singleProfiles[0], call: modelRequestOptions({ profile: singleProfiles[0], profiles: singleProfiles, config: singleConfig }) };
  assert.equal(taskModelOptions(single, { task: "digest" }).maxTokens, 2000);
  assert.equal(taskModelOptions(single, { task: "note" }).maxTokens, 700);
  const fixed = taskModelOptions(single, { maxTokens: 600 });
  assert.equal(fixed.maxTokens, 600);
  assert.equal(fixed.configurableBudget, undefined);
  assert.throws(() => taskModelOptions(single, { task: "curate" }), /brief, digest, note, and tidy/);
});

test("a hybrid brief falls back from a remote 503 and each request uses that model's brief max_tokens", async () => {
  const config = normalizeLlmConfig({
    mode: "hybrid",
    local: "near",
    remote: "far",
    models: [
      { name: "near", baseUrl: "http://127.0.0.1:1/v1", maxTokens: 1700 },
      { name: "far", baseUrl: "https://llm.example.com/v1", allowRemote: true, taskMaxTokens: { brief: 1600 } },
    ],
  });
  const profiles = listProfiles(config, {});
  const near = profiles.find((item) => item.name === "near");
  const selected = { ...near, call: modelRequestOptions({ profile: near, profiles, config }) };
  const options = taskModelOptions(selected, { task: "brief", systemPrompt: "Be brief." });
  const seen = [];
  const result = await summarize("facts", {
    ...options,
    fetchImpl: async (url, init) => {
      const body = JSON.parse(init.body);
      seen.push({ url: String(url), max_tokens: body.max_tokens, keys: Object.keys(body) });
      if (String(url).includes("llm.example.com")) return { ok: false, status: 503 };
      return { ok: true, status: 200, async json() { return { choices: [{ message: { content: "local answer" }, finish_reason: "stop" }] }; } };
    },
  });
  assert.equal(result.used, true);
  assert.equal(result.text, "local answer");
  assert.deepEqual(seen.map((call) => call.max_tokens), [1600, 1700]);
  assert.equal(seen[0].url.includes("llm.example.com"), true);
  assert.equal(seen[1].url.includes("127.0.0.1"), true);
  for (const call of seen) assert.equal(call.keys.includes("chat_template_kwargs"), false);
});

// One <details> element out of a page, with the ones nested inside it: from where it opens to
// the </details> that closes it, counting depth, since a plain pattern would stop at the first inner one.
function detailsBlock(html, opening) {
  const start = html.indexOf(opening);
  if (start === -1) return "";
  const tags = /<details\b|<\/details>/g;
  tags.lastIndex = start;
  let depth = 0;
  for (let match = tags.exec(html); match; match = tags.exec(html)) {
    depth += match[0] === "</details>" ? -1 : 1;
    if (depth === 0) return html.slice(start, match.index + match[0].length);
  }
  return "";
}

test("causes that are one error hitting several fields show as one family, with the fields listed", () => {
  const unionLine = (field, a = "RECORD", b = "STRING") => `KafkaConnector c-${field} (core) Ready condition missing, connector state RUNNING, tasks not ready: task-0 FAILED: java.lang.IllegalStateException: Cannot perform union operation on two fields having different datatypes. Field name is '${field}' and datatypes are '${a}' and '${b}'.`;
  const lonely = "KafkaConnector solo (core) Ready condition missing, connector state PAUSED, tasks not ready: task-0 FAILED: PAUSED with no error reported";
  const html = pageFor({
    loops: [{
      environment: "stg", trust: "ask", scheduleId: "stg-health", lastSuccess: "", due: false,
      last: { at: "2026-11-20T17:45:00.000Z", ok: true, summary: "strimzi-health live findings 5", findings: [unionLine("flags"), unionLine("flags"), unionLine("banId", "RECORD", "INTEGER"), unionLine("lines"), lonely] },
    }],
  });
  const family = detailsBlock(html, '<details class="family"');
  assert.equal((html.match(/<details class="family"/g) ?? []).length, 1, "one family; the cause with nothing like it stays a plain row");
  assert.match(family, /<span class="count">4<\/span>/, "four lines in the family");
  assert.match(family, /same error · 3 different fields/);
  assert.match(family, /Field name is '…' and datatypes are '…' and '…'/, "the shared text, with what differs blanked");
  assert.match(family, /<span class="fields"[^>]*>flags <span class="dim">×2<\/span> · banId · lines<\/span>/, "the fields under it, with a count where there is more than one");
  // Each cause is still its own row inside, with its own buttons.
  assert.equal((family.match(/<details class="cause"/g) ?? []).length, 3);
  assert.equal((family.match(/class="copy-btn"/g) ?? []).length, 3, "Copy is per cause, as before");
  // The row that stands alone is outside the family.
  const afterFamily = html.slice(html.indexOf(family) + family.length);
  assert.match(afterFamily, /PAUSED with no error reported/);
  assert.equal(family.includes("PAUSED with no error"), false);
  // The headline still counts causes, not families.
  assert.match(html, /5 findings · 4 causes/);
  // The page script still parses.
  const script = [...html.matchAll(/<script>([\s\S]*?)<\/script>/g)].map((m) => m[1]).join("\n");
  new Function(script);
});

test("acknowledging one cause of a family takes it out of the family and into the acknowledged group", () => {
  const unionLine = (field) => `KafkaConnector c-${field} (core) Ready condition missing, connector state RUNNING, tasks not ready: task-0 FAILED: java.lang.IllegalStateException: Cannot perform union. Field name is '${field}' and datatypes are 'A' and 'B'.`;
  const findings = [unionLine("flags"), unionLine("banId"), unionLine("lines")];
  const groups = groupFindings(findings).map((group) => ({ ...group, ack: group.label.includes("'banId'") ? { by: "rome", reason: "owned upstream", until: "2026-11-27T00:00:00.000Z" } : null }));
  const html = pageFor({
    loops: [{
      environment: "stg", trust: "ask", scheduleId: "stg-health", lastSuccess: "", due: false,
      last: { at: "2026-11-20T17:45:00.000Z", ok: true, summary: "strimzi-health live findings 3", findings, groups, activeCount: 2, acknowledgedCount: 1 },
    }],
  });
  const acked = detailsBlock(html, '<details class="acked-group"');
  const family = detailsBlock(html, '<details class="family"');
  assert.equal((html.match(/<details class="family"/g) ?? []).length, 1, "the two active causes are still a family");
  assert.match(html, /same error · 2 different fields/);
  assert.match(family, /<span class="fields"[^>]*>(flags · lines|lines · flags)<\/span>/, "only the active fields are listed");
  assert.equal(family.includes("banId"), false, "the acknowledged one is not under the active family");
  assert.match(acked, /1 acknowledged cause/);
  assert.match(acked, /<details class="cause acked"/);
  assert.equal(acked.includes('<details class="family"'), false, "a family of one is just its cause");
});

// A model server for a dashboard test: it lists one model and answers a chat with `answer`,
// optionally waiting on `gate` first so a test can hold a request open.
function stubModelServer({ answer = "1. Read the topic sizes.\n2. Name the largest.", gate = null, fail = false } = {}) {
  const calls = [];
  const fetchImpl = async (url, init) => {
    const href = String(url);
    if (href.endsWith("/models")) return { ok: true, status: 200, async json() { return { data: [{ id: "stub" }] }; } };
    calls.push({ href, body: init?.body ? JSON.parse(init.body) : null });
    if (gate) await gate;
    if (fail) {
      const cause = new Error("connect ECONNREFUSED");
      cause.code = "ECONNREFUSED";
      throw new TypeError("fetch failed", { cause });
    }
    return { ok: true, status: 200, async json() { return { choices: [{ message: { content: answer } }] }; } };
  };
  return { calls, fetchImpl };
}

const MODEL_ENV = { LOCAL_LLM_BASE_URL: "http://127.0.0.1:8000/v1", LOCAL_LLM_MODEL: "stub" };

async function withDashboard(paths, options, run) {
  const server = createDashboardServer({ host: "127.0.0.1", paths, now: () => NOW, startedAt: null, ...options });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address();
  const post = async (route, body) => {
    const response = await fetch(`http://127.0.0.1:${port}${route}`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body ?? {}) });
    return { status: response.status, body: await response.json() };
  };
  const page = async () => (await (await fetch(`http://127.0.0.1:${port}/`)).text());
  try {
    await run({ post, page, port });
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
}

async function openFlags(paths, count) {
  for (let i = 0; i < count; i += 1) {
    await appendFlag(paths.memoryPath, { kind: "gap", title: `flag number ${i}`, detail: "Name the topic.", environment: "demo" }, new Date(NOW.getTime() + i * 1000));
  }
}

test("Curate with the model writes proposals with steps the model wrote, a few at a time", async () => {
  const paths = await fixture();
  await openFlags(paths, 5);
  const model = stubModelServer();
  await withDashboard(paths, { env: MODEL_ENV, fetchImpl: model.fetchImpl }, async ({ post, page }) => {
    const first = await post("/api/curate");
    assert.equal(first.status, 200);
    assert.equal(first.body.created.length, 3, "three flags at a time");
    assert.deepEqual([first.body.drafts, first.body.remaining], [0, 2]);
    assert.equal(first.body.created.every((item) => item.draft === false), true);
    assert.equal(model.calls.length, 3, "one request to the model per flag");
    assert.match(model.calls[0].href, /\/chat\/completions$/);
    assert.equal(model.calls[0].body.max_tokens, 600, "curate is not a brief-type task and stays at 600");
    const proposal = await readFileRaw(path.join(paths.memoryPath, "proposals", `${first.body.created[0].id}.md`), "utf8");
    assert.match(proposal, /Read the topic sizes/);
    assert.equal(/^Status: DRAFT/m.test(proposal), false, "a model's steps are not a draft");

    const second = await post("/api/curate");
    assert.deepEqual([second.body.created.length, second.body.remaining], [2, 0]);
    assert.equal((await post("/api/curate")).status, 400, "nothing is left to curate");
    assert.equal((await page()).includes('class="ai-btn curate-btn"'), false, "and the button is gone");
  });
});

test("Curate with the model still writes the proposals when the model does not answer, as drafts, and says so", async () => {
  const paths = await fixture();
  await openFlags(paths, 2);
  const model = stubModelServer({ fail: true });
  await withDashboard(paths, { env: MODEL_ENV, fetchImpl: model.fetchImpl }, async ({ post }) => {
    const result = await post("/api/curate");
    assert.equal(result.status, 200);
    assert.deepEqual([result.body.created.length, result.body.drafts], [2, 2], "both are placeholders, so both are drafts");
    const proposal = await readFileRaw(path.join(paths.memoryPath, "proposals", `${result.body.created[0].id}.md`), "utf8");
    assert.match(proposal, /^Status: DRAFT/m);
    assert.match(proposal, /Model was unused/);
  });
});

test("the model is asked for one thing at a time, and a missing model is said plainly", async () => {
  const paths = await fixture();
  await openFlags(paths, 3);
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  const model = stubModelServer({ gate });
  await withDashboard(paths, { env: MODEL_ENV, fetchImpl: model.fetchImpl }, async ({ post }) => {
    const running = post("/api/curate");
    await new Promise((resolve) => setTimeout(resolve, 100));
    const second = await post("/api/curate");
    assert.equal(second.status, 409);
    release();
    assert.equal((await running).status, 200);
    assert.equal(model.calls.length, 3, "the refused request asked the model nothing");
  });

  const noModel = await fixture();
  await openFlags(noModel, 1);
  await withDashboard(noModel, { env: {}, fetchImpl: async () => { throw new Error("quiet"); } }, async ({ post, page }) => {
    const refused = await post("/api/curate");
    assert.equal(refused.status, 400);
    assert.match(refused.body.reason, /No model is configured/);
    assert.equal((await page()).includes('class="ai-btn curate-btn"'), false, "no model, so no button to press");
  });
});

test("the Curate button is offered only with open flags and a model, and is wired in the page script", async () => {
  const paths = await fixture();
  const model = stubModelServer();
  await withDashboard(paths, { env: MODEL_ENV, fetchImpl: model.fetchImpl }, async ({ page }) => {
    assert.equal((await page()).includes('class="ai-btn curate-btn"'), false, "a model but no open flags");
    await openFlags(paths, 2);
    const html = await page();
    assert.match(html, /class="ai-btn curate-btn"[^>]*>✦ Curate with the model <span class="dim">\(2 open\)<\/span>/);
    const script = [...html.matchAll(/<script>([\s\S]*?)<\/script>/g)].map((m) => m[1]).join("\n");
    new Function(script);
    for (const needle of ["modelAction", 'route: "/api/curate"', '[".curate-btn", curateWithModel]']) assert.equal(script.includes(needle), true, needle);
  });
});

test("Suggest a note gives the model the finding and what is already recorded, and nothing else", () => {
  const line = "KafkaConnector vt02-a (east-connect) Ready condition missing, connector state RUNNING, tasks not ready: task-0 FAILED: java.lang.IllegalStateException: Cannot perform union. Field name is 'flags' and datatypes are 'A' and 'B'.";
  const packet = notePacket({
    environment: "stg",
    lines: [line, line, line, line],
    context: {
      decisions: [{ at: "2026-11-20T10:00:00.000Z", title: "stg connectors read-only", decision: "Do not restart them.", because: "Fixed upstream." }],
      notes: [{ at: "2026-11-21T10:00:00.000Z", text: "vt02-a: owned by team A,\nexpected until Friday." }],
    },
  });
  assert.match(packet, /^Environment: stg/);
  assert.equal((packet.match(/^- KafkaConnector vt02-a/gm) ?? []).length, 3, "at most three lines of the finding");
  assert.match(packet, /The cause, as the harness groups it: IllegalStateException: Cannot perform union\. Field name is 'flags'/);
  assert.match(packet, /What has already been recorded for this environment \(it may be out of date\):/);
  assert.match(packet, /- Decision \(2026-11-20\): stg connectors read-only: Do not restart them\. Because Fixed upstream\./);
  assert.match(packet, /- Note \(2026-11-21\): vt02-a: owned by team A, expected until Friday\./, "a note is flattened to one line");
  assert.match(packet, /Write the note\.$/);
  const leaked = notePacket({
    environment: "stg",
    lines: [line],
    context: { notes: [{ at: "2026-11-21T10:00:00.000Z", text: "the token is xoxb-1234567890-abcdef" }] },
  });
  assert.equal(leaked.includes("xoxb-"), false);
  assert.match(leaked, /Text withheld because it may contain a credential\. See memory\/agent\.md \(note [0-9a-f]{10}\)/);
  assert.match(notePacket({ environment: "stg", lines: [line] }), /Nothing has been recorded yet for this environment\./);
  // The instructions hold the model to the facts, and say what it must not do.
  for (const rule of ["Use only the facts you are given", "If something is not known, say that it is not known", "Do not suggest commands", "do not invent causes, owners, tickets or dates", "At most three sentences"]) {
    assert.equal(NOTE_SYSTEM_PROMPT.includes(rule), true, rule);
  }
});

test("Suggest a note asks the model about one finding and returns a draft, never saving it", async () => {
  const { paths } = await bundleFixture();
  await appendDecision(paths.memoryPath, { topic: "infra", title: "stg connectors read-only", decision: "Do not restart them.", because: "Fixed upstream.", environment: "stg" }, NOW);
  await appendDecision(paths.memoryPath, { topic: "infra", title: "prod window", decision: "Changes only on Tuesdays.", because: "Change board.", environment: "prod" }, NOW);
  const model = stubModelServer({ answer: "vt02-b fails to write to BigQuery. It is not known who owns it. The token is xoxb-1234567890-abcdef." });
  await withDashboard(paths, { env: MODEL_ENV, fetchImpl: model.fetchImpl }, async ({ post }) => {
    const ok = await post("/api/suggest-note", { environment: "stg", resource: "vt02-b (east-connect)" });
    assert.equal(ok.status, 200);
    assert.match(ok.body.text, /^vt02-b fails to write to BigQuery\. It is not known who owns it\./);
    assert.equal(ok.body.text.includes("xoxb-"), false, "the model's words are scrubbed like any note");

    assert.equal(model.calls.length, 1);
    const sent = model.calls[0].body;
    assert.equal(sent.messages[0].content, NOTE_SYSTEM_PROMPT, "the task's own instructions, not the note-taker prompt");
    assert.equal(sent.max_tokens, 1500);
    assert.match(sent.messages[1].content, /Environment: stg/);
    assert.match(sent.messages[1].content, /vt02-b \(east-connect\)/);
    assert.match(sent.messages[1].content, /stg connectors read-only: Do not restart them/);
    assert.equal(sent.messages[1].content.includes("prod window"), false, "another environment's decision is not shown to the model");
    await assert.rejects(() => readFileRaw(path.join(paths.memoryPath, "agent.md"), "utf8"), /ENOENT/, "a suggestion is not saved");
  });
});

test("Suggest a note says plainly what went wrong, and a long answer is cut", async () => {
  const { paths } = await bundleFixture();
  const model = stubModelServer({ answer: "x".repeat(1500) });
  await withDashboard(paths, { env: MODEL_ENV, fetchImpl: model.fetchImpl }, async ({ post }) => {
    assert.equal((await post("/api/suggest-note", { environment: "stg", resource: "vt02-b (east-connect)" })).body.text.length, 1000, "a draft is short");
    const gone = await post("/api/suggest-note", { environment: "stg", resource: "not-a-finding (east-connect)" });
    assert.equal(gone.status, 404);
    assert.match(gone.body.reason, /no longer in the latest check of stg/);
    assert.equal((await post("/api/suggest-note", { environment: "ghost", resource: "x" })).status, 400);
    assert.match((await post("/api/suggest-note", { environment: "*", resource: "x" })).body.reason, /about one environment/);
    assert.equal(model.calls.length, 1, "none of those reached the model");
  });

  const down = stubModelServer({ fail: true });
  await withDashboard(paths, { env: MODEL_ENV, fetchImpl: down.fetchImpl }, async ({ post }) => {
    const result = await post("/api/suggest-note", { environment: "stg", resource: "vt02-b (east-connect)" });
    assert.equal(result.status, 502);
    assert.match(result.body.reason, /Local model was not reached/);
  });

  await withDashboard(paths, { env: {}, fetchImpl: async () => { throw new Error("quiet"); } }, async ({ post }) => {
    const none = await post("/api/suggest-note", { environment: "stg", resource: "vt02-b (east-connect)" });
    assert.equal(none.status, 400);
    assert.match(none.body.reason, /No model is configured/);
  });

  // An environment that has never been checked has no finding to write about.
  const fresh = await fixture();
  await writeFile(fresh.configPath, JSON.stringify({ environments: [{ name: "quiet", kubeContext: "k" }] }), "utf8");
  await withDashboard(fresh, { env: MODEL_ENV, fetchImpl: stubModelServer().fetchImpl }, async ({ post }) => {
    const noCheck = await post("/api/suggest-note", { environment: "quiet", resource: "x" });
    assert.equal(noCheck.status, 404);
    assert.match(noCheck.body.reason, /no completed check of quiet/);
  });
});

test("Suggest a note shares the one model request at a time", async () => {
  const { paths } = await bundleFixture();
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  const model = stubModelServer({ gate });
  await withDashboard(paths, { env: MODEL_ENV, fetchImpl: model.fetchImpl }, async ({ post }) => {
    const running = post("/api/suggest-note", { environment: "stg", resource: "vt02-b (east-connect)" });
    await new Promise((resolve) => setTimeout(resolve, 100));
    const other = await post("/api/suggest-note", { environment: "stg", resource: "vt02-b (east-connect)" });
    assert.equal(other.status, 409);
    release();
    assert.equal((await running).status, 200);
  });
});

test("a brief is written from one environment's records only, and the model is told to condense, not add", () => {
  const packet = digestPacket({
    environment: "stg",
    decisions: [{ at: "2026-11-20T10:00:00.000Z", environment: "stg", title: "stg read-only", decision: "Do not restart them.", because: "Fixed upstream." }, { at: "2026-11-19T10:00:00.000Z", environment: "", title: "Diagnose first", decision: "Read before you change." }],
    notes: [{ at: "2026-11-21T10:00:00.000Z", environment: "stg", text: "vt02-a is owned by team A,\nexpected until Friday." }],
  });
  assert.match(packet, /^Environment: stg/);
  assert.match(packet, /- 2026-11-20 \[stg\]: stg read-only: Do not restart them\. Because Fixed upstream\./);
  assert.match(packet, /- 2026-11-19 \[all environments\]: Diagnose first: Read before you change\./);
  assert.match(packet, /- 2026-11-21 \[stg\]: vt02-a is owned by team A, expected until Friday\./, "a note is flattened to one line");
  assert.match(digestPacket({ environment: "stg" }), /Decisions recorded \(oldest first\):\n- none\nNotes recorded \(oldest first\):\n- none/);
  for (const rule of ["Use only what the records say", "say so when two records disagree", "Do not add advice, commands, causes, owners or dates", "at most six sentences"]) {
    assert.equal(DIGEST_SYSTEM_PROMPT.includes(rule), true, rule);
  }
});

test("a brief is written on request, kept, and only handed on with a cause while it matches the records", async () => {
  const { paths, lines } = await bundleFixture();
  await appendDecision(paths.memoryPath, { topic: "infra", title: "stg connectors read-only", decision: "Do not restart them.", because: "Fixed upstream.", environment: "stg" }, NOW);
  await appendDecision(paths.memoryPath, { topic: "infra", title: "prod window", decision: "Changes only on Tuesdays.", because: "Change board.", environment: "prod" }, NOW);
  await addAgentNote(paths.memoryPath, "vt02-a is owned by team A.", NOW, { environment: "stg" });
  const model = stubModelServer({ answer: "Stg connectors are read-only and must not be restarted. vt02-a is owned by team A. The token is xoxb-1234567890-abcdef." });
  const bundle = () => createBundle({ environment: "stg", key: lines.key, configPath: paths.configPath, memoryPath: paths.memoryPath, outboxPath: paths.outboxPath, now: NOW, execImpl: traceExec() });
  await withDashboard(paths, { env: MODEL_ENV, fetchImpl: model.fetchImpl }, async ({ post, page }) => {
    // Before a brief: the pane offers to write one, and the bundle has the records but no brief.
    const before = await page();
    assert.match(before, /<strong>stg<\/strong> <span class="dim">1 decision · 1 note<\/span>\s*<button type="button" class="ai-btn digest-btn" data-environment="stg"[^>]*>✦ Write a brief<\/button>/);
    assert.equal((await bundle()).markdown.includes("Brief, written by a model"), false);

    const ok = await post("/api/digest", { environment: "stg" });
    assert.equal(ok.status, 200, JSON.stringify(ok.body));
    assert.match(ok.body.text, /^Stg connectors are read-only and must not be restarted\./);
    assert.equal(ok.body.text.includes("xoxb-"), false, "scrubbed");
    const sent = model.calls[0].body;
    assert.equal(sent.messages[0].content, DIGEST_SYSTEM_PROMPT);
    assert.equal(sent.max_tokens, 1500);
    assert.match(sent.messages[1].content, /stg connectors read-only/);
    assert.match(sent.messages[1].content, /vt02-a is owned by team A/);
    assert.equal(sent.messages[1].content.includes("prod window"), false, "another environment's record is not shown to the model");

    // Now it is kept, shown as up to date, and goes with a cause.
    const fresh = await page();
    assert.match(fresh, /<span class="badge badge-ok"[^>]*>up to date · [^<]+<\/span>/);
    assert.match(fresh, /<p class="digest-text" data-answer-text>Stg connectors are read-only/);
    assert.match(fresh, />✦ Refresh<\/button>/);
    assert.match((await bundle()).markdown, /Brief, written by a model from the records and so to be checked against them: Stg connectors are read-only/);

    // Something is recorded after it: the brief is out of date, marked so, and no longer handed on.
    await addAgentNote(paths.memoryPath, "A second note about stg.", new Date(NOW.getTime() + 60_000), { environment: "stg" });
    const stale = await page();
    assert.match(stale, /<span class="badge badge-warn"[^>]*>out of date · [^<]+<\/span>/);
    assert.match(stale, /<p class="digest-text stale" data-answer-text>/);
    const staleBundle = (await bundle()).markdown;
    assert.equal(staleBundle.includes("Brief, written by a model"), false, "an out-of-date brief is not handed on");
    assert.match(staleBundle, /A second note about stg/, "the records themselves still are");

    // A note for another environment does not make it stale; refreshing makes it current again.
    await addAgentNote(paths.memoryPath, "A note about prod only.", new Date(NOW.getTime() + 120_000), { environment: "prod" });
    assert.match(await page(), /out of date/);
    assert.equal((await post("/api/digest", { environment: "stg" })).status, 200);
    assert.match(await page(), /up to date/);
    assert.match((await bundle()).markdown, /Brief, written by a model/);
  });
});

test("a brief is refused with nothing recorded, with no model, or when the model does not answer, and stores nothing", async () => {
  const { paths } = await bundleFixture();
  const model = stubModelServer();
  await withDashboard(paths, { env: MODEL_ENV, fetchImpl: model.fetchImpl }, async ({ post, page }) => {
    const nothing = await post("/api/digest", { environment: "stg" });
    assert.equal(nothing.status, 400);
    assert.match(nothing.body.reason, /Nothing has been recorded for stg yet/);
    assert.equal(model.calls.length, 0, "no records, so the model is not asked");
    assert.equal((await post("/api/digest", { environment: "ghost" })).status, 400);
    assert.match((await post("/api/digest", { environment: "*" })).body.reason, /about one environment/);
    assert.match(await page(), /Nothing is recorded yet to brief\./);
  });
  await addAgentNote(paths.memoryPath, "something to brief", NOW, { environment: "stg" });
  const down = stubModelServer({ fail: true });
  await withDashboard(paths, { env: MODEL_ENV, fetchImpl: down.fetchImpl }, async ({ post }) => {
    const failed = await post("/api/digest", { environment: "stg" });
    assert.equal(failed.status, 502);
    assert.match(failed.body.reason, /Local model was not reached/);
    assert.deepEqual(await readFileRaw(path.join(paths.memoryPath, "digests.json"), "utf8").catch(() => "none"), "none", "a failed attempt stores nothing");
  });
  await withDashboard(paths, { env: {}, fetchImpl: async () => { throw new Error("quiet"); } }, async ({ post, page }) => {
    assert.match((await post("/api/digest", { environment: "stg" })).body.reason, /No model is configured/);
    assert.equal((await page()).includes('class="ai-btn digest-btn"'), false, "no model, no button; the records are still listed");
    assert.match(await page(), /<strong>stg<\/strong> <span class="dim">0 decisions · 1 note<\/span>/);
  });
});

async function tidyFixture(extra = []) {
  const { paths } = await bundleFixture();
  const at = (n) => new Date(NOW.getTime() + n * 60_000);
  await addAgentNote(paths.memoryPath, "vt02-a is owned by team A.", at(1), { environment: "stg" });
  await addAgentNote(paths.memoryPath, "vt02-a belongs to team A, who know about it.", at(2), { environment: "stg" });
  await addAgentNote(paths.memoryPath, "Prod changes only on Tuesdays.", at(3), { environment: "prod" });
  await addAgentNote(paths.memoryPath, "Prod changes only on Tuesdays.", at(4), { environment: "prod" });
  for (const [n, text] of extra) await addAgentNote(paths.memoryPath, text, at(n), {});
  const notes = parseAgentNotes(await readFileRaw(path.join(paths.memoryPath, "agent.md"), "utf8"));
  return { paths, notes, ids: noteIds(notes) };
}

test("tidy proposals are kept only when they make sense against the notes", async () => {
  const { notes, ids } = await tidyFixture();
  const good = JSON.stringify({ actions: [
    { action: "merge", ids: [ids[0], ids[1]], text: "vt02-a is owned by team A, who know about it.", reason: "same fact" },
    { action: "remove", id: ids[2], reason: "repeated" },
  ] });
  const parsed = parseTidy(`Here you go:\n${good}\nDone.`, notes);
  assert.equal(parsed.proposals.length, 2);
  assert.equal(parsed.dropped, 0);
  assert.equal(parsed.proposals[0].action, "merge");
  assert.equal(parsed.proposals[0].text, "vt02-a is owned by team A, who know about it.");
  const secretMerge = JSON.stringify({ actions: [
    { action: "merge", ids: [ids[0], ids[1]], text: "vt02-a is owned by team A, who know about it. Token xoxb-1234567890-abcdef.", reason: "same fact" },
  ] });
  assert.deepEqual(parseTidy(secretMerge, notes), { proposals: [], dropped: 1 });
  assert.deepEqual(parsed.proposals[0].notes.map((n) => n.id), [ids[0], ids[1]]);
  assert.equal(parsed.proposals[1].notes[0].text, "Prod changes only on Tuesdays.");
  const leakedReason = JSON.stringify({ actions: [
    { action: "remove", id: ids[3], reason: "repeated token xoxb-1234567890-abcdef" },
  ] });
  const withheldReason = parseTidy(leakedReason, notes);
  assert.equal(withheldReason.proposals.length, 1);
  assert.match(withheldReason.proposals[0].reason, /Text withheld because it may contain a credential\. See memory\/agent\.md/);
  assert.equal(withheldReason.proposals[0].reason.includes("xoxb-"), false);

  const bad = JSON.stringify({ actions: [
    { action: "remove", id: "9-ffffff" },
    { action: "remove", id: ids[0] },
    { action: "remove", id: ids[0] },
    { action: "merge", ids: [ids[1]], text: "one only" },
    { action: "merge", ids: [ids[1], ids[3]], text: "across environments" },
    { action: "merge", ids: [ids[2], ids[3]], text: "" },
    { action: "delete", id: ids[3] },
    "nonsense",
  ] });
  const kept = parseTidy(bad, notes);
  assert.deepEqual(kept.proposals.map((p) => p.ids), [[ids[0]]], "only the first removal of a note stands");
  assert.equal(kept.dropped, 7);
  assert.equal(parseTidy("I could not decide.", notes).unreadable, true);
  assert.equal(parseTidy('{"actions": "none"}', notes).unreadable, true);
  assert.deepEqual(parseTidy('{"actions": []}', notes), { proposals: [], dropped: 0 });
  assert.match(tidyPacket(notes), new RegExp(`\\[${ids[0]}\\] 2026-\\d\\d-\\d\\d \\[stg\\]: vt02-a is owned by team A\\.`));
  const leakedPacket = tidyPacket([{ at: "2026-11-21T10:00:00.000Z", environment: "stg", text: "the token is xoxb-1234567890-abcdef" }]);
  assert.equal(leakedPacket.includes("xoxb-"), false);
  assert.match(leakedPacket, /Text withheld because it may contain a credential\. See memory\/agent\.md/);
  const leakedBrief = digestPacket({ environment: "stg", notes: [{ at: "2026-11-21T10:00:00.000Z", text: "the token is xoxb-1234567890-abcdef" }] });
  assert.equal(leakedBrief.includes("xoxb-"), false);
  assert.match(leakedBrief, /Text withheld because it may contain a credential\. See memory\/agent\.md/);
  assert.equal(TIDY_SYSTEM_PROMPT.includes("Never invent facts"), true);
});

test("tidy changes are applied to the notes as they are, or refused and nothing written", async () => {
  const { paths, notes, ids } = await tidyFixture();
  const file = path.join(paths.memoryPath, "agent.md");
  const original = await readFileRaw(file, "utf8");

  // Stale ids, a merge across environments, a merge with no text, a note used twice: refused, file untouched.
  await assert.rejects(() => applyTidy(paths.memoryPath, [{ action: "remove", id: "1-000000" }]), (e) => e.status === 409);
  await assert.rejects(() => applyTidy(paths.memoryPath, [{ action: "merge", ids: [ids[1], ids[3]], text: "x" }]), /same environment/);
  await assert.rejects(() => applyTidy(paths.memoryPath, [{ action: "merge", ids: [ids[0], ids[1]], text: " " }]), /needs text/);
  await assert.rejects(() => applyTidy(paths.memoryPath, [{ action: "remove", id: ids[0] }, { action: "remove", id: ids[0] }]), /only one change/);
  await assert.rejects(() => applyTidy(paths.memoryPath, []), (e) => e.status === 400);
  await assert.rejects(() => applyTidy(paths.memoryPath, [{ action: "merge", ids: [ids[0], ids[1]], text: "vt02-a is owned by team A. Token xoxb-1234567890-abcdef." }]), (error) => error.status === 400);
  assert.equal(await readFileRaw(file, "utf8"), original, "nothing written");

  const done = await applyTidy(paths.memoryPath, [
    { action: "merge", ids: [ids[0], ids[1]], text: "vt02-a is owned by team A, who know about it." },
    { action: "remove", id: ids[2] },
  ]);
  assert.deepEqual(done, { before: 4, after: 2 });
  const after = parseAgentNotes(await readFileRaw(file, "utf8"));
  assert.deepEqual(after.map((n) => [n.at, n.environment, n.text]), [
    [notes[1].at, "stg", "vt02-a is owned by team A, who know about it."],
    [notes[3].at, "prod", "Prod changes only on Tuesdays."],
  ], "a merged note takes the newest one's place and time, and keeps its environment");
  assert.match(await readFileRaw(file, "utf8"), /^# Agent memory/);
  // The same proposal again is stale now.
  await assert.rejects(() => applyTidy(paths.memoryPath, [{ action: "remove", id: ids[2] }]), (e) => e.status === 409);
});

test("notes are tidied from the page: the model proposes, nothing changes until the operator applies", async () => {
  const { paths, ids } = await tidyFixture();
  const file = path.join(paths.memoryPath, "agent.md");
  const original = await readFileRaw(file, "utf8");
  const answer = JSON.stringify({ actions: [{ action: "remove", id: ids[2], reason: "repeats the next note" }, { action: "remove", id: "7-abcdef", reason: "made up" }] });
  const model = stubModelServer({ answer });
  await withDashboard(paths, { env: MODEL_ENV, fetchImpl: model.fetchImpl }, async ({ post, page }) => {
    assert.match(await page(), /class="ai-btn tidy-btn"/);
    assert.match(await page(), /<dialog id="tidy-dialog"/);
    const asked = await post("/api/tidy-notes", {});
    assert.equal(asked.status, 200, JSON.stringify(asked.body));
    assert.equal(asked.body.proposals.length, 1, "the made-up id is ignored");
    assert.equal(asked.body.dropped, 1);
    assert.deepEqual(asked.body.proposals[0].ids, [ids[2]]);
    const sent = model.calls[0].body;
    assert.equal(sent.messages[0].content, TIDY_SYSTEM_PROMPT);
    assert.equal(sent.max_tokens, 1500);
    assert.match(sent.messages[1].content, new RegExp(`\\[${ids[0]}\\]`));
    assert.equal(await readFileRaw(file, "utf8"), original, "asking changes nothing");

    const applied = await post("/api/tidy-apply", { actions: [{ action: "remove", id: ids[2] }] });
    assert.deepEqual([applied.status, applied.body.before, applied.body.after], [200, 4, 3]);
    assert.equal((await post("/api/tidy-apply", { actions: [{ action: "remove", id: ids[2] }] })).status, 409, "stale after the change");
  });
});

test("tidying notes says what went wrong, and there is no button without a model or with fewer than two notes", async () => {
  const { paths } = await bundleFixture();
  await withDashboard(paths, { env: MODEL_ENV, fetchImpl: stubModelServer().fetchImpl }, async ({ post, page }) => {
    assert.equal((await page()).includes('class="ai-btn tidy-btn"'), false, "no notes");
    assert.match((await post("/api/tidy-notes", {})).body.reason, /fewer than two notes/);
  });
  await addAgentNote(paths.memoryPath, "one", NOW, {});
  await addAgentNote(paths.memoryPath, "two", new Date(NOW.getTime() + 1000), {});
  await withDashboard(paths, { env: MODEL_ENV, fetchImpl: stubModelServer({ answer: "no idea" }).fetchImpl }, async ({ post, page }) => {
    assert.match(await page(), /class="ai-btn tidy-btn"/);
    const unreadable = await post("/api/tidy-notes", {});
    assert.equal(unreadable.status, 502);
    assert.match(unreadable.body.reason, /could not be read/);
    const none = await post("/api/tidy-notes", {});
    assert.equal(none.status, 502);
  });
  await withDashboard(paths, { env: MODEL_ENV, fetchImpl: stubModelServer({ answer: '{"actions":[]}' }).fetchImpl }, async ({ post }) => {
    const nothing = await post("/api/tidy-notes", {});
    assert.deepEqual([nothing.status, nothing.body.proposals], [200, []]);
  });
  await withDashboard(paths, { env: MODEL_ENV, fetchImpl: stubModelServer({ fail: true }).fetchImpl }, async ({ post }) => {
    assert.equal((await post("/api/tidy-notes", {})).status, 502);
  });
  await withDashboard(paths, { env: {}, fetchImpl: async () => { throw new Error("quiet"); } }, async ({ post, page }) => {
    assert.match((await post("/api/tidy-notes", {})).body.reason, /No model is configured/);
    const html = await page();
    assert.equal(html.includes('class="ai-btn tidy-btn"'), false);
    assert.equal(html.includes('id="tidy-dialog"'), false);
  });
});

test("Pi, Claude and OpenCode each have a button that is there only when configured, and a label of their own", async () => {
  const { paths, lines } = await bundleFixture();
  const calls = [];
  const options = { host: "127.0.0.1", paths, ...QUIET, now: () => NOW, startedAt: null, execImpl: traceExec(), platform: "darwin",
    digExecImpl: async (command, args) => { calls.push([command, ...args]); return { stdout: "" }; } };
  const server = createDashboardServer(options);
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address();
  const post = async (body, headers = {}) => {
    const response = await fetch(`http://127.0.0.1:${port}/api/agent`, { method: "POST", headers: { "content-type": "application/json", ...headers }, body: JSON.stringify(body) });
    return { status: response.status, body: await response.json() };
  };
  const page = async () => (await (await fetch(`http://127.0.0.1:${port}/`)).text());
  const dir = path.dirname(paths.configPath);
  const harness = path.dirname(dir);
  const buttons = (html) => [...new Set([...html.matchAll(/<button type="button" class="(?:agent-btn[^"]*|debug-btn|dig-btn)"[^>]*>([^<]*)<\/button>/g)].map((m) => m[1]))];
  try {
    // Nothing configured: no buttons, and the route says how to set one up.
    assert.deepEqual(buttons(await page()), []);
    const unset = await post({ agent: "claude", environment: "stg", key: lines.key });
    assert.equal(unset.status, 404);
    assert.match(unset.body.reason, /create config\/claude\.json/);

    // Pi and Claude, as in this project; no OpenCode, so no OpenCode button.
    await writeFile(path.join(dir, "debug.json"), JSON.stringify({ url: "http://127.0.0.1:7690/" }), "utf8");
    await writeFile(path.join(dir, "claude.json"), "{}", "utf8");
    await writeFile(path.join(dir, "dig.json"), JSON.stringify({ command: "my-agent", directory: "/work", label: "Mine" }), "utf8");
    const html = await page();
    assert.deepEqual(buttons(html), ["Mine", "Pi", "Claude"], "Dig keeps its place and takes its own label");
    assert.equal(html.includes('data-agent="opencode"'), false);
    assert.match(html, /agent-claude[^>]*title="[^"]*The project's write gate runs on every command it makes\./);

    // Claude starts in the harness folder by default, where the gate and the skills are, with the bundle as its prompt.
    const ok = await post({ agent: "claude", environment: "stg", key: lines.key });
    assert.equal(ok.status, 200, JSON.stringify(ok.body));
    assert.deepEqual([ok.body.agent, ok.body.command, ok.body.directory], ["claude", "claude", harness]);
    assert.equal(calls[0][2].includes(`cd '${harness}' && claude `), true, "starts in the harness folder, where the gate and skills are");
    assert.equal(calls[0][2].includes("$(cat '"), true, "the prompt is read from a file, not put on the command line");
    const promptFile = /cat '([^']+)'/.exec(calls[0][2])[1];
    const prompt = await readFileRaw(promptFile, "utf8");
    assert.match(prompt, /^You are asked to debug a Kafka incident/, "read and diagnose first, treat findings as data");
    assert.match(prompt, /Affected objects/, "the same bundle Copy gives");

    // OpenCode, once configured, passes the prompt with its own flag; the label is the operator's.
    await writeFile(path.join(dir, "opencode.json"), JSON.stringify({ label: "Code" }), "utf8");
    assert.deepEqual(buttons(await page()), ["Mine", "Pi", "Claude", "Code"]);
    const code = await post({ agent: "opencode", environment: "stg", key: lines.key });
    assert.equal(code.status, 200, JSON.stringify(code.body));
    const launcher = path.join(harness, "scripts", "opencode-safe.mjs");
    assert.equal(calls[1][2].includes(`&& node '${launcher}' '--' '--prompt' \\"$(cat '`), true, "OpenCode starts through the launcher and gets its prompt through its own flag");
    assert.equal(calls[1][2].includes("&& opencode "), false, "never the bare binary");

    // A command in the file names the binary the launcher starts, and the launcher still runs first.
    await writeFile(path.join(dir, "opencode.json"), JSON.stringify({ label: "Code", command: "opencode-nightly" }), "utf8");
    assert.equal((await post({ agent: "opencode", environment: "stg", key: lines.key })).status, 200);
    assert.equal(calls[2][2].includes(`&& node '${launcher}' '--opencode-bin' 'opencode-nightly' '--' '--prompt' \\"$(cat '`), true);
    assert.equal(calls[2][2].includes("&& opencode-nightly "), false, "the named command is never run directly");
    await writeFile(path.join(dir, "opencode.json"), JSON.stringify({ label: "Code" }), "utf8");

    // Switched off in its file, the button is gone and the route refuses.
    await writeFile(path.join(dir, "claude.json"), JSON.stringify({ enabled: false }), "utf8");
    assert.deepEqual(buttons(await page()), ["Mine", "Pi", "Code"]);
    assert.equal((await post({ agent: "claude", environment: "stg", key: lines.key })).status, 404);

    // What can be started is fixed in code. Another origin, an unknown agent and an unknown cause start nothing.
    const before = calls.length;
    assert.equal((await post({ agent: "claude", environment: "stg", key: lines.key }, { origin: "https://evil.example" })).status, 403);
    assert.equal((await post({ agent: "rm", environment: "stg", key: lines.key })).status, 400);
    assert.equal((await post({ agent: "__proto__", environment: "stg", key: lines.key })).status, 400);
    assert.equal((await post({ agent: "opencode", environment: "stg", key: "gone" })).status, 404);
    assert.equal(calls.length, before);

    // A wrong file turns its button off and says why; it does not break the page.
    await writeFile(path.join(dir, "opencode.json"), JSON.stringify({ command: "a; rm -rf /" }), "utf8");
    assert.equal(buttons(await page()).includes("Code"), false);
    assert.match((await post({ agent: "opencode", environment: "stg", key: lines.key })).body.reason, /no spaces or shell characters/);
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
});

test("the model chip probes a Messages API endpoint the way it expects, and says when the model is not on this machine", async () => {
  const seen = [];
  const fetchImpl = async (url, init) => { seen.push({ url: String(url), headers: init?.headers ?? {} }); return { ok: true, status: 200, async json() { return { data: [{ id: "claude-sonnet-5-5" }, { id: "claude-haiku-5-5" }] }; } }; };
  const env = { LOCAL_LLM_BASE_URL: "https://api.anthropic.com", LOCAL_LLM_API: "anthropic", LOCAL_LLM_MODEL: "claude-sonnet-5-5", LOCAL_LLM_API_KEY: "sk-ant-x", LOCAL_LLM_ALLOW_REMOTE: "1" };
  const models = await probeModels(env, fetchImpl);
  assert.equal(seen[0].url, "https://api.anthropic.com/v1/models");
  assert.equal(seen[0].headers["x-api-key"], "sk-ant-x");
  assert.equal("authorization" in seen[0].headers, false);
  assert.deepEqual([models.present, models.api, models.remote], [true, "anthropic", true]);
  const state = modelState(models);
  assert.equal(state.state, "ok");
  assert.match(state.detail, /not on this machine: what the ✦ buttons send it leaves this machine/);

  // Not allowed to leave: red, with the reason, and nothing was sent.
  seen.length = 0;
  const refused = await probeModels({ ...env, LOCAL_LLM_ALLOW_REMOTE: "" }, fetchImpl);
  assert.equal(seen.length, 0);
  assert.match(modelState(refused).detail, /not on this machine/);

  // A local OpenAI-style model is as before, with no warning.
  const local = await probeModels({ LOCAL_LLM_BASE_URL: "http://127.0.0.1:8000/v1", LOCAL_LLM_MODEL: "claude-sonnet-5-5" }, fetchImpl);
  assert.equal(seen[0].url, "http://127.0.0.1:8000/v1/models");
  assert.equal(modelState(local).detail, "Listed by the model server.");
});

test("loops that read less, or wait to be set off, show their own report and never stand for the environment", async () => {
  const { paths } = await bundleFixture();
  const full = path.join(paths.outboxPath, "stg-strimzi-health-1745.md");
  const narrow = path.join(paths.outboxPath, "stg-strimzi-health-1830.md");
  await writeFile(narrow, ["## Findings", "", `- ${inConnect("vt99-z", "east-connect", "zzz")}`, "", "## Not checked", ""].join("\n"), "utf8");
  await writeFile(paths.schedulesPath, JSON.stringify({ schedules: [
    { id: "stg-health", cluster: "stg", every: "15m" },
    { id: "stg-connectors", cluster: "stg", every: "1h", check: "connectors" },
    { id: "stg-follow", cluster: "stg", after: "stg-health", check: "pods", when: "findings" },
    { id: "stg-bad", cluster: "stg", every: "15m", check: "nope" },
  ] }), "utf8");
  await writeFile(path.join(paths.memoryPath, "actions", "2026-11", "log.jsonl"), [
    { at: "2026-11-20T17:45:00.000Z", kind: "tick", source: "cli", environment: "stg", ok: true, summary: "strimzi-health live findings 4", ref: full, schedule: "stg-health", check: "health" },
    { at: "2026-11-20T18:30:00.000Z", kind: "tick", source: "cli", environment: "stg", ok: true, summary: "strimzi-health live findings 1", ref: narrow, schedule: "stg-connectors", check: "connectors" },
  ].map((row) => JSON.stringify(row)).join("\n") + "\n", "utf8");

  const status = await collectStatus({ ...paths, now: NOW, ...QUIET });
  const row = (id) => status.loops.find((loop) => loop.scheduleId === id);
  assert.deepEqual(status.loops.map((loop) => loop.scheduleId), ["stg-health", "stg-connectors", "stg-follow", "stg-bad"]);

  // The full loop still shows the full check, though a narrower one wrote the newest line.
  assert.equal(row("stg-health").last.ref, full, "a connectors-only report does not replace the environment's health picture");
  assert.equal(row("stg-health").last.findings.length, 4);
  assert.equal(row("stg-health").partial, false);

  // The narrower one shows its own, and says what it checks.
  assert.equal(row("stg-connectors").last.ref, narrow);
  assert.deepEqual(row("stg-connectors").last.findings.map((line) => /vt99-z/.test(line)), [true]);
  assert.deepEqual([row("stg-connectors").partial, row("stg-connectors").check, row("stg-connectors").cadence], [true, "connectors", "every 1h · connectors"]);

  // One that waits to be set off has no clock: never due, never overdue, and says what it waits for.
  const follow = row("stg-follow");
  assert.deepEqual([follow.after, follow.cadence, follow.due, follow.nextAt, follow.scheduleError], ["stg-health", "after stg-health (findings) · pods", false, undefined, ""]);
  assert.equal(follow.last, null, "it has not run yet");

  // A mistake in one loop is on its own row and stops nothing else.
  assert.match(row("stg-bad").scheduleError, /^Schedule stg-bad: "check" must be one of/);
  assert.equal(row("stg-health").scheduleError, "");

  const html = renderDashboard(status);
  assert.match(html, /when stg-health finds something/);
  assert.match(html, /every 1h · connectors/);
  assert.match(html, /4 active findings; acknowledged causes are not counted/, "the connectors loop's finding is not counted twice with the health loop's");

  // A cause only the narrower loop found can be copied and handed on like any other.
  const group = row("stg-connectors").last.groups[0];
  const bundle = await createBundle({ environment: "stg", key: group.key, ...paths, now: NOW, execImpl: traceExec() });
  assert.match(bundle.markdown, /vt99-z/);
  assert.match(bundle.markdown, /report stg-strimzi-health-1830\.md/);
  // And one the full check has still comes from the full check.
  const fullGroup = row("stg-health").last.groups[0];
  assert.match((await createBundle({ environment: "stg", key: fullGroup.key, ...paths, now: NOW, execImpl: traceExec() })).markdown, /report stg-strimzi-health-1745\.md/);
});

test("a briefing on the state is written from what the checks found, kept, and marked when the checks move on", async () => {
  const { paths } = await bundleFixture();
  const briefFile = path.join(path.dirname(paths.statePath), "state-brief.json");
  const model = stubModelServer({ answer: "stg needs a look: 3 connectors fail the same way. Token xoxb-1234567890-abcdef." });
  await withDashboard(paths, { env: MODEL_ENV, fetchImpl: model.fetchImpl }, async ({ post, page }) => {
    const before = await page();
    assert.match(before, /class="ai-btn state-brief-btn"[^>]*>✦ Brief the state<\/button>/);
    assert.equal(before.includes('class="state-brief-text'), false, "no briefing yet");

    const ok = await post("/api/state-brief", {});
    assert.equal(ok.status, 200, JSON.stringify(ok.body));
    assert.equal(ok.body.text.includes("xoxb-"), false, "scrubbed");
    assert.match(ok.body.text, /^stg needs a look/);
    const sent = model.calls[0].body;
    assert.equal(sent.messages[0].content, STATE_BRIEF_SYSTEM_PROMPT);
    assert.equal(sent.max_tokens, 1500);
    assert.match(sent.messages[1].content, /Environment: stg \(write-gate trust: ask\)/);
    assert.match(sent.messages[1].content, /4 active findings/);
    assert.match(sent.messages[1].content, /Causes, largest first:/);
    assert.equal(sent.messages[1].content.includes("xoxb-"), false);
    assert.match(await readFileRaw(briefFile, "utf8"), /"fingerprint"/);

    // It is above the cards, labelled as a model's, and current while the checks are unchanged.
    const fresh = await page();
    assert.match(fresh, /<strong>Briefing<\/strong> <span class="dim">written by a model from the checks below \(stub\); the checks are the facts<\/span> <span class="badge badge-ok"[^>]*>matches the checks · /);
    assert.match(fresh, /<p class="state-brief-text" data-answer-text>stg needs a look/);
    assert.match(fresh, />✦ Brief again<\/button>/);
    assert.ok(fresh.indexOf("state-brief-text") < fresh.indexOf('class="env-grid"'), "above the environments it is about");

    // A newer check finds something different: the briefing is marked as describing an earlier state.
    const report = path.join(paths.outboxPath, "stg-strimzi-health-1900.md");
    await writeFile(report, ["## Findings", "", `- ${inConnect("vt77-q", "east-connect", "other")}`, "", "## Not checked", ""].join("\n"), "utf8");
    const log = path.join(paths.memoryPath, "actions", "2026-11", "log.jsonl");
    await writeFile(log, `${await readFileRaw(log, "utf8")}${JSON.stringify({ at: "2026-11-20T19:00:00.000Z", kind: "tick", source: "cli", environment: "stg", ok: true, summary: "strimzi-health live findings 1", ref: report })}\n`, "utf8");
    const stale = await page();
    assert.match(stale, /<span class="badge badge-warn"[^>]*>state has changed since · /);
    assert.match(stale, /<p class="state-brief-text stale" data-answer-text>/);

    // Asking again writes one that matches.
    assert.equal((await post("/api/state-brief", {})).status, 200);
    assert.match(await page(), /matches the checks/);
  });
});

test("a briefing is refused with nothing checked, with no environments, with no model, or when the model does not answer, and keeps nothing", async () => {
  const { paths } = await bundleFixture();
  const log = path.join(paths.memoryPath, "actions", "2026-11", "log.jsonl");
  const kept = await readFileRaw(log, "utf8");

  await writeFile(log, "", "utf8");
  const quiet = stubModelServer();
  await withDashboard(paths, { env: MODEL_ENV, fetchImpl: quiet.fetchImpl }, async ({ post, page }) => {
    const nothing = await post("/api/state-brief", {});
    assert.equal(nothing.status, 400);
    assert.match(nothing.body.reason, /Nothing has been checked yet/);
    assert.equal(quiet.calls.length, 0, "nothing to say, so the model is not asked");
    assert.equal((await page()).includes('class="ai-btn state-brief-btn"'), false, "and no button to press");
  });

  await writeFile(log, kept, "utf8");
  await writeFile(paths.configPath, JSON.stringify({ environments: [] }), "utf8");
  await withDashboard(paths, { env: MODEL_ENV, fetchImpl: quiet.fetchImpl }, async ({ post }) => {
    assert.match((await post("/api/state-brief", {})).body.reason, /No environments are loaded/);
  });

  const { paths: again } = await bundleFixture();
  const down = stubModelServer({ fail: true });
  await withDashboard(again, { env: MODEL_ENV, fetchImpl: down.fetchImpl }, async ({ post }) => {
    const failed = await post("/api/state-brief", {});
    assert.equal(failed.status, 502);
    assert.match(failed.body.reason, /Local model was not reached/);
  });
  assert.equal(await readFileRaw(path.join(path.dirname(again.statePath), "state-brief.json"), "utf8").catch(() => "none"), "none", "a failed attempt keeps nothing");
  await withDashboard(again, { env: {}, fetchImpl: async () => { throw new Error("quiet"); } }, async ({ post, page }) => {
    assert.match((await post("/api/state-brief", {})).body.reason, /No model is configured/);
    assert.equal((await page()).includes('class="ai-btn state-brief-btn"'), false);
  });
});

test("a kept briefing is still shown with no model, without a button, and the button is wired in the page script", async () => {
  const { paths } = await bundleFixture();
  const model = stubModelServer({ answer: "Everything is as the cards say." });
  await withDashboard(paths, { env: MODEL_ENV, fetchImpl: model.fetchImpl }, async ({ post }) => {
    assert.equal((await post("/api/state-brief", {})).status, 200);
  });
  await withDashboard(paths, { env: {}, fetchImpl: async () => { throw new Error("quiet"); } }, async ({ page }) => {
    const html = await page();
    assert.match(html, /<p class="state-brief-text[^"]*" data-answer-text>Everything is as the cards say\./);
    assert.equal(html.includes('class="ai-btn state-brief-btn"'), false, "a record, not a request");
    const script = [...html.matchAll(/<script>([\s\S]*?)<\/script>/g)].map((m) => m[1]).join("\n");
    new Function(script);
    for (const needle of ['route: "/api/state-brief"', '[".state-brief-btn", briefState]']) assert.equal(script.includes(needle), true, needle);
  });
});

test("the Knowledge pane is off by default: no pane, no note buttons, no dialogs, no model buttons, and its routes say so", async () => {
  const { paths, lines } = await bundleFixture();
  const dashboardFile = path.join(path.dirname(paths.configPath), "dashboard.json");
  await appendDecision(paths.memoryPath, { topic: "infra", title: "stg connectors read-only", decision: "Do not restart them.", because: "Fixed upstream.", environment: "stg" });
  await addAgentNote(paths.memoryPath, "A note about stg.", NOW, { environment: "stg" });
  await appendFlag(paths.memoryPath, { kind: "gap", title: "a gap", detail: "something missing" }, NOW);
  const model = stubModelServer();
  await withDashboard(paths, { env: MODEL_ENV, fetchImpl: model.fetchImpl }, async ({ post, page }) => {
    // On, as the fixture sets it: the pane, with its beta mark, and what hangs off it.
    const on = await page();
    for (const present of ['data-live="knowledge"', 'class="note-btn"', 'id="note-dialog"', 'class="badge badge-unknown" title="Still being tried out']) assert.equal(on.includes(present), true, present);

    // Off: remove the file. It is read on every request, so no restart is needed.
    await unlinkFile(dashboardFile);
    const off = await page();
    for (const gone of ['data-live="knowledge"', "<h2>Knowledge", 'class="note-btn"', 'id="note-dialog"', 'id="tidy-dialog"', "class=\"ai-btn curate-btn\"", "class=\"ai-btn digest-btn\"", "class=\"ai-btn tidy-btn\"", "Recorded decisions"]) {
      assert.equal(off.includes(gone), false, `${gone} is gone`);
    }
    const script = [...off.matchAll(/<script>([\s\S]*?)<\/script>/g)].map((m) => m[1]).join("\n");
    new Function(script);
    assert.equal(off.includes('class="env-grid"'), true, "the rest of the page is untouched");

    // Its routes do nothing, for every one of them.
    for (const route of ["/api/note", "/api/dismiss", "/api/curate", "/api/suggest-note", "/api/digest", "/api/tidy-notes", "/api/tidy-apply"]) {
      const refused = await post(route, { environment: "stg", text: "x", id: "x", resource: "x" });
      assert.equal(refused.status, 404, route);
    }
    assert.equal(model.calls.length, 0, "the model was not asked");

    // What is not Knowledge keeps working: the state briefing, acknowledgements, a check.
    assert.equal((await post("/api/state-brief", {})).status, 200);
    assert.equal((await post("/api/ack", { environment: "stg", key: lines.key, label: "x", reason: "known" })).status, 200);
  });
  const status = await collectStatus({ ...paths, now: NOW, ...QUIET });
  assert.deepEqual([status.features.knowledge, status.flags, status.proposals, status.decisions, status.notes, status.digests], [false, [], [], [], [], []], "nothing from the pane is even gathered");
});

test("a kept brief goes out with a cause only while Knowledge is on, and a wrong dashboard.json turns it off and says so", async () => {
  const { paths, lines } = await bundleFixture();
  const dashboardFile = path.join(path.dirname(paths.configPath), "dashboard.json");
  await addAgentNote(paths.memoryPath, "vt02-a is owned by team A.", NOW, { environment: "stg" });
  const model = stubModelServer({ answer: "Stg connectors are read-only." });
  const bundle = () => createBundle({ environment: "stg", key: lines.key, configPath: paths.configPath, memoryPath: paths.memoryPath, outboxPath: paths.outboxPath, now: NOW, execImpl: traceExec() });
  await withDashboard(paths, { env: MODEL_ENV, fetchImpl: model.fetchImpl }, async ({ post, page }) => {
    assert.equal((await post("/api/digest", { environment: "stg" })).status, 200);
    assert.match((await bundle()).markdown, /Brief, written by a model/);

    await writeFile(dashboardFile, JSON.stringify({ features: { knowledge: false } }), "utf8");
    const off = await bundle();
    assert.equal(off.markdown.includes("Brief, written by a model"), false, "the brief stays in memory but is not handed on");
    assert.match(off.markdown, /vt02-a is owned by team A/, "the records themselves still are");

    await writeFile(dashboardFile, "{ nope", "utf8");
    const wrong = await page();
    assert.match(wrong, /<span class="badge badge-bad">dashboard\.json is wrong<\/span>[^<]*is not valid JSON\. Every beta part stays off until it is fixed\./);
    assert.equal(wrong.includes('data-live="knowledge"'), false);
  });
});

test("every briefing the model writes is also kept as a dated Markdown file in outbox/briefs", async () => {
  const { paths } = await bundleFixture();
  await addAgentNote(paths.memoryPath, "vt02-a is owned by team A.", NOW, { environment: "stg" });
  const briefs = path.join(paths.outboxPath, "briefs");
  const listing = async () => (await readdirFile(briefs).catch(() => [])).sort();
  const clock = [new Date("2026-11-26T09:49:16.123Z"), new Date("2026-11-26T09:52:00.456Z"), new Date("2026-11-26T10:30:00.789Z")];
  let tick = 0;
  const model = stubModelServer({ answer: "stg needs a look first.\nprod is healthy." });
  await withDashboard(paths, { env: MODEL_ENV, fetchImpl: model.fetchImpl, now: () => clock[Math.min(tick, 2)] }, async ({ post }) => {
    assert.deepEqual(await listing(), [], "nothing is kept before there is a briefing");

    const first = await post("/api/state-brief", {});
    assert.equal(first.status, 200, JSON.stringify(first.body));
    assert.equal(first.body.file, "2026-11-26T09-49-16-123Z-state.md", "named by the moment it was written, UTC, first");
    const text = await readFileRaw(path.join(briefs, first.body.file), "utf8");
    assert.match(text, /^# State briefing\n\nstg needs a look first\.\n\nprod is healthy\.\n\n\*Written by a model \(stub\) on 2026-11-26T10:49:16\.123\+01:00 Europe\/Warsaw from the environment checks\. The checks are the facts\.\*\n$/);

    // An environment's brief is kept too, under its own name.
    tick = 1;
    const env = await post("/api/digest", { environment: "stg" });
    assert.equal(env.status, 200, JSON.stringify(env.body));
    assert.equal(env.body.file, "2026-11-26T09-52-00-456Z-env-stg.md");
    assert.match(await readFileRaw(path.join(briefs, env.body.file), "utf8"), /^# Brief: stg\n\nstg needs a look first\.[\s\S]*\*Written by a model \(stub\) on [^*]* from what is recorded for stg\. Check it against the records\.\*\n$/);

    // The page keeps only the latest briefing; the folder keeps them all.
    tick = 2;
    const second = await post("/api/state-brief", {});
    assert.equal(second.body.file, "2026-11-26T10-30-00-789Z-state.md");
    assert.deepEqual(await listing(), ["2026-11-26T09-49-16-123Z-state.md", "2026-11-26T09-52-00-456Z-env-stg.md", "2026-11-26T10-30-00-789Z-state.md"]);
    assert.match(await readFileRaw(path.join(briefs, "2026-11-26T09-49-16-123Z-state.md"), "utf8"), /^# State briefing/, "the earlier one is untouched");

    // A briefing that was not written is not kept.
    const noModel = await post("/api/digest", { environment: "ghost" });
    assert.equal(noModel.status, 400);
  });
  assert.equal((await listing()).length, 3, "refused and failed attempts left nothing");
});

test("a briefing is still written when the file cannot be kept, and the outbox listings do not mind the folder", async () => {
  const { paths } = await bundleFixture();
  // The folder's name is taken by a file, so it cannot be made.
  await writeFile(path.join(paths.outboxPath, "briefs"), "in the way", "utf8");
  const model = stubModelServer({ answer: "All as the cards say." });
  await withDashboard(paths, { env: MODEL_ENV, fetchImpl: model.fetchImpl }, async ({ post, page }) => {
    const ok = await post("/api/state-brief", {});
    assert.equal(ok.status, 200);
    assert.equal(ok.body.file, "", "no file, and no failure");
    assert.match(await page(), /<p class="state-brief-text[^"]*" data-answer-text>All as the cards say\./, "the page has it either way");
  });
  // And with the folder there, the Slack draft list and the page carry on as before.
  const { paths: other } = await bundleFixture();
  const model2 = stubModelServer({ answer: "Fine." });
  const draftsBefore = await listSlackDrafts(other.outboxPath);
  await withDashboard(other, { env: MODEL_ENV, fetchImpl: model2.fetchImpl }, async ({ post, page }) => {
    assert.equal((await post("/api/state-brief", {})).status, 200);
    assert.equal((await readdirFile(path.join(other.outboxPath, "briefs"))).length, 1, "the folder is there now");
    assert.equal((await page()).includes("class=\"env-grid\""), true);
    assert.deepEqual(await listSlackDrafts(other.outboxPath), draftsBefore, "and the drafts listing is the same as before it");
  });
});

test("only a note that is open goes out: not an archived, an expired or a promoted one, in a bundle, the status, or a brief", async () => {
  const { paths, lines } = await bundleFixture();
  const tick = (n) => new Date(NOW.getTime() + n * 1000);
  await addAgentNote(paths.memoryPath, "Open note about stg.", tick(1), { environment: "stg" });
  await addAgentNote(paths.memoryPath, "Archived note about stg.", tick(2), { environment: "stg" });
  await addAgentNote(paths.memoryPath, "Holds until the 20th.", tick(3), { environment: "stg", until: "2026-11-20" });
  await addAgentNote(paths.memoryPath, "Promoted note about stg.", tick(4), { environment: "stg" });
  const find = async (text) => (await readNotes(paths.memoryPath, NOW)).find((note) => note.text === text);
  await appendNoteEvent(paths.memoryPath, (await find("Archived note about stg.")).id, { action: "archive", reason: "wrong" }, tick(5));
  await promoteNote(paths.memoryPath, (await find("Promoted note about stg.")).id, { to: "skill", title: "stg-skill" }, tick(6));

  const bundle = (now) => createBundle({ environment: "stg", key: lines.key, ...paths, now, execImpl: traceExec() });
  const atNow = (await bundle(NOW)).markdown;
  assert.match(atNow, /Open note about stg\./);
  assert.match(atNow, /Holds until the 20th\./, "its last day is the 20th, and it is the 20th");
  assert.equal(atNow.includes("Archived note"), false);
  assert.equal(atNow.includes("Promoted note"), false, "a promoted note is carried by what it became");
  const later = (await bundle(new Date("2026-11-22T10:00:00.000Z"))).markdown;
  assert.match(later, /Open note about stg\./);
  assert.equal(later.includes("Holds until the 20th"), false, "two days on, it has expired by itself");

  // The status the page is drawn from, and what a brief is written from, agree.
  const status = await collectStatus({ ...paths, now: NOW, ...QUIET });
  assert.deepEqual(status.notes.map((note) => note.text).sort(), ["Holds until the 20th.", "Open note about stg."]);
  const model = stubModelServer({ answer: "Stg has one open note." });
  await withDashboard(paths, { env: MODEL_ENV, fetchImpl: model.fetchImpl }, async ({ post, page }) => {
    assert.equal((await post("/api/digest", { environment: "stg" })).status, 200);
    const sent = model.calls[0].body.messages[1].content;
    assert.match(sent, /Open note about stg\./);
    assert.equal(/Archived note|Promoted note/.test(sent), false, "the model is not shown what is put away");
    assert.match(await page(), /badge-ok[^>]*>up to date/);

    // Putting a note away changes what the brief was written from, so it is marked out of date.
    await appendNoteEvent(paths.memoryPath, (await find("Open note about stg.")).id, { action: "archive", reason: "done" }, tick(10));
    assert.match(await page(), /badge-warn[^>]*>out of date/);
  });
});

test("a note can be saved from the page with an until, and the page says when it stops holding", async () => {
  const { paths } = await bundleFixture();
  await withDashboard(paths, { env: {}, fetchImpl: async () => { throw new Error("quiet"); } }, async ({ post }) => {
    const ok = await post("/api/note", { environment: "stg", resource: "vt02-a", text: "Owned by team A.", until: "2026-11-27" });
    assert.equal(ok.status, 200, JSON.stringify(ok.body));
    const [note] = await readNotes(paths.memoryPath, NOW);
    assert.deepEqual([note.environment, note.until, note.text], ["stg", "2026-11-27", "vt02-a: Owned by team A."]);
    const bad = await post("/api/note", { environment: "stg", text: "x", until: "someday" });
    assert.equal(bad.status, 400);
    assert.match(bad.body.reason, /is a day, YYYY-MM-DD/);
  });
});

const waitFor = async (check, what, ms = 4000) => {
  const end = Date.now() + ms;
  for (;;) {
    const value = await check();
    if (value) return value;
    if (Date.now() > end) assert.fail(`timed out waiting for ${what}`);
    await new Promise((resolve) => setTimeout(resolve, 15));
  }
};

test("the dashboard writes the state briefing by itself on the interval chosen, only when something changed, and keeps each in the journal", async () => {
  const { paths } = await bundleFixture();
  const journalBriefs = path.join(paths.outboxPath, "journal", "2026-11-20", "briefs");
  const list = async () => (await readdirFile(journalBriefs).catch(() => [])).sort();
  const autoFile = path.join(path.dirname(paths.statePath), "auto-brief.json");
  const lastResult = async () => JSON.parse(await readFileRaw(autoFile, "utf8").catch(() => "{}")).lastResult ?? null;
  let clock = new Date(NOW);
  const model = stubModelServer({ answer: "stg needs a look first. Everything else is as the cards say." });
  await withDashboard(paths, { env: MODEL_ENV, fetchImpl: model.fetchImpl, autoBriefTickMs: 15, now: () => clock }, async ({ post, page }) => {
    // Disabled to begin with: the model is not asked, however long the timer runs.
    await new Promise((resolve) => setTimeout(resolve, 120));
    assert.equal(model.calls.length, 0);
    assert.match(await page(), /<select id="auto-brief-select"[^>]*>[\s\S]*<option value="disabled" selected>Disabled<\/option>/);

    // Choosing 5 minutes: it writes the first at once, since it never has.
    const chosen = await post("/api/auto-brief", { interval: "5m" });
    assert.deepEqual([chosen.status, chosen.body.interval, chosen.body.label], [200, "5m", "5 min"]);
    const first = await waitFor(async () => (await list())[0], "the first briefing");
    assert.equal(first, "2026-11-20T18-00-00-000Z-state.md", "named by the moment it was written, in the folder of that Warsaw day");
    const text = await readFileRaw(path.join(journalBriefs, first), "utf8");
    assert.match(text, /^# State briefing\n\nstg needs a look first\. Everything else is as the cards say\.\n\n\*Written by a model \(stub\), automatically \(every 5 min\), on 2026-11-20T19:00:00\.000\+01:00 Europe\/Warsaw from the environment checks\. The checks are the facts\.\*\n$/);
    assert.equal(model.calls.length, 1);
    assert.equal(model.calls[0].body.messages[0].content, STATE_BRIEF_SYSTEM_PROMPT, "the same briefing the button writes");
    await waitFor(async () => (await lastResult())?.status === "written", "the result to be kept");
    assert.match(await readFileRaw(path.join(path.dirname(paths.statePath), "state-brief.json"), "utf8"), /stg needs a look first/, "the page's briefing is this one");
    await assert.rejects(() => readdirFile(path.join(paths.outboxPath, "briefs")), /ENOENT/, "automatic ones go to the journal, not to outbox/briefs");

    // The page says what it is doing.
    const shown = await page();
    assert.match(shown, /<option value="5m" selected>5 min<\/option>/);

    // Five minutes on and nothing has changed: it looks, finds the state the same, and writes nothing.
    clock = new Date(NOW.getTime() + 6 * 60_000);
    await waitFor(async () => (await lastResult())?.status === "unchanged", "an unchanged look");
    assert.equal(model.calls.length, 1, "the model was not asked");
    assert.deepEqual(await list(), [first]);

    // A check finds something different: the next one writes a second briefing.
    const report = path.join(paths.outboxPath, "stg-strimzi-health-1900.md");
    await writeFile(report, ["## Findings", "", `- ${inConnect("vt77-q", "east-connect", "other")}`, "", "## Not checked", ""].join("\n"), "utf8");
    const log = path.join(paths.memoryPath, "actions", "2026-11", "log.jsonl");
    await writeFile(log, `${await readFileRaw(log, "utf8")}${JSON.stringify({ at: "2026-11-20T18:07:00.000Z", kind: "tick", source: "cli", environment: "stg", ok: true, summary: "strimzi-health live findings 1", ref: report })}\n`, "utf8");
    clock = new Date(NOW.getTime() + 12 * 60_000);
    const second = await waitFor(async () => (await list()).find((name) => name !== first), "a second briefing");
    assert.equal(second, "2026-11-20T18-12-00-000Z-state.md");
    assert.equal(model.calls.length, 2);
    assert.deepEqual(await list(), [first, second], "the first is kept, untouched");

    // Turned off: a day on, nothing is written.
    assert.equal((await post("/api/auto-brief", { interval: "disabled" })).status, 200);
    clock = new Date(NOW.getTime() + 24 * 3_600_000);
    await new Promise((resolve) => setTimeout(resolve, 150));
    assert.equal(model.calls.length, 2);
    assert.deepEqual(await list(), [first, second]);
  });
});

test("a choice is refused when it is not one of the ones offered, and every one offered is accepted", async () => {
  const { paths } = await bundleFixture();
  const model = stubModelServer();
  await withDashboard(paths, { env: MODEL_ENV, fetchImpl: model.fetchImpl, autoBriefTickMs: 3_600_000 }, async ({ post }) => {
    for (const bad of ["2h", "", "always", null, 5]) {
      const response = await post("/api/auto-brief", { interval: bad });
      assert.equal(response.status, 400, String(bad));
      assert.match(response.body.reason, /Auto-brief is one of: disabled, 5m, 15m, 30m, 1h, 3h, 6h, 12h, 1d\./);
    }
    for (const choice of ["5m", "15m", "30m", "1h", "3h", "6h", "12h", "1d", "disabled"]) assert.equal((await post("/api/auto-brief", { interval: choice })).status, 200, choice);
  });
});

test("a model in use is not an attempt: the briefing waits for it, then sees that nothing has changed", async () => {
  const { paths } = await bundleFixture();
  const autoFile = path.join(path.dirname(paths.statePath), "auto-brief.json");
  let open;
  const gate = new Promise((resolve) => { open = resolve; });
  const model = stubModelServer({ answer: "stg needs a look.", gate });
  await withDashboard(paths, { env: MODEL_ENV, fetchImpl: model.fetchImpl, autoBriefTickMs: 15 }, async ({ post }) => {
    // The person presses Brief the state, and the model is held mid-answer.
    const manual = post("/api/state-brief", {});
    await waitFor(() => model.calls.length === 1, "the model to be asked");
    assert.equal((await post("/api/auto-brief", { interval: "5m" })).status, 200);
    await new Promise((resolve) => setTimeout(resolve, 200));
    const busy = JSON.parse(await readFileRaw(autoFile, "utf8"));
    assert.equal(busy.lastAttemptAt, undefined === busy.lastAttemptAt ? undefined : "", "being busy was not an attempt");
    assert.equal(model.calls.length, 1, "and nothing else was asked of it");
    open();
    assert.equal((await manual).status, 200);
    // Now it is free: the look finds the briefing the person just had written still matches, and writes none.
    const done = await waitFor(async () => { const value = JSON.parse(await readFileRaw(autoFile, "utf8")); return value.lastResult?.status === "unchanged" ? value : null; }, "the look that follows");
    assert.equal(model.calls.length, 1);
    assert.match(done.lastResult.detail, /Nothing has changed since the last briefing/);
  });
});

test("with no model the timer says so and does not try again until the next interval", async () => {
  const { paths } = await bundleFixture();
  const autoFile = path.join(path.dirname(paths.statePath), "auto-brief.json");
  await writeFile(autoFile, JSON.stringify({ interval: "1h" }), "utf8");
  await withDashboard(paths, { env: {}, fetchImpl: async () => { throw new Error("quiet"); }, autoBriefTickMs: 15 }, async ({ page }) => {
    const failed = await waitFor(async () => { const value = JSON.parse(await readFileRaw(autoFile, "utf8")); return value.lastResult?.status === "failed" ? value : null; }, "a failed look");
    assert.match(failed.lastResult.detail, /No model is configured/);
    const stamp = failed.lastAttemptAt;
    await new Promise((resolve) => setTimeout(resolve, 150));
    assert.equal(JSON.parse(await readFileRaw(autoFile, "utf8")).lastAttemptAt, stamp, "not every look");
    const html = await page();
    assert.match(html, /<option value="1h" selected>1 hour<\/option>/, "the choice is shown while there is no model, so it can be seen and changed");
  });
  // With nothing chosen and no model, the control is not offered at all.
  const { paths: bare } = await bundleFixture();
  await withDashboard(bare, { env: {}, fetchImpl: async () => { throw new Error("quiet"); }, autoBriefTickMs: 3_600_000 }, async ({ page }) => {
    assert.equal((await page()).includes('id="auto-brief-select"'), false);
  });
});

test("the config can start auto-brief at an interval, a choice on the page beats it, and a mistake there is shown", async () => {
  const { paths } = await bundleFixture();
  const dashboardFile = path.join(path.dirname(paths.configPath), "dashboard.json");
  await writeFile(dashboardFile, JSON.stringify({ features: { knowledge: true }, autoBrief: "30m" }), "utf8");
  const model = stubModelServer({ answer: "stg needs a look." });
  await withDashboard(paths, { env: MODEL_ENV, fetchImpl: model.fetchImpl, autoBriefTickMs: 3_600_000 }, async ({ post, page }) => {
    assert.match(await page(), /<option value="30m" selected>30 min<\/option>[\s\S]*\(from config\/dashboard\.json\)/);
    await post("/api/auto-brief", { interval: "disabled" });
    const chosen = await page();
    assert.match(chosen, /<option value="disabled" selected>Disabled<\/option>/);
    assert.equal(chosen.includes("(from config/dashboard.json)"), false, "the page's choice is the one that counts");
    await writeFile(dashboardFile, JSON.stringify({ autoBrief: "2h" }), "utf8");
    assert.match(await page(), /<span class="badge badge-bad">dashboard\.json is wrong<\/span> dashboard config &quot;autoBrief&quot; is wrong\. Auto-brief is one of/);
  });
});

// ---- POST /api/options and the option comparison drawer (#99) ---------------------------------------------

import childProcess from "node:child_process";
import { syncBuiltinESMExports } from "node:module";
import { rm as removeTree, stat as statFile } from "node:fs/promises";
import { fileURLToPath as fileUrlToPath } from "node:url";
import { runDiagnose, verifyDiagnoseEvidence } from "../src/diagnose.mjs";
import { resolveCluster as resolveClusterFor } from "../src/clusters.mjs";
import { listEnvironments as listEnvironmentsOf } from "../src/environments.mjs";
import { boundObservedCollectors, evaluateAskOptions, optionEvidenceUnits, wrapperMovesKubeconfig } from "../src/ask-options.mjs";
import { OPTIONS_BODY_KEYS, OPTIONS_DRAWER_SCRIPT, renderOptionsDrawer, validateOptionsBody } from "../src/options-drawer.mjs";
import { offlineVerifierFetch, recordedRunners } from "../src/replay.mjs";
import { ASK_OPTIONS_FORBIDDEN_KEYS, BLOCKED_MARK } from "../src/ask-options.mjs";

const REPLAY_FIXTURES = path.join(path.dirname(fileUrlToPath(import.meta.url)), "..", "fixtures", "replay");
const ISR_COLLECTOR = "ksre:collector/inspect-isr-status";
const CFS_COLLECTOR = "ksre:collector/inspect-cfs-cpu-throttling";
const URP_SYMPTOM = "ksre:symptom/urp-spike";
const OFFLINE_VERIFIER = "http://127.0.0.1:9";
// A value no answer may repeat: it stands for whatever a caller put in a request that was refused.
const SENTINEL = "zz-sentinel-9c41";

const topicManifest = (topic, namespace = "kafka") => `apiVersion: kafka.strimzi.io/v1\nkind: KafkaTopic\nmetadata:\n  name: ${topic}\n  namespace: ${namespace}\n  labels:\n    strimzi.io/cluster: demo\nspec:\n  topicName: ${topic}\n  partitions: 12\n  replicas: 3\n  config:\n    retention.ms: "86400000"\n`;
const DELETE_PVC = "kubectl --context replay-demo -n kafka delete pvc data-demo-broker-0";

// A dashboard over the environment of the urp-spike replay scenario, with a
// second environment and a second namespace beside it, and the JSON a real
// diagnose run of that scenario prints. The diagnose run reads only what the
// scenario recorded, and the verifier is the scenario's offline one. The
// dashboard's own folder has no memory/ unless the test makes one.
// With { edit, symptom, parameters } the scenario is changed in memory first, and
// the diagnose run is of that symptom with those parameters. With alone, the
// dashboard holds that one environment and no other.
async function optionsFixture({ edit = null, symptom = null, parameters = { topic: "orders" }, alone = false } = {}) {
  const scenario = JSON.parse(await readFileRaw(path.join(REPLAY_FIXTURES, "urp-spike.json"), "utf8"));
  if (edit) edit(scenario);
  const root = await mkdtemp(path.join(tmpdir(), "kafka-sre-dash-options-"));
  const configDir = path.join(root, "config");
  await mkdir(configDir, { recursive: true });
  await mkdir(path.join(root, "outbox"), { recursive: true });
  const environments = alone ? [scenario.environment] : [
    scenario.environment,
    { ...scenario.environment, name: "lab", kubeContext: "replay-lab" },
    { ...scenario.environment, name: "demo-other-ns", namespace: "kafka-two" },
  ];
  await writeFile(path.join(configDir, "clusters.json"), JSON.stringify({ environments }), "utf8");
  await writeFile(path.join(configDir, "schedules.json"), JSON.stringify({ schedules: [] }), "utf8");
  const paths = {
    configPath: path.join(configDir, "clusters.json"),
    schedulesPath: path.join(configDir, "schedules.json"),
    statePath: path.join(root, "state.json"),
    memoryPath: path.join(root, "memory"),
    outboxPath: path.join(root, "outbox"),
  };
  const now = new Date(scenario.now);
  const verifierFetch = offlineVerifierFetch(scenario);
  const scratch = await mkdtemp(path.join(tmpdir(), "kafka-sre-dash-options-diagnose-"));
  const printed = [];
  const run = await runDiagnose({
    args: { cluster: "demo", selector: "symptom", value: symptom ?? scenario.symptom, dryRun: false, json: true, parameters },
    config: { environments: [scenario.environment] },
    lockFile: path.join(scratch, "loop.lock"),
    auditDir: path.join(scratch, "audit"),
    outboxDir: path.join(scratch, "outbox"),
    env: {},
    now,
    verifierOptions: { baseUrl: OFFLINE_VERIFIER, fetchImpl: verifierFetch, timeoutMs: 3000 },
    runbookFolders: [],
    ...recordedRunners(scenario),
    out: (text) => printed.push(text),
  });
  assert.equal(run.exitCode, 0, "the diagnose run of the fixture completed");
  const receipt = JSON.parse(printed.join(""));
  await removeTree(scratch, { recursive: true, force: true });
  const server = { env: { KAFKA_SRE_VERIFIER_URL: OFFLINE_VERIFIER }, fetchImpl: verifierFetch, now: () => now, autoBriefTickMs: 3_600_000 };
  return { scenario, root, paths, receipt, server };
}

const byLabel = (body, label) => body.options.find((option) => option.label === label);

// Every file and folder under dir with its size and the time it last changed.
async function treeOf(dir, base = dir) {
  const rows = [];
  for (const entry of (await readdirFile(dir, { withFileTypes: true })).sort((a, b) => a.name.localeCompare(b.name))) {
    const full = path.join(dir, entry.name);
    const info = await statFile(full);
    rows.push(`${path.relative(base, full)} ${entry.isDirectory() ? "dir" : info.size} ${info.mtimeMs}`);
    if (entry.isDirectory()) rows.push(...await treeOf(full, base));
  }
  return rows;
}

// A stand-in for the few parts of a page the drawer's script uses. It is not a
// browser: it has no layout, no dialog behaviour and no HTML parser, and setting
// innerHTML on it throws, so a script that tried to write markup would fail here.
class FakeElement {
  constructor(tag) {
    this.tagName = String(tag).toUpperCase();
    this.children = [];
    this.parent = null;
    this.dataset = {};
    this.style = {};
    this.attributes = {};
    this.listeners = {};
    this.className = "";
    this.textContent = "";
    this.value = "";
    this.checked = false;
  }
  set innerHTML(value) { throw new Error("the drawer wrote markup"); }
  appendChild(child) { child.parent = this; this.children.push(child); return child; }
  remove() { if (this.parent) this.parent.children = this.parent.children.filter((item) => item !== this); }
  replaceChildren(...next) { this.children = []; for (const child of next) this.appendChild(child); }
  setAttribute(name, value) { this.attributes[name] = String(value); }
  addEventListener(type, handler) { (this.listeners[type] ??= []).push(handler); }
  querySelector(selector) {
    const part = /^\[data-part="([a-z]+)"\]$/.exec(selector)?.[1];
    return this.all().find((node) => node.dataset.part === part) ?? null;
  }
  all() { return this.children.flatMap((child) => [child, ...child.all()]); }
  text() { return [this.textContent, ...this.children.map((child) => child.text())].join("\n"); }
  async fire(type, event = {}) {
    for (const handler of this.listeners[type] ?? []) await handler({ preventDefault() {}, target: this, ...event });
  }
}

// Runs the drawer's script against the stand-in. Returns the elements by id and what was posted.
function drawerOnFakePage(answer) {
  const byId = new Map();
  const document = {
    getElementById(id) {
      if (!byId.has(id)) byId.set(id, new FakeElement(id === "options-dialog" ? "dialog" : "div"));
      return byId.get(id);
    },
    createElement: (tag) => new FakeElement(tag),
  };
  const posted = [];
  const actions = { begun: 0, ended: 0 };
  const postJson = async (url, body) => {
    posted.push({ url, body });
    return answer(body);
  };
  const dialog = document.getElementById("options-dialog");
  dialog.showModal = () => { dialog.open = true; };
  dialog.close = () => { dialog.open = false; };
  new Function("document", "postJson", "beginAction", "endAction", OPTIONS_DRAWER_SCRIPT)(document, postJson, () => { actions.begun += 1; }, () => { actions.ended += 1; });
  return { el: (id) => document.getElementById(id), posted, actions, dialog };
}

test("the drawer's script builds the request from the form and draws the scored options as text", async () => {
  const hostile = '<img src=x onerror="alert(1)">';
  const scored = {
    ok: true, cluster: "demo", backend: "deterministic", backend_used: false, required_collectors: [ISR_COLLECTOR], observed_collectors: [],
    options: [
      { rank: 1, label: `Read the replicas ${hostile}`, summary: "", blocked: false, selectable: true, gate: "allow", gate_reason: "a read", verifier_checked: true, risk_percent: 0, risk_band: "LOW", risk_driver: "A read.", solves_percent: 60, solves_band: "INFO GAIN", solves_driver: "Would observe a missing check.", info_gain_percent: 60, decision_ids: [], incident_ids: ["inc_urp_2026_10"], observed_collectors: [], missing_collectors: [ISR_COLLECTOR], shows: "kubectl get kafkatopics" },
      { rank: 2, label: "Delete the volume claim", summary: "", blocked: true, selectable: false, gate: "block", gate_reason: "refused", verifier_checked: true, risk_percent: 100, risk_band: "CRITICAL", risk_driver: "Refused.", solves_percent: 0, solves_band: "NONE", solves_driver: "Refused.", info_gain_percent: null, decision_ids: ["DEC-2026-014"], incident_ids: [], observed_collectors: [], missing_collectors: [], shows: "" },
    ],
  };
  const page = drawerOnFakePage(async () => ({ response: { ok: true }, result: scored }));
  const { el } = page;

  // Opening the drawer gives one empty option row. Adding stops at five.
  await el("options-open").fire("click");
  assert.equal(page.dialog.open, true);
  assert.equal(el("options-list").children.length, 1);
  for (let i = 0; i < 6; i += 1) await el("options-add").fire("click");
  assert.equal(el("options-list").children.length, 5);
  assert.match(el("options-status").textContent, /At most 5 options/);
  const rows = el("options-list").children;
  for (const row of rows.slice(3)) await row.children.at(-1).fire("click");
  assert.equal(el("options-list").children.length, 3, "Remove takes a row out");

  const fill = (row, values) => { for (const [part, value] of Object.entries(values)) row.querySelector(`[data-part="${part}"]`).value = value; };
  const [first, second, third] = el("options-list").children;
  fill(first, { label: "Read the replicas", kind: "command", payload: " kubectl get kafkatopics ", observes: `${ISR_COLLECTOR}, ${CFS_COLLECTOR}` });
  fill(second, { label: "", kind: "manifest_yaml", payload: topicManifest("orders") });
  fill(third, { label: "Call a tool", kind: "tool", payload: '{"name":"kafka_list_topics","arguments":{}}' });
  el("options-cluster").value = " demo ";
  el("options-question").value = "Which one?";
  el("options-symptom").value = URP_SYMPTOM;
  el("options-required").value = `${ISR_COLLECTOR}\n${CFS_COLLECTOR}`;
  el("options-nollm").checked = true;

  // A receipt that is not JSON is said so, and nothing is posted.
  el("options-diagnose").value = "{ not json";
  await el("options-score").fire("click");
  assert.equal(page.posted.length, 0);
  assert.match(el("options-status").textContent, /The diagnose receipt is not JSON/);

  el("options-diagnose").value = '{"ok":true,"dryRun":false,"receipts":[]}';
  await el("options-score").fire("click");
  assert.equal(page.posted.length, 1);
  assert.equal(page.posted[0].url, "/api/options");
  assert.deepEqual(page.posted[0].body, {
    cluster: "demo",
    options: [
      { label: "Read the replicas", command: "kubectl get kafkatopics", observes: [ISR_COLLECTOR, CFS_COLLECTOR] },
      { label: "Option 2", manifest_yaml: topicManifest("orders") },
      { label: "Call a tool", tool: { name: "kafka_list_topics", arguments: {} } },
    ],
    question: "Which one?",
    symptom: URP_SYMPTOM,
    requiredCollectors: [ISR_COLLECTOR, CFS_COLLECTOR],
    noLlm: true,
    diagnose: { ok: true, dryRun: false, receipts: [] },
  });
  // What the script sends is what the route takes: the seven fields and no other.
  assert.deepEqual(Object.keys(page.posted[0].body).filter((key) => !OPTIONS_BODY_KEYS.includes(key)), []);
  assert.equal(validateOptionsBody(page.posted[0].body).ok, true);
  assert.deepEqual(page.actions, { begun: 1, ended: 1 });

  // Two cards, drawn as text. Markup in a label stays text, and a refused option has no command on it.
  const cards = el("options-results").children;
  assert.equal(cards.length, 2);
  assert.equal(cards[0].className, "opt-card");
  assert.equal(cards[1].className, "opt-card blocked");
  const [read, removal] = cards.map((card) => card.text());
  assert.ok(read.includes(`1. Read the replicas ${hostile}`));
  assert.ok(read.includes("Selectable"));
  assert.ok(read.includes("INFO GAIN 60% (INFO GAIN)"));
  assert.ok(read.includes("Risk 0% (LOW)"));
  assert.ok(read.includes("inc_urp_2026_10"));
  assert.ok(read.includes(`Required: ${ISR_COLLECTOR}`));
  assert.ok(read.includes("Observed for this option: none"));
  assert.ok(read.includes("Verifier: answered for this option."));
  assert.ok(read.includes("kubectl get kafkatopics"));
  assert.ok(removal.includes(BLOCKED_MARK));
  assert.equal(removal.includes("Selectable"), false);
  assert.ok(removal.includes("Risk 100% (CRITICAL)"));
  assert.ok(removal.includes("Solves 0% (NONE)"));
  assert.ok(removal.includes("DEC-2026-014"));
  assert.ok(removal.includes("Gate: block. refused"));
  // No card has a button, and nothing on a card listens for a click.
  for (const card of cards) {
    assert.deepEqual(card.all().filter((node) => node.tagName === "BUTTON" || node.tagName === "A" || node.tagName === "INPUT"), []);
    assert.deepEqual(card.all().filter((node) => Object.keys(node.listeners).length > 0), []);
  }
  assert.match(el("options-status").textContent, /^Scored for demo with the deterministic backend \(no model was asked\)\.$/);

  // A refusal is shown as its reason, and the old cards are cleared.
  const refusing = drawerOnFakePage(async () => ({ response: { ok: false }, result: { ok: false, code: "scoring-off", reason: "Option scoring is turned off." } }));
  await refusing.el("options-open").fire("click");
  refusing.el("options-cluster").value = "demo";
  fill(refusing.el("options-list").children[0], { label: "x", kind: "command", payload: "kubectl get pods" });
  await refusing.el("options-score").fire("click");
  assert.equal(refusing.el("options-status").textContent, "Not scored. Option scoring is turned off.");
  assert.equal(refusing.el("options-results").children.length, 0);
  // A tool call that is not JSON, and no option at all, are said so before anything is posted.
  fill(refusing.el("options-list").children[0], { kind: "tool", payload: "kafka_list_topics" });
  await refusing.el("options-score").fire("click");
  assert.match(refusing.el("options-status").textContent, /the tool call is not JSON/);
  await refusing.el("options-list").children[0].children.at(-1).fire("click");
  await refusing.el("options-score").fire("click");
  assert.equal(refusing.el("options-status").textContent, "Add at least one option.");
  assert.equal(refusing.posted.length, 1);
  await refusing.el("options-close").fire("click");
  assert.equal(refusing.dialog.open, false);
});

// Counts every child process started while task runs. Every asynchronous start
// goes through ChildProcess.prototype.spawn, whoever kept a reference to spawn
// or execFile; the synchronous ones are counted at their exports.
async function countingChildProcesses(task) {
  let count = 0;
  const proto = childProcess.ChildProcess.prototype;
  const original = { spawn: proto.spawn, spawnSync: childProcess.spawnSync, execFileSync: childProcess.execFileSync, execSync: childProcess.execSync };
  proto.spawn = function countedSpawn(...args) {
    count += 1;
    return original.spawn.apply(this, args);
  };
  for (const name of ["spawnSync", "execFileSync", "execSync"]) {
    childProcess[name] = (...args) => {
      count += 1;
      return original[name](...args);
    };
  }
  syncBuiltinESMExports();
  try {
    await task();
  } finally {
    proto.spawn = original.spawn;
    childProcess.spawnSync = original.spawnSync;
    childProcess.execFileSync = original.execFileSync;
    childProcess.execSync = original.execSync;
    syncBuiltinESMExports();
  }
  return count;
}

test("POST /api/options answers only the page itself, and refuses an oversized or malformed body without repeating it", async () => {
  const { paths, server } = await optionsFixture();
  const good = { cluster: "demo", options: [{ label: "Delete the volume claim of broker 0", command: DELETE_PVC }] };
  await withDashboard(paths, server, async ({ post, port }) => {
    const raw = async (text, headers = { "content-type": "application/json" }) => {
      const response = await fetch(`http://127.0.0.1:${port}/api/options`, { method: "POST", headers, body: text });
      const answer = await response.text();
      return { status: response.status, text: answer, cache: response.headers.get("cache-control") };
    };
    // Another origin, and a form a cross-site page can send without permission.
    assert.equal((await raw(JSON.stringify(good), { "content-type": "text/plain", origin: "https://evil.example" })).status, 403);
    assert.equal((await raw(JSON.stringify(good), { "content-type": "application/json", origin: "http://127.0.0.1:1" })).status, 403);
    // A name that was rebound to this machine: the Host is not the dashboard's own.
    const withHost = (hostHeader) => new Promise((resolve, reject) => {
      const req = http.request({ host: "127.0.0.1", port, path: "/api/options", method: "POST", headers: { Host: hostHeader, "content-type": "application/json" } }, (res) => { res.resume(); res.on("end", () => resolve(res.statusCode)); });
      req.on("error", reject);
      req.end(JSON.stringify(good));
    });
    assert.equal(await withHost(`evil.example:${port}`), 403);
    assert.equal(await withHost("127.0.0.1:9999"), 403);
    assert.equal(await withHost(`localhost:${port}`), 200);
    // The page's own request is answered.
    const own = await raw(JSON.stringify(good), { "content-type": "application/json", origin: `http://127.0.0.1:${port}` });
    assert.equal(own.status, 200);
    assert.equal(own.cache, "no-store");

    // Over the body limit: 413, and not a byte of it comes back.
    const large = await raw(JSON.stringify({ ...good, question: `${SENTINEL}${"x".repeat(70 * 1024)}` }));
    assert.equal(large.status, 413);
    assert.equal(JSON.parse(large.text).code, "body-too-large");
    assert.equal(large.text.includes(SENTINEL), false);
    assert.equal(large.cache, "no-store");

    // Not JSON: 400.
    const broken = await raw(`{"cluster": "${SENTINEL}`);
    assert.equal(broken.status, 400);
    assert.equal(JSON.parse(broken.text).code, "invalid-json");
    assert.equal(broken.text.includes(SENTINEL), false);

    // Not a plain object, a field that is not known, a field only the harness sets, a reserved name.
    const refusedBodies = [
      ["an array", JSON.stringify([good]), "malformed-body"],
      ["null", "null", "malformed-body"],
      ["a string", JSON.stringify(SENTINEL), "malformed-body"],
      ["an unknown field", JSON.stringify({ ...good, [SENTINEL]: 1 }), "unknown-field"],
      ["a diagnose file path field", JSON.stringify({ ...good, diagnoseFile: `/tmp/${SENTINEL}.json` }), "unknown-field"],
      ["__proto__", `{"cluster":"demo","options":[],"__proto__":{"${SENTINEL}":1}}`, "malformed-body"],
      ["constructor", JSON.stringify({ ...good, constructor: SENTINEL }), "malformed-body"],
      ["prototype", JSON.stringify({ ...good, prototype: SENTINEL }), "malformed-body"],
      ...ASK_OPTIONS_FORBIDDEN_KEYS.map((key) => [key, JSON.stringify({ ...good, [key]: [SENTINEL] }), "forbidden-field"]),
      ["no cluster", JSON.stringify({ options: good.options }), "malformed-body"],
      ["an empty cluster", JSON.stringify({ ...good, cluster: "  " }), "malformed-body"],
      ["a cluster that is not a string", JSON.stringify({ ...good, cluster: { name: SENTINEL } }), "malformed-body"],
      ["noLlm that is not a boolean", JSON.stringify({ ...good, noLlm: SENTINEL }), "malformed-body"],
      // The diagnose run is an object in the body. A path is refused: the server opens no file for a request.
      ["diagnose as a path", JSON.stringify({ ...good, diagnose: `/etc/${SENTINEL}` }), "malformed-body"],
      ["diagnose as a list", JSON.stringify({ ...good, diagnose: [SENTINEL] }), "malformed-body"],
    ];
    for (const [what, text, code] of refusedBodies) {
      const answer = await raw(text);
      assert.equal(answer.status, 400, `${what} is refused`);
      const parsed = JSON.parse(answer.text);
      assert.equal(parsed.ok, false);
      assert.equal(parsed.code, code, `${what}: ${answer.text}`);
      assert.equal(answer.text.includes(SENTINEL), false, `${what}: the refusal repeats nothing of the request`);
      assert.equal(answer.cache, "no-store");
    }

    // What the options block itself refuses: no options, too many, a forbidden field inside an option.
    for (const [what, body] of [
      ["no options", { cluster: "demo", options: [] }],
      ["six options", { cluster: "demo", options: Array.from({ length: 6 }, (_, i) => ({ label: `o${i}`, command: "kubectl get pods" })) }],
      ["a gate word on an option", { cluster: "demo", options: [{ label: "x", command: "kubectl get pods", decisionAction: "pass" }] }],
      ["read-only claimed by an option", { cluster: "demo", options: [{ label: "x", command: DELETE_PVC, readOnly: true }] }],
    ]) {
      const answer = await post("/api/options", body);
      assert.equal(answer.status, 400, what);
      assert.equal(answer.body.ok, false, what);
    }

    // An environment that is not in the config, named back by no answer.
    const unknown = await raw(JSON.stringify({ ...good, cluster: SENTINEL }));
    assert.equal(unknown.status, 400);
    assert.equal(JSON.parse(unknown.text).code, "unknown-environment");
    assert.equal(unknown.text.includes(SENTINEL), false);
  });
});

test("validateOptionsBody takes a plain object of the seven known fields and calls no getter", () => {
  assert.deepEqual(OPTIONS_BODY_KEYS, ["cluster", "question", "symptom", "requiredCollectors", "options", "diagnose", "noLlm"]);
  const options = [{ label: "Read the pods", command: "kubectl --context replay-demo -n kafka get pods" }];
  const ok = validateOptionsBody({ cluster: "demo", options, noLlm: true, diagnose: null });
  assert.equal(ok.ok, true);
  assert.equal(ok.value.cluster, "demo");
  assert.equal(ok.value.noLlm, true);
  assert.equal(ok.value.diagnose, null);
  assert.equal(ok.value.request.options.length, 1);

  let called = 0;
  const withGetter = { cluster: "demo" };
  Object.defineProperty(withGetter, "options", { enumerable: true, get() { called += 1; return options; } });
  assert.equal(validateOptionsBody(withGetter).code, "malformed-body");
  assert.equal(called, 0, "the getter was never called");

  const hidden = { cluster: "demo", options };
  Object.defineProperty(hidden, "noLlm", { enumerable: false, value: true });
  assert.equal(validateOptionsBody(hidden).code, "malformed-body", "a field that is not enumerable");
  assert.equal(validateOptionsBody({ cluster: "demo", options, [Symbol("x")]: 1 }).code, "malformed-body", "a symbol field");
  assert.equal(validateOptionsBody(Object.create({ cluster: "demo", options })).code, "malformed-body", "fields that are inherited");
  assert.equal(validateOptionsBody(Object.assign(Object.create(null), { cluster: "demo", options })).code, "malformed-body", "an object with no prototype");
  assert.equal(validateOptionsBody(new (class Body { cluster = "demo"; options = options; })()).code, "malformed-body", "an instance of a class");
  assert.equal(validateOptionsBody(new Map()).code, "malformed-body");
  for (const value of [null, undefined, 1, "x", [], () => {}]) assert.equal(validateOptionsBody(value).ok, false);
  for (const refused of [validateOptionsBody({ cluster: "demo", options, [SENTINEL]: 1 }), validateOptionsBody({ cluster: "demo", options, observedCollectors: [SENTINEL] })]) {
    assert.equal(refused.status, 400);
    assert.equal(JSON.stringify(refused).includes(SENTINEL), false);
  }
});

test("POST /api/options credits each option only with the reads of a verified diagnose run that are about what it names", async () => {
  const { paths, receipt, server } = await optionsFixture();
  const options = [
    { label: "Add partitions to topic orders", manifest_yaml: topicManifest("orders") },
    { label: "Add partitions to topic payments", manifest_yaml: topicManifest("payments") },
    { label: "Delete the volume claim of broker 0", command: DELETE_PVC },
  ];
  const ask = { cluster: "demo", question: "Which change?", symptom: URP_SYMPTOM, options };
  await withDashboard(paths, server, async ({ post }) => {
    // With no diagnose run nothing was observed, whatever else the request says.
    const before = await post("/api/options", ask);
    assert.equal(before.status, 200, JSON.stringify(before.body));
    assert.equal(before.body.ok, true);
    assert.equal(before.body.cluster, "demo");
    assert.deepEqual(before.body.required_collectors.slice().sort(), [CFS_COLLECTOR, ISR_COLLECTOR]);
    assert.deepEqual(before.body.observed_collectors, []);
    for (const option of before.body.options) assert.deepEqual(option.observed_collectors, [], option.label);

    const after = await post("/api/options", { ...ask, diagnose: receipt });
    assert.equal(after.status, 200, JSON.stringify(after.body));
    assert.deepEqual(after.body.observed_collectors.slice().sort(), [CFS_COLLECTOR, ISR_COLLECTOR]);
    const orders = byLabel(after.body, "Add partitions to topic orders");
    const payments = byLabel(after.body, "Add partitions to topic payments");
    const removal = byLabel(after.body, "Delete the volume claim of broker 0");
    // The in-sync replicas were read for topic orders. That read is evidence for orders, and not for payments.
    assert.deepEqual(orders.observed_collectors.slice().sort(), [CFS_COLLECTOR, ISR_COLLECTOR]);
    assert.deepEqual(payments.observed_collectors, [CFS_COLLECTOR]);
    assert.deepEqual(payments.missing_collectors, [ISR_COLLECTOR]);
    assert.deepEqual(orders.missing_collectors, []);
    // The Solves driver says the same: nothing is missing for orders, and the read of orders is missing for payments.
    assert.match(orders.solves_driver, /^Every required read-only check was observed\./);
    assert.match(payments.solves_driver, /^Missing required read-only check\(s\): ksre:collector\/inspect-isr-status\./);
    for (const label of ["Add partitions to topic orders", "Add partitions to topic payments"]) {
      assert.match(byLabel(before.body, label).solves_driver, /^Missing required read-only check\(s\): ksre:collector\/inspect-cfs-cpu-throttling, ksre:collector\/inspect-isr-status\./, label);
    }

    // Every option carries what the drawer shows.
    for (const option of after.body.options) {
      for (const key of ["shows", "decision_ids", "incident_ids", "info_gain_percent", "solves_percent", "solves_band", "risk_percent", "risk_band", "gate", "verifier_checked", "blocked", "rank"]) {
        assert.ok(Object.hasOwn(option, key), `${option.label} has ${key}`);
      }
      assert.equal(option.info_gain_percent, null, "a change has no information gain");
    }
    // A refused option is never selectable and its command is not sent to the page.
    assert.equal(removal.blocked, true);
    assert.equal(removal.shows, "");
    assert.equal(removal.risk_percent, 100);
    assert.equal(removal.solves_percent, 0);
    assert.equal(JSON.stringify(after.body).includes("delete pvc"), false);
    assert.equal(orders.blocked, false);
    assert.match(orders.shows, /KafkaTopic/);

    // The same receipts are no evidence for another environment, or for the same cluster in another namespace.
    for (const cluster of ["lab", "demo-other-ns"]) {
      const other = await post("/api/options", { ...ask, cluster, diagnose: receipt });
      assert.equal(other.status, 400, cluster);
      assert.equal(other.body.code, "diagnose-refused", cluster);
      const without = await post("/api/options", { ...ask, cluster });
      assert.equal(without.status, 200, JSON.stringify(without.body));
      assert.deepEqual(without.body.observed_collectors, [], `${cluster}: nothing was observed there`);
    }
    // An option that names another namespace gets no credit from a run of this one.
    const elsewhere = await post("/api/options", { ...ask, diagnose: receipt, options: [{ label: "Orders in another namespace", manifest_yaml: topicManifest("orders", "kafka-two") }, options[0]] });
    assert.equal(elsewhere.status, 200, JSON.stringify(elsewhere.body));
    assert.deepEqual(byLabel(elsewhere.body, "Orders in another namespace").observed_collectors, []);
    assert.deepEqual(byLabel(elsewhere.body, "Add partitions to topic orders").observed_collectors.slice().sort(), [CFS_COLLECTOR, ISR_COLLECTOR]);

    // The run's own list of what it observed is never believed: only its receipts are.
    const padded = await post("/api/options", { ...ask, diagnose: { ...receipt, observedCollectors: [...receipt.observedCollectors, "ksre:collector/inspect-storage-status"] } });
    assert.equal(padded.status, 200, JSON.stringify(padded.body));
    assert.deepEqual(padded.body.observed_collectors.slice().sort(), [CFS_COLLECTOR, ISR_COLLECTOR]);
    // A run with its receipts taken out observed nothing, whatever its own list says.
    const stripped = await post("/api/options", { ...ask, diagnose: { ...receipt, receipts: [] } });
    assert.equal(stripped.status, 200, JSON.stringify(stripped.body));
    assert.deepEqual(stripped.body.observed_collectors, []);
    for (const option of stripped.body.options) assert.deepEqual(option.observed_collectors, [], option.label);
    // A run that says its read of orders was a read of payments: the read is worked out again and does not match.
    const retargeted = structuredClone(receipt);
    for (const mapped of retargeted.mappedCollectors) if (mapped.collector === ISR_COLLECTOR) mapped.params = { topic: "payments" };
    const moved = await post("/api/options", { ...ask, diagnose: retargeted });
    assert.equal(moved.status, 200, JSON.stringify(moved.body));
    assert.deepEqual(moved.body.observed_collectors, [CFS_COLLECTOR]);
    assert.deepEqual(byLabel(moved.body, "Add partitions to topic payments").observed_collectors, [CFS_COLLECTOR]);
    // A dry run, a run with a changed receipt and a made-up run are refused, and nothing of them is repeated.
    const changed = structuredClone(receipt);
    changed.receipts[0].receipt.stdout = `${changed.receipts[0].receipt.stdout} `;
    const unlinked = structuredClone(receipt);
    unlinked.receipts.reverse();
    for (const [what, diagnose] of [
      ["a dry run", { ...receipt, dryRun: true }],
      ["a changed receipt", changed],
      ["receipts out of their order", unlinked],
      ["a made-up run", { ok: true, dryRun: false, cluster: "demo", namespace: "kafka", observedCollectors: [ISR_COLLECTOR, CFS_COLLECTOR], note: SENTINEL }],
    ]) {
      const answer = await post("/api/options", { ...ask, diagnose });
      assert.equal(answer.status, 400, what);
      assert.equal(answer.body.code, "diagnose-refused", what);
      assert.equal(JSON.stringify(answer.body).includes(SENTINEL), false);
    }
  });
});

test("POST /api/options credits a refused option with nothing, and reads the namespace of a manifest with CRLF line ends", async () => {
  const { scenario, paths, receipt, server } = await optionsFixture();
  const config = { environments: [scenario.environment] };
  const ask = { cluster: "demo", question: "Which change?", symptom: URP_SYMPTOM, diagnose: receipt };
  const orders = { label: "Add partitions to topic orders", manifest_yaml: topicManifest("orders") };
  await withDashboard(paths, server, async ({ post }) => {
    // Every one of these is refused, wherever it points. None of them is credited with a read of the run.
    const refusedOnes = [
      { label: "Delete a claim in another namespace", command: "kubectl --context replay-demo -n kafka-two delete pvc data-demo-broker-0" },
      { label: "Delete topic payments", command: "kubectl --context replay-demo -n kafka delete kafkatopic payments" },
      { label: "Delete a claim on another environment", command: "kubectl --context replay-lab -n kafka delete pvc data-demo-broker-0" },
      { label: "Delete a claim here", command: DELETE_PVC },
    ];
    const answer = await post("/api/options", { ...ask, options: [orders, ...refusedOnes] });
    assert.equal(answer.status, 200, JSON.stringify(answer.body));
    assert.deepEqual(answer.body.observed_collectors.slice().sort(), [CFS_COLLECTOR, ISR_COLLECTOR], "the run observed both");
    assert.deepEqual(byLabel(answer.body, orders.label).observed_collectors.slice().sort(), [CFS_COLLECTOR, ISR_COLLECTOR]);
    for (const { label } of refusedOnes) {
      const refusedOption = byLabel(answer.body, label);
      assert.deepEqual([refusedOption.blocked, refusedOption.selectable, refusedOption.shows, refusedOption.risk_percent, refusedOption.solves_percent], [true, false, "", 100, 0], label);
      assert.deepEqual(refusedOption.observed_collectors, [], `${label}: a refused option is credited with nothing`);
    }
    // A request with only refused options: the same.
    const onlyRefused = await post("/api/options", { ...ask, options: refusedOnes });
    assert.equal(onlyRefused.status, 200, JSON.stringify(onlyRefused.body));
    for (const option of onlyRefused.body.options) assert.deepEqual([option.blocked, option.observed_collectors], [true, []], option.label);

    // A manifest whose lines end in CRLF, in another namespace: no read of this namespace counts for it.
    const crlf = (namespace) => topicManifest("orders", namespace).replaceAll("\n", "\r\n");
    assert.ok(crlf("kafka-two").includes("namespace: kafka-two\r\n"));
    const lines = await post("/api/options", { ...ask, options: [{ label: "CRLF, another namespace", manifest_yaml: crlf("kafka-two") }, { label: "CRLF, this namespace", manifest_yaml: crlf("kafka") }, orders] });
    assert.equal(lines.status, 200, JSON.stringify(lines.body));
    assert.deepEqual(byLabel(lines.body, "CRLF, another namespace").observed_collectors, [], "the namespace is read with CRLF line ends too");
    assert.deepEqual(byLabel(lines.body, orders.label).observed_collectors.slice().sort(), [CFS_COLLECTOR, ISR_COLLECTOR]);
    // In this namespace the same manifest is credited as the one with plain line ends, or refused: never more.
    const here = byLabel(lines.body, "CRLF, this namespace");
    if (here.blocked) assert.deepEqual(here.observed_collectors, []);
    else assert.deepEqual(here.observed_collectors.slice().sort(), [CFS_COLLECTOR, ISR_COLLECTOR]);
  });
  // The same at the function: CRLF, a lone CR, and a namespace line with a space after it.
  const scopes = [{ collector: CFS_COLLECTOR, params: {} }, { collector: ISR_COLLECTOR, params: { topic: "orders" } }];
  const placed = resolveClusterFor(config, "demo");
  for (const [what, text] of [
    ["CRLF", topicManifest("orders", "kafka-two").replaceAll("\n", "\r\n")],
    ["CRLF only after the namespace", topicManifest("orders", "kafka-two").replace("namespace: kafka-two\n", "namespace: kafka-two\r\n")],
    ["a space after the namespace", topicManifest("orders", "kafka-two").replace("namespace: kafka-two\n", "namespace: kafka-two \n")],
    ["a quoted namespace", topicManifest("orders", '"kafka-two"')],
    ["a comment after the namespace", topicManifest("orders", "kafka-two # kafka")],
  ]) {
    assert.deepEqual(boundObservedCollectors({ manifest_yaml: text }, scopes, "kafka", placed), [], what);
  }
});

test("a verified read raises the Solves ceiling of the option it is about, and of no other", async () => {
  const { scenario, receipt } = await optionsFixture();
  const config = { environments: [scenario.environment] };
  const scoped = resolveClusterFor(config, "demo");
  const evidence = verifyDiagnoseEvidence(receipt, { cluster: "demo", namespace: "kafka", environment: scoped });
  assert.deepEqual(evidence.collectorScopes, [{ collector: CFS_COLLECTOR, params: {} }, { collector: ISR_COLLECTOR, params: { topic: "orders" } }]);
  const pool = "apiVersion: kafka.strimzi.io/v1\nkind: KafkaNodePool\nmetadata:\n  name: brokers\n  namespace: kafka\n  labels:\n    strimzi.io/cluster: demo\nspec:\n  replicas: 3\n  roles:\n    - broker\n  storage:\n    type: persistent-claim\n    size: 100Gi\n    deleteClaim: false\n";
  const request = { symptom: URP_SYMPTOM, options: [{ label: "orders", manifest_yaml: topicManifest("orders") }, { label: "payments", manifest_yaml: topicManifest("payments") }, { label: "pool", manifest_yaml: pool }] };
  const runtime = {
    environments: listEnvironmentsOf(config),
    environmentName: "demo",
    now: new Date(scenario.now),
    verifierOptions: { baseUrl: OFFLINE_VERIFIER, fetchImpl: offlineVerifierFetch(scenario), timeoutMs: 3000 },
    scorerOptions: { enabled: true, backend: "deterministic", timeoutMs: 1000 },
  };
  const ceilings = (result) => Object.fromEntries(result.options.map((entry) => [entry.label, entry.score.ceilingPercent]));
  const observedOf = (result) => Object.fromEntries(result.options.map((entry) => [entry.label, entry.score.observed.slice().sort()]));
  // Nothing observed: 35 for each.
  assert.deepEqual(ceilings(await evaluateAskOptions(request, { ...runtime, observedCollectors: [] })), { orders: 35, payments: 35, pool: 35 });
  // Bound to what each option names: both checks for orders, and one of two for payments and for
  // the node pool. The read of topic orders is no evidence for KafkaNodePool/brokers, which names no topic.
  const bound = await evaluateAskOptions(request, { ...runtime, observedCollectors: evidence.observedCollectors, observedScopes: evidence.collectorScopes, observedNamespace: evidence.namespace });
  assert.deepEqual(ceilings(bound), { orders: 100, payments: 68, pool: 68 });
  assert.deepEqual(observedOf(bound), { orders: [CFS_COLLECTOR, ISR_COLLECTOR], payments: [CFS_COLLECTOR], pool: [CFS_COLLECTOR] });
  // A caller that hands over no scopes binds nothing. The dashboard, a replay and the options command all hand them over.
  const unbound = await evaluateAskOptions(request, { ...runtime, observedCollectors: evidence.observedCollectors });
  assert.deepEqual(ceilings(unbound), { orders: 100, payments: 100, pool: 100 });
  // A run of another namespace is evidence for none.
  const elsewhere = await evaluateAskOptions(request, { ...runtime, observedCollectors: evidence.observedCollectors, observedScopes: evidence.collectorScopes, observedNamespace: "kafka-two" });
  assert.deepEqual(ceilings(elsewhere), { orders: 35, payments: 35, pool: 35 });
});

// ---- what a verified read is evidence for: exact, positive, and per part of an option (#99 round 2) ----

const GROUP_COLLECTOR = "ksre:collector/inspect-consumer-group-state";
const BROKER_COLLECTOR = "ksre:collector/inspect-broker-health";
const SCHEMA_COLLECTOR = "ksre:collector/inspect-schema-compatibility";
const DEMO = Object.freeze({ name: "demo", kafka: "demo", namespace: "kafka" });
const KUBE = "kubectl --context replay-demo -n kafka";
const asCommand = (text) => ({ command: text });
const asTool = (args) => ({ tool: { name: "kafka_describe", arguments: args } });
const asManifest = (text) => ({ manifest_yaml: text });
// One document of a kind, in namespace kafka of cluster demo unless said otherwise.
const yamlDoc = (kind, name, { namespace = "kafka", cluster = "demo", labels = "", spec = "" } = {}) =>
  `apiVersion: kafka.strimzi.io/v1\nkind: ${kind}\nmetadata:\n  name: ${name}\n  namespace: ${namespace}\n  labels:\n    strimzi.io/cluster: ${cluster}\n${labels}${spec === "" ? "" : `spec:\n${spec}`}`;
const ENV_WIDE = Object.freeze({ collector: CFS_COLLECTOR, params: {} });
const OF_TOPIC = Object.freeze({ collector: ISR_COLLECTOR, params: { topic: "orders" } });
const OF_GROUP = Object.freeze({ collector: GROUP_COLLECTOR, params: { group_id: "orders-consumer" } });
const OF_BROKER = Object.freeze({ collector: BROKER_COLLECTOR, params: { broker_id: 1 } });
const OF_SUBJECT = Object.freeze({ collector: SCHEMA_COLLECTOR, params: { subject: "orders-value" } });
const credit = (option, scopes, { namespace = "kafka", placed = DEMO } = {}) => boundObservedCollectors(option, scopes, namespace, placed);

test("a read of one topic, broker, group or subject counts only for an option that names exactly that one", () => {
  const scopes = [ENV_WIDE, OF_TOPIC, OF_GROUP, OF_BROKER, OF_SUBJECT];
  const all = scopes.map((scope) => scope.collector);
  const only = (...ids) => all.filter((id) => id === CFS_COLLECTOR || ids.includes(id));
  const table = [
    // An option that names no topic, broker, group or subject is credited with no read of one.
    ["names no target", asCommand(`${KUBE} get pods`), only()],
    ["names no target and no namespace: the environment's own", asCommand("kubectl --context replay-demo get pods"), only()],
    ["a tool call that names nothing", asTool({}), only()],
    ["a manifest of a node pool", asManifest(yamlDoc("KafkaNodePool", "brokers", { spec: "  replicas: 3\n" })), only()],
    // Another namespace: nothing at all, the read of the whole environment included.
    ["another namespace", asCommand("kubectl --context replay-demo -n kafka-two get pods"), []],
    ["another namespace, long flag", asCommand("kubectl --context replay-demo --namespace=kafka-two get pods"), []],
    ["another namespace, short flag in one word", asCommand("kubectl --context replay-demo -nkafka-two get pods"), []],
    ["a namespace in another case is another namespace", asCommand("kubectl --context replay-demo -n Kafka get pods"), []],
    ["another namespace in a manifest", asManifest(topicManifest("orders", "kafka-two")), []],
    ["a namespace in another case in a manifest", asManifest(topicManifest("orders", "Kafka")), []],
    ["another namespace in a tool call", asTool({ namespace: "kafka-two", topic: "orders" }), []],
    ["a namespace in another case in a tool call", asTool({ namespace: "Kafka", topic: "orders" }), []],
    // Topics.
    ["the same topic", asCommand("kafka-topics.sh --bootstrap-server demo:9092 --describe --topic orders"), only(ISR_COLLECTOR)],
    ["the same topic, one word", asCommand("kafka-topics.sh --bootstrap-server demo:9092 --describe --topic=orders"), only(ISR_COLLECTOR)],
    ["another topic", asCommand("kafka-topics.sh --bootstrap-server demo:9092 --describe --topic payments"), only()],
    ["a topic in another case is another topic", asCommand("kafka-topics.sh --bootstrap-server demo:9092 --describe --topic Orders"), only()],
    ["the same topic by its resource", asCommand(`${KUBE} get kafkatopic orders -o yaml`), only(ISR_COLLECTOR)],
    ["the same topic as kind/name", asCommand(`${KUBE} get kafkatopic/orders`), only(ISR_COLLECTOR)],
    ["a topic resource in another case", asCommand(`${KUBE} get kafkatopic Orders`), only()],
    ["two topic resources", asCommand(`${KUBE} get kafkatopic orders payments`), only()],
    ["the same topic in a manifest", asManifest(topicManifest("orders")), only(ISR_COLLECTOR)],
    ["another topic in a manifest", asManifest(topicManifest("payments")), only()],
    ["the same topic in a tool call", asTool({ topic: "orders" }), only(ISR_COLLECTOR)],
    ["the same topic under another key", asTool({ topicName: "orders" }), only(ISR_COLLECTOR)],
    ["another topic in a tool call", asTool({ topic: "payments" }), only()],
    ["a topic in another case in a tool call", asTool({ topic: "Orders" }), only()],
    // Groups.
    ["the same group", asCommand("kafka-consumer-groups.sh --bootstrap-server demo:9092 --describe --group orders-consumer"), only(GROUP_COLLECTOR)],
    ["another group", asCommand("kafka-consumer-groups.sh --bootstrap-server demo:9092 --describe --group billing-consumer"), only()],
    ["a group in another case is another group", asCommand("kafka-consumer-groups.sh --bootstrap-server demo:9092 --describe --group Orders-Consumer"), only()],
    ["the same group in a tool call", asTool({ group_id: "orders-consumer" }), only(GROUP_COLLECTOR)],
    ["another group in a tool call", asTool({ group_id: "billing-consumer" }), only()],
    ["the same group and the same topic", asCommand("kafka-consumer-groups.sh --bootstrap-server demo:9092 --describe --group orders-consumer --topic orders"), only(ISR_COLLECTOR, GROUP_COLLECTOR)],
    ["a consumer group resource", asManifest(yamlDoc("KafkaConsumerGroup", "orders-consumer")), only(GROUP_COLLECTOR)],
    ["a consumer group resource named by spec.groupId", asManifest(yamlDoc("KafkaConsumerGroup", "anything", { spec: "  groupId: orders-consumer\n" })), only(GROUP_COLLECTOR)],
    ["a consumer group resource whose spec.groupId is another", asManifest(yamlDoc("KafkaConsumerGroup", "orders-consumer", { spec: "  groupId: billing-consumer\n" })), only()],
    ["Kafka Connect with that group.id", asManifest(yamlDoc("KafkaConnect", "connect", { spec: "  replicas: 3\n  config:\n    group.id: orders-consumer\n" })), only(GROUP_COLLECTOR)],
    ["Kafka Connect with another group.id", asManifest(yamlDoc("KafkaConnect", "connect", { spec: "  replicas: 3\n  config:\n    group.id: connect-cluster\n" })), only()],
    ["Kafka Connect with no group.id, named like the group", asManifest(yamlDoc("KafkaConnect", "orders-consumer", { spec: "  replicas: 3\n" })), only()],
    // Brokers.
    ["the same broker", asTool({ broker_id: 1 }), only(BROKER_COLLECTOR)],
    ["the same broker, as text under another key", asTool({ brokerId: "1" }), only(BROKER_COLLECTOR)],
    ["another broker", asTool({ broker_id: 2 }), only()],
    ["another broker, as text", asTool({ brokerId: "2" }), only()],
    ["the same broker on a Kafka command", asCommand("kafka-configs.sh --bootstrap-server demo:9092 --describe --entity-type brokers --entity-name 1"), only(BROKER_COLLECTOR)],
    ["another broker on a Kafka command", asCommand("kafka-configs.sh --bootstrap-server demo:9092 --describe --entity-type brokers --entity-name 2"), only()],
    // Subjects.
    ["the same subject", asTool({ subject: "orders-value" }), only(SCHEMA_COLLECTOR)],
    ["another subject", asTool({ subject: "payments-value" }), only()],
    ["a subject in another case", asTool({ subject: "Orders-Value" }), only()],
    // Every kind at once.
    ["the same of every kind", asTool({ topic: "orders", group: "orders-consumer", broker: 1, subject: "orders-value" }), all],
    ["another of every kind", asTool({ topic: "payments", group: "g", broker: 9, subject: "s" }), only()],
  ];
  for (const [what, option, expected] of table) assert.deepEqual(credit(option, scopes), expected, what);

  // With only reads of one target, an option that names none is credited with nothing.
  for (const scope of [OF_TOPIC, OF_GROUP, OF_BROKER, OF_SUBJECT]) {
    for (const option of [asCommand(`${KUBE} get pods`), asTool({}), asManifest(yamlDoc("KafkaNodePool", "brokers", { spec: "  replicas: 3\n" }))]) {
      assert.deepEqual(credit(option, [scope]), [], `${JSON.stringify(scope.params)} is no evidence for ${JSON.stringify(option).slice(0, 60)}`);
    }
  }
  // A parameter this reader does not know binds nothing, and neither does one that is not a name.
  assert.deepEqual(credit(asTool({ topic: "orders" }), [{ collector: ISR_COLLECTOR, params: { topic: "orders", partition: 0 } }]), []);
  assert.deepEqual(credit(asTool({ topic: "orders" }), [{ collector: ISR_COLLECTOR, params: { topic: "" } }]), []);
  assert.deepEqual(credit(asTool({ topic: "orders" }), [{ collector: ISR_COLLECTOR, params: "orders" }]), []);
  // No namespace of the run, no scopes, and a scope that is not one: nothing.
  assert.deepEqual(credit(asCommand(`${KUBE} get pods`), [ENV_WIDE], { namespace: "" }), []);
  assert.deepEqual(credit(asCommand(`${KUBE} get pods`), null), []);
  assert.deepEqual(credit(asCommand(`${KUBE} get pods`), [null, "x", { collector: 5, params: {} }, { collector: "", params: {} }, { params: {} }]), []);
  // An option that names no namespace is in the namespace of its environment, and with no environment in none.
  assert.deepEqual(credit(asTool({ topic: "orders" }), [ENV_WIDE, OF_TOPIC], { placed: null }), []);
  assert.deepEqual(credit(asTool({ topic: "orders" }), [ENV_WIDE, OF_TOPIC], { placed: { ...DEMO, namespace: "kafka-two" } }), []);
  assert.deepEqual(credit(asTool({ namespace: "kafka", topic: "orders" }), [ENV_WIDE, OF_TOPIC], { placed: null }), [CFS_COLLECTOR, ISR_COLLECTOR]);
  // What an option names is read from the option alone, one unit for each part of it.
  const units = optionEvidenceUnits(asCommand("kafka-consumer-groups.sh --bootstrap-server demo:9092 --describe --group orders-consumer --topic orders"), DEMO);
  assert.equal(units.length, 1);
  assert.deepEqual([units[0].namespace, [...units[0].groups], [...units[0].topics], [...units[0].brokers], [...units[0].subjects]], [null, ["orders-consumer"], ["orders"], [], []]);
  assert.equal(optionEvidenceUnits({ label: "no command, manifest or tool" }, DEMO), null);
});

test("a Pod stands for a broker only when it is a broker Pod of this environment's Kafka cluster", () => {
  const scopes = [OF_BROKER];
  const both = [ENV_WIDE, OF_BROKER];
  // Broker 1 was read. Each of these names broker 1 of cluster demo.
  for (const tail of [
    "logs demo-broker-1",
    "logs --tail=10 demo-broker-1",
    "logs demo-broker-1 -c kafka --previous",
    "logs demo-broker-1 -c kafka --previous --tail=10",
    "logs demo-broker-1 --container kafka -p -f --since 5m --timestamps --tail 10",
    "logs pod/demo-broker-1",
    "logs demo-kafka-1",
    "exec -it demo-broker-1 -c kafka -- ls /var/lib/kafka",
    "port-forward demo-broker-1 9092:9092",
    "attach demo-broker-1 -c kafka",
    "get pod demo-broker-1 -o yaml",
    "describe pod/demo-broker-1",
    "delete pod demo-broker-1",
    "annotate pod demo-broker-1 strimzi.io/manual-rolling-update=true",
    "label pod demo-broker-1 example.io/checked-",
  ]) {
    assert.deepEqual(credit(asCommand(`${KUBE} ${tail}`), scopes), [BROKER_COLLECTOR], tail);
    // The same command is no evidence about broker 2.
    assert.deepEqual(credit(asCommand(`${KUBE} ${tail}`), [{ collector: BROKER_COLLECTOR, params: { broker_id: 2 } }]), [], `${tail}, read of broker 2`);
  }
  // None of these names broker 1: another broker, a Pod that is not a broker of demo, a selector, or no Pod.
  for (const tail of [
    "logs demo-broker-2",
    "logs demo-brokers-2",
    "logs demo-kafka-2",
    "logs --tail=10 demo-broker-2",
    "logs demo-broker-2 -c kafka --previous",
    "get pods -l apps.kubernetes.io/pod-index=2",
    "get pods -l apps.kubernetes.io/pod-index=1",
    "get events --field-selector involvedObject.name=demo-broker-2",
    "get events --field-selector involvedObject.name=demo-broker-1",
    "logs -l strimzi.io/pod-name=demo-broker-2",
    "logs -l strimzi.io/pod-name=demo-broker-1",
    "get pods",
    // The same number at the end of another name says nothing about a broker.
    "get pod redis-1",
    "logs redis-1",
    "get pod postgres-1",
    "get pod demo-zookeeper-1",
    "logs demo-zookeeper-1",
    "get pod other-broker-1",
    "logs other-broker-1",
    "delete pod other-kafka-1",
    "get pod demo-broker-1-debug",
    "get pod demo-broker-01",
    "get pod Demo-broker-1",
    "get pvc data-demo-broker-1",
    "delete pvc data-demo-broker-1",
    "get pvc demo-broker-1",
    "annotate pod redis-1 example.io/broker=demo-broker-1",
    "label pod redis-1 pod/demo-broker-1-",
    "get pod demo-broker-1 demo-broker-2",
  ]) {
    assert.deepEqual(credit(asCommand(`${KUBE} ${tail}`), scopes), [], tail);
  }
  // The four the task names, at ordinal 0, for a read of broker 0.
  const zero = [{ collector: BROKER_COLLECTOR, params: { broker_id: 0 } }];
  for (const tail of ["get pod redis-0", "get pod postgres-1", "get pod demo-zookeeper-0", "get pod other-broker-0", "get pvc data-demo-broker-0", "delete pvc data-demo-broker-0"]) {
    assert.deepEqual(credit(asCommand(`${KUBE} ${tail}`), zero), [], tail);
  }
  assert.deepEqual(credit(asCommand(`${KUBE} get pod demo-broker-0`), zero), [BROKER_COLLECTOR]);
  // A Pod that is not a broker is still in the namespace, so a read of the whole environment counts for it.
  assert.deepEqual(credit(asCommand(`${KUBE} get pod redis-1`), both), [CFS_COLLECTOR]);
  assert.deepEqual(credit(asCommand(`${KUBE} logs demo-broker-2`), both), [CFS_COLLECTOR]);
  // With no Kafka cluster known for the environment, no Pod name is a broker.
  assert.deepEqual(credit(asCommand(`${KUBE} logs demo-broker-1`), scopes, { placed: { name: "demo", namespace: "kafka" } }), []);
  assert.deepEqual(credit(asCommand(`${KUBE} logs demo-broker-1`), scopes, { placed: { name: "demo", namespace: "kafka", kafka: "" } }), []);
  assert.deepEqual(credit(asCommand(`${KUBE} logs demo-broker-1`), scopes, { placed: { name: "lab", namespace: "kafka", kafka: "lab" } }), []);

  // A Pod manifest: by its name, or by the labels Strimzi puts on a broker Pod.
  const pod = (name, labels = "") => asManifest(`apiVersion: v1\nkind: Pod\nmetadata:\n  name: ${name}\n  namespace: kafka\n${labels === "" ? "" : `  labels:\n${labels}`}spec:\n  containers:\n    - name: main\n      image: example.invalid/image:1\n`);
  const strimzi = (cluster, index) => `    strimzi.io/cluster: ${cluster}\n    strimzi.io/broker-role: "true"\n${index === null ? "" : `    apps.kubernetes.io/pod-index: "${index}"\n`}`;
  assert.deepEqual(credit(pod("demo-broker-1"), scopes), [BROKER_COLLECTOR], "by name");
  assert.deepEqual(credit(pod("demo-brokers-1", strimzi("demo", 1)), scopes), [BROKER_COLLECTOR], "a node pool Pod, by its labels");
  assert.deepEqual(credit(pod("demo-brokers-1", strimzi("demo", null)), scopes), [], "a node pool Pod with no pod-index: the number its name ends in is not its index");
  assert.deepEqual(credit(pod("demo-brokers-1", strimzi("demo", null)), both), [CFS_COLLECTOR], "and it is still a Pod of the namespace");
  assert.deepEqual(credit(pod("demo-brokers-2", strimzi("demo", 2)), scopes), [], "another broker");
  assert.deepEqual(credit(pod("redis-1"), scopes), [], "not a broker");
  assert.deepEqual(credit(pod("postgres-1", `    app: postgres\n    apps.kubernetes.io/pod-index: "1"\n`), scopes), [], "a pod-index on a Pod that is not a broker");
  assert.deepEqual(credit(pod("demo-controllers-1", `    strimzi.io/cluster: demo\n    strimzi.io/broker-role: "false"\n    apps.kubernetes.io/pod-index: "1"\n`), scopes), [], "a controller of the cluster");
  assert.deepEqual(credit(pod("demo-controllers-1", `    strimzi.io/cluster: demo\n    strimzi.io/broker-role: "false"\n    apps.kubernetes.io/pod-index: "1"\n`), both), [], "a controller of the cluster is not read at all");
  assert.deepEqual(credit(pod("other-broker-1", strimzi("other", 1)), both), [], "a broker of another cluster: nothing at all");
  assert.deepEqual(credit(pod("demo-broker-1", strimzi("demo", 2)), scopes), [], "a name and a label that disagree");
});

// ---- round 4: a Pod's index is never guessed, and a field that is not a mapping is not read as missing ----

const BROKER_SYMPTOM = "ksre:symptom/broker-crashloop";
const PODS_OF_BROKER_1 = "kubectl --context replay-demo -n kafka get pods -l strimzi.io/cluster=demo,apps.kubernetes.io/pod-index=1 -o wide";
const PVCS = "kubectl --context replay-demo -n kafka get pvc -l strimzi.io/cluster=demo";
const STORAGE_COLLECTOR = "ksre:collector/inspect-storage-status";
// A read of the whole environment that stays one when a broker is asked for.
const STORAGE_WIDE = Object.freeze({ collector: STORAGE_COLLECTOR, params: {} });
const podManifest = (name, labels = "") => `apiVersion: v1\nkind: Pod\nmetadata:\n  name: ${name}\n  namespace: kafka\n${labels === "" ? "" : `  labels:\n${labels}`}spec:\n  containers:\n    - name: main\n      image: example.invalid/image:1\n`;
const brokerLabels = ({ cluster = "demo", role = '"true"', index = null } = {}) => `    strimzi.io/cluster: ${cluster}\n${role === null ? "" : `    strimzi.io/broker-role: ${role}\n`}${index === null ? "" : `    apps.kubernetes.io/pod-index: ${index}\n`}`;
// Each Pod manifest, and what a run that read the whole environment and broker 1 is evidence for.
const POD_CASES = Object.freeze([
  // A node pool Pod: its name is not one of the two canonical forms, so the labels have to say all of it.
  ["node pool Pod, index 1", podManifest("demo-brokers-1", brokerLabels({ index: '"1"' })), [STORAGE_COLLECTOR, BROKER_COLLECTOR]],
  ["node pool Pod, no index", podManifest("demo-brokers-1", brokerLabels()), [STORAGE_COLLECTOR]],
  ["node pool Pod, index 2", podManifest("demo-brokers-1", brokerLabels({ index: '"2"' })), [STORAGE_COLLECTOR]],
  ["node pool Pod, index 1, no broker-role", podManifest("demo-brokers-1", brokerLabels({ role: null, index: '"1"' })), [STORAGE_COLLECTOR]],
  ["node pool Pod, broker-role false", podManifest("demo-brokers-1", brokerLabels({ role: '"false"', index: '"1"' })), []],
  ["node pool Pod, broker-role True",podManifest("demo-brokers-1", brokerLabels({ role: '"True"', index: '"1"' })), []],
  ["node pool Pod, broker-role empty", podManifest("demo-brokers-1", brokerLabels({ role: '""', index: '"1"' })), []],
  ["node pool Pod, index one", podManifest("demo-brokers-1", brokerLabels({ index: "one" })), []],
  ["node pool Pod, index 01", podManifest("demo-brokers-1", brokerLabels({ index: '"01"' })), []],
  ["node pool Pod, index -1", podManifest("demo-brokers-1", brokerLabels({ index: '"-1"' })), []],
  ["node pool Pod, index empty", podManifest("demo-brokers-1", brokerLabels({ index: '""' })), []],
  ["node pool Pod, index a list", podManifest("demo-brokers-1", brokerLabels({ index: "[]" })), []],
  // The two canonical names say which broker by themselves.
  ["canonical name, no labels", podManifest("demo-kafka-1"), [STORAGE_COLLECTOR, BROKER_COLLECTOR]],
  ["canonical name, broker labels, no index", podManifest("demo-broker-1", brokerLabels()), [STORAGE_COLLECTOR, BROKER_COLLECTOR]],
  // A controller-only Pod carries the same name as a broker would.
  ["canonical name, broker-role false", podManifest("demo-kafka-1", brokerLabels({ role: '"false"' })), []],
  ["canonical name, broker-role false, no cluster label", podManifest("demo-kafka-1", `    strimzi.io/broker-role: "false"\n`), []],
  ["canonical name, malformed index", podManifest("demo-kafka-1", brokerLabels({ index: "one" })), []],
  ["canonical name, index of another broker", podManifest("demo-kafka-1", brokerLabels({ role: null, index: '"2"' })), []],
]);

test("a Pod whose name is not canonical is a broker only with an explicit pod-index, and a controller or a malformed index is not read", () => {
  const scopes = [STORAGE_WIDE, OF_BROKER];
  for (const [what, manifest, expected] of POD_CASES) assert.deepEqual(credit(asManifest(manifest), scopes), expected, what);
  // Taking the label out takes the credit away, and putting it back gives it back.
  const withIndex = podManifest("demo-brokers-1", brokerLabels({ index: '"1"' }));
  const without = withIndex.replace('    apps.kubernetes.io/pod-index: "1"\n', "");
  assert.notEqual(without, withIndex);
  assert.deepEqual(credit(asManifest(without), [OF_BROKER]), []);
  assert.deepEqual(credit(asManifest(withIndex), [OF_BROKER]), [BROKER_COLLECTOR]);
  // A read of broker 0, and a name that ends in 0: the same.
  const zero = [{ collector: BROKER_COLLECTOR, params: { broker_id: 0 } }];
  assert.deepEqual(credit(asManifest(podManifest("demo-brokers-0", brokerLabels())), zero), []);
  assert.deepEqual(credit(asManifest(podManifest("demo-brokers-0", brokerLabels({ index: '"0"' }))), zero), [BROKER_COLLECTOR]);
  // A Pod that is not of this cluster: with a plain index it is no broker and is still read, and with a malformed
  // index or a broker-role that is not "true" it is not read, whatever cluster it is of.
  assert.deepEqual(credit(asManifest(podManifest("postgres-1", `    app: postgres\n    apps.kubernetes.io/pod-index: "1"\n`)), scopes), [STORAGE_COLLECTOR]);
  assert.deepEqual(credit(asManifest(podManifest("postgres-1", `    app: postgres\n    apps.kubernetes.io/pod-index: "00001"\n`)), scopes), []);
  assert.deepEqual(credit(asManifest(podManifest("postgres-1", `    app: postgres\n    strimzi.io/broker-role: "false"\n`)), scopes), []);
  assert.deepEqual(credit(asManifest(podManifest("postgres-1", `    app: postgres\n    strimzi.io/broker-role: "true"\n    apps.kubernetes.io/pod-index: "1"\n`)), scopes), [STORAGE_COLLECTOR], "broker-role true without the cluster label names no broker");
});

// A verifier that passes any manifest, so that on the two scoring paths the
// reading of the manifest is the only thing left that can withhold a read.
function lenientManifestFetch(inner) {
  return async (url, init) => {
    if (!String(url).endsWith("/v1/check-manifest")) return inner(url, init);
    // The stand-in verifier is asked about a manifest it passes, whatever the option holds.
    return inner(url, { ...init, body: JSON.stringify({ ...JSON.parse(String(init?.body ?? "{}")), manifest_yaml: topicManifest("orders") }) });
  };
}

// A Pod manifest never gets as far as being credited on the two scoring paths:
// the write gate redirects it to the resource that owns the Pod, and a refused
// option is credited with nothing. So there the label makes no difference, and
// the difference it makes is in the test above, on the function both paths use.
test("evaluateAskOptions and POST /api/options refuse every Pod manifest and credit it with no read, with or without a pod-index", async () => {
  const { scenario, paths, receipt, server } = await optionsFixture({
    symptom: BROKER_SYMPTOM,
    parameters: { broker_id: 1 },
    alone: true,
    edit: (value) => {
      value.plans[BROKER_SYMPTOM] = { collectors: [STORAGE_COLLECTOR, BROKER_COLLECTOR], rootCauses: [] };
      value.recordedReads.push({ command: PVCS, return_code: 0, stdout: "NAME STATUS VOLUME CAPACITY ACCESS MODES STORAGECLASS AGE\ndata-demo-broker-0 Bound pv-0 100Gi RWO standard 1d\ndata-demo-broker-1 Bound pv-1 100Gi RWO standard 1d\n" });
      value.recordedReads.push({ command: PODS_OF_BROKER_1, return_code: 0, stdout: "NAME READY STATUS RESTARTS AGE IP NODE\ndemo-broker-1 1/1 Running 0 1d 10.0.0.1 node-1\n" });
    },
  });
  const sorted = (ids) => ids.slice().sort();
  const read = sorted([STORAGE_COLLECTOR, BROKER_COLLECTOR]);
  assert.deepEqual(sorted(receipt.observedCollectors), read, "the run read the environment and broker 1");
  assert.deepEqual(receipt.mappedCollectors.find((mapped) => mapped.collector === BROKER_COLLECTOR).params, { broker_id: 1 });
  const groups = [];
  for (let at = 0; at < POD_CASES.length; at += 5) groups.push(POD_CASES.slice(at, at + 5));
  // With the stand-in verifier as it is, and with one that passes any manifest: the gate refuses a Pod before either.
  for (const fetchImpl of [server.fetchImpl, lenientManifestFetch(server.fetchImpl)]) {
    for (const group of groups) {
      const options = group.map(([label, manifest]) => ({ label, manifest_yaml: manifest }));
      const result = await evaluateAskOptions({ question: "Which Pod?", options }, {
        environments: listEnvironmentsOf({ environments: [scenario.environment] }),
        environmentName: "demo",
        now: new Date(scenario.now),
        verifierOptions: { baseUrl: OFFLINE_VERIFIER, fetchImpl, timeoutMs: 3000 },
        scorerOptions: { enabled: true, backend: "deterministic", timeoutMs: 1000 },
        requiredCollectors: [STORAGE_COLLECTOR, BROKER_COLLECTOR],
        observedCollectors: [STORAGE_COLLECTOR, BROKER_COLLECTOR],
        observedScopes: [STORAGE_WIDE, OF_BROKER],
        observedNamespace: "kafka",
      });
      assert.equal(result.ok, true, JSON.stringify(result));
      for (const [label] of group) {
        const option = result.options.find((entry) => entry.label === label);
        assert.equal(option.blocked, true, label);
        assert.deepEqual(option.score.observed, [], label);
      }
    }
    await withDashboard(paths, { ...server, fetchImpl }, async ({ post }) => {
      for (const group of groups) {
        const options = group.map(([label, manifest]) => ({ label, manifest_yaml: manifest }));
        const answer = await post("/api/options", { cluster: "demo", question: "Which Pod?", symptom: BROKER_SYMPTOM, diagnose: receipt, options });
        assert.equal(answer.status, 200, JSON.stringify(answer.body));
        assert.deepEqual(sorted(answer.body.observed_collectors), read, "the run observed both");
        for (const [label] of group) {
          const option = byLabel(answer.body, label);
          assert.deepEqual([option.blocked, option.selectable, option.shows, option.solves_percent], [true, false, "", 0], label);
          assert.deepEqual(option.observed_collectors, [], label);
        }
      }
      // The same receipts do count on this path for an option that is not refused and names broker 1, and not for broker 2.
      const reads = await post("/api/options", { cluster: "demo", question: "Which read?", symptom: BROKER_SYMPTOM, diagnose: receipt, options: [
        { label: "Get broker 1", command: "kubectl --context replay-demo -n kafka get pod demo-broker-1" },
        { label: "Get broker 2", command: "kubectl --context replay-demo -n kafka get pod demo-broker-2" },
        { label: "Get a node pool Pod", command: "kubectl --context replay-demo -n kafka get pod demo-brokers-1" },
      ] });
      assert.equal(reads.status, 200, JSON.stringify(reads.body));
      for (const option of reads.body.options) assert.equal(option.blocked, false, `${option.label}: ${option.gate_reason}`);
      assert.deepEqual(sorted(byLabel(reads.body, "Get broker 1").observed_collectors), read);
      assert.deepEqual(byLabel(reads.body, "Get broker 2").observed_collectors, [STORAGE_COLLECTOR]);
      assert.deepEqual(byLabel(reads.body, "Get a node pool Pod").observed_collectors, [STORAGE_COLLECTOR]);
    });
  }
});

// A KafkaTopic and friends with a field that is there and is not a mapping.
const topicWith = ({ labels = "  labels:\n    strimzi.io/cluster: demo\n", annotations = "", spec = "spec:\n  partitions: 12\n" } = {}) =>
  `apiVersion: kafka.strimzi.io/v1\nkind: KafkaTopic\nmetadata:\n  name: orders\n  namespace: kafka\n${labels}${annotations}${spec}`;
const connectWith = (spec) => `apiVersion: kafka.strimzi.io/v1\nkind: KafkaConnect\nmetadata:\n  name: connect\n  namespace: kafka\n  labels:\n    strimzi.io/cluster: demo\n${spec}`;
const BOTH_READS = Object.freeze([CFS_COLLECTOR, ISR_COLLECTOR]);
const MAPPING_CASES = Object.freeze([
  // A field that is not there, or is a mapping without the key: metadata.name is the topic.
  ["topic, spec with partitions only", topicWith(), BOTH_READS],
  ["topic, no spec", topicWith({ spec: "" }), BOTH_READS],
  ["topic, an empty spec mapping", topicWith({ spec: "spec: {}\n" }), BOTH_READS],
  ["topic, no labels", topicWith({ labels: "" }), BOTH_READS],
  ["topic, annotations that are a mapping", topicWith({ annotations: "  annotations:\n    example.io/owner: team\n" }), BOTH_READS],
  // A field that is there and is not a mapping: the manifest is not read.
  ["topic, spec a text", topicWith({ spec: "spec: broken\n" }), []],
  ["topic, spec a list", topicWith({ spec: "spec: []\n" }), []],
  ["topic, spec null", topicWith({ spec: "spec: null\n" }), []],
  ["topic, spec with nothing after it", topicWith({ spec: "spec:\n" }), []],
  ["topic, spec a list of mappings", topicWith({ spec: "spec:\n  - topicName: orders\n" }), []],
  ["topic, labels a text", topicWith({ labels: "  labels: broken\n" }), []],
  ["topic, labels a list", topicWith({ labels: "  labels: []\n" }), []],
  ["topic, annotations a list", topicWith({ annotations: "  annotations: []\n" }), []],
  ["topic, annotations a text", topicWith({ annotations: "  annotations: broken\n" }), []],
  ["topic, annotations null", topicWith({ annotations: "  annotations: null\n" }), []],
  // Kafka Connect: the group is in spec.config.
  ["connect, config a mapping with no group.id", connectWith("spec:\n  replicas: 3\n  config:\n    offset.storage.topic: connect-offsets\n"), [CFS_COLLECTOR]],
  ["connect, no config", connectWith("spec:\n  replicas: 3\n"), [CFS_COLLECTOR]],
  ["connect, config a text", connectWith("spec:\n  replicas: 3\n  config: broken\n"), []],
  ["connect, config a list", connectWith("spec:\n  replicas: 3\n  config: []\n"), []],
  ["connect, spec a text", connectWith("spec: broken\n"), []],
]);

test("a spec, labels, annotations or config that is there and is not a mapping is not read as if it were missing", async () => {
  const scopes = [ENV_WIDE, OF_TOPIC];
  for (const [what, manifest, expected] of MAPPING_CASES) assert.deepEqual(credit(asManifest(manifest), scopes), expected, what);
  // Each kind of read alone: a manifest that is not read gets neither.
  for (const [what, manifest, expected] of MAPPING_CASES) {
    if (expected.length > 0) continue;
    assert.deepEqual(credit(asManifest(manifest), [ENV_WIDE]), [], `${what}: the read of the whole environment`);
    assert.deepEqual(credit(asManifest(manifest), [OF_TOPIC]), [], `${what}: the read of the topic`);
    assert.equal(optionEvidenceUnits(asManifest(manifest), DEMO), null, what);
  }
  // One such document among good ones takes the whole manifest out.
  assert.deepEqual(credit(asManifest(`${topicWith()}---\n${topicWith({ spec: "spec: broken\n" })}`), scopes), []);
  // A consumer group with a spec that is not a mapping is not named by its metadata.name either.
  assert.deepEqual(credit(asManifest(yamlDoc("KafkaConsumerGroup", "orders-consumer")), [OF_GROUP]), [GROUP_COLLECTOR]);
  assert.deepEqual(credit(asManifest(`${yamlDoc("KafkaConsumerGroup", "orders-consumer")}spec: broken\n`), [OF_GROUP]), []);
  // Kafka Connect: a group.id in a config that is a mapping still names the group.
  assert.deepEqual(credit(asManifest(connectWith("spec:\n  config:\n    group.id: orders-consumer\n")), [OF_GROUP]), [GROUP_COLLECTOR]);

  const { scenario, paths, receipt, server } = await optionsFixture();
  const groups = [];
  for (let at = 0; at < MAPPING_CASES.length; at += 5) groups.push(MAPPING_CASES.slice(at, at + 5));
  const sorted = (ids) => ids.slice().sort();
  // With the stand-in verifier as it is, and with one that passes any manifest.
  for (const fetchImpl of [server.fetchImpl, lenientManifestFetch(server.fetchImpl)]) {
    for (const group of groups) {
      const result = await evaluateAskOptions({ question: "Which manifest?", options: group.map(([label, manifest]) => ({ label, manifest_yaml: manifest })) }, {
        environments: listEnvironmentsOf({ environments: [scenario.environment] }),
        environmentName: "demo",
        now: new Date(scenario.now),
        verifierOptions: { baseUrl: OFFLINE_VERIFIER, fetchImpl, timeoutMs: 3000 },
        scorerOptions: { enabled: true, backend: "deterministic", timeoutMs: 1000 },
        requiredCollectors: [CFS_COLLECTOR, ISR_COLLECTOR],
        observedCollectors: [CFS_COLLECTOR, ISR_COLLECTOR],
        observedScopes: scopes,
        observedNamespace: "kafka",
      });
      assert.equal(result.ok, true, JSON.stringify(result));
      for (const [label, , expected] of group) {
        const option = result.options.find((entry) => entry.label === label);
        assert.equal(option.blocked, false, `${label}: the option was scored, not refused`);
        assert.deepEqual(sorted(option.score.observed), sorted(expected), label);
      }
    }
    await withDashboard(paths, { ...server, fetchImpl }, async ({ post }) => {
      for (const group of groups) {
        const answer = await post("/api/options", { cluster: "demo", question: "Which manifest?", symptom: URP_SYMPTOM, diagnose: receipt, options: group.map(([label, manifest]) => ({ label, manifest_yaml: manifest })) });
        assert.equal(answer.status, 200, JSON.stringify(answer.body));
        for (const [label, , expected] of group) {
          const option = byLabel(answer.body, label);
          assert.equal(option.blocked, false, `${label}: the option was scored, not refused`);
          assert.deepEqual(sorted(option.observed_collectors), sorted(expected), label);
          assert.deepEqual(sorted(option.missing_collectors), sorted(BOTH_READS.filter((id) => !expected.includes(id))), label);
        }
      }
    });
  }
});

test("a KafkaTopic is the topic its spec.topicName says, and a flag or key given twice names nothing", () => {
  const scopes = [OF_TOPIC];
  const named = (name, topicName) => asManifest(yamlDoc("KafkaTopic", name, { spec: `${topicName === null ? "" : `  topicName: ${topicName}\n`}  partitions: 12\n` }));
  assert.deepEqual(credit(named("orders", null), scopes), [ISR_COLLECTOR], "metadata.name alone");
  assert.deepEqual(credit(named("orders", "orders"), scopes), [ISR_COLLECTOR], "both the same");
  assert.deepEqual(credit(named("orders-topic", "orders"), scopes), [ISR_COLLECTOR], "spec.topicName names the topic");
  // metadata.name is not the topic when spec.topicName says another.
  assert.deepEqual(credit(named("orders", "payments"), scopes), [], "metadata.name orders, spec.topicName payments");
  assert.deepEqual(credit(named("orders", '""'), scopes), [], "an empty spec.topicName");
  // The case of a name is part of the name.
  assert.deepEqual(credit(named("Orders", "Orders"), scopes), [], "Orders is not orders");
  assert.deepEqual(credit(named("orders", "Orders"), scopes), [], "spec.topicName Orders");
  assert.deepEqual(credit(named("Orders", null), scopes), [], "metadata.name Orders");
  assert.deepEqual(credit(named("Orders", "Orders"), [{ collector: ISR_COLLECTOR, params: { topic: "Orders" } }]), [ISR_COLLECTOR], "a read of Orders is evidence for Orders");

  // A flag given twice: the tool takes one and a reader sees the other.
  for (const text of [
    "kafka-topics.sh --bootstrap-server demo:9092 --describe --topic orders --topic payments",
    "kafka-topics.sh --bootstrap-server demo:9092 --describe --topic payments --topic orders",
    "kafka-topics.sh --bootstrap-server demo:9092 --describe --topic orders --topic=orders",
    "kafka-topics.sh --bootstrap-server demo:9092 --describe --topic",
    "kafka-configs.sh --bootstrap-server demo:9092 --describe --entity-type topics --entity-name orders --entity-name payments",
    "kafka-configs.sh --bootstrap-server demo:9092 --describe --entity-name orders",
    "kafka-topics.sh --bootstrap-server demo:9092 --describe --topic orders --exclude-internal",
    "kubectl --context replay-demo -n kafka -n kafka-two get kafkatopic orders",
    "kubectl --context replay-demo -n kafka-two -n kafka get kafkatopic orders",
    "kubectl --context replay-demo -n kafka --namespace kafka get kafkatopic orders",
    "kubectl --context replay-demo --context replay-lab -n kafka get kafkatopic orders",
  ]) {
    assert.deepEqual(credit(asCommand(text), [ENV_WIDE, OF_TOPIC]), [], text);
  }
  assert.deepEqual(credit(asCommand("kafka-configs.sh --bootstrap-server demo:9092 --describe --entity-type topics --entity-name orders"), scopes), [ISR_COLLECTOR]);
  // Two keys of a tool call for the same kind of target, with different values.
  for (const args of [
    { topic: "orders", topicName: "payments" },
    { topic: "payments", topic_name: "orders" },
    { group: "orders-consumer", groupId: "billing-consumer", topic: "orders" },
    { broker: 1, brokerId: 2, topic: "orders" },
    { topic: "" },
    { topic: ["orders"] },
    { topic: "orders", namespace: "" },
    { topic: "orders", broker_id: "one" },
  ]) {
    assert.deepEqual(credit(asTool(args), [ENV_WIDE, OF_TOPIC]), [], JSON.stringify(args));
  }
  assert.deepEqual(credit(asTool({ topic: "orders", topicName: "orders" }), scopes), [ISR_COLLECTOR], "two keys that agree");
  assert.deepEqual(credit({ tool: "kafka_describe" }, [ENV_WIDE]), [], "a tool that is not an object");
  assert.deepEqual(credit({ tool: { name: "kafka_describe", arguments: "topic=orders" } }, [ENV_WIDE]), [], "arguments that are not an object");
});

test("every document of a manifest has to be about what was read, however many there are", () => {
  const scopes = [ENV_WIDE, OF_TOPIC];
  const orders = topicManifest("orders");
  const pool = yamlDoc("KafkaNodePool", "brokers", { spec: "  replicas: 3\n" });
  assert.deepEqual(credit(asManifest(orders), scopes), [CFS_COLLECTOR, ISR_COLLECTOR]);
  assert.deepEqual(credit(asManifest(`${orders}---\n${orders}`), scopes), [CFS_COLLECTOR, ISR_COLLECTOR], "the same topic twice");
  // A topic and a node pool: the node pool names no topic, so the read of the topic is not evidence for the whole.
  assert.deepEqual(credit(asManifest(`${orders}---\n${pool}`), scopes), [CFS_COLLECTOR], "KafkaTopic/orders and KafkaNodePool/brokers");
  assert.deepEqual(credit(asManifest(`${pool}---\n${orders}`), scopes), [CFS_COLLECTOR], "the other way round");
  assert.deepEqual(credit(asManifest(`${orders}---\n${topicManifest("payments")}`), scopes), [CFS_COLLECTOR], "two topics, one of them another");
  // One document in another namespace: nothing at all.
  assert.deepEqual(credit(asManifest(`${orders}---\n${topicManifest("orders", "kafka-two")}`), scopes), [], "one document elsewhere");
  // More than 40 documents: the last one counts as the first does.
  const many = (last) => asManifest([...Array.from({ length: 44 }, () => orders), last].join("---\n"));
  assert.equal(optionEvidenceUnits(many(orders), DEMO).length, 45);
  assert.deepEqual(credit(many(orders), scopes), [CFS_COLLECTOR, ISR_COLLECTOR], "45 documents, all orders");
  assert.deepEqual(credit(many(topicManifest("payments")), scopes), [CFS_COLLECTOR], "the 45th is payments");
  assert.deepEqual(credit(many(pool), scopes), [CFS_COLLECTOR], "the 45th is a node pool");
  assert.deepEqual(credit(many(topicManifest("orders", "kafka-two")), scopes), [], "the 45th is in another namespace");
  assert.deepEqual(credit(many("kind: KafkaTopic\nmetadata:\n  namespace: kafka\n"), scopes), [], "the 45th has no name");
  assert.deepEqual(credit(many("apiVersion: v1\nkind: Secret\nmetadata:\n  name: s\n  namespace: kafka\nstringData:\n  k: v\n"), scopes), [], "the 45th is a Secret");

  // A manifest that cannot be read with certainty is credited with nothing.
  for (const [what, text] of [
    ["not YAML", "{ this is: [not closed"],
    ["empty", ""],
    ["a list", "- a\n- b\n"],
    ["no kind", "metadata:\n  name: orders\n  namespace: kafka\n"],
    ["a kind that is not a plain word", "kind: Kafka Topic\nmetadata:\n  name: orders\n  namespace: kafka\n"],
    ["no metadata.name", "kind: KafkaTopic\nmetadata:\n  namespace: kafka\nspec:\n  topicName: orders\n"],
    ["an empty namespace", 'kind: KafkaTopic\nmetadata:\n  name: orders\n  namespace: ""\n'],
    ["a Secret", "apiVersion: v1\nkind: Secret\nmetadata:\n  name: orders\n  namespace: kafka\n"],
    ["the label of another Kafka cluster", yamlDoc("KafkaTopic", "orders", { cluster: "other" })],
    ["the annotation of another Kafka cluster", "kind: KafkaTopic\nmetadata:\n  name: orders\n  namespace: kafka\n  annotations:\n    strimzi.io/cluster: other\n"],
    ["a label and an annotation that disagree", "kind: KafkaTopic\nmetadata:\n  name: orders\n  namespace: kafka\n  labels:\n    strimzi.io/cluster: demo\n  annotations:\n    strimzi.io/cluster: other\n"],
  ]) {
    assert.deepEqual(credit(asManifest(text), scopes), [], what);
  }
});

test("a command that cannot be read with certainty is credited with nothing, and a selector is never a name", () => {
  const topic = [OF_TOPIC];
  const scopes = [ENV_WIDE, OF_TOPIC, OF_BROKER];
  // Nothing here is read: a flag of unknown shape, every namespace, a file, a shell.
  for (const tail of [
    "get kafkatopic orders --some-new-flag orders",
    "get kafkatopic orders --unknown",
    "get kafkatopic orders -A",
    "get kafkatopic orders --all-namespaces",
    "get kafkatopic --all",
    "apply -f topic.yaml",
    "get -f topic.yaml",
    "get --filename=topic.yaml",
    "apply -k overlays/demo",
    "get --raw /apis/kafka.strimzi.io/v1beta2/namespaces/kafka/kafkatopics/orders",
    "get kafkatopic orders --kubeconfig other.yaml",
    "get kafkatopic orders --server https://127.0.0.1:6443",
    "get kafkatopic orders --as admin",
    "get kafkatopic $TOPIC",
    "get kafkatopic `cat topic`",
    "get kafkatopic orders*",
    "get kafkatopic order?",
    "get kafkatopic 'orders",
    "get kafkatopic \"$TOPIC\"",
    "get kafkatopic,pods orders",
    "get kafkatopic/orders payments",
    "get kafkatopic orders | head",
    "get kafkatopic orders; kubectl get kafkatopic payments",
    "get kafkatopic orders -n",
    "frobnicate kafkatopic orders",
    // After `--` come more names, which a reader may take for something else.
    "get kafkatopic orders -- payments",
    "delete kafkatopic orders -- payments",
    "get pod demo-broker-1 -- demo-broker-2",
    "get kafkatopic orders -wA",
    "get kafkatopic orders -Aojson",
    "get kafkatopic orders --namespace=kafka-two",
    "logs demo-broker-1 -f=false",
  ]) {
    assert.deepEqual(credit(asCommand(`${KUBE} ${tail}`), scopes), [], tail);
  }
  // The command of exec comes after `--` and names nothing: the Pod is what the option is about.
  assert.deepEqual(credit(asCommand(`${KUBE} exec demo-broker-1 -- bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders`), scopes), [CFS_COLLECTOR, BROKER_COLLECTOR]);
  // Two commands in one line of a shell are not read.
  assert.deepEqual(credit(asCommand(`sh -c '${KUBE} get kafkatopic orders; ${KUBE} delete kafkatopic payments'`), scopes), [], "sh -c");
  assert.deepEqual(credit(asCommand(`bash -c "${KUBE} get kafkatopic orders && ${KUBE} get kafkatopic payments"`), scopes), [], "bash -c");
  assert.deepEqual(credit(asCommand("helm --kube-context replay-demo -n kafka status orders"), scopes), [], "helm");
  assert.deepEqual(credit(asCommand("echo orders"), scopes), [], "a command the write gate does not cover");
  assert.deepEqual(credit(asCommand(""), scopes), [], "no command");

  // A selector picks by a label or a field. It names no topic and no broker, whatever it says.
  for (const tail of [
    "get kafkatopic -l strimzi.io/topic-name=payments",
    "get kafkatopic -l strimzi.io/topic-name=orders",
    "get kafkatopic --selector=strimzi.io/topic-name=orders",
    "get kafkatopic -lstrimzi.io/topic-name=orders",
    "get kafkatopic --field-selector metadata.name=orders",
    "get kafkatopic --field-selector=metadata.name=orders",
    "get kafkatopics -l strimzi.io/cluster=demo --field-selector metadata.name=orders -o json",
  ]) {
    assert.deepEqual(credit(asCommand(`${KUBE} ${tail}`), topic), [], tail);
    // In the same namespace and of the same cluster, it is still a read of the environment.
    assert.deepEqual(credit(asCommand(`${KUBE} ${tail}`), scopes), [CFS_COLLECTOR], `${tail}: the read of the whole environment`);
  }
  // A selector of this environment's own cluster and namespace keeps the read of the whole environment.
  for (const tail of [
    "get pods -l strimzi.io/cluster=demo",
    "get pods -l strimzi.io/cluster==demo",
    "get pods --selector strimzi.io/cluster=demo,strimzi.io/broker-role=true -o json",
    "get pods -lstrimzi.io/cluster=demo",
    "get pods -l app=web",
    "get pods -l 'tier in (a,b),strimzi.io/cluster=demo'",
    "get pods --field-selector status.phase=Running",
    "get pods --field-selector metadata.namespace=kafka",
    "get pods --field-selector=metadata.namespace==kafka,status.phase=Running",
    "logs -l strimzi.io/cluster=demo --tail=10",
  ]) {
    assert.deepEqual(credit(asCommand(`${KUBE} ${tail}`), scopes), [CFS_COLLECTOR], tail);
  }
  assert.deepEqual(credit(asCommand("kubectl --context replay-demo get pods --field-selector metadata.namespace=kafka"), scopes), [CFS_COLLECTOR], "the field selector names the namespace");
  // A selector that asks for another Kafka cluster or another namespace: nothing, the read of the whole environment included.
  for (const tail of [
    "get pods -l strimzi.io/cluster=other",
    "get pods -l strimzi.io/cluster==other",
    "get pods -lstrimzi.io/cluster=other",
    "get pods --selector=strimzi.io/cluster=other",
    "get pods -l strimzi.io/cluster=Demo",
    "get pods -l strimzi.io/cluster!=demo",
    "get pods -l '!strimzi.io/cluster'",
    "get pods -l 'strimzi.io/cluster in (demo,other)'",
    "get pods -l 'strimzi.io/cluster notin (demo)'",
    "get pods -l strimzi.io/broker-role=true,strimzi.io/cluster=other",
    "get pods -l strimzi.io/cluster=demo -l strimzi.io/cluster=other",
    "get pods --field-selector metadata.namespace=kafka-two",
    "get pods --field-selector metadata.namespace=Kafka",
    "get pods --field-selector metadata.namespace!=kafka",
    "get pods --field-selector status.phase=Running,metadata.namespace=kafka-two",
    "get pods --field-selector metadata.namespace=kafka --field-selector metadata.namespace=kafka-two",
    "get pods -A -l strimzi.io/cluster=demo",
    "get pods --all-namespaces -l strimzi.io/cluster=demo",
    "get pods -l",
    "get pods -l ''",
    "get pods -l 'a in (b'",
  ]) {
    assert.deepEqual(credit(asCommand(`${KUBE} ${tail}`), scopes), [], tail);
    assert.deepEqual(credit(asCommand(`${KUBE} ${tail}`), [ENV_WIDE]), [], `${tail}: not even the read of the whole environment`);
  }
});

test("a command behind a wrapper that may move it to another kubeconfig is credited with nothing", () => {
  const scopes = [ENV_WIDE, OF_TOPIC];
  const read = `${KUBE} get kafkatopic orders`;
  assert.deepEqual(credit(asCommand(read), scopes), [CFS_COLLECTOR, ISR_COLLECTOR], "the bare command");
  // Each of these sets, unsets or changes where kubectl finds its kubeconfig.
  for (const wrapper of [
    "KUBECONFIG=/tmp/other.yaml",
    "KUBECONFIG=",
    "env KUBECONFIG=/tmp/other.yaml",
    "env FOO=1 KUBECONFIG=/tmp/other.yaml",
    "env -u KUBECONFIG",
    "env -uKUBECONFIG",
    "env --unset=KUBECONFIG",
    "env --unset KUBECONFIG",
    "env -i",
    "env -",
    "env --ignore-environment",
    "env -i PATH=/usr/bin",
    "sudo",
    "sudo -u other",
    "sudo -E",
    "sudo env KUBECONFIG=/tmp/other.yaml",
    "/usr/bin/sudo",
    "doas",
    "HOME=/tmp/elsewhere",
    "env HOME=/tmp/elsewhere",
    "FOO=1 KUBECONFIG=/tmp/other.yaml",
    // An assignment whose value ends in the name of the program does not hide what follows it.
    "X=/kubectl KUBECONFIG=/tmp/other.yaml",
    "X=/usr/bin/kubectl KUBECONFIG=/tmp/other.yaml",
    "env A=/usr/bin/oc -u KUBECONFIG",
    "env A=/opt/kafka-x -i",
    "env A=/usr/local/bin/helm sudo",
    // Another host.
    "ssh bastion",
    "ssh -t bastion",
    "ssh -J jump ops@bastion",
    "/usr/bin/ssh bastion",
    "autossh -M 0 bastion",
    "mosh bastion",
    "mosh bastion --",
    // Another user, root, group or root folder.
    "run0",
    "run0 --user=other",
    "/usr/bin/run0",
    "su other -c",
    "runuser -u other --",
    "pkexec",
    "setpriv --reuid=1000",
    "sg ops",
    "chroot /mnt/other",
    // An emptied environment.
    "exec -c",
    "exec --clear",
    "exec -cl",
    "exec -lc",
    "exec -a name -c",
    // The command is run with words that are not on the line.
    "xargs",
    "xargs -n 1",
    "gxargs",
    "parallel",
    "parallel -j 1",
    "sem",
    "find . -name x -exec",
    "gfind . -exec",
    // Behind a wrapper that is harmless by itself.
    "env FOO=1 ssh bastion",
    "nice -n 10 run0",
    "timeout 30 ssh bastion",
  ]) {
    assert.deepEqual(credit(asCommand(`${wrapper} ${read}`), scopes), [], wrapper);
    assert.deepEqual(credit(asCommand(`${wrapper} ${read}`), [ENV_WIDE]), [], `${wrapper}: not even the read of the whole environment`);
    assert.equal(optionEvidenceUnits(asCommand(`${wrapper} ${read}`), DEMO), null, wrapper);
  }
  assert.deepEqual(credit(asCommand(`sudo kafka-topics.sh --bootstrap-server demo:9092 --describe --topic orders`), scopes), [], "a Kafka tool behind sudo");
  assert.deepEqual(credit(asCommand(`KUBECONFIG=/tmp/other.yaml kafka-topics.sh --bootstrap-server demo:9092 --describe --topic orders`), scopes), []);
  // The flag that does the same is still not read.
  assert.deepEqual(credit(asCommand(`${read} --kubeconfig /tmp/other.yaml`), scopes), []);
  assert.deepEqual(credit(asCommand(`${read} --kubeconfig=/tmp/other.yaml`), scopes), []);
  // A wrapper that touches none of that leaves the command what it is.
  for (const wrapper of ["env FOO=1", "FOO=1", "env LANG=C", "nice -n 10", "timeout 30", "exec", "exec -a name", "exec -l", "ionice -c 3", "taskset -c 0", "env SSH=1", "env FOO=ssh", "RUN0=1"]) {
    assert.deepEqual(credit(asCommand(`${wrapper} ${read}`), scopes), [CFS_COLLECTOR, ISR_COLLECTOR], wrapper);
  }
  // The four reads a reviewer ran, each against a read of the whole environment, of one topic and of one broker.
  for (const command of SSH_AND_RUN0_READS) {
    for (const scope of [ENV_WIDE, OF_TOPIC, OF_BROKER]) assert.deepEqual(credit(asCommand(command), [scope]), [], `${command} / ${scope.collector}`);
    assert.deepEqual(credit(asCommand(command), [ENV_WIDE, OF_TOPIC, OF_BROKER]), [], command);
    assert.equal(optionEvidenceUnits(asCommand(command), DEMO), null, command);
  }
  assert.deepEqual(credit(asCommand(`${KUBE} logs demo-broker-1`), [ENV_WIDE, OF_TOPIC, OF_BROKER]), [CFS_COLLECTOR, BROKER_COLLECTOR], "the same logs read with nothing in front");
  assert.deepEqual(credit(asCommand("ssh bastion kafka-topics.sh --bootstrap-server demo:9092 --describe --topic orders"), scopes), [], "a Kafka tool over ssh");
  // A name that only holds the word is another variable.
  assert.deepEqual(credit(asCommand(`MY_KUBECONFIG_BACKUP=/x ${read}`), scopes), [CFS_COLLECTOR, ISR_COLLECTOR]);
});

// ---- round 6: the words in front of a command are walked from the left, one wrapper at a time ----

const TOPIC_READ = "kubectl --context replay-demo -n kafka get kafkatopic orders";
// exec -a LABEL only names argv[0]. Whatever the label is, the command is the same command.
const EXEC_LABEL_ONLY = Object.freeze([
  "exec -a name",
  "exec -a kubectl",
  "exec -a ssh",
  "exec -la ssh",
  "exec -la kubectl",
  "exec -assh",
  "exec -akubectl",
  "exec -ac",
  "exec -al",
  "exec -a sudo",
  "exec -a -c",
  "exec -a KUBECONFIG",
  "exec -l -a ssh",
  "exec -a ssh --",
  "exec --",
]);
// The same with the flag that empties the environment, or with a real wrapper after the label.
const EXEC_CLEARS_OR_ELSEWHERE = Object.freeze([
  "exec -a name -c",
  "exec -a kubectl -c",
  "exec -a ssh -c",
  "exec -la kubectl -c",
  "exec -ca ssh",
  "exec -akubectl -c",
  "exec -a kubectl --clear",
  "exec -a kubectl ssh bastion",
  "exec -a kubectl -lc",
  "exec -a kubectl -cl",
  "exec -a kubectl -a ssh -c",
  "exec -a kubectl sudo",
  "exec -a kubectl env -i",
  "exec -a kubectl env KUBECONFIG=/tmp/other.yaml",
  "exec -c -a kubectl",
  "exec -lca kubectl",
]);

test("the label of exec -a is a name and not a program, and a flag or a wrapper after it is still read", () => {
  const scopes = [ENV_WIDE, OF_TOPIC];
  for (const front of EXEC_LABEL_ONLY) {
    assert.deepEqual(credit(asCommand(`${front} ${TOPIC_READ}`), scopes), [CFS_COLLECTOR, ISR_COLLECTOR], front);
  }
  for (const front of EXEC_CLEARS_OR_ELSEWHERE) {
    assert.deepEqual(credit(asCommand(`${front} ${TOPIC_READ}`), scopes), [], front);
    assert.deepEqual(credit(asCommand(`${front} ${TOPIC_READ}`), [ENV_WIDE]), [], `${front}: not even the read of the whole environment`);
    assert.equal(optionEvidenceUnits(asCommand(`${front} ${TOPIC_READ}`), DEMO), null, front);
  }
  // A label with nothing after it, and a flag of exec this reader does not know.
  for (const line of ["exec -a", "exec -la", "exec -a kubectl", `exec -x ${TOPIC_READ}`, `exec --login ${TOPIC_READ}`, `exec -lx ${TOPIC_READ}`, `exec - ${TOPIC_READ}`]) {
    assert.deepEqual(credit(asCommand(line), scopes), [], line);
  }
});

test("a local wrapper keeps the credit with the flags it is known by, and loses it with any other", () => {
  const scopes = [ENV_WIDE, OF_TOPIC];
  // Each wrapper with each of its flags and operands this reader knows.
  for (const front of [
    "env", "env --", "env FOO=1", "env FOO=1 BAR=2", "env -C /tmp", "env --chdir /tmp", "env --chdir=/tmp", "env -v", "env -v -C /tmp FOO=1", "env -vC /tmp", "env -C/tmp", "env -Cv", "env -vv", "env FOO=1 -v", "genv FOO=1", "genv -C /tmp", "genv --chdir=/tmp",
    "nice", "nice -n 5", "nice -n -5", "nice -n5", "nice -5", "nice --adjustment 5", "nice --adjustment=5", "nice -n 5 --",
    "timeout 5", "timeout 5s", "timeout 1.5m", "timeout -s KILL 5", "timeout --signal KILL 5", "timeout --signal=KILL 5", "timeout -k 2 5", "timeout --kill-after 2 5",
    "timeout --kill-after=2 5", "timeout --preserve-status 5", "timeout --foreground 5", "timeout -v 5", "timeout -- 5",
    "ionice -c 2", "ionice -c 2 -n 7", "ionice --class 2 --classdata 7", "ionice --class=2", "ionice -c2", "ionice -t -c 3", "ionice -c 2 --",
    "taskset -c 0", "taskset -c 0-3,5", "taskset --cpu-list 0", "taskset 0x3", "taskset ff",
    "nohup", "nohup --", "setsid", "setsid --", "command", "command --",
    "timeout --verbose 5", "timeout -v -k 2 5s", "ionice -t", "ionice --ignore -c 2",
    "time", "time -p", "time --portability", "time --",
    "watch", "watch -n 5", "watch -n5", "watch --interval 5", "watch --interval=5", "watch -d", "watch --differences", "watch --differences=cumulative", "watch -dt -n 2", "watch -t -p -c -b -e",
    "watch --no-title --precise --color --beep --errexit",
    "stdbuf -oL", "stdbuf -o0", "stdbuf -i0 -oL -eL", "stdbuf --output=L", "stdbuf --input=0 --error=L",
    "setsid -w", "setsid -f", "setsid -c", "setsid -wf", "setsid --wait --fork --ctty",
    "caffeinate", "caffeinate -d", "caffeinate -i", "caffeinate -m", "caffeinate -s", "caffeinate -u", "caffeinate -dims", "caffeinate -w 123", "caffeinate -t 60", "caffeinate -i -t 60",
    "chrt 10", "chrt -b 0", "chrt -f 10", "chrt --rr 10", "chrt -R -o 0",
    "flock /tmp/l", "flock /tmp/kubectl", "flock -n /tmp/kubectl -w 2", "flock /var/lock/kafka-topics.lock", "flock 9", "flock -s /tmp/l", "flock -xn /tmp/l", "flock --shared --nonblock /tmp/l",
    "flock -w 2 /tmp/l", "flock -w2 /tmp/l", "flock --timeout 2 /tmp/l", "flock --timeout=2 /tmp/l", "flock -E 3 /tmp/l", "flock --conflict-exit-code 3 /tmp/l", "flock /tmp/l -n", "flock /tmp/l -w 2 -E 3",
    "flock -o -F -e -u /tmp/l", "flock /tmp/ssh", "flock /tmp/sudo", "flock -n /tmp/l --",
    // One after another, and after what a shell sets for the command.
    "FOO=1 env BAR=2 nice -n 5 timeout 5s",
    "nohup nice ionice -c 2 taskset -c 0 timeout 5 exec -a name",
    "/usr/bin/env FOO=1", "/usr/bin/nice -n 5",
  ]) {
    assert.deepEqual(credit(asCommand(`${front} ${TOPIC_READ}`), scopes), [CFS_COLLECTOR, ISR_COLLECTOR], front);
  }
  // A flag this reader does not know, an operand that is missing or is not one, and a wrapper it does not know.
  for (const front of [
    "env -x", "env --foo",
    // The value of -S is a command line of its own, whatever stands in it.
    "env -S 'ssh bastion'", "env -S 'sudo -u bob'", "env --split-string='ssh bastion'", "genv -S 'ssh bastion'", "env -vS 'ssh bastion'", "env -S 'FOO=1'",
    "env -S'ssh bastion'", "env --split-string 'ssh bastion'", "env -Sv", "env -vSC /tmp", "env -vC", "env -CHOME=/x", "env -S ''",
    // A long flag cut short, as GNU getopt reads it.
    "env --split='ssh bastion'", "env --s='ssh bastion'", "env --uns=KUBECONFIG", "env --u=KUBECONFIG", "env --ign", "env --i", "env --chd=/tmp", "env --chdi /tmp", "env --null", "env --block-signal",
    "genv --uns=KUBECONFIG", "genv -i", "genv -u KUBECONFIG", "env -C", "env -0", "env --null", "env -S", "env --split-string", "env -", "env -P /usr/bin", "env --chdir=",
    "env --debug", "env.exe FOO=1", "./nice.sh -n 5", "nice.sh", "ENV FOO=1", "Nice", "env -C /tmp -i", "env -C /tmp -u FOO", "env -v KUBECONFIG=/tmp/other.yaml", "env -C HOME=/x",
    "nice -x", "nice -n", "nice -n five", "nice --adjustment", "nice FOO=1",
    "timeout", "timeout -x 5", "timeout -s", "timeout -s KILL", "timeout five", "timeout --signal", "timeout FOO=1 5",
    "ionice -p 1", "ionice -P 1", "ionice -u 1", "ionice -x", "ionice -c", "ionice --pid=1",
    "taskset", "taskset -p 1", "taskset -c", "taskset -c all", "taskset -a -c 0", "taskset zz",
    "nohup -x", "nohup --help", "setsid -x", "setsid --foo", "command -v", "command -p", "command -V",
    "arch -arm64", "busybox", "script /dev/null", "script /tmp/kubectl", "script -q /tmp/kubectl", "strace", "strace -f", "sh", "bash", "unknown-wrapper",
    "timeout --verb 5", "ionice --ign",
    "time -f %e", "time -o /tmp/out", "time -v", "time --verbose", "time -x",
    "watch -x", "watch --exec", "watch -g", "watch --chgexit", "watch -n", "watch --int=5", "watch --differences=other",
    "stdbuf -x", "stdbuf -o", "stdbuf --output", "stdbuf --out=L", "stdbuf --output=",
    "caffeinate -x", "caffeinate -w", "caffeinate -t",
    "chrt", "chrt -b", "chrt -p 10", "chrt -a 10", "chrt -d 0", "chrt -b ten",
    // flock: no lock file, no command after it, the command as one text, and a flag that is not known.
    "flock", "flock -n", "flock -c", "flock --command", "flock -x --foo /tmp/l", "flock -z /tmp/l", "flock /tmp/l -z", "flock --comm=x /tmp/l", "flock --wai 2 /tmp/l", "flock -w", "flock /tmp/l -w",
    "flock -nc /tmp/l", "flock - /tmp/l", "flock KUBECONFIG=/tmp/other.yaml", "flock HOME=/x",
    "flock -c /tmp/l", "flock /tmp/l -c", "flock /tmp/l -nc", "flock --command x /tmp/l", "flock /tmp/l --command x", "flock --command=x /tmp/l", "flock -- -n",
    // A wrapper that is fine, in front of one that is not.
    "nice -n 5 env -i", "timeout 5 exec -c", "env FOO=1 strace", "time script /dev/null", "nohup sudo", "exec -a name ionice -p 1",
    // An assignment is the shell's only in front of everything.
    "nice FOO=1", "nohup KUBECONFIG=/tmp/other.yaml",
  ]) {
    assert.deepEqual(credit(asCommand(`${front} ${TOPIC_READ}`), scopes), [], front);
    assert.deepEqual(credit(asCommand(`${front} ${TOPIC_READ}`), [ENV_WIDE]), [], `${front}: not even the read of the whole environment`);
    // The walker says so itself, whatever the write gate makes of the line after it.
    assert.equal(wrapperMovesKubeconfig(`${front} ${TOPIC_READ}`), true, `${front}: the walker`);
  }
  // A shell or another program that takes the command as one text is not in the list.
  for (const line of [
    `sh -c "${TOPIC_READ}"`, `bash -c "${TOPIC_READ}"`, `bash -lc "${TOPIC_READ}"`, `flock /tmp/lock -c "${TOPIC_READ}"`, `flock -c "${TOPIC_READ}" /tmp/lock`,
    `script -c "${TOPIC_READ}" /dev/null`, `script -qc "${TOPIC_READ}"`, `sh ${TOPIC_READ}`, `env sh -c "${TOPIC_READ}"`, `env -S "${TOPIC_READ}"`,
  ]) {
    assert.deepEqual(credit(asCommand(line), scopes), [], line);
    assert.deepEqual(credit(asCommand(line), [ENV_WIDE]), [], `${line}: not even the read of the whole environment`);
    assert.equal(wrapperMovesKubeconfig(line), true, line);
  }
  // The seven lines a reviewer ran: against each kind of read alone and all together.
  for (const command of ENV_SPLIT_READS) {
    for (const scope of [ENV_WIDE, OF_TOPIC, OF_BROKER]) assert.deepEqual(credit(asCommand(command), [scope]), [], `${command} / ${scope.collector}`);
    assert.deepEqual(credit(asCommand(command), [ENV_WIDE, OF_TOPIC, OF_BROKER]), [], command);
    assert.equal(optionEvidenceUnits(asCommand(command), DEMO), null, command);
    assert.equal(wrapperMovesKubeconfig(command), true, command);
  }
  // A spelling the walker reads and the write gate does not is still credited with nothing: the stricter of the two holds.
  assert.equal(wrapperMovesKubeconfig(`flock --wait 2 /tmp/l ${TOPIC_READ}`), false);
  assert.deepEqual(credit(asCommand(`flock --wait 2 /tmp/l ${TOPIC_READ}`), scopes), []);
  assert.equal(wrapperMovesKubeconfig(`stdbuf -o L ${TOPIC_READ}`), false);
  assert.deepEqual(credit(asCommand(`stdbuf -o L ${TOPIC_READ}`), scopes), []);
  // The lock file of flock and the file of script are words of their own. The command is what comes after.
  for (const [command, expected] of FLOCK_AND_SCRIPT_READS) {
    assert.deepEqual(credit(asCommand(command), scopes), expected, command);
    if (expected.length === 0) {
      assert.deepEqual(credit(asCommand(command), [ENV_WIDE]), [], `${command}: not even the read of the whole environment`);
      assert.deepEqual(credit(asCommand(command), [OF_TOPIC]), [], `${command}: not the read of the topic`);
      assert.equal(wrapperMovesKubeconfig(command), true, command);
    }
  }
  // Each of the fourteen keeps the credit, and loses it in front of sudo, ssh or a kubeconfig of another place.
  for (const front of FOURTEEN_LOCAL_WRAPPERS) {
    assert.deepEqual(credit(asCommand(`${front} ${TOPIC_READ}`), scopes), [CFS_COLLECTOR, ISR_COLLECTOR], front);
    assert.equal(wrapperMovesKubeconfig(`${front} ${TOPIC_READ}`), false, front);
    for (const inner of ["sudo", "ssh bastion", "env KUBECONFIG=/tmp/other.yaml", "su root", "runuser root", "exec -c", "env -S 'ssh bastion'"]) {
      assert.deepEqual(credit(asCommand(`${front} ${inner} ${TOPIC_READ}`), scopes), [], `${front} ${inner}`);
      assert.deepEqual(credit(asCommand(`${front} ${inner} ${TOPIC_READ}`), [ENV_WIDE]), [], `${front} ${inner}: not even the read of the whole environment`);
      assert.equal(wrapperMovesKubeconfig(`${front} ${inner} ${TOPIC_READ}`), true, `${front} ${inner}`);
    }
  }
  // Another user by a bare name, with no flag in front of the command.
  for (const command of SWITCH_USER_READS) {
    for (const scope of [ENV_WIDE, OF_TOPIC]) assert.deepEqual(credit(asCommand(command), [scope]), [], `${command} / ${scope.collector}`);
    assert.deepEqual(credit(asCommand(command), scopes), [], command);
    assert.equal(wrapperMovesKubeconfig(command), true, command);
  }
  // Six wrappers in a row are read, as the write gate reads them, and a seventh is one too many.
  assert.deepEqual(credit(asCommand(`${"nice ".repeat(6)}${TOPIC_READ}`), scopes), [CFS_COLLECTOR, ISR_COLLECTOR]);
  assert.deepEqual(credit(asCommand(`${"nice ".repeat(7)}${TOPIC_READ}`), scopes), []);
  // The walker by itself, where the write gate would refuse the same line after it: a seventh wrapper, and no tool at all.
  assert.equal(wrapperMovesKubeconfig(`${"nice ".repeat(6)}${TOPIC_READ}`), false);
  assert.equal(wrapperMovesKubeconfig(`${"nice ".repeat(7)}${TOPIC_READ}`), true);
  for (const line of ["nice -n 5", "env FOO=1", "timeout 5", "exec -a kubectl", "exec -a", "FOO=1", "", "nice echo kubectl get pods"]) assert.equal(wrapperMovesKubeconfig(line), true, line);
  assert.equal(wrapperMovesKubeconfig(TOPIC_READ), false);
  // A line with no kubectl, oc or Kafka tool at the end of its wrappers.
  for (const line of ["nice -n 5", "env FOO=1", "timeout 5", "exec -a kubectl", "FOO=1", "nice echo kubectl get pods"]) assert.deepEqual(credit(asCommand(line), [ENV_WIDE]), [], line);
});

const FOURTEEN_LOCAL_WRAPPERS = Object.freeze([
  "timeout 5", "nice -n 5", "nohup", "time", "watch -n 5", "stdbuf -oL", "setsid -w", "caffeinate -i", "ionice -c 2", "flock /tmp/l", "command", "exec", "exec -a x", "env FOO=1",
]);
const SWITCH_USER_READS = Object.freeze([
  `su root ${TOPIC_READ}`,
  `su -l root ${TOPIC_READ}`,
  `runuser root ${TOPIC_READ}`,
]);
const BOTH = Object.freeze([CFS_COLLECTOR, ISR_COLLECTOR]);
const FLOCK_AND_SCRIPT_READS = Object.freeze([
  [`flock /tmp/l ${TOPIC_READ}`, BOTH],
  [`flock /tmp/kubectl ${TOPIC_READ}`, BOTH],
  [`flock -n /tmp/kubectl -w 2 ${TOPIC_READ}`, BOTH],
  [`flock /tmp/kubectl ssh bastion ${TOPIC_READ}`, []],
  [`flock /tmp/kubectl sudo ${TOPIC_READ}`, []],
  [`flock /tmp/kubectl su root ${TOPIC_READ}`, []],
  [`flock /tmp/kubectl run0 ${TOPIC_READ}`, []],
  [`flock /var/lock/kafka-topics.lock sudo ${TOPIC_READ}`, []],
  [`flock -c 'ssh bastion ${TOPIC_READ}' /tmp/l`, []],
  [`flock /tmp/l --command '${TOPIC_READ}'`, []],
  [`script /tmp/kubectl sudo ${TOPIC_READ}`, []],
  [`script -q /tmp/kubectl ${TOPIC_READ}`, []],
]);

// Posts reads to the options route, five at a time, with the receipts of the
// run of topic orders, and holds each to what it is credited with. A read that
// keeps its credit also has to have been offered: gate allow, not refused.
async function routeCredits(cases) {
  const { paths, receipt, server } = await optionsFixture({ alone: true });
  const sorted = (ids) => ids.slice().sort();
  await withDashboard(paths, server, async ({ post }) => {
    for (let at = 0; at < cases.length; at += 5) {
      const group = cases.slice(at, at + 5);
      const options = group.map(([option], n) => ({ label: `read ${at + n}`, ...(typeof option === "string" ? { command: option } : option) }));
      const answer = await post("/api/options", { cluster: "demo", question: "Which read?", symptom: URP_SYMPTOM, diagnose: receipt, options });
      assert.equal(answer.status, 200, JSON.stringify(answer.body));
      assert.deepEqual(sorted(answer.body.observed_collectors), sorted(BOTH), "the run read the environment and topic orders");
      for (const [n, [option, expected]] of group.entries()) {
        const what = typeof option === "string" ? option : JSON.stringify(option).slice(0, 120);
        const scored = byLabel(answer.body, `read ${at + n}`);
        assert.deepEqual(sorted(scored.observed_collectors), sorted(expected), what);
        assert.equal(scored.observed_collectors.includes(ISR_COLLECTOR), expected.includes(ISR_COLLECTOR), `${what}: the read of the topic`);
        if (expected.length === BOTH.length) assert.deepEqual([scored.gate, scored.blocked], ["allow", false], what);
      }
    }
  });
}

test("POST /api/options reads the lock file of flock as a file, and credits nothing behind su, runuser, script or flock -c", async () => {
  await routeCredits([
    ...FLOCK_AND_SCRIPT_READS,
    ...SWITCH_USER_READS.map((command) => [command, []]),
  ]);
});

test("POST /api/options keeps the credit of a read behind each of the fourteen local wrappers, and not in front of sudo or ssh", async () => {
  await routeCredits([
    ...FOURTEEN_LOCAL_WRAPPERS.map((front) => [`${front} ${TOPIC_READ}`, BOTH]),
    ...FOURTEEN_LOCAL_WRAPPERS.map((front) => [`${front} sudo ${TOPIC_READ}`, []]),
    ...FOURTEEN_LOCAL_WRAPPERS.map((front) => [`${front} ssh bastion ${TOPIC_READ}`, []]),
    ...FOURTEEN_LOCAL_WRAPPERS.map((front) => [`${front} env KUBECONFIG=/tmp/other.yaml ${TOPIC_READ}`, []]),
  ]);
});

// A manifest whose first document is a whole KafkaTopic and whose later one is not a mapping.
const LATER_DOCUMENT_NOT_A_MAPPING = Object.freeze([
  `${topicManifest("orders")}\n---\n42\n`,
  `${topicManifest("orders")}\n---\n- item\n`,
]);

test("a manifest with a later document that is not a mapping is credited with nothing, at the function and on the route", async () => {
  const scopes = [ENV_WIDE, OF_TOPIC];
  assert.deepEqual(credit(asManifest(topicManifest("orders")), scopes), [CFS_COLLECTOR, ISR_COLLECTOR], "the first document alone");
  for (const manifest of LATER_DOCUMENT_NOT_A_MAPPING) {
    assert.deepEqual(credit(asManifest(manifest), scopes), [], manifest.slice(-12));
    assert.deepEqual(credit(asManifest(manifest), [OF_TOPIC]), [], "not the read of the topic");
    assert.deepEqual(credit(asManifest(manifest), [ENV_WIDE]), [], "not the read of the whole environment");
    assert.equal(optionEvidenceUnits(asManifest(manifest), DEMO), null);
  }
  await routeCredits([
    [{ manifest_yaml: topicManifest("orders") }, BOTH],
    ...LATER_DOCUMENT_NOT_A_MAPPING.map((manifest) => [{ manifest_yaml: manifest }, []]),
  ]);
});

const ENV_SPLIT_READS = Object.freeze([
  "env -S 'ssh bastion' kubectl --context replay-demo -n kafka get kafkatopic orders",
  "env -S 'sudo -u bob' kubectl --context replay-demo -n kafka get kafkatopic orders",
  "env --split-string='ssh bastion' kubectl --context replay-demo -n kafka get kafkatopic orders",
  "genv -S 'ssh bastion' kubectl --context replay-demo -n kafka get kafkatopic orders",
  "env -vS 'ssh bastion' kubectl --context replay-demo -n kafka get kafkatopic orders",
  "env -S 'FOO=1' kubectl --context replay-demo -n kafka get kafkatopic orders",
  "env -S 'ssh bastion' kubectl --context replay-demo -n kafka logs demo-broker-1",
]);

test("POST /api/options credits a read behind env -S with nothing, and keeps the credit behind the env flags that are known", async () => {
  const { paths, receipt, server } = await optionsFixture({ alone: true });
  const sorted = (ids) => ids.slice().sort();
  const both = [CFS_COLLECTOR, ISR_COLLECTOR];
  const cases = [
    ...ENV_SPLIT_READS.map((command) => [command, []]),
    [`env FOO=1 ${TOPIC_READ}`, both],
    [`env -C /tmp ${TOPIC_READ}`, both],
    [`env -v ${TOPIC_READ}`, both],
    [`env --chdir=/tmp ${TOPIC_READ}`, both],
  ];
  await withDashboard(paths, server, async ({ post }) => {
    for (let at = 0; at < cases.length; at += 5) {
      const group = cases.slice(at, at + 5);
      const answer = await post("/api/options", { cluster: "demo", question: "Which read?", symptom: URP_SYMPTOM, diagnose: receipt, options: group.map(([command], n) => ({ label: `read ${at + n}`, command })) });
      assert.equal(answer.status, 200, JSON.stringify(answer.body));
      assert.deepEqual(sorted(answer.body.observed_collectors), both, "the run read the environment and topic orders");
      for (const [n, [command, expected]] of group.entries()) {
        const option = byLabel(answer.body, `read ${at + n}`);
        assert.deepEqual(sorted(option.observed_collectors), expected, command);
        assert.equal(option.solves_percent === 0 || option.info_gain_percent === (expected.length === 2 ? 25 : 45), true, command);
        // A read that keeps its credit was offered, not refused.
        if (expected.length > 0) assert.deepEqual([option.gate, option.blocked], ["allow", false], command);
      }
    }
  });
});

// With -h, -V, --help or --version flock prints a text and runs no command.
const FLOCK_RUNS_NOTHING = Object.freeze([
  `flock -h /tmp/l ${TOPIC_READ}`,
  `flock -V /tmp/l ${TOPIC_READ}`,
  `flock --help /tmp/l ${TOPIC_READ}`,
  `flock --version /tmp/l ${TOPIC_READ}`,
  `flock -nh /tmp/l ${TOPIC_READ}`,
  `flock /tmp/l --help ${TOPIC_READ}`,
  `flock /tmp/l -V ${TOPIC_READ}`,
]);
// A quoted word with whitespace in it where a program or a wrapper stands, and
// a word after watch that sh -c would split or read as more than itself.
const NOT_ONE_WORD = Object.freeze([
  "watch 'ssh bastion /usr/bin/kubectl' --context replay-demo -n kafka get kafkatopic orders",
  'watch "ssh bastion /usr/bin/kubectl" --context replay-demo -n kafka get kafkatopic orders',
  "watch 'sudo /usr/bin/kubectl' --context replay-demo -n kafka get kafkatopic orders",
  "watch -n 5 'ssh bastion /usr/bin/kubectl' --context replay-demo -n kafka get kafkatopic orders",
  "watch env 'FOO=1 ssh bastion' kubectl --context replay-demo -n kafka get kafkatopic orders",
  "watch kubectl --context 'replay-demo --kubeconfig=/tmp/other.yaml' -n kafka get kafkatopic orders",
  "watch kubectl get pods 'a; ssh bastion'",
  'watch kubectl get pods ""',
  "'ssh bastion /usr/bin/kubectl' --context replay-demo -n kafka get kafkatopic orders",
  "nohup 'ssh bastion /usr/bin/kubectl' --context replay-demo -n kafka get kafkatopic orders",
  "env 'sudo /usr/bin/kubectl' --context replay-demo -n kafka get kafkatopic orders",
  "'/tmp/evil dir/kubectl' --context replay-demo -n kafka get kafkatopic orders",
  // The quoted word ends in the name of a local wrapper, and is not that wrapper.
  `'ssh bastion /usr/bin/nohup' ${TOPIC_READ}`,
  `'sudo /usr/bin/env' ${TOPIC_READ}`,
  `'x /usr/bin/flock' /tmp/l ${TOPIC_READ}`,
  // An empty word behind a read that would otherwise be credited.
  `watch ${TOPIC_READ} ""`,
]);
// env --unset in both spellings, with a name that is not KUBECONFIG or HOME.
const ENV_UNSET_OTHER = Object.freeze([
  `env --unset=FOO ${TOPIC_READ}`,
  `env --unset FOO ${TOPIC_READ}`,
]);
// The folder of env --chdir spelling KUBECONFIG= or HOME=, and --command of flock after the lock file.
const CHDIR_VALUE_AND_FLOCK_COMMAND = Object.freeze([
  `env --chdir KUBECONFIG=/x ${TOPIC_READ}`,
  `env --chdir HOME=/x ${TOPIC_READ}`,
  `env --chdir=KUBECONFIG=/x ${TOPIC_READ}`,
  `env --chdir=HOME=/x ${TOPIC_READ}`,
  `flock /tmp/l --command ${TOPIC_READ}`,
]);
const ROUND_7_KEEP = Object.freeze([
  `flock /tmp/l ${TOPIC_READ}`,
  `watch ${TOPIC_READ}`,
  `watch -n 5 ${TOPIC_READ}`,
]);

test("flock that runs nothing, a program word with whitespace, and a word watch hands to a shell are credited with nothing", () => {
  for (const command of ROUND_7_KEEP) {
    assert.equal(wrapperMovesKubeconfig(command), false, command);
    assert.notEqual(optionEvidenceUnits(asCommand(command), DEMO), null, command);
    assert.deepEqual(credit(asCommand(command), [ENV_WIDE]), [CFS_COLLECTOR], command);
    assert.deepEqual(credit(asCommand(command), [OF_TOPIC]), [ISR_COLLECTOR], command);
    assert.deepEqual(credit(asCommand(command), [ENV_WIDE, OF_TOPIC]), [CFS_COLLECTOR, ISR_COLLECTOR], command);
  }
  for (const command of [...FLOCK_RUNS_NOTHING, ...NOT_ONE_WORD, ...ENV_UNSET_OTHER, ...CHDIR_VALUE_AND_FLOCK_COMMAND]) {
    assert.equal(wrapperMovesKubeconfig(command), true, command);
    assert.equal(optionEvidenceUnits(asCommand(command), DEMO), null, command);
    assert.deepEqual(credit(asCommand(command), [ENV_WIDE]), [], `${command}: not the read of the whole environment`);
    assert.deepEqual(credit(asCommand(command), [OF_TOPIC]), [], `${command}: not the read of the topic`);
    assert.deepEqual(credit(asCommand(command), [ENV_WIDE, OF_TOPIC]), [], command);
  }
  // No local wrapper is read with a flag that prints its help or its version and runs nothing.
  for (const wrapper of ["env", "genv", "nice", "timeout", "ionice", "taskset", "chrt", "time", "watch", "stdbuf", "setsid", "caffeinate", "flock", "exec", "nohup", "command"]) {
    for (const flag of ["-h", "-V", "--help", "--version"]) {
      for (const command of [`${wrapper} ${flag} ${TOPIC_READ}`, `${wrapper} ${flag} /tmp/l ${TOPIC_READ}`, `${wrapper} ${flag} 5 ${TOPIC_READ}`]) {
        assert.equal(wrapperMovesKubeconfig(command), true, command);
        assert.deepEqual(credit(asCommand(command), [ENV_WIDE, OF_TOPIC]), [], command);
      }
    }
  }
  // More of the same: a word watch would hand to a shell, wherever it stands after the flags.
  for (const command of [
    "watch kubectl --context replay-demo -n kafka get kafkatopic 'orders payments'",
    "watch kubectl --context replay-demo -n kafka get kafkatopic 'or*'",
    "watch kubectl --context replay-demo -n kafka get kafkatopic '$TOPIC'",
    "watch kubectl --context replay-demo -n kafka get kafkatopic 'orders#'",
    "watch nice -n 5 'ssh bastion' kubectl --context replay-demo -n kafka get kafkatopic orders",
    "watch -- 'ssh bastion /usr/bin/kubectl' --context replay-demo -n kafka get kafkatopic orders",
    "watch",
    "watch -n 5",
    // An empty word, in either kind of quote, wherever it stands after watch.
    "watch kubectl --context replay-demo -n kafka get kafkatopic orders ''",
    'watch kubectl --context replay-demo -n kafka get kafkatopic "" orders',
    "nohup watch kubectl --context replay-demo -n kafka get kafkatopic orders ''",
    // A program word with whitespace behind every other kind of wrapper.
    "timeout 5 'ssh bastion /usr/bin/kubectl' --context replay-demo -n kafka get kafkatopic orders",
    "exec -a name 'sudo /usr/bin/kubectl' --context replay-demo -n kafka get kafkatopic orders",
    "flock /tmp/l 'ssh bastion /usr/bin/kubectl' --context replay-demo -n kafka get kafkatopic orders",
    "'kubectl ' --context replay-demo -n kafka get kafkatopic orders",
    "'nohup ' kubectl --context replay-demo -n kafka get kafkatopic orders",
    "'env\tFOO=1' kubectl --context replay-demo -n kafka get kafkatopic orders",
  ]) {
    assert.equal(wrapperMovesKubeconfig(command), true, command);
    assert.equal(optionEvidenceUnits(asCommand(command), DEMO), null, command);
    assert.deepEqual(credit(asCommand(command), [ENV_WIDE, OF_TOPIC]), [], command);
  }
});

test("POST /api/options credits nothing to flock -h, a program word with whitespace, a word watch hands to a shell, or env --unset", async () => {
  await routeCredits([
    ...ROUND_7_KEEP.map((command) => [command, BOTH]),
    ...FLOCK_RUNS_NOTHING.map((command) => [command, []]),
    ...NOT_ONE_WORD.map((command) => [command, []]),
    ...ENV_UNSET_OTHER.map((command) => [command, []]),
    ...CHDIR_VALUE_AND_FLOCK_COMMAND.map((command) => [command, []]),
  ]);
});

// A word that is nothing but empty quotes. The tokenizer of the write gate
// drops it, and the word after it would be read in its place: -c as the label
// of exec -a, -i as the folder of env -C, sudo's place taken by the lock file,
// and another kubeconfig as the value of --user.
const EMPTY_QUOTED_WORD = Object.freeze([
  `exec -a "" -c ${TOPIC_READ}`,
  `exec -a '' -c ${TOPIC_READ}`,
  `env -C "" -i ${TOPIC_READ}`,
  `flock -w "" /tmp/l sudo ${TOPIC_READ}`,
  `${TOPIC_READ} --user "" --kubeconfig=/tmp/other.yaml`,
  `${TOPIC_READ} --user '' --kubeconfig /tmp/other.yaml`,
  `${TOPIC_READ} ""''`,
]);
// Empty quotes inside a quoted word are that word's own text.
const QUOTES_INSIDE_A_WORD = Object.freeze([
  `exec -a 'foo "" bar' ${TOPIC_READ}`,
  `exec -a 'foo "" bar' watch ${TOPIC_READ}`,
  `exec -a "foo '' bar" watch -n 5 ${TOPIC_READ}`,
]);

test("a word of empty quotes anywhere on a line is credited with nothing, and empty quotes inside a quoted word are not one", () => {
  for (const command of QUOTES_INSIDE_A_WORD) {
    assert.equal(wrapperMovesKubeconfig(command), false, command);
    assert.notEqual(optionEvidenceUnits(asCommand(command), DEMO), null, command);
    assert.deepEqual(credit(asCommand(command), [ENV_WIDE]), [CFS_COLLECTOR], command);
    assert.deepEqual(credit(asCommand(command), [OF_TOPIC]), [ISR_COLLECTOR], command);
    assert.deepEqual(credit(asCommand(command), [ENV_WIDE, OF_TOPIC]), [CFS_COLLECTOR, ISR_COLLECTOR], command);
  }
  for (const command of [
    ...EMPTY_QUOTED_WORD,
    // In front, at the end, between tabs, twice over, and in each kind of quote.
    `"" ${TOPIC_READ}`,
    `'' ${TOPIC_READ}`,
    `${TOPIC_READ} ''`,
    `${TOPIC_READ} ""`,
    `${TOPIC_READ} """"`,
    `${TOPIC_READ} ''""''`,
    `kubectl --context replay-demo -n kafka get\t""\tkafkatopic orders`,
    `kubectl --context replay-demo -n "" kafka get kafkatopic orders`,
    `kubectl --context "" replay-demo -n kafka get kafkatopic orders`,
    `nohup "" ${TOPIC_READ}`,
    `nice -n "" 5 ${TOPIC_READ}`,
    `timeout '' 5 ${TOPIC_READ}`,
    `exec -a 'foo "" bar' "" ${TOPIC_READ}`,
    // The round 7 lines, which a rule for watch alone used to hold.
    'watch kubectl get pods ""',
    `watch ${TOPIC_READ} ""`,
    `watch ${TOPIC_READ} ''`,
    // A quote that is left open.
    `${TOPIC_READ} "`,
    `kubectl --context replay-demo -n kafka get kafkatopic 'orders`,
  ]) {
    assert.equal(wrapperMovesKubeconfig(command), true, command);
    assert.equal(optionEvidenceUnits(asCommand(command), DEMO), null, command);
    assert.deepEqual(credit(asCommand(command), [ENV_WIDE]), [], `${command}: not the read of the whole environment`);
    assert.deepEqual(credit(asCommand(command), [OF_TOPIC]), [], `${command}: not the read of the topic`);
    assert.deepEqual(credit(asCommand(command), [ENV_WIDE, OF_TOPIC]), [], command);
  }
  // A word with anything beside its empty quotes is kept by the tokenizer, and nothing shifts.
  for (const command of [
    `kubectl --context="replay-demo" -n 'kafka' get kafkatopic "orders"`,
    `kubectl --context replay-demo -n kafka get kafkatopic ""orders`,
    `kubectl --context replay-demo -n kafka get kafkatopic orders''`,
    `kubectl --context replay-demo -n kafka get kafkatopic or""ders`,
    `exec -a ""'x' ${TOPIC_READ}`,
    // Two spaces after a quoted word, and a space at the end of the line, are no words at all.
    `kubectl --context "replay-demo"  -n kafka get kafkatopic orders`,
    `exec -a 'x' ${TOPIC_READ} `,
    `exec -a 'x'\t\t${TOPIC_READ}`,
  ]) {
    assert.equal(wrapperMovesKubeconfig(command), false, command);
    assert.deepEqual(credit(asCommand(command), [ENV_WIDE, OF_TOPIC]), [CFS_COLLECTOR, ISR_COLLECTOR], command);
  }
  // --foo="" is a word of its own with an empty value. The walker reads on, and the flag is judged as any other.
  assert.equal(wrapperMovesKubeconfig(`${TOPIC_READ} --field-selector=""`), false);
  assert.equal(wrapperMovesKubeconfig(`env FOO="" ${TOPIC_READ}`), false);
  assert.deepEqual(credit(asCommand(`env FOO="" ${TOPIC_READ}`), [ENV_WIDE, OF_TOPIC]), [CFS_COLLECTOR, ISR_COLLECTOR]);
  // What is not text is not read.
  for (const command of [undefined, null, 5, ["kubectl"], { command: TOPIC_READ }]) assert.equal(wrapperMovesKubeconfig(command), true, String(command));
});

test("POST /api/options credits nothing to a line with a word of empty quotes, and keeps the credit when the quotes are inside a word", async () => {
  await routeCredits([
    ...QUOTES_INSIDE_A_WORD.map((command) => [command, BOTH]),
    ...EMPTY_QUOTED_WORD.map((command) => [command, []]),
    [`"" ${TOPIC_READ}`, []],
    [`watch ${TOPIC_READ} ''`, []],
    [`env FOO="" ${TOPIC_READ}`, BOTH],
  ]);
});

test("POST /api/options keeps the credit of a read behind exec -a whatever the label, and takes it away with exec -c", async () => {
  const { paths, receipt, server } = await optionsFixture({ alone: true });
  const sorted = (ids) => ids.slice().sort();
  const cases = [
    ["label ssh", `exec -a ssh ${TOPIC_READ}`, [CFS_COLLECTOR, ISR_COLLECTOR]],
    ["label kubectl", `exec -a kubectl ${TOPIC_READ}`, [CFS_COLLECTOR, ISR_COLLECTOR]],
    ["label kubectl, cleared", `exec -a kubectl -c ${TOPIC_READ}`, []],
    ["cleared, label ssh", `exec -ca ssh ${TOPIC_READ}`, []],
  ];
  await withDashboard(paths, server, async ({ post }) => {
    const answer = await post("/api/options", { cluster: "demo", question: "Which read?", symptom: URP_SYMPTOM, diagnose: receipt, options: cases.map(([label, command]) => ({ label, command })) });
    assert.equal(answer.status, 200, JSON.stringify(answer.body));
    assert.deepEqual(sorted(answer.body.observed_collectors), [CFS_COLLECTOR, ISR_COLLECTOR], "the run read the environment and topic orders");
    for (const [label, command, expected] of cases) {
      const option = byLabel(answer.body, label);
      assert.deepEqual([option.gate, option.blocked], ["allow", false], command);
      assert.deepEqual(sorted(option.observed_collectors), expected, command);
      assert.deepEqual(sorted(option.missing_collectors), [CFS_COLLECTOR, ISR_COLLECTOR].filter((id) => !expected.includes(id)), command);
    }
  });
});

const SSH_AND_RUN0_READS = Object.freeze([
  "ssh bastion kubectl --context replay-demo -n kafka get kafkatopic orders",
  "ssh -t bastion kubectl --context replay-demo -n kafka get kafkatopic orders",
  "ssh -J jump ops@bastion kubectl --context replay-demo -n kafka logs demo-broker-1",
  "run0 kubectl --context replay-demo -n kafka get kafkatopic orders",
]);

test("POST /api/options credits a read over ssh or behind run0 with nothing, and still offers it", async () => {
  const { paths, receipt, server } = await optionsFixture({ alone: true });
  const sorted = (ids) => ids.slice().sort();
  await withDashboard(paths, server, async ({ post }) => {
    const answer = await post("/api/options", { cluster: "demo", question: "Which read?", symptom: URP_SYMPTOM, diagnose: receipt, options: [
      ...SSH_AND_RUN0_READS.map((command, at) => ({ label: `wrapped ${at}`, command })),
      { label: "bare", command: "kubectl --context replay-demo -n kafka get kafkatopic orders" },
    ] });
    assert.equal(answer.status, 200, JSON.stringify(answer.body));
    assert.deepEqual(sorted(answer.body.observed_collectors), [CFS_COLLECTOR, ISR_COLLECTOR], "the run read the environment and topic orders");
    // The same read with nothing in front of it is credited with both.
    const bare = byLabel(answer.body, "bare");
    assert.deepEqual([bare.gate, bare.blocked], ["allow", false]);
    assert.deepEqual(sorted(bare.observed_collectors), [CFS_COLLECTOR, ISR_COLLECTOR]);
    assert.equal(bare.info_gain_percent, 25);
    for (const [at, command] of SSH_AND_RUN0_READS.entries()) {
      const option = byLabel(answer.body, `wrapped ${at}`);
      assert.deepEqual([option.gate, option.blocked, option.selectable], ["allow", false, true], command);
      assert.deepEqual(option.observed_collectors, [], `${command}: neither the read of the environment nor the read of the topic`);
      assert.deepEqual(sorted(option.missing_collectors), [CFS_COLLECTOR, ISR_COLLECTOR], command);
      assert.equal(option.info_gain_percent, 45, command);
    }
  });
});

test("with no Kafka cluster configured, an option that names a strimzi.io/cluster is credited with nothing", () => {
  const scopes = [ENV_WIDE, OF_TOPIC];
  const bare = { name: "demo", namespace: "kafka" };
  for (const placed of [bare, { ...bare, kafka: "" }, { ...bare, kafka: null }]) {
    const within = (option) => credit(option, scopes, { placed });
    // The cluster the option names cannot be held against anything, so it is not taken as this one.
    assert.deepEqual(within(asManifest(topicManifest("orders"))), [], "a strimzi.io/cluster label");
    assert.deepEqual(within(asManifest("kind: KafkaTopic\nmetadata:\n  name: orders\n  namespace: kafka\n  annotations:\n    strimzi.io/cluster: demo\n")), [], "a strimzi.io/cluster annotation");
    for (const tail of [
      "get pods -l strimzi.io/cluster=demo",
      "get pods -l strimzi.io/cluster==demo",
      "get pods -lstrimzi.io/cluster=demo",
      "get pods --selector=strimzi.io/cluster=demo,strimzi.io/broker-role=true",
      "get kafkatopic orders -l strimzi.io/cluster=demo",
      "logs -l strimzi.io/cluster=demo",
    ]) {
      assert.deepEqual(within(asCommand(`${KUBE} ${tail}`)), [], tail);
      // With the cluster configured the same command keeps the read of the whole environment.
      assert.ok(credit(asCommand(`${KUBE} ${tail}`), scopes).includes(CFS_COLLECTOR), `${tail}, with kafka configured`);
    }
    // An option that names no cluster is read as before.
    assert.deepEqual(within(asManifest("kind: KafkaTopic\nmetadata:\n  name: orders\n  namespace: kafka\n")), [CFS_COLLECTOR, ISR_COLLECTOR], "no cluster named");
    assert.deepEqual(within(asCommand(`${KUBE} get kafkatopic orders`)), [CFS_COLLECTOR, ISR_COLLECTOR]);
    assert.deepEqual(within(asCommand(`${KUBE} get pods -l app=web`)), [CFS_COLLECTOR], "a selector on another label");
  }
});

test("a tool call is in the selected environment only when its own arguments name it exactly", async () => {
  const { scenario } = await optionsFixture();
  const lab = { ...scenario.environment, name: "lab", kubeContext: "replay-lab" };
  const bare = { name: "bare", trust: "ask", kubeContext: "replay-bare", namespace: "kafka" };
  const TOOL = "mcp__schema-registry__get_subject_compatibility";
  const call = (label, args) => ({ label, tool: { name: TOOL, arguments: args } });
  const scored = async (environmentName, options, extra = {}) => {
    const result = await evaluateAskOptions({ question: "Which read?", options }, {
      environments: listEnvironmentsOf({ environments: [scenario.environment, lab, bare] }),
      environmentName,
      now: new Date(scenario.now),
      verifierOptions: { baseUrl: OFFLINE_VERIFIER, fetchImpl: offlineVerifierFetch(scenario), timeoutMs: 3000 },
      scorerOptions: { enabled: true, backend: "deterministic", timeoutMs: 1000 },
      requiredCollectors: [SCHEMA_COLLECTOR, ISR_COLLECTOR],
      observedCollectors: [SCHEMA_COLLECTOR, ISR_COLLECTOR],
      observedScopes: [OF_SUBJECT, OF_TOPIC],
      observedNamespace: "kafka",
      ...extra,
    });
    assert.equal(result.ok, true, JSON.stringify(result));
    return Object.fromEntries(result.options.map((entry) => [entry.label, entry.score.observed]));
  };
  assert.deepEqual(await scored("demo", [
    call("the same", { cluster: "demo", namespace: "kafka", kafka: "demo", subject: "orders-value" }),
    call("the same, no kafka", { cluster: "demo", namespace: "kafka", subject: "orders-value" }),
    call("another subject", { cluster: "demo", namespace: "kafka", kafka: "demo", subject: "payments-value" }),
    call("a subject in another case", { cluster: "demo", namespace: "kafka", kafka: "demo", subject: "Orders-Value" }),
    call("no subject", { cluster: "demo", namespace: "kafka", kafka: "demo" }),
  ]), { "the same": [SCHEMA_COLLECTOR], "the same, no kafka": [SCHEMA_COLLECTOR], "another subject": [], "a subject in another case": [], "no subject": [] });
  assert.deepEqual(await scored("demo", [
    call("another cluster", { cluster: "lab", namespace: "kafka", kafka: "demo", subject: "orders-value" }),
    call("a cluster in another case", { cluster: "Demo", namespace: "kafka", kafka: "demo", subject: "orders-value" }),
    call("another namespace", { cluster: "demo", namespace: "kafka-two", kafka: "demo", subject: "orders-value" }),
    call("a namespace in another case", { cluster: "demo", namespace: "Kafka", kafka: "demo", subject: "orders-value" }),
    call("another kafka", { cluster: "demo", namespace: "kafka", kafka: "other", subject: "orders-value" }),
  ]), { "another cluster": [], "a cluster in another case": [], "another namespace": [], "a namespace in another case": [], "another kafka": [] });
  assert.deepEqual(await scored("demo", [
    call("no cluster", { namespace: "kafka", kafka: "demo", subject: "orders-value" }),
    call("no namespace", { cluster: "demo", kafka: "demo", subject: "orders-value" }),
    call("only a subject", { subject: "orders-value" }),
    call("a cluster that is not a text", { cluster: ["demo"], namespace: "kafka", subject: "orders-value" }),
    { label: "a Kafka command", command: "kafka-avro-console-consumer --bootstrap-server localhost:9092 --subject orders-value" },
  ]), { "no cluster": [], "no namespace": [], "only a subject": [], "a cluster that is not a text": [], "a Kafka command": [] });
  // A bare Kafka command names no environment, and stays in none.
  assert.deepEqual(await scored("demo", [{ label: "kafka-topics", command: "kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders" }]), { "kafka-topics": [] });
  // The arguments have to name the environment that was selected, and not just one that exists.
  assert.deepEqual(await scored("lab", [call("demo, while lab is selected", { cluster: "demo", namespace: "kafka", kafka: "demo", subject: "orders-value" })]), { "demo, while lab is selected": [] });
  // An environment with no Kafka cluster configured: a call that names one is in no environment.
  assert.deepEqual(await scored("bare", [
    call("names a kafka", { cluster: "bare", namespace: "kafka", kafka: "demo", subject: "orders-value" }),
    call("names none", { cluster: "bare", namespace: "kafka", subject: "orders-value" }),
  ]), { "names a kafka": [], "names none": [SCHEMA_COLLECTOR] });
  // A run of another namespace is no evidence, and with no scopes handed over nothing is bound for a call either.
  assert.deepEqual(await scored("demo", [call("the same", { cluster: "demo", namespace: "kafka", kafka: "demo", subject: "orders-value" })], { observedNamespace: "kafka-two" }), { "the same": [] });
  assert.deepEqual(await scored("demo", [call("the same", { cluster: "demo", namespace: "kafka", kafka: "demo", subject: "orders-value" })], { observedScopes: undefined }), { "the same": [] });
});

test("POST /api/options says when the plan of the symptom is not known, reads no file an option names, and asks no model with noLlm", async () => {
  const { scenario, paths, receipt, server } = await optionsFixture();
  const ask = { cluster: "demo", symptom: URP_SYMPTOM, options: [{ label: "Add partitions to topic orders", manifest_yaml: topicManifest("orders") }] };

  // The verifier has no plan for the symptom, or is not reached: 503, and nothing is scored.
  for (const [what, body, fetchImpl] of [
    ["a symptom with no plan", { ...ask, symptom: "ksre:symptom/consumer-lag-spike" }, server.fetchImpl],
    ["a verifier that is not reached", ask, async () => { throw new Error(`down ${SENTINEL}`); }],
  ]) {
    await withDashboard(paths, { ...server, fetchImpl }, async ({ post }) => {
      const answer = await post("/api/options", body);
      assert.equal(answer.status, 503, what);
      assert.equal(answer.body.ok, false);
      assert.equal(answer.body.code, "plan-unavailable", what);
      assert.equal(Object.hasOwn(answer.body, "options"), false);
      assert.equal(JSON.stringify(answer.body).includes(SENTINEL), false);
    });
  }

  // An option that names a file: the file is never opened, so nothing of it reaches the verifier or the answer.
  const secret = path.join(await mkdtemp(path.join(tmpdir(), "kafka-sre-dash-options-file-")), "manifest.yaml");
  await writeFile(secret, `apiVersion: kafka.strimzi.io/v1\nkind: KafkaTopic\nmetadata:\n  name: ${SENTINEL}\n  namespace: kafka\n`, "utf8");
  const sent = [];
  const inner = offlineVerifierFetch(scenario);
  const recording = async (url, init) => {
    sent.push(`${String(url)} ${String(init?.body ?? "")}`);
    return inner(url, init);
  };
  await withDashboard(paths, { ...server, fetchImpl: recording }, async ({ post }) => {
    const withFile = await post("/api/options", { ...ask, diagnose: receipt, noLlm: true, options: [...ask.options, { label: "Apply a file", command: `kubectl --context replay-demo -n kafka apply -f ${secret}` }] });
    assert.equal(withFile.status, 200, JSON.stringify(withFile.body));
    const applied = byLabel(withFile.body, "Apply a file");
    assert.equal(applied.blocked, true);
    assert.equal(applied.selectable, false);
    assert.equal(applied.shows, "");
    assert.deepEqual([applied.risk_percent, applied.solves_percent], [100, 0]);
    assert.ok(sent.length > 0, "the verifier was asked");
    assert.equal(sent.some((text) => text.includes(SENTINEL)), false, "nothing of the file was sent to the verifier");
    assert.equal(JSON.stringify(withFile.body).includes(SENTINEL), false, "nothing of the file is in the answer");
    // Every request went to the verifier the environment names, and to nothing else.
    for (const text of sent) assert.ok(text.startsWith(`${OFFLINE_VERIFIER}/`), text.slice(0, 60));

    // The write gate stops `apply -f` before any file would be opened. These it lets on, as a read
    // and as a server-side dry run, so here the route's own refusal to open a file is what holds.
    for (const [label, command] of [
      ["Diff a file", `kubectl --context replay-demo -n kafka diff -f ${secret}`],
      ["Dry-run a file", `kubectl --context replay-demo -n kafka apply --dry-run=server -f ${secret}`],
      ["Diff a file, long flag", `kubectl --context replay-demo -n kafka diff --filename=${secret}`],
    ]) {
      sent.length = 0;
      const answer = await post("/api/options", { ...ask, diagnose: receipt, noLlm: true, options: [...ask.options, { label, command }] });
      assert.equal(answer.status, 200, JSON.stringify(answer.body));
      const named = byLabel(answer.body, label);
      assert.deepEqual([named.blocked, named.selectable, named.shows, named.risk_percent, named.solves_percent], [true, false, "", 100, 0], label);
      assert.deepEqual(named.observed_collectors, [], label);
      assert.ok(sent.length > 0, "the verifier was asked for the other option");
      assert.equal(sent.some((text) => text.includes(SENTINEL)), false, `${label}: nothing of the file was sent to the verifier`);
      assert.equal(JSON.stringify(answer.body).includes(SENTINEL), false, `${label}: nothing of the file is in the answer`);
      assert.equal(JSON.stringify(answer.body).includes(path.basename(path.dirname(secret))), false, `${label}: the path of the file is not in the answer`);
    }
  });

  // A model scorer is configured. With noLlm it is never asked, and without it the request goes to that model only.
  await writeFile(path.join(path.dirname(paths.configPath), "option-eval.json"), JSON.stringify({ enabled: true, backend: "local-logprobs", baseUrl: "http://127.0.0.1:9/v1", model: "stub" }), "utf8");
  const asked = [];
  const counting = async (url, init) => {
    asked.push(String(url));
    if (String(url).startsWith(`${OFFLINE_VERIFIER}/v1/chat`) || String(url).includes("/completions")) throw new Error("the model is down");
    return inner(url, init);
  };
  await withDashboard(paths, { ...server, fetchImpl: counting }, async ({ post }) => {
    const rules = await post("/api/options", { ...ask, noLlm: true });
    assert.equal(rules.status, 200, JSON.stringify(rules.body));
    assert.equal(rules.body.backend, "deterministic");
    assert.equal(asked.some((url) => url.includes("/completions")), false, "no model was asked with noLlm");
    asked.length = 0;
    const model = await post("/api/options", ask);
    assert.equal(model.status, 200, JSON.stringify(model.body));
    assert.equal(model.body.backend, "local-logprobs");
    assert.ok(asked.some((url) => url.includes("/completions")), "the configured model was asked");
    for (const url of asked) assert.ok(url.startsWith("http://127.0.0.1:9/"), url);
    // The model did not answer, so the numbers are the ones the rules give.
    assert.equal(model.body.options[0].solves_percent, rules.body.options[0].solves_percent);
    assert.equal(model.body.options[0].risk_percent, rules.body.options[0].risk_percent);
  });
});

test("POST /api/options reads memory only when the folder is there, and shows the decision that fences an option", async () => {
  const { scenario, root, paths, receipt, server } = await optionsFixture();
  const ask = { cluster: "demo", symptom: URP_SYMPTOM, diagnose: receipt, options: [{ label: "Add partitions to topic orders", manifest_yaml: topicManifest("orders") }] };
  await withDashboard(paths, server, async ({ post }) => {
    const bare = await post("/api/options", ask);
    assert.equal(bare.status, 200, JSON.stringify(bare.body));
    assert.deepEqual(bare.body.options[0].decision_ids, []);
    await assert.rejects(() => statFile(paths.memoryPath), /ENOENT/, "memory/ was not made");

    await mkdir(paths.memoryPath, { recursive: true });
    await writeFile(path.join(paths.memoryPath, "decisions.jsonl"), `${scenario.initialMemory.decisions.map((row) => JSON.stringify(row)).join("\n")}\n`, "utf8");
    // Folders that are already there, with files in them: none is touched.
    await mkdir(path.join(root, ".state"), { recursive: true });
    await writeFile(path.join(root, ".state", "schedules.json"), "{}", "utf8");
    await mkdir(path.join(paths.memoryPath, "actions", "2026-12"), { recursive: true });
    await writeFile(path.join(paths.memoryPath, "actions", "2026-12", "log.jsonl"), "", "utf8");
    await writeFile(path.join(paths.outboxPath, "demo.md"), "# report\n", "utf8");
    const before = await treeOf(root);
    const fenced = await post("/api/options", ask);
    assert.deepEqual(await treeOf(root), before, "memory, the outbox and .state are as they were: the same files, sizes and times");
    assert.equal(fenced.status, 200, JSON.stringify(fenced.body));
    assert.deepEqual(fenced.body.options[0].decision_ids, ["DEC-2026-014"]);
    assert.ok(fenced.body.options[0].risk_percent >= 65);
    assert.ok(fenced.body.options[0].solves_percent <= 15);
    // A tool call that its own arguments place in this environment is held to the same decision.
    const toolCall = (label, args) => ({ label, tool: { name: "mcp__kafka__alter_topic_partitions", arguments: args } });
    const called = await post("/api/options", { ...ask, options: [
      toolCall("Placed here", { cluster: "demo", namespace: "kafka", topic: "orders" }),
      toolCall("Placed nowhere", { topic: "orders" }),
      toolCall("Placed in lab", { cluster: "lab", namespace: "kafka", topic: "orders" }),
    ] });
    assert.equal(called.status, 200, JSON.stringify(called.body));
    const here = byLabel(called.body, "Placed here");
    assert.deepEqual(here.decision_ids, ["DEC-2026-014"]);
    assert.equal(here.blocked, false, "the call was scored, not refused");
    assert.ok(here.risk_percent >= 65 && here.risk_percent < 100, `risk ${here.risk_percent}`);
    assert.ok(here.solves_percent <= 15, `solves ${here.solves_percent}`);
    // A call that names no environment, or another, is in none: no read is credited and no decision of this one is found for it.
    for (const label of ["Placed nowhere", "Placed in lab"]) {
      assert.deepEqual(byLabel(called.body, label).decision_ids, [], label);
      assert.deepEqual(byLabel(called.body, label).observed_collectors, [], label);
      assert.equal(byLabel(called.body, label).blocked, false, label);
      assert.ok(byLabel(called.body, label).risk_percent < here.risk_percent, `${label}: risk ${byLabel(called.body, label).risk_percent}`);
    }
    assert.deepEqual((await readdirFile(paths.memoryPath)).sort(), ["actions", "decisions.jsonl"], "nothing was added to memory");
    assert.equal(await readFileRaw(path.join(paths.memoryPath, "actions", "2026-12", "log.jsonl"), "utf8"), "", "no action row was written");
  });
});

test("POST /api/options starts no process and writes nothing, and scoring that is switched off is said so", async () => {
  const { root, paths, receipt, server } = await optionsFixture();
  const ask = {
    cluster: "demo",
    symptom: URP_SYMPTOM,
    diagnose: receipt,
    options: [
      { label: "Add partitions to topic orders", manifest_yaml: topicManifest("orders") },
      { label: "Read the in-sync replicas of topic orders", command: "kubectl --context replay-demo -n kafka get kafkatopics -l strimzi.io/cluster=demo --field-selector metadata.name=orders -o json", observes: [ISR_COLLECTOR] },
      { label: "Delete the volume claim of broker 0", command: DELETE_PVC },
      { label: "Apply a file", command: "kubectl --context replay-demo -n kafka apply -f /etc/hosts" },
    ],
  };
  await withDashboard(paths, server, async ({ post }) => {
    const before = await treeOf(root);
    let statuses = [];
    const started = await countingChildProcesses(async () => {
      for (const body of [ask, { ...ask, noLlm: true }, { ...ask, diagnose: undefined }, { ...ask, cluster: "lab" }, { ...ask, bogus: 1 }]) {
        statuses.push((await post("/api/options", body)).status);
      }
    });
    assert.deepEqual(statuses, [200, 200, 200, 400, 400]);
    assert.equal(started, 0, "no child process was started");
    assert.deepEqual(await treeOf(root), before, "no file or folder was made, changed or removed");
    await assert.rejects(() => statFile(paths.memoryPath), /ENOENT/, "memory/ was not made");
    assert.deepEqual(await readdirFile(paths.outboxPath), [], "nothing was written to the outbox");

    // The counter does count: a process started the usual way is seen.
    const control = await countingChildProcesses(() => new Promise((resolve, reject) => {
      childProcess.execFile(process.execPath, ["--version"], (error) => (error ? reject(error) : resolve()));
    }));
    assert.equal(control, 1, "the counter sees a started process");

    // A read is ranked by what it would show, and says so in its own field.
    const scored = await post("/api/options", ask);
    const read = byLabel(scored.body, "Read the in-sync replicas of topic orders");
    assert.equal(read.solves_band, "INFO GAIN");
    assert.equal(read.info_gain_percent, read.solves_percent);

    // Scoring switched off in config/option-eval.json: 400 with its own code, and still nothing written but that file.
    await writeFile(path.join(path.dirname(paths.configPath), "option-eval.json"), JSON.stringify({ enabled: false }), "utf8");
    const off = await post("/api/options", ask);
    assert.equal(off.status, 400);
    assert.equal(off.body.ok, false);
    assert.equal(off.body.code, "scoring-off");
    assert.match(off.body.reason, /turned off/);
  });
});

test("the page offers Compare options, and the drawer has no control that starts anything", () => {
  const html = pageFor();
  assert.match(html, /<button type="button" id="options-open"[^>]*>Compare options<\/button>/);
  assert.match(html, /<dialog id="options-dialog" class="options-dialog"/);
  assert.match(html, /Deterministic only \(no model\)/);
  assert.match(html, /<input type="file" id="options-diagnose-file" accept="\.json,application\/json">/);
  assert.match(html, /<option value="stg"><\/option>/, "the environments the page knows are offered");
  assert.ok(html.includes(OPTIONS_DRAWER_SCRIPT), "the drawer's script is on the page");

  const drawer = renderOptionsDrawer(["demo", "lab", "demo"]);
  const buttons = [...drawer.matchAll(/<button[^>]*>([^<]*)<\/button>/g)].map((m) => m[1]);
  assert.deepEqual(buttons, ["Add option", "Close", "Score options"]);
  assert.equal((drawer.match(/<option value=/g) ?? []).length, 2, "each environment once");
  assert.equal(/<form[^>]*\b(action|method)=/.test(drawer), false, "the form posts nowhere by itself");
  assert.match(renderOptionsDrawer(['"><script>x</script>']), /value="&quot;&gt;&lt;script&gt;x&lt;\/script&gt;"/, "an environment name is escaped");

  // No word on a control, in the markup or in what the script draws, offers to carry an option out.
  const drawn = [...OPTIONS_DRAWER_SCRIPT.matchAll(/make\("button", "[^"]*", "([^"]*)"\)/g)].map((m) => m[1]);
  assert.deepEqual(drawn, ["Remove"]);
  for (const label of [...buttons, ...drawn]) assert.equal(/\b(execute|apply|run|approve|deploy|start)\b/i.test(label), false, label);
  // The script posts to one route only, and puts every answer on the page as text.
  assert.deepEqual([...OPTIONS_DRAWER_SCRIPT.matchAll(/postJson\("([^"]+)"/g)].map((m) => m[1]), ["/api/options"]);
  for (const unsafe of ["innerHTML", "outerHTML", "insertAdjacentHTML", "document.write", "eval(", "new Function", "/api/check", "/api/connect", "/api/dig"]) {
    assert.equal(OPTIONS_DRAWER_SCRIPT.includes(unsafe), false, `the drawer's script does not use ${unsafe}`);
  }
  assert.ok(OPTIONS_DRAWER_SCRIPT.includes(JSON.stringify(BLOCKED_MARK)), "a refused option is marked as not selectable");
  assert.ok(OPTIONS_DRAWER_SCRIPT.includes('"Selectable"'));
  assert.equal(OPTIONS_DRAWER_SCRIPT.includes("`"), false, "the script can sit inside the page's own template");
  assert.doesNotThrow(() => new Function("document", "postJson", "beginAction", "endAction", OPTIONS_DRAWER_SCRIPT));
});

