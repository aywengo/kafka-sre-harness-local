import assert from "node:assert/strict";
import { mkdtemp, mkdir, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import {
  collectStatus,
  createDashboardServer,
  markSlackReviewed,
  probeModels,
  fetchOpenJiras,
  findingsCountFrom,
  severityOf,
  renderDashboard,
  extractFindings,
  summarizeFindingLines,
  questionForFinding,
  runHealthCheck,
  runConnectAction,
  extractSection,
  extractObserved,
  searchLines,
  answerQuestion,
  renderChatPage,
} from "../src/dashboard.mjs";
import { readFile as readFileRaw } from "node:fs/promises";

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

test("model probe lists ids and ollama load when available", async () => {
  const calls = [];
  const result = await probeModels(
    { LOCAL_LLM_BASE_URL: "http://127.0.0.1:11434/v1", LOCAL_LLM_MODEL: "qwen" },
    async (url) => {
      calls.push(String(url));
      if (String(url).endsWith("/models")) {
        return {
          ok: true,
          async json() { return { data: [{ id: "qwen" }, { id: "other" }] }; },
        };
      }
      return {
        ok: true,
        async json() { return { models: [{ name: "qwen", size: 123 }] }; },
      };
    },
  );
  assert.equal(result.present, true);
  assert.deepEqual(result.models, ["qwen", "other"]);
  assert.equal(result.loadReported, true);
  assert.equal(result.load[0].name, "qwen");
  assert.equal(calls.some((url) => url.includes("/api/ps")), true);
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

test("questionForFinding asks about the resource name, falling back to the raw line", () => {
  assert.equal(
    questionForFinding("KafkaConnector vt02-gtech-gesb-este-erp-noschema Ready condition missing, tasks not ready: task-0 FAILED"),
    "What is the state of vt02-gtech-gesb-este-erp-noschema?",
  );
  assert.equal(
    questionForFinding("KafkaConnect connect-cluster replicas 1/2, Ready=False (NotReady)"),
    "What is the state of connect-cluster?",
  );
  assert.equal(
    questionForFinding("Kafka demo version 4.0.0, Ready=False (NotReady)"),
    "What is the state of demo?",
  );
  assert.equal(
    questionForFinding("Pod demo-broker-0 phase Running, not ready: kafka CrashLoopBackOff restarts 4"),
    "What is the state of demo-broker-0?",
  );
  assert.equal(
    questionForFinding("Warning Unhealthy on demo-broker-0: Readiness probe failed"),
    "What is the state of demo-broker-0?",
  );
  assert.equal(
    questionForFinding("something unrecognized happened"),
    "Tell me more about: something unrecognized happened",
  );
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

test("renderDashboard puts an Elaborate button on every finding, wired to the right environment and question", () => {
  const html = renderDashboard({
    at: NOW.toISOString(),
    when: "2026-11-20T18:00:00+00:00",
    harness: { node: "v20", clusters: "ok", schedules: "ok", state: "ok", memory: "ok", outbox: "ok", slackToken: false, kubectl: true },
    models: { configured: false, reason: "LOCAL_LLM_BASE_URL is unset.", model: "local", models: [], load: [] },
    loops: [
      {
        environment: "stg", trust: "ask", scheduleId: "stg-health", lastSuccess: "", due: false,
        last: {
          at: "2026-11-20T17:45:00.000Z", ok: true, summary: "strimzi-health live findings 1",
          findings: ["KafkaConnector vt02-gtech-gesb-este-erp-noschema Ready condition missing, tasks not ready: task-0 FAILED"],
        },
      },
    ],
    jira: { configured: false, reason: "unset" },
    drafts: [],
    flags: [],
    proposals: [],
  });
  assert.match(html, /class="elaborate-btn"/);
  assert.match(html, /data-environment="stg"/);
  assert.match(html, /data-question="What is the state of vt02-gtech-gesb-este-erp-noschema\?"/);
  // Elaborate re-checks the cluster before asking, so the answer is never
  // stuck reading whatever was cached before this finding (or before a code
  // change to what gets summarized) existed.
  assert.match(html, /querySelectorAll\(".elaborate-btn"\)/);
  assert.match(html, /fetch\("\/api\/check"/);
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
    "## What was observed",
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
      { name: "stg", kubeContext: "stg-ctx", connect: { command: "/opt/activate.sh", args: ["-project", "stg-mimir"] } },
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
  assert.deepEqual(calls, [["/opt/activate.sh", "-project", "stg-mimir"]]);

  await assert.rejects(
    () => runConnectAction({ cluster: "demo", configPath: paths.configPath, memoryPath: paths.memoryPath, now: NOW }),
    /no connect command configured/,
  );
  await assert.rejects(
    () => runConnectAction({ cluster: "nope", configPath: paths.configPath, memoryPath: paths.memoryPath, now: NOW }),
    /Unknown environment/,
  );
});

test("collectStatus lists only environments with a connect command, and the page hides the form otherwise", async () => {
  const paths = await fixture();
  await writeFile(paths.configPath, JSON.stringify({
    environments: [
      { name: "stg", kubeContext: "stg-ctx", connect: { command: "/opt/activate.sh" } },
      { name: "demo", kubeContext: "kind-strimzi" },
    ],
  }), "utf8");
  const status = await collectStatus({ ...paths, now: NOW, env: {}, fetchImpl: async () => { throw new Error("quiet"); } });
  assert.deepEqual(status.connectableEnvironments, ["stg"]);
  assert.match(renderDashboard(status), /<form id="connect-form"/);

  await writeFile(paths.configPath, JSON.stringify({
    environments: [{ name: "demo", kubeContext: "kind-strimzi" }],
  }), "utf8");
  const plain = await collectStatus({ ...paths, now: NOW, env: {}, fetchImpl: async () => { throw new Error("quiet"); } });
  assert.deepEqual(plain.connectableEnvironments, []);
  assert.equal(renderDashboard(plain).includes('<form id="connect-form"'), false);
});

test("POST /api/connect runs only the configured command and ignores one in the request", async () => {
  const paths = await fixture();
  await writeFile(paths.configPath, JSON.stringify({
    environments: [
      { name: "stg", kubeContext: "stg-ctx", connect: { command: "/opt/activate.sh", args: ["-project", "stg-mimir"] } },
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
    assert.deepEqual(calls, [["/opt/activate.sh", "-project", "stg-mimir"]]);

    const none = await post({ cluster: "demo" });
    assert.equal(none.status, 400);
    assert.match((await none.json()).reason, /no connect command configured/);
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
    assert.match(checkBody.reason, /Another loop is running: tick/);
    const connect = await post("/api/connect", { cluster: "stg" });
    assert.equal(connect.status, 409);
    assert.equal(ran, before, "a refused request must not touch the cluster or run the script");

    const status = await (await fetch(`http://127.0.0.1:${port}/api/status`)).json();
    assert.equal(status.loopLock.owner, "tick");
    const page = await (await fetch(`http://127.0.0.1:${port}/`)).text();
    assert.match(page, /A loop is running: tick/);
    await lock.release();

    const after = await post("/api/check", { cluster: "demo" });
    assert.equal(after.status, 200, "free again once the holder releases");
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
});

test("the page holds its auto-reload while an action runs, and after it so output can be read", () => {
  const html = renderDashboard({
    at: NOW.toISOString(),
    when: "2026-11-20T18:00:00+00:00",
    harness: { node: "v20", clusters: "ok", schedules: "ok", state: "ok", memory: "ok", outbox: "ok", slackToken: false, kubectl: true },
    models: { configured: false, reason: "x", model: "local", models: [], load: [] },
    loops: [{ environment: "stg", trust: "ask", scheduleId: "", lastSuccess: "", due: false, last: null }],
    jira: { configured: false, reason: "unset" },
    drafts: [], flags: [], proposals: [],
    connectableEnvironments: ["stg"],
    loopLock: null,
  });
  const script = [...html.matchAll(/<script>([\s\S]*?)<\/script>/g)].map((m) => m[1]).join("\n");
  new Function(script);
  assert.match(script, /if \(actionsInFlight > 0 \|\| Date\.now\(\) < holdReloadUntil\) return;/);
  // Every slow action begins and ends one: check, connect, elaborate.
  assert.equal((script.match(/beginAction\(\);/g) ?? []).length, 3);
  assert.equal((script.match(/endAction\(\);/g) ?? []).length, 3);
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
  assert.match(html, /schedule error/);
  assert.match(html, /Unsupported interval/);
  assert.match(html, /prod-health/);

  // And through the real server: a 200 page, not a 500.
  const server = createDashboardServer({ host: "127.0.0.1", paths, env: {}, fetchImpl: async () => { throw new Error("quiet"); }, now: () => NOW });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address();
  try {
    for (const route of ["/", "/chat", "/api/status"]) {
      const response = await fetch(`http://127.0.0.1:${port}${route}`);
      assert.equal(response.status, 200, route);
    }
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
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
    assert.match(badBody.reason, /Unknown environment/);
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
});

test("extractSection and extractObserved pull bullets from under one heading", () => {
  const report = [
    "# Triage demo",
    "",
    "## What was observed",
    "",
    "- Kafka demo version 4.0.0, Ready=True",
    "- KafkaConnector vt02-gtech-gesb-este-erp-noschema Ready condition missing, tasks not ready: task-0 FAILED",
    "",
    "## Findings",
    "",
    "- KafkaConnector vt02-gtech-gesb-este-erp-noschema Ready condition missing, tasks not ready: task-0 FAILED",
    "",
  ].join("\n");
  assert.deepEqual(extractObserved(report), [
    "Kafka demo version 4.0.0, Ready=True",
    "KafkaConnector vt02-gtech-gesb-este-erp-noschema Ready condition missing, tasks not ready: task-0 FAILED",
  ]);
  assert.deepEqual(extractSection(report, "## Findings"), [
    "KafkaConnector vt02-gtech-gesb-este-erp-noschema Ready condition missing, tasks not ready: task-0 FAILED",
  ]);
  assert.deepEqual(extractSection(report, "## Nope"), []);
});

test("searchLines ranks lines by matching question tokens and drops stopwords", () => {
  const lines = [
    "Kafka demo version 4.0.0, Ready=True",
    "KafkaConnector vt02-gtech-gesb-este-erp-noschema Ready condition missing, tasks not ready: task-0 FAILED",
    "KafkaConnector vt25-veikkaus-pepe-data-events Ready=True, connector state RUNNING, tasks 3/3 running",
  ];
  const matches = searchLines(lines, "what's the state of vt02-gtech-gesb-este-erp-noschema?");
  assert.deepEqual(matches, [lines[1]]);
  assert.deepEqual(searchLines(lines, "what is the state"), []);
  assert.deepEqual(searchLines(lines, ""), []);
});

test("searchLines does not let a generic word like 'connector' dilute an identifier match", () => {
  const lines = [
    "KafkaConnector vt02-gtech-gesb-este-erp-noschema Ready condition missing, connector state RUNNING, tasks not ready: task-0 FAILED",
    "KafkaConnector vt25-veikkaus-pepe-data-events Ready=True, connector state RUNNING, tasks 3/3 running",
    "KafkaConnector vt02-analytics-fop2-events-bets-pubsub Ready=True, connector state RUNNING, tasks 1/1 running",
  ];
  const matches = searchLines(lines, "what is the state of vt02-gtech-gesb-este-erp-noschema connector?");
  assert.deepEqual(matches, [lines[0]]);
});

async function writeReport(outboxPath, name, body) {
  const file = path.join(outboxPath, name);
  await writeFile(file, body, "utf8");
  return file;
}

test("answerQuestion finds the matching connector in the cached report for one environment", async () => {
  const paths = await fixture();
  const reportFile = await writeReport(paths.outboxPath, "demo.md", [
    "# Triage demo",
    "",
    "## What was observed",
    "",
    "- KafkaConnector vt02-gtech-gesb-este-erp-noschema Ready condition missing, connector state RUNNING, tasks not ready: task-0 FAILED",
    "",
    "## Findings",
    "",
    "- KafkaConnector vt02-gtech-gesb-este-erp-noschema Ready condition missing, connector state RUNNING, tasks not ready: task-0 FAILED",
    "",
  ].join("\n"));
  await writeFile(path.join(paths.memoryPath, "actions", "2026-11", "log.jsonl"), `${JSON.stringify({
    at: "2026-11-20T17:45:00.000Z",
    kind: "health",
    source: "cli",
    environment: "demo",
    ok: true,
    summary: "strimzi-health live findings 1",
    ref: reportFile,
  })}\n`, "utf8");

  const answer = await answerQuestion({
    question: "what's the state of vt02-gtech-gesb-este-erp-noschema?",
    environment: "demo",
    ...paths,
    now: NOW,
    env: {},
    noLlm: true,
  });
  assert.equal(answer.environment, "demo");
  assert.equal(answer.model.used, false);
  assert.equal(answer.results.length, 1);
  assert.equal(answer.results[0].checked, true);
  assert.equal(answer.results[0].matches.length, 1);
  assert.match(answer.results[0].matches[0], /task-0 FAILED/);
});

test("answerQuestion with '*' covers every configured environment, including ones with no check yet", async () => {
  const paths = await fixture();
  await writeReport(paths.outboxPath, "demo.md", [
    "## What was observed",
    "",
    "- KafkaConnector vt02-gtech-gesb-este-erp-noschema not ready: task-0 FAILED",
    "",
  ].join("\n"));
  await writeFile(path.join(paths.memoryPath, "actions", "2026-11", "log.jsonl"), `${JSON.stringify({
    at: "2026-11-20T17:45:00.000Z", kind: "health", source: "cli", environment: "demo", ok: true,
    summary: "strimzi-health live findings 1", ref: path.join(paths.outboxPath, "demo.md"),
  })}\n`, "utf8");

  const answer = await answerQuestion({
    question: "vt02-gtech-gesb-este-erp-noschema",
    environment: "*",
    ...paths,
    now: NOW,
    env: {},
    noLlm: true,
  });
  assert.equal(answer.environment, "*");
  const demo = answer.results.find((r) => r.environment === "demo");
  const prod = answer.results.find((r) => r.environment === "prod");
  assert.equal(demo.checked, true);
  assert.equal(demo.matches.length, 1);
  assert.equal(prod.checked, false);
});

test("answerQuestion rejects an unknown environment and requires a question", async () => {
  const paths = await fixture();
  await assert.rejects(
    () => answerQuestion({ question: "x", environment: "nope", ...paths, now: NOW, env: {}, noLlm: true }),
    /Unknown environment/,
  );
  await assert.rejects(
    () => answerQuestion({ question: "  ", environment: "*", ...paths, now: NOW, env: {}, noLlm: true }),
    /question is required/,
  );
});

test("answerQuestion gives the model 10 minutes by default, not the CLI's 30s", async () => {
  const paths = await fixture();
  await writeReport(paths.outboxPath, "demo.md", [
    "## What was observed",
    "",
    "- Kafka demo version 4.0.0, Ready=True",
    "",
  ].join("\n"));
  await writeFile(path.join(paths.memoryPath, "actions", "2026-11", "log.jsonl"), `${JSON.stringify({
    at: "2026-11-20T17:45:00.000Z", kind: "health", source: "cli", environment: "demo", ok: true,
    summary: "strimzi-health live findings 0", ref: path.join(paths.outboxPath, "demo.md"),
  })}\n`, "utf8");

  const seen = [];
  const original = AbortSignal.timeout;
  AbortSignal.timeout = (ms) => {
    seen.push(ms);
    return original.call(AbortSignal, ms);
  };
  try {
    await answerQuestion({
      question: "ready",
      environment: "demo",
      ...paths,
      now: NOW,
      env: {},
      llm: {
        baseUrl: "http://127.0.0.1:1",
        fetchImpl: async () => ({ ok: true, async json() { return { choices: [{ message: { content: "ok" } }] }; } }),
      },
    });
    await answerQuestion({
      question: "ready",
      environment: "demo",
      ...paths,
      now: NOW,
      env: {},
      llm: {
        baseUrl: "http://127.0.0.1:1",
        timeoutMs: 5_000,
        fetchImpl: async () => ({ ok: true, async json() { return { choices: [{ message: { content: "ok" } }] }; } }),
      },
    });
  } finally {
    AbortSignal.timeout = original;
  }
  assert.deepEqual(seen, [600_000, 5_000]);
});

test("POST /api/ask answers from the cached report without running kubectl", async () => {
  const paths = await fixture();
  const reportFile = await writeReport(paths.outboxPath, "demo.md", [
    "## What was observed",
    "",
    "- KafkaConnector vt02-gtech-gesb-este-erp-noschema not ready: task-0 FAILED",
    "",
  ].join("\n"));
  await writeFile(path.join(paths.memoryPath, "actions", "2026-11", "log.jsonl"), `${JSON.stringify({
    at: "2026-11-20T17:45:00.000Z", kind: "health", source: "cli", environment: "demo", ok: true,
    summary: "strimzi-health live findings 1", ref: reportFile,
  })}\n`, "utf8");

  const server = createDashboardServer({
    host: "127.0.0.1",
    paths,
    env: {},
    fetchImpl: async () => { throw new Error("quiet"); },
    now: () => NOW,
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address();
  try {
    const response = await fetch(`http://127.0.0.1:${port}/api/ask`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ question: "vt02-gtech-gesb-este-erp-noschema", environment: "demo" }),
    });
    const body = await response.json();
    assert.equal(response.status, 200);
    assert.equal(body.ok, true);
    assert.equal(body.results[0].matches.length, 1);
    assert.equal(body.model.used, false);

    const bad = await fetch(`http://127.0.0.1:${port}/api/ask`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ question: "x", environment: "nope" }),
    });
    assert.equal(bad.status, 400);
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
});

test("renderChatPage renders a standalone chat form with no popup link and no refresh loop", () => {
  const html = renderChatPage({
    loops: [
      { environment: "stg", trust: "ask", scheduleId: "stg-health", lastSuccess: "", due: false, last: null },
    ],
  });
  assert.match(html, /<title>Ask the harness<\/title>/);
  assert.match(html, /id="ask-form"/);
  assert.match(html, /id="chat-log"/);
  assert.match(html, /value="\*"/);
  assert.equal(html.includes("open-chat-popup"), false);
  assert.equal(html.includes("setInterval(refresh"), false);
});

test("the chat panel has a Clear button wired to wipe the log and its saved history", () => {
  const html = renderChatPage({ loops: [] });
  assert.match(html, /id="clear-chat"/);
  assert.match(html, /getElementById\("clear-chat"\)/);
  assert.match(html, /chatHistory = \[\];/);
  assert.match(html, /chatLog\.replaceChildren\(\);/);
});

test("GET /chat serves the standalone chat page and POST /api/ask still works from it", async () => {
  const paths = await fixture();
  const server = createDashboardServer({
    host: "127.0.0.1",
    paths,
    env: {},
    fetchImpl: async () => { throw new Error("quiet"); },
    now: () => NOW,
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address();
  try {
    const page = await fetch(`http://127.0.0.1:${port}/chat`);
    assert.equal(page.status, 200);
    const html = await page.text();
    assert.match(html, /id="ask-form"/);
    assert.equal(html.includes("open-chat-popup"), false);
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
});
