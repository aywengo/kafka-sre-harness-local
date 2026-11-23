import { access, readdir, readFile, writeFile } from "node:fs/promises";
import http from "node:http";
import path from "node:path";
import { listEnvironments } from "./environments.mjs";
import { isLocalModelUrl } from "./llm.mjs";
import { listOpenFlags, listPendingProposals, readRecentActions } from "./memory.mjs";
import { dueSchedules } from "./schedule.mjs";
import { formatWarsaw } from "./time.mjs";

const DEFAULT_JQL = "assignee = currentUser() AND resolution = Unresolved ORDER BY updated DESC";
const DRAFT_NAME = /^slack-[A-Za-z0-9]+-[0-9.]+\.md$/;

export function escapeHtml(value) {
  return String(value ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

async function readable(file) {
  try {
    await access(file);
    return true;
  } catch {
    return false;
  }
}

async function loadOptionalJson(file) {
  try {
    return { ok: true, value: JSON.parse(await readFile(file, "utf8")) };
  } catch (error) {
    if (error.code === "ENOENT") return { ok: false, reason: "missing" };
    return { ok: false, reason: "unreadable" };
  }
}

async function kubectlOnPath() {
  const dirs = String(process.env.PATH || "").split(path.delimiter).filter(Boolean);
  for (const dir of dirs) {
    for (const name of ["kubectl", "kubectl.exe"]) {
      if (await readable(path.join(dir, name))) return true;
    }
  }
  return false;
}

function section(text, heading) {
  const marker = `## ${heading}`;
  const start = text.indexOf(marker);
  if (start === -1) return "";
  const after = text.slice(start + marker.length);
  const next = after.search(/\n## /);
  return (next === -1 ? after : after.slice(0, next)).trim();
}

function draftMeta(text) {
  const lines = text.split("\n");
  const get = (label) => {
    const line = lines.find((row) => row.startsWith(`${label}:`));
    return line ? line.slice(label.length + 1).trim() : "";
  };
  return {
    status: get("Status"),
    when: get("When"),
    conversation: get("Conversation"),
    kind: get("Kind"),
    message: section(text, "Message"),
  };
}

export async function listSlackDrafts(outbox) {
  let names = [];
  try {
    names = await readdir(outbox);
  } catch (error) {
    if (error.code === "ENOENT") return [];
    throw error;
  }
  const drafts = [];
  for (const name of names.sort().reverse()) {
    if (!DRAFT_NAME.test(name)) continue;
    const file = path.join(outbox, name);
    const text = await readFile(file, "utf8");
    const meta = draftMeta(text);
    if (meta.status !== "not sent") continue;
    drafts.push({
      file: name,
      when: meta.when,
      conversation: meta.conversation,
      kind: meta.kind,
      message: meta.message.slice(0, 800),
    });
  }
  return drafts;
}

export async function markSlackReviewed(outbox, name) {
  if (typeof name !== "string" || !DRAFT_NAME.test(name)) {
    throw new Error("Draft name is invalid.");
  }
  const file = path.resolve(outbox, name);
  const root = path.resolve(outbox);
  if (!file.startsWith(`${root}${path.sep}`)) throw new Error("Draft path is outside the outbox.");
  const text = await readFile(file, "utf8");
  if (!/^Status: not sent$/m.test(text)) throw new Error("Draft is not waiting for review.");
  await writeFile(file, text.replace(/^Status: not sent$/m, "Status: reviewed"), "utf8");
  return file;
}

export async function probeModels(env = process.env, fetchImpl = globalThis.fetch) {
  const baseUrl = env.LOCAL_LLM_BASE_URL || "";
  const model = env.LOCAL_LLM_MODEL || "local";
  if (!baseUrl) {
    return { configured: false, reason: "LOCAL_LLM_BASE_URL is unset.", model, models: [], load: [] };
  }
  if (!isLocalModelUrl(baseUrl) && env.LOCAL_LLM_ALLOW_REMOTE !== "1") {
    return { configured: true, reason: "Model URL is not on this machine.", model, models: [], load: [] };
  }
  const root = baseUrl.replace(/\/$/, "");
  const apiKey = env.LOCAL_LLM_API_KEY || "";
  const headers = apiKey ? { authorization: `Bearer ${apiKey}` } : {};
  let models = [];
  let reason = "";
  try {
    const response = await fetchImpl(`${root}/models`, {
      headers,
      redirect: "error",
      signal: AbortSignal.timeout(5_000),
    });
    if (!response.ok) {
      return { configured: true, reason: `Models HTTP ${response.status}.`, model, models: [], load: [] };
    }
    const body = await response.json();
    models = (body?.data ?? []).map((item) => item.id).filter(Boolean);
  } catch {
    return { configured: true, reason: "Local model was not reached.", model, models: [], load: [] };
  }
  const present = models.includes(model);
  if (!present) reason = `Configured model ${model} is absent from /models.`;
  let load = [];
  let loadReported = false;
  try {
    const origin = new URL(root.endsWith("/v1") ? root.slice(0, -3) : root);
    const response = await fetchImpl(new URL("/api/ps", origin), {
      redirect: "error",
      signal: AbortSignal.timeout(5_000),
    });
    if (response.ok) {
      const body = await response.json();
      load = (body?.models ?? []).map((item) => ({
        name: item.name || item.model || "(unnamed)",
        size: item.size || item.size_vram || "",
      }));
      loadReported = true;
    }
  } catch {
    loadReported = false;
  }
  return {
    configured: true,
    reason: reason || (models.length ? "" : "No models were listed."),
    model,
    present,
    models,
    load,
    loadReported,
  };
}

export async function fetchOpenJiras(env = process.env, fetchImpl = globalThis.fetch) {
  const baseUrl = env.JIRA_BASE_URL || "";
  const email = env.JIRA_EMAIL || "";
  const token = env.JIRA_API_TOKEN || "";
  if (!baseUrl || !email || !token) {
    return { configured: false, reason: "Jira credentials are unset.", issues: [] };
  }
  let parsed;
  try {
    parsed = new URL(baseUrl);
  } catch {
    return { configured: true, reason: "JIRA_BASE_URL is invalid.", issues: [] };
  }
  if (parsed.protocol !== "https:") {
    return { configured: true, reason: "JIRA_BASE_URL must be https.", issues: [] };
  }
  const jql = env.JIRA_JQL || DEFAULT_JQL;
  const auth = Buffer.from(`${email}:${token}`).toString("base64");
  let response;
  try {
    response = await fetchImpl(new URL("/rest/api/3/search/jql", parsed), {
      method: "POST",
      headers: {
        authorization: `Basic ${auth}`,
        "content-type": "application/json",
        accept: "application/json",
      },
      body: JSON.stringify({
        jql,
        maxResults: 20,
        fields: ["summary", "status", "updated"],
      }),
      redirect: "error",
      signal: AbortSignal.timeout(10_000),
    });
  } catch {
    return { configured: true, reason: "Jira request failed.", issues: [] };
  }
  if (!response.ok) {
    return { configured: true, reason: `Jira HTTP ${response.status}.`, issues: [] };
  }
  let body;
  try {
    body = await response.json();
  } catch {
    return { configured: true, reason: "Jira response was not JSON.", issues: [] };
  }
  const issues = (body.issues ?? []).map((issue) => ({
    key: issue.key || "",
    summary: issue.fields?.summary || "",
    status: issue.fields?.status?.name || "",
    updated: issue.fields?.updated || "",
    url: `${parsed.origin}/browse/${issue.key || ""}`,
  }));
  return { configured: true, reason: "", issues };
}

function latestLoop(actions, environment, scheduleId) {
  for (let i = actions.length - 1; i >= 0; i -= 1) {
    const row = actions[i];
    if (row.kind !== "health" && row.kind !== "tick") continue;
    if (environment && row.environment && row.environment !== environment) continue;
    if (scheduleId && row.ref && !String(row.ref).includes(scheduleId) && row.summary && !row.summary.includes(scheduleId)) {
      // Prefer matching environment; schedule id is optional in the summary.
    }
    if (!environment || row.environment === environment) return row;
  }
  return null;
}

export async function collectStatus(options = {}) {
  const now = options.now ?? new Date();
  const env = options.env ?? process.env;
  const fetchImpl = options.fetchImpl ?? globalThis.fetch;
  const configPath = options.configPath;
  const schedulesPath = options.schedulesPath;
  const statePath = options.statePath;
  const memoryPath = options.memoryPath;
  const outboxPath = options.outboxPath;

  const clusters = await loadOptionalJson(configPath);
  const schedulesFile = await loadOptionalJson(schedulesPath);
  const stateFile = await loadOptionalJson(statePath);
  let environments = [];
  if (clusters.ok) {
    try {
      environments = listEnvironments(clusters.value);
    } catch (error) {
      clusters.ok = false;
      clusters.reason = error.message || "invalid";
    }
  }
  const schedules = schedulesFile.ok ? (schedulesFile.value.schedules ?? []) : [];
  const state = stateFile.ok ? stateFile.value : {};
  const dueIds = new Set(dueSchedules(schedules, state, now).map((item) => item.id));
  const actions = memoryPath && await readable(memoryPath)
    ? await readRecentActions(memoryPath, 100)
    : [];

  const loops = [];
  for (const environment of environments) {
    const linked = schedules.filter((schedule) => schedule.cluster === environment.name);
    if (linked.length === 0) {
      const last = latestLoop(actions, environment.name);
      loops.push({
        environment: environment.name,
        trust: environment.trust,
        scheduleId: "",
        lastSuccess: "",
        due: false,
        last: last ? { at: last.at, summary: last.summary, ok: last.ok !== false } : null,
      });
      continue;
    }
    for (const schedule of linked) {
      const last = latestLoop(actions, environment.name, schedule.id);
      loops.push({
        environment: environment.name,
        trust: environment.trust,
        scheduleId: schedule.id,
        lastSuccess: state[schedule.id] || "",
        due: dueIds.has(schedule.id),
        last: last ? { at: last.at, summary: last.summary, ok: last.ok !== false } : null,
      });
    }
  }

  const [models, jira, drafts, kubectl, flags, proposals] = await Promise.all([
    probeModels(env, fetchImpl),
    fetchOpenJiras(env, fetchImpl),
    listSlackDrafts(outboxPath),
    kubectlOnPath(),
    memoryPath && await readable(memoryPath) ? listOpenFlags(memoryPath) : [],
    memoryPath && await readable(memoryPath) ? listPendingProposals(memoryPath) : [],
  ]);

  return {
    at: now.toISOString(),
    when: formatWarsaw(now),
    harness: {
      node: process.version,
      clusters: clusters.ok ? "ok" : clusters.reason,
      schedules: schedulesFile.ok ? "ok" : schedulesFile.reason,
      state: stateFile.ok ? "ok" : stateFile.reason,
      memory: memoryPath && await readable(memoryPath) ? "ok" : "missing",
      outbox: outboxPath && await readable(outboxPath) ? "ok" : "missing",
      slackToken: Boolean(env.SLACK_TOKEN),
      kubectl,
    },
    models,
    loops,
    jira,
    drafts,
    flags,
    proposals,
  };
}

export function renderDashboard(status) {
  const harness = status.harness;
  const models = status.models;
  const jira = status.jira;
  const loopRows = status.loops.length
    ? status.loops.map((row) => {
      const last = row.last
        ? `${escapeHtml(row.last.at)} ${escapeHtml(row.last.summary)}${row.last.ok === false ? " failed" : ""}`
        : "no action yet";
      return `<tr><td>${escapeHtml(row.environment)}</td><td>${escapeHtml(row.trust)}</td><td>${escapeHtml(row.scheduleId || "-")}</td><td>${escapeHtml(row.lastSuccess || "-")}</td><td>${row.due ? "due" : "waiting"}</td><td>${last}</td></tr>`;
    }).join("")
    : `<tr><td colspan="6">No environments loaded.</td></tr>`;
  const modelList = models.models?.length
    ? models.models.map((id) => `<li>${escapeHtml(id)}${id === models.model ? " (configured)" : ""}</li>`).join("")
    : "<li>(none)</li>";
  const loadList = models.loadReported
    ? (models.load.length
      ? models.load.map((item) => `<li>${escapeHtml(item.name)}${item.size ? ` ${escapeHtml(item.size)}` : ""}</li>`).join("")
      : "<li>(idle)</li>")
    : "<li>load was not reported</li>";
  const jiraRows = !jira.configured
    ? `<tr><td colspan="4">${escapeHtml(jira.reason)}</td></tr>`
    : jira.reason
      ? `<tr><td colspan="4">${escapeHtml(jira.reason)}</td></tr>`
      : jira.issues.length
        ? jira.issues.map((issue) => `<tr><td><a href="${escapeHtml(issue.url)}">${escapeHtml(issue.key)}</a></td><td>${escapeHtml(issue.summary)}</td><td>${escapeHtml(issue.status)}</td><td>${escapeHtml(issue.updated)}</td></tr>`).join("")
        : `<tr><td colspan="4">No open issues.</td></tr>`;
  const draftCards = status.drafts.length
    ? status.drafts.map((draft) => `
<article class="draft">
  <h3>${escapeHtml(draft.file)}</h3>
  <p>${escapeHtml(draft.when)} · ${escapeHtml(draft.kind)} · ${escapeHtml(draft.conversation)}</p>
  <pre>${escapeHtml(draft.message)}</pre>
  <button type="button" data-draft="${escapeHtml(draft.file)}">Mark reviewed</button>
</article>`).join("")
    : "<p>No drafts waiting for review.</p>";
  const flagRows = (status.flags ?? []).length
    ? status.flags.map((row) => `<tr><td>${escapeHtml(row.status)}</td><td>${escapeHtml(row.kind)}</td><td>${escapeHtml(row.title)}</td><td>${escapeHtml(row.id)}</td></tr>`).join("")
    : `<tr><td colspan="4">No open flags.</td></tr>`;
  const proposalRows = (status.proposals ?? []).length
    ? status.proposals.map((row) => `<tr><td>${escapeHtml(row.id)}</td><td>${escapeHtml(row.target || "-")}</td><td>${escapeHtml(row.title)}</td></tr>`).join("")
    : `<tr><td colspan="3">No pending proposals.</td></tr>`;

  return `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <title>kafka-sre dashboard</title>
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <style>
    :root { color-scheme: light dark; font-family: ui-sans-serif, system-ui, sans-serif; }
    body { margin: 1.5rem; line-height: 1.4; }
    h1, h2 { margin: 0 0 .75rem; }
    section { margin: 0 0 1.5rem; padding: 1rem; border: 1px solid color-mix(in srgb, CanvasText 20%, transparent); border-radius: .5rem; }
    table { width: 100%; border-collapse: collapse; }
    th, td { text-align: left; vertical-align: top; padding: .35rem .5rem; border-bottom: 1px solid color-mix(in srgb, CanvasText 15%, transparent); }
    pre { white-space: pre-wrap; word-break: break-word; }
    .meta { opacity: .75; margin-bottom: 1rem; }
    .ok { color: #0a7; }
    .bad { color: #c33; }
    button { cursor: pointer; }
  </style>
</head>
<body>
  <h1>kafka-sre dashboard</h1>
  <p class="meta">Updated ${escapeHtml(status.when)}. Loopback only. Refreshes every 15s.</p>

  <section>
    <h2>Harness</h2>
    <ul>
      <li>Node ${escapeHtml(harness.node)}</li>
      <li>clusters.json: ${escapeHtml(harness.clusters)}</li>
      <li>schedules.json: ${escapeHtml(harness.schedules)}</li>
      <li>.state/schedules.json: ${escapeHtml(harness.state)}</li>
      <li>memory/: ${escapeHtml(harness.memory)}</li>
      <li>outbox/: ${escapeHtml(harness.outbox)}</li>
      <li>SLACK_TOKEN: ${harness.slackToken ? "set" : "unset"}</li>
      <li>kubectl: ${harness.kubectl ? "on PATH" : "missing"}</li>
    </ul>
  </section>

  <section>
    <h2>Models</h2>
    <p>${models.configured ? escapeHtml(models.reason || `Configured ${models.model}${models.present ? " is listed." : "."}`) : escapeHtml(models.reason)}</p>
    <h3>Available</h3>
    <ul>${modelList}</ul>
    <h3>Load</h3>
    <ul>${loadList}</ul>
  </section>

  <section>
    <h2>Environment loops</h2>
    <table>
      <thead><tr><th>Environment</th><th>Trust</th><th>Schedule</th><th>Last success</th><th>Due</th><th>Last action</th></tr></thead>
      <tbody>${loopRows}</tbody>
    </table>
  </section>

  <section>
    <h2>Open Jiras</h2>
    <table>
      <thead><tr><th>Key</th><th>Summary</th><th>Status</th><th>Updated</th></tr></thead>
      <tbody>${jiraRows}</tbody>
    </table>
  </section>

  <section>
    <h2>Knowledge flags</h2>
    <table>
      <thead><tr><th>Status</th><th>Kind</th><th>Title</th><th>Id</th></tr></thead>
      <tbody>${flagRows}</tbody>
    </table>
    <h3>Proposals</h3>
    <table>
      <thead><tr><th>Id</th><th>Target</th><th>Title</th></tr></thead>
      <tbody>${proposalRows}</tbody>
    </table>
    <p class="meta">Accept a proposal from the CLI: <code>node src/cli.mjs memory accept &lt;id&gt;</code></p>
  </section>

  <section>
    <h2>Slack drafts</h2>
    ${draftCards}
  </section>

  <script>
    async function refresh() {
      try {
        const response = await fetch("/api/status", { cache: "no-store" });
        if (!response.ok) return;
        location.reload();
      } catch {}
    }
    setInterval(refresh, 15000);
    document.querySelectorAll("button[data-draft]").forEach((button) => {
      button.addEventListener("click", async () => {
        const file = button.getAttribute("data-draft");
        const response = await fetch("/api/review", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ file }),
        });
        if (response.ok) location.reload();
        else button.textContent = "Review failed";
      });
    });
  </script>
</body>
</html>`;
}

export function createDashboardServer(options) {
  const host = options.host || "127.0.0.1";
  if (host !== "127.0.0.1" && host !== "localhost" && host !== "::1") {
    throw new Error("Dashboard binds only to loopback.");
  }
  const paths = options.paths;
  const server = http.createServer(async (req, res) => {
    try {
      const url = new URL(req.url || "/", `http://${host}`);
      if (req.method === "GET" && (url.pathname === "/" || url.pathname === "/index.html")) {
        const status = await collectStatus({ ...paths, now: options.now?.() ?? new Date(), env: options.env, fetchImpl: options.fetchImpl });
        const body = renderDashboard(status);
        res.writeHead(200, { "content-type": "text/html; charset=utf-8", "cache-control": "no-store" });
        res.end(body);
        return;
      }
      if (req.method === "GET" && url.pathname === "/api/status") {
        const status = await collectStatus({ ...paths, now: options.now?.() ?? new Date(), env: options.env, fetchImpl: options.fetchImpl });
        res.writeHead(200, { "content-type": "application/json; charset=utf-8", "cache-control": "no-store" });
        res.end(JSON.stringify(status));
        return;
      }
      if (req.method === "POST" && url.pathname === "/api/review") {
        const chunks = [];
        for await (const chunk of req) chunks.push(chunk);
        let body;
        try {
          body = JSON.parse(Buffer.concat(chunks).toString("utf8") || "{}");
        } catch {
          res.writeHead(400, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: false, reason: "invalid json" }));
          return;
        }
        try {
          await markSlackReviewed(paths.outboxPath, body.file);
          res.writeHead(200, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: true }));
        } catch (error) {
          res.writeHead(400, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: false, reason: error.message || "review failed" }));
        }
        return;
      }
      res.writeHead(404, { "content-type": "text/plain" });
      res.end("not found");
    } catch (error) {
      res.writeHead(500, { "content-type": "text/plain" });
      res.end(error.message || "error");
    }
  });
  return server;
}

export async function listenDashboard(options) {
  const host = options.host || "127.0.0.1";
  const port = Number(options.port || 4173);
  if (!Number.isFinite(port) || port < 1 || port > 65535) throw new Error("Dashboard port is invalid.");
  const server = createDashboardServer(options);
  await new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(port, host, resolve);
  });
  return server;
}
