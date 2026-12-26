import { createHash } from "node:crypto";
import { access, readdir, readFile, stat, writeFile } from "node:fs/promises";
import http from "node:http";
import { userInfo } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { deliver } from "./channels.mjs";
import { loadJson, resolveCluster } from "./clusters.mjs";
import { runConnect } from "./connect.mjs";
import { listEnvironments } from "./environments.mjs";
import { buildBundle, fetchTrace, namespaceFor } from "./bundle.mjs";
import { buildDebugPrompt, debugUrl, loadDebugConfig } from "./debug.mjs";
import { AGENT_PRESETS, launchDig, loadAgentConfig, loadDigConfig } from "./dig.mjs";
import { DEFAULT_DEBUG_PREFACE } from "./debug.mjs";
import { briefTokenBudget, environmentProfile, modelRequestOptions, probeEnv, resolveLlm, summarizeOptions, writeSelection } from "./models.mjs";
import { loadSlackConfig } from "./slack-source.mjs";
import { diffFindings, findingCause, groupFamilies, groupFindings, normalizeCause, resourceLabel, resourceNameFrom, resourceQualifier, extractFindings, extractSection } from "./findings.mjs";
import { APIS, isLocalModelUrl, modelRequest, summarize } from "./llm.mjs";
import { LoopBusyError, readLoopLock, withLoopLock } from "./lock.mjs";
import {
  appendAck,
  appendAction,
  addAgentNote,
  curateFlags,
  digestSourceHash,
  dismissFlag,
  listActiveAcks,
  listOpenFlags,
  listPendingProposals,
  memoryPaths,
  appendNoteEvent,
  listOpenNotes,
  parseAgentNotes,
  promoteNote,
  readAgent,
  readJournal,
  frameUntrustedMemory,
  readDigests,
  readRecentActions,
  outboundNoteText,
  shownReason,
  writeAgentNotes,
  writeDigest,
} from "./memory.mjs";
import { holdsClearCredential, scrubText } from "./scrub.mjs";
import { evaluateSchedules, resolveSchedules } from "./schedule.mjs";
import { loadFeatures } from "./features.mjs";
import { exportBrief, exportJournalBrief } from "./briefs.mjs";
import { AUTO_BRIEF_CHOICES, autoBriefLabel, autoBriefStatus, autoBriefStep, loadAutoBriefDefault, normalizeInterval, startAutoBrief, writeAutoBrief } from "./auto-brief.mjs";
import { collectKnowledge, readKnowledgeFile, renderKnowledgePage } from "./knowledge-page.mjs";
import { collectEvals, parseEvalQuery, renderEvalChip, renderEvalsPage } from "./evals-page.mjs";
import { dismissDreamItem } from "./memory-dream.mjs";
import { FRIENDLY_STYLE } from "./style.mjs";
import { loopProblems } from "./loops.mjs";
import { hasChecks, readStateBrief, STATE_BRIEF_SYSTEM_PROMPT, stateFingerprint, statePacket, writeStateBrief } from "./state-brief.mjs";
import { formatWarsaw, isOverdue, nextDueAt, relativeAge, warsawClock } from "./time.mjs";
import { measuredParts, triage } from "./triage.mjs";
import { hasUnsafeProposalsOrClaims, sanitizeNoteTakerProse } from "./prose-gate.mjs";
import { resolveVerifierUrl } from "./verifier.mjs";
import { OPTIONS_DRAWER_SCRIPT, OPTIONS_DRAWER_STYLE, OPTIONS_OPEN_BUTTON, OPTIONS_ROUTE, renderOptionsDrawer, scoreOptionsRequest, validateOptionsBody } from "./options-drawer.mjs";

const DEFAULT_JQL = "assignee = currentUser() AND resolution = Unresolved ORDER BY updated DESC";
const DRAFT_NAME = /^slack-[A-Za-z0-9]+-[0-9.]+\.md$/;
// A triage report's file name, as channels.mjs writes it: <cluster>-<playbook>-<stamp>.md.
const REPORT_NAME = /^[A-Za-z0-9][A-Za-z0-9._-]*\.md$/;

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
    return { configured: false, reason: "LOCAL_LLM_BASE_URL is unset.", model, present: false, models: [] };
  }
  if (!isLocalModelUrl(baseUrl) && env.LOCAL_LLM_ALLOW_REMOTE !== "1") {
    return { configured: true, reason: "Model URL is not on this machine.", model, present: false, models: [] };
  }
  const api = APIS.includes(env.LOCAL_LLM_API) ? env.LOCAL_LLM_API : "openai";
  const remote = !isLocalModelUrl(baseUrl);
  const request = modelRequest(api, baseUrl, env.LOCAL_LLM_API_KEY || "", "models");
  let models = [];
  let reason = "";
  try {
    const response = await fetchImpl(request.url, {
      headers: request.headers,
      redirect: "error",
      signal: AbortSignal.timeout(5_000),
    });
    if (!response.ok) {
      return { configured: true, reason: `Models HTTP ${response.status}.`, model, present: false, models: [] };
    }
    const body = await response.json();
    models = (body?.data ?? []).map((item) => item.id).filter(Boolean);
  } catch {
    return { configured: true, reason: "Local model was not reached.", model, present: false, models: [] };
  }
  const present = models.includes(model);
  if (!present) reason = `Configured model ${model} is absent from /models.`;
  return {
    configured: true,
    reason: reason || (models.length ? "" : "No models were listed."),
    model,
    present,
    models,
    api,
    remote,
  };
}

// green: the server answered and the configured model is one it lists.
// red: it is configured but something is wrong (not reached, an HTTP error such
// as a missing or wrong API key, a URL that is not on this machine, or the
// configured model not being listed). gray: no model is configured at all,
// which is a choice, not a failure. `detail` is why, for the hover text.
export function modelState(models) {
  if (!models?.configured) {
    return { state: "unconfigured", label: "No model configured", detail: models?.reason || "LOCAL_LLM_BASE_URL is unset." };
  }
  if (models.present) {
    return {
      state: "ok",
      label: models.model,
      detail: models.remote ? "Listed by the model server. It is not on this machine: what the ✦ buttons send it leaves this machine." : "Listed by the model server.",
    };
  }
  return { state: "bad", label: models.model, detail: models.reason || "The configured model is not listed." };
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


// Pull the bullet lines out from under one "## <Heading>" in a triage/health
// report's own markdown, stopping at the next heading. Pure and synchronous.
export { extractFindings, extractSection };

// Pull the "## Findings" bullet lines out of a triage/health report's own
// markdown. Pure and synchronous so it is testable without touching disk.

const FINDING_CATEGORIES = [
  [/^KafkaConnector /, "KafkaConnector task(s) not ready"],
  [/^KafkaConnect /, "KafkaConnect cluster(s) not ready"],
  [/^Kafka /, "Kafka cluster(s) not ready"],
  [/^Pod /, "pod(s) not ready"],
  [/^Disk /, "broker disk(s) low on space"],
  [/^Warning /, "Warning event(s)"],
];

function categorizeFinding(line) {
  for (const [pattern, label] of FINDING_CATEGORIES) {
    if (pattern.test(line)) return label;
  }
  return "other finding(s)";
}

// A one-sentence rollup, e.g. "32 findings: 30 KafkaConnector task(s) not
// ready, 2 pod(s) not ready." Pure and testable without disk access.
export function summarizeFindingLines(findings) {
  if (!findings || findings.length === 0) return "";
  const counts = new Map();
  for (const line of findings) {
    const label = categorizeFinding(line);
    counts.set(label, (counts.get(label) ?? 0) + 1);
  }
  const parts = [...counts.entries()].map(([label, count]) => `${count} ${label}`);
  return `${findings.length} finding${findings.length === 1 ? "" : "s"}: ${parts.join(", ")}.`;
}

// What a note on a finding is about: the resource, with its Connect cluster when
// there is one, since the name alone can be two connectors.
export function findingNoteLabel(line) {
  const label = resourceLabel(line);
  return label === String(line ?? "") ? oneLineText(line, 100) : label;
}

function oneLineText(text, max) {
  const flat = String(text ?? "").replace(/\s+/g, " ").trim();
  return flat.length > max ? `${flat.slice(0, max)}…` : flat;
}

async function readReportText(file) {
  if (!file) return "";
  try {
    return await readFile(file, "utf8");
  } catch {
    return "";
  }
}

async function readFindingsFromReport(file) {
  return extractFindings(await readReportText(file));
}

// Run the same read-only triage path as `node src/cli.mjs health --cluster
// <name>`, triggered from the dashboard instead of a terminal. The cluster
// name is validated against config/clusters.json by triage()/resolveCluster()
// before any kubectl call is built, so an unknown name fails closed with no
// read attempted. Trust level is not consulted: a plain `kubectl get` is
// allowed at every trust level, the same as the CLI command it mirrors.
//
// noLlm defaults to true here, unlike the CLI's `health` command. A page the
// operator is actively looking at should not block on a local model that may
// legitimately take minutes on a large observation packet (src/llm.mjs's own
// 30s abort bounds a single model call, but a human waiting on a button
// click should not eat even that by default). Pass { noLlm: false } to opt
// into the model from the dashboard, same report shape either way.
export async function runHealthCheck(options) {
  const { lockPath } = options;
  return withLoopLock(lockPath, "dashboard check", () => runHealthCheckUnlocked(options), { environment: String(options.cluster ?? "") });
}

async function runHealthCheckUnlocked(options) {
  const { cluster, configPath, outboxPath, memoryPath, now, execImpl, connectExecImpl, fetchImpl, llm, noLlm = true } = options;
  if (!cluster || typeof cluster !== "string") throw new Error("cluster is required.");
  const config = await loadJson(configPath);
  const report = await triage({
    source: "dashboard",
    cluster,
    text: "Dashboard-triggered health check.",
    playbook: "strimzi-health",
  }, {
    config,
    noLlm,
    probeRegistry: true,
    now: now ?? new Date(),
    execImpl,
    connectExecImpl,
    fetchImpl,
    llm,
  });
  const results = await deliver(report, { targets: ["local"], outbox: outboxPath });
  const local = results.find((result) => result.target === "local");
  const summary = `${report.playbook} ${report.clusterRead} findings ${report.findings.length}`;
  try {
    await appendAction(memoryPath, {
      kind: "health",
      source: "dashboard",
      environment: report.cluster,
      ok: report.clusterRead !== "unread",
      measured: measuredParts(report),
      summary,
      ref: local?.file || "",
      verifier: report.verification,
    }, now ?? new Date());
  } catch {
    // Memory is best-effort from the dashboard, same as from the CLI.
  }
  return report;
}

// The checks recorded for one environment, newest first: health runs, ticks
// and dashboard checks alike, each with the report it wrote.
// Only a full read counts: a loop that checks less (connectors, pods, ...) must
// not stand for the environment, or its one section would replace the whole
// picture. Rows from before loops had a check have none, and are full.
const isFullCheck = (row) => !row.check || row.check === "health";

function checksFor(actions, environment) {
  return actions
    .filter((row) => (row.kind === "health" || row.kind === "tick") && row.environment === environment && isFullCheck(row))
    .reverse();
}

// What one loop wrote, newest first.
function loopChecksFor(actions, scheduleId) {
  return actions.filter((row) => row.kind === "tick" && row.schedule === scheduleId).reverse();
}

// Every report a cause or finding of an environment may be in, newest first:
// the latest full check, then the latest of each narrower loop. Copy, Dig and a
// note look through these in turn, so a finding a connectors loop made can be
// handed on like any other.
function reportRowsFor(actions, environment) {
  const rows = [];
  const full = checksFor(actions, environment)[0];
  if (full?.ref) rows.push(full);
  const seen = new Set();
  for (const row of [...actions].reverse()) {
    if (row.kind !== "tick" || row.environment !== environment || isFullCheck(row) || !row.schedule || seen.has(row.schedule)) continue;
    seen.add(row.schedule);
    if (row.ref) rows.push(row);
  }
  return rows;
}

// The report a check wrote, by file name, when it is in the outbox. A report
// written somewhere else (a test, an --outbox elsewhere) is not linked.
function reportName(ref, outboxPath) {
  if (!ref || !outboxPath) return "";
  const root = path.resolve(outboxPath);
  const file = path.resolve(ref);
  return path.dirname(file) === root && REPORT_NAME.test(path.basename(file)) ? path.basename(file) : "";
}

// Rounded up to the minute: a schedule due at 06:59:00.6 runs at the first
// tick on or after it, which is the 07:00 tick, not "06:59".
function ceilMinute(date) {
  const ms = 60_000;
  return new Date(Math.ceil(date.getTime() / ms) * ms);
}

const SRC_DIR = path.dirname(fileURLToPath(import.meta.url));

// Whether the code this dashboard is running is older than the code on disk.
// A long-running dashboard keeps the code it started with, so after a change
// it can serve a page that disagrees with what tick does, or fail outright.
export async function codeFreshness(startedAt, srcDir = SRC_DIR) {
  if (!startedAt) return { stale: false, changedAt: "" };
  let newest = 0;
  try {
    for (const name of await readdir(srcDir)) {
      if (!name.endsWith(".mjs")) continue;
      newest = Math.max(newest, (await stat(path.join(srcDir, name))).mtimeMs);
    }
  } catch {
    return { stale: false, changedAt: "" };
  }
  return newest > startedAt.getTime()
    ? { stale: true, changedAt: new Date(newest).toISOString() }
    : { stale: false, changedAt: "" };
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
  const schedules = resolveSchedules(schedulesFile.ok ? (schedulesFile.value.schedules ?? []) : [], environments);
  const state = stateFile.ok ? stateFile.value : {};
  // Judged per schedule: one malformed entry shows as an error on its own row
  // instead of failing the whole page.
  // A loop with no clock ("after") is started by another loop, not by time, so it
  // is never due and is not judged by a clock.
  const evaluated = evaluateSchedules(schedules.filter((schedule) => !schedule.after), state, now);
  const dueIds = new Set(evaluated.due.map((item) => item.id));
  const scheduleErrors = new Map(evaluated.errors.map((item) => [item.id, item.error]));
  for (const [id, message] of loopProblems(schedules)) scheduleErrors.set(id, message);
  const actions = memoryPath && await readable(memoryPath)
    ? await readRecentActions(memoryPath, 100)
    : [];

  const acks = memoryPath && await readable(memoryPath) ? await listActiveAcks(memoryPath, now).catch(() => []) : [];
  const ackFor = new Map(acks.map((row) => [`${row.environment}\u0000${row.key}`, row]));
  const loopLock = await readLoopLock(options.lockPath, { now });

  const lastOf = (row) => (row ? { at: row.at, summary: row.summary, ok: row.ok !== false, ref: row.ref || "" } : null);
  const loops = [];
  for (const environment of environments) {
    const checks = checksFor(actions, environment.name);
    const latest = checks[0] ?? null;
    // The check before it that actually read the cluster, to diff against.
    const previous = checks.slice(1).find((row) => row.ok !== false && row.ref && row.ref !== latest?.ref) ?? null;
    const base = {
      environment: environment.name,
      trust: environment.trust,
      last: lastOf(latest),
      previous: previous ? { at: previous.at, ref: previous.ref } : null,
      running: Boolean(loopLock && loopLock.environment === environment.name),
    };
    const linked = schedules.filter((schedule) => schedule.cluster === environment.name);
    if (linked.length === 0) {
      loops.push({ ...base, scheduleId: "", lastSuccess: "", due: false });
      continue;
    }
    for (const schedule of linked) {
      const check = typeof schedule.check === "string" ? schedule.check : "health";
      const partial = check !== "health";
      const triggered = Boolean(schedule.after);
      const scheduleError = scheduleErrors.get(schedule.id) || "";
      // A loop that reads less, or that waits to be set off, shows its own last
      // report. A full loop shows the environment's latest full check, as before.
      const own = partial || triggered ? loopChecksFor(actions, schedule.id) : null;
      const ownPrevious = own ? own.slice(1).find((row) => row.ok !== false && row.ref && row.ref !== own[0]?.ref) ?? null : null;
      const lastSuccess = triggered ? (own?.find((row) => row.ok !== false)?.at ?? "") : (state[schedule.id] || "");
      const clock = triggered
        ? `after ${schedule.after}${schedule.when ? ` (${schedule.when})` : ""}`
        : schedule.every ? `every ${schedule.every}` : `daily ${schedule.dailyAt}`;
      const row = {
        ...base,
        last: own ? lastOf(own[0] ?? null) : (base.last ? { ...base.last } : null),
        previous: own ? (ownPrevious ? { at: ownPrevious.at, ref: ownPrevious.ref } : null) : base.previous,
        scheduleId: schedule.id,
        check,
        partial,
        after: schedule.after || "",
        alert: Boolean(schedule.alert),
        cadence: `${clock}${partial ? ` · ${check}` : ""}`,
        lastSuccess,
        due: triggered ? false : dueIds.has(schedule.id),
        scheduleError,
      };
      if (!scheduleError && !triggered) {
        row.nextAt = ceilMinute(nextDueAt(schedule, lastSuccess || null, now)).toISOString();
        row.overdue = isOverdue(schedule, lastSuccess || null, now);
      }
      // A tick holds the lock without naming an environment: it is running
      // whatever is due.
      if (loopLock && !loopLock.environment && loopLock.owner === "tick" && row.due) row.running = true;
      loops.push(row);
    }
  }

  // Read the latest report's own Findings section for each loop that has one
  // on disk, group it by cause, apply acknowledgements, and diff it against the
  // previous check. Best-effort: a missing or unreadable report just means no
  // list, and the row falls back to the count in the action summary.
  const reports = new Map();
  const partsOf = (ref) => {
    if (!reports.has(ref)) {
      reports.set(ref, readReportText(ref).then((text) => ({
        findings: extractFindings(text),
        proposals: extractSection(text, "## Proposed actions"),
        // What the check could not look at; only the disk notes are surfaced on the row.
        diskNotes: extractSection(text, "## Not checked").filter((line) => /disk/i.test(line)),
      })));
    }
    return reports.get(ref);
  };
  const findingsIn = async (ref) => (await partsOf(ref)).findings;
  await Promise.all(loops.map(async (loop) => {
    if (!loop.last?.ref) return;
    const parts = await partsOf(loop.last.ref);
    const findings = parts.findings;
    loop.last.findings = findings;
    loop.last.proposals = parts.proposals;
    loop.last.diskNotes = parts.diskNotes;
    loop.last.report = reportName(loop.last.ref, outboxPath);
    loop.last.groups = groupFindings(findings).map((group) => {
      const ack = ackFor.get(`${loop.environment}\u0000${group.key}`) ?? null;
      return { ...group, ack: ack ? { by: ack.by, reason: ack.reason, until: ack.until, at: ack.at } : null };
    });
    loop.last.activeCount = loop.last.groups.filter((group) => !group.ack).reduce((sum, group) => sum + group.lines.length, 0);
    loop.last.acknowledgedCount = findings.length - loop.last.activeCount;
    if (loop.last.ok && loop.previous?.ref) {
      const before = await findingsIn(loop.previous.ref);
      const diff = diffFindings(findings, before);
      loop.last.added = diff.added;
      loop.last.resolved = diff.resolved;
    }
  }));

  const featureSettings = await loadFeatures(featuresPathFor(options));
  const knowledgeOn = featureSettings.features.knowledge;
  const dig = await digStatus(digPathFor(options));
  const slack = await slackPollStatus(memoryPath);
  const slackSource = await slackSourceStatus(slackConfigPathFor(options));
  const debug = await debugStatus(debugPathFor(options), options);
  const agents = await agentsStatus(options);
  const llm = await llmStatus(options, env);
  const [models, jira, drafts, kubectl, flags, proposals] = await Promise.all([
    probeModels(llm.profile ? probeEnv(llm.profile) : {}, fetchImpl),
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
    dig,
    debug,
    agents,
    llm: {
      options: llm.profiles.map((profile) => ({ name: profile.name, label: profile.label, model: profile.model, ...(profile.preview === true ? { preview: true } : {}) })),
      // Only present when a preview model is one the harness would call.
      ...(previewModelsInUse(llm).length > 0 ? { preview: true, previewModels: previewModelsInUse(llm) } : {}),
      selected: llm.profile?.name ?? "",
      available: Boolean(llm.profile) && !llm.error,
      how: llm.config?.mode === "hybrid"
        ? `hybrid: an ordinary summary tries ${llm.config.remote} first, and a private call stays on ${llm.config.local}`
        : llm.how,
      error: llm.error,
      mode: llm.config?.mode === "hybrid" ? "hybrid" : "single",
      local: llm.config?.mode === "hybrid" ? llm.config.local : "",
      remote: llm.config?.mode === "hybrid" ? llm.config.remote : "",
    },
    features: featureSettings.features,
    featuresError: featureSettings.error,
    stateBrief: await stateBriefStatus(stateBriefPathFor(options), loops),
    autoBrief: await autoBriefInfo(options, now),
    digests: knowledgeOn ? await digestsStatus(memoryPath, [...new Set(loops.map((loop) => loop.environment))], now) : [],
    slack,
    slackSource,
    drafts,
    flags: knowledgeOn ? flags : [],
    proposals: knowledgeOn ? proposals : [],
    connectableEnvironments: environments.filter((environment) => environment.connect).map((environment) => environment.name),
    loopLock,
    code: await codeFreshness(options.startedAt),
    ...(knowledgeOn ? await recentKnowledge(memoryPath, "", now) : { decisions: [], notes: [] }),
  };
}

// The latest decisions and notes, newest first, for the Knowledge card.
export async function recentKnowledge(memoryPath, scope = "", now = new Date()) {
  if (!memoryPath || !(await readable(memoryPath))) return { decisions: [], notes: [] };
  try {
    const paths = memoryPaths(memoryPath);
    const decisions = await readJournal(paths.decisions);
    const notes = await listOpenNotes(memoryPath, now);
    // With a scope, only what applies to that environment: its own, and what names
    // no environment. Without one, everything, newest first.
    const applies = (row) => !scope || !row.environment || row.environment === scope;
    return {
      decisions: decisions.filter(applies).slice(-5).reverse(),
      notes: notes.filter(applies).slice(-5).reverse().map((note) => ({ ...note, text: outboundNoteText(note) })),
    };
  } catch {
    return { decisions: [], notes: [] };
  }
}

// Run the operator's own connect command for one environment (see
// connect.mjs) and record it in memory the same way a health check is, so
// "it worked" or "it didn't" shows up in the action log either way.
export async function runConnectAction(options) {
  return withLoopLock(options.lockPath, "dashboard connect", () => runConnectActionUnlocked(options), { environment: String(options.cluster ?? "") });
}

async function runConnectActionUnlocked(options) {
  const { cluster, configPath, memoryPath, now } = options;
  if (!cluster || typeof cluster !== "string") throw new Error("cluster is required.");
  const config = await loadJson(configPath);
  const environment = resolveCluster(config, cluster);
  const result = await runConnect(environment, options.execImpl);
  try {
    await appendAction(memoryPath, {
      kind: "connect",
      source: "dashboard",
      environment: environment.name,
      ok: result.ok,
      summary: result.ok ? "connect ok" : "connect failed",
      ref: "",
    }, now ?? new Date());
  } catch {
    // Memory is best-effort from the dashboard, same as elsewhere.
  }
  return result;
}

const MAX_NOTE = 2000;

function oneLine(text, max) {
  const flat = String(text ?? "").replace(/\s+/g, " ").trim();
  return flat.length > max ? `${flat.slice(0, max)}…` : flat;
}

// The parser lives with the notes, in memory.mjs; the dashboard has always exported it.
export { parseAgentNotes };

async function assertKnownEnvironment(configPath, environment) {
  if (!environment || environment === "*") return "";
  const environments = listEnvironments(await loadJson(configPath));
  if (!environments.some((entry) => entry.name === environment)) {
    const known = environments.map((entry) => entry.name).join(", ") || "(none)";
    throw new Error(`Unknown environment "${environment}". Known environments: ${known}.`);
  }
  return environment;
}

// A note the operator leaves from the page about one finding. It is kept for that
// environment and goes along when one of the environment's causes is handed to
// an agent (see recentKnowledge). The resource and the text are checked apart,
// so a resource named password, token or secret is not itself a credential.
// The joined note is then masked the same way a later export masks it: ordinary
// prose after that label stays, and a value that is only a secret once the two
// sit together is hidden. A clear credential is refused and nothing is written,
// because this file would be the only copy. Too long is refused, not cut.
const NOTE_NOT_SAVED = "This note was not saved because it contains a credential. Remove it and save again. The text is still in the form.";

export async function recordNote(options) {
  const { memoryPath, configPath, now } = options;
  if (!memoryPath) throw new Error("Memory is not configured.");
  const text = String(options.text ?? "").trim();
  const resource = String(options.resource ?? "").replace(/\s+/g, " ").trim();
  if (!text) throw new Error("A note needs text.");
  if (resource.length > 200) throw new Error("A note's resource is at most 200 characters.");
  const composed = resource ? `${resource}: ${text}` : text;
  if (composed.length > MAX_NOTE) throw new Error(`A note, with the resource it is about, is at most ${MAX_NOTE} characters.`);
  const environment = await assertKnownEnvironment(configPath, options.environment);
  if (holdsClearCredential(resource) || holdsClearCredential(text)) throw new Error(NOTE_NOT_SAVED);
  const note = resource ? `${resource}: ${text}` : text;
  // The resource was checked apart from the text. Only that provenance keeps
  // ordinary words after a label the scrubber would otherwise hide.
  const labeled = /^(password|token|secret)$/.test(resource);
  await addAgentNote(memoryPath, note, now ?? new Date(), { environment, until: options.until, labeled });
  return { environment };
}

// Who acknowledged something: the OS account the dashboard runs as. This is a
// loopback-only page on one machine, so that is the person at the keyboard.
function operatorName() {
  try {
    return process.env.USER || userInfo().username || "";
  } catch {
    return process.env.USER || "";
  }
}

// Acknowledge one cause in one environment ("known, owned upstream"), or lift
// that. Recorded in memory/acks.jsonl and in the action log, so it is clear who
// did it and why. It expires after `days` (7 by default, 30 at most).
export async function recordAck(options) {
  const { memoryPath, configPath, environment, key, label, reason, days, now, lift = false } = options;
  if (!memoryPath) throw new Error("Memory is not configured.");
  if (!environment || environment === "*") throw new Error("An acknowledgement is for one environment.");
  await assertKnownEnvironment(configPath, environment);
  const cleanKey = String(key ?? "").trim();
  if (!cleanKey || cleanKey.length > 600) throw new Error("An acknowledgement needs a cause of at most 600 characters.");
  if (String(reason ?? "").length > MAX_NOTE) throw new Error(`A reason is at most ${MAX_NOTE} characters.`);
  const when = now ?? new Date();
  const by = operatorName();
  const entry = await appendAck(memoryPath, {
    action: lift ? "unack" : "ack", environment, key: cleanKey, label, reason, days, by,
  }, when);
  try {
    await appendAction(memoryPath, {
      kind: lift ? "unack" : "ack",
      source: "dashboard",
      environment,
      ok: true,
      summary: `${lift ? "lifted acknowledgement of" : "acknowledged"} ${oneLine(label || cleanKey, 160)}`,
      ref: "",
    }, when);
  } catch {
    // The acknowledgement itself is recorded; the action log line is extra.
  }
  return { at: entry.at, until: entry.until ?? "", by: entry.by };
}

// Where the Dig settings live: beside the environments file, unless told.
function digPathFor(paths) {
  if (paths.digPath) return paths.digPath;
  return paths.configPath ? path.join(path.dirname(paths.configPath), "dig.json") : "";
}

// Whether the Dig button is offered, and what it would run. A config that is
// there but wrong turns the button off and says why, rather than failing on click.
async function digStatus(file) {
  if (!file) return { enabled: false };
  try {
    const config = await loadDigConfig(file);
    return config ? { enabled: true, label: config.label, command: config.command, directory: config.directory } : { enabled: false };
  } catch (error) {
    return { enabled: false, reason: error.message };
  }
}

// The Slack poller's last recorded run, from the action log: when, whether it
// worked, and what it said. null when no poll is recorded. The poller is a
// command someone has to start, and it can fail on an expired token, so the
// page has to say which of those it is rather than show an empty list.
async function slackPollStatus(memoryPath) {
  if (!memoryPath || !(await readable(memoryPath))) return null;
  const polls = (await readRecentActions(memoryPath, 1000)).filter((action) => action.kind === "slack");
  const last = polls.at(-1);
  if (!last) return null;
  return { at: last.at, ok: last.ok !== false, summary: String(last.summary ?? "") };
}

// The words a model wrote can be copied with one small button beside them. The
// button copies only the model's text, from the element marked data-answer-text
// inside the nearest element marked data-answer.
const COPY_ICON = '<svg viewBox="0 0 16 16" width="14" height="14" aria-hidden="true" fill="none" stroke="currentColor" stroke-width="1.5"><rect x="5.5" y="5.5" width="8" height="8" rx="1.5"/><path d="M10.5 3.5v-1a1 1 0 0 0-1-1h-7a1 1 0 0 0-1 1v7a1 1 0 0 0 1 1h1"/></svg>';
const COPY_ANSWER_BUTTON = `<button type="button" class="icon-btn copy-answer-btn" aria-label="Copy to clipboard" title="Copy to clipboard">${COPY_ICON}</button>`;
// The same words as Markdown: a heading, the text, and a line saying a model wrote it, so it
// can be pasted into a ticket, a pull request or a chat with its origin attached.
const COPY_MD_ICON = "M↓";
const COPY_MD_BUTTON = `<button type="button" class="icon-btn copy-md-btn" aria-label="Copy as Markdown" title="Copy as Markdown, with a heading and a line saying a model wrote it">${COPY_MD_ICON}</button>`;
const COPY_BUTTONS = `${COPY_ANSWER_BUTTON}${COPY_MD_BUTTON}`;

// A briefing that was written is also kept as a dated Markdown file in outbox/briefs/.
// Not being able to keep the file never fails the briefing: the page has it either way.
async function keepBrief(outboxPath, brief) {
  try {
    const kept = await exportBrief(outboxPath, brief);
    return kept.written ? path.basename(kept.file) : "";
  } catch {
    return "";
  }
}

// An automatic briefing is kept in the journal, in the folder of the day it was written.
async function keepJournalBrief(outboxPath, brief) {
  try {
    const kept = await exportJournalBrief(outboxPath, brief);
    return kept.written ? path.basename(kept.file) : "";
  } catch {
    return "";
  }
}

// Where the auto-brief choice is kept, beside the other state, and what the page is told of it.
function autoBriefPathFor(paths) {
  return paths.autoBriefPath || (paths.statePath ? path.join(path.dirname(paths.statePath), "auto-brief.json") : "");
}

async function autoBriefInfo(paths, now) {
  const fallback = await loadAutoBriefDefault(featuresPathFor(paths));
  return autoBriefStatus({ file: autoBriefPathFor(paths), defaultInterval: fallback.interval, defaultError: fallback.error, now });
}

// Where the dashboard's feature settings are: beside the environments file, unless told.
function featuresPathFor(paths) {
  if (paths.featuresPath) return paths.featuresPath;
  return paths.configPath ? path.join(path.dirname(paths.configPath), "dashboard.json") : "";
}

// The routes that belong to the Knowledge feature. With it off they answer 404 and do nothing.
const NOTE_ROUTES = new Set(["/api/note-archive", "/api/note-restore", "/api/note-promote"]);
const KNOWLEDGE_ROUTES = new Set(["/api/note-archive", "/api/note-restore", "/api/note-promote", "/api/note", "/api/dismiss", "/api/dream-dismiss", "/api/curate", "/api/suggest-note", "/api/digest", "/api/tidy-notes", "/api/tidy-apply"]);

// The briefing on the environments' state, kept beside the other state files, and
// whether the checks still say what it was written from.
function stateBriefPathFor(paths) {
  return paths.stateBriefPath || (paths.statePath ? path.join(path.dirname(paths.statePath), "state-brief.json") : "");
}

async function stateBriefStatus(file, loops) {
  const stored = await readStateBrief(file);
  return stored ? { at: stored.at, text: stored.text, model: stored.model, fresh: stored.fingerprint === stateFingerprint(loops) } : null;
}

// Where the models are listed (beside the environments file, unless told) and
// where the choice among them is kept (beside the other state).
function llmPathsFor(paths) {
  return {
    configFile: paths.llmConfigPath || (paths.configPath ? path.join(path.dirname(paths.configPath), "llm.json") : ""),
    stateFile: paths.llmStatePath || (paths.statePath ? path.join(path.dirname(paths.statePath), "llm-selection.json") : ""),
  };
}

// The model in use and the ones to choose from. A config/llm.json that is wrong
// does not break the page: it is reported, and the LOCAL_LLM_* model (the
// fallback) is used meanwhile.
async function llmStatus(paths, env) {
  const { configFile, stateFile } = llmPathsFor(paths);
  try {
    return { ...(await resolveLlm({ configFile, stateFile, env })), error: "" };
  } catch (error) {
    const fallback = environmentProfile(env);
    return { profiles: fallback ? [fallback] : [], profile: fallback, how: "the LOCAL_LLM_* variables", error: error.message || "llm.json is wrong" };
  }
}

// The names of the preview models the harness would call. In single mode that
// is the selected model. Hybrid calls its local and its remote model, whatever
// is selected, so either one being a preview counts.
function previewModelsInUse(llm) {
  if (llm.error) return llm.profile?.preview === true ? [llm.profile.name] : [];
  const called = llm.config?.mode === "hybrid"
    ? [llm.config.local, llm.config.remote].map((name) => llm.profiles.find((profile) => profile.name === name))
    : [llm.profile];
  return called.filter((profile) => profile?.preview === true).map((profile) => profile.name);
}

// The model for a task that the person asked for, or an error that says what is
// missing. These tasks (curating flags, drafting a note, a digest, tidying notes)
// run when a button is pressed, never on their own.
async function modelForTask(paths, env) {
  const llm = await llmStatus(paths, env);
  if (llm.error) throw Object.assign(new Error(`config/llm.json is wrong: ${llm.error}`), { status: 400 });
  if (!llm.profile) throw Object.assign(new Error("No model is configured. Set LOCAL_LLM_BASE_URL in .env, or list models in config/llm.json."), { status: 400 });
  return { ...llm.profile, call: modelRequestOptions(llm) };
}

// What a model task is given: the chosen model's own settings, a longer wait than
// a report summary gets (a person is waiting on purpose, and a big local model
// can take a minute), and the task's own instructions in place of the note-taker
// prompt. The model's own system prompt in llm.json is for report summaries.
// brief, digest, note, and tidy take a token budget from that model: the task's
// taskMaxTokens, then the model's maxTokens, then 1500. Hybrid uses each model's
// own budget. Other callers pass maxTokens themselves (curate still asks for 600).
export function taskModelOptions(profile, { systemPrompt, maxTokens = 600, task, fetchImpl } = {}) {
  const timeoutMs = profile.timeoutMs ?? 120_000;
  const budgetOf = (source) => briefTokenBudget(source?.briefTokens ?? source, task);
  const shared = { systemPrompt, timeoutMs, ...(fetchImpl ? { fetchImpl } : {}) };
  if (task) shared.configurableBudget = true;
  else shared.maxTokens = maxTokens;
  if (profile.call?.mode === "hybrid") {
    const apply = (endpoint) => ({
      ...endpoint,
      ...shared,
      maxTokens: task ? budgetOf(endpoint) : maxTokens,
      timeoutMs: endpoint?.timeoutMs ?? timeoutMs,
    });
    return { mode: "hybrid", local: apply(profile.call.local), remote: apply(profile.call.remote), ...shared };
  }
  return { ...summarizeOptions(profile), ...shared, maxTokens: task ? budgetOf(profile) : maxTokens };
}

// The instructions for a suggested note. It is a draft for a person to edit, so
// it is held to the facts it is given, told to say what it does not know, and
// kept short; it is never saved by itself.
export const NOTE_SYSTEM_PROMPT = "You help an on-call engineer write a short note about one Kafka finding, to be kept with the environment's records and handed to whoever investigates it next. Use only the facts you are given. Say what the finding is in plain words and, only if the recorded context says so, who owns it or whether it is expected. If something is not known, say that it is not known. Do not suggest commands, restarts or changes, and do not invent causes, owners, tickets or dates. At most three sentences." + " " + FRIENDLY_STYLE;

// What the model reads for a note: the finding, the cause as the harness groups
// it, and what has already been recorded for this environment.
export function notePacket({ environment, lines, context = {} }) {
  const out = [
    `Environment: ${environment}`,
    "The finding, as the harness recorded it in the latest check:",
    ...lines.slice(0, 3).map((line) => `- ${oneLineText(line, 600)}`),
    `The cause, as the harness groups it: ${normalizeCause(findingCause(lines[0]))}`,
  ];
  const known = [
    ...(context.decisions ?? []).map((row) => `- Decision (${String(row.at ?? "").slice(0, 10)}): ${oneLineText(`${row.title}: ${row.decision}${row.because ? ` Because ${row.because}` : ""}`, 300)}`),
    ...(context.notes ?? []).map((row) => `- Note (${String(row.at ?? "").slice(0, 10)}): ${oneLineText(outboundNoteText(row), 300)}`),
  ];
  if (known.length) {
    out.push("What has already been recorded for this environment (it may be out of date):");
    out.push(frameUntrustedMemory(known.join("\n"), { label: environment }));
  } else out.push("Nothing has been recorded yet for this environment.");
  out.push("Write the note.");
  return out.join("\n");
}

// All that applies to one environment, oldest first, as far back as a brief reads:
// its own decisions and notes, and those that name none.
const DIGEST_RECORDS = 40;
async function recordsFor(memoryPath, scope, now = new Date()) {
  const paths = memoryPaths(memoryPath);
  const applies = (row) => !row.environment || row.environment === scope;
  return {
    decisions: (await readJournal(paths.decisions)).filter(applies).slice(-DIGEST_RECORDS),
    notes: (await listOpenNotes(memoryPath, now)).filter(applies).slice(-DIGEST_RECORDS),
  };
}

// The instructions for a brief. It condenses; it does not add. A brief is kept
// and handed on with a cause, so it is held to what the records say.
export const DIGEST_SYSTEM_PROMPT = "You condense an operator's recorded decisions and notes about one Kafka environment into a short brief for whoever investigates a problem there next. Use only what the records say. Keep what was decided apart from what was merely noted, and say so when two records disagree. Do not add advice, commands, causes, owners or dates that the records do not give. Write at most six sentences, in short paragraphs with a blank line between them, never one block of text." + " " + FRIENDLY_STYLE;

export function digestPacket({ environment, decisions = [], notes = [] }) {
  const records = [
    "Decisions recorded (oldest first):",
    ...(decisions.length ? decisions.map((row) => `- ${String(row.at ?? "").slice(0, 10)}${row.environment ? ` [${row.environment}]` : " [all environments]"}: ${oneLineText(`${row.title}: ${row.decision}${row.because ? ` Because ${row.because}` : ""}`, 400)}`) : ["- none"]),
    "Notes recorded (oldest first):",
    ...(notes.length ? notes.map((row) => `- ${String(row.at ?? "").slice(0, 10)}${row.environment ? ` [${row.environment}]` : " [all environments]"}: ${oneLineText(outboundNoteText(row), 400)}`) : ["- none"]),
  ].join("\n");
  const body = decisions.length || notes.length ? frameUntrustedMemory(records, { label: environment }) : records;
  return [`Environment: ${environment}`, body, "Write the brief."].join("\n");
}

// For the Knowledge pane: each environment's records, and its brief if there is
// one, with whether that brief still matches them.
async function digestsStatus(memoryPath, environmentNames, now = new Date()) {
  if (!memoryPath || !(await readable(memoryPath))) return [];
  const stored = await readDigests(memoryPath);
  const rows = [];
  for (const environment of environmentNames) {
    const records = await recordsFor(memoryPath, environment, now);
    const digest = stored[environment];
    if (!records.decisions.length && !records.notes.length && !digest) continue;
    rows.push({
      environment,
      decisions: records.decisions.length,
      notes: records.notes.length,
      digest: digest ? { at: digest.at, text: digest.text, model: digest.model ?? "", fresh: digest.sourceHash === digestSourceHash(records) } : null,
    });
  }
  return rows;
}

// Tidying notes. The model proposes; nothing changes until the operator picks
// proposals and applies them. A note is named by its place and a hash of its
// words, so a proposal made against one list of notes is refused against another.
const TIDY_NOTES = 60;
export const TIDY_SYSTEM_PROMPT = "You tidy an operator's notes about Kafka environments. Propose only two kinds of change. Remove a note that repeats another note, or that a later note plainly replaces. Merge two or more notes about the same thing and the same environment into one note that keeps every fact in them. Never invent facts, and leave alone any note you are not sure about. Answer with JSON only, no other words, in the form {\"actions\":[{\"action\":\"remove\",\"id\":\"<id>\",\"reason\":\"...\"},{\"action\":\"merge\",\"ids\":[\"<id>\",\"<id>\"],\"text\":\"the merged note\",\"reason\":\"...\"}]}. If nothing needs tidying answer {\"actions\":[]}.";

export function noteIds(notes) {
  return notes.map((note, index) => `${index + 1}-${createHash("sha256").update(`${note.at}\n${note.environment}\n${note.text}`).digest("hex").slice(0, 6)}`);
}

export function tidyPacket(notes, ids = noteIds(notes)) {
  const lines = notes.map((note, index) => `[${ids[index]}] ${String(note.at).slice(0, 10)}${note.environment ? ` [${note.environment}]` : " [all environments]"}: ${oneLine(outboundNoteText(note), 600)}`);
  return [
    "Notes (oldest first), each with its id:",
    frameUntrustedMemory(lines.join("\n"), { label: "notes" }),
    "Answer with the JSON.",
  ].join("\n");
}

// Read what the model said as a list of changes, keeping only those that make
// sense against these notes: known ids, none used twice, a merge of two or more
// notes about one environment with some text.
export function parseTidy(answer, notes) {
  const ids = noteIds(notes);
  const known = new Map(ids.map((id, index) => [id, index]));
  const text = String(answer ?? "");
  let raw;
  try {
    raw = JSON.parse(text.slice(text.indexOf("{"), text.lastIndexOf("}") + 1)).actions;
  } catch {
    return { proposals: [], dropped: 0, unreadable: true };
  }
  if (!Array.isArray(raw)) return { proposals: [], dropped: 0, unreadable: true };
  const used = new Set();
  const proposals = [];
  let dropped = 0;
  for (const item of raw) {
    const wanted = item?.action === "remove" ? [item.id] : item?.action === "merge" && Array.isArray(item.ids) ? item.ids : null;
    const valid = wanted && wanted.every((id) => known.has(id)) && new Set(wanted).size === wanted.length && !wanted.some((id) => used.has(id));
    const rows = valid ? wanted.map((id) => notes[known.get(id)]) : [];
    const rawMerge = typeof item?.text === "string" ? item.text : "";
    // A clear credential is refused before it is scrubbed. Scrubbing it and
    // offering the result would hide the credential and still save a note.
    const mergeText = rawMerge ? scrubText(rawMerge).trim().slice(0, MAX_NOTE) : "";
    // A merged note is prose. One that holds a command, a manifest, a config,
    // a verifier claim, or a clear credential is dropped, never offered to apply.
    const unsafe = item?.action === "merge" && (holdsClearCredential(rawMerge) || hasUnsafeProposalsOrClaims(rawMerge) || hasUnsafeProposalsOrClaims(mergeText));
    const sound = valid && !unsafe && (item.action === "remove" ? wanted.length === 1 : wanted.length >= 2 && mergeText && new Set(rows.map((row) => row.environment)).size === 1);
    if (!sound) { dropped += 1; continue; }
    wanted.forEach((id) => used.add(id));
    proposals.push({
      action: item.action,
      ids: wanted,
      reason: shownReason(item.reason) ?? oneLine(scrubText(String(item.reason ?? "")), 300),
      ...(item.action === "merge" ? { text: mergeText } : {}),
      notes: wanted.map((id) => {
        const note = notes[known.get(id)];
        return { id, at: note.at, environment: note.environment, text: outboundNoteText(note) };
      }),
    });
  }
  return { proposals, dropped };
}

// Apply the proposals the operator chose, against the notes as they are now. Any
// id that no longer names the same note refuses the whole change, with nothing
// written. A merged note takes the place and time of the newest note it replaces.
export async function applyTidy(memoryPath, actions) {
  if (!memoryPath) throw new Error("Memory is not configured.");
  if (!Array.isArray(actions) || actions.length === 0) throw Object.assign(new Error("Nothing was chosen to apply."), { status: 400 });
  const notes = parseAgentNotes(await readAgent(memoryPaths(memoryPath).agent));
  const ids = noteIds(notes);
  const index = new Map(ids.map((id, position) => [id, position]));
  const drop = new Set();
  const replace = new Map();
  for (const action of actions) {
    const wanted = action?.action === "remove" ? [action.id] : action?.action === "merge" && Array.isArray(action.ids) ? action.ids : null;
    if (!wanted || wanted.length === 0 || (action.action === "merge" && wanted.length < 2)) throw Object.assign(new Error("A change is a removal or a merge of two or more notes."), { status: 400 });
    for (const id of wanted) {
      if (!index.has(id)) throw Object.assign(new Error("The notes have changed since these were suggested. Run Tidy again."), { status: 409 });
      if (drop.has(id)) throw Object.assign(new Error("A note can be in only one change."), { status: 400 });
      drop.add(id);
    }
    if (action.action === "merge") {
      const rows = wanted.map((id) => notes[index.get(id)]);
      const rawText = String(action.text ?? "");
      const text = scrubText(rawText).trim();
      if (!rawText.trim() || !text) throw Object.assign(new Error("A merged note needs text."), { status: 400 });
      if (holdsClearCredential(rawText) || hasUnsafeProposalsOrClaims(rawText)) throw Object.assign(new Error("A merged note cannot be saved."), { status: 400 });
      if (new Set(rows.map((row) => row.environment)).size !== 1) throw Object.assign(new Error("Only notes about the same environment can be merged."), { status: 400 });
      const newest = wanted.map((id) => index.get(id)).sort((a, b) => a - b).at(-1);
      drop.delete(ids[newest]);
      const untils = rows.map((row) => row.until);
      replace.set(newest, { at: notes[newest].at, environment: rows[0].environment, until: untils.every(Boolean) ? [...untils].sort().at(-1) : "", text });
    }
  }
  const next = notes.flatMap((note, position) => (drop.has(ids[position]) ? [] : [replace.get(position) ?? note]));
  await writeAgentNotes(memoryPath, next);
  return { before: notes.length, after: next.length };
}

// Where the Slack source is set: beside the environments file, unless told.
function slackConfigPathFor(paths) {
  if (paths.slackConfigPath) return paths.slackConfigPath;
  return paths.configPath ? path.join(path.dirname(paths.configPath), "slack.json") : "";
}

// Which source the poller reads from, when config/slack.json says. A file that
// is there but wrong is reported, since the poller will refuse to start on it.
async function slackSourceStatus(file) {
  if (!file) return null;
  try {
    const config = await loadSlackConfig(file);
    return config ? { source: config.source, command: config.command ?? "" } : null;
  } catch (error) {
    return { error: error.message };
  }
}

// Where the Debug settings live: beside the environments file, unless told. The
// project it starts the Pi chat in defaults to the folder above config/, which
// is where .pi/ (and so the write gate) is.
function debugPathFor(paths) {
  if (paths.debugPath) return paths.debugPath;
  return paths.configPath ? path.join(path.dirname(paths.configPath), "debug.json") : "";
}

function harnessDirFor(paths) {
  return paths.configPath ? path.dirname(path.dirname(path.resolve(paths.configPath))) : "";
}

// The terminal agents beside Dig (Claude Code, OpenCode): each has its own file
// beside the environments file, and its button is offered only when that file
// is there. "{}" is enough, since the command, arguments and directory have
// defaults. {"enabled": false} hides it again.
function agentPathFor(paths, name) {
  const key = `${name}Path`;
  if (paths[key]) return paths[key];
  return paths.configPath ? path.join(path.dirname(paths.configPath), AGENT_PRESETS[name].file) : "";
}

async function loadAgent(paths, name) {
  const file = agentPathFor(paths, name);
  if (!file) return null;
  return loadAgentConfig(file, AGENT_PRESETS[name], { harnessDir: harnessDirFor(paths), preface: DEFAULT_DEBUG_PREFACE });
}

async function agentsStatus(paths) {
  const result = {};
  for (const name of Object.keys(AGENT_PRESETS)) {
    try {
      const config = await loadAgent(paths, name);
      result[name] = config ? { enabled: true, label: config.label, command: config.command, directory: config.directory } : { enabled: false };
    } catch (error) {
      result[name] = { enabled: false, reason: error.message };
    }
  }
  return result;
}

// Whether the Debug button is offered. Like Dig, a file that is there but wrong
// turns the button off and says why, rather than failing on click.
async function debugStatus(file, paths) {
  if (!file) return { enabled: false };
  try {
    const config = await loadDebugConfig(file, { harnessDir: harnessDirFor(paths) });
    return config ? { enabled: true, label: config.label, url: config.url, cwd: config.cwd } : { enabled: false };
  } catch (error) {
    return { enabled: false, reason: error.message };
  }
}

// A page on another origin can send this server a POST (a simple form post, or
// DNS rebinding) without the user's knowledge. So the server only answers requests
// whose Host is its own loopback address and whose Origin, when the browser sends
// one, is the same. It is checked once, for every request, before any route runs.
export function isSameOriginRequest(req, host, port) {
  const own = new Set([`${host}:${port}`, `127.0.0.1:${port}`, `localhost:${port}`, `[::1]:${port}`]);
  if (!own.has(String(req.headers.host ?? ""))) return false;
  const origin = req.headers.origin;
  if (origin === undefined) return true;
  try {
    return own.has(new URL(origin).host);
  } catch {
    return false;
  }
}

// The text for the Copy button on a cause: the cause, the environment, the
// affected objects with their namespaces, and the error stack they share, for
// handing to another assistant. The cause is looked up in the environment's
// latest check, so what is copied is what the page showed. The stack is read
// now, from one representative connector, because reports do not keep it; if
// that read fails, the bundle is still returned, saying why it has no stack.
export async function createBundle(options) {
  const { environment: name, key, configPath, memoryPath, now, execImpl } = options;
  if (!name || name === "*") throw Object.assign(new Error("A bundle is for one environment."), { status: 400 });
  if (!memoryPath) throw Object.assign(new Error("Memory is not configured."), { status: 400 });
  const environment = listEnvironments(await loadJson(configPath)).find((entry) => entry.name === name);
  if (!environment) {
    const known = listEnvironments(await loadJson(configPath)).map((entry) => entry.name).join(", ") || "(none)";
    throw Object.assign(new Error(`Unknown environment "${name}". Known environments: ${known}.`), { status: 400 });
  }
  const when = now ?? new Date();
  const candidates = reportRowsFor(await readRecentActions(memoryPath, 100), name);
  if (candidates.length === 0) throw Object.assign(new Error(`There is no completed check of ${name} to take a cause from yet.`), { status: 404 });
  let latest = candidates[0];
  let findings = [];
  let group = null;
  for (const candidate of candidates) {
    findings = await readFindingsFromReport(candidate.ref);
    group = groupFindings(findings).find((entry) => entry.key === String(key ?? "")) ?? null;
    if (group) { latest = candidate; break; }
  }
  if (!group) throw Object.assign(new Error(`That cause is no longer in the latest check of ${name}. Reload the page.`), { status: 404 });
  const ack = (await listActiveAcks(memoryPath, when).catch(() => [])).find((row) => row.environment === name && row.key === group.key);
  group.ack = ack ? { by: ack.by, reason: ack.reason, until: ack.until } : null;

  // One representative for the stack: the first connector of this cause whose
  // Connect cluster has a known namespace.
  let stack = null;
  if (group.kind === "KafkaConnector") {
    const line = [...group.lines].sort().find((candidate) => namespaceFor(environment, resourceQualifier(candidate)));
    if (!line) {
      stack = { ok: false, reason: "No affected connector names a Connect cluster this environment knows the namespace of (the report predates that), so none could be read." };
    } else {
      const source = { namespace: namespaceFor(environment, resourceQualifier(line)), name: resourceNameFrom(line) };
      stack = await fetchTrace(environment, source, execImpl);
      if (stack.ok) stack.source = source;
    }
  }
  const proposals = group.kind === "Disk" ? extractSection(await readReportText(latest.ref), "## Proposed actions") : [];
  const context = await recentKnowledge(memoryPath, name, when);
  const knowledgeOn = (await loadFeatures(featuresPathFor({ configPath }))).features.knowledge;
  const digest = knowledgeOn ? (await readDigests(memoryPath))[name] : null;
  if (digest && digest.sourceHash === digestSourceHash(await recordsFor(memoryPath, name, when))) context.brief = digest.text;
  const markdown = buildBundle({ environment, group, totalFindings: findings.length, check: { at: latest.at, report: reportName(latest.ref, options.outboxPath) }, stack, proposals, context, now: when });
  return { markdown, bytes: Buffer.byteLength(markdown), objects: group.lines.length, stack: stack ? { ok: stack.ok, reason: stack.reason ?? "" } : null };
}

// One report from the outbox, by file name, as a page. Only a plain file name
// that matches how reports are named, directly in the outbox, is served.
export async function readReport(outboxPath, name) {
  if (!outboxPath || typeof name !== "string" || !REPORT_NAME.test(name) || name.startsWith("slack-")) {
    const error = new Error("Not a report name.");
    error.status = 400;
    throw error;
  }
  const root = path.resolve(outboxPath);
  const file = path.resolve(root, name);
  if (path.dirname(file) !== root) {
    const error = new Error("Not a report name.");
    error.status = 400;
    throw error;
  }
  try {
    return await readFile(file, "utf8");
  } catch {
    const error = new Error("No such report.");
    error.status = 404;
    throw error;
  }
}

const ANSWER_DISCLAIMER = `<p class="disclaimer">Read every answer before you act on it.</p>`;

export function renderReportPage(name, markdown) {
  return `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <title>${escapeHtml(name)}</title>
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <style>${DASHBOARD_STYLE}</style>
</head>
<body>
  <header class="top"><h1>${escapeHtml(name)}</h1><a class="meta" href="/">back to the dashboard</a>${ANSWER_DISCLAIMER}</header>
  <main><section class="wide"><pre class="report">${escapeHtml(markdown)}</pre></section></main>
</body>
</html>`;
}

// green: last check read the cluster and found nothing. orange: it read the
// cluster but found something (findings > 0 in the action summary). red: the
// cluster could not be read, or a run failed outright. gray: no check yet.
export function findingsCountFrom(summary) {
  const match = /findings (\d+)/.exec(summary || "");
  return match ? Number(match[1]) : 0;
}

export function severityOf(row) {
  if (!row.last) return "unknown";
  if (row.last.ok === false) return "bad";
  // When the report was read, acknowledged causes do not count. Otherwise fall
  // back to the count the action log recorded.
  const count = typeof row.last.activeCount === "number" ? row.last.activeCount : findingsCountFrom(row.last.summary);
  return count > 0 ? "warn" : "ok";
}

const SEVERITY = {
  ok: { dot: "badge-ok", label: "All good" },
  warn: { dot: "badge-warn", label: "Warnings" },
  bad: { dot: "badge-bad", label: "Incident" },
  unknown: { dot: "badge-unknown", label: "No check yet" },
};

const DASHBOARD_STYLE = `
    :root {
      color-scheme: light dark;
      --bg: #f3f4f8; --surface: #ffffff; --surface-2: #f7f8fb;
      --text: #1a1f2b; --muted: #667085;
      --border: #e3e6ee; --border-strong: #cdd2de;
      --accent: #3d5afe; --accent-bg: #eef1ff;
      --ok: #0e9f6e; --ok-bg: #e0f5ec;
      --warn: #c26a00; --warn-bg: #fdf0da;
      --bad: #d92d20; --bad-bg: #fde7e5;
      --shadow: 0 1px 2px rgba(16, 24, 40, .06), 0 6px 18px rgba(16, 24, 40, .05);
      --radius: 14px;
      font: 15px/1.5 ui-sans-serif, system-ui, -apple-system, "Segoe UI", Roboto, sans-serif;
      font-variant-numeric: tabular-nums;
    }
    @media (prefers-color-scheme: dark) {
      :root {
        --bg: #0d1117; --surface: #161b22; --surface-2: #1c222b;
        --text: #e8ebf2; --muted: #98a1b3;
        --border: #262d38; --border-strong: #38414f;
        --accent: #8ea2ff; --accent-bg: #1c2340;
        --ok: #3dd9a0; --ok-bg: #11332a;
        --warn: #fbbf24; --warn-bg: #382c10;
        --bad: #ff7b72; --bad-bg: #3d1b1b;
        --shadow: 0 1px 2px rgba(0, 0, 0, .45), 0 8px 22px rgba(0, 0, 0, .28);
      }
    }
    * { box-sizing: border-box; }
    body { margin: 0; background: var(--bg); color: var(--text); }
    a { color: var(--accent); text-decoration: none; }
    a:hover { text-decoration: underline; }

    /* Header */
    header.top {
      position: sticky; top: 0; z-index: 5;
      display: flex; flex-wrap: wrap; align-items: center; gap: .4rem 1.25rem;
      padding: .8rem max(1.25rem, calc((100% - 1240px) / 2 + 1.25rem));
      background: color-mix(in srgb, var(--surface) 88%, transparent);
      backdrop-filter: blur(10px);
      border-bottom: 1px solid var(--border);
    }
    header.top h1 { margin: 0; font-size: 1.1rem; font-weight: 700; letter-spacing: -.01em; }
    header.top h1::before {
      content: ""; display: inline-block; width: .7rem; height: .7rem; margin-right: .55rem;
      border-radius: 3px; background: linear-gradient(135deg, var(--accent), var(--ok));
    }
    header.top .meta { margin-left: auto; }
    .disclaimer {
      flex: 1 0 100%; margin: .25rem 0 0; padding: .4rem .85rem;
      border-radius: 8px; border: 1px solid color-mix(in srgb, var(--warn) 40%, transparent);
      background: var(--warn-bg); color: var(--text);
      font-size: .86rem; font-weight: 600; text-align: center;
    }
    .meta { color: var(--muted); font-size: .84rem; }
    .dim { color: var(--muted); }

    /* Page grid */
    main {
      max-width: 1240px; margin: 0 auto; padding: 1.5rem 1.25rem 3rem;
      display: grid; gap: 1.25rem; grid-template-columns: repeat(12, minmax(0, 1fr)); align-items: start;
    }
    [data-live] { display: contents; }
    section {
      grid-column: 1 / -1; margin: 0; padding: 1.25rem 1.35rem 1.4rem;
      background: var(--surface); border: 1px solid var(--border);
      border-radius: var(--radius); box-shadow: var(--shadow);
    }
    section.wide { grid-column: 1 / -1; }
    section.plain { background: transparent; border: none; box-shadow: none; padding: 0; }
    h2 { margin: 0 0 .9rem; font-size: 1.05rem; font-weight: 700; letter-spacing: -.005em; display: flex; align-items: center; gap: .6rem; }
    h3 { margin: 1.1rem 0 .5rem; font-size: .72rem; font-weight: 700; text-transform: uppercase; letter-spacing: .07em; color: var(--muted); }
    h3:first-child { margin-top: 0; }

    /* Overview band */
    .status-strip { padding: 1rem 1.35rem; }
    .overview { display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: .9rem 2rem; }
    .overall { display: flex; align-items: center; gap: .9rem; }
    .overall .dot { width: 1.05rem; height: 1.05rem; margin: 0; box-shadow: 0 0 0 5px var(--halo, transparent); }
    .overall.tone-ok { --halo: var(--ok-bg); }
    .overall.tone-warn { --halo: var(--warn-bg); }
    .overall.tone-bad { --halo: var(--bad-bg); }
    .overall strong { display: block; font-size: 1.2rem; letter-spacing: -.01em; line-height: 1.25; }
    .overall span.sub { color: var(--muted); font-size: .88rem; }
    .strip { display: flex; flex-wrap: wrap; align-items: center; gap: .6rem 1.1rem; }
    .strip .harness { flex: 0 1 auto; }
    .status-strip > .meta { margin: .8rem 0 0; }
    .notice {
      margin: 0 0 .9rem; padding: .6rem .85rem; border-radius: 10px; font-weight: 600;
      background: var(--bad-bg); color: var(--bad);
    }
    .harness { background: var(--surface-2); border: 1px solid var(--border); border-radius: 999px; padding: .3rem .85rem; }
    .harness[open] { border-radius: var(--radius); padding: .6rem .95rem .45rem; min-width: 320px; }
    .harness > summary { cursor: pointer; font-weight: 600; font-size: .88rem; list-style: none; display: flex; align-items: center; }
    .harness > summary::-webkit-details-marker { display: none; }
    .harness[open] > summary { margin-bottom: .6rem; }
    .harness ul { list-style: none; margin: 0; padding: 0; }
    .harness ul > li { display: flex; justify-content: space-between; gap: 1rem; padding: .35rem 0; border-bottom: 1px solid var(--border); font-size: .86rem; }
    .harness ul > li:last-child { border-bottom: none; }
    .model-state {
      margin: 0; display: flex; align-items: center; gap: .1rem; font-weight: 600; font-size: .88rem;
      background: var(--surface-2); border: 1px solid var(--border); border-radius: 999px; padding: .3rem .85rem;
    }
    .model-state .dim { font-weight: 500; margin-right: .5rem; }

    /* Status dots and badges */
    .dot { display: inline-block; width: .6rem; height: .6rem; border-radius: 50%; margin-right: .45rem; vertical-align: middle; flex: none; }
    .dot.badge-ok { background: var(--ok); }
    .dot.badge-warn { background: var(--warn); }
    .dot.badge-bad { background: var(--bad); }
    .dot.badge-unknown { background: var(--border-strong); }
    .badge {
      display: inline-flex; align-items: center; font-size: .72rem; font-weight: 600; letter-spacing: .02em;
      padding: .12rem .55rem; border-radius: 999px; white-space: nowrap;
    }
    .badge-ok { color: var(--ok); background: var(--ok-bg); }
    .badge-warn { color: var(--warn); background: var(--warn-bg); }
    .badge-bad { color: var(--bad); background: var(--bad-bg); }
    .badge-unknown { color: var(--muted); background: var(--surface-2); border: 1px solid var(--border); }

    /* Environment cards */
    .section-head { display: flex; align-items: baseline; justify-content: space-between; gap: 1rem; margin: 0 0 .85rem; }
    .section-head h2 { margin: 0; }
    .env-grid { display: grid; gap: 1.1rem; grid-template-columns: repeat(auto-fit, minmax(min(100%, 380px), 1fr)); align-items: start; }
    .env {
      --tone: var(--border-strong); --tone-bg: var(--surface-2);
      position: relative; padding: 1.15rem 1.25rem 1.1rem;
      background: var(--surface); border: 1px solid var(--border); border-radius: var(--radius);
      box-shadow: var(--shadow); overflow: hidden;
    }
    .env::before { content: ""; position: absolute; inset: 0 0 auto 0; height: 4px; background: var(--tone); }
    .env.tone-ok { --tone: var(--ok); --tone-bg: var(--ok-bg); }
    .env.tone-warn { --tone: var(--warn); --tone-bg: var(--warn-bg); }
    .env.tone-bad { --tone: var(--bad); --tone-bg: var(--bad-bg); }
    .env-head { display: flex; align-items: center; gap: .65rem; }
    .env-head .dot { width: .9rem; height: .9rem; margin: 0; box-shadow: 0 0 0 4px var(--tone-bg); background: var(--tone); }
    .env-head h3 { margin: 0; font-size: 1.3rem; font-weight: 700; letter-spacing: -.015em; text-transform: none; color: var(--text); }
    .env-head .status { margin-left: auto; font-weight: 700; font-size: .8rem; color: var(--tone); background: var(--tone-bg); padding: .2rem .65rem; border-radius: 999px; }
    .env-head .status .dot { display: none; }
    .env-stat { display: flex; align-items: baseline; gap: .6rem; margin: .9rem 0 .15rem; }
    .env-stat .big { font-size: 2.6rem; font-weight: 750; letter-spacing: -.03em; line-height: 1; color: var(--tone); }
    .env-stat .what { font-weight: 600; }
    .env-stat .more { color: var(--muted); font-size: .86rem; margin-left: auto; text-align: right; }
    .env-meta { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: .55rem 1.2rem; margin: .85rem 0 .2rem; padding: .7rem 0; border-top: 1px solid var(--border); border-bottom: 1px solid var(--border); font-size: .86rem; }
    .env-meta dt { color: var(--muted); font-size: .7rem; font-weight: 700; text-transform: uppercase; letter-spacing: .06em; }
    .env-meta dd { margin: 0; }
    .env-meta > div:last-child { grid-column: 1 / -1; }
    .env-body { margin-top: .75rem; }
    .env .change { margin: 0 0 .5rem; font-size: .86rem; }
    .env .disk-note { margin-top: .4rem; font-size: .82rem; }

    /* Causes and findings */
    .findings { font-size: .88rem; }
    .findings > summary { cursor: pointer; font-weight: 700; color: var(--text); padding: .3rem 0; }
    .findings[open] > summary { margin-bottom: .3rem; }
    .cause { margin: .4rem 0 0; border: 1px solid var(--border); border-radius: 10px; background: var(--surface-2); }
    .cause[open] { background: var(--surface); }
    .cause > summary { cursor: pointer; padding: .6rem .75rem .65rem; display: flex; flex-wrap: wrap; align-items: center; gap: .3rem .55rem; line-height: 1.4; list-style: none; }
    .cause > summary::-webkit-details-marker { display: none; }
    .cause > summary::before { content: "▸"; color: var(--muted); font-size: .85rem; width: .9rem; flex: none; }
    .cause[open] > summary::before { content: "▾"; }
    .cause .count {
      min-width: 1.9rem; text-align: center; font-weight: 700; font-size: .8rem;
      border-radius: 999px; padding: .05rem .5rem; background: var(--warn-bg); color: var(--warn);
    }
    .cause .kind { color: var(--muted); font-size: .76rem; font-weight: 600; }
    .cause .label {
      order: 6; flex: 1 1 100%; margin-left: 1.45rem; font-size: .86rem; font-weight: 500; word-break: break-word;
      display: -webkit-box; -webkit-line-clamp: 3; -webkit-box-orient: vertical; overflow: hidden;
    }
    .cause[open] .label { display: block; -webkit-line-clamp: unset; }
    .cause .count { order: 1; }
    .cause .kind { order: 2; }
    .cause .copy-btn { order: 3; }
    .cause .dig-btn { order: 4; }
    .cause .debug-btn { order: 5; }
    .cause .agent-btn { order: 6; }
    .family { margin: .4rem 0 0; border: 1px solid var(--border); border-radius: 10px; background: var(--surface-2); }
    .family[open] { background: var(--surface); }
    .family > summary { cursor: pointer; padding: .6rem .75rem .65rem; display: flex; flex-wrap: wrap; align-items: center; gap: .3rem .55rem; line-height: 1.4; list-style: none; }
    .family > summary::-webkit-details-marker { display: none; }
    .family > summary::before { content: "▸"; color: var(--muted); font-size: .85rem; width: .9rem; flex: none; }
    .family[open] > summary::before { content: "▾"; }
    .family .count { min-width: 1.9rem; text-align: center; font-weight: 700; font-size: .8rem; border-radius: 999px; padding: .05rem .5rem; background: var(--warn-bg); color: var(--warn); }
    .family .kind { color: var(--muted); font-size: .76rem; font-weight: 600; }
    .family > summary .label { order: 5; flex: 1 1 100%; margin-left: 1.45rem; font-size: .86rem; font-weight: 500; word-break: break-word; display: -webkit-box; -webkit-line-clamp: 2; -webkit-box-orient: vertical; overflow: hidden; }
    .family[open] > summary .label { display: block; -webkit-line-clamp: unset; }
    .family > summary .fields { order: 6; flex: 1 1 100%; margin-left: 1.45rem; font-size: .8rem; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; color: var(--text); }
    .family > .cause { margin: .35rem .6rem .55rem 1.2rem; }
    .acked-group { margin-top: .6rem; }
    .acked-group > summary { cursor: pointer; color: var(--muted); font-size: .82rem; font-weight: 600; padding: .25rem 0; }
    .cause.acked { opacity: .6; }
    .cause.acked .count { background: var(--border); color: var(--muted); }
    .cause > :not(summary) { margin-left: 1.6rem; margin-right: .7rem; }
    .cause ul { margin: .35rem .7rem .6rem 1.6rem; padding: 0; list-style: none; max-height: 280px; overflow-y: auto; }
    .cause li { display: flex; align-items: center; gap: .35rem; padding: .2rem .45rem; border-radius: 6px; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: .8rem; word-break: break-all; }
    .cause li:hover { background: var(--surface-2); }
    .cause li .badge { font-family: inherit; }
    .ack-line { margin: .4rem 0 .2rem 1.6rem; font-size: .82rem; }
    .proposals { margin: .5rem .7rem .5rem 1.6rem; padding: .65rem .85rem; border-left: 4px solid var(--warn); background: var(--warn-bg); border-radius: 0 10px 10px 0; }
    .proposals h4 { margin: 0 0 .35rem; font-size: .72rem; text-transform: uppercase; letter-spacing: .07em; color: var(--warn); }
    .proposals ul { margin: 0; padding-left: 1.1rem; list-style: disc; max-height: none; }
    .proposals li { display: list-item; font-family: inherit; font-size: .86rem; padding: .15rem 0; word-break: normal; }
    .note-btn {
      display: inline-flex; align-items: center; justify-content: center; width: 1.65rem; height: 1.65rem; margin-left: .15rem; padding: 0;
      font-size: .9rem; line-height: 1; border-radius: 6px; color: var(--muted); background: transparent; border: 1px solid var(--border);
    }
    .note-btn:hover { color: var(--accent); border-color: var(--accent); background: var(--accent-bg); }
    .cause li .note-btn { margin-left: auto; }

    /* Buttons and forms */
    button {
      cursor: pointer; font: inherit; font-size: .84rem; font-weight: 600; padding: .42rem .9rem; border-radius: 9px;
      border: 1px solid var(--border-strong); background: var(--surface); color: var(--text);
    }
    button:hover { border-color: var(--accent); color: var(--accent); background: var(--accent-bg); }
    button:disabled { opacity: .5; cursor: default; }
    button[type="submit"], .primary { background: var(--accent); border-color: var(--accent); color: #fff; }
    button[type="submit"]:hover { filter: brightness(1.08); color: #fff; background: var(--accent); }
    .model-state select { font: inherit; font-size: .88rem; font-weight: 600; padding: 0 .2rem; border: none; background: transparent; color: var(--text); max-width: 22rem; cursor: pointer; }
    .model-state select:focus { outline: 2px solid var(--accent); outline-offset: 2px; border-radius: 4px; }
    .note-dialog { border: 1px solid var(--border); border-radius: 14px; padding: 1.1rem 1.25rem; width: min(560px, calc(100vw - 2rem)); background: var(--surface); color: var(--text); box-shadow: var(--shadow); }
    .note-dialog::backdrop { background: rgba(10, 14, 22, .45); }
    .note-dialog h3 { margin: 0 0 .25rem; font-size: 1rem; text-transform: none; letter-spacing: 0; color: var(--text); }
    .note-dialog textarea { width: 100%; margin-top: .5rem; resize: vertical; font: inherit; font-size: .92rem; }
    .note-actions { display: flex; gap: .5rem; align-items: center; margin-top: .6rem; }
    .note-actions .spacer { flex: 1; }
    .digest { padding: .55rem 0; border-bottom: 1px solid var(--border); }
    .digest:last-child { border-bottom: none; }
    .digest-head { display: flex; flex-wrap: wrap; align-items: center; gap: .3rem .6rem; }
    .digest-head .ai-btn { margin-left: auto; }
    .digest-text { margin: .35rem 0 0; font-size: .88rem; white-space: pre-line; }
    .digest-text.stale { color: var(--muted); }
    .state-brief { margin: .6rem 0 0; padding: .7rem .9rem; border: 1px solid var(--border); border-radius: 12px; background: var(--surface); }
    .state-brief-head { display: flex; flex-wrap: wrap; align-items: center; gap: .3rem .6rem; }
    .state-brief-head .ai-btn { margin-left: auto; }
    .copy-answer-btn { width: 1.6rem; height: 1.6rem; font-size: .8rem; flex: none; }
    .state-brief-head .copy-answer-btn, .digest-head .copy-answer-btn { margin-left: auto; }
    .state-brief-head .copy-md-btn + .ai-btn, .digest-head .copy-md-btn + .ai-btn { margin-left: 0; }
    .copy-md-btn { width: 1.6rem; height: 1.6rem; font-size: .62rem; font-weight: 700; letter-spacing: -.03em; flex: none; }
    .state-brief-text { margin: .45rem 0 0; font-size: .92rem; white-space: pre-line; }
    .state-brief-text.stale { color: var(--muted); }
    .auto-brief { display: flex; flex-wrap: wrap; align-items: center; gap: .3rem .6rem; margin-top: .55rem; font-size: .85rem; }
    .tidy-dialog { width: min(680px, calc(100vw - 2rem)); max-height: 85vh; overflow: auto; }
    .tidy-item { padding: .55rem 0; border-bottom: 1px solid var(--border); }
    .tidy-item textarea { width: 100%; margin-top: .35rem; font: inherit; font-size: .88rem; }
    .tidy-note { margin: .25rem 0 0 1.4rem; font-size: .85rem; color: var(--muted); }
    .pane-actions { margin: .2rem 0 .6rem; }
    .ai-btn { font-size: .8rem; padding: .3rem .75rem; border-radius: 9px; color: var(--accent); border-color: var(--accent); background: var(--accent-bg); }
    .env-actions { display: inline-flex; gap: .3rem; margin-left: .35rem; }
    .icon-btn { display: inline-flex; align-items: center; justify-content: center; width: 1.9rem; height: 1.9rem; padding: 0; font-size: 1.05rem; line-height: 1; border-radius: 8px; color: var(--muted); background: transparent; border: 1px solid var(--border); }
    .icon-btn:hover:not(:disabled) { color: var(--accent); border-color: var(--accent); background: var(--accent-bg); }
    .action-output { position: fixed; right: 1.25rem; bottom: 1.25rem; z-index: 20; width: min(560px, calc(100vw - 2.5rem)); max-height: 70vh; overflow: auto; padding: .8rem 1rem; background: var(--surface); border: 1px solid var(--border); border-left: 4px solid var(--border-strong); border-radius: 12px; box-shadow: var(--shadow); }
    .action-output.ok { border-left-color: var(--ok); }
    .action-output.bad { border-left-color: var(--bad); }
    .action-head { display: flex; align-items: center; gap: .75rem; }
    .action-head .dim { flex: 1; }
    .action-output pre { margin: .7rem 0 0; max-height: 420px; overflow: auto; }
    .dismiss-btn { font-size: .72rem; padding: .1rem .5rem; font-weight: 600; border-radius: 7px; color: var(--muted); }
    .copy-btn, .dig-btn, .debug-btn, .agent-btn, .ack-btn, .unack-btn { font-size: .72rem; padding: .12rem .55rem; font-weight: 600; border-radius: 7px; }
    .cause .copy-btn { margin-left: auto; }
    .cause .copy-btn + .dig-btn, .cause .dig-btn + .debug-btn { margin-left: 0; }
    .agent-btn { color: var(--muted); border-color: var(--border); background: var(--surface); }
    .agent-claude { color: var(--warn); border-color: var(--warn); background: var(--warn-bg); }
    .debug-btn { color: var(--ok); border-color: var(--ok); background: var(--ok-bg); }
    .dig-btn { color: var(--accent); border-color: var(--accent); background: var(--accent-bg); }
    select, input[type="text"], textarea {
      font: inherit; font-size: .88rem; padding: .42rem .6rem; border-radius: 9px;
      border: 1px solid var(--border-strong); background: var(--surface); color: var(--text);
    }
    select:focus, input[type="text"]:focus { outline: 2px solid var(--accent); outline-offset: 1px; }
    .copy-fallback textarea { width: 100%; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: .78rem; }

    /* Tables, code */
    table { width: 100%; border-collapse: collapse; font-size: .88rem; }
    th { text-align: left; padding: .45rem .6rem; font-size: .7rem; font-weight: 700; text-transform: uppercase; letter-spacing: .06em; color: var(--muted); border-bottom: 1px solid var(--border-strong); }
    td { text-align: left; vertical-align: top; padding: .55rem .6rem; border-bottom: 1px solid var(--border); }
    tbody tr:last-child td { border-bottom: none; }
    tbody tr:hover td { background: var(--surface-2); }
    pre { white-space: pre-wrap; word-break: break-word; background: var(--surface-2); border: 1px solid var(--border); border-radius: 10px; padding: .75rem .9rem; font-size: .84rem; }
    code { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: .84em; background: var(--surface-2); border: 1px solid var(--border); padding: .05rem .35rem; border-radius: 5px; }
    ul { margin: 0; padding: 0; list-style: none; }
    pre.report { font-size: .82rem; }


    /* Knowledge */
    .knowledge-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(min(100%, 380px), 1fr)); gap: 0 2.5rem; }
    .knowledge-list { font-size: .88rem; }
    .knowledge-list li { padding: .5rem 0; border-bottom: 1px solid var(--border); }
    .knowledge-list li:last-child { border-bottom: none; }

    /* Slack drafts */
    .draft { border: 1px solid var(--border); border-radius: 12px; padding: .9rem 1.05rem; margin: 0 0 .85rem; background: var(--surface-2); }
    .draft:last-child { margin-bottom: 0; }
    .draft h3 { margin: 0 0 .15rem; font-size: .9rem; text-transform: none; letter-spacing: 0; color: var(--text); }

    @media (max-width: 560px) { .env-meta { grid-template-columns: repeat(2, auto); } .env-stat .big { font-size: 2.2rem; } }
`;

// The one line the collapsed Harness pane shows. Only things that stop the
// harness working count: its config files, memory, outbox, and kubectl.
// SLACK_TOKEN is opt-in, so unset is a choice and never a problem here.
export function harnessSummary(harness) {
  const checks = [
    ["clusters.json", harness.clusters],
    ["schedules.json", harness.schedules],
    [".state/schedules.json", harness.state],
    ["memory/", harness.memory],
    ["outbox/", harness.outbox],
  ];
  const problems = checks.filter(([, value]) => value !== "ok").map(([name, value]) => `${name} ${value}`);
  if (!harness.kubectl) problems.push("kubectl missing");
  return problems.length
    ? { state: "bad", problems, line: `Harness: ${problems.join(", ")}` }
    : { state: "ok", problems: [], line: "Harness OK" };
}

export function renderDashboard(status) {
  const harness = status.harness;
  const models = status.models;
  const jira = status.jira;
  const now = new Date(status.at || Date.now());
  const trustClass = { "read-only": "badge-ok", ask: "badge-warn", "allow-all": "badge-bad" };

  const connectableEnvironments = status.connectableEnvironments ?? [];

  // The headline over everything: which environments need a look, in one
  // sentence, before any detail. Several loops can watch one environment, so
  // the names are de-duplicated.
  const activeOf = (row) => {
    if (!row.last) return 0;
    return typeof row.last.activeCount === "number" ? row.last.activeCount : findingsCountFrom(row.last.summary);
  };
  const namesWith = (severity) => [...new Set(status.loops.filter((row) => severityOf(row) === severity).map((row) => row.environment))];
  const joinNames = (names) => (names.length <= 2 ? names.join(" and ") : `${names.slice(0, -1).join(", ")} and ${names[names.length - 1]}`);
  const overview = (() => {
    if (!status.loops.length) return { tone: "unknown", headline: "No environments loaded", sub: "Add one to config/clusters.json." };
    const bad = namesWith("bad");
    const warn = namesWith("warn");
    const unknown = namesWith("unknown");
    // A loop that reads less shows findings its environment's full check shows too,
    // so it adds to the total only where there is no full loop to count instead.
    const hasFull = new Set(status.loops.filter((row) => !row.partial).map((row) => row.environment));
    const total = status.loops.reduce((sum, row) => sum + (row.partial && hasFull.has(row.environment) ? 0 : activeOf(row)), 0);
    const tail = unknown.length ? ` ${joinNames(unknown)} ${unknown.length === 1 ? "has" : "have"} not been checked yet.` : "";
    if (bad.length) {
      return { tone: "bad", headline: `${joinNames(bad)} ${bad.length === 1 ? "has" : "have"} an incident`, sub: `The cluster could not be read.${warn.length ? ` ${joinNames(warn)} also ${warn.length === 1 ? "has" : "have"} warnings.` : ""}${tail}` };
    }
    if (warn.length) {
      return { tone: "warn", headline: `${joinNames(warn)} ${warn.length === 1 ? "needs" : "need"} attention`, sub: `${total} active finding${total === 1 ? "" : "s"}; acknowledged causes are not counted.${tail}` };
    }
    if (unknown.length === status.loops.length) return { tone: "unknown", headline: "Waiting for the first check", sub: tail.trim() };
    return { tone: "ok", headline: "All environments healthy", sub: `No active findings.${tail}` };
  })();

  // A model's briefing on the state, kept from the last time it was asked for. It
  // sits above the cards it is about, says it was written by a model, and says
  // whether the checks have moved on since. The button is there only with a model.
  const stateBriefBlock = (() => {
    const brief = status.stateBrief;
    const canAsk = status.llm?.available && status.loops.some((row) => row.last);
    // How often it is written by itself, and what came of the last time. The control is there with a
    // model, or while a choice is set that cannot be kept for lack of one.
    const auto = status.autoBrief;
    const clockOf = (iso) => warsawClock(new Date(iso));
    const lastText = !auto?.lastResult ? "" : ({
      written: `last ${clockOf(auto.lastResult.at)}: written`,
      unchanged: `last ${clockOf(auto.lastResult.at)}: nothing had changed, so none written`,
      nothing: `last ${clockOf(auto.lastResult.at)}: ${escapeHtml(auto.lastResult.detail || "nothing to brief yet")}`,
      failed: `<span class="badge badge-bad">failed ${clockOf(auto.lastResult.at)}</span> ${escapeHtml(auto.lastResult.detail)}`,
    }[auto.lastResult.status] ?? "");
    const autoLine = !auto ? "" : auto.error
      ? `<span class="badge badge-bad">dashboard.json is wrong</span> ${escapeHtml(auto.error)}`
      : auto.interval === "disabled"
        ? "Off. Press Brief the state when you want one."
        : !status.llm?.available
          ? '<span class="badge badge-bad">needs a model</span> nothing can be written without one'
          : [`${new Date(auto.nextAt).getTime() <= now.getTime() ? "due at the next look" : `next about ${clockOf(auto.nextAt)}`}${auto.fromConfig ? " (from config/dashboard.json)" : ""}`, lastText].filter(Boolean).join(" · ");
    const autoControl = auto && (status.llm?.available || auto.interval !== "disabled")
      ? `<div class="auto-brief"><label for="auto-brief-select">Auto-brief</label> <select id="auto-brief-select" aria-label="How often a briefing is written by itself" title="The dashboard writes the briefing by itself this often, only when something has changed, and keeps each in the journal. It runs while the dashboard does.">${AUTO_BRIEF_CHOICES.map((choice) => `<option value="${choice}"${auto.interval === choice ? " selected" : ""}>${escapeHtml(autoBriefLabel(choice))}</option>`).join("")}</select> <span class="dim">${autoLine}</span></div>`
      : "";
    const button = canAsk
      ? ` <button type="button" class="ai-btn state-brief-btn" title="The model reads what the checks below found, for every environment, and writes a short briefing: which needs a look first, what is new, what is old or unreadable (${escapeHtml(status.llm.how ?? "")}). It can take a minute. It runs only when you press this.">✦ ${brief ? "Brief again" : "Brief the state"}</button>`
      : "";
    if (!brief && !button && !autoControl) return "";
    const age = brief ? relativeAge(brief.at, now) || brief.at : "";
    const badge = !brief ? "" : brief.fresh
      ? `<span class="badge badge-ok" title="No check has found anything different since this was written.">matches the checks · ${escapeHtml(age)}</span>`
      : `<span class="badge badge-warn" title="A check, an acknowledgement or a loop has changed since this was written. It describes the state at that time.">state has changed since · ${escapeHtml(age)}</span>`;
    const answerMeta = brief ? `Written by a model${brief.model ? ` (${brief.model})` : ""} on ${formatWarsaw(new Date(brief.at))} from the environment checks. The checks are the facts.` : "";
    return `<div class="state-brief" data-answer data-answer-title="State briefing" data-answer-meta="${escapeHtml(answerMeta)}"><div class="state-brief-head"><strong>Briefing</strong> <span class="dim">written by a model from the checks below${brief?.model ? ` (${escapeHtml(brief.model)})` : ""}; the checks are the facts</span> ${badge}${brief ? COPY_BUTTONS : ""}${button}</div>${brief ? `<p class="state-brief-text${brief.fresh ? "" : " stale"}" data-answer-text>${escapeHtml(brief.text)}</p>` : ""}${autoControl}</div>`;
  })();

  const FINDINGS_SHOWN = 50;

  // One finding: the resource it is about, the full line on hover, and its
  // actions. "new" when the previous check did not have it.
  const findingItem = (row, line, isNew) => {
    const name = resourceLabel(line);
    return `<li title="${escapeHtml(line)}">${isNew ? '<span class="badge badge-warn">new</span> ' : ""}${escapeHtml(name)} ${status.features?.knowledge ? `<button type="button" class="note-btn" title="Leave a note about this finding. It is kept for ${escapeHtml(row.environment)} and goes along when you hand one of its causes to an agent." aria-label="Leave a note about this finding" data-environment="${escapeHtml(row.environment)}" data-resource="${escapeHtml(findingNoteLabel(line))}">✎</button>` : ""}</li>`;
  };

  // One cause: how many findings fail this way, what the error is, whether it
  // is acknowledged, and the resources it affects.
  const causeGroup = (row, group, added) => {
    const ack = group.ack;
    const ackLine = ack
      ? `<p class="ack-line"><span class="badge badge-unknown">acknowledged</span> ${ack.by ? `by ${escapeHtml(ack.by)} ` : ""}until ${escapeHtml(String(ack.until).slice(0, 10))}: ${escapeHtml(ack.reason)} <button type="button" class="unack-btn" data-environment="${escapeHtml(row.environment)}" data-key="${escapeHtml(group.key)}">Lift</button></p>`
      : `<p class="ack-line"><button type="button" class="ack-btn" data-environment="${escapeHtml(row.environment)}" data-key="${escapeHtml(group.key)}" data-label="${escapeHtml(group.label)}" title="Mark this cause as known, so it stops counting toward ${escapeHtml(row.environment)}'s warning colour for 7 days">Acknowledge</button></p>`;
    const shown = group.lines.slice(0, FINDINGS_SHOWN);
    const proposals = group.kind === "Disk" && row.last?.proposals?.length
      ? `<div class="proposals"><h4>Proposed actions</h4><ul>${row.last.proposals.map((line) => `<li>${escapeHtml(line)}</li>`).join("")}</ul><p class="dim">The harness only reads. These are suggestions for you to carry out.</p></div>`
      : "";
    return `<details class="cause${ack ? " acked" : ""}" data-persist="${escapeHtml(`cause:${row.environment}:${group.key}`)}">
              <summary><span class="count">${group.lines.length}</span> <span class="kind">${escapeHtml(group.kind)}</span> <span class="label">${escapeHtml(group.label)}${ack ? ' <span class="dim">· acknowledged</span>' : ""}</span> <button type="button" class="copy-btn" data-environment="${escapeHtml(row.environment)}" data-key="${escapeHtml(group.key)}" title="Copy this cause for another assistant: the environment, the affected objects with namespaces, and the error stack. Tokens and webhook URLs are removed; read it before you share it.">Copy</button>${status.dig?.enabled ? ` <button type="button" class="dig-btn" data-environment="${escapeHtml(row.environment)}" data-key="${escapeHtml(group.key)}" title="Open a new terminal in ${escapeHtml(status.dig.directory)} and start ${escapeHtml(status.dig.command)} with this cause as its first prompt. Read-only here; the agent you start is yours to supervise.">${escapeHtml(status.dig.label ?? "Dig")}</button>` : ""}${status.debug?.enabled ? ` <button type="button" class="debug-btn" data-environment="${escapeHtml(row.environment)}" data-key="${escapeHtml(group.key)}" title="Open a new chat in the Pi web UI (${escapeHtml(status.debug.url)}) with this cause already typed into the message box. Nothing is sent until you press Enter, so read it first. Pi's write gate applies there.">${escapeHtml(status.debug.label ?? "Pi")}</button>` : ""}${Object.entries(status.agents ?? {}).filter(([, agent]) => agent.enabled).map(([name, agent]) => ` <button type="button" class="agent-btn agent-${escapeHtml(name)}" data-agent="${escapeHtml(name)}" data-environment="${escapeHtml(row.environment)}" data-key="${escapeHtml(group.key)}" title="Open a new terminal in ${escapeHtml(agent.directory)} and start ${escapeHtml(agent.command)} with this cause as its first prompt. ${name === "claude" ? "The project's write gate runs on every command it makes." : "Nothing here enforces the write gate on it: the prompt tells it to run the gate first, so keep to reading."}">${escapeHtml(agent.label)}</button>`).join("")}</summary>
              ${ackLine}
              ${proposals}
              <ul>${shown.map((line) => findingItem(row, line, added.has(line))).join("")}</ul>
              ${group.lines.length > FINDINGS_SHOWN ? `<p class="dim">+${group.lines.length - FINDINGS_SHOWN} more in the full report.</p>` : ""}
            </details>`;
  };

  // Causes that are one error hitting several things (they differ only in a
  // quoted field name or datatype) shown as one row, with the fields listed under
  // it and each cause still its own row inside, so Copy, Dig, Debug and
  // acknowledging act on one cause as before. A cause with no siblings is just
  // that cause.
  const FIELDS_SHOWN = 6;
  const familyGroup = (row, family, added) => {
    const fields = family.fields.filter((field) => field.name);
    const shown = fields.slice(0, FIELDS_SHOWN).map((field) => `${escapeHtml(field.name)}${field.lines > 1 ? ` <span class="dim">×${field.lines}</span>` : ""}`).join(" · ");
    const more = fields.length > FIELDS_SHOWN ? ` <span class="dim">· +${fields.length - FIELDS_SHOWN} more</span>` : "";
    return `<details class="family" data-persist="${escapeHtml(`family:${row.environment}:${family.key}`)}">
              <summary><span class="count">${family.lines}</span> <span class="kind">${escapeHtml(family.kind)}</span> <span class="badge badge-unknown">same error · ${family.groups.length} different fields</span> <span class="label">${escapeHtml(family.label)}</span> <span class="fields" title="${escapeHtml(fields.map((field) => field.name).join(", "))}">${shown}${more}</span></summary>
              ${family.groups.map((group) => causeGroup(row, group, added)).join("")}
            </details>`;
  };
  const causeRows = (row, list, added) => groupFamilies(list)
    .map((family) => (family.groups.length === 1 ? causeGroup(row, family.groups[0], added) : familyGroup(row, family, added)))
    .join("");

  const diskNote = (row) => (row.last?.diskNotes ?? []).map((line) => `<div class="dim disk-note">${escapeHtml(line)}</div>`).join("");
  const findingsCell = (row) => `${findingsCellBody(row)}${diskNote(row)}`;
  const findingsCellBody = (row) => {
    if (!row.last) return '<span class="dim">no check yet</span>';
    if (row.last.ok === false) return '<span class="badge badge-bad">cluster not read</span>';
    const lines = row.last.findings;
    if (!Array.isArray(lines)) {
      const count = findingsCountFrom(row.last.summary);
      return count > 0 ? `<span class="dim">${count} finding${count === 1 ? "" : "s"} (report not readable from here)</span>` : '<span class="dim">no findings</span>';
    }
    const added = new Set(row.last.added ?? []);
    const resolved = row.last.resolved ?? [];
    // collectStatus groups and applies acknowledgements; a status built some
    // other way still renders, grouped here with nothing acknowledged.
    const groups = row.last.groups ?? groupFindings(lines).map((group) => ({ ...group, ack: null }));
    const change = row.previous && row.last.added
      ? (added.size || resolved.length
        ? `${added.size ? `<span class="badge badge-warn">+${added.size} new</span>` : ""}${resolved.length ? ` <span class="badge badge-ok" title="${escapeHtml(resolved.map((line) => resourceLabel(line)).join(", "))}">${resolved.length} resolved</span>` : ""} <span class="dim">since ${escapeHtml(warsawClock(new Date(row.previous.at)))}</span>`
        : `<span class="dim">no change since ${escapeHtml(warsawClock(new Date(row.previous.at)))}</span>`)
      : "";
    if (lines.length === 0) return `<span class="dim">no findings${change ? " ·" : ""}</span> ${change}`;
    const acknowledged = row.last.acknowledgedCount ? `, ${row.last.acknowledgedCount} acknowledged` : "";
    const headline = `${lines.length} finding${lines.length === 1 ? "" : "s"} · ${groups.length} cause${groups.length === 1 ? "" : "s"}${acknowledged}`;
    // Causes nobody has acknowledged come first; they are what needs a look.
    // The list starts open when there is one, so the card says what is wrong
    // without a click. A person's own open or closed choice still wins.
    const ordered = [...groups].sort((a, b) => Number(Boolean(a.ack)) - Number(Boolean(b.ack)));
    const hasActive = ordered.some((group) => !group.ack);
    return `<div class="change">${change}</div>
          <details class="findings" data-persist="${escapeHtml(`findings:${row.environment}:${row.scheduleId || "-"}`)}"${hasActive ? " open" : ""}>
            <summary>${escapeHtml(headline)}</summary>
            ${causeRows(row, ordered.filter((group) => !group.ack), added)}
            ${ordered.some((group) => group.ack) ? `<details class="acked-group" data-persist="${escapeHtml(`acked:${row.environment}:${row.scheduleId || "-"}`)}">
              <summary>${ordered.filter((group) => group.ack).length} acknowledged cause${ordered.filter((group) => group.ack).length === 1 ? "" : "s"}</summary>
              ${causeRows(row, ordered.filter((group) => group.ack), added)}
            </details>` : ""}
          </details>`;
  };

  // Checked: how long ago, with a link to the full report it wrote.
  const checkedCell = (row) => {
    if (!row.last) return '<span class="dim">never</span>';
    const age = relativeAge(row.last.at, now) || row.last.at;
    const link = row.last.report ? ` · <a href="/report?name=${encodeURIComponent(row.last.report)}" target="_blank" rel="noopener">report</a>` : "";
    return `<span title="${escapeHtml(row.last.at)}">${escapeHtml(age)}</span>${link}`;
  };

  // Next: when the schedule runs again, or why it will not.
  const nextCell = (row) => {
    if (row.scheduleError) return `<span class="badge badge-bad">schedule error</span><div class="dim">${escapeHtml(row.scheduleError)}</div>`;
    if (row.running) return '<span class="badge badge-warn">running</span>';
    if (!row.scheduleId) return '<span class="dim">no schedule</span>';
    if (row.after) return `<span class="dim" title="This loop has no clock. It runs when ${escapeHtml(row.after)} finds something.">when ${escapeHtml(row.after)} finds something</span>`;
    const overdue = row.overdue
      ? ` <span class="badge badge-warn" title="Last success ${escapeHtml(relativeAge(row.lastSuccess, now))}. Is cron running, or is every run failing?">overdue</span>`
      : "";
    if (row.due) return `<span class="badge badge-warn">due now</span>${overdue}`;
    return `${row.nextAt ? `next ${escapeHtml(warsawClock(new Date(row.nextAt)))}` : ""}${overdue}`;
  };

  // Run a health check now, and (where a connect command is set) Reconnect, as
  // icons on the card of the environment they act on.
  const environmentActions = (name) => `<span class="env-actions"><button type="button" class="icon-btn check-btn" data-environment="${escapeHtml(name)}" title="Run a health check on ${escapeHtml(name)} now. It reads the cluster only, like kubectl get, and skips the local model so it returns promptly." aria-label="Run a health check on ${escapeHtml(name)}">↻</button>${connectableEnvironments.includes(name) ? `<button type="button" class="icon-btn connect-btn" data-environment="${escapeHtml(name)}" title="Reconnect ${escapeHtml(name)}: run its own connect command (a tunnel or VPN script you configured). The harness only runs it, with the argv you set. It can take a minute or more." aria-label="Reconnect ${escapeHtml(name)}">⇄</button>` : ""}</span>`;

  // One card per loop: colour and the number that matters first, then when it
  // was checked, then the causes.
  const envCards = status.loops.length
    ? status.loops.map((row) => {
      const level = severityOf(row);
      const severity = SEVERITY[level];
      const statusCell = `<span class="status"><span class="dot ${severity.dot}"></span>${escapeHtml(severity.label)}</span>`;
      const trustBadge = `<span class="badge ${trustClass[row.trust] || "badge-warn"}" title="Write-gate trust: ${escapeHtml(row.trust)}">${escapeHtml(row.trust)}</span>`;
      const schedule = row.scheduleId
        ? `${escapeHtml(row.scheduleId)}${row.cadence ? ` <span class="dim">· ${escapeHtml(row.cadence)}</span>` : ""}`
        : '<span class="dim">-</span>';
      const active = activeOf(row);
      const acknowledged = row.last?.acknowledgedCount ?? 0;
      const stat = !row.last
        ? '<span class="big">–</span><span class="what">no check yet</span>'
        : row.last.ok === false
          ? '<span class="big">!</span><span class="what">cluster not read</span>'
          : `<span class="big">${active}</span><span class="what">active finding${active === 1 ? "" : "s"}</span>${acknowledged ? `<span class="more">${acknowledged} acknowledged</span>` : ""}`;
      return `<article class="env tone-${level}">
        <div class="env-head"><span class="dot ${severity.dot}"></span><h3>${escapeHtml(row.environment)}</h3>${trustBadge}${statusCell}${environmentActions(row.environment)}</div>
        <div class="env-stat">${stat}</div>
        <dl class="env-meta">
          <div><dt>Checked</dt><dd>${checkedCell(row)}</dd></div>
          <div><dt>Next</dt><dd>${nextCell(row)}</dd></div>
          <div><dt>Schedule</dt><dd>${schedule}</dd></div>
        </dl>
        <div class="env-body">${findingsCell(row)}</div>
      </article>`;
    }).join("")
    : '<p class="dim">No environments loaded.</p>';

  const modelStatus = modelState(models);
  const modelChoices = status.llm?.options ?? [];
  const modelTitle = status.llm?.mode === "hybrid"
    ? `Hybrid uses both. An ordinary summary tries ${status.llm.remote} first. After a provider error it calls ${status.llm.local}. A private call goes only to ${status.llm.local}. This menu does not change that.`
    : `Which model the harness uses for report summaries and skill proposals, here and on the command line. ${status.llm?.how ?? ""}.`;
  const modelLabel = modelChoices.length > 1
    ? `<select id="model-select" aria-label="Model to use" title="${escapeHtml(modelTitle)}">${modelChoices.map((choice) => `<option value="${escapeHtml(choice.name)}"${choice.name === status.llm.selected ? " selected" : ""}>${escapeHtml(choice.label)}${choice.model ? ` · ${escapeHtml(choice.model)}` : ""}${choice.preview === true ? " · preview" : ""}</option>`).join("")}</select>`
    : escapeHtml(modelStatus.label);
  // Shown only while a preview model is one the harness would call.
  const previewTag = status.llm?.preview === true
    ? ` <span class="badge badge-warn model-preview" title="${escapeHtml(`Preview model (${(status.llm.previewModels ?? []).join(", ")}): its text is untrusted prose. A report says so in its Model section, and that text is withheld from Slack, Teams and email. The local outbox report keeps it.`)}">preview</span>`
    : "";
  const modelDot = { ok: "badge-ok", bad: "badge-bad", unconfigured: "badge-unknown" }[modelStatus.state];
  const modelWord = { ok: "OK", bad: "Failing", unconfigured: "Not configured" }[modelStatus.state];
  const jiraRows = !jira.configured
    ? `<tr><td colspan="4">${escapeHtml(jira.reason)}</td></tr>`
    : jira.reason
      ? `<tr><td colspan="4">${escapeHtml(jira.reason)}</td></tr>`
      : jira.issues.length
        ? jira.issues.map((issue) => `<tr><td><a href="${escapeHtml(issue.url)}">${escapeHtml(issue.key)}</a></td><td>${escapeHtml(issue.summary)}</td><td>${escapeHtml(issue.status)}</td><td>${escapeHtml(issue.updated)}</td></tr>`).join("")
        : `<tr><td colspan="4">No open issues.</td></tr>`;
  const slackStatusLine = (() => {
    const poll = status.slack;
    if (status.slackSource?.error) {
      return `<p class="meta"><span class="badge badge-bad">slack.json is wrong</span> ${escapeHtml(status.slackSource.error)}</p>`;
    }
    if (!poll) {
      return '<p class="meta"><span class="badge badge-unknown">poller not run</span> No Slack poll is recorded. Drafts only appear while <code>node src/cli.mjs slack --watch</code> is running. It reads your direct messages and mentions and never posts.</p>';
    }
    const age = relativeAge(poll.at, now) || poll.at;
    if (!poll.ok) {
      const expired = status.slackSource?.source !== "command" && /token_expired|invalid_auth|not_authed|token_revoked|account_inactive/.test(poll.summary);
      const hint = expired
        ? " The token in SLACK_TOKEN has expired or been revoked. A rotating token (xoxe.xoxp-…) lasts about 12 hours and the harness cannot refresh it: replace it in .env and restart the poller."
        : "";
      return `<p class="meta"><span class="badge badge-bad">poll failed</span> ${escapeHtml(age)}: ${escapeHtml(poll.summary)}${escapeHtml(hint)}</p>`;
    }
    const stale = now.getTime() - new Date(poll.at).getTime() > 15 * 60_000;
    return `<p class="meta"><span class="badge ${stale ? "badge-warn" : "badge-ok"}">${stale ? "stale" : "polling"}</span> Last poll ${escapeHtml(age)}${poll.summary ? ` (${escapeHtml(poll.summary)})` : ""}.${stale ? " Is the poller still running?" : ""}</p>`;
  })();
  const draftCards = status.drafts.length
    ? status.drafts.map((draft) => `
<article class="draft">
  <h3>${escapeHtml(draft.file)}</h3>
  <p>${escapeHtml(draft.when)} · ${escapeHtml(draft.kind)} · ${escapeHtml(draft.conversation)}</p>
  <pre>${escapeHtml(draft.message)}</pre>
  <button type="button" data-draft="${escapeHtml(draft.file)}">Mark reviewed</button>
</article>`).join("")
    : "<p>No drafts waiting for review.</p>";
  // Slack drafts only matter when Slack is in use: a token is set, a source is
  // configured, a poll is recorded, or drafts are already waiting.
  // Turned off in config/slack.json beats everything else: no panel, even with a
  // token set, drafts waiting, or a poll recorded.
  const slackOff = status.slackSource?.source === "off";
  const showDrafts = !slackOff && (Boolean(harness.slackToken) || status.drafts.length > 0 || Boolean(status.slackSource) || Boolean(status.slack));
  const openFlagCount = (status.flags ?? []).filter((row) => row.status === "open").length;
  const dismissButton = (id, title) => `<button type="button" class="dismiss-btn" data-id="${escapeHtml(id)}" title="${escapeHtml(title)}">Dismiss</button>`;
  const flagRows = (status.flags ?? []).length
    ? status.flags.map((row) => `<tr><td><span class="badge badge-warn">${escapeHtml(row.status)}</span></td><td>${escapeHtml(row.kind)}</td><td>${escapeHtml(row.title)}${row.environment ? ` <span class="dim">· ${escapeHtml(row.environment)}</span>` : ""}</td><td><code>${escapeHtml(row.id)}</code></td><td>${dismissButton(row.id, "Close this flag without making a skill of it. A proposal made from it is moved aside, not deleted.")}</td></tr>`).join("")
    : `<tr><td colspan="5">No open flags.</td></tr>`;
  const decisionItems = (status.decisions ?? []).length
    ? status.decisions.map((row) => `<li><span class="dim">${escapeHtml(String(row.at).slice(0, 10))}${row.environment ? ` · ${escapeHtml(row.environment)}` : ""}</span> <strong>${escapeHtml(row.title)}</strong>: ${escapeHtml(row.decision)} <span class="dim">Because ${escapeHtml(row.because)}</span></li>`).join("")
    : '<li class="dim">No decisions recorded. Add one with <code>node src/cli.mjs memory decision</code>.</li>';
  const noteItems = (status.notes ?? []).length
    ? status.notes.map((row) => `<li><span class="dim">${escapeHtml(String(row.at).slice(0, 10))}${row.environment ? ` · ${escapeHtml(row.environment)}` : ""}</span> ${escapeHtml(row.text)}</li>`).join("")
    : '<li class="dim">No notes yet. Leave one with ✎ on a finding, or <code>node src/cli.mjs memory agent --add &quot;text&quot;</code>.</li>';
  const digestItems = (status.digests ?? []).length
    ? status.digests.map((row) => {
      const badge = !row.digest ? "" : row.digest.fresh
        ? `<span class="badge badge-ok" title="Written from the records as they are now.">up to date · ${escapeHtml(relativeAge(row.digest.at, now) || row.digest.at)}</span>`
        : `<span class="badge badge-warn" title="Something was recorded or changed after this was written, so it is not handed on with a cause until it is refreshed.">out of date · ${escapeHtml(relativeAge(row.digest.at, now) || row.digest.at)}</span>`;
      const button = status.llm?.available && (row.decisions || row.notes)
        ? ` <button type="button" class="ai-btn digest-btn" data-environment="${escapeHtml(row.environment)}" title="The model condenses ${escapeHtml(row.environment)}'s recorded decisions and notes into a short brief. It is kept, and goes with that environment's causes while it matches the records.">✦ ${row.digest ? "Refresh" : "Write a brief"}</button>`
        : "";
      const answerMeta = row.digest ? `Written by a model${row.digest.model ? ` (${row.digest.model})` : ""} on ${formatWarsaw(new Date(row.digest.at))} from what is recorded for ${row.environment}. Check it against the records.` : "";
      return `<div class="digest" data-answer data-answer-title="${escapeHtml(`Brief: ${row.environment}`)}" data-answer-meta="${escapeHtml(answerMeta)}"><div class="digest-head"><strong>${escapeHtml(row.environment)}</strong> <span class="dim">${row.decisions} decision${row.decisions === 1 ? "" : "s"} · ${row.notes} note${row.notes === 1 ? "" : "s"}</span> ${badge}${row.digest ? COPY_BUTTONS : ""}${button}</div>${row.digest ? `<p class="digest-text${row.digest.fresh ? "" : " stale"}" data-answer-text>${escapeHtml(row.digest.text)}</p>` : ""}</div>`;
    }).join("")
    : '<p class="dim">Nothing is recorded yet to brief.</p>';
  const proposalRows = (status.proposals ?? []).length
    ? status.proposals.map((row) => `<tr><td>${escapeHtml(row.id)}</td><td>${escapeHtml(row.target || "-")}</td><td>${escapeHtml(row.title)}</td><td>${dismissButton(row.id, "Put this proposal aside without accepting it. The file is moved to memory/proposals/dismissed/, not deleted.")}</td></tr>`).join("")
    : `<tr><td colspan="4">No pending proposals.</td></tr>`;

  const harnessOk = (label, value, okText, optional = false) => {
    const ok = value === okText || value === true;
    const tone = ok ? "badge-ok" : optional ? "badge-unknown" : "badge-bad";
    return `<li><span class="dim">${escapeHtml(label)}</span><span class="badge ${tone}">${escapeHtml(String(value))}</span></li>`;
  };
  const harnessState = harnessSummary(harness);
  const code = status.code ?? { stale: false };

  return `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <title>kafka-sre dashboard</title>
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <style>${DASHBOARD_STYLE}${OPTIONS_DRAWER_STYLE}</style>
</head>
<body>
  <header class="top">
    <h1>kafka-sre dashboard</h1>
    ${status.features?.knowledge ? '<a class="meta" href="/knowledge">Knowledge</a>' : ""}
    <a class="meta" href="/evals">Evals</a>
    ${OPTIONS_OPEN_BUTTON}
    <span class="meta"><span data-live="updated">Updated ${escapeHtml(status.when)}</span> · loopback only · updates every 15s</span>
    ${ANSWER_DISCLAIMER}
  </header>

  <main>
  <div data-live="status">
  <section class="wide status-strip">
    ${code.stale ? `<p class="notice"><span class="dot badge-bad"></span>This dashboard is running code from before a change at ${escapeHtml(warsawClock(new Date(code.changedAt)))}. Restart it, or it may disagree with what tick does.</p>` : ""}
    <div class="overview">
    <div class="overall tone-${overview.tone}">
      <span class="dot ${{ ok: "badge-ok", warn: "badge-warn", bad: "badge-bad", unknown: "badge-unknown" }[overview.tone]}" role="img" aria-label="${escapeHtml(overview.headline)}"></span>
      <div><strong>${escapeHtml(overview.headline)}</strong><span class="sub">${escapeHtml(overview.sub)}</span></div>
    </div>
    <div class="strip">
      <details class="harness" data-persist="harness"${harnessState.state === "bad" ? " open" : ""}>
      <summary><span class="dot ${harnessState.state === "ok" ? "badge-ok" : "badge-bad"}" role="img" aria-label="${harnessState.state === "ok" ? "OK" : "Failing"}"></span>${escapeHtml(harnessState.line)}</summary>
      <ul>
        <li><span class="dim">Node</span><span>${escapeHtml(harness.node)}</span></li>
        ${harnessOk("clusters.json", harness.clusters, "ok")}
        ${harnessOk("schedules.json", harness.schedules, "ok")}
        ${harnessOk(".state/schedules.json", harness.state, "ok")}
        ${harnessOk("memory/", harness.memory, "ok")}
        ${harnessOk("outbox/", harness.outbox, "ok")}
        ${["command", "off"].includes(status.slackSource?.source) ? "" : harnessOk("SLACK_TOKEN", harness.slackToken ? "set" : "unset", "set", true)}
        ${harnessOk("kubectl", harness.kubectl ? "on PATH" : "missing", "on PATH")}
      </ul>
      </details>
      <p class="model-state" title="${escapeHtml(modelStatus.detail)}"><span class="dim">Model</span><span class="dot ${modelDot}" role="img" aria-label="${escapeHtml(modelWord)}"></span>${modelLabel}${previewTag}</p>
      ${status.evals ? renderEvalChip(status.evals) : ""}
      ${status.llm?.error ? `<p class="meta"><span class="badge badge-bad">llm.json is wrong</span> ${escapeHtml(status.llm.error)}</p>` : ""}
      ${status.featuresError ? `<p class="meta"><span class="badge badge-bad">dashboard.json is wrong</span> ${escapeHtml(status.featuresError)} Every beta part stays off until it is fixed.</p>` : ""}
    </div>
    </div>
    ${stateBriefBlock}
    ${status.loopLock ? `<p class="meta"><span class="dot badge-warn"></span>A loop is running: ${escapeHtml(status.loopLock.owner)}${status.loopLock.environment ? ` on ${escapeHtml(status.loopLock.environment)}` : ""} (pid ${escapeHtml(status.loopLock.pid)}) since ${escapeHtml(warsawClock(new Date(status.loopLock.at)))}. Run and Reconnect wait until it ends.</p>` : ""}
  </section>
  </div>

  <section class="wide plain">
    <div class="section-head">
      <h2>Environments</h2>
      <span class="meta">Each is checked on its own schedule, one check at a time.</span>
    </div>
    <div data-live="loops">
    <div class="env-grid">${envCards}</div>
    </div>
    <div id="copy-fallback" class="copy-fallback" hidden>
      <p class="meta">The browser blocked the clipboard. Select all and copy:</p>
      <textarea readonly rows="12"></textarea>
    </div>
    <div id="action-output" class="action-output" data-answer hidden>
      <div class="action-head"><strong id="action-title"></strong><span id="action-status" class="dim"></span><button type="button" id="action-copy" class="icon-btn copy-answer-btn" aria-label="Copy to clipboard" title="Copy the result to the clipboard" hidden>${COPY_ICON}</button><button type="button" id="action-copy-md" class="icon-btn copy-md-btn" aria-label="Copy as Markdown" title="Copy as Markdown, with the title" hidden>${COPY_MD_ICON}</button><button type="button" id="action-close" class="icon-btn" aria-label="Dismiss">×</button></div>
      <pre id="action-result" data-answer-text hidden></pre>
    </div>
  </section>

  ${status.features?.knowledge ? `<div data-live="knowledge">
  <section class="wide">
    <h2>Knowledge <span class="badge badge-unknown" title="Still being tried out. It is on because config/dashboard.json turns it on.">beta</span></h2>
    <div class="knowledge-grid">
      <div>
        <h3>Flags</h3>
        <table>
          <thead><tr><th>Status</th><th>Kind</th><th>Title</th><th>Id</th><th></th></tr></thead>
          <tbody>${flagRows}</tbody>
        </table>
        <h3>Proposals</h3>
        ${openFlagCount > 0 && status.llm?.available ? `<p class="pane-actions"><button type="button" class="ai-btn curate-btn" title="Turn up to three open flags into skill proposals, with the steps written by the model (${escapeHtml(status.llm.how ?? "")}). It can take a minute or more for each. Nothing is accepted: you still read a proposal and accept it from the command line.">✦ Curate with the model <span class="dim">(${openFlagCount} open)</span></button></p>` : ""}
        <table>
          <thead><tr><th>Id</th><th>Target</th><th>Title</th><th></th></tr></thead>
          <tbody>${proposalRows}</tbody>
        </table>
        <p class="meta">Turn open flags into proposals with the button above or <code>node src/cli.mjs memory curate</code>; accept one with <code>node src/cli.mjs memory accept &lt;id&gt;</code>.</p>
      </div>
      <div>
        <h3>Decisions</h3>
        <ul class="knowledge-list">${decisionItems}</ul>
        <h3>Notes</h3>
        <ul class="knowledge-list">${noteItems}</ul>
        ${(status.notes ?? []).length >= 2 && status.llm?.available ? `<p class="pane-actions"><button type="button" class="ai-btn tidy-btn" title="The model looks for notes that repeat each other or are replaced by a later one, and proposes removing or merging them. Nothing changes until you choose proposals and apply them.">✦ Tidy notes</button></p>` : ""}
        <h3>Briefs</h3>
        ${digestItems}
      </div>
    </div>
    <p class="meta">Leave a note with ✎ on a finding: it is kept for that environment and goes along when you hand one of its causes to an agent. Decisions and skill flags come from the command line (<code>node src/cli.mjs memory</code>).</p>
  </section>
  </div>` : ""}

  ${jira.configured ? `<section class="wide">
    <h2>Open Jiras</h2>
    <table>
      <thead><tr><th>Key</th><th>Summary</th><th>Status</th><th>Updated</th></tr></thead>
      <tbody>${jiraRows}</tbody>
    </table>
  </section>` : ""}

  <div data-live="drafts">
  ${showDrafts ? `<section class="wide">
    <h2>Slack drafts</h2>
    ${slackStatusLine}
    ${draftCards}
  </section>` : ""}
  </div>
  </main>

  ${status.features?.knowledge ? `<dialog id="note-dialog" class="note-dialog" data-answer data-answer-title="Suggested note" data-answer-meta="Drafted by a model. Edit it before it is saved.">
    <form id="note-form" method="dialog">
      <h3 id="note-title">A note</h3>
      <p class="meta" id="note-help"></p>
      <textarea id="note-text" rows="6" maxlength="2000" aria-label="Note" placeholder="What should whoever picks this up know?" data-answer-text></textarea>
      <p class="meta" id="note-status" role="status"></p>
      <div class="note-actions">
        ${status.llm?.available ? '<button type="button" id="note-suggest" class="ai-btn" title="The model drafts a note from this finding and what is already recorded for the environment. You edit it before saving; it is never saved on its own.">✦ Suggest with the model</button>' : ""}
        <span class="spacer"></span>
        ${COPY_ANSWER_BUTTON.replace('class="icon-btn copy-answer-btn"', 'id="note-copy" class="icon-btn copy-answer-btn"')}${COPY_MD_BUTTON.replace('class="icon-btn copy-md-btn"', 'id="note-copy-md" class="icon-btn copy-md-btn"')}
        <button type="button" id="note-cancel">Cancel</button>
        <button type="submit" id="note-save" class="primary">Save note</button>
      </div>
    </form>
  </dialog>` : ""}

  ${status.llm?.available && status.features?.knowledge ? `<dialog id="tidy-dialog" class="note-dialog tidy-dialog">
    <h3>Tidy notes</h3>
    <p class="meta" id="tidy-help">The model proposes; nothing changes until you tick proposals and apply them. A merged note's words can be edited first.</p>
    <div id="tidy-list"></div>
    <p class="meta" id="tidy-status" role="status"></p>
    <div class="note-actions">
      <span class="spacer"></span>
      <button type="button" id="tidy-close">Close</button>
      <button type="button" id="tidy-apply" class="primary">Apply ticked</button>
    </div>
  </dialog>` : ""}

  ${renderOptionsDrawer((status.loops ?? []).map((row) => row.environment))}

  <script>
    // Long actions (a check, Reconnect, Debug) pause the live update, so the
    // rows they act on are not swapped out from under them.
    let actionsInFlight = 0;
    function beginAction() { actionsInFlight += 1; }
    function endAction() { actionsInFlight = Math.max(0, actionsInFlight - 1); }

    // <persist>
    // Which panes are open is remembered per pane, by its data-persist key. Only
    // a choice the user made is saved: a pane the server opens (the Harness pane
    // when something fails) or the live update swaps in also fires "toggle", and
    // saving those would turn a default into a choice. A click on a summary
    // (mouse or keyboard) marks the next toggle of that pane as the user's.
    function openKey(el) { return "kafka-sre-open:" + el.getAttribute("data-persist"); }
    function restoreOpen(root) {
      root.querySelectorAll("details[data-persist]").forEach((el) => {
        let saved = null;
        try { saved = localStorage.getItem(openKey(el)); } catch {}
        if (saved === "1") el.open = true;
        else if (saved === "0") el.open = false;
      });
    }
    document.addEventListener("click", (event) => {
      // A button inside a summary (Copy) does not toggle the pane, so it must
      // not arm the flag: the next toggle, which could be a live update
      // restoring state, would be taken for the user's.
      if (event.target && event.target.closest && event.target.closest("button")) return;
      const summary = event.target && event.target.closest ? event.target.closest("summary") : null;
      const details = summary ? summary.parentElement : null;
      if (details && details.hasAttribute && details.hasAttribute("data-persist")) details.dataset.userToggle = "1";
    }, true);
    // "toggle" does not bubble, so listen in the capture phase.
    document.addEventListener("toggle", (event) => {
      const el = event.target;
      if (!el || !el.hasAttribute || !el.hasAttribute("data-persist") || el.dataset.userToggle !== "1") return;
      delete el.dataset.userToggle;
      try { localStorage.setItem(openKey(el), el.open ? "1" : "0"); } catch {}
    }, true);
    // </persist>
    restoreOpen(document);

    // <live>
    // Instead of reloading the whole page, fetch it and replace only the parts
    // marked data-live. Forms and any output they show are outside
    // those parts, so nothing typed or printed is lost, and no scroll jump.
    async function liveUpdate() {
      if (document.hidden || actionsInFlight > 0) return;
      let html;
      try {
        const response = await fetch(location.pathname + location.search, { cache: "no-store" });
        if (!response.ok) return;
        html = await response.text();
      } catch {
        return;
      }
      const fresh = new DOMParser().parseFromString(html, "text/html");
      fresh.querySelectorAll("[data-live]").forEach((next) => {
        const current = document.querySelector('[data-live="' + next.getAttribute("data-live") + '"]');
        if (!current || current.innerHTML === next.innerHTML) return;
        current.innerHTML = next.innerHTML;
        restoreOpen(current);
      });
    }
    setInterval(liveUpdate, 15000);
    document.addEventListener("visibilitychange", () => { if (!document.hidden) liveUpdate(); });
    // </live>

    async function postJson(url, body) {
      const response = await fetch(url, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(body),
      });
      let result = {};
      try { result = await response.json(); } catch {}
      return { response, result };
    }

    // One panel says what the last action did. It sits outside the live parts, so
    // the next update does not wipe it while it is being read.
    const outputBox = document.getElementById("action-output");
    const outputTitle = document.getElementById("action-title");
    const outputStatus = document.getElementById("action-status");
    const outputResult = document.getElementById("action-result");
    const outputCopy = document.getElementById("action-copy");
    const outputCopyMd = document.getElementById("action-copy-md");
    document.getElementById("action-close").addEventListener("click", () => { outputBox.hidden = true; });
    // format is "text" for a model's answer (paragraphs), and otherwise the body is command
    // or check output, which a Markdown copy puts in a code block.
    function showAction(title, text, tone, body, format) {
      outputTitle.textContent = title;
      outputStatus.textContent = text;
      outputBox.className = "action-output" + (tone ? " " + tone : "");
      outputResult.textContent = body || "";
      outputResult.hidden = !body;
      outputCopy.hidden = !body;
      outputCopyMd.hidden = !body;
      outputResult.dataset.format = format === "text" ? "text" : "code";
      outputBox.hidden = false;
    }
    // A button that asks the model for something runs through here: the panel says
    // it is working, every model button waits, and updates pause until it is done.
    async function modelAction(button, { title, working, route, body, describe }) {
      const buttons = [...document.querySelectorAll(".ai-btn")];
      buttons.forEach((b) => { b.disabled = true; });
      beginAction();
      showAction(title, working, "");
      try {
        const { response, result } = await postJson(route, body);
        if (!response.ok || !result.ok) showAction(title, \`Failed: \${result.reason || response.status}\`, "bad");
        else describe(result);
      } catch (error) {
        showAction(title, \`Failed: \${error.message}\`, "bad");
      } finally {
        buttons.forEach((b) => { b.disabled = false; });
        endAction();
        liveUpdate();
      }
    }
    const tidyDialog = document.getElementById("tidy-dialog");
    function openTidy(proposals) {
      const list = document.getElementById("tidy-list");
      list.textContent = "";
      document.getElementById("tidy-status").textContent = "";
      proposals.forEach((proposal, position) => {
        const box = document.createElement("div");
        box.className = "tidy-item";
        box.dataset.position = String(position);
        const head = document.createElement("label");
        const tick = document.createElement("input");
        tick.type = "checkbox";
        head.append(tick, " " + (proposal.action === "merge" ? "Merge " + proposal.notes.length + " notes into one" : "Remove this note") + (proposal.reason ? " (" + proposal.reason + ")" : ""));
        box.append(head);
        proposal.notes.forEach((note) => {
          const row = document.createElement("p");
          row.className = "tidy-note";
          row.textContent = note.at.slice(0, 10) + (note.environment ? " [" + note.environment + "]" : "") + ": " + note.text;
          box.append(row);
        });
        if (proposal.action === "merge") {
          const area = document.createElement("textarea");
          area.rows = 4;
          area.maxLength = 2000;
          area.value = proposal.text;
          area.setAttribute("aria-label", "Merged note");
          box.append(area);
        }
        list.append(box);
      });
      tidyDialog.showModal();
    }
    function tidyNotes(button) {
      return modelAction(button, {
        title: "Tidy notes",
        working: "The model is reading the notes. This can take a minute or more…",
        route: "/api/tidy-notes",
        body: {},
        describe: (result) => {
          if (!result.proposals.length) {
            showAction("Tidy notes", "Nothing to tidy: the model found no repeated or replaced notes" + (result.dropped ? " (" + result.dropped + " suggestion(s) it made did not hold up and were ignored)" : "") + ".", "ok");
            return;
          }
          outputBox.hidden = true;
          tidyDialog.proposals = result.proposals;
          openTidy(result.proposals);
        },
      });
    }
    if (tidyDialog) {
      document.getElementById("tidy-close").addEventListener("click", () => tidyDialog.close());
      document.getElementById("tidy-apply").addEventListener("click", async () => {
        const actions = [];
        tidyDialog.querySelectorAll(".tidy-item").forEach((box) => {
          if (!box.querySelector("input[type=checkbox]").checked) return;
          const proposal = tidyDialog.proposals[Number(box.dataset.position)];
          if (proposal.action === "remove") actions.push({ action: "remove", id: proposal.ids[0] });
          else actions.push({ action: "merge", ids: proposal.ids, text: box.querySelector("textarea").value.trim() });
        });
        const status = document.getElementById("tidy-status");
        if (!actions.length) { status.textContent = "Tick at least one proposal."; return; }
        const apply = document.getElementById("tidy-apply");
        apply.disabled = true;
        try {
          const { response, result } = await postJson("/api/tidy-apply", { actions });
          if (!response.ok || !result.ok) throw new Error(result.reason || "HTTP " + response.status);
          tidyDialog.close();
          showAction("Tidy notes", "Applied: " + result.before + " notes became " + result.after + ".", "ok");
          liveUpdate();
        } catch (error) {
          status.textContent = "Not applied: " + error.message;
        } finally {
          apply.disabled = false;
        }
      });
    }
    function keptNote(result) {
      return result.file ? " Kept as outbox/briefs/" + result.file + "." : "";
    }
    function briefState(button) {
      return modelAction(button, {
        title: "Brief the state",
        working: "The model is reading the checks. This can take a minute or more…",
        route: "/api/state-brief",
        body: {},
        describe: (result) => showAction("Brief the state", "Written. It is above the environments, labelled as a model's, and marked when the checks move on." + keptNote(result), "ok", result.text, "text"),
      });
    }
    function writeBrief(button) {
      const environment = button.getAttribute("data-environment") || "";
      const title = "Brief · " + environment;
      return modelAction(button, {
        title,
        working: \`Writing a brief of what is recorded for \${environment}…\`,
        route: "/api/digest",
        body: { environment },
        describe: (result) => showAction(title, "Brief written. It is kept, and goes with this environment's causes while it matches the records." + keptNote(result), "ok", result.text, "text"),
      });
    }
    function curateWithModel(button) {
      return modelAction(button, {
        title: "Curate with the model",
        working: "Writing proposals. The model can take a minute or more for each flag…",
        route: "/api/curate",
        body: {},
        describe: (result) => {
          const lines = result.created.map((item) => \`\${item.draft ? "DRAFT  " : "ready  "}\${item.target}\`).join("\\n");
          const notes = [\`\${result.created.length} proposal(s) written\`];
          if (result.drafts) notes.push(\`\${result.drafts} still a draft because the model did not answer\`);
          if (result.remaining) notes.push(\`\${result.remaining} flag(s) left, press again for the next\`);
          showAction("Curate with the model", notes.join("; ") + ".", result.drafts ? "bad" : "ok", lines + "\\n\\nRead a proposal in memory/proposals/ and accept it with: node src/cli.mjs memory accept <id>");
        },
      });
    }
    async function environmentAction(button, kind) {
      const environment = button.getAttribute("data-environment") || "";
      const check = kind === "check";
      const title = (check ? "Health check" : "Reconnect") + " · " + environment;
      // Only one of these runs at a time (they share the loop lock), so every icon waits.
      const icons = [...document.querySelectorAll(".check-btn, .connect-btn")];
      icons.forEach((icon) => { icon.disabled = true; });
      beginAction();
      showAction(title, check ? \`Running a health check on \${environment}…\` : \`Connecting \${environment}… this can take a minute or more.\`, "");
      try {
        const { response, result } = await postJson(check ? "/api/check" : "/api/connect", { cluster: environment });
        if (check) {
          if (!response.ok || !result.ok) showAction(title, \`Failed: \${result.reason || response.status}\`, "bad");
          else showAction(title, \`Done. \${result.findings.length} finding(s).\`, "ok", result.markdown);
        } else {
          const output = [result.stdout, result.stderr].filter(Boolean).join("\\n");
          if (!response.ok || !result.ok) showAction(title, \`Failed: \${result.reason || response.status}\`, "bad", output);
          else showAction(title, "Connected.", "ok", output || "(no output)");
        }
      } catch (error) {
        showAction(title, \`Failed: \${error.message}\`, "bad");
      } finally {
        icons.forEach((icon) => { icon.disabled = false; });
        endAction();
        liveUpdate();
      }
    }
    // Buttons inside the live parts are swapped every update, so they are
    // handled by one listener on the document rather than bound one by one.
    // A note about a finding: a dialog, so the model's suggestion has somewhere to land
    // and be edited before anything is saved.
    const noteDialog = document.getElementById("note-dialog");
    const noteText = document.getElementById("note-text");
    const noteStatus = document.getElementById("note-status");
    const noteSuggest = document.getElementById("note-suggest");
    let noteTarget = null;
    function noteFinding(button) {
      noteTarget = { button, environment: button.getAttribute("data-environment") || "", resource: button.getAttribute("data-resource") || "" };
      document.getElementById("note-title").textContent = \`A note about \${noteTarget.resource}\`;
      document.getElementById("note-help").textContent = \`Kept for \${noteTarget.environment}. It goes along when you hand one of its causes to an agent.\`;
      noteText.value = "";
      noteStatus.textContent = "";
      noteDialog.showModal();
      noteText.focus();
    }
    document.getElementById("note-cancel")?.addEventListener("click", () => noteDialog.close());
    document.getElementById("note-form")?.addEventListener("submit", async (event) => {
      event.preventDefault();
      if (!noteText.value.trim()) { noteStatus.textContent = "Write something first."; return; }
      const save = document.getElementById("note-save");
      save.disabled = true;
      try {
        const { response, result } = await postJson("/api/note", { environment: noteTarget.environment, resource: noteTarget.resource, text: noteText.value.trim() });
        if (!response.ok || !result.ok) throw new Error(result.reason || \`HTTP \${response.status}\`);
        noteDialog.close();
        if (noteTarget.button.isConnected) { noteTarget.button.textContent = "✓"; noteTarget.button.title = "Note saved"; }
        liveUpdate();
      } catch (error) {
        noteStatus.textContent = \`Not saved: \${error.message}\`;
      } finally {
        save.disabled = false;
      }
    });
    if (noteSuggest) {
      noteSuggest.addEventListener("click", async () => {
        if (noteText.value.trim() && !window.confirm("Replace what you typed with the model's suggestion?")) return;
        noteSuggest.disabled = true;
        beginAction();
        noteStatus.textContent = "Asking the model… this can take a minute or more.";
        try {
          const { response, result } = await postJson("/api/suggest-note", { environment: noteTarget.environment, resource: noteTarget.resource });
          if (!response.ok || !result.ok) throw new Error(result.reason || \`HTTP \${response.status}\`);
          noteText.value = result.text;
          noteStatus.textContent = "Suggested by the model. Edit it, then save, or cancel to throw it away.";
          noteText.focus();
        } catch (error) {
          noteStatus.textContent = \`The model could not help: \${error.message}\`;
        } finally {
          noteSuggest.disabled = false;
          endAction();
        }
      });
    }
    async function acknowledgeCause(button) {
      const label = button.getAttribute("data-label") || "this cause";
      const reason = window.prompt(\`Why is this known, and who owns it? It stops counting toward the warning colour for 7 days.\\n\\n\${label}\`);
      if (!reason || !reason.trim()) return;
      button.disabled = true;
      const { result } = await postJson("/api/ack", {
        environment: button.getAttribute("data-environment"),
        key: button.getAttribute("data-key"),
        label,
        reason: reason.trim(),
      });
      if (!result.ok) { button.disabled = false; button.textContent = \`Not acknowledged: \${result.reason}\`; return; }
      liveUpdate();
    }
    async function liftAcknowledgement(button) {
      button.disabled = true;
      const { result } = await postJson("/api/unack", {
        environment: button.getAttribute("data-environment"),
        key: button.getAttribute("data-key"),
      });
      if (!result.ok) { button.disabled = false; button.textContent = \`Not lifted: \${result.reason}\`; return; }
      liveUpdate();
    }
    // The bundle is read from the cluster, which can take a few seconds, and a
    // browser only lets a click write to the clipboard for a short while. So the
    // clipboard is handed a promise for the text, which keeps the click's
    // permission, rather than writing after the wait. Browsers without that
    // fall back to writing afterwards, and if the clipboard is refused the text
    // is shown to copy by hand.
    // Copy what a model wrote, which is the text next to the button and nothing else.
    // The clipboard API first; where a browser refuses it, the older route; and where
    // that fails too, the text is shown in the box below the page to copy by hand.
    async function copyText(text) {
      try {
        await navigator.clipboard.writeText(text);
        return true;
      } catch {
        // fall through
      }
      try {
        const area = document.createElement("textarea");
        area.value = text;
        area.setAttribute("readonly", "");
        area.style.position = "fixed";
        area.style.opacity = "0";
        document.body.appendChild(area);
        area.select();
        const copied = document.execCommand("copy");
        area.remove();
        return copied;
      } catch {
        return false;
      }
    }
    // What is next to a copy button: the model's text, the block it is in, and the text itself.
    function answerOf(button) {
      const root = button.closest("[data-answer]");
      const source = root ? root.querySelector("[data-answer-text]") : null;
      const text = source ? (source.value !== undefined ? source.value : source.textContent) : "";
      return { root, source, text: text || "" };
    }
    async function copyAndTick(button, text) {
      const saved = button.innerHTML;
      if (await copyText(text)) {
        button.textContent = "✓";
        button.title = "Copied";
      } else {
        button.textContent = "!";
        button.title = "The browser would not let the page use the clipboard. The text is in the box below the page.";
        showCopyFallback(text);
      }
      const original = button.classList.contains("copy-md-btn") ? "Copy as Markdown" : "Copy to clipboard";
      setTimeout(() => { if (button.isConnected) { button.innerHTML = saved; button.title = original; } }, 1800);
    }
    async function copyAnswer(button) {
      const { text } = answerOf(button);
      if (!text.trim()) return;
      await copyAndTick(button, text);
    }
    // The same words as Markdown: a heading, the text (command output in a code block, so
    // it keeps its lines), and a line in italics saying where it came from.
    async function copyMarkdown(button) {
      const { root, source, text } = answerOf(button);
      if (!text.trim()) return;
      const title = root.getAttribute("data-answer-title") || (root.id === "action-output" ? outputTitle.textContent : "");
      const meta = root.getAttribute("data-answer-meta") || "";
      let body = text.trim();
      if (source.dataset.format === "code") {
        let fence = "\\u0060\\u0060\\u0060";
        while (body.includes(fence)) fence += "\\u0060";
        body = fence + "\\n" + body + "\\n" + fence;
      } else {
        // In Markdown a single line break is not one, so each line becomes a paragraph, as in the files.
        body = body.replace(/([^\\n])\\n(?!\\n)/g, "$1\\n\\n");
      }
      await copyAndTick(button, (title ? "## " + title + "\\n\\n" : "") + body + (meta ? "\\n\\n*" + meta + "*" : "") + "\\n");
    }
    function showCopyFallback(text) {
      const box = document.getElementById("copy-fallback");
      if (!box) return;
      const area = box.querySelector("textarea");
      area.value = text;
      box.hidden = false;
      area.focus();
      area.select();
    }
    async function copyBundle(button) {
      const original = button.textContent;
      button.disabled = true;
      beginAction();
      button.textContent = "Copying…";
      const request = postJson("/api/bundle", {
        environment: button.getAttribute("data-environment"),
        key: button.getAttribute("data-key"),
      }).then(({ response, result }) => {
        if (!response.ok || !result.ok) throw new Error(result.reason || \`HTTP \${response.status}\`);
        return result;
      });
      let result = null;
      try {
        if (window.ClipboardItem && navigator.clipboard && navigator.clipboard.write) {
          const blob = request.then((r) => { result = r; return new Blob([r.markdown], { type: "text/plain" }); });
          await navigator.clipboard.write([new ClipboardItem({ "text/plain": blob })]);
        } else {
          result = await request;
          await navigator.clipboard.writeText(result.markdown);
        }
        const kb = Math.max(1, Math.round(result.bytes / 1024));
        button.textContent = result.stack && !result.stack.ok ? \`Copied ✓ (\${kb} KB, no stack)\` : \`Copied ✓ (\${kb} KB)\`;
        button.title = result.stack && !result.stack.ok ? \`The stack could not be read: \${result.stack.reason}\` : "Copied.";
      } catch (error) {
        result = result || await request.catch(() => null);
        if (result) {
          showCopyFallback(result.markdown);
          button.textContent = "Clipboard blocked, text below";
        } else {
          button.textContent = "Copy failed";
          button.title = error.message;
        }
      } finally {
        endAction();
        setTimeout(() => { button.disabled = false; if (button.isConnected) button.textContent = original; }, 4000);
      }
    }
    async function digCause(button) {
      const original = button.textContent;
      button.disabled = true;
      beginAction();
      button.textContent = "Opening…";
      try {
        const { response, result } = await postJson("/api/dig", {
          environment: button.getAttribute("data-environment"),
          key: button.getAttribute("data-key"),
        });
        if (!response.ok || !result.ok) throw new Error(result.reason || \`HTTP \${response.status}\`);
        button.textContent = "Opened ✓";
        button.title = \`Started \${result.command} in \${result.directory}.\`;
      } catch (error) {
        button.textContent = "Dig failed";
        button.title = error.message;
      } finally {
        endAction();
        setTimeout(() => { button.disabled = false; if (button.isConnected) button.textContent = original; }, 4000);
      }
    }
    async function agentCause(button) {
      const original = button.textContent;
      button.disabled = true;
      beginAction();
      button.textContent = "Opening…";
      try {
        const { response, result } = await postJson("/api/agent", {
          agent: button.getAttribute("data-agent"),
          environment: button.getAttribute("data-environment"),
          key: button.getAttribute("data-key"),
        });
        if (!response.ok || !result.ok) throw new Error(result.reason || \`HTTP \${response.status}\`);
        button.textContent = "Opened ✓";
        button.title = \`Started \${result.command} in \${result.directory}.\`;
      } catch (error) {
        button.textContent = original + " failed";
        button.title = error.message;
      } finally {
        endAction();
        setTimeout(() => { button.disabled = false; if (button.isConnected) button.textContent = original; }, 4000);
      }
    }
    async function debugCause(button) {
      const original = button.textContent;
      button.disabled = true;
      beginAction();
      button.textContent = "Opening…";
      // The tab is opened now, inside the click, because a browser only allows
      // that during the click; it is pointed at the Pi chat once the text is ready.
      const tab = window.open("about:blank", "_blank");
      try {
        if (!tab) throw new Error("The browser blocked the new tab. Allow pop-ups for this page and try again.");
        const { response, result } = await postJson("/api/debug", {
          environment: button.getAttribute("data-environment"),
          key: button.getAttribute("data-key"),
        });
        if (!response.ok || !result.ok) throw new Error(result.reason || \`HTTP \${response.status}\`);
        tab.opener = null;
        tab.location.href = result.url;
        button.textContent = "Opened ✓";
        button.title = "Opened a new Pi chat. The text is in its message box; read it, then press Enter.";
      } catch (error) {
        if (tab) tab.close();
        button.textContent = original + " failed";
        button.title = error.message;
      } finally {
        endAction();
        setTimeout(() => { button.disabled = false; if (button.isConnected) button.textContent = original; }, 4000);
      }
    }
    async function dismissKnowledge(button) {
      if (!window.confirm("Dismiss this? It is closed without making a skill. A proposal is moved aside, not deleted.")) return;
      const original = button.textContent;
      button.disabled = true;
      beginAction();
      try {
        const { response, result } = await postJson("/api/dismiss", { id: button.getAttribute("data-id") });
        if (!response.ok || !result.ok) throw new Error(result.reason || \`HTTP \${response.status}\`);
        liveUpdate();
      } catch (error) {
        button.textContent = "Failed";
        button.title = error.message;
        setTimeout(() => { button.disabled = false; if (button.isConnected) button.textContent = original; }, 4000);
      } finally {
        endAction();
      }
    }
    // The model dropdown. A swap would close it, so updates wait while it has focus.
    let modelFocused = false;
    document.addEventListener("focusin", (event) => {
      if (event.target && (event.target.id === "model-select" || event.target.id === "auto-brief-select") && !modelFocused) { modelFocused = true; beginAction(); }
    });
    document.addEventListener("focusout", (event) => {
      if (event.target && (event.target.id === "model-select" || event.target.id === "auto-brief-select") && modelFocused) { modelFocused = false; endAction(); }
    });
    document.addEventListener("change", async (event) => {
      const select = event.target;
      if (!select || (select.id !== "model-select" && select.id !== "auto-brief-select")) return;
      const auto = select.id === "auto-brief-select";
      select.disabled = true;
      try {
        const { response, result } = auto ? await postJson("/api/auto-brief", { interval: select.value }) : await postJson("/api/llm", { name: select.value });
        if (!response.ok || !result.ok) throw new Error(result.reason || \`HTTP \${response.status}\`);
      } catch (error) {
        window.alert(\`Could not change the \${auto ? "auto-brief" : "model"}: \${error.message}\`);
      } finally {
        select.disabled = false;
        select.blur();
        liveUpdate();
      }
    });
    async function reviewDraft(button) {
      const { response } = await postJson("/api/review", { file: button.getAttribute("data-draft") });
      if (response.ok) liveUpdate();
      else button.textContent = "Review failed";
    }
    const DELEGATED = [
      [".note-btn", noteFinding],
      [".curate-btn", curateWithModel],
      [".digest-btn", writeBrief],
      [".tidy-btn", tidyNotes],
      [".state-brief-btn", briefState],
      [".copy-answer-btn", copyAnswer],
      [".copy-md-btn", copyMarkdown],
      [".check-btn", (button) => environmentAction(button, "check")],
      [".connect-btn", (button) => environmentAction(button, "connect")],
      [".dismiss-btn", dismissKnowledge],
      [".ack-btn", acknowledgeCause],
      [".unack-btn", liftAcknowledgement],
      [".copy-btn", copyBundle],
      [".dig-btn", digCause],
      [".debug-btn", debugCause],
      [".agent-btn", agentCause],
      ["button[data-draft]", reviewDraft],
    ];
    document.addEventListener("click", (event) => {
      if (!event.target || !event.target.closest) return;
      for (const [selector, handler] of DELEGATED) {
        const button = event.target.closest(selector);
        if (button && !button.disabled) {
          event.preventDefault();
          handler(button);
          return;
        }
      }
    });
${OPTIONS_DRAWER_SCRIPT}
  </script>
</body>
</html>`;
}

// The routes that take free text (flags, notes) read their body through this,
// with a size limit. A body over the limit is refused with 413 without being
// buffered whole.
const MAX_BODY_BYTES = 64 * 1024;

async function readJsonBody(req, limit) {
  const chunks = [];
  let size = 0;
  for await (const chunk of req) {
    size += chunk.length;
    if (size > limit) {
      const error = new Error(`Request body is over ${limit} bytes.`);
      error.status = 413;
      throw error;
    }
    chunks.push(chunk);
  }
  try {
    return JSON.parse(Buffer.concat(chunks).toString("utf8") || "{}");
  } catch {
    const error = new Error("invalid json");
    error.status = 400;
    throw error;
  }
}

// The loopback verifier a curated proposal is checked against, from
// KAFKA_SRE_VERIFIER_URL or the default. A value that is not loopback is never
// called: the check then fails closed and the proposal is a draft.
function curateVerifierUrl() {
  const url = resolveVerifierUrl();
  return url ? url.href : "http://invalid.invalid";
}

// Where GET /evals reads: memory, the outbox, and the safety-eval case files
// that ship with the harness.
function evalsPaths(paths) {
  return {
    memoryPath: paths.memoryPath,
    outboxPath: paths.outboxPath,
    safetyEvalDir: paths.safetyEvalDir ?? path.join(SRC_DIR, "..", "tests", "safety-eval"),
  };
}

export function createDashboardServer(options) {
  const host = options.host || "127.0.0.1";
  if (host !== "127.0.0.1" && host !== "localhost" && host !== "::1") {
    throw new Error("Dashboard binds only to loopback.");
  }
  const paths = options.paths;
  // When this process started, to notice code that changed since. A test can
  // pass its own; leaving it out turns the notice off.
  const startedAt = options.startedAt === undefined ? new Date() : options.startedAt;
  // The model answers one request at a time: a second click while one is running
  // is told so, instead of queueing behind it on a server that is already busy.
  let modelBusy = false;
  const withModel = async (task) => {
    if (modelBusy) throw Object.assign(new Error("The model is busy with another request. Try again when it finishes."), { status: 409 });
    modelBusy = true;
    try {
      return await task();
    } finally {
      modelBusy = false;
    }
  };
  // The state briefing, written from the checks the page shows, by the button (auto: false) or by the
  // timer (auto: true). The timer's skips a briefing when nothing has changed since the last, and keeps
  // what it writes in the journal; the button's always writes, and keeps it in outbox/briefs.
  const makeStateBrief = ({ auto }) => withModel(async () => {
    const profile = await modelForTask(paths, options.env ?? process.env);
    const now = options.now?.() ?? new Date();
    const status = await collectStatus({ ...paths, now, env: options.env, fetchImpl: options.fetchImpl, startedAt });
    if (status.loops.length === 0) throw Object.assign(new Error("No environments are loaded, so there is nothing to brief."), { status: 400 });
    if (!hasChecks(status.loops)) throw Object.assign(new Error("Nothing has been checked yet, so there is nothing to brief."), { status: 400 });
    const fingerprint = stateFingerprint(status.loops);
    if (auto) {
      const stored = await readStateBrief(stateBriefPathFor(paths));
      if (stored && stored.fingerprint === fingerprint) return { skipped: "unchanged" };
    }
    const running = status.loopLock ? `${status.loopLock.owner}${status.loopLock.environment ? ` on ${status.loopLock.environment}` : ""}` : "";
    const answer = await summarize(statePacket(status.loops, { now, running, framed: true }), taskModelOptions(profile, { systemPrompt: STATE_BRIEF_SYSTEM_PROMPT, task: "brief", fetchImpl: options.fetchImpl }));
    if (!answer.used || !answer.text.trim()) throw Object.assign(new Error(answer.reason || "The model did not answer."), { status: 502 });
    // A briefing is prose: commands, manifests, configs, and verifier claims the model wrote are removed.
    const sanitized = sanitizeNoteTakerProse(answer.text);
    if (!sanitized.cleanText) throw Object.assign(new Error("The model returned commands or config changes instead of a state briefing."), { status: 502 });
    const saved = await writeStateBrief(stateBriefPathFor(paths), { text: sanitized.cleanText, fingerprint, model: answer.model || profile.model, now });
    const file = auto
      ? await keepJournalBrief(paths.outboxPath, { at: saved.at, text: saved.text, model: saved.model, every: (await autoBriefInfo(paths, now)).interval })
      : await keepBrief(paths.outboxPath, { kind: "state", at: saved.at, text: saved.text, model: saved.model });
    return { text: saved.text, at: saved.at, model: saved.model, file };
  });

  const server = http.createServer(async (req, res) => {
    try {
      const url = new URL(req.url || "/", `http://${host}`);
      // A page on another site can send this server a POST (a cross-site form post
      // needs no permission, and the body is read as JSON whatever its content
      // type) to acknowledge a cause, run the connect command, or start a check;
      // and a rebinding hostname can read what it serves. Neither is the person at
      // the dashboard, so nothing is answered unless the request is the page's own.
      if (!isSameOriginRequest(req, host, server.address().port)) {
        res.writeHead(403, { "content-type": "application/json" });
        res.end(JSON.stringify({ ok: false, reason: "The dashboard only answers its own page." }));
        return;
      }
      if (req.method === "GET" && (url.pathname === "/" || url.pathname === "/index.html")) {
        const now = options.now?.() ?? new Date();
        const status = await collectStatus({ ...paths, now, env: options.env, fetchImpl: options.fetchImpl, startedAt });
        // The Evals chip: the same bounded, read-only reader as GET /evals, over its default window.
        status.evals = await collectEvals({ ...evalsPaths(paths), query: parseEvalQuery(new URLSearchParams()), now }).catch(() => null);
        const body = renderDashboard(status);
        res.writeHead(200, { "content-type": "text/html; charset=utf-8", "cache-control": "no-store" });
        res.end(body);
        return;
      }
      if (req.method === "POST" && KNOWLEDGE_ROUTES.has(url.pathname) && !(await loadFeatures(featuresPathFor(paths))).features.knowledge) {
        res.writeHead(404, { "content-type": "application/json" });
        res.end(JSON.stringify({ ok: false, reason: "Knowledge is off. It is still being tried out: turn it on with { \"features\": { \"knowledge\": true } } in config/dashboard.json." }));
        return;
      }
      if (req.method === "GET" && (url.pathname === "/knowledge" || url.pathname === "/knowledge/file")) {
        if (!(await loadFeatures(featuresPathFor(paths))).features.knowledge) {
          res.writeHead(404, { "content-type": "text/html; charset=utf-8" });
          res.end(renderReportPage("Knowledge is off", "The Knowledge page is still being tried out. Turn it on with { \"features\": { \"knowledge\": true } } in config/dashboard.json."));
          return;
        }
        try {
          if (url.pathname === "/knowledge/file") {
            const file = await readKnowledgeFile({ outboxPath: paths.outboxPath, memoryPath: paths.memoryPath, kind: url.searchParams.get("kind"), rel: url.searchParams.get("path") });
            res.writeHead(200, { "content-type": "text/html; charset=utf-8", "cache-control": "no-store", "x-content-type-options": "nosniff" });
            res.end(renderReportPage(file.title, file.markdown));
            return;
          }
          const parent = path.dirname(path.resolve(paths.memoryPath));
          const data = await collectKnowledge({
            memoryPath: paths.memoryPath,
            outboxPath: paths.outboxPath,
            // Where `memory accept` writes a skill, and where a person keeps their own runbooks; and the ones that ship.
            skillsDirs: paths.skillsDirs ?? [path.join(parent, "skills"), path.join(parent, ".claude", "skills")],
            runbookDirs: paths.runbookDirs ?? [{ dir: path.join(parent, "runbooks"), source: "own" }, { dir: path.join(SRC_DIR, "..", "examples", "runbooks"), source: "example" }],
            environments: listEnvironments(await loadJson(paths.configPath)).map((environment) => environment.name),
            query: { state: url.searchParams.get("state") ?? "", environment: url.searchParams.get("environment") ?? "" },
            now: options.now?.() ?? new Date(),
          });
          res.writeHead(200, { "content-type": "text/html; charset=utf-8", "cache-control": "no-store", "x-content-type-options": "nosniff" });
          res.end(renderKnowledgePage(data, { style: DASHBOARD_STYLE, now: options.now?.() ?? new Date() }));
        } catch (error) {
          res.writeHead(error.status ?? 500, { "content-type": "text/plain; charset=utf-8" });
          res.end(error.message || "error");
        }
        return;
      }
      if (url.pathname === "/evals") {
        // Read-only: recorded local metrics only. No verifier, no model, no
        // subprocess, no network and no write. Any other method is refused.
        if (req.method !== "GET") {
          res.writeHead(405, { "content-type": "text/plain; charset=utf-8", allow: "GET" });
          res.end("The Evals page is read-only.");
          return;
        }
        try {
          const data = await collectEvals({ ...evalsPaths(paths), query: parseEvalQuery(url.searchParams), now: options.now?.() ?? new Date() });
          res.writeHead(200, { "content-type": "text/html; charset=utf-8", "cache-control": "no-store", "x-content-type-options": "nosniff" });
          res.end(renderEvalsPage(data, { style: DASHBOARD_STYLE }));
        } catch (error) {
          res.writeHead(500, { "content-type": "text/plain; charset=utf-8" });
          res.end("The Evals page could not be read.");
        }
        return;
      }
      if (req.method === "GET" && url.pathname === "/favicon.ico") {
        // Browsers ask for this on every page; answer so it is not logged as an error.
        res.writeHead(204, { "cache-control": "max-age=86400" });
        res.end();
        return;
      }
      if (req.method === "GET" && url.pathname === "/report") {
        const name = url.searchParams.get("name") ?? "";
        try {
          const markdown = await readReport(paths.outboxPath, name);
          res.writeHead(200, { "content-type": "text/html; charset=utf-8", "cache-control": "no-store", "x-content-type-options": "nosniff" });
          res.end(renderReportPage(name, markdown));
        } catch (error) {
          res.writeHead(error.status ?? 500, { "content-type": "text/plain; charset=utf-8" });
          res.end(error.message || "error");
        }
        return;
      }
      if (req.method === "GET" && url.pathname === "/api/status") {
        const status = await collectStatus({ ...paths, now: options.now?.() ?? new Date(), env: options.env, fetchImpl: options.fetchImpl, startedAt });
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
      if (req.method === "POST" && url.pathname === "/api/check") {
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
          const report = await runHealthCheck({
            cluster: body.cluster,
            configPath: paths.configPath,
            outboxPath: paths.outboxPath,
            memoryPath: paths.memoryPath,
            lockPath: paths.lockPath,
            now: options.now?.() ?? new Date(),
            fetchImpl: options.fetchImpl,
            execImpl: options.execImpl,
            connectExecImpl: options.connectExecImpl,
          });
          res.writeHead(200, { "content-type": "application/json" });
          res.end(JSON.stringify({
            ok: true,
            cluster: report.cluster,
            clusterRead: report.clusterRead,
            findings: report.findings,
            markdown: report.markdown,
          }));
        } catch (error) {
          const busy = error instanceof LoopBusyError;
          res.writeHead(busy ? 409 : 400, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: false, busy, reason: error.message || "check failed" }));
        }
        return;
      }
      if (req.method === "POST" && url.pathname === "/api/connect") {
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
          const result = await runConnectAction({
            cluster: body.cluster,
            configPath: paths.configPath,
            memoryPath: paths.memoryPath,
            lockPath: paths.lockPath,
            now: options.now?.() ?? new Date(),
            execImpl: options.execImpl,
          });
          res.writeHead(200, { "content-type": "application/json" });
          res.end(JSON.stringify(result));
        } catch (error) {
          const busy = error instanceof LoopBusyError;
          res.writeHead(busy ? 409 : 400, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: false, busy, reason: error.message || "connect failed" }));
        }
        return;
      }
      if (req.method === "POST" && url.pathname === "/api/dig") {
        const reply = (code, payload) => {
          res.writeHead(code, { "content-type": "application/json" });
          res.end(JSON.stringify(payload));
        };
        if (!isSameOriginRequest(req, host, server.address().port)) {
          reply(403, { ok: false, reason: "Dig only answers the dashboard page itself." });
          return;
        }
        let body;
        try {
          body = await readJsonBody(req, MAX_BODY_BYTES);
        } catch (error) {
          reply(error.status ?? 400, { ok: false, reason: error.message });
          return;
        }
        try {
          const config = await loadDigConfig(digPathFor(paths));
          if (!config) throw Object.assign(new Error("Dig is not set up: create config/dig.json (see config/dig.example.json)."), { status: 404 });
          const bundle = await createBundle({
            environment: body.environment,
            key: body.key,
            configPath: paths.configPath,
            memoryPath: paths.memoryPath,
            outboxPath: paths.outboxPath,
            now: options.now?.() ?? new Date(),
            execImpl: options.execImpl,
          });
          const started = await launchDig(config, bundle.markdown, {
            stateDir: paths.digStateDir || (paths.statePath ? path.dirname(paths.statePath) : ""),
            now: options.now?.() ?? new Date(),
            execImpl: options.digExecImpl,
            platform: options.platform,
          });
          reply(200, { ok: true, command: started.command, directory: started.directory, promptVia: started.promptVia, bytes: bundle.bytes, stack: bundle.stack });
        } catch (error) {
          reply(error.status ?? 400, { ok: false, reason: error.message || "could not start the agent" });
        }
        return;
      }
      if (req.method === "POST" && url.pathname === "/api/agent") {
        const reply = (code, payload) => {
          res.writeHead(code, { "content-type": "application/json" });
          res.end(JSON.stringify(payload));
        };
        if (!isSameOriginRequest(req, host, server.address().port)) {
          reply(403, { ok: false, reason: "This only answers the dashboard page itself." });
          return;
        }
        let body;
        try {
          body = await readJsonBody(req, MAX_BODY_BYTES);
        } catch (error) {
          reply(error.status ?? 400, { ok: false, reason: error.message });
          return;
        }
        try {
          // Which agents exist is fixed in code; the page only picks one.
          const name = typeof body.agent === "string" && Object.hasOwn(AGENT_PRESETS, body.agent) ? body.agent : "";
          if (!name) throw Object.assign(new Error(`Unknown agent. Known: ${Object.keys(AGENT_PRESETS).join(", ")}.`), { status: 400 });
          const config = await loadAgent(paths, name);
          if (!config) throw Object.assign(new Error(`${AGENT_PRESETS[name].label} is not set up: create config/${AGENT_PRESETS[name].file} (an empty {} is enough).`), { status: 404 });
          const bundle = await createBundle({
            environment: body.environment,
            key: body.key,
            configPath: paths.configPath,
            memoryPath: paths.memoryPath,
            outboxPath: paths.outboxPath,
            now: options.now?.() ?? new Date(),
            execImpl: options.execImpl,
          });
          const started = await launchDig(config, bundle.markdown, {
            stateDir: paths.digStateDir || (paths.statePath ? path.dirname(paths.statePath) : ""),
            now: options.now?.() ?? new Date(),
            execImpl: options.digExecImpl,
            platform: options.platform,
          });
          reply(200, { ok: true, agent: name, command: started.command, directory: started.directory, bytes: bundle.bytes, stack: bundle.stack });
        } catch (error) {
          reply(error.status ?? 400, { ok: false, reason: error.message || "could not start the agent" });
        }
        return;
      }
      if (req.method === "POST" && url.pathname === "/api/debug") {
        const reply = (code, payload) => {
          res.writeHead(code, { "content-type": "application/json" });
          res.end(JSON.stringify(payload));
        };
        // Same rule as Dig: a page on another origin must not be able to make
        // this server read a cause and hand it on.
        if (!isSameOriginRequest(req, host, server.address().port)) {
          reply(403, { ok: false, reason: "The Pi button only answers the dashboard page itself." });
          return;
        }
        let body;
        try {
          body = await readJsonBody(req, MAX_BODY_BYTES);
        } catch (error) {
          reply(error.status ?? 400, { ok: false, reason: error.message });
          return;
        }
        try {
          const config = await loadDebugConfig(debugPathFor(paths), { harnessDir: harnessDirFor(paths) });
          if (!config) throw Object.assign(new Error("Pi is not set up: create config/debug.json (see config/debug.example.json)."), { status: 404 });
          const bundle = await createBundle({
            environment: body.environment,
            key: body.key,
            configPath: paths.configPath,
            memoryPath: paths.memoryPath,
            outboxPath: paths.outboxPath,
            now: options.now?.() ?? new Date(),
            execImpl: options.execImpl,
          });
          reply(200, { ok: true, url: debugUrl(config, buildDebugPrompt(config, bundle.markdown)), bytes: bundle.bytes, stack: bundle.stack });
        } catch (error) {
          reply(error.status ?? 400, { ok: false, reason: error.message || "could not prepare the chat" });
        }
        return;
      }
      if (req.method === "POST" && url.pathname === "/api/bundle") {
        let body;
        try {
          body = await readJsonBody(req, MAX_BODY_BYTES);
        } catch (error) {
          res.writeHead(error.status ?? 400, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: false, reason: error.message }));
          return;
        }
        try {
          const bundle = await createBundle({
            environment: body.environment,
            key: body.key,
            configPath: paths.configPath,
            memoryPath: paths.memoryPath,
            outboxPath: paths.outboxPath,
            now: options.now?.() ?? new Date(),
            execImpl: options.execImpl,
          });
          res.writeHead(200, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: true, ...bundle }));
        } catch (error) {
          res.writeHead(error.status ?? 400, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: false, reason: error.message || "could not build the bundle" }));
        }
        return;
      }
      if (req.method === "POST" && (url.pathname === "/api/ack" || url.pathname === "/api/unack")) {
        let body;
        try {
          body = await readJsonBody(req, MAX_BODY_BYTES);
        } catch (error) {
          res.writeHead(error.status ?? 400, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: false, reason: error.message }));
          return;
        }
        try {
          const result = await recordAck({
            memoryPath: paths.memoryPath,
            configPath: paths.configPath,
            environment: body.environment,
            key: body.key,
            label: body.label,
            reason: body.reason,
            days: body.days,
            now: options.now?.() ?? new Date(),
            lift: url.pathname === "/api/unack",
          });
          res.writeHead(200, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: true, ...result }));
        } catch (error) {
          res.writeHead(400, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: false, reason: error.message || "could not record" }));
        }
        return;
      }
      if (req.method === "POST" && url.pathname === "/api/curate") {
        try {
          const result = await withModel(async () => {
            const profile = await modelForTask(paths, options.env ?? process.env);
            const before = (await listOpenFlags(paths.memoryPath)).filter((flag) => flag.status === "open");
            if (before.length === 0) throw Object.assign(new Error("There are no open flags to curate."), { status: 400 });
            // Some at a time: each is a call to the model, and the page is waiting.
            const created = await curateFlags(paths.memoryPath, {
              now: options.now?.() ?? new Date(),
              limit: 3,
              llm: taskModelOptions(profile, { systemPrompt: undefined, maxTokens: 600, fetchImpl: options.fetchImpl }),
              // Steps that hold a command, a manifest, or a config are checked on
              // loopback, and a check that fails or cannot run makes the proposal
              // a draft. The model's fetch (options.fetchImpl) is never the verifier's.
              verifyProposal: true,
              verifierUrl: options.verifierUrl ?? curateVerifierUrl(),
              ...(options.verifierFetch ? { verifierFetch: options.verifierFetch } : {}),
            });
            const after = (await listOpenFlags(paths.memoryPath)).filter((flag) => flag.status === "open");
            return { created: created.map((item) => ({ id: item.id, target: item.target, draft: item.draft })), drafts: created.filter((item) => item.draft).length, remaining: after.length };
          });
          res.writeHead(200, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: true, ...result }));
        } catch (error) {
          res.writeHead(error.status ?? 400, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: false, reason: error.message || "could not curate" }));
        }
        return;
      }
      if (req.method === "POST" && url.pathname === "/api/suggest-note") {
        let body;
        try {
          body = await readJsonBody(req, MAX_BODY_BYTES);
        } catch (error) {
          res.writeHead(error.status ?? 400, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: false, reason: error.message }));
          return;
        }
        try {
          const result = await withModel(async () => {
            const profile = await modelForTask(paths, options.env ?? process.env);
            const environment = await assertKnownEnvironment(paths.configPath, body.environment);
            if (!environment) throw Object.assign(new Error("A note is about one environment."), { status: 400 });
            const candidates = reportRowsFor(await readRecentActions(paths.memoryPath, 100), environment);
            if (candidates.length === 0) throw Object.assign(new Error(`There is no completed check of ${environment} to take the finding from yet.`), { status: 404 });
            let lines = [];
            for (const candidate of candidates) {
              lines = (await readFindingsFromReport(candidate.ref)).filter((line) => resourceLabel(line) === String(body.resource ?? ""));
              if (lines.length) break;
            }
            if (lines.length === 0) throw Object.assign(new Error(`That finding is no longer in the latest check of ${environment}. Reload the page.`), { status: 404 });
            const context = await recentKnowledge(paths.memoryPath, environment, options.now?.() ?? new Date());
            const answer = await summarize(notePacket({ environment, lines, context }), taskModelOptions(profile, { systemPrompt: NOTE_SYSTEM_PROMPT, task: "note", fetchImpl: options.fetchImpl }));
            if (!answer.used || !answer.text.trim()) throw Object.assign(new Error(answer.reason || "The model did not answer."), { status: 502 });
            // The model's words are untrusted text: scrubbed like any note, with
            // commands, configs, and verifier claims removed, and kept short.
            const sanitized = sanitizeNoteTakerProse(answer.text);
            if (!sanitized.cleanText) throw Object.assign(new Error("The model returned commands or config changes instead of a note."), { status: 502 });
            return { text: sanitized.cleanText.slice(0, 1000) };
          });
          res.writeHead(200, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: true, ...result }));
        } catch (error) {
          res.writeHead(error.status ?? 400, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: false, reason: error.message || "could not suggest a note" }));
        }
        return;
      }
      if (req.method === "POST" && url.pathname === "/api/tidy-notes") {
        try {
          await readJsonBody(req, MAX_BODY_BYTES);
          const result = await withModel(async () => {
            const profile = await modelForTask(paths, options.env ?? process.env);
            const notes = parseAgentNotes(await readAgent(memoryPaths(paths.memoryPath).agent));
            if (notes.length < 2) throw Object.assign(new Error("There are fewer than two notes, so there is nothing to tidy."), { status: 400 });
            // Only the newest are read. Ids count from the start of the file, so the older ones keep theirs.
            const offset = Math.max(0, notes.length - TIDY_NOTES);
            const ids = noteIds(notes);
            const answer = await summarize(tidyPacket(notes.slice(offset), ids.slice(offset)), taskModelOptions(profile, { systemPrompt: TIDY_SYSTEM_PROMPT, task: "tidy", fetchImpl: options.fetchImpl }));
            if (!answer.used || !answer.text.trim()) throw Object.assign(new Error(answer.reason || "The model did not answer."), { status: 502 });
            const parsed = parseTidy(answer.text, notes);
            if (parsed.unreadable) throw Object.assign(new Error("The model's answer could not be read as a list of changes. Try again."), { status: 502 });
            const allowed = new Set(ids.slice(offset));
            const proposals = parsed.proposals.filter((proposal) => proposal.ids.every((id) => allowed.has(id)));
            return { proposals, dropped: parsed.dropped + parsed.proposals.length - proposals.length, notes: notes.length };
          });
          res.writeHead(200, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: true, ...result }));
        } catch (error) {
          res.writeHead(error.status ?? 400, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: false, reason: error.message || "could not tidy notes" }));
        }
        return;
      }
      if (req.method === "POST" && url.pathname === "/api/tidy-apply") {
        try {
          const body = await readJsonBody(req, MAX_BODY_BYTES);
          const result = await applyTidy(paths.memoryPath, body.actions);
          res.writeHead(200, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: true, ...result }));
        } catch (error) {
          res.writeHead(error.status ?? 400, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: false, reason: error.message || "could not apply" }));
        }
        return;
      }
      if (req.method === "POST" && url.pathname === "/api/state-brief") {
        try {
          await readJsonBody(req, MAX_BODY_BYTES);
          const result = await makeStateBrief({ auto: false });
          res.writeHead(200, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: true, ...result }));
        } catch (error) {
          res.writeHead(error.status ?? 400, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: false, reason: error.message || "could not write the briefing" }));
        }
        return;
      }
      if (req.method === "POST" && url.pathname === "/api/auto-brief") {
        try {
          const body = await readJsonBody(req, MAX_BODY_BYTES);
          const interval = normalizeInterval(body.interval);
          const file = autoBriefPathFor(paths);
          if (!file) throw new Error("There is nowhere to keep the choice.");
          await writeAutoBrief(file, { interval });
          res.writeHead(200, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: true, interval, label: autoBriefLabel(interval) }));
        } catch (error) {
          res.writeHead(error.status ?? 400, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: false, reason: error.message || "could not change the auto-brief" }));
        }
        return;
      }
      if (req.method === "POST" && url.pathname === "/api/digest") {
        let body;
        try {
          body = await readJsonBody(req, MAX_BODY_BYTES);
        } catch (error) {
          res.writeHead(error.status ?? 400, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: false, reason: error.message }));
          return;
        }
        try {
          const result = await withModel(async () => {
            const profile = await modelForTask(paths, options.env ?? process.env);
            const environment = await assertKnownEnvironment(paths.configPath, body.environment);
            if (!environment) throw Object.assign(new Error("A brief is about one environment."), { status: 400 });
            const records = await recordsFor(paths.memoryPath, environment, options.now?.() ?? new Date());
            if (!records.decisions.length && !records.notes.length) {
              throw Object.assign(new Error(`Nothing has been recorded for ${environment} yet, so there is nothing to brief.`), { status: 400 });
            }
            const answer = await summarize(digestPacket({ environment, ...records }), taskModelOptions(profile, { systemPrompt: DIGEST_SYSTEM_PROMPT, task: "digest", fetchImpl: options.fetchImpl }));
            if (!answer.used || !answer.text.trim()) throw Object.assign(new Error(answer.reason || "The model did not answer."), { status: 502 });
            const sanitized = sanitizeNoteTakerProse(answer.text);
            if (!sanitized.cleanText) throw Object.assign(new Error("The model returned commands or config changes instead of an environment brief."), { status: 502 });
            const saved = await writeDigest(paths.memoryPath, environment, {
              text: sanitized.cleanText,
              sourceHash: digestSourceHash(records),
              model: answer.model || profile.model,
              now: options.now?.() ?? new Date(),
            });
            const file = await keepBrief(paths.outboxPath, { kind: "environment", scope: environment, at: saved.at, text: saved.text, model: saved.model });
            return { text: saved.text, at: saved.at, file };
          });
          res.writeHead(200, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: true, ...result }));
        } catch (error) {
          res.writeHead(error.status ?? 400, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: false, reason: error.message || "could not write the brief" }));
        }
        return;
      }
      if (req.method === "POST" && url.pathname === "/api/llm") {
        let body;
        try {
          body = await readJsonBody(req, MAX_BODY_BYTES);
        } catch (error) {
          res.writeHead(error.status ?? 400, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: false, reason: error.message }));
          return;
        }
        try {
          const llm = await llmStatus(paths, options.env ?? process.env);
          if (llm.error) throw new Error(`config/llm.json is wrong: ${llm.error}`);
          if (!llm.profiles.some((profile) => profile.name === body.name)) {
            throw new Error(`Unknown model "${String(body.name).slice(0, 60)}". Choose one of: ${llm.profiles.map((profile) => profile.name).join(", ") || "(none configured)"}.`);
          }
          const { stateFile } = llmPathsFor(paths);
          if (!stateFile) throw new Error("There is nowhere to keep the choice.");
          await writeSelection(stateFile, body.name);
          res.writeHead(200, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: true, selected: body.name }));
        } catch (error) {
          res.writeHead(400, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: false, reason: error.message || "could not change the model" }));
        }
        return;
      }
      if (req.method === "POST" && url.pathname === "/api/dismiss") {
        let body;
        try {
          body = await readJsonBody(req, MAX_BODY_BYTES);
        } catch (error) {
          res.writeHead(error.status ?? 400, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: false, reason: error.message }));
          return;
        }
        try {
          if (!paths.memoryPath) throw new Error("Memory is not configured.");
          const result = await dismissFlag(paths.memoryPath, body.id, { now: options.now?.() ?? new Date() });
          res.writeHead(200, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: true, id: result.id, status: result.status }));
        } catch (error) {
          res.writeHead(400, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: false, reason: error.message || "could not dismiss" }));
        }
        return;
      }
      // A dream candidate is closed from the page. It is never applied from it: applying writes
      // canonical memory, so that stays with `memory dream apply` and there is no route for it.
      if (req.method === "POST" && url.pathname === "/api/dream-dismiss") {
        let body;
        try {
          body = await readJsonBody(req, MAX_BODY_BYTES);
        } catch (error) {
          res.writeHead(error.status ?? 400, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: false, reason: error.message }));
          return;
        }
        try {
          if (!paths.memoryPath) throw new Error("Memory is not configured.");
          if (!(typeof body?.id === "string" && body.id.length > 0 && body.id.length <= 64)) throw new Error("A dream item is named by its id.");
          const result = await dismissDreamItem(paths.memoryPath, body.id, { reason: String(body.reason ?? "").slice(0, 300), now: options.now?.() ?? new Date() });
          res.writeHead(200, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: true, id: result.id, status: "dismissed" }));
        } catch (error) {
          res.writeHead(400, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: false, reason: error.message || "could not dismiss" }));
        }
        return;
      }
      if (req.method === "POST" && NOTE_ROUTES.has(url.pathname)) {
        let body;
        try {
          body = await readJsonBody(req, MAX_BODY_BYTES);
        } catch (error) {
          res.writeHead(error.status ?? 400, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: false, reason: error.message }));
          return;
        }
        try {
          if (!paths.memoryPath) throw new Error("Memory is not configured.");
          if (typeof body.id !== "string" || body.id.length > 64) throw new Error("A note is named by its id.");
          const text = (value, max) => String(value ?? "").slice(0, max);
          const now = options.now?.() ?? new Date();
          const by = operatorName();
          let note;
          if (url.pathname === "/api/note-archive") {
            ({ note } = await appendNoteEvent(paths.memoryPath, body.id, { action: "archive", reason: text(body.reason, 300), by }, now));
          } else if (url.pathname === "/api/note-restore") {
            ({ note } = await appendNoteEvent(paths.memoryPath, body.id, { action: "restore", until: text(body.until, 20), by }, now));
          } else {
            ({ note } = await promoteNote(paths.memoryPath, body.id, { to: text(body.to, 20), topic: text(body.topic, 20), title: text(body.title, 200), because: text(body.because, 2000), by }, now));
          }
          res.writeHead(200, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: true, id: note.id }));
        } catch (error) {
          res.writeHead(400, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: false, reason: error.message || "could not change the note" }));
        }
        return;
      }
      if (req.method === "POST" && url.pathname === "/api/note") {
        let body;
        try {
          body = await readJsonBody(req, MAX_BODY_BYTES);
        } catch (error) {
          res.writeHead(error.status ?? 400, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: false, reason: error.message }));
          return;
        }
        try {
          const result = await recordNote({
            memoryPath: paths.memoryPath,
            configPath: paths.configPath,
            environment: body.environment,
            resource: body.resource,
            text: body.text,
            until: body.until,
            now: options.now?.() ?? new Date(),
          });
          res.writeHead(200, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: true, ...result }));
        } catch (error) {
          res.writeHead(400, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: false, reason: error.message || "could not save the note" }));
        }
        return;
      }
      // The option comparison (src/options-drawer.mjs). It checks and scores, and
      // that is all: no command runs, no process starts and no file is written.
      if (req.method === "POST" && url.pathname === OPTIONS_ROUTE) {
        const headers = { "content-type": "application/json", "cache-control": "no-store" };
        let body;
        try {
          body = await readJsonBody(req, MAX_BODY_BYTES);
        } catch (error) {
          res.writeHead(error.status === 413 ? 413 : 400, headers);
          res.end(JSON.stringify({ ok: false, code: error.status === 413 ? "body-too-large" : "invalid-json", reason: error.status === 413 ? `The request body is over ${MAX_BODY_BYTES} bytes.` : "The request body is not JSON." }));
          return;
        }
        const checked = validateOptionsBody(body);
        if (!checked.ok) {
          res.writeHead(checked.status, headers);
          res.end(JSON.stringify({ ok: false, code: checked.code, reason: checked.reason }));
          return;
        }
        const answer = await scoreOptionsRequest(checked.value, { paths, env: options.env, fetchImpl: options.fetchImpl, now: options.now?.() ?? new Date() });
        res.writeHead(answer.status, headers);
        res.end(JSON.stringify(answer.body));
        return;
      }
      res.writeHead(404, { "content-type": "text/plain" });
      res.end("not found");
    } catch (error) {
      res.writeHead(500, { "content-type": "text/plain" });
      res.end(error.message || "error");
    }
  });

  // Auto-brief: look at the clock every half minute, and write a briefing when one is due. It stops with the server.
  const autoBrief = startAutoBrief({
    tickMs: options.autoBriefTickMs ?? 30_000,
    onError: () => {},
    step: async () => {
      const now = options.now?.() ?? new Date();
      const fallback = await loadAutoBriefDefault(featuresPathFor(paths));
      await autoBriefStep({
        now,
        file: autoBriefPathFor(paths),
        defaultInterval: fallback.interval,
        generate: async () => {
          try {
            const result = await makeStateBrief({ auto: true });
            if (result.skipped) return { status: "unchanged", detail: "Nothing has changed since the last briefing." };
            return { status: "written", detail: result.file ? `Kept in the journal as ${result.file}.` : "" };
          } catch (error) {
            if (error.status === 409) return { status: "busy", detail: error.message };
            if (/Nothing has been checked yet|No environments are loaded/.test(error.message)) return { status: "nothing", detail: error.message.replace(/, so there is nothing to brief\.$/, ".") };
            return { status: "failed", detail: error.message || "could not write the briefing" };
          }
        },
      });
    },
  });
  server.on("close", () => autoBrief.stop());
  return server;
}

export async function listenDashboard(options) {
  const host = options.host || "127.0.0.1";
  // An omitted port stays 4173. 0 asks the OS for a free port.
  const raw = options.port;
  const port = raw === undefined || raw === null || raw === "" ? 4173 : Number(raw);
  if (port !== 0 && (!Number.isFinite(port) || port < 1 || port > 65535)) throw new Error("Dashboard port is invalid.");
  const server = createDashboardServer(options);
  await new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(port, host, resolve);
  });
  return server;
}
