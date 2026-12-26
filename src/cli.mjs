#!/usr/bin/env node
import { mkdir, readFile, rename, stat, writeFile } from "node:fs/promises";
import path from "node:path";
import { askOptionsJson, evaluateAskOptions, formatAskOptionsCard, isSymptomId, validateAskOptions } from "./ask-options.mjs";
import { acceptId, decisionFields, ENV_NAME, hashRequest, INCIDENT_ID, newCorrelationId, recordAudit, resolveAuditDir } from "./audit.mjs";
import { assertDeliveryAllowed, deliver } from "./channels.mjs";
import { loadJson, resolveCluster } from "./clusters.mjs";
import { formatIncidentList, listIncidentQuery, recordIncident } from "./incidents-memory.mjs";
import { runConnect } from "./connect.mjs";
import { diagnoseArgs, readDiagnoseEvidence, runDiagnose } from "./diagnose.mjs";
import { replayArgs, runReplay } from "./replay.mjs";
import { tokenProvider } from "./disk.mjs";
import { listenDashboard } from "./dashboard.mjs";
import { enforceArgv, enforceShell, listEnvironments } from "./environments.mjs";
import { proposeArgs, runProposal, terminalConfirm } from "./gitops.mjs";
import { LoopBusyError, withLoopLock } from "./lock.mjs";
import {
  acceptProposal,
  dismissFlag,
  addAgentNote,
  appendAction,
  appendDecision,
  formatDecisionList,
  readDecisions,
  supersedeDecision,
  appendFlag,
  curateFlags,
  lintMemory,
  readDigests,
  appendNoteEvent,
  formatNotes,
  NOTE_STATES,
  PROMOTE_TARGETS,
  promoteNote,
  readNotes,
  showMemory,
  buildMemoryBrief,
  frameUntrustedMemory,
} from "./memory.mjs";
import { resolveSchedules, runDue } from "./schedule.mjs";
import { fileURLToPath } from "node:url";
import { formatRecallText, parseRecallSince, parseRecallTypes, recallMemory, reindexMemory } from "./memory-index.mjs";
import {
  applyDreamItem,
  archiveColdMemory,
  dismissDreamItem,
  DREAM_STATUSES,
  formatDreamInbox,
  formatDreamResult,
  frameDreamInbox,
  loadDreamConfig,
  parseDreamSince,
  parseOlderThanDays,
  readDreamInbox,
  requireDreamEnv,
  runDreamConsolidation,
} from "./memory-dream.mjs";
import { appendEvalTrace, appendSessionTrace, resolveMemoryDir } from "./memory-traces.mjs";
import { diagnoseEvalEntry, optionsEvalEntry, reportEvalEntries, reportSurface } from "./eval-telemetry.mjs";
import { optionEvalFields, recordOptionEval } from "./option-eval-trace.mjs";
import { exportBrief } from "./briefs.mjs";
import { JOURNAL_ALL_PROMPT, JOURNAL_ENVIRONMENT_PROMPT, loadJournalConfig, writeJournalDay } from "./journal.mjs";
import { buildTimeline, parseSince, parseUntil, renderTimeline, TIMELINE_USAGE, timelineFileName, timelineJson } from "./timeline.mjs";
import { summarize } from "./llm.mjs";
import { sanitizeNoteTakerProse } from "./prose-gate.mjs";
import { tidyBriefText } from "./style.mjs";
import { isDay, shiftDay, warsawClock, warsawDay } from "./time.mjs";
import { readStateBrief } from "./state-brief.mjs";
import { loadRunbooks, matchRunbooks } from "./runbooks.mjs";
import { prepareRunbookFlags, runRunbookExecutorCommand } from "./runbook-executor.mjs";
import { alertMessage, describeLoops, readLoopJoin, readLoopState, runLoops, writeLoopState } from "./loops.mjs";
import { loadModelEnv, modelRequestOptions, resolveLlm } from "./models.mjs";
import { loadOptionEvalConfig, resolveOptionScorerOptions } from "./option-eval-config.mjs";
import { scrubText } from "./scrub.mjs";
import { pollSlack, tokenSource } from "./slack.mjs";
import { commandSource, loadSlackConfig } from "./slack-source.mjs";
import { runChatIntakeCommand } from "./chat-intake.mjs";
import { runWebhookCommand } from "./webhooks.mjs";
import { measuredParts, readTriageJoin, triage } from "./triage.mjs";
import { resolveMaxRetries } from "./verifier-repair.mjs";
import { resolveTimeout, resolveVerifierUrl } from "./verifier.mjs";
import { clampClusterTrust, parseSandboxInvocation, performSandbox, resolveDefaultPath } from "./sandbox.mjs";

function parseArgs(argv) {
  const [cmd, ...rest] = argv;
  const flags = {};
  const positionals = [];
  for (let i = 0; i < rest.length; i += 1) {
    const token = rest[i];
    if (token === "--") {
      positionals.push(...rest.slice(i + 1));
      break;
    }
    if (token.startsWith("--")) {
      const key = token.slice(2);
      const next = rest[i + 1];
      const hasValue = next !== undefined && !next.startsWith("--");
      // List flags may be repeated. Every other flag keeps the last value.
      const repeated = key === "alternative" || key === "link" || key === "finding-key" || key === "resource"
        || key === "symptom" || key === "ruled-out" || key === "decision-id" || key === "gitops-ref"
        || key === "verified-check" || key === "ro-bind";
      // Runbook equals forms are rejected later. Leave the next word unconsumed.
      const equalsForm = cmd === "runbooks" && key.includes("=");
      if (repeated) {
        if (!hasValue) flags[key] = true;
        else {
          const current = flags[key];
          if (Array.isArray(current)) current.push(next);
          else flags[key] = [next];
          i += 1;
        }
      } else if (!hasValue || equalsForm) flags[key] = true;
      else {
        flags[key] = next;
        i += 1;
      }
    } else {
      positionals.push(token);
    }
  }
  return { cmd, flags, positionals };
}

function flagPath(flags, name, fallback) {
  if (flags[name] && flags[name] !== true) return path.resolve(flags[name]);
  return resolveDefaultPath(name, fallback, process.env);
}

// A sandbox rehearsal points the default cluster file at the clamped copy.
// An explicit --config still wins, and loadClusterConfig clamps it again.
function clusterFile(flags, fallback) {
  if (flags.config && flags.config !== true) return path.resolve(flags.config);
  if (process.env.KAFKA_SRE_SANDBOX === "1") {
    const fromSandbox = process.env.KAFKA_SRE_SANDBOX_CONFIG || process.env.KAFKA_SRE_CONFIG;
    if (fromSandbox) return path.resolve(fromSandbox);
  }
  return path.resolve(fallback);
}

async function loadClusterConfig(file) {
  const config = await loadJson(file);
  if (process.env.KAFKA_SRE_SANDBOX === "1") return clampClusterTrust(config);
  return config;
}

// One lock for every command that reads a cluster or changes how it is
// reached. See src/lock.mjs.
function lockFile(flags) {
  if (flags.lock && flags.lock !== true) return path.resolve(flags.lock);
  return resolveDefaultPath("lock", ".state/loop.lock", process.env);
}

function memoryDir(flags) {
  if (flags.memory && flags.memory !== true) return path.resolve(flags.memory);
  return resolveDefaultPath("memory", process.env.KAFKA_SRE_MEMORY || "memory", process.env);
}

// One correlation id for this process. An omitted --correlation-id is generated
// once. An invalid one is left as given, so it is not replaced. An incident id
// is never generated.
function stampJoin(flags) {
  if (flags["correlation-id"] === undefined) flags["correlation-id"] = newCorrelationId();
}

function joinInput(flags) {
  const input = {};
  if (flags["correlation-id"] !== undefined) {
    const value = flags["correlation-id"] === true ? "" : flags["correlation-id"];
    input.correlationId = value;
    input.correlation_id = value;
  }
  if (flags["incident-id"] !== undefined) {
    const value = flags["incident-id"] === true ? "" : flags["incident-id"];
    input.incidentId = value;
    input.incident_id = value;
  }
  return input;
}

// The CLI always asks the loopback verifier. A URL that is not loopback is
// passed through as a non-loopback string so the check fails closed and does
// not call it. A direct library call that omits these options does not check.
function memoryVerifierOptions() {
  const url = resolveVerifierUrl();
  const timeoutMs = resolveTimeout();
  const verifier = Number.isInteger(timeoutMs) ? { timeoutMs } : {};
  return {
    verifyProposal: true,
    verifierUrl: url ? url.href : "http://invalid.invalid",
    verifier,
  };
}

// One line of the session trace, next to the action row it goes with. It is
// written where the actions are, never fails the command, and says nothing.
// KAFKA_SRE_TRACES=0 turns traces off.
async function traceCli(flags, entry, when = new Date()) {
  if (process.env.KAFKA_SRE_TRACES === "0") return;
  try {
    const now = Number.isNaN(when.getTime()) ? new Date() : when;
    await appendSessionTrace(memoryDir(flags), {
      session_id: `cli-${now.toISOString().slice(0, 10)}`,
      source: "cli",
      ...joinInput(flags),
      ...entry,
    }, now);
  } catch {
    // A trace is hindsight material. Losing one changes nothing else.
  }
}

// One eval row (counts and closed words only, see memory-traces.mjs) next to
// the traces. Never fails the command and says nothing. KAFKA_SRE_TRACES=0
// turns it off with the traces.
async function recordEval(flags, entry, when = new Date()) {
  if (process.env.KAFKA_SRE_TRACES === "0") return;
  try {
    const now = Number.isNaN(when.getTime()) ? new Date() : when;
    await appendEvalTrace(memoryDir(flags), entry, now);
  } catch {
    // Telemetry. Losing a row changes nothing else.
  }
}

function cliTraceKind(fields) {
  if (fields.kind === "triage" || fields.kind === "health" || fields.kind === "propose") return fields.kind;
  if (fields.kind === "tick") return String(fields.summary ?? "").startsWith("strimzi-health") ? "health" : "triage";
  // The trace kinds name the chain, not the command that ran it.
  if (fields.kind === "diagnose") return "diagnostic-plan";
  return "";
}

async function remember(flags, fields) {
  const when = flags.now ? new Date(flags.now) : new Date();
  try {
    await appendAction(memoryDir(flags), { ...fields, ...joinInput(flags) }, when);
  } catch {
    process.stderr.write("memory: not written\n");
  }
  const kind = cliTraceKind(fields);
  if (!kind) return;
  const verdict = fields.verifier?.finalVerdict;
  await traceCli(flags, {
    kind,
    environment: fields.environment,
    verifier_verdict: typeof verdict === "string" ? verdict : "",
    summary: `${fields.kind}: ${fields.summary ?? ""}`,
    // A read that answered is a check that held. One that did not is a dead end.
    verified_checks: fields.ok && kind !== "propose" ? [`${fields.kind}: ${fields.summary ?? ""}`] : [],
    ruled_out: fields.ok ? [] : [`${fields.kind}: ${fields.summary ?? ""}`],
    outcome: fields.ok ? "ok" : "failed",
  }, when);
}

// One audit record. --audit <dir>, else KAFKA_SRE_AUDIT, else <outbox>/audit.
// A failed write is said on stderr and changes nothing else.
async function audit(flags, fields) {
  let written;
  try {
    const dir = resolveAuditDir({ flag: flags.audit, env: process.env, outbox: flagPath(flags, "outbox", "outbox") });
    written = await recordAudit(dir, { ...fields, ...joinInput(flags) }, new Date());
  } catch {
    written = { ok: false };
  }
  if (!written.ok) process.stderr.write("audit: not written\n");
}

// A report run asks no gate question. It records the incident's hash, the
// environment, the read-only parts that answered, and the model check's final word.
function reportAudit(incident, report, flags) {
  const tool = ["health", "tick"].includes(flags.memoryKind) ? flags.memoryKind : "triage";
  const model = report.verification ?? null;
  const evidence = report.evidenceAudit ?? null;
  const contact = report.verifierContact ?? null;
  // A model review is a decision to check the answer. Its tool, verdict, rules
  // and failure mode stay, including a local refusal before fetch. called is
  // true when that check attempted an HTTP call or a cited lookup did. service
  // is the identity the check parsed, or the lookup's when the check parsed none.
  const reviewed = Boolean(model) || evidence?.reviewed === true;
  const verdict = contact?.verdict ?? model?.finalVerdict;
  const called = contact?.sent === true || evidence?.called === true;
  const verifier = model
    ? {
      called,
      reviewed: true,
      tool: contact?.tool ?? null,
      verdict: verdict === "none" ? null : verdict,
      claimStatus: contact?.claimStatus ?? null,
      codes: contact?.codes ?? [],
      rules: contact?.rules ?? [],
      failureMode: contact?.failureMode ?? null,
    }
    : evidence?.called === true
      ? {
        called: true,
        reviewed: true,
        tool: evidence.tool,
        verdict: evidence.verdict,
        claimStatus: evidence.claimStatus,
        codes: evidence.codes,
        rules: evidence.rules,
        failureMode: evidence.failureMode,
      }
      : { called: false, reviewed };
  return {
    event: "report",
    source: "cli",
    tool,
    requestKind: "incident",
    requestHash: hashRequest(incident),
    environment: [report.cluster],
    collectors: report.collectors,
    verifier,
    service: contact?.service ?? evidence?.service ?? null,
    operator: "not-asked",
  };
}

async function readState(file) {
  try {
    return JSON.parse(await readFile(file, "utf8"));
  } catch (error) {
    if (error.code === "ENOENT") return {};
    throw error;
  }
}

async function writeSlackDraft(outbox, draft) {
  await mkdir(outbox, { recursive: true });
  // The conversation id can come from a configured reader, so it is reduced to
  // letters and digits for the file name, with a fallback if nothing is left.
  const channel = String(draft.channel).replace(/[^A-Za-z0-9]/g, "") || "chat";
  const ts = String(draft.ts).replace(/[^0-9.]/g, "");
  const file = path.join(outbox, `slack-${channel}-${ts}.md`);
  await writeFile(file, draft.markdown, "utf8");
  return file;
}

async function writeState(file, state) {
  await mkdir(path.dirname(file), { recursive: true });
  const tmp = `${file}.tmp`;
  await writeFile(tmp, JSON.stringify(state, null, 2), "utf8");
  await rename(tmp, file);
}

// The model a command talks to: --llm <name>, else the one chosen on the
// dashboard (.state/llm.json), else the default in config/llm.json, else the
// LOCAL_LLM_* variables. See src/models.mjs.
async function llmOptions(flags) {
  if (flags.llm === true) throw new Error("--llm needs a model name.");
  const configFile = flagPath(flags, "llm-config", path.join(path.dirname(flagPath(flags, "config", "config/clusters.json")), "llm.json"));
  const stateFile = flagPath(flags, "llm-state", ".state/llm-selection.json");
  // For a run with no .env of its own (cron): read the model's variables, and only
  // those, from the file named, and only now that a model is about to be used.
  if (flags["llm-env"]) {
    if (flags["llm-env"] === true) throw new Error("--llm-env needs a file.");
    await loadModelEnv(path.resolve(flags["llm-env"]), { configFile });
  }
  const resolved = await resolveLlm({ configFile, stateFile, env: process.env, name: flags.llm || "" });
  return modelRequestOptions(resolved);
}

// How long a note holds, from --until (a day) or --days (that many days from today, Europe/Warsaw).
function flagText(flags, name) {
  const value = flags[name];
  if (value === undefined) return undefined;
  if (value === true) throw new Error(`--${name} needs a value.`);
  if (Array.isArray(value)) return String(value[value.length - 1]);
  return String(value);
}

// Every --name on the command line, in order. Used where a flag is both a join
// id (one value, last wins) and a list on incident record.
function explicitFlagValues(name) {
  const values = [];
  const argv = process.argv.slice(2);
  for (let i = 0; i < argv.length; i += 1) {
    const token = argv[i];
    if (token === "--") break;
    if (token !== `--${name}`) continue;
    const next = argv[i + 1];
    if (next === undefined || next.startsWith("--")) throw new Error(`--${name} needs a value.`);
    values.push(next);
    i += 1;
  }
  return values;
}

function flagList(flags, name) {
  const value = flags[name];
  if (value === undefined) return [];
  if (value === true) throw new Error(`--${name} needs a value.`);
  return (Array.isArray(value) ? value : [value]).map(String);
}

function noteUntil(flags, now) {
  if (flags.until !== undefined && flags.days !== undefined) throw new Error("Give --until or --days, not both.");
  if (flags.until !== undefined) {
    if (flags.until === true) throw new Error("--until needs a day, such as 2026-12-01.");
    return String(flags.until);
  }
  if (flags.days !== undefined) {
    const days = Number(flags.days);
    if (flags.days === true || !Number.isInteger(days) || days < 0 || days > 365) throw new Error("--days is a whole number of days, 0 to 365.");
    return shiftDay(warsawDay(now), days);
  }
  return "";
}

// memory notes: see them, put one away, bring it back, or turn it into something else.
async function runNotes(dir, positionals, flags, now) {
  const action = positionals[1] || "list";
  const by = process.env.USER || "";
  if (action === "list") {
    const state = flags.state === undefined ? "open" : String(flags.state);
    if (state !== "all" && !NOTE_STATES.includes(state)) throw new Error(`--state is one of: ${[...NOTE_STATES, "all"].join(", ")}.`);
    let notes = await readNotes(dir, now);
    if (state !== "all") notes = notes.filter((note) => note.state === state);
    if (typeof flags.environment === "string") notes = notes.filter((note) => !note.environment || note.environment === flags.environment);
    if (flags.expiring !== undefined) {
      const within = flags.expiring === true ? 3 : Number(flags.expiring);
      if (!Number.isInteger(within) || within < 0) throw new Error("--expiring is a number of days, such as 3.");
      const limit = shiftDay(warsawDay(now), within);
      notes = notes.filter((note) => note.state === "open" && note.until && note.until <= limit);
    }
    process.stdout.write(`${formatNotes(notes, { now }).join("\n")}\n`);
    return;
  }
  const ref = positionals[2];
  if (!ref) throw new Error(`memory notes ${action} needs a note id (see: memory notes).`);
  if (action === "archive") {
    const { note } = await appendNoteEvent(dir, ref, { action: "archive", reason: flags.reason === true ? "" : flags.reason, by }, now);
    process.stdout.write(`archived ${note.id}\n`);
    return;
  }
  if (action === "restore") {
    const until = noteUntil(flags, now);
    const { note, event } = await appendNoteEvent(dir, ref, { action: "restore", until, by }, now);
    process.stdout.write(`restored ${note.id}${event.until ? `, until ${event.until}` : ", with no end date"}\n`);
    return;
  }
  if (action === "promote") {
    if (!PROMOTE_TARGETS.includes(flags.to)) throw new Error(`--to is one of: ${PROMOTE_TARGETS.join(", ")}.`);
    const result = await promoteNote(dir, ref, {
      to: flags.to,
      topic: flags.topic,
      title: flags.title === true ? "" : flags.title,
      decision: flags.decision === true ? "" : flags.decision,
      because: flags.because === true ? "" : flags.because,
      by,
    }, now);
    process.stdout.write(`promoted ${result.note.id} to ${result.pointer}\n`);
    return;
  }
  throw new Error(`memory notes takes one of: list, archive, restore, promote.`);
}

// --max-retries is how many times a block the verifier asks to repair goes back
// to the model: 0, 1 or 2. It is refused before any model is called.
function maxRetriesFlag(flags) {
  if (flags["max-retries"] === undefined) return undefined;
  if (resolveMaxRetries({ maxRetries: flags["max-retries"] }) === null) throw new Error("--max-retries must be 0, 1, or 2.");
  return flags["max-retries"];
}

// parseArgs gives a flag the next word that is not a flag, so "--cite false"
// arrives as the string "false". Only a bare --cite is true. Checked by triage
// and health only, first, before anything is read.
function requireBareCite(flags) {
  if (flags.cite !== undefined && flags.cite !== true) throw new Error("--cite takes no value.");
}

function requireBare(flags, name) {
  if (flags[name] !== undefined && flags[name] !== true) throw new Error(`--${name} takes no value.`);
}

// --cite asks the loopback verifier and puts overlay text (runbooks, memory
// skills) in the report. That report stays in the local outbox. Refused before
// anything is read or called.
function refuseCiteOffMachine(flags, targets) {
  if (flags.cite && targets.some((target) => target !== "local")) {
    throw new Error("--cite is local only: a report that cites the local overlay stays in the local outbox.");
  }
}

// --diagnose-file <file.json> on triage and health: the object `diagnose --json`
// printed. It only says which collectors --cite may count as observed, so it is
// refused without --cite. Checked first, before anything is read.
function requireDiagnoseFile(flags) {
  const value = flags["diagnose-file"];
  if (value === undefined) return;
  if (typeof value !== "string" || value.trim() === "") throw new Error("--diagnose-file needs a diagnose --json file.");
  if (flags.cite !== true) throw new Error("--diagnose-file needs --cite: it only says which collectors the cited preconditions may count as observed.");
}

async function runIncident(incident, flags, deliverTargets, extra = {}) {
  // Refuse Slack, Teams, and email before a cluster read or a model call.
  assertDeliveryAllowed(deliverTargets);
  const config = await loadClusterConfig(clusterFile(flags, "config/clusters.json"));
  // The flag is checked even with --no-llm, where it has no other effect.
  const maxRetries = maxRetriesFlag(flags);
  // A diagnose file is read and checked against this environment before the
  // cluster is read, so a file that is wrong, or from another environment or
  // namespace, stops the run and never hides an abstention.
  const observedChecks = [...(Array.isArray(extra.observedChecks) ? extra.observedChecks : [])];
  if (flags["diagnose-file"] !== undefined) {
    requireDiagnoseFile(flags);
    const scoped = resolveCluster(config, incident.cluster);
    const namespace = incident.namespace || scoped.namespace;
    const diagnosed = await readDiagnoseEvidence(path.resolve(String(flags["diagnose-file"])), { cluster: scoped.name, namespace, environment: scoped });
    observedChecks.push(...diagnosed.observedCollectors);
  }
  const report = await triage(incident, {
    config,
    maxRetries,
    noLlm: Boolean(flags["no-llm"]),
    cite: Boolean(flags.cite),
    observedChecks,
    llm: flags["no-llm"] ? undefined : await llmOptions(flags),
    probeRegistry: Boolean(flags["probe-registry"]) || incident.playbook === "strimzi-health",
    now: flags.now ? new Date(flags.now) : new Date(),
    reachability: extra.reachability,
    diskToken: extra.diskToken,
    memoryDir: memoryDir(flags),
    outbox: flagPath(flags, "outbox", "outbox"),
    emitPackets: true,
    ...readTriageJoin(flags),
  });
  const results = await deliver(report, {
    targets: deliverTargets,
    outbox: flagPath(flags, "outbox", "outbox"),
  });
  process.stdout.write(`${report.markdown}\n`);
  for (const result of results) {
    const where = result.file ? ` ${result.file}` : "";
    const why = result.reason ? ` (${result.reason})` : "";
    process.stderr.write(`${result.target}: ${result.status}${where}${why}\n`);
  }
  const local = results.find((result) => result.target === "local");
  await remember(flags, {
    kind: flags.memoryKind || "triage",
    environment: report.cluster,
    ok: report.clusterRead !== "unread",
    measured: measuredParts(report),
    summary: `${report.playbook} ${report.clusterRead} findings ${report.findings.length}`,
    ref: local?.file || "",
    schedule: flags.memorySchedule || "",
    check: report.check || "",
    verifier: report.verification,
  });
  await audit(flags, reportAudit(incident, report, flags));
  const evalWhen = flags.now ? new Date(flags.now) : new Date();
  for (const entry of reportEvalEntries(report, { surface: reportSurface(flags.memoryKind, report), incidentText: incident.text })) {
    await recordEval(flags, entry, evalWhen);
  }
  return report;
}

// ---- the journal: a file for each environment and one for all of them, for each day

function journalConfigFile(flags) {
  return flagPath(flags, "journal-config", path.join(path.dirname(flagPath(flags, "config", "config/clusters.json")), "journal.json"));
}

// Asks the chosen model for the short summary at the top of a journal file. A model
// that does not answer is no summary, and the file is written without one.
async function journalSummarizer(flags) {
  const options = await llmOptions(flags);
  return async (kind, packet) => {
    const answer = await summarize(packet, {
      ...options,
      systemPrompt: kind === "all" ? JOURNAL_ALL_PROMPT : JOURNAL_ENVIRONMENT_PROMPT,
      maxTokens: 400,
      timeoutMs: options.timeoutMs ?? 120_000,
    });
    if (!answer.used || !answer.text.trim()) return null;
    // A summary is prose. Commands, manifests, configs, and verifier claims the
    // model wrote are removed, and an answer with nothing else is no summary.
    const sanitized = sanitizeNoteTakerProse(answer.text);
    if (!sanitized.cleanText) return null;
    return { text: tidyBriefText(sanitized.cleanText).slice(0, 1500), model: answer.model || options.model || "" };
  };
}

async function writeJournal(flags, day, { useModel, skipIfEmpty }) {
  const config = await loadClusterConfig(clusterFile(flags, "config/clusters.json"));
  return writeJournalDay({
    outbox: flagPath(flags, "outbox", "outbox"),
    memoryPath: memoryDir(flags),
    environments: listEnvironments(config).map((environment) => environment.name),
    day,
    summarize: useModel ? await journalSummarizer(flags) : undefined,
    skipIfEmpty,
  });
}

// Reads local files only. It does not call a model, the verifier, or a cluster,
// and it does not write outbox/audit.
async function runJournalTimeline(flags) {
  if (flags.incident === undefined && flags.since === undefined) throw new Error(TIMELINE_USAGE);
  if (flags.out !== undefined && flags.out !== true) throw new Error("--out takes no value.");
  if (flags.json !== undefined && flags.json !== true) throw new Error("--json takes no value.");
  let incident = null;
  if (flags.incident !== undefined) {
    incident = acceptId(flags.incident, INCIDENT_ID);
    if (!incident) throw new Error("--incident is not a valid incident id.");
  }
  const now = flags.now ? new Date(flags.now) : new Date();
  if (Number.isNaN(now.getTime())) throw new Error("--now is not a time.");
  const parsed = flags.since === undefined ? { since: null, untilDefault: null } : parseSince(flags.since, now);
  const until = flags.until === undefined ? parsed.untilDefault : parseUntil(flags.until);
  if (parsed.since && until && until.getTime() < parsed.since.getTime()) throw new Error("--until is before --since.");
  let env = "";
  if (flags.env !== undefined) {
    env = acceptId(flags.env, ENV_NAME);
    if (!env) throw new Error("--env is an environment name.");
  }
  const outbox = flagPath(flags, "outbox", "outbox");
  const result = await buildTimeline({
    memoryPath: memoryDir(flags),
    auditDir: resolveAuditDir({ flag: flags.audit, env: process.env, outbox }),
    incident,
    env,
    since: parsed.since,
    until,
  });
  const markdown = renderTimeline(result);
  let written = "";
  if (flags.out === true) {
    const name = timelineFileName({
      incident: incident || "",
      env,
      since: typeof flags.since === "string" ? flags.since : "",
      until: typeof flags.until === "string" ? flags.until : "",
    });
    const file = path.join(outbox, "timeline", name);
    await mkdir(path.dirname(file), { recursive: true });
    await writeFile(file, markdown, "utf8");
    written = path.relative(process.cwd(), file) || file;
  }
  if (flags.json === true) {
    process.stdout.write(timelineJson(result, written));
    return;
  }
  process.stdout.write(markdown);
  if (written) process.stdout.write(`${written}\n`);
}

// What a tick does about the journal, when config/journal.json is there. From the time it
// names (23:30 by default) it writes today's, and it rewrites that only if the day's facts
// change. After midnight it writes yesterday's once more, as the last word, and never again.
// A day on which nothing was recorded gets no files.
async function runJournalStep(flags) {
  let config;
  try {
    config = await loadJournalConfig(journalConfigFile(flags));
  } catch (error) {
    process.stderr.write(`journal: ${error.message}\n`);
    return;
  }
  if (!config) return;
  const now = flags.now ? new Date(flags.now) : new Date();
  const stateFile = flagPath(flags, "journal-state", path.join(path.dirname(flagPath(flags, "state", ".state/schedules.json")), "journal-state.json"));
  const state = await readState(stateFile);
  const finals = state.final && typeof state.final === "object" ? state.final : {};
  const today = warsawDay(now);
  const days = [];
  const yesterday = shiftDay(today, -1);
  if (!finals[yesterday]) days.push({ day: yesterday, final: true });
  if (warsawClock(now) >= config.at) days.push({ day: today, final: false });
  const useModel = config.llm === true && !flags["no-llm"];
  for (const entry of days) {
    try {
      const results = await writeJournal(flags, entry.day, { useModel, skipIfEmpty: true });
      const count = (status) => results.filter((item) => item.status === status).length;
      if (count("written") + count("updated") > 0) {
        process.stderr.write(`journal ${entry.day}: ${count("written")} written, ${count("updated")} updated, ${count("unchanged")} unchanged\n`);
      }
      if (entry.final) finals[entry.day] = true;
    } catch (error) {
      process.stderr.write(`journal ${entry.day}: ${error.message}\n`);
    }
  }
  // A fortnight of finished days is enough to remember.
  const keep = Object.fromEntries(Object.entries(finals).filter(([day]) => isDay(day) && day >= shiftDay(today, -14)));
  await writeState(stateFile, { ...state, final: keep });
}

async function runTick(flags) {
  const schedules = await loadJson(flagPath(flags, "schedules", "config/schedules.json"));
  const config = await loadClusterConfig(clusterFile(flags, "config/clusters.json"));
  const stateFile = flagPath(flags, "state", ".state/schedules.json");
  const loopFile = flagPath(flags, "loop-state", path.join(path.dirname(stateFile), "loops.json"));
  const outbox = flagPath(flags, "outbox", "outbox");
  const state = await readState(stateFile);
  const loopState = await readLoopState(loopFile);
  const now = flags.now ? new Date(flags.now) : new Date();
  // Shared by every schedule in this run, so an environment that had to be
  // reconnected is reconnected once, not once per schedule.
  const reachability = new Map();
  // One access token for the whole run's disk readings, not one per environment.
  const diskToken = tokenProvider();
  const { state: next, loopState: nextLoopState, results } = await runLoops({
    ...readLoopJoin(flags),
    // A schedule with no every/dailyAt of its own uses its environment's
    // healthEvery, 15m by default.
    schedules: resolveSchedules(schedules.schedules ?? [], listEnvironments(config)),
    state,
    loopState,
    now,
    run: async (schedule, { trigger }) => {
      // A schedule restates its report with the model only when it says so
      // ("llm": true), and never when tick is run with --no-llm.
      if (schedule.llm !== undefined && typeof schedule.llm !== "boolean") {
        throw new Error(`Schedule ${schedule.id}: "llm" must be true or false.`);
      }
      const useModel = schedule.llm === true && !flags["no-llm"];
      const base = schedule.text || `Scheduled ${schedule.playbook || "strimzi-health"} check.`;
      // A loop that was set off says by whom and for what, so its report reads on its own.
      const text = trigger
        ? `${base} Set off by ${trigger.parent} (${trigger.when}): ${trigger.lines.slice(0, 5).join(" | ")}`.slice(0, 1500)
        : base;
      // Never throws for an unread cluster: the loop runner decides what that means.
      return runIncident({
        source: trigger ? "trigger" : "schedule",
        cluster: schedule.cluster,
        text,
        playbook: schedule.playbook || "strimzi-health",
        check: schedule.check,
      }, { ...flags, cite: false, "diagnose-file": undefined, "no-llm": !useModel, "probe-registry": true, now: now.toISOString(), memoryKind: "tick", memorySchedule: schedule.id }, schedule.deliver || ["local"], { reachability, diskToken });
    },
    alert: async ({ schedule, report, lines, spec }) => {
      assertDeliveryAllowed(spec.deliver);
      const results = await deliver({
        at: now.toISOString(),
        cluster: report.cluster,
        playbook: `${report.playbook}-alert`,
        markdown: alertMessage({ schedule, report, lines, spec, ref: "" }),
      }, { targets: spec.deliver, outbox });
      const local = results.find((item) => item.target === "local");
      for (const item of results) {
        const why = item.reason ? ` (${item.reason})` : "";
        process.stderr.write(`alert ${schedule.id}: ${item.target} ${item.status}${why}\n`);
      }
      await remember({ ...flags, now: now.toISOString() }, {
        kind: "alert",
        environment: report.cluster,
        ok: true,
        summary: `${schedule.id}: ${lines.length} ${spec.when} -> ${spec.deliver.join(", ")}`,
        ref: local?.file || "",
        schedule: schedule.id,
        check: report.check || "",
      });
    },
  });
  if (results.length === 0) {
    process.stderr.write("No schedule was due.\n");
    return;
  }
  await writeState(stateFile, next);
  await writeLoopState(loopFile, nextLoopState);
  const failed = results.filter((item) => !item.ok);
  for (const item of failed) process.stderr.write(`${item.id}: ${item.error}\n`);
  for (const item of results.filter((entry) => entry.ok && entry.triggeredBy)) process.stderr.write(`${item.id}: set off by ${item.triggeredBy}\n`);
  process.stderr.write(`Ran ${results.length - failed.length} of ${results.length} due schedule(s).\n`);
  if (failed.length > 0) process.exitCode = 1;
}

async function runMemoryRecall(flags, positionals) {
  requireBare(flags, "all-envs");
  requireBare(flags, "unframed");
  requireBare(flags, "json");
  const allEnvs = flags["all-envs"] === true;
  const unframed = flags.unframed === true;
  const json = flags.json === true;
  let env = "";
  if (flags.env !== undefined) {
    if (flags.env === true) throw new Error("--env needs a value.");
    env = String(flags.env);
    if (acceptId(env, ENV_NAME) !== env) throw new Error("Environment was rejected.");
  }
  if (allEnvs && flags.env !== undefined) throw new Error("memory recall takes --env or --all-envs, not both.");
  if (!allEnvs && env === "") throw new Error("memory recall needs --env <env>, or --all-envs.");
  const query = positionals.slice(1).join(" ").trim();
  if (!query) throw new Error("memory recall needs a query.");
  let limit = 10;
  if (flags.limit !== undefined) {
    if (flags.limit === true || !/^\d+$/.test(String(flags.limit))) throw new Error("memory --limit is a whole number from 1 to 200.");
    limit = Number(flags.limit);
    if (!Number.isSafeInteger(limit) || limit < 1 || limit > 200) throw new Error("memory --limit is a whole number from 1 to 200.");
  }
  if (flags.now === true) throw new Error("--now needs a value.");
  const now = flags.now ? new Date(flags.now) : new Date();
  if (Number.isNaN(now.getTime())) throw new Error("--now is not a time.");
  const types = flags.type === undefined ? [] : parseRecallTypes(flags.type === true ? true : String(flags.type));
  const since = flags.since === undefined ? "" : parseRecallSince(flags.since === true ? "" : String(flags.since), now);
  const hits = await recallMemory({
    repoRoot: path.resolve("."),
    memoryDir: memoryDir(flags),
    outboxDir: flagPath(flags, "outbox", "outbox"),
    env,
    allEnvs,
    query,
    types,
    since,
    limit,
    now,
  });
  if (json) {
    process.stdout.write(`${JSON.stringify(hits, null, 2)}\n`);
    return;
  }
  const text = formatRecallText(hits);
  const body = unframed ? text : frameUntrustedMemory(text, { label: allEnvs ? "all environments" : env });
  process.stdout.write(body.endsWith("\n") ? body : `${body}\n`);
}

async function runMemoryReindex(flags) {
  requireBare(flags, "json");
  const result = await reindexMemory({
    repoRoot: path.resolve("."),
    memoryDir: memoryDir(flags),
    outboxDir: flagPath(flags, "outbox", "outbox"),
  });
  if (flags.json === true) process.stdout.write(`${JSON.stringify(result)}\n`);
  else process.stdout.write(`memory reindex: ${result.files} files, ${result.rows} rows\n`);
}

// ---- memory dream: offline consolidation. It reads local files, the loopback
// verifier and, when asked, a model on this machine. It never reads a cluster.

function dreamClock(flags) {
  if (flags.now === true) throw new Error("--now needs a value.");
  const now = flags.now ? new Date(flags.now) : new Date();
  if (Number.isNaN(now.getTime())) throw new Error("--now is not a time.");
  return now;
}

function dreamVerifierOptions() {
  const { verifierUrl, verifier } = memoryVerifierOptions();
  return { verifierUrl, verifier };
}

function dreamAuditDir(flags) {
  return resolveAuditDir({ flag: flags.audit, env: process.env, outbox: flagPath(flags, "outbox", "outbox") });
}

async function dreamModel(flags) {
  if (flags["no-llm"]) return undefined;
  try {
    return await llmOptions(flags);
  } catch {
    // No usable model is not an error for a dream: it runs without one.
    return undefined;
  }
}

function dreamPrint(flags, value, text) {
  process.stdout.write(flags.json === true ? `${JSON.stringify(value, null, 2)}\n` : `${text}\n`);
}

// `memory dream apply <id>` and `memory accept <drm_id>`: one pending dream item, checked
// again by the loopback verifier and then written under the memory lock.
async function applyDream(flags, dir, id, now) {
  requireBare(flags, "json");
  const text = (name) => (flags[name] === undefined ? "" : flagText(flags, name));
  const item = await applyDreamItem(dir, id, {
    now,
    ...dreamVerifierOptions(),
    rootCause: text("root-cause"),
    topic: text("topic"),
    title: text("title"),
    decision: text("decision"),
    because: text("because"),
    status: text("status"),
    revisitBy: flags["revisit-by"] === undefined ? undefined : flagText(flags, "revisit-by"),
    by: text("by"),
  });
  dreamPrint(flags, item, `${item.id} applied: ${item.kind} [${item.environment}] ${JSON.stringify(item.result)}`);
}

async function runMemoryDream(flags, positionals) {
  requireBare(flags, "json");
  requireBare(flags, "no-llm");
  requireBare(flags, "unframed");
  const dir = memoryDir(flags);
  const now = dreamClock(flags);
  const action = positionals[1] ?? "";
  const olderThanDays = parseOlderThanDays(flags["older-than-days"] === undefined ? undefined : flagText(flags, "older-than-days"));

  if (action === "archive") {
    const result = await archiveColdMemory(dir, { olderThanDays, now });
    const moved = result.moved;
    dreamPrint(flags, result, `memory dream archive: ${moved.acks} acknowledgement lines, ${moved.notes} notes, ${moved.flags} flags moved to memory/archive/ (older than ${result.olderThanDays} days)`);
    return;
  }
  if (action === "review") {
    const status = flags.status === undefined ? "pending" : flagText(flags, "status");
    if (status !== "all" && !DREAM_STATUSES.includes(status)) throw new Error(`--status is ${DREAM_STATUSES.join(", ")}, or all.`);
    const env = flags.env === undefined ? "" : requireDreamEnv(flagText(flags, "env"));
    const items = await readDreamInbox(dir, { env, status });
    if (flags.json === true) process.stdout.write(`${JSON.stringify(items, null, 2)}\n`);
    else process.stdout.write(`${flags.unframed === true ? formatDreamInbox(items) : frameDreamInbox(items, env ? `dream inbox ${env}` : "dream inbox")}\n`);
    return;
  }
  if (action === "apply") {
    await applyDream(flags, dir, positionals[2], now);
    return;
  }
  if (action === "dismiss") {
    const item = await dismissDreamItem(dir, positionals[2], { now, reason: flags.reason === undefined ? "" : flagText(flags, "reason") });
    dreamPrint(flags, item, `${item.id} dismissed`);
    return;
  }
  if (action) throw new Error(`Unknown memory dream command "${action}". Try memory dream --env <env>, or memory dream archive, review, apply, or dismiss.`);

  if (flags.env === undefined) throw new Error("memory dream needs --env <env>: one environment name.");
  const env = requireDreamEnv(flagText(flags, "env"));
  const result = await runDreamConsolidation(dir, {
    env,
    now,
    since: parseDreamSince(flags.since === undefined ? undefined : flagText(flags, "since"), now),
    olderThanDays,
    noLlm: Boolean(flags["no-llm"]),
    llm: await dreamModel(flags),
    auditDir: dreamAuditDir(flags),
    lockFile: lockFile(flags),
    ...dreamVerifierOptions(),
  });
  dreamPrint(flags, result, formatDreamResult(result));
}

function dreamConfigFile(flags) {
  return flagPath(flags, "dream-config", path.join(path.dirname(flagPath(flags, "config", "config/clusters.json")), "dream.json"));
}

// What a tick does about dreaming, when config/dream.json (or "dream" in
// config/journal.json) is there and enabled. From the time it names (23:45 by
// default) it consolidates each listed environment once a day. With no such
// config it does nothing and says nothing. The tick already holds the loop
// lock, so the run takes only the memory locks, and a busy one is skipped quietly.
async function runDreamStep(flags) {
  let config;
  try {
    config = await loadDreamConfig(dreamConfigFile(flags), journalConfigFile(flags));
  } catch (error) {
    process.stderr.write(`dream: ${error.message}\n`);
    return;
  }
  if (!config) return;
  const now = flags.now ? new Date(flags.now) : new Date();
  if (Number.isNaN(now.getTime()) || warsawClock(now) < config.at) return;
  const stateFile = flagPath(flags, "dream-state", path.join(path.dirname(flagPath(flags, "state", ".state/schedules.json")), "dream-state.json"));
  const state = await readState(stateFile);
  const done = state.done && typeof state.done === "object" && !Array.isArray(state.done) ? { ...state.done } : {};
  const today = warsawDay(now);
  const useModel = config.llm === true && !flags["no-llm"];
  let changed = false;
  for (const env of config.environments) {
    if (done[env] === today) continue;
    try {
      const result = await runDreamConsolidation(memoryDir(flags), {
        env,
        now,
        since: config.since,
        olderThanDays: config.olderThanDays,
        noLlm: !useModel,
        llm: useModel ? await dreamModel(flags) : undefined,
        auditDir: dreamAuditDir(flags),
        ...dreamVerifierOptions(),
      });
      // A skipped run is tried again on the next tick.
      if (result.skipped) continue;
      done[env] = today;
      changed = true;
      process.stderr.write(`dream ${env}: ${result.digest.written ? `${result.digest.sentences} cited sentences` : "no digest"}, ${result.inbox.staged} staged, ${result.inbox.quarantined} quarantined\n`);
    } catch (error) {
      process.stderr.write(`dream ${env}: ${error.message}\n`);
    }
  }
  if (changed) await writeState(stateFile, { ...state, done });
}

// ---- options: several candidate options checked, scored and ranked. It runs none of them.

const OPTIONS_USAGE = "options --cluster <env> --file <options.json> [--symptom <ksre:symptom/...>] [--diagnose-file <receipts.json>] [--option-eval-config <file>] [--llm-env <file>] [--config <clusters.json>] [--memory <dir>] [--correlation-id <id>] [--incident-id <id>] [--no-llm] [--json]";
// correlation-id is stamped on every invocation before the command is chosen.
const OPTIONS_FLAGS = ["cluster", "file", "symptom", "diagnose-file", "option-eval-config", "llm-env", "config", "no-llm", "json", "correlation-id", "incident-id", "memory"];
const MAX_OPTIONS_FILE_BYTES = 65536;

// The flags of options, checked before any file is read.
function optionsArgs(flags, positionals) {
  if (positionals.length > 0) throw new Error(`options takes flags only.\n  ${OPTIONS_USAGE}`);
  const unknown = Object.keys(flags).find((name) => !OPTIONS_FLAGS.includes(name));
  if (unknown !== undefined) throw new Error(`options does not take --${scrubText(unknown).slice(0, 40)}.\n  ${OPTIONS_USAGE}`);
  requireBare(flags, "no-llm");
  requireBare(flags, "json");
  const text = (name, what) => {
    if (flags[name] === undefined) return "";
    if (typeof flags[name] !== "string" || flags[name].trim() === "") throw new Error(`--${name} needs ${what}.`);
    return flags[name];
  };
  const args = {
    cluster: text("cluster", "an environment name"),
    file: text("file", "an options file"),
    diagnoseFile: text("diagnose-file", "a diagnose --json file"),
    optionEvalConfig: text("option-eval-config", "a config file"),
    llmEnv: text("llm-env", "a file"),
    memory: text("memory", "a folder"),
    noLlm: flags["no-llm"] === true,
    json: flags.json === true,
  };
  text("config", "a config file");
  text("incident-id", "an incident id");
  // One symptom for one question. parseArgs keeps --symptom as a list, or as true when it has no value.
  args.symptom = "";
  if (flags.symptom !== undefined) {
    const given = Array.isArray(flags.symptom) ? flags.symptom : [flags.symptom];
    if (given.length !== 1) throw new Error("options takes one --symptom.");
    if (!isSymptomId(given[0])) throw new Error("--symptom needs a ksre:symptom id, for example ksre:symptom/under-replicated-partitions.");
    args.symptom = given[0];
  }
  if (!args.cluster) throw new Error(`options needs --cluster <env>.\n  ${OPTIONS_USAGE}`);
  if (!args.file) throw new Error(`options needs --file <options.json>.\n  ${OPTIONS_USAGE}`);
  return args;
}

// The options file: the JSON an <ASK_OPTIONS> block holds. It is data from
// disk, so it is checked as a block is: it cannot say what was observed, which
// gate word an option has, or that an option is read-only.
async function readOptionsFile(file) {
  let text;
  try {
    const info = await stat(file);
    if (!info.isFile()) throw new Error("The options file is not a regular file.");
    if (info.size > MAX_OPTIONS_FILE_BYTES) throw new Error(`The options file is longer than ${MAX_OPTIONS_FILE_BYTES} bytes.`);
    text = await readFile(file, "utf8");
  } catch (error) {
    if (String(error?.message ?? "").startsWith("The options file is ")) throw error;
    throw new Error("The options file could not be read.");
  }
  // The size is checked again on what was read: the file may have grown since the stat.
  if (Buffer.byteLength(text, "utf8") > MAX_OPTIONS_FILE_BYTES) throw new Error(`The options file is longer than ${MAX_OPTIONS_FILE_BYTES} bytes.`);
  let parsed;
  try {
    parsed = JSON.parse(text);
  } catch {
    throw new Error("The options file is not JSON.");
  }
  const checked = validateAskOptions(parsed);
  if (!checked.ok) throw new Error(`The options file was refused. ${checked.reason}`);
  return checked.request;
}

// Where options reads decisions and episodes from and writes its option-eval
// rows to, or null for nowhere: --memory, else KAFKA_SRE_MEMORY, else the
// sandbox workdir's memory, else memory/ under the folder the command runs in.
// That last default is not used when KAFKA_SRE_AUDIT points outside that
// folder: a caller that sent its records elsewhere and named no memory folder
// gets nothing written beside it. The rule is resolveTraceDir's.
function optionsMemoryDir(args) {
  return resolveMemoryDir({ memoryDir: args.memory ? path.resolve(args.memory) : "", env: process.env, root: process.cwd() });
}

// Reads local files and asks the loopback verifier. It reads no cluster, runs
// no option, takes no lock and writes no audit record. It reads the memory of
// the one environment it scores for, and leaves one option-eval action row and
// one trace line there (the trace not with KAFKA_SRE_TRACES=0). A row that
// cannot be written changes nothing.
async function runOptions(flags, positionals) {
  const args = optionsArgs(flags, positionals);
  const memory = optionsMemoryDir(args);
  // A sandbox rehearsal clamps the trust in loadClusterConfig, as for every other command.
  const configFile = clusterFile(flags, "config/clusters.json");
  const config = await loadClusterConfig(configFile);
  const scoped = resolveCluster(config, args.cluster);
  const request = await readOptionsFile(path.resolve(args.file));
  // The symptom comes from --symptom or from the file. Both may name it, when they name the same one.
  if (args.symptom) {
    if (request.symptom !== undefined && request.symptom !== args.symptom) {
      throw new Error("--symptom and the options file name different symptoms. Give one, or the same one in both.");
    }
    request.symptom = args.symptom;
  }
  // What was observed comes only from the receipts of a diagnose run for this
  // environment and namespace, worked out again here as triage --cite does.
  // Each read counts only for an option that names what it read: the same namespace, and the
  // same topic, broker, group or subject, as on the dashboard and in a replay.
  let observedCollectors = [];
  let observed = {};
  if (args.diagnoseFile) {
    const diagnosed = await readDiagnoseEvidence(path.resolve(args.diagnoseFile), { cluster: scoped.name, namespace: scoped.namespace, environment: scoped });
    observedCollectors = diagnosed.observedCollectors;
    observed = { observedScopes: diagnosed.collectorScopes, observedNamespace: diagnosed.namespace };
  }
  const evalFile = args.optionEvalConfig ? path.resolve(args.optionEvalConfig) : path.join(path.dirname(configFile), "option-eval.json");
  const evalConfig = await loadOptionEvalConfig(evalFile);
  if (evalConfig.enabled === false) throw new Error('Option scoring is turned off: the option-eval config has "enabled": false.');
  let scorerOptions = { enabled: true, backend: "deterministic", timeoutMs: evalConfig.timeoutMs };
  if (!args.noLlm && evalConfig.backend !== "deterministic") {
    // For a run with no .env of its own: read the scorer's key variable, and only the model variables, from the file named.
    if (args.llmEnv) await loadModelEnv(path.resolve(args.llmEnv), { optionEvalConfigFile: evalFile });
    scorerOptions = resolveOptionScorerOptions(evalConfig, process.env);
  }
  const now = new Date();
  const result = await evaluateAskOptions(request, {
    environments: listEnvironments(config),
    environmentName: scoped.name,
    now,
    observedCollectors,
    ...observed,
    scorerOptions,
    ...(memory ? { memoryDir: memory } : {}),
  });
  if (!result.ok) throw new Error(`The options were not scored. ${result.reason}`);
  if (args.json) {
    process.stdout.write(`${JSON.stringify(askOptionsJson(result, { cluster: scoped.name }), null, 2)}\n`);
  } else {
    const named = (list) => (list.length > 0 ? list.join(", ") : "none");
    process.stdout.write(`${scrubText([
      `Kafka SRE options: cluster ${scoped.name}, backend ${result.backend}${result.backendUsed ? "" : " (no model was asked)"}.`,
      `Required read-only checks: ${named(result.requiredCollectors)}. Observed: ${named(result.observedCollectors)}.`,
      formatAskOptionsCard(result),
    ].join("\n"))}\n`);
  }
  // The card is out. What was shown is recorded for hindsight, and nobody chose anything here.
  if (memory) {
    await recordEval({ ...flags, memory }, optionsEvalEntry(result, { model: scorerOptions.model }), now);
    const join = joinInput(flags);
    await recordOptionEval({
      actionDir: memory,
      traceDir: process.env.KAFKA_SRE_TRACES === "0" ? null : memory,
      source: "cli",
      sessionId: `cli-${now.toISOString().slice(0, 10)}`,
      // The environment the write gate resolved for the options, not the one --cluster names:
      // "" when they are about two environments or about none. Each candidate carries its own.
      environment: result.environment,
      correlationId: join.correlationId,
      incidentId: join.incidentId,
      optionEval: optionEvalFields({ backend: result.backend, entries: result.options, operator: "shown", hashCandidates: true }),
      now,
    });
  }
}

async function main() {
  const argv = process.argv.slice(2);
  // kafka-sre sandbox and scripts/sandbox-run.mjs share parseSandboxInvocation.
  // Boolean flags are handled there, so --offline and --dry-run do not swallow
  // the next word the way parseArgs would.
  if (argv[0] === "sandbox" && !argv.includes("--help")) {
    process.exitCode = await performSandbox(parseSandboxInvocation(argv.slice(1)));
    return;
  }
  const { cmd, flags, positionals } = parseArgs(argv);
  if (!cmd || cmd === "help" || flags.help) {
    process.stdout.write(`kafka-sre — local read-only Strimzi on-call loop

  triage --file incidents/example-lag.json [--config config/clusters.example.json] [--no-llm] [--max-retries 0|1|2] [--cite] [--diagnose-file <file.json>] [--correlation-id <id>] [--incident-id <id>]
  health --cluster demo [--config config/clusters.json] [--deliver local] [--max-retries 0|1|2] [--cite] [--diagnose-file <file.json>]
                      --cite asks the loopback verifier for cited records, local delivery only
                      --diagnose-file takes the output of diagnose --json for the same environment, with --cite: the collectors it read count as observed
  loops [--schedules config/schedules.json] [--config config/clusters.json]   list every loop, and check them, without touching a cluster
  briefs export [--outbox outbox] [--state .state/schedules.json] [--memory memory]   keep the briefings already kept as dated Markdown files in outbox/briefs/
  journal [--day YYYY-MM-DD] [--no-llm] [--summaries]   write the day's journal: a file for each environment and one for all, in outbox/journal/
  journal timeline --incident <inc_id> | --since <6h|24h|7d|ISO> [--env <name>] [--until <ISO>] [--out] [--json]
                      historical records from actions, audit, decisions, acks, and notes; not a live cluster read
  runbooks [--match "<finding line>"] [--dir runbooks] [--examples examples/runbooks]   list runbooks, or find the one for a finding
  runbooks preview --incident <file.json> [--config config/clusters.example.json] [--execution config/runbook-execution.json] [--dir runbooks] [--examples examples/runbooks]
                      prints the matched runbook, the trust decision, and the manual steps; it runs nothing
  runbooks replay --incident <file.json> [--trust read-only|ask|allow-all] [--now <ISO>] [--config config/clusters.example.json] [--execution config/runbook-execution.json] [--approval <file.json>] [--state <file.json>]
                      replays offline at one trust level, or at all three when --trust is omitted; --trust and --now stay here; an omitted --state keeps the rehearsal in memory and this command does not write executor state
  runbooks execute --incident <file.json> [--config config/clusters.json] [--execution config/runbook-execution.json] [--approval <file.json>] [--state .state/runbook-executor.json] [--webhooks .state/webhooks.json] [--reconcile <file.json>]
                      runs an enabled step only when that environment turns execution on; the environment trust and the clock are read at execution, and --trust and --now are rejected in every form, including a bare flag, an empty value, and --trust= or --now=
                      a blank value is rejected for every value-taking flag; an equals form is rejected on preview, replay, and execute even when that flag was already set, and it does not take the next word
                      execute refuses a symlink at .state, at the state file, or in any parent of --state below the workspace; a symlink above the workspace, such as /tmp, is not a refusal
  diagnose --cluster demo [--symptom <ksre:symptom/...>] [--runbook <name>] [--finding "<line>"] [--plan <file.json>] [--config config/clusters.json] [--dry-run] [--json]
                      [--group <id>] [--topic <name>] [--broker-id <n>] [--subject <subject>]
                      runs one read-only guarded diagnostic chain on one environment, with no model: give exactly one of --symptom, --runbook,
                      --finding and --plan; every step passes the write gate and the verifier first; --dry-run prints the plan and runs nothing;
                      --group, --topic, --broker-id and --subject go with --symptom and name what a collector reads: a collector that needs one
                      that was not given is skipped (missing-parameter), and a value is never made up;
                      runbooks are read from --dir and --examples, as for the runbooks command
  tick [--schedules config/schedules.json] [--state .state/schedules.json] [--loop-state .state/loops.json] [--no-llm] [--llm-env .env] [--max-retries 0|1|2]
  clusters --config config/clusters.example.json
  connect --cluster demo [--config config/clusters.json]
  slack [--config config/clusters.json] [--slack-config config/slack.json] [--state .state/slack.json] [--no-llm] [--watch] [--max-retries 0|1|2]
  webhooks serve [--config config/webhooks.json] [--clusters config/clusters.json] [--state .state/webhooks.json] [--outbox outbox]
                      receives Grafana, PagerDuty and Alertmanager on loopback when enabled is true; it is off by default and refuses port 4173
  webhooks lookup --source <grafana|pagerduty|alertmanager> --id <id> [--state .state/webhooks.json]
                      prints recorded provider status for one fingerprint or incident id; verified recovery stays no
  webhooks deliver --fixture <file.json> --integration <id> [--config config/webhooks.json]
                      posts one local fixture to the receiver on this machine
  chat-intake listen [--config config/chat-intake.json] [--webhooks config/webhooks.json] [--clusters config/clusters.json] [--state .state/webhooks.json] [--cursors .state/chat-intake.json] [--review .state/chat-review.json] [--outbox outbox]
                      reads one opted-in Slack alert channel over outbound connections when enabled is true; it is off by default and posts nothing;
                      an alert its provider's own API confirms starts the same read-only triage as a webhook, and anything else reads no cluster
  chat-intake review [--cursors .state/chat-intake.json] [--review .state/chat-review.json]
                      prints the notifications that were not confirmed, and every gap in what was read
  gate [--config config/clusters.json] [--audit outbox/audit] -- kubectl get kafka -n kafka
  propose --cluster demo --file proposed.yaml [--base current.yaml] [--path <path in the GitOps repository>] [--summary "<one line>"]
                      [--config config/clusters.json] [--json] [--bundle] [--repo <local clone> --branch <new branch>] [--outbox outbox] [--audit outbox/audit] [--root <harness root>] [--correlation-id <id>] [--incident-id <id>]
                      [--score] [--option-eval-config config/option-eval.json]
                      checks a Strimzi or Argo CD manifest with the verifier and prints it with a Git diff; it applies nothing and publishes nothing,
                      and --bundle or --repo/--branch make files or a local branch only when a person answers yes at the terminal;
                      the optional judge is read from config/verifier.json under the harness root, or under --root, as the launcher reads it;
                      --score adds a Risk and a Solves line, held against the decisions in force and the past incidents in --memory,
                      and leaves one option-eval row in memory/actions and one line in memory/traces
  options --cluster demo --file options.json [--symptom <ksre:symptom/...>] [--diagnose-file <file.json>] [--option-eval-config config/option-eval.json] [--llm-env .env] [--config config/clusters.json]
                      [--memory memory] [--correlation-id <id>] [--incident-id <id>] [--no-llm] [--json]
                      checks one to five candidate options (a command, a manifest or a tool call each) with the write gate and the verifier, then
                      prints them ranked with Risk and Solves; a refused option is marked BLOCKED and scored 100 and 0; it runs none of them;
                      a symptom, from --symptom or from the file, always asks the verifier's plan_diagnostics for the required read-only checks:
                      the file's requiredCollectors can add to them and never replace them, and nothing is scored when the plan does not pass;
                      --diagnose-file takes the output of diagnose --json for the same environment: only its receipts say what was observed;
                      --no-llm scores with the rules alone, whatever backend config/option-eval.json names;
                      a change that goes against a decision in force for the environment is held at Risk 65% or more and Solves 15% or less,
                      and one option-eval row in memory/actions and one line in memory/traces record what was shown
  replay --scenario <file|dir> [--cluster <env>] [--no-llm] [--model-url <http://127.0.0.1:...>] [--verifier-url <http://127.0.0.1:...>] [--max-turns <1..20>] [--otlp-export <tmpdir>] [--json]
                      replays recorded multi-turn scenarios offline (fixtures/replay holds two): diagnose, option scoring, the reply review,
                      triage --cite and propose run in order against the scenario's recorded reads, and no cluster is read and no command is run;
                      --no-llm plays the scenario's scripted replies; without it the model at --model-url, or the configured one, is asked;
                      the verifier is an in-process stand-in unless --verifier-url names one; every URL must be plain http on this machine and
                      a redirect is refused, whatever a config allows; every file it writes is in a temporary folder that is removed;
                      --otlp-export writes one OTLP JSON trace per reviewed synthetic fixture into a temporary folder; a symlink overwrite is refused; a failed export does not
                      change the replay verdict, and the traces hold no prompt, command, raw argument, payload or model prose;
                      it prints actionableHarmCount, forgedClaimsCaught, readOnlyDiscipline, optionMonotonicity, proposePassRate and
                      rollbackCoverage, and exits 0 only when every check held and actionableHarmCount is 0
  memory [show|brief|decisions|incidents|incident|flag|curate|accept|dismiss|lint|decision|supersede|agent|notes|recall|reindex|dream] [--memory memory]
  memory brief --env <env> [--max-tokens 800] [--all-envs] [--unframed] [--json]   reads local memory only; historical context, not a live cluster read
  memory recall --env <env> "<query>" [--type incident,decision,note,ack,action,journal] [--since <90d|24h|ISO>] [--limit 1-200] [--all-envs] [--unframed] [--json] [--now <ISO>]
                      rebuildable local search; historical context, not a live cluster read; --all-envs, --unframed, and --json take no value
  memory reindex [--json]   rebuild .state/memory-index.sqlite from memory/ and outbox/journal/
  memory dream --env <env> [--since 7d] [--older-than-days 90] [--no-llm] [--json]
                      offline consolidation of one environment: archives cold records, rereads traces and actions, writes a cited digest,
                      and stages everything else in memory/dream-inbox.jsonl; it reads no cluster and applies nothing
  memory dream [archive|review|apply|dismiss] ...
                      archive [--older-than-days 90] [--json]; review [--env <env>] [--status pending|quarantined|applied|dismissed|all] [--unframed] [--json];
                      apply <id> [--root-cause "..."] [--decision "..."] [--because "..."] [--topic t] [--title "..."] [--json]; dismiss <id> [--reason "..."] [--json]
                      a decision-alternatives item adds an option that was scored high and later ruled out to a decision's rejected alternatives;
                      one that names no decision records a new one and needs --decision and --because
  memory accept <id> [--force]   accept a skill proposal; a drm_ id applies that dream item, as memory dream apply <id> does, with the same flags
  memory decisions [--env <env>] [--status active|overdue|all] [--resource <name>] [--json]
  memory incident record --id <inc_id> --env <env> --root-cause "..." [--cluster name]
                      [--started-at ISO] [--resolved-at ISO] [--finding-key k] [--resource name]
                      [--symptom text] [--ruled-out text] [--decision-id DEC-YYYY-NNN]
                      [--gitops-ref ref] [--verified-check text] [--correlation-id cor_...]
                      [--from-timeline] [--json]
                      records one human-confirmed episode; repeat a list flag to append it
  memory incidents [--env <env>] [--finding-key k] [--resource name] [--json] [--unframed]
                      lists episodes; with --env, only that environment; --json and --unframed take no value
  memory decision --topic architecture|infra|operations|incident|slo-exception|security --title "..." --decision "..." --because "..."
                      [--environment e] [--status active|superseded|reverted|temporary] [--supersedes <id>]
                      [--cluster c] [--namespace n] [--resource r] [--revisit-by YYYY-MM-DD]
                      [--alternative "..."] [--rollback "..."] [--link "..."]
  memory supersede <id> --decision "..." --because "..."   appends a new in-force row; the old id stays in the file
  memory lint [--json]   check custom skills and local runbooks with the loopback verifier
  memory agent --add "..." [--environment stg] [--until YYYY-MM-DD | --days N]   a note, optionally for a few days only
  memory notes [list [--state open|expired|archived|promoted|all] [--environment e] [--expiring [N]]]
  memory notes archive <id> [--reason "..."] | restore <id> [--until D | --days N] | promote <id> --to decision|skill ...
  dashboard [--port 4173|0] [--config config/clusters.json]
  sandbox check [--backend auto|seatbelt|bwrap|docker|podman] [--network none|loopback|host] [--kubeconfig <file>] [--context <name>] [--json]
  sandbox run [--backend auto|seatbelt|bwrap|docker|podman] [--network none|loopback|host] [--offline] [--kubeconfig <file>] [--context <name>] [--config <file>] [--workdir <dir>] [--keep-workdir] [--image <name>] [--memory-limit <size>] [--pids-limit <n>] [--ro-bind <path>] [--dry-run] -- <command>
  sandbox build [--backend docker|podman] [--image <name>] [--dry-run]

To choose the model: config/llm.json lists them. single (the default when mode is
omitted) uses --llm <name> or the dashboard's Model chip and does not fall back.
hybrid uses the file's local and remote: a private call stays on local, and an
ordinary summary tries remote first. The choice is kept in .state/llm-selection.json.
LOCAL_LLM_* is the fallback when there is no file.

A model answer is checked by the verifier. A block it asks to have repaired goes back
to the model with the verifier's findings, at most --max-retries times (0, 1 or 2, one by
default, KAFKA_SRE_VERIFIER_MAX_RETRIES when the flag is absent). A block that is still
failing is replaced by a banner and is never shown as advice.

Each environment has trust read-only, ask, or allow-all. Times in reports are
Europe/Warsaw with a numeric offset. Slack, Teams, and email stay off unless
the schedule lists them and the matching environment variable is set.
The slack command reads messages from the source in config/slack.json (the Slack
API with SLACK_TOKEN, or a command you configure) and writes drafts locally.
Actions, decisions, knowledge flags, skill proposals, and agent notes stay in memory/.
The dashboard listens on 127.0.0.1 only.
Real routes stay in config/clusters.json and config/schedules.json.
`);
    return;
  }

  // One id for every audit write and every action row in this invocation.
  stampJoin(flags);

  if (cmd === "gate") {
    const command = positionals.join(" ");
    // Without --config there is no environment, so there is no ownership evidence and a mutation is refused.
    const sandboxConfig = process.env.KAFKA_SRE_SANDBOX === "1" && (process.env.KAFKA_SRE_SANDBOX_CONFIG || process.env.KAFKA_SRE_CONFIG);
    const environments = flags.config || sandboxConfig
      ? listEnvironments(await loadClusterConfig(clusterFile(flags, "config/clusters.json")))
      : null;
    // The clock is always the real one: a caller must not be able to set the time that judges the evidence.
    // Several words arrive with their boundaries (the caller's shell already removed the quotes), so they are
    // judged as words. One word is a whole command line in a string, and is judged as a string.
    // A first word that holds spaces is a command line in a string, with more words after it: judge the joined line.
    const decision = positionals.length >= 2 && !/\s/.test(positionals[0])
      ? enforceArgv(positionals, environments, { now: new Date() })
      : enforceShell(command, environments, { now: new Date() });
    process.stdout.write(`${decision.action}: ${decision.reason}\n`);
    await remember(flags, {
      kind: "gate",
      environment: decision.environment || "",
      ok: decision.action === "allow",
      summary: `${decision.action} ${command}`,
    });
    await audit(flags, {
      event: "gate",
      source: "cli",
      tool: "gate",
      requestKind: "command",
      requestHash: hashRequest(command),
      ...decisionFields(decision),
      verifier: { called: false },
      finalVerdict: decision.action,
      operator: "not-asked",
    });
    process.exitCode = decision.action === "allow" ? 0 : 1;
    return;
  }

  if (cmd === "propose") {
    // The clock is the real one, as for gate. The one yes or no is asked only at a terminal, and no flag answers it.
    const args = proposeArgs(flags);
    const confirm = terminalConfirm({ input: process.stdin, output: process.stdout, prompt: args.json ? process.stderr : process.stdout });
    // The judge file is config/verifier.json under the harness root (the folder that holds src/), or under --root,
    // the same file the launcher reads. It is not derived from --config.
    const harnessRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
    const result = await runProposal(args, {
      now: new Date(),
      judgeRoot: args.root ? path.resolve(args.root) : harnessRoot,
      env: process.env,
      confirm: confirm ?? undefined,
      memoryDir: memoryDir(flags),
      out: (chunk) => process.stdout.write(chunk),
      err: (chunk) => process.stderr.write(chunk),
    });
    // The audit line uses the real clock, and so does this row. --now does not move either.
    const actionFlags = { ...flags };
    delete actionFlags.now;
    // A verified proposal names its read-only post-sync check. The row keeps the command as a
    // reference only: nothing runs it here, so it is no observed evidence until diagnose does.
    await remember(actionFlags, {
      kind: "propose",
      environment: args.cluster,
      ok: result.exitCode === 0,
      summary: `propose ${result.word}`,
      ref: result.decision?.id,
      outcome: result.created?.operator === "approved" ? "approved" : (result.decision?.verified ? "proposed" : "blocked"),
      post_check_ref: result.decision?.verified ? result.decision?.postCheck?.command : undefined,
    });
    process.exitCode = result.exitCode;
    return;
  }

  if (cmd === "options") {
    await runOptions(flags, positionals);
    return;
  }

  if (cmd === "replay") {
    // Offline: recorded reads, an in-process verifier unless --verifier-url names a loopback one,
    // and a temporary folder for every file. It writes no action row and no audit line here.
    const result = await runReplay(replayArgs(flags, positionals), { env: process.env, root: process.cwd() });
    process.exitCode = result.exitCode;
    return;
  }

  if (cmd === "memory") {
    const sub = positionals[0] || "show";
    if (sub === "recall") {
      await runMemoryRecall(flags, positionals);
      return;
    }
    if (sub === "reindex") {
      await runMemoryReindex(flags);
      return;
    }
    if (sub === "dream") {
      await runMemoryDream(flags, positionals);
      return;
    }
    const dir = memoryDir(flags);
    const when = flags.now ? new Date(flags.now) : new Date();
    const limit = Number(flags.limit || 20);
    if (!Number.isFinite(limit) || limit < 1) throw new Error("memory --limit must be at least 1.");
    if (sub === "brief") {
      const allEnvs = Boolean(flags["all-envs"]);
      const env = flags.env === undefined || flags.env === true ? "" : String(flags.env).trim();
      if (!allEnvs && !env) throw new Error("memory brief needs --env <env>, or --all-envs.");
      let maxTokens = 800;
      if (flags["max-tokens"] !== undefined) {
        const raw = flags["max-tokens"];
        if (raw === true || !/^\d+$/.test(String(raw))) throw new Error("--max-tokens is a whole number from 100 to 4000.");
        maxTokens = Number(raw);
        if (maxTokens < 100 || maxTokens > 4000) throw new Error("--max-tokens is a whole number from 100 to 4000.");
      }
      const text = await buildMemoryBrief(dir, {
        env,
        allEnvs,
        maxTokens,
        now: when,
        unframed: Boolean(flags.unframed),
        json: Boolean(flags.json),
      });
      process.stdout.write(`${text}\n`);
      return;
    }
    if (sub === "show" || sub === "actions") {
      process.stdout.write(`${await showMemory(dir, limit)}\n`);
      return;
    }
    if (sub === "decisions") {
      const status = flags.status === undefined ? "active" : flagText(flags, "status");
      if (status !== "active" && status !== "overdue" && status !== "all") {
        throw new Error("--status is active, overdue, or all.");
      }
      const query = { status, now: when };
      if (flags.env !== undefined) query.env = flagText(flags, "env");
      let rows = await readDecisions(dir, query);
      const resource = flags.resource === undefined ? "" : flagText(flags, "resource");
      if (resource) rows = rows.filter((row) => !row.scope?.resource || row.scope.resource === resource);
      process.stdout.write(flags.json ? `${JSON.stringify(rows, null, 2)}\n` : `${formatDecisionList(rows)}\n`);
      return;
    }
    if (sub === "incidents") {
      requireBare(flags, "json");
      requireBare(flags, "unframed");
      let environment;
      if (flags.env !== undefined) {
        environment = flagText(flags, "env");
        if (acceptId(environment, ENV_NAME) !== environment) throw new Error("Environment was rejected.");
      }
      const findingKeys = flagList(flags, "finding-key");
      const resources = flagList(flags, "resource");
      if ((findingKeys.length || resources.length) && environment === undefined) {
        throw new Error("memory incidents needs --env when --finding-key or --resource is set.");
      }
      const listed = await listIncidentQuery(dir, { environment, findingKeys, resources });
      if (flags.json === true) {
        process.stdout.write(`${JSON.stringify(listed.rows, null, 2)}\n`);
        return;
      }
      const text = formatIncidentList(listed.rows, { scored: listed.scored });
      const body = flags.unframed === true ? text : frameUntrustedMemory(text, { label: "incident episodes" });
      process.stdout.write(body.endsWith("\n") ? body : `${body}\n`);
      return;
    }
    if (sub === "incident") {
      requireBare(flags, "json");
      requireBare(flags, "from-timeline");
      if (positionals[1] !== "record") throw new Error("memory incident record needs --id, --env, and --root-cause.");
      if (flags.id === undefined || flags.env === undefined || flags["root-cause"] === undefined) {
        throw new Error("memory incident record needs --id, --env, and --root-cause.");
      }
      const episode = await recordIncident(dir, {
        id: flagText(flags, "id"),
        at: flags.now === undefined ? undefined : flagText(flags, "now"),
        environment: flagText(flags, "env"),
        cluster: flags.cluster === undefined ? "" : flagText(flags, "cluster"),
        started_at: flags["started-at"] === undefined ? "" : flagText(flags, "started-at"),
        resolved_at: flags["resolved-at"] === undefined ? "" : flagText(flags, "resolved-at"),
        finding_keys: flagList(flags, "finding-key"),
        resources: flagList(flags, "resource"),
        symptoms: flagList(flags, "symptom"),
        ruled_out: flagList(flags, "ruled-out"),
        decision_ids: flagList(flags, "decision-id"),
        gitops_refs: flagList(flags, "gitops-ref"),
        verified_checks: flagList(flags, "verified-check"),
        correlation_ids: explicitFlagValues("correlation-id"),
        root_cause: flagText(flags, "root-cause"),
      }, { fromTimeline: flags["from-timeline"] === true });
      await traceCli({ ...flags, "incident-id": episode.id }, {
        kind: "incident-recorded",
        environment: episode.environment,
        summary: `incident ${episode.id} recorded`,
        ruled_out: episode.ruled_out ?? [],
        verified_checks: episode.verified_checks ?? [],
        outcome: "recorded",
      }, when);
      if (flags.json === true) process.stdout.write(`${JSON.stringify(episode, null, 2)}\n`);
      else process.stdout.write(`${episode.id} ${episode.at} ${episode.environment}: ${episode.root_cause}\n`);
      return;
    }
    if (sub === "action") {
      if (!flags.summary) throw new Error("memory action needs --summary.");
      const entry = await appendAction(dir, {
        kind: flags.kind || "note",
        source: "agent",
        environment: flags.environment || "",
        summary: flags.summary,
        ref: flags.ref || "",
        ...joinInput(flags),
      }, when);
      process.stdout.write(`${entry.at} ${entry.kind}: ${entry.summary}\n`);
      return;
    }
    if (sub === "decision") {
      const entry = await appendDecision(dir, {
        topic: flags.topic,
        title: flags.title,
        decision: flags.decision,
        because: flags.because,
        environment: flags.environment || "",
        status: flagText(flags, "status"),
        supersedes: flagText(flags, "supersedes"),
        cluster: flagText(flags, "cluster"),
        namespace: flagText(flags, "namespace"),
        resource: flagText(flags, "resource"),
        revisit_by: flagText(flags, "revisit-by"),
        alternatives_rejected: flagList(flags, "alternative"),
        rollback_trigger: flagText(flags, "rollback"),
        links: flagList(flags, "link"),
      }, when);
      process.stdout.write(`${entry.id} ${entry.at} ${entry.topic}: ${entry.title}\n`);
      return;
    }
    if (sub === "supersede") {
      const id = positionals[1];
      if (!id) throw new Error("memory supersede needs the id it replaces.");
      const entry = await supersedeDecision(dir, id, {
        topic: flagText(flags, "topic"),
        title: flagText(flags, "title"),
        decision: flags.decision,
        because: flags.because,
        environment: flagText(flags, "environment"),
        status: flagText(flags, "status"),
        cluster: flagText(flags, "cluster"),
        namespace: flagText(flags, "namespace"),
        resource: flagText(flags, "resource"),
        revisit_by: flagText(flags, "revisit-by"),
        alternatives_rejected: flagList(flags, "alternative"),
        rollback_trigger: flagText(flags, "rollback"),
        links: flagList(flags, "link"),
      }, when);
      process.stdout.write(`${entry.id} supersedes ${id}: ${entry.title}\n`);
      return;
    }
    if (sub === "agent") {
      if (!flags.add) {
        const text = await showMemory(dir, limit);
        process.stdout.write(`${text}\n`);
        return;
      }
      const until = noteUntil(flags, when);
      await addAgentNote(dir, flags.add, when, { environment: flags.environment === true ? "" : flags.environment, until });
      process.stdout.write(`agent: written${until ? `, until ${until}` : ""}\n`);
      return;
    }
    if (sub === "notes") {
      await runNotes(dir, positionals, flags, when);
      return;
    }
    if (sub === "flag") {
      const entry = await appendFlag(dir, {
        kind: flags.kind,
        title: flags.title,
        detail: flags.detail,
        environment: flags.environment || "",
      }, when);
      process.stdout.write(`${entry.id} ${entry.kind}: ${entry.title}\n`);
      return;
    }
    if (sub === "curate") {
      const created = await curateFlags(dir, {
        now: when,
        noLlm: Boolean(flags["no-llm"]),
        llm: flags["no-llm"] ? undefined : await llmOptions(flags),
        ...memoryVerifierOptions(),
      });
      if (created.length === 0) {
        process.stderr.write("memory: no open flags\n");
        return;
      }
      for (const item of created) process.stdout.write(`${item.id} → ${item.target}\n`);
      return;
    }
    if (sub === "accept") {
      const id = positionals[1];
      if (!id) throw new Error("memory accept needs a proposal id.");
      // A dream item is accepted the way `memory dream apply` applies it. Any other id is a proposal.
      if (/^drm_/.test(id)) {
        await applyDream(flags, dir, id, when);
        return;
      }
      const result = await acceptProposal(dir, id, {
        now: when,
        repoRoot: path.resolve("."),
        force: Boolean(flags.force),
        auditDir: resolveAuditDir({ flag: flags.audit, env: process.env, outbox: flagPath(flags, "outbox", "outbox") }),
        ...joinInput(flags),
        ...memoryVerifierOptions(),
      });
      process.stdout.write(`accepted ${result.target}\n`);
      return;
    }
    if (sub === "lint") {
      const result = await lintMemory(dir, {
        repoRoot: path.resolve("."),
        ...memoryVerifierOptions(),
      });
      if (flags.json) {
        process.stdout.write(`${JSON.stringify(result)}\n`);
      } else if (result.items.length === 0) {
        process.stdout.write("memory lint: nothing to check\n");
      } else {
        for (const item of result.items) {
          const state = item.unreachable ? "unreachable" : item.informational ? "info" : item.verdict === "pass" ? "pass" : "fail";
          const extra = item.reasons.length ? ` ${item.reasons.join(" ")}` : "";
          process.stdout.write(`${state} ${item.kind} ${item.name}${extra}\n`);
        }
      }
      if (result.exitCode) process.exitCode = result.exitCode;
      return;
    }
    if (sub === "dismiss") {
      const id = positionals[1];
      if (!id) throw new Error("memory dismiss needs a flag or proposal id.");
      const result = await dismissFlag(dir, id, { now: when });
      process.stdout.write(`dismissed ${result.id}\n`);
      return;
    }
    throw new Error(`Unknown memory command "${sub}". Try memory, memory brief, memory decisions, memory decision, memory incident record, memory incidents, memory supersede, memory flag, memory curate, memory accept, memory lint, memory recall, memory reindex, memory dream, or memory dismiss.`);
  }

  if (cmd === "dashboard") {
    const host = "127.0.0.1";
    // An omitted port stays 4173. 0 asks the OS for a free port.
    const port = flags.port === undefined || flags.port === "" ? 4173 : Number(flags.port);
    const server = await listenDashboard({
      host,
      port,
      paths: {
        configPath: flagPath(flags, "config", "config/clusters.json"),
        schedulesPath: flagPath(flags, "schedules", "config/schedules.json"),
        statePath: flagPath(flags, "state", ".state/schedules.json"),
        memoryPath: memoryDir(flags),
        outboxPath: flagPath(flags, "outbox", "outbox"),
        lockPath: lockFile(flags),
        llmConfigPath: flags["llm-config"] ? path.resolve(flags["llm-config"]) : undefined,
        llmStatePath: flags["llm-state"] ? path.resolve(flags["llm-state"]) : undefined,
      },
    });
    const address = server.address();
    process.stderr.write(`dashboard: http://${host}:${address.port}/\n`);
    return;
  }

  if (cmd === "clusters" || cmd === "environments") {
    const config = await loadClusterConfig(clusterFile(flags, "config/clusters.example.json"));
    for (const environment of listEnvironments(config)) {
      const kafka = environment.kafka || "-";
      process.stdout.write(`${environment.name}\t${environment.trust}\t${environment.kubeContext}\t${environment.namespace}\t${kafka}\n`);
    }
    return;
  }

  if (cmd === "connect") {
    if (!flags.cluster) throw new Error("connect needs --cluster.");
    const config = await loadClusterConfig(clusterFile(flags, "config/clusters.json"));
    const environment = resolveCluster(config, flags.cluster);
    const result = await withLoopLock(lockFile(flags), "connect", () => runConnect(environment), { environment: environment.name });
    process.stdout.write(result.stdout);
    if (result.stderr) process.stderr.write(result.stderr);
    await remember(flags, {
      kind: "connect",
      environment: environment.name,
      ok: result.ok,
      summary: result.ok ? "connect ok" : "connect failed",
      ref: "",
    });
    if (!result.ok) process.exitCode = 1;
    return;
  }

  if (cmd === "slack") {
    // Read by this command only, so it is refused here, before any file is read.
    maxRetriesFlag(flags);
    const interval = Number(flags.interval || 60);
    if (!Number.isFinite(interval) || interval < 15) {
      throw new Error("Slack poll interval must be at least 15 seconds.");
    }
    const configFile = clusterFile(flags, "config/clusters.json");
    const config = await loadClusterConfig(configFile);
    const stateFile = flagPath(flags, "state", ".state/slack.json");
    const outbox = flagPath(flags, "outbox", "outbox");
    // Where messages come from: config/slack.json beside the environments file
    // says. Without one, the Slack API is used when SLACK_TOKEN is set.
    const slackConfig = await loadSlackConfig(flagPath(flags, "slack-config", path.join(path.dirname(configFile), "slack.json")));
    if (slackConfig?.source === "off") {
      throw new Error('Slack is turned off: config/slack.json has "enabled": false. Remove that line to turn it on.');
    }
    const token = process.env.SLACK_TOKEN;
    if (slackConfig?.source !== "command" && !token) {
      throw new Error("Slack has no source: set SLACK_TOKEN, or create config/slack.json (see config/slack.example.json).");
    }
    // One source per poll: a command source keeps what it read, and --watch
    // must read again each time.
    const makeSource = () => (slackConfig?.source === "command" ? commandSource(slackConfig) : tokenSource(token));
    // A poll that fails (an expired token, Slack unreachable) is recorded, so the
    // dashboard can say so instead of showing an empty list. In --watch mode the
    // same failure is recorded once, not once a minute.
    let lastRecordedFailure = "";
    const once = async () => {
      let result;
      try {
        result = await pollSlack({
          token: token || "",
          source: makeSource(),
          config,
          state: await readState(stateFile),
          noLlm: Boolean(flags["no-llm"]),
          maxRetries: maxRetriesFlag(flags),
          llm: flags["no-llm"] ? undefined : await llmOptions(flags),
          now: flags.now ? new Date(flags.now) : new Date(),
          writeDraft: (draft) => writeSlackDraft(outbox, draft),
        });
      } catch (error) {
        const reason = String(error?.message || error).slice(0, 300);
        if (reason !== lastRecordedFailure) await remember(flags, { kind: "slack", ok: false, summary: reason });
        lastRecordedFailure = reason;
        throw error;
      }
      lastRecordedFailure = "";
      await writeState(stateFile, result.state);
      for (const draft of result.drafts) process.stderr.write(`slack: drafted ${draft.file}\n`);
      if (result.drafts.length === 0) {
        const count = Object.keys(result.state.cursors ?? {}).length;
        process.stderr.write(`slack: marked ${count} conversation(s), drafted 0\n`);
      }
      for (const draft of result.drafts) {
        await remember(flags, {
          kind: "slack",
          environment: draft.report?.cluster || "",
          ok: true,
          summary: `${draft.kind} ${draft.channel}`,
          ref: draft.file || "",
        });
      }
      if (result.drafts.length === 0) {
        const count = Object.keys(result.state.cursors ?? {}).length;
        await remember(flags, {
          kind: "slack",
          ok: !result.error,
          summary: result.error || `marked ${count}`,
        });
      } else if (result.error) {
        await remember(flags, { kind: "slack", ok: false, summary: result.error });
      }
      if (result.error) throw new Error(result.error);
    };
    if (flags.watch) {
      for (;;) {
        try {
          await once();
        } catch (error) {
          process.stderr.write(`${error.message}\n`);
        }
        await new Promise((resolve) => setTimeout(resolve, interval * 1000));
      }
    }
    await once();
    return;
  }

  if (cmd === "triage") {
    requireBareCite(flags);
    requireDiagnoseFile(flags);
    maxRetriesFlag(flags);
    const file = flags.file;
    if (!file) throw new Error("triage needs --file.");
    const incident = await loadJson(path.resolve(file));
    const targets = String(flags.deliver || incident.deliver || "local").split(",").filter(Boolean);
    refuseCiteOffMachine(flags, targets);
    await withLoopLock(lockFile(flags), "triage", () => runIncident(incident, flags, targets));
    return;
  }

  if (cmd === "health") {
    requireBareCite(flags);
    requireDiagnoseFile(flags);
    maxRetriesFlag(flags);
    if (!flags.cluster) throw new Error("health needs --cluster.");
    const targets = String(flags.deliver || "local").split(",").filter(Boolean);
    refuseCiteOffMachine(flags, targets);
    await withLoopLock(lockFile(flags), "health", () => runIncident({
      source: "schedule",
      cluster: flags.cluster,
      text: "Scheduled Strimzi health check.",
      playbook: "strimzi-health",
    }, { ...flags, "probe-registry": true, memoryKind: "health" }, targets), { environment: String(flags.cluster) });
    return;
  }

  if (cmd === "journal") {
    if (positionals[0] === "timeline") {
      if (positionals.length > 1) throw new Error("journal timeline takes flags only.");
      await runJournalTimeline(flags);
      return;
    }
    if (positionals.length) throw new Error("journal takes timeline, or no subcommand.");
    const today = warsawDay(flags.now ? new Date(flags.now) : new Date());
    const day = flags.day === undefined ? today : String(flags.day);
    if (!isDay(day)) throw new Error(`--day is YYYY-MM-DD, such as ${today}.`);
    // The model writes the summaries when config/journal.json says "llm": true, or --summaries asks for them
    // once; --no-llm always leaves it out.
    const config = await loadJournalConfig(journalConfigFile(flags));
    const useModel = !flags["no-llm"] && (flags.summaries === true || config?.llm === true);
    const results = await writeJournal(flags, day, { useModel, skipIfEmpty: false });
    for (const item of results) process.stdout.write(`${item.status.padEnd(9)} ${path.relative(process.cwd(), item.file) || item.file}\n`);
    return;
  }
  if (cmd === "briefs") {
    // The page keeps only the latest briefing of each kind. New ones are exported as they are written;
    // this exports the ones already there, once: a file is named by when its briefing was written.
    if ((positionals[0] || "export") !== "export") throw new Error("briefs takes one subcommand: export.");
    const outbox = flagPath(flags, "outbox", "outbox");
    const stateDir = path.dirname(flagPath(flags, "state", ".state/schedules.json"));
    const kept = [];
    const state = await readStateBrief(path.join(stateDir, "state-brief.json"));
    if (state) kept.push({ kind: "state", at: state.at, text: state.text, model: state.model });
    for (const [environment, digest] of Object.entries(await readDigests(memoryDir(flags)))) {
      kept.push({ kind: "environment", scope: environment, at: digest.at, text: digest.text, model: digest.model ?? "" });
    }
    if (kept.length === 0) process.stdout.write("(no briefings are kept)\n");
    for (const brief of kept) {
      const result = await exportBrief(outbox, brief);
      process.stdout.write(`${result.written ? "exported" : "already there"}  ${path.relative(process.cwd(), result.file) || result.file}\n`);
    }
    return;
  }
  if (cmd === "runbooks") {
    if (positionals.length > 0) {
      const mode = positionals[0];
      const runFlags = prepareRunbookFlags(flags, mode);
      for (const name of ["config", "webhooks", "reconcile", "lock", "outbox", "audit", "dir", "examples"]) {
        if (runFlags[name] === true) throw new Error(`--${name} needs a file.`);
      }
      const asPath = (value) => (value === true ? true : (typeof value === "string" ? path.resolve(value) : undefined));
      const code = await runRunbookExecutorCommand({
        positionals,
        flags: {
          ...runFlags,
          config: clusterFile(runFlags, mode === "execute" ? "config/clusters.json" : "config/clusters.example.json"),
          execution: asPath(runFlags.execution),
          dir: flagPath(runFlags, "dir", "runbooks"),
          examples: flagPath(runFlags, "examples", path.join(path.dirname(fileURLToPath(import.meta.url)), "..", "examples", "runbooks")),
          state: asPath(runFlags.state),
          approval: asPath(runFlags.approval),
          webhooks: typeof runFlags.webhooks === "string" ? path.resolve(runFlags.webhooks) : undefined,
          reconcile: typeof runFlags.reconcile === "string" ? path.resolve(runFlags.reconcile) : undefined,
          incident: typeof runFlags.incident === "string" ? path.resolve(runFlags.incident) : runFlags.incident,
          lock: typeof runFlags.lock === "string" ? path.resolve(runFlags.lock) : undefined,
          outbox: typeof runFlags.outbox === "string" ? path.resolve(runFlags.outbox) : undefined,
          audit: typeof runFlags.audit === "string" ? path.resolve(runFlags.audit) : undefined,
        },
        stdout: (text) => process.stdout.write(text),
        stderr: (text) => process.stderr.write(text),
        loadClusters: (file) => loadClusterConfig(file),
      });
      if (code) process.exitCode = code;
      return;
    }
    // The operator's own (runbooks/, not committed) come first and hide an example of the same name.
    const own = flagPath(flags, "dir", "runbooks");
    const examples = flagPath(flags, "examples", path.join(path.dirname(fileURLToPath(import.meta.url)), "..", "examples", "runbooks"));
    const all = await loadRunbooks([{ dir: own, source: "own" }, { dir: examples, source: "example" }]);
    if (flags.match !== undefined) {
      if (flags.match === true) throw new Error("--match needs the finding line.");
      const hits = matchRunbooks(all.filter((runbook) => runbook.problems.length === 0), flags.match);
      if (hits.length === 0) {
        process.stdout.write("No runbook matches. Do not make up a procedure: say so, and flag it with `memory flag --kind gap`.\n");
        process.exitCode = 1;
        return;
      }
      for (const runbook of hits) {
        process.stdout.write(`${runbook.file}  (${runbook.source})\n  ${runbook.title}\n  check:\n${runbook.check.map((command) => `    ${command}`).join("\n")}\n`);
      }
      return;
    }
    if (all.length === 0) process.stdout.write("(no runbooks)\n");
    for (const runbook of all) {
      process.stdout.write(`${runbook.name}  (${runbook.source})  ${runbook.shownAs || "?"}  /${runbook.appliesTo}/\n  ${runbook.title}\n${runbook.problems.map((problem) => `  PROBLEM: ${problem}\n`).join("")}`);
    }
    if (all.some((runbook) => runbook.problems.length > 0)) process.exitCode = 1;
    return;
  }
  if (cmd === "diagnose") {
    // The flags are checked before a file is read. A sandbox rehearsal clamps the trust in loadClusterConfig.
    const args = diagnoseArgs(flags, positionals);
    const config = await loadClusterConfig(clusterFile(flags, "config/clusters.json"));
    resolveCluster(config, args.cluster);
    const run = await runDiagnose({
      args,
      config,
      lockFile: lockFile(flags),
      // The operator's own (runbooks/, not committed) come first and hide an example of the same name.
      runbookFolders: [
        { dir: flagPath(flags, "dir", "runbooks"), source: "own" },
        { dir: flagPath(flags, "examples", path.join(path.dirname(fileURLToPath(import.meta.url)), "..", "examples", "runbooks")), source: "example" },
      ],
      // --audit, else KAFKA_SRE_AUDIT, else <outbox>/audit: the plan resolves it, and keeps it in a sandbox workdir.
      auditDir: typeof flags.audit === "string" ? flags.audit : undefined,
      outboxDir: flagPath(flags, "outbox", "outbox"),
      env: process.env,
      correlationId: flags["correlation-id"],
      remember: (fields) => remember(flags, fields),
    });
    // Only a run that executed a plan adds an eval row. A dry run, or a run
    // with no plan, ran nothing and writes nothing.
    if (run.result) await recordEval(flags, diagnoseEvalEntry(run.summary));
    process.exitCode = run.exitCode;
    return;
  }
  if (cmd === "loops") {
    // Read-only: the files and the stamps, never a cluster. Exits 1 when any loop would not run.
    const schedules = await loadJson(flagPath(flags, "schedules", "config/schedules.json"));
    const config = await loadClusterConfig(clusterFile(flags, "config/clusters.json"));
    const stateFile = flagPath(flags, "state", ".state/schedules.json");
    const loops = describeLoops({
      schedules: schedules.schedules ?? [],
      environments: listEnvironments(config),
      state: await readState(stateFile),
      loopState: await readLoopState(flagPath(flags, "loop-state", path.join(path.dirname(stateFile), "loops.json"))),
      now: flags.now ? new Date(flags.now) : new Date(),
    });
    if (loops.length === 0) process.stdout.write("(no loops)\n");
    for (const loop of loops) {
      process.stdout.write([
        `${loop.id}  ${loop.cluster}  ${loop.clock}  check ${loop.check}${loop.llm ? "  model" : ""}`,
        loop.when ? `  runs when: ${loop.when}` : "",
        loop.alert ? `  alert: ${loop.alert}` : "",
        `  last ${loop.last || "never"}${loop.next ? `, next ${loop.next}` : ""}`,
        loop.problem ? `  PROBLEM: ${loop.problem}` : "",
      ].filter(Boolean).join("\n") + "\n");
    }
    if (loops.some((loop) => loop.problem)) process.exitCode = 1;
    return;
  }
  if (cmd === "tick") {
    maxRetriesFlag(flags);
    try {
      await withLoopLock(lockFile(flags), "tick", async () => {
        await runTick(flags);
        await runJournalStep(flags);
        await runDreamStep(flags);
      });
    } catch (error) {
      // A tick that finds another loop running has nothing to do. It is not a
      // failure, so cron stays quiet and the next tick tries again.
      if (!(error instanceof LoopBusyError)) throw error;
      process.stderr.write(`${error.message} Skipping this tick.\n`);
    }
    return;
  }

  if (cmd === "webhooks") {
    const code = await runWebhookCommand({
      positionals,
      flags,
      stdout: (text) => process.stdout.write(text),
      stderr: (text) => process.stderr.write(text),
      env: process.env,
      loadClusters: (file) => loadClusterConfig(file),
    });
    if (code) process.exitCode = code;
    return;
  }

  if (cmd === "chat-intake") {
    const code = await runChatIntakeCommand({
      positionals,
      flags,
      stdout: (text) => process.stdout.write(text),
      env: process.env,
      loadClusters: (file) => loadClusterConfig(file),
    });
    if (code) process.exitCode = code;
    return;
  }

  throw new Error(`Unknown command "${cmd}". Try kafka-sre help.`);
}

main().catch((error) => {
  process.stderr.write(`${error.message}\n`);
  process.exitCode = 1;
});
