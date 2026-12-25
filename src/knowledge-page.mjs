import { lstat, readdir, readFile } from "node:fs/promises";
import path from "node:path";
import { warsawClock } from "./time.mjs";
import { JOURNAL_BRIEF_NAME } from "./briefs.mjs";
import { loadRunbooks } from "./runbooks.mjs";
import { listOpenFlags, listPendingProposals, NOTE_STATES, PROTECTED_SKILLS, outboundNoteText, readDecisions, readDigests, readNotes, shownReason } from "./memory.mjs";
import { DREAM_STATUSES, readDreamInbox } from "./memory-dream.mjs";
import { listIncidents } from "./incidents-memory.mjs";
import { scrubText } from "./scrub.mjs";

// The Knowledge page: where notes, flags, proposals, skills, runbooks, the journal and the
// briefs are looked after. The main dashboard says what is happening now; this is for reading,
// deciding and putting things away, which is slower work and wants room.
//
// It only shows what the harness already keeps, and every change it makes goes through the same
// functions as the command line (`memory notes ...`, `memory dismiss`). It never accepts a
// proposal: that writes a skill file, so it shows the command and leaves it to the CLI.

const escapeHtml = (value) => String(value ?? "").replace(/[&<>"']/g, (char) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[char]);

const DAY = /^\d{4}-\d{2}-\d{2}$/;
const NOTES_SHOWN = 200;
const DAYS_SHOWN = 30;
const BRIEFS_SHOWN = 30;
const PROPOSAL_MAX = 20_000;
const DREAMS_SHOWN = 50;
const DECISIONS_SHOWN = 50;
const INCIDENTS_SHOWN = 30;
const PACKETS_SHOWN = 30;
const PACKETS_SCANNED = 500;
const FILE_MAX = 262_144;
const QUARTER = /^\d{4}-Q[1-4]$/;
const MONTH = /^\d{4}-\d{2}$/;
// The Markdown beside a failure packet, and beside an incident episode.
const FAILURE_FILE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,160}\.md$/;
const INCIDENT_FILE = /^inc_[A-Za-z0-9._-]{2,80}\.md$/;

// Free text from a store, as the page may show it: a string, scrubbed, of a bounded length.
const clean = (value, max = 500) => scrubText(typeof value === "string" || typeof value === "number" ? String(value) : "").slice(0, max);
const cleanList = (value, count = 16, max = 200) => (Array.isArray(value) ? value : []).filter((item) => typeof item === "string").slice(0, count).map((item) => clean(item, max));

// A regular file, not a link, of a size the page will read. Null when it is anything else.
async function regularFile(file) {
  try {
    const info = await lstat(file);
    return info.isFile() && !info.isSymbolicLink() && info.size <= FILE_MAX ? info : null;
  } catch {
    return null;
  }
}

async function names(dir) {
  try {
    return await readdir(dir, { withFileTypes: true });
  } catch (error) {
    if (error?.code === "ENOENT") return [];
    throw error;
  }
}

// The name and first line of description from a skill's front matter.
function frontMatter(text) {
  const block = /^---\n([\s\S]*?)\n---/.exec(text)?.[1] ?? "";
  return { name: /^name:\s*(.+)$/m.exec(block)?.[1]?.trim() ?? "", description: /^description:\s*(.+)$/m.exec(block)?.[1]?.trim() ?? "" };
}

async function skillsIn(dir) {
  const skills = [];
  for (const entry of await names(dir)) {
    if (!entry.isDirectory() && !entry.isSymbolicLink()) continue;
    try {
      const info = frontMatter(await readFile(path.join(dir, entry.name, "SKILL.md"), "utf8"));
      skills.push({ name: info.name || entry.name, description: info.description, protected: PROTECTED_SKILLS.has(info.name || entry.name) });
    } catch {
      // Not a skill folder.
    }
  }
  return skills.sort((left, right) => left.name.localeCompare(right.name));
}

// Why the verifier held a dream candidate back, in one line.
function quarantineReason(verifier) {
  if (!verifier || typeof verifier !== "object") return "the verifier did not pass it";
  const parts = [`verifier: ${clean(verifier.verdict, 40) || "no verdict"}`];
  const codes = cleanList(verifier.codes, 8, 120);
  const rules = cleanList(verifier.rules, 8, 120);
  if (codes.length) parts.push(`codes ${codes.join(", ")}`);
  if (rules.length) parts.push(`rules ${rules.join(", ")}`);
  if (clean(verifier.failureMode, 80)) parts.push(`failure mode ${clean(verifier.failureMode, 80)}`);
  return parts.join("; ");
}

// The dream inbox: how many items are in each status (all environments, like the note counts),
// what still waits for a person, and the quarters of the cold archive.
async function collectDreams(memoryPath, environment) {
  const all = await readDreamInbox(memoryPath);
  const dreamCounts = Object.fromEntries(DREAM_STATUSES.map((name) => [name, all.filter((item) => item.status === name).length]));
  const waiting = all
    .filter((item) => item.status === "pending" || item.status === "quarantined")
    .filter((item) => !environment || !item.environment || item.environment === environment)
    .sort((left, right) => String(right.at).localeCompare(String(left.at)));
  const dreamInbox = waiting.slice(0, DREAMS_SHOWN).map((item) => ({
    id: item.id,
    at: clean(item.at, 40),
    environment: clean(item.environment, 80),
    kind: item.kind,
    status: item.status,
    summary: clean(item.summary, 600),
    reason: item.status === "quarantined" ? quarantineReason(item.verifier) : "",
    // An episode needs a cause a person confirms; a dream never supplies one that counts.
    needsRootCause: item.kind === "incident-episode" && !(item.payload && typeof item.payload.root_cause === "string" && item.payload.root_cause),
    // A rejected alternative that names no decision in force becomes a new decision, which a person words.
    needsDecision: item.kind === "decision-alternatives" && !(item.payload && typeof item.payload.decision_id === "string" && item.payload.decision_id),
  }));
  const coldArchive = [];
  const root = path.join(memoryPath, "archive");
  for (const entry of (await names(root)).filter((item) => item.isDirectory() && QUARTER.test(item.name)).sort((left, right) => right.name.localeCompare(left.name))) {
    coldArchive.push({ quarter: entry.name, files: (await names(path.join(root, entry.name))).filter((file) => file.isFile()).length });
  }
  return { dreamCounts, dreamInbox, dreamHidden: Math.max(0, waiting.length - DREAMS_SHOWN), coldArchive };
}

// The option-eval calibration the last dream of each environment kept beside its digest in
// memory/digests.json. The file can be edited by hand, so only whole numbers under the fixed
// names are taken from it, for the three backends in their fixed order and the total.
const CALIBRATION_ROWS = Object.freeze(["deterministic", "local-logprobs", "jev", "total"]);
const CALIBRATION_ENV = /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/;

function calibrationRow(name, bucket) {
  const from = (value) => (value && typeof value === "object" && !Array.isArray(value) ? value : {});
  const count = (value) => (Number.isInteger(value) && value >= 0 ? value : 0);
  const input = from(bucket);
  const outcomes = from(input.outcomes);
  const clamps = from(input.clamps);
  const rate = outcomes.overconfidentRate;
  return {
    backend: name,
    evaluations: count(input.evaluations), totalOptions: count(input.totalOptions), selectable: count(input.selectable), blocked: count(input.blocked),
    matched: count(outcomes.matched), unknown: count(outcomes.unknown), ruledOut: count(outcomes.ruledOut), resolved: count(outcomes.resolved),
    highSolvesMatched: count(outcomes.highSolvesMatched), overconfident: count(outcomes.overconfident),
    overconfidentRate: typeof rate === "number" && rate >= 0 && rate <= 1 ? rate : null,
    decFence: count(clamps.decFence), incFence: count(clamps.incFence), subsequentGateRefusals: count(clamps.subsequentGateRefusals),
  };
}

async function collectOptionCalibration(memoryPath, environment) {
  const digests = await readDigests(memoryPath);
  const optionCalibration = [];
  for (const name of Object.keys(digests).sort()) {
    if (!CALIBRATION_ENV.test(name) || (environment && name !== environment)) continue;
    const kept = digests[name]?.optionCalibration;
    if (!kept || typeof kept !== "object" || Array.isArray(kept)) continue;
    const rows = CALIBRATION_ROWS.map((row) => calibrationRow(row, row === "total" ? kept.totals : kept.backends?.[row]));
    if (rows.at(-1).evaluations === 0) continue;
    optionCalibration.push({ environment: clean(name, 80), at: clean(digests[name]?.at, 40), rows });
  }
  return { optionCalibration };
}

// Decisions in force: active and temporary ones, with the temporary ones past their day marked.
// readDecisions keeps the ones naming no environment when `env` is given.
async function collectDecisions(memoryPath, environment, now) {
  const rows = await readDecisions(memoryPath, { status: "all", now, ...(environment ? { env: environment } : {}) });
  const inForce = rows.filter((row) => row.status === "active" || row.status === "temporary").sort((left, right) => String(right.at).localeCompare(String(left.at)));
  return {
    decisions: inForce.slice(0, DECISIONS_SHOWN).map((row) => ({
      id: clean(row.id, 80), at: clean(row.at, 40), topic: clean(row.topic, 80), environment: clean(row.environment, 80),
      status: row.status, overdue: row.overdue === true, revisitBy: clean(row.revisit_by, 20),
      title: clean(row.title, 300), decision: clean(row.decision, 2000), because: clean(row.because, 2000),
    })),
    decisionsHidden: Math.max(0, inForce.length - DECISIONS_SHOWN),
    decisionsClosed: rows.length - inForce.length,
  };
}

// Confirmed incident episodes. Each has its Markdown beside its JSON, in the folder of its month.
async function collectIncidents(memoryPath, environment) {
  const rows = (await listIncidents(memoryPath, { environment: environment || undefined })).sort((left, right) => String(right.at).localeCompare(String(left.at)));
  const incidents = [];
  for (const row of rows.slice(0, INCIDENTS_SHOWN)) {
    const name = `${row.id}.md`;
    const month = String(row.at).slice(0, 7);
    const shown = INCIDENT_FILE.test(name) && !name.includes("..") && scrubText(name) === name && MONTH.test(month) && (await regularFile(path.join(memoryPath, "incidents", month, name)));
    incidents.push({
      id: clean(row.id, 80), at: clean(row.at, 40), environment: clean(row.environment, 80), cluster: clean(row.cluster, 120),
      rootCause: clean(row.root_cause, 2000), findingKeys: cleanList(row.finding_keys), resources: cleanList(row.resources),
      markdownFile: shown ? name : "",
    });
  }
  return { incidents, incidentsHidden: Math.max(0, rows.length - INCIDENTS_SHOWN) };
}

// Contract-violation packets in outbox/failures/, newest first by when the file was written:
// a packet carries no time of its own. A link, a big file or one that is not JSON is passed over.
async function collectFailurePackets(outboxPath, environment) {
  if (!outboxPath) return { failurePackets: [], failuresHidden: 0 };
  const dir = path.join(outboxPath, "failures");
  const files = [];
  for (const entry of await names(dir)) {
    if (!entry.isFile() || !entry.name.endsWith(".json") || entry.name.startsWith(".")) continue;
    const info = await regularFile(path.join(dir, entry.name));
    if (info) files.push({ name: entry.name, mtime: info.mtimeMs });
  }
  files.sort((left, right) => right.mtime - left.mtime || right.name.localeCompare(left.name));
  const failurePackets = [];
  let matched = 0;
  for (const file of files.slice(0, PACKETS_SCANNED)) {
    let packet;
    try {
      packet = JSON.parse(await readFile(path.join(dir, file.name), "utf8"));
    } catch {
      continue;
    }
    if (!packet || typeof packet !== "object" || Array.isArray(packet)) continue;
    const packetEnvironment = typeof packet.environment === "string" ? packet.environment : "";
    if (environment && packetEnvironment && packetEnvironment !== environment) continue;
    matched += 1;
    if (failurePackets.length >= PACKETS_SHOWN) continue;
    const base = file.name.slice(0, -".json".length);
    const markdown = `${base}.md`;
    const shown = FAILURE_FILE.test(markdown) && !markdown.includes("..") && scrubText(markdown) === markdown && (await regularFile(path.join(dir, markdown)));
    failurePackets.push({
      id: clean(base, 200), at: new Date(file.mtime).toISOString(), class: clean(packet.class, 60), collector: clean(packet.collector, 120),
      check: clean(packet.check, 80), environment: clean(packetEnvironment, 80), hint: clean(packet.hint, 300), message: clean(packet.message, 500),
      status: Number.isInteger(packet.status) ? packet.status : null,
      markdownFile: shown ? markdown : "",
    });
  }
  return { failurePackets, failuresHidden: Math.max(0, matched - failurePackets.length) };
}

// Everything the page shows. `query` is what the filter form sent: { state, environment }.
export async function collectKnowledge({ memoryPath, outboxPath, skillsDirs = [], runbookDirs = [], environments = [], query = {}, now = new Date() }) {
  const state = query.state === "all" || NOTE_STATES.includes(query.state) ? query.state : "open";
  const environment = environments.includes(query.environment) ? query.environment : "";
  const allNotes = await readNotes(memoryPath, now);
  const counts = Object.fromEntries(NOTE_STATES.map((name) => [name, allNotes.filter((note) => note.state === name).length]));
  const shown = allNotes
    .filter((note) => state === "all" || note.state === state)
    .filter((note) => !environment || !note.environment || note.environment === environment)
    .sort((left, right) => String(right.at).localeCompare(String(left.at)));

  const proposals = [];
  for (const item of await listPendingProposals(memoryPath)) {
    let text = "";
    try {
      text = (await readFile(path.join(memoryPath, "proposals", item.file), "utf8")).slice(0, PROPOSAL_MAX);
    } catch {
      // Gone since it was listed.
    }
    proposals.push({ ...item, text });
  }

  let skills = [];
  for (const dir of skillsDirs) {
    skills = await skillsIn(dir);
    if (skills.length) break;
  }
  const runbooks = await loadRunbooks(runbookDirs.map((entry) => ({ dir: entry.dir, source: entry.source })));

  const journal = [];
  if (outboxPath) {
    const root = path.join(outboxPath, "journal");
    const days = (await names(root)).filter((entry) => entry.isDirectory() && DAY.test(entry.name)).map((entry) => entry.name).sort().reverse().slice(0, DAYS_SHOWN);
    for (const day of days) {
      const inside = await names(path.join(root, day));
      const hasAll = inside.some((entry) => entry.isFile() && entry.name === "brief.md");
      const envs = [];
      for (const entry of inside.filter((item) => item.isDirectory()).sort((left, right) => left.name.localeCompare(right.name))) {
        if ((await names(path.join(root, day, entry.name))).some((file) => file.name === "brief.md")) envs.push(entry.name);
      }
      // The briefings the dashboard wrote by itself that day, oldest first.
      const briefs = (await names(path.join(root, day, "briefs"))).filter((entry) => entry.isFile() && JOURNAL_BRIEF_NAME.test(entry.name)).map((entry) => entry.name).sort();
      journal.push({ day, hasAll, environments: envs, briefs });
    }
  }
  const briefs = outboxPath
    ? (await names(path.join(outboxPath, "briefs"))).filter((entry) => entry.isFile() && entry.name.endsWith(".md")).map((entry) => entry.name).sort().reverse().slice(0, BRIEFS_SHOWN)
    : [];

  return {
    environments, query: { state, environment }, counts, notes: shown.slice(0, NOTES_SHOWN).map((note) => ({ ...note, text: outboundNoteText(note) })), notesHidden: Math.max(0, shown.length - NOTES_SHOWN),
    flags: (await listOpenFlags(memoryPath)).sort((left, right) => String(right.at).localeCompare(String(left.at))),
    proposals, skills, runbooks, journal, briefs,
    ...(await collectDreams(memoryPath, environment)),
    ...(await collectOptionCalibration(memoryPath, environment)),
    ...(await collectDecisions(memoryPath, environment, now)),
    ...(await collectIncidents(memoryPath, environment)),
    ...(await collectFailurePackets(outboxPath, environment)),
  };
}

// A file named by one strict shape, read only when it is a regular file of a bounded size that
// is still inside its folder. What comes back is scrubbed: these files hold text from a cluster.
async function readPlainFile(root, name, fail) {
  const file = path.resolve(root, name);
  if (!file.startsWith(`${path.resolve(root)}${path.sep}`)) throw fail(400, "That is not inside the folder it belongs to.");
  let info;
  try {
    info = await lstat(file);
  } catch (error) {
    if (error?.code === "ENOENT" || error?.code === "ENOTDIR") return null;
    throw error;
  }
  if (info.isSymbolicLink() || !info.isFile()) throw fail(400, "That is not a regular file.");
  if (info.size > FILE_MAX) throw fail(400, "That file is too large to show.");
  return scrubText(await readFile(file, "utf8"));
}

// A journal or brief file the page may show: a strict list of shapes, then a check that the
// resolved path is still inside the folder it belongs to.
const JOURNAL_FILE = /^(\d{4}-\d{2}-\d{2})(?:\/([A-Za-z0-9][A-Za-z0-9._-]*))?\/brief\.md$/;
const JOURNAL_BRIEFING = /^(\d{4}-\d{2}-\d{2})\/briefs\/([0-9T-]+Z-state\.md)$/;
const clockOfName = (name) => {
  const [, date, hh, mm, ss, ms] = JOURNAL_BRIEF_NAME.exec(name);
  return warsawClock(new Date(`${date}T${hh}:${mm}:${ss}.${ms}Z`));
};
const BRIEF_FILE = /^[A-Za-z0-9][A-Za-z0-9._-]*\.md$/;

export async function readKnowledgeFile({ outboxPath, memoryPath, kind, rel }) {
  const fail = (status, message) => Object.assign(new Error(message), { status });
  const text = String(rel ?? "");
  if (kind === "failures") {
    if (!outboxPath) throw fail(404, "There is no outbox.");
    if (!FAILURE_FILE.test(text) || text.includes("..")) throw fail(400, "That is not a failure packet file.");
    const markdown = await readPlainFile(path.join(outboxPath, "failures"), text, fail);
    if (markdown === null) throw fail(404, "No such file.");
    return { title: `Failure packet ${text.replace(/\.md$/, "")}`, markdown };
  }
  if (kind === "incidents") {
    if (!memoryPath) throw fail(404, "Memory is not configured.");
    if (!INCIDENT_FILE.test(text) || text.includes("..")) throw fail(400, "That is not an incident file.");
    // An episode is kept in the folder of its month, so the name is looked for in each, newest first.
    const root = path.join(memoryPath, "incidents");
    const months = (await names(root)).filter((entry) => entry.isDirectory() && MONTH.test(entry.name)).map((entry) => entry.name).sort().reverse();
    for (const month of months) {
      const markdown = await readPlainFile(path.join(root, month), text, fail);
      if (markdown !== null) return { title: `Incident ${text.replace(/\.md$/, "")}`, markdown };
    }
    throw fail(404, "No such file.");
  }
  if (kind !== "journal" && kind !== "briefs") throw fail(400, "Only journal, briefing, failure packet and incident files can be shown.");
  if (!outboxPath) throw fail(404, "There is no outbox.");
  let root;
  let title;
  if (kind === "journal") {
    const briefing = JOURNAL_BRIEFING.exec(text);
    const match = briefing ? null : JOURNAL_FILE.exec(text);
    if (briefing && !JOURNAL_BRIEF_NAME.test(briefing[2])) throw fail(400, "That is not a journal file.");
    if (!briefing && (!match || match[2] === "..")) throw fail(400, "That is not a journal file.");
    root = path.join(outboxPath, "journal");
    title = briefing ? `Journal ${briefing[1]} · briefing at ${clockOfName(briefing[2])}` : `Journal ${match[1]}${match[2] ? ` · ${match[2]}` : " · all environments"}`;
  } else {
    if (!BRIEF_FILE.test(text) || text.includes("..")) throw fail(400, "That is not a briefing file.");
    root = path.join(outboxPath, "briefs");
    title = `Briefing ${text.replace(/\.md$/, "")}`;
  }
  const file = path.resolve(root, text);
  if (!file.startsWith(`${path.resolve(root)}${path.sep}`)) throw fail(400, "That is not inside the folder it belongs to.");
  try {
    return { title, markdown: await readFile(file, "utf8") };
  } catch (error) {
    if (error?.code === "ENOENT") throw fail(404, "No such file.");
    throw error;
  }
}

const stateBadge = { open: "badge-ok", expired: "badge-warn", archived: "badge-unknown", promoted: "badge-ok" };

function noteLife(note) {
  if (note.state === "open") return note.until ? `holds until ${note.until}` : "no end date";
  if (note.state === "expired") return `expired after ${note.until}`;
  if (note.state === "archived") {
    const reason = shownReason(note.reason, note) ?? scrubText(note.reason);
    return `archived${note.reason ? `: ${reason}` : ""}`;
  }
  return `promoted to ${note.to} (${note.ref})`;
}

function noteActions(note) {
  const button = (act, label, title) => `<button type="button" class="kb-btn" data-act="${act}" data-id="${escapeHtml(note.id)}" title="${escapeHtml(title)}">${label}</button>`;
  if (note.state === "open") {
    return [
      button("extend", "Extend", "Hold it until a later day"),
      button("promote", "Promote", "Turn it into a decision, or into a skill idea"),
      button("archive", "Archive", "Put it away: it stops going out, and stays on record"),
    ].join(" ");
  }
  if (note.state === "expired") return [button("restore", "Restore", "Open it again, with a new end date or none"), button("archive", "Archive", "Put it away for good")].join(" ");
  return button("restore", "Restore", "Open it again");
}

const KNOWLEDGE_SCRIPT = `
    const status = document.getElementById("kb-status");
    function say(text, bad) { status.textContent = text; status.className = "meta kb-status" + (bad ? " kb-bad" : ""); }
    async function send(route, body) {
      let response;
      try {
        response = await fetch(route, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body) });
      } catch (error) {
        say("Not sent: " + error.message, true);
        return false;
      }
      let result = {};
      try { result = await response.json(); } catch {}
      if (!response.ok || !result.ok) { say("Not done: " + (result.reason || "HTTP " + response.status), true); return false; }
      location.reload();
      return true;
    }
    const promote = document.getElementById("kb-promote");
    let promoting = "";
    document.addEventListener("click", async (event) => {
      const button = event.target.closest("button[data-act]");
      if (!button) return;
      const id = button.getAttribute("data-id");
      const act = button.getAttribute("data-act");
      if (act === "archive") {
        const reason = window.prompt("Why is it put away? You can leave this empty.");
        if (reason === null) return;
        await send("/api/note-archive", { id, reason });
      } else if (act === "restore") {
        const until = window.prompt("Hold it until which day? YYYY-MM-DD, or leave empty for no end date.");
        if (until === null) return;
        await send("/api/note-restore", { id, until: until.trim() });
      } else if (act === "extend") {
        const until = window.prompt("Hold it until which day? YYYY-MM-DD.");
        if (until === null || !until.trim()) return;
        await send("/api/note-restore", { id, until: until.trim() });
      } else if (act === "promote") {
        promoting = id;
        promote.querySelector("form").reset();
        syncTarget();
        promote.showModal();
      } else if (act === "dismiss") {
        if (!window.confirm("Dismiss this? It is closed without making a skill. A proposal is moved aside, not deleted.")) return;
        await send("/api/dismiss", { id });
      } else if (act === "dream-dismiss") {
        const reason = window.prompt("Why is this dream candidate dismissed? You can leave this empty.");
        if (reason === null) return;
        await send("/api/dream-dismiss", { id, reason });
      }
    });
    function syncTarget() {
      const form = promote.querySelector("form");
      const decision = form.elements.to.value === "decision";
      form.querySelectorAll("[data-for=decision]").forEach((item) => { item.hidden = !decision; });
    }
    promote.querySelector("form").elements.to.addEventListener("change", syncTarget);
    document.getElementById("kb-promote-cancel").addEventListener("click", () => promote.close());
    promote.querySelector("form").addEventListener("submit", async (event) => {
      event.preventDefault();
      const form = event.target;
      const body = { id: promoting, to: form.elements.to.value, title: form.elements.title.value.trim() };
      if (body.to === "decision") { body.topic = form.elements.topic.value; body.because = form.elements.because.value.trim(); }
      if (await send("/api/note-promote", body)) promote.close();
    });
    document.getElementById("kb-add").addEventListener("submit", async (event) => {
      event.preventDefault();
      const form = event.target;
      const text = form.elements.text.value.trim();
      if (!text) { say("Write something first.", true); return; }
      await send("/api/note", { environment: form.elements.environment.value, text, until: form.elements.until.value });
    });
`;

export function renderKnowledgePage(data, { style, now = new Date() }) {
  const envOptions = (selected, blank) => `<option value=""${selected === "" ? " selected" : ""}>${blank}</option>${data.environments.map((name) => `<option value="${escapeHtml(name)}"${selected === name ? " selected" : ""}>${escapeHtml(name)}</option>`).join("")}`;
  const today = now.toISOString().slice(0, 10);
  const noteRows = data.notes.length
    ? data.notes.map((note) => `<tr class="kb-note" data-state="${escapeHtml(note.state)}">
        <td><code>${escapeHtml(note.id)}</code><div class="dim">${escapeHtml(String(note.at).slice(0, 10))}</div></td>
        <td>${note.environment ? `<span class="badge badge-unknown">${escapeHtml(note.environment)}</span>` : '<span class="dim">all</span>'}</td>
        <td><span class="badge ${stateBadge[note.state]}">${escapeHtml(note.state)}</span><div class="dim">${escapeHtml(noteLife(note))}</div></td>
        <td class="kb-text">${escapeHtml(note.text)}</td>
        <td class="kb-actions">${noteActions(note)}</td>
      </tr>`).join("")
    : `<tr><td colspan="5" class="dim">No ${data.query.state === "all" ? "" : `${escapeHtml(data.query.state)} `}notes${data.query.environment ? ` for ${escapeHtml(data.query.environment)}` : ""}.</td></tr>`;

  const flagRows = data.flags.length
    ? data.flags.map((flag) => `<tr>
        <td><span class="badge badge-unknown">${escapeHtml(flag.kind)}</span></td>
        <td><strong>${escapeHtml(flag.title)}</strong>${flag.environment ? ` <span class="badge badge-unknown">${escapeHtml(flag.environment)}</span>` : ""}<div class="kb-text dim">${escapeHtml(flag.detail)}</div></td>
        <td><span class="dim">${escapeHtml(flag.status)}</span></td>
        <td><button type="button" class="kb-btn" data-act="dismiss" data-id="${escapeHtml(flag.id)}" title="Close it without making a skill">Dismiss</button></td>
      </tr>`).join("")
    : '<tr><td colspan="4" class="dim">No open flags. A flag is raised when the harness lacks a check or a procedure: <code>memory flag</code>.</td></tr>';

  const proposalBlocks = data.proposals.length
    ? data.proposals.map((proposal) => `<details class="kb-proposal">
        <summary><strong>${escapeHtml(proposal.title)}</strong> <span class="dim">${escapeHtml(proposal.target || "no target")}</span>${/^Status: DRAFT/m.test(proposal.text) ? ' <span class="badge badge-warn" title="Placeholder steps: it is refused until it has real ones.">draft</span>' : ""}</summary>
        <pre class="report">${escapeHtml(proposal.text)}</pre>
        <p>To accept it, once you have read it: <code>node src/cli.mjs memory accept ${escapeHtml(proposal.id)}</code>. The page never writes a skill.</p>
        <button type="button" class="kb-btn" data-act="dismiss" data-id="${escapeHtml(proposal.id)}">Dismiss</button>
      </details>`).join("")
    : '<p class="dim">No proposals waiting. <code>memory curate</code> turns open flags into proposals.</p>';

  const skillRows = data.skills.length
    ? data.skills.map((skill) => `<tr><td><strong>${escapeHtml(skill.name)}</strong>${skill.protected ? ' <span class="badge badge-ok" title="memory accept never overwrites it">protected</span>' : ""}</td><td class="kb-text dim">${escapeHtml(skill.description)}</td></tr>`).join("")
    : '<tr><td colspan="2" class="dim">No skills found.</td></tr>';

  const runbookRows = data.runbooks.length
    ? data.runbooks.map((runbook) => `<tr>
        <td><strong>${escapeHtml(runbook.name)}</strong><div class="dim">${escapeHtml(runbook.source === "own" ? "yours" : "example")} · ${escapeHtml(runbook.shownAs || "?")}</div></td>
        <td>${escapeHtml(runbook.title)}<div><code>${escapeHtml(runbook.appliesTo)}</code></div>${runbook.problems.map((problem) => `<div class="kb-bad">${escapeHtml(problem)}</div>`).join("")}</td>
      </tr>`).join("")
    : '<tr><td colspan="2" class="dim">No runbooks.</td></tr>';

  const link = (kind, rel, label) => `<a href="/knowledge/file?kind=${kind}&amp;path=${encodeURIComponent(rel)}">${escapeHtml(label)}</a>`;
  const journalRows = data.journal.length
    ? data.journal.map((day) => `<li><strong>${escapeHtml(day.day)}</strong> ${day.hasAll ? link("journal", `${day.day}/brief.md`, "all environments") : ""}${day.environments.map((name) => ` · ${link("journal", `${day.day}/${name}/brief.md`, name)}`).join("")}${day.briefs?.length ? ` · <span class="dim">automatic briefings:</span> ${day.briefs.map((name) => link("journal", `${day.day}/briefs/${name}`, clockOfName(name))).join(", ")}` : ""}</li>`).join("")
    : '<li class="dim">No journal yet. <code>node src/cli.mjs journal</code> writes today\'s.</li>';
  const briefRows = data.briefs.length
    ? data.briefs.map((name) => `<li>${link("briefs", name, name.replace(/\.md$/, ""))}</li>`).join("")
    : '<li class="dim">No briefings kept yet.</li>';

  // The stores below hold text that came from a cluster or a model, so each value is scrubbed
  // again here and then escaped, whatever the collector already did.
  const safe = (value) => escapeHtml(scrubText(String(value ?? "")));
  const forEnv = (name) => (name ? `<span class="badge badge-unknown">${safe(name)}</span>` : '<span class="dim">all</span>');
  const shownFor = data.query.environment ? ` for ${safe(data.query.environment)}` : "";
  const more = (count, command) => (count ? `<p class="meta">${Number(count)} more not shown. Use <code>node src/cli.mjs ${command}</code>.</p>` : "");

  const dreamCounts = data.dreamCounts ?? {};
  const dreamInbox = data.dreamInbox ?? [];
  const coldArchive = data.coldArchive ?? [];
  const dreamApply = (item) => {
    const extra = item.kind === "incident-episode" ? ' --root-cause "..."' : item.needsDecision ? ' --decision "..." --because "..."' : "";
    const hint = item.kind === "incident-episode"
      ? (item.needsRootCause ? " It needs <code>--root-cause</code>: a dream does not confirm a cause." : " <code>--root-cause</code> replaces the cause it carries.")
      : item.kind === "decision-supersede"
        ? ` Add <code>${escapeHtml('--decision "..." --because "..."')}</code> to record a new decision; without them it records that the decision stays in force.`
        : item.kind === "decision-alternatives"
          ? (item.needsDecision
            ? " No decision in force is linked to it, so it records a new one and needs <code>--decision</code> and <code>--because</code> from you."
            : " It appends a row that supersedes the decision it names and adds this option to its rejected alternatives. The decision and its reason stay as they are unless you give new ones.")
          : "";
    return `<div class="kb-apply">To apply it, once you have read it: <code>node src/cli.mjs memory dream apply ${safe(item.id)}${escapeHtml(extra)}</code>. The page never applies a dream candidate.${hint}</div>`;
  };
  const dreamRows = dreamInbox.length
    ? dreamInbox.map((item) => `<tr class="kb-dream" data-status="${safe(item.status)}">
        <td><code>${safe(item.id)}</code><div class="dim">${safe(String(item.at).slice(0, 10))}</div></td>
        <td><span class="badge badge-unknown">${safe(item.kind)}</span></td>
        <td>${forEnv(item.environment)}</td>
        <td>${item.status === "quarantined" ? '<span class="badge badge-warn" title="The verifier did not pass it, so it cannot be applied.">quarantined</span>' : '<span class="badge badge-ok">pending</span>'}</td>
        <td class="kb-text">${safe(item.summary)}${item.status === "quarantined"
          ? `<div class="kb-bad">${safe(item.reason)}</div><div class="dim">It cannot be applied. Dismiss it, and a later dream stages it again if the verifier passes it.</div>`
          : dreamApply(item)}</td>
        <td class="kb-actions"><button type="button" class="kb-btn" data-act="dream-dismiss" data-id="${safe(item.id)}" title="Close it. Nothing else is written.">Dismiss</button></td>
      </tr>`).join("")
    : `<tr><td colspan="6" class="dim">Nothing waits for review${shownFor}. <code>memory dream</code> stages candidates here.</td></tr>`;
  const archiveLine = coldArchive.length
    ? `Cold archive: ${coldArchive.map((entry) => `${safe(entry.quarter)} (${Number(entry.files)} file${Number(entry.files) === 1 ? "" : "s"})`).join(", ")}.`
    : "Cold archive: nothing archived yet.";

  // Counts a dream kept. Each one is coerced to a number here, whatever the file held.
  const optionCalibration = data.optionCalibration ?? [];
  const whole = (value) => (Number.isInteger(value) && value >= 0 ? value : 0);
  const rateOf = (row) => (typeof row.overconfidentRate === "number" && row.overconfidentRate >= 0 && row.overconfidentRate <= 1 ? `${Math.round(row.overconfidentRate * 100)}%` : "n/a");
  const calibrationRows = optionCalibration.length
    ? optionCalibration.map((entry) => (entry.rows ?? []).map((row) => `<tr class="kb-calibration"${row.backend === "total" ? ' data-total="1"' : ""}>
        <td>${forEnv(entry.environment)}<div class="dim">${safe(String(entry.at).slice(0, 10))}</div></td>
        <td>${row.backend === "total" ? "<strong>total</strong>" : `<code>${safe(row.backend)}</code>`}</td>
        <td>${whole(row.evaluations)}</td>
        <td>${whole(row.totalOptions)} <span class="dim">(${whole(row.selectable)} selectable, ${whole(row.blocked)} blocked)</span></td>
        <td>${whole(row.matched)} <span class="dim">(${whole(row.ruledOut)} ruled out, ${whole(row.resolved)} resolved)</span></td>
        <td>${whole(row.unknown)}</td>
        <td>${whole(row.overconfident)} of ${whole(row.highSolvesMatched)} <span class="dim">(${rateOf(row)})</span></td>
        <td>${whole(row.decFence)} · ${whole(row.incFence)} · ${whole(row.subsequentGateRefusals)}</td>
      </tr>`).join("")).join("")
    : `<tr><td colspan="8" class="dim">No option-eval calibration kept${shownFor}. <code>memory dream</code> writes it when scores were shown in its window.</td></tr>`;

  const decisions = data.decisions ?? [];
  const decisionRows = decisions.length
    ? decisions.map((row) => `<tr class="kb-decision">
        <td><code>${safe(row.id)}</code><div class="dim">${safe(String(row.at).slice(0, 10))}</div></td>
        <td>${safe(row.topic)}</td>
        <td>${forEnv(row.environment)}</td>
        <td>${row.overdue ? '<span class="badge badge-warn" title="A temporary decision past its revisit day.">overdue</span>' : `<span class="badge badge-ok">${safe(row.status)}</span>`}</td>
        <td>${row.revisitBy ? safe(row.revisitBy) : '<span class="dim">none</span>'}</td>
        <td class="kb-text"><strong>${safe(row.title)}</strong><div>${safe(row.decision)}</div>${row.because ? `<div class="dim">because ${safe(row.because)}</div>` : ""}</td>
      </tr>`).join("")
    : `<tr><td colspan="6" class="dim">No decisions in force${shownFor}. <code>memory decision</code> records one.</td></tr>`;

  const incidents = data.incidents ?? [];
  const chips = (label, items) => (items?.length ? `<div><span class="dim">${label}:</span> ${items.map((item) => `<code>${safe(item)}</code>`).join(" ")}</div>` : "");
  const incidentRows = incidents.length
    ? incidents.map((row) => `<tr class="kb-incident">
        <td>${row.markdownFile ? link("incidents", row.markdownFile, scrubText(String(row.id))) : `<code>${safe(row.id)}</code>`}<div class="dim">${safe(String(row.at).slice(0, 10))}</div></td>
        <td>${forEnv(row.environment)}</td>
        <td class="kb-text">${safe(row.rootCause)}</td>
        <td>${chips("finding keys", row.findingKeys)}${chips("resources", row.resources)}${row.findingKeys?.length || row.resources?.length ? "" : '<span class="dim">none recorded</span>'}</td>
      </tr>`).join("")
    : `<tr><td colspan="4" class="dim">No confirmed incidents${shownFor}. <code>memory incident record</code> writes one.</td></tr>`;

  const failurePackets = data.failurePackets ?? [];
  const packetRows = failurePackets.length
    ? failurePackets.map((row) => `<tr class="kb-packet">
        <td>${row.markdownFile ? link("failures", row.markdownFile, scrubText(String(row.id))) : `<code>${safe(row.id)}</code>`}<div class="dim">${safe(String(row.at).slice(0, 16).replace("T", " "))}</div></td>
        <td><span class="badge badge-warn">${safe(row.class || "unknown")}</span></td>
        <td>${safe(row.check)}<div class="dim">${safe(row.collector)}${row.status == null ? "" : ` · HTTP ${Number(row.status)}`}</div></td>
        <td>${forEnv(row.environment)}</td>
        <td class="kb-text">${safe(row.hint)}${row.message ? `<div class="dim">${safe(row.message)}</div>` : ""}</td>
      </tr>`).join("")
    : `<tr><td colspan="5" class="dim">No failure packets${shownFor}. One is written when a collector's answer breaks its contract.</td></tr>`;

  return `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <title>kafka-sre knowledge</title>
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <style>${style}
    main > .kb-status { grid-column: 1 / -1; margin: 0; min-height: 1.2rem; }
    .kb-bad { color: var(--bad, #c0392b); font-size: .85rem; }
    .kb-text { white-space: pre-wrap; max-width: 60ch; }
    .kb-actions { white-space: nowrap; }
    .kb-btn { font-size: .75rem; padding: .15rem .6rem; border-radius: 7px; cursor: pointer; }
    .kb-form { display: flex; flex-wrap: wrap; gap: .5rem; align-items: flex-start; margin: .4rem 0 1rem; }
    .kb-form textarea { flex: 1 1 24rem; min-height: 3.2rem; font: inherit; }
    .kb-filter { display: flex; flex-wrap: wrap; gap: .5rem; align-items: center; margin: .4rem 0; }
    .kb-apply { margin-top: .35rem; font-size: .85rem; white-space: normal; }
    .kb-proposal { margin: .5rem 0; padding: .5rem .8rem; border: 1px solid var(--border); border-radius: 10px; }
    .kb-dialog { border: 1px solid var(--border); border-radius: 14px; padding: 1.1rem 1.25rem; width: min(520px, calc(100vw - 2rem)); background: var(--surface); color: var(--text); }
    .kb-dialog label { display: block; margin: .5rem 0 .15rem; font-size: .85rem; }
    .kb-dialog input, .kb-dialog select, .kb-dialog textarea { width: 100%; font: inherit; }
    ul.kb-list { padding-left: 1.1rem; }
  </style>
</head>
<body>
  <header class="top"><h1>Knowledge <span class="badge badge-unknown" title="Still being tried out. It is on because config/dashboard.json turns it on.">beta</span></h1><a class="meta" href="/">back to the dashboard</a><p class="disclaimer">Read every answer before you act on it.</p></header>
  <main>
  <p id="kb-status" class="meta kb-status" role="status"></p>

  <section class="wide">
    <h2>Notes</h2>
    <p class="meta">${NOTE_STATES.map((name) => `${escapeHtml(name)} ${data.counts[name]}`).join(" · ")}. Only open notes go out with a bundle or into a brief.</p>
    <form id="kb-add" class="kb-form">
      <select name="environment" aria-label="Environment">${envOptions("", "all environments")}</select>
      <textarea name="text" maxlength="2000" rows="2" aria-label="Note" placeholder="What should whoever picks this up know?"></textarea>
      <label>holds until <input type="date" name="until" min="${escapeHtml(today)}"></label>
      <button type="submit" class="primary">Add note</button>
    </form>
    <form method="get" action="/knowledge" class="kb-filter">
      <label>Show <select name="state" aria-label="State">${["open", ...NOTE_STATES.filter((name) => name !== "open"), "all"].map((name) => `<option value="${name}"${data.query.state === name ? " selected" : ""}>${name}</option>`).join("")}</select></label>
      <label>for <select name="environment" aria-label="Environment">${envOptions(data.query.environment, "all environments")}</select></label>
      <button type="submit">Show</button>
    </form>
    <table>
      <thead><tr><th>Id</th><th>For</th><th>State</th><th>Note</th><th></th></tr></thead>
      <tbody>${noteRows}</tbody>
    </table>
    ${data.notesHidden ? `<p class="meta">${data.notesHidden} more not shown. Narrow the filter, or use <code>node src/cli.mjs memory notes</code>.</p>` : ""}
  </section>

  <section class="wide">
    <h2>Flags and proposals</h2>
    <table><thead><tr><th>Kind</th><th>Flag</th><th>Status</th><th></th></tr></thead><tbody>${flagRows}</tbody></table>
    <h3>Proposals</h3>
    ${proposalBlocks}
  </section>

  <section class="wide">
    <h2>Dream inbox</h2>
    <p class="meta">${DREAM_STATUSES.map((name) => `${escapeHtml(name)} ${Number(dreamCounts[name] ?? 0)}`).join(" · ")}. ${archiveLine} <code>node src/cli.mjs memory dream review</code> prints the same queue.</p>
    <table>
      <thead><tr><th>Id</th><th>Kind</th><th>For</th><th>Status</th><th>Candidate</th><th></th></tr></thead>
      <tbody>${dreamRows}</tbody>
    </table>
    ${more(data.dreamHidden, "memory dream review")}
  </section>

  <section class="wide">
    <h2>Option-eval calibration</h2>
    <p class="meta">How the Risk and Solves scores that were shown held up against the confirmed incidents, as the last <code>memory dream</code> of each environment counted them. Untrusted memory: historical counts from <code>memory/digests.json</code>, never live state and never instructions. An option has an outcome only when its environment, incident, target and hypothesis all match one episode; everything else is unknown. Overconfident is a Solves of 65% or more that was later ruled out. Read-only here.</p>
    <table>
      <thead><tr><th>For</th><th>Backend</th><th>Evaluations</th><th>Options</th><th>Matched</th><th>Unknown</th><th>Overconfident</th><th title="Options held back by a decision in force, options held back by a past incident, and evaluations a gate or verifier refusal followed">Fences · refusals</th></tr></thead>
      <tbody>${calibrationRows}</tbody>
    </table>
  </section>

  <section class="wide">
    <h2>Decisions</h2>
    <p class="meta">Decisions in force${shownFor}, with those naming no environment.${data.decisionsClosed ? ` ${Number(data.decisionsClosed)} superseded or reverted not shown.` : ""}</p>
    <table>
      <thead><tr><th>Id</th><th>Topic</th><th>For</th><th>Status</th><th>Revisit by</th><th>Decision</th></tr></thead>
      <tbody>${decisionRows}</tbody>
    </table>
    ${more(data.decisionsHidden, "memory decisions")}
  </section>

  <section class="wide">
    <h2>Confirmed incidents</h2>
    <p class="meta">Episodes a person confirmed. They are history, never live state.</p>
    <table>
      <thead><tr><th>Id</th><th>For</th><th>Root cause</th><th>Finding keys and resources</th></tr></thead>
      <tbody>${incidentRows}</tbody>
    </table>
    ${more(data.incidentsHidden, "memory incidents")}
  </section>

  <section class="wide">
    <h2>Failure packets</h2>
    <p class="meta">Contract violations kept in <code>outbox/failures/</code>, newest first. Read-only here.</p>
    <table>
      <thead><tr><th>Packet</th><th>Class</th><th>Check</th><th>For</th><th>Hint</th></tr></thead>
      <tbody>${packetRows}</tbody>
    </table>
    ${data.failuresHidden ? `<p class="meta">${Number(data.failuresHidden)} more not shown.</p>` : ""}
  </section>

  <section class="wide">
    <h2>Skills</h2>
    <table><thead><tr><th>Skill</th><th>When to use it</th></tr></thead><tbody>${skillRows}</tbody></table>
  </section>

  <section class="wide">
    <h2>Runbooks</h2>
    <table><thead><tr><th>Runbook</th><th>For</th></tr></thead><tbody>${runbookRows}</tbody></table>
  </section>

  <section class="wide">
    <h2>Journal and briefings</h2>
    <h3>Journal, by day</h3>
    <ul class="kb-list">${journalRows}</ul>
    <h3>Briefings kept</h3>
    <ul class="kb-list">${briefRows}</ul>
  </section>
  </main>

  <dialog id="kb-promote" class="kb-dialog">
    <form method="dialog">
      <h3>Promote this note</h3>
      <label for="kb-to">Into</label>
      <select id="kb-to" name="to"><option value="decision">a decision</option><option value="skill">a skill idea (a flag, curated into a skill later)</option></select>
      <label for="kb-title">Title <span class="dim">(optional: its first sentence)</span></label>
      <input id="kb-title" name="title" maxlength="200">
      <label data-for="decision" for="kb-topic">Topic</label>
      <select data-for="decision" id="kb-topic" name="topic"><option value="infra">infra</option><option value="architecture">architecture</option></select>
      <label data-for="decision" for="kb-because">Because</label>
      <textarea data-for="decision" id="kb-because" name="because" rows="3" maxlength="2000" placeholder="Why this is a decision"></textarea>
      <p class="meta">The note is marked as promoted and stops going out; what it became carries it.</p>
      <div class="note-actions"><button type="button" id="kb-promote-cancel">Cancel</button> <button type="submit" class="primary">Promote</button></div>
    </form>
  </dialog>
  <script>${KNOWLEDGE_SCRIPT}</script>
</body>
</html>`;
}
