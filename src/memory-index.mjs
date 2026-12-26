import { randomUUID } from "node:crypto";
import { chmod, lstat, mkdir, readdir, readFile, realpath, rename, unlink } from "node:fs/promises";
import path from "node:path";
import { acquireLoopLock, LoopBusyError } from "./lock.mjs";
import { noteId, outboundNoteText, parseAgentNotes, shownReason } from "./memory.mjs";
import { scrubText } from "./scrub.mjs";
import { dayBounds, isDay, warsawDay } from "./time.mjs";

// node:sqlite prints ExperimentalWarning on Node 22. Suppress only that warning,
// and only when the message mentions SQLite. Every other warning still goes out.
let warningFilterInstalled = false;

function installSqliteWarningFilter() {
  if (warningFilterInstalled) return;
  warningFilterInstalled = true;
  const original = process.emitWarning;
  process.emitWarning = function emitWarning(warning, type, code, ctor) {
    const message = typeof warning === "string" ? warning : warning?.message || "";
    const name = typeof warning === "string"
      ? (typeof type === "string" ? type : type?.type || "")
      : warning?.name || "";
    if (name === "ExperimentalWarning" && message.includes("SQLite")) return undefined;
    return original.call(process, warning, type, code, ctor);
  };
}

installSqliteWarningFilter();

let sqliteModule;

async function loadSqlite() {
  installSqliteWarningFilter();
  sqliteModule ??= await import("node:sqlite");
  return sqliteModule;
}

// 7: an event row keeps a label only when its text is that note's projected body.
//    A version 6 file is rebuilt so a linked event is not served under another note's label.
// 6: a labeled note is indexed as already projected, and a cold archive row keeps that label.
//    A version 5 file is rebuilt so a cached row is not served with the first word masked.
// 5: a clear credential in a note reason is withheld before the row is indexed.
// 4: note text is projected before it is indexed. A version 3 file is rebuilt.
// 3: the cold archive (memory/archive/YYYY-QN/) is indexed.
export const SCHEMA_VERSION = "7";
const QUARTER = /^\d{4}-Q[1-4]$/;
const INDEX_NAME = "memory-index.sqlite";
const STATE_MODE = 0o700;
const FILE_MODE = 0o600;
const MONTH = /^\d{4}-\d{2}$/;
const DAY = /^\d{4}-\d{2}-\d{2}$/;
const ISO = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,3})?(?:Z|[+-]\d{2}:\d{2})$/;
const RECORD_TYPES = new Set(["incident", "decision", "note", "ack", "action", "journal"]);
const MAX_BODY = 100_000;
const MAX_LIMIT = 200;
const ALL_ENVS = "*";
const INDEX_LOCK = "memory-index.lock";
const INDEX_LOCK_STALE_MS = 30_000;
const INDEX_LOCK_RETRY_MS = 2_000;
const NOTE_ACTIONS = new Set(["archive", "restore", "promote"]);

const SCHEMA_SQL = `
CREATE TABLE meta (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL
);
CREATE TABLE indexed_files (
  path TEXT PRIMARY KEY,
  size INTEGER NOT NULL,
  mtime_ms REAL NOT NULL
);
CREATE VIRTUAL TABLE docs USING fts5(
  source_path UNINDEXED,
  environment UNINDEXED,
  record_type UNINDEXED,
  at UNINDEXED,
  body,
  life_state UNINDEXED,
  life_ref UNINDEXED,
  tokenize = "unicode61 tokenchars '._-/'"
);
INSERT INTO meta(key, value) VALUES ('schema_version', '${SCHEMA_VERSION}');
`;

const chains = new Map();

function exclusive(key, fn) {
  const previous = chains.get(key) ?? Promise.resolve();
  const run = previous.catch(() => {}).then(fn);
  const settled = run.finally(() => {
    if (chains.get(key) === settled) chains.delete(key);
  });
  chains.set(key, settled);
  return settled;
}

function outside(root, target) {
  const relative = path.relative(root, target);
  return relative === "" || relative.startsWith("..") || path.isAbsolute(relative);
}

async function ensureIndexLocation(repoRoot) {
  const root = await realpath(path.resolve(repoRoot));
  const stateDir = path.join(root, ".state");
  let info = null;
  try {
    info = await lstat(stateDir);
  } catch (error) {
    if (error.code !== "ENOENT") throw error;
  }
  if (info && (info.isSymbolicLink() || !info.isDirectory())) {
    throw new Error(".state is not a plain directory.");
  }
  await mkdir(stateDir, { recursive: true, mode: STATE_MODE });
  await chmod(stateDir, STATE_MODE);
  const realState = await realpath(stateDir);
  if (path.relative(root, realState) !== ".state") {
    throw new Error("The memory index must stay inside .state.");
  }
  const indexPath = path.join(realState, INDEX_NAME);
  if (outside(realState, indexPath)) throw new Error("The memory index must stay inside .state.");
  let fileInfo = null;
  try {
    fileInfo = await lstat(indexPath);
  } catch (error) {
    if (error.code !== "ENOENT") throw error;
  }
  if (fileInfo?.isSymbolicLink()) throw new Error("The memory index must stay inside .state.");
  if (fileInfo && !fileInfo.isFile()) throw new Error("The memory index path is not a file.");
  if (fileInfo?.isFile()) {
    const realFile = await realpath(indexPath);
    if (path.relative(realState, realFile) !== INDEX_NAME) {
      throw new Error("The memory index must stay inside .state.");
    }
  }
  return { root, stateDir: realState, indexPath };
}

async function openDatabase(file) {
  const { DatabaseSync } = await loadSqlite();
  const db = new DatabaseSync(file);
  db.exec("PRAGMA journal_mode = DELETE");
  db.exec("PRAGMA busy_timeout = 2000");
  return db;
}

function schemaOk(db) {
  try {
    const version = db.prepare("SELECT value FROM meta WHERE key = 'schema_version'").get();
    if (version?.value !== SCHEMA_VERSION) return false;
    const names = new Set(db.prepare("SELECT name FROM sqlite_master WHERE type IN ('table', 'virtual table')").all().map((row) => row.name));
    if (!names.has("meta") || !names.has("indexed_files") || !names.has("docs")) return false;
    const check = db.prepare("PRAGMA quick_check").get();
    return check?.quick_check === "ok";
  } catch {
    return false;
  }
}

async function isUsable(indexPath) {
  let info = null;
  try {
    info = await lstat(indexPath);
  } catch (error) {
    if (error.code === "ENOENT") return false;
    throw error;
  }
  if (!info.isFile() || info.isSymbolicLink()) return false;
  let db;
  try {
    db = await openDatabase(indexPath);
    return schemaOk(db);
  } catch {
    return false;
  } finally {
    try { db?.close(); } catch { /* a corrupt file may not close cleanly */ }
  }
}

function cleanEnv(value) {
  if (typeof value !== "string") return "";
  const text = value.trim();
  if (!text || /[\r\n\0]/.test(text)) return "";
  return text;
}

function normalizeAt(value) {
  if (typeof value !== "string" || !value) return "";
  const parsed = Date.parse(value);
  if (!Number.isFinite(parsed)) return "";
  return new Date(parsed).toISOString();
}

// `.` is a token character so min.insync.replicas stays one token. A sentence
// period is not part of that token: a dot with no token character after it is a space.
function softenSentenceDots(text) {
  return String(text).replace(/\.(?![A-Za-z0-9._/-])/g, " ");
}

function flattenParts(parts) {
  const flat = [];
  const visit = (part) => {
    if (part == null || part === "") return;
    if (Array.isArray(part)) {
      for (const item of part) visit(item);
      return;
    }
    if (typeof part === "object") {
      for (const item of Object.values(part)) visit(item);
      return;
    }
    if (typeof part === "string" || typeof part === "number") flat.push(String(part));
  };
  visit(parts);
  return flat;
}

function joinText(parts) {
  return scrubText(softenSentenceDots(flattenParts(parts).join("\n"))).replace(/\s+/g, " ").trim().slice(0, MAX_BODY);
}

// Note text is already the projected body. Scrubbing that string again masks the
// first ordinary word of a labeled note. Each other field is scrubbed on its own.
function joinNote(projected, parts) {
  const note = softenSentenceDots(String(projected ?? "")).replace(/\s+/g, " ").trim();
  const rest = flattenParts(parts)
    .map((field) => scrubText(softenSentenceDots(field)).replace(/\s+/g, " ").trim())
    .filter(Boolean)
    .join(" ");
  return [note, rest].filter(Boolean).join(" ").slice(0, MAX_BODY);
}

function oneLine(text) {
  const flat = String(text ?? "").replace(/\s+/g, " ").trim();
  return flat.length > 400 ? `${flat.slice(0, 400)}…` : flat;
}

function expiredDay(value, at) {
  const parsed = Date.parse(value);
  if (Number.isFinite(parsed)) return warsawDay(new Date(parsed));
  if (isDay(value)) return value;
  const fromAt = Date.parse(at);
  if (Number.isFinite(fromAt)) return warsawDay(new Date(fromAt));
  return "1970-01-01";
}

function lifeMarker(life, at, now) {
  if (life.state === "superseded") return life.ref ? `[superseded by ${life.ref}]` : "[superseded]";
  if (life.state === "reverted") return "[reverted]";
  if (life.state === "unack") return "[lifted]";
  if (life.state === "archived") return "[archived]";
  if (life.state === "promoted") return "[promoted]";
  if (life.state === "ack") {
    const until = Date.parse(life.ref);
    if (Number.isFinite(until) && until > now.getTime()) return "";
    return `[expired ${expiredDay(life.ref, at)}]`;
  }
  if (life.state === "open" && isDay(life.ref) && now.getTime() >= dayBounds(life.ref).end.getTime()) {
    return `[expired ${life.ref}]`;
  }
  return "";
}

function record(file, environment, type, at, body, life = {}) {
  if (!body) return null;
  return {
    sourcePath: file.relative,
    environment: cleanEnv(environment),
    type,
    at: normalizeAt(at),
    body,
    lifeState: life.state || "",
    lifeRef: life.ref || "",
  };
}

function jsonObjects(text) {
  const rows = [];
  for (const line of String(text ?? "").split("\n")) {
    if (!line.trim()) continue;
    let row;
    try {
      row = JSON.parse(line);
    } catch {
      continue;
    }
    if (!row || typeof row !== "object" || Array.isArray(row)) continue;
    rows.push(row);
  }
  return rows;
}

function ownDecisionStatus(raw) {
  if (raw.status == null || raw.status === "") return "active";
  return String(raw.status).trim();
}

// Same effective status as materializeDecisions: file order, a later supersedes
// marks the earlier id, and a row's own status defaults to active.
function parseDecisions(file, text) {
  const items = [];
  let index = 0;
  for (const raw of jsonObjects(text)) {
    index += 1;
    const stored = typeof raw.id === "string" ? raw.id.trim() : "";
    items.push({ raw, id: stored || `legacy-${index}` });
  }
  const earlier = new Map();
  const supersededBy = new Map();
  const views = [];
  for (const item of items) {
    const supersedes = typeof item.raw.supersedes === "string" ? item.raw.supersedes.trim() : "";
    const view = {
      id: item.id,
      at: item.raw.at ?? "",
      status: ownDecisionStatus(item.raw),
      topic: item.raw.topic ?? "",
      title: item.raw.title ?? "",
      decision: item.raw.decision ?? "",
      because: item.raw.because ?? "",
      environment: item.raw.environment ?? "",
      supersedes,
      revisit_by: typeof item.raw.revisit_by === "string" ? item.raw.revisit_by : "",
      rollback_trigger: item.raw.rollback_trigger,
      alternatives_rejected: item.raw.alternatives_rejected,
      links: item.raw.links,
      scope: item.raw.scope && typeof item.raw.scope === "object" ? Object.values(item.raw.scope) : [],
    };
    if (supersedes && earlier.has(supersedes)) {
      earlier.get(supersedes).status = "superseded";
      supersededBy.set(supersedes, view.id);
    }
    if (!earlier.has(view.id)) earlier.set(view.id, view);
    views.push(view);
  }
  return views.map((view) => {
    let life = { state: "", ref: "" };
    if (view.status === "superseded") life = { state: "superseded", ref: supersededBy.get(view.id) || "" };
    else if (view.status === "reverted") life = { state: "reverted", ref: "" };
    else if (view.status === "temporary") life = { state: "temporary", ref: isDay(view.revisit_by) ? view.revisit_by : "" };
    const body = joinText([
      view.id, view.topic, view.status, view.title, view.decision, view.because,
      view.rollback_trigger, view.environment, view.scope, view.alternatives_rejected, view.links, view.revisit_by,
    ]);
    return record(file, view.environment, "decision", view.at, body, life);
  }).filter(Boolean);
}

function ackLife(row) {
  if (row.action === "unack") return { state: "unack", ref: "" };
  return { state: "ack", ref: typeof row.until === "string" ? row.until : "" };
}

function parseAcks(file, text) {
  const latest = new Map();
  const loose = [];
  for (const row of jsonObjects(text)) {
    if (row.environment && row.key) latest.set(`${row.environment}\0${row.key}`, row);
    else loose.push(row);
  }
  const rows = [];
  for (const row of latest.values()) {
    const built = record(
      file,
      row.environment,
      "ack",
      row.at,
      joinText([row.action, row.key, row.reason, row.label, row.environment, row.until]),
      ackLife(row),
    );
    if (built) rows.push(built);
  }
  for (const row of loose) {
    const resolved = explicitEnvironment(row);
    if (!resolved?.environment) continue;
    const built = record(
      file,
      resolved.environment,
      "ack",
      row.at,
      joinText([row.action, row.key, row.reason, row.label, row.environment, row.until]),
      ackLife(row),
    );
    if (built) rows.push(built);
  }
  return rows;
}

function noteLife(note, event) {
  let until = note.until || "";
  let state = "open";
  if (event?.action === "restore") until = typeof event.until === "string" ? event.until : "";
  if (event?.action === "archive") state = "archived";
  if (event?.action === "promote") state = "promoted";
  if (state === "archived") return { state: "archived", ref: "", event };
  if (state === "promoted") return { state: "promoted", ref: "", event };
  return { state: "open", ref: isDay(until) ? until : "", event };
}

function eventLife(row) {
  if (row.action === "archive") return { state: "archived", ref: "" };
  if (row.action === "promote") return { state: "promoted", ref: "" };
  if (row.action === "restore") return { state: "open", ref: typeof row.until === "string" && isDay(row.until) ? row.until : "" };
  return { state: "", ref: "" };
}

function explicitEnvironment(row) {
  if (!Object.hasOwn(row, "environment") || typeof row.environment !== "string") return null;
  const environment = cleanEnv(row.environment);
  if (!environment && row.environment.trim()) return null;
  return { environment };
}

function buildNoteContext(agentText, eventsText) {
  const notes = parseAgentNotes(agentText).map((note) => ({ ...note, id: noteId(note) }));
  const byId = new Map(notes.map((note) => [note.id, note]));
  const latest = new Map();
  for (const event of jsonObjects(eventsText)) {
    if (!event.id || !NOTE_ACTIONS.has(event.action)) continue;
    latest.set(String(event.id), event);
  }
  const life = new Map();
  for (const note of notes) life.set(note.id, noteLife(note, latest.get(note.id)));
  return { notes, byId, life };
}

function agentRows(file, noteContext) {
  const rows = [];
  for (const note of noteContext.notes) {
    const life = noteContext.life.get(note.id);
    const event = life.event;
    const body = joinNote(outboundNoteText(note), [
      note.environment,
      life.state === "archived" ? shownReason(event?.reason, note) ?? event?.reason : "",
      life.state === "promoted" ? [event?.to, event?.ref] : "",
    ]);
    const built = record(file, note.environment, "note", note.at, body, life);
    if (built) rows.push(built);
  }
  return rows;
}

function noteEventRows(file, text, noteContext) {
  const rows = [];
  for (const row of jsonObjects(text)) {
    const note = row.id ? noteContext.byId.get(String(row.id)) : undefined;
    const resolved = note ? { environment: note.environment ?? "" } : explicitEnvironment(row);
    if (!resolved) continue;
    const life = note ? noteContext.life.get(note.id) : eventLife(row);
    const projected = note ? outboundNoteText(note) : "";
    const sameBody = typeof row.text === "string" && row.text === projected;
    const built = record(
      file,
      resolved.environment,
      "note",
      row.at,
      joinNote(
        typeof row.text === "string"
          ? outboundNoteText({
            id: row.id,
            at: row.at,
            environment: resolved.environment,
            text: row.text,
            labeled: sameBody && note?.labeled === true,
          })
          : "",
        [
          row.action,
          row.id,
          shownReason(row.reason, note ?? row) ?? row.reason,
          row.to,
          row.ref,
          resolved.environment,
        ],
      ),
      life,
    );
    if (built) rows.push(built);
  }
  return rows;
}

function journalPlacement(relative) {
  const parts = relative.split("/");
  const index = parts.lastIndexOf("journal");
  if (index < 0) return null;
  const day = parts[index + 1] || "";
  if (!DAY.test(day)) return null;
  if (parts.length === index + 3 && parts.at(-1) === "brief.md") return { day, environment: ALL_ENVS };
  if (parts.length === index + 4 && parts.at(-1) === "brief.md") {
    const environment = cleanEnv(parts[index + 2]);
    if (!environment || environment === "all" || environment === ALL_ENVS) return null;
    return { day, environment };
  }
  return null;
}

// A note in the cold archive is one self-contained row: the note's own text,
// environment and last state. It needs no agent.md beside it. An archived
// note stays archived, and an expired one keeps its until day, so the marker
// a hit carries is the one it had in the hot files. Lifecycle event rows are
// kept in the archive file for a person to read and are not indexed again.
function archiveNoteRows(file, text) {
  const rows = [];
  for (const row of jsonObjects(text)) {
    if (row.kind !== "note" || typeof row.text !== "string") continue;
    const environment = typeof row.environment === "string" ? row.environment : "";
    const life = row.state === "expired"
      ? { state: "open", ref: isDay(row.until) ? row.until : "" }
      : { state: "archived", ref: "" };
    const built = record(
      file,
      environment,
      "note",
      row.at,
      joinNote(outboundNoteText({ ...row, environment }), [
        environment,
        shownReason(row.reason, row) ?? row.reason,
        row.to,
        row.ref,
      ]),
      life,
    );
    if (built) rows.push(built);
  }
  return rows;
}

function rowsFor(file, text, noteContext) {
  if (file.kind === "archive-ack") return parseAcks(file, text);
  if (file.kind === "archive-note") return archiveNoteRows(file, text);
  if (file.kind === "decision") return parseDecisions(file, text);
  if (file.kind === "note-events") return noteContext ? noteEventRows(file, text, noteContext) : [];
  if (file.kind === "ack") return parseAcks(file, text);
  if (file.kind === "action") {
    return jsonObjects(text).map((row) => record(file, row.environment, "action", row.at, joinText([
      row.kind, row.summary, row.ref, row.outcome, row.check, row.environment,
      row.correlation_id, row.incident_id, row.actor, row.target, row.post_check_ref,
    ]))).filter(Boolean);
  }
  if (file.kind === "agent") return noteContext ? agentRows(file, noteContext) : [];
  if (file.kind === "incident") {
    let row;
    try {
      row = JSON.parse(text);
    } catch {
      return [];
    }
    if (!row || typeof row !== "object" || Array.isArray(row)) return [];
    const built = record(file, row.environment, "incident", row.at, joinText([
      row.id, row.root_cause, row.cluster, row.environment, row.symptoms, row.resources,
      row.finding_keys, row.ruled_out, row.decision_ids, row.verified_checks, row.gitops_refs, row.correlation_ids,
    ]));
    return built ? [built] : [];
  }
  if (file.kind === "journal") {
    const place = journalPlacement(file.relative);
    if (!place) return [];
    const built = record(file, place.environment, "journal", `${place.day}T12:00:00.000Z`, joinText([text]));
    return built ? [built] : [];
  }
  return [];
}

async function readText(absolute) {
  try {
    return await readFile(absolute, "utf8");
  } catch (error) {
    if (error.code === "ENOENT") return "";
    throw error;
  }
}

async function parsePrepared(files, options) {
  const loaded = [];
  for (const file of files) {
    if (options.onParse) options.onParse(file.relative);
    loaded.push({ file, text: await readText(file.absolute) });
  }
  const agent = loaded.find((item) => item.file.kind === "agent");
  const events = loaded.find((item) => item.file.kind === "note-events");
  const noteContext = agent || events ? buildNoteContext(agent?.text ?? "", events?.text ?? "") : null;
  return loaded.map((item) => ({ file: item.file, rows: rowsFor(item.file, item.text, noteContext) }));
}

async function addRegular(files, absolute, repoRoot, kind) {
  let info;
  try {
    info = await lstat(absolute);
  } catch (error) {
    if (error.code === "ENOENT") return;
    throw error;
  }
  if (!info.isFile() || info.isSymbolicLink()) return;
  const relative = path.relative(repoRoot, absolute).split(path.sep).join("/");
  if (relative.startsWith("..") || path.isAbsolute(relative)) return;
  files.push({ absolute, relative, kind, size: info.size, mtimeMs: info.mtimeMs });
}

async function listSources(repoRoot, memoryDir, outboxDir) {
  const files = [];
  if (memoryDir) {
    await addRegular(files, path.join(memoryDir, "decisions.jsonl"), repoRoot, "decision");
    await addRegular(files, path.join(memoryDir, "agent.md"), repoRoot, "agent");
    await addRegular(files, path.join(memoryDir, "notes.jsonl"), repoRoot, "note-events");
    await addRegular(files, path.join(memoryDir, "acks.jsonl"), repoRoot, "ack");

    const actionsDir = path.join(memoryDir, "actions");
    let months = [];
    try {
      months = await readdir(actionsDir, { withFileTypes: true });
    } catch (error) {
      if (error.code !== "ENOENT") throw error;
    }
    for (const month of months) {
      if (month.isSymbolicLink() || !month.isDirectory() || !MONTH.test(month.name)) continue;
      await addRegular(files, path.join(actionsDir, month.name, "log.jsonl"), repoRoot, "action");
    }

    const incidentsDir = path.join(memoryDir, "incidents");
    let incidentMonths = [];
    try {
      incidentMonths = await readdir(incidentsDir, { withFileTypes: true });
    } catch (error) {
      if (error.code !== "ENOENT") throw error;
    }
    for (const month of incidentMonths) {
      if (month.isSymbolicLink() || !month.isDirectory() || !MONTH.test(month.name)) continue;
      let names = [];
      try {
        names = await readdir(path.join(incidentsDir, month.name), { withFileTypes: true });
      } catch (error) {
        if (error.code !== "ENOENT") throw error;
        continue;
      }
      for (const entry of names) {
        if (entry.isSymbolicLink() || !entry.isFile() || !entry.name.endsWith(".json") || entry.name.startsWith(".")) continue;
        await addRegular(files, path.join(incidentsDir, month.name, entry.name), repoRoot, "incident");
      }
    }

    // The cold archive: acknowledgements and notes moved out of the hot files
    // stay searchable. Closed flags are archived too, and like open flags they
    // are not indexed.
    const archiveDir = path.join(memoryDir, "archive");
    let quarters = [];
    try {
      quarters = await readdir(archiveDir, { withFileTypes: true });
    } catch (error) {
      if (error.code !== "ENOENT") throw error;
    }
    for (const quarter of quarters) {
      if (quarter.isSymbolicLink() || !quarter.isDirectory() || !QUARTER.test(quarter.name)) continue;
      await addRegular(files, path.join(archiveDir, quarter.name, "acks.jsonl"), repoRoot, "archive-ack");
      await addRegular(files, path.join(archiveDir, quarter.name, "notes.jsonl"), repoRoot, "archive-note");
    }
  }

  const briefs = [];
  async function walk(dir, depth) {
    if (depth > 6) return;
    let entries = [];
    try {
      entries = await readdir(dir, { withFileTypes: true });
    } catch (error) {
      if (error.code === "ENOENT") return;
      throw error;
    }
    for (const entry of entries) {
      if (entry.isSymbolicLink()) continue;
      const absolute = path.join(dir, entry.name);
      if (entry.isDirectory()) await walk(absolute, depth + 1);
      else if (entry.isFile() && entry.name === "brief.md") briefs.push(absolute);
    }
  }
  if (outboxDir) {
    await walk(path.join(outboxDir, "journal"), 0);
    for (const absolute of briefs) await addRegular(files, absolute, repoRoot, "journal");
  }
  return files
    .filter((file) => file.kind !== "journal" || journalPlacement(file.relative))
    .sort((left, right) => left.relative.localeCompare(right.relative));
}

function insertRows(db, file, rows) {
  db.prepare("INSERT INTO indexed_files(path, size, mtime_ms) VALUES (?, ?, ?)").run(file.relative, file.size, file.mtimeMs);
  const insert = db.prepare("INSERT INTO docs(source_path, environment, record_type, at, body, life_state, life_ref) VALUES (?, ?, ?, ?, ?, ?, ?)");
  for (const row of rows) insert.run(row.sourcePath, row.environment, row.type, row.at, row.body, row.lifeState || "", row.lifeRef || "");
}

function isNotePath(relative) {
  // An archive file is self-contained and has no agent.md to be reparsed with.
  if (/(?:^|\/)archive\/\d{4}-Q[1-4]\/notes\.jsonl$/.test(relative)) return false;
  return relative === "agent.md" || relative === "notes.jsonl" || relative.endsWith("/agent.md") || relative.endsWith("/notes.jsonl");
}

function notePair(relative) {
  if (relative === "agent.md") return "notes.jsonl";
  if (relative === "notes.jsonl") return "agent.md";
  if (relative.endsWith("/agent.md")) return `${relative.slice(0, -"agent.md".length)}notes.jsonl`;
  if (relative.endsWith("/notes.jsonl")) return `${relative.slice(0, -"notes.jsonl".length)}agent.md`;
  return "";
}

function expandChanged(files, changed, removed) {
  const current = new Map(files.map((file) => [file.relative, file]));
  const forced = new Set(changed.map((file) => file.relative));
  const touched = [...forced, ...removed];
  if (!touched.some((relative) => isNotePath(relative))) return changed;
  for (const relative of touched) {
    const pair = notePair(relative);
    if (pair && current.has(pair)) forced.add(pair);
  }
  return files.filter((file) => forced.has(file.relative));
}

function applySync(db, removed, prepared) {
  const removeDocs = db.prepare("DELETE FROM docs WHERE source_path = ?");
  const removeFile = db.prepare("DELETE FROM indexed_files WHERE path = ?");
  db.exec("BEGIN IMMEDIATE");
  try {
    for (const relative of removed) {
      removeDocs.run(relative);
      removeFile.run(relative);
    }
    for (const item of prepared) {
      removeDocs.run(item.file.relative);
      removeFile.run(item.file.relative);
      insertRows(db, item.file, item.rows);
    }
    db.exec("COMMIT");
  } catch (error) {
    try { db.exec("ROLLBACK"); } catch { /* the failed statement already ended the transaction */ }
    throw error;
  }
}

function isCorruptDatabase(error) {
  const message = String(error?.message ?? "").toLowerCase();
  if (/corrupt|malformed|not a database|disk image/.test(message)) return true;
  return error?.errcode === 11 || error?.errcode === 26;
}

async function fullRebuild(location, options) {
  const tmp = path.join(location.stateDir, `.${INDEX_NAME}.${process.pid}.${randomUUID()}.tmp`);
  if (outside(location.stateDir, tmp)) throw new Error("The memory index must stay inside .state.");
  const files = await listSources(location.root, options.memoryDir, options.outboxDir);
  const prepared = await parsePrepared(files, options);
  let db;
  try {
    db = await openDatabase(tmp);
    db.exec(SCHEMA_SQL);
    applySync(db, [], prepared);
    db.close();
    db = null;
    await chmod(tmp, FILE_MODE);
    await rename(tmp, location.indexPath);
    await chmod(location.indexPath, FILE_MODE);
    await chmod(location.stateDir, STATE_MODE);
  } catch (error) {
    try { db?.close(); } catch { /* already closed or never opened */ }
    await unlink(tmp).catch(() => {});
    throw error;
  }
  await unlink(`${location.indexPath}-wal`).catch((error) => { if (error.code !== "ENOENT") throw error; });
  await unlink(`${location.indexPath}-shm`).catch((error) => { if (error.code !== "ENOENT") throw error; });
}

async function incrementalUpdate(location, options) {
  const files = await listSources(location.root, options.memoryDir, options.outboxDir);
  const db = await openDatabase(location.indexPath);
  try {
    const indexed = new Map(db.prepare("SELECT path, size, mtime_ms FROM indexed_files").all().map((row) => [row.path, row]));
    const current = new Map(files.map((file) => [file.relative, file]));
    const removed = [...indexed.keys()].filter((relative) => !current.has(relative));
    const changed = files.filter((file) => {
      const previous = indexed.get(file.relative);
      return !previous || previous.size !== file.size || Number(previous.mtime_ms) !== file.mtimeMs;
    });
    const prepared = await parsePrepared(expandChanged(files, changed, removed), options);
    if (removed.length || prepared.length) applySync(db, removed, prepared);
  } finally {
    try { db.close(); } catch { /* a corrupt file may not close cleanly */ }
  }
  await chmod(location.indexPath, FILE_MODE);
  await chmod(location.stateDir, STATE_MODE);
}

async function withIndexLock(stateDir, fn) {
  const file = path.join(stateDir, INDEX_LOCK);
  if (outside(stateDir, file)) throw new Error("The memory index must stay inside .state.");
  const started = Date.now();
  let lock;
  for (;;) {
    try {
      lock = await acquireLoopLock(file, { owner: "memory:index", staleMs: INDEX_LOCK_STALE_MS, now: new Date() });
      break;
    } catch (error) {
      if (!(error instanceof LoopBusyError)) throw error;
      const left = INDEX_LOCK_RETRY_MS - (Date.now() - started);
      if (left <= 0) throw error;
      const wait = Math.min(25 + Math.floor(Math.random() * 26), left);
      await new Promise((resolve) => setTimeout(resolve, wait));
    }
  }
  try {
    return await fn();
  } finally {
    await lock.release();
  }
}

// A memory or outbox path is usable only when it is a real directory inside
// the repo. realpath folds a symlinked ancestor (/tmp -> /private/tmp on macOS)
// back under the repo root. A symlinked memory or outbox directory is refused,
// and so is any symlink on the resolved path from the root down to that directory.
async function realInsideRoot(rawDir, root) {
  const candidate = path.resolve(rawDir);
  let info;
  try {
    info = await lstat(candidate);
  } catch (error) {
    if (error.code === "ENOENT") return null;
    throw error;
  }
  if (info.isSymbolicLink() || !info.isDirectory()) return null;
  const realDir = await realpath(candidate);
  // The memory directory may be the repo root. outside() is true for that
  // equal path, which is the check that keeps an index file strictly inside .state.
  if (realDir !== root && outside(root, realDir)) return null;
  let cursor = root;
  for (const part of path.relative(root, realDir).split(path.sep)) {
    if (!part) continue;
    cursor = path.join(cursor, part);
    const step = await lstat(cursor);
    if (step.isSymbolicLink() || !step.isDirectory()) return null;
  }
  return realDir;
}

async function resolvedRoots(options, location) {
  const memoryDir = await realInsideRoot(options.memoryDir || path.join(location.root, "memory"), location.root);
  const outboxDir = await realInsideRoot(options.outboxDir || path.join(location.root, "outbox"), location.root);
  return { ...options, repoRoot: location.root, memoryDir, outboxDir };
}

async function withReadyIndex(options, full, fn) {
  const location = await ensureIndexLocation(options.repoRoot || ".");
  return exclusive(location.indexPath, () => withIndexLock(location.stateDir, async () => {
    const ready = await resolvedRoots(options, location);
    if (full || !(await isUsable(location.indexPath))) await fullRebuild(location, ready);
    else {
      try {
        await incrementalUpdate(location, ready);
      } catch (error) {
        if (!isCorruptDatabase(error)) throw error;
        await fullRebuild(location, ready);
      }
    }
    const db = await openDatabase(location.indexPath);
    try {
      return await fn(db);
    } finally {
      db.close();
      await chmod(location.indexPath, FILE_MODE);
      await chmod(location.stateDir, STATE_MODE);
    }
  }));
}

export function escapeFtsQuery(query) {
  const tokens = softenSentenceDots(String(query ?? "").replaceAll("\0", "")).trim().split(/\s+/).filter(Boolean);
  if (!tokens.length) throw new Error("memory recall needs a query.");
  return tokens.map((token) => `"${token.replaceAll('"', '""')}"`).join(" AND ");
}

export function parseRecallTypes(value) {
  if (value === undefined || value === "") return [];
  if (value === true) throw new Error("--type needs a value.");
  const types = String(value).split(",").map((item) => item.trim()).filter(Boolean);
  if (!types.length || types.some((item) => !RECORD_TYPES.has(item))) {
    throw new Error("--type is a comma-separated list of incident, decision, note, ack, action, journal.");
  }
  return [...new Set(types)];
}

export function parseRecallSince(value, now = new Date()) {
  if (typeof value !== "string" || value === "") throw new Error("--since is a duration such as 90d or 24h, or an ISO timestamp.");
  const duration = /^(\d+)([dh])$/.exec(value);
  if (duration) {
    const count = Number(duration[1]);
    if (!Number.isInteger(count) || count < 1 || count > 36500) {
      throw new Error("--since is a duration such as 90d or 24h, or an ISO timestamp.");
    }
    const clock = now instanceof Date ? now : new Date(now);
    if (Number.isNaN(clock.getTime())) throw new Error("--now is not a time.");
    const unit = duration[2] === "d" ? 86_400_000 : 3_600_000;
    return new Date(clock.getTime() - count * unit).toISOString();
  }
  if (!ISO.test(value) || !Number.isFinite(Date.parse(value))) {
    throw new Error("--since is a duration such as 90d or 24h, or an ISO timestamp.");
  }
  return new Date(value).toISOString();
}

function cleanLimit(value) {
  const limit = value === undefined ? 10 : Number(value);
  if (!Number.isSafeInteger(limit) || limit < 1 || limit > MAX_LIMIT) throw new Error("memory --limit is a whole number from 1 to 200.");
  return limit;
}

function tagDay(at) {
  const parsed = Date.parse(at);
  if (!Number.isFinite(parsed)) return "1970-01-01";
  return warsawDay(new Date(parsed));
}

function toHit(row, now) {
  const stored = typeof row.environment === "string" ? row.environment : "";
  const environment = stored === ALL_ENVS ? "all" : stored;
  const type = row.record_type;
  const source = row.source_path;
  const at = typeof row.at === "string" ? row.at : "";
  const day = tagDay(at);
  const life = {
    state: typeof row.life_state === "string" ? row.life_state : "",
    ref: typeof row.life_ref === "string" ? row.life_ref : "",
  };
  const marker = lifeMarker(life, at, now);
  const overdue = life.state === "temporary" && isDay(life.ref) && life.ref < warsawDay(now) ? "overdue" : "";
  const snippet = [marker, oneLine(row.snippet || row.body || ""), overdue].filter(Boolean).join(" ");
  return {
    tag: `[Memory, ${day}, ${environment || "global"}, ${type}, ${source}]`,
    at,
    day,
    environment,
    type,
    source,
    snippet,
  };
}

function queryDocs(db, { match, env, allEnvs, types, since, limit, now }) {
  const params = [match];
  let sql = `SELECT source_path, environment, record_type, at, body, life_state, life_ref,
    snippet(docs, 4, '', '', '…', 24) AS snippet
    FROM docs WHERE docs MATCH ?`;
  if (!allEnvs) {
    sql += " AND (environment = ? OR environment = '') AND environment != ?";
    params.push(env, ALL_ENVS);
  }
  if (types.length) {
    sql += ` AND record_type IN (${types.map(() => "?").join(", ")})`;
    params.push(...types);
  }
  if (since) {
    sql += " AND at >= ?";
    params.push(since);
  }
  sql += " ORDER BY bm25(docs), source_path, at LIMIT ?";
  params.push(limit);
  return db.prepare(sql).all(...params).map((row) => toHit(row, now));
}

export async function recallMemory(options = {}) {
  if (options.now === true) throw new Error("--now needs a value.");
  const allEnvs = options.allEnvs === true;
  const env = allEnvs ? "" : String(options.env ?? "");
  if (allEnvs && String(options.env ?? "") !== "") throw new Error("memory recall takes --env or --all-envs, not both.");
  if (!allEnvs && !env) throw new Error("memory recall needs --env <env>, or --all-envs.");
  const types = Array.isArray(options.types) ? options.types : parseRecallTypes(options.types);
  if (types.some((item) => !RECORD_TYPES.has(item))) {
    throw new Error("--type is a comma-separated list of incident, decision, note, ack, action, journal.");
  }
  const now = options.now ? new Date(options.now) : new Date();
  if (Number.isNaN(now.getTime())) throw new Error("--now is not a time.");
  const since = options.since ? parseRecallSince(options.since instanceof Date ? options.since.toISOString() : String(options.since), now) : "";
  const limit = cleanLimit(options.limit);
  const match = escapeFtsQuery(options.query);
  return withReadyIndex({ ...options, now }, false, (db) => queryDocs(db, { match, env, allEnvs, types, since, limit, now }));
}

export async function reindexMemory(options = {}) {
  return withReadyIndex({ ...options, onParse: options.onParse }, true, (db) => {
    const files = db.prepare("SELECT COUNT(*) AS n FROM indexed_files").get().n;
    const rows = db.prepare("SELECT COUNT(*) AS n FROM docs").get().n;
    return { files, rows };
  });
}

export function formatRecallText(hits) {
  if (!hits?.length) return "No matching memory.";
  return hits.map((hit) => `${hit.tag}\n${hit.snippet}`).join("\n\n");
}
