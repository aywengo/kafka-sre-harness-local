import { randomUUID } from "node:crypto";
import { chmod, lstat, mkdir, readdir, readFile, realpath, rename, unlink } from "node:fs/promises";
import path from "node:path";
import { parseAgentNotes } from "./memory.mjs";
import { redactSecrets } from "./scrub.mjs";
import { warsawDay } from "./time.mjs";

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

export const SCHEMA_VERSION = "1";
const INDEX_NAME = "memory-index.sqlite";
const STATE_MODE = 0o700;
const FILE_MODE = 0o600;
const MONTH = /^\d{4}-\d{2}$/;
const DAY = /^\d{4}-\d{2}-\d{2}$/;
const ISO = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,3})?(?:Z|[+-]\d{2}:\d{2})$/;
const RECORD_TYPES = new Set(["incident", "decision", "note", "ack", "action", "journal"]);
const MAX_BODY = 100_000;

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

function joinText(parts) {
  const flat = [];
  const visit = (part) => {
    if (part == null || part === "") return;
    if (Array.isArray(part)) {
      for (const item of part) visit(item);
      return;
    }
    if (typeof part === "string" || typeof part === "number") flat.push(String(part));
  };
  visit(parts);
  return redactSecrets(softenSentenceDots(flat.join("\n"))).replace(/\s+/g, " ").trim().slice(0, MAX_BODY);
}

function oneLine(text) {
  const flat = redactSecrets(String(text ?? "")).replace(/\s+/g, " ").trim();
  return flat.length > 400 ? `${flat.slice(0, 400)}…` : flat;
}

function record(file, environment, type, at, body) {
  if (!body) return null;
  return { sourcePath: file.relative, environment: cleanEnv(environment), type, at: normalizeAt(at), body };
}

function parseJsonl(file, text, type, bodyOf) {
  const rows = [];
  for (const line of text.split("\n")) {
    if (!line.trim()) continue;
    let row;
    try {
      row = JSON.parse(line);
    } catch {
      continue;
    }
    if (!row || typeof row !== "object" || Array.isArray(row)) continue;
    const built = record(file, row.environment, type, row.at, bodyOf(row));
    if (built) rows.push(built);
  }
  return rows;
}

function decisionBody(row) {
  const scope = row.scope && typeof row.scope === "object" ? Object.values(row.scope) : [];
  return joinText([row.id, row.topic, row.status, row.title, row.decision, row.because, row.rollback_trigger, row.environment, scope, row.alternatives_rejected, row.links]);
}

function journalPlacement(relative) {
  const parts = relative.split("/");
  const index = parts.lastIndexOf("journal");
  const day = parts[index + 1] || "";
  if (!DAY.test(day)) return { day: "", environment: "" };
  if (parts.length === index + 3 && parts.at(-1) === "brief.md") return { day, environment: "" };
  if (parts.length === index + 4 && parts.at(-1) === "brief.md") return { day, environment: cleanEnv(parts[index + 2]) };
  return { day, environment: "" };
}

async function parseSource(file, onParse) {
  if (onParse) onParse(file.relative);
  let text = "";
  try {
    text = await readFile(file.absolute, "utf8");
  } catch (error) {
    if (error.code === "ENOENT") return [];
    throw error;
  }
  if (file.kind === "decision") return parseJsonl(file, text, "decision", decisionBody);
  if (file.kind === "note-events") {
    return parseJsonl(file, text, "note", (row) => joinText([row.action, row.id, row.reason, row.text, row.to, row.ref, row.environment]));
  }
  if (file.kind === "ack") {
    return parseJsonl(file, text, "ack", (row) => joinText([row.action, row.key, row.reason, row.label, row.environment]));
  }
  if (file.kind === "action") {
    return parseJsonl(file, text, "action", (row) => joinText([row.kind, row.summary, row.ref, row.outcome, row.check, row.environment]));
  }
  if (file.kind === "agent") {
    return parseAgentNotes(text)
      .map((note) => record(file, note.environment, "note", note.at, joinText([note.text, note.environment])))
      .filter(Boolean);
  }
  if (file.kind === "incident") {
    let row;
    try {
      row = JSON.parse(text);
    } catch {
      return [];
    }
    if (!row || typeof row !== "object" || Array.isArray(row)) return [];
    const built = record(file, row.environment, "incident", row.at, joinText([
      row.id, row.root_cause, row.cluster, row.environment, row.symptoms, row.resources, row.finding_keys, row.ruled_out, row.decision_ids, row.verified_checks,
    ]));
    return built ? [built] : [];
  }
  if (file.kind === "journal") {
    const place = journalPlacement(file.relative);
    const built = record(file, place.environment, "journal", place.day ? `${place.day}T12:00:00.000Z` : "", joinText([text]));
    return built ? [built] : [];
  }
  return [];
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
  await walk(path.join(outboxDir, "journal"), 0);
  for (const absolute of briefs) await addRegular(files, absolute, repoRoot, "journal");
  files.sort((left, right) => left.relative.localeCompare(right.relative));
  return files;
}

function insertRows(db, file, rows) {
  db.prepare("INSERT INTO indexed_files(path, size, mtime_ms) VALUES (?, ?, ?)").run(file.relative, file.size, file.mtimeMs);
  const insert = db.prepare("INSERT INTO docs(source_path, environment, record_type, at, body) VALUES (?, ?, ?, ?, ?)");
  for (const row of rows) insert.run(row.sourcePath, row.environment, row.type, row.at, row.body);
}

async function writePopulated(db, files, onParse) {
  db.exec("BEGIN");
  try {
    for (const file of files) insertRows(db, file, await parseSource(file, onParse));
    db.exec("COMMIT");
  } catch (error) {
    try { db.exec("ROLLBACK"); } catch { /* the failed statement already ended the transaction */ }
    throw error;
  }
}

async function fullRebuild(location, options) {
  const tmp = path.join(location.stateDir, `.${INDEX_NAME}.${process.pid}.${randomUUID()}.tmp`);
  if (outside(location.stateDir, tmp)) throw new Error("The memory index must stay inside .state.");
  const files = await listSources(location.root, options.memoryDir, options.outboxDir);
  let db;
  try {
    db = await openDatabase(tmp);
    db.exec(SCHEMA_SQL);
    await writePopulated(db, files, options.onParse);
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
    const removeDocs = db.prepare("DELETE FROM docs WHERE source_path = ?");
    const removeFile = db.prepare("DELETE FROM indexed_files WHERE path = ?");
    db.exec("BEGIN");
    try {
      for (const relative of removed) {
        removeDocs.run(relative);
        removeFile.run(relative);
      }
      for (const file of changed) {
        removeDocs.run(file.relative);
        removeFile.run(file.relative);
        insertRows(db, file, await parseSource(file, options.onParse));
      }
      db.exec("COMMIT");
    } catch (error) {
      try { db.exec("ROLLBACK"); } catch { /* the failed statement already ended the transaction */ }
      throw error;
    }
  } finally {
    db.close();
  }
  await chmod(location.indexPath, FILE_MODE);
  await chmod(location.stateDir, STATE_MODE);
}

function resolvedRoots(options, location) {
  const memoryDir = path.resolve(options.memoryDir || path.join(location.root, "memory"));
  const outboxDir = path.resolve(options.outboxDir || path.join(location.root, "outbox"));
  return { ...options, repoRoot: location.root, memoryDir, outboxDir };
}

async function withReadyIndex(options, full, fn) {
  const location = await ensureIndexLocation(options.repoRoot || ".");
  const ready = resolvedRoots(options, location);
  return exclusive(location.indexPath, async () => {
    if (full || !(await isUsable(location.indexPath))) await fullRebuild(location, ready);
    else await incrementalUpdate(location, ready);
    const db = await openDatabase(location.indexPath);
    try {
      return await fn(db);
    } finally {
      db.close();
      await chmod(location.indexPath, FILE_MODE);
      await chmod(location.stateDir, STATE_MODE);
    }
  });
}

export function escapeFtsQuery(query) {
  const tokens = softenSentenceDots(String(query ?? "")).trim().split(/\s+/).filter(Boolean);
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
  if (!Number.isInteger(limit) || limit < 1) throw new Error("memory --limit must be at least 1.");
  return limit;
}

function tagDay(at) {
  const parsed = Date.parse(at);
  if (!Number.isFinite(parsed)) return "1970-01-01";
  return warsawDay(new Date(parsed));
}

function toHit(row) {
  const environment = typeof row.environment === "string" ? row.environment : "";
  const type = row.record_type;
  const source = row.source_path;
  const at = typeof row.at === "string" ? row.at : "";
  const day = tagDay(at);
  const snippet = oneLine(row.snippet || row.body || "");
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

function queryDocs(db, { match, env, allEnvs, types, since, limit }) {
  const params = [match];
  let sql = `SELECT source_path, environment, record_type, at, body,
    snippet(docs, 4, '', '', '…', 24) AS snippet
    FROM docs WHERE docs MATCH ?`;
  if (!allEnvs) {
    sql += " AND (environment = ? OR environment = '')";
    params.push(env);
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
  return db.prepare(sql).all(...params).map(toHit);
}

export async function recallMemory(options = {}) {
  const allEnvs = options.allEnvs === true;
  const env = allEnvs ? "" : String(options.env ?? "");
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
  return withReadyIndex(options, false, (db) => queryDocs(db, { match, env, allEnvs, types, since, limit }));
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
