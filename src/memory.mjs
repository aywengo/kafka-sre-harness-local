import { appendFile, mkdir, readdir, readFile, rename, writeFile } from "node:fs/promises";
import path from "node:path";
import { formatWarsaw } from "./time.mjs";

const PEM = /-----BEGIN [A-Z0-9 ]{1,40}-----[\s\S]*?-----END [A-Z0-9 ]{1,40}-----/g;
const SECRET_FLAG = /(--(?:token|password|kubeconfig|client-key|client-certificate)\s*(?:=|\s+)\s*)(\S+)/gi;
const WEBHOOK = /https?:\/\/\S*(?:hooks\.slack\.com|webhook\.office\.com|outlook\.office\.com\/webhook)\S*/gi;
const SLACK_TOKEN = /\bxox[baprs]-[A-Za-z0-9-]+\b/g;
const MONTH = /^\d{4}-\d{2}$/;

const TOPICS = {
  architecture: "architecture",
  infra: "infra",
  infrastructure: "infra",
};

const ROOT_INDEX = {
  actions: "actions/index.json",
  decisions: "decisions.jsonl",
  agent: "agent.md",
};

export function scrub(value) {
  return String(value ?? "")
    .replace(PEM, "[redacted]")
    .replace(SECRET_FLAG, "$1[redacted]")
    .replace(WEBHOOK, "[redacted]")
    .replace(SLACK_TOKEN, "[redacted]")
    .slice(0, 400);
}

export function memoryPaths(dir) {
  return {
    index: path.join(dir, "index.json"),
    actionsIndex: path.join(dir, "actions", "index.json"),
    decisions: path.join(dir, "decisions.jsonl"),
    agent: path.join(dir, "agent.md"),
  };
}

export function actionMonth(date) {
  return date.toISOString().slice(0, 7);
}

async function writeJson(file, value) {
  await mkdir(path.dirname(file), { recursive: true });
  const tmp = `${file}.tmp`;
  await writeFile(tmp, `${JSON.stringify(value, null, 2)}\n`, "utf8");
  await rename(tmp, file);
}

async function ensureRootIndex(dir) {
  await writeJson(memoryPaths(dir).index, ROOT_INDEX);
}

async function appendLine(file, entry) {
  await mkdir(path.dirname(file), { recursive: true });
  await appendFile(file, `${JSON.stringify(entry)}\n`, "utf8");
}

async function updateActionIndex(dir, month, at) {
  const files = memoryPaths(dir);
  let index = { shard: "month", latest: month, months: [] };
  try {
    const parsed = JSON.parse(await readFile(files.actionsIndex, "utf8"));
    if (Array.isArray(parsed.months)) index = { shard: "month", latest: month, months: parsed.months };
  } catch (error) {
    if (error.code !== "ENOENT") throw error;
  }
  const relative = `${month}/log.jsonl`;
  const rows = await readJournal(path.join(dir, "actions", relative));
  const existing = index.months.find((item) => item.id === month);
  const entry = { id: month, file: relative, count: rows.length, latest: at };
  index.months = existing
    ? index.months.map((item) => (item.id === month ? entry : item))
    : [...index.months, entry];
  index.months.sort((left, right) => left.id.localeCompare(right.id));
  index.latest = index.months.at(-1)?.id ?? month;
  await writeJson(files.actionsIndex, index);
  return index;
}

export async function appendAction(dir, fields, now = new Date()) {
  const entry = {
    at: now.toISOString(),
    kind: scrub(fields.kind || "note") || "note",
    source: scrub(fields.source || "cli") || "cli",
    environment: scrub(fields.environment || ""),
    ok: fields.ok !== false,
    summary: scrub(fields.summary || ""),
    ref: scrub(fields.ref || ""),
  };
  const month = actionMonth(now);
  await appendLine(path.join(dir, "actions", month, "log.jsonl"), entry);
  await updateActionIndex(dir, month, entry.at);
  await ensureRootIndex(dir);
  return entry;
}

export async function appendDecision(dir, fields, now = new Date()) {
  const topic = TOPICS[String(fields.topic || "").trim().toLowerCase()];
  if (!topic) throw new Error("A decision topic is architecture or infra.");
  const title = scrub(fields.title || "").trim();
  const decision = scrub(fields.decision || "").trim();
  const because = scrub(fields.because || "").trim();
  if (!title || !decision || !because) {
    throw new Error("A decision needs --title, --decision, and --because.");
  }
  const entry = {
    at: now.toISOString(),
    topic,
    title,
    decision,
    because,
    environment: scrub(fields.environment || ""),
  };
  await appendLine(memoryPaths(dir).decisions, entry);
  await ensureRootIndex(dir);
  return entry;
}

export async function readJournal(file) {
  let text;
  try {
    text = await readFile(file, "utf8");
  } catch (error) {
    if (error.code === "ENOENT") return [];
    throw error;
  }
  const rows = [];
  for (const line of text.split("\n")) {
    if (!line.trim()) continue;
    try {
      rows.push(JSON.parse(line));
    } catch {
      rows.push({ at: "", kind: "corrupt", summary: "skipped a line", ok: false });
    }
  }
  return rows;
}

async function monthShards(dir) {
  const indexFile = memoryPaths(dir).actionsIndex;
  try {
    const parsed = JSON.parse(await readFile(indexFile, "utf8"));
    if (Array.isArray(parsed.months) && parsed.months.length > 0) return parsed.months;
  } catch (error) {
    if (error.code !== "ENOENT") throw error;
  }
  let names = [];
  try {
    names = await readdir(path.join(dir, "actions"));
  } catch (error) {
    if (error.code === "ENOENT") return [];
    throw error;
  }
  return names
    .filter((name) => MONTH.test(name))
    .sort()
    .map((id) => ({ id, file: `${id}/log.jsonl` }));
}

export async function readRecentActions(dir, limit) {
  const months = [...await monthShards(dir)].sort((left, right) => left.id.localeCompare(right.id));
  const collected = [];
  for (let i = months.length - 1; i >= 0 && collected.length < limit; i -= 1) {
    const rows = await readJournal(path.join(dir, "actions", months[i].file));
    const need = limit - collected.length;
    collected.unshift(...rows.slice(-need));
  }
  return collected;
}

export async function readAgent(file) {
  try {
    return await readFile(file, "utf8");
  } catch (error) {
    if (error.code === "ENOENT") return "";
    throw error;
  }
}

export async function addAgentNote(dir, text, now = new Date()) {
  const note = scrub(text).trim();
  if (!note) throw new Error("An agent note needs text.");
  const file = memoryPaths(dir).agent;
  const existing = (await readAgent(file)).trim();
  const block = `## ${now.toISOString()}\n\n${note}\n`;
  const next = existing
    ? `${existing}\n\n${block}`
    : `# Agent memory\n\nLocal notes for the agent that runs this harness.\n\n${block}`;
  await mkdir(path.dirname(file), { recursive: true });
  await writeFile(file, next, "utf8");
  await ensureRootIndex(dir);
  return next;
}

function when(at) {
  if (!at) return "(undated)";
  const date = new Date(at);
  if (Number.isNaN(date.getTime())) return String(at);
  return formatWarsaw(date);
}

export function formatActions(rows, limit) {
  const slice = rows.slice(-limit);
  if (slice.length === 0) return ["## Actions", "", "(none)", ""];
  const lines = ["## Actions", ""];
  for (const row of slice) {
    const env = row.environment ? ` ${row.environment}` : "";
    const failed = row.ok === false ? " failed" : "";
    lines.push(`- ${when(row.at)} ${row.kind || "note"}${env}${failed}: ${row.summary || ""}`);
    if (row.ref) lines.push(`  ${row.ref}`);
  }
  lines.push("");
  return lines;
}

export function formatDecisions(rows, limit) {
  const slice = rows.slice(-limit);
  if (slice.length === 0) return ["## Decisions", "", "(none)", ""];
  const lines = ["## Decisions", ""];
  for (const row of slice) {
    const env = row.environment ? ` ${row.environment}` : "";
    lines.push(`- ${when(row.at)} ${row.topic}${env}: ${row.title}`);
    lines.push(`  ${row.decision}`);
    lines.push(`  because ${row.because}`);
  }
  lines.push("");
  return lines;
}

export async function showMemory(dir, limit) {
  const files = memoryPaths(dir);
  const [actions, decisions, agent] = await Promise.all([
    readRecentActions(dir, limit),
    readJournal(files.decisions),
    readAgent(files.agent),
  ]);
  const lines = [
    ...formatActions(actions, limit),
    ...formatDecisions(decisions, limit),
    "## Agent",
    "",
    agent.trim() || "(none)",
    "",
  ];
  return lines.join("\n");
}
