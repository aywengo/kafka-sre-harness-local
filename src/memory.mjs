import { createHash } from "node:crypto";
import { access, appendFile, mkdir, readdir, readFile, rename, writeFile } from "node:fs/promises";
import path from "node:path";
import { summarize } from "./llm.mjs";
import { formatWarsaw } from "./time.mjs";

const PEM = /-----BEGIN [A-Z0-9 ]{1,40}-----[\s\S]*?-----END [A-Z0-9 ]{1,40}-----/g;
const SECRET_FLAG = /(--(?:token|password|kubeconfig|client-key|client-certificate)\s*(?:=|\s+)\s*)(\S+)/gi;
const WEBHOOK = /https?:\/\/\S*(?:hooks\.slack\.com|webhook\.office\.com|outlook\.office\.com\/webhook)\S*/gi;
const SLACK_TOKEN = /\bxox[baprs]-[A-Za-z0-9-]+\b/g;
const MONTH = /^\d{4}-\d{2}$/;
const FLAG_KINDS = new Set(["gap", "wrong", "skill"]);
const SKILL_NAME = /^[a-z0-9]+(?:-[a-z0-9]+)*$/;
const PROTECTED_SKILLS = new Set([
  "kafka-sre",
  "strimzi-health",
  "consumer-lag",
  "schema-change",
  "incident-triage",
  "loops",
  "knowledge-base",
  "runbooks",
  "no-ai-slop",
]);

const TOPICS = {
  architecture: "architecture",
  infra: "infra",
  infrastructure: "infra",
};

const ROOT_INDEX = {
  actions: "actions/index.json",
  decisions: "decisions.jsonl",
  agent: "agent.md",
  flags: "flags.jsonl",
  acks: "acks.jsonl",
  proposals: "proposals/",
};

// Remove what must never be stored or shared: PEM blocks, credential flags,
// webhook URLs, Slack tokens. No length limit; each caller picks its own.
export function redactSecrets(value) {
  return String(value ?? "")
    .replace(PEM, "[redacted]")
    .replace(SECRET_FLAG, "$1[redacted]")
    .replace(WEBHOOK, "[redacted]")
    .replace(SLACK_TOKEN, "[redacted]");
}

// For the short single-line fields of the logs: redacted, and cut at 400.
export function scrub(value) {
  return redactSecrets(value).slice(0, 400);
}

// Free text a person writes (a note, a flag's detail) is allowed to be longer
// than a log field. It used to go through scrub() and lose everything past 400
// characters without saying so.
export const MAX_FREE_TEXT = 2000;

export function memoryPaths(dir) {
  return {
    index: path.join(dir, "index.json"),
    actionsIndex: path.join(dir, "actions", "index.json"),
    decisions: path.join(dir, "decisions.jsonl"),
    agent: path.join(dir, "agent.md"),
    flags: path.join(dir, "flags.jsonl"),
    acks: path.join(dir, "acks.jsonl"),
    digests: path.join(dir, "digests.json"),
    proposals: path.join(dir, "proposals"),
  };
}

function slug(value) {
  return scrub(value)
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-+|-+$/g, "")
    .slice(0, 48) || "note";
}

function flagId(kind, title, now) {
  const stamp = now.toISOString().replace(/[:.]/g, "-");
  return `${stamp}-${kind}-${slug(title)}`.slice(0, 120);
}

async function writeJournal(file, rows) {
  await mkdir(path.dirname(file), { recursive: true });
  const tmp = `${file}.tmp`;
  await writeFile(tmp, `${rows.map((row) => JSON.stringify(row)).join("\n")}${rows.length ? "\n" : ""}`, "utf8");
  await rename(tmp, file);
}

export async function appendFlag(dir, fields, now = new Date()) {
  const kind = String(fields.kind || "").trim().toLowerCase();
  if (!FLAG_KINDS.has(kind)) throw new Error("A flag kind is gap, wrong, or skill.");
  const title = scrub(fields.title || "").trim();
  const detail = redactSecrets(fields.detail || "").trim().slice(0, MAX_FREE_TEXT);
  if (!title || !detail) throw new Error("A flag needs --title and --detail.");
  const entry = {
    id: flagId(kind, title, now),
    at: now.toISOString(),
    kind,
    title,
    detail,
    status: "open",
    proposal: "",
    environment: scrub(fields.environment || ""),
  };
  await appendLine(memoryPaths(dir).flags, entry);
  await ensureRootIndex(dir);
  return entry;
}

function skillTarget(kind, title) {
  const name = slug(title);
  // One shared tree, linked from .claude/skills and .pi/skills, so a skill is
  // available to every supported harness the moment it is accepted.
  void kind;
  return `skills/${name}`;
}

// A skill's front matter is YAML, and a title like "Finding: broker-0" has a
// colon and a space in it, which an unquoted YAML value cannot. The description
// is written as a quoted string, which is valid for any title.
export const DRAFT_LINE = "Status: DRAFT. Replace the steps with a real procedure and the description with when to use this skill, then delete this line. `memory accept` refuses a draft.";

function proposalMarkdown(flag, body, target, draft) {
  const name = path.basename(target);
  const description = scrub(flag.title).slice(0, 200);
  const steps = body.trim() || flag.detail;
  return [
    "---",
    `name: ${name}`,
    `description: ${JSON.stringify(description)}`,
    "---",
    "",
    `# ${flag.title}`,
    "",
    `Target: ${target}`,
    `Flag: ${flag.id}`,
    `Kind: ${flag.kind}`,
    ...(draft ? [DRAFT_LINE] : []),
    "",
    "## Steps",
    "",
    steps,
    "",
  ].join("\n");
}

async function proposalBody(flag, actions, options) {
  const packet = [
    `Flag kind: ${flag.kind}`,
    `Title: ${flag.title}`,
    `Detail: ${flag.detail}`,
    "Recent actions:",
    ...actions.slice(-5).map((row) => `- ${row.at} ${row.kind} ${row.environment}: ${row.summary}`),
    "Restate only the gap or skill idea as short steps. Do not invent kubectl flags or commands.",
  ].join("\n");
  if (options.noLlm) {
    return {
      draft: true,
      text: [
        `1. Record what was missing or wrong: ${flag.detail}`,
        "2. Confirm the facts against a tool result before quoting them.",
        "3. Keep the procedure in this skill after the operator accepts the proposal.",
      ].join("\n"),
    };
  }
  const model = await summarize(packet, options.llm ?? {});
  if (model.used && model.text.trim()) return { draft: false, text: model.text.trim() };
  return {
    draft: true,
    text: [
      `1. Record what was missing or wrong: ${flag.detail}`,
      "2. Confirm the facts against a tool result before quoting them.",
      `3. Model was unused (${model.reason || "skipped"}).`,
    ].join("\n"),
  };
}

export async function curateFlags(dir, options = {}) {
  const files = memoryPaths(dir);
  const flags = await readJournal(files.flags);
  const actions = await readRecentActions(dir, 20);
  const now = options.now ?? new Date();
  const created = [];
  // At most this many flags per call: each is a model call, and a page waiting on
  // them should not wait on all of them at once. The rest stay open for the next call.
  const limit = Number.isFinite(options.limit) ? options.limit : Infinity;
  await mkdir(files.proposals, { recursive: true });
  for (let i = 0; i < flags.length; i += 1) {
    const flag = flags[i];
    if (flag.status !== "open") continue;
    if (created.length >= limit) break;
    const target = skillTarget(flag.kind, flag.title);
    const { text, draft } = await proposalBody(flag, actions, options);
    const markdown = proposalMarkdown(flag, text, target, draft);
    const proposalFile = path.join(files.proposals, `${flag.id}.md`);
    await writeFile(proposalFile, markdown, "utf8");
    flags[i] = { ...flag, status: "proposed", proposal: `${flag.id}.md`, curatedAt: now.toISOString() };
    created.push({ id: flag.id, file: proposalFile, target, draft });
  }
  await writeJournal(files.flags, flags);
  await ensureRootIndex(dir);
  return created;
}

export function parseProposalTarget(markdown) {
  const match = String(markdown).match(/^Target:\s*((?:\.claude\/|\.pi\/)?skills\/[a-z0-9]+(?:-[a-z0-9]+)*)\s*$/m);
  return match ? match[1] : "";
}

export async function acceptProposal(dir, id, options = {}) {
  const proposalId = String(id || "").trim();
  if (!proposalId) throw new Error("memory accept needs a proposal id.");
  if (proposalId.includes("/") || proposalId.includes("..") || proposalId.includes("\\")) {
    throw new Error("Proposal id is invalid.");
  }
  const files = memoryPaths(dir);
  const proposalPath = path.join(files.proposals, `${proposalId}.md`);
  const markdown = await readFile(proposalPath, "utf8");
  // Proposals written before the skills were shared name .claude/skills or
  // .pi/skills, which are links to skills/, so they are accepted into skills/.
  const target = parseProposalTarget(markdown).replace(/^\.(?:claude|pi)\//, "");
  if (!target) throw new Error("Proposal is missing a Target under skills/.");
  // Placeholder steps are not a procedure. Accepting them would add a skill that
  // looks real and says nothing, so the draft line has to be dealt with first.
  if (/^Status: DRAFT/m.test(markdown) && !options.force) {
    throw new Error(`Proposal ${proposalId} is still a draft: edit memory/proposals/${proposalId}.md (the steps, and a description that says when to use the skill), delete its "Status: DRAFT" line, then accept it. --force accepts it as it is.`);
  }
  const parts = target.split("/");
  const name = parts[1];
  if (parts[0] !== "skills" || parts.length !== 2 || !SKILL_NAME.test(name)) {
    throw new Error("Proposal target is invalid.");
  }
  if (PROTECTED_SKILLS.has(name)) {
    throw new Error(`Refusing to overwrite protected skill ${name}.`);
  }
  const repoRoot = options.repoRoot || path.resolve(dir, "..");
  const skillDir = path.resolve(repoRoot, target);
  const skillsRoot = path.resolve(repoRoot, "skills");
  if (!skillDir.startsWith(`${skillsRoot}${path.sep}`)) {
    throw new Error("Proposal target is outside the skill trees.");
  }
  try {
    await access(skillDir);
    throw new Error(`Skill ${name} already exists.`);
  } catch (error) {
    if (error.message?.includes("already exists")) throw error;
    if (error.code !== "ENOENT") throw error;
  }
  await mkdir(skillDir, { recursive: true });
  await writeFile(path.join(skillDir, "SKILL.md"), markdown, "utf8");
  const flags = await readJournal(files.flags);
  let found = false;
  for (let i = 0; i < flags.length; i += 1) {
    if (flags[i].id !== proposalId && flags[i].proposal !== `${proposalId}.md`) continue;
    flags[i] = { ...flags[i], status: "accepted", acceptedAt: (options.now ?? new Date()).toISOString() };
    found = true;
  }
  if (found) await writeJournal(files.flags, flags);
  await ensureRootIndex(dir);
  return { target, skillDir };
}

// Close a flag without making a skill of it: a proposal nobody wants, or a note
// that was only ever for the person who raised it. The flag stays in the journal
// as dismissed, and its proposal file is moved aside, not deleted.
export async function dismissFlag(dir, id, options = {}) {
  const flagId = String(id || "").trim();
  if (!flagId) throw new Error("memory dismiss needs a flag or proposal id.");
  if (flagId.includes("/") || flagId.includes("..") || flagId.includes("\\")) throw new Error("Flag id is invalid.");
  const files = memoryPaths(dir);
  const now = options.now ?? new Date();
  const flags = await readJournal(files.flags);
  const index = flags.findIndex((row) => row.id === flagId || row.proposal === `${flagId}.md`);
  const moveProposal = async (name) => {
    const dismissedDir = path.join(files.proposals, "dismissed");
    await mkdir(dismissedDir, { recursive: true });
    try {
      await rename(path.join(files.proposals, name), path.join(dismissedDir, name));
      return true;
    } catch (error) {
      if (error.code === "ENOENT") return false;
      throw error;
    }
  };
  if (index === -1) {
    // A proposal file with no flag behind it (written by hand) can still be put aside.
    if (await moveProposal(`${flagId}.md`)) return { id: flagId, status: "dismissed", at: now.toISOString() };
    throw new Error(`No flag or proposal "${flagId}".`);
  }
  const flag = flags[index];
  if (flag.status === "accepted") throw new Error("That flag was already accepted into a skill, so it cannot be dismissed.");
  if (flag.status === "dismissed") throw new Error("That flag is already dismissed.");
  if (flag.proposal) await moveProposal(flag.proposal);
  flags[index] = { ...flag, status: "dismissed", dismissedAt: now.toISOString() };
  await writeJournal(files.flags, flags);
  await ensureRootIndex(dir);
  return flags[index];
}

export async function listOpenFlags(dir) {
  return (await readJournal(memoryPaths(dir).flags)).filter((row) => row.status === "open" || row.status === "proposed");
}

export async function listPendingProposals(dir) {
  const files = memoryPaths(dir);
  let names = [];
  try {
    names = await readdir(files.proposals);
  } catch (error) {
    if (error.code === "ENOENT") return [];
    throw error;
  }
  const pending = [];
  for (const name of names.sort().reverse()) {
    if (!name.endsWith(".md")) continue;
    const text = await readFile(path.join(files.proposals, name), "utf8");
    const flags = await readJournal(files.flags);
    const flag = flags.find((row) => row.proposal === name || `${row.id}.md` === name);
    if (flag && flag.status === "accepted") continue;
    pending.push({
      id: name.replace(/\.md$/, ""),
      file: name,
      target: parseProposalTarget(text),
      title: (text.match(/^#\s+(.+)$/m) || [])[1] || name,
    });
  }
  return pending;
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
  // Which loop wrote this and what it checked, when it was a loop. Left out
  // otherwise, so older readers and older rows are unaffected.
  if (fields.schedule) entry.schedule = scrub(String(fields.schedule));
  if (fields.check) entry.check = scrub(String(fields.check));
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

// Every action at or after a time, oldest first. The log is kept by UTC month, so this
// reads the months from that one to the newest and keeps the rows that are late enough.
export async function readActionsSince(dir, sinceIso) {
  const since = Date.parse(sinceIso);
  if (!Number.isFinite(since)) throw new Error("readActionsSince needs a time.");
  const firstMonth = new Date(since).toISOString().slice(0, 7);
  const months = [...await monthShards(dir)].filter((shard) => shard.id >= firstMonth).sort((left, right) => left.id.localeCompare(right.id));
  const rows = [];
  for (const shard of months) rows.push(...await readJournal(path.join(dir, "actions", shard.file)));
  return rows.filter((row) => Date.parse(row.at) >= since);
}

// agent.md is "## <timestamp>" blocks under a title, or "## <timestamp> [environment]".
// Return the blocks.
export function parseAgentNotes(markdown) {
  return String(markdown ?? "")
    .split(/^## /m)
    .slice(1)
    .map((block) => {
      const newline = block.indexOf("\n");
      const header = (newline === -1 ? block : block.slice(0, newline)).trim();
      const text = newline === -1 ? "" : block.slice(newline + 1).trim();
      // "<time>" or "<time> [environment]"
      const match = /^(\S+)(?:\s+\[([^\]]+)\])?$/.exec(header);
      return { at: match ? match[1] : header, environment: match?.[2] ?? "", text };
    })
    .filter((note) => note.text);
}

export async function readAgent(file) {
  try {
    return await readFile(file, "utf8");
  } catch (error) {
    if (error.code === "ENOENT") return "";
    throw error;
  }
}

// A note is kept in agent.md under a timestamp heading. A note about one
// environment has its name after the timestamp, "## <time> [stg]", and goes along
// only with that environment's causes; one without a name applies to all.
const NOTE_ENVIRONMENT = /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/;

export async function addAgentNote(dir, text, now = new Date(), options = {}) {
  const note = redactSecrets(text).trim().slice(0, MAX_FREE_TEXT);
  if (!note) throw new Error("An agent note needs text.");
  const environment = String(options.environment ?? "").trim();
  if (environment && !NOTE_ENVIRONMENT.test(environment)) throw new Error("A note's environment is a name of letters, digits, dots, dashes or underscores.");
  const file = memoryPaths(dir).agent;
  const existing = (await readAgent(file)).trim();
  const block = `## ${now.toISOString()}${environment ? ` [${environment}]` : ""}\n\n${note}\n`;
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

export function formatFlags(rows, limit) {
  const slice = rows.filter((row) => row.status === "open" || row.status === "proposed").slice(-limit);
  if (slice.length === 0) return ["## Flags", "", "(none)", ""];
  const lines = ["## Flags", ""];
  for (const row of slice) {
    lines.push(`- ${when(row.at)} ${row.status} ${row.kind}: ${row.title}`);
    lines.push(`  ${row.id}`);
    if (row.detail) lines.push(`  ${row.detail}`);
  }
  lines.push("");
  return lines;
}

export function formatProposals(rows) {
  if (rows.length === 0) return ["## Proposals", "", "(none)", ""];
  const lines = ["## Proposals", ""];
  for (const row of rows) {
    lines.push(`- ${row.id}${row.target ? ` → ${row.target}` : ""}: ${row.title}`);
  }
  lines.push("");
  return lines;
}

export async function showMemory(dir, limit) {
  const files = memoryPaths(dir);
  const [actions, decisions, agent, flags, proposals] = await Promise.all([
    readRecentActions(dir, limit),
    readJournal(files.decisions),
    readAgent(files.agent),
    readJournal(files.flags),
    listPendingProposals(dir),
  ]);
  const lines = [
    ...formatActions(actions, limit),
    ...formatDecisions(decisions, limit),
    ...formatFlags(flags, limit),
    ...formatProposals(proposals),
    "## Agent",
    "",
    agent.trim() || "(none)",
    "",
  ];
  return lines.join("\n");
}

// Acknowledgements: "this problem in this environment is known, here is why".
// An acknowledged cause still shows, greyed, but stops counting toward an
// environment's warning colour. Every acknowledgement expires (7 days by
// default), so a known problem cannot be hidden forever by being forgotten.
// The journal is append-only: lifting one is a new "unack" line, not an edit.
export const ACK_DAYS_DEFAULT = 7;
const ACK_DAYS_MAX = 30;

export async function appendAck(dir, fields, now = new Date()) {
  const environment = scrub(fields.environment || "").trim();
  const key = String(fields.key || "").trim();
  if (!environment) throw new Error("An acknowledgement needs an environment.");
  if (!key) throw new Error("An acknowledgement needs a cause.");
  const action = fields.action === "unack" ? "unack" : "ack";
  const entry = { at: now.toISOString(), action, environment, key, by: scrub(fields.by || "").trim() };
  if (action === "ack") {
    const reason = scrub(fields.reason || "").trim();
    if (!reason) throw new Error("An acknowledgement needs a reason.");
    const days = fields.days == null || fields.days === "" ? ACK_DAYS_DEFAULT : Number(fields.days);
    if (!Number.isFinite(days) || days <= 0 || days > ACK_DAYS_MAX) {
      throw new Error(`An acknowledgement lasts 1 to ${ACK_DAYS_MAX} days.`);
    }
    entry.reason = reason;
    entry.label = scrub(fields.label || "").trim().slice(0, 300);
    entry.until = new Date(now.getTime() + days * 86_400_000).toISOString();
  }
  await appendLine(memoryPaths(dir).acks, entry);
  await ensureRootIndex(dir);
  return entry;
}

// The acknowledgements in force now: the latest line per environment and cause,
// when that line is an ack that has not expired.
export async function listActiveAcks(dir, now = new Date()) {
  const latest = new Map();
  for (const row of await readJournal(memoryPaths(dir).acks)) {
    if (!row?.environment || !row?.key) continue;
    latest.set(`${row.environment}\u0000${row.key}`, row);
  }
  return [...latest.values()].filter((row) => row.action === "ack" && Date.parse(row.until) > now.getTime());
}

// A digest is a model's short brief of what is recorded about one environment. It
// is kept with a hash of the records it was written from, so it can be told apart
// from one that no longer matches them: a note added since makes it out of date,
// and an out-of-date brief is never handed on as if it were current.
export function digestSourceHash({ decisions = [], notes = [] }) {
  const canonical = JSON.stringify({
    d: decisions.map((row) => [row.at ?? "", row.environment ?? "", row.title ?? "", row.decision ?? "", row.because ?? ""]),
    n: notes.map((row) => [row.at ?? "", row.environment ?? "", row.text ?? ""]),
  });
  return createHash("sha256").update(canonical).digest("hex").slice(0, 16);
}

export async function readDigests(dir) {
  try {
    const value = JSON.parse(await readFile(memoryPaths(dir).digests, "utf8"));
    return value && typeof value === "object" && !Array.isArray(value) ? value : {};
  } catch {
    return {};
  }
}

export async function writeDigest(dir, environment, { text, sourceHash, model = "", now = new Date() }) {
  const clean = redactSecrets(text).trim().slice(0, 1500);
  if (!clean) throw new Error("A digest needs text.");
  if (!environment || typeof environment !== "string") throw new Error("A digest is for one environment.");
  const digests = await readDigests(dir);
  digests[environment] = { at: now.toISOString(), text: clean, sourceHash, model: String(model).slice(0, 80) };
  const file = memoryPaths(dir).digests;
  await mkdir(path.dirname(file), { recursive: true });
  const tmp = `${file}.tmp`;
  await writeFile(tmp, `${JSON.stringify(digests, null, 2)}\n`, "utf8");
  await rename(tmp, file);
  return digests[environment];
}

// Rewrite the notes file from a list of notes ({ at, environment, text }), in the
// order given. Used when notes are tidied: merged or removed. Each is scrubbed and
// bounded like a note added one at a time.
export async function writeAgentNotes(dir, notes) {
  const blocks = [];
  for (const note of notes) {
    const text = redactSecrets(note.text).trim().slice(0, MAX_FREE_TEXT);
    if (!text) throw new Error("A note needs text.");
    const environment = String(note.environment ?? "").trim();
    if (environment && !NOTE_ENVIRONMENT.test(environment)) throw new Error("A note's environment is a name of letters, digits, dots, dashes or underscores.");
    blocks.push(`## ${note.at}${environment ? ` [${environment}]` : ""}\n\n${text}\n`);
  }
  const file = memoryPaths(dir).agent;
  const next = `# Agent memory\n\nLocal notes for the agent that runs this harness.\n\n${blocks.join("\n")}`;
  await mkdir(path.dirname(file), { recursive: true });
  const tmp = `${file}.tmp`;
  await writeFile(tmp, next, "utf8");
  await rename(tmp, file);
  return blocks.length;
}
