import { execFile } from "node:child_process";
import { readFile } from "node:fs/promises";
import { promisify } from "node:util";
import { expandHome } from "./dig.mjs";
import { compareTs, messageText, slackTs } from "./slack.mjs";

const execFileAsync = promisify(execFile);

// Where the Slack poller reads messages from is a choice, kept in
// config/slack.json, so the harness does not have to know any one company's
// tooling.
//
//   { "source": "token" }
//       The Slack API, as the owner of SLACK_TOKEN. The default when the file is
//       absent and SLACK_TOKEN is set.
//
//   { "enabled": false }
//       Slack is off: the poller will not run and the dashboard shows no Slack
//       panel, whether or not SLACK_TOKEN is set.
//
//   { "source": "command", "command": "my-slack-reader", "args": ["--recent"],
//     "timeoutSeconds": 60 }
//       Any program that prints recent messages and exits. The harness runs it
//       with exactly this command and these arguments (no shell), closes its
//       stdin, and reads its output. It never learns what is behind it.
//
// What the program prints is JSON, either one array or one object per line:
//
//   { "channel": "D01ABC",          required: any stable id for the conversation
//     "ts": "1700000000.000100",    required: Slack-style seconds.fraction ...
//     "time": "2026-11-25T10:00Z",  ... or an ISO time here instead
//     "text": "prod looks slow",    required (a message with no text is skipped)
//     "user": "alex",               optional: who wrote it
//     "channelName": "#oncall",     optional
//     "direct": true,               optional: a direct message, not a channel
//     "permalink": "https://...",   optional: shown in the draft
//     "thread_ts": "1700000000.0" } optional
//
// The program decides which messages matter (direct messages, mentions); every
// message it prints is eligible for a draft. A message is drafted once: the
// poller keeps a cursor per conversation, and the first poll only sets cursors.

// A name on PATH or an absolute path. Anything a shell would read as syntax is
// out, and so is a leading "-", which a program would take for an option.
const COMMAND = /^(?:\/|[A-Za-z0-9_])[A-Za-z0-9_./-]*$/;
const SOURCES = ["token", "command"];
const TS = /^\d{1,12}\.\d{1,9}$/;
export const MAX_MESSAGES = 500;
const MAX_OUTPUT_BYTES = 4 * 1024 * 1024;
const DEFAULT_TIMEOUT_SECONDS = 60;

// The config, or null when there is none (the token is then used if set). Slack
// turned off in the file is { source: "off" }, which is not the same as no file:
// it wins over a token. A file that exists but is wrong throws, saying what to fix.
export async function loadSlackConfig(file) {
  let raw;
  try {
    raw = await readFile(file, "utf8");
  } catch (error) {
    if (error?.code === "ENOENT") return null;
    throw error;
  }
  let value;
  try {
    value = JSON.parse(raw);
  } catch {
    throw new Error(`${file} is not valid JSON.`);
  }
  return normalizeSlackConfig(value);
}

export function normalizeSlackConfig(value) {
  if (!value || typeof value !== "object" || Array.isArray(value)) throw new Error("slack config must be an object.");
  if (value.enabled === false) return { source: "off" };
  const source = value.source ?? (value.command ? "command" : "token");
  if (!SOURCES.includes(source)) throw new Error(`slack config "source" must be one of: ${SOURCES.join(", ")}.`);
  if (source === "token") return { source: "token" };
  const command = expandHome(String(value.command ?? "").trim());
  if (!COMMAND.test(command)) throw new Error('slack config needs "command": the program that prints messages, such as "my-slack-reader" (a name or path, no spaces or shell characters).');
  const args = value.args ?? [];
  if (!Array.isArray(args) || args.some((arg) => typeof arg !== "string" || /[\0\n]/.test(arg))) throw new Error('slack config "args" must be a list of strings.');
  const seconds = value.timeoutSeconds ?? DEFAULT_TIMEOUT_SECONDS;
  if (!Number.isFinite(seconds) || seconds < 1 || seconds > 300) throw new Error('slack config "timeoutSeconds" must be between 1 and 300.');
  return { source: "command", command, args, timeoutMs: Math.round(seconds * 1000) };
}

function normalizeTs(row, index) {
  if (typeof row.ts === "string" && TS.test(row.ts)) return row.ts;
  const when = row.time ?? row.at;
  if (typeof when === "string" && when.trim()) {
    const date = new Date(when);
    if (!Number.isNaN(date.getTime())) return slackTs(date);
  }
  throw new Error(`Slack reader message ${index + 1} needs "ts" (seconds.fraction) or "time" (an ISO date).`);
}

function optionalString(value, max) {
  return typeof value === "string" && value.trim() ? value.trim().slice(0, max) : "";
}

function normalizeMessage(row, index) {
  if (!row || typeof row !== "object" || Array.isArray(row)) throw new Error(`Slack reader message ${index + 1} is not an object.`);
  const channel = optionalString(row.channel, 200);
  if (!channel) throw new Error(`Slack reader message ${index + 1} needs "channel".`);
  if (typeof row.text !== "string") throw new Error(`Slack reader message ${index + 1} needs "text".`);
  const ts = normalizeTs(row, index);
  const message = { type: "message", ts, text: row.text.slice(0, 4000) };
  const user = optionalString(row.user, 100);
  if (user) message.user = user;
  const threadTs = optionalString(row.thread_ts ?? row.threadTs, 40);
  if (TS.test(threadTs)) message.thread_ts = threadTs;
  // A link is shown to a person, so only a web link is kept.
  const permalink = optionalString(row.permalink, 500);
  if (permalink) {
    try {
      if (/^https?:$/.test(new URL(permalink).protocol)) message.permalink = permalink;
    } catch {
      // Not a URL: left out.
    }
  }
  return {
    conversation: { id: channel, name: optionalString(row.channelName, 100), is_im: row.direct === true },
    message,
  };
}

// The program's output as normalized messages. Strict on purpose: a reader that
// prints something the poller cannot use should fail loudly, not draft nothing.
export function parseReaderOutput(stdout) {
  const text = String(stdout ?? "").trim();
  if (!text) return [];
  let rows;
  if (text.startsWith("[")) {
    try {
      rows = JSON.parse(text);
    } catch {
      throw new Error("The Slack reader printed a JSON array that does not parse.");
    }
  } else {
    rows = text.split("\n").filter((line) => line.trim()).map((line, index) => {
      try {
        return JSON.parse(line);
      } catch {
        throw new Error(`Slack reader output line ${index + 1} is not JSON.`);
      }
    });
  }
  if (!Array.isArray(rows)) throw new Error("The Slack reader must print a JSON array or one JSON object per line.");
  if (rows.length > MAX_MESSAGES) throw new Error(`The Slack reader printed ${rows.length} messages; the limit is ${MAX_MESSAGES}.`);
  return rows.map(normalizeMessage);
}

async function runReader(config, execImpl = execFileAsync) {
  try {
    const pending = execImpl(config.command, config.args, {
      timeout: config.timeoutMs,
      maxBuffer: MAX_OUTPUT_BYTES,
      encoding: "utf8",
    });
    // Nobody is at a keyboard when this runs: a reader that stops to ask
    // something sees end-of-input instead of waiting until the timeout.
    pending.child?.stdin?.end();
    const { stdout } = await pending;
    return stdout ?? "";
  } catch (error) {
    if (error?.killed && error?.signal) throw new Error(`The Slack reader timed out after ${Math.round(config.timeoutMs / 1000)}s.`);
    if (error?.code === "ENOENT") throw new Error(`The Slack reader "${config.command}" was not found.`);
    const detail = String(error?.stderr || error?.message || error).trim().split("\n")[0].slice(0, 200);
    throw new Error(`The Slack reader failed: ${detail}`);
  }
}

// A source for the poller (see tokenSource in slack.mjs). The program is run
// once per poll and its messages are grouped by conversation.
export function commandSource(config, options = {}) {
  let grouped = null;
  const load = async () => {
    if (grouped) return grouped;
    const messages = parseReaderOutput(await runReader(config, options.execImpl));
    grouped = new Map();
    for (const { conversation, message } of messages) {
      if (!grouped.has(conversation.id)) grouped.set(conversation.id, { conversation, messages: new Map() });
      grouped.get(conversation.id).messages.set(message.ts, message);
    }
    return grouped;
  };
  const sorted = (entry) => [...entry.messages.values()].sort((left, right) => compareTs(left.ts, right.ts));
  return {
    kind: "command",
    // Cursors belong to one reader: a different program starts afresh.
    async identify() {
      return { userId: `command:${config.command}` };
    },
    async conversations() {
      return [...(await load()).values()].map((entry) => entry.conversation);
    },
    async messagesSince(conversation, oldest) {
      const entry = (await load()).get(conversation.id);
      return entry ? sorted(entry).filter((message) => compareTs(message.ts, oldest) > 0) : [];
    },
    // A conversation seen for the first time is marked at its newest message,
    // so what the reader prints later is drafted and what it printed now is not.
    initialCursor(conversation, nowTs) {
      const entry = grouped?.get(conversation.id);
      const newest = entry ? sorted(entry).at(-1)?.ts : "";
      return newest || nowTs;
    },
    keep: (message) => Boolean(messageText(message).trim()),
  };
}
