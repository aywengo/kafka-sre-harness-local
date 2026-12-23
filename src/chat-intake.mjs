// Alert intake from a chat channel over outbound connections. This is the part
// no chat product owns: the config, the cursor, catch-up, confirmation at the
// source, and the list of what a person has to look at. An adapter (Slack is in
// slack-intake.mjs) supplies a channel that can be read forward from a position.
//
// Two rules carry the safety:
// - History decides what was processed. A live event only wakes the reader. The
//   cursor moves over a message after that message was handled, so a process
//   that dies at any point reads the message again.
// - A message is never evidence. Only an alert the provider's own API confirmed
//   reaches the shared occurrence store in webhooks.mjs. Everything else becomes
//   a row in the manual-review file, and no cluster is read for it.

import { randomBytes } from "node:crypto";
import { mkdir, readFile, rename, unlink, writeFile } from "node:fs/promises";
import path from "node:path";
import { confirmAlert, parseBaseUrl, parseNotification } from "./alert-sources.mjs";
import { acquireFileLock, FileLockTimeoutError } from "./lock.mjs";
import { parseSlackIntake, startSlackIntake } from "./slack-intake.mjs";
import { applyConfirmedAlert, loadWebhookConfig, oneLine } from "./webhooks.mjs";

const OFF_MISSING = "Chat intake is off. No chat intake config file was found. Copy config/chat-intake.example.json and set enabled to true.\n";
const OFF_DISABLED = "Chat intake is off. Set enabled to true in the chat intake config to connect.\n";
const ENV_PATTERN = /^[A-Z][A-Z0-9_]{0,63}$/;
// Variables that belong to the Slack draft poller, to outbound delivery, or to
// another feature. Intake never borrows one of them.
const FOREIGN_VARIABLES = new Set([
  "SLACK_TOKEN", "SLACK_REFRESH_TOKEN", "SLACK_WEBHOOK_URL", "TEAMS_WEBHOOK_URL", "EMAIL_TO",
  "JIRA_API_TOKEN", "JIRA_EMAIL", "LOCAL_LLM_API_KEY",
]);
const NOT_READ = " No cluster was read.";
const MAX_REVIEW_ROWS = 500;
const MAX_GAPS = 100;
// How long an announced message may be missing from the history before that is
// a gap. The cursor waits below it until then.
const ANNOUNCED_MS = 60_000;
const MAX_DONE = 5_000;
// A source that does not answer is asked again for this long. After that the
// message stays unverified and the cursor moves on.
const HOLD_MS = 60 * 60_000;

export const REASONS = Object.freeze({
  "wrong-publisher": "The message is not from the pinned publisher.",
  "wrong-workspace": "The message comes from another workspace.",
  "ambiguous-publisher": "The message matches more than one pinned publisher.",
  "thread-reply": "The message is a reply in a thread.",
  edited: "The message was edited after it was posted.",
  forwarded: "The message shares or quotes another message.",
  "unsupported-message": "The message type is not a notification.",
  "missing-alert-line": "The kafka-sre-alert line is missing, so the message names no exact alert. The default template of the provider has no such line.",
  "malformed-alert-line": "A kafka-sre-alert line does not have the exact format.",
  "conflicting-alert-lines": "Two kafka-sre-alert lines give one fingerprint different values.",
  "too-many-alerts": "The message has too many kafka-sre-alert lines.",
  "missing-incident-link": "The message has no PagerDuty incident link.",
  "several-incidents": "The message links to more than one PagerDuty incident.",
  "source-not-configured": "No provider API is configured for this integration.",
  "source-unavailable": "The provider API did not answer.",
  "source-refused": "The provider API refused the credential.",
  "source-redirected": "The provider API answered with a redirect, which is not followed.",
  "source-unreadable": "The provider API answer could not be read.",
  "not-at-source": "The provider API does not list this exact alert. That is not a resolution.",
  "ambiguous-at-source": "The provider API lists more than one alert for this fingerprint and start.",
  "suppressed-at-source": "The alert is silenced or inhibited at the provider.",
  "not-active-at-source": "The provider API does not report the alert as active.",
  "ambiguous-occurrence": "More than one stored occurrence matches this fingerprint and millisecond.",
  "no-match": "No local rule matches the alert.",
  ambiguous: "The local rules match more than one target.",
  "unknown-cluster": "The rule names a cluster that is not configured.",
  "namespace-not-configured": "The rule names a namespace that is not configured for that cluster.",
  "intake-failed": "The alert was confirmed, and the harness could not finish the triage or save it.",
});

export const GAP_REASONS = Object.freeze({
  "older-than-limit": "older than maxAgeHours, not read",
  "page-limit": "more messages than maxPages allows, not read",
  "announced-missing": "announced by the platform and not in its history, so it was deleted or could not be read",
});

function isObject(value) {
  return Boolean(value) && typeof value === "object" && !Array.isArray(value);
}

function wholeNumber(value, fallback, min, max, label) {
  if (value === undefined) return fallback;
  if (!Number.isInteger(value) || value < min || value > max) throw new Error(`Chat intake config ${label} must be ${min} to ${max}.`);
  return value;
}

// The name of a credential variable. The value itself never goes in the file,
// and a rejected entry is not echoed: it may be a pasted token.
export function credentialName(value, label) {
  if (typeof value !== "string" || !ENV_PATTERN.test(value)) throw new Error(`Chat intake config ${label} must be the name of an environment variable.`);
  if (FOREIGN_VARIABLES.has(value)) throw new Error(`Chat intake config ${label} names ${value}, which belongs to another feature. Use a separate variable.`);
  return value;
}

export function parseChatIntakeConfig(raw, webhookConfig) {
  if (!isObject(raw)) throw new Error("Chat intake config must be an object.");
  if (raw.enabled !== undefined && typeof raw.enabled !== "boolean") throw new Error("Chat intake config enabled must be true or false.");
  const integrations = new Map(webhookConfig.integrations.map((integration) => [integration.id, integration]));
  const sources = new Map();
  if (raw.sources !== undefined && !Array.isArray(raw.sources)) throw new Error("Chat intake config sources must be a list.");
  for (const [index, entry] of (raw.sources ?? []).entries()) {
    const label = `sources[${index}]`;
    if (!isObject(entry)) throw new Error(`Chat intake config ${label} must be an object.`);
    const integration = integrations.get(entry.integration);
    if (!integration) throw new Error(`Chat intake config ${label} names an integration that is not in the webhook config.`);
    if (sources.has(integration.id)) throw new Error(`Chat intake config ${label} repeats an integration.`);
    // An Alertmanager often has no login of its own. The other two always do.
    const tokenEnv = integration.provider === "alertmanager" && entry.tokenEnv === undefined
      ? ""
      : credentialName(entry.tokenEnv, `${label}.tokenEnv`);
    sources.set(integration.id, { baseUrl: parseBaseUrl(entry.baseUrl, `Chat intake config ${label}.baseUrl`), tokenEnv });
  }
  if (!isObject(raw.slack)) throw new Error("Chat intake config needs a slack section.");
  const slack = parseSlackIntake(raw.slack, { integrations, credentialName });
  // One value must not serve two purposes, so no name is used twice either.
  const taken = new Set([slack.appTokenEnv, slack.botTokenEnv]);
  const signing = new Set(webhookConfig.integrations.map((integration) => integration.secretEnv).filter(Boolean));
  for (const name of [...taken, ...[...sources.values()].map((source) => source.tokenEnv)]) {
    if (signing.has(name)) throw new Error(`Chat intake config names ${name}, which is a webhook signing secret. Use a separate variable.`);
  }
  for (const source of sources.values()) {
    if (taken.has(source.tokenEnv)) throw new Error(`Chat intake config names ${source.tokenEnv} for Slack and for a source. Use separate variables.`);
  }
  const catchUp = raw.catchUp ?? {};
  if (!isObject(catchUp)) throw new Error("Chat intake config catchUp must be an object.");
  return {
    enabled: raw.enabled === true,
    integrations,
    sources,
    slack,
    catchUp: {
      maxPages: wholeNumber(catchUp.maxPages, 10, 1, 50, "catchUp.maxPages"),
      maxAgeHours: wholeNumber(catchUp.maxAgeHours, 72, 1, 720, "catchUp.maxAgeHours"),
      everyMinutes: wholeNumber(catchUp.everyMinutes, 5, 1, 60, "catchUp.everyMinutes"),
    },
  };
}

async function readJson(file, empty, valid, label) {
  let text;
  try {
    text = await readFile(file, "utf8");
  } catch (error) {
    if (error.code === "ENOENT") return empty;
    throw new Error(`${label} could not be read.`);
  }
  try {
    const value = JSON.parse(text);
    if (isObject(value) && value.version === 1 && valid(value)) return value;
  } catch {
    // Reported below, without the text of the file.
  }
  throw new Error(`${label} could not be read. It was left as it is.`);
}

async function writeJson(file, value) {
  await mkdir(path.dirname(file), { recursive: true });
  const temp = `${file}.${process.pid}.${randomBytes(6).toString("hex")}.tmp`;
  try {
    await writeFile(temp, `${JSON.stringify(value, null, 1)}\n`, { encoding: "utf8", flag: "wx", mode: 0o600 });
    await rename(temp, file);
  } catch (error) {
    await unlink(temp).catch(() => {});
    throw error;
  }
}

const loadCursors = (file) => readJson(file, { version: 1, channels: {} }, (value) => isObject(value.channels), "Chat intake cursor file");
const loadReview = (file) => readJson(file, { version: 1, notifications: [] }, (value) => Array.isArray(value.notifications), "Chat intake review file");

// Remove control characters, so message text cannot move the cursor of a
// terminal or reverse what a person reads.
function plain(text) {
  // eslint-disable-next-line no-control-regex
  return text.replace(/[\u0000-\u001f\u007f-\u009f\u200e\u200f\u202a-\u202e\u2066-\u2069]/g, " ");
}

export function sleepFor(ms, signal) {
  return new Promise((resolve) => {
    if (signal?.aborted) return resolve();
    const done = () => {
      clearTimeout(timer);
      signal?.removeEventListener("abort", done);
      resolve();
    };
    const timer = setTimeout(done, ms);
    signal?.addEventListener("abort", done, { once: true });
  });
}

// channel, from an adapter:
//   key       a stable id for the cursor, such as "slack:T…:C…"
//   label     what a person reads
//   compare   order of two message ids
//   idAt      the message id that stands for an instant
//   before    the id just before another one
//   validId   whether a stored cursor has the right shape
//   page      ({ after, next }) => { notes, next }, one page of messages newer than after
// A note is { id, at, ignore } or { id, at, problem, integrationId, texts, preview }.
export function createIntake({
  config, clusterConfig, env, files, outbox, print,
  now = () => new Date(), sleep = sleepFor, signal, fetchImpl = globalThis.fetch, triage, execImpl, secrets = [],
}) {
  const hidden = secrets.filter((value) => typeof value === "string" && value.length >= 8);
  const clean = (text, max = 240) => {
    let out = String(text ?? "").slice(0, 8_000);
    for (const value of hidden) out = out.split(value).join("[redacted]");
    // A whole word that holds a link goes, however long the link is, and so does
    // an email address or a mention of a person.
    const words = plain(out).split(/\s+/).map((word) => {
      if (word.includes("://")) return "[link removed]";
      return word.includes("@") ? "[address removed]" : word;
    });
    return oneLine(words.join(" "), max);
  };
  const store = {
    clusterConfig,
    stateFile: files.occurrences,
    outbox,
    now,
    execImpl,
    triage,
    fetchImpl: async () => {
      throw new Error("Chat intake does not fetch URLs for a triage.");
    },
  };
  let cursors = null;
  let review = null;
  // When a source asked to be left alone, the time before which it is not asked
  // again, whatever wakes the reader.
  const notBefore = new Map();

  async function confirm(integration, ref) {
    if (now().getTime() < (notBefore.get(integration.id) ?? 0)) return { ok: false, reason: "source-unavailable", retry: true };
    const answer = await confirmAlert(integration, config.sources.get(integration.id), ref, { env, fetchImpl, signal });
    if (answer.waitMs > 0) notBefore.set(integration.id, now().getTime() + answer.waitMs);
    return answer;
  }

  async function saveGap(channel, gap) {
    const row = cursors.channels[channel.key];
    const same = row.gaps.find((item) => item.from === gap.from && item.reason === gap.reason);
    if (same) {
      if (same.to === gap.to) return;
      same.to = gap.to;
    } else {
      row.gaps = [...row.gaps, { ...gap, foundAt: now().toISOString() }].slice(-MAX_GAPS);
    }
    await writeJson(files.cursors, cursors);
    print(`gap ${channel.label} from ${gap.from} to ${gap.to}: ${GAP_REASONS[gap.reason]}. Check the channel by hand.\n`);
  }

  async function showUnverified(channel, note, index, reason, { ref, pending = false } = {}) {
    const id = `${channel.key}/${note.id}#${index}`;
    const known = review.notifications.find((row) => row.id === id);
    if (known && known.reason === reason && known.pending === pending) return known;
    const integration = config.integrations.get(note.integrationId);
    const row = {
      id,
      status: "unverified",
      channel: channel.label,
      messageId: note.id,
      messageAt: note.at,
      firstSeenAt: known?.firstSeenAt ?? now().toISOString(),
      reason,
      provider: integration?.provider ?? "",
      integrationId: integration?.id ?? "",
      alert: ref?.lookupId ?? "",
      preview: integration ? clean(note.preview) : "",
      pending,
    };
    review.notifications = [...review.notifications.filter((item) => item.id !== id), row].slice(-MAX_REVIEW_ROWS);
    await writeJson(files.review, review);
    print(`unverified ${channel.label} ${note.id}: ${REASONS[reason] ?? reason}${reason === "intake-failed" ? "" : NOT_READ}\n`);
    return row;
  }

  async function clearUnverified(channel, note, index) {
    const id = `${channel.key}/${note.id}#${index}`;
    if (!review.notifications.some((row) => row.id === id)) return;
    review.notifications = review.notifications.filter((row) => row.id !== id);
    await writeJson(files.review, review);
  }

  // Shown as unverified now, and tried again until HOLD_MS has passed since it
  // was first seen. Returns true while the cursor must wait for it.
  async function hold(channel, note, index, reason, ref) {
    const id = `${channel.key}/${note.id}#${index}`;
    const first = Date.parse(review.notifications.find((row) => row.id === id)?.firstSeenAt ?? "") || now().getTime();
    const waiting = now().getTime() - first < HOLD_MS;
    await showUnverified(channel, note, index, reason, { ref, pending: waiting });
    return waiting;
  }

  // Returns true when the message has to be handled again later.
  async function handle(channel, note) {
    if (note.ignore) return false;
    if (note.problem) {
      await showUnverified(channel, note, 0, note.problem);
      return false;
    }
    const integration = config.integrations.get(note.integrationId);
    const { refs, problem } = parseNotification(integration.provider, note.texts);
    if (problem) {
      await showUnverified(channel, note, 0, problem);
      return false;
    }
    let again = false;
    for (const [index, ref] of refs.entries()) {
      if (signal?.aborted) return true;
      // When one alert of a message is tried again, the others are not.
      const part = `${note.id}#${index}`;
      if (channel.done.has(part)) continue;
      channel.done.add(part);
      const later = async (reason) => {
        if (!await hold(channel, note, index, reason, ref)) return;
        channel.done.delete(part);
        again = true;
      };
      if (ref.problem) {
        await showUnverified(channel, note, index, ref.problem, { ref });
        continue;
      }
      const answer = await confirm(integration, ref);
      if (signal?.aborted) return true;
      if (!answer.ok) {
        if (answer.retry) await later(answer.reason);
        else await showUnverified(channel, note, index, answer.reason, { ref });
        continue;
      }
      let result;
      try {
        result = await applyConfirmedAlert(store, integration, { ...answer.alert, noticeId: `${channel.key}/${note.id}` });
      } catch {
        await later("intake-failed");
        continue;
      }
      if (result.action === "rejected") {
        await showUnverified(channel, note, index, result.reason, { ref });
        continue;
      }
      await clearUnverified(channel, note, index);
      const report = result.report ? ` report ${path.join(outbox, "webhooks", result.report)}` : "";
      print(`${result.action} ${channel.label} ${note.id}: ${integration.id} ${result.occurrenceId} provider status ${result.providerStatus}, verified recovery no.${report}\n`);
    }
    return again;
  }

  async function collect(channel, after) {
    const found = new Map();
    let next = "";
    for (let page = 0; page < config.catchUp.maxPages; page += 1) {
      const got = await channel.page({ after, next });
      for (const note of got.notes) if (channel.compare(note.id, after) > 0) found.set(note.id, note);
      next = got.next;
      if (!next) break;
    }
    const notes = [...found.values()].sort((left, right) => channel.compare(left.id, right.id));
    return { notes, complete: !next };
  }

  // Read everything after the cursor, oldest first. Returns "" when nothing is
  // open, "announced" when an announced message is not in the history yet, and
  // "held" when a message has to be tried again. A page that fails throws before
  // anything was handled, and the cursor has not moved.
  async function drain(channel) {
    const row = cursors.channels[channel.key];
    const oldest = now().getTime() - config.catchUp.maxAgeHours * 3_600_000;
    const floor = channel.idAt(new Date(oldest));
    // A quiet channel has an old cursor and no gap. What counts is when it was
    // last read to the end.
    if (channel.compare(row.cursor, floor) < 0 && !(Date.parse(row.readAt) >= oldest)) {
      await saveGap(channel, { from: row.cursor, to: floor, reason: "older-than-limit" });
      row.cursor = floor;
      await writeJson(files.cursors, cursors);
    }
    // An announced message can appear in the history after a newer one was
    // handled. The cursor goes back to just before it. What was handled in this
    // process is not handled again, and the occurrence store covers the rest.
    for (const id of channel.announced.keys()) {
      if (channel.done.has(id) || channel.compare(id, floor) <= 0) channel.announced.delete(id);
      else if (channel.compare(id, row.cursor) <= 0) {
        row.cursor = channel.before(id);
        await writeJson(files.cursors, cursors);
      }
    }
    let missing = false;
    const { notes, complete } = await collect(channel, row.cursor);
    if (!complete && notes.length > 0) await saveGap(channel, { from: row.cursor, to: notes[0].id, reason: "page-limit" });
    const seen = new Set(notes.map((note) => note.id));
    let stopAt = "";
    const stop = (id) => {
      if (!stopAt || channel.compare(id, stopAt) < 0) stopAt = id;
    };
    for (const [id, since] of channel.announced) {
      if (seen.has(id)) channel.announced.delete(id);
      else if (now().getTime() - since >= ANNOUNCED_MS) {
        channel.announced.delete(id);
        channel.done.add(id);
        await saveGap(channel, { from: id, to: id, reason: "announced-missing" });
      } else {
        missing = true;
        stop(id);
      }
    }
    for (const note of notes) {
      if (signal?.aborted) return "held";
      if (!channel.done.has(note.id)) {
        if (await handle(channel, note)) stop(note.id);
        else channel.done.add(note.id);
      }
      if (signal?.aborted) return "held";
      if (!stopAt || channel.compare(note.id, stopAt) < 0) {
        row.cursor = note.id;
        await writeJson(files.cursors, cursors);
      }
    }
    if (stopAt) return missing ? "announced" : "held";
    row.readAt = now().toISOString();
    await writeJson(files.cursors, cursors);
    for (const id of channel.done) {
      if (channel.done.size <= MAX_DONE) break;
      channel.done.delete(id);
    }
    return "";
  }

  // Load both files and give a new channel its first cursor: now. What was
  // posted before intake was turned on is not replayed.
  async function open(channels) {
    cursors = await loadCursors(files.cursors);
    review = await loadReview(files.review);
    for (const channel of channels) {
      channel.announced = new Map();
      channel.done = new Set();
      const row = cursors.channels[channel.key];
      if (isObject(row) && channel.validId(row.cursor)) {
        if (!Array.isArray(row.gaps)) row.gaps = [];
        continue;
      }
      if (row !== undefined) throw new Error("Chat intake cursor file could not be read. It was left as it is.");
      cursors.channels[channel.key] = { cursor: channel.idAt(now()), readAt: now().toISOString(), gaps: [] };
      await writeJson(files.cursors, cursors);
      print(`${channel.label}: first start. Messages from now on are read.\n`);
    }
  }

  return { open, drain, print, sleep, now, signal, config, env, fetchImpl, clean };
}

function flagValue(flags, name) {
  const value = flags[name];
  if (value === undefined) return "";
  if (value === true) throw new Error(`--${name} needs a value.`);
  return String(value);
}

export function formatReview(cursors, review) {
  const lines = [];
  for (const [key, row] of Object.entries(cursors.channels)) {
    lines.push(`${key}: read up to ${row.cursor}`);
    for (const gap of row.gaps ?? []) lines.push(`  gap from ${gap.from} to ${gap.to}: ${GAP_REASONS[gap.reason] ?? gap.reason}`);
  }
  if (review.notifications.length === 0) lines.push("No unverified notification.");
  else lines.push(`${review.notifications.length} unverified notification(s). None is an incident.`);
  for (const row of review.notifications) {
    lines.push(`- ${row.channel} ${row.messageId} ${row.messageAt}${row.integrationId ? ` ${row.integrationId}` : ""}${row.alert ? ` ${row.alert}` : ""}`);
    lines.push(`  why: ${REASONS[row.reason] ?? row.reason}${row.reason === "intake-failed" ? "" : NOT_READ}${row.pending ? " It is still being retried." : ""}`);
    if (row.preview) lines.push(`  text: ${row.preview}`);
  }
  return `${lines.join("\n")}\n`;
}

export async function runChatIntakeCommand({ positionals, flags, stdout, env, loadClusters, signal, options = {} }) {
  const sub = positionals[0] || "";
  if (sub !== "listen" && sub !== "review") throw new Error("chat-intake takes listen or review.");
  const files = {
    occurrences: flagValue(flags, "state") || path.resolve(".state/webhooks.json"),
    cursors: flagValue(flags, "cursors") || path.resolve(".state/chat-intake.json"),
    review: flagValue(flags, "review") || path.resolve(".state/chat-review.json"),
  };
  if (new Set(Object.values(files).map((file) => path.resolve(file))).size !== 3) throw new Error("--state, --cursors and --review must be three different files.");
  if (sub === "review") {
    stdout(formatReview(await loadCursors(files.cursors), await loadReview(files.review)));
    return 0;
  }
  let raw;
  try {
    raw = JSON.parse(await readFile(flagValue(flags, "config") || path.resolve("config/chat-intake.json"), "utf8"));
  } catch (error) {
    if (error.code === "ENOENT") {
      stdout(OFF_MISSING);
      return 0;
    }
    throw new Error(error instanceof SyntaxError ? "Chat intake config is not JSON." : "Chat intake config could not be read.");
  }
  if (isObject(raw) && (raw.enabled === undefined || raw.enabled === false)) {
    stdout(OFF_DISABLED);
    return 0;
  }
  let webhookConfig;
  try {
    webhookConfig = await loadWebhookConfig(flagValue(flags, "webhooks") || path.resolve("config/webhooks.json"));
  } catch (error) {
    if (error.code !== "ENOENT") throw error;
    throw new Error("Chat intake takes its integrations and rules from the webhook config, and that file was not found. The receiver itself can stay off.");
  }
  const config = parseChatIntakeConfig(raw, webhookConfig);
  const WebSocketImpl = Object.hasOwn(options, "WebSocketImpl") ? options.WebSocketImpl : globalThis.WebSocket;
  if (typeof WebSocketImpl !== "function") throw new Error("Slack Socket Mode requires Node 22+ or a runtime with global WebSocket.");
  const names = [config.slack.appTokenEnv, config.slack.botTokenEnv, ...[...config.sources.values()].map((source) => source.tokenEnv).filter(Boolean)];
  for (const name of names) if (!env[name]) throw new Error(`The variable ${name} is unset.`);
  const clusterConfig = await loadClusters(flagValue(flags, "clusters") || path.resolve("config/clusters.json"));

  let listener;
  try {
    listener = await acquireFileLock(`${files.cursors}.listener.lock`, { timeoutMs: options.listenerWaitMs ?? 12_000 });
  } catch (error) {
    if (error instanceof FileLockTimeoutError) throw new Error("Another chat-intake listen is already running with this cursor file.");
    throw error;
  }
  const stop = new AbortController();
  const onSignal = () => stop.abort();
  if (signal) {
    if (signal.aborted) stop.abort();
    signal.addEventListener("abort", onSignal, { once: true });
  } else {
    process.once("SIGINT", onSignal);
    process.once("SIGTERM", onSignal);
  }
  try {
    const intake = createIntake({
      config,
      clusterConfig,
      env,
      files,
      outbox: flagValue(flags, "outbox") || path.resolve("outbox"),
      print: stdout,
      secrets: [...names.map((name) => env[name]), env.SLACK_TOKEN],
      ...options,
      signal: stop.signal,
    });
    await startSlackIntake(intake, { ...options, WebSocketImpl });
    stdout("Chat intake stopped.\n");
    return 0;
  } finally {
    signal?.removeEventListener("abort", onSignal);
    process.removeListener("SIGINT", onSignal);
    process.removeListener("SIGTERM", onSignal);
    await listener.release();
  }
}
