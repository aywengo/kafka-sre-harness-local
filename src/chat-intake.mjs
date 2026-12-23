// Alert intake from a chat channel over outbound connections. This is the part
// no chat product owns: the config, the cursor, catch-up, confirmation at the
// source, and the list of what a person has to look at. An adapter (Slack is in
// slack-intake.mjs) supplies a channel that can be read forward from a position.
//
// Two rules carry the safety:
// - History decides what was processed. A live event only wakes the reader. The
//   cursor says how far the history was read. It moves over a message in the same
//   write that records what is left to do for it, so a process that dies at any
//   point reads the message again or finds the rest on disk.
// - A message is never evidence. Only an alert the provider's own API confirmed
//   reaches the shared occurrence store in webhooks.mjs. Everything else becomes
//   a row in the manual-review file, and no cluster is read for it.
//
// An alert whose source did not answer waits by itself, with its own deadline. It
// does not hold the cursor, it does not need its message again, and the list a
// person reads can drop its row without losing it.

import { randomBytes } from "node:crypto";
import { link, mkdir, readFile, rename, unlink, writeFile } from "node:fs/promises";
import path from "node:path";
import { confirmAlert, parseBaseUrl, parseNotification } from "./alert-sources.mjs";
import { chatExit } from "./chat-exit.mjs";
import { canonicalPath } from "./link-path.mjs";
import { acquireFileLock, FileLockTimeoutError, NotALockError } from "./lock.mjs";
import { parseSlackIntake, startSlackIntake } from "./slack-intake.mjs";
import { applyConfirmedAlert, knownToChat, loadWebhookConfig, oneLine, withOccurrenceLock } from "./webhooks.mjs";
import { credentialGuard, plainText, WITHHELD } from "./withhold.mjs";

const OFF_MISSING = "Chat intake is off. No chat intake config file was found. Copy config/chat-intake.example.json and set enabled to true.\n";
const OFF_DISABLED = "Chat intake is off. Set enabled to true in the chat intake config to connect.\n";
const ENV_PATTERN = /^[A-Z][A-Z0-9_]{0,63}$/;
// Variables that belong to the Slack draft poller, to outbound delivery, or to
// another feature. Intake never borrows one of them.
const FOREIGN_VARIABLES = new Set([
  "SLACK_TOKEN", "SLACK_REFRESH_TOKEN", "SLACK_WEBHOOK_URL", "TEAMS_WEBHOOK_URL", "EMAIL_TO",
  "JIRA_API_TOKEN", "JIRA_EMAIL", "LOCAL_LLM_API_KEY",
]);
// Two of them are addresses and not credentials.
const NOT_A_SECRET = new Set(["EMAIL_TO", "JIRA_EMAIL"]);
const readNote = (reason) => (["intake-failed", "ambiguous-after-triage", "too-many-waiting"].includes(reason) ? "" : " No cluster was read.");
const MAX_REVIEW_ROWS = 500;
const MAX_GAPS = 1_000;
// How long an announced message may be missing from the history before that is
// a gap.
const ANNOUNCED_MS = 60_000;
// The ids of the last handled messages, so a late announcement of one of them is
// recognized.
const MAX_HANDLED = 1_000;
// A source that does not answer is asked again for this long. After that the
// alert stays unverified.
const RETRY_FOR_MS = 60 * 60_000;
const RETRY_EVERY_MS = 60_000;
const MAX_PENDING = 5_000;
const MAX_PREVIEW_INPUT = 20_000;
// A preview is for a person to recognize a message, so one word that names a
// credential or a file that holds one is enough to withhold it. The value can follow
// on the next line, in a table or after more words.
const CREDENTIAL_WORD = /(pass[\s_-]{0,3}(?:word|wd|phrase|code)|pwd|secret|token|(?:api|private|access|client)[\s_-]{0,3}key|credential|bearer|authorization|\bbasic\s|kube[\s_-]{0,3}config|client[\s_-]{0,3}certificate)|-----BEGIN /i;
const SLACK_TOKEN_SHAPE = /^(?:xoxe\.)?(?:xox[a-z]|xapp|xwfp)-/;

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
  "sensitive-id": "The alert id in the message looks like a credential, so it was not kept and the provider was not asked.",
  "sensitive-message": "The id of the message contains the value of a configured credential, so it was not kept and the provider was not asked again. Check the channel by hand.",
  "settled-same-second": "An earlier message of the same second was settled when its id contained the value of a configured credential. This can be the same one again, so it was not handled. Check the channel by hand.",
  "sensitive-origin": "The bot id or the app id of the message looks like a credential, so it was not kept and the provider was not asked.",
  "sensitive-answer": "An id or a time in the answer of the provider API looks like a credential, so nothing was stored and no triage ran.",
  "publisher-changed": "The publisher or the provider that was checked when the message arrived is no longer in the config, so the provider was not asked again.",
  "too-many-waiting": `${MAX_PENDING} alerts of this channel already wait to be tried again, so this one does not wait. Look it up by hand.`,
  "source-not-configured": "No provider API is configured for this integration.",
  "source-unavailable": "The provider API did not answer.",
  "source-refused": "The provider API refused the credential.",
  "source-not-found": "The provider API has no alert list at the configured address. Check baseUrl.",
  "source-redirected": "The provider API answered with a redirect, which is not followed.",
  "source-unreadable": "The provider API answer could not be read.",
  "not-at-source": "The provider API does not list this exact alert. That is not a resolution.",
  "ambiguous-at-source": "The provider API lists more than one alert for this fingerprint and start.",
  "suppressed-at-source": "The alert is silenced or inhibited at the provider.",
  "not-active-at-source": "The provider API does not report the alert as active.",
  "ambiguous-occurrence": "The stored occurrences for this fingerprint and millisecond do not say which one the message is about. There are several, or the one there has another exact start or is conflicting.",
  "ambiguous-after-triage": "A triage read the cluster and wrote a report. Meanwhile another occurrence was stored for this fingerprint and millisecond, so the report belongs to no stored occurrence.",
  "no-match": "No local rule matches the alert.",
  ambiguous: "The local rules match more than one target.",
  "unknown-cluster": "The rule names a cluster that is not configured.",
  "namespace-not-configured": "The rule names a namespace that is not configured for that cluster.",
  "intake-failed": "The alert was confirmed, and the harness could not finish the triage or save it.",
});

const ID_WITHHELD = "(id withheld)";
// Instead of a time in the list of announced messages: ask for this one once.
const ONCE = "once";

// The next message id after this one that does not hold a credential. An id is a number,
// so what lies between has the same digits in it and would be refused as well. Returns
// "" when there is none.
export function idAfter(id, holds) {
  let value = id;
  for (let step = 0; holds(value); step += 1) {
    if (step > 1_000 || !/^\d+\.\d+$/.test(value)) return "";
    let end = 1;
    while (!holds(value.slice(0, end))) end += 1;
    while (value[end - 1] === ".") end -= 1;
    // One more at the last digit of the credential, and zeros after it.
    const unit = 10n ** BigInt(value.slice(end).replace(".", "").length);
    const digits = String((BigInt(value.replace(".", "")) / unit + 1n) * unit).padStart(value.length - 1, "0");
    if (digits.length !== value.length - 1) return "";
    const dot = value.indexOf(".");
    value = `${digits.slice(0, dot)}.${digits.slice(dot)}`;
  }
  return value;
}

export const GAP_REASONS = Object.freeze({
  "older-than-limit": "older than maxAgeHours, not read",
  "history-limited": "the platform limits how much history it shows, so messages in this stretch may be missing",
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
  const owner = new Map();
  for (const [id, source] of sources) {
    const { provider } = integrations.get(id);
    if (source.tokenEnv && (owner.get(source.tokenEnv) ?? provider) !== provider) throw new Error(`Chat intake config names ${source.tokenEnv} for two providers. Use separate variables.`);
    owner.set(source.tokenEnv, provider);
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

// One value must not serve two purposes, whatever the variables are called. This
// runs before the first request, and no value is printed.
function checkCredentials(own, foreign, sourceNames, env) {
  const value = (name) => (typeof env[name] === "string" ? env[name].trim() : "");
  const owners = new Map();
  for (const name of new Set([...own, ...foreign])) {
    if (!value(name)) continue;
    const other = owners.get(value(name));
    if (other && own.includes(other)) throw new Error(`The variables ${other} and ${name} hold the same value. Chat intake needs a separate credential for each purpose.`);
    if (!other) owners.set(value(name), name);
  }
  for (const name of sourceNames) if (SLACK_TOKEN_SHAPE.test(value(name))) throw new Error(`The variable ${name} holds a Slack token, and it would be sent to a provider.`);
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

// Create a file, unless one is there by now. It appears with its content in it.
async function createMissing(file, value) {
  await mkdir(path.dirname(file), { recursive: true });
  const temp = `${file}.${process.pid}.${randomBytes(6).toString("hex")}.tmp`;
  await writeFile(temp, `${JSON.stringify(value, null, 1)}\n`, { encoding: "utf8", flag: "wx", mode: 0o600 });
  try {
    await link(temp, file);
  } catch (error) {
    if (error?.code !== "EEXIST") throw error;
  } finally {
    await unlink(temp).catch(() => {});
  }
}

const loadCursors = (file) => readJson(file, { version: 1, channels: {} }, (value) => isObject(value.channels) && Object.values(value.channels).every(isObject), "Chat intake cursor file");
const loadReview = (file) => readJson(file, { version: 1, notifications: [] }, (value) => Array.isArray(value.notifications), "Chat intake review file");

// What a person reads of a message. The whole text is checked first, as it came. A
// text that may hold a credential is not shown at all. Otherwise a whole word that
// holds a link goes, however long the link is, and so does an email address or a
// mention, which can hold a name with spaces.
export function previewOf(text, guard = credentialGuard()) {
  const value = String(text ?? "");
  if (guard.holds(value, CREDENTIAL_WORD)) return WITHHELD;
  let out = value;
  if (out.length > MAX_PREVIEW_INPUT) {
    // A word cut in half would not show what it is, so it goes as well.
    let end = MAX_PREVIEW_INPUT;
    while (end > 0 && !/\s/.test(out[end - 1])) end -= 1;
    out = out.slice(0, end);
  }
  const words = plainText(out).replace(/<[@!][^>]*(?:>|$)/g, "[address removed]").split(/\s+/).map((word) => {
    if (/:(?:\\{0,8}(?:\/|u002f)){2}/i.test(word)) return "[link removed]";
    return word.includes("@") ? "[address removed]" : word;
  });
  return oneLine(words.join(" "), 240);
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
//   validId   whether a stored cursor has the right shape
//   owns      whether the config still pins who posted a note ({ integrationId, origin })
//   page      ({ after, next }) => { notes, next, limited }, one page of messages newer than after
//   one       (id) => the note of one message, or null when the history does not have it
// A note is { id, at, ignore } or { id, at, problem, integrationId, origin, texts, preview }.
// origin says who posted it, in the adapter's own terms.
export function createIntake({
  config, clusterConfig, env, files, outbox, print: printed,
  now = () => new Date(), sleep = sleepFor, signal, fetchImpl = globalThis.fetch, triage, execImpl, secrets = [],
  held = async () => true,
}) {
  // Everything that is printed or written goes through this.
  const exit = chatExit(secrets);
  const { guard } = exit;
  const print = (text) => printed(exit.line(text));
  const store = {
    clusterConfig,
    stateFile: files.occurrences,
    outbox,
    now,
    execImpl: exit.exec(execImpl),
    outgoing: exit.triage,
    triage,
    fetchImpl: async () => {
      throw new Error("Chat intake does not fetch URLs for a triage.");
    },
  };
  let cursors = null;
  let review = null;
  const time = () => now().getTime();

  async function save(file, value) {
    // Another process owns these files once the lock is gone.
    if (!await held()) throw new Error("Chat intake lost its lock on the cursor file or the review file, so it stopped without writing.");
    await writeJson(file, exit.file(value));
  }

  // The reader and the socket both change the cursor file. Each write takes what
  // is in memory when its turn comes, and a change is made in one step.
  let writing = Promise.resolve();
  function saveCursors() {
    const run = writing.then(() => save(files.cursors, cursors));
    writing = run.catch(() => {});
    return run;
  }

  // The time before which a server is not asked again: Slack for each method, and
  // each source. It is on disk, so neither a wake nor a restart asks early.
  const blockedUntil = (key) => Date.parse(cursors.limits[key]) || 0;
  async function block(key, ms) {
    const until = Math.max(blockedUntil(key), time() + ms);
    cursors.limits = Object.fromEntries(Object.entries(cursors.limits).filter(([, at]) => Date.parse(at) > time()));
    cursors.limits[key] = new Date(until).toISOString();
    await saveCursors();
  }

  async function confirm(integration, ref) {
    const key = `source:${integration.id}`;
    if (time() < blockedUntil(key)) return { ok: false, reason: "source-unavailable", retry: true };
    const answer = await confirmAlert(integration, config.sources.get(integration.id), ref, { env, fetchImpl, signal, guard });
    // One failed answer is enough for every alert that waits for this source.
    if (answer.retry && !signal?.aborted) await block(key, Math.max(answer.waitMs, RETRY_EVERY_MS));
    return answer;
  }

  async function saveGap(channel, gap) {
    const row = cursors.channels[channel.key];
    // Slack marks every answer of a limited workspace, so one stretch grows.
    const same = row.gaps.find((item) => item.reason === gap.reason
      && (item.from === gap.from || (gap.reason === "history-limited" && channel.compare(item.from, gap.from) <= 0 && channel.compare(item.to, gap.from) >= 0)));
    if (same) {
      if (channel.compare(gap.to, same.to) <= 0) return;
      same.to = gap.to;
      await saveCursors();
      return;
    }
    row.gaps = [...row.gaps, { ...gap, foundAt: now().toISOString() }].slice(-MAX_GAPS);
    await saveCursors();
    print(`gap ${channel.label} from ${gap.from} to ${gap.to}: ${GAP_REASONS[gap.reason]}. Check the channel by hand.\n`);
  }

  // entry is one alert of one message, or a message that names none.
  async function showUnverified(channel, entry, reason, pending = false) {
    const id = `${channel.key}/${entry.messageId}#${entry.index}`;
    const known = review.notifications.find((row) => row.id === id);
    if (known && known.reason === reason && known.pending === pending) return;
    // Read again after a crash. It is the same finding, and a cluster was read.
    if (known?.reason === "ambiguous-after-triage" && reason === "ambiguous-occurrence") return;
    const row = {
      id,
      status: "unverified",
      channel: channel.label,
      messageId: entry.messageId,
      messageAt: entry.messageAt,
      firstSeenAt: known?.firstSeenAt ?? entry.firstSeenAt ?? now().toISOString(),
      reason,
      provider: entry.provider,
      integrationId: entry.integrationId,
      alert: entry.lookupId ?? "",
      preview: entry.preview,
      pending,
    };
    review.notifications = [...review.notifications.filter((item) => item.id !== id), row].slice(-MAX_REVIEW_ROWS);
    await save(files.review, review);
    print(`unverified ${channel.label} ${entry.messageId}: ${REASONS[reason] ?? reason}${readNote(reason)}\n`);
  }

  async function clearUnverified(channel, entry) {
    const id = `${channel.key}/${entry.messageId}#${entry.index}`;
    if (!review.notifications.some((row) => row.id === id)) return;
    review.notifications = review.notifications.filter((row) => row.id !== id);
    await save(files.review, review);
  }

  // Ask about one alert and act on the answer. Returns null when it is done, and
  // { reason, retry } when it is not confirmed.
  async function attempt(channel, entry) {
    const integration = config.integrations.get(entry.integrationId);
    const noticeId = `${channel.key}/${entry.messageId}`;
    const done = (action, id, rest) => {
      print(`${action} ${channel.label} ${entry.messageId}: ${integration.id} ${id} ${rest}\n`);
      return null;
    };
    // A webhook can have written the report, into a folder of its own.
    const reportNote = (file) => (!file ? "" : exit.unsafe(file) ? " The path of the report is not shown, because it may contain a credential." : ` report ${file}`);
    const look = () => knownToChat(files.occurrences, integration, entry, noticeId).catch(() => null);
    const failed = { reason: "intake-failed", retry: true };
    let known = await look();
    if (!known) return failed;
    // The store has this very message: the process died before the cursor moved.
    if (known.handled) return done("duplicate", known.handled, "was already recorded from this message.");
    const answer = await confirm(integration, entry);
    if (signal?.aborted) return null;
    if (!answer.ok) {
      // Gone at the provider, and stored here. The stored status stays, and there
      // is nothing for a person to look up.
      if (answer.reason === "not-at-source") {
        // Read again: a webhook may have stored another start while the source answered.
        known = await look();
        if (!known) return failed;
        if (known.unclear) return { reason: "ambiguous-occurrence", retry: false };
        if (known.stored && entry.hint !== "resolved") return done("duplicate", known.stored, "is already stored, and the provider no longer lists it. That is not a resolution.");
      }
      return { reason: answer.reason, retry: answer.retry };
    }
    // The occurrence store keeps these, and they cannot be changed. It holds rows of
    // webhooks as well, so it is not rewritten on its way out.
    const { occurrenceId, lookupId, occurredAt, kind } = answer.alert;
    if (exit.given([occurrenceId, lookupId, occurredAt, kind])) return { reason: "sensitive-answer", retry: false };
    let result;
    try {
      result = await applyConfirmedAlert(store, integration, { ...answer.alert, noticeId });
    } catch (error) {
      // A person has to move that file. Nothing else tells which one it is.
      if (error instanceof NotALockError) print(`${error.message}\n`);
      return failed;
    }
    if (result.action === "rejected") return { reason: result.reason, retry: false };
    return done(result.action, result.occurrenceId, `provider status ${result.providerStatus}, verified recovery no.${reportNote(result.reportFile)}`);
  }

  // When an alert that was not confirmed is looked at again: when its source may be
  // asked, or in a minute when the source is not what failed.
  function nextTry(entry) {
    const open = blockedUntil(`source:${entry.integrationId}`);
    return new Date(open > time() ? open : time() + RETRY_EVERY_MS).toISOString();
  }

  // Handle one message. Returns the alerts that have to be tried again.
  async function handle(channel, note) {
    const waiting = {};
    if (note.ignore) return waiting;
    const row = cursors.channels[channel.key];
    const integration = config.integrations.get(note.integrationId);
    const base = { messageId: note.id, messageAt: note.at, index: 0, integrationId: integration?.id ?? "", provider: integration?.provider ?? "", origin: note.origin, preview: integration ? previewOf(note.preview, guard) : "" };
    const { refs, problem } = note.problem ? note : parseNotification(integration.provider, note.texts);
    if (problem) {
      await showUnverified(channel, base, problem);
      return waiting;
    }
    // A waiting alert keeps who posted it, and is compared with that again.
    if (exit.given(note.origin)) {
      await showUnverified(channel, base, "sensitive-origin");
      return waiting;
    }
    // Slack can deliver a message again whose id is no longer in any file, after the
    // credential changed back. The review row still says when it was posted.
    if (channel.compare(note.id, row.cursor) <= 0 && !expected.has(`${channel.key}/${note.id}`)
      && review.notifications.some((item) => item.messageId === ID_WITHHELD && item.channel === channel.label && item.messageAt === note.at)) {
      await showUnverified(channel, base, "settled-same-second");
      return waiting;
    }
    for (const [index, ref] of refs.entries()) {
      if (signal?.aborted) break;
      const part = `${note.id}#${index}`;
      if (row.pending[part]) continue;
      const { problem: broken, ...named } = ref;
      const entry = { ...base, index, ...named, firstSeenAt: now().toISOString() };
      if (exit.given(named)) {
        await showUnverified(channel, { ...base, index }, "sensitive-id");
        continue;
      }
      if (broken) {
        await showUnverified(channel, entry, broken);
        continue;
      }
      const left = await attempt(channel, entry);
      if (signal?.aborted) break;
      if (!left) {
        await clearUnverified(channel, entry);
        continue;
      }
      const again = left.retry && Object.keys(row.pending).length + Object.keys(waiting).length < MAX_PENDING;
      await showUnverified(channel, entry, left.retry && !again ? "too-many-waiting" : left.reason, again);
      if (again) waiting[part] = { ...entry, reason: left.reason, nextAt: nextTry(entry), deadline: new Date(time() + RETRY_FOR_MS).toISOString() };
    }
    return waiting;
  }

  // Try the alerts that wait, each until its own deadline. After that it gets one
  // last try and is settled, whatever happened to its message or the cursor.
  async function retry(channel) {
    const row = cursors.channels[channel.key];
    if (!row) return;
    let changed = false;
    for (const [part, entry] of Object.entries(row.pending)) {
      if (signal?.aborted) return;
      const notice = settleUnsafe(channel, part, entry);
      if (notice) {
        await save(files.review, review);
        await saveCursors();
        print(notice);
        continue;
      }
      const late = !(time() < Date.parse(entry.deadline));
      if (!late && time() < Date.parse(entry.nextAt)) continue;
      const left = await attempt(channel, entry);
      if (signal?.aborted) return;
      changed = true;
      if (left && left.retry && !late) {
        if (left.reason !== entry.reason) await showUnverified(channel, entry, left.reason, true);
        entry.reason = left.reason;
        entry.nextAt = nextTry(entry);
        continue;
      }
      if (left) await showUnverified(channel, entry, left.reason);
      else await clearUnverified(channel, entry);
      delete row.pending[part];
      if (!left) await saveCursors();
    }
    if (changed) await saveCursors();
  }

  // How long until an alert that waits has to be looked at.
  function dueIn(channels) {
    let first = Infinity;
    for (const channel of channels) {
      for (const entry of Object.values(cursors.channels[channel.key]?.pending ?? {})) {
        first = Math.min(first, Date.parse(entry.nextAt) || 0, Date.parse(entry.deadline) || 0);
      }
    }
    return Math.max(1_000, first - time());
  }

  // A message id cannot be changed, and everything that is kept of a message has it.
  // One with the digits of a configured credential is not handled.
  const refused = new Set();
  // The announced messages in the cursor file at the start. None of them was handled.
  const expected = new Set();
  function refusedId(channel, id) {
    if (!guard.holds(id)) return false;
    const key = `${channel.key}/${id}`;
    if (!refused.has(key)) print(`unverified ${channel.label}: a message was not handled, because its id contains the value of a configured credential. Check the channel by hand.\n`);
    refused.add(key);
    return true;
  }

  async function collect(channel, after) {
    const found = new Map();
    let next = "";
    let limited = false;
    for (let page = 0; page < config.catchUp.maxPages; page += 1) {
      const got = await channel.page({ after, next });
      for (const note of got.notes) if (channel.compare(note.id, after) > 0 && !refusedId(channel, note.id)) found.set(note.id, note);
      if (got.limited) limited = true;
      next = got.next;
      if (!next) break;
    }
    const notes = [...found.values()].sort((left, right) => channel.compare(left.id, right.id));
    return { notes, complete: !next, limited };
  }

  // The adapter calls this for each live event, before it acknowledges it. A
  // message the cursor is still behind will be read. One the cursor has passed
  // would be lost in a crash, so that one goes to disk first. Returns whether there is
  // something to read.
  async function announce(channel, id) {
    const row = cursors.channels[channel.key];
    if (refusedId(channel, id)) return false;
    if (row.handled.includes(id)) return true;
    row.awaiting[id] ??= now().toISOString();
    if (channel.compare(id, row.cursor) <= 0) await saveCursors();
    return true;
  }

  // Read everything after the cursor, oldest first. Returns whether an announced
  // message is still missing. A page that fails throws before anything was
  // handled, and the cursor has not moved.
  async function drain(channel) {
    const row = cursors.channels[channel.key];
    const finish = async (id, waiting) => {
      Object.assign(row.pending, waiting);
      delete row.awaiting[id];
      row.handled = [...row.handled, id].slice(-MAX_HANDLED);
      if (channel.compare(id, row.cursor) > 0) row.cursor = id;
      await saveCursors();
    };
    const read = async (note) => {
      if (row.handled.includes(note.id)) return finish(note.id, {});
      const waiting = await handle(channel, note);
      return signal?.aborted ? undefined : finish(note.id, waiting);
    };

    const started = now();
    const oldest = started.getTime() - config.catchUp.maxAgeHours * 3_600_000;
    const floor = channel.idAt(new Date(oldest));
    let after = row.cursor;
    if (channel.compare(after, floor) < 0) {
      // The cursor is the last message. A quiet channel has an old one and no gap,
      // because it was read to its end later than that.
      const readAt = Date.parse(row.readAt);
      if (!(readAt >= oldest)) {
        const readTo = Number.isFinite(readAt) ? channel.idAt(new Date(readAt)) : row.cursor;
        await saveGap(channel, { from: channel.compare(readTo, row.cursor) > 0 ? readTo : row.cursor, to: floor, reason: "older-than-limit" });
      }
      // The cursor itself stays until something was read. If this read fails, the
      // next one finds the same gap and not a second one after it.
      after = floor;
    }
    const { notes, complete, limited } = await collect(channel, after);
    // What was not read lies between the cursor and the oldest message that was.
    const reached = notes[0]?.id ?? channel.idAt(started);
    if (!complete) await saveGap(channel, { from: after, to: reached, reason: "page-limit" });
    if (limited) await saveGap(channel, { from: after, to: reached, reason: "history-limited" });
    for (const note of notes) {
      if (signal?.aborted) return false;
      await read(note);
    }
    // Announced and not in this read: ask for that message when the cursor was
    // already past it, and once more before it is called missing.
    for (const id of Object.keys(row.awaiting)) {
      if (signal?.aborted) return false;
      if (row.handled.includes(id)) {
        await finish(id, {});
        continue;
      }
      // Counted from the start of this read: a message that was announced while the
      // ones above were triaged is not in it, and the next read finds it.
      const overdue = !(started.getTime() - Date.parse(row.awaiting[id]) < ANNOUNCED_MS);
      const note = overdue || channel.compare(id, after) <= 0 ? await channel.one(id) : null;
      if (note) await read(note);
      else if (overdue) {
        if (row.awaiting[id] !== ONCE) await saveGap(channel, { from: id, to: id, reason: "announced-missing" });
        await finish(id, {});
      }
    }
    if (signal?.aborted) return false;
    row.readAt = started.toISOString();
    await saveCursors();
    return Object.keys(row.awaiting).length > 0;
  }

  // Load both files. This comes before the first request, because the cursor file
  // says when Slack may be asked again.
  async function load() {
    // From now on both files say what they are, before anything is asked over the
    // network. A process that is told to use one of them for something else finds
    // that out before it writes, and so does this one. A process that uses the file as
    // its occurrence store reads and writes it under this lock, so it is done or has
    // not begun.
    cursors = await withOccurrenceLock(files.cursors, async () => {
      await createMissing(files.cursors, { version: 1, channels: {} });
      return loadCursors(files.cursors);
    });
    review = await withOccurrenceLock(files.review, async () => {
      await createMissing(files.review, { version: 1, notifications: [] });
      return loadReview(files.review);
    });
    if (!isObject(cursors.limits)) cursors.limits = {};
    for (const row of Object.values(cursors.channels)) {
      for (const name of ["pending", "awaiting"]) if (!isObject(row[name])) row[name] = {};
      for (const name of ["gaps", "handled"]) if (!Array.isArray(row[name])) row[name] = [];
    }
  }

  // Give a new channel its first cursor: now. What was posted before intake was
  // turned on is not replayed.
  async function begin(channels) {
    for (const channel of channels) {
      if (cursors.channels[channel.key]) continue;
      const cursor = channel.idAt(now());
      refuseEveryId(channel, cursor, idAfter(cursor, exit.given));
      cursors.channels[channel.key] = { cursor, readAt: now().toISOString(), gaps: [], pending: {}, awaiting: {}, handled: [] };
      await saveCursors();
      print(`${channel.label}: first start. Messages from now on are read.\n`);
    }
  }

  // Until the next safe id every message would be refused. When that is not now, there is
  // nothing to wait for. A minute is for a clock that is not exact, and the cursor can be
  // ahead of the clock.
  function refuseEveryId(channel, cursor, next) {
    const from = Math.max(time(), Number(cursor) * 1000);
    if (next && channel.compare(next, channel.idAt(new Date(from + 60_000))) <= 0) return;
    throw new Error("Every message id of this time contains the value of a configured credential, so chat intake cannot start. Use a longer credential.");
  }

  // A row of the review file whose message id may not be written. Nobody needs the id
  // again: the row is what a person reads.
  const hidden = new WeakMap();
  function hideRow(row) {
    hidden.set(row, row.id);
    let n = 1;
    while (review.notifications.some((item) => item.id === `withheld-${n}`)) n += 1;
    row.id = `withheld-${n}`;
    row.messageId = ID_WITHHELD;
  }

  // An alert that waits, with a credential in what is kept of it. It came in before that
  // credential was configured, or an earlier version let it in. It is settled in memory:
  // nobody is asked about it, and no cluster is read. Returns what to print, or "".
  function settleUnsafe({ key, label }, part, entry) {
    const inMessage = exit.given([part, entry.messageId]);
    const { origin, lookupId, occurrenceId, startsAt, hint, reason, firstSeenAt, preview } = entry;
    if (!inMessage && !exit.given([origin, lookupId, occurrenceId, startsAt, hint])) return "";
    let row = review.notifications.find((item) => (hidden.get(item) ?? item.id) === `${key}/${part}`);
    if (!row) {
      row = { id: `${key}/${part}`, status: "unverified", channel: label, messageId: entry.messageId, messageAt: entry.messageAt, firstSeenAt, provider: entry.provider, integrationId: entry.integrationId, preview };
      review.notifications = [...review.notifications, row].slice(-MAX_REVIEW_ROWS);
    }
    // The cluster was read for an alert that then could not be saved.
    const read = reason === "intake-failed" ? "" : readNote("sensitive-id");
    Object.assign(row, { reason: inMessage ? "sensitive-message" : exit.given(origin) ? "sensitive-origin" : "sensitive-id", alert: "", pending: false });
    if (inMessage && !hidden.has(row)) hideRow(row);
    refused.add(`${key}/${entry.messageId}`);
    delete cursors.channels[key].pending[part];
    return `unverified ${label} ${row.messageId}: ${REASONS[row.reason]}${read}\n`;
  }

  // Both files can be older than a credential that is configured now. What has it in a
  // place that is written again as it is goes here, before the first write and the first
  // request. exit.file does the rest.
  async function dropUnsafe(configured) {
    const said = [];
    let rows = 0;
    let changed = false;
    for (const row of review.notifications.filter(isObject)) {
      if (exit.name(String(row.id)) || exit.given(row.messageId)) {
        hideRow(row);
        // One that still waits is named below.
        if (!row.pending) rows += 1;
        changed = true;
      }
      if (exit.given([row.alert, row.preview])) changed = true;
      if (exit.given(row.alert)) row.alert = "";
    }
    if (rows > 0) said.push(`review: the message id of ${rows} row(s) was removed, because it contains the value of a configured credential.\n`);
    for (const [key, row] of Object.entries(cursors.channels)) {
      const channel = configured.get(key);
      const label = channel?.label ?? key;
      for (const [part, entry] of Object.entries(row.pending)) {
        const notice = isObject(entry) ? settleUnsafe({ key, label }, part, entry) : "";
        if (notice) said.push(notice);
      }
      for (const id of Object.keys(row.awaiting)) {
        if (!exit.given(id)) continue;
        refusedId({ key, label }, id);
        delete row.awaiting[id];
        changed = true;
      }
      const before = JSON.stringify([row.cursor, row.gaps, row.handled]);
      row.handled = row.handled.filter((id) => !exit.given(id));
      if (exit.given(row.cursor)) {
        const next = idAfter(row.cursor, exit.given);
        if (channel) refuseEveryId(channel, row.cursor, next);
        row.cursor = next;
        if (channel) {
          // The cursor stands for a message that was handled, and nobody looked for this one.
          row.awaiting[row.cursor] = ONCE;
        }
      }
      for (const gap of row.gaps.filter(isObject)) for (const end of ["from", "to"]) if (exit.given(gap[end])) gap[end] = idAfter(gap[end], exit.given) || ID_WITHHELD;
      if (JSON.stringify([row.cursor, row.gaps, row.handled]) !== before) {
        said.push(`${label}: message ids that contain the value of a configured credential were removed from the cursor file.\n`);
        changed = true;
      }
      for (const id of Object.keys(row.awaiting)) expected.add(`${key}/${id}`);
      // A channel that is no longer configured, and that nothing safe is left of.
      if (!channel && (row.cursor === "" || exit.name(key))) {
        delete cursors.channels[key];
        changed = true;
      }
    }
    for (const key of Object.keys(cursors.limits)) if (exit.name(key)) delete cursors.limits[key];
    if (changed || said.length > 0) {
      await save(files.review, review);
      await saveCursors();
    }
    for (const text of said) print(text);
  }

  // Take up what the last run left. An alert that waits belongs to the publisher and
  // the provider that were checked when its message arrived. When the config no
  // longer has both, it is settled here, before anything is asked.
  async function open(channels) {
    const configured = new Map(channels.map((channel) => [channel.key, channel]));
    for (const channel of channels) {
      const row = cursors.channels[channel.key];
      if (row && !channel.validId(row.cursor)) throw new Error("Chat intake cursor file could not be read. It was left as it is.");
    }
    await dropUnsafe(configured);
    const alive = new Set();
    let dropped = false;
    for (const [key, row] of Object.entries(cursors.channels)) {
      const channel = configured.get(key);
      for (const [part, entry] of Object.entries(row.pending)) {
        if (isObject(entry) && channel?.owns(entry) && config.integrations.get(entry.integrationId)?.provider === entry.provider) {
          alive.add(`${key}/${part}`);
          continue;
        }
        const label = channel?.label ?? review.notifications.find((item) => item.id === `${key}/${part}`)?.channel ?? key;
        if (isObject(entry)) await showUnverified({ key, label }, entry, "publisher-changed");
        delete row.pending[part];
        dropped = true;
      }
    }
    let settled = false;
    for (const item of review.notifications) {
      if (!item.pending || alive.has(item.id)) continue;
      item.pending = false;
      settled = true;
    }
    if (settled) await save(files.review, review);
    if (dropped) await saveCursors();
  }

  return { load, open, begin, drain, retry, dueIn, announce, blockedUntil, block, holds: guard.holds, print, sleep, now, signal, config, env, fetchImpl };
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
    const waiting = Object.keys(row.pending ?? {}).length;
    if (waiting > 0) lines.push(`  ${waiting} alert(s) still being retried`);
    for (const gap of row.gaps ?? []) lines.push(`  gap from ${gap.from} to ${gap.to}: ${GAP_REASONS[gap.reason] ?? gap.reason}`);
  }
  if (review.notifications.length === 0) lines.push("No unverified notification.");
  else lines.push(`${review.notifications.length} unverified notification(s). None is an incident.`);
  for (const row of review.notifications) {
    lines.push(`- ${row.channel} ${row.messageId} ${row.messageAt}${row.integrationId ? ` ${row.integrationId}` : ""}${row.alert ? ` ${row.alert}` : ""}`);
    lines.push(`  why: ${REASONS[row.reason] ?? row.reason}${readNote(row.reason)}${row.pending ? " It is still being retried." : ""}`);
    if (row.preview) lines.push(`  text: ${row.preview}`);
  }
  return `${lines.join("\n")}\n`;
}

// Names that the harness gives to its own files: locks, claims, temporary files and
// reports. It creates, replaces and removes those without asking.
const OWN_NAME = /\.lock(?:\.takeover-[^/\\]*)?$|\.tmp$|\.claim$|^[0-9a-f]{20}\.md$/i;

// The three files under the names behind every symbolic link, also before they exist.
async function resolveFiles(files) {
  const out = {};
  for (const [name, file] of Object.entries(files)) out[name] = await canonicalPath(file);
  // The occurrence store may have any name, as before chat intake.
  for (const name of ["cursors", "review"]) {
    if (OWN_NAME.test(path.basename(out[name]))) throw new Error(`--${name} cannot be ${files[name]}: the harness gives names like ${path.basename(out[name])} to its own locks, temporary files and reports. Choose another name.`);
  }
  if (new Set(Object.values(out)).size !== 3) throw new Error("--state, --cursors and --review must be three different files.");
  return out;
}

// One listener owns its cursor file and its review file until it stops: it keeps
// both in memory and writes them whole, so a second writer would drop rows. Both
// locks have one form of name, so one file cannot be the cursor file of one listener
// and the review file of another. They are taken in the order of their names, so two
// listeners that swap their files do not each hold what the other one waits for.
async function ownFiles(files, given, timeoutMs) {
  const locks = [];
  try {
    for (const [name, what] of [["cursors", "cursor"], ["review", "review"]].sort(([a], [b]) => (files[a] < files[b] ? -1 : 1))) {
      try {
        locks.push(await acquireFileLock(`${files[name]}.listener.lock`, { timeoutMs }));
      } catch (error) {
        if (!(error instanceof FileLockTimeoutError)) throw error;
        // Without a process id nobody could read who holds the lock, or whether anybody does.
        if (!error.pid) throw new Error(`Could not acquire the listener lock of this ${what} file: ${given[name]}. The owner of ${files[name]}.listener.lock could not be read.`);
        throw new Error(`Another chat-intake listen is already running with this ${what} file: ${given[name]} (pid ${error.pid}). Give each listener its own --cursors and --review.`);
      }
    }
  } catch (error) {
    for (const lock of locks) await lock.release();
    throw error;
  }
  return {
    held: async () => (await locks[0].held()) && locks[1].held(),
    lost: AbortSignal.any(locks.map((lock) => lock.lost)),
    release: async () => {
      for (const lock of locks.reverse()) await lock.release();
    },
  };
}

// The variables whose values must not leave, when the config is not checked yet or is
// not needed: those that never change, and each one that a config file names.
async function namedVariables(...configFiles) {
  const names = [...FOREIGN_VARIABLES];
  const walk = (value) => {
    if (!value || typeof value !== "object") return;
    for (const [key, item] of Object.entries(value)) {
      if (typeof item === "string" && /Env$/.test(key)) names.push(item);
      else walk(item);
    }
  };
  for (const file of configFiles) {
    try {
      walk(JSON.parse(await readFile(file, "utf8")));
    } catch {
      // The command says what is wrong with it, when it needs the file.
    }
  }
  return names;
}

const secretsOf = (names, env) => names.filter((name) => !NOT_A_SECRET.has(name)).map((name) => env?.[name]);

// What the listener writes into its files and prints as it is: the paths and the ids of
// the config. They are needed as they are, so one with a credential in it is refused.
function refuseSensitiveSettings({ files, given, outbox, config, names, env }) {
  const { slack } = config;
  const settings = [
    ...Object.entries({ state: "occurrences", cursors: "cursors", review: "review" }).flatMap(([flag, name]) => [[`The path of --${flag}`, given[name]], [`The path of --${flag}`, files[name]]]),
    ["The path of --outbox", outbox],
    ["The Slack workspace id in the chat intake config", slack.workspaceId],
    ...slack.channels.flatMap((channel) => [["A channel id in the chat intake config", channel.id],
      ...channel.publishers.flatMap((publisher) => [publisher.botId, publisher.appId].map((id) => ["A publisher id in the chat intake config", id]))]),
    ...[...config.integrations.values()].flatMap((integration) => [["An integration id in the webhook config", integration.id],
      ...integration.rules.flatMap((rule) => [rule.cluster, rule.namespace].map((name) => ["A cluster or namespace of a rule in the webhook config", name]))]),
  ];
  const guard = credentialGuard(secretsOf(names, env));
  for (const [what, value] of settings) {
    if (!guard.holds(value)) continue;
    const owner = names.find((name) => !NOT_A_SECRET.has(name) && credentialGuard([env[name]]).knows(value));
    throw new Error(`${what} ${owner ? `contains the value of ${owner}` : "may contain a credential"}, and chat intake would write or print it. Change one of them.`);
  }
}

export async function runChatIntakeCommand(call) {
  const { flags, env } = call;
  const names = await namedVariables(path.resolve("config/llm.json"), ...[["config", "chat-intake"], ["webhooks", "webhooks"]]
    .map(([flag, name]) => (typeof flags[flag] === "string" && flags[flag]) || path.resolve(`config/${name}.json`)));
  const exit = chatExit(secretsOf(names, env));
  try {
    return await runCommand(call, exit, names);
  } catch (error) {
    // The message can name a path or quote an answer.
    const said = String(error?.message ?? error);
    if (!exit.unsafe(said)) throw error;
    throw new Error(`Chat intake stopped with an error. ${exit.line(said)}`);
  }
}

async function runCommand({ positionals, flags, stdout, env, loadClusters, signal, options = {} }, exit, known) {
  const sub = positionals[0] || "";
  if (sub !== "listen" && sub !== "review") throw new Error("chat-intake takes listen or review.");
  const given = {
    occurrences: flagValue(flags, "state") || path.resolve(".state/webhooks.json"),
    cursors: flagValue(flags, "cursors") || path.resolve(".state/chat-intake.json"),
    review: flagValue(flags, "review") || path.resolve(".state/chat-review.json"),
  };
  if (new Set(Object.values(given).map((file) => path.resolve(file))).size !== 3) throw new Error("--state, --cursors and --review must be three different files.");
  if (sub === "review") {
    const files = await resolveFiles(given);
    stdout(formatReview(await loadCursors(files.cursors), await loadReview(files.review)).split("\n").map(exit.line).join("\n"));
    return 0;
  }
  let raw;
  try {
    raw = JSON.parse(await readFile(flagValue(flags, "config") || path.resolve("config/chat-intake.json"), "utf8"));
  } catch (error) {
    if (error.code === "ENOENT") {
      stdout(exit.line(OFF_MISSING));
      return 0;
    }
    throw new Error(error instanceof SyntaxError ? "Chat intake config is not JSON." : "Chat intake config could not be read.");
  }
  if (isObject(raw) && (raw.enabled === undefined || raw.enabled === false)) {
    stdout(exit.line(OFF_DISABLED));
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
  const foreign = [...FOREIGN_VARIABLES, ...webhookConfig.integrations.map((integration) => integration.secretEnv).filter(Boolean)];
  checkCredentials(names, foreign, names.slice(2), env);
  const clusterConfig = await loadClusters(flagValue(flags, "clusters") || path.resolve("config/clusters.json"));

  const files = await resolveFiles(given);
  const outbox = path.resolve(flagValue(flags, "outbox") || "outbox");
  refuseSensitiveSettings({ files, given, outbox, config, names: [...known, ...names, ...foreign], env });
  const listener = await ownFiles(files, given, options.listenerWaitMs ?? 12_000);
  const stop = new AbortController();
  const onSignal = () => stop.abort();
  listener.lost.addEventListener("abort", onSignal, { once: true });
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
      outbox,
      print: stdout,
      secrets: secretsOf([...known, ...names, ...foreign], env),
      ...options,
      held: listener.held,
      signal: stop.signal,
    });
    await startSlackIntake(intake, { ...options, WebSocketImpl });
    if (listener.lost.aborted) throw new Error("Chat intake lost its lock on the cursor file or the review file, so it stopped without writing.");
    stdout(exit.line("Chat intake stopped.\n"));
    return 0;
  } finally {
    signal?.removeEventListener("abort", onSignal);
    process.removeListener("SIGINT", onSignal);
    process.removeListener("SIGTERM", onSignal);
    await listener.release();
  }
}
