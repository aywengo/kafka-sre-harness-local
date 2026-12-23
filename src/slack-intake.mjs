// The Slack side of chat intake: Socket Mode for "something was posted", and
// conversations.history for what it was. Both connections go out. Three Web API
// methods are used, and none of them can write: auth.test, apps.connections.open
// and conversations.history.
//
// The bot token and the app-level token are intake's own. This file does not
// read SLACK_TOKEN and does not import the delivery code. The address that
// apps.connections.open returns holds a ticket, so it is never printed, stored
// or put in an error, and neither is the text of a network error.

import { readJsonBody, retryAfterMs } from "./alert-sources.mjs";
import { compareTs, slackTs } from "./slack.mjs";

const SLACK_API = "https://slack.com/api";
const REQUEST_TIMEOUT_MS = 15_000;
const MAX_ANSWER_BYTES = 8 * 1024 * 1024;
const MAX_FRAME_CHARS = 1024 * 1024;
const PAGE_SIZE = 200;
const RATE_LIMIT_TRIES = 5;
const HELLO_TIMEOUT_MS = 30_000;
const TICK_MS = 5_000;
// A timer that comes this late means the machine slept.
const SLEPT_MS = 30_000;
const MAX_BACKOFF_MS = 60_000;
const SOON_MS = 60_000;
// A longer wait goes back to the caller, so alerts that wait for a source are
// still looked at. The deadline stays in force.
const INLINE_WAIT_MS = 60_000;
const ANNOUNCED_AGAIN_MS = 3_000;

const WORKSPACE = /^T[A-Z0-9]{2,20}$/;
const CHANNEL = /^[CG][A-Z0-9]{2,20}$/;
const APP = /^A[A-Z0-9]{2,20}$/;
const BOT = /^B[A-Z0-9]{2,20}$/;
const MESSAGE_TS = /^\d{10}\.\d{6}$/;
const METHODS = ["auth.test", "apps.connections.open", "conversations.history"];
// What the core keeps of Slack, and its shape.
export const slackKey = (workspaceId, channelId) => `slack:${workspaceId}:${channelId}`;
export const slackLabel = (channelId) => `slack ${channelId}`;
export const slackLimits = (workspaceId) => METHODS.map((method) => slackKey(workspaceId, method));
export const SLACK_SHAPES = Object.freeze({
  key: /^slack:T[A-Z0-9]{2,20}:[CG][A-Z0-9]{2,20}$/,
  label: /^slack [CG][A-Z0-9]{2,20}$/,
  limit: /^slack:T[A-Z0-9]{2,20}:[a-z.]+$/,
  id: MESSAGE_TS,
});
const HISTORY_SCOPE = { public: "channels:history", private: "groups:history" };
// A new top-level message. The other subtypes are joins, topic changes, edits
// and deletions, which are not messages anyone posted.
const POSTED = new Set([undefined, "bot_message", "file_share", "me_message", "thread_broadcast"]);
// Trying again does not help with these: a person has to change something.
const FATAL = new Set([
  "invalid_auth", "not_authed", "account_inactive", "token_revoked", "token_expired", "missing_scope", "not_allowed_token_type",
  "no_permission", "channel_not_found", "not_in_channel", "access_denied", "team_access_not_granted", "forbidden_team", "org_login_required",
]);

class SlackError extends Error {
  constructor(message, { fatal = false, retryAt = 0, quiet = false } = {}) {
    super(message);
    this.fatal = fatal;
    // Slack's own deadline, and whether the wait for it was already printed.
    this.retryAt = retryAt;
    this.quiet = quiet;
  }
}

function isObject(value) {
  return Boolean(value) && typeof value === "object" && !Array.isArray(value);
}

// The one override of where Slack is, for a rehearsal against a fake Slack. It
// takes an address on this machine and nothing else, so no config can send a
// token to another host.
function parseRehearsalUrl(value) {
  if (value === undefined) return "";
  let url;
  try {
    url = new URL(String(value));
  } catch {
    throw new Error("Chat intake config slack.loopbackApiUrl is not a URL.");
  }
  if (url.protocol !== "http:" || !["127.0.0.1", "[::1]"].includes(url.hostname) || url.username || url.password || url.search || url.hash) {
    throw new Error("Chat intake config slack.loopbackApiUrl must be http on 127.0.0.1 or [::1]. It is only for a rehearsal against a local fake.");
  }
  return `${url.origin}${url.pathname.replace(/\/+$/, "")}`;
}

export function parseSlackIntake(raw, { integrations, credentialName }) {
  if (!WORKSPACE.test(String(raw.workspaceId ?? ""))) throw new Error("Chat intake config slack.workspaceId must be a workspace ID, such as T0EXAMPLE1.");
  const appTokenEnv = credentialName(raw.appTokenEnv, "slack.appTokenEnv");
  const botTokenEnv = credentialName(raw.botTokenEnv, "slack.botTokenEnv");
  if (appTokenEnv === botTokenEnv) throw new Error("Chat intake config slack.appTokenEnv and slack.botTokenEnv must be different variables.");
  if (!Array.isArray(raw.channels) || raw.channels.length === 0 || raw.channels.length > 10) throw new Error("Chat intake config slack.channels must list 1 to 10 channels.");
  const seen = new Set();
  const channels = raw.channels.map((entry, index) => {
    const label = `slack.channels[${index}]`;
    if (!isObject(entry) || !CHANNEL.test(String(entry.id ?? ""))) throw new Error(`Chat intake config ${label} needs a channel ID, such as C0EXAMPLE1. A channel name is not an ID.`);
    if (seen.has(entry.id)) throw new Error(`Chat intake config ${label} repeats a channel.`);
    seen.add(entry.id);
    if (!Object.hasOwn(HISTORY_SCOPE, String(entry.type))) throw new Error(`Chat intake config ${label}.type must be public or private.`);
    if (!Array.isArray(entry.publishers) || entry.publishers.length === 0 || entry.publishers.length > 10) throw new Error(`Chat intake config ${label} needs publishers.`);
    const publishers = entry.publishers.map((publisher, at) => {
      const where = `${label}.publishers[${at}]`;
      if (!isObject(publisher) || !integrations.has(publisher.integration)) throw new Error(`Chat intake config ${where} names an integration that is not in the webhook config.`);
      if (publisher.appId === undefined && publisher.botId === undefined) throw new Error(`Chat intake config ${where} needs a botId or an appId.`);
      if (publisher.botId !== undefined && !BOT.test(String(publisher.botId))) throw new Error(`Chat intake config ${where}.botId must be a bot ID, such as B0EXAMPLE1.`);
      if (publisher.appId !== undefined && !APP.test(String(publisher.appId))) throw new Error(`Chat intake config ${where}.appId must be an app ID, such as A0EXAMPLE1.`);
      return { integration: publisher.integration, botId: publisher.botId ?? "", appId: publisher.appId ?? "" };
    });
    return { id: entry.id, type: entry.type, publishers };
  });
  return { workspaceId: raw.workspaceId, appTokenEnv, botTokenEnv, channels, apiUrl: parseRehearsalUrl(raw.loopbackApiUrl) || SLACK_API };
}

// One Web API call. Slack limits each method for each workspace. Its deadline is
// kept with the cursors and checked before every request, so no wake, channel,
// retry or restart can send one early.
async function call(method, params, token, { apiUrl, httpMethod, intake }) {
  const url = new URL(`${apiUrl}/${method}`);
  for (const [key, value] of Object.entries(params)) if (value !== "") url.searchParams.set(key, String(value));
  const limit = slackKey(intake.config.slack.workspaceId, method);
  for (let attempt = 1; ; attempt += 1) {
    for (;;) {
      const retryAt = intake.blockedUntil(limit);
      const waitMs = retryAt - intake.now().getTime();
      if (waitMs <= 0) break;
      if (waitMs > INLINE_WAIT_MS || attempt > RATE_LIMIT_TRIES) throw new SlackError(`Slack ${method} is rate limited.`, { retryAt, quiet: true });
      await intake.sleep(waitMs, intake.signal);
      if (intake.signal.aborted) throw new SlackError(`Slack ${method} was stopped.`);
    }
    let response;
    let body;
    try {
      response = await intake.fetchImpl(url, {
        method: httpMethod,
        headers: { authorization: `Bearer ${token}` },
        redirect: "error",
        signal: AbortSignal.any([intake.signal, AbortSignal.timeout(REQUEST_TIMEOUT_MS)]),
      });
      if (response.status === 429) response.body?.cancel?.().catch(() => {});
      else body = await readJsonBody(response, MAX_ANSWER_BYTES);
    } catch {
      throw new SlackError(`Slack ${method} did not answer.`);
    }
    if (response.status === 429 || body?.error === "ratelimited") {
      const waitMs = Math.max(1_000, retryAfterMs(response.headers.get("retry-after")));
      await intake.block(limit, waitMs);
      intake.print(`Slack ${method} is rate limited. Waiting ${Math.ceil(waitMs / 1000)}s.\n`);
      continue;
    }
    if (!response.ok || body?.ok !== true) {
      const code = typeof body?.error === "string" && /^[a-z0-9_]{1,64}$/.test(body.error) && !intake.holds(body.error) ? body.error : "request_failed";
      throw new SlackError(`Slack ${method} answered ${code}.`, { fatal: FATAL.has(code) });
    }
    return { body, scopes: response.headers.get("x-oauth-scopes") };
  }
}

function socketAddress(value, apiUrl) {
  let url;
  try {
    url = new URL(String(value));
  } catch {
    throw new SlackError("Slack apps.connections.open gave no usable address.");
  }
  const rehearsal = apiUrl !== SLACK_API;
  const good = rehearsal
    ? url.protocol === "ws:" && ["127.0.0.1", "[::1]"].includes(url.hostname)
    : url.protocol === "wss:" && url.hostname.endsWith(".slack.com");
  if (!good || url.username || url.password) throw new SlackError("Slack apps.connections.open gave an address that is not Slack's.");
  return url.href;
}

function appIdOf(message) {
  const ids = new Set([message.app_id, message.bot_profile?.app_id].filter((id) => typeof id === "string" && id));
  const [id] = ids;
  return ids.size === 1 && APP.test(id) ? id : "";
}

// Two app ids or two bot ids in one message contradict each other, so none of
// them says who posted it.
function contradictsItself(message) {
  const profile = isObject(message.bot_profile) ? message.bot_profile : {};
  return (profile.id != null && profile.id !== message.bot_id)
    || (message.app_id != null && profile.app_id != null && message.app_id !== profile.app_id);
}

// Slack names the workspace of a message in several places, and leaves most of
// them out of most messages. Every one that is there has to be the pinned one.
function fromElsewhere(message, workspaceId) {
  return [message.team, message.team_id, message.source_team, message.user_team, message.bot_profile?.team_id, message.user_profile?.team]
    .some((team) => team != null && team !== workspaceId);
}

// Who posted a message, as Slack says it. A person has no bot_id, whatever name
// and picture they use. Neither the username nor the bot's display name is used.
function originOf(message) {
  return { botId: typeof message.bot_id === "string" && BOT.test(message.bot_id) ? message.bot_id : "", appId: appIdOf(message) };
}

function matches(publisher, origin) {
  if (!origin?.botId) return false;
  if (publisher.botId && publisher.botId !== origin.botId) return false;
  return !publisher.appId || publisher.appId === origin.appId;
}

function isShared(attachment) {
  return attachment.is_share === true || attachment.is_msg_unfurl === true || attachment.is_reply_unfurl === true
    || attachment.message_blocks !== undefined || attachment.channel_id !== undefined;
}

// Slack escapes three characters in text and wraps a link in angle brackets.
function unescapeText(text) {
  return text.replace(/&lt;/g, "<").replace(/&gt;/g, ">").replace(/&amp;/g, "&");
}

const strings = (...values) => values.filter((value) => typeof value === "string" && value !== "");

// The text the publisher wrote: the message, its own attachments, and plain
// section blocks. A link preview holds text from somewhere else and is left out,
// and so are quote blocks, which are never read.
function textsOf(message) {
  const attachments = (Array.isArray(message.attachments) ? message.attachments : [])
    .filter((item) => isObject(item) && item.from_url === undefined && item.original_url === undefined);
  const blocks = [message, ...attachments].flatMap((holder) => (Array.isArray(holder.blocks) ? holder.blocks : []))
    .filter((block) => isObject(block) && (block.type === "section" || block.type === "header" || block.type === "actions"));
  const titles = strings(message.text, ...attachments.flatMap((item) => [item.title, item.pretext]));
  const bodies = strings(...attachments.flatMap((item) => [item.title_link, item.text, item.fallback]));
  const parts = blocks.flatMap((block) => strings(
    block.text?.text,
    ...(Array.isArray(block.fields) ? block.fields.map((field) => field?.text) : []),
    block.accessory?.url,
    ...(Array.isArray(block.elements) ? block.elements.map((element) => element?.url) : []),
  ));
  const all = [...titles, ...bodies, ...parts];
  // Nothing is cut here: an alert line behind the cut would be lost without a word, and
  // the preview is checked for credentials as it came. The answer has a size limit.
  return { texts: all, preview: unescapeText(all[0] ?? "") };
}

// What the harness itself writes. A report that comes back into the channel,
// through any app, is not an alert. A runbook text can have the same heading, so a
// person gets to see it.
const OWN_REPORT = /(?:^|\n)# Triage |Alert claim, not a measurement\./;

export function noteFromMessage(message, { workspaceId, channel, self }) {
  const id = message.ts;
  const note = { id, at: new Date(Number(id.split(".")[0]) * 1000).toISOString() };
  const appId = appIdOf(message);
  if (message.hidden === true || !POSTED.has(message.subtype)) return { ...note, ignore: "not-posted" };
  if ((self.botId && message.bot_id === self.botId) || (self.userId && message.user === self.userId) || (self.appId && appId === self.appId)) {
    return { ...note, ignore: "own-post" };
  }
  const origin = originOf(message);
  const found = channel.publishers.filter((publisher) => matches(publisher, origin));
  if (found.length === 0) return { ...note, problem: "wrong-publisher" };
  if (fromElsewhere(message, workspaceId)) return { ...note, problem: "wrong-workspace" };
  if (contradictsItself(message)) return { ...note, problem: "wrong-publisher" };
  if (found.length > 1) return { ...note, problem: "ambiguous-publisher" };
  const { texts, preview } = textsOf(message);
  const known = { ...note, integrationId: found[0].integration, origin, texts, preview };
  if (texts.some((text) => OWN_REPORT.test(text))) return { ...known, problem: "own-report" };
  if (message.subtype === "thread_broadcast" || (message.thread_ts !== undefined && message.thread_ts !== id)) return { ...known, problem: "thread-reply" };
  if (message.subtype === "file_share" || message.subtype === "me_message") return { ...known, problem: "unsupported-message" };
  if (message.edited !== undefined) return { ...known, problem: "edited" };
  if (Array.isArray(message.attachments) && message.attachments.some((item) => isObject(item) && isShared(item))) return { ...known, problem: "forwarded" };
  return known;
}

function slackChannel(entry, { settings, self, intake, token }) {
  const read = async (params) => {
    const { body } = await call("conversations.history", { channel: entry.id, ...params }, token, { apiUrl: settings.apiUrl, httpMethod: "GET", intake });
    if (!Array.isArray(body.messages)) throw new SlackError("Slack conversations.history gave no messages.");
    const notes = body.messages.filter((message) => isObject(message) && message.type === "message" && typeof message.ts === "string" && MESSAGE_TS.test(message.ts))
      .map((message) => noteFromMessage(message, { workspaceId: settings.workspaceId, channel: entry, self }));
    return { body, notes };
  };
  return {
    key: slackKey(settings.workspaceId, entry.id),
    label: slackLabel(entry.id),
    slackId: entry.id,
    compare: compareTs,
    idAt: slackTs,
    owns({ integrationId, origin }) {
      const found = entry.publishers.filter((publisher) => matches(publisher, origin));
      return found.length === 1 && found[0].integration === integrationId;
    },
    validId: (id) => typeof id === "string" && MESSAGE_TS.test(id),
    async page({ after, next }) {
      const { body, notes } = await read({ oldest: after, limit: PAGE_SIZE, cursor: next });
      const cursor = body.response_metadata?.next_cursor;
      // The cursor alone says there is more, whether or not has_more agrees.
      // More without a way to ask for it would be a silent hole.
      if (body.has_more === true && !cursor) throw new SlackError("Slack conversations.history gave no next page.");
      return { notes, next: typeof cursor === "string" ? cursor : "", limited: body.is_limited === true };
    },
    async one(id) {
      const { notes } = await read({ oldest: id, latest: id, inclusive: true, limit: 1 });
      return notes.find((note) => note.id === id) ?? null;
    },
  };
}

async function identify(settings, token, intake) {
  const { body, scopes } = await call("auth.test", {}, token, { apiUrl: settings.apiUrl, httpMethod: "POST", intake });
  if (body.team_id !== settings.workspaceId) throw new SlackError("The Slack bot token belongs to another workspace than slack.workspaceId.", { fatal: true });
  if (typeof body.bot_id !== "string" || !BOT.test(body.bot_id)) throw new SlackError("Slack auth.test names no bot. slack.botTokenEnv must hold a bot token.", { fatal: true });
  const wanted = new Set(settings.channels.map((channel) => HISTORY_SCOPE[channel.type]));
  if (scopes === null) {
    intake.print("Slack did not list the scopes of the bot token, so they were not checked.\n");
  } else {
    const granted = new Set(scopes.split(",").map((scope) => scope.trim()).filter(Boolean));
    const missing = [...wanted].filter((scope) => !granted.has(scope));
    const extra = [...granted].filter((scope) => !wanted.has(scope)).filter((scope) => /^[a-z._:-]{1,64}$/.test(scope) && !intake.holds(scope));
    if (missing.length > 0) throw new SlackError(`The Slack bot token lacks ${missing.join(", ")}.`, { fatal: true });
    if (granted.size > wanted.size) throw new SlackError(`The Slack bot token has more than ${[...wanted].join(", ")}: ${extra.join(", ") || "other scopes"}. Remove them and reinstall the app.`, { fatal: true });
  }
  return { botId: body.bot_id, userId: typeof body.user_id === "string" ? body.user_id : "", appId: "" };
}

function refuseSelf(settings, self) {
  for (const channel of settings.channels) {
    for (const publisher of channel.publishers) {
      if ((publisher.botId && publisher.botId === self.botId) || (publisher.appId && publisher.appId === self.appId)) {
        throw new SlackError("A pinned publisher is the intake app itself. Pin the app that posts the alerts.", { fatal: true });
      }
    }
  }
}

// One socket, from open to close. Resolves with whether it ever said hello.
function runSocket(address, { settings, self, channels, wake, intake, WebSocketImpl, tickMs }) {
  return new Promise((resolve, reject) => {
    let ready = false;
    let settled = false;
    let socket;
    let lastTick = intake.now().getTime();
    let expires = lastTick + HELLO_TIMEOUT_MS;
    const finish = (error) => {
      if (settled) return;
      settled = true;
      clearInterval(timer);
      intake.signal.removeEventListener("abort", stopped);
      try {
        socket?.close();
      } catch {
        // It never opened.
      }
      if (error) reject(error);
      else resolve(ready);
    };
    const stopped = () => finish();
    const timer = setInterval(() => {
      const at = intake.now().getTime();
      if (at - lastTick > SLEPT_MS + tickMs) {
        intake.print("Woke after a pause. Reconnecting to Slack.\n");
        finish();
      } else if (at > expires) finish();
      lastTick = at;
    }, tickMs);
    intake.signal.addEventListener("abort", stopped, { once: true });

    const onFrame = (data) => {
      if (settled || typeof data !== "string" || data.length > MAX_FRAME_CHARS) return;
      let frame;
      try {
        frame = JSON.parse(data);
      } catch {
        return;
      }
      if (!isObject(frame)) return;
      if (frame.type === "hello") {
        ready = true;
        const seconds = Number(frame.debug_info?.approximate_connection_time);
        expires = intake.now().getTime() + ((Number.isFinite(seconds) && seconds > 0 ? seconds : 3600) + 300) * 1000;
        if (typeof frame.connection_info?.app_id === "string") self.appId = frame.connection_info.app_id;
        try {
          refuseSelf(settings, self);
        } catch (error) {
          finish(error);
          return;
        }
        intake.print("Connected to Slack.\n");
        wake();
        return;
      }
      if (frame.type === "disconnect") {
        if (frame.reason === "link_disabled") intake.print("Slack says Socket Mode is turned off for this app.\n");
        finish();
        return;
      }
      if (typeof frame.envelope_id !== "string") return;
      // The acknowledgement can go out before the message is read, because its id is on
      // disk as announced.
      const acknowledge = () => {
        try {
          socket.send(JSON.stringify({ envelope_id: frame.envelope_id }));
        } catch {
          // The socket is closing. Slack sends the envelope again.
        }
      };
      if (frame.type === "events_api") announce(frame.payload).then(acknowledge, finish);
      else acknowledge();
    };

    const announce = async (payload) => {
      const event = payload?.event;
      if (payload?.team_id !== settings.workspaceId || !isObject(event) || event.type !== "message") return;
      const channel = channels.find((item) => item.slackId === event.channel);
      if (!channel) return;
      const topLevel = event.thread_ts === undefined || event.thread_ts === event.ts;
      if (event.hidden === true || !POSTED.has(event.subtype) || !topLevel || typeof event.ts !== "string" || !MESSAGE_TS.test(event.ts)) {
        intake.print("an edit, a deletion, a thread reply or a channel change is not an alert.\n", `ignored ${channel.label}: `);
        return;
      }
      if (await intake.announce(channel, event.ts)) wake();
    };

    try {
      socket = new WebSocketImpl(address);
    } catch {
      finish();
      return;
    }
    socket.addEventListener("message", (event) => onFrame(event.data));
    socket.addEventListener("close", () => finish());
    // The event may name the address, so nothing of it is printed.
    socket.addEventListener("error", () => finish());
  });
}

export async function startSlackIntake(intake, { WebSocketImpl, tickMs = TICK_MS, soonMs = SOON_MS, backoffMs = 1_000 } = {}) {
  const settings = intake.config.slack;
  const appToken = intake.env[settings.appTokenEnv];
  const botToken = intake.env[settings.botTokenEnv];
  if (!/^(?:xoxe\.)?xapp-/.test(appToken)) throw new Error(`The variable ${settings.appTokenEnv} does not hold an app-level token (xapp-).`);
  if (!/^(?:xoxe\.)?xoxb-/.test(botToken)) throw new Error(`The variable ${settings.botTokenEnv} does not hold a bot token (xoxb-).`);

  let backoff = backoffMs;
  const pause = async (error, signal, atMostMs = Infinity) => {
    if (error && !error.quiet) intake.print(`${error.message} Trying again.\n`);
    const waitMs = Math.ceil(backoff * (0.5 + Math.random() / 2));
    await intake.sleep(Math.min(atMostMs, Math.max(waitMs, (error?.retryAt ?? 0) - intake.now().getTime())), signal);
    backoff = Math.min(backoff * 2, MAX_BACKOFF_MS);
  };
  // Either loop below ending with an error ends the other one too.
  const failed = new AbortController();
  const live = { ...intake, signal: AbortSignal.any([intake.signal, failed.signal]) };
  const self = { botId: "", userId: "", appId: "" };
  const channels = settings.channels.map((entry) => slackChannel(entry, { settings, self, intake: live, token: botToken }));
  await intake.load(channels);
  await intake.open(channels);
  while (!self.botId) {
    if (intake.signal.aborted) return;
    try {
      Object.assign(self, await identify(settings, botToken, intake));
    } catch (error) {
      if (intake.signal.aborted) return;
      if (!(error instanceof SlackError) || error.fatal) throw error;
      // An alert that waits for a source has a deadline, whatever Slack does.
      for (const channel of channels) await intake.retry(channel);
      await pause(error, intake.signal, intake.dueIn(channels));
    }
  }
  refuseSelf(settings, self);
  // The first cursor is on disk before the socket opens.
  await intake.begin(channels);

  let nudge = () => {};
  let nudged = false;
  const wake = () => {
    nudged = true;
    nudge();
  };
  const reading = (async () => {
    // Wait for the first hello, so a message cannot fall between the first read
    // and the moment the socket starts to announce.
    const everyMs = intake.config.catchUp.everyMinutes * 60_000;
    let waitMs = Math.min(everyMs, intake.dueIn(channels));
    while (!live.signal.aborted) {
      if (!nudged) {
        const timeout = new AbortController();
        nudge = () => timeout.abort();
        await intake.sleep(waitMs, AbortSignal.any([live.signal, timeout.signal]));
        nudge = () => {};
        if (live.signal.aborted) return;
      }
      nudged = false;
      waitMs = everyMs;
      // These wait for a source, not for Slack, so they do not depend on what
      // Slack answers below.
      for (const channel of channels) await intake.retry(channel);
      for (const channel of channels) {
        try {
          if (await intake.drain(channel)) waitMs = Math.min(waitMs, soonMs, ANNOUNCED_AGAIN_MS);
        } catch (error) {
          if (live.signal.aborted) return;
          if (!(error instanceof SlackError) || error.fatal) throw error;
          if (!error.quiet) intake.print(`${error.message} The cursor for ${channel.label} did not move.\n`);
          waitMs = Math.min(waitMs, error.retryAt ? Math.max(1_000, error.retryAt - intake.now().getTime()) : soonMs);
        }
      }
      waitMs = Math.min(waitMs, intake.dueIn(channels));
    }
  })();
  const connecting = (async () => {
    while (!live.signal.aborted) {
      try {
        const { body } = await call("apps.connections.open", {}, appToken, { apiUrl: settings.apiUrl, httpMethod: "POST", intake: live });
        const address = socketAddress(body.url, settings.apiUrl);
        if (live.signal.aborted) return;
        if (await runSocket(address, { settings, self, channels, wake, intake: live, WebSocketImpl, tickMs })) backoff = backoffMs;
        if (live.signal.aborted) return;
        intake.print("Disconnected from Slack. Reconnecting.\n");
        await pause(null, live.signal);
      } catch (error) {
        if (live.signal.aborted) return;
        if (!(error instanceof SlackError) || error.fatal) throw error;
        await pause(error, live.signal);
      }
    }
  })();
  const guard = (loop) => loop.catch((error) => {
    failed.abort();
    throw error;
  });
  const results = await Promise.allSettled([guard(reading), guard(connecting)]);
  const broken = results.find((result) => result.status === "rejected");
  if (broken) throw broken.reason;
}
