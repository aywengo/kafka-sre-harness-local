import { listEnvironments } from "./environments.mjs";
import { scrubText } from "./scrub.mjs";
import { triage } from "./triage.mjs";
import { formatWarsaw } from "./time.mjs";

const KEPT_SUBTYPES = new Set(["bot_message", "file_share", "me_message", "thread_broadcast"]);
const PAGE_CAP = 10;
const THREAD_CAP = 20;

export function slackTs(date) {
  const ms = date.getTime();
  const sec = Math.floor(ms / 1000);
  const frac = String(ms % 1000).padStart(3, "0").padEnd(6, "0");
  return `${sec}.${frac}`;
}

export function compareTs(left, right) {
  const [ls, lf = "0"] = String(left).split(".");
  const [rs, rf = "0"] = String(right).split(".");
  const sec = Number(ls) - Number(rs);
  if (sec !== 0) return sec;
  return Number(lf.padEnd(6, "0")) - Number(rf.padEnd(6, "0"));
}

function escapeRegExp(value) {
  return value.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

function redactToken(message, token) {
  let text = String(message || "Slack draft failed.");
  if (token) text = text.split(token).join("[redacted]");
  return text.replace(/xox[baprs]-[A-Za-z0-9-]+/g, "[redacted]");
}

export function environmentsNamedIn(text, environments) {
  const hits = [];
  for (const environment of environments) {
    const pattern = new RegExp(`(?:^|[^A-Za-z0-9_])${escapeRegExp(environment.name)}(?:$|[^A-Za-z0-9_])`);
    if (pattern.test(text)) hits.push(environment);
  }
  return hits;
}

export function messageText(message) {
  const parts = [];
  if (message?.text) parts.push(String(message.text));
  for (const attachment of message?.attachments ?? []) {
    if (attachment?.title) parts.push(String(attachment.title));
    if (attachment?.text) parts.push(String(attachment.text));
    else if (attachment?.fallback) parts.push(String(attachment.fallback));
  }
  return parts.join("\n").slice(0, 4000);
}

export function mentionsUser(text, userId) {
  return text.includes(`<@${userId}>`) || text.includes(`<@${userId}|`);
}

export function isDirect(conversation) {
  return conversation?.is_im === true || conversation?.is_mpim === true;
}

export function keepMessage(message, conversation, userId) {
  if (!message || message.type !== "message" || !message.ts) return false;
  if (message.subtype && !KEPT_SUBTYPES.has(message.subtype)) return false;
  if (message.user && message.user === userId) return false;
  const text = messageText(message);
  if (!text.trim()) return false;
  if (isDirect(conversation)) return true;
  return mentionsUser(text, userId);
}

export function renderSlackDraft(draft) {
  const when = formatWarsaw(new Date(draft.at));
  const where = draft.channelName ? `${draft.channel} ${draft.channelName}` : draft.channel;
  const lines = [
    "# Slack draft",
    "",
    "Status: not sent",
    `When: ${when}`,
    `Conversation: ${where}`,
    `Kind: ${draft.kind}`,
    `From: ${draft.user || "(unknown)"}`,
    ...(draft.permalink ? [`Link: ${draft.permalink}`] : []),
    "",
    "Paste Findings and Not checked. Leave the Model section out of Slack.",
    "",
    "## Message",
    "",
    draft.text.trim() || "(empty)",
    "",
  ];
  if (draft.report) {
    lines.push(draft.report.markdown.trim(), "");
    return lines.join("\n");
  }
  const known = draft.known.length ? draft.known.join(", ") : "(none)";
  lines.push(
    "## Reply",
    "",
    draft.reason,
    `Known environments: ${known}.`,
    "kubectl was not run.",
    "",
  );
  return lines.join("\n");
}

async function slackCall(method, params, token, fetchImpl, httpMethod) {
  if (!/^[a-z]+\.[a-z_]+$/.test(method)) throw new Error("Slack request failed.");
  const url = new URL(`https://slack.com/api/${method}`);
  if (url.hostname !== "slack.com" || url.protocol !== "https:") throw new Error("Slack request failed.");
  for (const [key, value] of Object.entries(params)) {
    if (value == null || value === "") continue;
    url.searchParams.set(key, String(value));
  }
  let response;
  try {
    response = await fetchImpl(url, {
      method: httpMethod,
      headers: { authorization: `Bearer ${token}` },
      redirect: "error",
      signal: AbortSignal.timeout(10_000),
    });
  } catch {
    throw new Error("Slack request failed.");
  }
  if (response.status === 429) throw new Error("Slack ratelimited.");
  let body;
  try {
    body = await response.json();
  } catch {
    throw new Error("Slack request failed.");
  }
  if (!response.ok || body?.ok !== true) {
    const code = typeof body?.error === "string" && /^[a-z0-9_]{1,64}$/.test(body.error)
      ? body.error
      : "request_failed";
    throw new Error(`Slack ${method} ${code}.`);
  }
  return body;
}

async function collectPages(method, params, token, fetchImpl) {
  const rows = [];
  let cursor = "";
  for (let page = 0; page < PAGE_CAP; page += 1) {
    const body = await slackCall(method, { ...params, cursor }, token, fetchImpl, "GET");
    rows.push(body);
    cursor = body.response_metadata?.next_cursor || "";
    if (!cursor) return rows;
  }
  throw new Error(`Slack ${method} still has more pages.`);
}

function dedupe(messages) {
  const seen = new Set();
  const out = [];
  for (const message of messages) {
    if (!message?.ts || seen.has(message.ts)) continue;
    seen.add(message.ts);
    out.push(message);
  }
  return out.sort((left, right) => compareTs(left.ts, right.ts));
}

async function historySince(channel, oldest, token, fetchImpl) {
  const collected = [];
  let latest = "";
  for (let page = 0; page < PAGE_CAP; page += 1) {
    const body = await slackCall(
      "conversations.history",
      { channel, oldest, latest, limit: 100 },
      token,
      fetchImpl,
      "GET",
    );
    const messages = body.messages ?? [];
    collected.push(...messages);
    if (!body.has_more || messages.length === 0) return collected;
    latest = messages.reduce((min, message) => (compareTs(message.ts, min) < 0 ? message.ts : min), messages[0].ts);
  }
  throw new Error("Slack conversations.history still has more pages.");
}

async function repliesSince(channel, threadTs, oldest, token, fetchImpl) {
  const collected = [];
  let cursor = "";
  for (let page = 0; page < PAGE_CAP; page += 1) {
    const body = await slackCall(
      "conversations.replies",
      { channel, ts: threadTs, oldest, cursor, limit: 200 },
      token,
      fetchImpl,
      "GET",
    );
    collected.push(...(body.messages ?? []));
    cursor = body.response_metadata?.next_cursor || "";
    if (!cursor || body.has_more !== true) return collected;
  }
  throw new Error("Slack conversations.replies still has more pages.");
}

async function messagesSince(conversation, oldest, token, fetchImpl) {
  const history = await historySince(conversation.id, oldest, token, fetchImpl);
  const collected = [...history];
  let threads = 0;
  for (const message of history) {
    if (!message.thread_ts || !message.reply_count || !message.latest_reply) continue;
    if (compareTs(message.latest_reply, oldest) <= 0) continue;
    threads += 1;
    if (threads > THREAD_CAP) throw new Error("Slack thread cap reached.");
    const replies = await repliesSince(conversation.id, message.thread_ts, oldest, token, fetchImpl);
    collected.push(...replies);
  }
  return dedupe(collected).filter((message) => compareTs(message.ts, oldest) > 0);
}

// Where messages come from. A source answers four questions: who the person
// is, which conversations there are, which messages in one are newer than a
// cursor, and which of those are worth a draft. This one asks the Slack API as
// the owner of SLACK_TOKEN. slack-source.mjs has one that runs a command the
// person configures, for a setup where the harness holds no Slack token.
export function tokenSource(token, fetchImpl = globalThis.fetch) {
  return {
    kind: "token",
    async identify() {
      const auth = await slackCall("auth.test", {}, token, fetchImpl, "POST");
      if (!auth.user_id) throw new Error("Slack auth.test returned no user_id.");
      return { userId: auth.user_id };
    },
    async conversations() {
      const pages = await collectPages(
        "users.conversations",
        {
          types: "im,mpim,public_channel,private_channel",
          exclude_archived: "true",
          limit: 200,
        },
        token,
        fetchImpl,
      );
      return pages.flatMap((page) => page.channels ?? []);
    },
    messagesSince: (conversation, oldest) => messagesSince(conversation, oldest, token, fetchImpl),
    // A conversation seen for the first time is marked at "now": history from
    // before the poller started is not drafted.
    initialCursor: (conversation, nowTs) => nowTs,
    keep: (message, conversation, userId) => keepMessage(message, conversation, userId),
  };
}

export async function pollSlack(options) {
  const token = options.token ?? "";
  const source = options.source ?? tokenSource(token, options.fetchImpl ?? globalThis.fetch);
  const now = options.now ?? new Date();
  const nowTs = slackTs(now);
  const previous = options.state ?? {};
  const { userId } = await source.identify();
  const cursors = previous.userId === userId ? { ...(previous.cursors ?? {}) } : {};
  const state = { userId, cursors };
  const conversations = await source.conversations();
  const environments = listEnvironments(options.config);
  const drafts = [];

  for (const conversation of conversations) {
    if (!conversation?.id) continue;
    if (!state.cursors[conversation.id]) {
      state.cursors[conversation.id] = source.initialCursor(conversation, nowTs);
      continue;
    }
    const messages = await source.messagesSince(conversation, state.cursors[conversation.id]);
    let cursor = state.cursors[conversation.id];
    for (const message of messages) {
      if (!source.keep(message, conversation, userId)) {
        cursor = message.ts;
        state.cursors[conversation.id] = cursor;
        continue;
      }
      try {
        const draft = await draftMessage(message, conversation, {
          ...options,
          environments,
          userId,
          now,
        });
        if (options.writeDraft) draft.file = await options.writeDraft(draft);
        drafts.push(draft);
        cursor = message.ts;
        state.cursors[conversation.id] = cursor;
      } catch (error) {
        state.cursors[conversation.id] = cursor;
        return { state, drafts, userId, error: redactToken(error.message, token) };
      }
    }
  }

  return { state, drafts, userId, error: "" };
}

async function draftMessage(message, conversation, options) {
  // The message is scrubbed at the source: the draft shows it even when no
  // triage runs, and the draft file is kept.
  const text = scrubText(messageText(message));
  const hits = environmentsNamedIn(text, options.environments);
  const base = {
    at: options.now.toISOString(),
    channel: conversation.id,
    channelName: conversation.name || "",
    kind: isDirect(conversation) ? "dm" : "mention",
    user: message.user || message.bot_id || "",
    permalink: typeof message.permalink === "string" ? message.permalink : "",
    ts: message.ts,
    text,
    known: options.environments.map((environment) => environment.name),
    report: null,
    reason: "",
  };
  if (hits.length !== 1) {
    base.reason = hits.length === 0
      ? "The message does not name one environment."
      : `The message names more than one environment (${hits.map((hit) => hit.name).join(", ")}).`;
    base.markdown = renderSlackDraft(base);
    return base;
  }
  const report = await triage({
    source: "slack",
    cluster: hits[0].name,
    text,
  }, {
    config: options.config,
    noLlm: Boolean(options.noLlm),
    maxRetries: options.maxRetries,
    llm: options.llm,
    now: options.now,
    execImpl: options.execImpl,
    fetchImpl: options.fetchImpl,
  });
  base.report = report;
  base.markdown = renderSlackDraft(base);
  return base;
}
