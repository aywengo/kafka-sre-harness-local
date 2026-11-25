import assert from "node:assert/strict";
import os from "node:os";
import { mkdtemp, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { pollSlack, renderSlackDraft } from "../src/slack.mjs";
import {
  MAX_MESSAGES,
  commandSource,
  loadSlackConfig,
  normalizeSlackConfig,
  parseReaderOutput,
} from "../src/slack-source.mjs";

const NOW = new Date("2026-11-20T18:00:00.000Z");

function config() {
  return {
    environments: [
      { name: "lab", kubeContext: "kind-lab", namespace: "kafka", trust: "allow-all" },
      { name: "prod", kubeContext: "prod-strimzi", namespace: "kafka", trust: "read-only" },
    ],
  };
}

// A reader that prints what it is given, the way a real one prints to stdout.
function reader(output) {
  const calls = [];
  const execImpl = (command, args, options) => {
    calls.push({ command, args, options });
    const pending = Promise.resolve({ stdout: typeof output === "function" ? output() : output, stderr: "" });
    pending.child = { stdin: { end() { calls.at(-1).stdinClosed = true; } } };
    return pending;
  };
  return { calls, execImpl };
}

function failingReader(error) {
  return (command, args, options) => {
    const pending = Promise.reject(error);
    pending.child = { stdin: { end() {} } };
    pending.catch(() => {});
    return pending;
  };
}

const COMMAND = { source: "command", command: "my-reader", args: ["--recent"], timeoutMs: 5000 };
const line = (row) => JSON.stringify(row);

test("the token is the default source, and a command needs a command", () => {
  assert.deepEqual(normalizeSlackConfig({}), { source: "token" });
  assert.deepEqual(normalizeSlackConfig({ source: "token", command: "ignored" }), { source: "token" });
  assert.deepEqual(normalizeSlackConfig({ command: "my-reader" }), { source: "command", command: "my-reader", args: [], timeoutMs: 60_000 });
  assert.deepEqual(normalizeSlackConfig({ enabled: false }), { source: "off" }, "off is a state of its own, not 'no config'");
  const full = normalizeSlackConfig({ source: "command", command: "/opt/tools/read.sh", args: ["--recent", "a b"], timeoutSeconds: 5 });
  assert.deepEqual(full, { source: "command", command: "/opt/tools/read.sh", args: ["--recent", "a b"], timeoutMs: 5000 });
  assert.equal(normalizeSlackConfig({ command: "~/bin/read" }).command, path.join(os.homedir(), "bin/read"));
});

test("a config that could smuggle a shell command or a bad value is refused", () => {
  for (const command of ["", "my reader", "a;rm -rf ~", "$(x)", "-x", "a|b", "a`b`", "a&b"]) {
    assert.throws(() => normalizeSlackConfig({ source: "command", command }), /command/, JSON.stringify(command));
  }
  assert.throws(() => normalizeSlackConfig({ source: "pigeon" }), /source/);
  assert.throws(() => normalizeSlackConfig({ command: "x", args: [1] }), /args/);
  assert.throws(() => normalizeSlackConfig({ command: "x", args: ["a\nb"] }), /args/);
  assert.throws(() => normalizeSlackConfig({ command: "x", timeoutSeconds: 0 }), /timeoutSeconds/);
  assert.throws(() => normalizeSlackConfig({ command: "x", timeoutSeconds: 301 }), /timeoutSeconds/);
  assert.throws(() => normalizeSlackConfig([]), /object/);
});

test("no file means no config; a broken file says what is wrong", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "slack-config-"));
  assert.equal(await loadSlackConfig(path.join(dir, "none.json")), null);
  await writeFile(path.join(dir, "bad.json"), "{nope", "utf8");
  await assert.rejects(() => loadSlackConfig(path.join(dir, "bad.json")), /not valid JSON/);
  await writeFile(path.join(dir, "ok.json"), JSON.stringify({ command: "my-reader" }), "utf8");
  assert.equal((await loadSlackConfig(path.join(dir, "ok.json"))).source, "command");
  await writeFile(path.join(dir, "off.json"), JSON.stringify({ enabled: false, command: "ignored" }), "utf8");
  assert.deepEqual(await loadSlackConfig(path.join(dir, "off.json")), { source: "off" }, "whatever else the file says");
});

test("the reader may print one array or one object per line, with a Slack ts or an ISO time", () => {
  const row = { channel: "D1", ts: "1700000000.000100", text: "prod is slow", user: "alex", direct: true, channelName: "alex" };
  const fromArray = parseReaderOutput(JSON.stringify([row]));
  const fromLines = parseReaderOutput(`${line(row)}\n\n${line({ ...row, ts: "1700000001.000100" })}\n`);
  assert.equal(fromArray.length, 1);
  assert.equal(fromLines.length, 2, "blank lines are ignored");
  assert.deepEqual(fromArray[0].conversation, { id: "D1", name: "alex", is_im: true });
  assert.deepEqual(fromArray[0].message, { type: "message", ts: "1700000000.000100", text: "prod is slow", user: "alex" });

  const iso = parseReaderOutput(line({ channel: "C1", time: "2026-11-20T18:00:00.000Z", text: "hi" }));
  assert.equal(iso[0].message.ts, "1795197600.000000");
  assert.equal(iso[0].conversation.is_im, false, "a channel unless it says direct");
  assert.deepEqual(parseReaderOutput(""), []);
  assert.deepEqual(parseReaderOutput("  \n "), []);
});

test("output the poller cannot use fails loudly, and says which message", () => {
  const ok = { channel: "D1", ts: "1700000000.000100", text: "x" };
  assert.throws(() => parseReaderOutput("not json"), /line 1 is not JSON/);
  assert.throws(() => parseReaderOutput(`${line(ok)}\nnope`), /line 2 is not JSON/);
  assert.throws(() => parseReaderOutput("[1,"), /does not parse/);
  assert.throws(() => parseReaderOutput('{"a":1}\n[]'), /message 1 needs "channel"/);
  assert.throws(() => parseReaderOutput(line({ ...ok, channel: "" })), /message 1 needs "channel"/);
  assert.throws(() => parseReaderOutput(line({ ts: ok.ts, text: "x" })), /needs "channel"/);
  assert.throws(() => parseReaderOutput(line({ channel: "D1", text: "x" })), /needs "ts"/);
  assert.throws(() => parseReaderOutput(line({ channel: "D1", ts: "yesterday", text: "x" })), /needs "ts"/);
  assert.throws(() => parseReaderOutput(line({ channel: "D1", ts: ok.ts })), /needs "text"/);
  assert.throws(() => parseReaderOutput(`${line(ok)}\n${line({ channel: "D2" })}`), /message 2/);
  assert.throws(() => parseReaderOutput("7"), /array or one JSON object per line|not an object/);
  const many = Array.from({ length: MAX_MESSAGES + 1 }, (_, i) => ({ ...ok, ts: `1700000000.${String(i).padStart(6, "0")}` }));
  assert.throws(() => parseReaderOutput(JSON.stringify(many)), new RegExp(`limit is ${MAX_MESSAGES}`));
});

test("a permalink is kept only when it is a web link, and long text is cut", () => {
  const base = { channel: "D1", ts: "1700000000.000100", text: "x" };
  assert.equal(parseReaderOutput(line({ ...base, permalink: "https://chat.example/p/1" }))[0].message.permalink, "https://chat.example/p/1");
  for (const permalink of ["javascript:alert(1)", "file:///etc/passwd", "not a url", "ftp://x/y", 5]) {
    assert.equal("permalink" in parseReaderOutput(line({ ...base, permalink }))[0].message, false, String(permalink));
  }
  assert.equal(parseReaderOutput(line({ ...base, text: "y".repeat(9000) }))[0].message.text.length, 4000);
});

test("the reader runs as configured, with no shell, and its stdin is closed", async () => {
  const { calls, execImpl } = reader("");
  await commandSource(COMMAND, { execImpl }).conversations();
  assert.equal(calls.length, 1);
  assert.equal(calls[0].command, "my-reader");
  assert.deepEqual(calls[0].args, ["--recent"]);
  assert.equal(calls[0].options.timeout, 5000);
  assert.equal("shell" in calls[0].options, false);
  assert.equal(calls[0].stdinClosed, true, "a reader that asks a question sees end-of-input");
});

test("a reader that cannot run fails with a reason, and no token or output leaks into it", async () => {
  const missing = Object.assign(new Error("spawn my-reader ENOENT"), { code: "ENOENT" });
  await assert.rejects(() => commandSource(COMMAND, { execImpl: failingReader(missing) }).conversations(), /"my-reader" was not found/);
  const slow = Object.assign(new Error("killed"), { killed: true, signal: "SIGTERM" });
  await assert.rejects(() => commandSource(COMMAND, { execImpl: failingReader(slow) }).conversations(), /timed out after 5s/);
  const broke = Object.assign(new Error("Command failed"), { stderr: "auth expired\nsecond line", stdout: "private message text" });
  await assert.rejects(() => commandSource(COMMAND, { execImpl: failingReader(broke) }).conversations(), (error) => {
    assert.match(error.message, /The Slack reader failed: auth expired$/);
    assert.equal(error.message.includes("private message text"), false, "what it printed is not echoed");
    return true;
  });
});

test("messages are grouped by conversation, ordered, de-duplicated, and filtered by cursor", async () => {
  const out = [
    { channel: "D1", ts: "1700000003.000000", text: "third", direct: true },
    { channel: "D1", ts: "1700000001.000000", text: "first", direct: true },
    { channel: "D1", ts: "1700000001.000000", text: "first again", direct: true },
    { channel: "C9", ts: "1700000002.000000", text: "elsewhere", channelName: "#ops" },
  ].map(line).join("\n");
  const source = commandSource(COMMAND, { execImpl: reader(out).execImpl });
  const conversations = await source.conversations();
  assert.deepEqual(conversations.map((c) => [c.id, c.is_im, c.name]), [["D1", true, ""], ["C9", false, "#ops"]]);
  const d1 = conversations[0];
  assert.deepEqual((await source.messagesSince(d1, "0")).map((m) => m.text), ["first again", "third"], "one per ts, in order");
  assert.deepEqual((await source.messagesSince(d1, "1700000001.000000")).map((m) => m.text), ["third"]);
  assert.deepEqual(await source.messagesSince({ id: "nope" }, "0"), []);
  assert.equal(source.initialCursor(d1, "9999999999.000000"), "1700000003.000000", "marked at its newest message");
  assert.equal(source.initialCursor({ id: "new" }, "9999999999.000000"), "9999999999.000000");
  assert.equal(source.keep({ text: "  " }), false);
  assert.equal(source.keep({ text: "x" }), true);
  assert.deepEqual(await source.identify(), { userId: "command:my-reader" });
});

test("through the poller: the first poll marks, a later message is drafted once, nothing is posted", async () => {
  const messages = [{ channel: "D1", ts: "1700000000.000100", text: "old question about prod", user: "alex", direct: true }];
  let output = () => messages.map(line).join("\n");
  const written = [];
  const options = (state) => ({
    config: config(),
    state,
    now: NOW,
    noLlm: true,
    source: commandSource(COMMAND, { execImpl: reader(() => output()).execImpl }),
    writeDraft: async (draft) => { written.push(draft); return `slack-${draft.channel}.md`; },
  });

  const first = await pollSlack(options({}));
  assert.equal(first.error, "");
  assert.equal(first.drafts.length, 0, "history from before the poller started is not drafted");
  assert.equal(first.state.cursors.D1, "1700000000.000100");

  messages.push({ channel: "D1", ts: "1700000099.000200", text: "is everything fine?", user: "alex", direct: true, permalink: "https://chat.example/p/2" });
  const second = await pollSlack(options(first.state));
  assert.equal(second.drafts.length, 1);
  assert.equal(second.drafts[0].text, "is everything fine?");
  assert.equal(second.drafts[0].kind, "dm");
  assert.equal(second.drafts[0].permalink, "https://chat.example/p/2");
  assert.match(second.drafts[0].markdown, /Status: not sent/);
  assert.match(second.drafts[0].markdown, /Link: https:\/\/chat\.example\/p\/2/);
  assert.match(second.drafts[0].markdown, /does not name one environment/, "no environment named, so kubectl was not run");

  const third = await pollSlack(options(second.state));
  assert.equal(third.drafts.length, 0, "the same message is not drafted twice");
  assert.equal(written.length, 1);
});

test("changing the reader starts afresh instead of reusing another reader's cursors", async () => {
  const out = line({ channel: "D1", ts: "1700000000.000100", text: "x", direct: true });
  const state = { userId: "command:another-reader", cursors: { D1: "1.000000" } };
  const result = await pollSlack({
    config: config(), state, now: NOW, noLlm: true,
    source: commandSource(COMMAND, { execImpl: reader(out).execImpl }),
  });
  assert.equal(result.drafts.length, 0, "treated as a first poll");
  assert.equal(result.state.cursors.D1, "1700000000.000100");
  assert.equal(result.state.userId, "command:my-reader");
});

test("a draft without a link does not print a Link line", () => {
  const markdown = renderSlackDraft({ at: NOW.toISOString(), channel: "D1", channelName: "", kind: "dm", user: "alex", text: "hi", known: ["lab"], report: null, reason: "The message does not name one environment." });
  assert.equal(markdown.includes("Link:"), false);
});
