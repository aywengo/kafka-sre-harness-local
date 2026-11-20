import assert from "node:assert/strict";
import test from "node:test";
import { keepMessage, pollSlack } from "../src/slack.mjs";

const TOKEN = "xoxb-test-token";
const NOW = new Date("2026-11-20T18:00:00.000Z");

function config() {
  return {
    environments: [
      { name: "lab", kubeContext: "kind-lab", namespace: "kafka", trust: "allow-all" },
      { name: "prod", kubeContext: "prod-strimzi", namespace: "kafka", trust: "read-only" },
    ],
  };
}

function json(body, status = 200) {
  return {
    status,
    ok: status >= 200 && status < 300,
    async json() { return body; },
  };
}

function route(handler) {
  const calls = [];
  return {
    calls,
    async fetch(url, init) {
      const parsed = new URL(url);
      calls.push({ href: parsed.href, method: init.method, authorization: init.headers.authorization });
      assert.equal(parsed.hostname, "slack.com");
      assert.equal(parsed.protocol, "https:");
      assert.equal(parsed.href.includes(TOKEN), false);
      assert.equal(init.redirect, "error");
      return handler(parsed, init);
    },
  };
}

test("a DM is kept and a channel message is kept only when it mentions the user", () => {
  const direct = { id: "D1", is_im: true };
  const channel = { id: "C1", is_channel: true };
  assert.equal(keepMessage({ type: "message", user: "U2", text: "prod is not ready", ts: "2" }, direct, "U1"), true);
  assert.equal(keepMessage({ type: "message", user: "U1", text: "prod is not ready", ts: "2" }, direct, "U1"), false);
  assert.equal(keepMessage({ type: "message", user: "U2", text: "prod is not ready", ts: "2" }, channel, "U1"), false);
  assert.equal(keepMessage({
    type: "message",
    user: "U2",
    text: "hey <@U1> prod is not ready",
    ts: "2",
  }, channel, "U1"), true);
  assert.equal(keepMessage({
    type: "message",
    subtype: "channel_join",
    user: "U2",
    text: "joined",
    ts: "2",
  }, direct, "U1"), false);
});

test("the first poll only marks conversations", async () => {
  const slack = route((url) => {
    if (url.pathname === "/api/auth.test") return json({ ok: true, user_id: "U1" });
    if (url.pathname === "/api/users.conversations") {
      return json({
        ok: true,
        channels: [
          { id: "D1", is_im: true, user: "U2" },
          { id: "C1", name: "alerts", is_channel: true },
        ],
      });
    }
    return json({ ok: false, error: "unexpected" });
  });
  const result = await pollSlack({
    token: TOKEN,
    config: config(),
    now: NOW,
    fetchImpl: slack.fetch,
    state: {},
  });
  assert.equal(result.drafts.length, 0);
  assert.equal(result.state.userId, "U1");
  assert.ok(result.state.cursors.D1);
  assert.ok(result.state.cursors.C1);
  assert.equal(slack.calls.some((call) => call.href.includes("conversations.history")), false);
  assert.equal(slack.calls.some((call) => call.href.includes("chat.postMessage")), false);
});

test("a later poll drafts a DM and a mention and does not post", async () => {
  const execs = [];
  const slack = route((url) => {
    if (url.pathname === "/api/auth.test") return json({ ok: true, user_id: "U1" });
    if (url.pathname === "/api/users.conversations") {
      return json({
        ok: true,
        channels: [
          { id: "D1", is_im: true, user: "U2" },
          { id: "C1", name: "alerts", is_channel: true },
        ],
      });
    }
    if (url.pathname === "/api/conversations.history" && url.searchParams.get("channel") === "D1") {
      return json({
        ok: true,
        messages: [
          { type: "message", user: "U2", text: "hello", ts: "200.000100" },
          { type: "message", user: "U2", text: "prod is not ready", ts: "200.000200" },
          { type: "message", user: "U1", text: "prod is not ready", ts: "200.000300" },
        ],
      });
    }
    if (url.pathname === "/api/conversations.history" && url.searchParams.get("channel") === "C1") {
      return json({
        ok: true,
        messages: [
          { type: "message", user: "U2", text: "someone else said prod", ts: "200.000400" },
          {
            type: "message",
            user: "U2",
            text: "<@U1|kafka> lab and prod are both unhealthy",
            ts: "200.000500",
          },
          {
            type: "message",
            user: "U9",
            text: "hey <@U1> check the thread",
            ts: "200.000600",
            thread_ts: "200.000600",
            reply_count: 1,
            latest_reply: "200.000700",
          },
        ],
      });
    }
    if (url.pathname === "/api/conversations.replies") {
      return json({
        ok: true,
        messages: [
          { type: "message", user: "U9", text: "hey <@U1> check the thread", ts: "200.000600" },
          { type: "message", user: "U2", text: "<@U1> prod broker restarted", ts: "200.000700" },
        ],
      });
    }
    return json({ ok: false, error: "unexpected" });
  });
  const result = await pollSlack({
    token: TOKEN,
    config: config(),
    now: NOW,
    noLlm: true,
    fetchImpl: slack.fetch,
    execImpl: async (_bin, args) => {
      execs.push(args);
      return { stdout: JSON.stringify({ items: [] }) };
    },
    state: { userId: "U1", cursors: { D1: "100.000000", C1: "100.000000" } },
  });
  assert.equal(result.error, "");
  assert.equal(result.drafts.length, 5);
  assert.equal(result.drafts[0].kind, "dm");
  assert.match(result.drafts[0].markdown, /Status: not sent/);
  assert.match(result.drafts[0].markdown, /kubectl was not run/);
  assert.equal(result.drafts[1].report.cluster, "prod");
  assert.equal(result.drafts[1].report.playbook, "pod-not-ready");
  assert.match(result.drafts[2].markdown, /more than one environment/);
  assert.match(result.drafts[3].markdown, /does not name one environment/);
  assert.equal(result.drafts[4].kind, "mention");
  assert.equal(result.drafts[4].report.cluster, "prod");
  assert.equal(result.drafts.filter((draft) => draft.report).length, 2);
  assert.equal(execs.length, 6);
  assert.equal(execs.every((args) => args[0] === "--context" && args[1] === "prod-strimzi"), true);
  assert.equal(slack.calls.some((call) => call.href.includes("chat.postMessage")), false);
  assert.equal(result.state.cursors.D1, "200.000300");
  assert.equal(result.state.cursors.C1, "200.000700");
});

test("a Slack failure does not reveal the token or advance past the failed draft", async () => {
  let drafted = 0;
  const slack = route((url) => {
    if (url.pathname === "/api/auth.test") return json({ ok: true, user_id: "U1" });
    if (url.pathname === "/api/users.conversations") {
      return json({ ok: true, channels: [{ id: "D1", is_im: true }] });
    }
    return json({
      ok: true,
      messages: [
        { type: "message", user: "U2", text: "prod is not ready", ts: "200.000100" },
        { type: "message", user: "U2", text: "prod restarted", ts: "200.000200" },
      ],
    });
  });
  const result = await pollSlack({
    token: TOKEN,
    config: config(),
    now: NOW,
    noLlm: true,
    fetchImpl: slack.fetch,
    execImpl: async () => ({ stdout: JSON.stringify({ items: [] }) }),
    writeDraft: async () => {
      drafted += 1;
      if (drafted === 2) throw new Error(`write failed near ${TOKEN}`);
      return "/tmp/draft.md";
    },
    state: { userId: "U1", cursors: { D1: "100.000000" } },
  });
  assert.equal(result.drafts.length, 1);
  assert.equal(result.state.cursors.D1, "200.000100");
  assert.match(result.error, /write failed/);
  assert.equal(result.error.includes(TOKEN), false);
});

test("a transport error does not include the token or the URL", async () => {
  await assert.rejects(
    () => pollSlack({
      token: TOKEN,
      config: config(),
      now: NOW,
      fetchImpl: async () => {
        throw new Error(`boom ${TOKEN} https://slack.com/api/auth.test?token=${TOKEN}`);
      },
      state: {},
    }),
    (error) => {
      assert.equal(error.message, "Slack request failed.");
      return true;
    },
  );
});

test("auth failure names the Slack error and hides the token", async () => {
  const slack = route(() => json({ ok: false, error: "invalid_auth" }));
  await assert.rejects(
    () => pollSlack({ token: TOKEN, config: config(), now: NOW, fetchImpl: slack.fetch, state: {} }),
    (error) => {
      assert.match(error.message, /auth\.test invalid_auth/);
      assert.equal(error.message.includes(TOKEN), false);
      return true;
    },
  );
});
