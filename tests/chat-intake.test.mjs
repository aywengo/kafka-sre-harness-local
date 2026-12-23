// Chat intake against a loopback Slack and loopback provider APIs. Nothing here
// reaches a real workspace, a real provider account or a cluster.

import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { access, mkdir, mkdtemp, readFile, readdir, writeFile } from "node:fs/promises";
import { hostname, tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { parseNotification, sameStart } from "../src/alert-sources.mjs";
import { parseChatIntakeConfig, runChatIntakeCommand, sleepFor } from "../src/chat-intake.mjs";
import { acquireFileLock, FileLockTimeoutError, withStateLock } from "../src/lock.mjs";
import { scrubText } from "../src/scrub.mjs";
import { noteFromMessage } from "../src/slack-intake.mjs";
import { chatOccurrenceId, handleWebhookRequest, loadWebhookConfig, parseWebhookConfig, signGrafana, signPagerDuty, trustedOccurrence } from "../src/webhooks.mjs";
import {
  APP_TOKEN, BOT_TOKEN, ENV, TICKET, WORKSPACE,
  fixture, flagsOf, root, startCli, startFakeProviders, startFakeSlack, until, writeConfigs, writeStubKubectl,
} from "./fake-chat.mjs";

const WEBHOOK_ENV = {
  GRAFANA_WEBHOOK_SECRET: "test-grafana-secret",
  PAGERDUTY_WEBHOOK_SECRET: "test-pagerduty-secret",
  ALERTMANAGER_WEBHOOK_TOKEN: "test-alertmanager-token",
};
const NINE = "2026-12-21T08:00:00.123456789Z";
const AM_ID = `amfingerprint01:${NINE}`;
const CLUSTERS = JSON.parse(await readFile(path.join(root, "config", "clusters.example.json"), "utf8"));

function kubectl(args) {
  const pod = { metadata: { name: "demo-broker-0" }, status: { phase: "Running", containerStatuses: [{ name: "kafka", ready: true, restartCount: 0 }] } };
  const kafka = { metadata: { name: "demo" }, status: { kafkaVersion: "4.0.0", conditions: [{ type: "Ready", status: "True" }] } };
  if (args.includes("pods")) return { items: [pod] };
  if (args.includes("events")) return { items: [] };
  return { items: [kafka] };
}

async function world(t, change = {}) {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-chat-"));
  const slack = await startFakeSlack();
  const providers = await startFakeProviders();
  const files = await writeConfigs(dir, slack, providers, change);
  const box = { dir, slack, providers, files, reads: [], sleeps: [], shift: 0, runs: [] };
  box.now = () => new Date(Date.now() + box.shift);
  box.json = async (name) => JSON.parse(await readFile(files[name], "utf8"));
  box.reports = async () => {
    try {
      return (await readdir(path.join(files.outbox, "webhooks"))).filter((name) => name.endsWith(".md"));
    } catch {
      return [];
    }
  };
  box.rows = async () => {
    try {
      return (await box.json("review")).notifications;
    } catch {
      return [];
    }
  };
  box.stored = async () => {
    try {
      return Object.values((await box.json("state")).occurrences);
    } catch {
      return [];
    }
  };
  box.start = (extra = {}, env = ENV) => {
    const stop = new AbortController();
    const run = { out: "", stop };
    const { config, webhooks, clusters, state, cursors, review, outbox } = files;
    run.done = runChatIntakeCommand({
      positionals: ["listen"],
      flags: { config, webhooks, clusters, state, cursors, review, outbox },
      stdout: (text) => { run.out += text; },
      env,
      loadClusters: async () => CLUSTERS,
      signal: stop.signal,
      options: {
        now: box.now,
        // Every wait is recorded and cut short.
        sleep: (ms, signal) => {
          box.sleeps.push(ms);
          return sleepFor(Math.min(ms, 40), signal);
        },
        tickMs: 20,
        listenerWaitMs: 200,
        execImpl: async (command, args) => {
          box.reads.push([command, ...args]);
          await box.onRead?.();
          return { stdout: JSON.stringify(kubectl(args)) };
        },
        ...extra,
      },
    });
    run.done.catch(() => {});
    run.end = async () => {
      stop.abort();
      await run.done;
    };
    box.runs.push(run);
    return run;
  };
  box.connected = async (extra) => {
    const hellos = slack.hellos;
    const run = box.start(extra);
    await until(() => slack.hellos > hellos && run.out.includes("Connected to Slack."), () => run.out);
    return run;
  };
  box.post = async (run, message, options) => {
    const ts = slack.post(typeof message === "string" ? await fixture(message) : message, options);
    await until(() => run.out.includes(`${ts}:`), () => `${ts}\n${run.out}`);
    return ts;
  };
  t.after(async () => {
    for (const run of box.runs) await run.end().catch(() => {});
    await slack.close();
    await providers.close();
  });
  return box;
}

async function webhook(box, provider, change = () => {}) {
  const names = { grafana: "grafana-firing", alertmanager: "alertmanager-firing", pagerduty: "pagerduty-triggered" };
  const raw = JSON.parse(await readFile(path.join(root, "fixtures", "webhooks", `${names[provider]}.json`), "utf8"));
  change(raw);
  const body = Buffer.from(JSON.stringify(raw));
  const at = String(Math.floor(Date.now() / 1000));
  const headers = {
    grafana: { "X-Grafana-Alerting-Signature": signGrafana(WEBHOOK_ENV.GRAFANA_WEBHOOK_SECRET, at, body), "X-Grafana-Alerting-Signature-Timestamp": at },
    pagerduty: { "X-PagerDuty-Signature": `v1=${signPagerDuty(WEBHOOK_ENV.PAGERDUTY_WEBHOOK_SECRET, body)}` },
    alertmanager: { authorization: `Bearer ${WEBHOOK_ENV.ALERTMANAGER_WEBHOOK_TOKEN}` },
  }[provider];
  const answer = await handleWebhookRequest({ method: "POST", path: `/webhooks/${provider}/${provider}-orders`, headers, body, encrypted: true }, {
    config: await loadWebhookConfig(box.files.webhooks),
    clusterConfig: CLUSTERS,
    stateFile: box.files.state,
    outbox: box.files.outbox,
    env: WEBHOOK_ENV,
    now: () => new Date(),
    execImpl: async (command, args) => {
      box.reads.push([command, ...args]);
      return { stdout: JSON.stringify(kubectl(args)) };
    },
    fetchImpl: async () => { throw new Error("no fetch"); },
    logger: () => {},
  });
  assert.equal(answer.status, 200, JSON.stringify(answer.body));
  return answer.body.results[0];
}

const startAt = (value) => (raw) => { raw.alerts[0].startsAt = value; };

async function assertClean(box, run) {
  const texts = [run.out];
  for (const name of ["state", "cursors", "review"]) texts.push(await readFile(box.files[name], "utf8").catch(() => ""));
  for (const name of await box.reports()) texts.push(await readFile(path.join(box.files.outbox, "webhooks", name), "utf8"));
  for (const text of texts) {
    for (const banned of ["SHOULD_NOT_APPEAR", APP_TOKEN, BOT_TOKEN, TICKET, "ws://", "attacker.example.com"]) {
      assert.equal(text.includes(banned), false, `${banned} in ${text}`);
    }
  }
}

// ---- off, startup and config ------------------------------------------------

test("chat intake off: a missing or disabled config makes no request, loads no cluster and exits 0", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-chat-off-"));
  const noFlag = path.join(dir, "no-flag.json");
  await writeFile(noFlag, "{}");
  for (const [config, says] of [
    [path.join(dir, "none.json"), /No chat intake config file was found/],
    [path.join(root, "config", "chat-intake.example.json"), /Chat intake is off\. Set enabled to true/],
    [noFlag, /Chat intake is off\. Set enabled to true/],
  ]) {
    let out = "";
    const refuse = () => { throw new Error("intake was not off"); };
    const code = await runChatIntakeCommand({
      positionals: ["listen"],
      flags: { config, cursors: path.join(dir, "cursors.json") },
      stdout: (text) => { out += text; },
      env: {},
      loadClusters: refuse,
      options: { fetchImpl: refuse, WebSocketImpl: refuse },
    });
    assert.equal(code, 0);
    assert.match(out, says);
  }
  assert.deepEqual(await readdir(dir), ["no-flag.json"]);
});

test("chat intake without a global WebSocket refuses before any request", async (t) => {
  const box = await world(t);
  await assert.rejects(box.start({ WebSocketImpl: undefined }).done, /Slack Socket Mode requires Node 22\+ or a runtime with global WebSocket/);
  assert.equal(box.slack.calls.length, 0);
});

test("chat intake credentials: own variables only, never SLACK_TOKEN, a delivery variable or a signing secret", async () => {
  const webhooks = await loadWebhookConfig(path.join(root, "config", "webhooks.example.json"));
  const good = JSON.parse(await readFile(path.join(root, "config", "chat-intake.example.json"), "utf8"));
  assert.equal(parseChatIntakeConfig(good, webhooks).enabled, false);
  const bad = (change, says) => {
    const raw = structuredClone(good);
    change(raw);
    assert.throws(() => parseChatIntakeConfig(raw, webhooks), says);
  };
  for (const name of ["SLACK_TOKEN", "SLACK_REFRESH_TOKEN", "SLACK_WEBHOOK_URL", "TEAMS_WEBHOOK_URL", "EMAIL_TO"]) {
    bad((raw) => { raw.slack.appTokenEnv = name; }, /belongs to another feature/);
    bad((raw) => { raw.slack.botTokenEnv = name; }, /belongs to another feature/);
    bad((raw) => { raw.sources[1].tokenEnv = name; }, /belongs to another feature/);
  }
  bad((raw) => { raw.slack.botTokenEnv = raw.slack.appTokenEnv; }, /must be different variables/);
  bad((raw) => { raw.slack.botTokenEnv = "PAGERDUTY_WEBHOOK_SECRET"; }, /webhook signing secret/);
  bad((raw) => { raw.sources[1].tokenEnv = "SLACK_INTAKE_BOT_TOKEN"; }, /for Slack and for a source/);
  bad((raw) => { delete raw.sources[2].tokenEnv; }, /tokenEnv must be the name/);
  // A pasted token is refused and is not echoed.
  assert.throws(() => parseChatIntakeConfig({ ...good, slack: { ...good.slack, botTokenEnv: BOT_TOKEN } }, webhooks), (error) => !error.message.includes("xoxb"));
  bad((raw) => { raw.sources[0].baseUrl = "http://alerts.example.com"; }, /must be https, or http on loopback/);
  bad((raw) => { raw.sources[0].baseUrl = "https://user:pass@alerts.example.com"; }, /must not hold a user/);
  bad((raw) => { raw.slack.loopbackApiUrl = "https://slack.example.com/api"; }, /only for a rehearsal/);
  bad((raw) => { raw.slack.channels[0].id = "#alerts"; }, /A channel name is not an ID/);
  bad((raw) => { raw.slack.channels[0].publishers = [{ integration: "grafana-orders", name: "Grafana" }]; }, /needs a botId or an appId/);
  bad((raw) => { raw.slack.channels[0].publishers[0].integration = "other"; }, /not in the webhook config/);
});

test("chat intake startup refuses a wrong workspace, wrong scopes, itself as publisher, and the SLACK_TOKEN value", async (t) => {
  const box = await world(t);
  box.slack.team = "T0ELSEWHERE";
  await assert.rejects(box.start().done, /belongs to another workspace/);
  box.slack.team = WORKSPACE;
  box.slack.scopes = "channels:history,chat:write";
  await assert.rejects(box.start().done, /has more than channels:history: chat:write/);
  box.slack.scopes = "groups:history";
  await assert.rejects(box.start().done, /lacks channels:history/);
  box.slack.scopes = "channels:history";
  await assert.rejects(box.start({}, { ...ENV, SLACK_TOKEN: BOT_TOKEN }).done, /same token as SLACK_TOKEN/);
  await assert.rejects(box.start({}, { ...ENV, SLACK_INTAKE_BOT_TOKEN: "" }).done, /SLACK_INTAKE_BOT_TOKEN is unset/);
  await assert.rejects(box.start({}, { ...ENV, SLACK_INTAKE_BOT_TOKEN: APP_TOKEN }).done, /does not hold a bot token/);
  assert.equal(box.slack.calls.some((call) => call.method === "apps.connections.open"), false);
  assert.equal(box.slack.hellos, 0);

  const own = await world(t, { chat: (raw) => { raw.slack.channels[0].publishers[0] = { integration: "alertmanager-orders", appId: "A0INTAKE01" }; } });
  await assert.rejects(own.start().done, /A pinned publisher is the intake app itself/);
  const revoked = await world(t);
  revoked.slack.plan["auth.test"] = [{ body: { ok: false, error: "token_revoked" } }];
  await assert.rejects(revoked.start().done, /Slack auth\.test answered token_revoked/);
});

test("a second listener on the same cursor file does not start", async (t) => {
  const box = await world(t);
  await box.connected();
  await assert.rejects(box.start().done, /Another chat-intake listen is already running/);
});

// ---- the supported notifications ---------------------------------------------

test("a confirmed firing alert starts one read-only triage over outbound read calls only", async (t) => {
  const box = await world(t);
  const run = await box.connected();
  await box.post(run, "alertmanager-line");
  assert.match(run.out, /investigated slack C0EXAMPLE1/);
  assert.equal(box.reads.length, 3);
  for (const call of box.reads) {
    assert.equal(call[0], "kubectl");
    assert.equal(call.includes("get"), true);
    assert.equal(call[call.indexOf("--context") + 1], "kind-strimzi");
    assert.equal(call[call.indexOf("-n") + 1], "kafka");
  }
  const [row] = await box.stored();
  assert.deepEqual([row.occurrenceId, row.integrationId, row.cluster, row.namespace, row.providerStatus, row.verifiedRecovery], [AM_ID, "alertmanager-orders", "demo", "kafka", "firing", false]);
  assert.deepEqual(Object.keys(await box.json("state")).sort(), ["occurrences", "version"]);
  assert.equal((await trustedOccurrence(box.files.state, `alertmanager:${AM_ID}`)).cluster, "demo");
  const [report] = await box.reports();
  assert.match(await readFile(path.join(box.files.outbox, "webhooks", report), "utf8"), /Alert claim, not a measurement/);
  assert.deepEqual([...new Set(box.slack.calls.map((call) => call.method))].sort(), ["apps.connections.open", "auth.test", "conversations.history"]);
  for (const call of box.slack.calls) assert.equal(call.token, `Bearer ${call.method === "apps.connections.open" ? APP_TOKEN : BOT_TOKEN}`);
  assert.deepEqual([...new Set(box.providers.calls.map((call) => `${call.verb} ${call.url}`))], ["GET /am/api/v2/alerts"]);
  assert.equal(box.slack.acks.length, 1);
  await assertClean(box, run);
});

test("the intake code opens no listener and imports no delivery code", async () => {
  for (const name of ["chat-intake", "slack-intake", "alert-sources"]) {
    const source = await readFile(path.join(root, "src", `${name}.mjs`), "utf8");
    assert.doesNotMatch(source, /createServer|\.listen\(|node:http|node:net|channels\.mjs|chat\.postMessage/, name);
  }
});

test("Alertmanager and Grafana: the default message is unverified, the message with the line is confirmed", async (t) => {
  const box = await world(t);
  const run = await box.connected();
  await box.post(run, "alertmanager-default");
  await box.post(run, "grafana-default");
  const rows = await box.rows();
  assert.deepEqual(rows.map((row) => [row.status, row.reason, row.integrationId]), [
    ["unverified", "missing-alert-line", "alertmanager-orders"],
    ["unverified", "missing-alert-line", "grafana-orders"],
  ]);
  assert.match(run.out, /The kafka-sre-alert line is missing/);
  assert.equal(box.reads.length, 0);
  assert.equal(box.providers.calls.length, 0);
  await box.post(run, "alertmanager-line");
  await box.post(run, "grafana-line");
  assert.equal(box.reads.length, 6);
  assert.deepEqual((await box.stored()).map((row) => row.provider).sort(), ["alertmanager", "grafana"]);
  await assertClean(box, run);
});

test("PagerDuty: status and times come from the API, and a confirmed resolution reads no cluster", async (t) => {
  const box = await world(t);
  const run = await box.connected();
  const incident = box.providers.incidents.get("QDEMO123");
  await box.post(run, "pagerduty-triggered");
  assert.equal(box.reads.length, 3);
  // The message says resolved and the API does not.
  await box.post(run, "pagerduty-resolved");
  assert.equal((await box.stored())[0].providerStatus, "firing");
  incident.status = "resolved";
  incident.last_status_change_at = "2026-12-21T09:30:00Z";
  // The message says triggered and the API says resolved.
  await box.post(run, "pagerduty-triggered");
  const [row] = await box.stored();
  assert.deepEqual([row.occurrenceId, row.providerStatus, row.verifiedRecovery, row.lastEventAt], ["QDEMO123", "resolved", false, "2026-12-21T09:30:00.000000000Z"]);
  assert.match(run.out, /provider status resolved, verified recovery no/);
  assert.equal(box.reads.length, 3);
  assert.equal((await box.rows()).length, 0);
});

test("a first message about a resolved PagerDuty incident records it without a report or a read", async (t) => {
  const box = await world(t);
  const run = await box.connected();
  box.providers.incidents.get("QDEMO123").status = "resolved";
  await box.post(run, "pagerduty-resolved");
  const [row] = await box.stored();
  assert.deepEqual([row.providerStatus, row.verifiedRecovery, row.reportFile], ["resolved", false, ""]);
  assert.equal(box.reads.length, 0);
});

test("an Alertmanager or Grafana resolution in Slack is unverified and the stored status stays", async (t) => {
  const box = await world(t);
  const run = await box.connected();
  await box.post(run, "alertmanager-line");
  box.providers.alertmanager = [];
  await box.post(run, "alertmanager-line-resolved");
  assert.equal((await box.stored())[0].providerStatus, "firing");
  assert.deepEqual((await box.rows()).map((row) => row.reason), ["not-at-source"]);
  assert.match(run.out, /That is not a resolution/);
  assert.equal(box.reads.length, 3);
});

// ---- what is never an alert ----------------------------------------------------

test("lookalikes, wrong publishers, replies, edits, forwards, quotes and unknown formats read nothing", async (t) => {
  const box = await world(t);
  const run = await box.connected();
  const expected = {
    "human-lookalike": "wrong-publisher",
    "wrong-publisher": "wrong-publisher",
    "wrong-workspace": "wrong-workspace",
    edited: "edited",
    forwarded: "forwarded",
    quoted: "missing-alert-line",
    "link-preview": "missing-alert-line",
    "unknown-format": "missing-alert-line",
    "malformed-line": "malformed-alert-line",
    "conflicting-lines": "conflicting-alert-lines",
  };
  for (const [name, reason] of Object.entries(expected)) {
    const ts = await box.post(run, name);
    const row = (await box.rows()).find((item) => item.messageId === ts);
    assert.equal(row?.reason, reason, name);
    // Text from anyone but the pinned publisher is not kept.
    if (reason.startsWith("wrong")) assert.equal(row.preview, "", name);
  }
  // A reply is not in the channel history, and its event is not an alert.
  const reply = await fixture("thread-reply");
  box.slack.announce({ ...reply, ts: box.slack.nextTs() });
  await until(() => run.out.includes("a thread reply"), () => run.out);
  assert.equal(noteFromMessage({ ...reply, ts: "1700000001.000100" }, {
    workspaceId: WORKSPACE, self: {}, channel: { publishers: [{ integration: "alertmanager-orders", botId: "B0ALERTMGR", appId: "" }] },
  }).problem, "thread-reply");
  assert.equal(box.reads.length, 0);
  assert.equal(box.providers.calls.length, 0);
  assert.equal((await box.stored()).length, 0);
});

test("the harness's own posts and channel events are not alerts", async (t) => {
  const box = await world(t);
  const run = await box.connected();
  for (const name of ["own-post", "own-report", "channel-join"]) box.slack.post(await fixture(name));
  const last = await box.post(run, "unknown-format");
  assert.deepEqual((await box.rows()).map((row) => row.messageId), [last]);
  assert.equal(box.providers.calls.length, 0);
  assert.equal(box.reads.length, 0);
});

test("a payload with a URL, a command and a target changes nothing, and is scrubbed before it is stored", async (t) => {
  const box = await world(t);
  const fetched = [];
  const run = await box.connected({ fetchImpl: (url, options) => {
    fetched.push(new URL(url).host);
    return fetch(url, options);
  } });
  await box.post(run, "instructions");
  assert.equal(box.reads.length, 0);
  const local = [new URL(box.slack.url).host, new URL(box.providers.url).host];
  assert.equal(fetched.every((host) => local.includes(host)), true, fetched.join(" "));
  const stored = await readFile(box.files.review, "utf8");
  assert.match(stored, /\[link removed\]/);
  assert.equal(stored.includes("jane.doe"), false);
  // Labels and links in a confirmed answer do not pick the target or get read either.
  await box.post(run, "alertmanager-line");
  assert.equal((await box.stored())[0].cluster, "demo");
  assert.equal(box.reads.flat().includes("kind-strimzi"), true);
  assert.equal(fetched.every((host) => local.includes(host)), true, fetched.join(" "));
  await assertClean(box, run);
});

test("a link of any length and a known token value are cut from the stored preview", async (t) => {
  const box = await world(t);
  const run = await box.connected();
  const base = await fixture("unknown-format");
  await box.post(run, { ...base, text: `see <https://attacker.example.com/${"a".repeat(400)}TAIL|the page> ${ENV.PAGERDUTY_READ_KEY}\u202e done` });
  const [row] = await box.rows();
  assert.equal(row.preview.includes("TAIL"), false);
  assert.equal(row.preview.includes("\u202e"), false);
  assert.match(row.preview, /\[link removed\]/);
  await assertClean(box, run);
});

test("an edit or deletion event of a handled alert does nothing", async (t) => {
  const box = await world(t);
  const run = await box.connected();
  const ts = await box.post(run, "alertmanager-line");
  const message = await fixture("alertmanager-line");
  box.slack.messages[0].edited = { user: "U0HUMAN001", ts };
  box.slack.announce({ type: "message", subtype: "message_changed", hidden: true, ts: box.slack.nextTs(), message: { ...message, ts } });
  box.slack.announce({ type: "message", subtype: "message_deleted", hidden: true, ts: box.slack.nextTs(), deleted_ts: ts });
  await until(() => run.out.split("an edit, a deletion").length === 3, () => run.out);
  await box.post(run, "unknown-format");
  assert.equal(box.reads.length, 3);
  assert.equal((await box.stored()).length, 1);
});

test("an event from another workspace or channel is acknowledged and dropped", async (t) => {
  const box = await world(t);
  const run = await box.connected();
  const message = await fixture("alertmanager-line");
  box.slack.announce({ ...message, ts: box.slack.nextTs() }, { team_id: "T0ELSEWHERE" });
  box.slack.announce({ ...message, ts: box.slack.nextTs(), channel: "C0SOMEWHERE" });
  await box.post(run, "unknown-format");
  await until(() => box.slack.acks.length === 3, "three acknowledgements");
  assert.equal((await box.rows()).length, 1);
  assert.equal(run.out.includes("gap"), false);
});

// ---- mapping and source confirmation -------------------------------------------

test("a confirmed alert with no, several or unconfigured targets reads nothing", async (t) => {
  const box = await world(t);
  const run = await box.connected();
  const [alert] = box.providers.alertmanager;
  const labels = { ...alert.labels };
  alert.labels = { ...labels, service: "billing" };
  await box.post(run, "alertmanager-line");
  assert.equal((await box.rows()).at(-1).reason, "no-match");
  // Both example Grafana rules match, and they name two clusters.
  box.providers.grafana[0].labels.severity = "page";
  await box.post(run, "grafana-line");
  assert.equal((await box.rows()).at(-1).reason, "ambiguous");
  assert.equal(box.reads.length, 0);
  assert.equal((await box.stored()).length, 0);

  const other = await world(t, { webhooks: (raw) => { raw.integrations[2].rules[0].cluster = "nowhere"; raw.integrations[0].rules = [{ labels: {}, cluster: "demo", namespace: "elsewhere" }]; } });
  const second = await other.connected();
  await other.post(second, "alertmanager-line");
  await other.post(second, "grafana-line");
  assert.deepEqual((await other.rows()).map((row) => row.reason), ["unknown-cluster", "namespace-not-configured"]);
  assert.equal(other.reads.length, 0);
});

test("a source that is down, redirects, refuses, silences or does not know the alert confirms nothing", async (t) => {
  const box = await world(t);
  const run = await box.connected();
  const check = async (message, reason) => {
    await box.post(run, message);
    assert.equal((await box.rows()).at(-1).reason, reason);
  };
  box.providers.plan = [{ status: 302, headers: { location: `${box.providers.url}/pd/incidents/QDEMO123` } }];
  const before = box.providers.calls.length;
  await check("alertmanager-line", "source-redirected");
  assert.equal(box.providers.calls.length, before + 1);
  box.providers.alertmanager[0].status.state = "suppressed";
  await check("alertmanager-line", "suppressed-at-source");
  box.providers.alertmanager[0].status.state = "unprocessed";
  await check("alertmanager-line", "not-active-at-source");
  box.providers.alertmanager = [];
  await check("alertmanager-line", "not-at-source");
  // An incident number finds an incident with another id.
  box.providers.incidents.set("QDEMO123", { ...box.providers.incidents.get("QDEMO123"), id: "QOTHER1" });
  await check("pagerduty-triggered", "not-at-source");
  assert.equal(box.reads.length, 0);
  assert.equal((await box.stored()).length, 0);

  const none = await world(t, { chat: (raw) => { raw.sources = []; } });
  const second = await none.connected();
  await none.post(second, "alertmanager-line");
  assert.equal((await none.rows())[0].reason, "source-not-configured");
  assert.equal(none.reads.length + none.providers.calls.length, 0);
});

test("an unavailable source holds the cursor, and the alert is triaged once the source answers", async (t) => {
  const box = await world(t);
  const run = await box.connected();
  const { cursor } = Object.values((await box.json("cursors")).channels)[0];
  box.providers.always = { status: 503 };
  await box.post(run, "alertmanager-line");
  assert.deepEqual((await box.rows()).map((row) => [row.reason, row.pending]), [["source-unavailable", true]]);
  assert.equal(Object.values((await box.json("cursors")).channels)[0].cursor, cursor);
  assert.equal(box.reads.length, 0);
  box.providers.always = null;
  await until(() => run.out.includes("investigated"), () => run.out);
  assert.equal((await box.rows()).length, 0);
  assert.equal(box.reads.length, 3);
});

test("a source that stays unavailable for an hour leaves the alert unverified and lets the cursor go", async (t) => {
  const box = await world(t);
  const run = await box.connected();
  box.providers.always = { status: 503 };
  const ts = await box.post(run, "alertmanager-line");
  box.shift = 61 * 60_000;
  await until(async () => Object.values((await box.json("cursors")).channels)[0].cursor === ts, () => run.out);
  assert.deepEqual((await box.rows()).map((row) => [row.reason, row.pending]), [["source-unavailable", false]]);
  assert.equal(box.reads.length, 0);
});

test("one unavailable alert in a message does not repeat the other one", async (t) => {
  const box = await world(t);
  const run = await box.connected();
  const message = await fixture("alertmanager-line");
  message.attachments[0].text += `\nkafka-sre-alert firing amfingerprint02 ${NINE}`;
  box.providers.alertmanager.push({ ...structuredClone(box.providers.alertmanager[0]), fingerprint: "amfingerprint02" });
  box.providers.plan = [{ status: 200, body: box.providers.alertmanager }, { status: 500 }, { status: 500 }];
  box.slack.post(message);
  await until(() => run.out.split("investigated").length === 3, () => run.out);
  assert.equal(run.out.includes("duplicate"), false, run.out);
  assert.equal(box.reads.length, 6);
});

// ---- startsAt rules --------------------------------------------------------------

test("startsAt rule 1: an API value in milliseconds matches by truncation, a longer one needs every digit", async (t) => {
  assert.equal(sameStart("2026-12-21T08:00:00.123999999Z", "2026-12-21T08:00:00.123000000Z"), true);
  assert.equal(sameStart("2026-12-21T08:00:00.123999999Z", "2026-12-21T08:00:00.124000000Z"), false);
  assert.equal(sameStart("2026-12-21T08:00:00.123456789Z", "2026-12-21T08:00:00.123456000Z"), false);
  assert.equal(sameStart("2026-12-21T08:00:00.123456789Z", "2026-12-21T08:00:00.123456789Z"), true);
  assert.equal(sameStart("", ""), false);
  const offset = parseNotification("grafana", ["kafka-sre-alert firing abc123fingerprint 2026-12-21T09:00:00.123456789+01:00"]);
  assert.equal(offset.refs[0].startsAt, NINE);
  assert.equal(parseNotification("grafana", ["kafka-sre-alert firing abc123fingerprint 2026-12-21T08:00:00.1234567891Z"]).refs[0].problem, "malformed-alert-line");
  const box = await world(t);
  const run = await box.connected();
  box.providers.alertmanager[0].startsAt = "2026-12-21T08:00:00.124Z";
  await box.post(run, "alertmanager-line");
  assert.equal((await box.rows())[0].reason, "not-at-source");
  box.providers.alertmanager[0].startsAt = "2026-12-21T09:00:00.123+01:00";
  await box.post(run, "alertmanager-line");
  assert.equal((await box.stored())[0].occurrenceId, AM_ID);
});

test("startsAt rule 2: two API alerts with one fingerprint in that millisecond are unverified", async (t) => {
  const box = await world(t);
  const run = await box.connected();
  box.providers.alertmanager.push(structuredClone(box.providers.alertmanager[0]));
  await box.post(run, "alertmanager-line");
  assert.equal((await box.rows())[0].reason, "ambiguous-at-source");
  assert.equal(box.reads.length, 0);
});

test("startsAt rule 3: a stored row in that millisecond keeps its id, resolved or not, and several rows are unverified", async (t) => {
  const box = await world(t);
  const run = await box.connected();
  // The stored digits below a millisecond differ from the message.
  await webhook(box, "alertmanager", startAt("2026-12-21T08:00:00.123111111Z"));
  assert.equal(box.reads.length, 3);
  await box.post(run, "alertmanager-line");
  assert.deepEqual((await box.stored()).map((row) => row.occurrenceId), ["amfingerprint01:2026-12-21T08:00:00.123111111Z"]);
  assert.match(run.out, /duplicate slack/);
  await webhook(box, "alertmanager", (raw) => { startAt("2026-12-21T08:00:00.123111111Z")(raw); raw.alerts[0].status = "resolved"; });
  await box.post(run, "alertmanager-line");
  assert.match(run.out, /late slack/);
  assert.equal((await box.stored())[0].providerStatus, "resolved");
  assert.equal(box.reads.length, 3);
  // The webhook rule is unchanged: another sub-millisecond start is another occurrence.
  await webhook(box, "alertmanager", startAt("2026-12-21T08:00:00.123222222Z"));
  assert.equal((await box.stored()).length, 2);
  assert.equal(box.reads.length, 6);
  await box.post(run, "alertmanager-line");
  assert.equal((await box.rows())[0].reason, "ambiguous-occurrence");
  assert.equal(box.reads.length, 6);
  const identity = { provider: "alertmanager", integrationId: "alertmanager-orders", cluster: "lab", namespace: "kafka" };
  assert.deepEqual(chatOccurrenceId(await box.json("state"), identity, { occurrenceId: AM_ID, lookupId: "amfingerprint01" }), { ok: true, occurrenceId: AM_ID });
});

// ---- one occurrence, however it arrives --------------------------------------------

test("one occurrence through the webhook and Slack, in either order, is triaged once", async (t) => {
  for (const provider of ["alertmanager", "grafana", "pagerduty"]) {
    const message = provider === "pagerduty" ? "pagerduty-triggered" : `${provider}-line`;
    const change = provider === "pagerduty" ? undefined : startAt(NINE);
    const first = await world(t);
    assert.equal((await webhook(first, provider, change)).action, "investigated", provider);
    const run = await first.connected();
    await first.post(run, message);
    assert.match(run.out, /duplicate slack/, provider);
    assert.equal(first.reads.length, 3, provider);
    assert.equal((await first.stored()).length, 1, provider);

    const second = await world(t);
    const other = await second.connected();
    await second.post(other, message);
    assert.match(other.out, /investigated slack/, provider);
    assert.equal((await webhook(second, provider, change)).action, "duplicate", provider);
    assert.equal(second.reads.length, 3, provider);
    assert.equal((await second.stored()).length, 1, provider);
  }
});

test("a repeated message, a repeated envelope and a restart start no second triage", async (t) => {
  const box = await world(t);
  const run = await box.connected();
  const ts = await box.post(run, "alertmanager-line");
  await box.post(run, "alertmanager-line");
  box.slack.announce({ ...await fixture("alertmanager-line"), ts });
  await box.post(run, "unknown-format");
  assert.equal(run.out.split("investigated").length, 2);
  await run.end();
  const again = await box.connected();
  await box.post(again, "alertmanager-line");
  assert.match(again.out, /duplicate slack/);
  // Even with the cursor lost, the occurrence store still knows the alert.
  await again.end();
  const cursors = await box.json("cursors");
  Object.values(cursors.channels)[0].cursor = `${Number(ts.split(".")[0]) - 60}.000000`;
  await writeFile(box.files.cursors, JSON.stringify(cursors));
  const third = await box.connected();
  await until(() => third.out.split("duplicate").length === 4, () => third.out);
  assert.equal(third.out.includes("investigated"), false);
  assert.equal(box.reads.length, 3);
});

test("a stale firing message does not reopen a resolved occurrence", async (t) => {
  const box = await world(t);
  await webhook(box, "alertmanager", startAt(NINE));
  await webhook(box, "alertmanager", (raw) => { startAt(NINE)(raw); raw.alerts[0].status = "resolved"; });
  const run = await box.connected();
  await box.post(run, "alertmanager-line");
  assert.match(run.out, /late slack/);
  const [row] = await box.stored();
  assert.deepEqual([row.providerStatus, row.verifiedRecovery], ["resolved", false]);
  assert.equal(box.reads.length, 3);
});

test("a resolution recorded while the triage runs is kept", async (t) => {
  const box = await world(t);
  const run = await box.connected();
  let sent = false;
  box.onRead = async () => {
    if (sent) return;
    sent = true;
    await webhookResolve(box);
  };
  await box.post(run, "alertmanager-line");
  assert.equal((await box.stored())[0].providerStatus, "resolved");
  assert.equal(box.reads.length, 3);
});

// Another process, because one process handles its alerts one after the other.
async function webhookResolve(box) {
  const script = path.join(box.dir, "resolve.mjs");
  await writeFile(script, `
import { applyConfirmedAlert, loadWebhookConfig } from ${JSON.stringify(path.join(root, "src", "webhooks.mjs"))};
const config = await loadWebhookConfig(${JSON.stringify(box.files.webhooks)});
await applyConfirmedAlert({ clusterConfig: ${JSON.stringify(CLUSTERS)}, stateFile: ${JSON.stringify(box.files.state)}, outbox: ${JSON.stringify(box.files.outbox)}, now: () => new Date() },
  config.integrations[2], { kind: "resolved", occurrenceId: ${JSON.stringify(AM_ID)}, lookupId: "amfingerprint01", noticeId: "x", labels: { service: "orders" }, alertname: "", claim: "", serviceId: "" });
`);
  await runNode([script]);
}

async function runNode(args) {
  await new Promise((resolve, reject) => execFile(process.execPath, args, (error, stdout, stderr) => (error ? reject(new Error(stderr)) : resolve(stdout))));
}

test("completed and resolved occurrences in an existing webhooks.json survive chat intake", async (t) => {
  const box = await world(t);
  await webhook(box, "grafana");
  await webhook(box, "pagerduty");
  const before = await box.json("state");
  const run = await box.connected();
  await box.post(run, "alertmanager-line");
  await box.post(run, "instructions");
  const after = await box.json("state");
  for (const [key, row] of Object.entries(before.occurrences)) assert.deepEqual(after.occurrences[key], row);
  assert.equal(Object.keys(after.occurrences).length, 3);
});

// ---- catch-up --------------------------------------------------------------------------

test("sleep and reconnect: what was posted while away is read once, in order", async (t) => {
  const box = await world(t);
  const run = await box.connected();
  const hellos = box.slack.hellos;
  box.slack.drop();
  const quiet = { announce: false };
  box.slack.post(await fixture("alertmanager-line"), quiet);
  box.slack.post(await fixture("grafana-line"), quiet);
  await until(() => box.slack.hellos > hellos && run.out.split("investigated").length === 3, () => run.out);
  assert.equal(run.out.indexOf("alertmanager-orders") < run.out.indexOf("grafana-orders"), true);
  // The clock jumps, as it does when a laptop wakes, and the socket looks alive.
  const seen = box.slack.hellos;
  box.slack.post(await fixture("pagerduty-triggered"), quiet);
  box.shift = 10 * 60_000;
  await until(() => run.out.includes("Woke after a pause") && box.slack.hellos > seen && run.out.includes("pagerduty-orders"), () => run.out);
  assert.equal(box.reads.length, 9);
  assert.equal(run.out.includes("gap"), false);
});

test("a disconnect frame from Slack opens a new socket", async (t) => {
  const box = await world(t);
  const run = await box.connected();
  box.slack.frame({ type: "disconnect", reason: "refresh_requested" });
  await until(() => box.slack.hellos === 2, () => run.out);
  await box.post(run, "alertmanager-line");
  assert.equal(box.reads.length, 3);
});

test("rate limits: Retry-After is waited out for Slack and for the source", async (t) => {
  const box = await world(t);
  const run = await box.connected();
  box.slack.plan["conversations.history"] = [{ status: 429, headers: { "retry-after": "37" }, body: { ok: false, error: "ratelimited" } }];
  box.providers.plan = [{ status: 429, headers: { "retry-after": "411" } }];
  await box.post(run, "alertmanager-line");
  assert.deepEqual((await box.rows()).map((row) => [row.reason, row.pending]), [["source-unavailable", true]]);
  // Another message does not make the harness ask the source early.
  await box.post(run, "alertmanager-line");
  box.shift = 400_000;
  await until(() => box.slack.hellos === 2, () => run.out);
  await box.post(run, "unknown-format");
  assert.equal(box.providers.calls.length, 1);
  box.shift = 420_000;
  await until(() => run.out.includes("investigated"), () => run.out);
  assert.match(run.out, /Slack conversations\.history is rate limited\. Waiting 37s\./);
  assert.equal(box.sleeps.includes(37_000), true);
  assert.equal(box.reads.length, 3);
});

test("a page that fails handles nothing and does not move the cursor", async (t) => {
  const box = await world(t);
  const first = await box.connected();
  await first.end();
  const { cursor } = Object.values((await box.json("cursors")).channels)[0];
  box.slack.pageSize = 1;
  const quiet = { announce: false };
  box.slack.post(await fixture("alertmanager-line"), quiet);
  box.slack.post(await fixture("grafana-line"), quiet);
  const last = box.slack.post(await fixture("unknown-format"), quiet);
  const newest = box.slack.messages.at(-1);
  const page = { body: { ok: true, messages: [newest], has_more: true, response_metadata: { next_cursor: "1" } } };
  let seen;
  // The second page fails. The first one had a message in it.
  box.slack.plan["conversations.history"] = [page, { status: 500 }];
  const run = await box.connected({ sleep: async (ms, signal) => {
    if (box.runs.at(-1).out.includes("did not move")) seen ??= { cursors: await box.json("cursors"), rows: await box.rows(), reads: box.reads.length };
    return sleepFor(Math.min(ms, 40), signal);
  } });
  await until(() => run.out.includes(`${last}:`), () => run.out);
  assert.equal(Object.values(seen.cursors.channels)[0].cursor, cursor);
  assert.deepEqual([seen.rows.length, seen.reads], [0, 0]);
  assert.equal(run.out.split("investigated").length, 3);
  await until(async () => Object.values((await box.json("cursors")).channels)[0].cursor === last, "the cursor");
});

test("more pages than the limit, or more hours, is a gap that is printed and stored", async (t) => {
  const box = await world(t, { chat: (raw) => { raw.catchUp = { maxPages: 2, maxAgeHours: 24 }; } });
  const first = await box.connected();
  await first.end();
  box.slack.pageSize = 1;
  const quiet = { announce: false };
  const lost = box.slack.post(await fixture("unknown-format"), quiet);
  const kept = box.slack.post(await fixture("alertmanager-line"), quiet);
  box.slack.post(await fixture("unknown-format"), quiet);
  const run = await box.connected();
  await until(() => run.out.includes("investigated"), () => run.out);
  assert.match(run.out, /gap slack C0EXAMPLE1 from .*: more messages than maxPages allows, not read\. Check the channel by hand\./);
  const [gap] = Object.values((await box.json("cursors")).channels)[0].gaps;
  assert.deepEqual([gap.reason, gap.to], ["page-limit", kept]);
  assert.equal(run.out.includes(`${lost}:`), false);
  await run.end();
  // Two days later.
  box.shift = 48 * 3_600_000;
  const later = await box.connected();
  await until(() => later.out.includes("older than maxAgeHours"), () => later.out);
  let printed = "";
  await runChatIntakeCommand({ positionals: ["review"], flags: { cursors: box.files.cursors, review: box.files.review }, stdout: (text) => { printed += text; }, env: {} });
  assert.match(printed, /gap from .*: more messages than maxPages allows/);
  assert.match(printed, /gap from .*: older than maxAgeHours/);
  assert.match(printed, /unverified notification\(s\)\. None is an incident\./);
});

test("a quiet channel that was read to the end has no gap, however old its last message is", async (t) => {
  const box = await world(t);
  const run = await box.connected();
  await until(async () => box.slack.calls.filter((call) => call.method === "conversations.history").length > 1, "two reads");
  for (let hours = 60; hours <= 300; hours += 60) {
    box.shift = hours * 3_600_000;
    await until(async () => Date.parse(Object.values((await box.json("cursors")).channels)[0].readAt) >= Date.now() + box.shift - 5_000, () => run.out);
  }
  assert.equal(run.out.includes("gap"), false, run.out);
});

test("an announced message missing from the history holds the cursor, then is read or becomes a gap", async (t) => {
  const box = await world(t);
  const run = await box.connected();
  const missing = box.slack.nextTs();
  box.slack.announce({ ...await fixture("alertmanager-line"), ts: missing });
  const next = await box.post(run, "unknown-format");
  const cursor = async () => Object.values((await box.json("cursors")).channels)[0].cursor;
  assert.equal(await cursor() < missing, true);
  box.slack.post({ ...await fixture("alertmanager-line"), ts: missing }, { announce: false });
  await until(() => run.out.includes("investigated"), () => run.out);
  await until(async () => await cursor() === next, "the cursor");
  const gone = box.slack.nextTs();
  box.slack.announce({ ...await fixture("alertmanager-line"), ts: gone });
  await until(() => box.slack.acks.length === 3, "acknowledgement");
  assert.equal(run.out.includes("gap"), false);
  box.shift = 2 * 60_000;
  await until(() => run.out.includes("announced by the platform and not in its history"), () => run.out);
});

test("an older message announced after the cursor passed it is still read", async (t) => {
  const box = await world(t);
  const run = await box.connected();
  const early = box.slack.nextTs();
  await box.post(run, "unknown-format");
  box.slack.post({ ...await fixture("alertmanager-line"), ts: early });
  await until(() => run.out.includes("investigated"), () => run.out);
  assert.equal(run.out.split("unverified").length, 2);
  assert.equal(box.reads.length, 3);
});

test("a cursor or review file that cannot be read stops the start and is left alone", async (t) => {
  for (const name of ["cursors", "review"]) {
    const box = await world(t);
    await mkdir(path.dirname(box.files[name]), { recursive: true });
    await writeFile(box.files[name], "{broken");
    await assert.rejects(box.start().done, /could not be read\. It was left as it is\./);
    assert.equal(await readFile(box.files[name], "utf8"), "{broken");
    assert.equal(box.slack.hellos, 0);
  }
});

// ---- manual review and runbooks ------------------------------------------------------------

test("no runbook command accepts an unverified notification as an incident", async (t) => {
  const box = await world(t);
  const run = await box.connected();
  box.providers.alertmanager = [];
  await box.post(run, "alertmanager-line");
  const [row] = await box.rows();
  assert.equal(row.status, "unverified");
  await assert.rejects(access(box.files.state), { code: "ENOENT" });
  const incidentId = `alertmanager:${AM_ID}`;
  assert.equal(await trustedOccurrence(box.files.state, incidentId), null);
  const incident = path.join(box.dir, "incident.json");
  await writeFile(incident, JSON.stringify(row));
  const execution = path.join(root, "config", "runbook-execution.example.json");
  const shared = ["--config", box.files.clusters, "--execution", execution, "--dir", box.dir, "--examples", path.join(root, "examples", "runbooks")];
  const stub = await writeStubKubectl(box.dir);
  for (const command of ["preview", "replay", "execute"]) {
    const extra = command === "execute" ? ["--webhooks", box.files.state, "--state", path.join(box.dir, "executor.json")] : [];
    const cli = startCli(["runbooks", command, "--incident", incident, ...shared, ...extra], stub);
    const { code } = await cli.done;
    assert.notEqual(code, 0, `${command}\n${cli.output}`);
  }
  // Neither does the review file stand in for the occurrence store.
  assert.equal(await trustedOccurrence(box.files.review, incidentId).catch(() => null), null);
  assert.deepEqual(await stub.calls(), []);
});

// ---- real processes ---------------------------------------------------------------------------

test("two real processes, webhooks serve and chat-intake listen, triage one occurrence once and lose no row", { timeout: 60_000 }, async (t) => {
  const port = 20_000 + (process.pid % 20_000);
  const box = await world(t, { webhooks: (raw) => {
    raw.enabled = true;
    raw.port = port;
    raw.tls = { certFile: "", keyFile: "" };
    // Alertmanager needs TLS at the receiver, so here it is an identity for chat only.
    raw.integrations[2] = { id: "alertmanager-orders", provider: "alertmanager", webhook: false, rules: raw.integrations[2].rules };
  } });
  const stub = await writeStubKubectl(box.dir, { delayMs: 250 });
  const { config, webhooks, clusters, state, cursors, review, outbox } = box.files;
  const receiver = startCli(["webhooks", "serve", "--config", webhooks, "--clusters", clusters, "--state", state, "--outbox", outbox], { ...stub, env: WEBHOOK_ENV });
  const listener = startCli(["chat-intake", "listen", ...flagsOf({ config, webhooks, clusters, state, cursors, review, outbox })], stub);
  t.after(() => {
    receiver.child.kill("SIGKILL");
    listener.child.kill("SIGKILL");
  });
  await until(() => receiver.output.includes(String(port)), () => receiver.output);
  await until(() => listener.output.includes("Connected to Slack."), () => listener.output);
  const send = async (change) => {
    const raw = JSON.parse(await readFile(path.join(root, "fixtures", "webhooks", "grafana-firing.json"), "utf8"));
    change(raw);
    const body = JSON.stringify(raw);
    const at = String(Math.floor(Date.now() / 1000));
    const response = await fetch(`http://127.0.0.1:${port}/webhooks/grafana/grafana-orders`, {
      method: "POST",
      body,
      headers: { "content-type": "application/json", "X-Grafana-Alerting-Signature": signGrafana(WEBHOOK_ENV.GRAFANA_WEBHOOK_SECRET, at, Buffer.from(body)), "X-Grafana-Alerting-Signature-Timestamp": at },
    });
    return (await response.json()).results[0].action;
  };
  // The same firing alert, through both, at once.
  const ts = box.slack.post(await fixture("grafana-line"));
  const action = await send(startAt(NINE));
  await until(() => listener.output.includes(`${ts}:`), () => listener.output);
  const said = /(\w+) slack C0EXAMPLE1 \d+\.\d+: grafana-orders/.exec(listener.output)[1];
  assert.deepEqual([action, said].sort(), ["duplicate", "investigated"]);
  assert.equal((await stub.calls()).length, 3);
  assert.equal((await box.reports()).length, 1);
  // Different alerts through both, at once: every row stays.
  const other = box.slack.post(await fixture("alertmanager-line"));
  const actions = await Promise.all([1, 2, 3].map((n) => send(startAt(`2026-12-21T0${n}:00:00Z`))));
  assert.deepEqual(actions, ["investigated", "investigated", "investigated"]);
  await until(() => listener.output.includes(`${other}:`), () => listener.output);
  assert.equal((await box.stored()).length, 5);
  assert.equal((await stub.calls()).length, 15);
  listener.child.kill("SIGTERM");
  assert.deepEqual(await listener.done, { code: 0, signal: null });
  assert.match(listener.output, /Chat intake stopped\./);
  assert.equal(`${listener.output}${receiver.output}`.includes("SHOULD_NOT_APPEAR"), false);
});

test("a listener killed after the acknowledgement and before the triage loses no alert", { timeout: 60_000 }, async (t) => {
  const box = await world(t);
  const stub = await writeStubKubectl(box.dir);
  let answer;
  box.providers.plan = [{ wait: new Promise((resolve) => { answer = resolve; }) }];
  const args = ["chat-intake", "listen", ...flagsOf(box.files)];
  const first = startCli(args, stub);
  t.after(() => first.child.kill("SIGKILL"));
  await until(() => first.output.includes("Connected to Slack."), () => first.output);
  const ts = box.slack.post(await fixture("alertmanager-line"));
  await until(() => box.slack.acks.length === 1 && box.providers.calls.length === 1, () => first.output);
  first.child.kill("SIGKILL");
  await first.done;
  answer();
  assert.equal((await stub.calls()).length, 0);
  // Slack will not send it again: it was acknowledged. The cursor still can.
  const second = startCli(args, stub);
  t.after(() => second.child.kill("SIGKILL"));
  await until(() => second.output.includes(`${ts}:`), () => second.output);
  assert.match(second.output, /investigated slack/);
  assert.equal((await stub.calls()).length, 3);
});

// ---- the store lock, the shared identity, redaction ------------------------------------------------

test("state lock: processes that add to one file at once keep every entry", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-lock-"));
  const file = path.join(dir, "count.json");
  await writeFile(file, "[]");
  const script = path.join(dir, "add.mjs");
  await writeFile(script, `
import { readFile, writeFile } from "node:fs/promises";
import { withStateLock } from ${JSON.stringify(path.join(root, "src", "lock.mjs"))};
for (let i = 0; i < 15; i += 1) await withStateLock(${JSON.stringify(`${file}.lock`)}, async () => {
  const list = JSON.parse(await readFile(${JSON.stringify(file)}, "utf8"));
  list.push(process.argv[2] + i);
  await writeFile(${JSON.stringify(file)}, JSON.stringify(list));
});
`);
  await Promise.all(["a", "b", "c", "d"].map((name) => runNode([script, name])));
  assert.equal(new Set(JSON.parse(await readFile(file, "utf8"))).size, 60);
  assert.deepEqual((await readdir(dir)).sort(), ["add.mjs", "count.json"]);
});

test("state lock: a dead or silent holder is replaced, a live one is waited for, and release checks the token", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-lock-"));
  const file = path.join(dir, "state.lock");
  await writeFile(file, JSON.stringify({ pid: 2 ** 30, host: hostname(), token: "dead" }));
  const first = await acquireFileLock(file, { timeoutMs: 2_000 });
  assert.equal(await first.held(), true);
  await assert.rejects(acquireFileLock(file, { timeoutMs: 1_500, staleMs: 1_400 }), FileLockTimeoutError);
  // Someone else's lock is in place now: our release leaves it there.
  await writeFile(file, JSON.stringify({ pid: process.pid, host: "elsewhere", token: "other" }));
  assert.equal(await first.held(), false);
  await first.release();
  assert.equal(JSON.parse(await readFile(file, "utf8")).token, "other");
  // Nobody touches that file any more, so it counts as abandoned.
  assert.equal(await withStateLock(file, () => "ran", { timeoutMs: 5_000, staleMs: 300 }), "ran");
  await assert.rejects(access(file), { code: "ENOENT" });
});

test("webhook false is an identity for chat: no secret, no route, and no receiver of its own", async (t) => {
  const box = await world(t, { webhooks: (raw) => {
    raw.integrations = raw.integrations.map(({ secretEnv, ...item }) => ({ ...item, webhook: false }));
    delete raw.tls;
  } });
  const run = await box.connected();
  await box.post(run, "alertmanager-line");
  assert.equal(box.reads.length, 3);
  const config = await loadWebhookConfig(box.files.webhooks);
  const answer = await handleWebhookRequest({ method: "POST", path: "/webhooks/alertmanager/alertmanager-orders", headers: {}, body: Buffer.from("{}"), encrypted: true }, {
    config, clusterConfig: CLUSTERS, stateFile: box.files.state, outbox: box.files.outbox, env: {}, now: () => new Date(), logger: () => {},
  });
  assert.equal(answer.status, 404);
  assert.throws(() => parseWebhookConfig({ ...config, enabled: true }), /has no integrations/);
  assert.throws(() => parseWebhookConfig({ integrations: [{ ...config.integrations[0], webhook: "no" }] }), /webhook must be true or false/);
});

test("redaction covers app-level, bot and rotating tokens, socket addresses and provider tokens", () => {
  const samples = [
    ["xapp", "1", "A0123", "abcdef0123456789"].join("-"),
    ["xoxb", "123", "456", "abcdef"].join("-"),
    [["xoxe", "xapp"].join("."), "1", "abcdef0123456789"].join("-"),
    ["xoxe", "1", "abcdef0123456789"].join("-"),
    "wss://wss-primary.slack.com/link/?ticket=abc&app_id=def",
    `glsa_${"a".repeat(32)}_0123abcd`,
    `${"eyJ"}hbGciOiJub25lIn0.${"eyJ"}zdWIiOiJhIn0.c2lnbmF0dXJl`,
    "Authorization: Bearer abcdef0123456789abcdef",
    "Authorization: Token token=abcdef0123456789abcd",
  ];
  for (const sample of samples) {
    const out = scrubText(`before ${sample} after`);
    assert.equal(out.includes(sample.slice(-9)), false, out);
    assert.match(out, /^before /);
  }
});
