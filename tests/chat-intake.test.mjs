// Chat intake against a loopback Slack and loopback provider APIs. Nothing here
// reaches a real workspace, a real provider account or a cluster.

import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import fsp, { access, mkdir, mkdtemp, readFile, readdir, unlink, writeFile } from "node:fs/promises";
import { syncBuiltinESMExports } from "node:module";
import { hostname, tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { triage } from "../src/triage.mjs";
import { alertReports, mockRegistry } from "./alert-reports.mjs";
import { confirmAlert, parseNotification, sameStart } from "../src/alert-sources.mjs";
import { chatExit } from "../src/chat-exit.mjs";
import { parseChatIntakeConfig, previewOf, runChatIntakeCommand, sleepFor } from "../src/chat-intake.mjs";
import { listEnvironments } from "../src/environments.mjs";
import { acquireFileLock, FileLockTimeoutError, NotALockError, withStateLock } from "../src/lock.mjs";
import { buildApproval, buildPlan, runRunbookExecutorCommand } from "../src/runbook-executor.mjs";
import { loadRunbooks } from "../src/runbooks.mjs";
import { scrubText } from "../src/scrub.mjs";
import { noteFromMessage } from "../src/slack-intake.mjs";
import { applyConfirmedAlert, handleWebhookRequest, loadWebhookConfig, occurrenceRow, oneLine, parseWebhookConfig, runWebhookCommand, signGrafana, signPagerDuty, trustedOccurrence, withOccurrenceLock } from "../src/webhooks.mjs";
import { credentialGuard } from "../src/withhold.mjs";
import { cleanList, guardedExec } from "../src/withhold-cluster.mjs";
import {
  APP_TOKEN, BOT_TOKEN, ENV, NO_WEBSOCKET, TICKET, WORKSPACE,
  fixture, flagsOf, root, startCli, startFakeProviders, startFakeSlack, until, writeConfigs, writeStubKubectl,
} from "./fake-chat.mjs";
import { BEARER_ALONE, CLEAN, FEW, layersOf, MARK, shows } from "./fixtures/scrub/credential-forms.mjs";
import { REVIEW_EXAMPLES } from "./fixtures/scrub/random-text.mjs";
import { startFixture } from "./verifier-fixture.mjs";

// The options of every test in which the listener has to connect. The other ones run on
// Node 20 as well. tests/ci.test.mjs lets this line through only here, as the first statement
// after the imports, with the test below right after it.
const CONNECTS = Object.freeze({ skip: NO_WEBSOCKET });

// This one is never skipped. A mistake in the condition would otherwise leave out most of
// this file and still be green.
test("no test is skipped where the runtime has a WebSocket", () => {
  assert.equal(CONNECTS.skip !== false, !("WebSocket" in globalThis));
});

test("the options of the tests that connect cannot be changed", () => {
  const before = CONNECTS.skip;
  assert.throws(() => { CONNECTS.skip = "changed"; }, TypeError);
  assert.equal(CONNECTS.skip, before);
});

// What a listener has printed once it owns its files and goes on. Without a WebSocket it
// gets as far as the first cursor, and the connection fails after that.
const STARTED = NO_WEBSOCKET ? "first start" : "Connected to Slack.";
class NoSocket {
  constructor() { throw new Error("This runtime has no WebSocket."); }
}
// A process with this has no WebSocket, whatever its version is.
const WITHOUT_WEBSOCKET = { NODE_OPTIONS: "--import=data:text/javascript,delete%20globalThis.WebSocket" };

const WEBHOOK_ENV = {
  GRAFANA_WEBHOOK_SECRET: "test-grafana-secret",
  PAGERDUTY_WEBHOOK_SECRET: "test-pagerduty-secret",
  ALERTMANAGER_WEBHOOK_TOKEN: "test-alertmanager-token",
};
const NINE = "2026-12-21T08:00:00.123456789Z";
const WITHHELD = "Text withheld because it may contain a credential. Check the original alert at its source.";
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
      // process.stdout.write returns true, and nothing may take that for an answer.
      stdout: (text) => {
        run.out += text;
        return true;
      },
      env,
      loadClusters: async () => box.clusterConfig ?? CLUSTERS,
      signal: stop.signal,
      options: {
        now: box.now,
        // Every wait is recorded and cut short.
        sleep: (ms, signal) => {
          box.sleeps.push(ms);
          return sleepFor(Math.min(ms, 40), signal);
        },
        tickMs: 20,
        // A start that is refused is refused before this is used.
        ...(NO_WEBSOCKET ? { WebSocketImpl: NoSocket } : {}),
        listenerWaitMs: 200,
        // A test can hold a history request here, before it goes out.
        fetchImpl: async (url, request) => {
          if (new URL(url).pathname.endsWith("/conversations.history")) await box.onHistory?.();
          return fetch(url, request);
        },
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
  // A listener that owns its files. It connects where it can.
  box.owner = async () => {
    const run = box.start();
    await until(() => run.out.includes(STARTED), () => run.out);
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

// The two configs of a box, as the command reads them.
async function parsed(box) {
  const webhooks = await loadWebhookConfig(box.files.webhooks);
  return { config: parseChatIntakeConfig(await box.json("config"), webhooks), webhooks };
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

// A chat message with another start than the fixture, and one that holds only the
// millisecond.
const lineAt = async (value, name = "alertmanager-line") => JSON.parse(JSON.stringify(await fixture(name)).replaceAll(NINE, value));
const SHORT = "2026-12-21T08:00:00.123000000Z";
const SHORT_ID = `amfingerprint01:${SHORT}`;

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

test("without a global WebSocket the command and the rehearsal end at once with one line, and nothing is asked", { timeout: 30_000 }, async (t) => {
  const box = await world(t);
  const stub = await writeStubKubectl(box.dir);
  const before = (await readdir(box.dir)).sort();
  const listener = startCli(["chat-intake", "listen", ...flagsOf(box.files)], { ...stub, env: WITHOUT_WEBSOCKET });
  t.after(() => listener.child.kill("SIGKILL"));
  assert.deepEqual(await listener.done, { code: 1, signal: null });
  assert.equal(listener.output, "Slack Socket Mode requires Node 22+ or a runtime with global WebSocket.\n");
  assert.deepEqual([box.slack.calls.length, box.slack.hellos, box.providers.calls.length, (await stub.calls()).length], [0, 0, 0, 0]);
  assert.deepEqual((await readdir(box.dir)).sort(), before);
  const rehearsal = await new Promise((resolve) => {
    execFile(process.execPath, [path.join(root, "tests", "fake-chat.mjs")], { env: { ...process.env, ...WITHOUT_WEBSOCKET }, timeout: 15_000 }, (error, stdout, stderr) => resolve([error?.code, stdout, stderr]));
  });
  assert.deepEqual(rehearsal, [1, "", "The rehearsal needs Node 22 or later, for the built-in WebSocket.\n"]);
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

test("chat intake startup refuses a wrong workspace, wrong scopes, a revoked token, and the SLACK_TOKEN value", async (t) => {
  const box = await world(t);
  box.slack.team = "T0ELSEWHERE";
  await assert.rejects(box.start().done, /belongs to another workspace/);
  box.slack.team = WORKSPACE;
  box.slack.scopes = "channels:history,chat:write";
  await assert.rejects(box.start().done, /has more than channels:history: chat:write/);
  box.slack.scopes = "groups:history";
  await assert.rejects(box.start().done, /lacks channels:history/);
  box.slack.scopes = "channels:history";
  await assert.rejects(box.start({}, { ...ENV, SLACK_TOKEN: BOT_TOKEN }).done, /SLACK_INTAKE_BOT_TOKEN and SLACK_TOKEN hold the same value/);
  await assert.rejects(box.start({}, { ...ENV, SLACK_INTAKE_BOT_TOKEN: "" }).done, /SLACK_INTAKE_BOT_TOKEN is unset/);
  await assert.rejects(box.start({}, { ...ENV, SLACK_INTAKE_BOT_TOKEN: "xoxp-a-user-token" }).done, /does not hold a bot token/);
  assert.equal(box.slack.calls.some((call) => call.method === "apps.connections.open"), false);
  assert.equal(box.slack.hellos, 0);

  const revoked = await world(t);
  revoked.slack.plan["auth.test"] = [{ body: { ok: false, error: "token_revoked" } }];
  await assert.rejects(revoked.start().done, /Slack auth\.test answered token_revoked/);
});

// Slack names the bot in auth.test, and the app only in the hello of the socket.
test("chat intake refuses its own bot as a publisher before the socket opens", async (t) => {
  const own = await world(t, { chat: (raw) => { raw.slack.channels[0].publishers[0] = { integration: "alertmanager-orders", botId: "B0INTAKE01" }; } });
  await assert.rejects(own.start().done, /A pinned publisher is the intake app itself/);
  assert.equal(own.slack.calls.some((call) => call.method === "apps.connections.open"), false);
});

test("chat intake refuses its own app as a publisher when the socket names it", CONNECTS, async (t) => {
  const own = await world(t, { chat: (raw) => { raw.slack.channels[0].publishers[0] = { integration: "alertmanager-orders", appId: "A0INTAKE01" }; } });
  await assert.rejects(own.start().done, /A pinned publisher is the intake app itself/);
});

test("a second listener on the same cursor file does not start", async (t) => {
  const box = await world(t);
  await box.owner();
  await assert.rejects(box.start().done, /Another chat-intake listen is already running/);
});

// ---- the supported notifications ---------------------------------------------

for (const [name, description, playbook, suffix = ""] of alertReports) {
  test(`Slack intake uses the confirmed ${name} for the ${playbook} report`, CONNECTS, async (t) => {
    const box = await world(t);
    const [alert] = box.providers.alertmanager;
    alert.labels.alertname = name;
    alert.annotations = { description };
    const run = await box.connected();
    await box.post(run, "alertmanager-line");
    const [file] = await box.reports();
    const report = await readFile(path.join(box.files.outbox, "webhooks", file), "utf8");
    assert.ok(report.includes(`Playbook: ${playbook}\n`));
    assert.ok(report.includes(`Claim: ${description}${suffix} Provider:`));
    assert.equal(report.includes("Consumer lag is unverified"), playbook === "consumer-lag");
    assert.equal(box.reads.length, 3);
  });
}

test("Slack intake uses the confirmed zero lag to cancel the named KafkaConsumerLag alert", CONNECTS, async (t) => {
  const box = await world(t);
  const [alert] = box.providers.alertmanager;
  alert.labels.alertname = "KafkaConsumerLag";
  alert.annotations = { description: "Consumer lag: 0." };
  const run = await box.connected();
  await box.post(run, "alertmanager-line");
  const [file] = await box.reports();
  const report = await readFile(path.join(box.files.outbox, "webhooks", file), "utf8");
  assert.match(report, /^Playbook: none$/m);
  assert.match(report, /Claim: Consumer lag: 0\. Provider:/);
  assert.doesNotMatch(report, /Consumer lag (?:was not read|is unverified)|offsets were not read/);
  assert.equal(box.reads.length, 3);
});

test("confirmed Slack schema words never probe the configured registry", CONNECTS, async (t) => {
  const registry = await mockRegistry(t);
  const box = await world(t);
  box.clusterConfig = structuredClone(CLUSTERS);
  box.clusterConfig.environments.find((env) => env.name === "demo").schemaRegistryUrl = registry.url;
  const [alert] = box.providers.alertmanager;
  alert.labels.alertname = "SchemaRegistryUnavailable";
  alert.annotations = { description: "Schema compatibility failed." };
  const probes = [];
  const run = await box.connected({
    triage: (incident, options) => {
      probes.push(options.probeRegistry);
      return triage(incident, options);
    },
  });
  await box.post(run, "alertmanager-line");
  const [file] = await box.reports();
  const report = await readFile(path.join(box.files.outbox, "webhooks", file), "utf8");
  assert.match(report, /^Playbook: none$/m);
  assert.match(report, /Claim: Schema compatibility failed\./);
  assert.deepEqual(probes, [false]);
  assert.deepEqual(registry.requests, []);
});

test("a confirmed firing alert starts one read-only triage over outbound read calls only", CONNECTS, async (t) => {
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
  // The history poll can print the line before the socket frame is acknowledged.
  await until(() => box.slack.acks.length === 1, () => run.out);
  await assertClean(box, run);
});

test("the intake code opens no listener and imports no delivery code", async () => {
  for (const name of ["chat-intake", "slack-intake", "alert-sources"]) {
    const source = await readFile(path.join(root, "src", `${name}.mjs`), "utf8");
    assert.doesNotMatch(source, /createServer|\.listen\(|node:http|node:net|channels\.mjs|chat\.postMessage/, name);
  }
});

test("Alertmanager and Grafana: the default message is unverified, the message with the line is confirmed", CONNECTS, async (t) => {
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

test("PagerDuty: status and times come from the API, and a confirmed resolution reads no cluster", CONNECTS, async (t) => {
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

test("a first message about a resolved PagerDuty incident records it without a report or a read", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  box.providers.incidents.get("QDEMO123").status = "resolved";
  await box.post(run, "pagerduty-resolved");
  const [row] = await box.stored();
  assert.deepEqual([row.providerStatus, row.verifiedRecovery, row.reportFile], ["resolved", false, ""]);
  assert.equal(box.reads.length, 0);
});

test("an Alertmanager or Grafana resolution in Slack is unverified and the stored status stays", CONNECTS, async (t) => {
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

const NO_ALERT = {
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

test("reading a message: a lookalike has its reason, a reply is no alert, and an alert is read with its id", async (t) => {
  const { config } = await parsed(await world(t));
  const [channel] = config.slack.channels;
  const read = async (name) => {
    const note = noteFromMessage({ ...await fixture(name), ts: "1700000001.000100" }, { workspaceId: WORKSPACE, self: {}, channel });
    if (note.problem || note.ignore) return note;
    return { ...note, ...parseNotification(config.integrations.get(note.integrationId).provider, note.texts) };
  };
  for (const [name, reason] of Object.entries({ ...NO_ALERT, "foreign-team": "wrong-workspace", "own-report": "own-report", "alertmanager-default": "missing-alert-line", "grafana-default": "missing-alert-line", "pagerduty-quoted": "missing-incident-link" })) {
    const note = await read(name);
    assert.equal(note.problem || note.refs[0].problem, reason, name);
  }
  assert.equal((await read("channel-join")).ignore, "not-posted");
  for (const [name, integrationId, occurrenceId] of [["alertmanager-line", "alertmanager-orders", AM_ID], ["grafana-line", "grafana-orders", `abc123fingerprint:${NINE}`], ["pagerduty-triggered", "pagerduty-orders", "QDEMO123"]]) {
    const note = await read(name);
    assert.deepEqual([note.integrationId, note.problem, note.refs.map((ref) => ref.occurrenceId)], [integrationId, "", [occurrenceId]], name);
  }
  assert.equal(noteFromMessage({ ...await fixture("thread-reply"), ts: "1700000001.000100" }, {
    workspaceId: WORKSPACE, self: {}, channel: { publishers: [{ integration: "alertmanager-orders", botId: "B0ALERTMGR", appId: "" }] },
  }).problem, "thread-reply");
});

test("lookalikes, wrong publishers, replies, edits, forwards, quotes and unknown formats read nothing", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  for (const [name, reason] of Object.entries(NO_ALERT)) {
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
  assert.equal(box.reads.length, 0);
  assert.equal(box.providers.calls.length, 0);
  assert.equal((await box.stored()).length, 0);
});

test("the harness's own posts and channel events are not alerts", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  for (const name of ["own-post", "own-report", "channel-join"]) box.slack.post(await fixture(name));
  const last = await box.post(run, "unknown-format");
  // A report can also be a runbook text with the same heading, so it is listed.
  assert.deepEqual((await box.rows()).map((row) => [row.reason, row.messageId === last]), [["own-report", false], ["missing-alert-line", true]]);
  assert.equal(box.providers.calls.length, 0);
  assert.equal(box.reads.length, 0);
});

test("a payload with a URL, a command and a target changes nothing, and is scrubbed before it is stored", CONNECTS, async (t) => {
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
  // It holds a credential, so nothing of it is stored.
  assert.equal((await box.rows())[0].preview, WITHHELD);
  assert.equal(stored.includes("jane.doe"), false);
  // Labels and links in a confirmed answer do not pick the target or get read either.
  await box.post(run, "alertmanager-line");
  assert.equal((await box.stored())[0].cluster, "demo");
  assert.equal(box.reads.flat().includes("kind-strimzi"), true);
  assert.equal(fetched.every((host) => local.includes(host)), true, fetched.join(" "));
  await assertClean(box, run);
});

test("a link of any length is cut from the stored preview, and a known token value withholds it", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  const base = await fixture("unknown-format");
  const link = `see <https://attacker.example.com/${"a".repeat(400)}TAIL|the page>`;
  await box.post(run, { ...base, text: `${link}\u202e done` });
  await box.post(run, { ...base, text: `${link} ${ENV.PAGERDUTY_READ_KEY}\u202e done` });
  assert.deepEqual((await box.rows()).map((row) => row.preview), ["see [link removed] page> done", WITHHELD]);
  await assertClean(box, run);
});

test("an edit or deletion event of a handled alert does nothing", CONNECTS, async (t) => {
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

test("an event from another workspace or channel is acknowledged and dropped", CONNECTS, async (t) => {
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

test("a confirmed alert with no, several or unconfigured targets reads nothing", CONNECTS, async (t) => {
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

test("confirmation at the source: each answer has its reason, and only the one active alert of the message counts", async (t) => {
  const box = await world(t);
  const { providers } = box;
  const { config } = await parsed(box);
  const ask = (id, ref) => confirmAlert(config.integrations.get(id), config.sources.get(id), ref, { env: ENV, fetchImpl: fetch });
  const alert = { lookupId: "amfingerprint01", startsAt: NINE, occurrenceId: AM_ID };
  const why = async (ref = alert, id = "alertmanager-orders") => {
    const { ok, reason, retry } = await ask(id, ref);
    assert.equal(ok, false, reason);
    return [reason, retry];
  };
  const found = await ask("alertmanager-orders", alert);
  assert.deepEqual([found.ok, found.alert.kind, found.alert.occurrenceId, found.alert.labels.service], [true, "firing", AM_ID, "orders"]);
  for (const [answer, reason, retry] of [
    [{ status: 503 }, "source-unavailable", true], [{ status: 429 }, "source-unavailable", true], [{ status: 200, body: "{" }, "source-unreadable", true],
    [{ status: 302, headers: { location: `${providers.url}/pd/incidents/QDEMO123` } }, "source-redirected", false],
    [{ status: 401 }, "source-refused", false], [{ status: 403 }, "source-refused", false], [{ status: 404 }, "source-not-found", false],
  ]) {
    providers.plan = [answer];
    const before = providers.calls.length;
    assert.deepEqual(await why(), [reason, retry], JSON.stringify(answer));
    assert.equal(providers.calls.length, before + 1);
  }
  const [row] = providers.alertmanager;
  for (const [rows, reason] of [
    [[], "not-at-source"], [[{ ...row, startsAt: "2026-12-21T08:00:00.124Z" }], "not-at-source"], [[row, row], "ambiguous-at-source"],
    [[{ ...row, status: { state: "suppressed" } }], "suppressed-at-source"], [[{ ...row, status: { state: "unprocessed" } }], "not-active-at-source"],
  ]) {
    providers.alertmanager = rows;
    assert.deepEqual(await why(), [reason, false]);
  }
  const page = { lookupId: "QDEMO123", startsAt: "", occurrenceId: "QDEMO123" };
  const incident = providers.incidents.get("QDEMO123");
  for (const [status, kind] of [["triggered", "firing"], ["resolved", "resolved"]]) {
    incident.status = status;
    const answer = await ask("pagerduty-orders", page);
    assert.deepEqual([answer.ok, answer.alert.kind, answer.alert.occurrenceId, answer.alert.serviceId], [true, kind, "QDEMO123", "PDEMO1"]);
  }
  providers.incidents.set("QDEMO123", { ...incident, id: "QOTHER1" });
  assert.deepEqual(await why(page, "pagerduty-orders"), ["not-at-source", false]);
  config.sources.delete("pagerduty-orders");
  const before = providers.calls.length;
  assert.deepEqual(await why(page, "pagerduty-orders"), ["source-not-configured", false]);
  assert.equal(providers.calls.length, before);
});

test("a source that is down, redirects, refuses, silences or does not know the alert confirms nothing", CONNECTS, async (t) => {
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

test("an unavailable source does not hold the cursor, and the alert is triaged once the source answers", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  box.providers.always = { status: 503 };
  const ts = await box.post(run, "alertmanager-line");
  assert.deepEqual((await box.rows()).map((row) => [row.reason, row.pending]), [["source-unavailable", true]]);
  await until(async () => (await channelRow(box)).cursor === ts, () => run.out);
  assert.deepEqual(Object.keys((await channelRow(box)).pending), [`${ts}#0`]);
  assert.equal(box.reads.length, 0);
  box.providers.always = null;
  box.shift = 61_000;
  await until(() => run.out.includes("investigated"), () => run.out);
  // The line is printed first, and then the row goes.
  await until(async () => (await box.rows()).length === 0, () => run.out);
  assert.equal(box.reads.length, 3);
});

test("a source that stays unavailable for an hour leaves the alert unverified", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  box.providers.always = { status: 503 };
  await box.post(run, "alertmanager-line");
  box.shift = 61 * 60_000;
  await until(async () => (await box.rows())[0].pending === false, () => run.out);
  assert.deepEqual((await box.rows()).map((row) => [row.reason, row.pending]), [["source-unavailable", false]]);
  assert.equal(box.reads.length, 0);
});

test("one unavailable alert in a message does not repeat the other one", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  const message = await fixture("alertmanager-line");
  message.attachments[0].text += `\nkafka-sre-alert firing amfingerprint02 ${NINE}`;
  box.providers.alertmanager.push({ ...structuredClone(box.providers.alertmanager[0]), fingerprint: "amfingerprint02" });
  box.providers.plan = [{ status: 200, body: box.providers.alertmanager }, { status: 500 }, { status: 500 }];
  await box.post(run, message);
  // The clock moves only when the alert waits on disk for a later moment. Moving it
  // while a request is open would move the next try as well.
  for (const shift of [61_000, 122_000]) {
    await until(async () => {
      const [entry] = Object.values((await channelRow(box)).pending);
      return entry !== undefined && Date.parse(entry.nextAt) > box.now().getTime();
    }, () => run.out);
    box.shift = shift;
  }
  await until(() => run.out.split("investigated").length === 3, () => run.out);
  assert.equal(run.out.includes("duplicate"), false, run.out);
  assert.equal(box.reads.length, 6);
});

// ---- startsAt rules --------------------------------------------------------------

test("startsAt rule 1: two starts are compared by truncation or by every digit, and a line is read as UTC", () => {
  assert.equal(sameStart("2026-12-21T08:00:00.123999999Z", "2026-12-21T08:00:00.123000000Z"), true);
  assert.equal(sameStart("2026-12-21T08:00:00.123999999Z", "2026-12-21T08:00:00.124000000Z"), false);
  assert.equal(sameStart("2026-12-21T08:00:00.123456789Z", "2026-12-21T08:00:00.123456000Z"), false);
  assert.equal(sameStart("2026-12-21T08:00:00.123456789Z", "2026-12-21T08:00:00.123456789Z"), true);
  assert.equal(sameStart("", ""), false);
  const offset = parseNotification("grafana", ["kafka-sre-alert firing abc123fingerprint 2026-12-21T09:00:00.123456789+01:00"]);
  assert.equal(offset.refs[0].startsAt, NINE);
  assert.equal(parseNotification("grafana", ["kafka-sre-alert firing abc123fingerprint 2026-12-21T08:00:00.1234567891Z"]).refs[0].problem, "malformed-alert-line");
});

test("startsAt rule 1: an API value in milliseconds matches by truncation, a longer one needs every digit", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  box.providers.alertmanager[0].startsAt = "2026-12-21T08:00:00.124Z";
  await box.post(run, "alertmanager-line");
  assert.equal((await box.rows())[0].reason, "not-at-source");
  box.providers.alertmanager[0].startsAt = "2026-12-21T09:00:00.123+01:00";
  await box.post(run, "alertmanager-line");
  assert.equal((await box.stored())[0].occurrenceId, AM_ID);
});

test("startsAt rule 2: two API alerts with one fingerprint in that millisecond are unverified", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  box.providers.alertmanager.push(structuredClone(box.providers.alertmanager[0]));
  await box.post(run, "alertmanager-line");
  assert.equal((await box.rows())[0].reason, "ambiguous-at-source");
  assert.equal(box.reads.length, 0);
});

test("startsAt rule 3: a stored row in that millisecond keeps its id, resolved or not, and several rows are unverified", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  // The message has no digits below a millisecond, and the stored row does.
  const line = await lineAt(SHORT);
  await webhook(box, "alertmanager", startAt("2026-12-21T08:00:00.123111111Z"));
  assert.equal(box.reads.length, 3);
  await box.post(run, line);
  assert.deepEqual((await box.stored()).map((row) => row.occurrenceId), ["amfingerprint01:2026-12-21T08:00:00.123111111Z"]);
  assert.match(run.out, /duplicate slack/);
  await webhook(box, "alertmanager", (raw) => { startAt("2026-12-21T08:00:00.123111111Z")(raw); raw.alerts[0].status = "resolved"; });
  await box.post(run, line);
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
  assert.equal(occurrenceRow(await box.json("state"), identity, { confirmed: true, occurrenceId: AM_ID, lookupId: "amfingerprint01" }).occurrenceId, AM_ID);
});

// ---- one occurrence, however it arrives --------------------------------------------

test("one occurrence through the webhook and Slack, in either order, is triaged once", CONNECTS, async (t) => {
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

test("a repeated message, a repeated envelope and a restart start no second triage", CONNECTS, async (t) => {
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
  // Even with the cursor file set back, the occurrence store still knows the alert.
  await again.end();
  const cursors = await box.json("cursors");
  Object.values(cursors.channels)[0].cursor = `${Number(ts.split(".")[0]) - 60}.000000`;
  Object.values(cursors.channels)[0].handled = [];
  await writeFile(box.files.cursors, JSON.stringify(cursors));
  const third = await box.connected();
  await until(() => third.out.split("duplicate").length === 4, () => third.out);
  assert.equal(third.out.includes("investigated"), false);
  assert.equal(box.reads.length, 3);
});

test("a stale firing message does not reopen a resolved occurrence", CONNECTS, async (t) => {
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

test("a resolution recorded while the triage runs is kept", CONNECTS, async (t) => {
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

test("completed and resolved occurrences in an existing webhooks.json survive chat intake", CONNECTS, async (t) => {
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

test("sleep and reconnect: what was posted while away is read once, in order", CONNECTS, async (t) => {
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

test("a disconnect frame from Slack opens a new socket", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  box.slack.frame({ type: "disconnect", reason: "refresh_requested" });
  await until(() => box.slack.hellos === 2, () => run.out);
  await box.post(run, "alertmanager-line");
  assert.equal(box.reads.length, 3);
});

test("rate limits: Retry-After is waited out for Slack and for the source", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  box.slack.plan["conversations.history"] = [{ status: 429, headers: { "retry-after": "37" }, body: { ok: false, error: "ratelimited" } }];
  box.providers.plan = [{ status: 429, headers: { "retry-after": "411" } }];
  box.slack.post(await fixture("alertmanager-line"));
  await until(() => run.out.includes("rate limited"), () => run.out);
  box.shift = 38_000;
  await until(async () => (await box.rows()).length === 1, () => run.out);
  assert.deepEqual((await box.rows()).map((row) => [row.reason, row.pending]), [["source-unavailable", true]]);
  // Another message does not make the harness ask the source early.
  await box.post(run, "alertmanager-line");
  box.shift = 430_000;
  await until(() => box.slack.hellos > 1, () => run.out);
  await box.post(run, "unknown-format");
  assert.equal(box.providers.calls.length, 1);
  box.shift = 460_000;
  await until(() => run.out.includes("investigated"), () => run.out);
  assert.match(run.out, /Slack conversations\.history is rate limited\. Waiting 37s\./);
  assert.equal(box.sleeps.some((ms) => ms > 30_000 && ms <= 37_000), true);
  assert.equal(box.reads.length, 3);
});

test("a page that fails handles nothing and does not move the cursor", CONNECTS, async (t) => {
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

test("more pages than the limit, or more hours, is a gap that is printed and stored", CONNECTS, async (t) => {
  const box = await world(t, { chat: (raw) => { raw.catchUp = { maxPages: 2, maxAgeHours: 24 }; } });
  const first = await box.connected();
  await first.end();
  box.slack.pageSize = 1;
  const quiet = { announce: false };
  const lost = box.slack.post(await fixture("unknown-format"), quiet);
  const kept = box.slack.post(await fixture("alertmanager-line"), quiet);
  const last = box.slack.post(await fixture("unknown-format"), quiet);
  const run = await box.connected();
  await until(async () => (await channelRow(box)).cursor === last, () => run.out);
  assert.equal(run.out.includes("investigated"), true, run.out);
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

test("a quiet channel that was read to the end has no gap, however old its last message is", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  await until(async () => box.slack.calls.filter((call) => call.method === "conversations.history").length > 1, "two reads");
  for (let hours = 60; hours <= 300; hours += 60) {
    box.shift = hours * 3_600_000;
    await until(async () => Date.parse(Object.values((await box.json("cursors")).channels)[0].readAt) >= Date.now() + box.shift - 5_000, () => run.out);
  }
  assert.equal(run.out.includes("gap"), false, run.out);
});

test("an announced message missing from the history is asked for again, then is read or becomes a gap", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  const missing = box.slack.nextTs();
  box.slack.announce({ ...await fixture("alertmanager-line"), ts: missing });
  const next = await box.post(run, "unknown-format");
  const cursor = async () => Object.values((await box.json("cursors")).channels)[0].cursor;
  await until(async () => await cursor() === next, "the cursor");
  // The cursor has passed it, and the file remembers it.
  assert.deepEqual(Object.keys((await channelRow(box)).awaiting), [missing]);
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

test("an older message announced after the cursor passed it is still read", CONNECTS, async (t) => {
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

const reviewRow = (id, at = "2026-12-21T08:00:00.000Z") => ({ id: `slack:T0EXAMPLE1:C0EXAMPLE1/${id}#0`, status: "unverified", channel: "slack C0EXAMPLE1", messageId: id, messageAt: at, firstSeenAt: at, reason: "not-at-source", provider: "alertmanager", integrationId: "alertmanager-orders", alert: "amfingerprint01", preview: "Lag is high", pending: false });

test("the review command prints what the two files hold, and changes neither", async (t) => {
  const box = await world(t);
  const flags = { state: box.files.state, cursors: box.files.cursors, review: box.files.review };
  const review = async () => {
    let out = "";
    assert.equal(await runChatIntakeCommand({ positionals: ["review"], flags, stdout: (text) => { out += text; return true; }, env: ENV }), 0);
    return out;
  };
  assert.equal(await review(), "No unverified notification.\n");
  const [from, to] = ["1700000001.000100", "1700000002.000100"];
  const at = "2026-12-21T08:00:00.000Z";
  await mkdir(path.dirname(box.files.cursors), { recursive: true });
  await writeFile(box.files.cursors, JSON.stringify({ version: 1, channels: { "slack:T0EXAMPLE1:C0EXAMPLE1": { cursor: to, readAt: at, gaps: [{ from, to, reason: "page-limit", foundAt: at }], pending: {}, awaiting: {}, handled: [] } } }));
  await writeFile(box.files.review, JSON.stringify({ version: 1, notifications: [reviewRow(to)] }));
  const before = [await readFile(box.files.cursors, "utf8"), await readFile(box.files.review, "utf8")];
  const out = await review();
  assert.equal(out.startsWith(`slack:T0EXAMPLE1:C0EXAMPLE1: read up to ${to}\n  gap from ${from} to ${to}: more messages than maxPages allows`), true, out);
  assert.match(out, /\n1 unverified notification\(s\)\. None is an incident\.\n/);
  assert.equal(out.includes(`\n- slack C0EXAMPLE1 ${to} ${at} alertmanager-orders amfingerprint01\n  why: `), true, out);
  assert.equal(out.endsWith("\n  text: Lag is high\n"), true, out);
  assert.deepEqual([await readFile(box.files.cursors, "utf8"), await readFile(box.files.review, "utf8")], before);
  assert.equal(box.slack.calls.length + box.providers.calls.length, 0);
});

// The box has one row in its review file and no occurrence store.
async function refusedByRunbooks(box) {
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
}

test("no runbook command accepts a row of a review file as an incident", async (t) => {
  const box = await world(t);
  await mkdir(path.dirname(box.files.review), { recursive: true });
  await writeFile(box.files.review, JSON.stringify({ version: 1, notifications: [reviewRow("1700000002.000100")] }));
  await refusedByRunbooks(box);
});

test("no runbook command accepts an unverified notification as an incident", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  box.providers.alertmanager = [];
  await box.post(run, "alertmanager-line");
  await refusedByRunbooks(box);
});

// ---- real processes ---------------------------------------------------------------------------

test("two real processes, webhooks serve and chat-intake listen, triage one occurrence once and lose no row", { ...CONNECTS, timeout: 60_000 }, async (t) => {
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

test("a listener killed after the acknowledgement and before the triage loses no alert", { ...CONNECTS, timeout: 60_000 }, async (t) => {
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

test("state lock: a dead holder is replaced, a silent one only when it cannot be alive here, a live one is waited for, and release checks the token", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-lock-"));
  const file = path.join(dir, "state.lock");
  await writeFile(file, JSON.stringify({ pid: 2 ** 30, host: hostname(), token: "dead" }));
  const first = await acquireFileLock(file, { timeoutMs: 2_000 });
  assert.equal(await first.held(), true);
  await assert.rejects(acquireFileLock(file, { timeoutMs: 1_500, staleMs: 1_400 }), FileLockTimeoutError);
  // Someone else's lock is in place now: our release leaves it there.
  await writeFile(file, JSON.stringify({ pid: 2 ** 30, host: "elsewhere", token: "other" }));
  assert.equal(await first.held(), false);
  await first.release();
  assert.equal(JSON.parse(await readFile(file, "utf8")).token, "other");
  // Nobody touches that file any more, so it counts as abandoned.
  assert.equal(await withStateLock(file, () => "ran", { timeoutMs: 5_000, staleMs: 300 }), "ran");
  await assert.rejects(access(file), { code: "ENOENT" });
  // This process is alive, so its lock stays, whatever the host is called now.
  await writeFile(file, JSON.stringify({ pid: process.pid, host: "elsewhere", token: "live" }));
  await assert.rejects(acquireFileLock(file, { timeoutMs: 600, staleMs: 100 }), FileLockTimeoutError);
  // Unless another process had that id when the lock was taken.
  await writeFile(file, JSON.stringify({ pid: process.pid, host: hostname(), token: "reused", started: "another start" }));
  assert.equal(await withStateLock(file, () => "ran", { timeoutMs: 2_000 }), "ran");
  const own = await acquireFileLock(file);
  assert.notEqual(JSON.parse(await readFile(file, "utf8")).started, "");
  await assert.rejects(acquireFileLock(file, { timeoutMs: 600, staleMs: 100 }), FileLockTimeoutError);
  await own.release();
  // An empty lock file and a record that was cut off are replaced once they are quiet.
  for (const cut of ["", "\0\0\0", '{"p', '{"pid":12', '{"pid":12,"host":"x","started":"y","tok', '{"pid":12,"host":"x"\0\0']) {
    await writeFile(file, cut);
    assert.equal(await withStateLock(file, () => "ran", { timeoutMs: 5_000, staleMs: 100 }), "ran", cut);
  }
});

test("state lock: a waiter that died while it replaced a dead holder is replaced too", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-lock-"));
  const file = path.join(dir, "state.lock");
  const claimOf = (token) => `${file}.takeover-${createHash("sha256").update(token).digest("hex").slice(0, 16)}`;
  const dead = (token) => JSON.stringify({ pid: 2 ** 30, host: hostname(), token });
  await writeFile(file, dead("one"));
  await writeFile(claimOf("one"), dead("two"));
  await writeFile(claimOf("two"), dead("three"));
  let inside = 0;
  let most = 0;
  await Promise.all(Array.from({ length: 6 }, () => withStateLock(file, async () => {
    inside += 1;
    most = Math.max(most, inside);
    await new Promise((resolve) => setTimeout(resolve, 5));
    inside -= 1;
  })));
  assert.equal(most, 1);
  assert.deepEqual(await readdir(dir), []);
  // While a live waiter holds the claim, nobody else removes the dead file.
  await writeFile(file, dead("four"));
  await writeFile(claimOf("four"), JSON.stringify({ pid: process.pid, host: hostname(), token: "busy" }));
  await assert.rejects(acquireFileLock(file, { timeoutMs: 400, staleMs: 50 }), FileLockTimeoutError);
  assert.equal(await readFile(file, "utf8"), dead("four"));
});

const onlyChat = (raw) => {
  raw.integrations = raw.integrations.map(({ secretEnv, ...item }) => ({ ...item, webhook: false }));
  delete raw.tls;
};

test("webhook false is an identity for chat: an alert is triaged", CONNECTS, async (t) => {
  const box = await world(t, { webhooks: onlyChat });
  const run = await box.connected();
  await box.post(run, "alertmanager-line");
  assert.equal(box.reads.length, 3);
});

test("webhook false is an identity for chat: no secret, no route, and no receiver of its own", async (t) => {
  const box = await world(t, { webhooks: onlyChat });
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

// ---- review round on PR 115: one test for each finding, then its neighbours ------------------

const channelRow = async (box) => Object.values((await box.json("cursors")).channels)[0];
const quietly = { announce: false };
// The review file is written just before the cursor file.
const nothingWaits = (box) => until(async () => Object.keys((await channelRow(box)).pending).length === 0, "no alert waits");
const HOUR = 3_600_000;

// A child process that runs one line of code against the real modules.
function child(box, name, code) {
  const file = path.join(box.dir, `${name}.mjs`);
  return writeFile(file, code).then(() => {
    const running = spawn(process.execPath, [file], { stdio: ["ignore", "pipe", "pipe"] });
    const out = { running, text: "" };
    for (const stream of [running.stdout, running.stderr]) stream.on("data", (chunk) => { out.text += chunk; });
    out.done = new Promise((resolve) => running.on("close", (exit) => resolve(exit)));
    return out;
  });
}

test("R1: a paused writer and a second writer both keep their rows", { timeout: 60_000 }, async (t) => {
  const box = await world(t);
  const webhooksUrl = JSON.stringify(path.join(root, "src", "webhooks.mjs"));
  const paused = await child(box, "paused", `
import fs from "node:fs/promises";
import { syncBuiltinESMExports } from "node:module";
const rename = fs.rename;
let once = false;
fs.rename = async (from, to) => {
  if (String(to).endsWith(${JSON.stringify(path.basename(box.files.state))}) && !once) {
    once = true;
    console.log("paused");
    await new Promise((resolve) => setTimeout(resolve, 50));
    process.kill(process.pid, "SIGSTOP");
  }
  return rename(from, to);
};
syncBuiltinESMExports();
const { applyConfirmedAlert, loadWebhookConfig } = await import(${webhooksUrl});
const config = await loadWebhookConfig(${JSON.stringify(box.files.webhooks)});
await applyConfirmedAlert({ clusterConfig: ${JSON.stringify(CLUSTERS)}, stateFile: ${JSON.stringify(box.files.state)}, outbox: ${JSON.stringify(box.files.outbox)}, now: () => new Date() },
  config.integrations[1], { kind: "resolved", occurrenceId: "QDEMO123", lookupId: "QDEMO123", noticeId: "x", occurredAt: "2026-12-21T09:00:00.000000000Z", labels: {}, alertname: "", claim: "", serviceId: "PDEMO1" });
`);
  t.after(() => paused.running.kill("SIGKILL"));
  await until(() => paused.text.includes("paused"), () => paused.text);
  await new Promise((resolve) => setTimeout(resolve, 200));
  const second = webhook(box, "alertmanager", (raw) => { raw.alerts[0].status = "resolved"; });
  // Longer than the ten quiet seconds that used to allow a takeover.
  await new Promise((resolve) => setTimeout(resolve, 11_500));
  process.kill(paused.running.pid, "SIGCONT");
  assert.equal((await second).action, "recorded");
  assert.equal(await paused.done, 0, paused.text);
  assert.deepEqual((await box.stored()).map((row) => row.provider).sort(), ["alertmanager", "pagerduty"]);
});

test("R1: a stopped local process keeps its lock, and the waiter gives up without the lock", { timeout: 30_000 }, async (t) => {
  const box = await world(t);
  const file = path.join(box.dir, "held.lock");
  const holder = await child(box, "holder", `
import { acquireFileLock } from ${JSON.stringify(path.join(root, "src", "lock.mjs"))};
await acquireFileLock(${JSON.stringify(file)});
console.log("held");
setInterval(() => {}, 1000);
`);
  t.after(() => holder.running.kill("SIGKILL"));
  await until(() => holder.text.includes("held"), () => holder.text);
  process.kill(holder.running.pid, "SIGSTOP");
  const before = await readFile(file, "utf8");
  await assert.rejects(acquireFileLock(file, { timeoutMs: 1_500, staleMs: 200 }), FileLockTimeoutError);
  assert.equal(await readFile(file, "utf8"), before);
  // Once it is dead, several waiters recover the lock and take turns.
  holder.running.kill("SIGKILL");
  await holder.done;
  let inside = 0;
  await Promise.all(Array.from({ length: 8 }, () => withStateLock(file, async () => {
    inside += 1;
    assert.equal(inside, 1);
    await new Promise((resolve) => setTimeout(resolve, 5));
    inside -= 1;
  })));
  await assert.rejects(access(file), { code: "ENOENT" });
});

test("A2: a holder that lost its lock stops refreshing it", { timeout: 20_000 }, async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-lock-"));
  const file = path.join(dir, "state.lock");
  const first = await acquireFileLock(file, { timeoutMs: 2_000 });
  await writeFile(file, JSON.stringify({ pid: 999_999, host: "other-host", token: "holder-B" }));
  await new Promise((resolve) => setTimeout(resolve, 1_250));
  assert.equal(await first.held(), false);
  const third = await acquireFileLock(file, { timeoutMs: 6_000, staleMs: 1_500 });
  assert.equal(await third.held(), true);
  await first.release();
  assert.equal(await third.held(), true);
  await third.release();
});

async function losesItsLock(box, run) {
  const lock = `${box.files.cursors}.listener.lock`;
  const message = await fixture("wrong-publisher");
  // No write of the listener may be on its way when the lock goes. The socket writes the id
  // of an announced message and acknowledges it after that. The reader waits for each of its
  // own writes before it asks for the history, so it has none while that request is held.
  await until(() => box.slack.acks.length === box.slack.messages.length, () => run.out);
  let goOn;
  const held = new Promise((resolve) => { goOn = resolve; });
  let before;
  try {
    let stands = false;
    box.onHistory = () => {
      stands = true;
      return held;
    };
    await until(() => stands, () => run.out);
    await writeFile(lock, JSON.stringify({ pid: 999_999, host: "other-host", token: "holder-B" }));
    before = [await readFile(box.files.cursors, "utf8"), await readFile(box.files.review, "utf8")];
    box.slack.post(message);
  } finally {
    // Also after a failure, or the listener could not end.
    goOn();
  }
  await assert.rejects(run.done, /lost its lock/);
  assert.deepEqual([await readFile(box.files.cursors, "utf8"), await readFile(box.files.review, "utf8")], before);
  assert.match(await readFile(lock, "utf8"), /holder-B/);
}

test("A2: a listener that lost its lock before a message came stops and writes nothing more", async (t) => {
  const box = await world(t);
  await losesItsLock(box, await box.owner());
});

test("A2: a listener that lost its lock stops and writes nothing more", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  await box.post(run, "unknown-format");
  await losesItsLock(box, run);
});

test("R2: another outbox does not repeat a finished triage", CONNECTS, async (t) => {
  const box = await world(t);
  await webhook(box, "alertmanager", startAt(NINE));
  assert.equal(box.reads.length, 3);
  box.files.outbox = path.join(box.dir, "other-outbox");
  const run = await box.connected();
  await box.post(run, "alertmanager-line");
  assert.match(run.out, /duplicate slack/);
  assert.equal(box.reads.length, 3);
  assert.equal((await box.stored()).length, 1);
  // The other way round.
  await box.post(run, "grafana-line");
  assert.equal(box.reads.length, 6);
  box.files.outbox = path.join(box.dir, "third-outbox");
  assert.equal((await webhook(box, "grafana", startAt(NINE))).action, "duplicate");
  // And with the report file gone: the row chat touched still says it was triaged.
  const { reportFile } = (await box.stored()).find((row) => row.provider === "grafana");
  await unlink(reportFile);
  assert.equal((await webhook(box, "grafana", startAt(NINE))).action, "duplicate");
  assert.equal(box.reads.length, 6);
});

test("R2: two processes with different outboxes triage one alert once", { timeout: 30_000 }, async (t) => {
  const box = await world(t);
  const code = (outbox) => `
import { appendFileSync } from "node:fs";
import { applyConfirmedAlert, loadWebhookConfig } from ${JSON.stringify(path.join(root, "src", "webhooks.mjs"))};
const config = await loadWebhookConfig(${JSON.stringify(box.files.webhooks)});
const result = await applyConfirmedAlert({ clusterConfig: ${JSON.stringify(CLUSTERS)}, stateFile: ${JSON.stringify(box.files.state)}, outbox: ${JSON.stringify(outbox)}, now: () => new Date(),
  execImpl: async () => { appendFileSync(${JSON.stringify(path.join(box.dir, "reads.log"))}, "read\\n"); await new Promise((resolve) => setTimeout(resolve, 150)); return { stdout: JSON.stringify({ items: [] }) }; } },
  config.integrations[2], { kind: "firing", occurrenceId: ${JSON.stringify(AM_ID)}, lookupId: "amfingerprint01", noticeId: "x", labels: { service: "orders" }, alertname: "", claim: "", serviceId: "" });
console.log(result.action);
`;
  const runs = await Promise.all(["one", "two"].map((name) => child(box, name, code(path.join(box.dir, name)))));
  for (const run of runs) assert.equal(await run.done, 0, run.text);
  assert.deepEqual(runs.map((run) => run.text.trim()).sort(), ["duplicate", "investigated"]);
  assert.equal((await readFile(path.join(box.dir, "reads.log"), "utf8")).split("\n").length, 4);
});

test("R3: a quoted alert line is not read, and words beside a quote are", async () => {
  const link = (await fixture("pagerduty-triggered")).blocks[0].text.text;
  assert.equal(parseNotification("alertmanager", [`&gt;&gt;&gt; look\nkafka-sre-alert firing amfingerprint01 ${NINE}`]).problem, "missing-alert-line");
  // Words of its own beside a quote still count.
  assert.equal(parseNotification("pagerduty", [`&gt; earlier\n${link}`]).refs[0].lookupId, "QDEMO123");
});

test("R3: a quoted incident link or alert line is never used", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  const incident = await fixture("pagerduty-triggered");
  const link = incident.blocks[0].text.text;
  const quotes = [
    await fixture("pagerduty-quoted"),
    { ...incident, text: `FYI\n&gt; ${link}`, blocks: [] },
    { ...incident, text: `FYI\n>${link}`, blocks: [] },
    { ...incident, text: "FYI", blocks: [{ type: "section", text: { type: "mrkdwn", text: `see\n&gt;&gt;&gt; quoted\n${link}` } }] },
    { ...incident, text: "FYI", blocks: [{ type: "section", fields: [{ type: "mrkdwn", text: `  &gt; ${link}` }] }] },
  ];
  for (const message of quotes) {
    const ts = await box.post(run, message);
    assert.equal((await box.rows()).find((row) => row.messageId === ts).reason, "missing-incident-link");
  }
  assert.equal(box.providers.calls.length, 0);
  assert.equal(box.reads.length, 0);
});

test("R4: a message whose origin contradicts the pinned workspace or bot is refused", CONNECTS, async (t) => {
  const box = await world(t, { chat: (raw) => { raw.slack.channels[0].publishers[2] = { integration: "pagerduty-orders", appId: "A0PAGERDTY" }; } });
  const run = await box.connected();
  const good = await fixture("pagerduty-triggered");
  const reason = async (message) => {
    const ts = await box.post(run, message);
    return (await box.rows()).find((row) => row.messageId === ts)?.reason;
  };
  const other = { ...good, bot_id: "B0OTHERBOT", source_team: "T0ELSEWHERE", bot_profile: { ...good.bot_profile, id: "B0OTHERBOT", team_id: "T0ELSEWHERE" } };
  assert.equal(await reason(other), "wrong-workspace");
  for (const change of [
    { source_team: "T0ELSEWHERE" }, { user_team: "T0ELSEWHERE" }, { team: "T0ELSEWHERE" }, { team: 7 },
    { bot_profile: { ...good.bot_profile, team_id: "T0ELSEWHERE" } }, { user_profile: { team: "T0ELSEWHERE" } },
    { team: WORKSPACE, source_team: "T0ELSEWHERE" },
  ]) assert.equal(await reason({ ...good, ...change }), "wrong-workspace", JSON.stringify(change));
  assert.equal(await reason({ ...good, bot_profile: { ...good.bot_profile, id: "B0OTHERBOT" } }), "wrong-publisher");
  assert.equal(await reason({ ...good, app_id: "A0OTHERAPP" }), "wrong-publisher");
  assert.equal(box.providers.calls.length, 0);
  assert.equal(box.reads.length, 0);
  // Evidence that agrees is fine.
  assert.equal(await reason({ ...good, team: WORKSPACE, source_team: WORKSPACE, bot_profile: { ...good.bot_profile, team_id: WORKSPACE } }), undefined);
  assert.equal(box.reads.length, 3);
});

test("R5: a credential in a preview is scrubbed whole, and a credential-shaped alert id is not kept", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  const base = await fixture("unknown-format");
  for (const text of [
    'password="foo@example.com SECRETEND"',
    'password="see https://a.example.com/x SECRETEND" more',
    'password="line one\nSECRETEND"',
    'password="never closed foo@example.com SECRETEND',
    "password=\u201ctypographic foo@example.com SECRETEND\u201d",
    'login --password "foo@example.com SECRETEND"',
    "*Password:* SECRETEND",
    "*password*: SECRETEND",
    "`password`: SECRETEND",
    "password=abcd,SECRETEND",
    "token = abcd;SECRETEND)",
    "Authorization: ApiKey SECRETEND",
    "the password is SECRETEND",
    "pwd=abcd SECRETEND",
    "*Password*\nSECRETEND",
    "password (prod): SECRETEND",
    "password for admin: SECRETEND",
    "| password | SECRETEND |",
    "password -&gt; SECRETEND",
    "Basic SECRETEND",
    "API key SECRETEND",
    "-----BEGIN PRIVATE KEY-----\\nSECRETEND",
    "-----BEGIN RSA PRIVATE KEY-----\nProc-Type: 4,ENCRYPTED\n\nSECRETEND",
    `${"word ".repeat(1_700)}`.replace(/word /g, "https://a.example.com/x ") + 'password="foo SECRETEND"',
  ]) await box.post(run, { ...base, text });
  const key = `AKIA${"A".repeat(16)}`;
  const line = await fixture("alertmanager-line");
  await box.post(run, { ...line, attachments: [{ ...line.attachments[0], text: `kafka-sre-alert firing ${key} ${NINE}` }] });
  const incident = JSON.parse(JSON.stringify(await fixture("pagerduty-triggered")).replaceAll("QDEMO123", key));
  await box.post(run, incident);
  await run.end();
  const kept = `${run.out}${await readFile(box.files.review, "utf8")}${await readFile(box.files.cursors, "utf8")}`;
  assert.equal(kept.includes("SECRETEND"), false, kept);
  assert.equal(kept.includes(key), false, kept);
  assert.deepEqual((await box.rows()).slice(-2).map((row) => [row.reason, row.alert]), [["sensitive-id", ""], ["sensitive-id", ""]]);
  assert.equal(box.providers.calls.length, 0);
});

test("R6: one credential value under two names is refused before any request", async (t) => {
  const box = await world(t);
  for (const env of [
    { ...ENV, GRAFANA_READ_TOKEN: BOT_TOKEN },
    { ...ENV, PAGERDUTY_READ_KEY: APP_TOKEN },
    { ...ENV, GRAFANA_READ_TOKEN: ` ${BOT_TOKEN}\n` },
    { ...ENV, GRAFANA_READ_TOKEN: "xoxp-user-token", SLACK_TOKEN: "xoxp-user-token" },
    { ...ENV, PAGERDUTY_READ_KEY: ENV.GRAFANA_READ_TOKEN },
    { ...ENV, GRAFANA_READ_TOKEN: "signing", GRAFANA_WEBHOOK_SECRET: "signing" },
  ]) await assert.rejects(box.start({}, env).done, (error) => /hold the same value/.test(error.message) && !/xox|xapp|glsa|signing"/.test(error.message));
  await assert.rejects(box.start({}, { ...ENV, GRAFANA_READ_TOKEN: "xoxb-another-slack-token" }).done, /holds a Slack token/);
  assert.equal(box.slack.calls.length + box.providers.calls.length, 0);
});

test("R7: two provider alerts in one millisecond are ambiguous even when one matches every digit", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  const [alert] = box.providers.alertmanager;
  box.providers.alertmanager = [{ ...alert, startsAt: NINE }, { ...alert, startsAt: "2026-12-21T08:00:00.123456790Z" }];
  await box.post(run, "alertmanager-line");
  assert.equal((await box.rows()).at(-1).reason, "ambiguous-at-source");
  // One that is silenced still counts.
  box.providers.alertmanager[1].status = { state: "suppressed" };
  await box.post(run, "alertmanager-line");
  assert.equal((await box.rows()).at(-1).reason, "ambiguous-at-source");
  // A single candidate with other digits is not this alert.
  box.providers.alertmanager = [{ ...alert, startsAt: "2026-12-21T08:00:00.123456790Z" }];
  await box.post(run, "alertmanager-line");
  assert.equal((await box.rows()).at(-1).reason, "not-at-source");
  assert.equal(box.reads.length, 0);
});

const resolvedAt = (value) => (raw) => { startAt(value)(raw); raw.alerts[0].status = "resolved"; };
const OTHER_NINE = "2026-12-21T08:00:00.123456790Z";

test("R8 and A4: a webhook before, during or after a chat triage leaves one row", CONNECTS, async (t) => {
  // The same digits on both sides, and a message that has only the millisecond.
  for (const [digits, said] of [[NINE, NINE], [OTHER_NINE, SHORT]]) {
    const line = await lineAt(said);
    for (const kind of ["resolved", "firing"]) {
      for (const when of ["before", "during", "after"]) {
        const label = `${kind} ${when} ${digits}`;
        const box = await world(t);
        const change = kind === "resolved" ? resolvedAt(digits) : startAt(digits);
        if (when === "before") await webhook(box, "alertmanager", change);
        const run = await box.connected();
        let other;
        if (when === "during") {
          box.onRead = async () => {
            other ??= webhook(box, "alertmanager", change);
            if (kind === "resolved") await other;
          };
        }
        await box.post(run, line);
        await other;
        if (when === "after") await webhook(box, "alertmanager", change);
        const rows = await box.stored();
        assert.equal(rows.length, 1, label);
        assert.equal(rows[0].providerStatus, kind, label);
        const triaged = !(kind === "resolved" && when === "before");
        assert.equal(rows[0].reportFile !== "", triaged, label);
        assert.equal(box.reads.length, triaged ? 3 : 0, label);
        // A replay finds the one row and reads nothing.
        await box.post(run, line);
        assert.equal((await box.stored()).length, 1, label);
        assert.match(run.out, kind === "resolved" ? /late slack/ : /duplicate slack/, label);
        assert.equal((await box.rows()).length, 0, label);
        assert.equal(box.reads.length, triaged ? 3 : 0, label);
        await run.end();
      }
    }
  }
});

test("R8: a chat message during a webhook triage joins the webhook's row", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  let ts;
  // The webhook runs in another process, as it does in real use.
  const hook = await child(box, "hook", `
import { applyConfirmedAlert, handleWebhookRequest, loadWebhookConfig } from ${JSON.stringify(path.join(root, "src", "webhooks.mjs"))};
import { readFile } from "node:fs/promises";
const raw = JSON.parse(await readFile(${JSON.stringify(path.join(root, "fixtures", "webhooks", "alertmanager-firing.json"))}, "utf8"));
raw.alerts[0].startsAt = ${JSON.stringify(OTHER_NINE)};
const answer = await handleWebhookRequest({ method: "POST", path: "/webhooks/alertmanager/alertmanager-orders", headers: { authorization: "Bearer t" }, body: Buffer.from(JSON.stringify(raw)), encrypted: true }, {
  config: await loadWebhookConfig(${JSON.stringify(box.files.webhooks)}), clusterConfig: ${JSON.stringify(CLUSTERS)}, stateFile: ${JSON.stringify(box.files.state)}, outbox: ${JSON.stringify(box.files.outbox)},
  env: { ALERTMANAGER_WEBHOOK_TOKEN: "t" }, now: () => new Date(), logger: () => {},
  execImpl: async () => { console.log("reading"); await new Promise((resolve) => setTimeout(resolve, 300)); return { stdout: JSON.stringify({ items: [] }) }; } });
console.log(JSON.stringify(answer));
`);
  await until(() => hook.text.includes("reading"), () => hook.text);
  ts = await box.post(run, await lineAt(SHORT));
  assert.equal(await hook.done, 0, hook.text);
  assert.match(run.out, new RegExp(`duplicate slack C0EXAMPLE1 ${ts}`));
  assert.deepEqual((await box.stored()).map((row) => row.occurrenceId), [`amfingerprint01:${OTHER_NINE}`]);
  assert.equal(box.reads.length, 0);
});

test("R8: two webhook starts that differ below a millisecond stay two rows, also beside a chat row", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  await box.post(run, await lineAt(SHORT));
  await webhook(box, "alertmanager", startAt("2026-12-21T08:00:00.123000001Z"));
  assert.equal((await box.stored()).length, 1);
  await webhook(box, "alertmanager", startAt("2026-12-21T08:00:00.123000002Z"));
  assert.equal((await box.stored()).length, 2);
  await webhook(box, "alertmanager", resolvedAt("2026-12-21T08:00:00.123000001Z"));
  const rows = await box.stored();
  assert.equal(rows.length, 2);
  assert.deepEqual(rows.map((row) => row.providerStatus).sort(), ["firing", "resolved"]);
});

test("R9: a next cursor is followed without has_more", CONNECTS, async (t) => {
  const box = await world(t);
  await (await box.connected()).end();
  const older = box.slack.post(await fixture("alertmanager-line"), quietly);
  box.slack.post(await fixture("unknown-format"), quietly);
  box.slack.plan["conversations.history"] = [{ body: { ok: true, messages: [box.slack.messages[1]], response_metadata: { next_cursor: "1" } } }];
  const run = await box.connected();
  await until(() => run.out.includes(`${older}:`), () => run.out);
  assert.equal(box.reads.length, 3);
  assert.equal(run.out.includes("gap"), false);
});

test("R9: limited history is a gap that is printed and stored", CONNECTS, async (t) => {
  const box = await world(t);
  await (await box.connected()).end();
  const { cursor } = await channelRow(box);
  const seen = box.slack.post(await fixture("unknown-format"), quietly);
  box.slack.plan["conversations.history"] = [{ body: { ok: true, messages: [box.slack.messages[0]], has_more: false, is_limited: true } }];
  const run = await box.connected();
  await until(() => run.out.includes(`${seen}:`), () => run.out);
  assert.match(run.out, /gap slack C0EXAMPLE1/);
  assert.deepEqual((await channelRow(box)).gaps.map((gap) => [gap.reason, gap.from, gap.to]), [["history-limited", cursor, seen]]);
});

test("R9: a full set of pages with nothing usable in it is still a gap", CONNECTS, async (t) => {
  const box = await world(t, { chat: (raw) => { raw.catchUp = { maxPages: 1 }; } });
  await (await box.connected()).end();
  box.slack.plan["conversations.history"] = [{ body: { ok: true, messages: [], has_more: true, response_metadata: { next_cursor: "200" } } }];
  const run = await box.connected();
  await until(() => run.out.includes("more messages than maxPages allows"), () => run.out);
});

test("R10: no request goes out before Slack's deadline, across wakes, channels, retries and a restart", CONNECTS, async (t) => {
  const box = await world(t, { chat: (raw) => { raw.slack.channels.push({ ...raw.slack.channels[0], id: "C0EXAMPLE2" }); } });
  const run = await box.connected();
  const history = () => box.slack.calls.filter((call) => call.method === "conversations.history").length;
  await until(() => history() === 2, "both channels");
  const limited = { status: 429, headers: { "retry-after": "170" }, body: { ok: false, error: "ratelimited" } };
  box.slack.plan["conversations.history"] = Array.from({ length: 5 }, () => limited);
  box.slack.post(await fixture("alertmanager-line"));
  const settle = () => new Promise((resolve) => setTimeout(resolve, 400));
  await until(() => history() === 3, () => run.out);
  box.slack.post(await fixture("grafana-line"));
  await settle();
  assert.equal(history(), 3);
  let now = run;
  for (let tries = 1; tries < 5; tries += 1) {
    // Just before the deadline, and through a restart: nothing. After it: one.
    box.shift += 160_000;
    if (tries === 3) {
      await now.end();
      now = await box.connected();
    }
    await settle();
    assert.equal(history(), 2 + tries, `try ${tries}`);
    box.shift += 11_000;
    await until(() => history() === 3 + tries, () => now.out);
    await settle();
    assert.equal(history(), 3 + tries, `after try ${tries}`);
  }
  box.shift += 171_000;
  await until(() => box.reads.length === 6, () => now.out);
  assert.equal(now.out.includes("gap"), false);
});

async function keepsDeadline(box, method, goesOn) {
  const count = () => box.slack.calls.filter((call) => call.method === method).length;
  const already = count();
  box.slack.plan[method] = [{ status: 429, headers: { "retry-after": "90" } }];
  const run = box.start();
  await until(() => count() === already + 1, () => run.out);
  await new Promise((resolve) => setTimeout(resolve, 200));
  await run.end();
  const again = box.start();
  await new Promise((resolve) => setTimeout(resolve, 200));
  assert.equal(count(), already + 1, method);
  box.shift += 91_000;
  await until(() => again.out.includes(goesOn), () => again.out);
  await again.end();
}

test("R10: the deadline of auth.test is kept too", async (t) => keepsDeadline(await world(t), "auth.test", STARTED));

test("R10: the deadline of auth.test and apps.connections.open is kept too", CONNECTS, async (t) => {
  const box = await world(t);
  for (const method of ["auth.test", "apps.connections.open"]) await keepsDeadline(box, method, "Connected to Slack.");
});

test("R11: hundreds of alerts at a source that is down are settled after an hour, and nothing repeats", { ...CONNECTS, timeout: 60_000 }, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  box.providers.fail["/am/"] = { status: 503 };
  const line = await fixture("alertmanager-line");
  for (let post = 0; post < 11; post += 1) {
    const text = Array.from({ length: 50 }, (_, i) => `kafka-sre-alert firing fp${String(post).padStart(4, "0")}x${String(i).padStart(4, "0")} ${NINE}`).join("\n");
    box.slack.post({ ...line, attachments: [{ ...line.attachments[0], text }] }, quietly);
  }
  const last = await box.post(run, "grafana-line");
  assert.equal(box.reads.length, 3);
  await until(async () => (await channelRow(box)).cursor === last, "the cursor");
  assert.equal(Object.keys((await channelRow(box)).pending).length, 550);
  assert.equal(box.providers.calls.filter((call) => call.url.startsWith("/am/")).length < 5, true);
  box.shift = 3_601_000;
  await until(async () => Object.keys((await channelRow(box)).pending).length === 0, "settled");
  await until(async () => (await box.rows()).every((row) => row.pending === false), "review");
  // Once when it was seen, once when it was given up.
  assert.equal(run.out.split("unverified").length - 1, 1_100);
  assert.equal(box.reads.length, 3);
});

test("R11: an alert whose message is gone from the history is still retried and settled", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  box.providers.fail["/am/"] = { status: 503 };
  await box.post(run, "alertmanager-line");
  box.slack.messages.length = 0;
  await box.post(run, "unknown-format");
  assert.deepEqual((await box.rows()).map((row) => row.pending), [true, false]);
  await run.end();
  const again = await box.connected();
  box.shift = 61 * 60_000;
  await until(async () => (await box.rows()).every((row) => !row.pending), () => again.out);
  await nothingWaits(box);
  assert.equal(box.reads.length, 0);
});

test("A1: 401 and 403 settle at once for every provider, with one request", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  for (const status of [401, 403]) {
    box.providers.always = { status };
    for (const name of ["alertmanager-line", "grafana-line", "pagerduty-triggered"]) {
      const calls = box.providers.calls.length;
      const ts = await box.post(run, name);
      await until(async () => (await channelRow(box)).cursor === ts, () => run.out);
      const row = (await box.rows()).find((item) => item.messageId === ts);
      assert.deepEqual([row.reason, row.pending], ["source-refused", false], `${status} ${name}`);
      box.shift += 61_000;
      await box.post(run, "unknown-format");
      assert.equal(box.providers.calls.length, calls + 1, `${status} ${name}`);
    }
  }
  await nothingWaits(box);
  assert.equal(box.reads.length, 0);
});

test("A3: a restart while one source is down does not relabel an alert that was triaged", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  box.providers.fail["/am/"] = { status: 503 };
  await box.post(run, "alertmanager-line");
  await box.post(run, "grafana-line");
  assert.equal(box.reads.length, 3);
  await run.end();
  box.providers.grafana = [];
  // As after a crash, and as after an old cursor: the message is read again.
  const cursors = await box.json("cursors");
  const [row] = Object.values(cursors.channels);
  row.cursor = `${Number(row.cursor.split(".")[0]) - 60}.000000`;
  row.handled = [];
  await writeFile(box.files.cursors, JSON.stringify(cursors));
  const again = await box.connected();
  await box.post(again, "unknown-format");
  assert.deepEqual((await box.rows()).map((item) => item.reason), ["source-unavailable", "missing-alert-line"]);
  assert.equal(box.reads.length, 3);
  // The one that waited is triaged when its source is back, once.
  delete box.providers.fail["/am/"];
  box.shift = 61_000;
  await until(() => again.out.includes("investigated"), () => again.out);
  assert.equal(box.reads.length, 6);
});

test("A3: a held alert crossing the age limit makes no gap and does not stay pending", CONNECTS, async (t) => {
  const box = await world(t);
  await (await box.connected()).end();
  box.slack.post(await fixture("alertmanager-line"), quietly);
  box.providers.fail["/am/"] = { status: 503 };
  box.shift = 71.5 * HOUR;
  const run = await box.connected();
  await until(async () => (await box.rows()).length === 1, () => run.out);
  box.shift = 72.1 * HOUR;
  await until(() => run.out.includes("Woke after a pause"), () => run.out);
  // Posted now, by the shifted clock.
  await box.post(run, { ...await fixture("unknown-format"), ts: `${Math.floor(box.now().getTime() / 1000)}.000100` });
  assert.deepEqual((await channelRow(box)).gaps, []);
  box.shift = 72.6 * HOUR;
  await until(async () => (await box.rows()).every((row) => !row.pending), () => run.out);
  assert.equal(run.out.includes("gap"), false, run.out);
});

test("A3: a full page set while a source is down makes no false gap and settles the alert", CONNECTS, async (t) => {
  const box = await world(t, { chat: (raw) => { raw.catchUp = { maxPages: 2 }; } });
  const run = await box.connected();
  box.slack.pageSize = 1;
  box.providers.fail["/am/"] = { status: 503 };
  await box.post(run, "alertmanager-line");
  await box.post(run, "unknown-format");
  await box.post(run, "unknown-format");
  await box.post(run, "unknown-format");
  assert.deepEqual((await channelRow(box)).gaps, []);
  // Now a real one, over a restart, with the alert still waiting.
  await run.end();
  const lost = box.slack.post(await fixture("unknown-format"), quietly);
  for (let i = 0; i < 2; i += 1) box.slack.post(await fixture("unknown-format"), quietly);
  box.shift = 0.5 * HOUR;
  const again = await box.connected();
  await until(() => again.out.includes("more messages than maxPages allows"), () => again.out);
  assert.equal(again.out.includes(`${lost}:`), false);
  assert.equal(Object.keys((await channelRow(box)).pending).length, 1);
  box.shift = 2 * HOUR;
  await until(async () => (await box.rows()).every((row) => !row.pending), () => again.out);
  await nothingWaits(box);
  assert.equal((await channelRow(box)).gaps.length, 1);
});

test("a waiting alert whose channel or publisher left the config is settled, not retried", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  box.providers.fail["/am/"] = { status: 503 };
  await box.post(run, "alertmanager-line");
  await run.end();
  delete box.providers.fail["/am/"];
  const chat = JSON.parse(await readFile(box.files.config, "utf8"));
  chat.slack.channels[0].publishers.shift();
  await writeFile(box.files.config, JSON.stringify(chat));
  const again = await box.connected();
  assert.deepEqual((await box.rows()).map((row) => row.pending), [false]);
  await nothingWaits(box);
  await box.post(again, "unknown-format");
  assert.equal(box.reads.length, 0);
});

test("other incident links in a message do not count, and two incidents are none", () => {
  const links = "*Triggered*: <https://demo.pagerduty.com/incidents/QDEMO123|Lag> (<https://demo.pagerduty.com/incidents/1234|#1234>)";
  assert.deepEqual(parseNotification("pagerduty", [links]).refs.map((ref) => ref.lookupId), ["QDEMO123"]);
  assert.equal(parseNotification("pagerduty", [`${links} https://demo.pagerduty.com/incidents/QDEMO456`]).problem, "several-incidents");
  assert.equal(oneLine(`before https://example.com/${"a".repeat(500)}TAIL after`), "before [link removed] after");
});

test("a collection address that answers 404 has its own reason", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  for (const name of ["alertmanager-line", "grafana-line"]) {
    box.providers.always = { status: 404 };
    await box.post(run, name);
    assert.deepEqual((await box.rows()).slice(-1).map((row) => [row.reason, row.pending]), [["source-not-found", false]]);
  }
});

// ---- a webhook joins a row that chat stored ------------------------------------------------

test("a webhook start joins one chat row, which keeps its id, also over a restart", CONNECTS, async (t) => {
  for (const kind of ["firing", "resolved"]) {
    const box = await world(t);
    const run = await box.connected();
    await box.post(run, await lineAt(SHORT));
    assert.equal((await box.stored())[0].webhookOccurrenceId, "");
    await run.end();
    // webhook() has a runtime of its own, as a restarted receiver has.
    const change = kind === "firing" ? startAt(OTHER_NINE) : resolvedAt(OTHER_NINE);
    assert.equal((await webhook(box, "alertmanager", change)).action, kind === "firing" ? "duplicate" : "recorded");
    const [row, ...rest] = await box.stored();
    assert.equal(rest.length, 0);
    assert.deepEqual([row.occurrenceId, row.incidentId, row.webhookOccurrenceId, row.providerStatus], [SHORT_ID, `alertmanager:${SHORT_ID}`, `amfingerprint01:${OTHER_NINE}`, kind]);
    // What an approval or a finished step names still finds the row.
    assert.equal((await trustedOccurrence(box.files.state, `alertmanager:${SHORT_ID}`)).cluster, "demo");
    const again = await box.connected();
    await box.post(again, await lineAt(SHORT));
    assert.equal((await box.stored()).length, 1);
    assert.equal((await box.rows()).length, 0);
    assert.equal(box.reads.length, 3);
  }
});


test("a row stored by 0.4.0 is never joined and gets no new field from a webhook", async (t) => {
  const box = await world(t);
  await webhook(box, "alertmanager", startAt(NINE));
  await webhook(box, "alertmanager", startAt(OTHER_NINE));
  const rows = await box.stored();
  assert.equal(rows.length, 2);
  for (const row of rows) assert.equal("webhookOccurrenceId" in row || "chat" in row, false);
});

test("two webhook rows that appear during a chat triage leave the alert unverified and say a cluster was read", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  let sent = false;
  box.onRead = async () => {
    if (sent) return;
    sent = true;
    await webhook(box, "alertmanager", resolvedAt(OTHER_NINE));
    await webhook(box, "alertmanager", resolvedAt("2026-12-21T08:00:00.123456791Z"));
  };
  const ts = await box.post(run, "alertmanager-line");
  assert.deepEqual((await box.rows()).map((row) => row.reason), ["ambiguous-after-triage"]);
  assert.equal(run.out.split("\n").find((line) => line.includes(`${ts}:`)).includes("No cluster was read"), false);
  assert.deepEqual((await box.stored()).map((row) => row.providerStatus), ["resolved", "resolved"]);
});

test("one variable for two providers is refused, and one for two integrations of a provider is not", async () => {
  const webhooks = await loadWebhookConfig(path.join(root, "config", "webhooks.example.json"));
  const raw = JSON.parse(await readFile(path.join(root, "config", "chat-intake.example.json"), "utf8"));
  raw.sources[2].tokenEnv = raw.sources[1].tokenEnv;
  assert.throws(() => parseChatIntakeConfig(raw, webhooks), /for two providers/);
});

// A grafana row that chat stored, an approval for its one read-only step, and a way
// to run every runbook command on it.
async function approvedStep(t, box, line) {
  const verifier = await startFixture({ kind: "pass" });
  const previous = process.env.KAFKA_SRE_VERIFIER_URL;
  process.env.KAFKA_SRE_VERIFIER_URL = verifier.url;
  t.after(async () => {
    if (previous === undefined) delete process.env.KAFKA_SRE_VERIFIER_URL;
    else process.env.KAFKA_SRE_VERIFIER_URL = previous;
    await verifier.close();
  });
  const examples = path.join(root, "examples", "runbooks");
  const clusters = { environments: [{
    name: "demo", trust: "ask", kubeContext: "kind-strimzi", namespace: "kafka", kafka: "demo", bootstrapServers: ["127.0.0.1:9092"],
    ownership: { verifiedAt: new Date().toISOString().slice(0, 10), gitopsManaged: true, gitopsController: "argocd" },
  }] };
  const run = await box.connected();
  await box.post(run, line);
  await run.end();
  const [row] = await box.stored();
  const write = async (name, value) => {
    const file = path.join(box.dir, name);
    await writeFile(file, JSON.stringify(value));
    return file;
  };
  const about = (item) => ({ id: item.incidentId, status: "firing", text: "Consumer group orders-group lag is climbing", cluster: item.cluster, namespace: item.namespace, source: item.provider, integrationId: item.integrationId });
  const plan = buildPlan({ incident: about(row), runbooks: await loadRunbooks([{ dir: examples, source: "example" }]), environments: listEnvironments(clusters), now: new Date(), executionEnabled: true });
  const flags = {
    config: await write("clusters.json", clusters),
    execution: await write("execution.json", { approvalTtlSeconds: 900, environments: { demo: { enabled: true } } }),
    approval: await write("approval.json", buildApproval(plan, { now: new Date(), decision: "confirm", ttlMs: 300_000 })),
    webhooks: box.files.state,
    dir: path.join(box.dir, "none"),
    examples,
  };
  const live = { state: path.join(box.dir, "executor.json"), lock: path.join(box.dir, "loop.lock"), outbox: path.join(box.dir, "live") };
  const step = { calls: [], loads: 0, onLoad: async () => {} };
  // The approvals that a run has used up.
  step.spent = async () => {
    const { incidents } = JSON.parse(await readFile(live.state, "utf8").catch(() => '{"incidents":{}}'));
    return Object.values(incidents).flatMap((item) => Object.keys(item.approvals ?? {}));
  };
  step.run = async (mode, item = row) => {
    let out = "";
    step.loads = 0;
    const incident = await write("incident.json", about(item));
    await runRunbookExecutorCommand({
      positionals: [mode], flags: { ...flags, incident, webhooks: step.webhooks ?? flags.webhooks, ...(mode === "execute" ? live : {}) }, stdout: (text) => { out += text; }, stderr: () => {},
      loadClusters: async () => {
        step.loads += 1;
        await step.onLoad(step.loads);
        return clusters;
      },
      execImpl: async (command, args) => {
        step.calls.push([command, ...args]);
        step.onCall?.();
        return { stdout: "{}", stderr: "" };
      },
    });
    return out;
  };
  return step;
}

test("a finished step and an open approval stay valid when a webhook joins the chat row", { ...CONNECTS, timeout: 60_000 }, async (t) => {
  for (const order of ["approve, join, run", "approve, run, join"]) {
    const box = await world(t);
    const step = await approvedStep(t, box, await lineAt(SHORT, "grafana-line"));
    const join = () => webhook(box, "grafana", startAt(OTHER_NINE));
    if (order.endsWith("join")) assert.match(await step.run("execute"), /Executed: 1/, order);
    assert.equal((await join()).action, "duplicate");
    if (order.endsWith("run")) assert.match(await step.run("execute"), /Executed: 1/, order);
    assert.match(await step.run("execute"), /inspect-consumer-lag duplicate/, order);
    assert.equal(step.calls.length, 1, order);
    assert.equal((await box.stored()).length, 1, order);
  }
});

test("restart, full pages, the age limit and a source that is down, alone and combined", { ...CONNECTS, timeout: 60_000 }, async (t) => {
  for (let bits = 0; bits < 16; bits += 1) {
    const [restart, pages, age, down] = [1, 2, 4, 8].map((bit) => (bits & bit) !== 0);
    const label = JSON.stringify({ restart, pages, age, down });
    const box = await world(t, { chat: (raw) => { raw.catchUp = { maxPages: 2 }; } });
    let run = await box.connected();
    if (down) box.providers.fail["/am/"] = { status: 503 };
    const alert = await box.post(run, "alertmanager-line");
    await until(async () => (await channelRow(box)).cursor === alert, label);
    if (restart) await run.end();
    else box.slack.drop();
    if (pages) box.slack.pageSize = 1;
    const away = [];
    // Posted while nobody reads. Without a restart a wake finds them, so the clock
    // moves in the same step.
    const message = await fixture("unknown-format");
    box.shift = (age ? 73 : 0.1) * HOUR;
    for (let i = 0; i < 3; i += 1) away.push(box.slack.post(message, quietly));
    if (restart) run = await box.connected();
    const readSince = (at) => until(async () => Date.parse((await channelRow(box)).readAt) >= at, () => `${label}\n${run.out}`);
    await readSince(Date.now() + box.shift - 1_000);
    box.shift += 1.2 * HOUR;
    await readSince(Date.now() + box.shift - 1_000);
    await until(async () => (await box.rows()).every((row) => !row.pending), () => `${label}\n${run.out}`);
    await nothingWaits(box);
    const row = await channelRow(box);
    assert.deepEqual(row.gaps.map((gap) => gap.reason), age ? ["older-than-limit"] : pages ? ["page-limit"] : [], label);
    // What a gap covers was not read, and everything else was.
    const rows = await box.rows();
    const read = away.filter((id) => rows.some((item) => item.messageId === id));
    assert.deepEqual(read, age ? [] : pages ? away.slice(1) : away, label);
    assert.deepEqual(rows.filter((item) => item.messageId === alert).map((item) => item.reason), down ? ["source-unavailable"] : [], label);
    assert.equal(box.reads.length, down ? 0 : 3, label);
    await run.end();
  }
});

test("a message announced during a long triage is read afterwards, not called missing", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  let sent = false;
  box.onRead = async () => {
    if (sent) return;
    sent = true;
    const acks = box.slack.acks.length;
    box.slack.post(await fixture("grafana-line"));
    await until(() => box.slack.acks.length > acks, "acknowledgement");
    // The triage goes on for longer than an announced message may be missing.
    box.shift += 20_000;
    await new Promise((resolve) => setTimeout(resolve, 60));
    box.shift += 20_000;
    await new Promise((resolve) => setTimeout(resolve, 60));
    box.shift += 25_000;
  };
  await box.post(run, "alertmanager-line");
  await until(() => run.out.includes("grafana-orders") || run.out.includes("gap"), () => run.out);
  assert.equal(run.out.includes("gap"), false, run.out);
  assert.equal(box.reads.length, 6);
});

test("a long outage is one gap, however often the history fails afterwards", CONNECTS, async (t) => {
  const box = await world(t);
  await (await box.connected()).end();
  const { cursor } = await channelRow(box);
  box.shift = 100 * HOUR;
  box.slack.plan["conversations.history"] = Array.from({ length: 6 }, () => ({ status: 500 }));
  const run = await box.connected();
  for (let tries = 1; tries <= 6; tries += 1) {
    await until(() => run.out.split("did not move").length > tries, () => run.out);
    box.shift += 61_000;
  }
  await until(async () => Date.parse((await channelRow(box)).readAt) > Date.now() + 99 * HOUR, () => run.out);
  const { gaps } = await channelRow(box);
  assert.equal(gaps.length, 1, JSON.stringify(gaps));
  assert.equal(gaps[0].from >= cursor && Number(gaps[0].from) < Number(cursor) + 60, true);
  assert.equal(run.out.split("\ngap ").length + (run.out.startsWith("gap ") ? 1 : 0), 2);
});

test("a waiting alert is settled at its deadline while Slack does not answer at the start", CONNECTS, async (t) => {
  for (const answer of [{ status: 503 }, { status: 429, headers: { "retry-after": "7200" } }]) {
    const box = await world(t);
    const run = await box.connected();
    box.providers.fail["/am/"] = { status: 503 };
    await box.post(run, "alertmanager-line");
    await until(async () => Object.keys((await channelRow(box)).pending).length === 1, () => run.out);
    await run.end();
    const calls = box.providers.calls.length;
    box.shift = 61 * 60_000;
    box.slack.plan["auth.test"] = Array.from({ length: 500 }, () => answer);
    const again = box.start();
    await until(async () => (await box.rows()).every((row) => !row.pending), () => again.out);
    await until(async () => Object.keys((await channelRow(box)).pending).length === 0, () => again.out);
    assert.equal(box.providers.calls.length, calls + 1);
    await again.end();
  }
});

test("a webhook that loses the open place in a chat row to another one is triaged itself", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  await box.post(run, await lineAt(SHORT));
  await run.end();
  // Hold the store lock, so the firing webhook has looked and cannot write yet.
  const lock = await acquireFileLock(`${box.files.state}.lock`);
  const firing = webhook(box, "alertmanager", startAt(OTHER_NINE));
  await new Promise((resolve) => setTimeout(resolve, 300));
  const state = await box.json("state");
  Object.values(state.occurrences)[0].webhookOccurrenceId = "amfingerprint01:2026-12-21T08:00:00.123456791Z";
  await writeFile(box.files.state, JSON.stringify(state));
  await lock.release();
  assert.equal((await firing).action, "investigated");
  const rows = await box.stored();
  assert.equal(rows.length, 2);
  assert.notEqual(rows[0].reportFile, rows[1].reportFile);
  assert.equal(box.reads.length, 6);
});

// ---- second review of pull request 115 ------------------------------------------------

const THIRD_NINE = "2026-12-21T08:00:00.123456791Z";

// Every row that names a report names one of its own, and the file is there.
async function assertOwnReports(box, count) {
  const files = (await box.stored()).map((row) => row.reportFile).filter(Boolean);
  assert.equal(files.length, count, JSON.stringify(files));
  assert.equal(new Set(files).size, count, JSON.stringify(files));
  for (const file of files) assert.match(await readFile(file, "utf8"), /webhook-report-complete/);
}

test("round 2, B2: a row never takes the report of another row, also after a restart", CONNECTS, async (t) => {
  // A message with only the millisecond joins the row that appeared, and one with
  // digits of its own belongs to no row. Either way nobody else finds its report.
  for (const [said, joins] of [[SHORT, true], [NINE, false]]) {
    for (const restart of [false, true]) {
      const label = `${said} ${restart}`;
      const box = await world(t);
      let run = await box.connected();
      let sent = false;
      box.onRead = async () => {
        if (sent) return;
        sent = true;
        await webhook(box, "alertmanager", resolvedAt(OTHER_NINE));
      };
      const first = await box.post(run, await lineAt(said));
      await assertOwnReports(box, joins ? 1 : 0);
      const printed = run.out.split("\n").find((line) => line.includes(`${first}:`));
      const { reportFile } = (await box.stored())[0];
      if (joins) assert.equal(printed.endsWith(`report ${reportFile}`), true, printed);
      if (restart) {
        await run.end();
        run = await box.connected();
      }
      assert.equal((await webhook(box, "alertmanager", startAt(said))).action, "investigated", label);
      assert.equal(box.reads.length, 6, label);
      await assertOwnReports(box, joins ? 2 : 1);
      assert.deepEqual((await box.stored()).map((row) => row.providerStatus), ["resolved", "firing"], label);
      // A replay of either start finds its own row.
      assert.equal((await webhook(box, "alertmanager", startAt(said))).action, "duplicate", label);
      assert.equal((await webhook(box, "alertmanager", startAt(OTHER_NINE))).action, "late", label);
      assert.equal(box.reads.length, 6, label);
      await assertOwnReports(box, joins ? 2 : 1);
      // The report of the triage that belongs to no row is still in the outbox.
      assert.equal((await box.reports()).length, 2, label);
    }
  }
});

test("round 2, B2: a resolution that saw a report before it moved does not point at it", CONNECTS, async (t) => {
  for (const said of [SHORT, NINE]) {
    const box = await world(t);
    const run = await box.connected();
    let lock;
    box.onRead = async () => {
      if (lock) return;
      await webhook(box, "alertmanager", resolvedAt(OTHER_NINE));
      lock = await acquireFileLock(`${box.files.state}.lock`);
    };
    const ts = box.slack.post(await lineAt(said));
    // The chat report is on disk, and its row cannot be written yet.
    await until(async () => (await box.reports()).length === 1, () => run.out);
    const resolution = webhook(box, "alertmanager", resolvedAt(said));
    await new Promise((resolve) => setTimeout(resolve, 100));
    await lock.release();
    await resolution;
    await until(() => run.out.includes(`${ts}:`), () => run.out);
    // Which of the two writes first is open. Every named report exists and is one row's.
    await assertOwnReports(box, (await box.stored()).filter((row) => row.reportFile).length);
  }
});

test("round 2: a stored report path counts only when it is a non-empty string", CONNECTS, async (t) => {
  for (const reportFile of [7, {}, null, "", ["x"]]) {
    const box = await world(t);
    const run = await box.connected();
    await box.post(run, "alertmanager-line");
    await run.end();
    const state = await box.json("state");
    const [row] = Object.values(state.occurrences);
    await unlink(row.reportFile);
    row.reportFile = reportFile;
    await writeFile(box.files.state, JSON.stringify(state));
    assert.equal((await webhook(box, "alertmanager", startAt(NINE))).action, "investigated");
    assert.equal(box.reads.length, 6);
    await assertOwnReports(box, 1);
  }
});

test("round 2, B3: no part of a sensitive flag value is stored, kept while waiting or printed by review", { ...CONNECTS, timeout: 60_000 }, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  box.providers.fail["/am/"] = { status: 503 };
  const line = await fixture("alertmanager-line");
  // The marker holds no credential word.
  const mark = "BOUNDARYEND";
  const links = "https://a.example.com/x ";
  const texts = [
    `--client-key "test ${mark} token file"`,
    `--kubeconfig "foo ${mark} -----BEGIN PRIVATE KEY-----"`,
    `--client-key "foo ${mark} ${links.repeat(1_000)}"`,
    `--client-certificate "foo ${mark} ${"x".repeat(30_000)}"`,
    `${links.repeat(830)}--client-key "foo ${mark} more"`,
    `--client-key 'foo ${mark} password file'`,
    `--client-key "never closed ${mark}`,
    `--kubeconfig "foo\n${mark}"`,
    `--client-key \u201cfoo ${mark} token\u201d`,
    `--client-key=foo\\ ${mark}`,
    `--client\u200b-key "foo ${mark} file"`,
    `--kube\u00adconfig "foo ${mark} file"`,
    `\u2014client-key "foo ${mark} file"`,
    `kubeconfig: "foo ${mark} file"`,
    `pass\u200bword "foo ${mark} file"`,
  ];
  for (const [index, text] of texts.entries()) {
    const ts = await box.post(run, { ...line, text: `Lag ${index} ${text}` });
    await until(async () => (await channelRow(box)).cursor === ts, () => run.out);
  }
  assert.equal(Object.keys((await channelRow(box)).pending).length, texts.length);
  let printed = "";
  const { state, cursors, review } = box.files;
  assert.equal(await runChatIntakeCommand({ positionals: ["review"], flags: { state, cursors, review }, stdout: (out) => { printed += out; return true; }, env: {} }), 0);
  assert.equal(printed.split("  text: ").length - 1, texts.length);
  const places = { cursors: await readFile(cursors, "utf8"), review: await readFile(review, "utf8"), printed, listener: run.out };
  for (const [place, kept] of Object.entries(places)) {
    for (const index of texts.keys()) assert.equal(new RegExp(`Lag ${index} [^\\n]{0,400}${mark}`).test(kept), false, `${place}: ${texts[index].slice(0, 60)}`);
    assert.equal(kept.includes(mark), false, place);
  }
  assert.equal(printed.split(`  text: ${WITHHELD}\n`).length - 1, texts.length);
});

async function changeConfig(box, change) {
  const chat = JSON.parse(await readFile(box.files.config, "utf8"));
  change(chat);
  await writeFile(box.files.config, JSON.stringify(chat));
}

test("round 2, B4: a waiting alert of a replaced publisher is settled with no request and no read", CONNECTS, async (t) => {
  const provider = async (box) => {
    const webhooks = JSON.parse(await readFile(box.files.webhooks, "utf8"));
    const integration = webhooks.integrations.find((item) => item.id === "alertmanager-orders");
    integration.provider = "grafana";
    await writeFile(box.files.webhooks, JSON.stringify(webhooks));
    await changeConfig(box, (raw) => { raw.sources[0].tokenEnv = "GRAFANA_READ_TOKEN"; });
  };
  const changes = {
    "another bot": (box) => changeConfig(box, (raw) => { raw.slack.channels[0].publishers[0].botId = "B0NEWBOT"; }),
    "another app as well": (box) => changeConfig(box, (raw) => { raw.slack.channels[0].publishers[0].appId = "A0NEWAPP"; }),
    "the bot posts for another integration": (box) => changeConfig(box, (raw) => {
      raw.slack.channels[0].publishers[0].botId = "B0GRAFANA1";
      raw.slack.channels[0].publishers[1].botId = "B0ALERTMGR";
    }),
    "another provider": provider,
  };
  for (const [name, change] of Object.entries(changes)) {
    const box = await world(t);
    const run = await box.connected();
    box.providers.fail["/am/"] = { status: 503 };
    const ts = await box.post(run, "alertmanager-line");
    await until(async () => (await channelRow(box)).cursor === ts, () => run.out);
    await run.end();
    delete box.providers.fail["/am/"];
    const calls = box.providers.calls.length;
    await change(box);
    box.shift = 65_000;
    const again = await box.connected();
    await box.post(again, "unknown-format");
    assert.equal(box.reads.length, 0, name);
    assert.equal(box.providers.calls.length, calls, name);
    const row = (await box.rows()).find((item) => item.messageId === ts);
    assert.deepEqual([row.status, row.reason, row.pending], ["unverified", "publisher-changed", false], name);
    assert.equal((await box.stored()).length, 0, name);
    await nothingWaits(box);
  }
});

test("round 2, B4: when one of two publishers of an integration leaves, only its alert is settled", CONNECTS, async (t) => {
  const box = await world(t, { chat: (raw) => { raw.slack.channels[0].publishers.push({ integration: "alertmanager-orders", botId: "B0SECOND" }); } });
  const run = await box.connected();
  box.providers.fail["/am/"] = { status: 503 };
  const line = await fixture("alertmanager-line");
  const gone = await box.post(run, line);
  const kept = await box.post(run, { ...line, bot_id: "B0SECOND" });
  await until(async () => (await channelRow(box)).cursor === kept, () => run.out);
  await run.end();
  delete box.providers.fail["/am/"];
  const calls = box.providers.calls.length;
  await changeConfig(box, (raw) => { raw.slack.channels[0].publishers.shift(); });
  box.shift = 65_000;
  const again = await box.connected();
  await until(() => again.out.includes("investigated"), () => again.out);
  assert.match(again.out, new RegExp(`investigated slack C0EXAMPLE1 ${kept}:`));
  assert.equal(box.providers.calls.length, calls + 1);
  assert.equal(box.reads.length, 3);
  await nothingWaits(box);
  assert.deepEqual((await box.rows()).map((row) => [row.messageId, row.reason, row.pending]), [[gone, "publisher-changed", false]]);
});

test("round 2, B5: an absent alert with several stored matches is unverified, not a duplicate", CONNECTS, async (t) => {
  const box = await world(t);
  await webhook(box, "alertmanager", startAt(OTHER_NINE));
  await webhook(box, "alertmanager", startAt(THIRD_NINE));
  assert.equal(box.reads.length, 6);
  box.providers.alertmanager = [];
  const run = await box.connected();
  const ts = await box.post(run, "alertmanager-line");
  assert.equal(run.out.includes("duplicate"), false, run.out);
  assert.deepEqual((await box.rows()).map((row) => [row.messageId, row.reason, row.pending]), [[ts, "ambiguous-occurrence", false]]);
  // The same start on two targets cannot be told apart either.
  const state = await box.json("state");
  const [key, row] = Object.entries(state.occurrences)[0];
  state.occurrences = { [key]: row, [`${key}-other`]: { ...row, namespace: "other" } };
  await writeFile(box.files.state, JSON.stringify(state));
  await box.post(run, "alertmanager-line");
  assert.deepEqual((await box.rows()).map((item) => item.reason), ["ambiguous-occurrence", "ambiguous-occurrence"]);
  // One match with the digits of the message is still the stored alert.
  state.occurrences = { [key]: { ...row, occurrenceId: AM_ID, incidentId: `alertmanager:${AM_ID}` } };
  await writeFile(box.files.state, JSON.stringify(state));
  await box.post(run, "alertmanager-line");
  assert.match(run.out, /duplicate slack/);
  assert.equal((await box.rows()).length, 2);
  assert.equal(box.reads.length, 6);
});

test("round 2, B5: a message that was already handled is still recognized among several matches", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  const ts = await box.post(run, "alertmanager-line");
  await webhook(box, "alertmanager", startAt(OTHER_NINE));
  assert.equal((await box.stored()).length, 2);
  await until(async () => (await channelRow(box)).cursor === ts, () => run.out);
  await run.end();
  box.providers.alertmanager = [];
  const calls = box.providers.calls.length;
  // As after a crash before the cursor moved.
  const cursors = await box.json("cursors");
  const [row] = Object.values(cursors.channels);
  row.cursor = `${Number(row.cursor.split(".")[0]) - 60}.000000`;
  row.handled = [];
  await writeFile(box.files.cursors, JSON.stringify(cursors));
  const again = await box.connected();
  await until(() => again.out.includes(`${ts}:`), () => again.out);
  assert.match(again.out, /duplicate slack .* was already recorded from this message/);
  assert.equal((await box.rows()).length, 0);
  assert.equal(box.providers.calls.length, calls);
  assert.equal(box.reads.length, 6);
});

test("round 2: an alert over the limit of waiting alerts has its own reason and does not wait", { ...CONNECTS, timeout: 60_000 }, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  box.providers.fail["/am/"] = { status: 503 };
  const first = await box.post(run, "alertmanager-line");
  await until(async () => (await channelRow(box)).cursor === first, () => run.out);
  await run.end();
  const cursors = await box.json("cursors");
  const [row] = Object.values(cursors.channels);
  const [entry] = Object.values(row.pending);
  const at = secondsAgo(1000);
  row.pending = Object.fromEntries(Array.from({ length: 4_999 }, (_, index) => [`${at}.${String(index).padStart(6, "0")}#0`, { ...entry, messageId: `${at}.${String(index).padStart(6, "0")}` }]));
  await writeFile(box.files.cursors, JSON.stringify(cursors));
  const again = await box.connected();
  const line = await fixture("alertmanager-line");
  const text = ["fpwaiting0001", "fpwaiting0002"].map((id) => `kafka-sre-alert firing ${id} ${NINE}`).join("\n");
  const ts = await box.post(again, { ...line, attachments: [{ ...line.attachments[0], text }] });
  await until(async () => (await channelRow(box)).cursor === ts, () => again.out);
  assert.equal(Object.keys((await channelRow(box)).pending).length, 5_000);
  assert.deepEqual((await box.rows()).filter((item) => item.messageId === ts).map((item) => [item.alert, item.reason, item.pending]), [
    ["fpwaiting0001", "source-unavailable", true],
    ["fpwaiting0002", "too-many-waiting", false],
  ]);
});

test("round 2: a history message whose own team_id is another workspace is refused", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  const ts = await box.post(run, "foreign-team");
  assert.deepEqual((await box.rows()).map((row) => [row.messageId, row.reason]), [[ts, "wrong-workspace"]]);
  assert.equal(box.providers.calls.length, 0);
  assert.equal(box.reads.length, 0);
  // The pinned workspace in the same field is fine.
  await box.post(run, { ...await fixture("foreign-team"), team_id: WORKSPACE });
  assert.equal(box.reads.length, 3);
});

// ---- two starts in one millisecond ------------------------------------------------

const incidentOf = (row) => row.incidentId;
const byStart = async (box, start) => (await box.stored()).filter((row) => (row.webhookOccurrenceId || row.occurrenceId).endsWith(start));

// Two rows of one millisecond that conflict: no incident id authorizes anything,
// and each row has an id and a report of its own.
async function assertConflict(box, count = 2) {
  const rows = await box.stored();
  assert.equal(rows.length, count);
  assert.equal(rows.every((row) => row.conflicting === true), true, JSON.stringify(rows));
  assert.equal(new Set(rows.map(incidentOf)).size, count);
  for (const row of rows) {
    assert.equal(await trustedOccurrence(box.files.state, row.incidentId), null);
    assert.equal(await trustedOccurrence(box.files.state, row.incidentId, row), null);
  }
  const reports = rows.map((row) => row.reportFile).filter(Boolean);
  assert.equal(new Set(reports).size, reports.length);
  return rows;
}

test("conflict 1: chat A, restart, webhook resolved B, webhook firing A", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  await box.post(run, "alertmanager-line");
  await run.end();
  assert.equal((await webhook(box, "alertmanager", resolvedAt(OTHER_NINE))).action, "recorded");
  await assertConflict(box);
  assert.equal((await webhook(box, "alertmanager", startAt(NINE))).action, "duplicate");
  await assertConflict(box);
  assert.deepEqual((await byStart(box, NINE)).map((row) => [row.occurrenceId, row.providerStatus]), [[AM_ID, "firing"]]);
  assert.deepEqual((await byStart(box, OTHER_NINE)).map((row) => row.providerStatus), ["resolved"]);
});

test("conflict 2: chat A, webhook firing A, webhook resolved B", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  await box.post(run, "alertmanager-line");
  assert.equal((await webhook(box, "alertmanager", startAt(NINE))).action, "duplicate");
  assert.notEqual(await trustedOccurrence(box.files.state, `alertmanager:${AM_ID}`), null);
  await webhook(box, "alertmanager", resolvedAt(OTHER_NINE));
  await assertConflict(box);
  assert.deepEqual((await byStart(box, NINE)).map((row) => row.providerStatus), ["firing"]);
  assert.deepEqual((await byStart(box, OTHER_NINE)).map((row) => row.providerStatus), ["resolved"]);
});

test("conflict 3: chat A, webhook firing B, webhook resolved A, replay of B", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  await box.post(run, "alertmanager-line");
  assert.equal((await webhook(box, "alertmanager", startAt(OTHER_NINE))).action, "investigated");
  assert.equal(box.reads.length, 6);
  assert.equal((await webhook(box, "alertmanager", resolvedAt(NINE))).action, "recorded");
  assert.equal((await webhook(box, "alertmanager", startAt(OTHER_NINE))).action, "duplicate");
  assert.equal(box.reads.length, 6);
  await assertConflict(box);
  assert.deepEqual((await byStart(box, NINE)).map((row) => row.providerStatus), ["resolved"]);
  assert.deepEqual((await byStart(box, OTHER_NINE)).map((row) => row.providerStatus), ["firing"]);
});

test("conflict 4: a second start with the digits of a chat row that is claimed gets its own ids and report", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  await box.post(run, await lineAt(SHORT));
  assert.equal((await webhook(box, "alertmanager", resolvedAt(OTHER_NINE))).action, "recorded");
  assert.equal((await box.stored()).length, 1);
  assert.equal((await webhook(box, "alertmanager", startAt(SHORT))).action, "investigated");
  assert.equal(box.reads.length, 6);
  const check = async () => {
    const rows = await assertConflict(box);
    assert.deepEqual(rows.map((row) => [row.webhookOccurrenceId, row.providerStatus]), [[`amfingerprint01:${OTHER_NINE}`, "resolved"], [SHORT_ID, "firing"]]);
    assert.equal(rows[0].incidentId, `alertmanager:${SHORT_ID}`);
    assert.notEqual(rows[1].incidentId, rows[0].incidentId);
    await assertOwnReports(box, 2);
  };
  await check();
  await run.end();
  const again = await box.connected();
  // webhook() has a runtime of its own, as a restarted receiver has.
  assert.equal((await webhook(box, "alertmanager", startAt(OTHER_NINE))).action, "late");
  assert.equal((await webhook(box, "alertmanager", startAt(SHORT))).action, "duplicate");
  await box.post(again, "unknown-format");
  await check();
  // A resolution of the second start stays on its own row as well.
  await webhook(box, "alertmanager", resolvedAt(SHORT));
  assert.deepEqual((await assertConflict(box)).map((row) => row.providerStatus), ["resolved", "resolved"]);
  assert.equal(box.reads.length, 6);
  // Lookup says so.
  let out = "";
  await runWebhookCommand({ positionals: ["lookup"], flags: { source: "alertmanager", id: "amfingerprint01", state: box.files.state }, stdout: (text) => { out += text; }, env: {} });
  assert.equal(out.split("conflicting: yes").length - 1, 2, out);
});

test("conflict 5: an approval for the chat row is refused once a second start arrives, for both rows", { ...CONNECTS, timeout: 60_000 }, async (t) => {
  const box = await world(t);
  const step = await approvedStep(t, box, await fixture("grafana-line"));
  for (const mode of ["preview", "replay"]) assert.match(await step.run(mode), /inspect-consumer-lag/);
  await webhook(box, "grafana", startAt(OTHER_NINE));
  const rows = await assertConflict(box);
  for (const row of rows) for (const mode of ["preview", "replay", "execute"]) await assert.rejects(step.run(mode, row), /conflicting and was refused.*by hand/, mode);
  // A target that is written another way, or a wrong integration, hides nothing.
  for (const change of [{ cluster: "demo " }, { namespace: " kafka" }, { integrationId: "other" }]) {
    for (const mode of ["preview", "replay", "execute"]) await assert.rejects(step.run(mode, { ...rows[0], ...change }), /conflicting and was refused/, mode);
  }
  assert.equal(step.calls.length, 0);
});

test("conflict 5: a second start that arrives after the approval was accepted stops the step before it runs", { ...CONNECTS, timeout: 60_000 }, async (t) => {
  // The config is read at the start, then under the state lock. The third read is
  // under the store lock as well, where no webhook can write.
  const box = await world(t);
  const step = await approvedStep(t, box, await fixture("grafana-line"));
  step.onLoad = async (count) => {
    if (count === 2) await webhook(box, "grafana", startAt(OTHER_NINE));
  };
  const out = await step.run("execute");
  assert.equal(step.loads, 2);
  assert.match(out, /inspect-consumer-lag conflicting-occurrence\n.*by hand/);
  assert.match(out, /Executed: 0/);
  assert.equal(step.calls.length, 0);
  await assertConflict(box);
});

test("conflict 5: the chat row stops authorizing before the triage of the second start reads the cluster", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  await box.post(run, "alertmanager-line");
  assert.notEqual(await trustedOccurrence(box.files.state, `alertmanager:${AM_ID}`), null);
  const seen = [];
  const push = box.reads.push.bind(box.reads);
  box.reads.push = (...reads) => {
    seen.push(readFileSync(box.files.state, "utf8").includes('"conflicting":true'));
    return push(...reads);
  };
  assert.equal((await webhook(box, "alertmanager", startAt(OTHER_NINE))).action, "investigated");
  assert.deepEqual(seen, [true, true, true]);
  await assertConflict(box);
});

test("conflict 6: a later chat message in a conflicting millisecond is unverified and reads nothing", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  await box.post(run, "alertmanager-line");
  await webhook(box, "alertmanager", resolvedAt(OTHER_NINE));
  assert.equal(box.reads.length, 3);
  const before = await readFile(box.files.state, "utf8");
  const active = box.providers.alertmanager;
  for (const listed of [active, []]) {
    box.providers.alertmanager = listed;
    for (const start of [NINE, OTHER_NINE, SHORT]) {
      const ts = await box.post(run, await lineAt(start));
      const row = (await box.rows()).find((item) => item.messageId === ts);
      assert.deepEqual([row?.reason, row?.pending], ["ambiguous-occurrence", false], `${start} ${listed.length}`);
    }
  }
  assert.equal(box.reads.length, 3);
  assert.equal(await readFile(box.files.state, "utf8"), before);
});

test("conflict 7: rows of 0.4.0 and webhook-only starts do not conflict and still authorize", async (t) => {
  const box = await world(t);
  await webhook(box, "alertmanager", startAt(NINE));
  const [old] = await box.stored();
  await webhook(box, "alertmanager", startAt(OTHER_NINE));
  await webhook(box, "alertmanager", resolvedAt(SHORT));
  const rows = await box.stored();
  assert.equal(rows.length, 3);
  assert.deepEqual(rows[0], old);
  for (const row of rows) {
    for (const field of ["conflicting", "webhookOccurrenceId", "chat"]) assert.equal(field in row, false, field);
    assert.equal(row.incidentId, `alertmanager:${row.occurrenceId}`);
    assert.equal((await trustedOccurrence(box.files.state, row.incidentId)).occurrenceId, row.occurrenceId);
  }
});

test("chat second 1: a chat message with other digits than the stored webhook row is ambiguous and changes nothing", CONNECTS, async (t) => {
  for (const change of [resolvedAt(OTHER_NINE), startAt(OTHER_NINE)]) {
    const box = await world(t);
    await webhook(box, "alertmanager", change);
    const reads = box.reads.length;
    const before = await readFile(box.files.state, "utf8");
    assert.equal(before.includes("webhookOccurrenceId"), false);
    const run = await box.connected();
    await box.post(run, "alertmanager-line");
    assert.deepEqual((await box.rows()).map((row) => row.reason), ["ambiguous-occurrence"]);
    assert.equal(/late slack|duplicate slack/.test(run.out), false, run.out);
    assert.equal(box.reads.length, reads);
    assert.equal(await readFile(box.files.state, "utf8"), before);
    assert.notEqual(await trustedOccurrence(box.files.state, `alertmanager:amfingerprint01:${OTHER_NINE}`), null);
  }
});

test("chat second 2: another start that arrives while chat triages leaves the alert unverified and its own row unchanged", CONNECTS, async (t) => {
  for (const change of [resolvedAt(OTHER_NINE), startAt(OTHER_NINE)]) {
    const box = await world(t);
    const run = await box.connected();
    let stored;
    let other;
    box.onRead = async () => {
      if (other) return;
      other = webhook(box, "alertmanager", change);
      // A resolution is stored at once. A firing start waits for the alert lock.
      await Promise.race([other, new Promise((resolve) => setTimeout(resolve, 100))]);
      stored = await readFile(box.files.state, "utf8").catch(() => "");
    };
    const ts = await box.post(run, "alertmanager-line");
    await other;
    if (stored) {
      const [row] = (await box.rows()).filter((item) => item.messageId === ts);
      assert.equal(row.reason, "ambiguous-after-triage");
      assert.equal(run.out.split("\n").find((line) => line.includes(`${ts}:`)).includes("No cluster was read"), false);
      assert.equal(await readFile(box.files.state, "utf8"), stored);
    } else {
      // Chat had the lock, so its row came first and the webhook is the second start.
      await assertConflict(box);
      await assertOwnReports(box, 2);
    }
  }
});

test("chat second 3: a second chat message with other digits leaves the first row as it is", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  await box.post(run, "alertmanager-line");
  const before = await readFile(box.files.state, "utf8");
  await box.post(run, await lineAt(OTHER_NINE));
  assert.deepEqual((await box.rows()).map((row) => row.reason), ["ambiguous-occurrence"]);
  assert.equal(await readFile(box.files.state, "utf8"), before);
  assert.equal(box.reads.length, 3);
  // The signed webhook for that start is what makes the two conflict.
  assert.equal((await webhook(box, "alertmanager", startAt(OTHER_NINE))).action, "investigated");
  await assertConflict(box);
});

test("chat second 4: a chat message joins one row by its id, by its webhook start, or with the millisecond alone", CONNECTS, async (t) => {
  // A webhook row, by its id and by the millisecond.
  for (const said of [OTHER_NINE, SHORT]) {
    const box = await world(t);
    await webhook(box, "alertmanager", startAt(OTHER_NINE));
    const run = await box.connected();
    await box.post(run, await lineAt(said));
    assert.match(run.out, /duplicate slack/);
    assert.deepEqual([(await box.rows()).length, (await box.stored()).length, box.reads.length], [0, 1, 3], said);
  }
  // A chat row that a webhook joined, by the recorded webhook start.
  const box = await world(t);
  const run = await box.connected();
  await box.post(run, await lineAt(SHORT));
  await webhook(box, "alertmanager", startAt(OTHER_NINE));
  for (const said of [OTHER_NINE, SHORT]) await box.post(run, await lineAt(said));
  assert.deepEqual([(await box.rows()).length, (await box.stored()).length, box.reads.length], [0, 1, 3]);
  // Several rows, none of them conflicting, and only the millisecond.
  const several = await world(t);
  await webhook(several, "alertmanager", startAt(NINE));
  await webhook(several, "alertmanager", startAt(OTHER_NINE));
  const last = await several.connected();
  await several.post(last, await lineAt(SHORT));
  assert.deepEqual((await several.rows()).map((row) => row.reason), ["ambiguous-occurrence"]);
  assert.equal(several.reads.length, 6);
});

test("chat second 5: the webhook of a start that chat could not place gets its own row and triage", CONNECTS, async (t) => {
  for (const chatFirst of [false, true]) {
    const box = await world(t);
    const run = await box.connected();
    if (chatFirst) await box.post(run, await lineAt(OTHER_NINE));
    else await webhook(box, "alertmanager", startAt(OTHER_NINE));
    await box.post(run, "alertmanager-line");
    assert.deepEqual((await box.rows()).map((row) => row.reason), ["ambiguous-occurrence"]);
    assert.equal(box.reads.length, 3);
    assert.equal((await webhook(box, "alertmanager", startAt(NINE))).action, "investigated");
    assert.equal(box.reads.length, 6);
    await assertOwnReports(box, 2);
    if (chatFirst) await assertConflict(box);
    else assert.equal((await box.stored()).some((row) => row.conflicting), false);
  }
});

test("round 2: a file flag withholds a preview, and a long word costs no time", () => {
  assert.equal(previewOf("Lag on orders --client-key 'x y'"), WITHHELD);
  assert.equal(previewOf("Lag on orders"), "Lag on orders");
  // The fastest of ten, so that a busy machine says nothing about the code.
  const fastest = (value) => Math.min(...Array.from({ length: 10 }, () => {
    const from = performance.now();
    previewOf(value);
    return performance.now() - from;
  }));
  // The old expression took about 270 ms for this one.
  assert.equal(fastest(`${"a".repeat(19_999)} ${"b".repeat(100)}`) < 100, true);
  // Normalizing this took about 200 ms.
  assert.equal(fastest(`a${"\u0301".repeat(9_990)}${"\u0316".repeat(9_990)}`) < 100, true);
});

test("round 2, B3: a credential word inside a token, an address or odd spelling leaves no part of the value", () => {
  // Each one holds "pwd" or another credential word in its middle.
  const tokens = [
    `eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJ1c2VyLTQyIn0AAAABBBBpWdCCCCDDDD.SflKxwRJSMeKKF2QT4`,
    `ghp_Ab3xYz9QpWd${"a".repeat(25)}`,
    `glsa_AAAABBBBPWD${"a".repeat(20)}`,
    `sk-proj-AAAABBBBPWD${"a".repeat(20)}`,
    "jane.pwd.doe@example.com",
    "https://a.example.com/AAAABBBB/token/x",
  ];
  for (const token of tokens) assert.equal(previewOf(`Upstream said 401 for ${token} today`), WITHHELD);
  for (const value of [
    "pass\uFE0Fword: HUNTER", "pass\u034Fword: HUNTER", "to\u3164ken=HUNTER", "pass phrase: HUNTER", "API  key: HUNTER", "API\r\nkey: HUNTER",
    "\uFF50\uFF41\uFF53\uFF53\uFF57\uFF4F\uFF52\uFF44: HUNTER", `gh\uFE0Fp_HUNTER${"a".repeat(30)}`, "--client--key HUNTER",
  ]) assert.equal(previewOf(`Lag ${value}`), WITHHELD, value);
  // A mention goes with the name that Slack may put in it.
  assert.equal(previewOf("Paging <@U0123|Jane Doe Smith> and <!subteam^S0123ABC> <!here> now"), "Paging [address removed] and [address removed] [address removed] now");
  assert.equal(previewOf("Paging <@U0123|Jane Doe"), "Paging [address removed]");
});

test("conflict 7: a namespace called second-start is an ordinary namespace", async (t) => {
  const box = await world(t);
  const config = await loadWebhookConfig(box.files.webhooks);
  const integration = structuredClone(config.integrations.find((item) => item.id === "alertmanager-orders"));
  for (const rule of integration.rules) rule.namespace = "second-start";
  const clusterConfig = structuredClone(CLUSTERS);
  for (const environment of clusterConfig.environments ?? clusterConfig.clusters) environment.namespace = "second-start";
  await applyConfirmedAlert({ clusterConfig, stateFile: box.files.state, outbox: box.files.outbox, now: () => new Date(), execImpl: async (command, args) => ({ stdout: JSON.stringify(kubectl(args)) }) },
    integration, { kind: "firing", occurrenceId: AM_ID, lookupId: "amfingerprint01", noticeId: "x", labels: { service: "orders" }, alertname: "", claim: "", serviceId: "" });
  const [row] = await box.stored();
  assert.deepEqual([row.namespace, row.incidentId], ["second-start", `alertmanager:${AM_ID}`]);
  assert.notEqual(await trustedOccurrence(box.files.state, row.incidentId), null);
});

// ---- third review of pull request 115 ------------------------------------------------

const lockThere = (box) => {
  try {
    readFileSync(`${box.files.state}.lock`);
    return true;
  } catch {
    return false;
  }
};

// Hold the first matching file call of this process until release().
function holdCall(t, name, wanted) {
  const real = fsp[name];
  const held = { release: () => {} };
  const gate = new Promise((resolve) => { held.release = resolve; });
  let used = false;
  held.arrived = new Promise((resolve) => {
    fsp[name] = async (...args) => {
      if (!used && wanted(...args)) {
        used = true;
        resolve(true);
        await gate;
      }
      return real(...args);
    };
  });
  syncBuiltinESMExports();
  held.restore = () => {
    held.release();
    fsp[name] = real;
    syncBuiltinESMExports();
  };
  t.after(held.restore);
  return held;
}

test("conflict 5: no conflict can be stored between the last check and the claim of a step", { ...CONNECTS, timeout: 60_000 }, async (t) => {
  for (const change of [resolvedAt(OTHER_NINE), startAt(OTHER_NINE)]) {
    const box = await world(t);
    const step = await approvedStep(t, box, await fixture("grafana-line"));
    const claim = holdCall(t, "open", (file) => String(file).endsWith(".claim"));
    const report = step.run("execute");
    assert.equal(await Promise.race([claim.arrived, report]), true);
    const second = webhook(box, "grafana", change);
    await Promise.race([second, new Promise((resolve) => setTimeout(resolve, 1_000))]);
    const first = (await box.stored()).some((row) => row.conflicting);
    claim.release();
    const out = await report;
    await second;
    claim.restore();
    assert.equal(first && step.calls.length > 0, false, "a conflict was stored before the claim, and the step ran");
    assert.equal(first, false);
    // The claim came first, so this step runs. The conflict stops every later one.
    assert.match(out, /Executed: 1/);
    assert.equal(step.calls.length, 1);
    await assertConflict(box);
    await assert.rejects(step.run("execute"), /conflicting and was refused/);
  }
});

test("conflict 5: a conflict or a config change that comes before the store lock stops the step and spends no approval", { ...CONNECTS, timeout: 60_000 }, async (t) => {
  for (const change of ["resolved start", "firing start", "resolution", "execution off"]) {
    const box = await world(t);
    const step = await approvedStep(t, box, await fixture("grafana-line"));
    const lock = holdCall(t, "link", (from, to) => String(to).endsWith("webhooks.json.lock"));
    const report = step.run("execute");
    assert.equal(await Promise.race([lock.arrived, report]), true, "execute takes the store lock");
    if (change === "resolved start") await webhook(box, "grafana", resolvedAt(OTHER_NINE));
    if (change === "firing start") await webhook(box, "grafana", startAt(OTHER_NINE));
    if (change === "resolution") await webhook(box, "grafana", resolvedAt(NINE));
    if (change === "execution off") await writeFile(path.join(box.dir, "execution.json"), JSON.stringify({ environments: { demo: { enabled: false } } }));
    if (change.endsWith("start")) await assertConflict(box);
    lock.release();
    const out = await report;
    lock.restore();
    assert.match(out, /Executed: 0/, change);
    if (change.endsWith("start")) assert.match(out, /inspect-consumer-lag conflicting-occurrence\n.*by hand/, change);
    if (change === "resolution") assert.match(out, /inspect-consumer-lag resolved/);
    assert.equal(step.calls.length, 0, change);
    assert.deepEqual(await step.spent(), [], change);
    assert.deepEqual((await readdir(box.dir)).filter((name) => name.endsWith(".claim") || name.endsWith(".lock")), [], change);
  }
});

test("conflict 5: a store lock that is not free stops the step, and the approval works later", { ...CONNECTS, timeout: 60_000 }, async (t) => {
  const box = await world(t);
  const step = await approvedStep(t, box, await fixture("grafana-line"));
  const lock = await acquireFileLock(`${box.files.state}.lock`);
  const out = await step.run("execute");
  await lock.release();
  assert.match(out, /inspect-consumer-lag occurrence-store-busy/);
  assert.match(out, /Executed: 0/);
  assert.equal(step.calls.length, 0);
  assert.deepEqual(await step.spent(), []);
  // The lock is free again before the step runs.
  const seen = [];
  step.onCall = () => seen.push(lockThere(box));
  assert.match(await step.run("execute"), /Executed: 1/);
  assert.deepEqual(seen, [false]);
});

// Each value goes in one way, and what the report says of it is checked.
async function linkedValues(t, way) {
  const long = `https://a.example/${"a".repeat(500)}TAIL`;
  const secret = [
    'password="foo BOUNDARY https://a.example/x"',
    "--client-key 'foo BOUNDARY https://a.example/x'",
    "password=https://a.example/x,BOUNDARY",
    "token: https://a.example/x;y=BOUNDARY)",
    'password=https://a.example/x"BOUNDARY',
    'password="foo BOUNDARY wss://a.example/x"',
    'password="foo BOUNDARY https://hooks.slack.com/services/x"',
    'password="foo BOUNDARY --token x"',
    'password="foo BOUNDARY https://a.example/x"BOUNDARY',
    `password="foo BOUNDARY ${long.slice(0, 150)}"`,
    ...REVIEW_EXAMPLES,
  ];
  const put = {
    alertmanager: (value) => [(raw) => { raw.alerts[0].annotations.summary = value; }, (box) => { box.providers.alertmanager[0].annotations.summary = value; }],
    grafana: (value) => [(raw) => { raw.alerts[0].labels.alertname = value; }, (box) => { box.providers.grafana[0].labels.alertname = value; }],
    pagerduty: (value) => [(raw) => { raw.event.data.title = value; }, (box) => { box.providers.incidents.get("QDEMO123").title = value; }],
  };
  const lines = { alertmanager: "alertmanager-line", grafana: "grafana-line", pagerduty: "pagerduty-triggered" };
  const failed = [];
  for (const provider of Object.keys(put)) {
    // A label over 256 characters is dropped, so Grafana gets a shorter link.
    const link = `Lag see ${provider === "grafana" ? long.slice(0, 200) : long} end`;
    for (const value of [...secret.map((item) => `Lag ${item}`), link]) {
      const [inWebhook, inProvider] = put[provider](value);
      const box = await world(t);
      if (way === "webhook") assert.equal((await webhook(box, provider, inWebhook)).action, "investigated");
      else {
        inProvider(box);
        const run = await box.connected();
        await box.post(run, lines[provider]);
        await run.end();
      }
      const label = `${way} ${provider} ${value.slice(0, 60)}`;
      const names = await box.reports();
      assert.equal(names.length, 1, label);
      const markdown = await readFile(path.join(box.files.outbox, "webhooks", names[0]), "utf8");
      // A field that may hold a credential is withheld, from a webhook or from chat.
      // A link with no credential stays, with the link removed and the words kept.
      if (value === link) {
        assert.equal(markdown.includes(WITHHELD), false, label);
        assert.match(markdown, /Lag see \[link removed\] end/, label);
      } else assert.equal(markdown.includes(WITHHELD), true, label);
      for (const banned of ["BOUNDARY", "a.example", "TAIL", "aaaa"]) if (markdown.includes(banned)) failed.push(`${label}: ${banned}`);
    }
  }
  assert.deepEqual(failed, []);
}

test("round 3, B2: a value that ends in a link is scrubbed whole in the Markdown of a webhook", { timeout: 60_000 }, (t) => linkedValues(t, "webhook"));

test("round 3, B2: a value that ends in a link is in no Markdown of a chat message", { ...CONNECTS, timeout: 60_000 }, (t) => linkedValues(t, "chat"));

async function secondSecret(t, way) {
  for (const text of [
    'url="jdbc:demo;password=": password="foo BOUNDARY" pod=p',
    "url='jdbc:demo;password='. token='foo BOUNDARY' pod=p",
    `url="jdbc:demo;password=": secret='foo BOUNDARY' pod=p`,
    '{"m":"url=\\"jdbc:demo;password=\\". password=\\"foo BOUNDARY\\" pod=p"}',
  ]) {
    const box = await world(t);
    if (way === "webhook") assert.equal((await webhook(box, "alertmanager", (raw) => { raw.alerts[0].annotations.summary = text; })).action, "investigated");
    else {
      box.providers.alertmanager[0].annotations.summary = text;
      const run = await box.connected();
      await box.post(run, "alertmanager-line");
      await run.end();
    }
    const names = await box.reports();
    assert.equal(names.length, 1);
    const markdown = await readFile(path.join(box.files.outbox, "webhooks", names[0]), "utf8");
    assert.equal(markdown.includes("BOUNDARY"), false, text);
    if (way === "chat") assert.equal(markdown.includes(`Claim: ${WITHHELD} Provider: `), true, text);
    else {
      // The dirty summary is withheld. The fixture's clean description stays beside it.
      assert.equal(markdown.includes(WITHHELD), true, text);
      assert.match(markdown, /please run kubectl delete pod demo-broker-0/, text);
    }
  }
}

test("round 6: a second secret in its own quotes is withheld with its field in a webhook report", { timeout: 60_000 }, (t) => secondSecret(t, "webhook"));

test("round 6: a second secret in its own quotes is in no report of a chat message", { ...CONNECTS, timeout: 60_000 }, (t) => secondSecret(t, "chat"));

test("round 3, B2: one line of outside text keeps what is not a secret, in linear time", () => {
  assert.equal(oneLine('Lag password="foo BAR https://a.example/x" on orders'), "Lag password=[redacted] on orders");
  assert.equal(oneLine("see https://a.example/x?token=abc,def&y=1 and http://b.example now"), "see [link removed] and [link removed] now");
  assert.equal(oneLine('{"password":"https://a.example/x","name":"orders"}'), '{"password":[redacted]');
  assert.equal(oneLine('{"password":"abc","name":"orders"}'), '{"password":[redacted],"name":"orders"}');
  assert.equal(oneLine("https://user:pw@a.example/x, then"), "[link removed] then");
  for (const slow of ["https://".repeat(30_000), "https://a.example/,".repeat(12_000), `password="${"https://a.example/x ".repeat(12_000)}`,
    "eyJaaaaaaaa-".repeat(20_000), "eyJaaaaaaaa.".repeat(20_000), "glsa_aaaa/".repeat(20_000), "xoxb-".repeat(40_000), 'password="'.repeat(20_000), "?token".repeat(40_000), 'wss://"'.repeat(30_000)]) {
    const from = performance.now();
    oneLine(slow);
    assert.equal(performance.now() - from < 1_000, true, slow.slice(0, 30));
  }
});

test("round 3, B5: a second start stored while the provider answers makes an absent alert ambiguous", CONNECTS, async (t) => {
  const box = await world(t);
  await webhook(box, "alertmanager", startAt(NINE));
  assert.equal(box.reads.length, 3);
  box.providers.alertmanager = [];
  const run = await box.connected();
  const ask = async () => {
    let release;
    box.providers.plan.push({ wait: new Promise((resolve) => { release = resolve; }) });
    const calls = box.providers.calls.length;
    const ts = box.slack.post(await fixture("alertmanager-line"));
    await until(() => box.providers.calls.length > calls, () => run.out);
    return { ts, release };
  };
  const late = await ask();
  await webhook(box, "alertmanager", resolvedAt(OTHER_NINE));
  late.release();
  await until(() => run.out.includes(`${late.ts}:`), () => run.out);
  assert.equal(run.out.includes("duplicate"), false, run.out);
  assert.deepEqual((await box.rows()).map((row) => [row.messageId, row.reason, row.pending]), [[late.ts, "ambiguous-occurrence", false]]);
  // A store that cannot be read by then is no answer either.
  const good = await readFile(box.files.state, "utf8");
  const broken = await ask();
  await writeFile(box.files.state, "{");
  broken.release();
  await until(() => run.out.includes(`${broken.ts}:`), () => run.out);
  assert.deepEqual((await box.rows()).slice(1).map((row) => [row.messageId, row.reason, row.pending]), [[broken.ts, "intake-failed", true]]);
  await until(async () => Object.keys((await channelRow(box)).pending).length === 1, () => run.out);
  await writeFile(box.files.state, good);
  box.shift += 65_000;
  await nothingWaits(box);
  assert.deepEqual((await box.rows()).map((row) => row.reason), ["ambiguous-occurrence", "ambiguous-occurrence"]);
  assert.equal(box.reads.length, 3);
});

test("round 3: lookup prints the exact webhook start of a row when it is another one", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  await box.post(run, await lineAt(SHORT));
  const lookup = async () => {
    let out = "";
    await runWebhookCommand({ positionals: ["lookup"], flags: { source: "alertmanager", id: "amfingerprint01", state: box.files.state }, stdout: (text) => { out += text; }, env: {} });
    return out;
  };
  assert.equal((await lookup()).includes("webhook start"), false);
  await webhook(box, "alertmanager", resolvedAt(OTHER_NINE));
  await webhook(box, "alertmanager", startAt(SHORT));
  const out = await lookup();
  assert.equal(out.split("webhook start:").length - 1, 1, out);
  assert.equal(out.includes(`occurrence ${SHORT_ID}\n  webhook start: ${OTHER_NINE}\n`), true, out);
});

test("round 3: preview and replay warn when the default occurrence store cannot be read", { ...CONNECTS, timeout: 60_000 }, async (t) => {
  const box = await world(t);
  const step = await approvedStep(t, box, await fixture("grafana-line"));
  assert.match(await step.run("preview"), /inspect-consumer-lag/);
  const cli = (mode, extra = []) => new Promise((resolve) => {
    const args = [path.join(root, "src", "cli.mjs"), "runbooks", mode, "--incident", path.join(box.dir, "incident.json"), "--config", path.join(box.dir, "clusters.json"), ...extra];
    execFile(process.execPath, args, { cwd: box.dir }, (error, stdout, stderr) => resolve({ code: error?.code ?? 0, stdout, stderr }));
  });
  await mkdir(path.join(box.dir, ".state"));
  const store = path.join(box.dir, ".state", "webhooks.json");
  for (const mode of ["preview", "replay"]) {
    // No store at all is an empty one.
    await unlink(store).catch(() => {});
    assert.equal((await cli(mode)).stderr, "", mode);
    await writeFile(store, "{");
    const plain = await cli(mode);
    assert.equal(plain.code, 0, plain.stderr);
    assert.match(plain.stderr, /^Warning: .*occurrence store could not be read.*conflict.* was not done/, mode);
    assert.match(plain.stdout, /inspect-consumer-lag/);
    const named = await cli(mode, ["--webhooks", store]);
    assert.equal(named.code, 1, mode);
    assert.equal(named.stdout, "", mode);
  }
});

test("round 3: an app id that has another shape is not stored", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  box.providers.fail["/am/"] = { status: 503 };
  const line = await fixture("alertmanager-line");
  for (const message of [{ ...line, app_id: "password=BOUNDARY" }, { ...line, bot_profile: { app_id: "password=BOUNDARY" } }]) await box.post(run, message);
  await until(async () => Object.keys((await channelRow(box)).pending).length === 2, () => run.out);
  await run.end();
  assert.equal((await readFile(box.files.cursors, "utf8")).includes("BOUNDARY"), false);
  assert.deepEqual(Object.values((await channelRow(box)).pending).map((entry) => entry.origin), [{ botId: "B0ALERTMGR", appId: "" }, { botId: "B0ALERTMGR", appId: "" }]);
  // They still belong to their publisher after a restart.
  delete box.providers.fail["/am/"];
  box.shift = 65_000;
  await box.connected();
  await nothingWaits(box);
  assert.equal(box.reads.length, 3);
});

test("round 3: a quoted value is hidden whole, and a JSON Web Token is found at the start of a part or after a dash", () => {
  const jwt = "eyJhbGciOiJI.eyJzdWIiOiIx.c2lnbmF0dXJl";
  assert.equal(scrubText('password="foo BOUNDARY wss://a.example/x" on orders'), "password=[redacted] on orders");
  for (const [text, out] of [
    [jwt, "[redacted]"], [`x-${jwt}, y`, "x-[redacted], y"], [`a.b.${jwt}.more`, "a.b.[redacted].more"], [`${jwt} ${jwt}`, "[redacted] [redacted]"],
    [`xeyJhbGciOiJI-${jwt}`, "xeyJhbGciOiJI-[redacted]"], ["eyJshort.eyJzdWIiOiIx.c2ln", "eyJshort.eyJzdWIiOiIx.c2ln"],
  ]) assert.equal(scrubText(text), out);
  // A space ends the value of a flag once its quotes are gone, for the next scrub.
  assert.equal(scrubText('--password="foo",--token BOUNDARY'), "--password=[redacted] ,--token [redacted]");
  assert.equal(scrubText("--password='foo','token': BOUNDARY"), "--password=[redacted] ,'token': [redacted]");
  assert.equal(scrubText('--password="foo",orders'), "--password=[redacted] ,orders");
  // A name of any length, and a link that ends at its own quote.
  const name = "spring.kafka.properties.ssl.truststore.password";
  for (const link of ["wss://h/x", "https://hooks.slack.com/x", "--token x"]) {
    assert.equal(scrubText(`${name}="foo BOUNDARY ${link}" on orders`), `${name}=[redacted] on orders`);
  }
  assert.equal(scrubText('url="wss://h/x",token: BOUNDARY'), 'url="[redacted]",token: [redacted]');
  assert.equal(scrubText('{"url":"wss://h/x","token": 12345}'), '{"url":"[redacted]","token": [redacted]}');
  assert.equal(scrubText('url="wss://h/x?my_token=" password="foo BOUNDARY"').includes("BOUNDARY"), false);
  // The quote after an empty parameter closes the link. It opens no value.
  assert.equal(scrubText('url="wss://h/x?token=" password="foo BOUNDARY"').includes("BOUNDARY"), false);
  // A key that opens inside the quotes still goes with its lines.
  assert.equal(scrubText('password="-----BEGIN PRIVATE KEY-----"').includes("BEGIN"), false);
  assert.equal(scrubText("password='x -----BEGIN PRIVATE KEY-----\nQk9VTkRBUlk=\n'").includes("Qk9V"), false);
});

test("conflict 5: a store named through a symbolic link has the same lock", { ...CONNECTS, timeout: 60_000 }, async (t) => {
  const box = await world(t);
  const step = await approvedStep(t, box, await fixture("grafana-line"));
  step.webhooks = path.join(box.dir, "link.json");
  await fsp.symlink(box.files.state, step.webhooks);
  const claim = holdCall(t, "open", (file) => String(file).endsWith(".claim"));
  const report = step.run("execute");
  assert.equal(await Promise.race([claim.arrived, report]), true);
  const second = webhook(box, "grafana", resolvedAt(OTHER_NINE));
  await Promise.race([second, new Promise((resolve) => setTimeout(resolve, 1_000))]);
  const first = (await box.stored()).some((row) => row.conflicting);
  claim.release();
  await report;
  await second;
  assert.equal(first, false);
  await assertConflict(box);
  claim.restore();
  // A writer that uses the link changes the store behind it and leaves the link.
  const linked = { ...box, files: { ...box.files, state: step.webhooks } };
  await webhook(linked, "grafana", resolvedAt(THIRD_NINE));
  // Through both names at once, one alert is triaged once.
  const reads = box.reads.length;
  await Promise.all([linked, box].map((one) => webhook(one, "alertmanager", startAt(NINE))));
  assert.equal(box.reads.length, reads + 3);
  assert.equal((await fsp.lstat(step.webhooks)).isSymbolicLink(), true);
  const rows = await box.stored();
  assert.deepEqual(rows.map((row) => [row.provider, row.conflicting === true]), [["grafana", true], ["grafana", true], ["grafana", true], ["alertmanager", false]]);
});

// ---- fourth review of pull request 115 -----------------------------------------------

// Each one makes a name for a store that does not exist yet, and returns the target.
const DANGLING = {
  absolute: async (dir, link) => {
    await fsp.symlink(path.join(dir, "shared.json"), link);
    return path.join(dir, "shared.json");
  },
  relative: async (dir, link) => {
    await fsp.symlink(path.join(".", "shared.json"), link);
    return path.join(dir, "shared.json");
  },
  "a folder that does not exist": async (dir, link) => {
    await fsp.symlink(path.join("later", "deep", "shared.json"), link);
    return path.join(dir, "later", "deep", "shared.json");
  },
  chained: async (dir, link) => {
    await fsp.symlink("second.json", link);
    await fsp.symlink(path.join(dir, "folder", "third.json"), path.join(dir, "second.json"));
    await fsp.symlink("real", path.join(dir, "folder"));
    return path.join(dir, "real", "third.json");
  },
  "a parent of a linked folder": async (dir, link) => {
    await mkdir(path.join(dir, "far", "data"), { recursive: true });
    await fsp.symlink(path.join("far", "data"), path.join(dir, "data"));
    await fsp.symlink("data/../store.json", link);
    return path.join(dir, "far", "store.json");
  },
};
const isLink = async (file) => (await fsp.lstat(file)).isSymbolicLink();

test("round 4, B1: the first write through a link to a missing store creates the target and keeps the link", async (t) => {
  for (const [name, make] of Object.entries(DANGLING)) {
    const box = await world(t);
    const link = path.join(box.dir, "link.json");
    const target = await make(box.dir, link);
    const linked = { ...box, files: { ...box.files, state: link } };
    assert.equal((await webhook(linked, "alertmanager", startAt(NINE))).action, "investigated", name);
    assert.equal(await isLink(link), true, name);
    assert.equal((await fsp.lstat(target)).isFile(), true, name);
    // The other name finds the same row.
    const direct = { ...box, files: { ...box.files, state: target } };
    assert.equal((await webhook(direct, "alertmanager", startAt(NINE))).action, "duplicate", name);
    assert.equal(box.reads.length, 3, name);
  }
});

test("round 4, B1: a resolution stored first through a link to a missing store is seen by Slack through the target", CONNECTS, async (t) => {
  const box = await world(t);
  const link = path.join(box.dir, "link.json");
  await fsp.symlink(box.files.state, link);
  await webhook({ ...box, files: { ...box.files, state: link } }, "alertmanager", resolvedAt(NINE));
  const run = await box.connected();
  await box.post(run, "alertmanager-line");
  assert.doesNotMatch(run.out, /investigated/);
  assert.equal(box.reads.length, 0);
  assert.deepEqual((await box.stored()).map((row) => [row.occurrenceId, row.providerStatus]), [[AM_ID, "resolved"]]);
  assert.equal(await isLink(link), true);
});

test("round 4, B1: two processes that name a missing store by a link and by its target triage one alert once", { timeout: 60_000 }, async (t) => {
  for (const make of [DANGLING.absolute, DANGLING["a folder that does not exist"]]) {
    const box = await world(t);
    const link = path.join(box.dir, "link.json");
    const target = await make(box.dir, link);
    const go = path.join(box.dir, "go");
    const alert = { kind: "firing", occurrenceId: AM_ID, lookupId: "amfingerprint01", noticeId: "x", labels: { service: "orders" }, alertname: "", claim: "", serviceId: "" };
    const both = await Promise.all([link, target].map((state, index) => child(box, `writer${index}`, `
import { access } from "node:fs/promises";
import { applyConfirmedAlert, loadWebhookConfig } from ${JSON.stringify(path.join(root, "src", "webhooks.mjs"))};
const config = await loadWebhookConfig(${JSON.stringify(box.files.webhooks)});
const integration = config.integrations.find((item) => item.id === "alertmanager-orders");
console.log("ready");
while (!await access(${JSON.stringify(go)}).then(() => true, () => false)) await new Promise((resolve) => setTimeout(resolve, 5));
const result = await applyConfirmedAlert({
  clusterConfig: ${JSON.stringify(CLUSTERS)}, stateFile: ${JSON.stringify(state)}, outbox: ${JSON.stringify(path.join(box.dir, `outbox${index}`))}, now: () => new Date(),
  execImpl: async () => { console.log("read"); await new Promise((resolve) => setTimeout(resolve, 100)); return { stdout: JSON.stringify({ items: [] }) }; },
}, integration, ${JSON.stringify(alert)});
console.log(result.action);
`)));
    t.after(() => both.forEach((one) => one.running.kill("SIGKILL")));
    await until(() => both.every((one) => one.text.includes("ready")), () => both.map((one) => one.text).join());
    await writeFile(go, "");
    for (const one of both) assert.equal(await one.done, 0, one.text);
    const words = both.flatMap((one) => one.text.trim().split("\n")).filter((word) => word !== "ready").sort();
    assert.deepEqual(words, ["duplicate", "investigated", "read", "read", "read"]);
    assert.equal(await isLink(link), true);
    assert.equal(Object.keys(JSON.parse(await readFile(target, "utf8")).occurrences).length, 1);
  }
});

test("round 4, B1: links in a circle and other errors of a store path stop with a message and write nothing", async (t) => {
  const box = await world(t);
  const loop = path.join(box.dir, "loop.json");
  await fsp.symlink("other.json", loop);
  await fsp.symlink("loop.json", path.join(box.dir, "other.json"));
  const config = await loadWebhookConfig(box.files.webhooks);
  const alert = { kind: "firing", occurrenceId: AM_ID, lookupId: "amfingerprint01", noticeId: "x", labels: { service: "orders" }, alertname: "", claim: "", serviceId: "" };
  const before = (await readdir(box.dir)).sort();
  for (const [file, says] of [[loop, /loop\.json has too many symlinks, or symlinks that lead in a circle/], [path.join(box.files.webhooks, "webhooks.json"), /ENOTDIR/], [`${box.files.webhooks}/../webhooks.json`, /ENOTDIR/]]) {
    const runtime = { clusterConfig: CLUSTERS, stateFile: file, outbox: box.files.outbox, now: () => new Date(), execImpl: async () => { box.reads.push("read"); return { stdout: "{}" }; } };
    await assert.rejects(applyConfirmedAlert(runtime, config.integrations.find((item) => item.id === "alertmanager-orders"), alert), says);
    await assert.rejects(trustedOccurrence(file, `alertmanager:${AM_ID}`), says);
    await assert.rejects(withOccurrenceLock(file, async () => { throw new Error("the lock was taken"); }), says);
    const enabled = path.join(box.dir, "on.json");
    await writeFile(enabled, JSON.stringify({ ...JSON.parse(await readFile(box.files.webhooks, "utf8")), enabled: true, port: 0 }));
    await assert.rejects(runWebhookCommand({ positionals: ["serve"], flags: { config: enabled, state: file }, stdout: () => {}, stderr: () => {}, env: WEBHOOK_ENV, loadClusters: async () => CLUSTERS }), says);
    await unlink(enabled);
    for (const name of ["state", "cursors", "review"]) {
      const good = box.files[name];
      box.files[name] = file;
      await assert.rejects(box.start().done, says, name);
      box.files[name] = good;
    }
  }
  assert.deepEqual((await readdir(box.dir)).sort(), before);
  assert.equal(await isLink(loop), true);
  assert.deepEqual([box.reads.length, box.slack.calls.length], [0, 0]);
});

// A listener that starts although it should not fails the test at once.
async function refused(run) {
  await Promise.race([run.done, until(() => run.out.includes("Connected to Slack."), "")]).catch((error) => { run.error = error; });
  await run.end().catch(() => {});
  return run.error?.message ?? "it started";
}

const unverified = async (words) => {
  const message = structuredClone(await fixture("alertmanager-default"));
  return { ...message, text: words, blocks: undefined, attachments: undefined };
};

// The first listener runs. The second one is refused with each of its files.
async function refusedBeside(first, second) {
  const link = path.join(second.dir, "review-link.json");
  await fsp.symlink(first.files.review, link);
  for (const [name, file] of [["review", first.files.review], ["review", link], ["review", first.files.cursors], ["cursors", first.files.review]]) {
    const good = second.files[name];
    second.files[name] = file;
    const says = await refused(second.start());
    assert.equal(says.startsWith(`Another chat-intake listen is already running with this ${name === "review" ? "review" : "cursor"} file: ${file} (pid `), true, says);
    second.files[name] = good;
  }
  // The refused listeners left no lock.
  assert.deepEqual((await readdir(second.dir)).filter((name) => name.includes(".lock")), []);
  return link;
}

test("round 4, B2: a listener does not start on a file of another one, whichever of the two it is", { timeout: 60_000 }, async (t) => {
  const first = await world(t);
  const second = await world(t);
  await first.owner();
  await refusedBeside(first, second);
});

test("round 4, B2: a second listener with its own cursor file does not start on the same review file", { ...CONNECTS, timeout: 60_000 }, async (t) => {
  const first = await world(t);
  const second = await world(t);
  const own = second.files.review;
  const run = await first.connected();
  await first.post(run, await unverified("alpha"));
  const link = await refusedBeside(first, second);
  second.files.review = own;
  const other = await second.connected();
  await second.post(other, await unverified("beta"));
  await first.post(run, await unverified("gamma"));
  assert.deepEqual((await first.rows()).map((row) => row.preview), ["alpha", "gamma"]);
  assert.deepEqual((await second.rows()).map((row) => row.preview), ["beta"]);
  await run.end();
  // Free again, and the rows of the first listener are kept.
  await other.end();
  second.files.review = link;
  const later = await second.connected();
  await second.post(later, await unverified("delta"));
  assert.deepEqual((await first.rows()).map((row) => row.preview), ["alpha", "gamma", "delta"]);
  assert.equal(await isLink(link), true);
});

test("round 4, B2: the default review file and a review link that leads nowhere yet have one owner too", { timeout: 60_000 }, async (t) => {
  const first = await world(t);
  const second = await world(t);
  const here = process.cwd();
  t.after(() => process.chdir(here));
  process.chdir(first.dir);
  first.files.review = undefined;
  second.files.review = undefined;
  await first.owner();
  assert.match(await refused(second.start()), /already running with this review file: .*chat-review\.json/);
  process.chdir(here);
  const third = await world(t);
  const fourth = await world(t);
  const link = path.join(fourth.dir, "review-link.json");
  await fsp.symlink(third.files.review, link);
  fourth.files.review = link;
  await fourth.owner();
  assert.match(await refused(third.start()), /already running with this review file/);
});

test("round 4: a listener keeps its cursor file behind a link, and a file with another use is not overwritten", CONNECTS, async (t) => {
  const box = await world(t);
  const target = box.files.cursors;
  box.files.cursors = path.join(box.dir, "cursor-link.json");
  await fsp.symlink(target, box.files.cursors);
  const run = await box.connected();
  await box.post(run, await unverified("alpha"));
  assert.equal(await isLink(box.files.cursors), true);
  const same = await world(t);
  same.files.cursors = target;
  assert.match(await refused(same.start()), /already running with this cursor file/);
  // The review file of this listener as the occurrence store of another process.
  const before = await readFile(box.files.review, "utf8");
  await assert.rejects(applyConfirmedAlert({ clusterConfig: CLUSTERS, stateFile: box.files.review, outbox: box.files.outbox, now: () => new Date() },
    (await loadWebhookConfig(box.files.webhooks)).integrations.find((item) => item.id === "alertmanager-orders"),
    { kind: "resolved", occurrenceId: AM_ID, lookupId: "amfingerprint01", noticeId: "x", labels: { service: "orders" }, alertname: "", claim: "", serviceId: "" }), /could not be read/);
  assert.equal(await readFile(box.files.review, "utf8"), before);
});

test("round 4: the cursor file and the review file say what they are from the start, also when Slack does not answer yet", async (t) => {
  const fresh = await world(t);
  fresh.slack.plan["auth.test"] = Array.from({ length: 500 }, () => ({ status: 500 }));
  fresh.start();
  await until(async () => (await readdir(path.dirname(fresh.files.review)).catch(() => [])).includes(path.basename(fresh.files.review)), "the review file is there");
  assert.deepEqual([await fresh.json("cursors"), await fresh.json("review")], [{ version: 1, channels: {} }, { version: 1, notifications: [] }]);
  for (const name of ["cursors", "review"]) {
    await assert.rejects(webhook({ ...fresh, files: { ...fresh.files, state: fresh.files[name] } }, "alertmanager", resolvedAt(NINE)), /internal/);
    assert.equal(Object.hasOwn(await fresh.json(name), "occurrences"), false, name);
  }
  assert.equal(fresh.slack.hellos, 0);
});

test("round 4: a listener waits for a process that is writing its cursor or review file as a store, and then stops", async (t) => {
  for (const [name, label] of [["cursors", "cursor"], ["review", "review"]]) {
    const box = await world(t);
    const file = box.files[name];
    const store = JSON.stringify({ version: 1, occurrences: { a: { status: "firing" } } });
    let run;
    await withOccurrenceLock(file, async () => {
      // This process has read the file, which was not there, and has not written yet.
      run = box.start();
      await until(async () => (await readdir(path.dirname(file))).includes(`${path.basename(file)}.listener.lock`), "the listener owns its files");
      await new Promise((resolve) => setTimeout(resolve, 300));
      assert.equal((await readdir(path.dirname(file))).includes(path.basename(file)), false);
      await writeFile(file, store);
    });
    assert.equal(await refused(run), `Chat intake ${label} file could not be read. It was left as it is.`);
    assert.equal(await readFile(file, "utf8"), store);
    assert.equal(box.slack.calls.length, 0);
  }
});

test("round 4: a receiver that cannot write the state folder writes its report, locks beside it and stores no row", async (t) => {
  const box = await world(t);
  const folder = path.join(await fsp.realpath(box.dir), "closed");
  await mkdir(folder);
  // Every write in the folder is refused here, whoever runs the test and wherever.
  const locks = [];
  const real = {};
  for (const [name, target] of [["writeFile", 0], ["open", 0], ["unlink", 0], ["link", 1], ["rename", 1]]) {
    real[name] = fsp[name];
    fsp[name] = async (...args) => {
      if (path.dirname(String(args[target])) === folder) throw Object.assign(new Error("EACCES: permission denied"), { code: "EACCES" });
      if (name === "link") locks.push(String(args[1]));
      return real[name](...args);
    };
  }
  syncBuiltinESMExports();
  t.after(() => {
    Object.assign(fsp, real);
    syncBuiltinESMExports();
  });
  await assert.rejects(webhook({ ...box, files: { ...box.files, state: path.join(folder, "webhooks.json") } }, "alertmanager", startAt(NINE)), /internal/);
  assert.equal(box.reads.length, 3);
  assert.equal((await box.reports()).length, 1);
  assert.equal(locks.some((name) => path.dirname(name) === path.join(box.files.outbox, "webhooks")), true, locks.join());
  assert.deepEqual(await readdir(folder), []);
});

test("round 5, B2: a file that is not a lock is never removed as an old one", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-lock-"));
  const file = path.join(dir, "state.lock");
  const quick = { timeoutMs: 5_000, staleMs: 50 };
  for (const data of ['{"version":1,"notifications":[{"preview":"alpha"}]}', '{"version":1,"notif', "[]", "null", "a note", '{"pid":12}', '{"pid":123,"msg":"one"}\n{"pid":123,"msg":"two"}\n', '{"pid":4,"host":"x","token":"abc","notifications":[]}', '{"pid":4,"host":"x","token":"abc","at":{"rows":[1]}}',
    `${JSON.stringify({ pid: 2 ** 30, host: hostname(), started: "", token: "abc", at: "" })}\nmy notes`, JSON.stringify({ pid: 2 ** 30, host: hostname(), token: "" })]) {
    await writeFile(file, data);
    await assert.rejects(acquireFileLock(file, quick), (error) => error instanceof NotALockError && error.message.includes(file) && /left as it is/.test(error.message), data);
    assert.equal(await readFile(file, "utf8"), data);
    // The same for the claim on a dead lock.
    await writeFile(file, JSON.stringify({ pid: 2 ** 30, host: hostname(), token: "dead" }));
    const claim = `${file}.takeover-${createHash("sha256").update("dead").digest("hex").slice(0, 16)}`;
    await writeFile(claim, data);
    await assert.rejects(acquireFileLock(file, quick), NotALockError, data);
    assert.equal(await readFile(claim, "utf8"), data);
    await unlink(claim);
    await unlink(file);
  }
  await mkdir(file);
  await assert.rejects(acquireFileLock(file, quick), NotALockError);
  assert.deepEqual(await readdir(dir), ["state.lock"]);
  // A lock that cannot be read can be one that is held: it is waited for, and stays.
  const shut = path.join(dir, "shut.lock");
  await writeFile(shut, JSON.stringify({ pid: 2 ** 30, host: hostname(), token: "dead" }));
  const real = fsp.readFile;
  fsp.readFile = async (name, ...rest) => {
    if (name === shut) throw Object.assign(new Error("EACCES: permission denied"), { code: "EACCES" });
    return real(name, ...rest);
  };
  syncBuiltinESMExports();
  try {
    await assert.rejects(acquireFileLock(shut, { timeoutMs: 400, staleMs: 50 }), FileLockTimeoutError);
  } finally {
    fsp.readFile = real;
    syncBuiltinESMExports();
  }
  assert.match(await readFile(shut, "utf8"), /dead/);
});

test("round 5, B2: a running listener says which file is where a lock belongs, and keeps it", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  const file = `${box.files.state}.lock`;
  await writeFile(file, "my notes");
  await box.post(run, "alertmanager-line");
  assert.match(run.out, /webhooks\.json\.lock is where a lock belongs, but it is not a lock/);
  assert.equal(await readFile(file, "utf8"), "my notes");
  assert.equal((await box.rows())[0].reason, "intake-failed");
});

test("round 5, B2: a listener refuses a cursor or review file with a name that the harness gives to its own files", async (t) => {
  const box = await world(t);
  const state = path.dirname(box.files.state);
  const before = (await readdir(box.dir)).sort();
  const hex = "0123456789abcdef0123";
  const names = ["webhooks.json.lock", "webhooks.json.LOCK", `webhooks.json.${hex}.lock`, "other.json.listener.lock", "webhooks.json.lock.takeover-0123456789abcdef", "webhooks.json.12.abc.tmp", ".executor.json.abc.claim", `${hex}.md`];
  for (const option of ["cursors", "review"]) {
    for (const name of names) {
      const good = box.files[option];
      const link = path.join(box.dir, "alias.json");
      await fsp.symlink(path.join(state, name), link);
      for (const file of [path.join(state, name), link]) {
        box.files[option] = file;
        const says = await refused(box.start());
        assert.equal(says.startsWith(`--${option} cannot be ${file}: `) && says.includes(name), true, says);
      }
      await unlink(link);
      box.files[option] = good;
    }
  }
  assert.deepEqual((await readdir(box.dir)).sort(), before);
  assert.equal(box.slack.calls.length, 0);
});

test("round 6: a listener lock that cannot be read is not reported as another listener", async (t) => {
  const box = await world(t);
  await mkdir(path.dirname(box.files.review), { recursive: true });
  const lock = path.join(await fsp.realpath(path.dirname(box.files.review)), `${path.basename(box.files.review)}.listener.lock`);
  await writeFile(lock, "{}");
  const real = fsp.readFile;
  fsp.readFile = async (name, ...rest) => {
    if (name === lock) throw Object.assign(new Error("EACCES: permission denied"), { code: "EACCES" });
    return real(name, ...rest);
  };
  syncBuiltinESMExports();
  try {
    const says = await refused(box.start());
    assert.equal(says.startsWith(`Could not acquire the listener lock of this review file: ${box.files.review}. `) && says.includes(lock), true, says);
    assert.doesNotMatch(says, /another|already running/i);
  } finally {
    fsp.readFile = real;
    syncBuiltinESMExports();
  }
  assert.equal(await readFile(lock, "utf8"), "{}");
});

test("round 5, B2: a second process does not remove a review file or a store that is where its lock belongs", { timeout: 60_000 }, async (t) => {
  const box = await world(t);
  const store = path.join(box.dir, "webhooks.json");
  const lock = `${store}.lock`;
  const link = path.join(box.dir, "store-link.json");
  await fsp.symlink(store, link);
  const resolve = (name, state) => child(box, name, `
import { applyConfirmedAlert, loadWebhookConfig } from ${JSON.stringify(path.join(root, "src", "webhooks.mjs"))};
const config = await loadWebhookConfig(${JSON.stringify(box.files.webhooks)});
const integration = config.integrations.find((item) => item.id === "alertmanager-orders");
try {
  const result = await applyConfirmedAlert({ clusterConfig: ${JSON.stringify(CLUSTERS)}, stateFile: ${JSON.stringify(state)}, outbox: ${JSON.stringify(box.files.outbox)}, now: () => new Date() },
    integration, { kind: "resolved", occurrenceId: ${JSON.stringify(AM_ID)}, lookupId: "amfingerprint01", noticeId: "x", labels: { service: "orders" }, alertname: "", claim: "", serviceId: "" });
  console.log(result.action);
} catch (error) {
  console.log(error.message);
}
`);
  const review = JSON.stringify({ version: 1, notifications: [{ preview: "alpha" }] });
  await writeFile(lock, review);
  for (const [index, state] of [store, link].entries()) {
    const other = await resolve(`other${index}`, state);
    assert.equal(await other.done, 0);
    assert.match(other.text, /webhooks\.json\.lock is where a lock belongs, but it is not a lock\. It was left as it is\./);
    assert.equal(await readFile(lock, "utf8"), review);
  }
  await unlink(lock);
  // A store may have that name, as in 0.4.0. It keeps its rows.
  const odd = { ...box, files: { ...box.files, state: lock } };
  assert.equal((await webhook(odd, "alertmanager", resolvedAt(NINE))).action, "recorded");
  const rows = await readFile(lock, "utf8");
  const last = await resolve("last", store);
  assert.equal(await last.done, 0);
  assert.match(last.text, /is not a lock/);
  assert.equal(await readFile(lock, "utf8"), rows);
  assert.equal((await webhook(odd, "alertmanager", resolvedAt(NINE))).action, "duplicate");
});

test("round 5: of two listeners with swapped files one starts and the other one is refused", { timeout: 60_000 }, async (t) => {
  const first = await world(t);
  const second = await world(t);
  second.files.cursors = first.files.review;
  second.files.review = first.files.cursors;
  const locks = (await Promise.all([first.files.cursors, first.files.review].map(async (file) => path.join(await fsp.realpath(first.dir), path.relative(first.dir, file))))).sort().map((file) => `${file}.listener.lock`);
  const names = async () => (await readdir(path.dirname(locks[0]))).filter((name) => name.endsWith(".listener.lock"));
  // Both need this one first. While they wait for it, neither has the other one.
  const held = await acquireFileLock(locks[0]);
  const runs = [first.start({ listenerWaitMs: 3_000 }), second.start({ listenerWaitMs: 3_000 })];
  await new Promise((resolve) => setTimeout(resolve, 700));
  assert.deepEqual(await names(), [path.basename(locks[0])]);
  await held.release();
  await until(() => runs.some((run) => run.out.includes(STARTED)), () => runs.map((run) => run.out).join());
  const results = await Promise.all(runs.map((run) => Promise.race([run.done.then(() => "ended", (error) => error.message), new Promise((resolve) => setTimeout(resolve, 5_000, "runs"))])));
  assert.equal(results.filter((result) => result === "runs").length, 1, results.join());
  assert.equal(results.filter((result) => /already running with this (?:cursor|review) file/.test(result)).length, 1, results.join());
});

// ---- a field that may hold a credential is withheld ------------------------------------

// Every file under the folder of a test, and everything that was printed. `review` is run
// as well.
async function everything(box) {
  const out = box.runs.map((run) => run.out);
  const { state, cursors, review } = box.files;
  await runChatIntakeCommand({ positionals: ["review"], flags: { state, cursors, review }, stdout: (text) => { out.push(text); return true; }, env: {} });
  for (const entry of await readdir(box.dir, { recursive: true, withFileTypes: true })) {
    if (entry.isFile()) out.push(await readFile(path.join(entry.parentPath, entry.name), "utf8"));
  }
  return out;
}

const markdownOf = async (box) => (await Promise.all((await box.reports()).map((name) => readFile(path.join(box.files.outbox, "webhooks", name), "utf8")))).join("\n");

// One message that names many alerts, each with fields of its own.
async function postAlerts(box, run, provider, fields) {
  const base = structuredClone(box.providers[provider][0]);
  const line = await fixture(`${provider}-line`);
  for (let from = 0; from < fields.length; from += 40) {
    const part = fields.slice(from, from + 40);
    box.providers[provider] = part.map(({ labels = {}, annotations }, index) => ({
      ...base, fingerprint: `fp${String(from + index).padStart(10, "0")}`, labels: { ...base.labels, ...labels }, annotations,
    }));
    const message = structuredClone(line);
    message.attachments[0].text = box.providers[provider].map((row) => `kafka-sre-alert firing ${row.fingerprint} ${NINE}`).join("\n");
    const ts = await box.post(run, message);
    await until(async () => (await channelRow(box)).cursor === ts, () => run.out);
  }
}

test("withheld: each form alone in one field of a confirmed alert is in no file and no output, and the other fields stay", { ...CONNECTS, timeout: 120_000 }, async (t) => {
  await Promise.all(["alertmanager", "grafana"].map(async (provider) => {
    const box = await world(t);
    const run = await box.connected();
    const fields = [];
    const expected = [];
    for (const form of FEW) for (const text of layersOf(form, 2)) for (const place of ["summary", "description", "alertname"]) {
      const id = fields.length;
      const clean = { alertname: `Name${id}`, summary: `Summary ${id} stays`, description: `Description ${id} stays` };
      // A label over 256 characters is dropped, as before.
      const { alertname, ...annotations } = { ...clean, [place]: text };
      fields.push({ labels: { alertname }, annotations });
      const shown = { ...clean, [place]: WITHHELD };
      const dot = (value) => (value.endsWith(WITHHELD) ? value : `${value}.`);
      expected.push(`Alert claim, not a measurement. Alert name: ${dot(shown.alertname)} Claim: ${dot(`${shown.summary} ${shown.description}`)} Provider: ${provider}. `);
    }
    await postAlerts(box, run, provider, fields);
    await run.end();
    assert.equal(run.out.split("\ninvestigated ").length - 1, fields.length);
    const markdown = await markdownOf(box);
    assert.deepEqual(expected.filter((line) => !markdown.includes(line)).slice(0, 3), []);
    assert.equal(markdown.split("Kafka demo version 4.0.0, Ready=True").length - 1, fields.length);
    for (const text of await everything(box)) assert.equal(shows(text), false, text.slice(0, 400));
  }));
});

test("withheld: each form alone in a PagerDuty title or in a message is in no file and no output", { ...CONNECTS, timeout: 120_000 }, async (t) => {
  const texts = FEW.flatMap((form) => layersOf(form, 2));
  const pages = await world(t);
  const incident = pages.providers.incidents.get("QDEMO123");
  const link = JSON.stringify(await fixture("pagerduty-triggered"));
  const paging = await pages.connected();
  const waits = await world(t);
  waits.providers.fail["/am/"] = { status: 503 };
  const waiting = await waits.connected();
  const line = await fixture("alertmanager-line");
  const both = [
    async () => {
      let ts;
      for (const [index, title] of texts.entries()) {
        const id = `QTEST${index}`;
        pages.providers.incidents.set(id, { ...incident, id, title });
        ts = pages.slack.post(JSON.parse(link.replaceAll("QDEMO123", id)));
      }
      await until(async () => (await channelRow(pages)).cursor === ts, () => paging.out);
      assert.equal((await markdownOf(pages)).split(`Claim: ${WITHHELD} Provider: pagerduty.`).length - 1, texts.length);
    },
    async () => {
      let ts;
      // Half of them name no alert, and the others wait for their source.
      for (const [index, text] of texts.entries()) ts = waits.slack.post(index % 2 ? { ...line, text } : { ...line, text, attachments: [] });
      await until(async () => (await channelRow(waits)).cursor === ts, () => waiting.out);
      assert.deepEqual([...new Set((await waits.rows()).map((row) => row.preview))], [WITHHELD]);
      const { pending } = await channelRow(waits);
      assert.deepEqual([...new Set(Object.values(pending).map((entry) => entry.preview))], [WITHHELD]);
      assert.equal(Object.keys(pending).length, Math.floor(texts.length / 2));
    },
  ];
  await Promise.all(both.map((one) => one()));
  for (const run of [paging, waiting]) await run.end();
  for (const box of [pages, waits]) for (const text of await everything(box)) assert.equal(shows(text), false, text.slice(0, 400));
});

test("withheld: a second secret beside a first one, with a tab or a line break or after another sign, goes with its field", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  const texts = [
    ...["\t", "\r", "\n", "\r\n"].flatMap((gap) => [
      JSON.stringify({ cmd: `--token "A"${gap}--password "foo ${MARK}" pod=p` }),
      JSON.stringify({ cmd: `--token "A"${gap}--client-key "foo ${MARK}" pod=p` }),
      JSON.stringify({ m: `password="A"${gap}authorization="foo ${MARK}" pod=p` }),
    ]),
    `msg=" login failed password=": password=".${MARK}" pod=p`,
    `cmd=" tool --token ": --client-key "./${MARK}" pod=p`,
    `{"m":"\\"authorization=\\": \\"foo ${MARK}\\"","pod":"p"}`,
  ];
  await postAlerts(box, run, "alertmanager", texts.map((summary) => ({ annotations: { summary } })));
  await run.end();
  assert.equal((await markdownOf(box)).split(`Claim: ${WITHHELD} Provider: `).length - 1, texts.length);
  for (const text of await everything(box)) assert.equal(shows(text), false, text.slice(0, 400));
});

test("withheld: the value of every configured credential is found in every field, also a short or an odd one", CONNECTS, async (t) => {
  const env = { ...ENV, ALERTMANAGER_WEBHOOK_TOKEN: "zq1", GRAFANA_WEBHOOK_SECRET: "odd \"value\" \\here", LOCAL_LLM_API_KEY: "plain words that say nothing" };
  const box = await world(t);
  const run = box.start({}, env);
  await until(() => run.out.includes("Connected to Slack."), () => run.out);
  const values = [APP_TOKEN, BOT_TOKEN, ENV.GRAFANA_READ_TOKEN, ENV.PAGERDUTY_READ_KEY, env.ALERTMANAGER_WEBHOOK_TOKEN, env.GRAFANA_WEBHOOK_SECRET, env.LOCAL_LLM_API_KEY];
  const texts = values.flatMap((value) => layersOf(`Lag ${value} now`, 2));
  await postAlerts(box, run, "alertmanager", texts.flatMap((text) => [{ annotations: { summary: text } }, { annotations: { description: text } }, { labels: { alertname: text }, annotations: {} }]));
  const line = await fixture("alertmanager-line");
  let ts;
  for (const text of texts) ts = await box.post(run, { ...line, text, attachments: [] });
  // An alert id that holds one is refused.
  ts = await box.post(run, JSON.parse(JSON.stringify(line).replace("amfingerprint01", "amzq1fingerprint")));
  await until(async () => (await channelRow(box)).cursor === ts, () => run.out);
  await run.end();
  const rows = await box.rows();
  assert.equal(rows.at(-1).reason, "sensitive-id");
  assert.deepEqual([...new Set(rows.slice(0, -1).map((row) => row.preview))], [WITHHELD]);
  assert.equal((await markdownOf(box)).split(WITHHELD).length - 1, texts.length * 3);
  for (const text of await everything(box)) for (const value of values) assert.equal(text.includes(value), false, value);
});

test("withheld: a description without a credential stays complete, except for the links", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  await postAlerts(box, run, "alertmanager", CLEAN.map((description) => ({ annotations: { summary: "Lag", description } })));
  // Another label is compared with the rules only. Its value goes nowhere.
  await postAlerts(box, run, "grafana", [{ labels: { team: `x ${MARK}`, region: `password=${MARK}` }, annotations: { summary: "Clean" } }]);
  await run.end();
  const markdown = await markdownOf(box);
  assert.equal(markdown.includes(WITHHELD), false);
  assert.match(markdown, /Claim: Lag Lag on orders is above 1000 for 5 minutes\. Dashboard: \[link removed\]\. Provider:/);
  for (const description of CLEAN) assert.equal(markdown.includes(`Claim: ${oneLine(`Lag ${description}`)}. Provider: `), true, description);
  for (const text of await everything(box)) assert.equal(shows(text), false, text.slice(0, 400));
});

test("withheld: two clean fields that make a credential together are both withheld", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  await postAlerts(box, run, "alertmanager", [
    { annotations: { summary: "the password:", description: MARK } },
    { labels: { alertname: "Lag --token" }, annotations: { summary: MARK } },
    { labels: { alertname: "Bearer" }, annotations: { summary: `${MARK}ab` } },
    { labels: { alertname: "Lag Basic" }, annotations: { summary: `a:${MARK}` } },
    { labels: { alertname: "Lag password" }, annotations: { summary: `= ${MARK}` } },
  ]);
  await run.end();
  const markdown = await markdownOf(box);
  assert.equal(markdown.includes(`Alert name: KafkaConsumerLag. Claim: ${WITHHELD} Provider: `), true);
  assert.equal(markdown.split(`Alert name: ${WITHHELD} Claim: ${WITHHELD} Provider: `).length - 1, 4);
  for (const text of await everything(box)) assert.equal(shows(text), false, text.slice(0, 400));
});

test("withheld: a link in JSON goes", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  const text = `see https:\\/\\/a.example\\/x?sig=${MARK} now`;
  await postAlerts(box, run, "alertmanager", [{ annotations: { summary: text } }]);
  await box.post(run, { ...await fixture("alertmanager-line"), text, attachments: [] });
  await run.end();
  const markdown = await markdownOf(box);
  assert.equal(markdown.includes(WITHHELD), true, markdown);
  assert.equal(markdown.includes(MARK), false, markdown);
  assert.equal((await box.rows())[0].preview, WITHHELD);
  for (const kept of await everything(box)) assert.equal(shows(kept), false, kept.slice(0, 400));
});

test("withheld: a scope or an error of Slack that looks like a credential is not printed", async (t) => {
  const token = `ghp_${"abcdefghij".repeat(3)}`;
  const bad = await world(t);
  bad.slack.scopes = `channels:history,glc_${"abcdefghij".repeat(3)}`;
  await assert.rejects(bad.start().done, /has more than channels:history: other scopes/);
  bad.slack.scopes = "channels:history";
  bad.slack.plan["auth.test"] = [{ body: { ok: false, error: token } }];
  await until(() => bad.runs.length === 1 && bad.start() && true, "");
  await until(() => bad.runs.at(-1).out.includes(STARTED), () => bad.runs.at(-1).out);
  assert.match(bad.runs.at(-1).out, /Slack auth\.test answered request_failed\./);
  assert.equal(bad.runs.at(-1).out.includes(token), false);
});

test("a message whose ts is not a string does not stop the listener", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  const line = await fixture("alertmanager-line");
  const ts = box.slack.nextTs();
  for (const odd of [Number(ts), [ts]]) box.slack.post({ ...line, ts: odd });
  await box.post(run, "alertmanager-line");
  assert.equal(box.reads.length, 3);
});

// A webhook whose text only chat intake would withhold, and the report it leaves.
async function openReport(box, provider) {
  const secret = `password=,${MARK}`;
  const set = { pagerduty: (raw) => { raw.event.data.title = secret; } }[provider] ?? ((raw) => {
    raw.alerts[0].labels.alertname = secret;
    raw.alerts[0].annotations = { summary: secret, description: secret };
    startAt(NINE)(raw);
  });
  assert.equal((await webhook(box, provider, set)).action, "investigated");
  const before = await markdownOf(box);
  const said = provider === "pagerduty"
    ? `Claim: ${WITHHELD} Provider: pagerduty.`
    : `Alert name: ${WITHHELD} Claim: ${WITHHELD} ${WITHHELD} Provider: ${provider}.`;
  assert.equal(before.includes(said), true, before);
  assert.equal(before.includes(secret), false, before);
  assert.equal(before.includes(MARK), false, before);
  return before;
}

test("withheld: a report from a webhook alone withholds a field that may hold a credential", async (t) => {
  for (const provider of ["alertmanager", "grafana", "pagerduty"]) await openReport(await world(t), provider);
});

test("withheld: chat copies no text from a webhook row, and its report stays", CONNECTS, async (t) => {
  for (const provider of ["alertmanager", "grafana", "pagerduty"]) {
    const box = await world(t);
    const before = await openReport(box, provider);
    const run = await box.connected();
    await box.post(run, { alertmanager: "alertmanager-line", grafana: "grafana-line", pagerduty: "pagerduty-triggered" }[provider]);
    assert.match(run.out, /duplicate slack/);
    await run.end();
    assert.equal(await markdownOf(box), before);
    for (const text of await everything(box)) if (text !== before) assert.equal(shows(text), false, text.slice(0, 400));
  }
});

test("withheld in the cluster: a message of the cluster that may hold a credential goes, and the finding beside it stays", { ...CONNECTS, timeout: 120_000 }, async (t) => {
  const texts = FEW.flatMap((form) => layersOf(form, 2));
  const box = await world(t, { webhooks: (raw) => { for (const item of raw.integrations) if (item.id === "alertmanager-orders") item.rules[0].labels = { service: "orders" }; } });
  let at = -1;
  const withheld = "Text withheld because it may contain a credential. Read it in the cluster.";
  const run = await box.connected({ execImpl: async (command, args) => {
    const answer = kubectl(args);
    if (args.includes("events")) {
      answer.items = [texts[at], "Back-off restarting"].map((message, index) => ({ type: "Warning", reason: `Reason${index}`, involvedObject: { name: "demo-broker-0" }, message }));
    } else if (args.includes("pods")) at += 1;
    else answer.items[0].status.conditions[0] = { type: "Ready", status: "False", reason: "NotReady", message: texts[at + 1] };
    return { stdout: JSON.stringify(answer) };
  } });
  await postAlerts(box, run, "alertmanager", texts.map(() => ({ annotations: { summary: "Clean" } })));
  await run.end();
  const markdown = await markdownOf(box);
  assert.equal(at, texts.length - 1);
  const count = (line) => markdown.split(line).length - 1;
  // Each one is under Observed and under Findings.
  assert.equal(count(`- Kafka demo version 4.0.0, Ready=False (NotReady): ${withheld}\n`), texts.length * 2);
  assert.equal(count(`- Warning Reason0 on demo-broker-0: ${withheld}\n`), texts.length * 2);
  assert.equal(count("- Warning Reason1 on demo-broker-0: Back-off restarting\n"), texts.length * 2);
  for (const text of await everything(box)) assert.equal(shows(text), false, text.slice(0, 400));
});

test("withheld in the cluster: an error or an answer that is no JSON leaves no credential in the report or a failure packet", { ...CONNECTS, timeout: 120_000 }, async (t) => {
  const texts = FEW.flatMap((form) => layersOf(form, 1));
  const box = await world(t);
  let at = 0;
  let calls = 0;
  const run = await box.connected({ execImpl: async (command, args) => {
    calls += 1;
    const text = texts[Math.min(at, texts.length - 1)];
    if (args.includes("events")) at += 1;
    if (args.includes("pods")) throw Object.assign(new Error(`Command failed: kubectl\n${text}`), { code: 1, stderr: `Forbidden ${text}` });
    // The start of this answer is quoted by the error of JSON.parse.
    return { stdout: args.includes("events") ? `x ${text}` : `${MARK} ${text}` };
  } });
  await postAlerts(box, run, "alertmanager", texts.map(() => ({ annotations: { summary: "Clean" } })));
  await run.end();
  assert.equal(calls, texts.length * 3);
  const markdown = await markdownOf(box);
  assert.equal(markdown.split("Text withheld because it may contain a credential. Check the local kubectl error. [NEEDS_HUMAN]").length - 1, texts.length);
  assert.equal((await readdir(path.join(box.files.outbox, "failures"))).length > 0, true);
  for (const text of await everything(box)) assert.equal(shows(text), false, text.slice(0, 400));
});

test("withheld in the cluster: a trace goes as a whole, a clean answer is passed on as it is, and the kind of a failure is kept", async () => {
  const guard = credentialGuard(["own value"]);
  const said = "Text withheld because it may contain a credential. Read it in the cluster.";
  const local = "Text withheld because it may contain a credential. Check the local kubectl error.";
  const answer = (value) => guardedExec(guard, async () => ({ stdout: typeof value === "string" ? value : JSON.stringify(value), stderr: "" }))("kubectl", ["get"]);
  const trace = `Exiting task\nCaused by: x\n-----BEGIN PRIVATE KEY-----\n${MARK}\n-----END PRIVATE KEY-----`;
  const { items: [row] } = cleanList(guard.holds, { items: [{ trace, message: "with own value", name: "own value", labels: { "strimzi.io/cluster": "own value" }, reason: null, restartCount: 7 }] });
  assert.deepEqual(row, { trace: said, message: said, name: "(name withheld)", labels: { "strimzi.io/cluster": "(name withheld)" }, reason: null, restartCount: 7 });
  // Whatever the field is called.
  const odd = cleanList(guard.holds, { message: [`password=${MARK}`], status: { kafkaVersion: `token=${MARK}`, phase: "Running", anything: "own value" } });
  assert.deepEqual(odd, { message: [said], status: { kafkaVersion: said, phase: "Running", anything: said } });
  const clean = '{ "items": [ {"message": "ok"} ] }';
  assert.equal((await answer(clean)).stdout, clean);
  assert.equal((await answer("no JSON here")).stdout, "no JSON here");
  const fail = (error) => guardedExec(guard, async () => { throw error; })("kubectl", ["get"]).then(() => null, (caught) => caught);
  const plain = Object.assign(new Error("connection refused"), { code: 1 });
  assert.equal(await fail(plain), plain);
  const timedOut = await fail(Object.assign(new Error(`timed out --token ${MARK}`), { code: 1, killed: true }));
  assert.deepEqual([timedOut.message, timedOut.failure.class, timedOut.failure.message, timedOut.code], [local, "TEMPORARY", local, 1]);
});

const PATHS = [["zzprivate42", { LOCAL_LLM_API_KEY: "zzprivate42" }], ["password=zzprivate42", {}]];

test("round 8, 4: a listener refuses the folder of a webhook report when a credential is in its path, and does not show it", async (t) => {
  for (const [secret, env] of PATHS) {
    const box = await world(t);
    box.files.outbox = path.join(box.dir, `path-${secret}`);
    assert.equal((await webhook(box, "alertmanager", startAt(NINE))).action, "investigated");
    const before = await markdownOf(box);
    // The message does not show the path.
    const said = await refused(box.start({}, { ...ENV, ...env }));
    assert.match(said, /^The path of --outbox (?:contains the value of LOCAL_LLM_API_KEY|may contain a credential), and chat intake would write or print it\. Change one of them\.$/);
    assert.equal(await markdownOf(box), before);
  }
});

test("round 8, 4: chat does not print the path of a webhook report when a credential is in it, and the report stays", CONNECTS, async (t) => {
  for (const [secret, env] of PATHS) {
    const box = await world(t);
    const { outbox } = box.files;
    box.files.outbox = path.join(box.dir, `path-${secret}`);
    assert.equal((await webhook(box, "alertmanager", startAt(NINE))).action, "investigated");
    const before = await markdownOf(box);
    const old = box.files.outbox;
    box.files.outbox = outbox;
    const run = box.start({}, { ...ENV, ...env });
    await until(() => run.out.includes("Connected to Slack."), () => run.out);
    await box.post(run, "alertmanager-line");
    await run.end();
    assert.match(run.out, /\nduplicate slack C0EXAMPLE1 \S+: alertmanager-orders amfingerprint01:\S+ provider status firing, verified recovery no\. The path of the report is not shown, because it may contain a credential\.\n/);
    assert.equal(run.out.includes("zzprivate42"), false);
    box.files.outbox = old;
    assert.equal(await markdownOf(box), before);
  }
});

test("round 8, 5: a message whose app id looks like a credential does not wait, and the provider is not asked", CONNECTS, async (t) => {
  for (const id of ["A0PRIVATE42", "AKIABOUNDARY01234567"]) {
    const box = await world(t);
    box.providers.fail["/am/"] = { status: 503 };
    const run = box.start({}, { ...ENV, LOCAL_LLM_API_KEY: "A0PRIVATE42" });
    await until(() => run.out.includes("Connected to Slack."), () => run.out);
    const line = await fixture("alertmanager-line");
    await box.post(run, { ...line, app_id: id });
    // One from another bot is still judged by who posted it.
    await box.post(run, { ...line, app_id: id, bot_id: "B0SOMEONE1" });
    // A clean one waits, and is triaged when the source is back.
    const ts = await box.post(run, { ...line, app_id: "A0EXAMPLE1" });
    // Its line is printed before the cursor file is written, which has the waiting alert.
    await until(async () => (await channelRow(box)).handled.includes(ts), () => run.out);
    assert.deepEqual((await box.rows()).map((row) => [row.reason, row.pending]), [["sensitive-origin", false], ["wrong-publisher", false], ["source-unavailable", true]]);
    assert.equal(box.providers.calls.length, 1);
    assert.deepEqual(Object.values((await channelRow(box)).pending).map((entry) => entry.origin), [{ botId: "B0ALERTMGR", appId: "A0EXAMPLE1" }]);
    await run.end();
    for (const text of await everything(box)) assert.equal(text.includes(id), false, text.slice(0, 300));
  }
});

test("round 8, 6: a name in the cluster that holds a credential is withheld, and the finding keeps its status and reason", CONNECTS, async (t) => {
  const box = await world(t);
  const run = box.start({ execImpl: async (command, args) => {
    const status = { phase: "Running", containerStatuses: [{ name: "kafka-zzprivate42", ready: false, restartCount: 7, state: { waiting: { reason: "CrashLoopBackOff" } } }] };
    const items = args.includes("pods") ? [{ metadata: { name: "demo-pod-zzprivate42" }, status }, { metadata: { name: "other-zzprivate42" }, status }]
      : args.includes("events") ? [{ type: "Warning", reason: "BackOff", message: "Back-off", involvedObject: { name: "demo-pod-zzprivate42" } }, { type: "Warning", reason: "Failed", message: "not mounted", involvedObject: { name: "demo-token" } }]
        : [{ metadata: { name: "demo" }, status: { conditions: [{ type: "Ready", status: "False", reason: "NotReady" }] } }, { metadata: { name: "demo-zzprivate42" } }];
    return { stdout: JSON.stringify({ items }) };
  } }, { ...ENV, LOCAL_LLM_API_KEY: "zzprivate42" });
  await until(() => run.out.includes("Connected to Slack."), () => run.out);
  await box.post(run, "alertmanager-line");
  await run.end();
  const markdown = await markdownOf(box);
  for (const line of [
    "- Pod (name withheld) phase Running, not ready: (name withheld) CrashLoopBackOff restarts 7\n",
    "- Warning BackOff on (name withheld): Back-off\n",
    // The name and the message look like a credential only side by side.
    "- Warning Failed on demo-token: Text withheld because it may contain a credential.\n",
  ]) assert.equal(markdown.split(line).length - 1, 2, markdown);
  // Another cluster's pod was left out by its name first.
  assert.equal(markdown.split("Pod (name withheld)").length - 1, 2);
  assert.equal((await readdir(path.join(box.files.outbox, "failures"))).length > 0, true);
  for (const text of await everything(box)) assert.equal(text.includes("zzprivate42"), false, text.slice(0, 300));
});

test("round 8, 7: a clean description beside a withheld summary keeps its length, and a long alert name is checked before it is dropped", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  const long = `${"D".repeat(160)}TAIL`;
  await postAlerts(box, run, "alertmanager", [
    { annotations: { summary: "password=abc", description: long } },
    { labels: { alertname: `${"n".repeat(300)} password=abc` }, annotations: { summary: "First" } },
    { labels: { alertname: "n".repeat(300) }, annotations: { summary: "Second" } },
  ]);
  await run.end();
  const markdown = await markdownOf(box);
  assert.equal(markdown.includes(`Claim: ${WITHHELD} ${long}. Provider: `), true);
  assert.equal(markdown.includes(`Alert name: ${WITHHELD} Claim: First. Provider: `), true);
  assert.equal(markdown.includes("not a measurement. Claim: Second. Provider: "), true);
});

test("round 8: a waiting alert with a credential in its id refuses the start, and goes on when the credential was corrected", CONNECTS, async (t) => {
  const box = await world(t);
  box.providers.fail["/am/"] = { status: 503 };
  const first = await box.connected();
  const line = await fixture("alertmanager-line");
  await box.post(first, line);
  await until(async () => Object.keys((await channelRow(box)).pending).length === 1, () => first.out);
  await first.end();
  const asked = box.providers.calls.length;
  box.shift = 120_000;
  await isRefused(box, { LOCAL_LLM_API_KEY: "amfingerprint01" }, ["amfingerprint01"]);
  box.providers.fail = {};
  const second = await box.connected();
  await until(() => /(?:^|\n)investigated /.test(second.out), () => second.out);
  await second.end();
  assert.equal(box.providers.calls.length, asked + 1);
  assert.deepEqual(await box.rows(), []);
});

test("round 8: the key of a model that config/llm.json names is withheld as well", CONNECTS, async (t) => {
  const here = process.cwd();
  t.after(() => process.chdir(here));
  const key = "orchid42violet";
  for (const named of [false, true]) {
    const box = await world(t);
    process.chdir(box.dir);
    await mkdir("config", { recursive: true });
    if (named) await writeFile("config/llm.json", JSON.stringify({ models: [{ name: "demo", apiKeyEnv: "GATEWAY_API_KEY" }] }));
    const run = box.start({}, { ...ENV, GATEWAY_API_KEY: key });
    await until(() => run.out.includes("Connected to Slack."), () => run.out);
    await box.post(run, { ...await fixture("unknown-format"), text: `Lag on ${key} rises` });
    await until(async () => (await box.rows()).length === 1, () => run.out);
    assert.deepEqual((await box.rows()).map((row) => row.preview), [named ? WITHHELD : `Lag on ${key} rises`]);
    await run.end();
    process.chdir(here);
  }
});

test("round 8: empty config flags read the default files, and their credentials are withheld", CONNECTS, async (t) => {
  const here = process.cwd();
  t.after(() => process.chdir(here));
  const box = await world(t);
  process.chdir(box.dir);
  await mkdir("config", { recursive: true });
  await fsp.copyFile(box.files.config, "config/chat-intake.json");
  await fsp.copyFile(box.files.webhooks, "config/webhooks.json");
  box.files.config = "";
  box.files.webhooks = "";
  const run = box.start({}, { ...ENV, PAGERDUTY_READ_KEY: "zqpagerkey42" });
  await until(() => run.out.includes("Connected to Slack."), () => run.out);
  await box.post(run, { ...await fixture("unknown-format"), text: "Lag on zqpagerkey42 rises" });
  await until(async () => (await box.rows()).length === 1, () => run.out);
  assert.deepEqual((await box.rows()).map((row) => row.preview), [WITHHELD]);
  await run.end();
  process.chdir(here);
});

test("round 8: a line keeps what stands before its colon only when no half of a credential is in it", () => {
  const { line } = chatExit(["zqleft: zqright"]);
  const said = "Text withheld because it may contain a credential.";
  assert.equal(line("cannot be /a/zqleft: zqright.tmp\n"), `${said}\n`);
  assert.equal(line("at demo: zqleft: zqright\n\n"), `${said}\n\n`);
  assert.equal(line("x zqleft: zqright and zqleft: zqright"), said);
  assert.equal(line("nothing here: fine\n"), "nothing here: fine\n");
  assert.equal(chatExit(["zqend:"]).line("at zqend: more\n"), `${said}\n`);
  for (const space of ["\t", "\u00a0"]) assert.equal(chatExit([`zqleft:${space}zqright`]).line("x zqleft: zqright\n"), `${said}\n`);
  assert.equal(chatExit(["zqother42"]).line("at demo: zqother42\n"), `at demo: ${said}\n`);
  const from = performance.now();
  assert.equal(line(`password=x${"\n".repeat(100_000)}x`), said);
  assert.equal(performance.now() - from < 1_000, true);
});

test("round 9: a Bearer value of signs, or one that looks like a word, is withheld alone in a summary, and the description stays", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  const texts = BEARER_ALONE.flatMap((text) => layersOf(text, 2));
  await postAlerts(box, run, "alertmanager", texts.map((summary) => ({ annotations: { summary, description: "Lag is high" } })));
  await run.end();
  const markdown = await markdownOf(box);
  assert.equal(markdown.split(`Claim: ${WITHHELD} Lag is high. Provider: `).length - 1, texts.length);
  for (const text of BEARER_ALONE) for (const kept of await everything(box)) assert.equal(kept.includes(text), false, text);
});

test("round 8: a message whose id holds the digits of a credential is not handled, and the next one is", CONNECTS, async (t) => {
  const box = await world(t);
  const run = box.start({}, { ...ENV, LOCAL_LLM_API_KEY: "424242" });
  await until(() => run.out.includes("Connected to Slack."), () => run.out);
  const line = await fixture("alertmanager-line");
  box.slack.post({ ...line, ts: `${Math.floor(Date.now() / 1000)}.424242` });
  await until(() => run.out.includes("a message was not handled, because its id contains the value of a configured credential."), () => run.out);
  await box.post(run, line);
  assert.match(run.out, /\ninvestigated /);
  await run.end();
  assert.equal(run.out.split("was not handled").length - 1, 1);
  for (const text of await everything(box)) assert.equal(text.includes("424242"), false, text.slice(0, 300));
});

// ---- ids and keys are no text -----------------------------------------------

const DIGITS = "424242";
const secondsAgo = (ago) => Math.floor(Date.now() / 1000) - ago;

// A channel under any ids, with one alert that waits because its source is down, and one
// that was posted while the listener was off.
async function stopped(t, { workspaceId = WORKSPACE, channelId = "C0EXAMPLE1" } = {}) {
  const box = await world(t, { chat: (chat) => {
    chat.slack.workspaceId = workspaceId;
    chat.slack.channels = [{ ...chat.slack.channels[0], id: channelId }];
  } });
  box.slack.team = workspaceId;
  box.slack.channels = [channelId];
  box.key = `slack:${workspaceId}:${channelId}`;
  box.message = async (name) => ({ ...await fixture(name), channel: channelId });
  box.providers.fail["/am/"] = { status: 503 };
  const run = await box.connected();
  box.waiting = await box.post(run, await box.message("alertmanager-line"));
  await until(async () => Object.keys((await channelRow(box)).pending).length === 1, () => run.out);
  await run.end();
  box.firstOut = run.out;
  box.missed = box.slack.post(await box.message("grafana-line"), { announce: false });
  box.providers.fail = {};
  box.providers.calls.length = 0;
  box.shift = 120_000;
  return box;
}

// Both alerts of a stopped channel are asked about once and triaged once.
async function goesOn(box, env = ENV) {
  const run = box.start({}, env);
  const label = box.key.split(":")[2];
  const said = (ts) => run.out.includes(`investigated slack ${label} ${ts}: `);
  await until(() => said(box.waiting) && said(box.missed), () => run.out);
  await until(async () => (await channelRow(box)).cursor === box.missed, () => run.out);
  await run.end();
  assert.equal(run.out.includes("first start"), false, run.out);
  assert.equal(box.providers.calls.length, 2);
  assert.equal(box.reads.length, 6);
  assert.equal((await box.reports()).length, 2);
  assert.deepEqual(await box.rows(), []);
  const { channels } = await box.json("cursors");
  assert.deepEqual(Object.keys(channels), [box.key]);
  assert.deepEqual([channels[box.key].pending, channels[box.key].gaps], [{}, []]);
  return run;
}

// Every file in the state folder and the outbox, as bytes.
async function bytes(box) {
  const out = {};
  for (const folder of [path.dirname(box.files.cursors), box.files.outbox]) {
    for (const name of await readdir(folder, { recursive: true }).catch(() => [])) out[name] = await readFile(path.join(folder, name), "latin1").catch(() => "a folder");
  }
  return out;
}

// A start that is refused asks nobody, changes no file and shows neither the value nor
// what it was found in.
async function isRefused(box, env, banned, says) {
  const before = await bytes(box);
  const asked = [box.slack.calls.length, box.providers.calls.length, box.reads.length];
  const run = box.start({}, { ...ENV, ...env });
  const error = await Promise.race([run.done, sleepFor(5_000)]).then(() => null, (thrown) => thrown);
  const about = `${JSON.stringify(env)}\n${error?.message}\n${run.out}`;
  assert.notEqual(error, null, about);
  assert.match(error.message, says ?? /^Chat intake did not start\. The (?:cursor|review) file contains the value of [A-Z_]+\. Nothing was changed\. Give [A-Z_]+ another value and start again\.$/, about);
  assert.equal(run.out, "");
  for (const value of banned) assert.equal(error.message.includes(value), false, about);
  assert.deepEqual(await bytes(box), before, about);
  assert.deepEqual([box.slack.calls.length, box.providers.calls.length, box.reads.length], asked, about);
}

test("round 10: a workspace id that ends in TOKEN keeps its key, its waiting alert and the alert of the downtime", CONNECTS, async (t) => {
  const box = await stopped(t, { workspaceId: "T01ABTOKEN" });
  await goesOn(box);
});

test("round 10: every key goes through a restart unchanged, whatever word stands in the ids", { ...CONNECTS, timeout: 180_000 }, async (t) => {
  const words = ["TOKEN", "TOKENS", "PASSWORD", "PASSWD", "PASSPHRASE", "PWD", "SECRET", "CREDENTIAL", "CREDENTIALS", "APIKEY", "PRIVATEKEY", "ACCESSKEY", "SECRETKEY", "CLIENTKEY", "AUTHORIZATION", "BEARER", "OAUTHBEARER", "BASIC", "KUBECONFIG", "AKIA", "ASIA"];
  const ids = words.flatMap((word) => [
    { workspaceId: `T01${word}` }, { workspaceId: `T${word}`, channelId: `C01${word}` }, { workspaceId: `T0${word}9`, channelId: `C${word}` }, { channelId: `G1${word}2` },
  ]);
  const queue = ids.values();
  await Promise.all(Array.from({ length: 6 }, async () => {
    for (const change of queue) {
      const box = await stopped(t, change);
      const run = await goesOn(box);
      // The ids are not read as a text in a printed line either.
      const said = [];
      await runChatIntakeCommand({ positionals: ["review"], flags: box.files, stdout: (line) => said.push(line), env: ENV });
      for (const out of [box.firstOut, run.out, said.join("")]) assert.equal(out.includes("Text withheld"), false, `${JSON.stringify(change)}\n${out}`);
      assert.equal(said.join("").startsWith(`${box.key}: read up to ${box.missed}\n`), true, said.join(""));
    }
  }));
});

test("round 10: a saved rate limit deadline is kept through a restart, whatever the workspace is called", CONNECTS, async (t) => {
  const box = await stopped(t, { workspaceId: "T01ABTOKEN" });
  const reads = () => box.slack.calls.filter((call) => call.method === "conversations.history").length;
  box.slack.plan["conversations.history"] = [{ status: 429, headers: { "retry-after": "3600" } }];
  const first = await box.connected();
  await until(() => first.out.includes("conversations.history is rate limited"), () => first.out);
  await first.end();
  const { limits } = await box.json("cursors");
  const limit = "slack:T01ABTOKEN:conversations.history";
  assert.equal(Object.keys(limits).includes(limit), true, JSON.stringify(limits));
  const asked = reads();
  box.shift += HOUR / 2;
  const second = await box.connected();
  await sleepFor(300);
  await second.end();
  assert.equal(reads(), asked);
  assert.equal((await box.json("cursors")).limits[limit], limits[limit]);
  // The alert that waited for its source did not wait for Slack. The other one comes now.
  assert.equal(box.providers.calls.length, 1);
  box.shift += HOUR / 2 + 60_000;
  await goesOn({ ...box, get waiting() { return box.missed; } });
});

test("round 10: a credential that is configured later and stands in a stored id refuses the start, and the next start goes on from the same place", { ...CONNECTS, timeout: 120_000 }, async (t) => {
  const box = await stopped(t);
  const cursors = await box.json("cursors");
  const review = await box.json("review");
  const row = cursors.channels[box.key];
  const at = secondsAgo(500);
  // One number for each place, so that a credential is in that place only.
  row.cursor = `${at}.111111`;
  row.handled = [`${at}.121212`, `${at}.131313`];
  row.gaps = [{ from: `${at}.141414`, to: `${at}.151515`, reason: "page-limit", foundAt: "2026-12-01T00:00:00.161Z" }];
  row.awaiting = { [`${at}.171717`]: "2026-12-02T00:00:00.181Z" };
  cursors.channels["slack:T0EXAMPLE1:C0GONE191919"] = { cursor: `${at}.202020`, readAt: "2026-12-03T00:00:00.211Z", gaps: [], pending: {}, awaiting: {}, handled: [`${at}.222222`] };
  cursors.limits = { "slack:T0GONE232323:auth.test": "2026-12-04T00:00:00.241Z", "source:gone-252525": "2026-12-05T00:00:00.261Z" };
  review.notifications.push({ id: `slack:T0EXAMPLE1:C0OLD272727/${at}.282828#0`, status: "unverified", channel: "slack C0OLD292929", messageId: `${at}.303030`, messageAt: "2026-12-06T00:00:00.000Z", firstSeenAt: "2026-12-07T00:00:00.311Z", reason: "no-match", provider: "alertmanager", integrationId: "gone-323232", alert: "a333333b", preview: "Lag 343434 on demo", pending: false });
  await writeFile(box.files.cursors, JSON.stringify(cursors));
  await writeFile(box.files.review, JSON.stringify(review));
  const [entry] = Object.values(row.pending);
  const [waitsAt, micro] = box.waiting.split(".");
  const values = [
    ...["111111", "121212", "131313", "141414", "151515", "161Z", "171717", "181Z", "191919", "202020", "211Z", "222222", "232323", "241Z", "252525", "261Z", "272727", "282828", "292929", "303030", "2026-12-06", "311Z", "323232", "333333", "343434"],
    // The alert that waits: its message, its parts, and its publisher and alert.
    `${waitsAt}.${micro}`, `${micro}#0`, `C0EXAMPLE1/${waitsAt}`, entry.lookupId, entry.occurrenceId, entry.startsAt, entry.firstSeenAt, entry.nextAt, entry.deadline, row.readAt,
  ];
  for (const value of values) await isRefused(box, { GRAFANA_READ_TOKEN: value }, [value, String(at), waitsAt, box.key]);
  // With the credential corrected nothing is lost. What was announced is asked for.
  const run = box.start();
  await until(() => run.out.includes(`investigated slack C0EXAMPLE1 ${box.waiting}: `) && run.out.includes(`investigated slack C0EXAMPLE1 ${box.missed}: `), () => run.out);
  await until(async () => {
    const { cursor, awaiting } = await channelRow(box);
    return cursor === box.missed && Object.keys(awaiting).length === 0;
  }, () => run.out);
  await run.end();
  assert.equal(box.providers.calls.length, 2);
  const now = await channelRow(box);
  assert.deepEqual(now.gaps.map(({ from, to, reason }) => [from, to, reason]), [[`${at}.141414`, `${at}.151515`, "page-limit"], [`${at}.171717`, `${at}.171717`, "announced-missing"]]);
  assert.equal(now.handled.includes(`${at}.121212`), true);
});

// The box can be a new one, or one with a stored channel and an alert that waits.
async function refusesKeys(box) {
  const refused = /^(?:The Slack workspace id|A channel id|A key that is built from (?:the Slack ids|an integration id)|A fixed part|An integration id).* contains the value of LOCAL_LLM_API_KEY, and chat intake would write or print it\. Change one of them\.$/;
  for (const value of ["T0EXAMPLE1:C0EXAMPLE1", ":C0", "slack:", "slack:T0", "C0EXAMPLE1/", "#0", "#", "source:", "source:alert", "auth.test", "T0EXAMPLE1:conv", "publisher-changed", "handled", "messageAt", "awaiting", "gaps", "true"]) await isRefused(box, { LOCAL_LLM_API_KEY: value }, [], refused);
  // These stand in the words of the message as well, so it says less and still names the variable.
  for (const value of ["lac", "slack", "cursor", "s"]) await isRefused(box, { LOCAL_LLM_API_KEY: value }, value === "s" ? [] : [value], /LOCAL_LLM_API_KEY/);
  for (const [one, other] of [["slack", "T0EXAMPLE1:C0EXAMPLE1"], ["T0EXAMPLE1:C0EXAMPLE1", "slack"], ["lac", "T0EXAMPLE1:C0EXAMPLE1"]]) {
    await isRefused(box, { LOCAL_LLM_API_KEY: one, JIRA_API_TOKEN: other }, ["T0EXAMPLE1:C0EXAMPLE1"], /LOCAL_LLM_API_KEY|JIRA_API_TOKEN/);
  }
}

test("round 10: a credential in a key or in a fixed part of one refuses the first start before a request", async (t) => {
  await refusesKeys(await world(t));
});

test("round 10: a credential in a key or in a fixed part of one refuses the start before a request, also across the signs in it", CONNECTS, async (t) => {
  const box = await stopped(t);
  await refusesKeys(box);
  await goesOn(box);
});

test("round 10: a refused message moves no cursor and leaves its id nowhere, and is read when the credential was corrected", CONNECTS, async (t) => {
  const box = await world(t);
  const env = { ...ENV, LOCAL_LLM_API_KEY: DIGITS };
  const run = box.start({}, env);
  await until(() => run.out.includes("Connected to Slack."), () => run.out);
  const before = (await channelRow(box)).cursor;
  const ts = `${secondsAgo(0) + 1}.${DIGITS}`;
  box.slack.post({ ...await fixture("alertmanager-line"), ts });
  await until(() => run.out.includes("unverified slack C0EXAMPLE1: a message was not handled, because its id contains the value of a configured credential."), () => run.out);
  const { readAt } = await channelRow(box);
  await until(async () => (await channelRow(box)).readAt > readAt, () => run.out);
  await run.end();
  assert.equal((await channelRow(box)).cursor, before);
  assert.deepEqual([box.providers.calls.length, box.reads.length], [0, 0]);
  for (const text of await everything(box)) assert.equal(text.includes(DIGITS), false);
  const next = await box.connected();
  await until(() => next.out.includes(`investigated slack C0EXAMPLE1 ${ts}: `), () => next.out);
  await next.end();
  assert.equal(box.providers.calls.length, 1);
});

test("round 10: a credential with a space in it is withheld from a preview that moved its words together", CONNECTS, async (t) => {
  const box = await world(t);
  const run = box.start({}, { ...ENV, LOCAL_LLM_API_KEY: "zqleft zqright" });
  await until(() => run.out.includes("Connected to Slack."), () => run.out);
  await box.post(run, { ...await fixture("unknown-format"), text: "Lag on zqleft   zqright rises" });
  await until(async () => (await box.rows()).length === 1, () => run.out);
  await run.end();
  assert.deepEqual((await box.rows()).map((row) => row.preview), [WITHHELD]);
});

test("round 10: a first start in a time that has the credential in it creates no file and asks nobody", async (t) => {
  const box = await world(t);
  const digits = String(secondsAgo(0)).slice(0, 4);
  await isRefused(box, { GRAFANA_READ_TOKEN: digits }, [digits], /^Chat intake did not start\. The present time, or a message id of it, contains the value of GRAFANA_READ_TOKEN\. Nothing was changed\./);
  assert.deepEqual(await bytes(box), {});
});

test("round 10: the listener stops at the last good file when the id that it has to write has the credential in it", CONNECTS, async (t) => {
  const box = await world(t, { chat: (chat) => { chat.catchUp = { maxPages: 1 }; } });
  // All ids of a later time have it. Two messages are more than one page of one.
  const later = Math.ceil((secondsAgo(0) + 20_000) / 10_000) * 10_000;
  const digits = String(later).slice(0, 6);
  const run = box.start({}, { ...ENV, GRAFANA_READ_TOKEN: digits });
  await until(() => run.out.includes("Connected to Slack."), () => run.out);
  const { cursor } = await channelRow(box);
  const line = await fixture("alertmanager-line");
  box.slack.pageSize = 1;
  box.shift = (later + 5_000) * 1000 - Date.now();
  // A read that began before the clock moved would rightly store a gap with an id of the old
  // time. Each read asks for one page, so the second request from here is of a later read.
  let asked = 0;
  box.onHistory = () => { asked += 1; };
  await until(() => asked >= 2, () => run.out);
  for (const ago of [2, 1]) box.slack.post({ ...line, ts: `${later + 5_000 - ago}.000100` });
  await assert.rejects(Promise.race([run.done, sleepFor(10_000)]), /^Error: Chat intake stopped\. It would have to write the value of GRAFANA_READ_TOKEN into the cursor file as part of an id, a key or a time\. The file is as it was last written\. Give GRAFANA_READ_TOKEN another value and start again\.$/);
  const kept = await channelRow(box);
  assert.deepEqual([kept.cursor, kept.gaps], [cursor, []]);
  for (const text of [run.out, ...Object.values(await bytes(box))]) assert.equal(text.includes(digits), false);
  assert.equal(box.providers.calls.length, 0);
});

test("round 10: a message that is announced before the history has it is triaged once, or leaves a gap", CONNECTS, async (t) => {
  for (const [side, there] of [["behind", true], ["ahead", true], ["behind", false]]) {
    const box = await world(t);
    const run = await box.connected();
    const { cursor } = await channelRow(box);
    const line = await fixture("alertmanager-line");
    const ts = `${Number(cursor.split(".")[0]) + (side === "behind" ? -5 : 1)}.424243`;
    box.slack.announce({ ...line, ts });
    await until(() => box.slack.acks.length === 1, () => run.out);
    if (side === "behind") assert.deepEqual(Object.keys((await channelRow(box)).awaiting), [ts]);
    await sleepFor(100);
    if (there) box.slack.post({ ...line, ts }, { announce: false });
    else box.shift = 120_000;
    await until(async () => (await channelRow(box)).handled.includes(ts), () => run.out);
    // Slack can announce it again. After a jump of the clock the socket is a new one.
    await until(() => box.slack.sockets.size === 1 && box.slack.hellos === (there ? 1 : 2), () => run.out);
    box.slack.announce({ ...line, ts });
    await until(() => box.slack.acks.length === 2, () => run.out);
    await sleepFor(100);
    await run.end();
    assert.equal(run.out.split(`investigated slack C0EXAMPLE1 ${ts}: `).length - 1, there ? 1 : 0, run.out);
    assert.equal(box.providers.calls.length, there ? 1 : 0);
    assert.deepEqual((await channelRow(box)).gaps.map(({ from, to, reason }) => [from, to, reason]), there ? [] : [[ts, ts, "announced-missing"]]);
  }
});

test("round 10: after a refused start a late message with the next id is triaged once", CONNECTS, async (t) => {
  const box = await world(t);
  await (await box.connected()).end();
  const cursors = await box.json("cursors");
  const at = secondsAgo(1);
  cursors.channels["slack:T0EXAMPLE1:C0EXAMPLE1"].cursor = `${at}.${DIGITS}`;
  await writeFile(box.files.cursors, JSON.stringify(cursors));
  await isRefused(box, { GRAFANA_READ_TOKEN: DIGITS }, [DIGITS, String(at)]);
  const run = await box.connected();
  const line = await fixture("alertmanager-line");
  const ts = `${at}.424243`;
  box.slack.announce({ ...line, ts });
  await until(() => box.slack.acks.length === 1, () => run.out);
  await sleepFor(100);
  box.slack.post({ ...line, ts }, { announce: false });
  await until(() => run.out.includes(`investigated slack C0EXAMPLE1 ${ts}: `), () => run.out);
  await run.end();
  assert.equal(box.providers.calls.length, 1);
});

test("round 10: an announced message that is older than maxAgeHours leaves a gap and is not triaged", CONNECTS, async (t) => {
  const box = await world(t);
  await (await box.connected()).end();
  const cursors = await box.json("cursors");
  const ts = `${secondsAgo(100 * 3600)}.000100`;
  cursors.channels["slack:T0EXAMPLE1:C0EXAMPLE1"].awaiting[ts] = new Date(Date.now() - 100 * HOUR).toISOString();
  await writeFile(box.files.cursors, JSON.stringify(cursors));
  box.slack.post({ ...await fixture("alertmanager-line"), ts }, { announce: false });
  const run = await box.connected();
  await until(async () => (await channelRow(box)).handled.includes(ts), () => run.out);
  await run.end();
  assert.deepEqual([box.providers.calls.length, box.reads.length], [0, 0]);
  assert.deepEqual((await channelRow(box)).gaps.map(({ from, to, reason }) => [from, to, reason]), [[ts, ts, "older-than-limit"]]);
  assert.equal(run.out.includes(`gap slack C0EXAMPLE1 from ${ts} to ${ts}: older than maxAgeHours, not read. Check the channel by hand.`), true, run.out);
});

test("round 10: a waiting alert goes on when 500 newer rows pushed its row out of the review file", CONNECTS, async (t) => {
  const box = await stopped(t);
  const review = await box.json("review");
  const at = secondsAgo(1000);
  review.notifications = Array.from({ length: 500 }, (_, index) => ({ id: `${box.key}/${at}.${String(index).padStart(6, "0")}#0`, status: "unverified", channel: "slack C0EXAMPLE1", messageId: `${at}.${String(index).padStart(6, "0")}`, messageAt: "2026-12-06T00:00:00.000Z", firstSeenAt: "2026-12-06T00:00:00.000Z", reason: "no-match", provider: "alertmanager", integrationId: "alertmanager-orders", alert: "", preview: "", pending: false }));
  await writeFile(box.files.review, JSON.stringify(review));
  await isRefused(box, { GRAFANA_READ_TOKEN: box.waiting.split(".")[1] }, [box.waiting]);
  const run = box.start();
  await until(() => run.out.includes(`investigated slack C0EXAMPLE1 ${box.waiting}: `) && run.out.includes(`investigated slack C0EXAMPLE1 ${box.missed}: `), () => run.out);
  await run.end();
  assert.equal(box.providers.calls.length, 2);
  assert.equal((await box.rows()).length, 500);
});

test("round 10: the row of an alert whose channel left the config does not stop the next start", CONNECTS, async (t) => {
  const box = await stopped(t, { workspaceId: "T01ABTOKEN" });
  const chat = JSON.parse(await readFile(box.files.config, "utf8"));
  chat.slack.channels[0].id = "C0EXAMPLE2";
  await writeFile(box.files.config, JSON.stringify(chat));
  await writeFile(box.files.review, JSON.stringify({ version: 1, notifications: [] }));
  box.slack.channels = ["C0EXAMPLE2"];
  for (let start = 0; start < 2; start += 1) await (await box.connected()).end();
  assert.deepEqual((await box.rows()).map((row) => [row.channel, row.messageId, row.reason]), [[box.key, box.waiting, "publisher-changed"]]);
  const said = [];
  await runChatIntakeCommand({ positionals: ["review"], flags: box.files, stdout: (line) => said.push(line), env: ENV });
  assert.equal(said.join("").includes("Text withheld"), false, said.join(""));
  assert.equal(said.join("").includes(`- ${box.key} ${box.waiting} `), true, said.join(""));
});

test("round 10: an acknowledged message that no read reached before the stop is triaged once after it, or leaves a gap", CONNECTS, async (t) => {
  for (const late of [true, false]) {
    const box = await world(t);
    const run = await box.connected();
    await until(async () => (await channelRow(box)).readAt && box.slack.calls.some((call) => call.method === "conversations.history"), () => run.out);
    box.slack.plan["conversations.history"] = Array.from({ length: 1000 }, () => ({ status: 500 }));
    const line = await fixture("alertmanager-line");
    const ts = box.slack.nextTs();
    box.slack.announce({ ...line, ts });
    await until(() => box.slack.acks.length === 1, () => run.out);
    assert.deepEqual(Object.keys((await channelRow(box)).awaiting), [ts]);
    await run.end();
    box.slack.plan = {};
    const next = await box.connected();
    // A newer message moves the cursor past it.
    const newer = await box.post(next, "unknown-format");
    await until(async () => (await channelRow(box)).cursor === newer, () => next.out);
    if (late) box.slack.post({ ...line, ts }, { announce: false });
    else box.shift = 120_000;
    await until(async () => (await channelRow(box)).handled.includes(ts), () => next.out);
    await next.end();
    assert.equal(next.out.split(`investigated slack C0EXAMPLE1 ${ts}: `).length - 1, late ? 1 : 0, next.out);
    assert.deepEqual((await channelRow(box)).gaps.map(({ from, to, reason }) => [from, to, reason]), late ? [] : [[ts, ts, "announced-missing"]]);
  }
});

test("round 10: an announced message of which only the mark of a deleted one is left is a gap, whichever comes first", CONNECTS, async (t) => {
  for (const readFirst of [true, false]) {
    const box = await world(t);
    const run = await box.connected();
    const deleted = { type: "message", subtype: "tombstone", hidden: true, text: "This message was deleted." };
    const ts = box.slack.nextTs();
    const announced = { ...await fixture("alertmanager-line"), ts };
    if (readFirst) {
      box.slack.post({ ...deleted, ts }, { announce: false });
      const newer = await box.post(run, "unknown-format");
      await until(async () => (await channelRow(box)).cursor === newer, () => run.out);
      // One that is not announced says nothing.
      assert.deepEqual((await channelRow(box)).gaps, []);
      box.slack.announce(announced);
    } else {
      box.slack.announce(announced);
      await until(() => box.slack.acks.length === 1, () => run.out);
      box.slack.post({ ...deleted, ts }, { announce: false });
    }
    await until(async () => (await channelRow(box)).handled.includes(ts), () => run.out);
    await run.end();
    assert.deepEqual((await channelRow(box)).gaps.map((gap) => [gap.from, gap.to, gap.reason]), [[ts, ts, "announced-missing"]]);
    assert.equal(box.providers.calls.length, 0);
  }
});

test("round 10: every attachment of a message is read", CONNECTS, async (t) => {
  const box = await world(t);
  const run = await box.connected();
  const line = await fixture("alertmanager-line");
  const ids = Array.from({ length: 25 }, (_, index) => `fpattached${String(index).padStart(4, "0")}`);
  const ts = await box.post(run, { ...line, attachments: ids.map((id) => ({ ...line.attachments[0], text: `kafka-sre-alert firing ${id} ${NINE}` })) });
  await until(async () => (await channelRow(box)).cursor === ts, () => run.out);
  await run.end();
  assert.deepEqual((await box.rows()).map((row) => row.alert), ids);
});

test("round 10: a waiting alert that got older than maxAgeHours is settled as unverified without a request", CONNECTS, async (t) => {
  const box = await stopped(t);
  box.shift = 100 * HOUR;
  const run = await box.connected();
  await until(async () => Object.keys((await channelRow(box)).pending).length === 0, () => run.out);
  await run.end();
  assert.deepEqual([box.providers.calls.length, box.reads.length], [0, 0]);
  assert.deepEqual((await box.rows()).map((row) => [row.messageId, row.reason, row.pending]), [[box.waiting, "source-unavailable", false]]);
  // What came while the listener was off is in the gap.
  const { gaps } = await channelRow(box);
  assert.deepEqual([gaps.length, gaps[0].reason, gaps[0].from <= box.missed, gaps[0].to > box.missed], [1, "older-than-limit", true, true]);
});

test("round 10: a stop during the triage of a waiting alert is no unverified alert later, however late the next start is", CONNECTS, async (t) => {
  const box = await stopped(t);
  let run;
  box.onRead = () => run.stop.abort();
  run = box.start();
  await run.done;
  box.onRead = null;
  assert.deepEqual([(await box.stored()).length, Object.keys((await channelRow(box)).pending).length], [1, 1]);
  const reads = box.reads.length;
  box.shift = 100 * HOUR;
  const next = await box.connected();
  await until(async () => Object.keys((await channelRow(box)).pending).length === 0, () => next.out);
  await next.end();
  assert.match(next.out, /duplicate slack .* was already recorded from this message/);
  assert.deepEqual([box.providers.calls.length, box.reads.length, await box.rows()], [1, reads, []]);
});

async function refusesSentence(box) {
  for (const value of ["original", "Check the"]) await isRefused(box, { LOCAL_LLM_API_KEY: value }, [value], /^A fixed part of what chat intake writes contains the value of LOCAL_LLM_API_KEY, and chat intake would write or print it\. Change one of them\.$/);
}

test("round 10: a credential in the sentence that stands for a withheld text refuses the first start", async (t) => {
  await refusesSentence(await world(t));
});

test("round 10: a credential in the sentence that stands for a withheld text refuses the start", CONNECTS, async (t) => {
  const box = await stopped(t);
  await refusesSentence(box);
  await goesOn(box);
});

test("round 10: an integration id that looks like a key stays in the report", CONNECTS, async (t) => {
  const id = "sk-orders-consumer-prod-01";
  const rename = (list, key) => { for (const item of list) if (item[key] === "alertmanager-orders") item[key] = id; };
  const box = await world(t, {
    chat: (chat) => { rename(chat.sources, "integration"); for (const channel of chat.slack.channels) rename(channel.publishers, "integration"); },
    webhooks: (webhooks) => rename(webhooks.integrations, "id"),
  });
  const run = await box.connected();
  await box.post(run, "alertmanager-line");
  await run.end();
  assert.match(run.out, /investigated slack C0EXAMPLE1 \S+: sk-orders-consumer-prod-01 /);
  const [report] = await box.reports();
  const markdown = await readFile(path.join(box.files.outbox, "webhooks", report), "utf8");
  assert.equal(markdown.includes(`Provider: alertmanager. Integration: ${id}. Provider status: firing.`), true, markdown);
});

test("round 10: a configured value in an integration id is found in the text as a whole", () => {
  const id = "sk-orders-consumer-prod-01";
  const { claim, unsafe } = chatExit(["sk-orders"]).triage;
  assert.equal(claim(`Claim: a. Integration: ${id}.`, "Claim: a. Integration: id."), "Claim: Text withheld because it may contain a credential.");
  assert.equal(unsafe(`Integration: ${id}.`), true);
});

// ---- the harness's own sentence, copied by a text from outside --------------------------

test("round 11: a text from outside that copies the integration sentence is withheld, and the sentence of the harness stays", { ...CONNECTS, timeout: 120_000 }, async (t) => {
  const mark = "zq7copied";
  const forms = {
    hooks: `hooks.slack.com/services/T000/B000/${mark}`,
    outlook: `outlook.office.com/webhook/${mark}`,
    webhook: `webhook.office.com/webhookb2/${mark}`,
    "sk-": `sk-${mark}0123456789abcdef`,
    glsa: `glsa_${mark}0123456789abcdef`,
    glc: `glc_${mark}0123456789abcdef`,
    ghp: `ghp_${mark}0123456789abcdefghij`,
    xoxe: `xoxe-${mark}`,
    bearer: `bearer ${mark}`,
    basic: `basic name:${mark}`,
    password: `password=${mark}`,
    wss: `wss://demo.example.com/${mark}`,
    https: `https://name:${mark}@demo.example.com`,
  };
  for (const [id, form] of Object.entries(forms)) {
    const said = `Integration: ${form}`;
    const rename = (list, key) => { for (const item of list) if (item[key] === "alertmanager-orders") item[key] = id; };
    const box = await world(t, {
      chat: (chat) => { rename(chat.sources, "integration"); for (const channel of chat.slack.channels) rename(channel.publishers, "integration"); },
      webhooks: (webhooks) => rename(webhooks.integrations, "id"),
    });
    const run = await box.connected({ execImpl: async (command, args) => {
      const status = { phase: "Running", containerStatuses: [{ name: "kafka", ready: false, restartCount: 7, state: { waiting: { reason: "CrashLoopBackOff" } } }] };
      const items = args.includes("pods") ? [{ metadata: { name: `demo-${said}` }, status }]
        : args.includes("events") ? [
          { type: "Warning", reason: "Failed", message: said, involvedObject: { name: "demo-0" } },
          { type: "Warning", reason: "BackOff", message: "Back-off", involvedObject: { name: `demo-${said}` } },
        ] : [{ metadata: { name: "demo" }, status: { conditions: [{ type: "Ready", status: "False", reason: "NotReady" }] } }];
      return { stdout: JSON.stringify({ items }) };
    } });
    await postAlerts(box, run, "alertmanager", [
      { annotations: { summary: said, description: "Lag is high" } },
      { annotations: { summary: "Lag is high", description: said } },
      { labels: { alertname: said }, annotations: { summary: "Lag is high" } },
      { annotations: { summary: "Lag is high" } },
    ]);
    await run.end();
    const markdown = await markdownOf(box);
    const about = `${id}\n${markdown}`;
    assert.equal(markdown.split(`Provider: alertmanager. Integration: ${id}. Provider status: firing.`).length - 1, 4, about);
    assert.equal(markdown.split(`Claim: ${WITHHELD} Lag is high. Provider: `).length - 1, 1, about);
    assert.equal(markdown.split(`Claim: Lag is high ${WITHHELD} Provider: `).length - 1, 1, about);
    assert.equal(markdown.split(`Alert name: ${WITHHELD} Claim: Lag is high. Provider: `).length - 1, 1, about);
    // Each line is under Observed and under Findings of the four reports.
    for (const line of [
      "- Warning Failed on demo-0: Text withheld because it may contain a credential. Read it in the cluster.\n",
      "- Warning BackOff on (name withheld): Back-off\n",
      "- Pod (name withheld) phase Running, not ready: kafka CrashLoopBackOff restarts 7\n",
    ]) assert.equal(markdown.split(line).length - 1, 8, about);
    for (const text of await everything(box)) assert.equal(text.includes(mark), false, `${id}\n${text.slice(0, 2_000)}`);
  }
});

test("round 11: a configured value that goes from a claim into the sentence of the harness is withheld with the whole text", CONNECTS, async (t) => {
  // The second one is only there after the wide letters were read as ordinary ones, and it
  // goes on into the integration id.
  for (const [value, summary] of [["tail end. Provider: aler", "Lag tail end"], ["tail end. Provider: alertmanager. Integration: alertmanager-ord", "Lag tail \uff45\uff4e\uff44"]]) {
    const box = await world(t);
    const run = box.start({}, { ...ENV, LOCAL_LLM_API_KEY: value });
    await until(() => run.out.includes("Connected to Slack."), () => run.out);
    await postAlerts(box, run, "alertmanager", [{ annotations: { summary } }]);
    await run.end();
    const markdown = await markdownOf(box);
    assert.equal(markdown.includes("## What was reported\n\nText withheld because it may contain a credential.\n"), true, markdown);
    assert.equal(markdown.includes("- Kafka demo version 4.0.0"), true, markdown);
    for (const text of await everything(box)) assert.equal(text.includes(value) || text.includes(summary), false, text.slice(0, 500));
  }
});

test("round 11: two announced messages whose writes overlap are each acknowledged after their id is on disk, and triaged once or a gap after a stop", CONNECTS, async (t) => {
  for (const kept of [true, false]) {
    const box = await world(t);
    const run = await box.connected();
    await until(async () => (await channelRow(box)).readAt && box.slack.calls.some((call) => call.method === "conversations.history"), () => run.out);
    // No read gets through before the stop.
    box.slack.plan["conversations.history"] = Array.from({ length: 1000 }, () => ({ status: 500 }));
    const messages = [];
    for (const name of ["alertmanager-line", "grafana-line"]) messages.push({ ...await fixture(name), ts: box.slack.nextTs() });
    const write = holdCall(t, "rename", (from, to) => path.basename(String(to)) === path.basename(box.files.cursors));
    const first = box.slack.announce(messages[0]);
    assert.equal(await write.arrived, true);
    const second = box.slack.announce(messages[1]);
    await sleepFor(150);
    // The first write is held back, and the second one waits for it.
    assert.deepEqual([box.slack.acks, (await channelRow(box)).awaiting], [[], {}]);
    // What is on disk at the moment of each acknowledgement.
    const onDisk = {};
    const push = box.slack.acks.push.bind(box.slack.acks);
    box.slack.acks.push = (id) => {
      onDisk[id] = Object.keys(Object.values(JSON.parse(readFileSync(box.files.cursors, "utf8")).channels)[0].awaiting);
      return push(id);
    };
    write.release();
    await until(() => box.slack.acks.length === 2, () => run.out);
    await run.end();
    write.restore();
    assert.deepEqual([...box.slack.acks], [first, second]);
    assert.equal(onDisk[first].includes(messages[0].ts), true);
    assert.equal(onDisk[second].includes(messages[1].ts), true);
    assert.deepEqual(Object.keys((await channelRow(box)).awaiting).sort(), messages.map(({ ts }) => ts));
    assert.equal(box.providers.calls.length, 0);
    box.slack.plan = {};
    // The second message was deleted meanwhile, or both are there.
    for (const message of kept ? messages : messages.slice(0, 1)) box.slack.post(message, { announce: false });
    box.shift = 120_000;
    const next = await box.connected();
    await until(async () => messages.every(({ ts }) => next.out.includes(ts)) && Object.keys((await channelRow(box)).awaiting).length === 0, () => next.out);
    await next.end();
    const times = messages.map(({ ts }) => next.out.split(`investigated slack C0EXAMPLE1 ${ts}: `).length - 1);
    assert.deepEqual(times, kept ? [1, 1] : [1, 0], next.out);
    assert.deepEqual((await channelRow(box)).gaps.map(({ from, to, reason }) => [from, to, reason]), kept ? [] : [[messages[1].ts, messages[1].ts, "announced-missing"]]);
    assert.equal((await box.reports()).length, kept ? 2 : 1);
  }
});
