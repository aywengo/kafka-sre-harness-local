import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import { access, chmod, mkdir, mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import http from "node:http";
import https from "node:https";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { alertReports, claimReports, mockRegistry } from "./alert-reports.mjs";
import { fileURLToPath } from "node:url";
import { addAgentNote } from "../src/memory.mjs";
import { triage } from "../src/triage.mjs";
import {
  LAG_UNVERIFIED,
  alertPlaybook,
  formatLookup,
  handleWebhookRequest,
  loadWebhookConfig,
  lookupOccurrences,
  parseWebhookConfig,
  trustedOccurrence,
  postSignedDelivery,
  runWebhookCommand,
  signGrafana,
  signPagerDuty,
  startWebhookServer,
} from "../src/webhooks.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const NOW = new Date("2026-12-21T09:00:00.000Z");
const STAMP = String(Math.floor(NOW.getTime() / 1000));
const SECRETS = {
  GRAFANA_WEBHOOK_SECRET: "test-grafana-secret",
  PAGERDUTY_WEBHOOK_SECRET: "test-pagerduty-secret",
  ALERTMANAGER_WEBHOOK_TOKEN: "test-alertmanager-token",
};
const MARKER = "RAWMARKER-do-not-log";
const CLUSTERS = {
  environments: [
    { name: "demo", trust: "read-only", kubeContext: "kind-strimzi", namespace: "kafka", kafka: "demo" },
    { name: "lab", trust: "read-only", kubeContext: "kind-lab", namespace: "kafka", kafka: "lab" },
  ],
};

const KAFKA = {
  items: [{
    metadata: { name: "demo" },
    status: { kafkaVersion: "4.0.0", conditions: [{ type: "Ready", status: "True" }] },
  }],
};
const PODS = {
  items: [{
    metadata: { name: "demo-broker-0" },
    status: { phase: "Running", containerStatuses: [{ name: "kafka", ready: true, restartCount: 0 }] },
  }],
};

function fixturePath(name) {
  return path.join(root, "fixtures", "webhooks", name);
}

async function fixture(name) {
  return readFile(fixturePath(name));
}

function grafanaHeaders(body, timestamp = STAMP, secret = SECRETS.GRAFANA_WEBHOOK_SECRET) {
  return {
    "X-Grafana-Alerting-Signature": signGrafana(secret, timestamp, body),
    "X-Grafana-Alerting-Signature-Timestamp": timestamp,
  };
}

function pagerDutyHeaders(body, secret = SECRETS.PAGERDUTY_WEBHOOK_SECRET, extra = "") {
  const good = signPagerDuty(secret, body);
  return { "X-PagerDuty-Signature": extra ? `${extra},v1=${good}` : `v1=${good}` };
}

function bearerHeaders(token = SECRETS.ALERTMANAGER_WEBHOOK_TOKEN) {
  return { authorization: `Bearer ${token}` };
}

function kubeOk(command, args) {
  const joined = args.join(" ");
  if (command !== "kubectl") throw new Error(`refused ${command}`);
  if (/\b(delete|apply|exec|patch|replace|create|scale)\b/.test(joined)) throw new Error(`refused ${joined}`);
  if (args.includes("pods")) return JSON.stringify(PODS);
  if (args.includes("events")) return JSON.stringify({ items: [] });
  if (args.includes("kafka")) return JSON.stringify(KAFKA);
  throw new Error(`unexpected kubectl ${joined}`);
}

async function harness(options = {}) {
  const dir = options.dir ?? await mkdtemp(path.join(tmpdir(), "kafka-sre-webhooks-"));
  const calls = [];
  const fetches = [];
  const logs = [];
  const seen = [];
  const runtime = {
    config: options.config,
    clusterConfig: options.clusterConfig ?? CLUSTERS,
    stateFile: options.stateFile ?? path.join(dir, "webhooks.json"),
    outbox: options.outbox ?? path.join(dir, "outbox"),
    env: options.env ?? SECRETS,
    now: () => options.now ?? NOW,
    execImpl: async (command, args) => {
      calls.push([command, ...args]);
      return { stdout: kubeOk(command, args) };
    },
    fetchImpl: async () => {
      fetches.push("called");
      throw new Error("The webhook receiver does not fetch URLs.");
    },
    logger: (fields) => logs.push(fields),
    triage: async (incident, incidentOptions) => {
      seen.push({ incident, noLlm: incidentOptions.noLlm, probeRegistry: incidentOptions.probeRegistry, cite: incidentOptions.cite });
      return triage(incident, incidentOptions);
    },
  };
  return { dir, calls, fetches, logs, seen, runtime };
}

function deliver(runtime, provider, id, body, headers, extra = {}) {
  return handleWebhookRequest({
    method: extra.method ?? "POST",
    path: extra.path ?? `/webhooks/${provider}/${id}`,
    headers,
    body: Buffer.isBuffer(body) ? body : Buffer.from(body),
    oversized: extra.oversized === true,
    encrypted: extra.encrypted === true,
  }, runtime);
}

function assertNoSecrets(text, label) {
  for (const secret of [MARKER, ...Object.values(SECRETS), "http://", "https://", "gpt-4"]) {
    assert.equal(text.includes(secret), false, `${label} contains ${secret}`);
  }
}

function assertGetsOnly(calls) {
  for (const call of calls) {
    assert.equal(call[0], "kubectl");
    assert.equal(call.includes("get"), true, call.join(" "));
    assert.equal(call.includes("--context"), true);
    assert.equal(call[call.indexOf("--context") + 1], "kind-strimzi");
    assert.equal(call[call.indexOf("-n") + 1], "kafka");
    for (const banned of ["delete", "apply", "exec", "patch", "kube-system", "kind-lab", "prod"]) {
      assert.equal(call.includes(banned), false, call.join(" "));
    }
  }
}

async function reportsOf(outbox) {
  const dir = path.join(outbox, "webhooks");
  try {
    return (await readdir(dir)).filter((name) => name.endsWith(".md"));
  } catch (error) {
    if (error.code === "ENOENT") return [];
    throw error;
  }
}

async function exampleConfig() {
  return loadWebhookConfig(path.join(root, "config", "webhooks.example.json"));
}

test("the example receiver is off, and an enabled Alertmanager config refuses a clear port", async () => {
  const config = await exampleConfig();
  assert.equal(config.enabled, false);
  assert.equal(config.host, "127.0.0.1");
  assert.equal(config.port, 8788);
  assert.equal(config.tls.certFile, "config/certs/webhook.pem");
  assert.equal(config.tls.keyFile, "config/certs/webhook.key");
  assert.equal(config.integrations.map((item) => item.provider).join(","), "grafana,pagerduty,alertmanager");
  const enabled = structuredClone(config);
  enabled.enabled = true;
  assert.equal(parseWebhookConfig(enabled).tls.certFile, "config/certs/webhook.pem");
  const clear = structuredClone(enabled);
  clear.tls = { certFile: "", keyFile: "" };
  assert.throws(() => parseWebhookConfig(clear), /Alertmanager authentication requires HTTPS/);
  assert.throws(() => parseWebhookConfig({ ...enabled, port: 4173, tls: { certFile: "a.pem", keyFile: "a.key" } }), /4173/);
  assert.throws(() => parseWebhookConfig({ ...enabled, host: "0.0.0.0", tls: { certFile: "a.pem", keyFile: "a.key" } }), /127\.0\.0\.1/);
  assert.throws(() => parseWebhookConfig({
    enabled: true,
    host: "127.0.0.1",
    port: 8788,
    integrations: [{ id: "pagerduty-orders", provider: "pagerduty", secretEnv: "PAGERDUTY_WEBHOOK_SECRET", rules: [{ serviceIds: [], cluster: "demo", namespace: "kafka" }] }],
  }), /serviceIds/);
});

test("a missing config and a disabled config leave the receiver off", async () => {
  let missingOut = "";
  const missing = await runWebhookCommand({
    positionals: ["serve"],
    flags: { config: path.join(root, "config", "no-such-webhooks.json") },
    stdout: (text) => { missingOut += text; },
    stderr: () => {},
    env: {},
    loadClusters: async () => { throw new Error("clusters were loaded"); },
  });
  assert.equal(missing, 0);
  assert.match(missingOut, /Webhook receiver is off/);
  let disabledOut = "";
  const disabled = await runWebhookCommand({
    positionals: ["serve"],
    flags: { config: path.join(root, "config", "webhooks.example.json") },
    stdout: (text) => { disabledOut += text; },
    stderr: () => {},
    env: {},
    loadClusters: async () => { throw new Error("clusters were loaded"); },
  });
  assert.equal(disabled, 0);
  assert.match(disabledOut, /Webhook receiver is off/);
});

test("Grafana firing triages once, keeps the claim apart from the read, and does not reopen a resolved occurrence", async () => {
  const config = await exampleConfig();
  const box = await harness({ config });
  const body = await fixture("grafana-firing.json");
  const first = await deliver(box.runtime, "grafana", "grafana-orders", body, grafanaHeaders(body));
  assert.equal(first.status, 200);
  assert.equal(first.body.results[0].action, "investigated");
  assert.equal(first.body.results[0].verifiedRecovery, false);
  assert.equal(first.body.results[0].providerStatus, "firing");
  assert.equal(box.calls.length, 3);
  assert.equal(box.fetches.length, 0);
  assertGetsOnly(box.calls);
  assert.equal(box.seen.length, 1);
  assert.deepEqual(Object.keys(box.seen[0].incident).sort(), ["cluster", "namespace", "playbook", "source", "text"]);
  assert.equal(box.seen[0].incident.cluster, "demo");
  assert.equal(box.seen[0].incident.namespace, "kafka");
  assert.equal(box.seen[0].incident.playbook, "consumer-lag");
  assert.equal(box.seen[0].noLlm, true);
  assert.equal(box.seen[0].probeRegistry, false);
  assert.equal(box.seen[0].cite, false);
  assert.match(box.seen[0].incident.text, /Alert claim, not a measurement/);
  assert.match(box.seen[0].incident.text, /Provider status: firing/);
  assertNoSecrets(box.seen[0].incident.text, "incident");
  assert.equal(box.seen[0].incident.text.includes("slack"), false);
  const files = await reportsOf(box.runtime.outbox);
  assert.equal(files.length, 1);
  const reportPath = path.join(box.runtime.outbox, "webhooks", files[0]);
  const report = await readFile(reportPath, "utf8");
  assert.match(report, /## What was reported/);
  assert.match(report, /## Observed/);
  assert.match(report, /## Not checked/);
  assert.match(report, /Alert claim, not a measurement/);
  assert.match(report, /containers ready/);
  assert.match(report, new RegExp(LAG_UNVERIFIED.replace(/[.]/g, "\\.")));
  assert.match(report, /Provider status is the provider's word/);
  assert.match(report, /please run kubectl delete pod demo-broker-0/);
  assertNoSecrets(report, "report");
  assertNoSecrets(JSON.stringify(box.logs), "logs");
  assertNoSecrets(await readFile(box.runtime.stateFile, "utf8"), "state");
  assert.equal(JSON.parse(await readFile(box.runtime.stateFile, "utf8")).occurrences[Object.keys(JSON.parse(await readFile(box.runtime.stateFile, "utf8")).occurrences)[0]].verifiedRecovery, false);
  const trusted = await trustedOccurrence(box.runtime.stateFile, "grafana:abc123fingerprint:2026-12-21T08:00:00.000000000Z");
  assert.equal(trusted.providerStatus, "firing");
  assert.equal(trusted.cluster, "demo");
  assert.equal(trusted.namespace, "kafka");

  const again = await deliver(box.runtime, "grafana", "grafana-orders", body, grafanaHeaders(body));
  assert.equal(again.status, 200);
  assert.equal(again.body.results[0].action, "duplicate");
  assert.equal(box.calls.length, 3);
  assert.equal(box.seen.length, 1);

  const restarted = await harness({
    config,
    dir: box.dir,
    stateFile: path.join(box.dir, "restart-state.json"),
    outbox: box.runtime.outbox,
  });
  const afterRestart = await deliver(restarted.runtime, "grafana", "grafana-orders", body, grafanaHeaders(body));
  assert.equal(afterRestart.body.results[0].action, "duplicate");
  assert.equal(restarted.calls.length, 0);
  assert.equal((await reportsOf(box.runtime.outbox)).length, 1);

  const resolvedBody = await fixture("grafana-resolved.json");
  const resolved = await deliver(box.runtime, "grafana", "grafana-orders", resolvedBody, grafanaHeaders(resolvedBody));
  assert.equal(resolved.status, 200);
  assert.equal(resolved.body.results[0].action, "recorded");
  assert.equal(resolved.body.results[0].providerStatus, "resolved");
  assert.equal(resolved.body.results[0].verifiedRecovery, false);
  assert.equal(box.calls.length, 3);
  assert.equal(await readFile(reportPath, "utf8"), report);

  const late = await deliver(box.runtime, "grafana", "grafana-orders", body, grafanaHeaders(body));
  assert.equal(late.status, 200);
  assert.equal(late.body.results[0].action, "late");
  assert.equal(late.body.results[0].providerStatus, "resolved");
  assert.equal(box.calls.length, 3);
  assert.equal(await readFile(reportPath, "utf8"), report);

  const freshBody = await fixture("grafana-firing-again.json");
  const fresh = await deliver(box.runtime, "grafana", "grafana-orders", freshBody, grafanaHeaders(freshBody));
  assert.equal(fresh.body.results[0].action, "investigated");
  assert.equal(box.calls.length, 6);
  assert.equal((await reportsOf(box.runtime.outbox)).length, 2);
  const found = await lookupOccurrences(box.runtime.stateFile, "grafana", "abc123fingerprint");
  const printed = formatLookup("grafana", "abc123fingerprint", found);
  assert.match(printed, /2 occurrence/);
  assert.match(printed, /incident: grafana:abc123fingerprint:2026-12-21T08:00:00\.000000000Z/);
  assert.match(printed, /provider status: resolved/);
  assert.match(printed, /provider status: firing/);
  assert.match(printed, /verified recovery: no/g);
  assert.equal(printed.includes("verified recovery: yes"), false);
});

test("alert playbooks prefer the named symptom and ignore unrelated words", () => {
  assert.equal(alertPlaybook("KafkaBrokerDown", "Consumer lag rising"), "pod-not-ready");
  assert.equal(alertPlaybook("", "Under-replicated partitions"), "strimzi-health");
  assert.equal(alertPlaybook("Other", "Broker is down"), "pod-not-ready");
  assert.equal(alertPlaybook("", "Group lag is climbing"), "consumer-lag");
  assert.equal(alertPlaybook("KafkaHealthy", "No lag"), "none");
  assert.equal(alertPlaybook("Other", "Broker 3 is down."), "pod-not-ready");
  assert.equal(alertPlaybook("Other", "Pods healthy, consumer lag rising."), "consumer-lag");
  assert.equal(alertPlaybook("KafkaBrokerDown", "No brokers down and consumer lag rising"), "consumer-lag");
  assert.equal(alertPlaybook("KafkaConsumerLag", "Consumer lag: 0"), "none");
  assert.equal(alertPlaybook("Other", "Consumer lag: 0 and broker down"), "pod-not-ready");
  assert.equal(alertPlaybook("Other", "Under-replicated partitions: 2 and no consumer lag"), "strimzi-health");
  assert.equal(alertPlaybook("Other", "Consumer lag: 0.5"), "consumer-lag");
  assert.equal(alertPlaybook("kafkaconsumerlag", "Group behind."), "consumer-lag");
  assert.equal(alertPlaybook("Other", "CoNsUmEr  LaG rising."), "consumer-lag");
  assert.equal(alertPlaybook("Other", "Broker pod is not ready."), "pod-not-ready");
  assert.equal(alertPlaybook("Other", "Under-replicated partitions 0 and 1 detected."), "strimzi-health");
  assert.equal(alertPlaybook("Other", "Consumer lag rising and broker down."), "pod-not-ready");
  for (const claim of ["feature flag", "Network lag.", "Consumer lag is zero.", "0 under-replicated partitions.", "No brokers are down."]) {
    assert.equal(alertPlaybook("Other", claim), "none", claim);
  }
});

for (const [name, description, playbook, suffix = ""] of alertReports) {
  for (const provider of ["grafana", "alertmanager"]) {
    const source = provider === "grafana" ? "Grafana" : "Alertmanager";
    test(`${source} reports ${playbook} for ${name} with one sentence ending`, async () => {
      const box = await harness({ config: await exampleConfig() });
      const payload = JSON.parse(await fixture(`${provider}-firing.json`));
      payload.alerts[0].labels.alertname = name;
      payload.alerts[0].annotations = { description };
      const body = Buffer.from(JSON.stringify(payload));
      const headers = provider === "grafana" ? grafanaHeaders(body) : bearerHeaders();
      await deliver(box.runtime, provider, `${provider}-orders`, body, headers, { encrypted: true });
      const [file] = await reportsOf(box.runtime.outbox);
      const report = await readFile(path.join(box.runtime.outbox, "webhooks", file), "utf8");
      assert.ok(report.includes(`Playbook: ${playbook}\n`));
      assert.ok(report.includes(`Claim: ${description}${suffix} Provider:`));
      assert.equal(report.includes(LAG_UNVERIFIED), playbook === "consumer-lag");
      if (playbook === "none") assert.doesNotMatch(report, /Broker under-replication was not counted/);
      assert.equal(box.calls.length, 3);
      assertGetsOnly(box.calls);
      assert.equal(box.fetches.length, 0);
    });
  }
}

test("alert words that name a registry do not select a playbook or a fetch", async (t) => {
  const registry = await mockRegistry(t);
  const clusterConfig = structuredClone(CLUSTERS);
  clusterConfig.environments.find((env) => env.name === "demo").schemaRegistryUrl = registry.url;
  const box = await harness({ config: await exampleConfig(), clusterConfig });
  box.runtime.fetchImpl = (url, options) => {
    box.fetches.push(url);
    if (url.origin !== registry.url) throw new Error("Unexpected destination");
    return fetch(url, options);
  };
  const body = await fixture("grafana-schema-words.json");
  const result = await deliver(box.runtime, "grafana", "grafana-orders", body, grafanaHeaders(body));
  assert.equal(result.status, 200);
  assert.equal(result.body.results[0].action, "investigated");
  assert.equal(box.seen[0].incident.playbook, "none");
  assert.match(box.seen[0].incident.text, /schema subject compatibility/);
  const [file] = await reportsOf(box.runtime.outbox);
  assert.match(await readFile(path.join(box.runtime.outbox, "webhooks", file), "utf8"), /^Playbook: none$/m);
  assert.equal(box.seen[0].probeRegistry, false);
  assert.deepEqual(registry.requests, []);
  assert.equal(box.fetches.length, 0);
  assert.equal(box.calls.length, 3);
  assertGetsOnly(box.calls);
});

test("two rules that name one target investigate once, and an empty label rule matches every alert", async () => {
  const config = await exampleConfig();
  const agreed = structuredClone(config);
  agreed.integrations[0].rules = [
    { labels: { service: "orders" }, cluster: "demo", namespace: "kafka" },
    { labels: { alertname: "KafkaConsumerLag" }, cluster: "demo", namespace: "kafka" },
  ];
  const box = await harness({ config: agreed });
  const body = await fixture("grafana-firing.json");
  const result = await deliver(box.runtime, "grafana", "grafana-orders", body, grafanaHeaders(body));
  assert.equal(result.body.results[0].action, "investigated");
  assert.equal(box.calls.length, 3);

  const open = structuredClone(config);
  open.integrations[0].rules = [{ labels: {}, cluster: "demo", namespace: "kafka" }];
  const all = await harness({ config: open });
  const billing = await fixture("grafana-nomatch.json");
  const matched = await deliver(all.runtime, "grafana", "grafana-orders", billing, grafanaHeaders(billing));
  assert.equal(matched.body.results[0].action, "investigated");
  assert.equal(all.calls.length, 3);
});

test("retries in parallel still produce one report", async () => {
  const config = await exampleConfig();
  const box = await harness({ config });
  const body = await fixture("grafana-firing.json");
  const headers = grafanaHeaders(body);
  const [left, right] = await Promise.all([
    deliver(box.runtime, "grafana", "grafana-orders", body, headers),
    deliver(box.runtime, "grafana", "grafana-orders", body, headers),
  ]);
  const actions = [left.body.results[0].action, right.body.results[0].action].sort();
  assert.deepEqual(actions, ["duplicate", "investigated"]);
  assert.equal(box.calls.length, 3);
  assert.equal((await reportsOf(box.runtime.outbox)).length, 1);
});

test("bad signatures, stale timestamps, malformed bodies, and oversized bodies do not read a cluster", async () => {
  const config = await exampleConfig();
  const box = await harness({ config });
  const body = await fixture("grafana-firing.json");
  const bad = await deliver(box.runtime, "grafana", "grafana-orders", body, grafanaHeaders(body, STAMP, "other-secret"));
  assert.equal(bad.status, 401);
  assert.equal(bad.body.reason, "unauthorized");
  const missing = await deliver(box.runtime, "grafana", "grafana-orders", body, { "X-Grafana-Alerting-Signature": signGrafana(SECRETS.GRAFANA_WEBHOOK_SECRET, STAMP, body) });
  assert.equal(missing.status, 401);
  const stale = await deliver(box.runtime, "grafana", "grafana-orders", body, grafanaHeaders(body, "1000000000"));
  assert.equal(stale.status, 401);
  assert.equal(stale.body.reason, "stale-timestamp");
  const broken = await fixture("malformed.txt");
  const malformed = await deliver(box.runtime, "grafana", "grafana-orders", broken, grafanaHeaders(broken));
  assert.equal(malformed.status, 400);
  assert.equal(malformed.body.reason, "malformed");
  const alerts = Array.from({ length: 51 }, (_, index) => ({
    status: "firing",
    labels: { alertname: "KafkaConsumerLag", service: "orders" },
    annotations: { summary: "orders-group lag is climbing" },
    startsAt: "2026-12-21T08:00:00.000Z",
    fingerprint: `fingerprint${String(index).padStart(4, "0")}xx`,
  }));
  const crowd = Buffer.from(JSON.stringify({ alerts, truncatedAlerts: 0 }));
  const tooMany = await deliver(box.runtime, "grafana", "grafana-orders", crowd, grafanaHeaders(crowd));
  assert.equal(tooMany.status, 400);
  const odd = Buffer.from(JSON.stringify({ alerts: [{ status: "firing", labels: { service: "orders" }, fingerprint: "fingerprintodd01", startsAt: "2026-12-21T08:00:00.000Z" }], truncatedAlerts: "many" }));
  const badTruncation = await deliver(box.runtime, "grafana", "grafana-orders", odd, grafanaHeaders(odd));
  assert.equal(badTruncation.status, 400);
  const pager = await fixture("pagerduty-triggered.json");
  const badPager = await deliver(box.runtime, "pagerduty", "pagerduty-orders", pager, { "X-PagerDuty-Signature": `v1=${"ab".repeat(32)}` });
  assert.equal(badPager.status, 401);
  const rotated = await deliver(box.runtime, "pagerduty", "pagerduty-orders", pager, pagerDutyHeaders(pager, SECRETS.PAGERDUTY_WEBHOOK_SECRET, `v1=${"cd".repeat(32)}`));
  assert.equal(rotated.status, 200);
  assert.equal(rotated.body.results[0].action, "investigated");
  const clear = await deliver(box.runtime, "alertmanager", "alertmanager-orders", body, bearerHeaders(), { encrypted: false });
  assert.equal(clear.status, 401);
  assert.equal(clear.body.reason, "not-https");
  const wrongBearer = await deliver(box.runtime, "alertmanager", "alertmanager-orders", body, bearerHeaders("wrong-token"), { encrypted: true });
  assert.equal(wrongBearer.status, 401);
  assert.equal(wrongBearer.body.reason, "unauthorized");
  assert.equal(box.calls.length, 3);
  assertGetsOnly(box.calls);
  assertNoSecrets(JSON.stringify(box.logs), "logs");
});

test("an oversized body is refused before authentication and is not kept", async () => {
  const config = structuredClone(await exampleConfig());
  config.maxBodyBytes = 2048;
  config.port = 0;
  const box = await harness({ config });
  const server = await startWebhookServer(config, box.runtime, null);
  try {
    const port = server.address().port;
    const payload = Buffer.from(`{"marker":"${MARKER}","pad":"${"x".repeat(3000)}"}`);
    const status = await new Promise((resolve, reject) => {
      const req = http.request({ host: "127.0.0.1", port, method: "POST", path: "/webhooks/grafana/grafana-orders" }, (res) => {
        const chunks = [];
        res.on("data", (chunk) => chunks.push(chunk));
        res.on("end", () => resolve({ status: res.statusCode, body: Buffer.concat(chunks).toString("utf8") }));
      });
      req.on("error", reject);
      req.end(payload);
    });
    assert.equal(status.status, 413);
    assert.equal(status.body.includes(MARKER), false);
    assert.equal(box.calls.length, 0);
    assert.equal(JSON.stringify(box.logs).includes(MARKER), false);
    await assert.rejects(() => access(box.runtime.stateFile), (error) => error.code === "ENOENT");
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
});

test("mapping misses, mixed groups, and truncated groups stay inside the local rules", async () => {
  const config = await exampleConfig();
  const box = await harness({ config });
  const none = await fixture("grafana-nomatch.json");
  const missed = await deliver(box.runtime, "grafana", "grafana-orders", none, grafanaHeaders(none));
  assert.equal(missed.status, 422);
  assert.equal(missed.body.results[0].reason, "no-match");
  const both = await fixture("grafana-ambiguous.json");
  const ambiguous = await deliver(box.runtime, "grafana", "grafana-orders", both, grafanaHeaders(both));
  assert.equal(ambiguous.status, 422);
  assert.equal(ambiguous.body.results[0].reason, "ambiguous");
  assert.equal(box.calls.length, 0);

  const unknown = structuredClone(config);
  unknown.integrations[0].rules = [{ labels: { service: "orders" }, cluster: "missing", namespace: "kafka" }];
  const unknownBox = await harness({ config: unknown });
  const firing = await fixture("grafana-firing.json");
  const unknownResult = await deliver(unknownBox.runtime, "grafana", "grafana-orders", firing, grafanaHeaders(firing));
  assert.equal(unknownResult.status, 422);
  assert.equal(unknownResult.body.results[0].reason, "unknown-cluster");
  assert.equal(unknownBox.calls.length, 0);

  const elsewhere = structuredClone(config);
  elsewhere.integrations[0].rules = [{ labels: { service: "orders" }, cluster: "demo", namespace: "other" }];
  const elsewhereBox = await harness({ config: elsewhere });
  const namespaceResult = await deliver(elsewhereBox.runtime, "grafana", "grafana-orders", firing, grafanaHeaders(firing));
  assert.equal(namespaceResult.status, 422);
  assert.equal(namespaceResult.body.results[0].reason, "namespace-not-configured");
  assert.equal(elsewhereBox.calls.length, 0);

  const partial = await fixture("grafana-partial.json");
  const part = await deliver(box.runtime, "grafana", "grafana-orders", partial, grafanaHeaders(partial));
  assert.equal(part.status, 200);
  assert.deepEqual(part.body.results.map((item) => item.action), ["investigated", "rejected"]);
  assert.equal(part.body.results[1].reason, "no-match");
  assert.equal(box.calls.length, 3);
  assert.equal(JSON.stringify(part.body).includes(MARKER), false);
  assert.equal(JSON.stringify(part.body).includes("billing lag"), false);

  const mixed = await fixture("grafana-mixed.json");
  const mix = await deliver(box.runtime, "grafana", "grafana-orders", mixed, grafanaHeaders(mixed));
  assert.equal(mix.status, 200);
  assert.deepEqual(mix.body.results.map((item) => item.action), ["investigated", "recorded"]);
  assert.equal(box.calls.length, 6);

  const truncatedBody = await fixture("grafana-truncated.json");
  const truncated = await deliver(box.runtime, "grafana", "grafana-orders", truncatedBody, grafanaHeaders(truncatedBody));
  assert.equal(truncated.body.results[0].action, "investigated");
  assert.equal(truncated.body.results[0].truncated, true);
  const files = await reportsOf(box.runtime.outbox);
  const joined = (await Promise.all(files.map((name) => readFile(path.join(box.runtime.outbox, "webhooks", name), "utf8")))).join("\n");
  assert.match(joined, /truncated this group \(2 omitted\)/);
  assert.match(joined, /Omitted alerts were not fetched/);
  const quiet = Buffer.from(truncatedBody.toString("utf8").replace("\"truncatedAlerts\": 2", "\"truncatedAlerts\": 0"));
  const second = await deliver(box.runtime, "grafana", "grafana-orders", quiet, grafanaHeaders(quiet));
  assert.equal(second.body.results[0].action, "duplicate");
  assert.equal(second.body.results[0].truncated, true);
  const found = await lookupOccurrences(box.runtime.stateFile, "grafana", "fingerprinttruncated");
  assert.equal(found[0].truncated, true);
  assert.equal(box.calls.length, 9);
  assertGetsOnly(box.calls);
});

for (const [name, title, playbook, suffix = ""] of claimReports) {
  test(`PagerDuty reports ${playbook} for ${name}`, async () => {
    const box = await harness({ config: await exampleConfig() });
    const payload = JSON.parse(await fixture("pagerduty-triggered.json"));
    payload.event.data.title = title;
    const body = Buffer.from(JSON.stringify(payload));
    await deliver(box.runtime, "pagerduty", "pagerduty-orders", body, pagerDutyHeaders(body));
    const [file] = await reportsOf(box.runtime.outbox);
    const report = await readFile(path.join(box.runtime.outbox, "webhooks", file), "utf8");
    assert.ok(report.includes(`Playbook: ${playbook}\n`));
    assert.ok(report.includes(`Claim: ${title}${suffix} Provider:`));
    assert.equal(report.includes(LAG_UNVERIFIED), playbook === "consumer-lag");
    assert.equal(box.calls.length, 3);
    assertGetsOnly(box.calls);
    assert.equal(box.fetches.length, 0);
  });
}

test("PagerDuty starts triage on trigger, records ack and resolve, and a new incident can start again", async () => {
  const config = await exampleConfig();
  const box = await harness({ config });
  const triggered = await fixture("pagerduty-triggered.json");
  const first = await deliver(box.runtime, "pagerduty", "pagerduty-orders", triggered, pagerDutyHeaders(triggered));
  assert.equal(first.status, 200);
  assert.equal(first.body.results[0].action, "investigated");
  assert.equal(box.calls.length, 3);
  assert.equal(box.seen[0].incident.playbook, "consumer-lag");
  assert.equal(box.seen[0].incident.cluster, "demo");
  assertNoSecrets(box.seen[0].incident.text, "pagerduty incident");
  const report = await readFile(path.join(box.runtime.outbox, "webhooks", (await reportsOf(box.runtime.outbox))[0]), "utf8");

  const ackBody = await fixture("pagerduty-acknowledged.json");
  const ack = await deliver(box.runtime, "pagerduty", "pagerduty-orders", ackBody, pagerDutyHeaders(ackBody));
  assert.equal(ack.body.results[0].action, "recorded");
  assert.equal(ack.body.results[0].providerStatus, "acknowledged");
  assert.equal(box.calls.length, 3);

  const resolvedBody = await fixture("pagerduty-resolved.json");
  const resolved = await deliver(box.runtime, "pagerduty", "pagerduty-orders", resolvedBody, pagerDutyHeaders(resolvedBody));
  assert.equal(resolved.body.results[0].action, "recorded");
  assert.equal(resolved.body.results[0].providerStatus, "resolved");
  assert.equal(resolved.body.results[0].verifiedRecovery, false);
  assert.equal(await readFile(path.join(box.runtime.outbox, "webhooks", (await reportsOf(box.runtime.outbox))[0]), "utf8"), report);
  assert.equal(box.calls.length, 3);

  const late = await deliver(box.runtime, "pagerduty", "pagerduty-orders", triggered, pagerDutyHeaders(triggered));
  assert.equal(late.body.results[0].action, "late");
  assert.equal(late.body.results[0].providerStatus, "resolved");
  assert.equal(box.calls.length, 3);

  const unacked = Buffer.from(JSON.stringify({
    event: {
      id: "EVTUNACK0001",
      event_type: "incident.unacknowledged",
      occurred_at: "2026-12-21T08:40:00.000Z",
      data: { id: "QDEMO123", title: "orders-group lag is climbing", service: { id: "PDEMO1" } },
    },
  }));
  const unack = await deliver(box.runtime, "pagerduty", "pagerduty-orders", unacked, pagerDutyHeaders(unacked));
  assert.equal(unack.body.results[0].action, "late");
  assert.equal(unack.body.results[0].providerStatus, "resolved");

  const created = await fixture("pagerduty-new.json");
  const next = await deliver(box.runtime, "pagerduty", "pagerduty-orders", created, pagerDutyHeaders(created));
  assert.equal(next.body.results[0].action, "investigated");
  assert.equal(box.calls.length, 6);
  const printed = formatLookup("pagerduty", "QDEMO123", await lookupOccurrences(box.runtime.stateFile, "pagerduty", "QDEMO123"));
  assert.match(printed, /provider status: resolved/);
  assert.match(printed, /verified recovery: no/);

  const unknown = await fixture("pagerduty-unknown.json");
  const ignored = await deliver(box.runtime, "pagerduty", "pagerduty-orders", unknown, pagerDutyHeaders(unknown));
  assert.equal(ignored.status, 200);
  assert.equal(ignored.body.results[0].action, "ignored");
  const missing = await fixture("pagerduty-missing-type.json");
  const malformed = await deliver(box.runtime, "pagerduty", "pagerduty-orders", missing, pagerDutyHeaders(missing));
  assert.equal(malformed.status, 400);
  const nomatch = await fixture("pagerduty-nomatch.json");
  const missed = await deliver(box.runtime, "pagerduty", "pagerduty-orders", nomatch, pagerDutyHeaders(nomatch));
  assert.equal(missed.status, 422);
  assert.equal(missed.body.results[0].reason, "no-match");
  assert.equal(box.calls.length, 6);
  assertNoSecrets(JSON.stringify(box.logs) + await readFile(box.runtime.stateFile, "utf8"), "pagerduty sinks");
});

test("Alertmanager handles each alert on HTTPS, and a clear-text bearer is refused", async () => {
  const config = await exampleConfig();
  const box = await harness({ config });
  const firing = await fixture("alertmanager-firing.json");
  const refused = await deliver(box.runtime, "alertmanager", "alertmanager-orders", firing, bearerHeaders(), { encrypted: false });
  assert.equal(refused.status, 401);
  assert.equal(refused.body.reason, "not-https");
  assert.equal(box.calls.length, 0);
  const first = await deliver(box.runtime, "alertmanager", "alertmanager-orders", firing, bearerHeaders(), { encrypted: true });
  assert.equal(first.status, 200);
  assert.equal(first.body.results[0].action, "investigated");
  assert.equal(box.calls.length, 3);
  assert.equal(box.seen[0].incident.cluster, "demo");
  assert.equal(box.seen[0].incident.namespace, "kafka");
  assert.equal(box.seen[0].incident.playbook, "consumer-lag");
  assertNoSecrets(box.seen[0].incident.text, "alertmanager incident");
  const report = await readFile(path.join(box.runtime.outbox, "webhooks", (await reportsOf(box.runtime.outbox))[0]), "utf8");
  assert.match(report, new RegExp(LAG_UNVERIFIED.replace(/[.]/g, "\\.")));
  assert.match(report, /containers ready/);

  const resolvedBody = await fixture("alertmanager-resolved.json");
  const resolved = await deliver(box.runtime, "alertmanager", "alertmanager-orders", resolvedBody, bearerHeaders(), { encrypted: true });
  assert.equal(resolved.body.results[0].providerStatus, "resolved");
  assert.equal(resolved.body.results[0].verifiedRecovery, false);
  assert.equal(await readFile(path.join(box.runtime.outbox, "webhooks", (await reportsOf(box.runtime.outbox))[0]), "utf8"), report);
  const late = await deliver(box.runtime, "alertmanager", "alertmanager-orders", firing, bearerHeaders(), { encrypted: true });
  assert.equal(late.body.results[0].action, "late");
  assert.equal(box.calls.length, 3);

  const mixed = await fixture("alertmanager-mixed.json");
  const mix = await deliver(box.runtime, "alertmanager", "alertmanager-orders", mixed, bearerHeaders(), { encrypted: true });
  assert.deepEqual(mix.body.results.map((item) => item.action), ["investigated", "recorded"]);
  assert.equal(box.calls.length, 6);
  const truncatedBody = await fixture("alertmanager-truncated.json");
  const truncated = await deliver(box.runtime, "alertmanager", "alertmanager-orders", truncatedBody, bearerHeaders(), { encrypted: true });
  assert.equal(truncated.body.results[0].truncated, true);
  const nomatch = await fixture("alertmanager-nomatch.json");
  const missed = await deliver(box.runtime, "alertmanager", "alertmanager-orders", nomatch, bearerHeaders(), { encrypted: true });
  assert.equal(missed.status, 422);
  assert.equal(box.calls.length, 9);
  assertGetsOnly(box.calls);
  assert.equal(box.fetches.length, 0);
});

test("unknown routes, the wrong method, and a corrupt state file do not read a cluster", async () => {
  const config = await exampleConfig();
  const box = await harness({ config });
  const body = await fixture("grafana-firing.json");
  const missing = await deliver(box.runtime, "grafana", "no-such", body, grafanaHeaders(body));
  assert.equal(missing.status, 404);
  const method = await deliver(box.runtime, "grafana", "grafana-orders", body, grafanaHeaders(body), { method: "GET" });
  assert.equal(method.status, 405);
  await writeFile(box.runtime.stateFile, "{", "utf8");
  const corrupt = await deliver(box.runtime, "grafana", "grafana-orders", body, grafanaHeaders(body));
  assert.equal(corrupt.status, 500);
  assert.equal(corrupt.body.reason, "internal");
  assert.equal(JSON.stringify(corrupt.body).includes("could not be read"), false);
  assert.equal(box.calls.length, 0);
});

test("an enabled receiver without its secret or its TLS certificate does not listen", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-webhooks-config-"));
  const config = structuredClone(await exampleConfig());
  config.enabled = true;
  config.integrations = config.integrations.filter((item) => item.provider !== "alertmanager");
  const file = path.join(dir, "webhooks.json");
  await writeFile(file, JSON.stringify(config));
  let stderr = "";
  await assert.rejects(() => runWebhookCommand({
    positionals: ["serve"],
    flags: { config: file },
    stdout: () => {},
    stderr: (text) => { stderr += text; },
    env: { GRAFANA_WEBHOOK_SECRET: "planted-grafana-secret-value" },
    loadClusters: async () => { throw new Error("clusters were loaded"); },
  }), /pagerduty-orders/);
  assert.equal(stderr.includes("planted-grafana-secret-value"), false);

  config.integrations = (await exampleConfig()).integrations;
  config.tls = { certFile: "", keyFile: "" };
  assert.throws(() => parseWebhookConfig(config), /Alertmanager authentication requires HTTPS/);
  await rm(dir, { recursive: true, force: true });
});

test("the loopback server checks Grafana and PagerDuty signatures and Alertmanager TLS", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-webhooks-tls-"));
  const cert = path.join(dir, "cert.pem");
  const key = path.join(dir, "key.pem");
  const made = spawnSync("openssl", [
    "req", "-x509", "-newkey", "rsa:2048", "-keyout", key, "-out", cert, "-days", "1", "-nodes",
    "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1",
  ], { encoding: "utf8" });
  assert.equal(made.status, 0, made.stderr);
  const config = structuredClone(await exampleConfig());
  config.enabled = true;
  config.port = 0;
  config.tls = { certFile: cert, keyFile: key };
  const clock = new Date();
  const box = await harness({ config, now: clock });
  const tls = { cert: await readFile(cert), key: await readFile(key) };
  const server = await startWebhookServer(config, box.runtime, tls);
  const plain = await startWebhookServer({ ...config, port: 0 }, box.runtime, null);
  config.port = server.address().port;
  try {
    const grafanaBody = await fixture("grafana-firing.json");
    const signed = await postSignedDelivery({
      config,
      integration: config.integrations[0],
      body: grafanaBody,
      env: SECRETS,
      now: clock,
    });
    assert.equal(signed.status, 200);
    assert.match(signed.body, /investigated/);
    assert.equal(box.calls.length, 3);
    const pagerBody = await fixture("pagerduty-new.json");
    const pager = await postSignedDelivery({
      config,
      integration: config.integrations[1],
      body: pagerBody,
      env: SECRETS,
      now: clock,
    });
    assert.equal(pager.status, 200);
    const alertBody = await fixture("alertmanager-firing.json");
    const alerted = await postSignedDelivery({
      config,
      integration: config.integrations[2],
      body: alertBody,
      env: SECRETS,
      now: clock,
    });
    assert.equal(alerted.status, 200);
    assert.equal(box.calls.length, 9);
    assertGetsOnly(box.calls);
    assert.equal(box.fetches.length, 0);

    const clear = await new Promise((resolve, reject) => {
      const req = http.request({
        host: "127.0.0.1",
        port: plain.address().port,
        method: "POST",
        path: "/webhooks/alertmanager/alertmanager-orders",
        headers: bearerHeaders(),
      }, (res) => {
        const chunks = [];
        res.on("data", (chunk) => chunks.push(chunk));
        res.on("end", () => resolve({ status: res.statusCode, body: Buffer.concat(chunks).toString("utf8") }));
      });
      req.on("error", reject);
      req.end(alertBody);
    });
    assert.equal(clear.status, 401);
    assert.match(clear.body, /not-https/);
    assert.equal(clear.body.includes(SECRETS.ALERTMANAGER_WEBHOOK_TOKEN), false);

    const method = await new Promise((resolve, reject) => {
      const req = https.request({
        host: "127.0.0.1",
        port: config.port,
        method: "GET",
        path: "/webhooks/grafana/grafana-orders",
        ca: tls.cert,
        servername: "localhost",
      }, (res) => {
        res.resume();
        res.on("end", () => resolve(res.statusCode));
      });
      req.on("error", reject);
      req.end();
    });
    assert.equal(method, 405);

    const posted = path.join(dir, "webhooks.json");
    await writeFile(posted, JSON.stringify(config));
    const cli = await new Promise((resolve, reject) => {
      const child = spawn(process.execPath, [
        "src/cli.mjs", "webhooks", "deliver", "--config", posted, "--fixture", fixturePath("grafana-firing-again.json"), "--integration", "grafana-orders",
      ], { cwd: root, env: { ...process.env, ...SECRETS } });
      let stdout = "";
      let stderr = "";
      child.stdout.setEncoding("utf8");
      child.stderr.setEncoding("utf8");
      child.stdout.on("data", (chunk) => { stdout += chunk; });
      child.stderr.on("data", (chunk) => { stderr += chunk; });
      child.on("error", reject);
      child.on("close", (status) => resolve({ status, stdout, stderr }));
    });
    assert.equal(cli.status, 0, cli.stderr);
    assert.match(cli.stdout, /^200\n/);
    const lookup = spawnSync(process.execPath, [
      "src/cli.mjs", "webhooks", "lookup", "--source", "grafana", "--id", "abc123fingerprint", "--state", box.runtime.stateFile,
    ], { cwd: root, encoding: "utf8" });
    assert.equal(lookup.status, 0, lookup.stderr);
    assert.match(lookup.stdout, /verified recovery: no/);
    assert.equal(lookup.stdout.includes(MARKER), false);
    const empty = spawnSync(process.execPath, [
      "src/cli.mjs", "webhooks", "lookup", "--source", "grafana", "--id", "missingfingerprint", "--state", box.runtime.stateFile,
    ], { cwd: root, encoding: "utf8" });
    assert.equal(empty.status, 1);
    assert.match(empty.stdout, /No webhook occurrence/);
    assertNoSecrets(await readFile(box.runtime.stateFile, "utf8"), "tls state");
    assert.equal(JSON.stringify(box.logs).includes(MARKER), false);
  } finally {
    await new Promise((resolve) => server.close(resolve));
    await new Promise((resolve) => plain.close(resolve));
    await rm(dir, { recursive: true, force: true });
  }
});

test("the webhook module does not turn a payload into a triage file or a remote fetch", async () => {
  const source = await readFile(path.join(root, "src", "webhooks.mjs"), "utf8");
  assert.equal(source.includes("rejectUnauthorized"), false);
  assert.equal(source.includes("--file"), false);
  assert.equal(source.includes("child_process"), false);
  assert.match(source, /The webhook receiver does not fetch URLs/);
});

test("lookup of an empty store exits 1, and help lines stay on the command", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-webhooks-lookup-"));
  const empty = spawnSync(process.execPath, ["src/cli.mjs", "webhooks", "lookup", "--source", "grafana", "--id", "none", "--state", path.join(dir, "missing.json")], {
    cwd: root,
    encoding: "utf8",
  });
  assert.equal(empty.status, 1, empty.stderr);
  assert.match(empty.stdout, /No webhook occurrence for grafana none/);
  await rm(dir, { recursive: true, force: true });
  const help = spawnSync(process.execPath, ["src/cli.mjs", "help"], { cwd: root, encoding: "utf8" });
  assert.match(help.stdout, /^  webhooks serve /m);
  assert.match(help.stdout, /^  webhooks lookup --source <grafana\|pagerduty\|alertmanager>/m);
  assert.match(help.stdout, /^  webhooks deliver /m);
});

function groupBody(alerts) {
  return Buffer.from(JSON.stringify({ alerts, truncatedAlerts: 0 }));
}

function oneAlert({ status = "firing", startsAt, fingerprint, summary = "orders-group lag is climbing" }) {
  return {
    status,
    labels: { alertname: "KafkaConsumerLag", service: "orders" },
    annotations: { summary },
    startsAt,
    fingerprint,
  };
}

function pagerDutyEvent({ id, type, at, incident = "QORDER123" }) {
  return Buffer.from(JSON.stringify({
    event: {
      id,
      event_type: type,
      occurred_at: at,
      data: {
        id: incident,
        title: "orders-group lag is climbing",
        service: { id: "PDEMO1" },
      },
    },
  }));
}

function scopedClusters() {
  return {
    environments: [
      {
        name: "demo",
        trust: "read-only",
        kubeContext: "kind-strimzi",
        namespace: "kafka",
        kafka: "demo",
        kafkaConnect: [
          { name: "orders-connect", namespace: "other" },
          { name: "mixed-connect", namespace: "mixed" },
        ],
        connect: { command: "tunnel-stub", args: ["--up"] },
        monitoring: { project: "demo-project", cluster: "demo" },
      },
      { name: "lab", trust: "read-only", kubeContext: "kind-lab", namespace: "kafka", kafka: "lab" },
    ],
  };
}

function armFailedProbe(box) {
  box.calls.length = 0;
  box.fetches.length = 0;
  box.runtime.execImpl = async (command, args = []) => {
    const list = Array.isArray(args) ? args : [];
    box.calls.push([command, ...list]);
    if (command === "tunnel-stub") return { stdout: "tunneled", stderr: "" };
    if (command === "gcloud") throw new Error("token requested");
    if (command !== "kubectl") throw new Error(`unexpected ${command}`);
    if (list.includes("--raw")) throw new Error("probe failed");
    if (list.includes("pods")) return { stdout: JSON.stringify(PODS) };
    if (list.includes("events")) return { stdout: JSON.stringify({ items: [] }) };
    if (list.includes("kafkaconnect") || list.includes("kafkaconnector")) return { stdout: JSON.stringify({ items: [] }) };
    if (list.includes("kafka")) return { stdout: JSON.stringify(KAFKA) };
    throw new Error(`unexpected kubectl ${list.join(" ")}`);
  };
  box.runtime.fetchImpl = async (url) => {
    box.fetches.push(String(url));
    throw new Error("token or url requested");
  };
}

function assertInNamespace(calls, namespace) {
  assert.equal(calls.length > 0, true);
  for (const call of calls) {
    assert.equal(call[0], "kubectl", call.join(" "));
    assert.equal(call.includes("tunnel-stub"), false);
    assert.equal(call.includes("--raw"), false);
    assert.equal(call[call.indexOf("--context") + 1], "kind-strimzi");
    assert.equal(call[call.indexOf("-n") + 1], namespace, call.join(" "));
  }
}

test("the setup docs name the certificate, the reachable PagerDuty URL, and the three sample deliveries", async () => {
  const docs = await readFile(path.join(root, "docs", "webhooks.md"), "utf8");
  assert.match(docs, /openssl req -x509/);
  assert.match(docs, /config\/certs\/webhook\.pem/);
  assert.match(docs, /https:\/\/<reachable-host>\/webhooks\/pagerduty\/<integration id>/);
  assert.match(docs, /forward only `\/webhooks\/`/);
  assert.match(docs, /fixtures\/webhooks\/grafana-firing\.json/);
  assert.match(docs, /fixtures\/webhooks\/pagerduty-triggered\.json/);
  assert.match(docs, /fixtures\/webhooks\/alertmanager-firing\.json/);
  assert.match(docs, /Verify all three/);
});

test("triage stays in the mapped namespace when Connect, monitoring, and a failed probe are configured", async () => {
  const config = await exampleConfig();
  const clusters = scopedClusters();
  const box = await harness({ config, clusterConfig: clusters });
  armFailedProbe(box);
  const body = await fixture("grafana-firing.json");
  const result = await deliver(box.runtime, "grafana", "grafana-orders", body, grafanaHeaders(body));
  assert.equal(result.status, 200);
  assert.equal(result.body.results[0].action, "investigated");
  assert.equal(box.seen[0].incident.namespace, "kafka");
  assertInNamespace(box.calls, "kafka");
  assert.equal(box.calls.some((call) => call.includes("kafkaconnect") || call.includes("kafkaconnector")), false);
  assert.equal(box.calls.some((call) => call[0] === "tunnel-stub" || call[0] === "gcloud"), false);
  assert.equal(box.fetches.length, 0);
  assert.equal(box.calls.length, 3);

  const connectRule = structuredClone(config);
  connectRule.integrations[0].rules = [{ labels: { service: "orders" }, cluster: "demo", namespace: "other" }];
  const connectBox = await harness({ config: connectRule, clusterConfig: clusters });
  armFailedProbe(connectBox);
  const connectResult = await deliver(connectBox.runtime, "grafana", "grafana-orders", body, grafanaHeaders(body));
  assert.equal(connectResult.body.results[0].action, "investigated");
  assert.equal(connectBox.seen[0].incident.namespace, "other");
  assertInNamespace(connectBox.calls, "other");
  assert.equal(connectBox.calls.some((call) => call.includes("kafkaconnect")), true);
  assert.equal(connectBox.calls.some((call) => call.includes("kafkaconnector")), true);
  assert.equal(connectBox.calls.some((call) => call.includes("mixed") || call.includes("kafka") && call[call.indexOf("-n") + 1] !== "other"), false);
  assert.equal(connectBox.fetches.length, 0);
  assert.equal(connectBox.calls.some((call) => call[0] === "tunnel-stub" || call[0] === "gcloud"), false);
});

test("equivalent Grafana and Alertmanager instants are one occurrence, and invalid timestamps are not read", async () => {
  const config = await exampleConfig();
  const badValues = [
    "2026-12-21T08:00:00.000Z\n",
    `${" ".repeat(80)}2026-12-21T08:00:00.000Z`,
    `2026-12-21T08:00:00.000Z${" ".repeat(80)}`,
    "2026-12-21 08:00:00Z",
    "2026-12-21T08:00:00",
    "2026-02-31T00:00:00Z",
    "2026-12-21T08:00:00.1234567890Z",
    "not-a-timestamp",
  ];
  for (const provider of ["grafana", "alertmanager"]) {
    const id = provider === "grafana" ? "grafana-orders" : "alertmanager-orders";
    const box = await harness({ config });
    const send = (runtime, startsAt, status = "firing", fingerprint = "timeprint0001") => {
      const body = groupBody([oneAlert({ status, startsAt, fingerprint })]);
      return deliver(runtime, provider, id, body, provider === "grafana" ? grafanaHeaders(body) : bearerHeaders(), provider === "alertmanager" ? { encrypted: true } : {});
    };
    for (const startsAt of badValues) {
      const refused = await send(box.runtime, startsAt, "firing", "badprint0001");
      assert.equal(refused.status, 400, `${provider} ${JSON.stringify(startsAt)}`);
      assert.equal(refused.body.reason, "malformed");
    }
    assert.equal(box.calls.length, 0, provider);
    assert.equal(box.fetches.length, 0, provider);
    await assert.rejects(() => access(box.runtime.stateFile), (error) => error.code === "ENOENT");

    const first = await send(box.runtime, "2026-12-21T08:00:00Z");
    assert.equal(first.status, 200);
    assert.equal(first.body.results[0].action, "investigated");
    assert.match(first.body.results[0].occurrenceId, /2026-12-21T08:00:00\.000000000Z$/);
    assert.equal(first.body.results[0].occurrenceId.endsWith("2026-12-21T08:00:00.000000000Z"), true);
    assert.equal((await send(box.runtime, "2026-12-21T08:00:00.000Z")).body.results[0].action, "duplicate");
    assert.equal((await send(box.runtime, "2026-12-21T08:00:00.000+00:00")).body.results[0].action, "duplicate");
    const resolved = await send(box.runtime, "2026-12-21T09:00:00+01:00", "resolved");
    assert.equal(resolved.body.results[0].action, "recorded");
    assert.equal(resolved.body.results[0].providerStatus, "resolved");
    const late = await send(box.runtime, "2026-12-21T08:00:00Z");
    assert.equal(late.body.results[0].action, "late");
    assert.equal(late.body.results[0].providerStatus, "resolved");
    assert.equal(box.calls.length, 3, provider);
    assert.equal((await reportsOf(box.runtime.outbox)).length, 1);
    const stateText = await readFile(box.runtime.stateFile, "utf8");
    assert.equal(stateText.includes("+00:00"), false);
    assert.equal(stateText.includes("+01:00"), false);
    assert.equal(stateText.includes("\n\ninjected"), false);

    const restarted = await harness({
      config,
      dir: box.dir,
      stateFile: box.runtime.stateFile,
      outbox: box.runtime.outbox,
    });
    const afterRestart = await send(restarted.runtime, "2026-12-21T08:00:00.000+00:00");
    assert.equal(afterRestart.body.results[0].action, "late");
    assert.equal(afterRestart.body.results[0].providerStatus, "resolved");
    assert.equal(restarted.calls.length, 0);
    const distinct = await send(restarted.runtime, "2026-12-21T08:00:01.000Z", "firing", "timeprint0001");
    assert.equal(distinct.body.results[0].action, "investigated");
    assert.equal(restarted.calls.length, 3);
    assert.equal((await lookupOccurrences(restarted.runtime.stateFile, provider, "timeprint0001")).length, 2);

    const precise = await send(restarted.runtime, "2026-12-21T08:00:00.123Z", "firing", "fracprint0001");
    assert.equal(precise.body.results[0].action, "investigated");
    assert.match(precise.body.results[0].occurrenceId, /2026-12-21T08:00:00\.123000000Z$/);
    const sameFraction = await send(restarted.runtime, "2026-12-21T08:00:00.123+00:00", "firing", "fracprint0001");
    assert.equal(sameFraction.body.results[0].action, "duplicate");
    assert.equal((await lookupOccurrences(restarted.runtime.stateFile, provider, "fracprint0001")).length, 1);
    assert.equal(restarted.fetches.length, 0);
  }
});

test("PagerDuty does not let an older event replace a newer status", async () => {
  const config = await exampleConfig();
  const box = await harness({ config });
  const ackBody = pagerDutyEvent({ id: "EVTACKORDER1", type: "incident.acknowledged", at: "2026-12-21T08:10:00.000Z" });
  const ack = await deliver(box.runtime, "pagerduty", "pagerduty-orders", ackBody, pagerDutyHeaders(ackBody));
  assert.equal(ack.body.results[0].action, "recorded");
  assert.equal(ack.body.results[0].providerStatus, "acknowledged");
  assert.equal(box.calls.length, 0);
  const triggerBody = pagerDutyEvent({ id: "EVTTRIGORDR1", type: "incident.triggered", at: "2026-12-21T08:00:00.000Z" });
  const trigger = await deliver(box.runtime, "pagerduty", "pagerduty-orders", triggerBody, pagerDutyHeaders(triggerBody));
  assert.equal(trigger.body.results[0].action, "investigated");
  assert.equal(trigger.body.results[0].providerStatus, "acknowledged");
  assert.equal(box.calls.length, 3);
  assert.equal((await reportsOf(box.runtime.outbox)).length, 1);

  const restarted = await harness({ config, dir: box.dir, stateFile: box.runtime.stateFile, outbox: box.runtime.outbox });
  const replayTrigger = await deliver(restarted.runtime, "pagerduty", "pagerduty-orders", triggerBody, pagerDutyHeaders(triggerBody));
  assert.equal(replayTrigger.body.results[0].action, "duplicate");
  assert.equal(replayTrigger.body.results[0].providerStatus, "acknowledged");
  assert.equal(restarted.calls.length, 0);

  const second = pagerDutyEvent({ id: "EVTTRIGORDR2", type: "incident.triggered", at: "2026-12-21T08:00:00.000Z", incident: "QORDER456" });
  const opened = await deliver(restarted.runtime, "pagerduty", "pagerduty-orders", second, pagerDutyHeaders(second));
  assert.equal(opened.body.results[0].providerStatus, "firing");
  const unackBody = pagerDutyEvent({ id: "EVTUNACKORDR", type: "incident.unacknowledged", at: "2026-12-21T08:20:00.000Z", incident: "QORDER456" });
  const unack = await deliver(restarted.runtime, "pagerduty", "pagerduty-orders", unackBody, pagerDutyHeaders(unackBody));
  assert.equal(unack.body.results[0].providerStatus, "unacknowledged");
  const oldAckBody = pagerDutyEvent({ id: "EVTACKOLDER1", type: "incident.acknowledged", at: "2026-12-21T08:10:00.000Z", incident: "QORDER456" });
  const oldAck = await deliver(restarted.runtime, "pagerduty", "pagerduty-orders", oldAckBody, pagerDutyHeaders(oldAckBody));
  assert.equal(oldAck.body.results[0].providerStatus, "unacknowledged");
  assert.equal(restarted.calls.length, 3);

  const again = await harness({ config, dir: box.dir, stateFile: restarted.runtime.stateFile, outbox: box.runtime.outbox });
  const replayAck = await deliver(again.runtime, "pagerduty", "pagerduty-orders", oldAckBody, pagerDutyHeaders(oldAckBody));
  assert.equal(replayAck.body.results[0].action, "duplicate");
  assert.equal(replayAck.body.results[0].providerStatus, "unacknowledged");
  const resolveBody = pagerDutyEvent({ id: "EVTRESOLVORD", type: "incident.resolved", at: "2026-12-21T08:30:00.000Z" });
  const resolved = await deliver(again.runtime, "pagerduty", "pagerduty-orders", resolveBody, pagerDutyHeaders(resolveBody));
  assert.equal(resolved.body.results[0].providerStatus, "resolved");
  const newerBody = pagerDutyEvent({ id: "EVTTRIGAFTER", type: "incident.triggered", at: "2026-12-21T09:30:00.000Z" });
  const newer = await deliver(again.runtime, "pagerduty", "pagerduty-orders", newerBody, pagerDutyHeaders(newerBody));
  assert.equal(newer.body.results[0].action, "late");
  assert.equal(newer.body.results[0].providerStatus, "resolved");
  assert.equal(again.calls.length, 0);
});

test("prototype PagerDuty event types do not record, and array state is refused", async () => {
  const config = await exampleConfig();
  const box = await harness({ config });
  const opened = await fixture("pagerduty-triggered.json");
  const first = await deliver(box.runtime, "pagerduty", "pagerduty-orders", opened, pagerDutyHeaders(opened));
  assert.equal(first.body.results[0].providerStatus, "firing");
  for (const eventType of ["__proto__", "constructor", "toString", "valueOf"]) {
    const body = Buffer.from(JSON.stringify({
      event: {
        id: "EVTPROTO01",
        event_type: eventType,
        occurred_at: "2026-12-21T08:05:00.000Z",
        data: { id: "QDEMO123", title: "orders-group lag is climbing", service: { id: "PDEMO1" } },
      },
    }));
    const result = await deliver(box.runtime, "pagerduty", "pagerduty-orders", body, pagerDutyHeaders(body));
    assert.equal(result.status, 200, eventType);
    assert.equal(result.body.results[0].action, "ignored", eventType);
  }
  assert.equal(box.calls.length, 3);
  assert.equal(box.fetches.length, 0);
  const saved = JSON.parse(await readFile(box.runtime.stateFile, "utf8"));
  const rows = Object.values(saved.occurrences);
  assert.equal(rows.length, 1);
  assert.equal(rows[0].providerStatus, "firing");
  for (const banned of ["__proto__", "constructor", "toString", "valueOf"]) {
    assert.equal(Object.hasOwn(saved.occurrences, banned), false, banned);
  }

  const arrayState = path.join(box.dir, "array-state.json");
  await writeFile(arrayState, JSON.stringify({ version: 1, occurrences: [] }), "utf8");
  const arrayBox = await harness({ config, dir: box.dir, stateFile: arrayState, outbox: path.join(box.dir, "array-outbox") });
  const refused = await deliver(arrayBox.runtime, "pagerduty", "pagerduty-orders", opened, pagerDutyHeaders(opened));
  assert.equal(refused.status, 500);
  assert.equal(refused.body.reason, "internal");
  assert.equal(JSON.stringify(refused.body).includes("could not be read"), false);
  assert.equal(arrayBox.calls.length, 0);

  const nested = path.join(box.dir, "nested-array.json");
  await writeFile(nested, JSON.stringify({ version: 1, occurrences: { bad: [] } }), "utf8");
  const nestedBox = await harness({ config, dir: box.dir, stateFile: nested, outbox: path.join(box.dir, "nested-outbox") });
  const firing = await fixture("grafana-firing.json");
  const nestedResult = await deliver(nestedBox.runtime, "grafana", "grafana-orders", firing, grafanaHeaders(firing));
  assert.equal(nestedResult.status, 500);
  assert.equal(nestedBox.calls.length, 0);
});

test("a partial report is rewritten, and a finished report survives a failed state write", async () => {
  const config = await exampleConfig();
  const box = await harness({ config });
  const body = await fixture("grafana-firing.json");
  const headers = grafanaHeaders(body);
  const first = await deliver(box.runtime, "grafana", "grafana-orders", body, headers);
  assert.equal(first.body.results[0].action, "investigated");
  const reportFile = path.join(box.runtime.outbox, "webhooks", (await reportsOf(box.runtime.outbox))[0]);
  await writeFile(reportFile, "PARTIAL", "utf8");
  const repaired = await deliver(box.runtime, "grafana", "grafana-orders", body, headers);
  assert.equal(repaired.body.results[0].action, "investigated");
  assert.equal(box.calls.length, 6);
  const repairedText = await readFile(reportFile, "utf8");
  assert.equal(repairedText.includes("PARTIAL"), false);
  assert.match(repairedText, /## Observed/);
  assert.match(repairedText, /<!-- webhook-report-complete -->/);
  const names = await readdir(path.join(box.runtime.outbox, "webhooks"));
  assert.equal(names.some((name) => name.endsWith(".tmp")), false);

  const fresh = groupBody([oneAlert({ startsAt: "2026-12-21T12:00:00.000Z", fingerprint: "freshprint01" })]);
  const freshHeaders = grafanaHeaders(fresh);
  const stateDir = path.join(box.dir, "locked-state");
  await mkdir(stateDir);
  const goodState = box.runtime.stateFile;
  box.runtime.stateFile = path.join(stateDir, "webhooks.json");
  await chmod(stateDir, 0o555);
  let failed;
  try {
    failed = await deliver(box.runtime, "grafana", "grafana-orders", fresh, freshHeaders);
  } finally {
    await chmod(stateDir, 0o755);
  }
  assert.equal(failed.status, 500);
  assert.equal(failed.body.reason, "internal");
  assert.equal(box.calls.length, 9);
  const replay = await deliver(box.runtime, "grafana", "grafana-orders", fresh, freshHeaders);
  assert.equal(replay.body.results[0].action, "duplicate");
  assert.equal(replay.body.results[0].providerStatus, "firing");
  assert.equal(box.calls.length, 9);
  const reconciled = JSON.parse(await readFile(box.runtime.stateFile, "utf8"));
  assert.equal(Object.values(reconciled.occurrences).length, 1);
  assert.equal(Object.values(reconciled.occurrences)[0].providerStatus, "firing");
  const original = JSON.parse(await readFile(goodState, "utf8"));
  assert.equal(Object.values(original.occurrences).some((row) => row.providerStatus === "firing"), true);
  assert.equal(box.fetches.length, 0);
});

test("a later alert failure keeps the earlier resolution across restart", async () => {
  const config = await exampleConfig();
  const box = await harness({ config });
  const firing = await fixture("grafana-firing.json");
  const opened = await deliver(box.runtime, "grafana", "grafana-orders", firing, grafanaHeaders(firing));
  assert.equal(opened.body.results[0].action, "investigated");
  box.runtime.triage = async () => {
    throw new Error("stopped");
  };
  const mixed = groupBody([
    oneAlert({ status: "resolved", startsAt: "2026-12-21T08:00:00.000Z", fingerprint: "abc123fingerprint" }),
    oneAlert({ status: "firing", startsAt: "2026-12-21T11:00:00.000Z", fingerprint: "secondprint01", summary: "a second lag" }),
  ]);
  const failed = await deliver(box.runtime, "grafana", "grafana-orders", mixed, grafanaHeaders(mixed));
  assert.equal(failed.status, 500);
  assert.equal(failed.body.reason, "internal");
  const during = JSON.parse(await readFile(box.runtime.stateFile, "utf8"));
  const duringRows = Object.values(during.occurrences);
  assert.equal(duringRows.length, 1);
  assert.equal(duringRows[0].providerStatus, "resolved");
  assert.equal(duringRows[0].lookupId, "abc123fingerprint");
  assert.equal(box.calls.length, 3);

  const restarted = await harness({ config, dir: box.dir, stateFile: box.runtime.stateFile, outbox: box.runtime.outbox });
  const replay = await deliver(restarted.runtime, "grafana", "grafana-orders", mixed, grafanaHeaders(mixed));
  assert.equal(replay.status, 200);
  assert.equal(replay.body.results[0].action, "duplicate");
  assert.equal(replay.body.results[0].providerStatus, "resolved");
  assert.equal(replay.body.results[1].action, "investigated");
  assert.equal(replay.body.results[1].providerStatus, "firing");
  assert.equal(restarted.calls.length, 3);
  const after = await lookupOccurrences(restarted.runtime.stateFile, "grafana", "abc123fingerprint");
  assert.equal(after.length, 1);
  assert.equal(after[0].providerStatus, "resolved");
  assert.equal((await lookupOccurrences(restarted.runtime.stateFile, "grafana", "secondprint01")).length, 1);
});

test("nine fractional digits stay distinct, and equivalent instants are one occurrence", async () => {
  const config = await exampleConfig();
  for (const provider of ["grafana", "alertmanager"]) {
    const id = provider === "grafana" ? "grafana-orders" : "alertmanager-orders";
    const box = await harness({ config });
    const send = (runtime, startsAt, status = "firing", fingerprint = "fracprint0001") => {
      const body = groupBody([oneAlert({ status, startsAt, fingerprint })]);
      return deliver(runtime, provider, id, body, provider === "grafana" ? grafanaHeaders(body) : bearerHeaders(), provider === "alertmanager" ? { encrypted: true } : {});
    };
    const grafana = await send(box.runtime, "2021-10-12T09:51:03.157076+02:00");
    assert.equal(grafana.status, 200, provider);
    assert.equal(grafana.body.results[0].action, "investigated");
    assert.match(grafana.body.results[0].occurrenceId, /2021-10-12T07:51:03\.157076000Z$/);
    assert.equal((await send(box.runtime, "2021-10-12T07:51:03.157076Z")).body.results[0].action, "duplicate");
    assert.equal((await send(box.runtime, "2021-10-12T07:51:03.157076000Z")).body.results[0].action, "duplicate");
    const next = await send(box.runtime, "2021-10-12T07:51:03.157077Z");
    assert.equal(next.body.results[0].action, "investigated");
    assert.match(next.body.results[0].occurrenceId, /2021-10-12T07:51:03\.157077000Z$/);
    assert.equal(grafana.body.results[0].occurrenceId < next.body.results[0].occurrenceId, true);
    const nanos = await send(box.runtime, "2026-12-21T08:00:00.123456789Z", "firing", "nanoprint00001");
    assert.equal(nanos.body.results[0].action, "investigated");
    assert.match(nanos.body.results[0].occurrenceId, /2026-12-21T08:00:00\.123456789Z$/);
    assert.equal((await send(box.runtime, "2026-12-21T09:00:00.123456789+01:00", "firing", "nanoprint00001")).body.results[0].action, "duplicate");
    const other = await send(box.runtime, "2026-12-21T08:00:00.123456788Z", "firing", "nanoprint00001");
    assert.equal(other.body.results[0].action, "investigated");
    assert.equal(other.body.results[0].occurrenceId < nanos.body.results[0].occurrenceId, true);
    assert.equal((await lookupOccurrences(box.runtime.stateFile, provider, "nanoprint00001")).length, 2);
    assert.equal(box.calls.length, 12, provider);
    assert.equal(box.fetches.length, 0, provider);
  }
});

test("a resolved occurrence is not triaged for any provider, including after restart", async () => {
  const config = await exampleConfig();
  const cases = [
    {
      provider: "grafana",
      id: "grafana-orders",
      resolved: await fixture("grafana-resolved.json"),
      firing: await fixture("grafana-firing.json"),
      headers: (body) => grafanaHeaders(body),
    },
    {
      provider: "alertmanager",
      id: "alertmanager-orders",
      resolved: await fixture("alertmanager-resolved.json"),
      firing: await fixture("alertmanager-firing.json"),
      headers: () => bearerHeaders(),
      extra: { encrypted: true },
    },
  ];
  for (const item of cases) {
    const box = await harness({ config });
    const resolved = await deliver(box.runtime, item.provider, item.id, item.resolved, item.headers(item.resolved), item.extra);
    assert.equal(resolved.status, 200, item.provider);
    assert.equal(resolved.body.results[0].action, "recorded");
    assert.equal(resolved.body.results[0].providerStatus, "resolved");
    assert.equal(resolved.body.results[0].report, undefined);
    assert.equal(box.calls.length, 0, item.provider);
    assert.equal((await reportsOf(box.runtime.outbox)).length, 0);
    const closed = JSON.parse(await readFile(box.runtime.stateFile, "utf8"));
    assert.equal(Object.values(closed.occurrences).every((row) => row.reportFile === ""), true);
    const restarted = await harness({ config, dir: box.dir, stateFile: box.runtime.stateFile, outbox: box.runtime.outbox });
    const late = await deliver(restarted.runtime, item.provider, item.id, item.firing, item.headers(item.firing), item.extra);
    assert.equal(late.body.results[0].action, "late");
    assert.equal(late.body.results[0].providerStatus, "resolved");
    assert.equal(late.body.results[0].report, undefined);
    assert.equal(restarted.calls.length, 0, item.provider);
    assert.equal((await reportsOf(restarted.runtime.outbox)).length, 0);
    const stillClosed = JSON.parse(await readFile(restarted.runtime.stateFile, "utf8"));
    assert.equal(Object.values(stillClosed.occurrences).every((row) => row.reportFile === ""), true);
  }

  const box = await harness({ config });
  const resolvedBody = pagerDutyEvent({ id: "EVTRESOLATE1", type: "incident.resolved", at: "2026-12-21T08:30:00.000Z", incident: "QLATEORDER1" });
  const resolved = await deliver(box.runtime, "pagerduty", "pagerduty-orders", resolvedBody, pagerDutyHeaders(resolvedBody));
  assert.equal(resolved.body.results[0].action, "recorded");
  assert.equal(resolved.body.results[0].providerStatus, "resolved");
  const restarted = await harness({ config, dir: box.dir, stateFile: box.runtime.stateFile, outbox: box.runtime.outbox });
  const lateBody = pagerDutyEvent({ id: "EVTFIRELATE1", type: "incident.triggered", at: "2026-12-21T09:00:00.000Z", incident: "QLATEORDER1" });
  const late = await deliver(restarted.runtime, "pagerduty", "pagerduty-orders", lateBody, pagerDutyHeaders(lateBody));
  assert.equal(late.body.results[0].action, "late");
  assert.equal(late.body.results[0].providerStatus, "resolved");
  assert.equal(restarted.calls.length, 0);
  assert.equal((await reportsOf(restarted.runtime.outbox)).length, 0);

  const ackBody = pagerDutyEvent({ id: "EVTACKDELAY1", type: "incident.acknowledged", at: "2026-12-21T08:40:00.000Z", incident: "QACKDELAY1" });
  const ack = await deliver(restarted.runtime, "pagerduty", "pagerduty-orders", ackBody, pagerDutyHeaders(ackBody));
  assert.equal(ack.body.results[0].providerStatus, "acknowledged");
  const delayedBody = pagerDutyEvent({ id: "EVTTRIGDLAY1", type: "incident.triggered", at: "2026-12-21T08:00:00.000Z", incident: "QACKDELAY1" });
  const delayed = await deliver(restarted.runtime, "pagerduty", "pagerduty-orders", delayedBody, pagerDutyHeaders(delayedBody));
  assert.equal(delayed.body.results[0].action, "investigated");
  assert.equal(delayed.body.results[0].providerStatus, "acknowledged");
  assert.equal(restarted.calls.length, 3);
  assert.equal((await reportsOf(restarted.runtime.outbox)).length, 1);
});

test("a PagerDuty resolution wins a tie with a trigger, in both orders, across restart", async () => {
  const config = await exampleConfig();
  const at = "2026-12-21T08:15:00.157076Z";
  const same = "2026-12-21T08:15:00.157076000Z";
  const triggerFirst = await harness({ config });
  const trigger = pagerDutyEvent({ id: "EVTIEFIRE001", type: "incident.triggered", at, incident: "QTIEORDER01" });
  const resolve = pagerDutyEvent({ id: "EVTIERES0001", type: "incident.resolved", at: same, incident: "QTIEORDER01" });
  const opened = await deliver(triggerFirst.runtime, "pagerduty", "pagerduty-orders", trigger, pagerDutyHeaders(trigger));
  assert.equal(opened.body.results[0].action, "investigated");
  assert.equal(opened.body.results[0].providerStatus, "firing");
  const closed = await deliver(triggerFirst.runtime, "pagerduty", "pagerduty-orders", resolve, pagerDutyHeaders(resolve));
  assert.equal(closed.body.results[0].action, "recorded");
  assert.equal(closed.body.results[0].providerStatus, "resolved");
  assert.equal(triggerFirst.calls.length, 3);
  assert.equal((await reportsOf(triggerFirst.runtime.outbox)).length, 1);
  const restarted = await harness({ config, dir: triggerFirst.dir, stateFile: triggerFirst.runtime.stateFile, outbox: triggerFirst.runtime.outbox });
  const replayResolve = await deliver(restarted.runtime, "pagerduty", "pagerduty-orders", resolve, pagerDutyHeaders(resolve));
  assert.equal(replayResolve.body.results[0].action, "duplicate");
  assert.equal(replayResolve.body.results[0].providerStatus, "resolved");
  const replayTrigger = await deliver(restarted.runtime, "pagerduty", "pagerduty-orders", trigger, pagerDutyHeaders(trigger));
  assert.equal(replayTrigger.body.results[0].action, "late");
  assert.equal(replayTrigger.body.results[0].providerStatus, "resolved");
  assert.equal(restarted.calls.length, 0);
  assert.equal((await reportsOf(restarted.runtime.outbox)).length, 1);

  const resolveFirst = await harness({ config });
  const early = pagerDutyEvent({ id: "EVTIERES0002", type: "incident.resolved", at, incident: "QTIEORDER02" });
  const later = pagerDutyEvent({ id: "EVTIEFIRE002", type: "incident.triggered", at: same, incident: "QTIEORDER02" });
  const recorded = await deliver(resolveFirst.runtime, "pagerduty", "pagerduty-orders", early, pagerDutyHeaders(early));
  assert.equal(recorded.body.results[0].action, "recorded");
  assert.equal(recorded.body.results[0].providerStatus, "resolved");
  const blocked = await deliver(resolveFirst.runtime, "pagerduty", "pagerduty-orders", later, pagerDutyHeaders(later));
  assert.equal(blocked.body.results[0].action, "late");
  assert.equal(blocked.body.results[0].providerStatus, "resolved");
  assert.equal(resolveFirst.calls.length, 0);
  assert.equal((await reportsOf(resolveFirst.runtime.outbox)).length, 0);
  const again = await harness({ config, dir: resolveFirst.dir, stateFile: resolveFirst.runtime.stateFile, outbox: resolveFirst.runtime.outbox });
  const replay = await deliver(again.runtime, "pagerduty", "pagerduty-orders", early, pagerDutyHeaders(early));
  assert.equal(replay.body.results[0].action, "duplicate");
  assert.equal(replay.body.results[0].providerStatus, "resolved");
  const replayFire = await deliver(again.runtime, "pagerduty", "pagerduty-orders", later, pagerDutyHeaders(later));
  assert.equal(replayFire.body.results[0].action, "late");
  assert.equal(replayFire.body.results[0].providerStatus, "resolved");
  assert.equal(again.calls.length, 0);
  assert.equal((await reportsOf(again.runtime.outbox)).length, 0);
});

test("a PagerDuty acknowledgement at the trigger instant is kept, and resolution still wins that tie", async () => {
  const config = await exampleConfig();
  const at = "2026-12-21T08:15:00.157076Z";
  const same = "2026-12-21T08:15:00.157076000Z";

  const triggerFirst = await harness({ config });
  const trigger = pagerDutyEvent({ id: "EVTACKTIE001", type: "incident.triggered", at, incident: "QACKTIE0001" });
  const ack = pagerDutyEvent({ id: "EVTACKTIE002", type: "incident.acknowledged", at: same, incident: "QACKTIE0001" });
  const opened = await deliver(triggerFirst.runtime, "pagerduty", "pagerduty-orders", trigger, pagerDutyHeaders(trigger));
  assert.equal(opened.body.results[0].action, "investigated");
  assert.equal(opened.body.results[0].providerStatus, "firing");
  const acknowledged = await deliver(triggerFirst.runtime, "pagerduty", "pagerduty-orders", ack, pagerDutyHeaders(ack));
  assert.equal(acknowledged.body.results[0].action, "recorded");
  assert.equal(acknowledged.body.results[0].providerStatus, "acknowledged");
  assert.equal(triggerFirst.calls.length, 3);
  const restarted = await harness({ config, dir: triggerFirst.dir, stateFile: triggerFirst.runtime.stateFile, outbox: triggerFirst.runtime.outbox });
  const replayAck = await deliver(restarted.runtime, "pagerduty", "pagerduty-orders", ack, pagerDutyHeaders(ack));
  assert.equal(replayAck.body.results[0].action, "duplicate");
  assert.equal(replayAck.body.results[0].providerStatus, "acknowledged");
  const replayTrigger = await deliver(restarted.runtime, "pagerduty", "pagerduty-orders", trigger, pagerDutyHeaders(trigger));
  assert.equal(replayTrigger.body.results[0].action, "duplicate");
  assert.equal(replayTrigger.body.results[0].providerStatus, "acknowledged");
  assert.equal(restarted.calls.length, 0);

  const ackFirst = await harness({ config });
  const earlyAck = pagerDutyEvent({ id: "EVTACKTIE003", type: "incident.acknowledged", at, incident: "QACKTIE0002" });
  const lateTrigger = pagerDutyEvent({ id: "EVTACKTIE004", type: "incident.triggered", at: same, incident: "QACKTIE0002" });
  const recorded = await deliver(ackFirst.runtime, "pagerduty", "pagerduty-orders", earlyAck, pagerDutyHeaders(earlyAck));
  assert.equal(recorded.body.results[0].action, "recorded");
  assert.equal(recorded.body.results[0].providerStatus, "acknowledged");
  assert.equal(ackFirst.calls.length, 0);
  const investigated = await deliver(ackFirst.runtime, "pagerduty", "pagerduty-orders", lateTrigger, pagerDutyHeaders(lateTrigger));
  assert.equal(investigated.body.results[0].action, "investigated");
  assert.equal(investigated.body.results[0].providerStatus, "acknowledged");
  assert.equal(ackFirst.calls.length, 3);
  assert.equal((await reportsOf(ackFirst.runtime.outbox)).length, 1);
  const again = await harness({ config, dir: ackFirst.dir, stateFile: ackFirst.runtime.stateFile, outbox: ackFirst.runtime.outbox });
  const replayLate = await deliver(again.runtime, "pagerduty", "pagerduty-orders", lateTrigger, pagerDutyHeaders(lateTrigger));
  assert.equal(replayLate.body.results[0].action, "duplicate");
  assert.equal(replayLate.body.results[0].providerStatus, "acknowledged");
  const secondFire = pagerDutyEvent({ id: "EVTACKTIE005", type: "incident.triggered", at, incident: "QACKTIE0002" });
  const blocked = await deliver(again.runtime, "pagerduty", "pagerduty-orders", secondFire, pagerDutyHeaders(secondFire));
  assert.equal(blocked.body.results[0].action, "duplicate");
  assert.equal(blocked.body.results[0].providerStatus, "acknowledged");
  assert.equal(again.calls.length, 0);

  const resolveOverAck = await harness({ config });
  const held = pagerDutyEvent({ id: "EVTACKTIE006", type: "incident.acknowledged", at, incident: "QACKTIE0003" });
  const closing = pagerDutyEvent({ id: "EVTACKTIE007", type: "incident.resolved", at: same, incident: "QACKTIE0003" });
  const heldResult = await deliver(resolveOverAck.runtime, "pagerduty", "pagerduty-orders", held, pagerDutyHeaders(held));
  assert.equal(heldResult.body.results[0].providerStatus, "acknowledged");
  const closed = await deliver(resolveOverAck.runtime, "pagerduty", "pagerduty-orders", closing, pagerDutyHeaders(closing));
  assert.equal(closed.body.results[0].action, "recorded");
  assert.equal(closed.body.results[0].providerStatus, "resolved");
  const afterClose = pagerDutyEvent({ id: "EVTACKTIE008", type: "incident.triggered", at, incident: "QACKTIE0003" });
  const refused = await deliver(resolveOverAck.runtime, "pagerduty", "pagerduty-orders", afterClose, pagerDutyHeaders(afterClose));
  assert.equal(refused.body.results[0].action, "late");
  assert.equal(refused.body.results[0].providerStatus, "resolved");
  assert.equal(refused.body.results[0].report, undefined);
  assert.equal(resolveOverAck.calls.length, 0);
  assert.equal((await reportsOf(resolveOverAck.runtime.outbox)).length, 0);

  const ackAfterResolve = await harness({ config });
  const earlyClose = pagerDutyEvent({ id: "EVTACKTIE009", type: "incident.resolved", at, incident: "QACKTIE0004" });
  const lateAck = pagerDutyEvent({ id: "EVTACKTIE010", type: "incident.acknowledged", at: same, incident: "QACKTIE0004" });
  const early = await deliver(ackAfterResolve.runtime, "pagerduty", "pagerduty-orders", earlyClose, pagerDutyHeaders(earlyClose));
  assert.equal(early.body.results[0].providerStatus, "resolved");
  const lateAckResult = await deliver(ackAfterResolve.runtime, "pagerduty", "pagerduty-orders", lateAck, pagerDutyHeaders(lateAck));
  assert.equal(lateAckResult.body.results[0].action, "late");
  assert.equal(lateAckResult.body.results[0].providerStatus, "resolved");
  const resumed = await harness({ config, dir: ackAfterResolve.dir, stateFile: ackAfterResolve.runtime.stateFile, outbox: ackAfterResolve.runtime.outbox });
  const replayClose = await deliver(resumed.runtime, "pagerduty", "pagerduty-orders", earlyClose, pagerDutyHeaders(earlyClose));
  assert.equal(replayClose.body.results[0].action, "duplicate");
  assert.equal(replayClose.body.results[0].providerStatus, "resolved");
  assert.equal(resumed.calls.length, 0);
  assert.equal((await reportsOf(resumed.runtime.outbox)).length, 0);
});

test("a later PagerDuty trigger does not hide an unacknowledgement at that instant", async () => {
  const config = await exampleConfig();
  const base = "2026-12-21T08:15:00";
  const orders = [
    ["trigger then unacknowledgement", ["triggered", "unacknowledged"], "QSTALE0001", ["EVTSTALE0001", "EVTSTALE0002"]],
    ["unacknowledgement then trigger", ["unacknowledged", "triggered"], "QSTALE0002", ["EVTSTALE0003", "EVTSTALE0004"]],
  ];
  for (const [label, pair, incident, ids] of orders) {
    const box = await harness({ config });
    const opened = pagerDutyEvent({ id: `${incident}A`, type: "incident.triggered", at: `${base}.123456781Z`, incident });
    const acknowledged = pagerDutyEvent({ id: `${incident}B`, type: "incident.acknowledged", at: `${base}.123456782Z`, incident });
    const first = await deliver(box.runtime, "pagerduty", "pagerduty-orders", opened, pagerDutyHeaders(opened));
    assert.equal(first.body.results[0].action, "investigated", label);
    assert.equal(first.body.results[0].providerStatus, "firing", label);
    const acked = await deliver(box.runtime, "pagerduty", "pagerduty-orders", acknowledged, pagerDutyHeaders(acknowledged));
    assert.equal(acked.body.results[0].providerStatus, "acknowledged", label);
    for (let index = 0; index < pair.length; index += 1) {
      const body = pagerDutyEvent({
        id: ids[index],
        type: `incident.${pair[index]}`,
        at: `${base}.123456783Z`,
        incident,
      });
      const result = await deliver(box.runtime, "pagerduty", "pagerduty-orders", body, pagerDutyHeaders(body));
      assert.equal(result.status, 200, label);
    }
    const found = await lookupOccurrences(box.runtime.stateFile, "pagerduty", incident);
    assert.equal(found.length, 1, label);
    assert.equal(found[0].providerStatus, "unacknowledged", label);
    assert.match(formatLookup("pagerduty", incident, found), /provider status: unacknowledged/);
    assert.equal(box.calls.length, 3, label);
    assert.equal((await reportsOf(box.runtime.outbox)).length, 1, label);
    const restarted = await harness({ config, dir: box.dir, stateFile: box.runtime.stateFile, outbox: box.runtime.outbox });
    const replay = pagerDutyEvent({ id: ids[1], type: `incident.${pair[1]}`, at: `${base}.123456783Z`, incident });
    const again = await deliver(restarted.runtime, "pagerduty", "pagerduty-orders", replay, pagerDutyHeaders(replay));
    assert.equal(again.body.results[0].action, "duplicate", label);
    assert.equal(again.body.results[0].providerStatus, "unacknowledged", label);
    assert.equal(restarted.calls.length, 0, label);
    const still = await lookupOccurrences(restarted.runtime.stateFile, "pagerduty", incident);
    assert.equal(still[0].providerStatus, "unacknowledged", label);
  }
});

test("a resolution reconnects a published report after the checkpoint fails", async () => {
  const config = await exampleConfig();
  const box = await harness({ config });
  const firing = groupBody([oneAlert({ startsAt: "2026-12-21T13:00:00.000Z", fingerprint: "lostlinkprint" })]);
  const firingHeaders = grafanaHeaders(firing);
  const stateDir = path.join(box.dir, "lost-link-state");
  await mkdir(stateDir);
  box.runtime.stateFile = path.join(stateDir, "webhooks.json");
  await chmod(stateDir, 0o555);
  let failed;
  try {
    failed = await deliver(box.runtime, "grafana", "grafana-orders", firing, firingHeaders);
  } finally {
    await chmod(stateDir, 0o755);
  }
  assert.equal(failed.status, 500);
  assert.equal(box.calls.length, 3);
  const names = await reportsOf(box.runtime.outbox);
  assert.equal(names.length, 1);
  const reportFile = path.join(box.runtime.outbox, "webhooks", names[0]);
  const snapshot = await readFile(reportFile, "utf8");
  assert.match(snapshot, /<!-- webhook-report-complete -->/);
  const resolved = groupBody([oneAlert({ status: "resolved", startsAt: "2026-12-21T13:00:00.000Z", fingerprint: "lostlinkprint" })]);
  const recorded = await deliver(box.runtime, "grafana", "grafana-orders", resolved, grafanaHeaders(resolved));
  assert.equal(recorded.status, 200);
  assert.equal(recorded.body.results[0].action, "recorded");
  assert.equal(recorded.body.results[0].providerStatus, "resolved");
  assert.equal(recorded.body.results[0].report, names[0]);
  assert.equal(box.calls.length, 3);
  const found = await lookupOccurrences(box.runtime.stateFile, "grafana", "lostlinkprint");
  const printed = formatLookup("grafana", "lostlinkprint", found);
  assert.match(printed, new RegExp(names[0].replace(".", "\\.")));
  assert.match(printed, /provider status: resolved/);
  assert.equal(await readFile(reportFile, "utf8"), snapshot);
  const retry = await deliver(box.runtime, "grafana", "grafana-orders", firing, firingHeaders);
  assert.equal(retry.body.results[0].action, "late");
  assert.equal(retry.body.results[0].providerStatus, "resolved");
  assert.equal(retry.body.results[0].report, names[0]);
  assert.equal(box.calls.length, 3);
  assert.equal((await reportsOf(box.runtime.outbox)).length, 1);
  assert.equal(await readFile(reportFile, "utf8"), snapshot);
});

test("the three sample deliveries authenticate and investigate once", async () => {
  const config = await exampleConfig();
  const box = await harness({ config });
  const grafana = await fixture("grafana-firing.json");
  const pager = await fixture("pagerduty-triggered.json");
  const alertmanager = await fixture("alertmanager-firing.json");
  const first = await deliver(box.runtime, "grafana", "grafana-orders", grafana, grafanaHeaders(grafana));
  const second = await deliver(box.runtime, "pagerduty", "pagerduty-orders", pager, pagerDutyHeaders(pager));
  const third = await deliver(box.runtime, "alertmanager", "alertmanager-orders", alertmanager, bearerHeaders(), { encrypted: true });
  assert.equal(first.status, 200);
  assert.equal(second.status, 200);
  assert.equal(third.status, 200);
  assert.deepEqual([first, second, third].map((result) => result.body.results[0].action), ["investigated", "investigated", "investigated"]);
  assert.equal(box.calls.length, 9);
  assert.equal((await reportsOf(box.runtime.outbox)).length, 3);
  assert.equal(box.fetches.length, 0);
});

test("a webhook report does not call an unreadable cluster healthy", async () => {
  const config = await exampleConfig();
  const box = await harness({ config });
  box.runtime.execImpl = async () => {
    throw new Error("The connection to the server 127.0.0.1:6443 was refused - did you specify the right host or port?");
  };
  const body = await fixture("grafana-firing.json");
  const result = await deliver(box.runtime, "grafana", "grafana-orders", body, grafanaHeaders(body));
  assert.equal(result.status, 200);
  assert.equal(result.body.results[0].action, "investigated");
  const report = await readFile(path.join(box.runtime.outbox, "webhooks", (await reportsOf(box.runtime.outbox))[0]), "utf8");
  assert.match(report, /^- The cluster could not be read, so nothing can be concluded\.$/m);
  assert.equal(report.includes("No failing condition was present in the collected facts."), false);
  assert.match(report, /## Not checked[\s\S]*connection to the server 127\.0\.0\.1:6443 was refused/);
});

test("two Grafana integrations that share an occurrence id are not one trusted lookup", async () => {
  const config = parseWebhookConfig({
    enabled: true,
    host: "127.0.0.1",
    port: 8788,
    maxBodyBytes: 262144,
    tls: { certFile: "", keyFile: "" },
    integrations: [
      {
        id: "grafana-demo",
        provider: "grafana",
        secretEnv: "GRAFANA_WEBHOOK_SECRET",
        rules: [{ labels: { service: "orders" }, cluster: "demo", namespace: "kafka" }],
      },
      {
        id: "grafana-lab",
        provider: "grafana",
        secretEnv: "GRAFANA_WEBHOOK_SECRET",
        rules: [{ labels: { service: "orders" }, cluster: "lab", namespace: "kafka" }],
      },
    ],
  });
  const box = await harness({ config });
  const firing = await fixture("grafana-firing.json");
  const resolved = await fixture("grafana-resolved.json");
  const stamp = String(Math.floor(NOW.getTime() / 1000));
  const headers = (body) => ({
    "X-Grafana-Alerting-Signature": signGrafana(SECRETS.GRAFANA_WEBHOOK_SECRET, stamp, body),
    "X-Grafana-Alerting-Signature-Timestamp": stamp,
  });
  const demo = await deliver(box.runtime, "grafana", "grafana-demo", firing, headers(firing));
  const lab = await deliver(box.runtime, "grafana", "grafana-lab", firing, headers(firing));
  assert.equal(demo.status, 200, JSON.stringify(demo.body));
  assert.equal(lab.status, 200, JSON.stringify(lab.body));
  const incidentId = "grafana:abc123fingerprint:2026-12-21T08:00:00.000000000Z";
  assert.equal(await trustedOccurrence(box.runtime.stateFile, incidentId), null);
  const labRow = await trustedOccurrence(box.runtime.stateFile, incidentId, {
    integrationId: "grafana-lab",
    cluster: "lab",
    namespace: "kafka",
  });
  assert.equal(labRow.cluster, "lab");
  assert.equal(labRow.integrationId, "grafana-lab");
  assert.equal(labRow.providerStatus, "firing");
  const closed = await deliver(box.runtime, "grafana", "grafana-lab", resolved, headers(resolved));
  assert.equal(closed.body.results[0].providerStatus, "resolved");
  const after = await trustedOccurrence(box.runtime.stateFile, incidentId, {
    integrationId: "grafana-lab",
    cluster: "lab",
    namespace: "kafka",
  });
  assert.equal(after.providerStatus, "resolved");
  const demoRow = await trustedOccurrence(box.runtime.stateFile, incidentId, {
    integrationId: "grafana-demo",
    cluster: "demo",
    namespace: "kafka",
  });
  assert.equal(demoRow.providerStatus, "firing");
  assert.equal(demoRow.cluster, "demo");
  const minimal = path.join(box.dir, "minimal-webhooks.json");
  await writeFile(minimal, `${JSON.stringify({
    version: 1,
    occurrences: {
      shortcut: {
        incidentId,
        provider: "grafana",
        providerStatus: "firing",
        cluster: "demo",
        namespace: "kafka",
      },
    },
  })}\n`);
  assert.equal(await trustedOccurrence(minimal, incidentId), null);
  assert.equal(await trustedOccurrence(minimal, incidentId, { cluster: "demo", namespace: "kafka" }), null);
});

function grafanaOnlyConfig(port = 8788) {
  return parseWebhookConfig({
    enabled: true,
    host: "127.0.0.1",
    port,
    maxBodyBytes: 262144,
    tls: { certFile: "", keyFile: "" },
    integrations: [{
      id: "grafana-orders",
      provider: "grafana",
      secretEnv: "GRAFANA_WEBHOOK_SECRET",
      rules: [{ labels: { service: "orders" }, cluster: "demo", namespace: "kafka" }],
    }],
  });
}

test("a webhook report and an agent note hide the credential forms that still showed", async () => {
  const secret = "QaForm91";
  const forms = [
    `password=one,${secret}`,
    `{"password":"a\n${secret}"}`,
    `{"password":"a\t${secret}"}`,
    `authorization ${secret}`,
    `redis://:9092,${secret}/x@db`,
    `{"name":"KAFKA_PASSWORD","value":"${secret}"}`,
    `{"value":"${secret}","name":"KAFKA_PASSWORD"}`,
    `pwd=${secret}`,
    `password1=${secret}`,
    `password=[redacted],${secret}`,
    `the password is ${secret}`,
    `\u201cpassword\u201d: \u201c${secret}\u201d`,
    `["--password","${secret}"]`,
    `["--password", "${secret}"]`,
    `https://example.com/hook?sig=${secret}`,
    `OAUTHBEARER a7${secret}`,
    `sasl OAUTHBEARER "${secret}"`,
    `{"oauthbearer":"${secret}"}`,
    "OAUTHBEARER +/+/",
    "OAUTHBEARER ErRoR==",
  ];
  const box = await harness({ config: grafanaOnlyConfig() });
  const body = groupBody(forms.map((summary, index) => oneAlert({
    fingerprint: `formprint${String(index).padStart(2, "0")}x`,
    startsAt: `2026-12-21T08:${String(index).padStart(2, "0")}:00.000Z`,
    summary,
  })));
  const result = await deliver(box.runtime, "grafana", "grafana-orders", body, grafanaHeaders(body));
  assert.equal(result.status, 200, JSON.stringify(result.body));
  const reports = [];
  for (const name of await reportsOf(box.runtime.outbox)) {
    reports.push(await readFile(path.join(box.runtime.outbox, "webhooks", name), "utf8"));
  }
  assert.equal(reports.length, forms.length);
  const joined = reports.join("\n");
  assert.equal(joined.includes(secret), false, joined);
  assert.equal(joined.includes("+/+/"), false, joined);
  assert.equal(joined.includes("ErRoR=="), false, joined);
  assert.match(joined, /Alert name: KafkaConsumerLag/);
  assert.match(joined, /Text withheld because it may contain a credential/);
  const memory = path.join(box.dir, "memory");
  for (const text of forms) await addAgentNote(memory, text, new Date("2026-12-21T09:00:00Z"));
  const note = await readFile(path.join(memory, "agent.md"), "utf8");
  assert.equal(note.includes(secret), false, note);
  assert.equal(note.includes("+/+/"), false, note);
  assert.equal(note.includes("ErRoR=="), false, note);
  assert.match(note, /pwd=\[redacted\]/);
  assert.match(note, /password1=\[redacted\]/);
  await rm(box.dir, { recursive: true, force: true });
});

test("a webhook report withholds one field and keeps a clean field beside it", async () => {
  const secret = "QaForm91";
  const box = await harness({ config: grafanaOnlyConfig() });
  const alert = oneAlert({
    fingerprint: "siblingprint01",
    startsAt: "2026-12-21T08:40:00.000Z",
    summary: `password=${secret}`,
  });
  alert.annotations.description = "orders group is behind";
  const body = groupBody([alert]);
  const result = await deliver(box.runtime, "grafana", "grafana-orders", body, grafanaHeaders(body));
  assert.equal(result.status, 200, JSON.stringify(result.body));
  const [name] = await reportsOf(box.runtime.outbox);
  const report = await readFile(path.join(box.runtime.outbox, "webhooks", name), "utf8");
  assert.equal(report.includes(secret), false, report);
  assert.match(report, /Alert name: KafkaConsumerLag/);
  assert.match(report, /Text withheld because it may contain a credential/);
  assert.match(report, /orders group is behind/);
  await rm(box.dir, { recursive: true, force: true });
});

test("a webhook report removes an escaped link and keeps the words around it", async () => {
  const box = await harness({ config: grafanaOnlyConfig() });
  const body = groupBody([oneAlert({
    fingerprint: "linkprint01",
    startsAt: "2026-12-21T08:41:00.000Z",
    summary: "see https:\\/\\/a.example\\/x now",
  })]);
  const result = await deliver(box.runtime, "grafana", "grafana-orders", body, grafanaHeaders(body));
  assert.equal(result.status, 200, JSON.stringify(result.body));
  const [name] = await reportsOf(box.runtime.outbox);
  const report = await readFile(path.join(box.runtime.outbox, "webhooks", name), "utf8");
  assert.match(report, /see \[link removed\] now/);
  assert.equal(report.includes("a.example"), false, report);
  assert.equal(report.includes("Text withheld because it may contain a credential"), false, report);
  await rm(box.dir, { recursive: true, force: true });
});

test("a webhook report replaces a configured secret that spans the claim and keeps the words around it", async () => {
  const span = "tail end. Provider: graf";
  const box = await harness({
    config: grafanaOnlyConfig(),
    env: { GRAFANA_WEBHOOK_SECRET: span },
  });
  const body = groupBody([oneAlert({
    fingerprint: "spanprint01",
    startsAt: "2026-12-21T08:30:00.000Z",
    summary: "Lag tail end",
  })]);
  const result = await deliver(box.runtime, "grafana", "grafana-orders", body, grafanaHeaders(body, STAMP, span));
  assert.equal(result.status, 200, JSON.stringify(result.body));
  const [name] = await reportsOf(box.runtime.outbox);
  const report = await readFile(path.join(box.runtime.outbox, "webhooks", name), "utf8");
  assert.equal(report.includes(span), false, report);
  assert.match(report, /Lag \[redacted\]ana/);
  assert.match(report, /Integration: grafana-orders/);
  assert.equal(report.includes("Text withheld because it may contain a credential"), false);
  assert.equal(box.seen.at(-1).incident.text.includes(span), false);
  const memory = path.join(box.dir, "memory");
  await addAgentNote(memory, report, new Date("2026-12-21T09:00:00Z"));
  const note = await readFile(path.join(memory, "agent.md"), "utf8");
  assert.equal(note.includes(span), false, note);
  assert.match(note, /Lag \[redacted\]ana/);
  await rm(box.dir, { recursive: true, force: true });
});

test("webhooks deliver does not print a credential-shaped id", async () => {
  const key = "AKIAIOSFODNN7EXAMPLE";
  const ordinary = "abc123fingerprint";
  const config = grafanaOnlyConfig(0);
  const box = await harness({ config, now: new Date() });
  const server = await startWebhookServer(config, box.runtime, null);
  try {
    const port = server.address().port;
    const file = path.join(box.dir, "receiver.json");
    await writeFile(file, JSON.stringify({
      enabled: true,
      host: "127.0.0.1",
      port,
      maxBodyBytes: 262144,
      tls: { certFile: "", keyFile: "" },
      integrations: [{
        id: "grafana-orders",
        provider: "grafana",
        secretEnv: "GRAFANA_WEBHOOK_SECRET",
        rules: [{ labels: { service: "orders" }, cluster: "demo", namespace: "kafka" }],
      }],
    }));
    const posted = path.join(box.dir, "alerts.json");
    await writeFile(posted, groupBody([
      oneAlert({ fingerprint: key, startsAt: "2026-12-21T08:00:00.000Z", summary: "orders lag" }),
      oneAlert({ fingerprint: ordinary, startsAt: "2026-12-21T08:01:00.000Z", summary: "orders lag again" }),
    ]));
    let stdout = "";
    let stderr = "";
    const code = await runWebhookCommand({
      positionals: ["deliver"],
      flags: { config: file, fixture: posted, integration: "grafana-orders" },
      stdout: (chunk) => { stdout += chunk; },
      stderr: (chunk) => { stderr += chunk; },
      env: SECRETS,
      loadClusters: async () => CLUSTERS,
    });
    assert.equal(code, 0, stderr + stdout);
    assert.equal(stdout.includes(key), false, stdout);
    assert.match(stdout, new RegExp(ordinary));
    const reports = [];
    for (const name of await reportsOf(box.runtime.outbox)) {
      reports.push(await readFile(path.join(box.runtime.outbox, "webhooks", name), "utf8"));
    }
    assert.ok(reports.length >= 1, stdout);
    for (const report of reports) assert.equal(report.includes(key), false, report);
    const memory = path.join(box.dir, "notes");
    await addAgentNote(memory, `${stdout}\n${reports.join("\n")}`, new Date("2026-12-21T09:00:00Z"));
    const note = await readFile(path.join(memory, "agent.md"), "utf8");
    assert.equal(note.includes(key), false, note);
    assert.match(note, new RegExp(ordinary));
  } finally {
    await new Promise((resolve) => server.close(resolve));
    await rm(box.dir, { recursive: true, force: true });
  }
});
