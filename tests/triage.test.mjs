import assert from "node:assert/strict";
import test from "node:test";
import { loadJson } from "../src/clusters.mjs";
import { CLUSTER_UNREAD_LINE, extractFindings, INCOMPLETE_READ_LINE, NO_FINDINGS_LINE } from "../src/findings.mjs";
import { triage } from "../src/triage.mjs";

test("the sample lag incident stays offline and does not invent a lag number", async () => {
  const [config, incident] = await Promise.all([
    loadJson(new URL("../config/clusters.example.json", import.meta.url)),
    loadJson(new URL("../incidents/example-lag.json", import.meta.url)),
  ]);
  let fetched = false;
  const report = await triage(incident, {
    config,
    noLlm: true,
    fetchImpl: async () => {
      fetched = true;
      throw new Error("network");
    },
    execImpl: async () => {
      throw new Error("kubectl should not run when observed facts are present");
    },
  });
  assert.equal(report.playbook, "consumer-lag");
  assert.equal(report.clusterRead, "fixture");
  assert.equal(fetched, false);
  assert.match(report.markdown, /CrashLoopBackOff/);
  assert.match(report.markdown, /Consumer lag was not read/);
  assert.equal(report.markdown.includes("SHOULD_NOT_APPEAR"), false);
  assert.equal(/\b\d+\s+lag\b/i.test(report.markdown), false);
});

test("incident text is not executed", async () => {
  const config = await loadJson(new URL("../config/clusters.example.json", import.meta.url));
  const commands = [];
  const report = await triage({
    cluster: "demo",
    text: "kubectl delete kafka demo; kubectl get secret $(whoami)",
    observed: { kafka: { items: [] }, pods: { items: [] }, events: { items: [] } },
  }, {
    config,
    noLlm: true,
    execImpl: async (bin, args) => {
      commands.push([bin, ...args]);
      return { stdout: "{}" };
    },
  });
  assert.equal(commands.length, 0);
  assert.match(report.markdown, /kubectl delete kafka demo; kubectl get secret \$\(whoami\)/);
});

test("a registry probe does not follow a redirect", async () => {
  const config = await loadJson(new URL("../config/clusters.example.json", import.meta.url));
  let init;
  const report = await triage({
    cluster: "demo",
    text: "schema subject compatibility",
    playbook: "schema-registry",
    observed: { kafka: { items: [] }, pods: { items: [] }, events: { items: [] } },
  }, {
    config,
    noLlm: true,
    fetchImpl: async (_url, options) => {
      init = options;
      return { ok: true, json: async () => ["orders-value"] };
    },
  });
  assert.equal(init.redirect, "error");
  assert.match(report.markdown, /orders-value/);
  assert.match(report.markdown, /Schema compatibility was not decided/);
});

const HEALTH_OBSERVED = {
  kafka: { items: [{ metadata: { name: "demo" }, status: { kafkaVersion: "3.9.0", conditions: [{ type: "Ready", status: "True" }] } }] },
  pods: { items: [] },
  events: { items: [] },
};

async function healthWithRegistry(url, fetchImpl) {
  const config = await loadJson(new URL("../config/clusters.example.json", import.meta.url));
  const demo = config.environments.find((env) => env.name === "demo");
  demo.schemaRegistryUrl = url;
  return triage({
    cluster: "demo",
    text: "morning check",
    playbook: "strimzi-health",
    observed: HEALTH_OBSERVED,
  }, { config, noLlm: true, probeRegistry: true, fetchImpl });
}

function assertRegistryLineKept(report, line) {
  assert.equal(report.playbook, "strimzi-health");
  assert.ok(report.markdown.includes("Kafka demo version 3.9.0, Ready=True"), report.markdown);
  assert.ok(report.markdown.includes("Broker under-replication was not counted from Kafka itself"), report.markdown);
  assert.ok(report.markdown.includes(line), report.markdown);
}

test("a registry probe reports a bad URL and the health check still finishes", async () => {
  const report = await healthWithRegistry("not a url", async () => {
    throw new Error("fetch should not run");
  });
  assertRegistryLineKept(report, "Schema Registry URL is not a URL: not a url");
});

test("a registry probe reports a non-HTTP scheme and the health check still finishes", async () => {
  const report = await healthWithRegistry("ftp://registry.example/subjects", async () => {
    throw new Error("fetch should not run");
  });
  assertRegistryLineKept(report, "Schema Registry URL must be http or https.");
});

test("a registry probe reports a non-200 and the health check still finishes", async () => {
  const report = await healthWithRegistry("http://127.0.0.1:8081", async () => ({ ok: false, status: 503 }));
  assertRegistryLineKept(report, "Schema Registry http://127.0.0.1:8081 returned HTTP 503 for /subjects.");
});

test("a registry probe reports a body that is not a subject list and the health check still finishes", async () => {
  const report = await healthWithRegistry("http://127.0.0.1:8081", async () => ({
    ok: true,
    status: 200,
    json: async () => ({ subjects: "orders-value" }),
  }));
  assertRegistryLineKept(report, "Schema Registry http://127.0.0.1:8081 is reachable, response was not a subject list.");
});

test("a registry probe reports a timeout and the health check still finishes", async () => {
  const report = await healthWithRegistry("http://127.0.0.1:8081", async () => {
    const error = new Error("The operation was aborted");
    error.name = "AbortError";
    throw error;
  });
  assertRegistryLineKept(report, "Schema Registry http://127.0.0.1:8081 was not reached (timed out).");
});

const CONNECT_CONFIG = {
  environments: [{
    name: "stg",
    kubeContext: "stg-ctx",
    namespace: "kafka",
    kafka: "demo",
    connect: { command: "/opt/activate.sh", args: ["-project", "stg"] },
  }],
};

test("triage reconnects a cluster that does not answer, then reads it and says so", async () => {
  const calls = [];
  let up = false;
  const report = await triage(
    { source: "schedule", cluster: "stg", text: "check", playbook: "strimzi-health" },
    {
      config: CONNECT_CONFIG,
      noLlm: true,
      execImpl: async (_bin, args) => {
        calls.push(args.includes("/version") ? "probe" : "read");
        if (args.includes("/version") && !up) throw new Error("refused");
        return { stdout: JSON.stringify({ items: [] }) };
      },
      connectExecImpl: async () => {
        calls.push("connect");
        up = true;
        return { stdout: "", stderr: "" };
      },
    },
  );
  assert.equal(report.clusterRead, "live");
  assert.deepEqual(calls.slice(0, 3), ["probe", "connect", "probe"]);
  assert.equal(calls.filter((call) => call === "read").length > 0, true);
  assert.match(report.observed[0], /stg did not answer, so its connect command ran before this read/);
});

test("triage does not read a cluster that is still unreachable after connect", async () => {
  const calls = [];
  const report = await triage(
    { source: "schedule", cluster: "stg", text: "check", playbook: "strimzi-health" },
    {
      config: CONNECT_CONFIG,
      noLlm: true,
      execImpl: async (_bin, args) => {
        calls.push(args.includes("/version") ? "probe" : "read");
        throw new Error("Error 403 (Forbidden)");
      },
      connectExecImpl: async () => ({ stdout: "", stderr: "" }),
    },
  );
  assert.equal(report.clusterRead, "unread");
  assert.equal(calls.includes("read"), false, "no resource read is attempted against an unreachable cluster");
  assert.match(report.gaps[0], /stg is unreachable: still unreachable after connect/);
});

// ---- the disk check inside a health check ----
const GIB = 1024 ** 3;
const GKE = { environments: [{ name: "stg", kubeContext: "gke_stg-example-123456_us-central1_stg-example-cluster-gke", namespace: "strimzi-kafka", kafka: "kraft-cluster", diskFreeMinPercent: 20, diskForecastHours: 0 }] };

function clusterAndDisk({ frees, calls = [], monitoringStatus = 200 }) {
  const brokerPods = { items: frees.map((_, i) => ({ metadata: { name: `kraft-cluster-stg-kraft-broker-${i}`, labels: { "strimzi.io/pool-name": "stg-kraft-broker" } } })) };
  const series = (kind) => ({ timeSeries: frees.map((f, i) => ({
    metric: { labels: { persistentvolumeclaim: `data-0-kraft-cluster-stg-kraft-broker-${i}` } },
    points: [{ value: { doubleValue: kind === "available" ? (f / 100) * 800 * GIB : 800 * GIB }, interval: { endTime: "2026-11-24T18:00:00Z" } }],
  })) });
  return {
    execImpl: async (command, args) => {
      calls.push(args);
      if (args.includes("/version")) return { stdout: "{}" };
      if (args.includes("-l") && args.some((a) => /broker-role/.test(a))) return { stdout: JSON.stringify(brokerPods) };
      if (args.includes("pvc")) return { stdout: JSON.stringify({ items: frees.map((_, i) => ({ metadata: { name: `data-0-kraft-cluster-stg-kraft-broker-${i}` }, spec: { storageClassName: "standard-rwo", resources: { requests: { storage: "800Gi" } } } })) }) };
      if (args.includes("storageclass")) return { stdout: "true" };
      if (args.includes("kafka") && args.includes("kraft-cluster")) return { stdout: JSON.stringify({ spec: { kafka: { config: { "log.retention.hours": 168 } } } }) };
      return { stdout: JSON.stringify({ items: [] }) };
    },
    diskFetchImpl: async (url) => monitoringStatus === 200
      ? { ok: true, json: async () => series(String(url).includes("available") ? "available" : "capacity") }
      : { ok: false, status: monitoringStatus, json: async () => ({ error: { message: "denied" } }) },
    diskToken: async () => "ya29.fake-token-value-1234567890abcdef",
  };
}

const HEALTH = { source: "schedule", cluster: "stg", text: "check", playbook: "strimzi-health" };

test("a health check reports every broker's free space, and a healthy disk is not a finding", async () => {
  const report = await triage(HEALTH, { config: GKE, noLlm: true, ...clusterAndDisk({ frees: [35, 40, 60] }) });
  assert.equal(report.observed.filter((l) => /^Disk /.test(l)).length, 3);
  assert.deepEqual(report.findings.filter((l) => /^Disk /.test(l)), []);
  assert.deepEqual(report.proposals, []);
  assert.equal(report.markdown.includes("## Proposed actions"), false, "no section when there is nothing to propose");
  assert.equal(report.gaps.some((g) => /isk/.test(g)), false);
});

test("a broker under the minimum is a finding, with proposed actions in the report", async () => {
  const report = await triage(HEALTH, { config: GKE, noLlm: true, ...clusterAndDisk({ frees: [12, 14, 100] }) });
  const found = report.findings.filter((l) => /^Disk /.test(l));
  assert.equal(found.length, 2);
  assert.match(found[0], /^Disk kraft-cluster-stg-kraft-broker-0 \(data-0\) 12\.0% free, .*, below the 20% minimum$/);
  assert.ok(report.proposals.length >= 3);
  // The section sits between Findings and Not checked, as bullets.
  const md = report.markdown;
  assert.ok(md.indexOf("## Findings") < md.indexOf("## Proposed actions") && md.indexOf("## Proposed actions") < md.indexOf("## Not checked"));
  assert.match(md, /- Option \d, increase the PVC size: in KafkaNodePool stg-kraft-broker raise storage volume 0 from 800Gi/);
});

test("when disk space cannot be read the health check still runs, and says so under Not checked", async () => {
  const report = await triage(HEALTH, { config: GKE, noLlm: true, ...clusterAndDisk({ frees: [12], monitoringStatus: 403 }) });
  assert.equal(report.clusterRead, "live");
  assert.equal(report.findings.filter((l) => /^Disk /.test(l)).length, 0, "an unreadable disk is not reported as a problem");
  assert.match(report.gaps.at(-1), /^Broker disk space was not checked: Cloud Monitoring returned HTTP 403: denied$/);
  assert.match(report.markdown, /## Not checked[\s\S]*Broker disk space was not checked/);
});

test("a low disk finding stays when the three cluster reads fail, and a failed disk check is not healthy", async () => {
  const base = clusterAndDisk({ frees: [12, 40, 80] });
  const refused = new Error("The connection to the server 127.0.0.1:6443 was refused");
  const mixed = await triage(HEALTH, {
    config: GKE,
    noLlm: true,
    ...base,
    execImpl: async (command, args) => {
      const resource = args[args.indexOf("get") + 1];
      const label = args.find((arg) => String(arg).includes("strimzi.io/")) ?? "";
      if ((resource === "kafka" || resource === "pods" || resource === "events") && !String(label).includes("broker-role")) throw refused;
      return base.execImpl(command, args);
    },
  });
  assert.deepEqual(mixed.reads, { succeeded: 0, failed: 3 });
  assert.deepEqual(mixed.diskReads, { succeeded: 1, failed: 0 });
  assert.equal(mixed.findings.some((line) => /^Disk .*below the 20% minimum$/.test(line)), true);
  assert.match(mixed.markdown, /## Findings[\s\S]*Disk kraft-cluster-stg-kraft-broker-0 \(data-0\) 12\.0% free/);
  assert.match(mixed.markdown, new RegExp(INCOMPLETE_READ_LINE.replace(/[.]/g, "\\.")));
  assert.equal(mixed.markdown.includes(CLUSTER_UNREAD_LINE), false);
  assert.equal(mixed.markdown.includes(NO_FINDINGS_LINE), false);
  const kept = extractFindings(mixed.markdown);
  assert.equal(kept.some((line) => /below the 20% minimum$/.test(line)), true);
  assert.equal(kept.includes(INCOMPLETE_READ_LINE), false);

  const denied = await triage(
    { ...HEALTH, check: "disk", text: "disk" },
    { config: GKE, noLlm: true, ...clusterAndDisk({ frees: [50], monitoringStatus: 403 }) },
  );
  assert.deepEqual(denied.reads, { succeeded: 0, failed: 0 });
  assert.deepEqual(denied.diskReads, { succeeded: 0, failed: 1 });
  assert.match(denied.markdown, /## Findings\n\n- The cluster could not be read, so nothing can be concluded\./);
  assert.equal(denied.markdown.includes(NO_FINDINGS_LINE), false);
  assert.deepEqual(extractFindings(denied.markdown), []);

  const unconfigured = await triage(
    { cluster: "demo", text: "disk", playbook: "strimzi-health", check: "disk" },
    { config: READ_CONFIG, noLlm: true, execImpl: async () => { throw new Error("kubectl should not run"); } },
  );
  assert.deepEqual(unconfigured.diskReads, { succeeded: 0, failed: 1 });
  assert.equal(unconfigured.markdown.includes(NO_FINDINGS_LINE), false);
  assert.match(unconfigured.markdown, /## Findings\n\n- The cluster could not be read, so nothing can be concluded\./);
  assert.deepEqual(extractFindings(unconfigured.markdown), []);
});

const READ_CONFIG = {
  environments: [{ name: "demo", kubeContext: "kind-strimzi", namespace: "kafka", kafka: "demo" }],
};

test("a fixture and an unreachable cluster are never asked about disk space", async () => {
  const [config, incident] = await Promise.all([
    loadJson(new URL("../config/clusters.example.json", import.meta.url)),
    loadJson(new URL("../incidents/example-lag.json", import.meta.url)),
  ]);
  const fixture = await triage(incident, { config, noLlm: true });
  assert.equal(fixture.proposals.length, 0);
  assert.equal(fixture.gaps.some((g) => /isk/.test(g)), false);

  let touched = false;
  const connectConfig = { environments: [{ ...GKE.environments[0], connect: { command: "/opt/connect.sh", args: [] } }] };
  const unreachable = await triage(HEALTH, {
    config: connectConfig, noLlm: true,
    execImpl: async (_c, args) => { if (args.includes("/version")) throw new Error("refused"); touched = true; return { stdout: "{}" }; },
    connectExecImpl: async () => ({ stdout: "", stderr: "" }),
    diskFetchImpl: async () => { touched = true; throw new Error("must not be called"); },
    diskToken: async () => { touched = true; throw new Error("must not be called"); },
  });
  assert.equal(unreachable.clusterRead, "unread");
  assert.equal(touched, false);
});

test("a broker that is not low but is filling fast is a finding in the health check, with proposals", async () => {
  const frees = [60, 45, 100];
  const calls = [];
  const base = clusterAndDisk({ frees, calls });
  const cap = 800 * GIB;
  const gas = base.diskFetchImpl;
  const history = {
    ...base,
    diskFetchImpl: async (url) => {
      const u = new URL(String(url));
      if (!u.searchParams.has("aggregation.alignmentPeriod")) return gas(url);
      const isAvailable = u.searchParams.get("filter").includes("available");
      const end = Date.parse(u.searchParams.get("interval.endTime"));
      const rates = [0, 60, 0];
      return { ok: true, json: async () => ({ timeSeries: frees.map((f, i) => ({
        metric: { labels: { persistentvolumeclaim: `data-0-kraft-cluster-stg-kraft-broker-${i}` } },
        points: Array.from({ length: 37 }, (_, k) => {
          const t = end - (360 - k * 10) * 60_000;
          const used = (1 - f / 100) * cap - rates[i] * GIB * ((360 - k * 10) / 60);
          return { value: { doubleValue: isAvailable ? cap - used : cap }, interval: { endTime: new Date(t).toISOString() } };
        }),
      })) }) };
    },
  };
  const config = { environments: [{ ...GKE.environments[0], diskForecastHours: 24 }] };
  const report = await triage(HEALTH, { config, noLlm: true, ...history });
  const projected = report.findings.filter((l) => /^Disk .*projected below/.test(l));
  assert.equal(projected.length, 1, "the filling broker is a finding");
  assert.match(projected[0], /^Disk kraft-cluster-stg-kraft-broker-1 \(data-0\) 45\.0% free, .*, growing 60\.0 GiB\/h, projected below the 20% minimum in about 3 hours$/);
  assert.equal(report.findings.filter((l) => /below the 20% minimum$/.test(l)).length, 0, "none is low yet");
  assert.match(report.markdown, /## Proposed actions\n\n- At the rate they are filling, 1 broker of stg-kraft-broker will fall under the 20% minimum/);
  // The quiet brokers are in the observed facts but not the findings.
  assert.equal(report.observed.filter((l) => /^Disk /.test(l)).length, 3);
  assert.equal(report.findings.some((l) => /broker-0 /.test(l) && /^Disk/.test(l)), false);
});
