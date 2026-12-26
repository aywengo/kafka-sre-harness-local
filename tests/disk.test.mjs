import assert from "node:assert/strict";
import { mkdir, mkdtemp, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { collectEnvironmentDay, readFindingsFile } from "../src/journal.mjs";
import { appendAction, readActionsSince } from "../src/memory.mjs";
import { classifyArgv } from "../src/policy.mjs";
import { measuredParts } from "../src/triage.mjs";
import {
  attachForecasts, collectDisk, diskLine, evaluateDisk, fetchHistory, fetchLatest, fitGrowth, hoursPhrase, monitoringTarget,
  parseKubeContext, proposeDisk, quantityGiB, tokenProvider, urgency,
} from "../src/disk.mjs";

const GIB = 1024 ** 3;
const CTX = "gke_stg-example-123456_us-central1_stg-example-cluster-gke";
// The forecast is off here: these tests are about the reading of free space now, and its stubs have one point per series.
const ENV = { name: "stg", kubeContext: CTX, namespace: "strimzi-kafka", kafka: "kraft-cluster", diskFreeMinPercent: 20, diskForecastHours: 0 };
const TOKEN = "ya29.a0AfH6SMBx-secret-token-value-1234567890abcdef";

const reading = (pvc, free, total = 800 * GIB) => ({ pvc, free: (free / 100) * total, total });
const maps = (list) => ({
  available: new Map(list.map((r) => [r.pvc, { value: r.free, at: "2026-11-24T18:00:00Z" }])),
  capacity: new Map(list.map((r) => [r.pvc, { value: r.total, at: "2026-11-24T18:00:00Z" }])),
});
const brokers = (n, pool = "stg-kraft-broker") => Array.from({ length: n }, (_, i) => ({ pod: `kraft-cluster-stg-kraft-broker-${i}`, pool }));
const pvcOf = (i, vol = 0) => `data-${vol}-kraft-cluster-stg-kraft-broker-${i}`;

test("a GKE kube context names its project and cluster; anything else does not", () => {
  assert.deepEqual(parseKubeContext(CTX), { project: "stg-example-123456", location: "us-central1", cluster: "stg-example-cluster-gke" });
  assert.equal(parseKubeContext("kind-strimzi"), null);
  assert.equal(parseKubeContext(""), null);
  assert.equal(parseKubeContext(undefined), null);
});

test("monitoringTarget derives from the context, honours an override, can be switched off, and refuses odd names", () => {
  assert.deepEqual(monitoringTarget(ENV), { ok: true, project: "stg-example-123456", cluster: "stg-example-cluster-gke" });
  assert.deepEqual(monitoringTarget({ ...ENV, monitoring: { project: "other-project-123456", cluster: "other-cluster" } }), { ok: true, project: "other-project-123456", cluster: "other-cluster" });
  assert.deepEqual(monitoringTarget({ ...ENV, monitoring: { cluster: "only-cluster" } }), { ok: true, project: "stg-example-123456", cluster: "only-cluster" }, "a partial override fills the rest from the context");

  assert.match(monitoringTarget({ ...ENV, monitoring: false }).reason, /switched off/);
  assert.match(monitoringTarget({ ...ENV, kubeContext: "kind-strimzi" }).reason, /not a GKE context/);
  // These end up inside a Cloud Monitoring filter, so they must be plain names.
  for (const bad of ['x" OR metric.type="y', "UPPER", "a b", "a\"b", "", "x"]) {
    assert.equal(monitoringTarget({ ...ENV, monitoring: { project: bad, cluster: "ok-cluster" } }).ok, false, `project ${JSON.stringify(bad)}`);
  }
  assert.equal(monitoringTarget({ ...ENV, monitoring: { project: "ok-project-123", cluster: 'a" OR 1=1' } }).ok, false);
  assert.equal(monitoringTarget({ ...ENV, namespace: 'x" OR 1' }).ok, false, "the namespace is validated too");
});

test("tokenProvider caches for a while, validates what it gets, and never repeats what gcloud printed", async () => {
  let calls = 0;
  let clock = 1000;
  const token = tokenProvider({ exec: async (cmd, args) => { calls += 1; assert.deepEqual([cmd, ...args], ["gcloud", "auth", "print-access-token"]); return { stdout: `${TOKEN}\n` }; }, ttlMs: 60_000, now: () => clock });
  assert.equal(await token(), TOKEN);
  assert.equal(await token(), TOKEN);
  assert.equal(calls, 1, "cached");
  clock += 61_000;
  await token();
  assert.equal(calls, 2, "asked again after the ttl");

  const fails = tokenProvider({ exec: async () => { const e = new Error("boom"); e.stderr = "ERROR: Reauthentication required.\nplease run gcloud auth login"; throw e; } });
  await assert.rejects(fails, (e) => /gcloud could not provide an access token: ERROR: Reauthentication required\./.test(e.message) && !e.message.includes("please run"));

  const junk = tokenProvider({ exec: async () => ({ stdout: "<html>not a token</html>" }) });
  await assert.rejects(junk, /not an access token/);
  const empty = tokenProvider({ exec: async () => ({ stdout: "" }) });
  await assert.rejects(empty, /not an access token/);

  // A secret in gcloud's own error output is scrubbed, not passed along.
  const leaky = tokenProvider({ exec: async () => { const e = new Error("x"); e.stderr = "failed using xoxb-1234567890-abcdefghij"; throw e; } });
  await assert.rejects(leaky, (e) => !e.message.includes("xoxb-1234567890"));
});

test("fetchLatest asks one fixed host, read-only, with a validated filter, and keeps the newest reading per PVC", async () => {
  const requests = [];
  const point = (v, end) => ({ value: { doubleValue: v }, interval: { endTime: end } });
  const fetchImpl = async (url, init) => {
    requests.push({ url: String(url), init });
    return { ok: true, json: async () => ({ timeSeries: [
      { metric: { labels: { persistentvolumeclaim: "data-0-a" } }, points: [point(10, "2026-11-24T18:05:00Z")] },
      { metric: { labels: { persistentvolumeclaim: "data-0-a" } }, points: [point(99, "2026-11-24T18:01:00Z")] },
      { metric: { labels: { persistentvolumeclaim: "data-0-b" } }, points: [{ value: { int64Value: "7" }, interval: { endTime: "2026-11-24T18:05:00Z" } }] },
      { metric: { labels: { persistentvolumeclaim: "data-0-c" } }, points: [{ value: {}, interval: {} }] },
      { metric: { labels: {} }, points: [point(1, "2026-11-24T18:05:00Z")] },
    ] }) };
  };
  const result = await fetchLatest({ project: "stg-example-123456", cluster: "stg-example-cluster-gke", namespace: "strimzi-kafka", metric: "kubelet_volume_stats_available_bytes", token: TOKEN, fetchImpl, now: new Date("2026-11-24T18:10:00Z") });
  assert.deepEqual([...result].map(([pvc, r]) => [pvc, r.value]), [["data-0-a", 10], ["data-0-b", 7]], "newest per PVC, int64 read, unusable points skipped");

  const [{ url, init }] = requests;
  const parsed = new URL(url);
  assert.equal(parsed.origin, "https://monitoring.googleapis.com", "the token only ever goes to this host");
  assert.equal(parsed.pathname, "/v3/projects/stg-example-123456/timeSeries");
  assert.equal(parsed.searchParams.get("filter"), 'metric.type="prometheus.googleapis.com/kubelet_volume_stats_available_bytes/gauge" AND resource.labels.cluster="stg-example-cluster-gke" AND resource.labels.namespace="strimzi-kafka"');
  assert.equal(parsed.searchParams.get("interval.endTime"), "2026-11-24T18:10:00.000Z");
  assert.equal(parsed.searchParams.get("interval.startTime"), "2026-11-24T18:00:00.000Z");
  assert.equal(init.headers.authorization, `Bearer ${TOKEN}`);
  assert.equal(init.redirect, "error", "a redirect is an error, so the token cannot be bounced to another host");
  assert.equal(init.method, undefined, "a GET");
  assert.equal(url.includes(TOKEN), false, "the token is a header, never in the URL");
});

test("fetchLatest follows pages, and reports failures without the token", async () => {
  const pages = [
    { timeSeries: [{ metric: { labels: { persistentvolumeclaim: "p1" } }, points: [{ value: { doubleValue: 1 }, interval: { endTime: "b" } }] }], nextPageToken: "NEXT" },
    { timeSeries: [{ metric: { labels: { persistentvolumeclaim: "p2" } }, points: [{ value: { doubleValue: 2 }, interval: { endTime: "b" } }] }] },
  ];
  const urls = [];
  const paged = await fetchLatest({ project: "p-123456", cluster: "c", namespace: "n", metric: "m", token: TOKEN, fetchImpl: async (url) => { urls.push(String(url)); return { ok: true, json: async () => pages[urls.length - 1] }; } });
  assert.deepEqual([...paged.keys()], ["p1", "p2"]);
  assert.equal(new URL(urls[1]).searchParams.get("pageToken"), "NEXT");

  const base = { project: "p-123456", cluster: "c", namespace: "n", metric: "m", token: TOKEN };
  await assert.rejects(fetchLatest({ ...base, fetchImpl: async () => ({ ok: false, status: 403, json: async () => ({ error: { message: "Permission denied on project\nsecond line" } }) }) }),
    (e) => e.message === "Cloud Monitoring returned HTTP 403: Permission denied on project" && !e.message.includes(TOKEN));
  await assert.rejects(fetchLatest({ ...base, fetchImpl: async () => ({ ok: false, status: 500, json: async () => { throw new Error("no body"); } }) }), /HTTP 500$/);
  await assert.rejects(fetchLatest({ ...base, fetchImpl: async () => { throw new Error(`connect failed with ${TOKEN}`); } }), (e) => e.message === "Cloud Monitoring was not reached." && !e.message.includes(TOKEN));
  await assert.rejects(fetchLatest({ ...base, fetchImpl: async () => { const e = new Error("t"); e.name = "TimeoutError"; throw e; } }), /timed out/);
});

test("evaluateDisk matches broker volumes, ignores everything else, and names brokers with no reading", () => {
  const m = maps([
    reading(pvcOf(0), 35), reading(pvcOf(1), 12), reading(pvcOf(1, 1), 60),
    reading("data-0-kraft-cluster-stg-kraft-controller-100", 98, 10 * GIB), // a controller, not a broker
    reading("some-other-claim", 5), // not a data volume
    { pvc: pvcOf(2), free: 50, total: 0 }, // no capacity: unusable
  ]);
  const { rows, unmeasured } = evaluateDisk({ brokers: brokers(4), ...m, minFreePercent: 20 });
  assert.deepEqual(rows.map((r) => [r.pod.slice(-8), r.volume, Math.round(r.freePercent), r.low]), [
    ["broker-0", "data-0", 35, false], ["broker-1", "data-0", 12, true], ["broker-1", "data-1", 60, false],
  ]);
  assert.deepEqual(unmeasured, ["kraft-cluster-stg-kraft-broker-2", "kraft-cluster-stg-kraft-broker-3"], "no reading is reported, never assumed fine");
  assert.equal(rows[0].pool, "stg-kraft-broker");
  assert.equal(evaluateDisk({ brokers: brokers(2), ...maps([reading(pvcOf(0), 20)]), minFreePercent: 20 }).rows[0].low, false, "exactly the minimum is not below it");
  assert.equal(evaluateDisk({ brokers: brokers(2), ...maps([reading(pvcOf(0), 19.9)]), minFreePercent: 20 }).rows[0].low, true);
});

test("a disk line reads like the other findings, and only a low one says it is below the minimum", () => {
  const { rows } = evaluateDisk({ brokers: brokers(2), ...maps([reading(pvcOf(0), 37.5, 786.4 * GIB), reading(pvcOf(1), 14.2, 786.4 * GIB)]), minFreePercent: 20 });
  assert.equal(diskLine(rows[0], 20), "Disk kraft-cluster-stg-kraft-broker-0 (data-0) 37.5% free, 294.9 of 786.4 GiB");
  assert.equal(diskLine(rows[1], 20), "Disk kraft-cluster-stg-kraft-broker-1 (data-0) 14.2% free, 111.7 of 786.4 GiB, below the 20% minimum");
});

test("quantityGiB reads Kubernetes sizes and declines forms it does not know", () => {
  assert.equal(quantityGiB("800Gi"), 800);
  assert.equal(quantityGiB("1Ti"), 1024);
  assert.equal(quantityGiB("2048Mi"), 2);
  assert.ok(Math.abs(quantityGiB("500G") - 465.66) < 0.01, "decimal gigabytes");
  assert.equal(quantityGiB("1.5Gi"), 1.5);
  for (const bad of ["", "big", "10Zi", null, undefined, "-5Gi"]) assert.equal(quantityGiB(bad), null, String(bad));
});

const lowRows = (frees, pool = "stg-kraft-broker") => evaluateDisk({ brokers: brokers(frees.length, pool), ...maps(frees.map((f, i) => reading(pvcOf(i), f))), minFreePercent: 20 }).rows;
const FACTS = { pools: { "stg-kraft-broker": { request: "800Gi", storageClass: "standard-rwo", allowVolumeExpansion: true, replicas: 5 } }, retention: { "log.retention.ms": 604800000 } };

test("nothing is proposed while every broker is above the minimum", () => {
  assert.deepEqual(proposeDisk({ rows: lowRows([35, 40, 60]), minFreePercent: 20, facts: FACTS }), []);
  assert.deepEqual(proposeDisk({ rows: [], minFreePercent: 20 }), []);
});

test("an evenly full pool is offered a bigger volume, more brokers and less retention, with its real numbers", () => {
  const out = proposeDisk({ rows: lowRows([12, 14, 15, 16, 13]), minFreePercent: 20, facts: FACTS });
  assert.match(out[0], /^Free space is under the 20% minimum on 5 brokers of stg-kraft-broker: .*\(data-0\) 12\.0%.*The pool as a whole has 14\.0% free\.$/);
  assert.equal(out.some((l) => /rebalance onto/.test(l)), false, "no empty brokers to rebalance onto");
  const grow = out.find((l) => /increase the PVC size/.test(l));
  // used 88% of 800: needs about 800*0.88/0.6 = 1173, rounded up to 50.
  assert.match(grow, /^Option 1, increase the PVC size: in KafkaNodePool stg-kraft-broker raise storage volume 0 from 800Gi to about 1200Gi, which leaves roughly 40% free on the fullest broker at today's usage\. Storage class standard-rwo allows volume expansion\.$/);
  const add = out.find((l) => /add brokers/.test(l));
  assert.match(add, /^Option 2, add brokers: raise spec\.replicas of KafkaNodePool stg-kraft-broker from 5 to about 8, then rebalance with a Cruise Control KafkaRebalance \(add-brokers\)\./);
  assert.match(out.find((l) => /limit retention/.test(l)), /^Option 3, limit retention: .* The brokers currently default to log\.retention\.ms=604800000\. This harness does not measure per-topic size/);
});

test("when some brokers are nearly empty, rebalancing comes first and adding brokers is said to be unnecessary", () => {
  const out = proposeDisk({ rows: lowRows([15, 18, 16, 100, 100]), minFreePercent: 20, facts: FACTS });
  assert.match(out[1], /^Option 1, rebalance onto the brokers that have room: kraft-cluster-stg-kraft-broker-3 \(100\.0% free\), kraft-cluster-stg-kraft-broker-4 \(100\.0% free\) are mostly empty while .* are under the minimum\. Run a Cruise Control KafkaRebalance \(full\)/);
  assert.match(out[2], /^Option 2, increase the PVC size/);
  assert.equal(out.some((l) => /^Option \d, add brokers/.test(l)), false, "not offered when the pool already has the room");
  assert.match(out.find((l) => /^Note: adding brokers is not needed/.test(l)), /the 5 brokers already have enough room in total \(.*% free overall\); it is the spread that is uneven, not the capacity/);
  assert.match(out.at(-1), /^Option 3, limit retention/, "options are numbered by what is actually offered, so the skipped one leaves no gap");
});

test("a storage class that cannot expand, or facts that could not be read, are said so and not guessed", () => {
  const noExpand = proposeDisk({ rows: lowRows([12, 14]), minFreePercent: 20, facts: { pools: { "stg-kraft-broker": { request: "800Gi", storageClass: "slow", allowVolumeExpansion: false, replicas: 2 } } } });
  assert.match(noExpand.find((l) => /increase the PVC size/.test(l)), /Storage class slow does NOT allow volume expansion, so this means moving to a new pool/);

  const unknown = proposeDisk({ rows: lowRows([12, 14]), minFreePercent: 20, facts: {} });
  const grow = unknown.find((l) => /increase the PVC size/.test(l));
  assert.match(grow, /raise storage volume 0 to a larger size\. Whether the storage class allows volume expansion could not be read, so check it first\./);
  assert.equal(/from .* to about/.test(grow), false, "no size is invented");
  assert.equal(/currently default/.test(unknown.find((l) => /limit retention/.test(l))), false, "no retention default is invented");
  assert.match(unknown.find((l) => /add brokers/.test(l)), /from 2 to about/, "the broker count falls back to what was measured");
});

// ---- collectDisk, with everything stubbed ----
const BROKER_PODS = (n, pool = "stg-kraft-broker") => ({ items: Array.from({ length: n }, (_, i) => ({ metadata: { name: `kraft-cluster-stg-kraft-broker-${i}`, labels: { "strimzi.io/pool-name": pool, "strimzi.io/broker-role": "true" } } })) });

function stubs({ frees, brokersN = frees.length, monitoringError = null, calls = [], kubectlFails = null }) {
  const series = (metric) => ({ timeSeries: frees.map((f, i) => ({
    metric: { labels: { persistentvolumeclaim: pvcOf(i) } },
    points: [{ value: { doubleValue: metric === "available" ? (f / 100) * 800 * GIB : 800 * GIB }, interval: { endTime: "2026-11-24T18:00:00Z" } }],
  })) });
  return {
    execImpl: async (command, args) => {
      calls.push([command, ...args]);
      if (kubectlFails) throw new Error(kubectlFails);
      if (args.includes("pods")) return { stdout: JSON.stringify(BROKER_PODS(brokersN)) };
      if (args.includes("pvc")) return { stdout: JSON.stringify({ items: frees.map((_, i) => ({ metadata: { name: pvcOf(i) }, spec: { storageClassName: "standard-rwo", resources: { requests: { storage: "800Gi" } } } })) }) };
      if (args.includes("storageclass")) return { stdout: "true" };
      if (args.includes("kafka")) return { stdout: JSON.stringify({ spec: { kafka: { config: { "log.retention.hours": 168, "sasl.jaas.config": "password=hunter2", "log.message.format.version": "3.0" } } } }) };
      throw new Error(`unexpected ${args.join(" ")}`);
    },
    fetchImpl: async (url) => {
      if (monitoringError) return { ok: false, status: monitoringError, json: async () => ({ error: { message: "denied" } }) };
      return { ok: true, json: async () => series(String(url).includes("available") ? "available" : "capacity") };
    },
    token: async () => TOKEN,
  };
}

test("collectDisk reports every broker, makes no proposal while all are fine, and only ever reads", async () => {
  const calls = [];
  const out = await collectDisk(ENV, { ...stubs({ frees: [35, 40, 60], calls }), now: new Date("2026-11-24T18:05:00Z") });
  assert.equal(out.lines.length, 3);
  assert.match(out.lines[0], /^Disk kraft-cluster-stg-kraft-broker-0 \(data-0\) 35\.0% free, 280\.0 of 800\.0 GiB$/);
  assert.deepEqual(out.gaps, []);
  assert.deepEqual(out.proposals, []);
  assert.equal(calls.length, 1, "one broker listing, and nothing else while there is nothing to propose");
  for (const argv of calls) {
    assert.equal(classifyArgv(argv).allow, true, argv.join(" "));
    assert.equal(argv.includes("get"), true);
    assert.equal(argv.some((a) => /exec|secret|delete|apply/.test(a)), false);
  }
  assert.ok(calls[0].includes("strimzi.io/cluster=kraft-cluster,strimzi.io/broker-role=true"));
});

test("a broker under the minimum becomes a finding, and the proposals use what was read about the volumes and retention", async () => {
  const calls = [];
  const out = await collectDisk(ENV, { ...stubs({ frees: [12, 14, 15, 100, 100], calls }), now: new Date("2026-11-24T18:05:00Z") });
  assert.equal(out.lines.filter((l) => /below the 20% minimum/.test(l)).length, 3);
  assert.equal(out.rows.filter((r) => r.low).length, 3);
  assert.ok(out.proposals.length >= 4);
  const text = out.proposals.join("\n");
  assert.match(text, /from 800Gi to about/);
  assert.match(text, /Storage class standard-rwo allows volume expansion/);
  assert.match(text, /log\.retention\.hours=168/);
  // Only the retention settings are taken from the Kafka config; nothing else in it is ever shown.
  assert.equal(text.includes("hunter2"), false);
  assert.equal(text.includes("sasl.jaas"), false);
  assert.equal(text.includes("message.format"), false);
  // The extra reads (PVCs, storage class, Kafka) happen only because something was low, and are all plain gets.
  for (const argv of calls) assert.equal(classifyArgv(argv).allow, true, argv.join(" "));
  assert.ok(calls.some((a) => a.includes("pvc")) && calls.some((a) => a.includes("storageclass")));
});

test("a broker with no reading is named as unmeasured, so it can never pass silently", async () => {
  const out = await collectDisk(ENV, { ...stubs({ frees: [35, 40], brokersN: 4 }) });
  assert.equal(out.lines.length, 2);
  assert.deepEqual(out.gaps.map((g) => g.replace(/\d+ minutes/, "N minutes")), [
    "No disk reading in the last N minutes for kraft-cluster-stg-kraft-broker-2, kraft-cluster-stg-kraft-broker-3, so their free space is unknown.",
  ]);
  assert.deepEqual(out.reads, { succeeded: 0, failed: 0, partial: 1 });
});

test("a disk check that cannot run says why and never throws, and never calls out when it has no target", async () => {
  const gap = async (env, extra = {}) => (await collectDisk(env, { ...stubs({ frees: [35] }), ...extra })).gaps[0];

  assert.match(await gap({ ...ENV, kubeContext: "kind-strimzi" }), /^Broker disk space was not checked: its kube context is not a GKE context/);
  assert.match(await gap({ ...ENV, monitoring: false }), /switched off/);
  assert.match(await gap(ENV, { token: async () => { throw new Error("gcloud could not provide an access token: ERROR: Reauthentication required."); } }), /gcloud could not provide an access token: ERROR: Reauthentication required\./);
  assert.match(await gap(ENV, { ...stubs({ frees: [35], monitoringError: 403 }) }), /Cloud Monitoring returned HTTP 403: denied/);
  assert.match(await gap(ENV, { ...stubs({ frees: [35], kubectlFails: "Unable to connect to the server" }) }), /the broker pods could not be listed \(Unable to connect to the server\)/);
  assert.match(await gap(ENV, { ...stubs({ frees: [35], brokersN: 0 }) }), /no pods labelled strimzi\.io\/broker-role=true were found/);
  assert.match(await gap(ENV, { ...stubs({ frees: [] , brokersN: 2 }) }), /Cloud Monitoring has no volume readings for strimzi-kafka in the last 10 minutes/);

  // No target means no call of any kind, not even to list pods.
  const calls = [];
  let fetched = false;
  await collectDisk({ ...ENV, kubeContext: "kind-strimzi" }, { execImpl: async (...a) => { calls.push(a); return { stdout: "{}" }; }, fetchImpl: async () => { fetched = true; }, token: async () => { throw new Error("must not ask for a token"); } });
  assert.deepEqual(calls, []);
  assert.equal(fetched, false);
});

test("the access token never appears in anything collectDisk returns", async () => {
  const everything = JSON.stringify(await collectDisk(ENV, { ...stubs({ frees: [12, 14, 15, 100] }) }));
  assert.equal(everything.includes(TOKEN), false);
  const failing = JSON.stringify(await collectDisk(ENV, { ...stubs({ frees: [12], monitoringError: 401 }) }));
  assert.equal(failing.includes(TOKEN), false);
});

test("the threshold is per environment, and a stricter one flags what a looser one does not", async () => {
  const loose = await collectDisk({ ...ENV, diskFreeMinPercent: 20 }, { ...stubs({ frees: [30, 35] }) });
  assert.equal(loose.rows.filter((r) => r.low).length, 0);
  const strict = await collectDisk({ ...ENV, diskFreeMinPercent: 40 }, { ...stubs({ frees: [30, 35] }) });
  assert.equal(strict.rows.filter((r) => r.low).length, 2);
  assert.match(strict.lines[0], /below the 40% minimum$/);
  const dflt = await collectDisk({ ...ENV, diskFreeMinPercent: undefined }, { ...stubs({ frees: [19, 25] }) });
  assert.equal(dflt.rows.filter((r) => r.low).length, 1, "20 when nothing is set");
});

// ---- the forecast ----
const HOUR = 3_600_000;
const T0 = Date.parse("2026-11-24T12:00:00Z");

// Points every 10 minutes for `hours`, from a function of elapsed hours.
const points = (hours, valueAt, step = 1 / 6) => {
  const out = [];
  for (let h = 0; h <= hours + 1e-9; h += step) out.push({ t: T0 + Math.round(h * HOUR), v: valueAt(h) });
  return out;
};

test("fitGrowth on a plain growing volume: rate, fit quality, and hours to the minimum", () => {
  const cap = 800 * GIB;
  const availableAt = (h) => cap - (400 + 50 * h) * GIB; // used = 400 + 50h
  const fit = fitGrowth(points(6, availableAt), points(6, () => cap), { minFreePercent: 20 });
  assert.equal(fit.ok, true);
  assert.ok(Math.abs(fit.bytesPerHour / GIB - 50) < 0.01, `rate ${fit.bytesPerHour / GIB}`);
  assert.ok(fit.rSquared > 0.999);
  assert.equal(Math.round(fit.spanHours), 6);
  // At the end used is 700 GiB; 640 is the limit, so it is already past it.
  assert.equal(fit.hoursToMinimum, 0);
  const early = fitGrowth(points(2, availableAt), points(2, () => cap), { minFreePercent: 20 });
  // At 2h used is 500 GiB; 140 GiB left at 50 GiB/h is 2.8 hours.
  assert.ok(Math.abs(early.hoursToMinimum - 2.8) < 0.01, `hours ${early.hoursToMinimum}`);
});

test("fitGrowth is not fooled by growing the PVC during the window, because it works from used bytes", () => {
  // Used grows 20 GiB/h the whole time; at hour 3 the volume is grown from 500 to 800 GiB.
  const capAt = (h) => (h < 3 ? 500 : 800) * GIB;
  const availableAt = (h) => capAt(h) - (200 + 20 * h) * GIB;
  const fit = fitGrowth(points(6, availableAt), points(6, capAt), { minFreePercent: 20 });
  assert.equal(fit.ok, true);
  assert.ok(Math.abs(fit.bytesPerHour / GIB - 20) < 0.01, "the resize does not look like growth or shrinkage");
  // Judged against the volume as it is now (800 GiB), not as it was.
  // used at the end = 320; limit = 640; 320 left at 20/h = 16 hours.
  assert.ok(Math.abs(fit.hoursToMinimum - 16) < 0.05, `hours ${fit.hoursToMinimum}`);
  // Free percentage alone would have gone UP at the resize and hidden the trend.
  assert.ok(100 * availableAt(3.2) / capAt(3.2) > 100 * availableAt(2.8) / capAt(2.8));
});

test("fitGrowth says so when there is not enough history, and does not guess from a line that does not fit", () => {
  const cap = 800 * GIB;
  assert.deepEqual(fitGrowth([], [], { minFreePercent: 20 }), { ok: false, reason: "history" });
  assert.equal(fitGrowth(points(1, () => cap / 2), points(1, () => cap), { minFreePercent: 20 }).reason, "history", "under two hours");
  assert.equal(fitGrowth(points(6, () => cap / 2, 1.5), points(6, () => cap, 1.5), { minFreePercent: 20 }).reason, "history", "fewer than six points");

  // A saw-tooth: Kafka fills and then deletes old segments. No honest line through it.
  const saw = (h) => cap - (300 + 150 * (h % 1.5)) * GIB;
  const erratic = fitGrowth(points(6, saw), points(6, () => cap), { minFreePercent: 20 });
  assert.equal(erratic.ok, false);
  assert.equal(erratic.reason, "erratic");
  assert.ok(erratic.rSquared < 0.5);

  // Flat is fine: a rate of about zero, never reaching the minimum.
  const flat = fitGrowth(points(6, () => cap / 2), points(6, () => cap), { minFreePercent: 20 });
  assert.equal(flat.ok, false, "a constant series has no line to describe (r-squared 0), so no forecast is made, rightly");
  const falling = fitGrowth(points(6, (h) => cap - (500 - 30 * h) * GIB), points(6, () => cap), { minFreePercent: 20 });
  assert.equal(falling.ok, true);
  assert.equal(falling.hoursToMinimum, Infinity, "a volume that is emptying never reaches it");
  assert.ok(falling.bytesPerHour < 0);
});

test("fitGrowth ignores impossible points and never divides by a zero capacity", () => {
  const cap = 800 * GIB;
  const avail = points(6, (h) => cap - (400 + 50 * h) * GIB);
  avail[3] = { t: avail[3].t, v: -5 };
  avail[4] = { t: avail[4].t, v: cap * 2 };
  const fit = fitGrowth(avail, points(6, () => cap), { minFreePercent: 20 });
  assert.equal(fit.ok, true);
  assert.equal(fit.points, avail.length - 2, "the two impossible readings were dropped");
  assert.equal(fitGrowth(points(6, () => 1), points(6, () => 0), { minFreePercent: 20 }).ok, false);
});

test("hoursPhrase and urgency are coarse and scale with how soon", () => {
  assert.equal(hoursPhrase(0), "less than an hour");
  assert.equal(hoursPhrase(0.7), "less than an hour");
  assert.equal(hoursPhrase(1.2), "about 1 hour");
  assert.equal(hoursPhrase(4.6), "about 5 hours");
  assert.match(urgency(0.5), /^This is urgent: .* act now rather than plan\.$/);
  assert.match(urgency(5), /^Plan this today/);
  assert.match(urgency(20), /^There is time to plan this, but not much of it\.$/);
});

const SERIES = (pvc, pts) => ({ metric: { labels: { persistentvolumeclaim: pvc } }, points: pts.map((p) => ({ value: { doubleValue: p.v }, interval: { endTime: new Date(p.t).toISOString() } })) });

test("fetchHistory asks for 10-minute means over the window, merges a pod that moved node, and orders by time", async () => {
  const urls = [];
  const fetchImpl = async (url, init) => {
    urls.push({ url: String(url), init });
    return { ok: true, json: async () => ({ timeSeries: [
      SERIES("data-0-a", [{ t: T0 + 2 * HOUR, v: 3 }, { t: T0 + HOUR, v: 2 }]),
      SERIES("data-0-a", [{ t: T0, v: 1 }]), // the same PVC from another node
      SERIES("data-0-b", [{ t: T0, v: 9 }]),
      { metric: { labels: {} }, points: [] },
    ] }) };
  };
  const now = new Date(T0 + 6 * HOUR);
  const result = await fetchHistory({ project: "stg-example-123456", cluster: "c", namespace: "n", metric: "m", token: TOKEN, fetchImpl, now });
  assert.deepEqual(result.get("data-0-a").map((p) => p.v), [1, 2, 3], "merged across series, oldest first");
  assert.deepEqual([...result.keys()], ["data-0-a", "data-0-b"]);
  const params = new URL(urls[0].url).searchParams;
  assert.equal(params.get("aggregation.alignmentPeriod"), "600s");
  assert.equal(params.get("aggregation.perSeriesAligner"), "ALIGN_MEAN");
  assert.equal(params.get("interval.startTime"), new Date(T0).toISOString(), "six hours back");
  assert.equal(new URL(urls[0].url).origin, "https://monitoring.googleapis.com");
  assert.equal(urls[0].init.redirect, "error");
  assert.equal(urls[0].url.includes(TOKEN), false);
  await assert.rejects(fetchHistory({ project: "p-123456", cluster: "c", namespace: "n", metric: "m", token: TOKEN, fetchImpl: async () => ({ ok: false, status: 403, json: async () => ({ error: { message: "no" } }) }) }), /HTTP 403: no/);
});

const rowOf = (pvc, freePercent, pod = "kraft-cluster-stg-kraft-broker-0") => ({
  pod, pool: "stg-kraft-broker", pvc, volume: "data-0", volumeId: 0, freePercent, low: freePercent < 20,
  availableBytes: (freePercent / 100) * 800 * GIB, capacityBytes: 800 * GIB, at: "x",
});

test("attachForecasts marks a broker projected only when it is not low yet and will cross the minimum within the horizon", () => {
  const cap = 800 * GIB;
  const history = (ratePerHour, startUsed) => ({
    available: points(6, (h) => cap - (startUsed + ratePerHour * h) * GIB),
    capacity: points(6, () => cap),
  });
  const rows = [rowOf("data-0-fast", 35, "fast"), rowOf("data-0-slow", 60, "slow"), rowOf("data-0-low", 10, "low"), rowOf("data-0-new", 100, "new")];
  const fast = history(40, 100); // ends at 340 used: 300 to go at 40/h = 7.5h: within 24h
  const slow = history(0.5, 300); // 16 days or so
  const lowH = history(5, 600);
  const avail = new Map([["data-0-fast", fast.available], ["data-0-slow", slow.available], ["data-0-low", lowH.available]]);
  const capm = new Map([["data-0-fast", fast.capacity], ["data-0-slow", slow.capacity], ["data-0-low", lowH.capacity]]);
  const { short } = attachForecasts(rows, avail, capm, { minFreePercent: 20, horizonHours: 24 });
  const by = Object.fromEntries(rows.map((r) => [r.pod, r]));
  assert.equal(by.fast.projected, true);
  assert.ok(by.fast.forecast.hoursToMinimum > 7 && by.fast.forecast.hoursToMinimum < 8);
  assert.equal(by.slow.projected, false, "growing, but nowhere near within a day");
  assert.equal(by.low.projected, false, "already low is a different finding");
  assert.equal(by.new.projected, false);
  assert.deepEqual(short, ["new"], "a broker with no history is named, not forecast");
  assert.equal(attachForecasts([rowOf("data-0-fast", 35, "fast")], avail, capm, { minFreePercent: 20, horizonHours: 6 }).rows[0].projected, false, "a shorter horizon does not flag it");
});

test("a projected broker's line says how fast it fills and when it crosses, and is a finding; a quiet one is unchanged", () => {
  const fast = { ...rowOf("p", 32.2, "kraft-cluster-stg-kraft-broker-1"), projected: true, forecast: { bytesPerHour: 100.8 * GIB, hoursToMinimum: 1.2 } };
  assert.equal(diskLine(fast, 20), "Disk kraft-cluster-stg-kraft-broker-1 (data-0) 32.2% free, 257.6 of 800.0 GiB, growing 100.8 GiB/h, projected below the 20% minimum in about 1 hour");
  const soon = { ...fast, forecast: { bytesPerHour: 100 * GIB, hoursToMinimum: 0.4 } };
  assert.match(diskLine(soon, 20), /projected below the 20% minimum in less than an hour$/);

  const growing = { ...rowOf("p", 60, "kraft-cluster-stg-kraft-broker-2"), projected: false, forecast: { bytesPerHour: 12.34 * GIB, hoursToMinimum: 200 } };
  assert.match(diskLine(growing, 20), /60\.0% free, 480\.0 of 800\.0 GiB, growing 12\.3 GiB\/h$/, "visible, but not a finding");
  const noise = { ...growing, forecast: { bytesPerHour: 0.3 * GIB, hoursToMinimum: 5000 } };
  assert.equal(diskLine(noise, 20), "Disk kraft-cluster-stg-kraft-broker-2 (data-0) 60.0% free, 480.0 of 800.0 GiB", "under 1 GiB/h is noise, not worth a number");
  const low = { ...rowOf("p", 10, "b"), low: true, forecast: { bytesPerHour: 5 * GIB, hoursToMinimum: 0 } };
  assert.match(diskLine(low, 20), /, below the 20% minimum$/, "already low keeps its own wording");
});

test("proposals for a filling pool say how soon, scale their tone, and say how long a bigger volume lasts", () => {
  const filling = (frees, hours, rate = 100) => frees.map((f, i) => ({
    ...rowOf(`data-0-kraft-cluster-stg-kraft-broker-${i}`, f, `kraft-cluster-stg-kraft-broker-${i}`),
    projected: hours[i] != null, forecast: hours[i] != null ? { bytesPerHour: rate * GIB, hoursToMinimum: hours[i] } : null,
  }));
  const urgent = proposeDisk({ rows: filling([27, 31, 100], [0.5, 1.2, null]), minFreePercent: 20, facts: FACTS });
  assert.match(urgent[0], /^At the rate they are filling, 2 brokers of stg-kraft-broker will fall under the 20% minimum: kraft-cluster-stg-kraft-broker-0 \(data-0\) 27\.0% free, growing 100\.0 GiB\/h, less than an hour; kraft-cluster-stg-kraft-broker-1 .* about 1 hour\. This is urgent: /);
  assert.equal(/not yet an emergency/.test(urgent[0]), false);
  assert.match(urgent[1], /^Option 1, rebalance onto the brokers that have room: kraft-cluster-stg-kraft-broker-2 \(100\.0% free\) are mostly empty while .* are filling fast\./);
  assert.match(urgent.find((l) => /increase the PVC size/.test(l)), /At the current growth that lasts about \d+ days? before it is under the minimum again, so size it for the data, not only for today\./);

  const calm = proposeDisk({ rows: filling([60, 61], [20, 22], 5), minFreePercent: 20, facts: FACTS });
  assert.match(calm[0], /There is time to plan this, but not much of it\./);
  const today = proposeDisk({ rows: filling([60, 61], [5, 9], 5), minFreePercent: 20, facts: FACTS });
  assert.match(today[0], /Plan this today: /);

  // Both kinds in one pool are described together.
  const both = proposeDisk({ rows: [
    { ...rowOf("data-0-a", 10, "a"), low: true, forecast: null, projected: false },
    { ...rowOf("data-0-b", 30, "b"), low: false, projected: true, forecast: { bytesPerHour: 80 * GIB, hoursToMinimum: 2 } },
  ], minFreePercent: 20, facts: FACTS });
  assert.match(both[0], /^Free space is under the 20% minimum on 1 broker of stg-kraft-broker: a \(data-0\) 10\.0%\. At the rate they are filling, 1 broker of stg-kraft-broker will fall under the 20% minimum too: b /);
});

// ---- collectDisk with history ----
function withHistory({ frees, ratePerHour, brokersN = frees.length, historyFails = false, calls = [] }) {
  const base = stubs({ frees, brokersN, calls });
  const cap = 800 * GIB;
  return {
    ...base,
    fetchImpl: async (url) => {
      const u = new URL(String(url));
      if (!u.searchParams.has("aggregation.alignmentPeriod")) return base.fetchImpl(url);
      if (historyFails) return { ok: false, status: 500, json: async () => ({ error: { message: "backend error" } }) };
      const isAvailable = u.searchParams.get("filter").includes("available");
      const now = Date.parse(u.searchParams.get("interval.endTime"));
      return { ok: true, json: async () => ({ timeSeries: frees.map((f, i) => {
        const usedNow = (1 - f / 100) * cap;
        const rate = ratePerHour[i] * GIB;
        const pts = [];
        for (let m = 0; m <= 360; m += 10) {
          const t = now - (360 - m) * 60_000;
          const used = usedNow - rate * ((360 - m) / 60);
          pts.push({ value: { doubleValue: isAvailable ? cap - used : cap }, interval: { endTime: new Date(t).toISOString() } });
        }
        return SERIES(pvcOf(i), pts.map((p) => ({ t: Date.parse(p.interval.endTime), v: p.value.doubleValue })));
      }) }) };
    },
  };
}

test("collectDisk turns a filling broker into a finding and a proposal before it is low", async () => {
  const env = { ...ENV, diskForecastHours: 24 };
  const out = await collectDisk(env, { ...withHistory({ frees: [60, 45, 100], ratePerHour: [0, 60, 0], brokersN: 3 }), now: new Date("2026-11-24T18:05:00Z") });
  // broker-1: 45% free is 440 GiB used of 800; the limit is 640; 200 to go at 60/h is 3.3 hours.
  const projected = out.lines.filter((l) => /projected below/.test(l));
  assert.equal(projected.length, 1);
  assert.match(projected[0], /^Disk kraft-cluster-stg-kraft-broker-1 \(data-0\) 45\.0% free, .*growing 60\.0 GiB\/h, projected below the 20% minimum in about 3 hours$/);
  assert.equal(out.rows.filter((r) => r.low).length, 0, "nothing is low yet");
  assert.ok(out.proposals.length >= 3, "yet there are proposals");
  assert.match(out.proposals[0], /^At the rate they are filling, 1 broker of stg-kraft-broker will fall under the 20% minimum: /);
  assert.match(out.proposals.join("\n"), /Storage class standard-rwo allows volume expansion/);
});

test("collectDisk raises no alarm for volumes that are flat, and names brokers it could not forecast", async () => {
  const out = await collectDisk({ ...ENV, diskForecastHours: 24 }, { ...withHistory({ frees: [60, 70], ratePerHour: [0.2, 0] }), now: new Date("2026-11-24T18:05:00Z") });
  assert.equal(out.lines.some((l) => /projected/.test(l)), false);
  assert.deepEqual(out.proposals, []);
  assert.deepEqual(out.gaps, []);

  // A broker that has a current reading but no history (added recently).
  const base = withHistory({ frees: [60, 70], ratePerHour: [0.2, 0] });
  const short = await collectDisk({ ...ENV, diskForecastHours: 24 }, { ...base, fetchImpl: async (url) => {
    const u = new URL(String(url));
    if (!u.searchParams.has("aggregation.alignmentPeriod")) return base.fetchImpl(url);
    const real = await (await base.fetchImpl(url)).json();
    real.timeSeries = real.timeSeries.map((t, i) => (i === 1 ? { ...t, points: t.points.slice(0, 2) } : t));
    return { ok: true, json: async () => real };
  } });
  assert.match(short.gaps[0], /^No disk growth forecast for kraft-cluster-stg-kraft-broker-1: a forecast needs about 2 hours of history/);
  assert.equal(short.lines.length, 2, "its current free space is still reported");
});

test("two history samples leave a prior forecast unresolved until a later forecast clears it", async () => {
  const env = { ...ENV, diskForecastHours: 24 };
  const now = new Date("2026-11-24T18:05:00Z");
  const collectors = ["harness:collector/disk"];
  const historyOf = (frees, ratePerHour, points) => {
    const base = withHistory({ frees, ratePerHour });
    return {
      ...base,
      now,
      fetchImpl: async (url) => {
        const u = new URL(String(url));
        if (!u.searchParams.has("aggregation.alignmentPeriod") || points == null) return base.fetchImpl(url);
        const real = await (await base.fetchImpl(url)).json();
        real.timeSeries = real.timeSeries.map((series) => ({ ...series, points: series.points.slice(0, points) }));
        return { ok: true, json: async () => real };
      },
    };
  };
  const prior = await collectDisk(env, historyOf([45], [60]));
  const forecastLine = prior.lines.find((line) => /projected below the 20% minimum in about 3 hours$/.test(line));
  assert.equal(typeof forecastLine, "string");
  assert.deepEqual(prior.forecastReads, { succeeded: 1, failed: 0, brokers: ["kraft-cluster-stg-kraft-broker-0"] });
  const capacity = "Disk demo-broker-0 (data-0) 12.0% free, 96.0 of 800.0 GiB, below the 20% minimum";
  const priorMeasured = measuredParts({ collectors, diskReads: prior.reads, forecastReads: prior.forecastReads });
  assert.deepEqual(priorMeasured, ["disk", "forecast:kraft-cluster-stg-kraft-broker-0"]);

  const short = await collectDisk(env, historyOf([45], [60], 2));
  assert.match(short.gaps[0], /^No disk growth forecast for kraft-cluster-stg-kraft-broker-0: a forecast needs about 2 hours of history/);
  assert.equal(short.lines.some((line) => /projected below/.test(line)), false);
  assert.deepEqual(short.reads, { succeeded: 1, failed: 0 });
  assert.deepEqual(short.forecastReads, { succeeded: 0, failed: 0, brokers: [] });
  const shortMeasured = measuredParts({ collectors, diskReads: short.reads, forecastReads: short.forecastReads });
  assert.deepEqual(shortMeasured, ["disk"]);

  const clear = await collectDisk(env, historyOf([60], [0]));
  assert.equal(clear.lines.some((line) => /projected below/.test(line)), false);
  assert.deepEqual(clear.gaps, []);
  assert.deepEqual(clear.forecastReads, { succeeded: 1, failed: 0, brokers: ["kraft-cluster-stg-kraft-broker-0"] });
  const clearMeasured = measuredParts({ collectors, diskReads: clear.reads, forecastReads: clear.forecastReads });
  assert.deepEqual(clearMeasured, ["disk", "forecast:kraft-cluster-stg-kraft-broker-0"]);

  const memory = await mkdtemp(path.join(tmpdir(), "kafka-sre-forecast-"));
  const outbox = path.join(memory, "outbox");
  await mkdir(outbox, { recursive: true });
  const write = async (name, lines) => {
    const ref = path.join(outbox, name);
    const body = lines.length ? lines.map((line) => `- ${line}`).join("\n") : "- No failing condition was present in the collected facts.";
    await writeFile(ref, `## Findings\n\n${body}\n`, "utf8");
    return ref;
  };
  const at = (hhmm) => new Date(`2026-11-26T${hhmm}:00.000Z`);
  await appendAction(memory, {
    kind: "tick", environment: "stg", ok: true, summary: "strimzi-health live findings 2",
    ref: await write("prior.md", [capacity, forecastLine]), schedule: "stg-health", check: "health",
    measured: priorMeasured,
  }, at("07:00"));
  await appendAction(memory, {
    kind: "tick", environment: "stg", ok: true, summary: "strimzi-health live findings 0",
    ref: await write("short.md", []), schedule: "stg-health", check: "health",
    measured: shortMeasured,
  }, at("09:00"));
  await appendAction(memory, {
    kind: "tick", environment: "stg", ok: true, summary: "strimzi-health live findings 0",
    ref: await write("clear.md", []), schedule: "stg-health", check: "health",
    measured: clearMeasured,
  }, at("11:00"));
  const facts = await collectEnvironmentDay({
    environment: "stg", day: "2026-11-26", readFindings: readFindingsFile,
    actions: await readActionsSince(memory, "2026-11-23T00:00:00.000Z"),
  });
  assert.deepEqual(facts.resolved.map((row) => [row.at, row.line]), [
    [at("09:00").toISOString(), capacity],
    [at("11:00").toISOString(), forecastLine],
  ]);
  assert.equal(facts.open.count, 0);
});

test("a forecast for one broker does not close a broker that dropped out of the readings", async () => {
  const env = { ...ENV, diskForecastHours: 24 };
  const now = new Date("2026-11-24T18:05:00Z");
  const collectors = ["harness:collector/disk"];
  const broker = (index) => `kraft-cluster-stg-kraft-broker-${index}`;
  const prior = await collectDisk(env, { ...withHistory({ frees: [60, 45], ratePerHour: [0, 60] }), now });
  const forecastLine = prior.lines.find((line) => line.startsWith(`Disk ${broker(1)} `) && /projected below the 20% minimum in about 3 hours$/.test(line));
  assert.equal(typeof forecastLine, "string");
  assert.deepEqual(prior.forecastReads.brokers, [broker(0), broker(1)]);
  const priorMeasured = measuredParts({ collectors, diskReads: prior.reads, forecastReads: prior.forecastReads });
  assert.deepEqual(priorMeasured, ["disk", `forecast:${broker(0)}`, `forecast:${broker(1)}`]);

  const missing = await collectDisk(env, { ...withHistory({ frees: [60], ratePerHour: [0], brokersN: 2 }), now });
  assert.equal(missing.lines.some((line) => line.includes(broker(1))), false);
  assert.match(missing.gaps.join("\n"), /No disk reading in the last \d+ minutes for kraft-cluster-stg-kraft-broker-1/);
  assert.deepEqual(missing.reads, { succeeded: 0, failed: 0, partial: 1 });
  assert.deepEqual(missing.forecastReads.brokers, [broker(0)]);
  const missingMeasured = measuredParts({ collectors, diskReads: missing.reads, forecastReads: missing.forecastReads });
  assert.deepEqual(missingMeasured, [`forecast:${broker(0)}`]);

  const recovered = await collectDisk(env, { ...withHistory({ frees: [60, 70], ratePerHour: [0, 0] }), now });
  assert.equal(recovered.lines.some((line) => /projected below/.test(line)), false);
  assert.deepEqual(recovered.gaps, []);
  assert.deepEqual(recovered.forecastReads, { succeeded: 1, failed: 0, brokers: [broker(0), broker(1)] });
  const recoveredMeasured = measuredParts({ collectors, diskReads: recovered.reads, forecastReads: recovered.forecastReads });
  assert.deepEqual(recoveredMeasured, ["disk", `forecast:${broker(0)}`, `forecast:${broker(1)}`]);

  const memory = await mkdtemp(path.join(tmpdir(), "kafka-sre-forecast-gap-"));
  const outbox = path.join(memory, "outbox");
  await mkdir(outbox, { recursive: true });
  const write = async (name, lines) => {
    const ref = path.join(outbox, name);
    const body = lines.length ? lines.map((line) => `- ${line}`).join("\n") : "- No failing condition was present in the collected facts.";
    await writeFile(ref, `## Findings\n\n${body}\n`, "utf8");
    return ref;
  };
  const at = (hhmm) => new Date(`2026-11-26T${hhmm}:00.000Z`);
  await appendAction(memory, {
    kind: "tick", environment: "stg", ok: true, summary: "strimzi-health live findings 1",
    ref: await write("prior.md", [forecastLine]), schedule: "stg-health", check: "health",
    measured: priorMeasured,
  }, at("07:00"));
  await appendAction(memory, {
    kind: "tick", environment: "stg", ok: true, summary: "strimzi-health live findings 0",
    ref: await write("missing.md", []), schedule: "stg-health", check: "health",
    measured: missingMeasured,
  }, at("09:00"));
  await appendAction(memory, {
    kind: "tick", environment: "stg", ok: true, summary: "strimzi-health live findings 0",
    ref: await write("recovered.md", []), schedule: "stg-health", check: "health",
    measured: recoveredMeasured,
  }, at("11:00"));
  const facts = await collectEnvironmentDay({
    environment: "stg", day: "2026-11-26", readFindings: readFindingsFile,
    actions: await readActionsSince(memory, "2026-11-23T00:00:00.000Z"),
  });
  assert.deepEqual(facts.resolved.map((row) => [row.at, row.line]), [
    [at("11:00").toISOString(), forecastLine],
  ]);
  assert.equal(facts.open.count, 0);
});

test("a forecast that cannot be made never costs the current reading", async () => {
  const out = await collectDisk({ ...ENV, diskForecastHours: 24 }, { ...withHistory({ frees: [15, 60], ratePerHour: [1, 1], historyFails: true }) });
  assert.match(out.gaps.at(-1), /^Disk growth was not forecast: Cloud Monitoring returned HTTP 500: backend error$/);
  assert.equal(out.rows.filter((r) => r.low).length, 1, "the broker under the minimum is still found");
  assert.equal(out.lines.length, 2);
  assert.deepEqual(out.reads, { succeeded: 0, failed: 0, partial: 1 });
  assert.ok(out.proposals.length >= 3);
});

test("diskForecastHours: 0 switches the forecast off and makes no history request", async () => {
  const requests = [];
  const base = withHistory({ frees: [60, 45], ratePerHour: [0, 60] });
  await collectDisk({ ...ENV, diskForecastHours: 0 }, { ...base, fetchImpl: async (url) => { requests.push(String(url)); return base.fetchImpl(url); } });
  assert.equal(requests.some((u) => u.includes("aggregation.alignmentPeriod")), false);
  assert.equal(requests.length, 2, "only the two readings of now");
  const on = [];
  await collectDisk({ ...ENV, diskForecastHours: 24 }, { ...base, fetchImpl: async (url) => { on.push(String(url)); return base.fetchImpl(url); } });
  assert.equal(on.length, 4, "the two readings of now, and the two histories");
});
