import assert from "node:assert/strict";
import test from "node:test";
import { classifyArgv } from "../src/policy.mjs";
import {
  collectDisk, diskLine, evaluateDisk, fetchLatest, monitoringTarget, parseKubeContext, proposeDisk, quantityGiB, tokenProvider,
} from "../src/disk.mjs";

const GIB = 1024 ** 3;
const CTX = "gke_stg-example-123456_us-central1_stg-example-cluster-gke";
const ENV = { name: "stg", kubeContext: CTX, namespace: "strimzi-kafka", kafka: "kraft-cluster", diskFreeMinPercent: 20 };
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
