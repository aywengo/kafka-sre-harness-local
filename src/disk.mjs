import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { isK8sName } from "./bundle.mjs";
import { callWithClassifiedRetry, classifyFailure, classifyThrown, FAILURE_CLASS, inspectCollectorList } from "./failure-classifier.mjs";
import { redactSecrets } from "./memory.mjs";

const execFileAsync = promisify(execFile);

// Free disk space on the brokers' data volumes, checked against a minimum.
//
// Where the numbers come from. A broker's disk usage is not readable through
// kubectl on GKE: the kubelet stats (nodes/proxy) are refused by GKE's own
// policy, the brokers' metrics port is not reachable through the API server,
// and `kubectl exec df` is something this harness never does. What is readable
// is Google Managed Prometheus's kubelet_volume_stats_* in Cloud Monitoring,
// with the same gcloud login the operator already uses for kubectl.
//
// What that costs, and how it is kept small. It is a second data source and
// it uses a credential, so: one fixed host (monitoring.googleapis.com) is the
// only place the token is ever sent; only GET on timeSeries; the project,
// cluster and namespace that go into the request are validated first; and the
// token is held in memory, never logged, stored or written into a report.

export const DEFAULT_MIN_FREE_PERCENT = 20;
// Free space to aim for when proposing a bigger volume or more brokers: enough
// to be comfortably clear of the minimum, not just barely over it.
export const TARGET_FREE_PERCENT = 40;
const WINDOW_MINUTES = 10;
// A broker with at least this much free is "roomy": there is space to spread data into.
const ROOMY_FREE_PERCENT = 70;

// The forecast. Free space now is not enough to act on: on stg a broker was at
// 56% free six hours before it was an emergency, filling at about 100 GiB an hour.
// So each volume's growth over the last few hours is projected forward, and a
// broker that will cross the minimum within the horizon is a finding now, while
// there is still time to plan a resize or a rebalance instead of doing it under
// pressure. The growth is read from "used" bytes (capacity minus available), not
// from the free percentage, so growing a PVC mid-window does not hide it.
export const DEFAULT_FORECAST_HOURS = 24;
const HISTORY_HOURS = 6;
// A fit needs enough points over enough time, and has to describe the data:
// Kafka deletes old segments, so usage can saw-tooth, and a line through that
// would be a guess. Below this R-squared no forecast is made.
const MIN_POINTS = 6;
const MIN_SPAN_HOURS = 2;
const MIN_R_SQUARED = 0.5;
// Growth under this is noise, not a trend worth a number on every line.
const MIN_GROWTH_GIB_PER_HOUR = 1;
const GIB = 1024 ** 3;
const MONITORING = "https://monitoring.googleapis.com/v3/projects";
const PROJECT_ID = /^[a-z][a-z0-9-]{4,28}[a-z0-9]$/;
const CLUSTER_NAME = /^[a-z]([-a-z0-9]{0,38}[a-z0-9])?$/;

// "gke_<project>_<location>_<cluster>" is what gcloud names a GKE kube context.
export function parseKubeContext(name) {
  const match = /^gke_([^_]+)_([^_]+)_(.+)$/.exec(String(name ?? ""));
  return match ? { project: match[1], location: match[2], cluster: match[3] } : null;
}

// Which Cloud Monitoring project and cluster to ask about. By default they come
// from the kube context. An environment can set monitoring.project and
// monitoring.cluster, or monitoring: false to switch the check off.
export function monitoringTarget(environment) {
  if (environment.monitoring === false) {
    return { ok: false, reason: "disk monitoring is switched off for this environment (monitoring: false)." };
  }
  const derived = parseKubeContext(environment.kubeContext);
  const project = environment.monitoring?.project ?? derived?.project;
  const cluster = environment.monitoring?.cluster ?? derived?.cluster;
  if (!project || !cluster) {
    return { ok: false, reason: "its kube context is not a GKE context and no monitoring.project and monitoring.cluster are set." };
  }
  if (!PROJECT_ID.test(project) || !CLUSTER_NAME.test(cluster)) {
    return { ok: false, reason: "the monitoring project or cluster name is not a valid GCP name, so it was not used." };
  }
  if (!isK8sName(environment.namespace)) {
    return { ok: false, reason: "the Kafka namespace is not a valid Kubernetes name, so it was not used." };
  }
  return { ok: true, project, cluster };
}

// An access token from the operator's own gcloud login. Cached for a few
// minutes so one tick does not ask for one per environment. Errors say that
// gcloud could not provide one, never what it printed.
export function tokenProvider({ exec = execFileAsync, ttlMs = 10 * 60_000, now = () => Date.now() } = {}) {
  let cached = null;
  return async function token() {
    if (cached && now() - cached.at < ttlMs) return cached.value;
    let stdout;
    try {
      ({ stdout } = await exec("gcloud", ["auth", "print-access-token"], { timeout: 30_000, encoding: "utf8", maxBuffer: 64 * 1024 }));
    } catch (error) {
      const first = String(error?.stderr || error?.message || "").trim().split("\n")[0].slice(0, 160);
      throw new Error(`gcloud could not provide an access token${first ? `: ${redactSecrets(first)}` : ""}`);
    }
    const value = String(stdout ?? "").trim();
    if (!/^[A-Za-z0-9._~+/-]{20,}=*$/.test(value)) throw new Error("gcloud returned something that is not an access token.");
    cached = { value, at: now() };
    return value;
  };
}

function pointValue(point) {
  const value = point?.value ?? {};
  if (value.doubleValue !== undefined) return Number(value.doubleValue);
  if (value.int64Value !== undefined) return Number(value.int64Value);
  return NaN;
}

// The latest reading of one kubelet volume metric, per PVC, for one cluster and
// namespace. Returns Map(pvcName -> { value, at }).
async function monitoringGet(url, token, fetchImpl, timeoutMs, options = {}) {
  const outcome = await callWithClassifiedRetry(async () => {
    let response;
    try {
      response = await fetchImpl(url, {
        headers: { authorization: `Bearer ${token}` },
        redirect: "error",
        signal: AbortSignal.timeout(timeoutMs),
      });
    } catch (error) {
      const timedOut = error?.name === "TimeoutError" || error?.name === "AbortError";
      const err = new Error(timedOut ? "Cloud Monitoring timed out." : "Cloud Monitoring was not reached.");
      err.failure = classifyFailure({
        name: error?.name,
        code: error?.code || error?.cause?.code,
        message: err.message,
        timedOut,
        collector: "disk",
      });
      throw err;
    }
    if (!response.ok) {
      let detail = "";
      try { detail = String((await response.json())?.error?.message ?? "").split("\n")[0].slice(0, 160); } catch { /* no body */ }
      const err = new Error(`Cloud Monitoring returned HTTP ${response.status}${detail ? `: ${detail}` : ""}`);
      err.status = response.status;
      err.failure = classifyFailure({ status: response.status, message: err.message, collector: "disk" });
      throw err;
    }
    try {
      return await response.json();
    } catch (error) {
      const err = new Error("Cloud Monitoring returned a body that was not JSON.");
      err.contract = "unparseable-json";
      err.collector = "disk";
      err.failure = classifyThrown(err);
      err.cause = error;
      throw err;
    }
  }, { retryCap: options.retryCap, delay: options.delay });
  if (!outcome.ok) throw outcome.error;
  return outcome.value;
}

export async function fetchLatest({ project, cluster, namespace, metric, token, fetchImpl = globalThis.fetch, now = new Date(), retryCap, delay }) {
  const filter = `metric.type="prometheus.googleapis.com/${metric}/gauge" AND resource.labels.cluster="${cluster}" AND resource.labels.namespace="${namespace}"`;
  const latest = new Map();
  let pageToken = "";
  for (let page = 0; page < 5; page += 1) {
    const params = new URLSearchParams({
      filter,
      "interval.startTime": new Date(now.getTime() - WINDOW_MINUTES * 60_000).toISOString(),
      "interval.endTime": now.toISOString(),
      pageSize: "500",
    });
    if (pageToken) params.set("pageToken", pageToken);
    const body = await monitoringGet(`${MONITORING}/${project}/timeSeries?${params}`, token, fetchImpl, 20_000, { retryCap, delay });
    for (const series of body?.timeSeries ?? []) {
      const pvc = series?.metric?.labels?.persistentvolumeclaim;
      const value = pointValue(series?.points?.[0]);
      if (!pvc || !Number.isFinite(value)) continue;
      const at = series.points[0]?.interval?.endTime ?? "";
      const seen = latest.get(pvc);
      if (!seen || at > seen.at) latest.set(pvc, { value, at });
    }
    pageToken = body?.nextPageToken ?? "";
    if (!pageToken) break;
  }
  return latest;
}

// The last few hours of one kubelet volume metric, per PVC, as 10-minute means:
// Map(pvcName -> [{ t (ms), v }] oldest first). A pod that moved node has one
// series per node, so they are merged by timestamp.
export async function fetchHistory({ project, cluster, namespace, metric, token, fetchImpl = globalThis.fetch, now = new Date(), hours = HISTORY_HOURS, retryCap, delay }) {
  const filter = `metric.type="prometheus.googleapis.com/${metric}/gauge" AND resource.labels.cluster="${cluster}" AND resource.labels.namespace="${namespace}"`;
  const merged = new Map();
  let pageToken = "";
  for (let page = 0; page < 5; page += 1) {
    const params = new URLSearchParams({
      filter,
      "interval.startTime": new Date(now.getTime() - hours * 3_600_000).toISOString(),
      "interval.endTime": now.toISOString(),
      "aggregation.alignmentPeriod": "600s",
      "aggregation.perSeriesAligner": "ALIGN_MEAN",
      pageSize: "500",
    });
    if (pageToken) params.set("pageToken", pageToken);
    const body = await monitoringGet(`${MONITORING}/${project}/timeSeries?${params}`, token, fetchImpl, 30_000, { retryCap, delay });
    for (const series of body?.timeSeries ?? []) {
      const pvc = series?.metric?.labels?.persistentvolumeclaim;
      if (!pvc) continue;
      const byTime = merged.get(pvc) ?? new Map();
      for (const point of series.points ?? []) {
        const value = pointValue(point);
        const t = Date.parse(point?.interval?.endTime);
        if (Number.isFinite(value) && Number.isFinite(t)) byTime.set(t, value);
      }
      merged.set(pvc, byTime);
    }
    pageToken = body?.nextPageToken ?? "";
    if (!pageToken) break;
  }
  return new Map([...merged].map(([pvc, byTime]) => [pvc, [...byTime].map(([t, v]) => ({ t, v })).sort((a, b) => a.t - b.t)]));
}

// How fast one volume's data is growing, and when that reaches the minimum.
// A least-squares line through "used" bytes (capacity - available) at the
// timestamps both series share. Returns { ok: false, reason } when there is not
// enough history or the line does not describe it, so the caller can say so
// instead of guessing.
export function fitGrowth(availablePoints, capacityPoints, { minFreePercent }) {
  const capacityAt = new Map(capacityPoints.map((p) => [p.t, p.v]));
  const used = [];
  for (const p of availablePoints) {
    const cap = capacityAt.get(p.t);
    if (cap > 0 && p.v >= 0 && p.v <= cap) used.push({ t: p.t, v: cap - p.v, cap });
  }
  if (used.length < MIN_POINTS) return { ok: false, reason: "history" };
  const spanHours = (used.at(-1).t - used[0].t) / 3_600_000;
  if (spanHours < MIN_SPAN_HOURS) return { ok: false, reason: "history" };

  const xs = used.map((p) => (p.t - used[0].t) / 3_600_000);
  const ys = used.map((p) => p.v);
  const n = xs.length;
  const mx = xs.reduce((a, b) => a + b, 0) / n;
  const my = ys.reduce((a, b) => a + b, 0) / n;
  let sxx = 0; let sxy = 0; let syy = 0;
  for (let i = 0; i < n; i += 1) {
    sxx += (xs[i] - mx) ** 2;
    sxy += (xs[i] - mx) * (ys[i] - my);
    syy += (ys[i] - my) ** 2;
  }
  const bytesPerHour = sxx > 0 ? sxy / sxx : 0;
  const rSquared = sxx > 0 && syy > 0 ? (sxy * sxy) / (sxx * syy) : 0;
  const last = used.at(-1);
  // The volume's size now, which may have grown since the window began.
  const limit = last.cap * (1 - minFreePercent / 100);
  const remaining = limit - last.v;
  const hoursToMinimum = remaining <= 0 ? 0 : bytesPerHour > 0 ? remaining / bytesPerHour : Infinity;
  if (rSquared < MIN_R_SQUARED) return { ok: false, reason: "erratic", bytesPerHour, rSquared, spanHours, points: n };
  return { ok: true, bytesPerHour, rSquared, spanHours, points: n, hoursToMinimum };
}

// Put each row's forecast on it. A row is "projected" when it is not low yet but
// its growth reaches the minimum within the horizon. Brokers with too little
// history are returned in `short` (a new broker has none); a fit that does not
// describe the data is silently left without a forecast, since it is usually a
// flat volume whose tiny drift is noise. `covered` is the brokers this call
// could decide, including a fit that does not project. A broker with no row,
// or with only a short history, is not covered.
export function attachForecasts(rows, availableHistory, capacityHistory, { minFreePercent, horizonHours }) {
  const short = [];
  const covered = [];
  for (const row of rows) {
    const fit = fitGrowth(availableHistory.get(row.pvc) ?? [], capacityHistory.get(row.pvc) ?? [], { minFreePercent });
    if (!fit.ok && fit.reason === "history") short.push(row.pod);
    else covered.push(row.pod);
    row.forecast = fit.ok ? fit : null;
    row.projected = Boolean(fit.ok && !row.low && fit.bytesPerHour > 0 && fit.hoursToMinimum <= horizonHours);
  }
  const missing = new Set(short);
  return {
    rows,
    short: [...missing],
    covered: [...new Set(covered)].filter((pod) => !missing.has(pod)),
  };
}

// One row per broker data volume with a reading, and the brokers with none.
// brokers: [{ pod, pool }]. A volume is "data-<n>-<pod>" (<n> is the JBOD id).
export function evaluateDisk({ brokers, available, capacity, minFreePercent }) {
  const byPod = new Map(brokers.map((broker) => [broker.pod, broker]));
  const rows = [];
  const measured = new Set();
  for (const [pvc, free] of available) {
    const match = /^data-(\d+)-(.+)$/.exec(pvc);
    const broker = match ? byPod.get(match[2]) : null;
    const total = capacity.get(pvc)?.value;
    if (!broker || !(total > 0)) continue;
    measured.add(broker.pod);
    const percent = (100 * free.value) / total;
    rows.push({
      pod: broker.pod, pool: broker.pool, pvc, volume: `data-${match[1]}`, volumeId: Number(match[1]),
      availableBytes: free.value, capacityBytes: total, freePercent: percent, at: free.at,
      low: percent < minFreePercent,
    });
  }
  rows.sort((a, b) => a.pod.localeCompare(b.pod, undefined, { numeric: true }) || a.volumeId - b.volumeId);
  const unmeasured = brokers.map((broker) => broker.pod).filter((pod) => !measured.has(pod))
    .sort((a, b) => a.localeCompare(b, undefined, { numeric: true }));
  return { rows, unmeasured };
}

const gib = (bytes) => (bytes / GIB).toFixed(1);

// "Disk <pod> (<volume>) 37.5% free, 295.1 of 786.4 GiB" and, when it is under
// the minimum, ", below the 20% minimum". The pod comes first so the usual
// resource-name reading finds it, and the low form is the one a finding is made of.
export function diskLine(row, minFreePercent) {
  const base = `Disk ${row.pod} (${row.volume}) ${row.freePercent.toFixed(1)}% free, ${gib(row.availableBytes)} of ${gib(row.capacityBytes)} GiB`;
  if (row.low) return `${base}, below the ${minFreePercent}% minimum`;
  const rate = row.forecast && row.forecast.bytesPerHour / GIB >= MIN_GROWTH_GIB_PER_HOUR
    ? `, growing ${(row.forecast.bytesPerHour / GIB).toFixed(1)} GiB/h`
    : "";
  return row.projected
    ? `${base}${rate}, projected below the ${minFreePercent}% minimum in ${hoursPhrase(row.forecast.hoursToMinimum)}`
    : `${base}${rate}`;
}

// How much to say about time. The first broker to cross the minimum sets it.
export function urgency(hours) {
  if (hours < 3) return "This is urgent: the first of them crosses the minimum within hours, so act now rather than plan.";
  if (hours < 12) return "Plan this today: the first of them crosses the minimum within the working day.";
  return "There is time to plan this, but not much of it.";
}

// "less than an hour", "about 1 hour", "about 5 hours": coarse, because a
// straight line through a few hours of data is not worth more precision.
export function hoursPhrase(hours) {
  if (hours < 1) return "less than an hour";
  const rounded = Math.round(hours);
  return `about ${rounded} hour${rounded === 1 ? "" : "s"}`;
}

// A Kubernetes quantity such as "800Gi" or "500G", in GiB. Null when it is a
// form this does not read, so a proposal can say "increase it" instead of guessing.
export function quantityGiB(text) {
  const match = /^(\d+(?:\.\d+)?)(Ki|Mi|Gi|Ti|K|M|G|T)?$/.exec(String(text ?? "").trim());
  if (!match) return null;
  const factor = { Ki: 1 / 1024 ** 2, Mi: 1 / 1024, Gi: 1, Ti: 1024, K: 1e3 / GIB, M: 1e6 / GIB, G: 1e9 / GIB, T: 1e12 / GIB }[match[2] ?? ""];
  return factor === undefined ? Number(match[1]) / GIB : Number(match[1]) * factor;
}

function roundUpTo(value, step) {
  return Math.ceil(value / step) * step;
}

// What to do about brokers under the minimum, as one-line bullets for the
// report. The harness only reads, so these are proposals, never actions.
// `facts` is what was read to make them specific: each pool's PVC request and
// storage class, whether that class allows expansion, and the retention the
// brokers currently default to. Anything not known is left out, not guessed.
export function proposeDisk({ rows, minFreePercent, facts = {} }) {
  const needsAction = (row) => row.low || row.projected;
  if (!rows.some(needsAction)) return [];
  const out = [];
  const pools = [...new Set(rows.filter(needsAction).map((row) => row.pool || "(unknown pool)"))];
  for (const pool of pools) {
    const poolRows = rows.filter((row) => (row.pool || "(unknown pool)") === pool);
    const poolLow = poolRows.filter((row) => row.low);
    const poolProjected = poolRows.filter((row) => row.projected);
    const poolRisky = poolRows.filter(needsAction);
    // The broker that needs room soonest: a low one by how little it has left,
    // otherwise the one that will cross the minimum first.
    const worst = [...poolRisky].sort((a, b) => (b.low - a.low) || (a.low ? a.freePercent - b.freePercent : a.forecast.hoursToMinimum - b.forecast.hoursToMinimum))[0];
    const label = pool === "(unknown pool)" ? "the broker pool" : `KafkaNodePool ${pool}`;
    const info = facts.pools?.[pool] ?? {};
    const count = new Set(poolRows.map((row) => row.pod)).size;
    const totalUsed = poolRows.reduce((sum, row) => sum + (row.capacityBytes - row.availableBytes), 0);
    const totalCapacity = poolRows.reduce((sum, row) => sum + row.capacityBytes, 0);
    const poolFree = (100 * (totalCapacity - totalUsed)) / totalCapacity;
    const roomy = poolRows.filter((row) => !row.low && row.freePercent >= ROOMY_FREE_PERCENT);

    const opening = [];
    if (poolLow.length) {
      opening.push(`Free space is under the ${minFreePercent}% minimum on ${poolLow.length} broker${poolLow.length === 1 ? "" : "s"} of ${pool}: ${poolLow.map((row) => `${row.pod} (${row.volume}) ${row.freePercent.toFixed(1)}%`).join(", ")}.`);
    }
    if (poolProjected.length) {
      const soonest = [...poolProjected].sort((a, b) => a.forecast.hoursToMinimum - b.forecast.hoursToMinimum);
      opening.push(`At the rate they are filling, ${poolProjected.length} broker${poolProjected.length === 1 ? "" : "s"} of ${pool} will fall under the ${minFreePercent}% minimum${poolLow.length ? " too" : ""}: ${soonest.map((row) => `${row.pod} (${row.volume}) ${row.freePercent.toFixed(1)}% free, growing ${(row.forecast.bytesPerHour / GIB).toFixed(1)} GiB/h, ${hoursPhrase(row.forecast.hoursToMinimum)}`).join("; ")}. ${urgency(soonest[0].forecast.hoursToMinimum)}`);
    }
    opening.push(`The pool as a whole has ${poolFree.toFixed(1)}% free.`);
    out.push(opening.join(" "));

    const options = [];

    // Uneven data first: it costs nothing. Brokers that are mostly empty next to
    // ones that are nearly full usually mean partitions have not been spread
    // onto them (newly added brokers, typically).
    if (roomy.length > 0) {
      options.push(`rebalance onto the brokers that have room: ${roomy.map((row) => `${row.pod} (${row.freePercent.toFixed(1)}% free)`).join(", ")} are mostly empty while ${poolRisky.map((row) => row.pod).join(", ")} ${poolProjected.length ? (poolLow.length ? "are low or filling fast" : "are filling fast") : "are under the minimum"}. Run a Cruise Control KafkaRebalance (full) to spread partitions across them. That needs no extra capacity.`);
    }

    // A bigger volume: scale the request by what the worst volume needs to be
    // TARGET_FREE_PERCENT free at today's usage, rounded up to 50 GiB.
    const requestGiB = quantityGiB(info.request);
    const used = worst.capacityBytes - worst.availableBytes;
    const neededCapacity = used / (1 - TARGET_FREE_PERCENT / 100);
    const grown = requestGiB ? roundUpTo(requestGiB * (neededCapacity / worst.capacityBytes), 50) : null;
    const expansion = info.allowVolumeExpansion === true
      ? `Storage class ${info.storageClass} allows volume expansion.`
      : info.allowVolumeExpansion === false
        ? `Storage class ${info.storageClass} does NOT allow volume expansion, so this means moving to a new pool on a larger volume instead.`
        : "Whether the storage class allows volume expansion could not be read, so check it first.";
    // How long that new size lasts if the volume keeps filling at the rate it is.
    const rate = worst.forecast?.bytesPerHour ?? 0;
    const days = grown && grown > requestGiB && rate > 0
      ? Math.max(1, Math.round((((1 - minFreePercent / 100) * worst.capacityBytes * (grown / requestGiB)) - used) / rate / 24))
      : 0;
    const runway = days ? ` At the current growth that lasts about ${days} day${days === 1 ? "" : "s"} before it is under the minimum again, so size it for the data, not only for today.` : "";
    options.push(`increase the PVC size: in ${label} raise storage volume ${worst.volumeId} ${grown && grown > requestGiB ? `from ${info.request} to about ${grown}Gi, which leaves roughly ${TARGET_FREE_PERCENT}% free on the fullest broker at today's usage` : "to a larger size"}. ${expansion}${runway}`);

    // More brokers, but only if the pool's total data would not fit with
    // TARGET_FREE_PERCENT free on the brokers it has.
    const perBroker = [...poolRows].map((row) => row.capacityBytes).sort((a, b) => a - b)[Math.floor(poolRows.length / 2)];
    const wanted = Math.ceil(totalUsed / (perBroker * (1 - TARGET_FREE_PERCENT / 100)));
    if (wanted > count) {
      options.push(`add brokers: raise spec.replicas of ${label} from ${info.replicas ?? count} to about ${wanted}, then rebalance with a Cruise Control KafkaRebalance (add-brokers). The existing brokers only gain room once partitions have moved to the new ones.`);
    } else {
      options.push(`adding brokers is not needed on today's data: the ${count} brokers already have enough room in total (${poolFree.toFixed(1)}% free overall); it is the spread that is uneven, not the capacity.`);
    }

    // Less data kept.
    const current = facts.retention && Object.keys(facts.retention).length
      ? ` The brokers currently default to ${Object.entries(facts.retention).map(([key, value]) => `${key}=${value}`).join(", ")}.`
      : "";
    options.push(`limit retention: lower retention.ms or retention.bytes on the topics that hold the most data, or the broker default.${current} This harness does not measure per-topic size, so find the largest topics first (for example with kafka-log-dirs).`);

    // Numbered after the fact, so the numbers are right whichever apply.
    let n = 0;
    for (const option of options) {
      if (option.startsWith("adding brokers is not needed")) out.push(`Note: ${option}`);
      else out.push(`Option ${(n += 1)}, ${option}`);
    }
  }
  return out;
}

// Every read below is a plain `kubectl get`. Names that go on an argv are
// checked first (see isK8sName); the label selector is built from the
// environment's own Kafka name.
async function kubectlJson(environment, args, execImpl, options = {}) {
  const outcome = await callWithClassifiedRetry(async () => {
    let stdout = "";
    try {
      ({ stdout } = await execImpl("kubectl", [
        "--context", environment.kubeContext, "--request-timeout=25s", "-n", environment.namespace, ...args,
      ], { timeout: 35_000, maxBuffer: 8 * 1024 * 1024, encoding: "utf8" }));
    } catch (error) {
      const err = new Error(String(error?.message ?? error));
      err.code = error?.code;
      err.stderr = error?.stderr;
      err.failure = { ...classifyThrown(error), collector: "disk" };
      throw err;
    }
    try {
      return JSON.parse(stdout);
    } catch (error) {
      const err = new Error("kubectl returned unparseable JSON.");
      err.contract = "unparseable-json";
      err.collector = "disk";
      err.failure = classifyThrown(err);
      throw err;
    }
  }, { retryCap: options.retryCap, delay: options.delay });
  if (!outcome.ok) throw outcome.error;
  return outcome.value;
}

async function brokerPods(environment, execImpl, options = {}) {
  const selector = environment.kafka && isK8sName(environment.kafka)
    ? `strimzi.io/cluster=${environment.kafka},strimzi.io/broker-role=true`
    : "strimzi.io/broker-role=true";
  const list = await kubectlJson(environment, ["get", "pods", "-l", selector, "-o", "json"], execImpl, options);
  // A partial page or a body that is not a list would leave brokers out, and a
  // broker that is left out has no reading and no finding. Only the list is
  // checked here: the pod status fields belong to the health check.
  const [violation] = inspectCollectorList(list, { kind: "pod", collector: "disk", fields: [] });
  if (violation) {
    const err = new Error(violation.message);
    err.failure = violation;
    throw err;
  }
  return (list.items ?? []).map((pod) => ({
    pod: pod.metadata?.name,
    pool: pod.metadata?.labels?.["strimzi.io/pool-name"] ?? "",
  })).filter((broker) => isK8sName(broker.pod));
}

// What a proposal needs to be specific: per pool, the PVC's requested size and
// storage class and whether the class allows expansion, plus the retention the
// brokers default to. Only read when something is actually low, and each read
// that fails just leaves that fact out.
async function proposalFacts(environment, rows, brokers, execImpl) {
  const facts = { pools: {}, retention: {} };
  const needs = (row) => row.low || row.projected;
  const lowPools = [...new Set(rows.filter(needs).map((row) => row.pool))].filter(Boolean);
  let pvcs = [];
  try {
    const selector = environment.kafka && isK8sName(environment.kafka) ? `strimzi.io/cluster=${environment.kafka}` : "strimzi.io/kind=Kafka";
    pvcs = (await kubectlJson(environment, ["get", "pvc", "-l", selector, "-o", "json"], execImpl)).items ?? [];
  } catch { /* the proposal will not name a size */ }
  const classes = new Map();
  for (const pool of lowPools) {
    const worst = rows.filter((row) => needs(row) && row.pool === pool).sort((a, b) => a.freePercent - b.freePercent)[0];
    const pvc = pvcs.find((item) => item.metadata?.name === worst.pvc);
    const storageClass = pvc?.spec?.storageClassName ?? "";
    facts.pools[pool] = {
      request: pvc?.spec?.resources?.requests?.storage ?? "",
      storageClass,
      replicas: brokers.filter((broker) => broker.pool === pool).length,
    };
    if (storageClass && isK8sName(storageClass) && !classes.has(storageClass)) {
      try {
        const { stdout } = await execImpl("kubectl", ["--context", environment.kubeContext, "--request-timeout=25s", "get", "storageclass", storageClass, "-o", "jsonpath={.allowVolumeExpansion}"], { timeout: 35_000, encoding: "utf8" });
        classes.set(storageClass, stdout.trim() === "true" ? true : stdout.trim() === "false" || stdout.trim() === "" ? false : undefined);
      } catch { classes.set(storageClass, undefined); }
    }
    facts.pools[pool].allowVolumeExpansion = classes.get(storageClass);
  }
  if (environment.kafka && isK8sName(environment.kafka)) {
    try {
      const kafka = await kubectlJson(environment, ["get", "kafka", environment.kafka, "-o", "json"], execImpl);
      // Only the retention settings are kept; the rest of the config is not looked at.
      for (const [key, value] of Object.entries(kafka.spec?.kafka?.config ?? {})) {
        if (/^log\.retention\.(hours|minutes|ms|bytes)$/.test(key)) facts.retention[key] = value;
      }
    } catch { /* retention stays unknown */ }
  }
  return facts;
}

// The disk check for one environment. Returns the observed lines, the
// "Not checked" notes, and the proposals; it never throws, because a disk
// check that cannot run must not stop the rest of a health check.
export async function collectDisk(environment, options = {}) {
  const { execImpl = execFileAsync, fetchImpl = globalThis.fetch, token = tokenProvider({ exec: execImpl }), now = new Date() } = options;
  const minFreePercent = environment.diskFreeMinPercent ?? DEFAULT_MIN_FREE_PERCENT;
  const none = (gap, failures = [], reads = { succeeded: 0, failed: 1 }) => ({ lines: [], gaps: [gap], proposals: [], rows: [], minFreePercent, failures, reads, forecastReads: { succeeded: 0, failed: 0, brokers: [] } });
  const contractFailures = (gap, error) => {
    const failure = error?.failure ?? classifyThrown(error);
    return failure?.class === FAILURE_CLASS.CONTRACT_VIOLATION
      ? [{ ...failure, collector: "disk", message: gap, environment: environment.name || "" }]
      : [];
  };
  const noted = (gap, error) => none(gap, contractFailures(gap, error));
  const failures = [];

  const target = monitoringTarget(environment);
  if (!target.ok) return none(`Broker disk space was not checked: ${target.reason}`, [], { succeeded: 0, failed: 0 });

  let brokers;
  try {
    brokers = await brokerPods(environment, execImpl, options);
  } catch (error) {
    return noted(`Broker disk space was not checked: the broker pods could not be listed (${String(error?.message ?? error).split("\n")[0].slice(0, 120)}).`, error);
  }
  if (brokers.length === 0) {
    return none("Broker disk space was not checked: no pods labelled strimzi.io/broker-role=true were found.");
  }

  let available;
  let capacity;
  try {
    const bearer = await token();
    const query = (metric) => fetchLatest({ ...target, namespace: environment.namespace, metric, token: bearer, fetchImpl, now, retryCap: options.retryCap, delay: options.delay });
    [available, capacity] = await Promise.all([query("kubelet_volume_stats_available_bytes"), query("kubelet_volume_stats_capacity_bytes")]);
  } catch (error) {
    return noted(`Broker disk space was not checked: ${String(error?.message ?? error).split("\n")[0].slice(0, 200)}`, error);
  }

  const { rows, unmeasured } = evaluateDisk({ brokers, available, capacity, minFreePercent });
  const gaps = [];
  const horizonHours = environment.diskForecastHours ?? DEFAULT_FORECAST_HOURS;
  let forecastFailed = false;
  // Enough history to decide the forecast, including a line that does not
  // project. Too few samples is not that decision. `forecastBrokers` names
  // only the brokers this call could decide, so one broker's history does
  // not stand for a broker that was absent.
  let forecastReady = false;
  let forecastBrokers = [];
  if (rows.length === 0) {
    gaps.push(`Broker disk space was not checked: Cloud Monitoring has no volume readings for ${environment.namespace} in the last ${WINDOW_MINUTES} minutes.`);
  } else if (unmeasured.length) {
    gaps.push(`No disk reading in the last ${WINDOW_MINUTES} minutes for ${unmeasured.join(", ")}, so their free space is unknown.`);
  }
  // The forecast is an addition to the reading above, so when it cannot be made
  // the current free space is still checked and reported, with a note why.
  if (horizonHours > 0 && rows.length > 0) {
    try {
      const bearer = await token();
      const history = (metric) => fetchHistory({ ...target, namespace: environment.namespace, metric, token: bearer, fetchImpl, now, retryCap: options.retryCap, delay: options.delay });
      const [availableHistory, capacityHistory] = await Promise.all([history("kubelet_volume_stats_available_bytes"), history("kubelet_volume_stats_capacity_bytes")]);
      const { short, covered } = attachForecasts(rows, availableHistory, capacityHistory, { minFreePercent, horizonHours });
      forecastBrokers = covered;
      if (short.length) {
        gaps.push(`No disk growth forecast for ${short.join(", ")}: a forecast needs about ${MIN_SPAN_HOURS} hours of history, and a broker added more recently has less.`);
      } else {
        forecastReady = true;
      }
    } catch (error) {
      forecastFailed = true;
      const gap = `Disk growth was not forecast: ${String(error?.message ?? error).split("\n")[0].slice(0, 200)}`;
      gaps.push(gap);
      // The reading above still stands. A contract break in the history is kept
      // so it gets a packet, not only a note.
      failures.push(...contractFailures(gap, error));
    }
  }

  const facts = rows.some((row) => row.low || row.projected) ? await proposalFacts(environment, rows, brokers, execImpl) : {};
  // Rows that came back stay. Unmeasured brokers or a failed forecast are not
  // a complete success, and they are not a failed read of the rows we have.
  // Short history is neither: the free space was read, and the forecast was not.
  const partial = rows.length > 0 && (unmeasured.length > 0 || forecastFailed);
  return {
    lines: rows.map((row) => diskLine(row, minFreePercent)),
    gaps,
    proposals: proposeDisk({ rows, minFreePercent, facts }),
    rows,
    minFreePercent,
    horizonHours,
    failures,
    reads: rows.length === 0
      ? { succeeded: 0, failed: 1 }
      : partial
        ? { succeeded: 0, failed: 0, partial: 1 }
        : { succeeded: 1, failed: 0 },
    forecastReads: { succeeded: forecastReady ? 1 : 0, failed: forecastFailed ? 1 : 0, brokers: forecastBrokers },
  };
}
