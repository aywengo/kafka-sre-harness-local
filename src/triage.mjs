import { ensureReachable } from "./connect.mjs";
import { collectDisk } from "./disk.mjs";
import { checkParts, KUBECTL_PARTS } from "./checks.mjs";
import { collectCluster, collectObserved } from "./k8s.mjs";
import { probeRegistry } from "./registry.mjs";
import { summarize } from "./llm.mjs";
import { classifyPlaybook, findingsFrom, renderReport } from "./report.mjs";
import { applyVerifierToReport } from "./verifier-proposals.mjs";
import { resolveCluster } from "./clusters.mjs";

export async function triage(incident, options) {
  const cluster = resolveCluster(options.config, incident.cluster);
  const namespace = incident.namespace || cluster.namespace;
  const scoped = { ...cluster, namespace };
  // Incident text is a report, never a command line.
  const text = String(incident.text ?? "");
  const playbook = incident.playbook || classifyPlaybook(text);
  // A loop can ask for a narrower read than the whole environment (see
  // checks.mjs). Without one, everything is read, as it always was. An unknown
  // name throws, naming the ones there are.
  const check = incident.check ?? null;
  const parts = check ? checkParts(check) : null;
  const wants = (part) => !parts || parts.has(part);
  const needsCluster = !parts || KUBECTL_PARTS.some((part) => parts.has(part));

  // Before reading a live cluster, make sure it answers. An environment with a
  // connect command and no answer gets that command run once, then is read.
  // A fixture (incident.observed) never touches a cluster, so it skips this.
  const reach = incident.observed
    ? { checked: false, reachable: null, connected: false, reason: "" }
    : await ensureReachable(cluster, {
      cache: options.reachability,
      execImpl: options.execImpl,
      connectExecImpl: options.connectExecImpl,
    });

  const unreachable = reach.checked && !reach.reachable;
  // An unreachable cluster is not read: every kubectl call would just wait out
  // its own timeout. Report it as unread, which is also what keeps a schedule
  // from being stamped as having run.
  const clusterFacts = incident.observed
    ? collectObserved(incident.observed)
    : unreachable
      ? { source: "unread", lines: [], errors: [`${cluster.name} is unreachable: ${reach.reason}`] }
      : needsCluster
        ? await collectCluster(scoped, options.execImpl, parts)
        : { source: "skipped", lines: [], errors: [] };
  if (reach.connected && reach.reachable) {
    clusterFacts.lines.unshift(`${cluster.name} did not answer, so its connect command ran before this read.`);
  }

  const probesRegistry = parts ? parts.has("registry") : playbook === "schema-registry" || options.probeRegistry;
  const registry = probesRegistry
    ? await probeRegistry(scoped.schemaRegistryUrl, options.fetchImpl)
    : { checked: false, lines: [] };

  // Free space on the brokers' disks. Only for a live read of a reachable
  // cluster: a fixture has no cluster to ask about, and an unreachable one
  // cannot be listed. It never throws, and a check that cannot run says so
  // under "Not checked".
  const disk = incident.observed || unreachable || !wants("disk")
    ? null
    : await collectDisk(cluster, { execImpl: options.execImpl, fetchImpl: options.diskFetchImpl, token: options.diskToken, now: options.now });

  const observed = [...clusterFacts.lines, ...(disk?.lines ?? []), ...registry.lines];
  const gaps = [...clusterFacts.errors, ...(disk?.gaps ?? [])];
  if (check && check !== "health") {
    gaps.push(`This was a ${check} check, so the rest of ${scoped.name} was not read.`);
  }
  // A check that does not go through kubectl has read the cluster if it read anything.
  const clusterRead = needsCluster || incident.observed ? clusterFacts.source : observed.length > 0 ? "live" : "unread";
  if (!needsCluster && clusterRead === "unread" && !unreachable) gaps.push(`Nothing was read for the ${check} check.`);
  if (playbook === "schema-registry" && !scoped.schemaRegistryUrl) {
    gaps.push("schemaRegistryUrl is empty, so the registry was not called.");
  }

  const findings = findingsFrom(observed);
  const packet = [
    `Cluster: ${scoped.name}`,
    `Namespace: ${scoped.namespace}`,
    `Playbook: ${playbook}`,
    `Report: ${text}`,
    "Observations:",
    ...observed.map((line) => `- ${line}`),
    "Gaps:",
    ...gaps.map((line) => `- ${line}`),
  ].join("\n");

  const model = options.noLlm
    ? { used: false, text: "", reason: "Skipped with --no-llm." }
    : await summarize(packet, options.llm ?? {});

  const report = {
    at: (options.now ?? new Date()).toISOString(),
    source: incident.source ?? "local",
    cluster: scoped.name,
    namespace: scoped.namespace,
    playbook,
    text,
    clusterRead,
    check,
    observed,
    findings,
    proposals: disk?.proposals ?? [],
    gaps,
    model,
  };
  const reviewed = await applyVerifierToReport(report, {
    baseUrl: options.verifierUrl,
    timeoutMs: options.verifierTimeoutMs,
    fetchImpl: options.verifierFetch,
  });
  Object.assign(report, reviewed);
  report.markdown = renderReport(report);
  return report;
}
