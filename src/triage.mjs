import { collectCluster, collectObserved } from "./k8s.mjs";
import { probeRegistry } from "./registry.mjs";
import { summarize } from "./llm.mjs";
import { classifyPlaybook, findingsFrom, renderReport } from "./report.mjs";
import { resolveCluster } from "./clusters.mjs";

export async function triage(incident, options) {
  const cluster = resolveCluster(options.config, incident.cluster);
  const namespace = incident.namespace || cluster.namespace;
  const scoped = { ...cluster, namespace };
  // Incident text is a report, never a command line.
  const text = String(incident.text ?? "");
  const playbook = incident.playbook || classifyPlaybook(text);

  const clusterFacts = incident.observed
    ? collectObserved(incident.observed)
    : await collectCluster(scoped, options.execImpl);

  const registry = playbook === "schema-registry" || options.probeRegistry
    ? await probeRegistry(scoped.schemaRegistryUrl, options.fetchImpl)
    : { checked: false, lines: [] };

  const observed = [...clusterFacts.lines, ...registry.lines];
  const gaps = [...clusterFacts.errors];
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
    clusterRead: clusterFacts.source,
    observed,
    findings,
    gaps,
    model,
  };
  report.markdown = renderReport(report);
  return report;
}
