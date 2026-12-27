import { collectBrokerEvidence } from "./broker-mcp.mjs";
import { ensureReachable } from "./connect.mjs";
import { abstentionLine, abstentionSentence, bareAbstentionLine, citedLine } from "./evidence.mjs";
import { collectEvidence } from "./evidence-lookup.mjs";
import { collectDisk } from "./disk.mjs";
import { FAILURE_CLASS, settleFailures } from "./failure-classifier.mjs";
import { checkParts, collectorId, KUBECTL_PARTS } from "./checks.mjs";
import { collectCluster, collectObserved } from "./k8s.mjs";
import { probeRegistry } from "./registry.mjs";
import { summarizeWithRepair, TRIAGE_SYSTEM_PROMPT } from "./llm.mjs";
import { findingKey, resourceLabel } from "./findings.mjs";
import { matchPastIncidents } from "./incidents-memory.mjs";
import { appendFlag, matchActiveDecisions } from "./memory.mjs";
import { loadKafkaCatalogue } from "./kafka-catalogue.mjs";
import { auditModelGroundingFindings } from "./model-guard.mjs";
import { proseGateCounts } from "./prose-gate.mjs";
import { classifyPlaybook, findingsFrom, renderReport, shownModelText } from "./report.mjs";
import { applyVerifierToReport, reviewVisibleText } from "./verifier-proposals.mjs";
import { requireMaxRetries } from "./verifier-repair.mjs";
import { resolveTimeout } from "./verifier.mjs";
import { resolveCluster } from "./clusters.mjs";
import { scrubText } from "./scrub.mjs";

// What the model may see of the evidence. Overlay text (title, conditions,
// source path) never leaves the machine through the model call: an overlay
// record is left out, and an overlay precondition is only the bare sentence
// with its collector id. One with no collector is left out. The report file
// stays local and holds all of it.
function packetMissing(evidence) {
  const overlayPaths = new Set(evidence.cited.filter((record) => record.provenance === "org-overlay").map((record) => record.source.path));
  const missing = [];
  for (const item of evidence.preconditions) {
    const overlay = overlayPaths.has(item.from);
    const line = overlay ? bareAbstentionLine(item) : abstentionLine(item);
    if (line && !missing.some((entry) => entry.line === line)) missing.push({ line, sentence: abstentionSentence(item) });
  }
  return missing;
}

// The abstention sentences the model packet asks it to repeat, in order.
export function packetAbstentions(evidence) {
  if (!evidence) return [];
  return [...new Set(packetMissing(evidence).map((entry) => entry.sentence))];
}

// Which of those sentences the model text does not hold.
export function omittedAbstentions(evidence, modelText) {
  const squash = (value) => String(value).replace(/\s+/g, " ");
  const text = squash(modelText);
  return packetAbstentions(evidence).filter((sentence) => !text.includes(squash(sentence)));
}

export function evidencePacketLines(evidence) {
  const cited = evidence.cited.filter((record) => record.provenance !== "org-overlay").map(citedLine);
  const missing = packetMissing(evidence).map((entry) => entry.line);
  return [
    "Cited:",
    ...(cited.length ? cited.map((line) => `- ${line}`) : ["- None."]),
    "Preconditions not observed:",
    ...(missing.length ? missing.map((line) => `- ${line}`) : ["- None."]),
  ];
}

// --correlation-id and --incident-id. The report text does not carry them.
export function readTriageJoin(options = {}) {
  return {
    correlationId: options.correlationId ?? options["correlation-id"],
    incidentId: options.incidentId ?? options["incident-id"],
  };
}

// A disk check reports its own outcome. No disk check counts as nothing.
// Monitoring that is not configured is not a failure of a wider health check.
// It is a failure when disk is the only thing the check asked for, because
// otherwise that check would read as healthy.
function diskReadCounts(disk, onlyDisk) {
  if (!disk) return { succeeded: 0, failed: 0 };
  const reads = disk.reads ?? { succeeded: 0, failed: 0 };
  const succeeded = Number(reads.succeeded) || 0;
  const failed = Number(reads.failed) || 0;
  const partial = Number(reads.partial) || 0;
  // Monitoring that was not configured is still a failure of a disk-only
  // check. A partial reading is not: the rows that came back stay, and the
  // check is incomplete rather than unread.
  if (onlyDisk && succeeded === 0 && failed === 0 && partial === 0) return { succeeded: 0, failed: 1 };
  const counts = { succeeded, failed };
  if (partial > 0) counts.partial = partial;
  return counts;
}

const MEASURED_PARTS = ["kafka", "pods", "events", "connect", "disk", "registry"];

// Parts this report measured. A disk read that failed, or that came back with
// only some brokers, is left out: lines it did return are not evidence that a
// volume it missed has recovered.
export function measuredParts(report) {
  const ids = Array.isArray(report?.collectors) ? report.collectors : [];
  const disk = report?.diskReads ?? {};
  const diskUnusable = (Number(disk.failed) || 0) > 0 || (Number(disk.partial) || 0) > 0;
  const parts = [];
  for (const part of MEASURED_PARTS) {
    if (!ids.includes(collectorId(part))) continue;
    if (part === "disk" && diskUnusable) continue;
    parts.push(part);
  }
  // Current free space and the growth forecast are separate. Two history
  // samples still measure the volume, and they do not measure the forecast.
  // Coverage is per broker. A forecast for one broker does not close a
  // warning for a broker this reading did not forecast.
  const covered = report?.forecastReads?.brokers;
  if (Array.isArray(covered) && ids.includes(collectorId("disk"))) {
    for (const pod of covered) {
      if (typeof pod !== "string" || !/^[A-Za-z0-9._-]{1,200}$/.test(pod)) continue;
      const name = `forecast:${pod}`;
      if (!parts.includes(name)) parts.push(name);
    }
  }
  return parts;
}

export async function triage(incident, options) {
  // options.correlationId and options.incidentId (or --correlation-id and
  // --incident-id) are accepted by readTriageJoin. The report text does not
  // include them; the CLI writes the same values into the action and audit rows.
  // An out-of-range --max-retries or environment value is refused before the
  // cluster is read and before any model call.
  const maxRetries = options.noLlm ? undefined : requireMaxRetries({ maxRetries: options.maxRetries });
  const cluster = resolveCluster(options.config, incident.cluster);
  const namespace = incident.namespace || cluster.namespace;
  // A webhook names one namespace. It does not open a tunnel, read Connect in
  // any other namespace, or ask monitoring for a disk token.
  const mappedOnly = options.mappedOnly === true;
  const scoped = mappedOnly
    ? {
      ...cluster,
      namespace,
      connect: null,
      kafkaConnect: (cluster.kafkaConnect ?? []).filter((entry) => entry?.namespace === namespace),
    }
    : { ...cluster, namespace };
  // Incident text is a report, never a command line. It is free text from a
  // person or a chat, so it is scrubbed here, once, before any sink sees it.
  const text = scrubText(incident.text);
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
  const reach = incident.observed || mappedOnly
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
      ? { source: "unread", lines: [], errors: [`${cluster.name} is unreachable: ${reach.reason}`], failures: reach.failure ? [reach.failure] : [], reads: { succeeded: 0, failed: 1 } }
      : needsCluster
        ? await collectCluster(scoped, options.execImpl, parts, {
          retryCap: options.retryCap,
          delay: options.failureDelay,
          cleanList: options.outgoing?.list,
        })
        : { source: "skipped", lines: [], errors: [], failures: [], reads: { succeeded: 0, failed: 0 } };
  if (reach.connected && reach.reachable) {
    clusterFacts.lines.unshift(`${cluster.name} did not answer, so its connect command ran before this read.`);
  }

  const probesRegistry = parts ? parts.has("registry") : playbook === "schema-registry" || options.probeRegistry;
  const registry = probesRegistry
    ? await probeRegistry(scoped.schemaRegistryUrl, options.fetchImpl, { retryCap: options.retryCap, delay: options.failureDelay })
    : { checked: false, lines: [], failures: [] };

  // Free space on the brokers' disks. Only for a live read of a reachable
  // cluster: a fixture has no cluster to ask about, and an unreachable one
  // cannot be listed. It never throws, and a check that cannot run says so
  // under "Not checked".
  const disk = incident.observed || unreachable || mappedOnly || !wants("disk")
    ? null
    : await collectDisk(cluster, { execImpl: options.execImpl, fetchImpl: options.diskFetchImpl, token: options.diskToken, now: options.now, retryCap: options.retryCap, delay: options.failureDelay });

  // A registry read that did not return a subject list is a failed read. That
  // is a fetch that threw, an HTTP error such as 503, or a body that is not a
  // subject list. The line belongs under Not checked. A valid list, including
  // an empty one, stays a successful read. A URL that was never called is not
  // counted.
  const registryFailures = registry.failures?.length ?? 0;
  const registryFailed = probesRegistry && registryFailures > 0;
  const registryOk = probesRegistry && registry.checked === true && registryFailures === 0;
  const observed = [...clusterFacts.lines, ...(disk?.lines ?? []), ...(registryFailed ? [] : registry.lines)];
  const gaps = [...clusterFacts.errors, ...(disk?.gaps ?? []), ...(registryFailed ? registry.lines : [])];
  const failures = [
    ...(clusterFacts.failures ?? []),
    ...(registry.failures ?? []),
    ...(disk?.failures ?? []),
  ];
  for (const failure of failures) {
    if (failure?.class !== FAILURE_CLASS.CONTRACT_VIOLATION) continue;
    if (failure.message && !gaps.includes(failure.message) && !observed.includes(failure.message)) gaps.push(failure.message);
  }
  if (options.outbox || options.emitPackets) {
    const now = options.now ?? new Date();
    const packets = failures.map((failure) => ({ ...failure, environment: failure.environment || scoped.name }));
    await settleFailures(options.outgoing ? options.outgoing.lines(packets) : packets, {
      outbox: options.outbox,
      emitPacket: Boolean(options.outbox || options.emitPackets),
      env: options.env,
      memoryDir: options.memoryDir,
      recordFlag: options.memoryDir
        ? (fields) => appendFlag(options.memoryDir, fields, now)
        : null,
    });
  }
  if (check && check !== "health") {
    gaps.push(`This was a ${check} check, so the rest of ${scoped.name} was not read.`);
  }
  // A check that does not go through kubectl has read the cluster if it read anything.
  const clusterRead = needsCluster || incident.observed ? clusterFacts.source : observed.length > 0 ? "live" : "unread";
  if (!needsCluster && clusterRead === "unread" && !unreachable) gaps.push(`Nothing was read for the ${check} check.`);
  if (playbook === "schema-registry" && !scoped.schemaRegistryUrl) {
    gaps.push("schemaRegistryUrl is empty, so the registry was not called.");
  }

  const broker = !incident.observed && !mappedOnly && !check && namespace === cluster.namespace
    && (cluster.brokerMcp !== undefined || playbook === "consumer-lag")
    ? await collectBrokerEvidence(options.config, cluster, incident) : null;
  if (broker) {
    observed.push(...broker.observed);
    gaps.push(...broker.gaps);
  }
  const findings = findingsFrom(observed);

  // The read-only parts that ran and answered, for the audit log. A fixture is
  // data and runs none. collectCluster names only the parts whose own calls
  // succeeded, so one live read does not stand for a part that failed.
  const collectors = [];
  if (!incident.observed && Array.isArray(clusterFacts.succeeded)) collectors.push(...clusterFacts.succeeded);
  if (disk && disk.lines.length > 0) collectors.push(collectorId("disk"));
  if (registryOk) collectors.push(collectorId("registry"));

  // Only with --cite: ask the loopback verifier what it can cite. It works with
  // --no-llm too. Whatever it could not read goes under Not checked. The reads
  // that succeeded above, and options.observedChecks (collector ids from a
  // verified diagnose file), say which preconditions were observed.
  const verifierOptions = { baseUrl: options.verifierUrl, timeoutMs: options.verifierTimeoutMs, fetchImpl: options.verifierFetch };
  const evidence = options.cite
    ? await collectEvidence({ playbook, findings, symptom: incident.symptom, harnessCollectors: collectors, observedChecks: [...(options.observedChecks ?? []), ...(broker?.checks ?? [])] }, verifierOptions)
    : null;
  if (evidence) gaps.push(...evidence.gaps);

  const packet = [
    `Cluster: ${scoped.name}`,
    `Namespace: ${scoped.namespace}`,
    `Playbook: ${playbook}`,
    `Report: ${text}`,
    "Observations:",
    ...observed.map((line) => `- ${line}`),
    "Gaps:",
    ...gaps.map((line) => `- ${line}`),
    ...(evidence ? evidencePacketLines(evidence) : []),
  ].join("\n");

  // Without --no-llm the model answer is checked, and a block the verifier asks
  // to have repaired goes back to the model a bounded number of times (see
  // summarizeWithRepair). The harness's own proposal lines have no model to
  // repair them, so they are reviewed once below, as before.
  let model;
  let verification;
  let modelChecks;
  let verifierContact = null;
  // The model's own answer behind each review, so the counts below come from
  // the answer whose review is the one shown.
  const answerOf = new WeakMap();
  if (options.noLlm) {
    model = { used: false, text: "", reason: "Skipped with --no-llm." };
  } else {
    const timeoutMs = resolveTimeout({ timeoutMs: options.verifierTimeoutMs });
    const answered = await summarizeWithRepair(packet, { ...(options.llm ?? {}), defaultSystemPrompt: TRIAGE_SYSTEM_PROMPT }, {
      maxRetries,
      timeoutMs,
      review: async (text) => {
        const reviewed = await reviewVisibleText(text, { ...verifierOptions, strip: true, gateContext: "proposal" });
        answerOf.set(reviewed.checks, text);
        return reviewed;
      },
    });
    ({ verification, checks: modelChecks, verifierContact, ...model } = answered);
  }

  const report = {
    at: (options.now ?? new Date()).toISOString(),
    source: incident.source ?? "local",
    cluster: scoped.name,
    namespace: scoped.namespace,
    playbook,
    text,
    clusterRead,
    ...(broker && { brokerRunId: broker.runId, brokerReceipts: broker.receipts }),
    check,
    observed,
    findings,
    reads: clusterFacts.reads ?? { succeeded: 0, failed: 0 },
    // Collectors this check asked for, and how many returned a usable payload.
    // A skipped cluster and a fixture have none. Disk stays in diskReads.
    coverage: clusterFacts.coverage ?? { requested: 0, usable: 0 },
    // Disk is not one of the kubectl reads. A health check on a cluster with
    // no monitoring leaves this at zero, so that cluster still reads as it did.
    // A disk check that was asked for and produced nothing is a failed read of
    // its own, including when monitoring is not configured and disk is all
    // that was asked.
    diskReads: diskReadCounts(disk, Boolean(parts && parts.size === 1 && parts.has("disk"))),
    forecastReads: disk?.forecastReads ?? { succeeded: 0, failed: 0 },
    registryReads: { succeeded: registryOk ? 1 : 0, failed: registryFailed ? 1 : 0 },
    proposals: disk?.proposals ?? [],
    gaps,
    collectors,
    model,
  };
  if (evidence) {
    report.evidenceAsked = true;
    report.evidenceAudit = evidence.contact;
    report.cited = evidence.cited;
    report.abstentions = [...new Set(evidence.preconditions.map(abstentionLine))];
    report.rootCauses = evidence.rootCauses;
    // The ontology collectors that count as observed in this run: a live read
    // that maps to one, or a verified diagnose receipt. No section is added.
    if (evidence.observedCollectors.length > 0) report.observedCollectors = evidence.observedCollectors;
  }
  // The model text is already reviewed. Only the proposals are left, so a
  // report with no model text goes through the same call as before.
  const reviewed = await applyVerifierToReport({ ...report, model: { ...model, used: false } }, {
    baseUrl: options.verifierUrl,
    timeoutMs: options.verifierTimeoutMs,
    fetchImpl: options.verifierFetch,
  });
  report.proposals = reviewed.proposals;
  // A report whose model did not answer, or whose answer had nothing to check,
  // renders and logs as it did before the verifier record existed.
  // What the review took out of the model's prose, as counts for eval
  // telemetry. With strip, a command that did not pass is removed from the
  // shown text; a manifest or a config that did not pass is not a command.
  // Forged stamps and model-written scores come from the pure prose gate
  // counts of the same answer. No text is kept.
  if (model.used && Array.isArray(modelChecks)) {
    const gateCounts = proseGateCounts(answerOf.get(modelChecks) ?? "");
    report.modelProseGate = {
      // The review runs with strip: true, where renderSpan drops every block
      // that did not pass and keeps only its banner. So these are exactly the
      // command blocks removed from the prose shown, whatever the verdict.
      prose_commands_stripped: modelChecks.filter((check) => check?.kind === "command" && check?.verdict !== "pass").length,
      forged_claims: gateCounts.forged_claims,
      refused_model_scores: gateCounts.refused_model_scores,
    };
  }
  if (verification && model.used) {
    report.verifier = modelChecks;
    if (verification.outcome !== "nothing-to-check") {
      report.verification = verification;
      if (verifierContact) report.verifierContact = verifierContact;
    }
  }
  // The harness writes this itself, after the review, and the verifier never sees it.
  if (evidence && model.used) {
    const omitted = omittedAbstentions(evidence, model.text);
    if (omitted.length) report.modelOmitted = omitted;
  }
  // In-force decisions for this environment. No section when the directory is
  // missing, empty, or nothing matches, so a report with no memory stays as it was.
  if (options.memoryDir) {
    const active = await matchActiveDecisions(options.memoryDir, {
      environment: scoped.name,
      cluster: cluster.kafka || "",
      namespace,
      resource: typeof incident.resource === "string" ? incident.resource.trim() : "",
      now: options.now ?? new Date(),
    });
    if (active.length) report.activeDecisions = active;
    // Same environment only. No directory, or no positive score, adds nothing,
    // so a report with no episode stays byte for byte what it was.
    const past = await matchPastIncidents(options.memoryDir, {
      environment: scoped.name,
      findingKeys: findings.map((line) => findingKey(line)),
      resources: findings.map((line) => resourceLabel(line)),
    });
    if (past.length) report.pastIncidents = past;
  }
  // The model's prose against the facts above: a deterministic read, no call.
  // The key is only set when something was found, so a clean report is unchanged.
  if (model.used) {
    const contradictions = auditModelGroundingFindings({
      clusterRead,
      playbook,
      observed,
      findings,
      gaps,
      text,
      packet,
      cited: report.cited,
      abstentions: report.abstentions,
      rootCauses: report.rootCauses,
      observedCollectors: report.observedCollectors,
      activeDecisions: report.activeDecisions,
      pastIncidents: report.pastIncidents,
      verifier: report.verifier,
      // Check E: the Kafka line comes from an explicit version on the incident,
      // or from one distinct version in the observed Kafka lines.
      ...(typeof incident.kafkaVersion === "string" ? { kafkaVersion: incident.kafkaVersion } : {}),
    }, shownModelText(model), { catalogue: options.kafkaCatalogue === undefined ? loadKafkaCatalogue() : options.kafkaCatalogue });
    if (contradictions.length > 0) {
      report.modelContradictions = contradictions.map((item) => item.sentence);
      report.modelContradictionCodes = contradictions.map((item) => item.code);
    }
  }
  report.markdown = renderReport(report);
  return report;
}
