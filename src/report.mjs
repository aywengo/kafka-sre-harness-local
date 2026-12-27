import { citedLine } from "./evidence.mjs";
import { findingsLines } from "./findings.mjs";
import { pastIncidentSection } from "./incidents-memory.mjs";
import { isLocalModelUrl } from "./llm.mjs";
import { activeDecisionSection } from "./memory.mjs";
import { formatWarsaw } from "./time.mjs";

export function classifyPlaybook(text) {
  const value = text.toLowerCase();
  if (/lag|consumer group|behind/.test(value)) return "consumer-lag";
  if (/schema|subject|compatibility|avro|protobuf/.test(value)) return "schema-registry";
  if (/crash|not ready|oom|backoff|restart|unhealthy/.test(value)) return "pod-not-ready";
  return "strimzi-health";
}

const UNCHECKED = {
  "consumer-lag": "Consumer lag was not read. This harness does not run kafka-consumer-groups. Wire kafka-brokers-mcp in a read-only profile, or describe the group from a trusted client, before quoting a lag number.",
  "schema-registry": "Schema compatibility was not decided here. Use the viewer edition of kafka-schema-reg-mcp, or GET the subject, before registering anything.",
  "pod-not-ready": "Container logs were not tailed. A read-only follow-up is kubectl logs for the pod named above, without kubectl exec.",
  "strimzi-health": "Broker under-replication was not counted from Kafka itself. The Ready condition is the Kubernetes view, not a partition report.",
};

// One plain line after the model text, only when the answer was checked.
function verifierLine(verification) {
  if (!verification) return "";
  return `\n\nVerifier: initial ${verification.initialVerdict}, final ${verification.finalVerdict}, retries ${verification.retries} of ${verification.maxRetries}, outcome ${verification.outcome}.`;
}

// A harness-written paragraph: the abstention sentences the model left out.
function omittedParagraph(report) {
  if (!report.model?.used || !report.modelOmitted?.length) return "";
  return `\n\nNot restated by the model: ${report.modelOmitted.map((sentence) => `${sentence}.`).join(" ")}`;
}

// The Cited section: what a lookup grounded, or why nothing was cited. The
// reason a --cite run found nothing is under Not checked.
function citedBullets(report) {
  if (!report.evidenceAsked) return ["- Nothing was cited. The knowledge base was not asked. triage --cite and health --cite ask the loopback verifier."];
  const records = report.cited ?? [];
  return records.length ? records.map((record) => `- ${citedLine(record)}`) : ["- Nothing was cited."];
}

// The Hypothesis section: an abstention line for each precondition that was not
// observed, and the root causes the plan named, none of them verified.
function hypothesisBullets(report) {
  const bullets = (report.abstentions ?? []).map((line) => `- ${line}`);
  if (report.rootCauses?.length) bullets.push(`- Candidate root causes from plan_diagnostics, none verified: ${report.rootCauses.join(", ")}.`);
  return bullets.length ? bullets : ["- None."];
}

const LOCAL_LEAD = "A local model restated the facts below. The sections above stay authoritative.";
const HOSTED_LEAD = "A hosted model restated the facts below. The sections above stay authoritative.";
// A model marked "preview": true in config/llm.json, or LOCAL_LLM_PREVIEW=1.
export const PREVIEW_LOCAL_LEAD = "A preview local model restated the facts below (preview model: treat as untrusted prose and verify against Observed and Findings above). The sections above stay authoritative.";
export const PREVIEW_HOSTED_LEAD = "A preview hosted model restated the facts below (preview model: treat as untrusted prose and verify against Observed and Findings above). The sections above stay authoritative.";
export const PREVIEW_CAP_PREFIX = "Preview model: ";
const CAP_NOTE = "The reply stopped at the token cap.";
const CAP_ONLY = "The reply stopped at the token cap. The sections above stay authoritative.";

// A closing quote, bracket or backtick may sit right after ".", "!" or "?"
// and stays with that mark when the sentence end is kept.
const SENTENCE_CLOSER = new Set(['"', "'", "”", "’", "»", ")", "]", "}", "`", ">"]);

// The text after the last sentence end is an unfinished fragment. A length
// stop drops it. Any other stop is left alone, so a short complete answer
// stays byte for byte. ".", "!" and "?" count only when whitespace or the
// end of the text follows, with those closers allowed in between.
function throughLastSentence(text) {
  if (typeof text !== "string" || text.length === 0) return "";
  let end = -1;
  for (let i = 0; i < text.length; i += 1) {
    const ch = text[i];
    if (ch !== "." && ch !== "!" && ch !== "?") continue;
    let j = i + 1;
    while (j < text.length && SENTENCE_CLOSER.has(text[j])) j += 1;
    if (j === text.length || /\s/.test(text[j])) end = j - 1;
  }
  if (end < 0) return "";
  return text.slice(0, end + 1);
}

// The model text as the report prints it. A length stop drops the unfinished
// fragment, so nothing that is checked against this text was hidden from the reader.
export function shownModelText(model) {
  return model?.lengthStop === true ? throughLastSentence(model.text) : String(model?.text ?? "");
}

// A harness-written paragraph: what the model's text says that the collected
// facts do not support (see model-guard.mjs).
function contradictionsParagraph(report) {
  if (!report.model?.used || !report.modelContradictions?.length) return "";
  return `\n\nModel grounding warning: ${report.modelContradictions.join(" ")}`;
}

function modelWords(report) {
  const model = report.model;
  if (!model.used) return `Not used. ${model.reason}`;
  const stopped = model.lengthStop === true;
  const printed = stopped ? throughLastSentence(model.text) : model.text;
  const tail = `${verifierLine(report.verification)}${omittedParagraph(report)}${contradictionsParagraph(report)}`;
  const preview = model.preview === true;
  if (stopped && printed === "") return `${preview ? PREVIEW_CAP_PREFIX : ""}${CAP_ONLY}${tail}`;
  const local = isLocalModelUrl(model.endpoint);
  const lead = preview ? (local ? PREVIEW_LOCAL_LEAD : PREVIEW_HOSTED_LEAD) : (local ? LOCAL_LEAD : HOSTED_LEAD);
  const note = stopped ? `\n\n${CAP_NOTE}` : "";
  return `${lead}\n\n${printed}${note}${tail}`;
}

export function renderReport(report) {
  const hasBrokerEvidence = report.brokerReceipts && ["consumer-lag", "strimzi-health"].includes(report.playbook);
  const when = formatWarsaw(new Date(report.at));
  const lines = [
    `# Triage ${report.cluster}`,
    "",
    `When: ${when}`,
    `Source: ${report.source}`,
    `Playbook: ${report.playbook}`,
    ...(report.check && report.check !== "health" ? [`Check: ${report.check}`] : []),
    `Cluster read: ${report.clusterRead}`,
    "",
    "## What was reported",
    "",
    report.text.trim() || "(empty)",
    "",
    "## Observed",
    "",
    ...(report.observed.length ? report.observed.map((line) => `- ${line}`) : ["- Nothing was collected."]),
    "",
    "## Findings",
    "",
    ...findingsLines(report).map((line) => `- ${line}`),
    "",
    ...activeDecisionSection(report.activeDecisions),
    ...pastIncidentSection(report.pastIncidents),
    ...(report.proposals?.length
      ? ["## Proposed actions", "", ...report.proposals.map((line) => `- ${line}`), ""]
      : []),
    "## Cited",
    "",
    ...citedBullets(report),
    "",
    "## Hypothesis",
    "",
    "Each line here is unverified until a read-only collector runs.",
    "",
    ...hypothesisBullets(report),
    "",
    "## Not checked",
    "",
    ...(report.playbook === "none" || hasBrokerEvidence ? [] : [`- ${UNCHECKED[report.playbook] ?? UNCHECKED["strimzi-health"]}`]),
    ...report.gaps.map((line) => `- ${line}`),
    "",
    "## Model",
    "",
    modelWords(report),
    "",
  ];
  return lines.join("\n");
}

export function findingsFrom(lines) {
  const findings = [];
  for (const line of lines) {
    if (/Ready=False/.test(line) || /not ready/i.test(line)) findings.push(line);
    else if (/^Warning /.test(line)) findings.push(line);
    else if (/^Disk .*, below the \d+% minimum$/.test(line)) findings.push(line);
    else if (/^Disk .*, projected below the \d+% minimum in /.test(line)) findings.push(line);
  }
  return findings;
}
