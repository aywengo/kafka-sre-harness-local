// Asks the loopback verifier what it can cite for one incident. The calls go
// through callVerifier, so every reply is checked as the envelope before it is
// read, and nothing here throws: a verifier that is down, slow or wrong adds a
// line to gaps and cites nothing. Incident text is data and never becomes a
// command. Record text is never read.

import { citedRecords, missingPreconditions, planChecks, preconditions } from "./evidence.mjs";
import { callVerifier } from "./verifier.mjs";

export const MAX_QUERY = 200;
export const MAX_CITED = 10;
const SYMPTOM = /^ksre:symptom\/[a-z0-9][a-z0-9-]{0,100}$/;

const COLLECTOR = /^ksre:collector\/[a-z0-9][a-z0-9-]{0,100}$/;

// Which ontology collector a harness read satisfies when that read succeeded.
// A harness read is listed only when it returns everything the ontology
// collector's contract names. One read is:
//
//   harness:collector/pods      the Strimzi pods of the environment: phase,
//                               readiness and restart counts. That is what
//                               ksre:collector/inspect-broker-health reads.
//
// The others are left out on purpose. Each one reads less than the nearest
// ontology collector, so mapping it would hide an abstention that is still true:
//
//   harness:collector/disk      the used percentage of each broker filesystem.
//                               inspect-storage-status is about the volume
//                               claims and StorageClass.allowVolumeExpansion,
//                               and a used percentage shows neither.
//   harness:collector/kafka     the Ready condition of the Kafka resource.
//                               inspect-resource-ownership needs ownerReferences
//                               and the reconciling controller's metadata.
//   harness:collector/events    Warning events of the namespace. No collector
//                               contract is known here that an event list
//                               alone answers.
//   harness:collector/connect   KafkaConnect and KafkaConnector status. No
//                               collector contract is known here that this
//                               read alone answers.
//   harness:collector/registry  the /subjects list. inspect-schema-compatibility
//                               needs the compatibility level of each subject.
//
// `diagnose --symptom` has its own kubectl get for inspect-storage-status (the
// volume claims) and for inspect-resource-ownership. What such a run observed
// comes in through observedChecks (see readDiagnoseEvidence in diagnose.mjs).
export const HARNESS_TO_ONTOLOGY_COLLECTORS = Object.freeze({
  "harness:collector/pods": Object.freeze(["ksre:collector/inspect-broker-health"]),
});

// The ontology collectors observed in this run, in a stable order with no
// repeats: first the ones the succeeded harness reads map to, then the
// ksre:collector ids in observedChecks. Anything else (an unmapped harness read,
// a string that is not a collector id, a value that is not a string) is dropped
// without a word, so a caller cannot mark a check observed by naming it loosely.
export function resolveObservedCollectors({ harnessCollectors = [], observedChecks = [] } = {}) {
  const out = [];
  const add = (id) => {
    if (typeof id === "string" && COLLECTOR.test(id) && !out.includes(id)) out.push(id);
  };
  for (const name of Array.isArray(harnessCollectors) ? harnessCollectors : []) {
    if (typeof name !== "string" || !Object.hasOwn(HARNESS_TO_ONTOLOGY_COLLECTORS, name)) continue;
    for (const id of HARNESS_TO_ONTOLOGY_COLLECTORS[name]) add(id);
  }
  for (const id of Array.isArray(observedChecks) ? observedChecks : []) add(id);
  return out;
}

const UNANSWERED = {
  lookup_kb: "The knowledge base was not asked: the verifier did not answer on loopback.",
  plan_diagnostics: "The diagnostic plan was not read: the verifier did not answer on loopback.",
  lookup_fact_frames: "The fact frames were not read: the verifier did not answer on loopback.",
};

const STALE_RULE = "verifier:rule/stale-service";
// A service that answered and is not the configured one: the same ontology
// commit under another pin identity (stale-service), or another ontology line,
// commit or bundle digest, which is what a verifier of an earlier pin answers
// with. Each of them did answer, and the fix is the same.
const OTHER_SERVICE_RULES = [STALE_RULE, "verifier:rule/ontology-version-mismatch", "verifier:rule/bundle-digest-mismatch"];

// The service answered, and it is not the configured release. The reason is the
// one on the result. Restarting with the configured verifier is the fix.
function staleLine(reply) {
  const violations = Array.isArray(reply?.envelope?.result?.violations) ? reply.envelope.result.violations : [];
  const found = violations.find((item) => OTHER_SERVICE_RULES.includes(item?.rule));
  const reason = typeof found?.message === "string" && found.message.trim()
    ? found.message.trim()
    : "The verifier that answered is not the configured pin.";
  const fix = "Restart with the configured verifier.";
  return reason.endsWith(".") ? `${reason} ${fix}` : `${reason}. ${fix}`;
}

export function buildQuery(playbook, findings) {
  const first = Array.isArray(findings) && typeof findings[0] === "string" ? findings[0] : "";
  const text = `${String(playbook ?? "").replaceAll("-", " ")} ${first}`
    .replace(/[^A-Za-z0-9 ._%/=-]/g, " ")
    .replace(/\s+/g, " ")
    .trim()
    .slice(0, MAX_QUERY)
    .trim();
  return text || "kafka";
}

async function ask(tool, args, options) {
  try {
    return await callVerifier(tool, args, options);
  } catch {
    return null;
  }
}

// One row per lookup this run attempted. sent is whether an HTTP call was
// attempted. A fetch that threw still counts. The verdict is the envelope's,
// including a local refusal.
function contactRow(tool, reply) {
  const result = reply?.envelope?.result;
  const violations = Array.isArray(result?.violations) ? result.violations : [];
  return {
    tool,
    sent: reply?.sent === true,
    verdict: result?.verdict ?? null,
    claimStatus: result?.claim_status ?? null,
    codes: violations.map((item) => item.code),
    rules: violations.map((item) => item.rule),
    failureMode: result?.failure_mode ?? null,
    service: reply?.service ?? null,
  };
}

// reviewed: this run decided to ask the verifier. called and invocations count
// HTTP calls that were attempted. tool and verdict are the first of those.
export function evidenceContact(rows) {
  const sent = rows.filter((row) => row.sent);
  const first = sent[0] ?? null;
  return {
    reviewed: rows.length > 0,
    called: sent.length > 0,
    invocations: sent.length,
    tool: first?.tool ?? null,
    verdict: first?.verdict ?? null,
    claimStatus: first?.claimStatus ?? null,
    codes: first?.codes ?? [],
    rules: first?.rules ?? [],
    failureMode: first?.failureMode ?? null,
    service: first?.service ?? null,
  };
}

function rulesOf(reply) {
  const violations = reply?.envelope?.result?.violations;
  return Array.isArray(violations) ? violations.map((item) => item?.rule) : [];
}

// "answered", "nohit-match", "nohit-not-loaded", "stale", or "unanswered".
// A stale service did answer. It is not the same as a call that never connected.
function classify(reply) {
  const result = reply?.envelope?.result;
  if (reply?.sent === true && rulesOf(reply).includes(STALE_RULE)) return "stale";
  // Another ontology line, commit or digest counts only when the reply named an ontology at
  // all: a body with no ontology object is a bad reply, not another service.
  if (reply?.sent === true && reply.service && rulesOf(reply).some((rule) => OTHER_SERVICE_RULES.includes(rule))) return "stale";
  if (!reply || reply.sent !== true || !result || result.failure_mode || result.quarantined) return "unanswered";
  if (result.verdict === "pass" && result.claim_status === "cited") return "answered";
  const rules = rulesOf(reply);
  if (result.verdict === "repair" && result.claim_status === "unverified") {
    if (rules.includes("verifier:rule/kb-not-loaded")) return "nohit-not-loaded";
    if (rules.includes("verifier:rule/kb-no-match")) return "nohit-match";
  }
  return "unanswered";
}

function addGap(gaps, line) {
  if (!gaps.includes(line)) gaps.push(line);
}

function lookupResult(tool, reply, gaps) {
  const kind = classify(reply);
  if (kind === "answered") {
    const stats = { badSource: 0 };
    const records = citedRecords(reply.envelope, stats);
    if (stats.badSource > 0) addGap(gaps, "A lookup record had a source the report cannot cite.");
    if (records.length === 0) addGap(gaps, "The lookup answered with no record the report can cite.");
    return records;
  }
  if (kind === "stale") addGap(gaps, staleLine(reply));
  else if (kind === "nohit-match") addGap(gaps, tool === "lookup_fact_frames" ? "No fact frames matched in lookup_fact_frames." : "No knowledge-base record matched in lookup_kb.");
  else if (kind === "nohit-not-loaded") addGap(gaps, "No knowledge base is loaded in the verifier.");
  else addGap(gaps, UNANSWERED[tool]);
  return [];
}

// Always one lookup_kb call. With a symptom id on the incident, also one
// plan_diagnostics and one lookup_fact_frames call. Returns
// { asked, contact, cited, observedCollectors, preconditions, rootCauses, gaps },
// where preconditions are the ones not observed. harnessCollectors are the
// harness reads that succeeded in this run and observedChecks are collector ids
// a verified diagnose run observed. With neither, nothing counts as observed.
export async function collectEvidence({ playbook, findings, symptom, harnessCollectors, observedChecks } = {}, verifierOptions = {}) {
  const observed = resolveObservedCollectors({ harnessCollectors, observedChecks });
  const gaps = [];
  const records = [];
  const contacts = [];
  const asked = async (tool, args) => {
    const reply = await ask(tool, args, verifierOptions);
    contacts.push(contactRow(tool, reply));
    return reply;
  };
  const take = (list) => {
    for (const record of list) {
      if (records.length >= MAX_CITED) return;
      if (!records.some((item) => item.id === record.id)) records.push(record);
    }
  };

  take(lookupResult("lookup_kb", await asked("lookup_kb", { query: buildQuery(playbook, findings), limit: 5 }), gaps));

  let plan = { checks: [], rootCauses: [] };
  if (symptom !== undefined && symptom !== null && symptom !== "") {
    if (typeof symptom !== "string" || !SYMPTOM.test(symptom)) {
      gaps.push("The incident symptom was ignored because it is not a ksre:symptom id.");
    } else {
      const planned = await asked("plan_diagnostics", { symptom });
      if (classify(planned) === "answered") plan = planChecks(planned.envelope);
      else if (classify(planned) === "stale") addGap(gaps, staleLine(planned));
      else if (planned?.sent === true && planned.envelope?.result?.verdict === "repair" && !planned.envelope.result.failure_mode) {
        addGap(gaps, "The verifier has no diagnostic plan for the incident symptom.");
      } else addGap(gaps, UNANSWERED.plan_diagnostics);
      take(lookupResult("lookup_fact_frames", await asked("lookup_fact_frames", { symptom, limit: 10 }), gaps));
    }
  }

  if (records.some((record) => record.heldMore)) addGap(gaps, "A cited record held more than the report shows.");

  return {
    asked: true,
    contact: evidenceContact(contacts),
    cited: records,
    observedCollectors: observed,
    preconditions: missingPreconditions(preconditions({ plan, cited: records }), observed),
    rootCauses: plan.rootCauses,
    gaps,
  };
}
