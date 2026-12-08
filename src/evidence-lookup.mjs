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

// The CLI runs none of the ontology's collectors, so the set of checks observed
// in this session is empty and every precondition is reported as missing. The
// harness's own reads (kubectl, disk, registry) are not mapped to collector ids.
const OBSERVED_CHECKS = Object.freeze([]);

const UNANSWERED = {
  lookup_kb: "The knowledge base was not asked: the verifier did not answer on loopback.",
  plan_diagnostics: "The diagnostic plan was not read: the verifier did not answer on loopback.",
  lookup_fact_frames: "The fact frames were not read: the verifier did not answer on loopback.",
};

const STALE_RULE = "verifier:rule/stale-service";

// The service answered, and it is not the configured release. The reason is the
// one on the result. Restarting with the configured verifier is the fix.
function staleLine(reply) {
  const violations = Array.isArray(reply?.envelope?.result?.violations) ? reply.envelope.result.violations : [];
  const found = violations.find((item) => item?.rule === STALE_RULE);
  const reason = typeof found?.message === "string" && found.message.trim()
    ? found.message.trim()
    : "The verifier that answered is not the pinned release.";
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
// { asked, cited, preconditions, rootCauses, gaps }, where preconditions are
// the ones not observed.
export async function collectEvidence({ playbook, findings, symptom } = {}, verifierOptions = {}) {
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
    preconditions: missingPreconditions(preconditions({ plan, cited: records }), OBSERVED_CHECKS),
    rootCauses: plan.rootCauses,
    gaps,
  };
}
