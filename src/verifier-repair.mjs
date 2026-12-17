// The bounded repair loop's pure parts. No I/O and no network: this module
// decides whether a failed check may be retried, builds the structured feedback
// for the model, writes the fixed read-only check sentence, and records what
// happened. The loop itself is summarizeWithRepair() in llm.mjs.
//
// Nothing here copies a model answer, a block, or a free-form verifier message
// into the feedback. Only fields that pass the pinned output-schema patterns go
// out, and the assembled feedback is refused if it holds a credential.

import {
  APPROVAL_REQUIRED_CODE,
  MISSING_PRECONDITION_CODE,
  PRECONDITION_FAILED_CODE,
  evidenceOutcome,
  failClosed,
  formatVerifierReason,
  holdsCredential,
} from "./verifier.mjs";

export const DEFAULT_MAX_RETRIES = 1;
export const MAX_RETRIES_LIMIT = 2;

// undefined and "" mean the default. 0, 1 and 2 (a number, or a string of
// exactly that digit) are the only other values. Anything else is null and is
// never clamped.
export function resolveMaxRetries(options = {}) {
  const raw = options.maxRetries !== undefined ? options.maxRetries : process.env.KAFKA_SRE_VERIFIER_MAX_RETRIES;
  if (raw === undefined || raw === "") return DEFAULT_MAX_RETRIES;
  if (typeof raw === "number" && Number.isInteger(raw) && raw >= 0 && raw <= MAX_RETRIES_LIMIT) return raw;
  if (typeof raw === "string" && /^[0-2]$/.test(raw)) return Number(raw);
  return null;
}

export function requireMaxRetries(options = {}) {
  const value = resolveMaxRetries(options);
  if (value === null) throw new RangeError("maxRetries must be 0, 1, or 2.");
  return value;
}

const ORDER = { pass: 0, repair: 1, escalate: 2, block: 3 };

export function strictestVerdict(checks) {
  if (!Array.isArray(checks) || checks.length === 0) return "none";
  let best = "pass";
  for (const check of checks) {
    const verdict = check?.verdict;
    if (verdict in ORDER && ORDER[verdict] > ORDER[best]) best = verdict;
    // An unknown verdict is not a pass.
    else if (!(verdict in ORDER)) best = "block";
  }
  return best;
}

export function isRetryableCheck(check) {
  if (!check || check.verdict !== "repair") return false;
  if (check.failureMode !== null && check.failureMode !== undefined) return false;
  if (check.quarantined === true) return false;
  // The reason was withheld because it held a credential or an opaque token.
  if (check.reasonWithheld === true) return false;
  const rules = Array.isArray(check.rules) ? check.rules : [];
  if (rules.some((rule) => String(rule).startsWith("ksre:forbidden-operation/"))) return false;
  const codes = Array.isArray(check.codes) ? check.codes : [];
  if (codes.some((code) => /\/(?:secret-exposure|forbidden-operation|verifier-failure|unknown-schema-or-version)$/.test(String(code)))) return false;
  // A precondition that was observed to fail is a fact about the cluster, and
  // an outstanding approval is a person's to give. A model rewriting its reply
  // changes neither, alone or beside a missing check, so neither is retried.
  if (codes.some((code) => /\/(?:precondition-failed|approval-required)$/.test(String(code)))) return false;
  return true;
}

// At least one failing check, and every failing check can be retried.
export function canRetry(checks) {
  if (!Array.isArray(checks)) return false;
  const failing = checks.filter((check) => check?.verdict !== "pass");
  return failing.length > 0 && failing.every(isRetryableCheck);
}

const NAME = /^(?:--?[A-Za-z0-9][A-Za-z0-9-]{0,64}|[A-Za-z][A-Za-z0-9._-]{0,200})$/;
const CODE = /^[a-z][a-z0-9-]*:violation-category\/[a-z0-9]+(-[a-z0-9]+)*$/;
const RULE = /^[a-z][a-z0-9-]*:[A-Za-z0-9][A-Za-z0-9_.-]*(\/[A-Za-z0-9][A-Za-z0-9_.-]*)+$/;
const ALTERNATIVE = /^(?:--?[A-Za-z0-9][A-Za-z0-9-]{0,64}|[A-Za-z0-9][A-Za-z0-9 ._,:+-]{0,180})$/;
const REDIRECT = /^[a-z][a-z0-9-]*:[A-Za-z0-9][A-Za-z0-9-]*(\/[A-Za-z0-9][A-Za-z0-9-]*)+$/;

const MAX_FINDINGS = 16;

function pick(value, pattern) {
  return typeof value === "string" && pattern.test(value) ? value : null;
}

// A value that fits its pattern can still be an opaque token. Real Kafka keys
// and CLI flags are dotted or hyphenated words, and a long camelCase key is all
// letters, so a token is: a run of 24 or more letters and digits that holds a
// digit, a run of 32 or more letters, or a known token prefix at the start or
// after a non-letter. A name or alternative is also capped in length.
const ALNUM_RUN = /[A-Za-z0-9]{24,}/g;
const LETTER_RUN = /[A-Za-z]{32,}/;
const TOKEN_PREFIX = /(?:^|[^A-Za-z])(?:ghp_|gho_|github_pat_|sk-|xoxb-|xoxp-|AKIA|AIza)/;
const MAX_FIELD_LENGTH = 120;

export function looksOpaque(text) {
  const value = typeof text === "string" ? text : String(text ?? "");
  if (TOKEN_PREFIX.test(value) || LETTER_RUN.test(value)) return true;
  return (value.match(ALNUM_RUN) ?? []).some((run) => /[0-9]/.test(run));
}

function pickShort(value, pattern, maxLength = Infinity) {
  const picked = pick(value, pattern);
  if (picked === null || picked.length > maxLength || looksOpaque(picked)) return null;
  return picked;
}

function cleanFinding(item) {
  if (!item || typeof item !== "object" || Array.isArray(item)) return null;
  const finding = {
    code: pickShort(item.code, CODE),
    rule: pickShort(item.rule, RULE),
    name: pickShort(item.name, NAME, MAX_FIELD_LENGTH),
    alternative: pickShort(item.alternative, ALTERNATIVE, MAX_FIELD_LENGTH),
    redirect_target: pickShort(item.redirect_target, REDIRECT),
  };
  return Object.values(finding).every((value) => value === null) ? null : finding;
}

// details is not validated by the envelope check, so every field is checked
// here and a field that fails is dropped. message, explanation, subject and
// request text are never copied.
export function safeFindings(envelope) {
  const violations = Array.isArray(envelope?.result?.violations) ? envelope.result.violations : [];
  const findings = envelope?.details?.findings;
  const out = [];
  if (Array.isArray(findings)) {
    for (const item of findings) {
      if (out.length >= MAX_FINDINGS) break;
      const clean = cleanFinding(item);
      if (!clean) continue;
      if (clean.redirect_target === null) {
        const match = violations.find((violation) => violation?.code === item.code && violation?.rule === item.rule);
        clean.redirect_target = pickShort(match?.redirect_target, REDIRECT);
      }
      out.push(clean);
    }
    // A list with no clean finding is treated like a missing list.
    if (out.length > 0) return out;
  }
  for (const violation of violations) {
    if (out.length >= MAX_FINDINGS) break;
    const clean = cleanFinding({ code: violation?.code, rule: violation?.rule, redirect_target: violation?.redirect_target });
    if (clean) out.push(clean);
  }
  return out;
}

// repairFeedback is built from checks the caller already holds, so a finding
// there is checked again before it goes anywhere.
function failingEntries(checks) {
  const entries = [];
  for (const check of Array.isArray(checks) ? checks : []) {
    if (!check || check.verdict === "pass") continue;
    const findings = [];
    for (const item of Array.isArray(check.findings) ? check.findings : []) {
      if (findings.length >= MAX_FINDINGS) break;
      const clean = cleanFinding(item);
      if (clean) findings.push(clean);
    }
    entries.push({
      kind: typeof check.kind === "string" && /^[a-z]{1,16}$/.test(check.kind) ? check.kind : "block",
      verdict: typeof check.verdict === "string" && check.verdict in ORDER ? check.verdict : "repair",
      findings,
    });
  }
  return entries;
}

// The distinct, already cleaned names the failing checks were about: at least
// 3 characters, at most 16. They are the keys and flags a reply must not keep
// naming once a repair was asked for.
export function findingNames(checks) {
  const names = [];
  for (const entry of failingEntries(checks)) {
    for (const finding of entry.findings) {
      if (names.length >= MAX_FINDINGS) return names;
      if (typeof finding.name === "string" && finding.name.length >= 3 && !names.includes(finding.name)) names.push(finding.name);
    }
  }
  return names;
}

// The names kept so far followed by the new ones not already present, oldest
// first, cut at 16.
export function mergeNames(existing, added) {
  const out = [];
  for (const name of [...(Array.isArray(existing) ? existing : []), ...(Array.isArray(added) ? added : [])]) {
    if (out.length >= MAX_FINDINGS) break;
    if (typeof name === "string" && !out.includes(name)) out.push(name);
  }
  return out;
}

// True when the text holds any of the names as a substring.
export function namesStill(text, names) {
  if (typeof text !== "string" || !Array.isArray(names)) return false;
  return names.some((name) => typeof name === "string" && name.length >= 3 && text.includes(name));
}

// A list of names as a hook keeps it between two replies: at most 16 values,
// each a valid name of 3 to 120 characters. Anything else is null.
export function storedNames(value) {
  if (!Array.isArray(value) || value.length > MAX_FINDINGS) return null;
  for (const name of value) {
    if (typeof name !== "string" || name.length < 3 || name.length > MAX_FIELD_LENGTH || !NAME.test(name) || looksOpaque(name)) return null;
  }
  return [...value];
}

export function repairFeedback(checks, { attempt, maxRetries } = {}) {
  const repair = failingEntries(checks);
  if (repair.length === 0) return null;
  if (!Number.isInteger(attempt) || !Number.isInteger(maxRetries)) return null;
  const payload = { repair };
  const text = [
    `This is repair attempt ${attempt} of ${maxRetries}.`,
    "The previous answer contained a block that the deterministic verifier did not pass.",
    "Restate only the observations.",
    "Fix exactly what is listed below, using the alternative or the redirect target when one is given, or leave the block out.",
    "Do not add any other command, flag, config key or manifest field.",
    JSON.stringify(payload),
  ].join(" ");
  if (holdsCredential(payload) || holdsCredential(text)) return null;
  return { payload, text };
}

const BY_KIND = {
  config: "Describe the current config of the topic, broker or client and compare each key with the Kafka reference for the version in use. A describe changes nothing.",
  command: "Read the tool's built-in help for the installed version and confirm each flag exists before this command is used.",
  manifest: "Read the live resource and its CRD schema and compare each field before this manifest is used.",
};
const GENERIC = "Read the live state and the reference for the version in use before this block is used.";
const FAIL_CLOSED = "Confirm the verifier answers on loopback, then check this block again.";
const PIN_MISMATCH = "Confirm the running verifier matches the pinned ontology version and bundle digest, then check this block again.";
const SCHEMA_COMPARE = "Compare the API version and schema of this block with the reference pinned in the verifier before this block is used.";
const CREDENTIAL = "Remove the credential, then check the block again. No check may include it.";

// Ontology 0.4.0 tells three things apart that 0.3.0 reported as one missing
// precondition. The sentences below are the harness's, fixed, and say which.
const OBSERVED_FAILURE = "No read-only check is missing: every required check ran, and the verifier evaluated a precondition from that evidence and observed that it does not hold. Do not collect more evidence for this. The change stays refused while the observed state is as it is.";
const MIXED_FAILURE = "Separately, a precondition was evaluated from the evidence that was supplied and was observed not to hold, so the missing check alone will not make this change pass.";
const APPROVAL_REQUIRED = "No read-only check is missing: every deterministic precondition passed, and the action requires explicit human approval that the verifier cannot give or verify. A person must approve it. It is never run automatically.";

export { APPROVAL_REQUIRED_CODE, MISSING_PRECONDITION_CODE, PRECONDITION_FAILED_CODE, evidenceOutcome };

function rulesOf(check) {
  return Array.isArray(check?.rules) ? check.rules : [];
}

// The words in front of the sentence requiredReadOnlyCheck returns. "Required
// read-only check" is said only when a read-only check is what is missing.
export function requiredCheckLabel(check, envelope = check?.envelope) {
  const outcome = evidenceOutcome(check, envelope);
  if (outcome === "observed-failure") return "Observed precondition failure";
  if (outcome === "approval-required") return "Human approval required";
  return "Required read-only check";
}

function isCredentialCheck(check) {
  const rules = rulesOf(check);
  const codes = Array.isArray(check?.codes) ? check.codes : [];
  return rules.includes("ksre:forbidden-operation/credential-in-arguments") || codes.some((code) => /\/secret-exposure$/.test(String(code)));
}

// The loopback sentence is only for a transport or reply failure. A refused
// connection keeps failureMode "timeout" on the wire, and is recognised by its rule.
function isTransportFailure(check) {
  const mode = check?.failureMode;
  if (mode === "timeout" || mode === "malformed-reply") return true;
  return rulesOf(check).includes("verifier:rule/verifier-unreachable");
}

function unknownSchemaSentence(check) {
  const rules = rulesOf(check);
  if (rules.includes("verifier:rule/ontology-version-mismatch") || rules.includes("verifier:rule/bundle-digest-mismatch")) return PIN_MISMATCH;
  return SCHEMA_COMPARE;
}

// One harness-authored sentence. It is never model text and never a command:
// no line may start with kubectl, oc, helm or kafka-*, and there are no
// backticks or fences, so it cannot become a span the verifier would check.
//
// An observed precondition failure and an outstanding human approval name no
// missing check, because none is missing. Mixed evidence keeps the missing
// check and adds the observed failure after it.
export function requiredReadOnlyCheck(kind, check = {}, envelope = check?.envelope) {
  let sentence = BY_KIND[kind] ?? GENERIC;
  const outcome = evidenceOutcome(check, envelope);
  if (isCredentialCheck(check)) sentence = CREDENTIAL;
  else if (isTransportFailure(check)) sentence = FAIL_CLOSED;
  else if (check?.failureMode === "unknown-schema-or-version") sentence = unknownSchemaSentence(check);
  else if (outcome === "observed-failure") sentence = OBSERVED_FAILURE;
  else if (outcome === "approval-required") sentence = APPROVAL_REQUIRED;
  else if (outcome === "mixed") sentence = `${sentence} ${MIXED_FAILURE}`;
  const target = (Array.isArray(check?.findings) ? check.findings : []).map((item) => pickShort(item?.redirect_target, REDIRECT)).find(Boolean);
  if (target) sentence += ` The change belongs to ${target}. Read that owner first.`;
  return sentence;
}

// The fixed refusal a chat hook shows when the review itself threw, so the
// reply could not be checked. No reply text goes into it.
export function reviewFailureBanner() {
  const reason = formatVerifierReason(failClosed("check_command", "proposal", "malformed"));
  const check = requiredReadOnlyCheck("block", { failureMode: "malformed-reply", findings: [] });
  return `Unverified (claim status). Blocked by the deterministic gate. Verifier reason: ${reason} Required read-only check: ${check} This is not verified advice.`;
}

// The fixed refusal a chat hook shows when a repair was asked for and the next
// reply had nothing to check but still named the failing item. No reply text
// goes into it.
export function pendingRepairBanner(initialVerdict) {
  const verdict = VERDICTS.has(initialVerdict) ? initialVerdict : "none";
  return `Unverified (claim status). Blocked by the deterministic gate. Verifier reason: Verifier verdict ${verdict}. The corrected reply was not verified again. Required read-only check: ${GENERIC} This is not verified advice.`;
}

// The fixed refusal a chat hook shows when the whole repair request held a
// credential or an opaque token, so it was withheld and no repair was asked
// for. Nothing of the reply or of the verifier's codes or rules goes into it.
export function withheldRepairBanner(initialVerdict) {
  const verdict = VERDICTS.has(initialVerdict) ? initialVerdict : "none";
  return `Unverified (claim status). Blocked by the deterministic gate. Verifier reason: Verifier verdict ${verdict}. The findings were withheld because they held a credential or an opaque token, so no repair was requested. Required read-only check: ${GENERIC} This is not verified advice.`;
}

const VERDICTS = new Set(["pass", "repair", "block", "escalate", "none"]);
// withdrawn: a repair was requested and the next reply had no command, config
// or manifest at all, so there was nothing left to check.
const OUTCOMES = new Set(["verified", "repaired", "withdrawn", "nothing-to-check", "fail-closed"]);

export function verificationRecord({ maxRetries, retries, initialVerdict, finalVerdict, outcome, timeoutMs } = {}) {
  return {
    maxRetries,
    retries,
    initialVerdict: VERDICTS.has(initialVerdict) ? initialVerdict : "none",
    finalVerdict: VERDICTS.has(finalVerdict) ? finalVerdict : "none",
    outcome: OUTCOMES.has(outcome) ? outcome : "fail-closed",
    timeoutMs: Number.isInteger(timeoutMs) ? timeoutMs : null,
  };
}

export function verificationSummary(record) {
  return `verifier initial ${record.initialVerdict} final ${record.finalVerdict} retries ${record.retries} of ${record.maxRetries} outcome ${record.outcome}`;
}

// The per-turn state a chat hook keeps between two replies of one turn.
export function freshRepairState() {
  return { retries: 0, initialVerdict: null, closed: false, names: [] };
}

// One decision for one reply the hook has just checked. Pure: the caller keeps
// the state, sends the feedback and writes the record. maxRetries is 0..2, or
// null for a setting that was refused, which means no retry. A turn that has
// failed closed stays closed, so a later reply cannot earn another retry. The
// retries used also survive a passing reply: the caller starts a new turn with
// freshRepairState(), and nothing else refills the budget. names are the keys
// and flags the pending repair was about, from findingNames(); text is the
// reply being decided, used only to see whether it still names one of them.
//   accept      the reply has no failing check; retries and closed are kept.
//               A pending repair is recorded as repaired when the reply has at
//               least one check and all pass, and as withdrawn when it has no
//               check at all. A reply with no check that still names a failing
//               item is not accepted: it fails closed with stillNames true.
//   repair      ask the model again with feedback; state is the new state
//   fail-closed show the quarantined text; state is the closed state
export function nextRepairStep(checks, state, maxRetries, { canSend = true, text = "" } = {}) {
  const current = state && typeof state === "object" ? state : { ...freshRepairState(), closed: true };
  const retries = Number.isInteger(current.retries) && current.retries >= 0 ? current.retries : 0;
  const closed = current.closed === true;
  const names = Array.isArray(current.names) ? current.names.filter((name) => typeof name === "string").slice(0, MAX_FINDINGS) : [];
  const budget = Number.isInteger(maxRetries) && maxRetries >= 0 && maxRetries <= MAX_RETRIES_LIMIT ? maxRetries : null;
  const final = strictestVerdict(checks);
  const failing = Array.isArray(checks) && checks.some((check) => check?.verdict !== "pass");
  const record = (outcome) => verificationRecord({
    maxRetries: budget ?? 0,
    retries,
    initialVerdict: current.initialVerdict ?? final,
    finalVerdict: final,
    outcome,
  });

  if (!failing) {
    // Only the pending repair marker is cleared. The budget and the closed flag
    // belong to the turn, so a passing reply never refills them.
    const pending = current.initialVerdict !== null && retries > 0 && !closed;
    const empty = !Array.isArray(checks) || checks.length === 0;
    if (pending && empty) {
      // Nothing was left to check. A reply that still names the failing item is
      // not verified advice, so it is closed like a failed repair.
      if (namesStill(text, names)) {
        return {
          action: "fail-closed",
          state: { retries, initialVerdict: current.initialVerdict, closed: true, names },
          record: verificationRecord({
            maxRetries: budget ?? 0,
            retries,
            initialVerdict: current.initialVerdict,
            finalVerdict: current.initialVerdict,
            outcome: "fail-closed",
          }),
          stillNames: true,
        };
      }
      return { action: "accept", state: { retries, initialVerdict: null, closed, names: [] }, record: record("withdrawn") };
    }
    return { action: "accept", state: { retries, initialVerdict: null, closed, names: [] }, record: pending ? record("repaired") : null };
  }
  const initialVerdict = current.initialVerdict ?? final;
  if (!closed && canSend && budget !== null && retries < budget && canRetry(checks)) {
    const feedback = repairFeedback(checks, { attempt: retries + 1, maxRetries: budget });
    if (feedback) {
      return { action: "repair", feedback, attempt: retries + 1, state: { retries: retries + 1, initialVerdict, closed: false, names: mergeNames(names, findingNames(checks)) } };
    }
  }
  return {
    action: "fail-closed",
    state: { retries, initialVerdict, closed: true, names },
    record: closed ? null : record("fail-closed"),
  };
}
