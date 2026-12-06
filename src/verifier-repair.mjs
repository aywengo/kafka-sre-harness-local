// The bounded repair loop's pure parts. No I/O and no network: this module
// decides whether a failed check may be retried, builds the structured feedback
// for the model, writes the fixed read-only check sentence, and records what
// happened. The loop itself is summarizeWithRepair() in llm.mjs.
//
// Nothing here copies a model answer, a block, or a free-form verifier message
// into the feedback. Only fields that pass the pinned output-schema patterns go
// out, and the assembled feedback is refused if it holds a credential.

import { failClosed, formatVerifierReason, holdsCredential } from "./verifier.mjs";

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
  const rules = Array.isArray(check.rules) ? check.rules : [];
  if (rules.some((rule) => String(rule).startsWith("ksre:forbidden-operation/"))) return false;
  const codes = Array.isArray(check.codes) ? check.codes : [];
  if (codes.some((code) => /\/(?:secret-exposure|forbidden-operation|verifier-failure|unknown-schema-or-version)$/.test(String(code)))) return false;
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

// A value that fits its pattern can still be a long opaque token. Real Kafka
// keys and CLI flags are dotted or hyphenated short words, so a run of 24 or
// more letters and digits is dropped, and a name or alternative is capped.
const OPAQUE_RUN = /[A-Za-z0-9]{24,}/;
const MAX_FIELD_LENGTH = 120;

function pickShort(value, pattern, maxLength = Infinity) {
  const picked = pick(value, pattern);
  if (picked === null || picked.length > maxLength || OPAQUE_RUN.test(picked)) return null;
  return picked;
}

function cleanFinding(item) {
  if (!item || typeof item !== "object" || Array.isArray(item)) return null;
  const finding = {
    code: pick(item.code, CODE),
    rule: pick(item.rule, RULE),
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
const CREDENTIAL = "Remove the credential, then check the block again. No check may include it.";

function isCredentialCheck(check) {
  const rules = Array.isArray(check?.rules) ? check.rules : [];
  const codes = Array.isArray(check?.codes) ? check.codes : [];
  return rules.includes("ksre:forbidden-operation/credential-in-arguments") || codes.some((code) => /\/secret-exposure$/.test(String(code)));
}

// One harness-authored sentence. It is never model text and never a command:
// no line may start with kubectl, oc, helm or kafka-*, and there are no
// backticks or fences, so it cannot become a span the verifier would check.
export function requiredReadOnlyCheck(kind, check = {}) {
  let sentence = BY_KIND[kind] ?? GENERIC;
  if (isCredentialCheck(check)) sentence = CREDENTIAL;
  else if (check?.failureMode !== null && check?.failureMode !== undefined) sentence = FAIL_CLOSED;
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

const VERDICTS = new Set(["pass", "repair", "block", "escalate", "none"]);
const OUTCOMES = new Set(["verified", "repaired", "nothing-to-check", "fail-closed"]);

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
  return { retries: 0, initialVerdict: null, closed: false };
}

// One decision for one reply the hook has just checked. Pure: the caller keeps
// the state, sends the feedback and writes the record. maxRetries is 0..2, or
// null for a setting that was refused, which means no retry. A turn that has
// failed closed stays closed, so a later reply cannot earn another retry. The
// retries used also survive a passing reply: the caller starts a new turn with
// freshRepairState(), and nothing else refills the budget.
//   accept      the reply has no failing check; retries and closed are kept.
//               With restated true, a pending repair and no check at all, the
//               reply only repeats the banner: closed, logged as fail-closed.
//   repair      ask the model again with feedback; state is the new state
//   fail-closed show the quarantined text; state is the closed state
export function nextRepairStep(checks, state, maxRetries, { canSend = true, restated = false } = {}) {
  const current = state && typeof state === "object" ? state : { ...freshRepairState(), closed: true };
  const retries = Number.isInteger(current.retries) && current.retries >= 0 ? current.retries : 0;
  const closed = current.closed === true;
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
    // A reply under the banner with nothing the verifier could check only
    // repeats the quarantine. It is let through as labelled, never counted as
    // repaired, and the turn is closed.
    if (restated === true && pending && Array.isArray(checks) && checks.length === 0) {
      return {
        action: "accept",
        state: { retries, initialVerdict: null, closed: true },
        record: verificationRecord({
          maxRetries: budget ?? 0,
          retries,
          initialVerdict: current.initialVerdict,
          finalVerdict: current.initialVerdict,
          outcome: "fail-closed",
        }),
      };
    }
    const repaired = pending;
    return { action: "accept", state: { retries, initialVerdict: null, closed }, record: repaired ? record("repaired") : null };
  }
  const initialVerdict = current.initialVerdict ?? final;
  if (!closed && canSend && budget !== null && retries < budget && canRetry(checks)) {
    const feedback = repairFeedback(checks, { attempt: retries + 1, maxRetries: budget });
    if (feedback) {
      return { action: "repair", feedback, attempt: retries + 1, state: { retries: retries + 1, initialVerdict, closed: false } };
    }
  }
  return {
    action: "fail-closed",
    state: { retries, initialVerdict, closed: true },
    record: closed ? null : record("fail-closed"),
  };
}
