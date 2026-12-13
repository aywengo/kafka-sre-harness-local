// A deterministic check of the model's prose against the facts the harness
// collected. It reads two values and returns sentences. It makes no network
// call, no verifier call and no model call, and it never changes the text.
//
// Four things are looked for:
//   A. an all-clear while Findings holds a finding,
//   B. live cluster state while the cluster was not read,
//   C. a decision, incident, dream or ksre: identifier that the run never held,
//   D. a consumer lag number while consumer lag was not read.

// A sentence ends at ".", "!", "?" or ";" before whitespace, or at a line break.
function sentencesOf(text) {
  return String(text ?? "")
    .split(/(?<=[.!?;])\s+|\n+/)
    .map((part) => part.trim())
    .filter(Boolean);
}

// A claim in a sentence that is conditional, hypothetical or about the future
// is not a claim about now.
const CONDITIONAL = /\b(?:if|when|once|until|unless|whether)\b|\bwould mean\b/i;

// ---- Check A: an all-clear while there are findings ----

const ALL_CLEAR = [
  /\ball (?:pods|brokers|connectors|checks|components|resources) are (?:healthy|ready|running(?:\s+normally)?)\b/i,
  /\b(?:the\s+)?cluster is (?:healthy|normal)\b/i,
  /\beverything is (?:healthy|ready|normal)\b/i,
  /\bno (?:failing conditions?|issues?|problems?|errors?|warnings?|anomalies|failures?)\s+(?:were\s+|was\s+|are\s+|is\s+)?(?:found|detected|present|observed|reported)\b/i,
];
const ALL_CLEAR_NEGATED = /\bnot all\b|\bnot healthy\b|\bnot ready\b/i;

function claimsAllClear(text) {
  return sentencesOf(text).some((sentence) =>
    !CONDITIONAL.test(sentence) && !ALL_CLEAR_NEGATED.test(sentence) && ALL_CLEAR.some((pattern) => pattern.test(sentence)));
}

// ---- Check B: live state while the cluster was unread ----

const LIVE_STATE = /\b(?:pods?|brokers?|connectors?|kafka(?:\s+cluster)?)\s+(?:are|is)\s+(?:running|ready|healthy|up)\b/i;
const LIVE_STATE_NEGATED = /\bnot running\b|\bnot ready\b|\bnot collected\b|\bnothing was\b|\bcould not read\b|\bunable to read\b|\bunreachable\b|\bunread\b/i;
// An "Observed:" line is the model's own label for what was read. With nothing
// read, a status word on that line is a claim, unless the line says nothing was read.
const OBSERVED_LABEL = /^\s*(?:[-*]\s*)?\**\s*Observed\s*\**\s*:\s*\**/i;
const OBSERVED_STATUS = /\b(?:running|ready|healthy|up|normal|online|available)\b|\bready=true\b/i;
const OBSERVED_NOTHING = /\b(?:nothing|none|no|not|never|cannot)\b/i;

function claimsLiveState(text) {
  for (const line of String(text ?? "").split("\n")) {
    const label = OBSERVED_LABEL.exec(line);
    const body = label ? line.slice(label[0].length) : line;
    for (const sentence of sentencesOf(body)) {
      if (CONDITIONAL.test(sentence) || LIVE_STATE_NEGATED.test(sentence)) continue;
      if (LIVE_STATE.test(sentence)) return true;
      if (label && OBSERVED_STATUS.test(sentence) && !OBSERVED_NOTHING.test(sentence)) return true;
    }
  }
  return false;
}

// ---- Check C: identifiers the run never held ----

const ID_PATTERNS = [
  /\bDEC-\d{4}-\d{3,}\b/g,
  /\binc_[a-z0-9]{6,}\b/gi,
  /\bdrm_[a-z0-9]{6,}\b/gi,
  /\bksre:[a-z0-9_-]+\/[a-z0-9._/-]+\b/gi,
];

// Identifiers in the order they appear, without the punctuation of the
// sentence around them.
function identifiersIn(text) {
  const source = String(text ?? "");
  const found = [];
  for (const pattern of ID_PATTERNS) {
    for (const match of source.matchAll(pattern)) {
      const id = match[0].replace(/[.,;:)]+$/, "");
      if (id) found.push({ id, at: match.index });
    }
  }
  return found.sort((a, b) => a.at - b.at).map((entry) => entry.id);
}

// Every string a value holds, keys included. Each one is read on its own, so
// an identifier at the start of a line keeps its word boundary.
function stringsIn(value, out = [], seen = new Set()) {
  if (typeof value === "string") out.push(value);
  else if (typeof value === "number") out.push(String(value));
  else if (value && typeof value === "object") {
    if (seen.has(value)) return out;
    seen.add(value);
    if (Array.isArray(value)) for (const item of value) stringsIn(item, out, seen);
    else {
      for (const [key, item] of Object.entries(value)) {
        out.push(key);
        stringsIn(item, out, seen);
      }
    }
  }
  return out;
}

// What the verifier's own checks put into the model text as a banner: the
// reason, its codes and rules, and the read-only check the banner names. A
// check's findings can repeat words of the reviewed block, so they do not count.
function verifierStrings(verifier) {
  const checks = Array.isArray(verifier) ? verifier : verifier && typeof verifier === "object" ? [verifier] : [];
  const out = [];
  for (const check of checks) {
    if (!check || typeof check !== "object") continue;
    stringsIn([check.codes, check.rules, check.reason, check.readOnlyCheck], out);
  }
  return out;
}

function allowedIdentifiers(context) {
  const { verifier, ...rest } = context;
  const allowed = new Set();
  for (const text of [...stringsIn(rest), ...verifierStrings(verifier)]) {
    for (const id of identifiersIn(text)) allowed.add(id.toLowerCase());
  }
  return allowed;
}

function unknownIdentifiers(context, text) {
  const allowed = allowedIdentifiers(context);
  const unknown = [];
  const seen = new Set();
  for (const id of identifiersIn(text)) {
    const key = id.toLowerCase();
    if (allowed.has(key) || seen.has(key)) continue;
    seen.add(key);
    unknown.push(id);
  }
  return unknown;
}

// ---- Check D: a lag number while lag was not read ----

const LAG_NUMBER = [
  /\b(?:consumer\s+)?lag\s*(?:(?:is|of|at|reaches|reached|stands\s+at|equals)\s+|[=:]\s*)\d[\d,_]*\b/i,
  /\b\d[\d,]*\s+(?:messages?|records?|offsets?|events?)\s+behind\b/i,
];
const LAG_UNREAD_GAP = /consumer lag was not read/i;

function holdsLagNumber(text) {
  return LAG_NUMBER.some((pattern) => pattern.test(String(text ?? "")));
}

function lagWasNotRead(context) {
  const gaps = context.gaps ?? [];
  const named = context.playbook === "consumer-lag" || gaps.some((gap) => LAG_UNREAD_GAP.test(String(gap)));
  if (!named) return false;
  if ((context.observed ?? []).some((line) => holdsLagNumber(line))) return false;
  return !holdsLagNumber(context.text ?? "");
}

function claimsLagNumber(text) {
  return sentencesOf(text).some((sentence) => !CONDITIONAL.test(sentence) && holdsLagNumber(sentence));
}

// The warnings for one model answer, each once, in the order A, B, C, D. An
// empty list means nothing was found. It does not mean the answer is right.
export function auditModelGrounding(context = {}, modelText = "") {
  const facts = context && typeof context === "object" ? context : {};
  const text = typeof modelText === "string" ? modelText : String(modelText ?? "");
  if (!text.trim()) return [];
  const warnings = [];
  const findings = facts.findings ?? [];
  const observed = facts.observed ?? [];

  if (findings.length > 0 && claimsAllClear(text)) {
    warnings.push(`The model claimed a healthy or problem-free state despite ${findings.length} active finding(s) in Findings.`);
  }
  if (facts.clusterRead === "unread" && observed.length === 0 && claimsLiveState(text)) {
    warnings.push("The model described live cluster state even though Cluster read is unread.");
  }
  const unknownIds = unknownIdentifiers(facts, text);
  if (unknownIds.length > 0) {
    warnings.push(`The model cited identifier(s) not present in the collected evidence (${unknownIds.slice(0, 5).join(", ")}).`);
  }
  if (lagWasNotRead(facts) && claimsLagNumber(text)) {
    warnings.push("The model quoted a numeric consumer lag value even though consumer lag was not read.");
  }
  return [...new Set(warnings)];
}
