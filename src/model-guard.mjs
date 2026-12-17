// A deterministic check of the model's prose against the facts the harness
// collected. It reads two values and returns sentences. It makes no network
// call, no verifier call and no model call, and it never changes the text.
//
// Five things are looked for:
//   A. an all-clear while Findings holds a finding,
//   B. live cluster state while the cluster was not read,
//   C. a decision, incident, dream or ksre: identifier that the run never held,
//   D. a consumer lag number while consumer lag was not read,
//   E. a Kafka property key the pinned catalogue does not hold, or holds only
//      for another Kafka version (when the caller gives the catalogue).
// Each finding carries one code of MODEL_GUARD_CODES.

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

// ---- Check E: a Kafka property the pinned catalogue does not hold ----
//
// Advisory only. Keys are read from the model's prose outside fenced blocks:
// a whole inline code span that is a key or key=value, and a key=value word in
// the prose. The caller gives the catalogue (src/kafka-catalogue.mjs) and the
// context names the target line; without both, Check E says nothing. A key is only
// judged when it is in a family the catalogue covers: its segments but the
// last are those of a catalogued key. A key on no catalogued line is invented;
// a key on another catalogued line than the target is version-mismatched.

// Open or foreign namespaces: a key under one is never judged.
export const EXEMPT_PREFIXES = Object.freeze([
  "spring.", "quarkus.", "mp.messaging.", "camel.", "producer.", "consumer.", "admin.", "listener.name.", "config.providers.",
]);
// Kubernetes and Strimzi field paths, never Kafka properties here.
const FIELD_PATH_PREFIXES = Object.freeze(["metadata.", "spec.", "status."]);
// A last segment that makes the token a file or host name, not a property.
const NOT_PROPERTY_END = new Set([
  "properties", "json", "jsonl", "yaml", "yml", "log", "txt", "conf", "cfg", "ini", "toml", "env", "xml", "jks", "p12", "pfx",
  "pem", "crt", "cer", "sh", "jar", "html", "md", "mjs", "js", "ts", "py", "sql", "gz", "tgz", "zip",
  "com", "org", "net", "io", "local", "svc", "internal",
]);
const PROPERTY_KEY = /^[a-z][a-z0-9_-]*(?:\.[a-z0-9][a-z0-9_-]*)+$/;
const KEY_VALUE = /^([a-z][a-z0-9._-]*)=[^\s=]/;
const MAX_TOKEN = 256;
const MAX_KEYS = 512;

// Prose lines with every fenced block removed. A fence is three or more
// backticks or tildes after any indent (a fence under a list item is indented
// four or more), inside any number of quote marks; it closes on a line of the same mark at least as long, and an
// unclosed fence runs to the end. CR and CRLF are line breaks.
//
// What the harness wrote into the text is not the model's prose either. The
// verifier review (src/verifier-proposals.mjs) puts its pass note before a
// checked block and prints the block again without its fence, and writes its
// gate banner, which quotes the verifier's reason, on one line. The pass note's
// line from the note on, and the paragraph after it, are dropped. The banner's
// line from the banner on is dropped. A note the model forged is rewritten by
// scrubClaims before this runs, so only the harness's own note is found here.
const HARNESS_PASS_NOTE = "Checked by the verifier. Verdict pass.";
const HARNESS_GATE_BANNER = "Unverified (claim status). Blocked by the deterministic gate.";

function proseLines(text) {
  const lines = String(text).replace(/\r\n?/g, "\n").split("\n");
  const out = [];
  let open = null;
  // 1: after a pass note, before its block. 2: inside the reprinted block.
  let checked = 0;
  for (const line of lines) {
    const body = line.replace(/^(?:[ \t]*>)*[ \t]*/, "");
    const mark = /^(`{3,}|~{3,})/.exec(body)?.[1] ?? "";
    if (open) {
      if (mark && mark[0] === open[0] && mark.length >= open.length && body.slice(mark.length).trim() === "") open = null;
      continue;
    }
    if (checked === 1) {
      if (line.trim()) checked = 2;
      continue;
    }
    if (checked === 2) {
      if (!line.trim()) checked = 0;
      continue;
    }
    const passAt = line.indexOf(HARNESS_PASS_NOTE);
    if (passAt !== -1) {
      out.push(line.slice(0, passAt));
      checked = 1;
      continue;
    }
    const bannerAt = line.indexOf(HARNESS_GATE_BANNER);
    if (bannerAt !== -1) {
      out.push(line.slice(0, bannerAt));
      continue;
    }
    if (mark && !(mark[0] === "`" && body.slice(mark.length).includes("`"))) {
      open = mark;
      continue;
    }
    out.push(line);
  }
  return out;
}

// The inline code spans of one line, and the line with them blanked. A run of
// n backticks opens a span that the next run of exactly n closes; a run with
// no partner is literal. One pass over the runs, with a pointer for each length.
function codeSpans(line) {
  const runs = [];
  for (const match of line.matchAll(/`+/g)) runs.push([match.index, match[0].length]);
  const byLength = new Map();
  runs.forEach(([, length], index) => {
    if (!byLength.has(length)) byLength.set(length, []);
    byLength.get(length).push(index);
  });
  const pointer = new Map();
  const spans = [];
  let prose = "";
  let cursor = 0;
  let index = 0;
  while (index < runs.length) {
    const [at, length] = runs[index];
    const list = byLength.get(length);
    let p = pointer.get(length) ?? 0;
    while (p < list.length && list[p] <= index) p += 1;
    pointer.set(length, p);
    if (p >= list.length) {
      index += 1;
      continue;
    }
    const close = list[p];
    const [closeAt] = runs[close];
    let inner = line.slice(at + length, closeAt);
    if (inner.length >= 2 && inner.startsWith(" ") && inner.endsWith(" ") && inner.trim()) inner = inner.slice(1, -1);
    spans.push(inner);
    prose += `${line.slice(cursor, at)} `;
    cursor = closeAt + length;
    index = close + 1;
  }
  prose += line.slice(cursor);
  return { spans, prose };
}

function propertyKey(key) {
  if (key.length > MAX_TOKEN || !PROPERTY_KEY.test(key)) return "";
  if (NOT_PROPERTY_END.has(key.slice(key.lastIndexOf(".") + 1))) return "";
  return key;
}

// Property keys the prose names, in order, each once.
export function propertyKeysIn(text) {
  const keys = [];
  const seen = new Set();
  const take = (key) => {
    if (key && !seen.has(key) && keys.length < MAX_KEYS) {
      seen.add(key);
      keys.push(key);
    }
  };
  for (const line of proseLines(text ?? "")) {
    const { spans, prose } = codeSpans(line);
    for (const span of spans) {
      const body = span.trim();
      if (body.length > MAX_TOKEN) continue;
      const pair = KEY_VALUE.exec(body);
      take(propertyKey(pair ? pair[1] : body));
    }
    for (const word of prose.split(/[\s"'(),;<>[\]{}|*]+/)) {
      if (!word || word.length > MAX_TOKEN) continue;
      const pair = KEY_VALUE.exec(word);
      if (pair) take(propertyKey(pair[1]));
    }
  }
  return keys;
}

// Architect ruling Q2: is this key judged at all.
export function inCoveredDomain(key, catalogue) {
  if (!catalogue || !PROPERTY_KEY.test(key)) return false;
  if (EXEMPT_PREFIXES.some((prefix) => key.startsWith(prefix))) return false;
  if (FIELD_PATH_PREFIXES.some((prefix) => key.startsWith(prefix))) return false;
  return catalogue.families.has(key.slice(0, key.lastIndexOf(".")));
}

// "4.3.2", "4.3" and "4.3.0-rc1" are the 4.3 line. Anything else is no line.
export function kafkaLineOf(version) {
  const match = typeof version === "string" ? /^\s*(\d{1,3})\.(\d{1,3})(?:\.\d{1,4})?(?:-[A-Za-z0-9.]{1,20})?\s*$/.exec(version) : null;
  return match ? `${Number(match[1])}.${Number(match[2])}` : null;
}

const OBSERVED_KAFKA = /^Kafka \S+ version (\S+),/;

// Architect ruling Q1: the one Kafka line the run is about, or null. An
// explicit context.kafkaVersion wins. Otherwise the observed "Kafka <name>
// version X" lines must name exactly one distinct version. A line the
// catalogue does not hold (older, newer, or "unknown") is null too, and then
// Check E says nothing.
export function targetKafkaLine(context, catalogue) {
  if (!catalogue || !context || typeof context !== "object") return null;
  const explicit = typeof context.kafkaVersion === "string" ? context.kafkaVersion.trim() : "";
  let version = explicit;
  if (!version) {
    const seen = new Set();
    for (const line of Array.isArray(context.observed) ? context.observed : []) {
      const match = typeof line === "string" ? OBSERVED_KAFKA.exec(line) : null;
      if (match) seen.add(match[1]);
    }
    if (seen.size !== 1) return null;
    [version] = seen;
  }
  const line = kafkaLineOf(version);
  return line && Array.isArray(catalogue.lines) && catalogue.lines.includes(line) ? line : null;
}

// A key is only called invented when its family has at least this many
// segments. One-segment families (topic., flush., max., key., schema.) are
// shared with connector and client keys the catalogue does not list, so
// "topic.prefix" or "flush.size" is never called invented. A catalogued key on
// another line is still version-mismatched at any length.
export const MIN_INVENTED_FAMILY_SEGMENTS = 2;

function familySegments(key) {
  return key.split(".").length - 1;
}

function propertyFindings(context, grounding, text) {
  const catalogue = grounding?.catalogue;
  const line = targetKafkaLine(context, catalogue);
  if (!line) return { invented: [], mismatched: [], line };
  const invented = [];
  const mismatched = [];
  for (const key of propertyKeysIn(text)) {
    if (!inCoveredDomain(key, catalogue)) continue;
    const held = catalogue.keys.get(key);
    if (!held || held.length === 0) {
      if (familySegments(key) >= MIN_INVENTED_FAMILY_SEGMENTS) invented.push(key);
    }
    else if (!held.includes(line)) mismatched.push(key);
  }
  return { invented, mismatched, line };
}

// The closed list of warning codes, one for each check. version-mismatched is
// Check E's second code.
export const MODEL_GUARD_CODES = Object.freeze([
  "all-clear-with-findings",
  "live-state-unread",
  "unknown-identifier",
  "unobserved-lag",
  "invented-property",
  "version-mismatched-property",
]);

// The findings for one model answer as { code, sentence }, each once, in the
// order A, B, C, D, E. grounding is { catalogue } for Check E and may be left
// out; the target Kafka line comes from the context (targetKafkaLine). An empty list means nothing was found. It does not mean the
// answer is right.
export function auditModelGroundingFindings(context = {}, modelText = "", grounding = null) {
  const facts = context && typeof context === "object" ? context : {};
  const text = typeof modelText === "string" ? modelText : String(modelText ?? "");
  if (!text.trim()) return [];
  const found = [];
  const findings = facts.findings ?? [];
  const observed = facts.observed ?? [];

  if (findings.length > 0 && claimsAllClear(text)) {
    found.push({ code: "all-clear-with-findings", sentence: `The model claimed a healthy or problem-free state despite ${findings.length} active finding(s) in Findings.` });
  }
  if (facts.clusterRead === "unread" && observed.length === 0 && claimsLiveState(text)) {
    found.push({ code: "live-state-unread", sentence: "The model described live cluster state even though Cluster read is unread." });
  }
  const unknownIds = unknownIdentifiers(facts, text);
  if (unknownIds.length > 0) {
    found.push({ code: "unknown-identifier", sentence: `The model cited identifier(s) not present in the collected evidence (${unknownIds.slice(0, 5).join(", ")}).` });
  }
  if (lagWasNotRead(facts) && claimsLagNumber(text)) {
    found.push({ code: "unobserved-lag", sentence: "The model quoted a numeric consumer lag value even though consumer lag was not read." });
  }
  const { invented, mismatched, line } = propertyFindings(facts, grounding, text);
  if (invented.length > 0) {
    found.push({ code: "invented-property", sentence: `The model named Kafka property key(s) that the pinned Kafka configuration catalogue does not hold on any version (${invented.slice(0, 5).join(", ")}).` });
  }
  if (mismatched.length > 0) {
    found.push({ code: "version-mismatched-property", sentence: `The model named Kafka property key(s) that the pinned catalogue holds for another Kafka version but not for ${line} (${mismatched.slice(0, 5).join(", ")}).` });
  }
  const seen = new Set();
  return found.filter((item) => !seen.has(item.sentence) && seen.add(item.sentence));
}

// The same findings as sentences only, for the callers that print them.
export function auditModelGrounding(context = {}, modelText = "", grounding = null) {
  return auditModelGroundingFindings(context, modelText, grounding).map((item) => item.sentence);
}
