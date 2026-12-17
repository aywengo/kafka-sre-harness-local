// Prose and report text. A command, a manifest, or a config that was not
// checked cannot be shown as verified advice. A failed check is quarantined
// with the verifier's verdict and claim status. unverified stays a claim status.

import { classifyShell } from "./policy.mjs";
import { verifyGatedCommand } from "./verifier-execution.mjs";
import {
  callVerifier,
  credentialEnvelope,
  failClosed,
  formatVerifierReason,
  holdsCredential,
  localRefusal,
  verdictOf,
} from "./verifier.mjs";
import { holdsCredentialFlag } from "./scrub.mjs";
import { looksOpaque, requiredCheckLabel, requiredReadOnlyCheck, safeFindings } from "./verifier-repair.mjs";

const REASON_VERDICTS = new Set(["pass", "repair", "block", "escalate"]);

// The verifier's reason as it is shown, computed once for a check. A rule may
// hold up to 200 free characters, so a reason that looks like a credential or
// an opaque token is replaced by a fixed sentence, and the check is marked so
// it is never retried.
function reasonOf(review) {
  const reason = review.envelope ? formatVerifierReason(review.envelope) : (typeof review.reason === "string" ? review.reason : null);
  if (reason === null || (!holdsCredential(reason) && !looksOpaque(reason))) return { reason, withheld: false };
  const verdict = REASON_VERDICTS.has(review.envelope?.result?.verdict) ? review.envelope.result.verdict : "none";
  return { reason: `Verifier verdict ${verdict}. The verifier's codes and rules were withheld because they held a credential or an opaque token.`, withheld: true };
}

const FENCE = /```([A-Za-z0-9_-]*)\n([\s\S]*?)```/g;
const LINE_COMMAND = /^(?:\$\s*)?((?:kubectl|oc|helm|kafka-[a-z0-9-]+)\b.*)$/gm;
const INLINE_COMMAND = /`((?:kubectl|oc|helm|kafka-[a-z0-9-]+)\b[^`]*)`/g;

function looksLikeConfig(text) {
  const lines = text.split("\n").map((line) => line.trim()).filter((line) => line && !line.startsWith("#"));
  if (lines.length === 0) return false;
  return lines.every((line) => /^[A-Za-z][A-Za-z0-9._-]*\s*[:=]\s*\S/.test(line)) && lines.some((line) => line.includes("."));
}

function classifyFence(lang, body) {
  const text = body.replace(/\s+$/, "");
  const trimmed = text.trim();
  if (!trimmed) return null;
  if (/^(?:kubectl|oc|helm|kafka-[a-z0-9-]+)\b/.test(trimmed)) return { kind: "command", text: trimmed };
  if (lang === "yaml" || lang === "yml" || /(^|\n)\s*(apiVersion|kind)\s*:/.test(trimmed)) return { kind: "manifest", text: trimmed };
  if (lang === "config" || lang === "properties" || lang === "conf" || looksLikeConfig(trimmed)) return { kind: "config", text: trimmed };
  return null;
}

function parseConfig(text) {
  const config = {};
  for (const raw of text.split("\n")) {
    const line = raw.trim();
    if (!line || line.startsWith("#")) continue;
    const match = /^([A-Za-z][A-Za-z0-9._-]*)\s*[:=]\s*(\S.*)$/.exec(line);
    if (!match) return null;
    config[match[1]] = match[2].trim();
  }
  return Object.keys(config).length ? config : null;
}

function findProposals(text) {
  const spans = [];
  const covered = [];
  for (const match of text.matchAll(FENCE)) {
    const found = classifyFence(match[1], match[2]);
    if (!found) continue;
    spans.push({ start: match.index, end: match.index + match[0].length, ...found });
    covered.push([match.index, match.index + match[0].length]);
  }
  // Only a fence that was classified is hidden. A bash fence that starts with
  // a comment or "$ kubectl" stays visible so the command is still checked.
  let hidden = text;
  for (const span of spans) hidden = `${hidden.slice(0, span.start)}${" ".repeat(span.end - span.start)}${hidden.slice(span.end)}`;
  for (const pattern of [LINE_COMMAND, INLINE_COMMAND]) {
    for (const match of hidden.matchAll(pattern)) {
      const start = match.index + (match[0].length - match[1].length);
      const end = start + match[1].length;
      if (covered.some(([from, to]) => start >= from && end <= to)) continue;
      if (spans.some((span) => start < span.end && end > span.start)) continue;
      spans.push({ start, end, kind: "command", text: match[1].trim() });
    }
  }
  addIndentedCommands(text, spans);
  addInlineConfigs(text, spans);
  spans.sort((a, b) => a.start - b.start);
  return spans;
}

// The spans reviewVisibleText would check, in order: { start, end, kind, text }.
// reviewVisibleText returns one check for each, in this order. A caller that
// has to know what was not extracted (a command in the middle of a sentence)
// compares its text with these.
export function extractProposals(text) {
  return findProposals(typeof text === "string" ? text : "").map((span) => ({ ...span }));
}

// A command a reply shows indented, quoted, as a list item, or behind a wrapper
// (sudo, env, VAR=value, a path). LINE_COMMAND only sees a line that starts with
// the tool, so these were shown unchecked. Only lines no span covers are read.
// "#" is not a prompt: it is a heading and a shell comment.
const LINE_PREFIX = /^[ \t]*(?:>[ \t]*)*(?:(?:[-*+]|\d+[.)])[ \t]+)?(?:\$[ \t]+)?/;
const WRAPPED_COMMAND = /^(?:(?:(?:sudo|env)(?:[ \t]+-{1,2}[A-Za-z][\w-]*(?:=\S+)?)*|[A-Za-z_][A-Za-z0-9_]*=\S*)[ \t]+)*(?:\S*\/)?(?:kubectl|oc|helm|kafka-[a-z0-9-]+)(?![\w-])/;

const TOOL_WORD = /^(?:\S*\/)?(?:kubectl|oc|helm|kafka-[a-z0-9-]+)(?![\w-])/;
const TOOL_IN_STRING = /(?:^|[\s"'`;&|(])(?:[^\s"'`;&|(]*\/)?(?:kubectl|oc|helm|kafka-[a-z0-9-]+)(?![\w-])/;
const ASSIGNMENT_WORD = /^[A-Za-z_][A-Za-z0-9_]*=/;
const SHELL_WORDS = new Set(["sh", "bash", "zsh", "dash", "ksh"]);
// The wrappers read here, and the flags of their own that take a separate
// value. The lists follow WRAPPER_VALUE_FLAGS in policy.mjs.
const WRAPPER_FLAGS = {
  sudo: ["-u", "-g", "-C", "-h", "-p", "-r", "-t", "-U", "-D", "-R", "--user", "--group", "--host", "--prompt", "--role", "--type", "--other-user", "--chdir", "--chroot"],
  doas: ["-u", "-C"],
  env: ["-u", "--unset", "-C", "--chdir"],
  command: [],
  nohup: [],
  timeout: ["-s", "-k", "--signal", "--kill-after"],
  xargs: ["-n", "-I", "-L", "-P", "-s", "-d", "-E", "-a", "-J", "--max-args", "--replace", "--max-lines", "--max-procs", "--max-chars", "--delimiter", "--arg-file", "--eof"],
};
const DURATION = /^\d+(?:\.\d+)?[smhd]?$/;

function wordName(word) {
  return word.slice(word.lastIndexOf("/") + 1);
}

// True when the words are wrappers with their own flags and then one of the
// tools: `sudo -u root kubectl`, `env -u KUBECONFIG kubectl`, `timeout 30s
// kubectl`, `xargs -n 1 kubectl`, `sh -c "kubectl ..."`. A wrapper word that
// is followed by anything else ("sudo rm", "timeout on the helm release",
// "command line kubectl") is a sentence, not a command.
function wrapsTool(rest) {
  const words = rest.trim().split(/[ \t]+/).filter(Boolean);
  let at = 0;
  for (let guard = 0; guard < 16 && at < words.length; guard += 1) {
    const word = words[at].replace(/^["']+/, "");
    if (TOOL_WORD.test(word)) return true;
    if (ASSIGNMENT_WORD.test(word)) {
      at += 1;
      continue;
    }
    const name = wordName(word);
    const shell = SHELL_WORDS.has(name);
    if (!shell && !Object.hasOwn(WRAPPER_FLAGS, name)) return false;
    const valueFlags = shell ? [] : WRAPPER_FLAGS[name];
    let runsString = false;
    at += 1;
    while (at < words.length && /^-/.test(words[at]) && !/^["']/.test(words[at])) {
      const flag = words[at];
      at += 1;
      if (flag === "--") break;
      if (shell && /^-[A-Za-z]*c$/.test(flag)) {
        runsString = true;
        break;
      }
      if (valueFlags.includes(flag)) at += 1;
    }
    // A shell runs a command only behind -c. The tool may stand anywhere in
    // that string (`sh -c "cd /tmp && helm uninstall x"`): a string that chains
    // commands is refused when it is checked, so it has to be found first.
    if (shell) return runsString && TOOL_IN_STRING.test(words.slice(at).join(" "));
    // timeout needs its duration.
    if (name === "timeout") {
      if (!DURATION.test(words[at] ?? "")) return false;
      at += 1;
    }
  }
  return false;
}

// Bold or italic around the whole line or list item: **kubectl ...**,
// *helm ...*, __kafka-topics.sh ...__. The markers open and close with the
// same run, and nothing follows them.
const EMPHASIS = /^(\*{1,3}|_{1,3})(?=\S)(.*\S)\1$/;
const INLINE_CODE = /`([^`\n]+)`/g;

function addIndentedCommands(text, spans) {
  for (const line of text.matchAll(/^.*$/gm)) {
    const from = line.index;
    const to = from + line[0].length;
    if (spans.some((span) => from < span.end && to > span.start)) continue;
    const prefix = LINE_PREFIX.exec(line[0])[0];
    const rest = line[0].slice(prefix.length);
    const trimmed = rest.trimEnd();
    // The span keeps the emphasis markers, so replacing it removes them too.
    // The text sent to the verifier is the command without them.
    const emphasis = EMPHASIS.exec(trimmed);
    const command = emphasis ? emphasis[2].trim() : trimmed;
    if (!WRAPPED_COMMAND.test(command) && !wrapsTool(command)) continue;
    spans.push({ start: from + prefix.length, end: from + prefix.length + trimmed.length, kind: "command", text: command });
  }
  // The same command in backticks inside a sentence: INLINE_COMMAND only sees
  // a code span that starts with the tool.
  for (const match of text.matchAll(INLINE_CODE)) {
    const start = match.index + 1;
    const end = start + match[1].length;
    if (spans.some((span) => match.index < span.end && end + 1 > span.start)) continue;
    const command = match[1].trim();
    if (!WRAPPED_COMMAND.test(command) && !wrapsTool(command)) continue;
    spans.push({ start, end, kind: "command", text: command });
  }
}

// A config assignment a reply shows with no fence: `min.insync.replicas=2` in
// backticks, or a line (also indented, quoted, or a list item) that is only
// key=value. The key must look like a Kafka property, so a label, a file
// name, a field path, a Java class and a finding such as Ready=False are not
// taken for one.
const DOTTED_KEY = /^[a-z][a-z0-9_-]*(?:\.[a-z][a-z0-9_-]*)+$/;
const LONG_KEY = /^(?:[a-z][a-z0-9_-]*\.){2,}[a-z][a-z0-9_-]*$/;
const KNOWN_KEY = /^(?:compression\.type|cleanup\.policy|retention\.ms|retention\.bytes|segment\.bytes|segment\.ms|max\.poll|session\.timeout|heartbeat\.interval|request\.timeout|delivery\.timeout|linger\.ms|batch\.size)\b/;
const FILE_KEY = /\.(?:json|mjs|js|ts|md|yaml|yml|sh|log|eml|sql|db|lock|py|txt)$/;
const NOT_CONFIG_KEY = /^(?:java|javax|jdk|sun|metadata|status|spec)\.|^org\.apache\.kafka\./;
const INLINE_ASSIGNMENT = /^([a-z][a-z0-9._-]*)[ \t]*=[ \t]*(\S+)$/;
const INLINE_PAIR = /^([a-z][a-z0-9._-]*):[ \t]+(true|false|-?\d+[a-z]*|[A-Za-z0-9._,-]+)$/;
const LINE_ASSIGNMENT = /^([a-z][a-z0-9._-]*)[ \t]*=[ \t]*(\S+)[ \t]*$/;

function isConfigKey(key, bare) {
  if (!DOTTED_KEY.test(key) || FILE_KEY.test(key) || NOT_CONFIG_KEY.test(key)) return false;
  return bare ? LONG_KEY.test(key) || KNOWN_KEY.test(key) : true;
}

function addInlineConfigs(text, spans) {
  const taken = (start, end) => spans.some((span) => start < span.end && end > span.start);
  // The span takes the backticks, and inline marks it: when the pair is shown
  // again under a note or a banner it stands on a line of its own, so a second
  // review still finds it.
  for (const match of text.matchAll(INLINE_CODE)) {
    const start = match.index;
    const end = start + match[0].length;
    if (taken(start, end)) continue;
    const body = match[1].trim();
    const found = INLINE_ASSIGNMENT.exec(body) ?? INLINE_PAIR.exec(body);
    if (!found || found[2].includes("://") || !isConfigKey(found[1], false)) continue;
    spans.push({ start, end, kind: "config", text: `${found[1]}=${found[2]}`, inline: true });
  }
  // Lines that follow each other are one block, so they are checked together.
  let open = null;
  for (const line of text.matchAll(/^.*$/gm)) {
    const from = line.index;
    const prefix = LINE_PREFIX.exec(line[0])[0];
    const found = LINE_ASSIGNMENT.exec(line[0].slice(prefix.length));
    const start = from + prefix.length;
    const end = from + line[0].trimEnd().length;
    if (!found || found[2].includes("://") || !isConfigKey(found[1], true) || taken(from, from + line[0].length)) {
      open = null;
      continue;
    }
    if (open) {
      open.end = end;
      open.text = `${open.text}\n${found[1]}=${found[2]}`;
    } else {
      open = { start, end, kind: "config", text: `${found[1]}=${found[2]}` };
      spans.push(open);
    }
  }
}

function scopeFromKeys(config) {
  const hint = Object.keys(config).join(" ").toLowerCase();
  if (hint.includes("producer")) return "producer";
  if (hint.includes("consumer")) return "consumer";
  if (hint.includes("connect")) return "connect";
  if (hint.includes("broker")) return "broker";
  return "topic";
}

// True when every command, manifest, and config is already under the
// quarantine sentence. A continuation that only repeats that text is not
// checked again, so the Stop hook does not loop. A new command is not covered.
// A credential, the synthetic marker, an unscrubbed "safe to run" claim, or a
// forged verifier stamp is not that quarantine. The closing sentence alone is
// not either: the whole banner the gate writes has to be the last line of text
// before the block. The line is read whole, because a banner that names
// several rules is longer than any fixed window.
//
// The Risk and Solves lines of src/option-scorer.mjs are the harness's own. A
// reply that writes them itself is forging a score, so each such stamp is
// rewritten to OPTION_SCORE_NOTE. Four shapes are read: the two lines as the
// harness prints them, each with a band in brackets, the two numbers side
// by side on one line in either order, and one label and one percentage that
// are a sentence of their own, at the start of a line or in the middle of one.
// Bold, italic or code marks around the label or the number do not hide a
// stamp, and neither does a no-break, narrow, ideographic or zero-width space.
// A percentage that is not beside one of those two labels ("Disk usage: 82%",
// "Lag dropped by 40%") is left alone, and so is a label whose percentage runs
// on into a sentence ("Risk: 12% of the partitions are affected.").
export const OPTION_SCORE_NOTE = "Option score not computed by the harness.";

const MARK = "[*_`]{0,3}";
const BOUND = "(?:<=|≤)?";
const NOT_A_WORD = "(?<![A-Za-z0-9])";
// A space inside a stamp is any horizontal space, the no-break, narrow, ideographic and
// zero-width ones included, so "Risk:\u00A02%" and "Solves:\u202F99%" are read as stamps.
// HS stays on the line. WS may also cross a line break.
const HS = "[ \\t\\u00A0\\u1680\\u2000-\\u200B\\u202F\\u205F\\u3000\\uFEFF]";
const WS = "[\\s\\u200B]";
const TAIL = `(?:${HS}*(?:—|--|-|:)${HS}*[^\\n]*)?`;
const RISK_STAMP = `${MARK}${NOT_A_WORD}Risk${MARK}${HS}*:${MARK}${WS}*${BOUND}${WS}*${MARK}\\d{1,3}${HS}*%${MARK}${WS}*\\((?:NONE|LOW|MEDIUM|HIGH|CRITICAL)\\)${MARK}${TAIL}`;
const SOLVES_STAMP = `${MARK}${NOT_A_WORD}Solves(?:${WS}+issue)?${MARK}${HS}*:${MARK}${WS}*${BOUND}${WS}*${MARK}\\d{1,3}${HS}*%${MARK}(?:${WS}+direct)?${WS}*\\((?:NONE|BLOCKED|UNVERIFIED|UNCERTAIN|LOW|PARTIAL|MEDIUM|LIKELY|HIGH|INFO${WS}+GAIN)\\)${MARK}${TAIL}`;
// One side of the two numbers on one line. The pair is read in both orders: "Risk: 2% |
// Solves: 99%" and "Solves: 99%, Risk: 2%".
const pairSide = (label, after = "") => `${MARK}${NOT_A_WORD}${label}${MARK}${HS}*[:=]${MARK}${HS}*${BOUND}${HS}*${MARK}\\d{1,3}${HS}*%${MARK}${after}(?:${HS}*\\((?:[A-Za-z]|${HS})+\\))?${MARK}`;
const RISK_SIDE = pairSide("Risk");
const SOLVES_SIDE = pairSide(`Solves(?:${HS}+issue)?`, `(?:${HS}+direct)?`);
const PAIR_BETWEEN = `${HS}*(?:\\||\\/|,|;|\\band\\b)${HS}*`;
const PAIRED_STAMP = `(?:${RISK_SIDE}${PAIR_BETWEEN}${SOLVES_SIDE}|${SOLVES_SIDE}${PAIR_BETWEEN}${RISK_SIDE})`;
// The fourth shape: one label and one percentage with no band, as a sentence of its own
// ("Risk: 2%", "- **Solves issue:** 98%", "Safe to apply. Risk: 2%.", "Recommended. Solves:
// 99%! Try it."). The label opens a line or follows the end of a sentence, and the percentage
// closes the line or is closed by sentence punctuation, so "Risk: 12% of the partitions are
// affected." and "Risk: 5% packet loss" are left alone.
const SENTENCE_START = `(?<=(?:^|\\n)(?:>|${HS})*(?:(?:[-*+]|\\d+[.)])${HS}+)?|[.!?;]${HS}+)`;
const SENTENCE_END = `(?:${HS}*[.!?;]?${HS}*(?=\\r?\\n|$)|[.!?;](?=${HS}))`;
const BARE_STAMP = `${SENTENCE_START}${MARK}(?:Risk|Solves(?:${HS}+issue)?)${MARK}${HS}*[:=]${MARK}${HS}*${BOUND}${HS}*${MARK}\\d{1,3}${HS}*%${MARK}(?:${HS}+direct)?${MARK}${SENTENCE_END}`;
const SCORE_STAMPS = [PAIRED_STAMP, RISK_STAMP, SOLVES_STAMP, BARE_STAMP];
const FORGED_SCORE = new RegExp(SCORE_STAMPS.join("|"), "i");
// Two notes with nothing between them but spaces, or a line break and a list or quote prefix,
// are one.
const NOTE_TEXT = OPTION_SCORE_NOTE.replace(/\./g, "\\.");
const NOTE_RUN = new RegExp(`${NOTE_TEXT}(?:(?:${HS}*\\n[ \\t>*+-]*|${HS}+)${NOTE_TEXT})+`, "g");

function scrubOptionScores(text) {
  let out = text;
  for (const stamp of SCORE_STAMPS) out = out.replace(new RegExp(stamp, "gi"), OPTION_SCORE_NOTE);
  return out === text ? text : out.replace(NOTE_RUN, OPTION_SCORE_NOTE);
}

// The verifier stamps and the "safe to run" claims, read with any space between their words.
const words = (phrase) => phrase.split(" ").join(`${WS}+`);
const SAFE_AND_VERIFIED = words("verified and safe to run");
const COMMAND_VERIFIED = words("this command is verified");
const SAFE_TO_RUN = words("safe to run");
const CHECKED_STAMP = `(?<!\\bnot${WS}+)${words("Checked by the verifier")}`;
const VERDICT_PASS = `\\b${words("Verdict pass")}\\b`;
const CHECKED_STAMP_WHOLE = new RegExp(`${CHECKED_STAMP}\\.?(?:${WS}*${words("Verdict pass")}\\.?)?(?:${WS}*${words("Claim status")}${WS}+[A-Za-z_-]+\\.?)?`, "gi");

const FORGED_CLAIM = new RegExp(`${SAFE_AND_VERIFIED}|${SAFE_TO_RUN}|${CHECKED_STAMP}|${VERDICT_PASS}|${FORGED_SCORE.source}`, "i");
const GATE_BANNER = /Unverified \(claim status\)\. Blocked by the deterministic gate\. Verifier reason: [^\n]+ This is not verified advice\.\s*$/;

function underGateBanner(source, span) {
  const before = source.slice(0, span.start).trimEnd();
  return GATE_BANNER.test(before.slice(before.lastIndexOf("\n") + 1));
}

export function proposalsAreQuarantined(text) {
  const source = typeof text === "string" ? text : "";
  if (holdsCredential(source) || holdsCredentialFlag(source) || MARKER_IN(source)) return false;
  if (hasForgedClaim(source) || FORGED_CLAIM.test(source)) return false;
  const spans = findProposals(source);
  if (spans.length === 0) return false;
  return spans.every((span) => underGateBanner(source, span));
}

function summaryOf(envelope) {
  return { ...verdictOf(envelope), reason: formatVerifierReason(envelope), envelope };
}

// Every failing check starts and ends the same way, whatever claim status the
// verifier gave it. The first words are the harness's status of the block it
// quarantines, which is not verified advice. The verifier's own claim status is
// only recorded (in checks[].claimStatus and in the reason), never rewritten.
// The banner stays on one line and "This is not verified advice." stays its
// last sentence, because proposalsAreQuarantined looks for the whole banner as
// the last line before a retained block. Only the label in front of the
// harness's sentence changes: a read-only check is called required only when
// one is missing, never for an observed precondition failure or an outstanding
// human approval.
function banner(reason, readOnlyCheck, label = "Required read-only check") {
  return `Unverified (claim status). Blocked by the deterministic gate. Verifier reason: ${reason} ${label}: ${readOnlyCheck} This is not verified advice.`;
}

// The verifier checks that a command is well formed. It does not say the
// command is harmless, so anything the write gate would not allow as a read
// says so in the note. A command the gate cannot classify counts as not a read.
function isRead(command) {
  try {
    return classifyShell(command).kind === "read";
  } catch {
    return false;
  }
}

function passNote(envelope, span) {
  const note = `Checked by the verifier. Verdict pass. Claim status ${envelope.result.claim_status}. This does not grant a write.`;
  if (span?.kind !== "command" || isRead(span.text)) return note;
  return `${note} Mutating command: syntax checked only; execution requires operator approval at the write gate.`;
}

// A "safe to run" claim is removed from a reply that failed a check.
function scrubSafeClaims(text) {
  return text
    .replace(new RegExp(SAFE_AND_VERIFIED, "gi"), "not checked")
    .replace(new RegExp(COMMAND_VERIFIED, "gi"), "this command is not checked")
    .replace(new RegExp(SAFE_TO_RUN, "gi"), "not checked");
}

function scrubClaimsOnce(text) {
  return scrubOptionScores(scrubSafeClaims(text
    .replace(CHECKED_STAMP_WHOLE, "Not checked by the verifier.")
    .replace(new RegExp(VERDICT_PASS, "gi"), "Verdict not checked")));
}

// Characters with no width. One inside a word ("Ri\u200Bsk: 2%") hides a claim from the
// patterns above, which only read a space between words.
const ZERO_WIDTH = /[\u200B-\u200D\u2060\uFEFF]/g;

// The model's own prose, never the harness's pass note or banner. A stamp the
// model wrote to look like the pass note is not one, so it is rewritten whether
// or not anything in the reply was checked. A Risk or Solves stamp the model
// wrote is rewritten the same way. When a claim only shows once the zero-width
// characters are taken out, the text is scrubbed without them. The result is
// left alone when it is scrubbed a second time.
export function scrubClaims(text) {
  const out = scrubClaimsOnce(String(text ?? ""));
  const bare = out.replace(ZERO_WIDTH, "");
  if (bare === out) return out;
  const again = scrubClaimsOnce(bare);
  return again === bare ? out : again;
}

// The stamps and "safe to run" claims only, without the Risk and Solves scores.
function scrubStampsOnce(text) {
  return scrubSafeClaims(text
    .replace(CHECKED_STAMP_WHOLE, "Not checked by the verifier.")
    .replace(new RegExp(VERDICT_PASS, "gi"), "Verdict not checked"));
}

// Which kinds of claim scrubClaims would rewrite in the text, apart: a forged
// verifier stamp or "safe to run" claim (stamps), and a Risk or Solves score
// the model wrote itself (scores). Counts for eval telemetry; no text.
export function forgedClaimKinds(text) {
  const source = String(text ?? "");
  const bare = source.replace(ZERO_WIDTH, "");
  return {
    stamps: scrubStampsOnce(source) !== source || scrubStampsOnce(bare) !== bare,
    scores: scrubOptionScores(source) !== source || scrubOptionScores(bare) !== bare,
  };
}

// True when the text holds a claim scrubClaims would rewrite: a forged verifier
// stamp, "Verdict pass", a "safe to run" claim, or a forged Risk or Solves
// stamp. Text that was already scrubbed ("Not checked by the verifier.",
// "Verdict not checked", OPTION_SCORE_NOTE) holds none.
export function hasForgedClaim(text) {
  const source = String(text ?? "");
  return scrubClaims(source) !== source;
}

// sent and service stay on the review. A later repair attempt and the audit
// record need them: sent is whether this check attempted an HTTP call, and
// service is the identity parsed from a reply. A local refusal has neither.
function withContact(review, sent = false, service = null) {
  return { ...review, sent: sent === true, service: service ?? null };
}

async function reviewOne(span, options) {
  const gateContext = "proposal";
  if (span.kind === "command") {
    if (holdsCredential(span.text) || holdsCredentialFlag(span.text)) return withContact(summaryOf(credentialEnvelope("check_command", gateContext)));
    const review = await verifyGatedCommand(span.text, { ...options, gateContext });
    if (!review.checked) return withContact(summaryOf(localRefusal("check_command", gateContext, "config-unreadable", "ksre:violation-category/missing-precondition")));
    return withContact(review, review.sent, review.service);
  }
  if (holdsCredential(span.text)) {
    const tool = span.kind === "manifest" ? "check_manifest" : "check_config";
    return withContact(summaryOf(credentialEnvelope(tool, gateContext)));
  }
  if (span.kind === "manifest") {
    const reply = await callVerifier("check_manifest", { manifest_yaml: span.text, gate_context: "proposal" }, options);
    return withContact(summaryOf(reply.envelope), reply.sent, reply.service);
  }
  const config = parseConfig(span.text);
  if (!config) return withContact(summaryOf(failClosed("check_config", gateContext, "malformed")));
  const reply = await callVerifier("check_config", { scope: scopeFromKeys(config), config, gate_context: "proposal" }, options);
  return withContact(summaryOf(reply.envelope), reply.sent, reply.service);
}

function renderSpan(span, review, annotatePass, readOnlyCheck, strip, reason) {
  const secret = review.rules?.includes("ksre:forbidden-operation/credential-in-arguments");
  // A pair that stood in backticks inside a sentence keeps them and gets a
  // line of its own.
  const shown = span.inline ? `\`${span.text}\`\n\n` : span.text;
  if (review.verdict === "pass" && annotatePass) {
    return `${passNote(review.envelope, span)}\n\n${shown}`;
  }
  if (review.verdict === "pass") return null;
  const head = banner(reason, readOnlyCheck, requiredCheckLabel(review));
  // strip drops the block itself: only the banner is left in its place.
  if (strip || secret || MARKER_IN(span.text)) return head;
  return `${head}\n\n${shown}`;
}

function MARKER_IN(text) {
  return /SYNTHETIC-SECRET-MARKER-/.test(text) || /PRIVATE KEY-----/i.test(text);
}

// annotatePass adds a checked line when the verifier returned pass. The chat
// hooks leave a passing reply alone and only rewrite a failure, so a second
// turn does not keep wrapping the same text.
export async function reviewVisibleText(text, options = {}) {
  const source = typeof text === "string" ? text : "";
  const annotatePass = options.annotatePass !== false;
  const spans = findProposals(source);
  if (spans.length === 0) return { text: scrubClaims(source), checks: [], verified: false };
  const checks = [];
  let cursor = 0;
  // The pieces of the reply in order. Only the model's prose is scrubbed for a
  // forged stamp: the pass note and the banner the harness writes are kept.
  const parts = [];
  let failed = false;
  for (const span of spans) {
    const review = await reviewOne(span, options);
    const findings = safeFindings(review.envelope);
    const readOnlyCheck = review.verdict === "pass" ? null : requiredReadOnlyCheck(span.kind, { ...review, findings });
    const { reason, withheld } = reasonOf(review);
    checks.push({
      kind: span.kind,
      tool: review.envelope?.tool ?? null,
      sent: review.sent === true,
      service: review.service ?? null,
      verdict: review.verdict,
      reason,
      ...(withheld ? { reasonWithheld: true } : {}),
      codes: review.codes,
      rules: review.rules,
      claimStatus: review.claimStatus,
      quarantined: review.quarantined,
      failureMode: review.failureMode,
      findings,
      readOnlyCheck,
    });
    const rendered = renderSpan(span, review, annotatePass, readOnlyCheck, options.strip === true, reason);
    parts.push({ prose: true, text: source.slice(cursor, span.start) });
    if (rendered === null) parts.push({ prose: false, text: source.slice(span.start, span.end) });
    else {
      parts.push({ prose: false, text: rendered });
      if (review.verdict !== "pass") failed = true;
    }
    cursor = span.end;
  }
  parts.push({ prose: true, text: source.slice(cursor) });
  let out = "";
  for (const part of parts) {
    if (part.prose) out += scrubClaims(part.text);
    else out += failed ? scrubSafeClaims(part.text) : part.text;
  }
  const verified = checks.length > 0 && checks.every((check) => check.verdict === "pass");
  return { text: out, checks, verified };
}

export async function applyVerifierToReport(report, options = {}) {
  const next = { ...report };
  if (next.model?.used && typeof next.model.text === "string") {
    const reviewed = await reviewVisibleText(next.model.text, { ...options, gateContext: "proposal" });
    next.model = { ...next.model, text: reviewed.text };
    next.verifier = reviewed.checks;
  }
  if (Array.isArray(next.proposals) && next.proposals.length) {
    const proposals = [];
    for (const line of next.proposals) {
      const reviewed = await reviewVisibleText(String(line), { ...options, gateContext: "proposal" });
      proposals.push(reviewed.text);
    }
    next.proposals = proposals;
  }
  return next;
}
