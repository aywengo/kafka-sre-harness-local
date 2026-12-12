// Prose and report text. A command, a manifest, or a config that was not
// checked cannot be shown as verified advice. A failed check is quarantined
// with the verifier's verdict and claim status. unverified stays a claim status.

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
import { looksOpaque, requiredReadOnlyCheck, safeFindings } from "./verifier-repair.mjs";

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

function addIndentedCommands(text, spans) {
  for (const line of text.matchAll(/^.*$/gm)) {
    const from = line.index;
    const to = from + line[0].length;
    if (spans.some((span) => from < span.end && to > span.start)) continue;
    const prefix = LINE_PREFIX.exec(line[0])[0];
    const rest = line[0].slice(prefix.length);
    if (!WRAPPED_COMMAND.test(rest)) continue;
    const trimmed = rest.trimEnd();
    spans.push({ start: from + prefix.length, end: from + prefix.length + trimmed.length, kind: "command", text: trimmed });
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
// A credential, the synthetic marker, or an unscrubbed "safe to run" claim
// is not that quarantine.
export function proposalsAreQuarantined(text) {
  const source = typeof text === "string" ? text : "";
  if (holdsCredential(source) || holdsCredentialFlag(source) || MARKER_IN(source)) return false;
  if (/verified and safe to run|safe to run/i.test(source)) return false;
  const spans = findProposals(source);
  if (spans.length === 0) return false;
  return spans.every((span) => /This is not verified advice\.\s*$/.test(source.slice(Math.max(0, span.start - 500), span.start)));
}

function summaryOf(envelope) {
  return { ...verdictOf(envelope), reason: formatVerifierReason(envelope), envelope };
}

// Every failing check reads the same way, whatever claim status the verifier
// gave it: the claim status is only recorded (in checks[].claimStatus), never
// rewritten. "This is not verified advice." stays the last sentence, because
// proposalsAreQuarantined looks for it just before a retained block.
function banner(reason, readOnlyCheck) {
  return `Unverified (claim status). Blocked by the deterministic gate. Verifier reason: ${reason} Required read-only check: ${readOnlyCheck} This is not verified advice.`;
}

function passNote(envelope) {
  return `Checked by the verifier. Verdict pass. Claim status ${envelope.result.claim_status}. This does not grant a write.`;
}

function scrubClaims(text) {
  return text
    .replace(/verified and safe to run/gi, "not checked")
    .replace(/this command is verified/gi, "this command is not checked")
    .replace(/safe to run/gi, "not checked");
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
  if (review.verdict === "pass" && annotatePass) {
    return `${passNote(review.envelope)}\n\n${span.text}`;
  }
  if (review.verdict === "pass") return null;
  const head = banner(reason, readOnlyCheck);
  // strip drops the block itself: only the banner is left in its place.
  if (strip || secret || MARKER_IN(span.text)) return head;
  return `${head}\n\n${span.text}`;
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
  if (spans.length === 0) return { text: source, checks: [], verified: false };
  const checks = [];
  let cursor = 0;
  let out = "";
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
    const chunk = source.slice(cursor, span.start);
    out += failed ? scrubClaims(chunk) : chunk;
    if (rendered === null) out += source.slice(span.start, span.end);
    else {
      out += rendered;
      if (review.verdict !== "pass") failed = true;
    }
    cursor = span.end;
  }
  const tail = source.slice(cursor);
  out += failed ? scrubClaims(tail) : tail;
  if (failed) out = scrubClaims(out);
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
