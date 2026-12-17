// The gate for model prose that is kept or shown without a verifier check: a
// state briefing, an environment brief, a suggested or merged note, a journal
// summary. These surfaces ask for prose only, so a command, a manifest, or a
// config the model wrote anyway is removed, never checked, and a verifier stamp
// the model wrote itself is rewritten. Nothing here calls the verifier, a
// model, or the network.

import { scrubText } from "./scrub.mjs";
import { tidyBriefText } from "./style.mjs";
import { extractProposals, forgedClaimKinds, hasForgedClaim, scrubClaims } from "./verifier-proposals.mjs";

// Stands where a span was until the lines around it are tidied. A private-use
// character, removed from the input first, so the model cannot write one.
const GAP = "\uE000";
const INLINE_CODE = /`[^`\n]+`/g;
// A line that held only a removed span: its quote, list, or prompt prefix, the
// emphasis or backticks around the span, and closing punctuation.
const EMPTY_LINE = new RegExp(`^[ \\t]*(?:>[ \\t]*)*(?:(?:[-*+]|\\d+[.)])[ \\t]+)?(?:\\$[ \\t]*)?(?:[*_\`]*[ \\t]*${GAP}[ \\t]*[*_\`]*[ \\t]*)+[.:;,!?]*[ \\t]*$`);
const EMPTY_FENCE = /```[A-Za-z0-9_-]*[ \t]*\n(?:[ \t]*\n)*[ \t]*```/g;
const MAX_PASSES = 6;

// A span inside backticks takes the backticks with it. The extractor's span
// for a command in a code span is the inside only, so cutting it alone would
// leave the marks, or a character of the command, behind.
function widened(text, spans) {
  const code = [...text.matchAll(INLINE_CODE)].map((match) => [match.index, match.index + match[0].length]);
  const ranges = spans.map((span) => {
    let { start, end } = span;
    for (const [from, to] of code) {
      if (start < to && end > from) {
        start = Math.min(start, from);
        end = Math.max(end, to);
      }
    }
    return [start, end];
  }).sort((a, b) => a[0] - b[0]);
  const merged = [];
  for (const range of ranges) {
    const last = merged[merged.length - 1];
    if (last && range[0] <= last[1]) last[1] = Math.max(last[1], range[1]);
    else merged.push(range);
  }
  return merged;
}

function stripOnce(text, spans) {
  let out = text;
  for (const [start, end] of widened(text, spans).reverse()) out = `${out.slice(0, start)}${GAP}${out.slice(end)}`;
  const gap = new RegExp(`[ \\t]*${GAP}[ \\t]*`, "g");
  return out
    .split("\n")
    .filter((line) => !EMPTY_LINE.test(line))
    .map((line) => (line.includes(GAP)
      ? line
        .replace(new RegExp(`[ \\t]*${GAP}[ \\t]*(?=[.,;:!?)]|$)`, "g"), "")
        .replace(gap, " ")
      : line))
    .join("\n")
    .replace(EMPTY_FENCE, "")
    .replace(/\n{3,}/g, "\n\n");
}

// rawText is what a model answered. cleanText is the prose that is left: no
// credential, no command, manifest, or config the extractor finds, and no
// forged verifier or safety claim. It is "" when nothing but those was there,
// or when the spans could not all be removed. Prose with nothing to strip is
// only redacted, scrubbed, and trimmed.
export function sanitizeNoteTakerProse(rawText) {
  const { cleanText, strippedCount } = gate(rawText);
  return { cleanText, strippedCount, hadProposals: strippedCount > 0 };
}

// The gate itself. commandCount is the part of strippedCount that was a
// command; manifests and configs are the rest.
function gate(rawText) {
  // scrubText, not redactSecrets alone: prose can carry an Authorization or
  // Bearer value, or a name=value / name: value pair, with no flag in front.
  const first = strip(scrubText(String(rawText ?? "")).replaceAll(GAP, ""));
  let cleanText = scrubClaims(first.text).trim();
  let strippedCount = first.count;
  let commandCount = first.commands;
  // A brief is laid out by tidyBriefText when it is kept, which puts each
  // sentence of a one-line answer on a line of its own. A command that closed
  // the paragraph then starts a line, so the laid-out text is read too.
  const laidOut = tidyBriefText(cleanText);
  if (extractProposals(laidOut).length > 0) {
    const second = strip(laidOut);
    cleanText = scrubClaims(second.text).trim();
    strippedCount += second.count;
    commandCount += second.commands;
  }
  // Fail closed: what cannot be cleaned is not kept.
  if (holdsProposal(cleanText) || holdsProposal(tidyBriefText(cleanText)) || hasForgedClaim(cleanText)) cleanText = "";
  return { cleanText, strippedCount, commandCount };
}

function holdsProposal(text) {
  return extractProposals(text).length > 0;
}

function strip(source) {
  let text = source;
  let count = 0;
  let commands = 0;
  for (let pass = 0; pass < MAX_PASSES; pass += 1) {
    const spans = extractProposals(text);
    if (spans.length === 0) break;
    count += spans.length;
    commands += spans.filter((span) => span.kind === "command").length;
    text = stripOnce(text, spans);
  }
  return { text, count, commands };
}

// What the gate did to one answer, as counts only, for eval telemetry. It runs
// the same gate as sanitizeNoteTakerProse and returns no text. A caller with
// one of the closed eval surfaces records it; the dashboard and the journal
// have none, so they record nothing.
//   prose_commands_stripped  commands removed from the prose (a manifest or a
//                            config removed is not a command)
//   forged_claims            1 when the model wrote a verifier stamp or a
//                            "safe to run" claim itself
//   refused_model_scores     1 when the model wrote a Risk or Solves score itself
export function proseGateCounts(rawText) {
  const raw = String(rawText ?? "");
  const scrubbed = scrubText(raw);
  const { cleanText, commandCount } = gate(raw);
  const forged = forgedClaimKinds(scrubbed.replaceAll(GAP, ""));
  return {
    prose_commands_stripped: commandCount,
    forged_claims: forged.stamps ? 1 : 0,
    refused_model_scores: forged.scores ? 1 : 0,
    scrub_hits: scrubbed === raw ? 0 : 1,
    quarantined: raw.trim() !== "" && cleanText === "" ? 1 : 0,
  };
}

// True when the text holds a command, a manifest, or a config, or a forged
// verifier or safety claim. "Not checked by the verifier." and "Verdict not
// checked", which the scrub writes, are not claims.
export function hasUnsafeProposalsOrClaims(rawText) {
  const text = String(rawText ?? "");
  return holdsProposal(text) || holdsProposal(tidyBriefText(text)) || hasForgedClaim(text);
}
