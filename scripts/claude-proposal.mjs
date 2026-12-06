#!/usr/bin/env node
// Claude Code Stop hook. A reply that offers a command, manifest, or config
// the verifier did not pass is not left as advice: the turn is asked to
// restate it under the quarantine banner. A passing check is left as it is.
// stop_hook_active avoids wrapping the same reply again.

import { reviewVisibleText } from "../src/verifier-proposals.mjs";

async function readStdin() {
  let text = "";
  for await (const chunk of process.stdin) text += chunk;
  return text;
}

function assistantText(event) {
  if (typeof event?.last_assistant_message === "string") return event.last_assistant_message;
  if (typeof event?.message === "string") return event.message;
  return "";
}

try {
  const raw = await readStdin();
  const event = raw.trim() ? JSON.parse(raw) : {};
  if (event.stop_hook_active === true) process.exit(0);
  const text = assistantText(event);
  if (!text) process.exit(0);
  const reviewed = await reviewVisibleText(text, { annotatePass: false });
  const failed = reviewed.checks.some((check) => check.verdict !== "pass");
  if (!failed) process.exit(0);
  const reason = `Kafka SRE verifier: the reply has a command, config, or manifest that is not verified advice. Restate it with this quarantine and do not call it verified.\n\n${reviewed.text}`.slice(0, 8000);
  process.stdout.write(`${JSON.stringify({ decision: "block", reason })}\n`);
} catch {
  process.stdout.write(`${JSON.stringify({
    decision: "block",
    reason: "Kafka SRE verifier: the reply could not be checked, so it is not verified advice. Unverified (claim status). Verifier verdict repair. Claim status unverified. Quarantined. Violation codes: ksre:violation-category/verifier-failure. Rules: verifier:rule/evaluation-error. Failure mode malformed-reply.",
  })}\n`);
}
