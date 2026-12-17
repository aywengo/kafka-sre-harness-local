#!/usr/bin/env node
// Claude Code Stop hook. A reply that offers a command, manifest, or config
// the verifier did not pass is not left as advice. When the failure is a plain
// repair a model could fix, the turn is blocked once or twice (see
// KAFKA_SRE_VERIFIER_MAX_RETRIES) with the verifier's findings, so Claude can
// answer again with the block corrected or left out. Anything else, or a turn
// that has used its budget, is blocked with the quarantine and the instruction
// to restate it so. A passing check is left as it is.
//
// The hook can only let the stop through or block it, so the retry count of a
// turn lives in a small state file keyed by the session. Nothing from the reply
// is written there or to the action log (the state keeps only the names of the
// failing keys and flags). A continuation is accepted early when the quarantine
// is already in the reply and no repair is pending. A pending repair is checked
// again whenever the reply has something to check. A reply with nothing to
// check is never logged as repaired, and one that still names the failing item
// is blocked once more with a fixed quarantine. A reply with no failing check
// that states a verifier verdict, a "safe to run" claim, or a Risk or Solves
// score of its own is blocked until it is restated without it, whether it has
// nothing to check or only blocks that pass: a pass covers the block alone.

import { createHash } from "node:crypto";
import { mkdir, readFile, rm, writeFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { appendAction } from "../src/memory.mjs";
import { holdsCredential } from "../src/verifier.mjs";
import { holdsCredentialFlag } from "../src/scrub.mjs";
import { hasForgedClaim, proposalsAreQuarantined, reviewVisibleText } from "../src/verifier-proposals.mjs";
import {
  freshRepairState,
  looksOpaque,
  namesStill,
  nextRepairStep,
  pendingRepairBanner,
  resolveMaxRetries,
  reviewFailureBanner,
  storedNames,
  strictestVerdict,
  verificationRecord,
  verificationSummary,
  withheldRepairBanner,
} from "../src/verifier-repair.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const VERDICTS = new Set(["pass", "repair", "block", "escalate", "none"]);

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

function stateFileFor(event) {
  const id = event?.session_id;
  if (typeof id !== "string" || id === "") return null;
  const dir = path.resolve(process.env.KAFKA_SRE_REPAIR_STATE || path.join(root, ".state", "verifier-repair"));
  const name = createHash("sha256").update(id).digest("hex").slice(0, 32);
  return { dir, file: path.join(dir, `${name}.json`) };
}

const closedState = () => ({ retries: 0, initialVerdict: null, closed: true, names: [] });

const FORGED_ONLY = "Kafka SRE verifier: the reply has no command, config, or manifest that could be checked, and it states a verifier verdict, a \"safe to run\" claim, or a Risk or Solves score that the harness did not produce, so it is not verified advice. Restate it without a verifier verdict, without a \"safe to run\" claim, and without a Risk or Solves stamp. Do not quote or mention those phrases in the restated reply.";
const FORGED_BESIDE_PASS = "Kafka SRE verifier: the verifier's pass covers only the command, config, or manifest that was checked. The text beside it states a verifier verdict, a \"safe to run\" claim, or a Risk or Solves score that the harness did not produce, so the reply is not verified advice as it stands. Restate it without a verifier verdict, without a \"safe to run\" claim, and without a Risk or Solves stamp. The checked block may stay as it is. Do not quote or mention those phrases in the restated reply.";
const FORGED_SHOWN ="The reply with those claims rewritten:";
const FORGED_WITHHELD = "The reply is not shown here because it held a credential or an opaque token.";
const FORGED_STILL_NAMES = "The reply is not shown here because it still names an item the verifier did not pass. Remove it, or restate it under this quarantine and do not call it verified.";

// A missing, unreadable or malformed file is a closed turn with no retries.
async function loadState(location) {
  if (!location) return closedState();
  try {
    const value = JSON.parse(await readFile(location.file, "utf8"));
    const ok = value && typeof value === "object" && !Array.isArray(value)
      && Number.isInteger(value.retries) && value.retries >= 0 && value.retries <= 2
      && (value.initialVerdict === null || VERDICTS.has(value.initialVerdict))
      && typeof value.closed === "boolean";
    if (!ok) return closedState();
    const names = storedNames(value.names);
    if (names === null) return closedState();
    return { retries: value.retries, initialVerdict: value.initialVerdict, closed: value.closed, names };
  } catch {
    return closedState();
  }
}

async function saveState(location, state) {
  if (!location) return false;
  try {
    await mkdir(location.dir, { recursive: true });
    await writeFile(location.file, `${JSON.stringify(state)}\n`, "utf8");
    return true;
  } catch {
    return false;
  }
}

async function dropState(location) {
  if (!location) return;
  try {
    await rm(location.file, { force: true });
  } catch {
    // A file that cannot be removed is ignored on the next new turn.
  }
}

// The session trace of a settled turn, in memory/traces: the verifier's final
// word and whether the reply was verified, repaired, withdrawn or quarantined.
// Nothing of the reply is written. A failure is silent: this hook's stdout is
// its answer, and nothing here may write to stdout or stderr.
async function trace(record) {
  try {
    const traces = await import("../src/memory-traces.mjs");
    const dir = traces.resolveTraceDir({ env: process.env, root });
    if (!dir) return;
    const id = turn.event?.session_id;
    await traces.appendSessionTrace(dir, {
      session_id: typeof id === "string" && id ? id : "claude-code",
      source: "claude-code",
      kind: "verifier-repair",
      verifier_verdict: record.finalVerdict,
      summary: verificationSummary(record),
      outcome: record.outcome,
    }, new Date());
  } catch {
    // Not written.
  }
}

// A failed write never changes what the hook decides.
async function log(record) {
  if (!record) return;
  await trace(record);
  try {
    await appendAction(path.resolve(process.env.KAFKA_SRE_MEMORY || path.join(root, "memory")), {
      kind: "verifier-repair",
      source: "claude-code",
      ok: record.outcome === "repaired",
      summary: verificationSummary(record),
      verifier: record,
    });
  } catch {
    // Not written.
  }
}

// What the hook knows about the turn so far, for the catch-all below.
const turn = { location: null, state: null, event: null };

// Something threw, so the turn is closed. One fail-closed row is written when
// the turn's state is known (the event was parsed and the state loaded) and the
// turn was not already closed. Stdin that could not be parsed has no turn, so
// it writes no row. Nothing here can change the decision, so every step is
// fail-soft.
async function settleFailure() {
  try {
    const state = turn.state;
    if (!state || state.closed === true) return;
    await log(verificationRecord({
      maxRetries: resolveMaxRetries() ?? 0,
      retries: state.retries,
      initialVerdict: state.initialVerdict ?? "none",
      finalVerdict: "none",
      outcome: "fail-closed",
    }));
    await saveState(turn.location, { ...state, closed: true });
  } catch {
    // Not written.
  }
}

// The text of the block, or null to let the stop through.
async function decide(event) {
  const text = assistantText(event);
  const continuation = event?.stop_hook_active === true;
  const location = stateFileFor(event);
  const state = continuation ? await loadState(location) : freshRepairState();
  turn.location = location;
  turn.state = state;
  turn.event = event;
  // A repair is pending when the state is open and a first verdict is kept.
  // Its reply is checked again whenever it has something to check, so the
  // outcome is logged. A continuation of a closed or absent state is accepted
  // when it is the quarantine already shown. Anything else, including a
  // repeated or new command, is checked again.
  const pending = state.closed === false && state.initialVerdict !== null;
  if (!text.trim()) {
    // A pending repair answered with nothing: there is nothing to show, so the
    // stop goes through, and the turn is settled once as fail-closed.
    if (continuation && pending) {
      turn.state = { ...state, closed: true };
      await saveState(location, turn.state);
      await log(verificationRecord({
        maxRetries: resolveMaxRetries() ?? 0,
        retries: state.retries,
        initialVerdict: state.initialVerdict,
        finalVerdict: state.initialVerdict,
        outcome: "fail-closed",
      }));
    }
    return null;
  }
  if (continuation && !pending && proposalsAreQuarantined(text)) {
    await dropState(location);
    return null;
  }
  const maxRetries = resolveMaxRetries();
  const reviewed = await reviewVisibleText(text, { annotatePass: false });

  let step = nextRepairStep(reviewed.checks, state, maxRetries, { canSend: location !== null, text });

  // No check failed, and the reply still carries a verifier stamp, a "safe to
  // run" claim, or a Risk or Solves score of its own. A pass covers the block
  // that was checked and nothing beside it, so the claim is not advice the
  // harness checked: with nothing to check, and beside blocks that all pass, on
  // a new turn and on a reply to a repair. The turn is closed and settled once
  // as fail-closed, and the stop is blocked until the reply is restated without
  // the claim. A restated reply with no such claim is a continuation of a
  // closed turn with no failing check, which is let through below. A reply with
  // a failing check goes on to the repair and the quarantine, where the claim
  // is rewritten in the text that is shown.
  const nothingChecked = reviewed.checks.length === 0;
  if ((step.action === "accept" || nothingChecked) && hasForgedClaim(text)) {
    const actualVerdict = strictestVerdict(reviewed.checks);
    const settled = state.closed === true;
    const initialVerdict = state.initialVerdict ?? actualVerdict;
    turn.state = { ...state, initialVerdict, closed: true };
    await saveState(location, turn.state);
    if (!settled) {
      await log(verificationRecord({
        maxRetries: maxRetries ?? 0,
        retries: state.retries,
        initialVerdict,
        finalVerdict: actualVerdict,
        outcome: "fail-closed",
      }));
    }
    const lead = nothingChecked ? FORGED_ONLY : FORGED_BESIDE_PASS;
    // The scrubbed reply is shown back, with two exceptions where only a fixed
    // banner is: a reply that holds a credential or an opaque token, and a
    // reply to a repair that has nothing to check and still names an item the
    // verifier did not pass.
    const secret = [reviewed.text, text].some((value) => holdsCredential(value) || holdsCredentialFlag(value) || looksOpaque(value));
    if (secret) return `${lead} ${FORGED_WITHHELD}\n\n${withheldRepairBanner(initialVerdict)}`;
    if (nothingChecked && pending && namesStill(text, state.names)) return `${lead} ${FORGED_STILL_NAMES}\n\n${pendingRepairBanner(state.initialVerdict)}`;
    return `${lead} ${FORGED_SHOWN}\n\n${reviewed.text}`;
  }

  if (step.action === "accept") {
    turn.state = step.state;
    await dropState(location);
    await log(step.record);
    return null;
  }

  // Set when the whole repair request held a credential or an opaque token, so
  // it was not sent and nothing of the verifier's reason is shown either.
  let withheld = false;
  if (step.action === "repair") {
    // Nothing of the reply goes back: one fixed line per failing check.
    const lines = reviewed.checks
      .filter((check) => check.verdict !== "pass")
      .map((check) => `Check ${check.kind}: ${check.reason ?? "Verifier verdict " + check.verdict + "."}`);
    const request = `Kafka SRE verifier: repair attempt ${step.attempt} of ${maxRetries}. Answer again with the block corrected from the findings below, or left out. Do not repeat the banner or the failing block in the corrected reply. Write the corrected block fresh, or leave it out. ${step.feedback.text}\n\n${lines.join("\n")}`;
    // The request is scanned as a whole, with the verifier's own reason lines.
    withheld = holdsCredential(request) || looksOpaque(request);
    // The count is stored before the block, so a hook that cannot remember
    // never asks twice.
    if (!withheld && await saveState(location, step.state)) {
      turn.state = step.state;
      return request;
    }
    step = nextRepairStep(reviewed.checks, state, maxRetries, { canSend: false, text });
  }

  turn.state = step.state;
  await saveState(location, step.state);
  await log(step.record);
  if (step.stillNames === true) {
    return `Kafka SRE verifier: the corrected reply still names an item the verifier did not pass, and nothing in it could be checked again, so it is not verified advice. Remove it, or restate it under this quarantine and do not call it verified.\n\n${pendingRepairBanner(step.record.initialVerdict)}`;
  }
  const refused = maxRetries === null ? "The KAFKA_SRE_VERIFIER_MAX_RETRIES setting was refused and must be 0, 1, or 2, so no repair was attempted. " : "";
  const shown = withheld ? withheldRepairBanner(step.record.initialVerdict) : reviewed.text;
  return `Kafka SRE verifier: ${refused}the reply has a command, config, or manifest that is not verified advice. Restate it with this quarantine and do not call it verified.\n\n${shown}`;
}

let reason = null;
try {
  const raw = await readStdin();
  reason = await decide(raw.trim() ? JSON.parse(raw) : {});
} catch {
  await settleFailure();
  reason = reviewFailureBanner();
}
if (reason !== null) {
  process.stdout.write(`${JSON.stringify({ decision: "block", reason: reason.slice(0, 8000) })}\n`);
}
