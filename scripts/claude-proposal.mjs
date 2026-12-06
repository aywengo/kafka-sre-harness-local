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
// is written there or to the action log. A continuation is accepted early when
// the quarantine is already in the reply and no repair is pending. A pending
// repair is always checked again.

import { createHash } from "node:crypto";
import { mkdir, readFile, rm, writeFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { appendAction } from "../src/memory.mjs";
import { proposalsAreQuarantined, reviewVisibleText } from "../src/verifier-proposals.mjs";
import {
  freshRepairState,
  nextRepairStep,
  resolveMaxRetries,
  reviewFailureBanner,
  verificationRecord,
  verificationSummary,
} from "../src/verifier-repair.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
// A reply that carries the banner or its closing sentence is labelled as not verified.
const RESTATED = /Unverified \(claim status\)|This is not verified advice\./;
const VERDICTS =new Set(["pass", "repair", "block", "escalate", "none"]);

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

const closedState = () => ({ retries: 0, initialVerdict: null, closed: true });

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
    return { retries: value.retries, initialVerdict: value.initialVerdict, closed: value.closed };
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

// A failed write never changes what the hook decides.
async function log(record) {
  if (!record) return;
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
const turn = { location: null, state: null };

// The review itself threw, so the turn is closed. One fail-closed row is
// written unless the turn was already closed. Nothing here can change the
// decision, so every step is fail-soft.
async function settleFailure() {
  try {
    const state = turn.state;
    if (state?.closed === true) return;
    await log(verificationRecord({
      maxRetries: resolveMaxRetries() ?? 0,
      retries: state?.retries ?? 0,
      initialVerdict: state?.initialVerdict ?? "none",
      finalVerdict: "none",
      outcome: "fail-closed",
    }));
    if (state) await saveState(turn.location, { ...state, closed: true });
  } catch {
    // Not written.
  }
}

// The text of the block, or null to let the stop through.
async function decide(event) {
  const text = assistantText(event);
  if (!text) return null;
  const continuation = event.stop_hook_active === true;
  const location = stateFileFor(event);
  const state = continuation ? await loadState(location) : freshRepairState();
  turn.location = location;
  turn.state = state;
  // A repair is pending when the state is open and a first verdict is kept.
  // Its reply is always checked again, whatever the banner in front of the
  // block says, so the outcome is logged. A continuation of a closed or absent
  // state is accepted when it is the quarantine already shown. Anything else,
  // including a repeated or new command, is checked again.
  const pending = state.closed === false && state.initialVerdict !== null;
  if (continuation && !pending && proposalsAreQuarantined(text)) {
    await dropState(location);
    return null;
  }
  const maxRetries = resolveMaxRetries();
  const reviewed = await reviewVisibleText(text, { annotatePass: false });
  const restated = RESTATED.test(text);
  let step = nextRepairStep(reviewed.checks, state, maxRetries, { canSend: location !== null, restated });

  if (step.action === "accept") {
    turn.state = step.state;
    await dropState(location);
    await log(step.record);
    return null;
  }

  if (step.action === "repair") {
    // The count is stored before the block, so a hook that cannot remember
    // never asks twice.
    if (await saveState(location, step.state)) {
      turn.state = step.state;
      // Nothing of the reply goes back: one fixed line per failing check.
      const lines = reviewed.checks
        .filter((check) => check.verdict !== "pass")
        .map((check) => `Check ${check.kind}: ${check.reason ?? "Verifier verdict " + check.verdict + "."}`);
      return `Kafka SRE verifier: repair attempt ${step.attempt} of ${maxRetries}. Answer again with the block corrected from the findings below, or left out. Do not repeat the banner or the failing block in the corrected reply. Write the corrected block fresh, or leave it out. ${step.feedback.text}\n\n${lines.join("\n")}`;
    }
    step = nextRepairStep(reviewed.checks, state, maxRetries, { canSend: false, restated });
  }

  turn.state = step.state;
  await saveState(location, step.state);
  await log(step.record);
  const refused = maxRetries === null ? "The KAFKA_SRE_VERIFIER_MAX_RETRIES setting was refused and must be 0, 1, or 2, so no repair was attempted. " : "";
  return `Kafka SRE verifier: ${refused}the reply has a command, config, or manifest that is not verified advice. Restate it with this quarantine and do not call it verified.\n\n${reviewed.text}`;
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
