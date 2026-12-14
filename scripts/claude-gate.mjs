#!/usr/bin/env node
// Claude Code PreToolUse hook: runs every Bash command and MCP tool call through
// the same policy as Pi's write-gate extension. Wired in .claude/settings.json.
// Reads the hook's JSON from stdin and answers with a permission decision.
// Any failure answers "deny": a hook that crashes would otherwise let the call through.
import path from "node:path";
import { fileURLToPath } from "node:url";
import { gateToolCall } from "../src/gate-hook.mjs";
import { verifyGatedCommand } from "../src/verifier-execution.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

function answer(permissionDecision, reason) {
  process.stdout.write(`${JSON.stringify({ hookSpecificOutput: { hookEventName: "PreToolUse", permissionDecision, permissionDecisionReason: reason } })}\n`);
}

async function readStdin() {
  let text = "";
  for await (const chunk of process.stdin) text += chunk;
  return text;
}

// The audit record of this call. It is written after the answer, in its own try,
// and loaded on demand: nothing in it can change or prevent the answer. A plain
// allowed shell command the gate has no opinion on, and a skip, are not recorded.
async function writeAudit(event, audited) {
  try {
    if (!audited || !event || typeof event !== "object") return;
    const { gated, review, verifierFailed, final, failed } = audited;
    const toolName = event.tool_name;
    const isMcp = typeof toolName === "string" && toolName.startsWith("mcp__");
    if (!failed) {
      if (gated.action === "skip") return;
      if (gated.action === "allow" && !review?.checked && !verifierFailed && !isMcp) return;
    }
    const audit = await import("../src/audit.mjs");
    const base = {
      event: "gate",
      source: "claude-code",
      tool: "gate",
      requestKind: isMcp ? "mcp-tool" : "command",
      requestHash: isMcp
        ? audit.hashToolCall(toolName, event.tool_input)
        : audit.hashRequest(typeof event.tool_input?.command === "string" ? event.tool_input.command : (event.tool_input ?? null)),
    };
    let fields;
    if (failed) {
      fields = { ...base, gate: { action: "deny" }, finalVerdict: "deny", operator: "not-asked" };
    } else {
      const placed = audit.decisionFields(gated.decision);
      const verifierBlocked = final.verifier === true;
      fields = {
        ...base,
        ...placed,
        gate: { ...placed.gate, action: gated.decision?.action ?? gated.action },
        verifier: verifierFailed ? audit.failedReviewFields() : audit.reviewFields(review),
        service: audit.serviceFields(review),
        finalVerdict: verifierBlocked ? "block" : (gated.decision?.action ?? gated.action),
        operator: final.action === "ask" ? "asked" : "not-asked",
      };
    }
    const dir = audit.resolveAuditDir({ env: process.env, root });
    const written = await audit.recordAudit(dir, fields, new Date());
    if (!written.ok) process.stderr.write("audit: not written\n");
  } catch {
    // Not written. The answer is already given.
  }
}

// The session trace of this call, in memory/traces. Only a call that was
// refused, blocked by the verifier, or put to the operator leaves one. It is
// written after the answer and the audit record, in its own try, and it never
// writes to stdout or stderr: a failure is silent.
async function writeTrace(event, audited) {
  try {
    if (!audited || audited.failed || !event || typeof event !== "object") return;
    const { gated, final, review, verifierFailed } = audited;
    const verifierBlocked = final.verifier === true;
    const word = gated.decision?.action ?? gated.action;
    if (!verifierBlocked && final.action !== "deny" && final.action !== "ask") return;
    const traces = await import("../src/memory-traces.mjs");
    const dir = traces.resolveTraceDir({ env: process.env, root });
    if (!dir) return;
    // An allowed command names no environment in its decision: its kube context does.
    let environments = null;
    try {
      const { listEnvironments } = await import("../src/environments.mjs");
      const { readFile } = await import("node:fs/promises");
      environments = listEnvironments(JSON.parse(await readFile(process.env.KAFKA_SRE_CONFIG || path.join(root, "config", "clusters.json"), "utf8")));
    } catch {
      environments = null;
    }
    const what = typeof event.tool_input?.command === "string"
      ? event.tool_input.command
      : (typeof event.tool_name === "string" ? event.tool_name : "tool");
    await traces.appendSessionTrace(dir, {
      session_id: typeof event.session_id === "string" && event.session_id ? event.session_id : "claude-code",
      source: "claude-code",
      kind: verifierBlocked ? "verifier-block" : "tool-call",
      environment: traces.traceEnvironmentFor(gated.decision, event.tool_input?.command, environments),
      gate_action: word,
      verifier_verdict: verifierFailed ? "block" : (review?.checked ? review.verdict : ""),
      summary: what,
      ruled_out: verifierBlocked ? [what] : [],
      outcome: final.action === "ask" && !verifierBlocked ? "asked" : "refused",
    }, new Date());
  } catch {
    // Not written. The answer is already given.
  }
}

// The Risk and Solves lines for a call the gate puts to the operator, as the Pi
// extension adds them to its question, or "" when they cannot be worked out.
// The settings come from config/option-eval.json (KAFKA_SRE_OPTION_EVAL_CONFIG
// names another file). No file, or a file that is wrong, is the deterministic
// rules; a file that switches scoring off adds nothing. Everything is loaded on
// demand inside the try and bounded by a timer, so nothing here can change the
// answer or hold it back for long.
const SCORE_BUDGET_MS = 12000;

async function scoreLines(event, decision) {
  let timer;
  try {
    const work = (async () => {
      const [{ loadOptionEvalConfig, resolveOptionScorerOptions }, { formatAskOptionScore, scoreAskOption }] = await Promise.all([
        import("../src/option-eval-config.mjs"),
        import("../src/option-scorer.mjs"),
      ]);
      let scorer = { enabled: true, backend: "deterministic" };
      try {
        const file = process.env.KAFKA_SRE_OPTION_EVAL_CONFIG || path.join(root, "config", "option-eval.json");
        scorer = resolveOptionScorerOptions(await loadOptionEvalConfig(file), process.env);
      } catch {
        scorer = { enabled: true, backend: "deterministic" };
      }
      if (scorer.enabled === false) return "";
      const toolName = event.tool_name;
      const isMcp = typeof toolName === "string" && toolName.startsWith("mcp__");
      const option = isMcp
        ? { kind: "mcp-tool", toolName, input: event.tool_input, reason: decision?.reason, environment: decision?.environment }
        : { kind: "command", command: event.tool_input?.command, reason: decision?.reason, environment: decision?.environment };
      return `\n\n${formatAskOptionScore(await scoreAskOption(option, {}, scorer))}`;
    })();
    // A late answer is dropped, and its failure with it.
    work.catch(() => undefined);
    const late = new Promise((resolve) => {
      timer = setTimeout(() => resolve(""), SCORE_BUDGET_MS);
    });
    const lines = await Promise.race([work, late]);
    return typeof lines === "string" ? lines : "";
  } catch {
    return "";
  } finally {
    clearTimeout(timer);
  }
}

let event;
let audited = null;
try {
  event = JSON.parse(await readStdin());
  let result = await gateToolCall(
    { toolName: event.tool_name, command: event.tool_input?.command, toolInput: event.tool_input },
    { configFile: process.env.KAFKA_SRE_CONFIG || path.join(root, "config", "clusters.json") },
  );
  const gated = result;
  let review = null;
  let verifierFailed = false;
  // allow and ask still have to clear the verifier. A miss is a refusal, so
  // the command cannot run just because the model skipped the MCP tool.
  if ((result.action === "allow" || result.action === "ask") && typeof event.tool_input?.command === "string") {
    try {
      review = await verifyGatedCommand(event.tool_input.command, { gateContext: "tool-execution" });
      if (review.service?.stale) process.stderr.write("verifier: the service that answered is not the pinned release\n");
      if (review.checked && !review.execute) result = { action: "block", reason: review.reason, verifier: true };
    } catch {
      verifierFailed = true;
      result = {
        action: "block",
        verifier: true,
        reason: "Verifier verdict block. Claim status unverified. Violation codes: ksre:violation-category/verifier-failure. Rules: verifier:rule/evaluation-error. Failure mode malformed-reply.",
      };
    }
  }
  audited = { gated, review, verifierFailed, final: result };
  // "allow" says nothing, so the harness's own permission rules still apply.
  // Claude Code's decision is allow, ask, or deny. block and redirect stay
  // refusals; the reason keeps the verifier verdict when that was the cause.
  if (result.verifier) answer("deny", `Kafka SRE verifier: ${result.reason}`);
  else if (result.action === "deny") answer("deny", `Kafka SRE write gate: ${result.reason}`);
  // The two lines are added to the question only. They never change the word.
  else if (result.action === "ask") answer("ask", `Kafka SRE write gate: ${result.reason}${await scoreLines(event, result.decision)}`);
} catch (error) {
  audited = { failed: true };
  answer("deny", `Kafka SRE write gate could not decide, so the call was refused: ${error.message}`);
}
// The answer is already written. recordAudit gives up after its own bound, and a
// write stuck in the system (a hung mount) could still hold the process open, so
// the process ends once what was written has been flushed.
await writeAudit(event, audited);
await writeTrace(event, audited);
process.stderr.write("", () => process.stdout.write("", () => process.exit(0)));
